//! Compile a restricted SELECT AST to an isolated in-memory database. Only the
//! snapshot reader touches Tinyflare state. Neither identifiers nor expressions
//! from the caller are interpolated as SQL.
use std::{sync::mpsc, thread, time::Duration};

use anyhow::{Context, Result, bail, ensure};
use axum::{
    Json,
    http::StatusCode,
    response::{IntoResponse, Response},
};
use rusqlite::{Connection, types::ValueRef};
use serde::Serialize;
use serde_json::{Value, json};
use sqlparser::{
    ast::{Query, Statement},
    dialect::{BigQueryDialect, Dialect, GenericDialect},
    parser::{Parser, ParserError},
    tokenizer::{Token, Tokenizer, TokenizerError},
};

use super::text;
mod expr;
mod grouping;
mod plan;
mod snapshot;
mod window;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
enum Kind {
    Int32,
    Int64,
    Float32,
    Float64,
    Boolean,
    Utf8,
    Date32,
    Timestamp,
    Struct,
    List,
    Map,
    Null,
}

#[derive(Clone, Serialize)]
struct Column {
    name: String,
    #[serde(rename = "type")]
    kind: Kind,
}

#[derive(Debug)]
struct BasinDialect;

impl Dialect for BasinDialect {
    fn dialect(&self) -> std::any::TypeId {
        std::any::TypeId::of::<BigQueryDialect>()
    }
    fn is_identifier_start(&self, ch: char) -> bool {
        GenericDialect.is_identifier_start(ch)
    }
    fn is_identifier_part(&self, ch: char) -> bool {
        GenericDialect.is_identifier_part(ch)
    }
    fn supports_group_by_expr(&self) -> bool {
        true
    }
    fn supports_filter_during_aggregation(&self) -> bool {
        true
    }
}

fn parse(sql: &str) -> Result<Box<Query>> {
    ensure!(
        sql.len() <= 65536 && !sql.contains('\0'),
        "Invalid query size or character"
    );
    let mut tokens = Tokenizer::new(&GenericDialect, sql).tokenize()?;
    tokens.retain(|t| !matches!(t, Token::Whitespace(_)));
    ensure!(tokens.len() <= 768, "Query is too complex");
    // sqlparser exposes TableVersion through its BigQuery grammar. Normalize
    // Iceberg selectors in the token stream so comments and strings are inert.
    let mut i = 0;
    while i < tokens.len() {
        let word = |offset: usize, s: &str| {
            matches!(tokens.get(i + offset), Some(Token::Word(w))
                if w.quote_style.is_none() && w.value.eq_ignore_ascii_case(s))
        };
        ensure!(
            !(word(0, "LIMIT") && word(1, "ALL")),
            "LIMIT must be an integer"
        );
        let k = usize::from(word(0, "FOR"));
        let time = word(k, "TIMESTAMP") || word(k, "SYSTEM_TIME");
        if !(time || word(k, "VERSION") || word(k, "SYSTEM_VERSION"))
            || !word(k + 1, "AS")
            || !word(k + 2, "OF")
        {
            i += 1;
            continue;
        }
        let v = i + k + 3 + usize::from(time && word(k + 3, "TIMESTAMP"));
        let literal = match tokens.get(v) {
            Some(Token::Number(n, false)) if time => Token::SingleQuotedString(n.clone()),
            Some(Token::SingleQuotedString(s)) if time => Token::SingleQuotedString(s.clone()),
            Some(Token::Number(n, false)) if !time => Token::Number(n.clone(), false),
            _ => bail!("Expected a literal snapshot ID or timestamp"),
        };
        tokens.splice(
            i..=v,
            ["FOR", "SYSTEM_TIME", "AS", "OF"]
                .map(Token::make_keyword)
                .into_iter()
                .chain([literal]),
        );
        i += 5;
    }
    let mut statements = Parser::new(&BasinDialect)
        .with_recursion_limit(32)
        .with_tokens(tokens)
        .parse_statements()?;
    ensure!(statements.len() == 1, "Expected a single statement");
    let Statement::Query(q) = statements.remove(0) else {
        bail!("only read-only queries are allowed")
    };
    Ok(q)
}

fn decode(cell: ValueRef<'_>, kind: Kind) -> Result<Value> {
    Ok(match (cell, kind) {
        (ValueRef::Null, _) => Value::Null,
        (ValueRef::Integer(i), Kind::Boolean) => Value::Bool(i != 0),
        (ValueRef::Integer(i), Kind::Int32 | Kind::Int64) => json!(i),
        (ValueRef::Integer(i), Kind::Float32 | Kind::Float64) => json!(i as f64),
        (ValueRef::Real(f), Kind::Float32 | Kind::Float64) if f.is_finite() => json!(f),
        (ValueRef::Text(s), Kind::Struct | Kind::List | Kind::Map) => serde_json::from_slice(s)?,
        (ValueRef::Text(s), Kind::Utf8 | Kind::Date32 | Kind::Timestamp) => {
            json!(std::str::from_utf8(s)?)
        }
        _ => bail!("Result is out of range or has an invalid type"),
    })
}

#[derive(Debug)]
pub(super) enum QueryError {
    Syntax(anyhow::Error),
    Invalid(anyhow::Error),
}

impl IntoResponse for QueryError {
    fn into_response(self) -> Response {
        let (code, error) = match self {
            Self::Syntax(err) => (40003, err),
            Self::Invalid(err) => (40004, err),
        };
        let response = json!({
            "success":false, "result":null, "messages":[],
            "errors":[{"code":code,"message":error.to_string()}]
        });
        (StatusCode::BAD_REQUEST, Json(response)).into_response()
    }
}

pub(super) fn run(
    db: &Connection,
    warehouse: &str,
    bucket: &str,
    body: &[u8],
) -> Result<Value, QueryError> {
    execute(db, warehouse, bucket, body).map_err(|error| {
        if error.is::<TokenizerError>()
            || matches!(
                error.downcast_ref::<ParserError>(),
                Some(ParserError::ParserError(_) | ParserError::TokenizerError(_))
            )
        {
            QueryError::Syntax(error)
        } else {
            QueryError::Invalid(error)
        }
    })
}

fn execute(db: &Connection, warehouse: &str, bucket: &str, body: &[u8]) -> Result<Value> {
    let request: Value = serde_json::from_slice(body)?;
    let query = parse(text(&request, "query")?)?;
    let memory = Connection::open_in_memory()?;
    memory.execute_batch("PRAGMA temp_store=MEMORY; PRAGMA case_sensitive_like=ON; BEGIN;")?;
    // Pin one read view for all sides of a join, even if another local
    // process advances a catalog pointer during materialization.
    let read = db.unchecked_transaction()?;
    let mut planner = plan::Planner::new(&read, warehouse, bucket, &memory);
    let (sql, schema) = planner.compile(&query, true)?;
    let metrics = planner.metrics;
    read.commit()?;
    memory.execute_batch("COMMIT; PRAGMA query_only=ON;")?;
    let mut statement = memory.prepare(&sql).context("Invalid query")?;
    ensure!(statement.readonly(), "only read-only queries are allowed");

    // LIMIT alone does not bound the work of a join followed by aggregation.
    let interrupt = memory.get_interrupt_handle();
    let (_done, wait) = mpsc::channel::<()>();
    thread::Builder::new().spawn(move || {
        if matches!(
            wait.recv_timeout(Duration::from_secs(5)),
            Err(mpsc::RecvTimeoutError::Timeout)
        ) {
            interrupt.interrupt();
        }
    })?;
    let mut rows = Vec::new();
    let mut size = 0;
    let mut result = statement.query([])?;
    while let Some(row) = result.next()? {
        let mut record = serde_json::Map::new();
        for (i, column) in schema.iter().enumerate() {
            let cell = row.get_ref(i)?;
            size += column.name.len()
                + match cell {
                    ValueRef::Text(s) => s.len(),
                    _ => 8,
                };
            ensure!(size <= 32 << 20, "Query result budget exceeded");
            record.insert(column.name.clone(), decode(cell, column.kind)?);
        }
        rows.push(Value::Object(record));
    }
    Ok(json!({
        "request_id": uuid::Uuid::new_v4().to_string(),
        "rows": rows,
        "schema": schema,
        "metrics": metrics,
    }))
}
