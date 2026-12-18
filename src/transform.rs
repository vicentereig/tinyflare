//! A pipeline has one input batch. Only the expressions compiled here can run.
//! No SQL text reaches SQLite, a file reader, or an external data source.
use std::{
    collections::{HashMap, HashSet},
    rc::Rc,
};

use anyhow::{Context, Result, bail, ensure};
use serde_json::{Map, Value};
use sqlparser::{
    ast::{
        Expr, GroupByExpr, ObjectName, Query, SelectItem, SetExpr, Statement, TableAlias,
        TableFactor,
    },
    dialect::{Dialect, GenericDialect, PostgreSqlDialect},
    parser::Parser,
};

// Explicit paths also allow the contract suite to import this file by path.
#[path = "transform/expr.rs"]
mod expr;
#[path = "transform/scalar.rs"]
mod scalar;
#[path = "transform/time.rs"]
mod time;
#[path = "transform/types.rs"]
mod types;
#[path = "transform/writer.rs"]
mod writer;

pub fn encode(rows: &[Value], format: &Value) -> Result<Vec<u8>> {
    writer::encode(rows, format)
}

pub fn parse(sql: &str) -> Result<(String, String)> {
    let (plan, sink) = compile(sql, None)?;
    Ok((plan.stream.clone(), sink))
}

#[allow(
    dead_code,
    reason = "schema-free entry point retained for Catalog and integration callers"
)]
pub fn execute(sql: &str, rows: &[Value]) -> Result<Vec<Value>> {
    let (plan, _) = compile(sql, None)?;
    plan.run(rows)
}

#[derive(Clone, Copy)]
struct Scope<'a> {
    name: &'a str,
    fields: Option<&'a types::Columns>,
    now: Option<i64>,
}

#[derive(Clone, Copy)]
struct Input<'a> {
    stream: &'a str,
    fields: &'a types::Columns,
    now: Option<i64>,
}

// The Catalog can execute a previously resolved query without a stream schema.
// Pipeline control-plane and ingestion calls both bind the declared schema.
pub fn validate(sql: &str, stream: &Value, sink: &Value) -> Result<Value> {
    let fields = types::source(&stream["schema"])?;
    let (plan, _) = compile(
        sql,
        Some(Input {
            stream: stream["name"].as_str().context("missing stream")?,
            fields: &fields,
            now: None,
        }),
    )?;
    let output = types::destination(&plan.fields, &sink["schema"])?;
    Ok(serde_json::to_value(output)?)
}

pub fn execute_typed(sql: &str, stream: &Value, rows: &[Value], at: i64) -> Result<Vec<Value>> {
    let fields = types::source(&stream["schema"])?;
    let (plan, _) = compile(
        sql,
        Some(Input {
            stream: stream["name"].as_str().context("missing stream")?,
            fields: &fields,
            now: Some(at),
        }),
    )?;
    plan.run(rows)
}

type Eval = Box<dyn Fn(&Value) -> Result<Value>>;

struct Plan {
    fields: types::Columns,
    stream: String,
    input: Option<Rc<Plan>>,
    filter: Option<Eval>,
    wildcard: bool,
    columns: Vec<(String, Eval)>,
    unnest: Option<(String, Eval)>,
}

fn name(object: &ObjectName) -> Result<&str> {
    let [id] = object.0.as_slice() else {
        bail!("expected an unqualified name")
    };
    ensure!(!id.value.is_empty(), "empty SQL identifier");
    Ok(&id.value)
}

pub fn statements(sql: &str) -> Result<Vec<Statement>> {
    let parse = |dialect: &dyn Dialect| {
        Parser::new(dialect)
            .with_recursion_limit(48)
            .try_with_sql(sql)?
            .parse_statements()
    };
    // GenericDialect tokenizes the JSON key existence operator as a placeholder.
    Ok(match parse(&GenericDialect) {
        Err(_) if sql.contains('?') => parse(&PostgreSqlDialect {})?,
        result => result?,
    })
}

fn compile(sql: &str, source: Option<Input<'_>>) -> Result<(Rc<Plan>, String)> {
    let statements = statements(sql)?;
    let [Statement::Insert(insert)] = statements.as_slice() else {
        bail!("expected one INSERT INTO sink SELECT ... FROM stream statement")
    };
    ensure!(
        insert.into
            && !insert.ignore
            && !insert.overwrite
            && !insert.table
            && !insert.replace_into
            && insert.or.is_none()
            && insert.table_alias.is_none()
            && insert.columns.is_empty()
            && insert.partitioned.is_none()
            && insert.after_columns.is_empty()
            && insert.on.is_none()
            && insert.returning.is_none()
            && insert.priority.is_none()
            && insert.insert_alias.is_none(),
        "unsupported INSERT clause"
    );
    let query = insert.source.as_deref().context("missing SELECT")?;
    Ok((
        plan(query, &HashMap::new(), source)?,
        name(&insert.table_name)?.to_owned(),
    ))
}

fn plan(
    query: &Query,
    outer: &HashMap<String, Rc<Plan>>,
    source: Option<Input<'_>>,
) -> Result<Rc<Plan>> {
    ensure!(
        query.order_by.is_none()
            && query.limit.is_none()
            && query.limit_by.is_empty()
            && query.offset.is_none()
            && query.fetch.is_none()
            && query.locks.is_empty()
            && query.for_clause.is_none()
            && query.settings.is_none()
            && query.format_clause.is_none(),
        "unsupported streaming query clause"
    );
    let mut tables = outer.clone();
    if let Some(with) = &query.with {
        ensure!(!with.recursive, "recursive WITH is unsupported");
        for cte in &with.cte_tables {
            let key = cte.alias.name.value.clone();
            ensure!(
                cte.alias.columns.is_empty()
                    && cte.materialized.is_none()
                    && cte.from.is_none()
                    && !tables.contains_key(&key),
                "unsupported or duplicate CTE {key}"
            );
            let input = plan(&cte.query, &tables, source)?;
            tables.insert(key, input);
        }
    }

    let SetExpr::Select(select) = query.body.as_ref() else {
        bail!("expected SELECT")
    };
    ensure!(
        select.distinct.is_none()
            && select.top.is_none()
            && select.into.is_none()
            && select.lateral_views.is_empty()
            && select.prewhere.is_none()
            && matches!(&select.group_by, GroupByExpr::Expressions(e,m) if e.is_empty() && m.is_empty())
            && select.cluster_by.is_empty()
            && select.distribute_by.is_empty()
            && select.sort_by.is_empty()
            && select.having.is_none()
            && select.named_window.is_empty()
            && select.qualify.is_none()
            && select.value_table_mode.is_none()
            && select.connect_by.is_none(),
        "unsupported streaming SELECT clause"
    );
    let [from] = select.from.as_slice() else {
        bail!("expected one stream or subquery in FROM")
    };
    ensure!(
        from.joins.is_empty(),
        "Basin Pipeline SELECT does not support JOIN"
    );
    let (relation, alias, input) = match &from.relation {
        TableFactor::Table {
            name: object,
            alias,
            args: None,
            with_hints,
            version: None,
            with_ordinality: false,
            partitions,
            json_path: None,
        } if with_hints.is_empty() && partitions.is_empty() => {
            let key = name(object)?;
            (key, alias, tables.get(key).cloned())
        }
        TableFactor::Derived {
            lateral: false,
            subquery,
            alias,
        } => ("", alias, Some(plan(subquery, &tables, source)?)),
        _ => bail!("expected a stream name or SELECT subquery"),
    };
    let scope = match alias {
        Some(TableAlias { name, columns }) => {
            ensure!(columns.is_empty(), "column alias lists are unsupported");
            &name.value
        }
        None => relation,
    };
    let fields = if let Some(source) = source {
        if let Some(prior) = &input {
            Some(&prior.fields)
        } else {
            ensure!(
                source.stream.eq_ignore_ascii_case(relation),
                "Unknown table {relation}"
            );
            Some(source.fields)
        }
    } else {
        None
    };
    let scope = Scope {
        name: scope,
        fields,
        now: source.and_then(|s| s.now),
    };
    let mut output = Plan {
        fields: types::Columns::new(),
        stream: input.as_ref().map_or(relation, |p| &p.stream).to_owned(),
        input: input.clone(),
        filter: select
            .selection
            .as_ref()
            .map(|e| expr::compile(e, scope))
            .transpose()?,
        wildcard: false,
        columns: Vec::new(),
        unnest: None,
    };
    if fields.is_some()
        && let Some(predicate) = &select.selection
    {
        types::infer(predicate, scope)?.boolean()?;
    }
    let mut seen = HashSet::new();
    for item in &select.projection {
        let (e, label) = match item {
            SelectItem::QualifiedWildcard(_, opts) | SelectItem::Wildcard(opts) => {
                if let SelectItem::QualifiedWildcard(table, _) = item {
                    ensure!(name(table)? == scope.name, "unknown wildcard qualifier");
                }
                ensure!(
                    !output.wildcard && opts == &Default::default(),
                    "duplicate or modified wildcard"
                );
                if let Some(columns) = fields {
                    for (label, ty) in columns {
                        ensure!(seen.insert(label.clone()), "duplicate column {label}");
                        output.fields.insert(label.clone(), ty.clone());
                    }
                }
                output.wildcard = true;
                continue;
            }
            SelectItem::ExprWithAlias { expr, alias } => (expr, alias.value.clone()),
            SelectItem::UnnamedExpr(e) => {
                let label = match e {
                    Expr::Identifier(id) => id.value.clone(),
                    Expr::CompoundIdentifier(ids) => {
                        ids.last().context("empty identifier")?.value.clone()
                    }
                    _ => e.to_string(),
                };
                (e, label)
            }
        };
        ensure!(
            !label.is_empty() && seen.insert(label.clone()),
            "duplicate or empty output name {label}"
        );
        if let Expr::Function(f) = e
            && name(&f.name)?.eq_ignore_ascii_case("unnest")
        {
            let mut args = expr::arguments(f, scope)?;
            ensure!(
                args.len() == 1 && output.unnest.is_none(),
                "expected one UNNEST of a single array"
            );
            if fields.is_some() {
                output.fields.insert(label.clone(), types::infer(e, scope)?);
            }
            output.unnest = Some((label, args.remove(0)));
            continue;
        }
        let eval = expr::compile(e, scope)?;
        if fields.is_some() {
            output.fields.insert(label.clone(), types::infer(e, scope)?);
        }
        output.columns.push((label, eval));
    }
    Ok(Rc::new(output))
}

impl Plan {
    fn run(&self, rows: &[Value]) -> Result<Vec<Value>> {
        let prior = self
            .input
            .as_ref()
            .map(|input| input.run(rows))
            .transpose()?;
        let mut result = Vec::new();
        for row in prior.as_deref().unwrap_or(rows) {
            let fields = row.as_object().context("expected event object")?;
            if let Some(filter) = &self.filter {
                match filter(row)? {
                    Value::Bool(true) => {}
                    Value::Bool(false) | Value::Null => continue,
                    _ => bail!("WHERE must be boolean"),
                }
            }
            let mut out = if self.wildcard {
                fields.clone()
            } else {
                Map::new()
            };
            for (name, eval) in &self.columns {
                ensure!(
                    out.insert(name.clone(), eval(row)?).is_none(),
                    "duplicate column {name}"
                );
            }
            if let Some((name, eval)) = &self.unnest {
                ensure!(!out.contains_key(name), "duplicate column {name}");
                match eval(row)? {
                    Value::Null => {}
                    Value::Array(values) => {
                        for value in values {
                            let mut record = out.clone();
                            record.insert(name.clone(), value);
                            result.push(Value::Object(record));
                        }
                    }
                    _ => bail!("UNNEST expects an array"),
                }
            } else {
                result.push(Value::Object(out));
            }
        }
        Ok(result)
    }
}
