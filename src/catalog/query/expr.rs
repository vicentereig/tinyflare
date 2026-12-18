//! Typed SQL fragments. Track ungrouped columns explicitly, since SQLite
//! otherwise accepts bare columns alongside aggregates and chooses a row.
use super::{Column, Kind, Kind::*};
use anyhow::{Context, Result, bail, ensure};
use sqlparser::ast::{
    BinaryOperator as Op, CastKind, DuplicateTreatment, Expr, Function, FunctionArg,
    FunctionArgExpr, FunctionArguments, Ident, TrimWhereField, UnaryOperator, Value,
};
use std::collections::{HashMap, HashSet};

impl Kind {
    pub fn nested(self) -> bool {
        matches!(self, Struct | List | Map)
    }
    pub(super) fn numeric(self) -> bool {
        matches!(self, Int32 | Int64 | Float32 | Float64 | Null)
    }
    pub(super) fn common(self, other: Self) -> Result<Self> {
        match (self, other) {
            (Null, t) | (t, Null) => Ok(t),
            (a, b) if a == b => Ok(a),
            (Int32, Int64) | (Int64, Int32) => Ok(Int64),
            (a, b) if a.numeric() && b.numeric() => Ok(Float64),
            (Date32 | Timestamp, Utf8) | (Utf8, Date32 | Timestamp) => Ok(Utf8),
            _ => bail!("Type mismatch between {self:?} and {other:?}"),
        }
    }
}

#[derive(Clone)]
pub(super) struct Term {
    pub sql: String,
    pub kind: Kind,
    pub aggregate: bool,
    pub window: bool,
    pub bare: bool,
}

impl Term {
    fn new(sql: String, kind: Kind, parts: &[Self]) -> Self {
        Self {
            sql,
            kind,
            window: parts.iter().any(|t| t.window),
            aggregate: parts.iter().any(|t| t.aggregate),
            bare: parts.iter().any(|t| t.bare),
        }
    }

    pub(super) fn boolean(&self) -> Result<()> {
        ensure!(
            matches!(self.kind, Boolean | Null),
            "Expected a boolean expression"
        );
        Ok(())
    }

    fn compare(&self, other: &Self) -> Result<()> {
        ensure!(
            !self.kind.common(other.kind)?.nested(),
            "Cannot compare nested values"
        );
        Ok(())
    }
}

#[derive(Default)]
pub(super) struct Scope {
    pub tables: Vec<(String, Vec<Column>)>,
    pub groups: Vec<String>,
    pub omitted: HashSet<String>,
    pub aliases: HashMap<String, Term>,
}

fn literal(v: &Value) -> Result<Term> {
    let (sql, kind) = match v {
        Value::Boolean(b) => (b.to_string(), Boolean),
        Value::Null => ("NULL".into(), Null),
        Value::SingleQuotedString(s) => (format!("CAST(X'{}' AS TEXT)", hex::encode(s)), Utf8),
        Value::Number(n, false) if n.contains(['.', 'E', 'e']) => {
            let value = n.parse::<f64>()?;
            ensure!(value.is_finite(), "Invalid float");
            (format!("{value:e}"), Float64)
        }
        Value::Number(n, false) => (format!("CAST({} AS INTEGER)", n.parse::<i64>()?), Int64),
        _ => bail!("Unsupported literal"),
    };
    Ok(Term::new(sql, kind, &[]))
}

fn cast(arg: Term, target: &str, tolerant: bool) -> Result<Term> {
    let (storage, kind) = match target {
        "INT" | "INTEGER" | "BIGINT" | "INT64" => ("INTEGER", Int64),
        "FLOAT" | "FLOAT64" | "REAL" | "DOUBLE" => ("REAL", Float64),
        "VARCHAR" | "STRING" | "TEXT" => ("TEXT", Utf8),
        _ => bail!("Unsupported cast"),
    };
    ensure!(!arg.kind.nested(), "Cannot cast nested value");
    let v = &arg.sql;
    let conversion = format!("CAST({v} AS {storage})");
    let sql = match (tolerant, arg.kind, kind) {
        // SQLite silently parses numeric prefixes and clamps overflowing integers.
        // Accept complete numeric tokens only. json_extract promotes oversized
        // integers to REAL, so typeof also detects out-of-range values.
        (true, Utf8 | Timestamp | Date32, Int64 | Float64) => {
            let check = if kind == Int64 {
                format!("json_type({v})='integer' AND typeof(json_extract({v}, '$'))='integer'")
            } else {
                format!(
                    "json_type({v}) IN ('integer','real') AND abs({conversion})<=1.7976931348623157e308"
                )
            };
            format!("(CASE WHEN json_valid({v}) THEN CASE WHEN {check} THEN {conversion} END END)")
        }
        (true, Float32 | Float64, Int64) => format!(
            "(CASE WHEN {v} >= -9223372036854775808 AND {v} < 9223372036854775808 THEN {conversion} END)"
        ),
        _ => conversion,
    };
    Ok(Term::new(sql, kind, &[arg]))
}

fn extract(field: &str, arg: Term) -> Result<Term> {
    ensure!(
        matches!(arg.kind, Utf8 | Timestamp | Date32 | Null),
        "Expected a date or timestamp"
    );
    let pattern = match field.to_ascii_lowercase().as_str() {
        "year" => "%Y",
        "month" => "%m",
        "day" => "%d",
        "hour" => "%H",
        "minute" => "%M",
        "second" => "%S",
        "dow" => "%w",
        "doy" => "%j",
        "epoch" => "%s",
        _ => bail!("Unsupported date part"),
    };
    let v = &arg.sql;
    Ok(Term::new(
        format!(
            "(CASE WHEN {v} GLOB '????-??-??*' THEN CAST(strftime('{pattern}', {v}) AS INTEGER) END)"
        ),
        Int64,
        &[arg],
    ))
}

fn substring(parts: Vec<Term>) -> Result<Term> {
    ensure!(
        matches!(parts[0].kind, Utf8 | Null)
            && parts[1..]
                .iter()
                .all(|t| matches!(t.kind, Int32 | Int64 | Null)),
        "Invalid substring arguments"
    );
    Ok(Term::new(format!("substr({})", join(&parts)), Utf8, &parts))
}

fn binary(a: Term, op: &Op, b: Term) -> Result<Term> {
    let kind = match op {
        Op::And | Op::Or => {
            a.boolean()?;
            b.boolean()?;
            Boolean
        }
        Op::Eq | Op::NotEq | Op::Lt | Op::LtEq | Op::Gt | Op::GtEq => {
            a.compare(&b)?;
            Boolean
        }
        Op::Plus | Op::Minus | Op::Multiply | Op::Divide | Op::Modulo => {
            ensure!(a.kind.numeric() && b.kind.numeric(), "Expected numbers");
            ensure!(
                *op != Op::Modulo || !matches!(a.kind.common(b.kind)?, Float32 | Float64),
                "Expected integers"
            );
            if *op == Op::Divide {
                Float64
            } else {
                a.kind.common(b.kind)?
            }
        }
        Op::StringConcat => {
            ensure!(
                matches!(a.kind.common(b.kind)?, Utf8 | Null),
                "Expected strings"
            );
            Utf8
        }
        _ => bail!("Unsupported operator"),
    };
    let sql = if *op == Op::Divide {
        format!("(CAST({} AS REAL) / {})", a.sql, b.sql)
    } else {
        format!("({} {op} {})", a.sql, b.sql)
    };
    Ok(Term::new(sql, kind, &[a, b]))
}

impl Scope {
    pub fn column(&self, i: usize, j: usize, kind: Kind) -> Term {
        let sql = format!("r{i}.c{j}");
        Term {
            bare: !self.groups.contains(&sql),
            sql,
            kind,
            aggregate: false,
            window: false,
        }
    }

    fn resolve(&self, qualifier: Option<&Ident>, id: &Ident, aliases: bool) -> Result<Term> {
        if aliases
            && qualifier.is_none()
            && let Some(alias) = self.aliases.get(&id.value.to_ascii_lowercase())
        {
            return Ok(alias.clone());
        }
        let mut term = None;
        for (i, (q, columns)) in self.tables.iter().enumerate() {
            if qualifier.is_some_and(|alias| !q.eq_ignore_ascii_case(&alias.value)) {
                continue;
            }
            for (j, col) in columns.iter().enumerate() {
                if col.name.eq_ignore_ascii_case(&id.value) {
                    ensure!(term.is_none(), "Ambiguous column {id}");
                    term = Some(self.column(i, j, col.kind));
                }
            }
        }
        term.with_context(|| format!("Unknown column {id}"))
    }

    pub fn predicate(&self, e: &Expr, aggregate: bool) -> Result<Term> {
        let term = self.compile(e)?;
        term.boolean()?;
        ensure!(!term.window, "Window in predicate");
        ensure!(aggregate || !term.aggregate, "Aggregate in predicate");
        Ok(term)
    }

    pub fn compile(&self, e: &Expr) -> Result<Term> {
        self.expression(e, true, 0)
    }

    pub(super) fn expression(&self, e: &Expr, aliases: bool, depth: usize) -> Result<Term> {
        ensure!(depth < 32, "Expression nesting limit exceeded");
        let sub = |e: &Expr| self.expression(e, aliases, depth + 1);
        let mut term = match e {
            Expr::Identifier(id) => self.resolve(None, id, aliases)?,
            Expr::CompoundIdentifier(ids) if ids.len() == 2 => {
                self.resolve(Some(&ids[0]), &ids[1], aliases)?
            }
            Expr::Nested(expr) => sub(expr)?,
            Expr::Value(v) => literal(v)?,
            Expr::BinaryOp { left, op, right } => binary(sub(left)?, op, sub(right)?)?,
            Expr::UnaryOp { op, expr } => {
                let arg = sub(expr)?;
                match op {
                    UnaryOperator::Not => arg.boolean()?,
                    UnaryOperator::Plus | UnaryOperator::Minus => {
                        ensure!(arg.kind.numeric(), "Expected number")
                    }
                    _ => bail!("Unsupported unary operator"),
                }
                Term::new(format!("({op} {})", arg.sql), arg.kind, &[arg])
            }
            Expr::IsDistinctFrom(a, b) | Expr::IsNotDistinctFrom(a, b) => {
                let (a, b) = (sub(a)?, sub(b)?);
                a.compare(&b)?;
                let op = if matches!(e, Expr::IsDistinctFrom(..)) {
                    "IS NOT"
                } else {
                    "IS"
                };
                Term::new(format!("({} {op} {})", a.sql, b.sql), Boolean, &[a, b])
            }
            Expr::IsNull(a)
            | Expr::IsNotNull(a)
            | Expr::IsTrue(a)
            | Expr::IsNotTrue(a)
            | Expr::IsFalse(a)
            | Expr::IsNotFalse(a) => {
                let arg = sub(a)?;
                let test = match e {
                    Expr::IsNull(_) => "NULL",
                    Expr::IsNotNull(_) => "NOT NULL",
                    Expr::IsTrue(_) => "TRUE",
                    Expr::IsNotTrue(_) => "NOT TRUE",
                    Expr::IsFalse(_) => "FALSE",
                    _ => "NOT FALSE",
                };
                if !test.ends_with("NULL") {
                    arg.boolean()?;
                }
                Term::new(format!("({} IS {test})", arg.sql), Boolean, &[arg])
            }
            Expr::Between {
                expr,
                negated,
                low,
                high,
            } => {
                let (arg, lo, hi) = (sub(expr)?, sub(low)?, sub(high)?);
                arg.compare(&lo)?;
                arg.compare(&hi)?;
                let op = if *negated { "NOT BETWEEN" } else { "BETWEEN" };
                Term::new(
                    format!("({} {op} {} AND {})", arg.sql, lo.sql, hi.sql),
                    Boolean,
                    &[arg, lo, hi],
                )
            }
            Expr::InList {
                expr,
                list,
                negated,
            } => {
                let mut args = vec![sub(expr)?];
                for item in list {
                    let t = sub(item)?;
                    args[0].compare(&t)?;
                    args.push(t);
                }
                let op = if *negated { "NOT IN" } else { "IN" };
                Term::new(
                    format!("({} {op} ({}))", args[0].sql, join(&args[1..])),
                    Boolean,
                    &args,
                )
            }
            Expr::Like {
                expr,
                pattern,
                negated,
                any: false,
                escape_char: None,
            }
            | Expr::ILike {
                expr,
                pattern,
                negated,
                any: false,
                escape_char: None,
            } => {
                let (arg, pat) = (sub(expr)?, sub(pattern)?);
                ensure!(
                    matches!(arg.kind, Utf8 | Null) && matches!(pat.kind, Utf8 | Null),
                    "LIKE requires strings"
                );
                let op = if *negated { "NOT LIKE" } else { "LIKE" };
                let sql = if matches!(e, Expr::ILike { .. }) {
                    format!("(lower({}) {op} lower({}))", arg.sql, pat.sql)
                } else {
                    format!("({} {op} {})", arg.sql, pat.sql)
                };
                Term::new(sql, Boolean, &[arg, pat])
            }
            Expr::Cast {
                expr,
                kind: kind @ (CastKind::Cast | CastKind::DoubleColon | CastKind::TryCast),
                data_type,
                format: None,
            } => cast(
                sub(expr)?,
                &data_type.to_string().to_ascii_uppercase(),
                *kind == CastKind::TryCast,
            )?,
            Expr::Extract { field, expr, .. } => extract(&field.to_string(), sub(expr)?)?,
            Expr::Substring {
                expr,
                substring_from,
                substring_for,
                ..
            } => {
                let mut parts = vec![
                    sub(expr)?,
                    match substring_from {
                        Some(start) => sub(start)?,
                        None => Term::new("1".into(), Int64, &[]),
                    },
                ];
                if let Some(len) = substring_for {
                    parts.push(sub(len)?);
                }
                substring(parts)?
            }
            Expr::Trim {
                expr,
                trim_where,
                trim_what,
                trim_characters: None,
            } => {
                let name = match trim_where {
                    Some(TrimWhereField::Leading) => "ltrim",
                    Some(TrimWhereField::Trailing) => "rtrim",
                    _ => "trim",
                };
                let mut parts = vec![sub(expr)?];
                if let Some(chars) = trim_what {
                    parts.push(sub(chars)?);
                }
                ensure!(
                    parts.iter().all(|t| matches!(t.kind, Utf8 | Null)),
                    "TRIM requires strings"
                );
                Term::new(format!("{name}({})", join(&parts)), Utf8, &parts)
            }
            Expr::Case {
                operand,
                conditions,
                results,
                else_result,
            } => {
                let mut sql = "(CASE".to_owned();
                let mut parts = Vec::new();
                if let Some(expr) = operand {
                    let t = sub(expr)?;
                    sql.push_str(&format!(" {}", t.sql));
                    parts.push(t);
                }
                let mut kind = Null;
                for (test, result) in conditions.iter().zip(results) {
                    let (a, b) = (sub(test)?, sub(result)?);
                    if operand.is_some() {
                        parts[0].compare(&a)?;
                    } else {
                        a.boolean()?;
                    }
                    kind = kind.common(b.kind)?;
                    sql.push_str(&format!(" WHEN {} THEN {}", a.sql, b.sql));
                    parts.extend([a, b]);
                }
                if let Some(expr) = else_result {
                    let t = sub(expr)?;
                    kind = kind.common(t.kind)?;
                    sql.push_str(&format!(" ELSE {}", t.sql));
                    parts.push(t);
                }
                Term::new(format!("{sql} END)"), kind, &parts)
            }
            Expr::Function(f) => self.function(f, aliases, depth + 1)?,
            _ => bail!("Unsupported expression"),
        };
        ensure!(
            term.sql.len() <= 65536,
            "Expression expansion budget exceeded"
        );
        if aliases && self.omitted.contains(&term.sql) {
            // Retain the identity of each key for compound ORDER BY resolution.
            term.sql = format!("(CASE WHEN 0 THEN {} END)", term.sql);
            term.bare = false;
        } else if self.groups.contains(&term.sql) {
            term.bare = false;
        }
        Ok(term)
    }

    fn function(&self, f: &Function, aliases: bool, depth: usize) -> Result<Term> {
        let FunctionArguments::List(list) = &f.args else {
            bail!("Expected function arguments")
        };
        ensure!(
            f.name.0.len() == 1
                && !f.uses_odbc_syntax
                && f.parameters == FunctionArguments::None
                && f.null_treatment.is_none()
                && f.within_group.is_empty()
                && list.clauses.is_empty(),
            "Unsupported function options"
        );
        let name = f.name.0[0].value.to_ascii_lowercase();
        let name = name.as_str();
        let aggregate = matches!(
            name,
            "count"
                | "sum"
                | "avg"
                | "mean"
                | "min"
                | "max"
                | "approx_distinct"
                | "bool_and"
                | "bool_or"
                | "string_agg"
                | "array_agg"
        );
        let distinct = list.duplicate_treatment == Some(DuplicateTreatment::Distinct)
            || name == "approx_distinct";
        ensure!(
            aggregate || list.duplicate_treatment.is_none() && f.filter.is_none(),
            "Expected an aggregate"
        );
        let window = f.over.is_some();
        if window {
            ensure!(!distinct, "DISTINCT window aggregates are unsupported");
            super::window::check_position(name, &list.args)?;
        }
        let mut args = Vec::new();
        for arg in &list.args {
            let value = match arg {
                FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => {
                    self.expression(expr, aliases && !aggregate && !window, depth)?
                }
                FunctionArg::Unnamed(FunctionArgExpr::Wildcard) if name == "count" && !distinct => {
                    Term::new("*".into(), Int64, &[])
                }
                _ => bail!("Invalid function argument"),
            };
            ensure!(!aggregate || window || !value.aggregate, "Nested aggregate");
            ensure!(!(aggregate || window) || !value.window, "Nested window");
            args.push(value);
        }
        let kinds = args.iter().map(|t| t.kind).collect::<Vec<_>>();
        let (function, kind) = match (name, kinds.as_slice()) {
            ("row_number" | "rank" | "dense_rank", []) if window => (name, Int64),
            ("percent_rank" | "cume_dist", []) if window => (name, Float64),
            ("ntile", [Int64]) if window => (name, Int64),
            ("lag" | "lead" | "first_value" | "last_value", [ty]) if window => (name, *ty),
            ("lag" | "lead" | "nth_value", [ty, Int64]) if window => (name, *ty),
            ("lag" | "lead", [ty, Int64, default]) if window => (name, ty.common(*default)?),
            _ if window && !aggregate => {
                bail!("Unsupported window function or invalid arguments for {name}")
            }
            ("count" | "approx_distinct", [_]) => ("count", Int64),
            ("sum", [Int32 | Int64 | Null]) => ("sum", Int64),
            ("sum", [Float32 | Float64]) => ("sum", Float64),
            ("avg" | "mean", [ty]) if ty.numeric() => ("avg", Float64),
            ("min" | "max", [ty]) if !ty.nested() => (name, *ty),
            ("bool_and", [Boolean]) => ("min", Boolean),
            ("bool_or", [Boolean]) => ("max", Boolean),
            ("string_agg", [Utf8, Utf8]) if !distinct => ("group_concat", Utf8),
            ("array_agg", [Int32 | Int64 | Float32 | Float64 | Utf8 | Date32 | Timestamp]) => {
                ("json_group_array", List)
            }
            ("lower" | "upper", [Utf8 | Null]) => (name, Utf8),
            ("length" | "char_length" | "character_length", [Utf8 | Null]) => ("length", Int64),
            ("octet_length", [Utf8 | Null]) => ("octet_length", Int64),
            ("substr" | "substring", [_, _] | [_, _, _]) => return substring(args),
            ("btrim" | "ltrim" | "rtrim", [Utf8 | Null] | [Utf8 | Null, Utf8 | Null]) => {
                (if name == "btrim" { "trim" } else { name }, Utf8)
            }
            ("replace", [Utf8 | Null, Utf8 | Null, Utf8 | Null]) => ("replace", Utf8),
            ("concat" | "concat_ws", [_, _, ..])
                if kinds.iter().all(|t| matches!(t, Utf8 | Null)) =>
            {
                (name, Utf8)
            }
            ("contains" | "starts_with", [Utf8 | Null, Utf8 | Null]) => {
                let condition = if name == "contains" { "> 0" } else { "= 1" };
                return Ok(Term::new(
                    format!("(instr({}) {condition})", join(&args)),
                    Boolean,
                    &args,
                ));
            }
            ("nvl" | "ifnull", [a, b]) => ("ifnull", a.common(*b)?),
            ("nvl2", [_, a, b]) => {
                return Ok(Term::new(
                    format!(
                        "(CASE WHEN {} IS NOT NULL THEN {} ELSE {} END)",
                        args[0].sql, args[1].sql, args[2].sql
                    ),
                    a.common(*b)?,
                    &args,
                ));
            }
            ("date_part", [Utf8, _]) => {
                let FunctionArg::Unnamed(FunctionArgExpr::Expr(Expr::Value(
                    Value::SingleQuotedString(field),
                ))) = &list.args[0]
                else {
                    bail!("Expected literal date part")
                };
                return extract(field, args.remove(1));
            }
            ("abs", [ty]) if ty.numeric() => (name, *ty),
            ("round", [ty] | [ty, Int32 | Int64]) if ty.numeric() => ("round", Float64),
            ("coalesce", [_, _, ..]) => {
                ("coalesce", kinds.into_iter().try_fold(Null, Kind::common)?)
            }
            ("nullif", [a, b]) => {
                a.common(*b)?;
                ("nullif", *a)
            }
            _ => bail!("Unsupported function or invalid arguments for {name}"),
        };
        let prefix = if distinct { "DISTINCT " } else { "" };
        let mut sql = format!("{function}({prefix}{})", join(&args));
        if let Some(expr) = &f.filter {
            let filter = self.expression(expr, false, depth)?;
            filter.boolean()?;
            ensure!(
                !filter.aggregate && !filter.window,
                "Aggregate or window in FILTER"
            );
            sql.push_str(&format!(" FILTER (WHERE {})", filter.sql));
            args.push(filter);
        }
        if let Some(over) = &f.over {
            sql.push_str(&self.window(over, &mut args, depth)?);
            let mut term = Term::new(sql, kind, &args);
            term.window = true;
            return Ok(term);
        }
        let mut term = Term::new(sql, kind, &args);
        if aggregate {
            term.aggregate = true;
            term.bare = false;
        }
        Ok(term)
    }
}

fn join(terms: &[Term]) -> String {
    terms
        .iter()
        .map(|t| t.sql.as_str())
        .collect::<Vec<_>>()
        .join(", ")
}
