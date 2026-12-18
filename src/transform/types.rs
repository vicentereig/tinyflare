//! Schema binding for the same closed set of expressions as the evaluator.
//! Json is dynamically typed. Null can be coerced to any nullable type.
use super::{Scope, name, scalar};
use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlparser::ast::{
    BinaryOperator as Op, Expr, Function, FunctionArg, FunctionArgExpr, FunctionArguments,
    Subscript, UnaryOperator, Value as Literal,
};
use std::collections::BTreeMap;

pub(super) type Columns = BTreeMap<String, Type>;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) enum Type {
    Null,
    Json,
    Bool,
    Int32,
    Int64,
    Float32,
    Float64,
    Text,
    Binary,
    Timestamp,
    Date,
    List(Box<Type>),
    Struct(Columns),
}
use Type::*;

impl Type {
    pub(super) fn arrow_name(&self) -> &'static str {
        match self {
            Null => "Null",
            Json => "Json",
            Bool => "Boolean",
            Int32 => "Int32",
            Int64 => "Int64",
            Float32 => "Float32",
            Float64 => "Float64",
            Text => "Utf8",
            Binary => "Binary",
            Timestamp => "Timestamp(Nanosecond, None)",
            Date => "Date32",
            List(_) => "List",
            Struct(_) => "Struct",
        }
    }
    fn number(&self) -> bool {
        matches!(self, Int32 | Int64 | Float32 | Float64)
    }
    fn expect(&self, choices: &[Type]) -> Result<()> {
        ensure!(
            matches!(self, Null | Json) || choices.contains(self),
            "Expected {choices:?}, got {self:?}"
        );
        Ok(())
    }
    pub(super) fn boolean(&self) -> Result<()> {
        self.expect(&[Bool])
    }
    fn integer(&self) -> Result<()> {
        self.expect(&[Int32, Int64])
    }
    fn numeric(&self) -> Result<()> {
        self.expect(&[Int32, Int64, Float32, Float64])
    }
    fn text(&self) -> Result<()> {
        self.expect(&[Text])
    }
    fn temporal(&self) -> Result<()> {
        self.expect(&[Text, Date, Timestamp, Int32, Int64])
    }
    fn item(&self) -> Result<Type> {
        match self {
            List(t) => Ok(*t.clone()),
            Json | Null => Ok(self.clone()),
            _ => bail!("Expected list, got {self:?}"),
        }
    }
    fn field(&self, key: &str) -> Result<Type> {
        match self {
            Struct(fields) => fields
                .get(key)
                .cloned()
                .with_context(|| format!("Unknown field {key}")),
            Json | Null => Ok(self.clone()),
            _ => bail!("Cannot access field {key} on {self:?}"),
        }
    }
    fn list(self) -> Type {
        List(Box::new(self))
    }
    fn common(&self, rhs: &Type) -> Result<Type> {
        Ok(match (self, rhs) {
            (Null, t) | (t, Null) => t.clone(),
            (Json, _) | (_, Json) => Json,
            (List(a), List(b)) => a.common(b)?.list(),
            (a, b) if a == b => a.clone(),
            (a, b) if a.number() && b.number() => {
                if matches!(a, Float32 | Float64) || matches!(b, Float32 | Float64) {
                    Float64
                } else {
                    Int64
                }
            }
            _ => bail!("Incompatible types {self:?} and {rhs:?}"),
        })
    }
    fn comparable(&self, rhs: &Type) -> Result<()> {
        ensure!(
            !matches!(self.common(rhs)?, Struct(_) | List(_)),
            "Comparison requires scalar operands"
        );
        Ok(())
    }
}

fn from_spec(spec: &Value, source: bool) -> Result<Type> {
    Ok(match spec["type"].as_str().context("missing type")? {
        "bool" => Bool,
        "int32" => Int32,
        "int64" => Int64,
        "float32" => Float32,
        "float64" => Float64,
        "string" => Text,
        "timestamp" => Timestamp,
        "binary" => Binary,
        "json" => Json,
        "list" => from_spec(&spec["items"], source)?.list(),
        "struct" => Struct(columns(spec, source)?),
        other => bail!("Unknown field type {other}"),
    })
}

fn columns(schema: &Value, sql_names: bool) -> Result<Columns> {
    schema["fields"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|spec| {
            let name = spec["name"].as_str().context("missing name")?;
            let key = if sql_names {
                spec["sql_name"].as_str().unwrap_or(name)
            } else {
                name
            };
            Ok((key.to_owned(), from_spec(spec, sql_names)?))
        })
        .collect()
}

pub(super) fn source(schema: &Value) -> Result<Columns> {
    let mut fields = columns(schema, true)?;
    if fields.is_empty() {
        fields.insert("value".into(), Json);
    }
    Ok(fields)
}

fn assign(output: &Type, spec: &Value) -> Result<()> {
    let target = from_spec(spec, true)?;
    match (output, &target) {
        (Null, _) => ensure!(spec["required"] != true, "NULL in required column"),
        (Json, _) | (_, Json) => (),
        (List(t), List(_)) => assign(t, &spec["items"])?,
        (Struct(fields), Struct(_)) => {
            destination(fields, spec)?;
        }
        (a, b) if a == b => (),
        (Int32 | Int64, Int32 | Int64 | Float32 | Float64)
        | (Float32 | Float64, Float32 | Float64) => (),
        _ => bail!("Cannot assign {output:?} to {target:?}"),
    }
    Ok(())
}

pub(super) fn destination(output: &Columns, schema: &Value) -> Result<Columns> {
    let fields = columns(schema, false)?;
    if fields.is_empty() {
        return Ok(output.clone());
    }
    for spec in schema["fields"]
        .as_array()
        .context("expected sink fields")?
    {
        let key = spec["sql_name"]
            .as_str()
            .or_else(|| spec["name"].as_str())
            .context("missing name")?;
        let ty = output
            .get(key)
            .with_context(|| format!("Missing sink column {key}"))?;
        assign(ty, spec).map_err(|e| anyhow::anyhow!("Sink column {key}: {e}"))?;
    }
    ensure!(
        output.len() == fields.len(),
        "Unexpected columns for sink schema"
    );
    Ok(fields)
}

pub(super) fn arrow_type(name: &str) -> Result<Type> {
    use arrow::datatypes::DataType as D;
    fn logical(ty: &D) -> Result<Type> {
        Ok(match ty {
            D::Int8 | D::Int16 | D::UInt8 | D::UInt16 | D::Int32 => Int32,
            D::Int64 | D::UInt32 | D::UInt64 => Int64,
            D::Float32 => Float32,
            D::Float64 => Float64,
            D::Boolean => Bool,
            D::Utf8 | D::LargeUtf8 => Text,
            D::Binary | D::LargeBinary => Binary,
            D::Timestamp(..) => Timestamp,
            D::Date32 | D::Date64 => Date,
            D::Dictionary(k, v) if k.is_integer() => logical(v)?,
            _ => bail!("Unsupported Arrow type {ty}"),
        })
    }
    ensure!(name.len() <= 256, "Arrow type too long");
    match name.parse::<D>() {
        Ok(ty) => logical(&ty),
        Err(_) => cast(name),
    }
}

fn cast(ty: &str) -> Result<Type> {
    let lower = ty.to_ascii_lowercase();
    if let Some(inner) = lower.strip_suffix("[]") {
        return Ok(cast(inner)?.list());
    }
    Ok(match lower.as_str() {
        "int" | "integer" | "int32" => Int32,
        "bigint" | "int64" => Int64,
        "real" | "float" | "float32" => Float32,
        "double" | "double precision" | "float64" => Float64,
        "bool" | "boolean" => Bool,
        "bytea" | "binary" => Binary,
        "json" => Json,
        "date" | "date32" => Date,
        "timestamp" | "timestamp with time zone" | "timestamptz" => Timestamp,
        "varchar" | "text" | "char" | "string" | "utf8" => Text,
        _ => bail!("Unsupported cast type {ty}"),
    })
}

pub(super) fn arguments(f: &Function) -> Result<Vec<&Expr>> {
    match &f.args {
        FunctionArguments::None => Ok(Vec::new()),
        FunctionArguments::List(args) => args
            .args
            .iter()
            .map(|a| match a {
                FunctionArg::Unnamed(FunctionArgExpr::Expr(expr)) => Ok(expr),
                _ => bail!("Expected scalar argument"),
            })
            .collect(),
        _ => bail!("Expected scalar arguments"),
    }
}

fn common(args: &[Type]) -> Result<Type> {
    args.iter().try_fold(Null, |a, b| a.common(b))
}

fn structure(args: Vec<Type>) -> Type {
    Struct(
        args.into_iter()
            .enumerate()
            .map(|(i, t)| (format!("c{i}"), t))
            .collect(),
    )
}

pub(super) fn infer(e: &Expr, scope: Scope<'_>) -> Result<Type> {
    let sub = |e: &Expr| infer(e, scope);
    let list = |values: &[Expr]| values.iter().map(sub).collect::<Result<Vec<_>>>();
    let column = |key: &str| {
        scope
            .fields
            .context("schema unavailable")?
            .get(key)
            .cloned()
            .with_context(|| format!("Unknown column {key}"))
    };
    Ok(match e {
        Expr::Nested(inner) => sub(inner)?,
        Expr::Identifier(id) => column(&id.value)?,
        Expr::CompoundIdentifier(ids) => {
            let start = usize::from(ids[0].value == scope.name);
            let mut ty = column(&ids[start].value)?;
            for id in &ids[start + 1..] {
                ty = ty.field(&id.value)?;
            }
            ty
        }
        Expr::Value(lit) => match lit {
            Literal::Boolean(_) => Bool,
            Literal::Null => Null,
            Literal::Number(n, _) if n.parse::<i64>().is_ok() => Int64,
            Literal::Number(..) => Float64,
            Literal::HexStringLiteral(_) => Binary,
            _ => Text,
        },
        Expr::Function(f) => {
            let args = arguments(f)?;
            let types = args.iter().map(|a| sub(a)).collect::<Result<Vec<_>>>()?;
            function(&scalar::canonical(name(&f.name)?), &args, types)?
        }
        Expr::Struct { values, .. } => structure(list(values)?),
        Expr::Array(a) => common(&list(&a.elem)?)?.list(),
        Expr::Subscript { expr, subscript } => {
            let ty = sub(expr)?;
            let item = ty.item()?;
            match &**subscript {
                Subscript::Index { index } => {
                    sub(index)?.integer()?;
                    item
                }
                Subscript::Slice {
                    lower_bound,
                    upper_bound,
                    stride,
                } => {
                    for key in [lower_bound, upper_bound, stride].into_iter().flatten() {
                        sub(key)?.integer()?;
                    }
                    ty
                }
            }
        }
        Expr::Cast {
            expr, data_type, ..
        } => {
            let t = sub(expr)?;
            let target = cast(&data_type.to_string())?;
            if !matches!(t, Null | Json) && !matches!(target, Json | Text) {
                ensure!(
                    matches!(t, List(_)) == matches!(target, List(_)) && !matches!(t, Struct(_)),
                    "Invalid composite cast"
                );
            }
            target
        }
        Expr::TypedString { data_type, .. } => cast(&data_type.to_string())?,
        Expr::Interval(interval) => {
            sub(&interval.value)?.text()?;
            Text
        }
        Expr::Extract { expr, .. } => {
            sub(expr)?.temporal()?;
            Int64
        }
        Expr::Position { expr, r#in } => {
            sub(expr)?.text()?;
            sub(r#in)?.text()?;
            Int64
        }
        Expr::Floor { expr, .. } | Expr::Ceil { expr, .. } => {
            sub(expr)?.numeric()?;
            Float64
        }
        Expr::Overlay {
            expr,
            overlay_what,
            overlay_from,
            overlay_for,
        } => {
            sub(expr)?.text()?;
            sub(overlay_what)?.text()?;
            sub(overlay_from)?.integer()?;
            if let Some(e) = overlay_for {
                sub(e)?.integer()?;
            }
            Text
        }
        Expr::Substring {
            expr,
            substring_from,
            substring_for,
            ..
        } => {
            sub(expr)?.text()?;
            for e in [substring_from, substring_for].into_iter().flatten() {
                sub(e)?.integer()?;
            }
            Text
        }
        Expr::Trim {
            expr,
            trim_what,
            trim_characters,
            ..
        } => {
            sub(expr)?.text()?;
            if let Some(e) = trim_what {
                sub(e)?.text()?;
            }
            for e in trim_characters.iter().flatten() {
                sub(e)?.text()?;
            }
            Text
        }
        Expr::UnaryOp { op, expr } => {
            let ty = sub(expr)?;
            if *op == UnaryOperator::Not {
                ty.boolean()?;
                Bool
            } else {
                ty.numeric()?;
                ty
            }
        }
        Expr::IsNull(expr) | Expr::IsNotNull(expr) => {
            sub(expr)?;
            Bool
        }
        Expr::IsTrue(expr)
        | Expr::IsNotTrue(expr)
        | Expr::IsFalse(expr)
        | Expr::IsNotFalse(expr)
        | Expr::IsUnknown(expr)
        | Expr::IsNotUnknown(expr) => {
            sub(expr)?.boolean()?;
            Bool
        }
        Expr::IsDistinctFrom(a, b) | Expr::IsNotDistinctFrom(a, b) => {
            sub(a)?.comparable(&sub(b)?)?;
            Bool
        }
        Expr::BinaryOp { op, left, right } => {
            let (a, b) = (sub(left)?, sub(right)?);
            match op {
                Op::And | Op::Or => {
                    a.boolean()?;
                    b.boolean()?;
                    Bool
                }
                Op::Plus | Op::Minus | Op::Multiply | Op::Divide | Op::Modulo => {
                    a.numeric()?;
                    b.numeric()?;
                    a.common(&b)?
                }
                Op::StringConcat => {
                    a.text()?;
                    b.text()?;
                    Text
                }
                Op::Arrow | Op::LongArrow | Op::Question => {
                    json_args(&[a, b])?;
                    match op {
                        Op::Arrow => Json,
                        Op::LongArrow => Text,
                        _ => Bool,
                    }
                }
                _ => {
                    a.comparable(&b)?;
                    Bool
                }
            }
        }
        Expr::Between {
            expr, low, high, ..
        } => {
            let ty = sub(expr)?;
            ty.comparable(&sub(low)?)?;
            ty.comparable(&sub(high)?)?;
            Bool
        }
        Expr::InList {
            expr, list: items, ..
        } => {
            let ty = sub(expr)?;
            for item in items {
                ty.comparable(&sub(item)?)?;
            }
            Bool
        }
        Expr::Like { expr, pattern, .. } | Expr::ILike { expr, pattern, .. } => {
            sub(expr)?.text()?;
            sub(pattern)?.text()?;
            Bool
        }
        Expr::Case {
            operand,
            conditions,
            results,
            else_result,
        } => {
            let base = operand.as_deref().map(sub).transpose()?;
            for test in conditions {
                if let Some(v) = &base {
                    v.comparable(&sub(test)?)?;
                } else {
                    sub(test)?.boolean()?;
                }
            }
            let mut types = list(results)?;
            if let Some(e) = else_result {
                types.push(sub(e)?);
            }
            common(&types)?
        }
        _ => bail!("Unsupported SQL expression {e}"),
    })
}

fn json_args(a: &[Type]) -> Result<()> {
    ensure!(
        matches!(a[0], Text | Json | Null | Struct(_) | List(_)),
        "Expected JSON"
    );
    for key in &a[1..] {
        key.expect(&[Text, Int32, Int64])?;
    }
    Ok(())
}

pub(super) fn literal(e: &Expr) -> Result<&str> {
    if let Expr::Value(Literal::SingleQuotedString(s)) = e {
        Ok(s)
    } else {
        bail!("Expected literal string")
    }
}

// Called after the evaluator checks modifiers, function names and arity.
fn function(name: &str, args: &[&Expr], a: Vec<Type>) -> Result<Type> {
    let all = |types: &[Type], check: fn(&Type) -> Result<()>| types.iter().try_for_each(check);
    // Validate literal options even in unreachable branches. Dynamic options
    // are checked by the same evaluator when the row supplies their values.
    let constant = |index: usize| args.get(index).and_then(|e| literal(e).ok());
    if name.starts_with("regexp_") {
        if let Some(pattern) = constant(1) {
            regex::Regex::new(pattern)?;
        }
        if let Some(flags) = constant(if name == "regexp_replace" { 3 } else { 2 }) {
            scalar::regex_flags(flags)?;
        }
    }
    if name == "array_sort" {
        scalar::sort_options(constant(1), constant(2))?;
    }
    if matches!(name, "extract_json" | "extract_json_string")
        && let Some(path) = constant(1)
    {
        scalar::json(name, &[Value::Null, path.into()])?;
    }
    if matches!(name, "date_part" | "datepart" | "date_trunc" | "datetrunc")
        && let Some(unit) = constant(0)
    {
        super::time::apply(name, &[unit.into(), 0.into()])?;
    }
    Ok(match name {
        "now" | "current_timestamp" => Timestamp,
        "uuid" => Text,
        "random" | "pi" => Float64,
        "struct" => structure(a),
        "unnest" => a[0].item()?,
        "coalesce" | "nvl" | "ifnull" => common(&a)?,
        "nvl2" => common(&a[1..])?,
        "nullif" => {
            a[0].comparable(&a[1])?;
            a[0].clone()
        }
        "arrow_cast" => arrow_type(literal(args[1])?)?,
        "arrow_typeof" => Text,
        "concat" => Text,
        "concat_ws" => {
            a[0].text()?;
            Text
        }
        "make_date" => {
            all(&a, Type::integer)?;
            Date
        }
        "date_bin" => {
            a[0].text()?;
            all(&a[1..], Type::temporal)?;
            Timestamp
        }
        "date_part" | "datepart" | "date_trunc" | "datetrunc" => {
            a[0].text()?;
            a[1].temporal()?;
            if matches!(name, "date_part" | "datepart") {
                Int64
            } else {
                Timestamp
            }
        }
        "date_format" | "to_char" => {
            a[0].temporal()?;
            a[1].text()?;
            Text
        }
        "from_unixtime" => {
            a[0].integer()?;
            Timestamp
        }
        n if n.starts_with("to_timestamp") => {
            if n != "to_timestamp" || !a[0].number() {
                a[0].temporal()?;
            }
            all(&a[1..], Type::text)?;
            Timestamp
        }
        n if n.starts_with("json_") || n.starts_with("extract_json") => {
            json_args(&a)?;
            match n {
                "json_get" => Json,
                "json_get_int" | "json_length" => Int64,
                "json_get_float" => Float64,
                "json_get_bool" | "json_contains" => Bool,
                "extract_json" | "extract_json_string" => {
                    a[1].text()?;
                    if n == "extract_json" {
                        Text.list()
                    } else {
                        Text
                    }
                }
                _ => Text,
            }
        }
        "md5" | "digest" | "sha224" | "sha256" | "sha384" | "sha512" | "encode" | "decode" => {
            if name == "decode" {
                a[0].text()?;
            } else {
                a[0].expect(&[Text, Binary])?;
            }
            if a.len() == 2 {
                a[1].text()?;
                if let Ok(alg) = literal(args[1]) {
                    if name == "digest" {
                        ensure!(
                            matches!(alg, "md5" | "sha224" | "sha256" | "sha384" | "sha512"),
                            "Unsupported digest"
                        );
                    } else {
                        ensure!(matches!(alg, "hex" | "base64"), "Unsupported encoding");
                    }
                }
            }
            if matches!(name, "md5" | "encode") {
                Text
            } else {
                Binary
            }
        }
        "octet_length" | "bit_length" => {
            a[0].expect(&[Text, Binary])?;
            Int64
        }
        "chr" | "to_hex" => {
            a[0].integer()?;
            Text
        }
        "ascii" | "length" | "char_length" | "character_length" | "strpos" | "instr"
        | "levenshtein" | "find_in_set" => {
            all(&a, Type::text)?;
            Int64
        }
        "regexp_like" | "starts_with" | "ends_with" => {
            all(&a, Type::text)?;
            Bool
        }
        "regexp_match" => {
            all(&a, Type::text)?;
            Text.list()
        }
        "regexp_replace" | "translate" | "replace" | "lower" | "upper" | "btrim" | "rtrim"
        | "ltrim" | "trim" | "initcap" | "reverse" => {
            all(&a, Type::text)?;
            Text
        }
        "left" | "right" | "repeat" | "substr" | "substring" => {
            a[0].text()?;
            all(&a[1..], Type::integer)?;
            Text
        }
        "lpad" | "rpad" => {
            a[0].text()?;
            a[1].integer()?;
            all(&a[2..], Type::text)?;
            Text
        }
        "split_part" | "substr_index" | "overlay" => {
            all(&a[..2], Type::text)?;
            all(&a[2..], Type::integer)?;
            Text
        }
        "make_array" => common(&a)?.list(),
        "string_to_array" => {
            all(&a, Type::text)?;
            Text.list()
        }
        "range" | "generate_series" if a.iter().any(|t| t == &Date) => {
            ensure!(
                a == [Date, Date, Text] && matches!(args[2], Expr::Interval(_)),
                "Date series require two dates and an interval"
            );
            Date.list()
        }
        "range" | "generate_series" => {
            all(&a, Type::integer)?;
            if let Some(Expr::Value(Literal::Number(step, _))) = args.get(2) {
                ensure!(step.parse::<i64>()? != 0, "range step cannot be zero");
            }
            Int64.list()
        }
        "trim_array" => {
            a[0].item()?;
            a[1].integer()?;
            a[0].clone()
        }
        "array_repeat" | "array_fill" => {
            a[1].integer()?;
            a[0].clone().list()
        }
        "array_prepend" | "array_push_front" => a[1].item()?.common(&a[0])?.list(),
        n if n.starts_with("array_") || matches!(n, "flatten" | "cardinality") => {
            let item = a[0].item()?;
            match n {
                "flatten" => {
                    item.item()?;
                    item
                }
                "array_empty" | "array_length" | "array_ndims" | "cardinality" => {
                    all(&a[1..], Type::integer)?;
                    Int64
                }
                "array_dims" => Int64.list(),
                "array_element" | "array_extract" => {
                    a[1].integer()?;
                    item
                }
                "array_position" | "array_indexof" | "array_positions" | "array_has"
                | "array_contains" => {
                    item.common(&a[1])?;
                    all(&a[2..], Type::integer)?;
                    match n {
                        "array_positions" => Int64.list(),
                        "array_has" | "array_contains" => Bool,
                        _ => Int64,
                    }
                }
                "array_has_all" | "array_has_any" => {
                    item.common(&a[1].item()?)?;
                    Bool
                }
                "array_concat" | "array_cat" | "array_union" | "array_intersect"
                | "array_except" => {
                    for ty in &a {
                        ty.item()?;
                    }
                    common(&a)?
                }
                "array_join" | "array_to_string" => {
                    all(&a[1..], Type::text)?;
                    Text
                }
                "array_resize" => {
                    a[1].integer()?;
                    item.common(a.get(2).unwrap_or(&Null))?.list()
                }
                "array_sort" => {
                    all(&a[1..], Type::text)?;
                    item.comparable(&item)?;
                    a[0].clone()
                }
                "array_slice" => {
                    all(&a[1..], Type::integer)?;
                    a[0].clone()
                }
                _ => {
                    let end = a.len() - usize::from(n.ends_with("_n"));
                    all(&a[end..], Type::integer)?;
                    item.common(&common(&a[1..end])?)?.list()
                }
            }
        }
        "factorial" | "gcd" | "lcm" => {
            all(&a, Type::integer)?;
            Int64
        }
        "isnan" | "iszero" => {
            a[0].numeric()?;
            Bool
        }
        "abs" => {
            a[0].numeric()?;
            a[0].clone()
        }
        "round" | "trunc" => {
            a[0].numeric()?;
            all(&a[1..], Type::integer)?;
            Float64
        }
        _ => {
            all(&a, Type::numeric)?;
            Float64
        }
    })
}
