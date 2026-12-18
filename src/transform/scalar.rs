use anyhow::{Context, Result, bail, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use chrono::Utc;
use md5::Md5;
use serde_json::Value;
use sha2::{Digest, Sha224, Sha256, Sha384, Sha512};
use uuid::Uuid;

use super::{Eval, expr, time, types::Type};

pub(super) fn text(v: &Value) -> String {
    v.as_str().map_or_else(|| v.to_string(), str::to_owned)
}

pub(super) fn string(v: &Value) -> Result<&str> {
    v.as_str().context("expected string")
}

pub(super) fn integer(v: &Value) -> Result<i64> {
    if let Some(i) = v.as_i64() {
        return Ok(i);
    }
    Ok(string(v)?.trim().parse()?)
}

pub(super) fn number(v: &Value) -> Result<f64> {
    v.as_f64().context("expected number")
}

pub(super) fn finite(x: f64) -> Result<Value> {
    ensure!(x.is_finite(), "non-finite result");
    Ok(x.into())
}

fn cast_int(v: &Value) -> Result<i64> {
    if let Some(x) = v.as_f64().filter(|_| v.is_f64()) {
        ensure!(
            (i64::MIN as f64..-(i64::MIN as f64)).contains(&x),
            "integer overflow"
        );
        return Ok(x as i64);
    }
    integer(v)
}

pub(super) fn cast(ty: &str) -> Result<Eval> {
    if let Some(inner) = ty.strip_suffix("[]") {
        let convert = cast(inner)?;
        return Ok(Box::new(move |v| {
            let mut out = Vec::new();
            for element in items(v)? {
                out.push(if element.is_null() {
                    Value::Null
                } else {
                    convert(element)?
                });
            }
            Ok(out.into())
        }));
    }
    let fun: fn(&Value) -> Result<Value> = match ty.to_ascii_lowercase().as_str() {
        "bytea" | "binary" => |v| Ok(bytes(string(v)?.as_bytes())),
        "int" | "integer" | "int32" => |v| Ok(i32::try_from(cast_int(v)?)?.into()),
        "bigint" | "int64" => |v| Ok(cast_int(v)?.into()),
        "float" | "float32" | "real" => |v| finite(text(v).trim().parse::<f32>()?.into()),
        "double" | "double precision" | "float64" => |v| finite(text(v).trim().parse()?),
        "boolean" | "bool" => |v| match text(v).to_ascii_lowercase().as_str() {
            "1" | "true" => Ok(true.into()),
            "0" | "false" => Ok(false.into()),
            _ => bail!("invalid boolean"),
        },
        "varchar" | "text" | "char" | "string" | "utf8" => |v| Ok(text(v).into()),
        "date" | "date32" => |v| Ok(time::timestamp(v)?.date_naive().to_string().into()),
        "timestamp" | "timestamp with time zone" | "timestamptz" => {
            |v| Ok(time::format(time::timestamp(v)?))
        }
        "json" => |v| Ok(serde_json::from_str(&text(v))?),
        _ => bail!("unsupported cast type {ty}"),
    };
    Ok(Box::new(fun))
}

pub(super) fn canonical(name: &str) -> String {
    let key = name.to_ascii_lowercase();
    if key == "make_list" {
        "make_array".into()
    } else if key == "string_to_list" {
        "string_to_array".into()
    } else if key == "empty" {
        "array_empty".into()
    } else if let Some(suffix) = key.strip_prefix("list_") {
        format!("array_{suffix}")
    } else {
        key
    }
}

// Resolve both function and arity before reading any events, including for
// expressions in branches that will never be evaluated.
pub(super) fn call(name: &str, args: Vec<Eval>) -> Result<Eval> {
    typed_call(name, args, None)
}

pub(super) fn typed_call(name: &str, args: Vec<Eval>, first: Option<&Type>) -> Result<Eval> {
    let name = canonical(name);
    let apply: fn(&str, &[Value]) -> Result<Value> = match (name.as_str(), args.len()) {
        ("now" | "current_timestamp", 0) => {
            let v = time::format(Utc::now());
            return Ok(Box::new(move |_| Ok(v.clone())));
        }
        ("random", 0) => {
            return Ok(Box::new(|_| {
                let bits = Uuid::new_v4().as_u128() as u64 & ((1 << 53) - 1);
                Ok(((bits as f64) / (1u64 << 53) as f64).into())
            }));
        }
        // JSON inputs and all numeric operators here accept finite numbers only.
        ("nanvl", 2) => return Ok(Box::new(move |row| args[0](row))),
        ("uuid", 0) => return Ok(Box::new(|_| Ok(Uuid::new_v4().to_string().into()))),
        ("pi", 0) => return Ok(Box::new(|_| Ok(std::f64::consts::PI.into()))),
        ("coalesce", 1..) | ("ifnull" | "nvl", 2) => {
            return Ok(Box::new(move |row| {
                for arg in &args {
                    let v = arg(row)?;
                    if !v.is_null() {
                        return Ok(v);
                    }
                }
                Ok(Value::Null)
            }));
        }
        ("nvl2", 3) => {
            return Ok(Box::new(move |row| {
                args[if args[0](row)?.is_null() { 2 } else { 1 }](row)
            }));
        }
        ("nullif", 2) => {
            return Ok(Box::new(move |row| {
                let first = args[0](row)?;
                Ok(if first == args[1](row)? {
                    Value::Null
                } else {
                    first
                })
            }));
        }
        ("date_part" | "datepart" | "date_trunc" | "datetrunc" | "to_char" | "date_format", 2)
        | ("make_date", 3)
        | ("date_bin", 2..=3)
        | ("from_unixtime", 1)
        | (
            "to_timestamp"
            | "to_timestamp_seconds"
            | "to_timestamp_millis"
            | "to_timestamp_micros"
            | "to_timestamp_nanos",
            1..,
        ) => time::apply,
        (
            "json_get" | "json_get_int" | "json_get_float" | "json_get_bool" | "json_get_str"
            | "json_get_json" | "json_contains" | "json_as_text",
            2..,
        )
        | ("json_length", 1..)
        | ("extract_json" | "extract_json_string", 2) => json,
        (
            "abs" | "sqrt" | "cbrt" | "exp" | "ln" | "log10" | "log2" | "ceil" | "ceiling"
            | "floor" | "acos" | "acosh" | "asin" | "asinh" | "atan" | "atanh" | "sin" | "sinh"
            | "cos" | "cosh" | "tan" | "tanh" | "radians" | "degrees" | "signum" | "iszero"
            | "isnan" | "factorial",
            1,
        )
        | ("round" | "trunc" | "log", 1..=2)
        | ("pow" | "power" | "atan2" | "gcd" | "lcm", 2) => math,
        ("md5" | "sha224" | "sha256" | "sha384" | "sha512", 1)
        | ("digest" | "encode" | "decode", 2) => binary,
        ("arrow_cast", 2) | ("arrow_typeof", 1) => arrow,
        ("regexp_like" | "regexp_match", 2..=3) | ("regexp_replace", 3..=4) => regexp,
        ("make_array", 1..) => {
            return Ok(Box::new(move |row| {
                args.iter()
                    .map(|arg| arg(row))
                    .collect::<Result<Vec<_>>>()
                    .map(Value::Array)
            }));
        }
        ("range" | "generate_series", 1..=3) => series,
        ("string_to_array", 2..=3) => split,
        ("array_empty", 1)
        | ("trim_array", 2)
        | ("array_length", 1..=2)
        | ("array_sort", 1..=3)
        | ("array_resize", 2..=3)
        | ("array_repeat" | "array_fill", 2)
        | ("array_position" | "array_indexof", 3)
        | ("array_slice", 4)
        | (
            "array_dims" | "array_ndims" | "array_reverse" | "array_distinct" | "array_pop_front"
            | "array_pop_back" | "flatten" | "cardinality",
            1,
        )
        | (
            "array_append" | "array_push_back" | "array_prepend" | "array_push_front" | "array_has"
            | "array_contains" | "array_has_all" | "array_has_any" | "array_element"
            | "array_extract" | "array_position" | "array_indexof" | "array_positions"
            | "array_union" | "array_except" | "array_intersect" | "array_remove"
            | "array_remove_all",
            2,
        )
        | ("array_to_string" | "array_join", 2..=3)
        | ("array_concat" | "array_cat", 1..)
        | ("array_slice" | "array_replace" | "array_replace_all" | "array_remove_n", 3)
        | ("array_replace_n", 4) => array,
        ("concat" | "struct", 1..) | ("concat_ws", 2..) => combine,
        (
            "ascii" | "chr" | "length" | "char_length" | "character_length" | "bit_length"
            | "octet_length" | "upper" | "lower" | "reverse" | "initcap" | "to_hex",
            1,
        )
        | ("lpad" | "rpad", 2..=3)
        | ("overlay", 3..=4)
        | ("substr_index", 3)
        | (
            "left" | "right" | "repeat" | "levenshtein" | "find_in_set" | "starts_with"
            | "ends_with" | "strpos" | "instr",
            2,
        )
        | ("ltrim" | "rtrim" | "btrim" | "trim", 1..=2)
        | ("substr" | "substring", 2..=3)
        | ("replace" | "split_part" | "translate", 3) => strings,
        _ => bail!(
            "unsupported function or argument count: {name}({} arguments)",
            args.len()
        ),
    };
    if let Some(ty) = first {
        if name == "arrow_typeof" && ty != &Type::Json {
            let kind = ty.arrow_name();
            return Ok(Box::new(move |_| Ok(kind.into())));
        }
        if ty == &Type::Binary
            && matches!(
                name.as_str(),
                "encode"
                    | "md5"
                    | "digest"
                    | "sha224"
                    | "sha256"
                    | "sha384"
                    | "sha512"
                    | "octet_length"
                    | "bit_length"
            )
        {
            return Ok(binary_input(name, args));
        }
    }
    Ok(Box::new(move |row| {
        let values = args.iter().map(|f| f(row)).collect::<Result<Vec<_>>>()?;
        if !matches!(
            name.as_str(),
            "concat" | "concat_ws" | "struct" | "arrow_typeof"
        ) && values.iter().enumerate().any(|(i, v)| {
            v.is_null()
                && !matches!(
                    (name.as_str(), i),
                    (
                        "array_repeat" | "array_fill" | "array_prepend" | "array_push_front",
                        0
                    ) | ("array_append" | "array_push_back", 1)
                        | ("array_resize" | "string_to_array", 2)
                )
        }) {
            return Ok(Value::Null);
        }
        apply(&name, &values).with_context(|| format!("evaluating {name}"))
    }))
}

fn arrow_cast(value: &Value, name: &str) -> Result<Value> {
    use arrow::{
        array::{
            Array, ArrayRef, BooleanArray, Float64Array, Int64Array, StringArray, UInt64Array,
        },
        compute::cast as convert,
        datatypes::DataType,
        util::display::array_value_to_string,
    };
    use std::sync::Arc;
    let kind = super::types::arrow_type(name)?;
    let Ok(target) = name.parse::<DataType>() else {
        return cast(name)?(value);
    };
    if kind == Type::Binary {
        return Ok(bytes(string(value)?.as_bytes()));
    }
    let input: ArrayRef = match value {
        Value::Bool(v) => Arc::new(BooleanArray::from(vec![*v])),
        Value::Number(n) if n.is_i64() => Arc::new(Int64Array::from(vec![n.as_i64()])),
        Value::Number(n) if n.is_u64() => Arc::new(UInt64Array::from(vec![n.as_u64()])),
        Value::Number(n) => Arc::new(Float64Array::from(vec![n.as_f64()])),
        Value::String(s) => Arc::new(StringArray::from(vec![s.as_str()])),
        _ => bail!("Expected scalar Arrow input"),
    };
    let output = convert(input.as_ref(), &target)?;
    ensure!(!output.is_null(0), "Invalid Arrow cast");
    let mut repr = array_value_to_string(output.as_ref(), 0)?;
    match kind {
        Type::Timestamp => {
            if matches!(target, DataType::Timestamp(_, None)) {
                repr.push('Z');
            }
            Ok(repr.into())
        }
        Type::Text | Type::Date => Ok(repr.into()),
        _ => Ok(serde_json::from_str(&repr)?),
    }
}

fn arrow(name: &str, a: &[Value]) -> Result<Value> {
    if name == "arrow_cast" {
        return arrow_cast(&a[0], string(&a[1])?);
    }
    Ok(match &a[0] {
        Value::Null => "Null",
        Value::Bool(_) => "Boolean",
        Value::Number(n) if n.is_i64() => "Int64",
        Value::Number(_) => "Float64",
        Value::String(_) => "Utf8",
        Value::Array(_) => "List",
        Value::Object(_) => "Struct",
    }
    .into())
}

fn combine(name: &str, a: &[Value]) -> Result<Value> {
    if name == "struct" {
        return Ok(Value::Object(
            a.iter()
                .enumerate()
                .map(|(i, v)| (format!("c{i}"), v.clone()))
                .collect(),
        ));
    }
    let (sep, items) = if name == "concat_ws" {
        if a[0].is_null() {
            return Ok(Value::Null);
        }
        (string(&a[0])?, &a[1..])
    } else {
        ("", a)
    };
    Ok(items
        .iter()
        .filter(|v| !v.is_null())
        .map(text)
        .collect::<Vec<_>>()
        .join(sep)
        .into())
}

fn math(name: &str, a: &[Value]) -> Result<Value> {
    let x = number(&a[0])?;
    if name == "abs" && a[0].is_i64() {
        return Ok(integer(&a[0])?
            .checked_abs()
            .context("integer overflow")?
            .into());
    }
    let y = if a.len() == 2 { number(&a[1])? } else { 0.0 };
    finite(match name {
        "abs" => x.abs(),
        "sqrt" => x.sqrt(),
        "cbrt" => x.cbrt(),
        "exp" => x.exp(),
        "ln" => x.ln(),
        "log10" => x.log10(),
        "log2" => x.log2(),
        "log" => {
            if a.len() == 2 {
                y.log(x)
            } else {
                x.log10()
            }
        }
        "ceil" | "ceiling" => x.ceil(),
        "floor" => x.floor(),
        "acos" => x.acos(),
        "acosh" => x.acosh(),
        "asin" => x.asin(),
        "asinh" => x.asinh(),
        "atan" => x.atan(),
        "atanh" => x.atanh(),
        "atan2" => x.atan2(y),
        "sin" => x.sin(),
        "sinh" => x.sinh(),
        "cos" => x.cos(),
        "cosh" => x.cosh(),
        "tan" => x.tan(),
        "tanh" => x.tanh(),
        "degrees" => x.to_degrees(),
        "radians" => x.to_radians(),
        "pow" | "power" => x.powf(y),
        "iszero" => return Ok((x == 0.0).into()),
        "isnan" => return Ok(x.is_nan().into()),
        "signum" => {
            if x == 0.0 {
                0.0
            } else {
                x.signum()
            }
        }
        "round" | "trunc" => {
            ensure!(
                y.fract() == 0.0 && y.abs() <= 308.0,
                "invalid decimal places"
            );
            let scale = 10f64.powi(y as i32);
            let scaled = x * scale;
            (if name == "round" {
                scaled.round()
            } else {
                scaled.trunc()
            }) / scale
        }
        "factorial" => {
            let n = integer(&a[0])?;
            ensure!((0..=20).contains(&n), "factorial out of range");
            return Ok((1..=n).product::<i64>().into());
        }
        "gcd" | "lcm" => {
            let (mut x, mut y) = (
                integer(&a[0])?.unsigned_abs(),
                integer(&a[1])?.unsigned_abs(),
            );
            let pair = (x, y);
            while y != 0 {
                (x, y) = (y, x % y);
            }
            return Ok(if name == "gcd" || x == 0 {
                x
            } else {
                (pair.0 / x).checked_mul(pair.1).context("lcm overflow")?
            }
            .into());
        }
        _ => bail!("unsupported math function"),
    })
}

fn strings(name: &str, a: &[Value]) -> Result<Value> {
    if name == "chr" {
        return Ok(char::from_u32(integer(&a[0])?.try_into()?)
            .context("invalid codepoint")?
            .to_string()
            .into());
    }
    if name == "to_hex" {
        return Ok(format!("{:x}", integer(&a[0])?).into());
    }
    let s = string(&a[0])?;
    let arg = || string(&a[1]);
    Ok(match name {
        "lpad" | "rpad" => {
            let n = integer(&a[1])?.max(0) as usize;
            ensure!(n <= 5_000_000, "Padding too long");
            let fill = a.get(2).map(string).transpose()?.unwrap_or(" ");
            let trimmed = s.chars().take(n).collect::<String>();
            let pad = fill
                .chars()
                .cycle()
                .take(n - trimmed.chars().count())
                .collect::<String>();
            if name == "lpad" {
                (pad + &trimmed).into()
            } else {
                (trimmed + &pad).into()
            }
        }
        "repeat" => {
            let n = integer(&a[1])?.max(0) as usize;
            ensure!(
                s.len().saturating_mul(n) <= 5_000_000,
                "Repetition too long"
            );
            if s.is_empty() {
                "".into()
            } else {
                s.repeat(n).into()
            }
        }
        "overlay" => {
            let insert = arg()?;
            let start = integer(&a[2])?;
            ensure!(start > 0, "Invalid overlay position");
            let start = (start - 1) as usize;
            let count = usize::try_from(
                a.get(3)
                    .map(integer)
                    .transpose()?
                    .unwrap_or(insert.chars().count() as i64),
            )?;
            s.chars()
                .take(start)
                .chain(insert.chars())
                .chain(s.chars().skip(start.saturating_add(count)))
                .collect::<String>()
                .into()
        }
        "find_in_set" => arg()?
            .split(',')
            .position(|v| v == s)
            .map_or(0, |i| i + 1)
            .into(),
        "substr_index" => {
            let delim = arg()?;
            let count = integer(&a[2])?;
            if count == 0 || delim.is_empty() {
                "".into()
            } else if count > 0 {
                s.match_indices(delim)
                    .nth(count as usize - 1)
                    .map_or(s, |(i, _)| &s[..i])
                    .into()
            } else {
                s.rmatch_indices(delim)
                    .nth(count.unsigned_abs() as usize - 1)
                    .map_or(s, |(i, _)| &s[i + delim.len()..])
                    .into()
            }
        }
        "levenshtein" => {
            let other = arg()?;
            ensure!(
                s.len().saturating_mul(other.len()) <= 16_000_000,
                "Distance inputs too large"
            );
            let mut costs = (0..=other.chars().count()).collect::<Vec<_>>();
            for (i, x) in s.chars().enumerate() {
                let mut prev = i;
                costs[0] = i + 1;
                for (j, y) in other.chars().enumerate() {
                    let old = costs[j + 1];
                    costs[j + 1] = (prev + usize::from(x != y)).min(1 + old.min(costs[j]));
                    prev = old;
                }
            }
            costs[costs.len() - 1].into()
        }
        "ascii" => s.chars().next().map_or(0, u32::from).into(),
        "upper" => s.to_uppercase().into(),
        "lower" => s.to_lowercase().into(),
        "length" | "char_length" | "character_length" => s.chars().count().into(),
        "bit_length" => (s.len() * 8).into(),
        "octet_length" => s.len().into(),
        "reverse" => s.chars().rev().collect::<String>().into(),
        "starts_with" => s.starts_with(arg()?).into(),
        "ends_with" => s.ends_with(arg()?).into(),
        "strpos" | "instr" => s
            .find(arg()?)
            .map_or(0, |i| s[..i].chars().count() + 1)
            .into(),
        "replace" => s.replace(arg()?, string(&a[2])?).into(),
        "translate" => {
            let (from, to) = (arg()?, string(&a[2])?);
            s.chars()
                .filter_map(|c| match from.chars().position(|k| k == c) {
                    Some(i) => to.chars().nth(i),
                    None => Some(c),
                })
                .collect::<String>()
                .into()
        }
        "initcap" => {
            let mut initial = true;
            let mut result = String::new();
            for c in s.chars() {
                if initial {
                    result.extend(c.to_uppercase())
                } else {
                    result.extend(c.to_lowercase())
                }
                initial = !c.is_alphanumeric();
            }
            result.into()
        }
        "ltrim" | "rtrim" | "btrim" | "trim" => {
            let chars = a.get(1).map(string).transpose()?.unwrap_or(" ");
            let trim = |c| chars.contains(c);
            match name {
                "ltrim" => s.trim_start_matches(trim),
                "rtrim" => s.trim_end_matches(trim),
                _ => s.trim_matches(trim),
            }
            .into()
        }
        "left" | "right" => {
            let n = integer(&a[1])?;
            let len = s.chars().count();
            let count = if n < 0 {
                len.saturating_sub(n.unsigned_abs() as usize)
            } else {
                len.min(n as usize)
            };
            s.chars()
                .skip(if name == "left" { 0 } else { len - count })
                .take(count)
                .collect::<String>()
                .into()
        }
        "substr" | "substring" => {
            let start = integer(&a[1])?.saturating_sub(1);
            let length = a.get(2).map(integer).transpose()?.unwrap_or(i64::MAX);
            ensure!(length >= 0, "negative substring length");
            s.chars()
                .skip(start.max(0) as usize)
                .take(length.saturating_add(start.min(0)).max(0) as usize)
                .collect::<String>()
                .into()
        }
        "split_part" => {
            let i = integer(&a[2])?;
            ensure!(i != 0, "split_part positions start at 1");
            let pieces: Vec<_> = s.split(arg()?).collect();
            pieces
                .get(index(i, pieces.len()))
                .copied()
                .unwrap_or("")
                .into()
        }
        _ => bail!("unsupported string function"),
    })
}

pub(super) fn regex_flags(flags: &str) -> Result<()> {
    ensure!(
        flags.chars().all(|c| "igmsRU".contains(c)),
        "invalid regexp flags"
    );
    Ok(())
}

fn regexp(name: &str, a: &[Value]) -> Result<Value> {
    let flags = a
        .get(if name == "regexp_replace" { 3 } else { 2 })
        .map(string)
        .transpose()?
        .unwrap_or("");
    regex_flags(flags)?;
    let re = regex::RegexBuilder::new(string(&a[1])?)
        .case_insensitive(flags.contains('i'))
        .multi_line(flags.contains('m'))
        .dot_matches_new_line(flags.contains('s'))
        .crlf(flags.contains('R'))
        .swap_greed(flags.contains('U'))
        .build()?;
    let s = string(&a[0])?;
    Ok(match name {
        "regexp_like" => re.is_match(s).into(),
        "regexp_match" => match re.captures(s) {
            None => Value::Null,
            Some(c) => Value::Array(
                c.iter()
                    .skip(usize::from(c.len() > 1))
                    .map(|m| m.map(|m| m.as_str()).into())
                    .collect(),
            ),
        },
        _ => {
            // SQL replacement strings use backslash-number captures.
            let refs = regex::Regex::new(r"\\{1,2}([0-9]+)")?;
            let replacement = refs.replace_all(string(&a[2])?, |m: &regex::Captures<'_>| {
                format!("${{{}}}", &m[1])
            });
            re.replacen(s, usize::from(!flags.contains('g')), replacement.as_ref())
                .into_owned()
                .into()
        }
    })
}

pub(super) fn bytes(data: &[u8]) -> Value {
    STANDARD.encode(data).into()
}

fn binary_input(name: String, args: Vec<Eval>) -> Eval {
    Box::new(move |row| {
        let values = args.iter().map(|f| f(row)).collect::<Result<Vec<_>>>()?;
        if values.iter().any(Value::is_null) {
            return Ok(Value::Null);
        }
        binary_bytes(&name, &values, &STANDARD.decode(string(&values[0])?)?)
    })
}

fn binary(name: &str, a: &[Value]) -> Result<Value> {
    binary_bytes(name, a, string(&a[0])?.as_bytes())
}

fn binary_bytes(name: &str, a: &[Value], data: &[u8]) -> Result<Value> {
    let algo = if name == "digest" {
        string(&a[1])?
    } else {
        name
    };
    Ok(match algo {
        "octet_length" => data.len().into(),
        "bit_length" => (data.len() * 8).into(),
        "md5" if name == "md5" => hex::encode(Md5::digest(data)).into(),
        "md5" => bytes(&Md5::digest(data)),
        "sha224" => bytes(&Sha224::digest(data)),
        "sha256" => bytes(&Sha256::digest(data)),
        "sha384" => bytes(&Sha384::digest(data)),
        "sha512" => bytes(&Sha512::digest(data)),
        "encode" | "decode" if name == algo => match (algo, string(&a[1])?) {
            ("encode", "base64") => bytes(data),
            ("encode", "hex") => hex::encode(data).into(),
            ("decode", "base64") => bytes(&STANDARD.decode(data)?),
            ("decode", "hex") => bytes(&hex::decode(data)?),
            _ => bail!("unsupported encoding"),
        },
        _ => bail!("unsupported digest"),
    })
}

pub(super) fn json(name: &str, a: &[Value]) -> Result<Value> {
    let parsed;
    let mut node = if let Some(s) = a[0].as_str() {
        parsed = serde_json::from_str::<Value>(s)?;
        &parsed
    } else {
        &a[0]
    };
    if matches!(name, "extract_json" | "extract_json_string") {
        let mut path = string(&a[1])?
            .strip_prefix('$')
            .context("JSONPath must start with $")?;
        let mut nodes = vec![node];
        while !path.is_empty() {
            let key = if let Some(tail) = path.strip_prefix('.') {
                let end = tail.find(['.', '[']).unwrap_or(tail.len());
                path = &tail[end..];
                let key = &tail[..end];
                ensure!(
                    !key.is_empty()
                        && key
                            .chars()
                            .all(|c| c.is_alphanumeric() || "_-*".contains(c)),
                    "unsupported JSONPath key"
                );
                key
            } else {
                let (key, rest) = path
                    .strip_prefix('[')
                    .and_then(|s| s.split_once(']'))
                    .context("unsupported JSONPath syntax")?;
                path = rest;
                ensure!(
                    key == "*" || key.parse::<usize>().is_ok(),
                    "unsupported JSONPath index"
                );
                key
            };
            let mut next = Vec::new();
            for v in nodes {
                if key == "*" {
                    if let Some(items) = v.as_array() {
                        next.extend(items);
                    }
                    if let Some(obj) = v.as_object() {
                        next.extend(obj.values());
                    }
                } else if v.is_array() {
                    if let Some(x) = v.get(key.parse::<usize>()?) {
                        next.push(x);
                    }
                } else if let Some(x) = v.get(key) {
                    next.push(x);
                }
            }
            nodes = next;
        }
        return Ok(if name == "extract_json_string" {
            nodes.first().and_then(|v| v.as_str()).into()
        } else {
            Value::Array(nodes.iter().map(|v| v.to_string().into()).collect())
        });
    }
    for key in &a[1..] {
        let hit = if let Some(i) = key.as_u64() {
            node.get(i as usize)
        } else {
            node.get(string(key)?)
        };
        if name == "json_contains" && hit.is_none() {
            return Ok(false.into());
        }
        node = hit.unwrap_or(&Value::Null);
    }
    Ok(match name {
        "json_contains" => true.into(),
        "json_get_str" => node.as_str().unwrap_or("").into(),
        "json_get_int" => node.as_i64().unwrap_or(0).into(),
        "json_get_float" => node.as_f64().unwrap_or(0.).into(),
        "json_get_bool" => node.as_bool().unwrap_or_default().into(),
        "json_get_json" => node.to_string().into(),
        "json_as_text" if !node.is_null() => text(node).into(),
        "json_length" => match node {
            Value::Object(m) => m.len(),
            Value::Array(v) => v.len(),
            _ => 0,
        }
        .into(),
        _ => node.clone(),
    })
}

fn index(i: i64, len: usize) -> usize {
    if i < 0 {
        len.checked_sub(i.unsigned_abs() as usize)
            .unwrap_or(usize::MAX)
    } else {
        (i as usize).wrapping_sub(1)
    }
}

fn items(v: &Value) -> Result<&Vec<Value>> {
    v.as_array().context("expected array")
}

pub(super) fn sort_options(
    direction: Option<&str>,
    null_order: Option<&str>,
) -> Result<(String, String)> {
    let dir = direction.unwrap_or("ASC").to_ascii_uppercase();
    let nulls = null_order.unwrap_or("NULLS LAST").to_ascii_uppercase();
    ensure!(
        matches!(dir.as_str(), "ASC" | "DESC")
            && matches!(nulls.as_str(), "NULLS FIRST" | "NULLS LAST"),
        "Invalid sort order"
    );
    Ok((dir, nulls))
}

fn repeat_count(count: &Value, item: &Value) -> Result<usize> {
    let n = usize::try_from(integer(count)?)?;
    ensure!(
        n <= 1_000_000 && n.saturating_mul(item.to_string().len()) <= 5_000_000,
        "Array too large"
    );
    Ok(n)
}

const MAX_GENERATED: usize = 100_000;

fn series(name: &str, args: &[Value]) -> Result<Value> {
    let inclusive = name == "generate_series";
    if args.len() == 3 && args[2].is_string() {
        return time::date_series(args, inclusive, MAX_GENERATED);
    }
    let (start, stop, step) = match args {
        [stop] => (0, integer(stop)?, 1),
        [start, stop] => (integer(start)?, integer(stop)?, 1),
        [start, stop, step] => (integer(start)?, integer(stop)?, integer(step)?),
        _ => bail!("invalid range"),
    };
    ensure!(step != 0, "range step cannot be zero");
    let mut current = start;
    let mut values = Vec::new();
    while (inclusive && current == stop)
        || (if step > 0 {
            current < stop
        } else {
            current > stop
        })
    {
        ensure!(values.len() < MAX_GENERATED, "range too large");
        values.push(current.into());
        let Some(next) = current.checked_add(step) else {
            break;
        };
        current = next;
    }
    Ok(Value::Array(values))
}

fn split(_: &str, args: &[Value]) -> Result<Value> {
    let input = string(&args[0])?;
    let delimiter = string(&args[1])?;
    let null = args
        .get(2)
        .filter(|v| !v.is_null())
        .map(string)
        .transpose()?;
    let convert = |part: &str| {
        if Some(part) == null {
            Value::Null
        } else {
            part.into()
        }
    };
    let mut values = Vec::new();
    if delimiter.is_empty() && !input.is_empty() {
        values.push(convert(input));
    } else if !input.is_empty() {
        for part in input.split(delimiter) {
            ensure!(values.len() < MAX_GENERATED, "too many string parts");
            values.push(convert(part));
        }
    }
    Ok(Value::Array(values))
}

fn array(name: &str, a: &[Value]) -> Result<Value> {
    if matches!(name, "array_repeat" | "array_fill") {
        let n = repeat_count(&a[1], &a[0])?;
        return Ok(Value::Array(vec![a[0].clone(); n]));
    }
    let prepend = matches!(name, "array_prepend" | "array_push_front");
    let values = items(&a[usize::from(prepend)])?;
    let len = values.len();
    let other = || items(&a[1]);
    let idx = || Ok::<_, anyhow::Error>(index(integer(&a[1])?, len));
    Ok(match name {
        "array_empty" => i64::from(values.is_empty()).into(),
        "trim_array" => {
            let count = usize::try_from(integer(&a[1])?)?;
            values[..len.saturating_sub(count)].to_vec().into()
        }
        "array_resize" => {
            let fill = a.get(2).unwrap_or(&Value::Null);
            let mut result = values.clone();
            result.resize(repeat_count(&a[1], fill)?, fill.clone());
            result.into()
        }
        "array_sort" => {
            let (dir, nulls) = sort_options(
                a.get(1).map(string).transpose()?,
                a.get(2).map(string).transpose()?,
            )?;
            let mut out = values.clone();
            if let Some(first) = values.iter().find(|v| !v.is_null()) {
                for v in values.iter().filter(|v| !v.is_null()) {
                    expr::compare(first, v)?;
                }
            }
            out.sort_by(|x, y| {
                if x.is_null() || y.is_null() {
                    let cmp = x.is_null().cmp(&y.is_null());
                    if nulls == "NULLS FIRST" {
                        cmp.reverse()
                    } else {
                        cmp
                    }
                } else {
                    let cmp = expr::compare(x, y).unwrap_or(std::cmp::Ordering::Equal);
                    if dir == "DESC" { cmp.reverse() } else { cmp }
                }
            });
            out.into()
        }
        "array_length" | "array_dims" | "array_ndims" | "cardinality" => {
            let mut dims = vec![len];
            let mut level = values;
            while let Some(next) = level.first().and_then(Value::as_array) {
                level = next;
                dims.push(level.len());
            }
            match name {
                "array_length" => dims
                    .get(
                        usize::try_from(a.get(1).map(integer).transpose()?.unwrap_or(1))?
                            .wrapping_sub(1),
                    )
                    .copied()
                    .into(),
                "array_dims" => dims.into(),
                "array_ndims" => dims.len().into(),
                _ => dims
                    .into_iter()
                    .try_fold(1usize, usize::checked_mul)
                    .context("cardinality overflow")?
                    .into(),
            }
        }
        "array_element" | "array_extract" => values.get(idx()?).cloned().unwrap_or(Value::Null),
        "array_has" | "array_contains" => values.contains(&a[1]).into(),
        "array_has_all" => other()?.iter().all(|v| values.contains(v)).into(),
        "array_has_any" => other()?.iter().any(|v| values.contains(v)).into(),
        "array_position" | "array_indexof" => {
            let start = index(a.get(2).map(integer).transpose()?.unwrap_or(1), len);
            values
                .iter()
                .enumerate()
                .skip(start)
                .find(|(_, v)| **v == a[1])
                .map(|(i, _)| i + 1)
                .into()
        }
        "array_positions" => values
            .iter()
            .enumerate()
            .filter_map(|(i, v)| (*v == a[1]).then_some(i + 1))
            .collect::<Vec<_>>()
            .into(),
        "array_slice" => {
            let step = a.get(3).map(integer).transpose()?.unwrap_or(1);
            ensure!(step != 0, "Zero array stride");
            let bound = |i: i64| {
                if i < 0 {
                    (len as i64).saturating_add(i)
                } else {
                    i - 1
                }
            };
            let mut pos = bound(integer(&a[1])?);
            let end = bound(integer(&a[2])?);
            if step > 0 {
                pos = pos.max(0);
            } else {
                pos = pos.min(len as i64 - 1);
            }
            let mut out = Vec::new();
            while (if step > 0 { pos <= end } else { pos >= end })
                && let Some(v) = values.get(pos as usize)
            {
                out.push(v.clone());
                let Some(next) = pos.checked_add(step) else {
                    break;
                };
                pos = next;
            }
            out.into()
        }
        "array_join" | "array_to_string" => {
            let replacement = a.get(2).map(string).transpose()?;
            values
                .iter()
                .filter_map(|v| {
                    if v.is_null() {
                        replacement.map(str::to_owned)
                    } else {
                        Some(text(v))
                    }
                })
                .collect::<Vec<_>>()
                .join(string(&a[1])?)
                .into()
        }
        "array_concat" | "array_cat" | "flatten" => {
            let parts = if name == "flatten" {
                values.as_slice()
            } else {
                a
            };
            let mut out = Vec::new();
            for v in parts {
                out.extend(items(v)?.iter().cloned())
            }
            out.into()
        }
        "array_distinct" | "array_union" | "array_intersect" | "array_except" => {
            let right = if name == "array_distinct" {
                &[][..]
            } else {
                other()?.as_slice()
            };
            let mut out = Vec::new();
            let candidates = values
                .iter()
                .chain(right.iter().filter(|_| name == "array_union"));
            for v in candidates {
                if name == "array_intersect" && !right.contains(v)
                    || name == "array_except" && right.contains(v)
                {
                    continue;
                }
                if !out.contains(v) {
                    out.push(v.clone())
                }
            }
            out.into()
        }
        "array_remove" | "array_remove_n" | "array_remove_all" | "array_replace"
        | "array_replace_n" | "array_replace_all" => {
            let mut count = if name.ends_with("_all") {
                usize::MAX
            } else if name.ends_with("_n") {
                usize::try_from(integer(&a[a.len() - 1])?)?
            } else {
                1
            };
            values
                .iter()
                .filter_map(|v| {
                    if count > 0 && *v == a[1] {
                        count -= 1;
                        if name.starts_with("array_remove") {
                            None
                        } else {
                            Some(a[2].clone())
                        }
                    } else {
                        Some(v.clone())
                    }
                })
                .collect::<Vec<_>>()
                .into()
        }
        _ => {
            let mut out = values.clone();
            match name {
                "array_append" | "array_push_back" => out.push(a[1].clone()),
                "array_prepend" | "array_push_front" => out.insert(0, a[0].clone()),
                "array_reverse" => out.reverse(),
                "array_pop_front" => {
                    if len > 0 {
                        out.remove(0);
                    }
                }
                "array_pop_back" => {
                    out.pop();
                }
                _ => bail!("unsupported array function"),
            }
            out.into()
        }
    })
}
