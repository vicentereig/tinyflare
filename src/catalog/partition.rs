//! Partition transforms are evaluated before encoding each pipeline data file.
use super::{
    updates::{int, items},
    *,
};
use apache_avro::types::Value as Avro;
use chrono::{DateTime, Datelike, NaiveDate, Utc};
use std::collections::{BTreeMap, HashSet};

pub(super) fn current(m: &Value) -> Result<&Value> {
    items(m, "partition-specs")?
        .iter()
        .find(|s| s["spec-id"] == m["default-spec-id"])
        .context("Missing default partition spec")
}

fn source<'a>(schema: &'a Value, p: &Value) -> Result<&'a Value> {
    items(schema, "fields")?
        .iter()
        .find(|f| f["id"] == p["source-id"])
        .context("Unknown partition source")
}

fn width(t: &str) -> Result<i32> {
    let n = t
        .split_once('[')
        .and_then(|(_, v)| v.strip_suffix(']'))
        .context("Invalid transform")?
        .parse::<i32>()?;
    ensure!(n > 0, "Invalid transform width");
    Ok(n)
}

fn result_type<'a>(schema: &'a Value, p: &Value) -> Result<&'a str> {
    let kind = text(source(schema, p)?, "type")?;
    let t = text(p, "transform")?;
    match t {
        "identity" | "void" => Ok(kind),
        "year" | "month" | "day" if matches!(kind, "date" | "timestamp" | "timestamptz") => {
            Ok("int")
        }
        "hour" if matches!(kind, "timestamp" | "timestamptz") => Ok("int"),
        _ if t.starts_with("truncate[") && matches!(kind, "int" | "long" | "string" | "binary") => {
            width(t)?;
            Ok(kind)
        }
        _ if t.starts_with("bucket[")
            && matches!(
                kind,
                "int"
                    | "long"
                    | "string"
                    | "date"
                    | "timestamp"
                    | "timestamptz"
                    | "binary"
                    | "uuid"
                    | "time"
            ) =>
        {
            width(t)?;
            Ok("int")
        }
        _ => bail!("Invalid partition transform"),
    }
}

pub(super) fn validate(schema: &Value, spec: &Value) -> Result<()> {
    let (mut ids, mut names, mut transforms) = (HashSet::new(), HashSet::new(), HashSet::new());
    for p in items(spec, "fields")? {
        let name = text(p, "name")?;
        let id = int(p, "field-id")?;
        ensure!(
            id >= 1000
                && ids.insert(id)
                && identifier(name)
                && names.insert(name)
                && transforms.insert((int(p, "source-id")?, text(p, "transform")?)),
            "Invalid partition field"
        );
        result_type(schema, p)?;
    }
    Ok(())
}

pub(super) fn add(m: &mut Value, mut spec: Value) -> Result<()> {
    ensure!(spec.is_object(), "Missing partition spec");
    if spec.get("spec-id").is_none() {
        spec["spec-id"] = json!(0);
    }
    let id = int(&spec, "spec-id")?;
    validate(iceberg::current_schema(m)?, &spec)?;
    let prior = items(m, "partition-specs")?;
    ensure!(
        !prior.iter().any(|s| s["spec-id"] == id),
        "Conflict with partition spec ID"
    );
    let mut last = int(m, "last-partition-id")?;
    for p in items(&spec, "fields")? {
        for old in prior {
            if let Some(field) = items(old, "fields")?
                .iter()
                .find(|f| f["field-id"] == p["field-id"])
            {
                ensure!(
                    field["source-id"] == p["source-id"]
                        && (field["transform"] == p["transform"] || p["transform"] == "void"),
                    "Conflicting partition field ID"
                );
            }
        }
        last = last.max(int(p, "field-id")?);
    }
    m["last-partition-id"] = json!(last);
    iceberg::array(m, "partition-specs")?.push(spec);
    Ok(())
}

// Iceberg bucket transforms use MurmurHash3 x86_32, seed 0. Both integer
// widths hash their 64-bit little-endian representation to allow promotion.
fn hash(bytes: &[u8]) -> u32 {
    let mut h = 0u32;
    for chunk in bytes.chunks(4) {
        let mut b = [0; 4];
        b[..chunk.len()].copy_from_slice(chunk);
        h ^= u32::from_le_bytes(b)
            .wrapping_mul(0xcc9e2d51)
            .rotate_left(15)
            .wrapping_mul(0x1b873593);
        if chunk.len() == 4 {
            h = h.rotate_left(13).wrapping_mul(5).wrapping_add(0xe6546b64);
        }
    }
    h ^= bytes.len() as u32;
    h = (h ^ (h >> 16)).wrapping_mul(0x85ebca6b);
    h = (h ^ (h >> 13)).wrapping_mul(0xc2b2ae35);
    (h ^ (h >> 16)) & 0x7fffffff
}

fn transform(v: &Value, kind: &str, t: &str) -> Result<Value> {
    if v.is_null() || t == "void" {
        return Ok(Value::Null);
    }
    let value = if matches!(kind, "date" | "timestamp" | "timestamptz") {
        let raw = v.as_str().context("Expected temporal string")?;
        let ts = if kind == "date" {
            NaiveDate::parse_from_str(raw, "%Y-%m-%d")?
                .and_hms_opt(0, 0, 0)
                .unwrap()
                .and_utc()
        } else {
            raw.parse::<DateTime<Utc>>()?
        };
        let days = ts.timestamp().div_euclid(86400);
        match t {
            "year" => return Ok(json!(ts.year() - 1970)),
            "month" => return Ok(json!((ts.year() - 1970) * 12 + ts.month0() as i32)),
            "day" => return Ok(json!(days)),
            "hour" => return Ok(json!(ts.timestamp().div_euclid(3600))),
            _ if kind == "date" => json!(days),
            _ => json!(ts.timestamp_micros()),
        }
    } else {
        v.clone()
    };
    if t == "identity" {
        return Ok(value);
    }
    let n = width(t)?;
    if t.starts_with("bucket[") {
        let h = if let Some(s) = value.as_str() {
            hash(s.as_bytes())
        } else {
            hash(&value.as_i64().context("Invalid bucket key")?.to_le_bytes())
        };
        return Ok(json!(h as i32 % n));
    }
    if let Some(s) = value.as_str() {
        return Ok(json!(s.chars().take(n as usize).collect::<String>()));
    }
    let i = value.as_i64().context("Invalid truncate key")?;
    Ok(json!(
        i.checked_sub(i.rem_euclid(i64::from(n)))
            .context("Truncate overflow")?
    ))
}

pub(super) fn groups(m: &Value, rows: &[Value]) -> Result<Vec<(Value, Vec<Value>)>> {
    let schema = iceberg::current_schema(m)?;
    let spec = current(m)?;
    let mut groups = BTreeMap::new();
    for row in rows {
        let mut values = json!({});
        for p in items(spec, "fields")? {
            let f = source(schema, p)?;
            values[text(p, "name")?] = transform(
                &row[text(f, "name")?],
                text(f, "type")?,
                text(p, "transform")?,
            )?;
        }
        groups
            .entry(values.to_string())
            .or_insert_with(|| (values, Vec::new()))
            .1
            .push(row.clone());
    }
    Ok(groups.into_values().collect())
}

pub(super) fn avro_schema(schema: &Value, spec: &Value) -> Result<Value> {
    let mut fields = Vec::new();
    for p in items(spec, "fields")? {
        let kind = match result_type(schema, p)? {
            "date" => "int",
            "timestamptz" | "timestamp" | "time" => "long",
            t @ ("string" | "int" | "long" | "boolean" | "float" | "double") => t,
            _ => bail!("Unsupported partition encoding"),
        };
        fields.push(
            json!({"name":p["name"],"field-id":p["field-id"],"type":["null",kind],"default":null}),
        );
    }
    Ok(Value::Array(fields))
}

pub(super) fn record(schema: &Value, spec: &Value, values: &Value) -> Result<Avro> {
    let mut fields = vec![];
    for p in items(spec, "fields")? {
        let name = text(p, "name")?;
        let v = values.get(name).context("Missing partition field")?;
        let field = if v.is_null() {
            Avro::Union(0, Box::new(Avro::Null))
        } else {
            let value = match result_type(schema, p)? {
                "int" | "date" => Avro::Int(v.as_i64().context("Expected int")?.try_into()?),
                "long" | "timestamptz" | "timestamp" | "time" => {
                    Avro::Long(v.as_i64().context("Expected long")?)
                }
                "boolean" => Avro::Boolean(v.as_bool().context("Expected boolean")?),
                "string" => Avro::String(v.as_str().context("Expected string")?.to_owned()),
                "float" => Avro::Float(v.as_f64().context("Expected float")? as f32),
                "double" => Avro::Double(v.as_f64().context("Expected double")?),
                _ => bail!("Unsupported partition value"),
            };
            Avro::Union(1, Box::new(value))
        };
        fields.push((name.to_owned(), field));
    }
    Ok(Avro::Record(fields))
}
