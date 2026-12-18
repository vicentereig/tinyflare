use super::{bad, field};
use anyhow::{Result, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use chrono::{DateTime, SecondsFormat};
use serde_json::{Value, json};
use std::collections::BTreeSet;

pub(super) fn keys(value: &Value, allowed: &[&str]) -> Result<()> {
    ensure!(
        value
            .as_object()
            .is_some_and(|object| object.keys().all(|k| allowed.contains(&k.as_str()))),
        bad("Invalid object or unsupported field")
    );
    Ok(())
}

pub(super) fn check(schema: &Value) -> Result<()> {
    keys(schema, &["fields", "inferred"])?;
    ensure!(
        schema
            .get("inferred")
            .is_none_or(|v| v.is_null() || v.is_boolean()),
        bad("Invalid inferred flag")
    );
    if let Some(fields) = schema.get("fields") {
        check_fields(fields)?;
    }
    Ok(())
}

fn check_fields(fields: &Value) -> Result<()> {
    let mut names = BTreeSet::new();
    let mut columns = BTreeSet::new();
    for spec in fields
        .as_array()
        .ok_or_else(|| bad("Expected schema fields"))?
    {
        let name = field(spec, "name")?;
        let column = spec["sql_name"].as_str().unwrap_or(name);
        ensure!(
            names.insert(name) && columns.insert(column.to_lowercase()),
            bad("Duplicate schema field")
        );
        check_type(spec)?;
    }
    Ok(())
}

fn check_type(spec: &Value) -> Result<()> {
    keys(
        spec,
        &[
            "name",
            "type",
            "required",
            "metadata_key",
            "sql_name",
            "unit",
            "items",
            "fields",
        ],
    )?;
    for key in ["name", "sql_name"] {
        if spec.get(key).is_some() {
            field(spec, key)?;
        }
    }
    ensure!(
        spec.get("required").is_none_or(Value::is_boolean)
            && (spec["metadata_key"].is_null() || spec["metadata_key"].is_string()),
        bad("Invalid field attributes")
    );
    let kind = field(spec, "type")?;
    ensure!(
        (spec.get("fields").is_none() || kind == "struct")
            && (spec.get("items").is_none() || kind == "list")
            && (spec.get("unit").is_none() || kind == "timestamp"),
        bad("Unexpected type attributes")
    );
    match kind {
        "int32" | "int64" | "float32" | "float64" | "string" | "bool" | "binary" | "json" => (),
        "timestamp" => ensure!(
            spec.get("unit").is_none()
                || matches!(
                    spec["unit"].as_str(),
                    Some("second" | "millisecond" | "microsecond" | "nanosecond")
                ),
            bad("Invalid timestamp unit")
        ),
        "list" => check_type(&spec["items"])?,
        "struct" => check_fields(&spec["fields"])?,
        _ => return Err(bad("Unknown field type").into()),
    }
    Ok(())
}

// The HTTP request has already been accepted. A mismatch drops only this event.
pub(super) fn project(row: &Value, schema: &Value, source: bool, millis: bool) -> Option<Value> {
    let Some(fields) = schema["fields"].as_array().filter(|v| !v.is_empty()) else {
        return Some(if source {
            json!({"value":row})
        } else {
            row.clone()
        });
    };
    let mut result = serde_json::Map::new();
    let obj = row.as_object()?;
    for spec in fields {
        let name = spec["name"].as_str()?;
        let sql_name = spec["sql_name"].as_str().unwrap_or(name);
        let (input, output) = if source {
            (name, sql_name)
        } else {
            (sql_name, name)
        };
        let value = obj.get(input).unwrap_or(&Value::Null);
        result.insert(output.to_owned(), convert(value, spec, source, millis)?);
    }
    Some(Value::Object(result))
}

fn convert(v: &Value, spec: &Value, source: bool, millis: bool) -> Option<Value> {
    if v.is_null() {
        return (spec["required"] != true).then_some(Value::Null);
    }
    let valid = match spec["type"].as_str()? {
        "int32" => i32::try_from(v.as_i64()?).is_ok(),
        "int64" => v.is_i64(),
        "float32" => {
            let number = v.as_f64()? as f32;
            return number.is_finite().then(|| number.into());
        }
        "float64" => return Some(v.as_f64()?.into()),
        "string" => v.is_string(),
        "bool" => v.is_boolean(),
        "binary" => STANDARD.decode(v.as_str()?).is_ok(),
        "timestamp" => {
            let instant = if let Some(n) = v.as_i64() {
                match spec["unit"]
                    .as_str()
                    .unwrap_or(if millis { "millisecond" } else { "second" })
                {
                    "second" => DateTime::from_timestamp(n, 0)?,
                    "millisecond" => DateTime::from_timestamp_millis(n)?,
                    "microsecond" => DateTime::from_timestamp_micros(n)?,
                    "nanosecond" => DateTime::from_timestamp_nanos(n),
                    _ => return None,
                }
            } else {
                DateTime::parse_from_rfc3339(v.as_str()?).ok()?.to_utc()
            };
            return Some(instant.to_rfc3339_opts(SecondsFormat::AutoSi, true).into());
        }
        "json" => true,
        "struct" => return project(v, spec, source, millis),
        "list" => {
            return Some(Value::Array(
                v.as_array()?
                    .iter()
                    .map(|item| convert(item, &spec["items"], source, millis))
                    .collect::<Option<_>>()?,
            ));
        }
        _ => false,
    };
    valid.then(|| v.clone())
}
