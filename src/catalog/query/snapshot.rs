//! Resolve a version against retained Iceberg metadata, then follow that version's
//! list. Never use object listings or the table sequence number as a file count.
use anyhow::{Context, Result, bail, ensure};
use arrow::json::writer::{JsonArray, WriterBuilder};
use axum::body::Bytes;
use chrono::{DateTime, NaiveDateTime};
use parquet::arrow::{PARQUET_FIELD_ID_META_KEY, arrow_reader::ParquetRecordBatchReaderBuilder};
use rusqlite::{Connection, params_from_iter, types::Value as Cell};
use serde::Serialize;
use serde_json::Value;
use sqlparser::ast::{Expr, TableVersion, Value as Literal};

use super::super::{Table, iceberg, manifest, text};
use super::{Column, Kind};

#[derive(Default, Serialize)]
pub(super) struct Metrics {
    files_scanned: u64,
    bytes_scanned: usize,
    r2_requests_count: u64,
    #[serde(skip)]
    decoded: usize,
}

fn timestamp(value: &str) -> Result<i64> {
    if let Ok(ms) = value.parse::<i64>() {
        return Ok(ms);
    }
    if let Ok(dt) = DateTime::parse_from_rfc3339(value) {
        return Ok(dt.timestamp_millis());
    }
    Ok(NaiveDateTime::parse_from_str(value, "%Y-%m-%d %H:%M:%S%.f")
        .context("Expected an RFC3339 timestamp or epoch milliseconds")?
        .and_utc()
        .timestamp_millis())
}

fn select<'a>(metadata: &'a Value, version: Option<&TableVersion>) -> Result<Option<&'a Value>> {
    let id = match version {
        None if metadata["current-snapshot-id"].is_null()
            || metadata["current-snapshot-id"] == -1 =>
        {
            return Ok(None);
        }
        None => metadata["current-snapshot-id"]
            .as_i64()
            .context("Missing snapshot ID")?,
        Some(TableVersion::ForSystemTimeAsOf(expr)) => match expr {
            Expr::Value(Literal::Number(n, false)) => n.parse().context("Invalid snapshot ID")?,
            Expr::Value(Literal::SingleQuotedString(s)) | Expr::TypedString { value: s, .. } => {
                let at = timestamp(s)?;
                metadata["snapshot-log"]
                    .as_array()
                    .context("Missing snapshot log")?
                    .iter()
                    .filter_map(|log| {
                        Some((log["timestamp-ms"].as_i64()?, log["snapshot-id"].as_i64()?))
                    })
                    .filter(|(ms, _)| *ms <= at)
                    .max_by_key(|(ms, _)| *ms)
                    .context("No snapshot at requested time")?
                    .1
            }
            _ => bail!("Expected a literal snapshot ID or timestamp"),
        },
    };
    Ok(Some(
        metadata["snapshots"]
            .as_array()
            .context("Missing snapshots")?
            .iter()
            .find(|snap| snap["snapshot-id"] == id)
            .context("Unknown or expired snapshot")?,
    ))
}

fn cell(value: &Value, kind: Kind) -> Result<Cell> {
    Ok(match (value, kind) {
        (Value::Null, _) => Cell::Null,
        (Value::Bool(b), Kind::Boolean) => Cell::Integer(i64::from(*b)),
        (Value::Number(n), Kind::Int32 | Kind::Int64) => {
            Cell::Integer(n.as_i64().context("Invalid integer")?)
        }
        (Value::Number(n), Kind::Float32 | Kind::Float64) => {
            Cell::Real(n.as_f64().context("Invalid float")?)
        }
        (Value::String(s), Kind::Utf8 | Kind::Date32 | Kind::Timestamp) => Cell::Text(s.clone()),
        (Value::Array(_), Kind::List) | (Value::Object(_), Kind::Struct | Kind::Map) => {
            Cell::Text(value.to_string())
        }
        _ => bail!("Parquet value does not match Iceberg schema"),
    })
}

pub(super) fn materialize(
    table: &Table,
    version: Option<&TableVersion>,
    memory: &Connection,
    target: &str,
    metrics: &mut Metrics,
) -> Result<Vec<Column>> {
    let (id, _, location) = table.lookup()?.context("Unknown table")?;
    let metadata = table
        .load(&id, &location)
        .context("Cannot load table metadata")?;
    metrics.r2_requests_count += 1;
    let snapshot = select(&metadata, version)?;
    let schema = match (snapshot, version) {
        (Some(s), Some(_)) if !s["schema-id"].is_null() => metadata["schemas"]
            .as_array()
            .context("Missing schemas")?
            .iter()
            .find(|v| v["schema-id"] == s["schema-id"])
            .context("Missing snapshot schema")?,
        _ => iceberg::current_schema(&metadata)?,
    };
    let fields = schema["fields"].as_array().context("Missing fields")?;
    let mut columns = Vec::new();
    for field in fields {
        let ty = &field["type"];
        let kind = match ty.as_str().or_else(|| ty["type"].as_str()) {
            Some("long") => Kind::Int64,
            Some("int") => Kind::Int32,
            Some("float") => Kind::Float32,
            Some("double") => Kind::Float64,
            Some("boolean") => Kind::Boolean,
            Some("string") => Kind::Utf8,
            Some("date") => Kind::Date32,
            Some("timestamp" | "timestamptz") => Kind::Timestamp,
            Some("struct") => Kind::Struct,
            Some("map") => Kind::Map,
            Some("list") => Kind::List,
            _ => bail!("Unsupported Iceberg type {ty}"),
        };
        columns.push(Column {
            name: text(field, "name")?.to_owned(),
            kind,
        });
    }
    // A sink with inferred fields can have an empty schema until its first roll.
    let names = (0..fields.len().max(1))
        .map(|i| format!("c{i}"))
        .collect::<Vec<_>>()
        .join(",");
    memory.execute(&format!("CREATE TABLE {target}({names})"), [])?;
    let Some(snap) = snapshot else {
        return Ok(columns);
    };
    ensure!(!fields.is_empty(), "Missing snapshot fields");
    let list = table
        .read(&id, text(snap, "manifest-list")?)
        .context("Cannot read snapshot manifest list")?;
    metrics.r2_requests_count += 1;
    let reader = apache_avro::Reader::new(list.as_slice())?;
    for key in ["snapshot-id", "sequence-number"] {
        ensure!(
            reader
                .user_metadata()
                .get(key)
                .is_some_and(|v| v.as_slice() == snap[key].to_string().as_bytes()),
            "Mismatched snapshot manifest list"
        );
    }
    let params = vec!["?"; fields.len()].join(",");
    let mut insert = memory.prepare(&format!("INSERT INTO {target} VALUES({params})"))?;
    let before = metrics.files_scanned;
    let mut records = 0i64;
    let mut reads = 0;
    manifest::scan(
        &list,
        |path| {
            reads += 1;
            table
                .read(&id, path)
                .context("Cannot read committed snapshot object")
        },
        |data, count| {
            metrics.files_scanned += 1;
            metrics.bytes_scanned += data.len();
            ensure!(
                metrics.bytes_scanned <= 128 << 20,
                "Query scan budget exceeded"
            );
            let builder = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(data))?;
            // Field IDs survive renames and reordering. Missing optional columns
            // in older files project as null, even after reusing a dropped name.
            let mut keys = Vec::new();
            for field in fields {
                let id = field["id"]
                    .as_i64()
                    .context("Missing field ID")?
                    .to_string();
                let key = builder
                    .schema()
                    .fields()
                    .iter()
                    .find(|f| f.metadata().get(PARQUET_FIELD_ID_META_KEY) == Some(&id))
                    .map(|f| f.name().clone());
                ensure!(
                    key.is_some() || field["required"] != true,
                    "Missing required field"
                );
                keys.push(key);
            }
            let start = records;
            for batch in builder.build()? {
                let batch = batch?;
                metrics.decoded += batch.get_array_memory_size();
                ensure!(metrics.decoded <= 256 << 20, "Query memory budget exceeded");
                let mut writer = WriterBuilder::new()
                    .with_explicit_nulls(true)
                    .build::<_, JsonArray>(Vec::new());
                writer.write(&batch)?;
                writer.finish()?;
                for row in serde_json::from_slice::<Vec<Value>>(&writer.into_inner())? {
                    let values = columns
                        .iter()
                        .zip(&keys)
                        .map(|(column, key)| {
                            cell(key.as_ref().map_or(&Value::Null, |k| &row[k]), column.kind)
                        })
                        .collect::<Result<Vec<_>>>()?;
                    insert.execute(params_from_iter(values))?;
                    records += 1;
                }
            }
            ensure!(records - start == count, "Damaged Parquet file");
            Ok(())
        },
    )?;
    metrics.r2_requests_count += reads;
    for (key, n) in [
        ("total-data-files", metrics.files_scanned - before),
        ("total-records", records as u64),
    ] {
        if let Some(expected) = snap["summary"].get(key) {
            ensure!(
                expected.as_str().and_then(|s| s.parse::<u64>().ok()) == Some(n),
                "Incomplete snapshot"
            );
        }
    }
    Ok(columns)
}
