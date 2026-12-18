use std::{collections::BTreeMap, io::Write, sync::Arc};

use super::types::{Columns, Type};
use anyhow::{Context, Result, bail, ensure};
use arrow::{
    array::{Array, ArrayRef, BinaryArray, ListArray, RecordBatch, StringArray, StructArray},
    datatypes::{DataType, Field, Fields, Schema, TimeUnit},
    json::ReaderBuilder,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use chrono::{DateTime, NaiveDate};
use flate2::write::GzEncoder;
use parquet::{
    arrow::{ArrowWriter, PARQUET_FIELD_ID_META_KEY},
    basic::Compression,
    file::properties::WriterProperties,
};
use serde_json::Value;

pub(super) fn encode(rows: &[Value], format: &Value) -> Result<Vec<u8>> {
    ensure!(
        format["unstructured"] == true || rows.iter().all(Value::is_object),
        "expected event objects"
    );
    let hints = format
        .get("columns")
        .map(|v| serde_json::from_value::<Columns>(v.clone()))
        .transpose()?
        .map(Type::Struct);
    let compression = format
        .get("compression")
        .map(|v| v.as_str().context("invalid compression"))
        .transpose()?;
    match format["type"].as_str() {
        Some("json") => {
            let millis = match format.get("timestamp_format").map(Value::as_str) {
                None | Some(Some("rfc3339")) => false,
                Some(Some("unix_millis")) => true,
                _ => bail!("unsupported JSON timestamp format"),
            };
            let mut out = Vec::new();
            match compression.unwrap_or("uncompressed") {
                "gzip" => {
                    let mut gzip = GzEncoder::new(&mut out, flate2::Compression::default());
                    ndjson(&mut gzip, rows, millis, hints.as_ref())?;
                    gzip.finish()?;
                }
                "uncompressed" => ndjson(&mut out, rows, millis, hints.as_ref())?,
                other => bail!("unsupported JSON compression {other}"),
            }
            Ok(out)
        }
        Some("parquet") => {
            let codec = match compression.unwrap_or("zstd") {
                "zstd" => Compression::ZSTD(Default::default()),
                "snappy" => Compression::SNAPPY,
                "gzip" => Compression::GZIP(Default::default()),
                "lz4" => Compression::LZ4_RAW,
                "uncompressed" => Compression::UNCOMPRESSED,
                other => bail!("unsupported Parquet compression {other}"),
            };
            let target = match &format["row_group_bytes"] {
                Value::Null => 0,
                n => usize::try_from(n.as_u64().context("invalid row_group_bytes")?)?,
            };
            parquet(rows, codec, target, hints.as_ref())
        }
        _ => bail!("expected json or parquet sink format"),
    }
}

fn ndjson(mut out: impl Write, rows: &[Value], millis: bool, hint: Option<&Type>) -> Result<()> {
    for row in rows {
        if millis {
            let mut converted = row.clone();
            timestamps(&mut converted, hint);
            serde_json::to_writer(&mut out, &converted)?;
        } else {
            serde_json::to_writer(&mut out, row)?;
        }
        out.write_all(b"\n")?;
    }
    Ok(())
}

fn timestamps(v: &mut Value, hint: Option<&Type>) {
    match v {
        Value::Array(values) => {
            let item = match hint {
                Some(Type::List(t)) => Some(t.as_ref()),
                _ => hint,
            };
            values.iter_mut().for_each(|v| timestamps(v, item));
        }
        Value::Object(m) => {
            for (k, v) in m {
                let ty = match hint {
                    Some(Type::Struct(fields)) => fields.get(k),
                    _ => hint,
                };
                timestamps(v, ty);
            }
        }
        Value::String(s) if matches!(hint, None | Some(Type::Timestamp)) => {
            if let Ok(t) = DateTime::parse_from_rfc3339(s) {
                *v = t.timestamp_millis().into()
            }
        }
        _ => {}
    }
}

// Infer across the whole roll, including fields missing from the first record.
// Sibling field IDs precede descendants, preserving top-level Iceberg numbering.
fn fields(rows: &[&Value], next: &mut i32, hint: Option<&Type>) -> Result<Fields> {
    let mut columns: BTreeMap<&str, Vec<&Value>> = BTreeMap::new();
    let declared = match hint {
        Some(Type::Struct(map)) => Some(map),
        _ => None,
    };
    if let Some(map) = declared {
        for k in map.keys() {
            columns.entry(k).or_default();
        }
    }
    for row in rows {
        for (key, value) in row.as_object().context("mixed struct column")? {
            let column = columns.entry(key).or_default();
            if !value.is_null() {
                column.push(value);
            }
        }
    }
    ensure!(
        !columns.is_empty(),
        "cannot infer a Parquet schema without fields"
    );
    let first = *next;
    *next += i32::try_from(columns.len())?;
    columns
        .into_iter()
        .zip(first..)
        .map(|((name, values), id)| {
            let ty = infer(&values, next, declared.and_then(|m| m.get(name)))
                .with_context(|| format!("Parquet field {name}"))?;
            Ok(field(name, ty, id))
        })
        .collect::<Result<Vec<_>>>()
        .map(Fields::from)
}

fn field(name: &str, ty: DataType, id: i32) -> Field {
    Field::new(name, ty, true)
        .with_metadata([(PARQUET_FIELD_ID_META_KEY.to_owned(), id.to_string())].into())
}

fn infer(values: &[&Value], next: &mut i32, hint: Option<&Type>) -> Result<DataType> {
    if let Some(ty) = hint
        && !matches!(ty, Type::Json | Type::Null)
    {
        return Ok(match ty {
            Type::Int32 => DataType::Int32,
            Type::Int64 => DataType::Int64,
            Type::Float32 => DataType::Float32,
            Type::Float64 => DataType::Float64,
            Type::Timestamp => DataType::Timestamp(TimeUnit::Microsecond, Some("+00:00".into())),
            Type::Date => DataType::Date32,
            Type::Text => DataType::Utf8,
            Type::Binary => DataType::Binary,
            Type::Bool => DataType::Boolean,
            Type::Struct(_) => DataType::Struct(fields(values, next, hint)?),
            Type::List(item) => list(values, next, Some(item))?,
            _ => unreachable!(),
        });
    }
    Ok(match values.first() {
        None => DataType::Utf8,
        Some(Value::Bool(_)) if values.iter().all(|v| v.is_boolean()) => DataType::Boolean,
        Some(Value::Number(_)) if values.iter().all(|v| v.is_number()) => {
            if values.iter().all(|v| v.is_i64()) {
                DataType::Int64
            } else if values.iter().all(|v| v.is_u64()) {
                DataType::UInt64
            } else {
                ensure!(
                    values.iter().all(|v| v.is_f64()
                        || v.as_f64()
                            .is_some_and(|x| x.abs() <= 9_007_199_254_740_991.0)),
                    "large integer would lose precision as a double"
                );
                DataType::Float64
            }
        }
        Some(Value::String(_)) if values.iter().all(|v| v.is_string()) => {
            if values.iter().all(|v| {
                v.as_str().is_some_and(|s| {
                    s.len() == 10 && NaiveDate::parse_from_str(s, "%Y-%m-%d").is_ok()
                })
            }) {
                DataType::Date32
            } else if values.iter().all(|v| {
                v.as_str()
                    .is_some_and(|s| DateTime::parse_from_rfc3339(s).is_ok())
            }) {
                DataType::Timestamp(TimeUnit::Microsecond, Some("+00:00".into()))
            } else {
                DataType::Utf8
            }
        }
        Some(Value::Object(_)) => DataType::Struct(fields(values, next, None)?),
        Some(Value::Array(_)) if values.iter().all(|v| v.is_array()) => list(values, next, None)?,
        _ => bail!("incompatible JSON types in the same column"),
    })
}

fn list(values: &[&Value], next: &mut i32, hint: Option<&Type>) -> Result<DataType> {
    let items = values
        .iter()
        .flat_map(|v| v.as_array().into_iter().flatten())
        .filter(|v| !v.is_null())
        .collect::<Vec<_>>();
    let id = *next;
    *next += 1;
    Ok(DataType::List(Arc::new(field(
        "element",
        infer(&items, next, hint)?,
        id,
    ))))
}

// Arrow's JSON reader has no binary decoder. Read base64 strings, then
// replace the affected arrays without losing nulls or list offsets.
fn readable(field: &Arc<Field>) -> Arc<Field> {
    let ty = match field.data_type() {
        DataType::Binary => DataType::Utf8,
        DataType::List(item) => DataType::List(readable(item)),
        DataType::Struct(fields) => DataType::Struct(fields.iter().map(readable).collect()),
        _ => return field.clone(),
    };
    Arc::new(field.as_ref().clone().with_data_type(ty))
}

fn decode(data: &ArrayRef, ty: &DataType) -> Result<ArrayRef> {
    if data.data_type() == ty {
        return Ok(data.clone());
    }
    Ok(match ty {
        DataType::Binary => {
            let strings = data
                .as_any()
                .downcast_ref::<StringArray>()
                .context("Expected binary strings")?;
            let items = strings
                .iter()
                .map(|s| s.map(|s| STANDARD.decode(s)).transpose())
                .collect::<Result<Vec<_>, _>>()?;
            Arc::new(BinaryArray::from_iter(items))
        }
        DataType::List(item) => {
            let array = data
                .as_any()
                .downcast_ref::<ListArray>()
                .context("Expected list")?;
            Arc::new(ListArray::try_new(
                item.clone(),
                array.offsets().clone(),
                decode(array.values(), item.data_type())?,
                array.nulls().cloned(),
            )?)
        }
        DataType::Struct(fields) => {
            let array = data
                .as_any()
                .downcast_ref::<StructArray>()
                .context("Expected struct")?;
            Arc::new(StructArray::try_new(
                fields.clone(),
                decode_columns(array.columns(), fields)?,
                array.nulls().cloned(),
            )?)
        }
        _ => bail!("Unexpected Arrow type"),
    })
}

fn decode_columns(columns: &[ArrayRef], fields: &Fields) -> Result<Vec<ArrayRef>> {
    columns
        .iter()
        .zip(fields)
        .map(|(data, field)| decode(data, field.data_type()))
        .collect()
}

fn parquet(
    rows: &[Value],
    codec: Compression,
    target: usize,
    hint: Option<&Type>,
) -> Result<Vec<u8>> {
    let schema = Arc::new(Schema::new(fields(
        &rows.iter().collect::<Vec<_>>(),
        &mut 1,
        hint,
    )?));
    let input = Schema::new(schema.fields().iter().map(readable).collect::<Fields>());
    let mut decoder = ReaderBuilder::new(Arc::new(input)).build_decoder()?;
    let props = WriterProperties::builder().set_compression(codec).build();
    let mut writer = ArrowWriter::try_new(Vec::new(), schema.clone(), Some(props))?;
    for chunk in rows.chunks(1024) {
        decoder.serialize(chunk)?;
        let batch = decoder.flush()?.context("empty Arrow batch")?;
        let batch = RecordBatch::try_new(
            schema.clone(),
            decode_columns(batch.columns(), schema.fields())?,
        )?;
        // row_group_bytes is a target. Estimate the number of rows before
        // encoding, then check the writer's buffered size between slices.
        let stride = if target == 0 {
            chunk.len()
        } else {
            target
                .saturating_mul(chunk.len())
                .checked_div(batch.get_array_memory_size())
                .unwrap_or(1)
                .clamp(1, chunk.len())
        };
        for start in (0..chunk.len()).step_by(stride) {
            writer.write(&batch.slice(start, stride.min(chunk.len() - start)))?;
            if target > 0 && writer.in_progress_size() >= target {
                writer.flush()?;
            }
        }
    }
    Ok(writer.into_inner()?)
}
