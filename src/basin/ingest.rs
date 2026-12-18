//! Decode a whole request before persisting it. Only canonical JSON arrays enter
//! the work queue, so replay needs neither a codec nor the original headers.
use super::{Fault, bad, content_type};
use anyhow::{Context, Result, ensure};
use arrow::{
    datatypes::{DataType, Fields},
    json::{LineDelimitedWriter, WriterBuilder},
};
use axum::{body::Bytes, http::HeaderMap};
use base64::{Engine, engine::general_purpose::STANDARD};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde_json::Value;
use std::io::Read;

const MAX_DECODED: usize = 64 * 1024 * 1024;

pub(super) fn decode(
    stream: &Value,
    headers: Option<&HeaderMap>,
    body: &[u8],
) -> Result<Vec<Value>> {
    if let Some(headers) = headers {
        let media = headers
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default()
            .split(';')
            .next()
            .unwrap_or_default()
            .trim()
            .to_ascii_lowercase();
        ensure!(
            headers.get_all("content-type").iter().count() == 1
                && headers.get_all("content-encoding").iter().count() <= 1,
            Fault(
                415,
                "Expected a single media type and at most one encoding".into()
            )
        );
        let encoding = headers
            .get("content-encoding")
            .map(|v| v.to_str())
            .transpose()
            .map_err(|_| Fault(415, "Invalid content encoding".into()))?
            .unwrap_or("identity");
        let mut expanded = vec![];
        let body = if encoding.eq_ignore_ascii_case("gzip") {
            flate2::read::MultiGzDecoder::new(body)
                .take(MAX_DECODED as u64 + 1)
                .read_to_end(&mut expanded)
                .map_err(|_| bad("Invalid gzip request"))?;
            ensure!(
                expanded.len() <= MAX_DECODED,
                Fault(413, "Expanded request too large".into())
            );
            &expanded[..]
        } else {
            ensure!(
                encoding.eq_ignore_ascii_case("identity"),
                Fault(415, "Unsupported content encoding".into())
            );
            body
        };
        if stream["format"]["type"] == "parquet" {
            ensure!(
                matches!(
                    media.as_str(),
                    "application/vnd.apache.parquet"
                        | "application/parquet"
                        | "application/x-parquet"
                        | "application/octet-stream"
                ),
                Fault(415, "Expected a Parquet file".into())
            );
            return parquet(body).map_err(|e| {
                if e.is::<Fault>() {
                    e
                } else {
                    bad("Invalid or unsupported Parquet file").into()
                }
            });
        }
        if matches!(
            media.as_str(),
            "application/x-ndjson" | "application/ndjson"
        ) {
            return lines(body).map_err(|_| bad("Invalid newline-delimited JSON").into());
        }
        if media == "application/json-seq" {
            return sequence(body);
        }
        content_type(headers)?;
        return array(body);
    }
    // Workers always call send(records), including on Parquet streams.
    array(body)
}

fn array(body: &[u8]) -> Result<Vec<Value>> {
    serde_json::from_slice(body).map_err(|_| bad("Expected a JSON array").into())
}

fn lines(body: &[u8]) -> Result<Vec<Value>> {
    body.split(|&v| v == b'\n')
        .filter(|line| !line.trim_ascii().is_empty())
        .map(|line| Ok(serde_json::from_slice(line)?))
        .collect()
}

// Local JSON text sequence framing. Require every terminator, including
// the last one, so truncation cannot turn a numeric event into a shorter one.
fn sequence(body: &[u8]) -> Result<Vec<Value>> {
    let invalid = || bad("Invalid JSON text sequence");
    let records = body.strip_prefix(&[0x1e]).ok_or_else(invalid)?;
    let mut rows = Vec::new();
    for record in records.split(|b| *b == 0x1e) {
        ensure!(
            rows.len() < 1_000_000,
            Fault(413, "Too many JSON records".into())
        );
        let json = record.strip_suffix(b"\n").ok_or_else(invalid)?;
        rows.push(serde_json::from_slice(json).map_err(|_| invalid())?);
    }
    Ok(rows)
}

fn parquet(body: &[u8]) -> Result<Vec<Value>> {
    let source = ParquetRecordBatchReaderBuilder::try_new(Bytes::copy_from_slice(body))?;
    let metadata = source.metadata();
    let mut budget = MAX_DECODED;
    ensure!(
        metadata.file_metadata().num_rows() >= 0,
        "invalid row count"
    );
    ensure!(
        metadata.file_metadata().num_rows() <= 1_000_000
            && metadata
                .row_groups()
                .iter()
                .try_fold(0usize, |sum, g| sum
                    .checked_add(usize::try_from(g.total_byte_size()).ok()?))
                .is_some_and(|size| size <= budget),
        Fault(413, "Expanded Parquet request too large".into())
    );
    let expected = metadata.file_metadata().num_rows() as usize;
    let mut rows = Vec::new();
    for batch in source.with_batch_size(256).build()? {
        let batch = batch?;
        ensure!(
            batch.num_rows() <= expected - rows.len(),
            "invalid row count"
        );
        let mut writer: LineDelimitedWriter<Vec<u8>> = WriterBuilder::new()
            .with_explicit_nulls(true)
            .build(Vec::new());
        writer.write(&batch)?;
        writer.finish()?;
        let data = writer.into_inner();
        budget = budget
            .checked_sub(data.len())
            .ok_or_else(|| Fault(413, "Expanded Parquet request too large".into()))?;
        let records = lines(&data)?;
        ensure!(records.len() == batch.num_rows(), "invalid batch size");
        for mut row in records {
            normalize_fields(&mut row, batch.schema().fields())?;
            rows.push(row);
        }
    }
    ensure!(rows.len() == expected, "incomplete Parquet input");
    Ok(rows)
}

fn normalize_fields(v: &mut Value, fields: &Fields) -> Result<()> {
    for f in fields {
        if let Some(value) = v.get_mut(f.name()) {
            normalize(value, f.data_type())?;
        }
    }
    Ok(())
}

fn normalize(v: &mut Value, ty: &DataType) -> Result<()> {
    if v.is_null() {
        return Ok(());
    }
    match ty {
        DataType::Dictionary(_, data) => normalize(v, data)?,
        DataType::Struct(fields) => normalize_fields(v, fields)?,
        DataType::List(item) | DataType::LargeList(item) | DataType::FixedSizeList(item, _) => {
            for child in v.as_array_mut().context("expected list")? {
                normalize(child, item.data_type())?;
            }
        }
        // Arrow JSON writes binary as hex. Basin represents it as base64.
        DataType::Binary | DataType::LargeBinary | DataType::FixedSizeBinary(_) => {
            *v = STANDARD
                .encode(hex::decode(v.as_str().context("expected binary")?)?)
                .into();
        }
        DataType::Timestamp(_, None) => {
            if let Value::String(s) = v {
                s.push('Z');
            }
        }
        _ => (),
    }
    Ok(())
}
