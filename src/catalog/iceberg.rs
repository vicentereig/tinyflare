use std::{collections::HashMap, sync::Arc};

use anyhow::{Context, Result, bail, ensure};
use arrow::{
    datatypes::{DataType, Field, Fields, Schema, TimeUnit},
    json::ReaderBuilder,
};
use axum::body::Bytes;
use parquet::{
    arrow::{
        ArrowWriter, PARQUET_FIELD_ID_META_KEY, arrow_reader::ParquetRecordBatchReaderBuilder,
    },
    file::properties::WriterProperties,
};
use serde_json::{Value, json};
use uuid::Uuid;

use super::{
    Table,
    manifest::{self, File, Snapshot},
    partition, text,
    updates::{int, items},
};

// Without declared fields the first output batch adds columns to the empty
// initial schema. IDs never depend on later batch order.
pub(super) fn initial(sink: &Value, id: &str, location: &str, now: i64) -> Result<Value> {
    let mut fields = Vec::new();
    if let Some(specs) = sink["schema"]["fields"].as_array() {
        for spec in specs {
            let kind = match text(spec, "type")? {
                "int32" => "int",
                "int64" => "long",
                "float32" => "float",
                "float64" => "double",
                "bool" => "boolean",
                "string" => "string",
                other => bail!("Unsupported Iceberg type {other}"),
            };
            fields.push(json!({"id":fields.len()+1,"name":text(spec,"name")?,
                "type":kind,"required":spec["required"]==true}));
        }
    }
    Ok(json!({
        "format-version":2,"table-uuid":id,"location":location,"last-sequence-number":0,
        "last-updated-ms":now,"last-column-id":fields.len(),"current-schema-id":0,
        "schemas":[{"type":"struct","schema-id":0,"fields":fields}],
        "partition-specs":[{"spec-id":0,"fields":[]}],"default-spec-id":0,"last-partition-id":999,
        "sort-orders":[{"order-id":0,"fields":[]}],"default-sort-order-id":0,
        "properties":{"write.format.default":"parquet",
            "write.parquet.compression-codec":sink["format"]["compression"].as_str().unwrap_or("zstd")},
        "snapshots":[],"snapshot-log":[],"metadata-log":[],"refs":{}
    }))
}

pub(super) fn current_schema(metadata: &Value) -> Result<&Value> {
    metadata["schemas"]
        .as_array()
        .context("Missing schemas")?
        .iter()
        .find(|s| s["schema-id"] == metadata["current-schema-id"])
        .context("Missing current schema")
}

pub(super) fn array<'a>(metadata: &'a mut Value, key: &str) -> Result<&'a mut Vec<Value>> {
    metadata[key]
        .as_array_mut()
        .with_context(|| format!("Invalid {key}"))
}

fn field_id(field: &Field, last: &mut i32) -> Result<i32> {
    let id = field
        .metadata()
        .get(PARQUET_FIELD_ID_META_KEY)
        .context("Missing Parquet field ID")?
        .parse::<i32>()?;
    *last = (*last).max(id);
    Ok(id)
}

fn infer_type(data_type: &DataType, last: &mut i32) -> Result<Value> {
    Ok(match data_type {
        DataType::Int32 => json!("int"),
        DataType::Int64 => json!("long"),
        DataType::Float32 => json!("float"),
        DataType::Float64 => json!("double"),
        DataType::Boolean => json!("boolean"),
        DataType::Utf8 => json!("string"),
        DataType::Date32 => json!("date"),
        DataType::Timestamp(TimeUnit::Microsecond, Some(_)) => json!("timestamptz"),
        DataType::Struct(fields) => infer(fields, last)?,
        DataType::List(item) => json!({"type":"list","element-id":field_id(item,last)?,
            "element-required":!item.is_nullable(),"element":infer_type(item.data_type(),last)?}),
        other => bail!("Unsupported Iceberg field type {other}"),
    })
}

fn infer(columns: &Fields, last: &mut i32) -> Result<Value> {
    let mut fields = Vec::new();
    for field in columns {
        fields.push(json!({"id":field_id(field,last)?,"name":field.name(),
            "type":infer_type(field.data_type(),last)?,"required":!field.is_nullable()}));
    }
    ensure!(!fields.is_empty(), "Cannot infer an empty row");
    Ok(json!({"type":"struct","fields":fields}))
}

fn arrow_schema(schema: &Value) -> Result<Arc<Schema>> {
    let mut fields = Vec::new();
    for f in schema["fields"].as_array().context("Invalid fields")? {
        let kind = match text(f, "type")? {
            "int" => DataType::Int32,
            "long" => DataType::Int64,
            "float" => DataType::Float32,
            "double" => DataType::Float64,
            "boolean" => DataType::Boolean,
            "string" => DataType::Utf8,
            "date" => DataType::Date32,
            "timestamptz" => DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            _ => bail!("Unsupported Iceberg field type"),
        };
        fields.push(
            Field::new(text(f, "name")?, kind, f["required"] != true).with_metadata(HashMap::from(
                [(PARQUET_FIELD_ID_META_KEY.to_owned(), f["id"].to_string())],
            )),
        );
    }
    Ok(Arc::new(Schema::new(fields)))
}

fn parquet(metadata: &mut Value, rows: &[Value], format: &Value) -> Result<Bytes> {
    let data = Bytes::from(crate::transform::encode(rows, format)?);
    let source = ParquetRecordBatchReaderBuilder::try_new(data.clone())?;
    let mut last = 0;
    let mut schema = infer(source.schema().fields(), &mut last)?;
    if current_schema(metadata)?["fields"] == json!([]) {
        ensure!(
            items(metadata, "schemas")?.len() == 1 && metadata["last-column-id"] == 0,
            "Empty evolved schema requires explicit fields"
        );
        schema["schema-id"] = json!(1);
        metadata["current-schema-id"] = json!(1);
        metadata["last-column-id"] = json!(last);
        array(metadata, "schemas")?.push(schema);
        return Ok(data);
    }
    if current_schema(metadata)?["fields"] == schema["fields"] {
        return Ok(data);
    }
    let target = arrow_schema(current_schema(metadata)?)?;
    ensure!(
        source
            .schema()
            .fields()
            .iter()
            .all(|f| target.index_of(f.name()).is_ok()),
        "New fields require schema evolution"
    );
    // A declared schema may assign different IDs, nullability or numeric widths.
    // Re-encode the original JSON to preserve timestamp-shaped string literals.
    for f in target.fields() {
        for value in rows.iter().map(|row| &row[f.name()]) {
            let valid = if value.is_null() {
                f.is_nullable()
            } else {
                match f.data_type() {
                    DataType::Int32 | DataType::Int64 => value.is_i64(),
                    DataType::Float32 | DataType::Float64 => value.is_number(),
                    DataType::Boolean => value.is_boolean(),
                    _ => value.is_string(),
                }
            };
            ensure!(valid, "Type changed for {}", f.name());
        }
    }
    let groups = source
        .metadata()
        .row_groups()
        .iter()
        .map(|g| g.num_rows() as usize)
        .collect::<Vec<_>>();
    let compression = source
        .metadata()
        .row_groups()
        .first()
        .context("Empty Parquet")?
        .column(0)
        .compression();
    let props = WriterProperties::builder()
        .set_compression(compression)
        .build();
    let mut decoder = ReaderBuilder::new(target.clone())
        .with_strict_mode(true)
        .build_decoder()?;
    let mut writer = ArrowWriter::try_new(Vec::new(), target, Some(props))?;
    let mut start = 0;
    for size in groups {
        for chunk in rows[start..start + size].chunks(1024) {
            decoder.serialize(chunk)?;
            writer.write(&decoder.flush()?.context("Missing records")?)?;
        }
        start += size;
        writer.flush()?;
    }
    Ok(writer.into_inner()?.into())
}

pub(super) fn current_list(table: &Table, id: &str, metadata: &Value) -> Result<Option<Vec<u8>>> {
    if metadata["current-snapshot-id"].is_null() {
        return Ok(None);
    }
    let snapshot = metadata["snapshots"]
        .as_array()
        .context("Missing snapshots")?
        .iter()
        .find(|s| s["snapshot-id"] == metadata["current-snapshot-id"])
        .context("Missing current snapshot")?;
    Ok(Some(table.read(id, text(snapshot, "manifest-list")?)?))
}

pub(super) fn commit(
    table: &Table,
    id: &str,
    previous: &str,
    format: &Value,
    rows: &[Value],
    now: i64,
) -> Result<String> {
    let mut metadata = table.load(id, previous)?;
    let mut files = Vec::new();
    for (partition, rows) in partition::groups(&metadata, rows)? {
        let data = parquet(&mut metadata, &rows, format)?;
        let path = format!("{}/data/{}.parquet", table.root(id), Uuid::new_v4());
        table.put(id, &path, &data, now)?;
        files.push(File {
            origin: None,
            path,
            rows: rows.len().try_into()?,
            partition,
            bytes: data.len().try_into()?,
            spec_id: int(partition::current(&metadata)?, "spec-id")?,
        });
    }
    snapshot(table, &mut metadata, &files, false, now)?;
    write_metadata(table, &mut metadata, Some(previous), now)
}

pub(super) fn snapshot(
    table: &Table,
    m: &mut Value,
    files: &[File],
    replace: bool,
    now: i64,
) -> Result<()> {
    let id = text(m, "table-uuid")?;
    let previous = current_list(table, id, m)?;
    let sequence = m["last-sequence-number"]
        .as_i64()
        .and_then(|v| v.checked_add(1))
        .context("Sequence overflow")?;
    let mut snapshot_id = sequence;
    while items(m, "snapshots")?
        .iter()
        .any(|s| s["snapshot-id"] == snapshot_id)
    {
        snapshot_id = snapshot_id.checked_add(1).context("Snapshot ID overflow")?;
    }
    let snapshot = Snapshot {
        id: snapshot_id,
        parent: m["current-snapshot-id"].as_i64(),
        sequence,
    };
    let root = table.root(id);
    let attempt = Uuid::new_v4();
    let list_uri = format!("{root}/metadata/snap-{snapshot_id}-{attempt}.avro");
    let mut manifests = Vec::new();
    for (index, group) in files.chunk_by(|a, b| a.spec_id == b.spec_id).enumerate() {
        let spec = items(m, "partition-specs")?
            .iter()
            .find(|p| p["spec-id"] == group[0].spec_id)
            .context("Unknown partition spec")?;
        let schema = items(m, "schemas")?
            .iter()
            .rev()
            .find(|s| partition::validate(s, spec).is_ok())
            .context("Missing partition source schema")?;
        let uri = format!("{root}/metadata/{attempt}-m{index}.avro");
        let bytes = snapshot.manifest(schema, spec, group)?;
        table.put(id, &uri, &bytes, now)?;
        manifests.push((uri, bytes.len(), group));
    }
    let list = snapshot.list(if replace { None } else { previous.as_deref() }, manifests)?;
    let prior = if let Some(bytes) = previous {
        manifest::files(&bytes, |p| table.read(id, p))?
    } else {
        vec![]
    };
    let rows = files.iter().map(|f| f.rows).sum::<i64>();
    let new_files = files.iter().filter(|f| f.origin.is_none());
    let added = new_files.clone().map(|f| f.bytes).sum::<i64>();
    let added_rows = new_files.clone().map(|f| f.rows).sum::<i64>();
    let added_files = new_files.count();
    let total = if replace {
        rows
    } else {
        prior.iter().try_fold(rows, |n, f| {
            n.checked_add(f.rows).context("Record count overflow")
        })?
    };
    let count = files.len() + if replace { 0 } else { prior.len() };
    let mut entry = json!({"snapshot-id":snapshot.id,"sequence-number":sequence,"timestamp-ms":now,
        "manifest-list":list_uri,"schema-id":m["current-schema-id"],
        "summary":{"operation":if replace{"replace"}else{"append"},"added-data-files":added_files.to_string(),"added-records":added_rows.to_string(),
            "added-files-size":added.to_string(),"total-data-files":count.to_string(),
            "total-records":total.to_string()}});
    if replace {
        entry["summary"]["deleted-data-files"] =
            json!((prior.len() - (files.len() - added_files)).to_string());
        entry["summary"]["deleted-records"] = json!(added_rows.to_string());
    }
    if let Some(parent) = snapshot.parent {
        entry["parent-snapshot-id"] = json!(parent);
    }
    table.put(id, &list_uri, &list, now)?;
    array(m, "snapshots")?.push(entry);
    array(m, "snapshot-log")?.push(json!({"timestamp-ms":now,"snapshot-id":snapshot.id}));
    m["current-snapshot-id"] = json!(snapshot.id);
    m["last-sequence-number"] = json!(sequence);
    if !m["refs"]["main"].is_object() {
        m["refs"]["main"] = json!({"type":"branch"});
    }
    m["refs"]["main"]["snapshot-id"] = json!(snapshot.id);
    Ok(())
}

pub(super) fn write_metadata(
    table: &Table,
    m: &mut Value,
    previous: Option<&str>,
    now: i64,
) -> Result<String> {
    if let Some(uri) = previous {
        let updated = m["last-updated-ms"].clone();
        array(m, "metadata-log")?.push(json!({"timestamp-ms":updated,"metadata-file":uri}));
    }
    let version = items(m, "metadata-log")?.len();
    m["last-updated-ms"] = json!(now);
    let id = text(m, "table-uuid")?;
    let uri = format!(
        "{}/metadata/{version:05}-{}.metadata.json",
        table.root(id),
        Uuid::new_v4()
    );
    table.put(id, &uri, &serde_json::to_vec(m)?, now)?;
    Ok(uri)
}
