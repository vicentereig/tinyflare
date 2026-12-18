//! Iceberg v2, Parquet data. Optional metrics are omitted.
//! Field IDs and the Avro record names for nested structs are part of the format.
use super::{
    Table, partition, text,
    updates::{int, items},
};
use anyhow::{Context, Result, ensure};
use apache_avro::{Reader, Schema, Writer, from_value};
use axum::body::Bytes;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::HashSet;

const ENTRY: &str = r#"{"type":"record","name":"manifest_entry","fields":[
    {"field-id":0,"name":"status","type":"int"},
    {"field-id":1,"name":"snapshot_id","type":["null","long"],"default":null},
    {"field-id":3,"name":"sequence_number","type":["null","long"],"default":null},
    {"field-id":4,"name":"file_sequence_number","type":["null","long"],"default":null},
    {"field-id":2,"name":"data_file","type":{"type":"record","name":"r2","fields":[
        {"field-id":134,"name":"content","type":"int"},
        {"field-id":100,"name":"file_path","type":"string"},
        {"field-id":101,"name":"file_format","type":"string"},
        {"field-id":102,"name":"partition","type":{"type":"record","name":"r102","fields":[]}},
        {"field-id":103,"name":"record_count","type":"long"},
        {"field-id":104,"name":"file_size_in_bytes","type":"long"}
    ]}}
]}"#;

const LIST: &str = r#"{"type":"record","name":"manifest_file","fields":[
    {"field-id":500,"name":"manifest_path","type":"string"},
    {"field-id":501,"name":"manifest_length","type":"long"},
    {"field-id":502,"name":"partition_spec_id","type":"int"},
    {"field-id":517,"name":"content","type":"int"},
    {"field-id":515,"name":"sequence_number","type":"long"},
    {"field-id":516,"name":"min_sequence_number","type":"long"},
    {"field-id":503,"name":"added_snapshot_id","type":"long"},
    {"field-id":504,"name":"added_files_count","type":"int"},
    {"field-id":505,"name":"existing_files_count","type":"int"},
    {"field-id":506,"name":"deleted_files_count","type":"int"},
    {"field-id":512,"name":"added_rows_count","type":"long"},
    {"field-id":513,"name":"existing_rows_count","type":"long"},
    {"field-id":514,"name":"deleted_rows_count","type":"long"}
]}"#;

#[derive(Serialize, Deserialize)]
struct Manifest {
    manifest_path: String,
    manifest_length: i64,
    partition_spec_id: i32,
    content: i32,
    sequence_number: i64,
    min_sequence_number: i64,
    added_snapshot_id: i64,
    added_files_count: i32,
    existing_files_count: i32,
    deleted_files_count: i32,
    added_rows_count: i64,
    existing_rows_count: i64,
    deleted_rows_count: i64,
}

#[derive(Deserialize)]
struct Entry {
    status: i32,
    snapshot_id: Option<i64>,
    sequence_number: Option<i64>,
    file_sequence_number: Option<i64>,
    data_file: DataFile,
}

#[derive(Deserialize)]
struct DataFile {
    content: i32,
    file_format: String,
    file_path: String,
    partition: Value,
    record_count: i64,
    file_size_in_bytes: i64,
}

// An existing file retains its original addition and sequence numbers
// when compaction replaces its manifest but leaves the file unchanged.
pub(super) struct Origin {
    snapshot: i64,
    sequence: i64,
    file_sequence: i64,
}

pub(super) struct File {
    pub origin: Option<Origin>,
    pub path: String,
    pub partition: Value,
    pub rows: i64,
    pub bytes: i64,
    pub spec_id: i32,
}

pub(super) struct Snapshot {
    pub id: i64,
    pub parent: Option<i64>,
    pub sequence: i64,
}

impl Snapshot {
    pub fn manifest(&self, table_schema: &Value, spec: &Value, files: &[File]) -> Result<Vec<u8>> {
        use apache_avro::types::Value as A;
        let mut entry: Value = serde_json::from_str(ENTRY)?;
        entry["fields"][4]["type"]["fields"][3]["type"]["fields"] =
            partition::avro_schema(table_schema, spec)?;
        let schema = Schema::parse_str(&entry.to_string())?;
        let mut writer = Writer::new(&schema, Vec::new());
        writer.add_user_metadata("schema".into(), table_schema.to_string())?;
        writer.add_user_metadata("schema-id".into(), table_schema["schema-id"].to_string())?;
        writer.add_user_metadata("partition-spec".into(), spec["fields"].to_string())?;
        writer.add_user_metadata("partition-spec-id".into(), spec["spec-id"].to_string())?;
        writer.add_user_metadata("format-version".into(), "2")?;
        writer.add_user_metadata("content".into(), "data")?;
        for file in files {
            let record = A::Record(vec![
                ("content".into(), A::Int(0)),
                ("file_path".into(), A::String(file.path.clone())),
                ("file_format".into(), A::String("PARQUET".into())),
                (
                    "partition".into(),
                    partition::record(table_schema, spec, &file.partition)?,
                ),
                ("record_count".into(), A::Long(file.rows)),
                ("file_size_in_bytes".into(), A::Long(file.bytes)),
            ]);
            let existing = file.origin.as_ref();
            let optional = |v: Option<i64>| match v {
                Some(n) => A::Union(1, Box::new(A::Long(n))),
                None => A::Union(0, Box::new(A::Null)),
            };
            writer.append(A::Record(vec![
                ("status".into(), A::Int(i32::from(existing.is_none()))),
                (
                    "snapshot_id".into(),
                    optional(Some(existing.map_or(self.id, |o| o.snapshot))),
                ),
                (
                    "sequence_number".into(),
                    optional(existing.map(|o| o.sequence)),
                ),
                (
                    "file_sequence_number".into(),
                    optional(existing.map(|o| o.file_sequence)),
                ),
                ("data_file".into(), record),
            ]))?;
        }
        Ok(writer.into_inner()?)
    }

    pub fn list(
        &self,
        previous: Option<&[u8]>,
        manifests: Vec<(String, usize, &[File])>,
    ) -> Result<Vec<u8>> {
        let schema = Schema::parse_str(LIST)?;
        let mut writer = Writer::new(&schema, Vec::new());
        writer.add_user_metadata("format-version".into(), "2")?;
        writer.add_user_metadata("snapshot-id".into(), self.id.to_string())?;
        writer.add_user_metadata("sequence-number".into(), self.sequence.to_string())?;
        writer.add_user_metadata(
            "parent-snapshot-id".into(),
            self.parent.map_or_else(|| "null".into(), |v| v.to_string()),
        )?;
        if let Some(bytes) = previous {
            for record in Reader::new(bytes)? {
                // Independent writers can include optional summaries and key metadata.
                let manifest: Manifest = from_value(&record?)?;
                writer.append_ser(manifest)?;
            }
        }
        for (path, size, files) in manifests {
            let existing = files.iter().filter(|f| f.origin.is_some()).count();
            writer.append_ser(Manifest {
                manifest_path: path,
                manifest_length: size.try_into()?,
                partition_spec_id: files.first().context("Empty manifest")?.spec_id,
                content: 0,
                sequence_number: self.sequence,
                min_sequence_number: files
                    .iter()
                    .filter_map(|f| f.origin.as_ref().map(|o| o.sequence))
                    .min()
                    .unwrap_or(self.sequence),
                added_snapshot_id: self.id,
                added_files_count: (files.len() - existing).try_into()?,
                existing_files_count: existing.try_into()?,
                deleted_files_count: 0,
                added_rows_count: files
                    .iter()
                    .filter(|f| f.origin.is_none())
                    .map(|f| f.rows)
                    .sum(),
                existing_rows_count: files
                    .iter()
                    .filter(|f| f.origin.is_some())
                    .map(|f| f.rows)
                    .sum(),
                deleted_rows_count: 0,
            })?;
        }
        Ok(writer.into_inner()?)
    }
}

// Read only manifest membership. Deleted entries can reference already expired data.
pub(super) fn files(
    list: &[u8],
    mut read: impl FnMut(&str) -> Result<Vec<u8>>,
) -> Result<Vec<File>> {
    let mut result = Vec::new();
    let mut paths = HashSet::new();
    for record in Reader::new(list)? {
        let m: Manifest = from_value(&record?)?;
        ensure!(m.content == 0, "Delete manifests are unsupported");
        let bytes = read(&m.manifest_path)?;
        ensure!(
            bytes.len() as i64 == m.manifest_length,
            "Invalid manifest length"
        );
        let entries = Reader::new(bytes.as_slice())?;
        let spec = entries
            .user_metadata()
            .get("partition-spec-id")
            .context("Missing partition spec ID")?;
        ensure!(
            std::str::from_utf8(spec)?.parse::<i32>()? == m.partition_spec_id,
            "Mismatched partition spec"
        );
        let mut counts = [0i64; 3];
        let mut rows = [0i64; 3];
        for entry in entries {
            let entry: Entry = from_value(&entry?)?;
            let f = entry.data_file;
            ensure!(
                matches!(entry.status, 0..=2)
                    && f.content == 0
                    && f.file_format == "PARQUET"
                    && f.record_count >= 0
                    && f.file_size_in_bytes > 0,
                "Invalid data manifest"
            );
            let index = entry.status as usize;
            counts[index] += 1;
            rows[index] = rows[index]
                .checked_add(f.record_count)
                .context("Record count overflow")?;
            if index == 2 {
                continue;
            }
            ensure!(paths.insert(f.file_path.clone()), "Duplicate data file");
            result.push(File {
                origin: Some(Origin {
                    snapshot: entry.snapshot_id.unwrap_or(m.added_snapshot_id),
                    sequence: entry.sequence_number.unwrap_or(m.sequence_number),
                    file_sequence: entry.file_sequence_number.unwrap_or(m.sequence_number),
                }),
                path: f.file_path,
                partition: f.partition,
                rows: f.record_count,
                bytes: f.file_size_in_bytes,
                spec_id: m.partition_spec_id,
            });
        }
        ensure!(
            counts
                == [
                    i64::from(m.existing_files_count),
                    i64::from(m.added_files_count),
                    i64::from(m.deleted_files_count)
                ]
                && rows
                    == [
                        m.existing_rows_count,
                        m.added_rows_count,
                        m.deleted_rows_count
                    ],
            "Invalid manifest counts"
        );
    }
    Ok(result)
}

pub(super) fn scan(
    list: &[u8],
    mut read: impl FnMut(&str) -> Result<Vec<u8>>,
    mut consume: impl FnMut(Vec<u8>, i64) -> Result<()>,
) -> Result<()> {
    for f in files(list, &mut read)? {
        let data = read(&f.path)?;
        ensure!(data.len() as i64 == f.bytes, "Invalid Parquet length");
        consume(data, f.rows)?;
    }
    Ok(())
}

fn compatible(kind: &Value, physical: &arrow::datatypes::DataType) -> bool {
    use arrow::datatypes::{DataType::*, TimeUnit};
    let ty = kind.as_str().or_else(|| kind["type"].as_str());
    match (ty, physical) {
        (Some("boolean"), Boolean)
        | (Some("int"), Int32)
        | (Some("long"), Int32 | Int64)
        | (Some("float"), Float32)
        | (Some("double"), Float32 | Float64)
        | (Some("string"), Utf8 | LargeUtf8 | Utf8View)
        | (Some("binary"), Binary | LargeBinary | BinaryView)
        | (Some("date"), Date32)
        | (Some("time"), Time64(TimeUnit::Microsecond))
        | (Some("timestamp"), Timestamp(TimeUnit::Microsecond, None))
        | (Some("timestamptz"), Timestamp(TimeUnit::Microsecond, Some(_)))
        | (Some("uuid"), FixedSizeBinary(16))
        | (Some("struct"), Struct(_))
        | (Some("map"), Map(_, _))
        | (Some("list"), List(_) | LargeList(_)) => true,
        (Some(t), FixedSizeBinary(n)) => t == format!("fixed[{n}]"),
        (Some(t), Decimal128(p, s)) => t.replace(' ', "") == format!("decimal({p},{s})"),
        _ => false,
    }
}

pub(super) fn validate(table: &Table, m: &Value, s: &Value) -> Result<()> {
    let id = text(m, "table-uuid")?;
    let list = table.read(id, text(s, "manifest-list")?)?;
    let reader = Reader::new(list.as_slice())?;
    for key in ["snapshot-id", "sequence-number"] {
        ensure!(
            reader
                .user_metadata()
                .get(key)
                .is_some_and(|v| v.as_slice() == s[key].to_string().as_bytes()),
            "Mismatched manifest list"
        );
    }
    let files = files(&list, |uri| table.read(id, uri))?;
    let rows = files.iter().try_fold(0i64, |n, f| {
        n.checked_add(f.rows).context("Record count overflow")
    })?;
    for (key, n) in [
        ("total-data-files", files.len() as i64),
        ("total-records", rows),
    ] {
        if let Some(value) = s["summary"].get(key) {
            ensure!(
                value.as_str().and_then(|v| v.parse::<i64>().ok()) == Some(n),
                "Incorrect snapshot totals"
            );
        }
    }
    for f in files {
        let spec = items(m, "partition-specs")?
            .iter()
            .find(|p| p["spec-id"] == f.spec_id)
            .context("Unknown partition spec")?;
        ensure!(
            items(spec, "fields")?.len()
                == f.partition.as_object().context("Invalid partition")?.len(),
            "Incorrect partition arity"
        );
        let data = table.read(id, &f.path)?;
        ensure!(data.len() as i64 == f.bytes, "Invalid Parquet length");
        let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(data))?;
        ensure!(
            reader.metadata().file_metadata().num_rows() == f.rows,
            "Invalid record count"
        );
        let mut ids = HashSet::new();
        for (field, arrow) in reader
            .parquet_schema()
            .root_schema()
            .get_fields()
            .iter()
            .zip(reader.schema().fields())
        {
            let info = field.get_basic_info();
            ensure!(
                info.has_id() && ids.insert(info.id()),
                "Missing or duplicate Parquet field ID"
            );
            let column = items(m, "schemas")?
                .iter()
                .rev()
                .flat_map(|schema| schema["fields"].as_array().into_iter().flatten())
                .find(|f| f["id"] == info.id())
                .context("Unknown Parquet field ID")?;
            ensure!(
                compatible(&column["type"], arrow.data_type()),
                "Incompatible Parquet column type"
            );
        }
        let schema = super::iceberg::current_schema(m)?;
        for field in items(schema, "fields")? {
            ensure!(
                field["required"] != true || ids.contains(&int(field, "id")?),
                "Required field missing in Parquet file"
            );
        }
    }
    Ok(())
}
