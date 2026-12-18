use super::{
    Fault, bad, field,
    schema::{self, keys},
};
use anyhow::{Result, ensure};
use serde_json::{Value, json};
use std::collections::BTreeSet;

pub(super) fn stream(doc: &mut Value, input: &Value, create: bool) -> Result<()> {
    if create {
        keys(
            input,
            &["name", "schema", "format", "http", "worker_binding"],
        )?;
        if let Some(schema) = input.get("schema") {
            schema::check(schema)?;
            doc["schema"] = schema.clone();
        }
        doc["format"] = input
            .get("format")
            .cloned()
            .unwrap_or_else(|| json!({"type":"json"}));
        format(&doc["format"], false, false)?;
        doc["http"] = json!({"enabled":true,"authentication":false});
        doc["worker_binding"] = json!({"enabled":true});
    } else {
        keys(input, &["http", "worker_binding"])?;
        ensure!(
            input.get("http").is_some() || input.get("worker_binding").is_some(),
            bad("Expected stream settings")
        );
    }
    if let Some(http) = input.get("http") {
        keys(http, &["enabled", "authentication", "cors"])?;
        ensure!(
            http["enabled"].is_boolean() && http["authentication"].is_boolean(),
            bad("Invalid HTTP settings")
        );
        if let Some(cors) = http.get("cors") {
            keys(cors, &["origins"])?;
            ensure!(
                cors.get("origins").is_none_or(|v| v
                    .as_array()
                    .is_some_and(|a| a.len() <= 5 && a.iter().all(Value::is_string))),
                bad("Invalid CORS origins")
            );
        }
        doc["http"] = http.clone();
    }
    if let Some(worker) = input.get("worker_binding") {
        keys(worker, &["enabled"])?;
        ensure!(
            worker["enabled"].is_boolean(),
            bad("Invalid worker binding")
        );
        doc["worker_binding"] = worker.clone();
    }
    Ok(())
}

fn format(v: &Value, sink: bool, catalog: bool) -> Result<()> {
    match field(v, "type")? {
        "json" if !catalog => {
            keys(
                v,
                &[
                    "type",
                    "timestamp_format",
                    "decimal_encoding",
                    "unstructured",
                    "compression",
                ],
            )?;
            ensure!(
                v.get("timestamp_format").is_none()
                    || matches!(
                        v["timestamp_format"].as_str(),
                        Some("rfc3339" | "unix_millis")
                    ),
                bad("Invalid timestamp format")
            );
            ensure!(
                v.get("decimal_encoding").is_none()
                    || matches!(
                        v["decimal_encoding"].as_str(),
                        Some("number" | "string" | "bytes")
                    ),
                bad("Invalid decimal encoding")
            );
            ensure!(
                v.get("unstructured").is_none_or(Value::is_boolean),
                bad("Invalid unstructured flag")
            );
            ensure!(
                v.get("compression").is_none()
                    || sink && matches!(v["compression"].as_str(), Some("gzip" | "uncompressed")),
                bad("Invalid JSON compression")
            );
        }
        "parquet" => {
            keys(v, &["type", "compression", "row_group_bytes"])?;
            ensure!(
                v.get("compression").is_none()
                    || matches!(
                        v["compression"].as_str(),
                        Some("snappy" | "zstd" | "gzip" | "lz4" | "uncompressed")
                    ),
                bad("Invalid Parquet compression")
            );
            ensure!(
                v["row_group_bytes"].is_null()
                    || v["row_group_bytes"].as_i64().is_some_and(|n| n >= 0),
                bad("Invalid row group size")
            );
        }
        _ => return Err(bad("Unsupported format for this destination").into()),
    }
    Ok(())
}

fn policy(v: &Value, catalog: bool) -> Result<()> {
    keys(
        v,
        &["interval_seconds", "inactivity_seconds", "file_size_bytes"],
    )?;
    let min = if catalog { 60 } else { 10 };
    ensure!(
        v.get("interval_seconds")
            .is_none_or(|n| n.as_u64().is_some_and(|s| s >= min)),
        bad("Roll interval below sink minimum")
    );
    ensure!(
        v.get("inactivity_seconds")
            .is_none_or(|n| n.as_u64().is_some_and(|s| s >= 1)),
        bad("Invalid inactivity interval")
    );
    ensure!(
        v.get("file_size_bytes").is_none_or(Value::is_u64),
        bad("Invalid file size")
    );
    Ok(())
}

fn credentials(c: &Value, create: bool) -> Result<()> {
    keys(c, &["access_key_id", "secret_access_key"])?;
    ensure!(
        c.get("access_key_id").is_some() || c.get("secret_access_key").is_some(),
        bad("Missing credentials")
    );
    for k in ["access_key_id", "secret_access_key"] {
        if create || c.get(k).is_some() {
            field(c, k)?;
        }
    }
    Ok(())
}

pub(super) fn sink(
    doc: &mut Value,
    input: &Value,
    account: &str,
    buckets: &BTreeSet<String>,
) -> Result<()> {
    keys(input, &["name", "type", "schema", "format", "config"])?;
    let catalog = match field(input, "type")? {
        "r2" => false,
        "r2_data_catalog" | "basin_catalog" => true,
        _ => return Err(bad("Unknown sink type").into()),
    };
    doc["type"] = input["type"].clone();
    if let Some(schema) = input.get("schema") {
        schema::check(schema)?;
        doc["schema"] = schema.clone();
    }
    doc["format"] = input
        .get("format")
        .cloned()
        .unwrap_or_else(|| json!({"type":if catalog{"parquet"}else{"json"}}));
    format(&doc["format"], true, catalog)?;
    let c = &input["config"];
    ensure!(
        field(c, "account_id")? == account,
        Fault(403, "Cross-account buckets are unavailable locally".into())
    );
    ensure!(
        buckets.contains(field(c, "bucket")?),
        Fault(404, "Unknown bucket".into())
    );
    if let Some(p) = c.get("rolling_policy") {
        policy(p, catalog)?;
    }
    // Only copy public fields into the document passed to SQLite and Catalog.
    let public = if catalog {
        keys(
            c,
            &[
                "account_id",
                "bucket",
                "rolling_policy",
                "table_name",
                "namespace",
                "token",
            ],
        )?;
        field(c, "token")?;
        field(c, "table_name")?;
        if c.get("namespace").is_some() {
            field(c, "namespace")?;
        }
        &[
            "account_id",
            "bucket",
            "rolling_policy",
            "table_name",
            "namespace",
        ][..]
    } else {
        keys(
            c,
            &[
                "account_id",
                "bucket",
                "rolling_policy",
                "credentials",
                "jurisdiction",
                "path",
                "partitioning",
                "file_naming",
            ],
        )?;
        credentials(&c["credentials"], true)?;
        ensure!(
            c.get("path").is_none_or(Value::is_string)
                && c.get("jurisdiction").is_none_or(Value::is_string),
            bad("Invalid path or jurisdiction")
        );
        if let Some(v) = c.get("partitioning") {
            keys(v, &["time_pattern"])?;
            if v.get("time_pattern").is_some() {
                let pattern = v["time_pattern"]
                    .as_str()
                    .ok_or_else(|| bad("Expected time pattern"))?;
                ensure!(
                    !chrono::format::StrftimeItems::new(pattern)
                        .any(|i| matches!(i, chrono::format::Item::Error)),
                    bad("Invalid time pattern")
                );
            }
        }
        if let Some(v) = c.get("file_naming") {
            keys(v, &["strategy", "prefix", "suffix"])?;
            ensure!(
                v.get("strategy").is_none()
                    || matches!(
                        v["strategy"].as_str(),
                        Some("uuid" | "uuid_v7" | "ulid" | "serial")
                    ),
                bad("Invalid naming strategy")
            );
            ensure!(
                v.get("prefix").is_none_or(Value::is_string)
                    && v.get("suffix").is_none_or(Value::is_string),
                bad("Invalid file name")
            );
        }
        &[
            "account_id",
            "bucket",
            "rolling_policy",
            "jurisdiction",
            "path",
            "partitioning",
            "file_naming",
        ][..]
    };
    for key in public {
        if let Some(value) = c.get(*key) {
            doc["config"][*key] = value.clone();
        }
    }
    Ok(())
}

pub(super) fn patch_sink(doc: &mut Value, input: &Value) -> Result<()> {
    keys(input, &["config"])?;
    let c = &input["config"];
    let catalog = doc["type"] != "r2";
    if catalog {
        keys(c, &["token", "rolling_policy"])?;
        if c.get("token").is_some() {
            field(c, "token")?;
        }
    } else {
        keys(c, &["credentials", "rolling_policy"])?;
        if let Some(creds) = c.get("credentials") {
            credentials(creds, false)?;
        }
    }
    ensure!(
        c.as_object().is_some_and(|m| !m.is_empty()),
        bad("Expected sink update")
    );
    if let Some(p) = c.get("rolling_policy") {
        policy(p, catalog)?;
        for (k, v) in p.as_object().unwrap() {
            doc["config"]["rolling_policy"][k] = v.clone();
        }
    }
    Ok(())
}
