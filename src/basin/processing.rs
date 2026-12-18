use super::{Fault, authenticate, field, missing, schema, stamp, success};
use anyhow::{Context, Result, ensure};
use axum::{
    Json,
    http::{HeaderMap, Method, StatusCode},
    response::{IntoResponse, Response},
};
use chrono::DateTime;
use md5::{Digest, Md5};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use std::collections::BTreeSet;
use uuid::Uuid;

fn resolve(db: &Connection, name: &str, worker: bool) -> Result<Value> {
    let doc: String = db
        .query_row(
            "SELECT doc FROM basin_resources WHERE kind='streams'
        AND (account='local' OR NOT ?2) AND (id=?1 OR (name=?1 AND account='local'))
        ORDER BY id=?1 DESC LIMIT 1",
            params![name, worker],
            |r| r.get(0),
        )
        .optional()?
        .ok_or_else(missing)?;
    Ok(serde_json::from_str(&doc)?)
}

pub(super) fn worker(db: &mut Connection, name: &str, body: &[u8], now: i64) -> Result<()> {
    let stream = resolve(db, name, true)?;
    ensure!(
        stream["worker_binding"]["enabled"] == true,
        Fault(403, "Worker binding disabled".into())
    );
    enqueue(db, &stream, body, now, None)?;
    Ok(())
}

pub(super) fn ingest(
    db: &mut Connection,
    name: &str,
    method: &Method,
    headers: &HeaderMap,
    body: &[u8],
    now: i64,
) -> Result<Response> {
    let stream = resolve(db, name, false)?;
    let http = &stream["http"];
    ensure!(http["enabled"] == true, missing());
    let mut response = if method == Method::OPTIONS {
        StatusCode::NO_CONTENT.into_response()
    } else {
        ensure!(method == Method::POST, Fault(405, "POST required".into()));
        if http["authentication"] == true {
            authenticate(headers)?;
        }
        let accepted = enqueue(db, &stream, body, now, Some(headers))?;
        Json(success(json!({"accepted":accepted}))).into_response()
    };
    if let Some(origin) = headers.get("origin")
        && http["cors"]["origins"].as_array().is_some_and(|origins| {
            origins
                .iter()
                .any(|v| v == "*" || v.as_str() == origin.to_str().ok())
        })
    {
        let h = response.headers_mut();
        h.insert("access-control-allow-origin", origin.clone());
        h.insert("vary", "Origin".parse()?);
        h.insert("access-control-allow-methods", "POST".parse()?);
        h.insert(
            "access-control-allow-headers",
            "authorization, content-type, content-encoding".parse()?,
        );
    }
    Ok(response)
}

fn enqueue(
    db: &mut Connection,
    stream: &Value,
    body: &[u8],
    now: i64,
    headers: Option<&HeaderMap>,
) -> Result<usize> {
    ensure!(
        body.len() <= 5_000_000,
        Fault(413, "Request exceeds 5 MB".into())
    );
    let events = super::ingest::decode(stream, headers, body)?;
    let id = field(stream, "id")?;
    let tx = db.transaction()?;
    let accepted = events.len();
    let bytes: i64 = tx.query_row(
        "INSERT INTO basin_stats(stream,second,bytes,accepted,dropped) VALUES(?1,?2,?3,?4,0)
        ON CONFLICT(stream) DO UPDATE SET second=?2, bytes=CASE WHEN second=?2 THEN bytes+?3 ELSE ?3 END,
        accepted=accepted+?4 RETURNING bytes",
        params![id, now.div_euclid(1000), body.len(), accepted],
        |r|r.get(0)
    )?;
    ensure!(
        bytes <= 1_000_000_000,
        Fault(429, "Stream rate exceeded".into())
    );
    // Bind recipients at acceptance. A later pipeline never consumes past requests.
    tx.execute(
        "INSERT INTO basin_inputs(stream,received,payload) VALUES(?,?,?)",
        params![id, now, serde_json::to_string(&events)?],
    )?;
    tx.execute(
        "INSERT INTO basin_work(input,pipeline,sink)
        SELECT ?,pipeline,sink FROM basin_routes WHERE source=?",
        params![tx.last_insert_rowid(), id],
    )?;
    tx.commit()?;
    Ok(accepted)
}

fn fail(db: &Connection, pipeline: &str, now: i64, reason: &str) -> Result<()> {
    db.execute("UPDATE basin_resources SET doc=json_set(doc,'$.status','failed','$.failure_reason',?,'$.modified_at',?) WHERE id=?",
        params![reason,stamp(now)?,pipeline])?;
    Ok(())
}

// Replace input with transformed output in a single transaction. Successful
// routes lose their work markers, while failed routes keep theirs for retry.
fn process(db: &mut Connection, seq: i64, now: i64) -> Result<()> {
    let tx = db.transaction()?;
    let (stream,at,payload,schema):(String,i64,String,String)= tx.query_row(
        "SELECT i.stream,i.received,i.payload,s.doc FROM basin_inputs i JOIN basin_resources s ON i.stream=s.id WHERE i.seq=?",
        [seq],
        |r|Ok((r.get(0)?,r.get(1)?,r.get(2)?,r.get(3)?))
    )?;
    let stream_doc: Value = serde_json::from_str(&schema)?;
    let events: Vec<Value> = serde_json::from_str(&payload)?;
    let rows = events
        .iter()
        .filter_map(|row| {
            schema::project(
                row,
                &stream_doc["schema"],
                true,
                stream_doc["format"]["timestamp_format"] == "unix_millis",
            )
        })
        .collect::<Vec<_>>();
    let jobs = tx
        .prepare(
            "SELECT r.pipeline,r.sink,r.statement,r.sink_doc,json_extract(p.doc,'$.created_at') FROM basin_work w
        JOIN basin_routes r USING(pipeline,sink) JOIN basin_resources p ON p.id=w.pipeline
        WHERE w.input=? AND json_extract(p.doc,'$.status')='running' ORDER BY r.rowid",
        )?
        .query_map([seq], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, String>(3)?,
                r.get::<_, String>(4)?,
            ))
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    {
        let mut insert =
            tx.prepare("INSERT INTO basin_output(pipeline,sink,received,event) VALUES(?,?,?,?)")?;
        for (pipeline, sink, sql, doc, created) in jobs {
            let start = DateTime::parse_from_rfc3339(&created)?.timestamp_millis();
            let config: Value = serde_json::from_str(&doc)?;
            let Ok(results) = crate::transform::execute_typed(&sql, &stream_doc, &rows, start)
            else {
                fail(&tx, &pipeline, now, "SQL transformation failed")?;
                continue;
            };
            for row in results {
                if let Some(mut out) = schema::project(&row, &config["schema"], false, false) {
                    if config["format"]["unstructured"] == true
                        && out
                            .as_object()
                            .is_some_and(|m| m.len() == 1 && m.contains_key("value"))
                    {
                        out = out["value"].take();
                    }
                    insert.execute(params![pipeline, sink, at, out.to_string()])?;
                }
            }
            tx.execute(
                "DELETE FROM basin_work WHERE input=? AND pipeline=? AND sink=?",
                params![seq, pipeline, sink],
            )?;
        }
    }
    let finished = tx.execute(
        "DELETE FROM basin_inputs WHERE seq=?1 AND NOT EXISTS(SELECT 1 FROM basin_work WHERE input=?1)",
        [seq]
    )?;
    if finished == 1 {
        tx.execute(
            "UPDATE basin_stats SET dropped=dropped+? WHERE stream=?",
            params![events.len() - rows.len(), stream],
        )?;
    }
    tx.commit()?;
    Ok(())
}

pub(super) fn flush(db: &mut Connection, now: i64) -> Result<()> {
    let inputs = db
        .prepare(
            "SELECT seq FROM basin_inputs WHERE received<=? AND
            (NOT EXISTS (SELECT 1 FROM basin_work WHERE input=seq)
             OR EXISTS (SELECT 1 FROM basin_work w JOIN basin_resources p ON w.pipeline=p.id
                WHERE w.input=seq AND json_extract(p.doc,'$.status')='running')) ORDER BY seq",
        )?
        .query_map([now], |r| r.get::<_, i64>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for seq in inputs {
        process(db, seq, now)?;
    }
    let sinks = db
        .prepare("SELECT DISTINCT sink_doc FROM basin_routes ORDER BY rowid")?
        .query_map([], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for doc in sinks {
        let sink: Value = serde_json::from_str(&doc)?;
        while deliver(db, &doc, &sink, now)? {}
    }
    Ok(())
}

fn elapsed(start: i64, end: i64, seconds: u64) -> bool {
    end.saturating_sub(start)
        >= i64::try_from(seconds)
            .unwrap_or(i64::MAX)
            .saturating_mul(1000)
}

// One file per transaction. Boundaries use arrival times even when a delayed
// tick or restart observes several elapsed windows at once.
fn deliver(db: &mut Connection, doc: &str, sink: &Value, now: i64) -> Result<bool> {
    let policy = &sink["config"]["rolling_policy"];
    let interval = policy["interval_seconds"].as_u64().unwrap_or(300);
    let idle = policy["inactivity_seconds"].as_u64().unwrap_or(u64::MAX);
    let limit = policy["file_size_bytes"]
        .as_u64()
        .filter(|n| *n > 0)
        .unwrap_or(u64::MAX);
    let closed = |first, last, at| elapsed(first, at, interval) || elapsed(last, at, idle);
    let id = field(sink, "id")?;
    let tx = db.transaction()?;
    // Most ticks only check a timer. Avoid decoding the entire buffered file
    // until at least one configured condition could close it.
    if limit == u64::MAX {
        let oldest: Option<i64> = tx
            .query_row(
                "SELECT o.received FROM basin_output o JOIN basin_routes r USING(pipeline,sink)
             JOIN basin_resources p ON p.id=o.pipeline WHERE o.sink=? AND r.sink_doc=?
             AND o.received<=? AND json_extract(p.doc,'$.status')='running' ORDER BY o.seq LIMIT 1",
                params![id, doc, now],
                |r| r.get(0),
            )
            .optional()?;
        if oldest.is_none_or(|t| !closed(t, t, now)) {
            return Ok(false);
        }
    }
    let raw = sink["type"] == "r2";
    let format = &sink["format"];
    let plain = format["type"] == "json"
        && format["compression"] != "gzip"
        && format["timestamp_format"] != "unix_millis";
    let mut encoded = None;
    let mut rows = Vec::new();
    let mut pipelines = BTreeSet::new();
    let (mut first, mut last, mut serial, mut end, mut size) = (0, 0, 0i64, 0i64, 0u64);
    {
        let mut stmt=tx.prepare(
            "SELECT o.seq,o.received,o.event,o.pipeline FROM basin_output o
            JOIN basin_routes r USING(pipeline,sink) JOIN basin_resources p ON p.id=o.pipeline
            WHERE o.sink=? AND r.sink_doc=? AND o.received<=? AND json_extract(p.doc,'$.status')='running' ORDER BY o.seq"
        )?;
        let mut cursor = stmt.query(params![id, doc, now])?;
        while let Some(row) = cursor.next()? {
            let at: i64 = row.get(1)?;
            if rows.is_empty() {
                first = at;
                serial = row.get(0)?;
            } else if closed(first, last, at) {
                break;
            }
            last = at;
            end = row.get(0)?;
            let text: String = row.get(2)?;

            pipelines.insert(row.get::<_, String>(3)?);
            rows.push(serde_json::from_str::<Value>(&text)?);
            if limit != u64::MAX {
                // Compression and Parquet footer sizes need not be monotonic.
                // Measure each complete prefix, including the row reaching the limit.
                if plain {
                    size += text.len() as u64 + 1;
                } else {
                    let measured = if raw {
                        crate::transform::encode(&rows, format).map(|data| {
                            let len = data.len() as u64;
                            encoded = Some(data);
                            len
                        })
                    } else {
                        catalog_size(&tx, sink, &rows, serial, now)
                    };
                    let Ok(len) = measured else {
                        drop(cursor);
                        drop(stmt);
                        tx.rollback()?;
                        return failed_delivery(db, pipelines, now);
                    };
                    size = len;
                }
                if size >= limit {
                    break;
                }
            }
        }
    }
    if rows.is_empty() || (size < limit && !closed(first, last, now)) {
        return Ok(false);
    }
    let result = if sink["type"] == "r2" {
        encoded
            .map_or_else(|| crate::transform::encode(&rows, format), Ok)
            .and_then(|bytes| write_r2(&tx, sink, &bytes, serial, first, now))
    } else {
        crate::catalog::append(
            &tx,
            field(&sink["config"], "account_id")?,
            sink,
            &rows,
            &format!("{id}-{serial}"),
            now,
        )
    };
    if result.is_err() {
        tx.rollback()?;
        return failed_delivery(db, pipelines, now);
    }
    // Never delete a different version's events interleaved in this range.
    for pipeline in pipelines {
        tx.execute("DELETE FROM basin_output WHERE sink=? AND pipeline=? AND seq BETWEEN ? AND ? AND received<=?",
            params![id,pipeline,serial,end,now])?;
    }
    tx.commit()?;
    Ok(true)
}

fn failed_delivery(db: &mut Connection, pipelines: BTreeSet<String>, now: i64) -> Result<bool> {
    let tx = db.transaction()?;
    for pipeline in pipelines {
        fail(&tx, &pipeline, now, "Sink commit failed")?;
    }
    tx.commit()?;
    Ok(false)
}

// Catalog may rewrite Parquet to match Iceberg types or distribute records
// between partitions. Probe the actual append inside the outer transaction,
// rolling back metadata, batch markers and objects before returning.
fn catalog_size(
    db: &Connection,
    sink: &Value,
    rows: &[Value],
    serial: i64,
    now: i64,
) -> Result<u64> {
    let previous: i64 = db.query_row("SELECT COALESCE(max(rowid),0) FROM objects", [], |row| {
        row.get(0)
    })?;
    db.execute_batch("SAVEPOINT measure_catalog")?;
    let result = crate::catalog::append(
        db,
        field(&sink["config"],"account_id")?,
        sink,rows,
        &format!("{}-{serial}",field(sink,"id")?),
        now
    ).and_then(|()| {
        let sql="SELECT coalesce(max(length(data)),0) FROM objects WHERE rowid>? AND key LIKE '%.parquet'";
        Ok(db.query_row(sql,[previous],|row|row.get(0))?)
    });
    db.execute_batch("ROLLBACK TO measure_catalog; RELEASE measure_catalog")?;
    result
}

fn filename(naming: &Value, serial: i64, at: i64) -> String {
    let mut bytes = *Uuid::new_v4().as_bytes();
    bytes[..6].copy_from_slice(&at.to_be_bytes()[2..]);
    match naming["strategy"].as_str() {
        Some("serial") => serial.to_string(),
        Some("uuid_v7") => {
            bytes[6] = (bytes[6] & 15) | 0x70;
            Uuid::from_bytes(bytes).to_string()
        }
        Some("ulid") => {
            let n = u128::from_be_bytes(bytes);
            (0..26)
                .rev()
                .map(|i| {
                    b"0123456789ABCDEFGHJKMNPQRSTVWXYZ"[((n >> (5 * i)) & 31) as usize] as char
                })
                .collect()
        }
        _ => Uuid::new_v4().to_string(),
    }
}

fn write_r2(
    db: &Connection,
    sink: &Value,
    bytes: &[u8],
    serial: i64,
    first: i64,
    now: i64,
) -> Result<()> {
    let c = &sink["config"];
    let format = &sink["format"];
    let parquet = format["type"] == "parquet";
    let gzip = !parquet && format["compression"] == "gzip";
    let ext = if parquet {
        ".parquet"
    } else if gzip {
        ".json.gz"
    } else {
        ".json"
    };
    let naming = &c["file_naming"];
    let prefix = naming["prefix"].as_str().unwrap_or_default();
    let suffix = naming["suffix"].as_str().unwrap_or(ext);
    let file = format!("{prefix}{}{suffix}", filename(naming, serial, first));
    let pattern = c["partitioning"]["time_pattern"]
        .as_str()
        .unwrap_or("year=%Y/month=%m/day=%d");
    let mut partition = String::new();
    let instant = DateTime::from_timestamp_millis(first).context("Invalid event time")?;
    std::fmt::write(&mut partition, format_args!("{}", instant.format(pattern)))?;
    let path = c["path"].as_str().unwrap_or_default();
    let key = [path, &partition, &file]
        .into_iter()
        .map(|s| s.trim_matches('/'))
        .filter(|s| !s.is_empty())
        .collect::<Vec<_>>()
        .join("/");

    let mut metadata = json!({"content-type":if parquet{"application/vnd.apache.parquet"}else{"application/x-ndjson"}});
    if gzip {
        metadata["content-encoding"] = json!("gzip");
    }
    db.execute(
        "INSERT INTO objects(bucket,key,data,etag,uploaded,metadata) VALUES(?,?,?,?,?,?)",
        params![
            field(c, "bucket")?,
            key,
            bytes,
            hex::encode(Md5::digest(bytes)),
            now,
            metadata.to_string()
        ],
    )?;
    Ok(())
}
