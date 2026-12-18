//! One scheduler per server. Recheck eligibility under the SQLite writer
//! lock and commit queue removal, file changes and the run record together.
use super::{updates::items, *};
use axum::body::Bytes;
use chrono::{DateTime, Utc};
use parquet::arrow::{ArrowWriter, arrow_reader::ParquetRecordBatchReaderBuilder};
use std::collections::{HashMap, HashSet};

const OPS: [&str; 2] = ["compaction", "snapshot_expiration"];
const INTERVAL: i64 = 3_600_000;

pub(super) fn init(db: &Connection, test_clock: bool) -> Result<()> {
    db.execute_batch("CREATE TABLE IF NOT EXISTS catalog_credentials(warehouse TEXT PRIMARY KEY);
    CREATE TABLE IF NOT EXISTS catalog_config(id TEXT PRIMARY KEY, config TEXT NOT NULL);
    CREATE TABLE IF NOT EXISTS catalog_jobs(table_id TEXT NOT NULL, op TEXT NOT NULL, request_id TEXT NOT NULL, PRIMARY KEY(table_id,op));
    CREATE TABLE IF NOT EXISTS catalog_runs(run_id INTEGER PRIMARY KEY,table_id TEXT NOT NULL,op TEXT NOT NULL,started INTEGER NOT NULL,record TEXT NOT NULL);
    CREATE INDEX IF NOT EXISTS catalog_run_history ON catalog_runs(table_id,op,started);")?;
    if !test_clock && let Some(path) = db.path().filter(|s| !s.is_empty()) {
        // Keep slow Parquet work off Tokio's async threads. The blocking
        // task owns its connection and finishes before the next tick.
        let mut store =
            Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_WRITE)?;
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                let tick = tokio::task::spawn_blocking(move || {
                    let result = scheduled(&store, Utc::now().timestamp_millis());
                    (store, result)
                })
                .await;
                match tick {
                    Ok((db, result)) => {
                        store = db;
                        if let Err(e) = result {
                            eprintln!("Catalog maintenance: {e:#}");
                        }
                    }
                    Err(e) => {
                        eprintln!("Catalog scheduler stopped: {e}");
                        break;
                    }
                }
            }
        });
    }
    Ok(())
}

fn scheduled(db: &Connection, now: i64) -> Result<()> {
    let catalogs = db
        .prepare_cached(
            "SELECT id,bucket FROM catalogs JOIN catalog_credentials ON warehouse=id
             WHERE active=1",
        )?
        .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for (warehouse, bucket) in catalogs {
        poll(db, &warehouse, &bucket, now)?;
    }
    Ok(())
}

pub(super) fn credential(db: &Connection, w: &str) -> Result<()> {
    db.execute("INSERT OR IGNORE INTO catalog_credentials VALUES(?)", [w])?;
    Ok(())
}

pub(super) fn forget(db: &Connection, id: &str) -> Result<()> {
    for statement in [
        "DELETE FROM catalog_batches WHERE table_id=?",
        "DELETE FROM catalog_jobs WHERE table_id=?",
        "DELETE FROM catalog_runs WHERE table_id=?",
        "DELETE FROM catalog_config WHERE id=?",
    ] {
        db.execute(statement, [id])?;
    }
    Ok(())
}

pub(super) fn delete(db: &Connection, w: &str, uri: &Uri) -> Result<Response> {
    let force = url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
        .any(|(k, v)| k == "force" && v == "true");
    let tx = rusqlite::Transaction::new_unchecked(db, rusqlite::TransactionBehavior::Immediate)?;
    if !force
        && db
            .prepare("SELECT 1 FROM catalog_namespaces WHERE warehouse=?")?
            .exists([w])?
    {
        return Ok(error(false, StatusCode::CONFLICT, "Catalog not empty"));
    }
    let ids = db
        .prepare("SELECT id FROM catalog_tables WHERE warehouse=?")?
        .query_map([w], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for id in ids {
        forget(db, &id)?;
    }
    for statement in [
        "DELETE FROM catalog_credentials WHERE warehouse=?",
        "DELETE FROM catalog_config WHERE id=?",
        "DELETE FROM catalog_staged WHERE warehouse=?",
        "DELETE FROM catalog_tables WHERE warehouse=?",
        "DELETE FROM catalog_namespaces WHERE warehouse=?",
        "DELETE FROM catalogs WHERE id=?",
    ] {
        db.execute(statement, [w])?;
    }
    tx.commit()?;
    Ok(StatusCode::NO_CONTENT.into_response())
}

pub(super) fn credential_present(db: &Connection, w: &str) -> Result<bool> {
    Ok(db
        .prepare("SELECT 1 FROM catalog_credentials WHERE warehouse=?")?
        .exists([w])?)
}

fn duration(v: &Value) -> Result<i64> {
    let raw = v.as_str().context("Expected duration")?;
    let scale = match raw.as_bytes().last() {
        Some(b'd') => 86400000,
        Some(b'h') => INTERVAL,
        Some(b'm') => 60000,
        Some(b's') => 1000,
        _ => bail!("Invalid duration"),
    };
    let n = &raw[..raw.len() - 1];
    ensure!(n.bytes().all(|b| b.is_ascii_digit()), "Invalid duration");
    n.parse::<i64>()?
        .checked_mul(scale)
        .context("Duration overflow")
}

fn merge(target: &mut Value, patch: &Value) -> Result<()> {
    for (op, obj) in patch.as_object().context("Expected maintenance settings")? {
        ensure!(OPS.contains(&op.as_str()), "Unknown operation");
        for (k, v) in obj.as_object().context("Expected configuration")? {
            match (op.as_str(), k.as_str()) {
                (_, "state") => ensure!(
                    v == "enabled" || v == "disabled",
                    "Invalid maintenance state"
                ),
                ("compaction", "target_size_mb") => ensure!(
                    matches!(v.as_str(), Some("64" | "128" | "256" | "512")),
                    "Invalid target file size"
                ),
                ("snapshot_expiration", "min_snapshots_to_keep") => ensure!(
                    v.as_i64().is_some_and(|n| n > 0),
                    "Invalid minimum snapshot count"
                ),
                ("snapshot_expiration", "max_snapshot_age") => {
                    duration(v)?;
                }
                _ => bail!("Unknown maintenance setting"),
            }
            target[op][k] = v.clone();
        }
    }
    Ok(())
}

fn saved(db: &Connection, id: &str) -> Result<Value> {
    let config = db
        .query_row("SELECT config FROM catalog_config WHERE id=?", [id], |r| {
            r.get::<_, String>(0)
        })
        .optional()?;
    Ok(serde_json::from_str(config.as_deref().unwrap_or("{}"))?)
}

pub(super) fn config(db: &Connection, w: &str, id: &str) -> Result<Value> {
    let mut defaults = json!({"compaction":{"state":"disabled","target_size_mb":"128"},
        "snapshot_expiration":{"state":"disabled","max_snapshot_age":"7d","min_snapshots_to_keep":100},"interval":"1h"});
    merge(&mut defaults, &saved(db, w)?)?;
    if id != w {
        merge(&mut defaults, &saved(db, id)?)?;
    }
    Ok(defaults)
}

pub(super) fn time(ms: i64) -> Result<String> {
    Ok(DateTime::<Utc>::from_timestamp_millis(ms)
        .context("Invalid timestamp")?
        .to_rfc3339())
}

fn eligible(db: &Connection, id: &str, op: &str, now: i64) -> Result<i64> {
    let last: Option<i64> = db.query_row(
        "SELECT max(started) FROM catalog_runs WHERE table_id=? AND op=?",
        [id, op],
        |r| r.get(0),
    )?;
    Ok(last.map_or(now, |t| t.saturating_add(INTERVAL)))
}

pub(super) fn handle(
    db: &Connection,
    w: &str,
    now: i64,
    route: &[&str],
    method: &Method,
    uri: &Uri,
    body: &[u8],
) -> Result<Response> {
    let present = credential_present(db, w)?;
    let (id, tail) =
        match route {
            ["credential"] if method == Method::POST => {
                let input: Value = serde_json::from_slice(body)?;
                ensure!(valid_credential(&input), "Invalid credential");
                credential(db, w)?;
                return Ok(success(Value::Null));
            }
            ["credential", "status"] if method == Method::GET => {
                return Ok(success(json!({"status":if present{"valid"}else{"absent"}})));
            }
            ["namespaces", namespace, "tables", name, tail @ ..] => {
                let Some(id) = db.query_row(
                "SELECT id FROM catalog_tables WHERE warehouse=? AND namespace=? AND name=?",
                [w,*namespace,*name], |r|r.get::<_,String>(0)
            ).optional()? else {
                return Ok(error(false, StatusCode::NOT_FOUND, "Unknown table"));
            };
                (id, tail)
            }
            _ => (w.to_string(), route),
        };
    match (method, tail) {
        (&Method::GET | &Method::POST, ["maintenance-configs"]) => {
            let get = method == Method::GET;
            if !get {
                let input: Value = serde_json::from_slice(body)?;
                let mut patch = saved(db, &id)?;
                merge(&mut patch, &input)?;
                db.execute(
                    "INSERT OR REPLACE INTO catalog_config VALUES(?,?)",
                    params![id, patch.to_string()],
                )?;
            }
            let mut cfg = config(db, w, &id)?;
            if id != w {
                for op in OPS {
                    let reason = if cfg[op]["state"] == "disabled" {
                        "disabled"
                    } else if !present {
                        "no_credential"
                    } else {
                        "scheduled"
                    };
                    if get {
                        cfg[op]["next_eligible_reason"] = json!(reason);
                    }
                    cfg[op]["next_eligible_at"] = if reason == "scheduled" {
                        json!(time(eligible(db, &id, op, now)?)?)
                    } else {
                        Value::Null
                    };
                }
            }
            if !get {
                return Ok(success(cfg));
            }
            let mut result = json!({"maintenance_config":cfg});
            if id == w {
                result["credential_status"] = json!(if present { "present" } else { "absent" });
            }
            Ok(success(result))
        }
        (&Method::POST, ["maintenance-configs", op, "queue"]) if id != w && OPS.contains(op) => {
            let req: Value = serde_json::from_slice(body)?;
            ensure!(req.is_object(), "Missing queue request");
            let rid = if req["request_id"].is_null() {
                Uuid::new_v4()
            } else {
                Uuid::parse_str(text(&req, "request_id")?)?
            };
            if !present {
                return Ok(error(
                    false,
                    StatusCode::CONFLICT,
                    "Catalog credential required",
                ));
            }
            let tx =
                rusqlite::Transaction::new_unchecked(db, rusqlite::TransactionBehavior::Immediate)?;
            let rid = rid.to_string();
            let replay = db
                .prepare(
                    "SELECT 1 FROM catalog_jobs WHERE table_id=?1 AND op=?2 AND request_id=?3
                 UNION ALL SELECT 1 FROM catalog_runs WHERE table_id=?1 AND op=?2
                   AND json_extract(record,'$.request_id')=?3",
                )?
                .exists(params![id, op, rid])?;
            if !replay
                && db.execute(
                    "INSERT OR IGNORE INTO catalog_jobs VALUES(?,?,?)",
                    params![id, op, rid],
                )? == 0
            {
                return Ok(error(false, StatusCode::CONFLICT, "Already queued"));
            }
            tx.commit()?;
            let mut response =
                success(json!({"queued":true,"request_id":rid,"message":"Queued for maintenance"}));
            *response.status_mut() = StatusCode::ACCEPTED;
            Ok(response)
        }
        (&Method::GET, ["maintenance-runs"]) => {
            let mut size = 5usize;
            let mut before = i64::MAX;
            for (key, value) in
                url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
            {
                match key.as_ref() {
                    "page_size" => size = value.parse()?,
                    "page_token" => before = value.parse()?,
                    _ => {}
                }
            }
            ensure!((1..=100).contains(&size) && before > 0, "Invalid page");
            let mut stmt=db.prepare("SELECT run_id,record FROM catalog_runs WHERE table_id=? AND run_id<? ORDER BY run_id DESC LIMIT ?")?;
            let mut rows = stmt.query(params![id, before, size + 1])?;
            let mut runs = Vec::new();
            while let Some(row) = rows.next()? {
                let mut r: Value = serde_json::from_str(&row.get::<_, String>(1)?)?;
                r["run_id"] = json!(row.get::<_, i64>(0)?);
                runs.push(r);
            }
            let token = if runs.len() > size {
                runs.pop();
                Some(runs[size - 1]["run_id"].to_string())
            } else {
                None
            };
            Ok(success(json!({"runs":runs,"next_page_token":token})))
        }
        _ => Ok(error(
            false,
            StatusCode::METHOD_NOT_ALLOWED,
            "Unsupported maintenance operation",
        )),
    }
}

pub(super) fn poll(db: &Connection, w: &str, bucket: &str, now: i64) -> Result<()> {
    if !credential_present(db, w)? {
        return Ok(());
    }
    let tables = db
        .prepare(
            "SELECT id FROM catalog_tables t WHERE warehouse=?1 AND (
           EXISTS(SELECT 1 FROM catalog_config WHERE id IN (t.warehouse,t.id))
           OR EXISTS(SELECT 1 FROM catalog_jobs WHERE table_id=t.id))",
        )?
        .query_map([w], |r| r.get::<_, String>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for id in tables {
        // Most tables are idle. Avoid even a short writer lock for them.
        let cfg = config(db, w, &id)?;
        for op in OPS {
            if !db
                .prepare_cached("SELECT 1 FROM catalog_jobs WHERE table_id=? AND op=?")?
                .exists([&id, op])?
                && (cfg[op]["state"] != "enabled" || eligible(db, &id, op, now)? > now)
            {
                continue;
            }
            let mut tx =
                rusqlite::Transaction::new_unchecked(db, rusqlite::TransactionBehavior::Immediate)?;
            // Lookup by UUID after locking, since another client may have
            // renamed or dropped the table, or disabled this warehouse.
            let Some((namespace, name)) = db
                .query_row(
                    "SELECT t.namespace,t.name FROM catalog_tables t
                     JOIN catalogs c ON c.id=t.warehouse
                     JOIN catalog_credentials k ON k.warehouse=c.id
                     WHERE t.id=? AND c.id=? AND c.active=1",
                    [&id, w],
                    |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
                )
                .optional()?
            else {
                continue;
            };
            let table = Table {
                db,
                bucket,
                warehouse: w.into(),
                namespace: &namespace,
                name: &name,
            };
            let cfg = config(db, w, &id)?;
            let job = db
                .query_row(
                    "SELECT request_id FROM catalog_jobs WHERE table_id=? AND op=?",
                    [&id, op],
                    |r| r.get::<_, String>(0),
                )
                .optional()?;
            if job.is_none() && (cfg[op]["state"] != "enabled" || eligible(db, &id, op, now)? > now)
            {
                continue;
            }
            let mut savepoint = tx.savepoint()?;
            let start = std::time::Instant::now();
            let result = run(&table, op, &cfg[op], now);
            let (status, metrics, message) = match result {
                Ok(v) => ("succeeded", v, None),
                Err(e) => {
                    savepoint.rollback()?;
                    ("failed", Value::Null, Some(e.to_string()))
                }
            };
            savepoint.commit()?;
            let ms = start.elapsed().as_millis();
            let record = json!({"configuration_type":op,"request_id":job,"status":status,"started_at":time(now)?,
                "completed_at":time(now.saturating_add(ms as i64))?,"duration_ms":ms,"customer_message":message,
                "operation_results":[{"operation":op,"status":status,"metrics":metrics,"duration_ms":ms}]});
            db.execute(
                "INSERT INTO catalog_runs(table_id,op,started,record) VALUES(?,?,?,?)",
                params![id, op, now, record.to_string()],
            )?;
            db.execute(
                "DELETE FROM catalog_jobs WHERE table_id=? AND op=?",
                [&id, op],
            )?;
            tx.commit()?;
        }
    }
    Ok(())
}

fn run(table: &Table, op: &str, cfg: &Value, now: i64) -> Result<Value> {
    let (id, _, previous) = table.lookup()?.context("Unknown table")?;
    let mut m = table.load(&id, &previous)?;
    let (changed, metrics) = if op == "compaction" {
        compact(
            table,
            &id,
            &mut m,
            text(cfg, "target_size_mb")?.parse::<i64>()? * 1024 * 1024,
            now,
        )?
    } else {
        expire(table, &id, &mut m, cfg, now)?
    };
    if changed {
        rest::publish(table, &mut m, Some(&previous), now)?;
    }
    Ok(metrics)
}

fn compact(table: &Table, id: &str, m: &mut Value, target: i64, now: i64) -> Result<(bool, Value)> {
    let Some(list) = iceberg::current_list(table, id, m)? else {
        return Ok((false, json!({"files_written":0})));
    };
    let files = manifest::files(&list, |p| table.read(id, p))?;
    let mut groups = HashMap::new();
    let mut output = vec![];
    let mut rewritten = 0;
    for file in files {
        if file.bytes >= target || file.path.contains("/compacted-") {
            output.push(file);
        } else {
            let bytes = table.read(id, &file.path)?;
            ensure!(bytes.len() as i64 == file.bytes, "Invalid Parquet length");
            let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(bytes))?;
            groups
                .entry((
                    file.spec_id,
                    file.partition.to_string(),
                    reader.schema().clone(),
                ))
                .or_insert_with(Vec::new)
                .push(file);
        }
    }
    for ((_, _, schema), mut group) in groups {
        while !group.is_empty() {
            let mut size = 0;
            let mut candidates = Vec::new();
            while size < target
                && let Some(file) = group.pop()
            {
                size += file.bytes;
                candidates.push(file);
            }
            if candidates.len() < 2 {
                output.extend(candidates);
                continue;
            }
            let mut writer = ArrowWriter::try_new(Vec::new(), schema.clone(), None)?;
            let mut rows = 0;
            for f in &candidates {
                let bytes = table.read(id, &f.path)?;
                ensure!(bytes.len() as i64 == f.bytes, "Invalid Parquet length");
                let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(bytes))?;
                ensure!(
                    reader.metadata().file_metadata().num_rows() == f.rows,
                    "Invalid record count"
                );
                for batch in reader.build()? {
                    let batch = batch?;
                    rows += batch.num_rows() as i64;
                    writer.write(&batch)?;
                }
            }
            let data = writer.into_inner()?;
            let path = format!(
                "{}/data/compacted-{}.parquet",
                table.root(id),
                Uuid::new_v4()
            );
            table.put(id, &path, &data, now)?;
            rewritten += 1;
            output.push(manifest::File {
                origin: None,
                path,
                rows,
                bytes: data.len().try_into()?,
                partition: candidates[0].partition.clone(),
                spec_id: candidates[0].spec_id,
            });
        }
    }
    if rewritten > 0 {
        output.sort_by_key(|f| f.spec_id);
        iceberg::snapshot(table, m, &output, true, now)?;
    }
    Ok((rewritten > 0, json!({"files_written":rewritten})))
}

fn referenced(table: &Table, id: &str, m: &Value) -> Result<HashSet<String>> {
    let mut paths = HashSet::new();
    for snapshot in items(m, "snapshots")? {
        let list = text(snapshot, "manifest-list")?;
        paths.insert(list.to_owned());
        for f in manifest::files(&table.read(id, list)?, |p| {
            paths.insert(p.to_owned());
            table.read(id, p)
        })? {
            table.key(id, &f.path)?;
            paths.insert(f.path);
        }
    }
    Ok(paths)
}

fn remove(table: &Table, id: &str, uri: &str, now: i64) -> Result<()> {
    let key = table.key(id, uri)?;
    crate::queues::delete_object(table.db, table.bucket, key, now)
}

pub(super) fn purge(table: &Table, id: &str, uri: &str, now: i64) -> Result<()> {
    let m = table.load(id, uri)?;
    for path in referenced(table, id, &m)? {
        remove(table, id, &path, now)?;
    }
    for entry in items(&m, "metadata-log")? {
        remove(table, id, text(entry, "metadata-file")?, now)?;
    }
    remove(table, id, uri, now)
}

fn expire(table: &Table, id: &str, m: &mut Value, cfg: &Value, now: i64) -> Result<(bool, Value)> {
    let cutoff = now.saturating_sub(duration(&cfg["max_snapshot_age"])?);
    let keep = cfg["min_snapshots_to_keep"]
        .as_u64()
        .context("Invalid minimum")? as usize;
    let snapshots = items(m, "snapshots")?;
    let refs = m["refs"].as_object().context("Missing refs")?;
    let ids = snapshots
        .iter()
        .take(snapshots.len().saturating_sub(keep))
        .filter(|s| {
            s["timestamp-ms"].as_i64().is_some_and(|ms| ms < cutoff)
                && !refs.values().any(|r| r["snapshot-id"] == s["snapshot-id"])
        })
        .map(|s| s["snapshot-id"].clone())
        .collect::<Vec<_>>();
    if ids.is_empty() {
        return Ok((false, json!({"snapshots_expired":0})));
    }
    let before = referenced(table, id, m)?;
    updates::remove_snapshots(m, &ids)?;
    let after = referenced(table, id, m)?;
    for path in before.difference(&after) {
        remove(table, id, path, now)?;
    }
    Ok((
        true,
        json!({"snapshots_expired":ids.len(),"files_deleted":before.len()-after.len()}),
    ))
}
