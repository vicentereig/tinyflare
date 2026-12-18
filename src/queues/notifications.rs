//! An R2 transaction records only events matching rules at mutation time.
//! The queue handler imports them before servicing an HTTP request or dispatch.
//! No R2 mutex is held while a consumer executes.
use super::*;
use std::collections::{BTreeMap, BTreeSet};

const ACTIONS: [&str; 5] = [
    "PutObject",
    "CopyObject",
    "CompleteMultipartUpload",
    "DeleteObject",
    "LifecycleDeletion",
];

/// Install on the object store before any writer starts, including maintenance.
pub fn init_r2(db: &Connection) -> Result<()> {
    let tx = db.unchecked_transaction()?;
    db.execute_batch(
        "CREATE TABLE IF NOT EXISTS notification_rules(
            id TEXT PRIMARY KEY, bucket TEXT NOT NULL, queue TEXT NOT NULL, rule TEXT NOT NULL
         );
         CREATE INDEX IF NOT EXISTS notification_bucket ON notification_rules(bucket,queue);
         CREATE TABLE IF NOT EXISTS notification_outbox(
            seq INTEGER PRIMARY KEY, queue TEXT NOT NULL, body TEXT NOT NULL
         );
         CREATE TRIGGER IF NOT EXISTS notify_create AFTER INSERT ON objects
         WHEN EXISTS(SELECT 1 FROM notification_rules WHERE bucket=NEW.bucket)
         BEGIN
            INSERT INTO notification_outbox(queue,body)
            SELECT queue,json_patch(json_object(
                'account','local','bucket',NEW.bucket,'action',action,
                'eventTime',strftime('%Y-%m-%dT%H:%M:%fZ',NEW.uploaded/1000.0,'unixepoch'),
                'object',json_object('key',NEW.key,'size',length(NEW.data),'eTag',NEW.etag)
            ),json_object('copySource',json(source)))
            FROM (
                SELECT queue,rule, json_extract(NEW.metadata,'$.:copySource') AS source,
                    CASE WHEN json_extract(NEW.metadata,'$.:copySource') IS NOT NULL THEN 'CopyObject'
                         WHEN json_extract(NEW.metadata,'$.:parts') IS NOT NULL THEN 'CompleteMultipartUpload'
                         ELSE 'PutObject' END AS action
                FROM notification_rules WHERE bucket=NEW.bucket
            )
            WHERE action IN (SELECT value FROM json_each(rule,'$.actions'))
              AND instr(NEW.key,coalesce(json_extract(rule,'$.prefix'),''))=1
              AND (coalesce(json_extract(rule,'$.suffix'),'')='' OR
                   substr(NEW.key,-length(json_extract(rule,'$.suffix')))=json_extract(rule,'$.suffix'));
         END;
         DROP TRIGGER IF EXISTS notify_delete;",
    )?;
    tx.commit()?;
    Ok(())
}

/// A deleted row only knows its upload time. Use the caller's deletion time
/// and write the event in the same transaction, replacing the wall-time trigger.
pub fn delete_object(db: &Connection, bucket: &str, key: &str, now: i64) -> Result<()> {
    ensure!(!db.is_autocommit(), "R2 deletion requires a transaction");
    if db.execute(
        "DELETE FROM objects WHERE bucket=? AND key=?",
        [bucket, key],
    )? != 0
    {
        db.prepare_cached(
            "INSERT INTO notification_outbox(queue,body)
             SELECT queue,json_object('account','local','bucket',?1,'action','DeleteObject',
                 'eventTime',?3,'object',json_object('key',?2))
             FROM notification_rules
             WHERE bucket=?1 AND 'DeleteObject' IN (SELECT value FROM json_each(rule,'$.actions'))
               AND instr(?2,coalesce(json_extract(rule,'$.prefix'),''))=1
               AND (coalesce(json_extract(rule,'$.suffix'),'')='' OR
                    substr(?2,-length(json_extract(rule,'$.suffix')))=json_extract(rule,'$.suffix'))"
        )?.execute(params![bucket,key,iso(now)?])?;
    }
    Ok(())
}

// Keep the R2 file attached only for the transfer. Otherwise BEGIN IMMEDIATE
// on an unrelated queue operation would also reserve the object store.
pub(super) fn with_events<T>(
    db: &Connection,
    now: i64,
    configure: bool,
    f: impl FnOnce(&Connection) -> Result<T>,
) -> Result<T> {
    if !configure
        && !db.query_row("SELECT EXISTS(SELECT 1 FROM r2_producers)", [], |r| {
            r.get::<_, bool>(0)
        })?
    {
        return transaction(db, f);
    }
    let path = db
        .path()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| invalid("R2 notifications require a file store"))?;
    let file = std::path::Path::new(path).with_file_name("r2.sqlite");
    ensure!(file.is_file(), invalid("R2 store unavailable"));
    db.execute(
        "ATTACH DATABASE ? AS r2",
        [file.to_str().ok_or_else(|| invalid("Invalid state path"))?],
    )?;
    let result = transaction(db, |db| {
        db.execute(
            "INSERT INTO messages(queue,id,body,kind,source,sent,available,expires,ref)
             SELECT q.id,lower(hex(randomblob(16))),cast(e.body AS blob),'json','r2_bucket',?1,
                ?1+1000*json_extract(q.settings,'$.delivery_delay'),
                ?1+1000*json_extract(q.settings,'$.message_retention_period'),lower(hex(randomblob(16)))
             FROM r2.notification_outbox e JOIN queues q ON q.id=e.queue ORDER BY e.seq",
            [now],
        )?;
        db.execute("DELETE FROM r2.notification_outbox", [])?;
        f(db)
    });
    db.execute_batch("DETACH DATABASE r2")?;
    result
}

fn rules(db: &Connection, bucket: &str) -> Result<BTreeMap<String, Value>> {
    let mut groups = BTreeMap::new();
    let mut stmt = db.prepare(
        "SELECT queue,q.name,rule FROM r2.notification_rules n JOIN queues q ON q.id=n.queue
         WHERE n.bucket=? ORDER BY n.rowid",
    )?;
    let mut rows = stmt.query([bucket])?;
    while let Some(row) = rows.next()? {
        let queue: String = row.get(0)?;
        let name: String = row.get(1)?;
        let rule: Value = serde_json::from_str(&row.get::<_, String>(2)?)?;
        let config = groups
            .entry(queue.clone())
            .or_insert_with(|| json!({"queueId":queue,"queueName":name,"rules":[]}));
        config["rules"].as_array_mut().unwrap().push(rule);
    }
    Ok(groups)
}

fn overlap(a: &Value, b: &Value) -> bool {
    let (ap, bp) = (
        a["prefix"].as_str().unwrap_or(""),
        b["prefix"].as_str().unwrap_or(""),
    );
    let (asuf, bsuf) = (
        a["suffix"].as_str().unwrap_or(""),
        b["suffix"].as_str().unwrap_or(""),
    );
    (ap.starts_with(bp) || bp.starts_with(ap))
        && (asuf.ends_with(bsuf) || bsuf.ends_with(asuf))
        && a["actions"]
            .as_array()
            .unwrap()
            .iter()
            .any(|action| b["actions"].as_array().unwrap().contains(action))
}

fn add(
    db: &Connection,
    bucket: &str,
    key: &str,
    request: &Value,
    now: i64,
    groups: &BTreeMap<String, Value>,
) -> Result<()> {
    fields(request, &["rules"])?;
    let incoming = request["rules"]
        .as_array()
        .filter(|v| !v.is_empty())
        .ok_or_else(|| invalid("Expected rules"))?;
    let mut prior: Vec<_> = groups
        .values()
        .flat_map(|g| g["rules"].as_array().unwrap())
        .collect();
    ensure!(
        prior.len() + incoming.len() <= 100,
        invalid("Too many bucket rules")
    );
    for rule in incoming {
        fields(rule, &["actions", "description", "prefix", "suffix"])?;
        for name in ["description", "prefix", "suffix"] {
            ensure!(
                rule.get(name).is_none_or(Value::is_string),
                invalid("Invalid rule field")
            );
        }
        let actions = rule["actions"]
            .as_array()
            .filter(|v| !v.is_empty())
            .ok_or_else(|| invalid("Expected actions"))?;
        let mut seen = BTreeSet::new();
        for action in actions {
            ensure!(
                action
                    .as_str()
                    .is_some_and(|s| ACTIONS.contains(&s) && seen.insert(s)),
                invalid("Invalid or repeated R2 action")
            );
        }
        ensure!(
            !prior.iter().any(|old| overlap(old, rule)),
            conflict("Overlapping notification rules")
        );
        prior.push(rule);
        let mut saved = rule.clone();
        let id = Uuid::new_v4().to_string();
        saved["ruleId"] = json!(id);
        saved["createdAt"] = json!(iso(now)?);
        db.execute(
            "INSERT INTO r2.notification_rules(id,bucket,queue,rule) VALUES(?,?,?,?)",
            params![id, bucket, key, saved.to_string()],
        )?;
    }
    db.execute(
        "INSERT OR IGNORE INTO r2_producers(queue,bucket) VALUES(?,?)",
        [key, bucket],
    )?;
    Ok(())
}

pub(super) fn configure(
    db: &Connection,
    verb: &str,
    bucket: &str,
    parts: &[&str],
    request: Option<&Value>,
    now: i64,
) -> Result<Option<Value>> {
    ensure!(
        db.query_row(
            "SELECT EXISTS(SELECT 1 FROM temp.queue_buckets WHERE name=?)",
            [bucket],
            |r| r.get::<_, bool>(0)
        )?,
        Failure(StatusCode::NOT_FOUND, 1003, "Unknown bucket".into())
    );
    let mut groups = rules(db, bucket)?;
    if parts.is_empty() && verb == "GET" {
        return Ok(Some(
            json!({"bucketName":bucket,"queues":groups.into_values().collect::<Vec<_>>()}),
        ));
    }
    let ["queues", key] = parts else {
        return Err(invalid("Invalid notification route").into());
    };
    let q = Queue::load(db, "local", key)?;
    match verb {
        "GET" => {
            return Ok(Some(groups.remove(*key).unwrap_or_else(
                || json!({"queueId":key,"queueName":q.name,"rules":[]}),
            )));
        }
        "PUT" => add(
            db,
            bucket,
            key,
            request.ok_or_else(|| invalid("Missing rules"))?,
            now,
            &groups,
        )?,
        "DELETE" => {
            if let Some(request) = request {
                fields(request, &["ruleIds"])?;
                let ids = request["ruleIds"]
                    .as_array()
                    .filter(|v| !v.is_empty())
                    .ok_or_else(|| invalid("Expected ruleIds"))?;
                for id in ids {
                    let id = id
                        .as_str()
                        .filter(|s| !s.is_empty())
                        .ok_or_else(|| invalid("Invalid rule ID"))?;
                    db.execute(
                        "DELETE FROM r2.notification_rules WHERE id=? AND queue=? AND bucket=?",
                        params![id, key, bucket],
                    )?;
                }
            } else {
                db.execute(
                    "DELETE FROM r2.notification_rules WHERE queue=? AND bucket=?",
                    params![key, bucket],
                )?;
            }
            db.execute(
                "DELETE FROM r2_producers WHERE queue=?1 AND bucket=?2 AND NOT EXISTS
                (SELECT 1 FROM r2.notification_rules WHERE queue=?1 AND bucket=?2)",
                params![key, bucket],
            )?;
        }
        _ => return Err(invalid("Unsupported notification method").into()),
    }
    Ok(None)
}
