//! SQLite-backed Queues. Every delivery and settlement runs in the same kind
//! of immediate transaction, whether requested over HTTP or by workerd.
use anyhow::{Result, ensure};
use axum::http::StatusCode;
use base64::{Engine, engine::general_purpose::STANDARD};
use chrono::{DateTime, SecondsFormat, Utc};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use uuid::Uuid;

#[path = "queues/api.rs"]
mod api;
#[path = "queues/discovery.rs"]
mod discovery;
#[path = "queues/metrics.rs"]
mod metrics;
#[path = "queues/notifications.rs"]
mod notifications;
pub use api::handle;
pub use discovery::{consumers, sync_producers};
pub use notifications::{delete_object, init_r2};

const MAX_BATCH: usize = 100;
const MAX_DELAY: u32 = 86_400;
const MAX_RETRIES: u32 = 100;
const VISIBILITY_MS: u32 = 30_000;
const MAX_VISIBILITY_MS: u32 = 43_200_000;
const WORKER_LEASE_MS: u32 = 900_000;

pub fn init(db: &Connection) -> Result<()> {
    db.execute_batch(
        "PRAGMA journal_mode=WAL;
         PRAGMA foreign_keys=ON;
         CREATE TABLE IF NOT EXISTS queues(
            id TEXT PRIMARY KEY, account TEXT NOT NULL, name TEXT NOT NULL,
            jurisdiction TEXT, created TEXT NOT NULL, modified TEXT NOT NULL,
            settings TEXT NOT NULL, consumer TEXT,
            dlq TEXT REFERENCES queues(id) ON DELETE RESTRICT,
            purged TEXT, UNIQUE(account,name)
         );
         CREATE INDEX IF NOT EXISTS target ON queues(dlq);
         CREATE TABLE IF NOT EXISTS producers(
            queue TEXT NOT NULL REFERENCES queues(id) ON DELETE CASCADE,
            script TEXT NOT NULL, PRIMARY KEY(queue,script)
         );
         CREATE TEMP TABLE IF NOT EXISTS queue_buckets(name TEXT PRIMARY KEY);
         CREATE TEMP TABLE IF NOT EXISTS cli_producers(queue TEXT PRIMARY KEY);
         CREATE TABLE IF NOT EXISTS r2_producers(
            queue TEXT NOT NULL REFERENCES queues(id) ON DELETE CASCADE,
            bucket TEXT NOT NULL, PRIMARY KEY(queue,bucket)
         );
         CREATE TABLE IF NOT EXISTS publishes(
            queue TEXT PRIMARY KEY REFERENCES queues(id) ON DELETE CASCADE,
            second INTEGER NOT NULL, writes INTEGER NOT NULL
         );
         CREATE TABLE IF NOT EXISTS messages(
            seq INTEGER PRIMARY KEY, queue TEXT NOT NULL REFERENCES queues(id) ON DELETE CASCADE,
            id TEXT UNIQUE NOT NULL, body BLOB NOT NULL, kind TEXT NOT NULL, source TEXT NOT NULL,
            sent INTEGER NOT NULL, available INTEGER NOT NULL, expires INTEGER NOT NULL,
            attempts INTEGER NOT NULL DEFAULT 0, ref TEXT UNIQUE NOT NULL,
            lease TEXT UNIQUE, deadline INTEGER, http INTEGER
         );
         CREATE INDEX IF NOT EXISTS ready ON messages(queue,available,seq) WHERE lease IS NULL;
         CREATE INDEX IF NOT EXISTS retention ON messages(queue,expires);
         CREATE INDEX IF NOT EXISTS backlog ON messages(queue,sent,length(body));
         CREATE INDEX IF NOT EXISTS timeout ON messages(queue,deadline) WHERE lease IS NOT NULL;
         CREATE TABLE IF NOT EXISTS worker_policy(
            message TEXT PRIMARY KEY REFERENCES messages(id) ON DELETE CASCADE,
            delay INTEGER NOT NULL, retries INTEGER NOT NULL, dlq TEXT, batch TEXT
         );
         CREATE INDEX IF NOT EXISTS worker_target ON worker_policy(dlq);
         CREATE TRIGGER IF NOT EXISTS clear_worker_policy AFTER UPDATE OF lease ON messages
            WHEN OLD.lease IS NOT NULL AND NEW.lease IS NULL
            BEGIN DELETE FROM worker_policy WHERE message=OLD.id; END;
         CREATE TABLE IF NOT EXISTS late_acks(
            lease TEXT PRIMARY KEY, message TEXT NOT NULL REFERENCES messages(id) ON DELETE CASCADE
         );
         CREATE INDEX IF NOT EXISTS previous ON late_acks(message);",
    )?;
    if db.path().is_none_or(str::is_empty) {
        db.execute_batch(
            "CREATE TEMP TABLE IF NOT EXISTS queue_store AS SELECT hex(randomblob(16)) AS id",
        )?;
    }
    // Older stores have leases with retry policies but no invocation ID.
    let migration = rusqlite::Transaction::new_unchecked(db, TransactionBehavior::Immediate)?;
    if !migration.query_row(
        "SELECT EXISTS(SELECT 1 FROM pragma_table_info('worker_policy') WHERE name='batch')",
        [],
        |r| r.get::<_, bool>(0),
    )? {
        migration.execute_batch("ALTER TABLE worker_policy ADD COLUMN batch TEXT")?;
    }
    migration.commit()?;
    Ok(())
}

#[derive(Debug)]
struct Failure(StatusCode, u32, String);

impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.2)
    }
}
impl std::error::Error for Failure {}

fn invalid(reason: impl Into<String>) -> Failure {
    Failure(StatusCode::BAD_REQUEST, 1001, reason.into())
}

fn conflict(reason: &str) -> Failure {
    Failure(StatusCode::CONFLICT, 1002, reason.into())
}

fn id() -> String {
    Uuid::new_v4().simple().to_string()
}

fn iso(ms: i64) -> Result<String> {
    Ok(DateTime::from_timestamp_millis(ms)
        .ok_or_else(|| invalid("Invalid timestamp"))?
        .to_rfc3339_opts(SecondsFormat::Millis, true))
}

fn after(now: i64, seconds: u32) -> i64 {
    now.saturating_add(i64::from(seconds) * 1000)
}

fn check_name(name: &str) -> Result<()> {
    ensure!(
        (1..=63).contains(&name.len())
            && !name.starts_with('-')
            && !name.ends_with('-')
            && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-'),
        invalid("Invalid queue_name")
    );
    Ok(())
}

#[derive(Deserialize, Serialize)]
#[serde(default, deny_unknown_fields)]
struct Settings {
    delivery_delay: u32,
    delivery_paused: bool,
    message_retention_period: u32,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            delivery_delay: 0,
            delivery_paused: false,
            message_retention_period: 345_600,
        }
    }
}

#[derive(Serialize, Deserialize)]
struct Consumer {
    consumer_id: String,
    created_on: String,
    #[serde(rename = "type")]
    kind: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    script_name: Option<String>,
    settings: Value,
}

#[derive(Clone, Copy, Serialize)]
struct Metrics {
    backlog_count: i64,
    backlog_bytes: i64,
    oldest_message_timestamp_ms: i64,
}

struct Queue {
    id: String,
    name: String,
    account: String,
    jurisdiction: Option<String>,
    created: String,
    modified: String,
    settings: Settings,
    consumer: Option<Consumer>,
    dlq: Option<String>,
    purged: Option<String>,
}

impl Queue {
    fn load(db: &Connection, account: &str, key: &str) -> Result<Self> {
        let mut stmt = db.prepare_cached(
            "SELECT q.name,q.jurisdiction,q.created,q.modified,q.settings,q.consumer,d.name,q.purged
             FROM queues q LEFT JOIN queues d ON d.id=q.dlq WHERE q.account=? AND q.id=?")?;
        let mut rows = stmt.query([account, key])?;
        let r = rows
            .next()?
            .ok_or_else(|| Failure(StatusCode::NOT_FOUND, 1003, "Queue not found".into()))?;
        Ok(Self {
            id: key.into(),
            account: account.into(),
            name: r.get(0)?,
            jurisdiction: r.get(1)?,
            created: r.get(2)?,
            modified: r.get(3)?,
            settings: serde_json::from_str(&r.get::<_, String>(4)?)?,
            consumer: r
                .get::<_, Option<String>>(5)?
                .as_deref()
                .map(serde_json::from_str)
                .transpose()?,
            dlq: r.get(6)?,
            purged: r.get(7)?,
        })
    }

    fn named(db: &Connection, account: &str, name: &str) -> Result<Option<String>> {
        Ok(db
            .query_row(
                "SELECT id FROM queues WHERE account=? AND name=?",
                [account, name],
                |r| r.get(0),
            )
            .optional()?)
    }

    fn create(
        db: &Connection,
        account: &str,
        name: &str,
        jurisdiction: Option<&str>,
        settings: &Settings,
        now: i64,
    ) -> Result<String> {
        check_name(name)?;
        ensure!(
            Self::named(db, account, name)?.is_none(),
            conflict("Queue already exists")
        );
        let key = id();
        db.execute(
            "INSERT INTO queues(id,account,name,jurisdiction,created,modified,settings)
             VALUES(?1,?2,?3,?4,?5,?5,?6)",
            params![
                key,
                account,
                name,
                jurisdiction,
                iso(now)?,
                serde_json::to_string(settings)?
            ],
        )?;
        Ok(key)
    }

    fn local(db: &Connection, name: &str, now: i64) -> Result<Self> {
        let key = match Self::named(db, "local", name)? {
            Some(key) => key,
            None => Self::create(db, "local", name, None, &Settings::default(), now)?,
        };
        Self::load(db, "local", &key)
    }

    fn target(&self, db: &Connection, name: &str, now: i64) -> Result<Self> {
        ensure!(
            name != self.name,
            invalid("A queue cannot be its own dead letter queue")
        );
        let key = match Self::named(db, &self.account, name)? {
            Some(key) => key,
            None => Self::create(
                db,
                &self.account,
                name,
                self.jurisdiction.as_deref(),
                &Settings::default(),
                now,
            )?,
        };
        let queue = Self::load(db, &self.account, &key)?;
        ensure!(
            queue.jurisdiction == self.jurisdiction,
            invalid("Dead letter queue jurisdiction mismatch")
        );
        Ok(queue)
    }

    fn setting(&self, name: &str, default: u32) -> u32 {
        self.consumer
            .as_ref()
            .and_then(|c| c.settings[name].as_u64())
            .map_or(default, |n| n as u32)
    }

    fn metrics(&self, db: &Connection) -> Result<Metrics> {
        let (count, bytes, oldest): (i64, i64, i64) = db.query_row(
            "SELECT count(*),coalesce(sum(length(body)),0),coalesce(min(sent),0)
             FROM messages WHERE queue=?",
            [&self.id],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
        )?;
        Ok(Metrics {
            backlog_count: count,
            backlog_bytes: bytes,
            oldest_message_timestamp_ms: oldest,
        })
    }

    fn insert(
        &self,
        db: &Connection,
        body: &[u8],
        kind: &str,
        source: &str,
        delay: u32,
        now: i64,
    ) -> Result<()> {
        db.prepare_cached(
            "INSERT INTO messages(queue,id,body,kind,source,sent,available,expires,ref)
             VALUES(?,?,?,?,?,?,?,?,?)",
        )?
        .execute(params![
            self.id,
            id(),
            body,
            kind,
            source,
            now,
            after(now, delay),
            after(now, self.settings.message_retention_period),
            id()
        ])?;
        Ok(())
    }

    fn send(
        &self,
        db: &Connection,
        messages: &[Value],
        delay: u32,
        worker: bool,
        now: i64,
    ) -> Result<Metrics> {
        ensure!(
            (1..=MAX_BATCH).contains(&messages.len()),
            invalid("Expected 1 to 100 messages")
        );
        let mut total = 0;
        for msg in messages {
            fields(msg, &["body", "content_type", "delay_seconds"])?;
            let delay = number(msg, "delay_seconds", delay, 0, MAX_DELAY)?;
            let payload = msg
                .get("body")
                .ok_or_else(|| invalid("Missing message body"))?;
            let kind = match msg.get("content_type") {
                None if !worker && payload.is_string() => "text",
                None if !worker => "json",
                _ => string(msg, "content_type")?,
            };
            let body = if worker {
                let bytes = STANDARD
                    .decode(
                        payload
                            .as_str()
                            .ok_or_else(|| invalid("Expected base64 body"))?,
                    )
                    .map_err(|_| invalid("Invalid base64"))?;
                match kind {
                    "text" => {
                        std::str::from_utf8(&bytes).map_err(|_| invalid("Invalid UTF-8"))?;
                    }
                    "json" => {
                        serde_json::from_slice::<Value>(&bytes)
                            .map_err(|_| invalid("Invalid JSON body"))?;
                    }
                    "bytes" | "v8" => {}
                    _ => return Err(invalid("Invalid content_type").into()),
                }
                bytes
            } else {
                match kind {
                    "text" => payload
                        .as_str()
                        .ok_or_else(|| invalid("Expected text body"))?
                        .as_bytes()
                        .to_vec(),
                    "json" if payload.is_object() => serde_json::to_vec(payload)?,
                    "json" => return Err(invalid("Expected a JSON object body").into()),
                    _ => return Err(invalid("REST accepts text or json").into()),
                }
            };
            total += body.len();
            ensure!(
                body.len() <= 128_000 && total <= 256_000,
                Failure(
                    StatusCode::PAYLOAD_TOO_LARGE,
                    1004,
                    "Message or batch too large".into()
                )
            );
            self.insert(
                db,
                &body,
                kind,
                if worker { "worker" } else { "http" },
                delay,
                now,
            )?;
        }
        // A fixed UTC second gives the same answer across retries and
        // restarts. An unsuccessful batch rolls back both inserts and quota.
        let writes: u32 = db.query_row(
            "INSERT INTO publishes(queue,second,writes) VALUES(?1,?2,?3)
             ON CONFLICT(queue) DO UPDATE SET second=?2,
             writes=CASE WHEN second=?2 THEN writes+?3 ELSE ?3 END RETURNING writes",
            params![self.id, now.div_euclid(1000), messages.len()],
            |r| r.get(0),
        )?;
        ensure!(
            writes <= 5000,
            Failure(
                StatusCode::TOO_MANY_REQUESTS,
                1007,
                "Too Many Requests".into()
            )
        );
        let metrics = self.metrics(db)?;
        ensure!(
            metrics.backlog_bytes <= 25_000_000_000,
            Failure(
                StatusCode::INSUFFICIENT_STORAGE,
                1008,
                "Storage Limit Exceeded".into()
            )
        );
        Ok(metrics)
    }

    fn read(
        &self,
        db: &Connection,
        mode: Read,
        limit: usize,
        visibility: u32,
        now: i64,
    ) -> Result<Vec<Value>> {
        let leasing = matches!(mode, Read::Worker | Read::Pull);
        if leasing && self.settings.delivery_paused {
            ensure!(mode == Read::Worker, conflict("queue_delivery_paused"));
            return Ok(vec![]);
        }
        let mut stmt = db.prepare_cached(
            "SELECT id,body,kind,source,sent,attempts,ref FROM messages
             WHERE queue=? AND lease IS NULL AND available<=? ORDER BY available,seq LIMIT ?",
        )?;
        let mut rows = stmt.query(params![self.id, now, limit.min(MAX_BATCH)])?;
        let mut out = Vec::new();
        while let Some(row) = rows.next()? {
            let key: String = row.get(0)?;
            let bytes: Vec<u8> = row.get(1)?;
            let kind: String = row.get(2)?;
            let source: String = row.get(3)?;
            let timestamp: i64 = row.get(4)?;
            let attempts: i64 = row.get(5)?;
            let reference: String = row.get(6)?;
            let body = if mode != Read::Worker && kind == "text" {
                String::from_utf8(bytes)?
            } else {
                STANDARD.encode(bytes)
            };
            let mut msg = json!({"id":key,"body":body,"timestamp_ms":timestamp,"attempts":attempts+i64::from(leasing)});
            if mode == Read::Worker {
                msg["content_type"] = json!(kind);
            } else {
                msg["metadata"] = json!({"CF-Content-Type":kind,"CF-sourceMessageSource":source});
            }
            if leasing {
                msg["lease_id"] = json!(id());
            } else if mode == Read::Peek {
                msg["ref"] = json!(reference);
            } else {
                msg["lease_id"] = json!(reference);
            }
            out.push(msg);
        }
        drop(rows);
        // Finish the SELECT before changing the partial index it scans.
        if leasing {
            let mut update = db.prepare_cached(
                "UPDATE messages SET attempts=attempts+1,lease=?,deadline=?,http=? WHERE id=?",
            )?;
            for msg in &out {
                update.execute(params![
                    msg["lease_id"].as_str(),
                    now.saturating_add(i64::from(visibility)),
                    mode == Read::Pull,
                    msg["id"].as_str()
                ])?;
            }
        }
        Ok(out)
    }

    // A timeout acts like an implicit retry at the deadline, even if the
    // next request comes much later. Preserve HTTP IDs for permissive late ack.
    fn expire(&self, db: &Connection, now: i64) -> Result<()> {
        // Process timeouts that preceded retention first. If both elapsed
        // while offline, the DLQ may already own the message.
        let leases = db
            .prepare_cached(
                "SELECT lease,deadline,http FROM messages WHERE queue=? AND lease IS NOT NULL
             AND deadline<=? AND deadline<expires ORDER BY deadline,seq",
            )?
            .query_map(params![self.id, now], |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, i64>(1)?,
                    r.get::<_, bool>(2)?,
                ))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        for (lease, deadline, http) in leases {
            if http {
                db.execute(
                    "INSERT INTO late_acks SELECT lease,id FROM messages WHERE lease=?",
                    [&lease],
                )?;
            }
            let (delay, retries) = db.query_row(
                "SELECT delay,retries FROM worker_policy p JOIN messages m ON m.id=p.message WHERE m.lease=?",
                [&lease], |r| Ok((r.get(0)?, r.get(1)?))
            ).optional()?.unwrap_or_else(|| (self.setting("retry_delay", 0), self.setting("max_retries", 3)));
            self.retry(db, &lease, delay, retries, self.dlq.as_deref(), deadline)?;
        }
        db.execute(
            "DELETE FROM messages WHERE queue=? AND expires<=?",
            params![self.id, now],
        )?;
        Ok(())
    }

    fn retry(
        &self,
        db: &Connection,
        lease: &str,
        delay: u32,
        max_retries: u32,
        dlq: Option<&str>,
        now: i64,
    ) -> Result<bool> {
        ensure!(
            delay <= MAX_DELAY && max_retries <= MAX_RETRIES,
            invalid("Invalid retry policy")
        );
        let delivery: Option<(u32, Option<String>)> = db
            .query_row(
                "SELECT m.attempts, CASE WHEN p.message IS NULL THEN ?3 ELSE p.dlq END
                 FROM messages m LEFT JOIN worker_policy p ON p.message=m.id
                 WHERE m.queue=?1 AND m.lease=?2",
                params![self.id, lease, dlq],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .optional()?;
        let Some((attempts, destination)) = delivery else {
            return Ok(false);
        };
        if attempts > max_retries {
            if let Some(name) = destination.as_deref() {
                let target = self.target(db, name, now)?;
                let (body, kind): (Vec<u8>, String) = db.query_row(
                    "SELECT body,kind FROM messages WHERE lease=?",
                    [lease],
                    |r| Ok((r.get(0)?, r.get(1)?)),
                )?;
                target.insert(db, &body, &kind, "dlq", target.settings.delivery_delay, now)?;
            }
            db.execute("DELETE FROM messages WHERE lease=?", [lease])?;
        } else {
            db.execute(
                "UPDATE messages SET lease=NULL,deadline=NULL,http=NULL,available=? WHERE lease=?",
                params![after(now, delay), lease],
            )?;
        }
        Ok(true)
    }

    fn ack(&self, db: &Connection, lease: &str, http: bool) -> Result<bool> {
        Ok(db.execute(
            "DELETE FROM messages WHERE queue=?1 AND ((lease=?2 AND http=?3) OR
             (?3 AND id=(SELECT message FROM late_acks WHERE lease=?2)))",
            params![self.id, lease, http],
        )? > 0)
    }
}

#[derive(Clone, Copy, PartialEq)]
enum Read {
    Worker,
    Pull,
    Peek,
    Preview,
}

fn fields(v: &Value, allowed: &[&str]) -> Result<()> {
    for name in v
        .as_object()
        .ok_or_else(|| invalid("Expected an object"))?
        .keys()
    {
        ensure!(
            allowed.contains(&name.as_str()),
            invalid(format!("Unknown field {name}"))
        );
    }
    Ok(())
}

fn string<'a>(v: &'a Value, name: &str) -> Result<&'a str> {
    Ok(v[name]
        .as_str()
        .filter(|s| !s.is_empty())
        .ok_or_else(|| invalid(format!("Expected {name}")))?)
}

fn number(v: &Value, name: &str, default: u32, min: u32, max: u32) -> Result<u32> {
    let Some(value) = v.get(name) else {
        return Ok(default);
    };
    Ok(value
        .as_u64()
        .filter(|n| (min as u64..=max as u64).contains(n))
        .ok_or_else(|| invalid(format!("{name} must be an integer in {min}..={max}")))?
        as u32)
}

fn parse<T: serde::de::DeserializeOwned>(v: &Value) -> Result<T> {
    Ok(T::deserialize(v).map_err(|e| invalid(e.to_string()))?)
}

// Sweep incoming DLQ sources before the destination. A poll of the DLQ
// itself must observe expired final attempts without another source poll.
fn sweep(db: &Connection, queue: &Queue, now: i64) -> Result<()> {
    let incoming = db
        .prepare_cached(
            "SELECT id FROM queues WHERE dlq=? UNION
            SELECT m.queue FROM worker_policy p JOIN messages m ON m.id=p.message
            JOIN queues q ON q.id=m.queue WHERE p.dlq=? AND q.account=?",
        )?
        .query_map([&queue.id, &queue.name, &queue.account], |r| {
            r.get::<_, String>(0)
        })?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for key in incoming {
        Queue::load(db, &queue.account, &key)?.expire(db, now)?;
    }
    queue.expire(db, now)
}

fn transaction<T>(db: &Connection, f: impl FnOnce(&Connection) -> Result<T>) -> Result<T> {
    let tx = rusqlite::Transaction::new_unchecked(db, TransactionBehavior::Immediate)?;
    let before = db.total_changes();
    let result = f(&tx)?;
    tx.commit()?;
    if db.total_changes() != before
        && db.path().is_none_or(str::is_empty)
        && let Err(error) = metrics::publish(db)
    {
        eprintln!("Queue metrics: {error:#}");
    }
    Ok(result)
}

/// Register the standalone workerd app separately from the deployed fleet.
/// Temporary rows disappear automatically when CLI bindings change on restart.
pub fn configure_bindings(
    db: &Connection,
    bindings: &[String],
    buckets: &std::collections::BTreeSet<String>,
    now: i64,
) -> Result<()> {
    transaction(db, |db| {
        db.execute_batch("DELETE FROM temp.cli_producers; DELETE FROM temp.queue_buckets;")?;
        for bucket in buckets {
            db.execute("INSERT INTO temp.queue_buckets(name) VALUES(?)", [bucket])?;
        }
        for spec in bindings {
            let (_, name) = spec
                .split_once('=')
                .ok_or_else(|| invalid("Expected BINDING=queue"))?;
            let key = Queue::local(db, name, now)?.id;
            db.execute(
                "INSERT OR IGNORE INTO temp.cli_producers(queue) VALUES(?)",
                [key],
            )?;
        }
        Ok(())
    })
}

pub fn ensure_queue(db: &mut Connection, name: &str, now: i64) -> Result<String> {
    transaction(db, |db| Ok(Queue::local(db, name, now)?.id))
}

pub fn send_batch(db: &mut Connection, name: &str, messages: &Value, now: i64) -> Result<()> {
    transaction(db, |db| {
        let queue = Queue::local(db, name, now)?;
        sweep(db, &queue, now)?;
        queue.send(
            db,
            messages
                .as_array()
                .ok_or_else(|| invalid("Expected messages"))?,
            queue.settings.delivery_delay,
            true,
            now,
        )?;
        Ok(())
    })
}

pub fn reserve(
    db: &mut Connection,
    name: &str,
    limit: usize,
    now: i64,
    delay: u32,
    retries: u32,
    dlq: Option<&str>,
) -> Result<Vec<Value>> {
    transaction(db, |db| {
        let queue = Queue::local(db, name, now)?;
        sweep(db, &queue, now)?;
        // Discovery and reservation can race with another dispatch. Recheck
        // the size, deadline and invocation cap inside the lease transaction.
        let limit = if queue.consumer.is_some() {
            if !queue.worker_ready(db, now)? {
                return Ok(vec![]);
            }
            limit.min(queue.worker_size())
        } else {
            limit
        };
        let messages = queue.read(db, Read::Worker, limit, WORKER_LEASE_MS, now)?;
        let batch = id();
        for msg in &messages {
            db.execute(
                "INSERT INTO worker_policy(message,delay,retries,dlq,batch) VALUES(?,?,?,?,?)",
                params![
                    msg["id"].as_str(),
                    delay,
                    retries,
                    dlq.filter(|s| !s.is_empty()),
                    batch
                ],
            )?;
        }
        Ok(messages)
    })
}

pub fn settle(
    db: &mut Connection,
    name: &str,
    lease_id: &str,
    retry_delay: Option<u32>,
    max_retries: u32,
    dlq: Option<&str>,
    now: i64,
) -> Result<()> {
    transaction(db, |db| {
        let queue = Queue::local(db, name, now)?;
        sweep(db, &queue, now)?;
        match retry_delay {
            Some(seconds) => {
                queue.retry(
                    db,
                    lease_id,
                    seconds,
                    max_retries,
                    dlq.filter(|s| !s.is_empty()),
                    now,
                )?;
            }
            None => {
                queue.ack(db, lease_id, false)?;
            }
        }
        Ok(())
    })
}
