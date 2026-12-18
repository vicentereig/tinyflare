use super::*;
use std::collections::BTreeSet;

const WORKER_SIZE: u32 = 10;
const WAIT_MS: u32 = 5_000;
pub(super) const MAX_CONCURRENCY: u32 = 250;

pub(super) fn check_script(name: &str) -> Result<()> {
    ensure!(
        (1..=63).contains(&name.len())
            && name
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_')),
        invalid("Invalid script_name")
    );
    Ok(())
}

/// Replace the local deployment's complete binding set atomically. Multiple
/// bindings in one script still represent a single producer.
pub fn sync_producers(db: &Connection, producers: &[(String, String)], now: i64) -> Result<()> {
    transaction(db, |db| {
        let current = db
            .prepare_cached(
                "SELECT p.queue,p.script FROM producers p JOIN queues q ON p.queue=q.id
             WHERE q.account='local'",
            )?
            .query_map([], |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)))?
            .collect::<rusqlite::Result<BTreeSet<_>>>()?;
        let mut desired = BTreeSet::new();
        for (name, script) in producers {
            check_script(script)?;
            let key = Queue::local(db, name, now)?.id;
            desired.insert((key, script.clone()));
        }
        for (queue, script) in current.difference(&desired) {
            db.execute(
                "DELETE FROM producers WHERE queue=? AND script=?",
                [queue, script],
            )?;
        }
        for (queue, script) in desired.difference(&current) {
            db.execute(
                "INSERT INTO producers(queue,script) VALUES(?,?)",
                [queue, script],
            )?;
        }
        Ok(())
    })
}

impl Queue {
    pub(super) fn producers(&self, db: &Connection) -> Result<Vec<Value>> {
        let mut producers = db
            .prepare_cached("SELECT script FROM producers WHERE queue=?1 UNION SELECT 'app' FROM temp.cli_producers WHERE queue=?1 ORDER BY 1")?
            .query_map([&self.id], |r| {
                Ok(json!({"type":"worker","script":r.get::<_,String>(0)?}))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let buckets = db
            .prepare_cached("SELECT bucket FROM r2_producers WHERE queue=? ORDER BY bucket")?
            .query_map([&self.id], |r| {
                Ok(json!({"type":"r2_bucket","bucket_name":r.get::<_,String>(0)?}))
            })?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        producers.extend(buckets);
        Ok(producers)
    }

    pub(super) fn worker_settings(&self) -> Value {
        json!({
            "batch_size": self.worker_size(),
            "max_wait_time_ms": self.setting("max_wait_time_ms", WAIT_MS),
            "max_concurrency": self.consumer.as_ref().and_then(|c| c.settings.get("max_concurrency")),
            "max_retries": self.setting("max_retries", 3),
            "retry_delay": self.setting("retry_delay", 0)
        })
    }

    pub(super) fn worker_size(&self) -> usize {
        self.setting("batch_size", WORKER_SIZE) as usize
    }

    pub(super) fn worker_ready(&self, db: &Connection, now: i64) -> Result<bool> {
        if self.settings.delivery_paused
            || self.consumer.as_ref().is_none_or(|c| c.kind != "worker")
        {
            return Ok(false);
        }
        let size = self.worker_size();
        // Start waiting only once a message is available, including after a
        // delayed send or retry. The ready index bounds this scan to one batch.
        let (count, oldest): (usize, Option<i64>) = db
            .prepare_cached(
                "SELECT count(*),min(available) FROM (
                SELECT available FROM messages WHERE queue=? AND lease IS NULL AND available<=?
                ORDER BY available,seq LIMIT ?
             )",
            )?
            .query_row(params![self.id, now, size], |r| Ok((r.get(0)?, r.get(1)?)))?;
        let wait = i64::from(self.setting("max_wait_time_ms", WAIT_MS));
        if oldest.is_none_or(|at| count < size && now.saturating_sub(at) < wait) {
            return Ok(false);
        }
        // Keep a slot occupied until the final message in its batch settles
        // or expires, even across a crash. Treat legacy leases conservatively.
        let active: u32 = db
            .prepare_cached(
                "SELECT count(DISTINCT coalesce(p.batch,p.message))
             FROM messages m JOIN worker_policy p ON p.message=m.id
             WHERE m.queue=? AND m.lease IS NOT NULL",
            )?
            .query_row([&self.id], |r| r.get(0))?;
        Ok(active < self.setting("max_concurrency", MAX_CONCURRENCY))
    }
}

/// Find push consumers eligible at this instant. No timers run in discovery.
/// The caller reserves separately and executes workerd outside SQLite.
pub fn consumers(db: &Connection, now: i64) -> Result<Vec<Value>> {
    notifications::with_events(db, now, false, |db| {
        let keys = db.prepare_cached(
            "SELECT id FROM queues WHERE account='local' AND json_extract(consumer,'$.type')='worker'
             ORDER BY name",
        )?.query_map([], |r| r.get::<_, String>(0))?
            .collect::<rusqlite::Result<Vec<_>>>()?;
        let mut ready = Vec::new();
        for key in keys {
            let queue = Queue::load(db, "local", &key)?;
            sweep(db, &queue, now)?;
            if queue.worker_ready(db, now)? {
                ready.push(json!({
                    "queue_name": queue.name,
                    "script_name": queue.consumer.as_ref().and_then(|c| c.script_name.as_deref()),
                    "settings": queue.worker_settings(),
                    "dead_letter_queue": queue.dlq.as_deref().unwrap_or("")
                }));
            }
        }
        Ok(ready)
    })
}
