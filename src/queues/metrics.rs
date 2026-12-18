//! An SSE reader never owns a transaction or the platform's queue mutex
//! between events. File stores use independent, read-only WAL snapshots.
use super::*;
use axum::{
    body::Body,
    http::HeaderMap,
    response::{IntoResponse, Response},
};
use std::{
    sync::{Arc, Mutex, Weak},
    time::Duration,
};
use tokio::{io::AsyncWriteExt, net::unix::pipe};

pub(super) fn requested(headers: &HeaderMap) -> bool {
    headers
        .get_all("accept")
        .iter()
        .filter_map(|h| h.to_str().ok())
        .flat_map(|s| s.split(','))
        .any(|item| {
            let mut fields = item.split(';');
            fields
                .next()
                .is_some_and(|s| s.trim().eq_ignore_ascii_case("text/event-stream"))
                && !fields.any(|f| {
                    f.trim().split_once('=').is_some_and(|(key, value)| {
                        key.trim().eq_ignore_ascii_case("q")
                            && value.trim().parse::<f32>().unwrap_or(0.0) <= 0.0
                    })
                })
        })
}

fn snapshot(db: &Connection, key: &str, now: i64) -> Result<Option<Metrics>> {
    Ok(db
        .prepare_cached(
            "SELECT count(m.id),coalesce(sum(length(m.body)),0),coalesce(min(m.sent),0)
         FROM queues q LEFT JOIN messages m ON m.queue=q.id AND m.expires>?
         WHERE q.id=? GROUP BY q.id",
        )?
        .query_row(params![now, key], |row| {
            Ok(Metrics {
                backlog_count: row.get(0)?,
                backlog_bytes: row.get(1)?,
                oldest_message_timestamp_ms: row.get(2)?,
            })
        })
        .optional()?)
}

// Private :memory: databases cannot be reopened by a reader. Publish
// committed snapshots instead, scoped to the connection's temporary ID.
struct Memory {
    store: String,
    key: String,
    latest: Mutex<Option<Metrics>>,
}

static READERS: Mutex<Vec<Weak<Memory>>> = Mutex::new(Vec::new());

fn store_id(db: &Connection) -> Result<String> {
    Ok(db.query_row("SELECT id FROM temp.queue_store", [], |row| row.get(0))?)
}

pub(super) fn publish(db: &Connection) -> Result<()> {
    let readers = {
        let mut readers = READERS.lock().unwrap();
        readers.retain(|r| r.strong_count() > 0);
        readers.iter().filter_map(Weak::upgrade).collect::<Vec<_>>()
    };
    if readers.is_empty() {
        return Ok(());
    }
    let store = store_id(db)?;
    for reader in readers.into_iter().filter(|r| r.store == store) {
        let data = snapshot(db, &reader.key, i64::MIN)?;
        *reader.latest.lock().unwrap() = data;
    }
    Ok(())
}

enum Reader {
    File {
        db: Connection,
        key: String,
        test_clock: bool,
    },
    Memory(Arc<Memory>),
}

impl Reader {
    fn open(db: &Connection, key: &str, initial: Metrics, test_clock: bool) -> Result<Self> {
        if let Some(path) = db.path().filter(|p| !p.is_empty()) {
            return Ok(Self::File {
                db: Connection::open_with_flags(path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)?,
                key: key.to_owned(),
                test_clock,
            });
        }
        let reader = Arc::new(Memory {
            store: store_id(db)?,
            key: key.to_owned(),
            latest: Mutex::new(Some(initial)),
        });
        let mut readers = READERS.lock().unwrap();
        readers.retain(|r| r.strong_count() > 0);
        readers.push(Arc::downgrade(&reader));
        Ok(Self::Memory(reader))
    }

    fn sample(&self) -> Result<Option<Metrics>> {
        match self {
            Self::Memory(reader) => Ok(*reader.latest.lock().unwrap()),
            Self::File {
                db,
                key,
                test_clock,
            } => {
                // In test mode only actions with a supplied clock sweep
                // retention. Never compare test timestamps to wall time.
                let now = if *test_clock {
                    i64::MIN
                } else {
                    Utc::now().timestamp_millis()
                };
                snapshot(db, key, now)
            }
        }
    }
}

pub(super) fn stream(
    db: &Connection,
    key: &str,
    initial: Metrics,
    test_clock: bool,
) -> Result<Response> {
    let mut reader = Reader::open(db, key, initial, test_clock)?;

    // reqwest's streaming File adapter provides an HTTP body for the read
    // end. The bounded pipe applies backpressure and closes on disconnect.
    let (mut output, input) = pipe::pipe()?;
    let input = tokio::fs::File::from_std(input.into_blocking_fd()?.into());
    tokio::spawn(async move {
        let mut data = initial;
        loop {
            let event = format!("data: {}\n\n", json!(data));
            if output.write_all(event.as_bytes()).await.is_err() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
            let result = tokio::task::spawn_blocking(move || (reader.sample(), reader)).await;
            match result {
                Ok((Ok(Some(next)), source)) => {
                    reader = source;
                    data = next;
                }
                Ok((Ok(None), _)) => break, // Deleted queue
                Ok((Err(err), _)) => {
                    eprintln!("Queue metrics: {err:#}");
                    break;
                }
                Err(_) => break,
            }
        }
    });
    Ok((
        [
            ("content-type", "text/event-stream"),
            ("cache-control", "no-cache"),
        ],
        Body::new(reqwest::Body::from(input)),
    )
        .into_response())
}
