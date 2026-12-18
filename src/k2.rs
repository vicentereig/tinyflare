use anyhow::Result;
use axum::{
    Json,
    http::{HeaderMap, Method, StatusCode, Uri},
    response::{IntoResponse, Response},
};
use base64::{Engine, engine::general_purpose::STANDARD};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use serde_json::{Value, json};
use uuid::Uuid;

mod admin;
mod controls;
pub use controls::guard;

const MAX_REQUEST: usize = 5_000_000;
const LEASE_MS: i64 = 300_000;
const RESPONSE_LIMIT: usize = 10_000_000;

pub fn init(db: &Connection) -> Result<()> {
    controls::configure()?;
    // Sequence numbers and opaque IDs are unique across streams. Resolve the
    // subscription within its stream before using its ID for any lease mutation.
    db.execute_batch(
        "PRAGMA journal_mode=WAL;
         PRAGMA foreign_keys=ON;
         CREATE TABLE IF NOT EXISTS streams(
             id TEXT PRIMARY KEY, account TEXT NOT NULL, name TEXT NOT NULL COLLATE NOCASE,
             settings TEXT NOT NULL, created INTEGER NOT NULL, modified INTEGER NOT NULL,
             UNIQUE(account,name)
         );
         CREATE TABLE IF NOT EXISTS records(
             seq INTEGER PRIMARY KEY AUTOINCREMENT, stream TEXT NOT NULL,
             ts INTEGER NOT NULL, payload TEXT NOT NULL
         );
         CREATE INDEX IF NOT EXISTS stream_order ON records(stream,seq);
         CREATE INDEX IF NOT EXISTS retention ON records(stream,ts);
         CREATE TABLE IF NOT EXISTS subscriptions(
             id TEXT PRIMARY KEY, stream TEXT NOT NULL, name TEXT NOT NULL COLLATE NOCASE,
             origin TEXT NOT NULL, start INTEGER NOT NULL, created INTEGER NOT NULL DEFAULT 0, UNIQUE(stream,name)
         );
         CREATE TABLE IF NOT EXISTS leases(
             batch TEXT PRIMARY KEY, sub TEXT NOT NULL REFERENCES subscriptions(id),
             worker TEXT NOT NULL, expiry INTEGER NOT NULL, UNIQUE(sub,worker)
         );
         CREATE TABLE IF NOT EXISTS deliveries(
             sub TEXT NOT NULL REFERENCES subscriptions(id),
             seq INTEGER NOT NULL REFERENCES records(seq) ON DELETE CASCADE,
             batch TEXT REFERENCES leases(batch) ON DELETE CASCADE,
             PRIMARY KEY(sub,seq)
         );
         CREATE INDEX IF NOT EXISTS by_batch ON deliveries(batch);
         CREATE INDEX IF NOT EXISTS by_record ON deliveries(seq);
         CREATE TABLE IF NOT EXISTS released(
             sub TEXT NOT NULL REFERENCES subscriptions(id),
             seq INTEGER NOT NULL REFERENCES records(seq) ON DELETE CASCADE,
             batch TEXT NOT NULL, PRIMARY KEY(sub,seq)
         );
         CREATE INDEX IF NOT EXISTS released_batch ON released(batch);
         CREATE INDEX IF NOT EXISTS released_record ON released(seq);
         CREATE TRIGGER IF NOT EXISTS remember_release BEFORE DELETE ON leases BEGIN
             INSERT INTO released(sub,seq,batch)
                 SELECT sub,seq,batch FROM deliveries WHERE batch=OLD.batch;
         END;",
    )?;
    if !db.query_row(
        "SELECT EXISTS(SELECT 1 FROM pragma_table_info('subscriptions') WHERE name='created')",
        [],
        |r| r.get::<_, bool>(0),
    )? {
        db.execute_batch(
            "ALTER TABLE subscriptions ADD COLUMN created INTEGER NOT NULL DEFAULT 0",
        )?;
    }
    Ok(())
}

fn id() -> String {
    Uuid::new_v4().simple().to_string()
}

fn envelope(result: Value) -> Value {
    json!({"success":true,"result":result,"errors":[],"messages":[]})
}

fn ok(result: Value) -> Response {
    Json(envelope(result)).into_response()
}

fn fail(producer: bool, status: StatusCode, code: u32, message: &str) -> Response {
    let body = if producer {
        json!({"success":false,"error":{"code":code,"message":message,"retryable":code == 10211}})
    } else {
        json!({"success":false,"result":null,"errors":[{"code":code,"message":message}],"messages":[]})
    };
    (status, Json(body)).into_response()
}

fn invalid(producer: bool) -> Response {
    fail(producer, StatusCode::BAD_REQUEST, 10204, "Invalid request")
}

fn identifier(s: &str) -> bool {
    !s.is_empty()
        && s.bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-'))
}

fn target(uri: &Uri) -> Option<(&str, &str)> {
    uri.path()
        .strip_prefix("/k2/")?
        .split_once('/')
        .filter(|(s, _)| identifier(s))
}

fn media_ok(headers: &HeaderMap) -> bool {
    headers
        .get("content-type")
        .and_then(|v| v.to_str().ok())
        .and_then(|v| v.split(';').next())
        .is_some_and(|s| s.trim().eq_ignore_ascii_case("application/json"))
}

fn json_body(body: &[u8]) -> Option<Value> {
    let raw = body.strip_prefix(b"\xef\xbb\xbf").unwrap_or(body);
    serde_json::from_slice::<Value>(raw)
        .ok()
        .filter(Value::is_object)
}

fn worker_id(body: &Value) -> Option<&str> {
    body["worker_id"]
        .as_str()
        .filter(|w| !w.is_empty() && w.chars().count() <= 256)
}

fn poll(body: &Value) -> Option<(&str, i64)> {
    if body.as_object()?.len() != 2 {
        return None;
    }
    let max = body["max_records"]
        .as_f64()
        .filter(|n| n.fract() == 0.0 && (1.0..=10_000.0).contains(n))?;
    Some((worker_id(body)?, max as i64))
}

fn clock(headers: &HeaderMap, test_clock: bool) -> Option<i64> {
    match headers.get("x-test-time").filter(|_| test_clock) {
        Some(v) => v.to_str().ok()?.parse().ok(),
        None => Some(chrono::Utc::now().timestamp_millis()),
    }
}

fn decode(headers: &HeaderMap, body: &[u8], producer: bool) -> Result<Value, Box<Response>> {
    if !media_ok(headers) {
        return Err(Box::new(fail(
            producer,
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            10205,
            "JSON required",
        )));
    }
    let oversized = || {
        fail(
            producer,
            StatusCode::PAYLOAD_TOO_LARGE,
            10206,
            "Request too large",
        )
    };
    if body.len() > MAX_REQUEST {
        return Err(Box::new(oversized()));
    }
    let mut expanded = Vec::new();
    let body = match headers.get("content-encoding") {
        None => body,
        Some(value) if producer && value.as_bytes().eq_ignore_ascii_case(b"gzip") => {
            use std::io::Read;
            let decoder = flate2::read::MultiGzDecoder::new(body);
            // Bound decompression before parsing JSON or starting an append.
            if decoder
                .take((MAX_REQUEST + 1) as u64)
                .read_to_end(&mut expanded)
                .is_err()
            {
                return Err(Box::new(invalid(producer)));
            }
            if expanded.len() > MAX_REQUEST {
                return Err(Box::new(oversized()));
            }
            expanded.as_slice()
        }
        Some(_) => {
            return Err(Box::new(
                (StatusCode::NOT_IMPLEMENTED, "Unsupported encoding").into_response(),
            ));
        }
    };
    json_body(body).ok_or_else(|| Box::new(invalid(producer)))
}

pub fn handle(
    db: &mut Connection,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    body: &[u8],
    local: crate::platform::LocalServer,
) -> Result<Response> {
    if uri.path().starts_with("/client/v4/") {
        return admin::handle(db, method, uri, headers, body, local);
    }
    let test_clock = local.test_clock;
    let Some((stream, path)) = target(uri) else {
        return Ok((StatusCode::NOT_IMPLEMENTED, "Unsupported local API").into_response());
    };
    let producer = path == "produce";
    let Some(settings) = admin::settings(db, stream)? else {
        return Ok(fail(
            producer,
            StatusCode::NOT_FOUND,
            10200,
            "Unknown stream",
        ));
    };
    if producer && !settings.http.enabled {
        return Ok(fail(
            true,
            StatusCode::NOT_FOUND,
            10200,
            "HTTP input disabled",
        ));
    }
    if producer && method == Method::OPTIONS {
        return Ok(settings.cors(headers, StatusCode::NO_CONTENT.into_response(), true));
    }
    let mut run = || -> Result<Response> {
        if (!producer || settings.http.authentication)
            && let Some(error) = controls::denied(headers, producer)
        {
            return Ok(error);
        }
        let Some(now) = clock(headers, test_clock)
            .filter(|ms| chrono::DateTime::from_timestamp_millis(*ms).is_some())
        else {
            return Ok(invalid(producer));
        };
        let parts: Vec<_> = path.split('/').collect();
        let retention = settings.retention_seconds * 1000;
        let mut payload = match *method {
            Method::POST => match decode(headers, body, producer) {
                Ok(data) => Some(data),
                Err(response) => return Ok(*response),
            },
            Method::GET | Method::DELETE if !producer && body.is_empty() => None,
            Method::GET | Method::DELETE if !producer => return Ok(invalid(false)),
            _ => return Ok(StatusCode::NOT_IMPLEMENTED.into_response()),
        };
        let fault = match controls::Fault::parse(headers, test_clock, &parts) {
            Ok(fault) => fault,
            Err(response) => return Ok(*response),
        };

        let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
        let stream = Stream {
            db: &tx,
            stream,
            now,
        };
        stream.sweep(retention)?;
        let response = match payload.as_mut() {
            Some(data) => stream.dispatch(&parts, data)?,
            None => stream.subscriptions(method, &parts)?,
        };
        if response.status().is_success() {
            tx.commit()?;
            return Ok(fault.after_commit(response));
        }
        Ok(response)
    };
    match run() {
        Ok(response) if producer => Ok(settings.cors(headers, response, false)),
        Ok(response) => Ok(response),
        Err(e) => {
            eprintln!("Tinyflare K2: {e:#}");
            Ok(fail(
                producer,
                StatusCode::INTERNAL_SERVER_ERROR,
                10213,
                "Internal error",
            ))
        }
    }
}

fn record_size(row: &Value) -> Option<usize> {
    if row
        .as_object()?
        .keys()
        .any(|k| k != "content" && k != "headers")
    {
        return None;
    }
    let payload = STANDARD.decode(row["content"].as_str()?).ok()?;
    let mut size = 0;
    if let Some(headers) = row.get("headers") {
        let headers = headers.as_object()?;
        if headers.len() > 32 {
            return None;
        }
        for (name, value) in headers {
            let value = value.as_str()?;
            if name.len() > 256 || value.len() > 8192 {
                return None;
            }
            size += name.len() + value.len();
        }
    }
    (size <= 65_536).then_some(size + payload.len())
}

struct Stream<'a> {
    db: &'a Connection,
    stream: &'a str,
    now: i64,
}

impl Stream<'_> {
    fn sweep(&self, retention: i64) -> Result<()> {
        let removed = self.db.execute(
            "DELETE FROM records WHERE stream=? AND ts<=?",
            params![self.stream, self.now.saturating_sub(retention)],
        )?;
        if removed > 0 {
            self.db.execute(
                "DELETE FROM leases WHERE sub IN (SELECT id FROM subscriptions WHERE stream=?)
                 AND NOT EXISTS (SELECT 1 FROM deliveries d WHERE d.batch=leases.batch)",
                [self.stream],
            )?;
        }
        Ok(())
    }

    fn dispatch(&self, path: &[&str], body: &mut Value) -> Result<Response> {
        let sub = match path {
            ["produce"] => return self.produce(body),
            ["subscriptions"] => return self.subscribe(body),
            ["subscriptions", sub, "consume"]
            | [
                "subscriptions",
                sub,
                "batches",
                _,
                "ack" | "nack" | "extend",
            ] => *sub,
            _ => return Ok((StatusCode::NOT_IMPLEMENTED, "Unsupported route").into_response()),
        };
        let start = self
            .db
            .query_row(
                "SELECT start FROM subscriptions WHERE stream=? AND id=?",
                [self.stream, sub],
                |r| r.get::<_, i64>(0),
            )
            .optional()?;
        let Some(start) = start else {
            return Ok(fail(
                false,
                StatusCode::NOT_FOUND,
                10215,
                "Unknown subscription",
            ));
        };
        // The trigger saves the group before a nack/expiry cascades. Ack
        // detaches the receipts first, so those batches never enter released.
        self.db.execute(
            "DELETE FROM leases WHERE sub=? AND expiry<=?",
            params![sub, self.now],
        )?;
        let until = self.now.saturating_add(LEASE_MS);
        if let ["subscriptions", _, "batches", batch, action] = path {
            let Some(worker) = worker_id(body).filter(|_| body.as_object().unwrap().len() == 1)
            else {
                return Ok(invalid(false));
            };
            return self.settle(sub, worker, batch, action, until);
        }
        let Some((worker, max)) = poll(body) else {
            return Ok(invalid(false));
        };
        self.consume(sub, worker, start, max, until)
    }

    fn produce(&self, body: &mut Value) -> Result<Response> {
        if body.as_object().is_none_or(|o| o.len() != 1) {
            return Ok(invalid(true));
        }
        let Some(records) = body["records"]
            .as_array_mut()
            .filter(|rows| !rows.is_empty())
        else {
            return Ok(invalid(true));
        };
        let mut insert = self
            .db
            .prepare("INSERT INTO records(stream,ts,payload) VALUES(?,?,?)")?;
        for row in records {
            let Some(size) = record_size(row) else {
                return Ok(invalid(true));
            };
            if size > 1_000_000 {
                return Ok(fail(
                    true,
                    StatusCode::PAYLOAD_TOO_LARGE,
                    10207,
                    "Record too large",
                ));
            }
            // Store exactly the compact JSON object returned on every delivery.
            row["timestamp_ms"] = self.now.into();
            insert.execute(params![self.stream, self.now, row.to_string()])?;
        }
        Ok(Json(json!({"success":true})).into_response())
    }

    fn subscribe(&self, body: &Value) -> Result<Response> {
        if body.as_object().unwrap().len() != 2
            || body["start_at"].as_object().is_none_or(|o| o.len() != 1)
        {
            return Ok(invalid(false));
        }
        let Some(name) = body["name"]
            .as_str()
            .filter(|s| s.len() <= 128 && identifier(s))
        else {
            return Ok(invalid(false));
        };
        let Some(origin @ ("earliest" | "latest")) = body["start_at"]["type"].as_str() else {
            return Ok(invalid(false));
        };
        let existing = self
            .db
            .query_row(
                "SELECT id,origin FROM subscriptions WHERE stream=? AND name=?",
                [self.stream, name],
                |r| Ok((r.get::<_, String>(0)?, r.get::<_, String>(1)?)),
            )
            .optional()?;
        if let Some((key, prior)) = existing {
            return Ok(if prior == origin {
                ok(json!({"id":key}))
            } else {
                fail(
                    false,
                    StatusCode::UNPROCESSABLE_ENTITY,
                    10201,
                    "Conflicting subscription",
                )
            });
        }
        let count: i64 = self.db.query_row(
            "SELECT count(*) FROM subscriptions WHERE stream=?",
            [self.stream],
            |r| r.get(0),
        )?;
        if count >= 100 {
            return Ok(fail(
                false,
                StatusCode::UNPROCESSABLE_ENTITY,
                10219,
                "Too many subscriptions",
            ));
        }
        let start: i64 = if origin == "latest" {
            self.db.query_row(
                "SELECT coalesce(max(seq),0) FROM records WHERE stream=?",
                [self.stream],
                |r| r.get(0),
            )?
        } else {
            0
        };
        let key = id();
        self.db.execute(
            "INSERT INTO subscriptions(id,stream,name,origin,start,created) VALUES(?,?,?,?,?,?)",
            params![key, self.stream, name, origin, start, self.now],
        )?;
        Ok(ok(json!({"id":key})))
    }

    fn consume(
        &self,
        sub: &str,
        worker: &str,
        start: i64,
        max: i64,
        until: i64,
    ) -> Result<Response> {
        let prior = self
            .db
            .query_row(
                "SELECT batch,expiry FROM leases WHERE sub=? AND worker=?",
                [sub, worker],
                |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?)),
            )
            .optional()?;
        let retry = prior.is_some();
        let (key, expiry) = prior.unwrap_or_else(|| (id(), until));
        let until = until.max(expiry);
        let mut released = None;
        let mut stmt;
        let mut rows = if retry {
            stmt = self.db.prepare(
                "SELECT r.seq,r.payload FROM deliveries d JOIN records r ON r.seq=d.seq
                 WHERE d.batch=? ORDER BY r.seq",
            )?;
            stmt.query([&key])?
        } else {
            let count: i64 =
                self.db
                    .query_row("SELECT count(*) FROM leases WHERE sub=?", [sub], |r| {
                        r.get(0)
                    })?;
            if count >= 128 {
                return Ok(fail(
                    false,
                    StatusCode::TOO_MANY_REQUESTS,
                    10216,
                    "All leases in use",
                ));
            }
            // Reassign a whole group before leasing fresh records. Removing
            // the group and creating its replacement lease commit together.
            released = self
                .db
                .query_row(
                    "SELECT batch FROM released WHERE sub=? ORDER BY seq LIMIT 1",
                    [sub],
                    |r| r.get::<_, String>(0),
                )
                .optional()?;
            if let Some(batch) = &released {
                stmt = self.db.prepare(
                    "SELECT r.seq,r.payload FROM released d JOIN records r ON r.seq=d.seq
                     WHERE d.batch=? ORDER BY r.seq",
                )?;
                stmt.query([batch])?
            } else {
                stmt = self.db.prepare(
                    "SELECT r.seq,r.payload FROM records r WHERE stream=? AND seq>? AND NOT EXISTS
                     (SELECT 1 FROM deliveries d WHERE d.sub=? AND d.seq=r.seq) ORDER BY seq LIMIT ?",
                )?;
                stmt.query(params![self.stream, start, sub, max])?
            }
        };
        let mut response = envelope(json!({"batch_id":key,"leased_until_ms":until,"records":[]}));
        let mut size = response.to_string().len();
        let mut seqs = Vec::new();
        let mut records = Vec::new();
        while let Some(row) = rows.next()? {
            let payload = row.get_ref(1)?.as_str()?;
            size += payload.len() + usize::from(!records.is_empty());
            if !retry && released.is_none() && size > RESPONSE_LIMIT {
                break;
            }
            seqs.push(row.get::<_, i64>(0)?);
            records.push(serde_json::from_str(payload)?);
        }
        drop(rows);
        if records.is_empty() {
            return Ok(ok(
                json!({"batch_id":null,"leased_until_ms":null,"records":[]}),
            ));
        }
        if retry {
            self.db.execute(
                "UPDATE leases SET expiry=? WHERE batch=?",
                params![until, key],
            )?;
        } else {
            self.db.execute(
                "INSERT INTO leases(batch,sub,worker,expiry) VALUES(?,?,?,?)",
                params![key, sub, worker, until],
            )?;
            let mut insert = self
                .db
                .prepare("INSERT INTO deliveries(sub,seq,batch) VALUES(?,?,?)")?;
            for seq in seqs {
                insert.execute(params![sub, seq, key])?;
            }
            if let Some(batch) = released {
                self.db
                    .execute("DELETE FROM released WHERE batch=?", [batch])?;
            }
        }
        response["result"]["records"] = Value::Array(records);
        Ok(Json(response).into_response())
    }

    fn settle(
        &self,
        sub: &str,
        worker: &str,
        batch: &str,
        action: &str,
        until: i64,
    ) -> Result<Response> {
        if action == "extend" {
            let deadline = self.db.query_row(
                "UPDATE leases SET expiry=max(expiry,?) WHERE sub=? AND batch=? AND worker=? RETURNING expiry",
                params![until, sub, batch, worker], |r| r.get::<_,i64>(0),
            ).optional()?;
            return Ok(match deadline {
                Some(ms) => ok(json!({"leased_until_ms":ms})),
                None => fail(false, StatusCode::CONFLICT, 10218, "Lease no longer held"),
            });
        }
        if action == "ack" {
            self.db.execute(
                "UPDATE deliveries SET batch=NULL WHERE sub=? AND batch=?",
                [sub, batch],
            )?;
        }
        self.db
            .execute("DELETE FROM leases WHERE sub=? AND batch=?", [sub, batch])?;
        Ok(ok(json!({})))
    }
}
