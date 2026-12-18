use super::*;
use axum::{
    Json,
    http::{HeaderMap, Method, Uri},
    response::{IntoResponse, Response},
};

pub fn handle(
    db: &mut Connection,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    body: &[u8],
    test_clock: bool,
) -> Result<Response> {
    let run = || -> Result<Response> {
        ensure!(
            headers.get_all("authorization").iter().count() == 1
                && headers
                    .get("authorization")
                    .is_some_and(|h| h == "Bearer tinyflare-local"),
            Failure(
                StatusCode::UNAUTHORIZED,
                10000,
                "Authentication error".into()
            )
        );
        let path: Vec<_> = uri.path().trim_end_matches('/').split('/').collect();
        let ["", "client", "v4", "accounts", account, service, parts @ ..] = path.as_slice() else {
            return Err(unknown().into());
        };
        ensure!(!account.is_empty(), unknown());
        let now = match headers.get("x-test-time").filter(|_| test_clock) {
            Some(h) => h
                .to_str()
                .ok()
                .and_then(|s| s.parse::<i64>().ok())
                .filter(|t| DateTime::from_timestamp_millis(*t).is_some())
                .ok_or_else(|| invalid("Invalid test clock"))?,
            None => Utc::now().timestamp_millis(),
        };
        let request = if body.is_empty() {
            json!({})
        } else {
            ensure!(
                headers
                    .get("content-type")
                    .and_then(|h| h.to_str().ok())
                    .and_then(|s| s.split(';').next())
                    .is_some_and(|s| s.trim().eq_ignore_ascii_case("application/json")),
                Failure(
                    StatusCode::UNSUPPORTED_MEDIA_TYPE,
                    1001,
                    "JSON required".into()
                )
            );
            let v: Value = serde_json::from_slice(body).map_err(|_| invalid("Invalid JSON"))?;
            ensure!(v.is_object(), invalid("Expected a JSON object"));
            v
        };
        let verb = method.as_str();
        if *service == "event_notifications" {
            let ["r2", bucket, "configuration", rest @ ..] = parts else {
                return Err(unknown().into());
            };
            ensure!(*account == "local", unknown());
            ensure!(
                uri.query().is_none(),
                invalid("Unsupported notification query")
            );
            ensure!(
                verb != "GET" || body.is_empty(),
                invalid("Unexpected request body")
            );
            ensure!(
                !headers.contains_key("cf-r2-jurisdiction"),
                invalid("R2 jurisdiction unsupported")
            );
            return notifications::with_events(db, now, true, |db| {
                let result = notifications::configure(
                    db,
                    verb,
                    bucket,
                    rest,
                    (!body.is_empty()).then_some(&request),
                    now,
                )?;
                Ok(result.map_or_else(deleted, ok))
            });
        }
        ensure!(*service == "queues", unknown());
        notifications::with_events(db, now, false, |db| {
            let Some((key, route)) = parts.split_first() else {
                return match verb {
                    "GET" => list(db, account, uri),
                    "POST" => Ok(ok(configure(db, account, None, &request, false, now)?)),
                    _ => Err(unknown().into()),
                };
            };
            let q = Queue::load(db, account, key)?;
            sweep(db, &q, now)?;
            let result = match (verb, route) {
                ("GET", []) => q.info(db)?,
                ("PUT" | "PATCH", []) => {
                    configure(db, account, Some(&q), &request, verb == "PATCH", now)?
                }
                ("DELETE", []) => {
                    ensure!(
                        q.producers(db)?.is_empty(),
                        conflict("Queue has active producers")
                    );
                    ensure!(
                        !db.query_row(
                            "SELECT EXISTS(SELECT 1 FROM queues WHERE dlq=?)",
                            [key],
                            |r| r.get::<_, bool>(0)
                        )?,
                        conflict("Queue in use as a dead letter queue")
                    );
                    db.execute("DELETE FROM queues WHERE id=?", [key])?;
                    return Ok(deleted());
                }
                ("GET", ["consumers"]) => json!(q.consumer_info().into_iter().collect::<Vec<_>>()),
                ("GET", ["consumers", cid]) => q.find_consumer(cid)?,
                ("POST", ["consumers"]) => q.configure_consumer(db, None, &request, now)?,
                ("PUT", ["consumers", cid]) => {
                    q.configure_consumer(db, Some(cid), &request, now)?
                }
                ("DELETE", ["consumers", cid]) => {
                    q.find_consumer(cid)?;
                    db.execute(
                        "UPDATE queues SET consumer=NULL,dlq=NULL,modified=? WHERE id=?",
                        params![iso(now)?, key],
                    )?;
                    return Ok(deleted());
                }
                ("GET", ["metrics"]) => {
                    let data = q.metrics(db)?;
                    if metrics::requested(headers) {
                        return metrics::stream(db, key, data, test_clock);
                    }
                    json!(data)
                }
                ("GET", ["purge"]) => {
                    json!({"completed":q.purged.is_some().to_string(),"started_at":q.purged})
                }
                ("POST", ["purge"]) => {
                    fields(&request, &["delete_messages_permanently"])?;
                    ensure!(
                        request["delete_messages_permanently"] == true,
                        invalid("Confirmation required")
                    );
                    db.execute("DELETE FROM messages WHERE queue=?", [key])?;
                    db.execute(
                        "UPDATE queues SET purged=? WHERE id=?",
                        params![iso(now)?, key],
                    )?;
                    q.info(db)?
                }
                ("POST", ["messages", action @ ..]) => q.messages(db, action, &request, now)?,
                _ => return Err(unknown().into()),
            };
            Ok(ok(result))
        })
    };
    match run() {
        Ok(response) => Ok(response),
        Err(e) => {
            let internal = Failure(
                StatusCode::INTERNAL_SERVER_ERROR,
                1005,
                "Queue storage error".into(),
            );
            let Failure(status, code, message) = e.downcast_ref().unwrap_or(&internal);
            if status.is_server_error() {
                eprintln!("Queues: {e:#}");
            }
            Ok((*status,Json(json!({"success":false,"errors":[{"code":code,"message":message}],"messages":[]}))).into_response())
        }
    }
}

fn unknown() -> Failure {
    Failure(StatusCode::NOT_FOUND, 7003, "No route for the URI".into())
}

fn ok(result: Value) -> Response {
    Json(json!({"success":true,"errors":[],"messages":[],"result":result})).into_response()
}

fn deleted() -> Response {
    Json(json!({"success":true,"errors":[],"messages":[]})).into_response()
}

fn list(db: &Connection, account: &str, uri: &Uri) -> Result<Response> {
    let mut names = std::collections::HashSet::new();
    let mut page = None;
    let mut per_page = None;
    let mut legacy = None;
    for (name, value) in url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes()) {
        match name.as_ref() {
            "name" => {
                names.insert(value.into_owned());
            }
            "page" => page = Some(value),
            "per_page" => per_page = Some(value),
            "perPage" => legacy = Some(value),
            _ => return Err(invalid("Unsupported query parameter").into()),
        }
    }
    let page = page
        .as_deref()
        .unwrap_or("1")
        .parse::<u32>()
        .ok()
        .filter(|n| *n > 0)
        .ok_or_else(|| invalid("Invalid page"))?;
    let size = per_page
        .or(legacy)
        .as_deref()
        .unwrap_or("100")
        .parse::<usize>()
        .ok()
        .filter(|n| (1..=500).contains(n))
        .ok_or_else(|| invalid("Invalid per_page"))?;
    let mut stmt = db.prepare("SELECT id,name FROM queues WHERE account=? ORDER BY name")?;
    let mut rows = stmt.query([account])?;
    let mut result = Vec::new();
    let mut total = 0usize;
    let mut matched = 0usize;
    while let Some(row) = rows.next()? {
        total += 1;
        if !names.is_empty() && !names.contains(&row.get::<_, String>(1)?) {
            continue;
        }
        if matched / size == page as usize - 1 {
            result.push(Queue::load(db, account, &row.get::<_, String>(0)?)?.info(db)?);
        }
        matched += 1;
    }
    Ok(Json(json!({"success":true,"errors":[],"messages":[],"result":result,
        "result_info":{"count":result.len(),"page":page,"per_page":size,"total_count":total,"total_pages":total.div_ceil(size)}})).into_response())
}

fn configure(
    db: &Connection,
    account: &str,
    existing: Option<&Queue>,
    v: &Value,
    patch: bool,
    now: i64,
) -> Result<Value> {
    fields(v, &["queue_name", "jurisdiction", "settings"])?;
    let name = match existing {
        Some(q) if patch && v.get("queue_name").is_none() => q.name.as_str(),
        _ => string(v, "queue_name")?,
    };
    check_name(name)?;
    let jurisdiction = if v.get("jurisdiction").is_some() {
        let j = string(v, "jurisdiction")?;
        ensure!(
            matches!(j, "eu" | "us" | "fedramp"),
            invalid("Invalid jurisdiction")
        );
        ensure!(
            existing.is_none_or(|q| q.jurisdiction.as_deref() == Some(j)),
            invalid("Jurisdiction is immutable")
        );
        Some(j)
    } else {
        None
    };
    let mut settings = if let Some(q) = existing.filter(|_| patch) {
        serde_json::to_value(&q.settings)?
    } else {
        json!({})
    };
    if let Some(value) = v.get("settings") {
        let changes = value
            .as_object()
            .ok_or_else(|| invalid("Invalid settings"))?;
        for (k, v) in changes {
            settings[k] = v.clone();
        }
    }
    let settings: Settings = parse(&settings)?;
    ensure!(
        settings.delivery_delay <= MAX_DELAY
            && (60..=1_209_600).contains(&settings.message_retention_period),
        invalid("Invalid delivery_delay or message_retention_period")
    );
    let key = if let Some(q) = existing {
        ensure!(
            name == q.name || q.producers(db)?.is_empty(),
            conflict("Queue has active producers")
        );
        ensure!(
            name == q.name || Queue::named(db, account, name)?.is_none(),
            conflict("Queue already exists")
        );
        db.execute(
            "UPDATE queues SET name=?,settings=?,modified=? WHERE id=?",
            params![name, serde_json::to_string(&settings)?, iso(now)?, q.id],
        )?;
        // The configured DLQ uses a foreign key, but leases capture its name
        // for recovery even if the original consumer has since been removed.
        if q.account == "local" && name != q.name {
            db.execute(
                "UPDATE worker_policy SET dlq=? WHERE dlq=?",
                [name, &q.name],
            )?;
        }
        q.id.clone()
    } else {
        Queue::create(db, account, name, jurisdiction, &settings, now)?
    };
    Queue::load(db, account, &key)?.info(db)
}

impl Queue {
    fn consumer_info(&self) -> Option<Value> {
        let mut v = json!(self.consumer.as_ref()?);
        if v["type"] == "worker" {
            v["settings"] = self.worker_settings();
        }
        v["dead_letter_queue"] = json!(self.dlq.as_deref().unwrap_or(""));
        v["queue_name"] = json!(self.name);
        Some(v)
    }

    fn find_consumer(&self, key: &str) -> Result<Value> {
        Ok(self
            .consumer_info()
            .filter(|c| c["consumer_id"] == key)
            .ok_or_else(|| Failure(StatusCode::NOT_FOUND, 1006, "Consumer not found".into()))?)
    }

    fn info(&self, db: &Connection) -> Result<Value> {
        let producers = self.producers(db)?;
        let mut v = json!({"queue_id":self.id,"queue_name":self.name,"created_on":self.created,
            "modified_on":self.modified,"settings":self.settings,"producers":producers,"producers_total_count":producers.len(),
            "consumers":self.consumer_info().into_iter().collect::<Vec<_>>(),
            "consumers_total_count":usize::from(self.consumer.is_some())});
        if let Some(j) = &self.jurisdiction {
            v["jurisdiction"] = json!(j);
        }
        Ok(v)
    }

    fn configure_consumer(
        &self,
        db: &Connection,
        key: Option<&str>,
        v: &Value,
        now: i64,
    ) -> Result<Value> {
        let consumer_id = match key {
            Some(key) => {
                ensure!(
                    (1..=32).contains(&key.len())
                        && key
                            .bytes()
                            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_'),
                    invalid("Invalid consumer_id")
                );
                key.to_owned()
            }
            None => id(),
        };
        ensure!(
            self.consumer
                .as_ref()
                .is_none_or(|c| c.consumer_id == consumer_id),
            conflict("Queue already has a consumer")
        );
        let kind = string(v, "type")?;
        let s = v.get("settings").cloned().unwrap_or(json!({}));
        let script_name = match kind {
            "http_pull" => {
                fields(v, &["type", "dead_letter_queue", "settings"])?;
                fields(
                    &s,
                    &[
                        "batch_size",
                        "max_retries",
                        "retry_delay",
                        "visibility_timeout_ms",
                    ],
                )?;
                number(
                    &s,
                    "visibility_timeout_ms",
                    VISIBILITY_MS,
                    1,
                    MAX_VISIBILITY_MS,
                )?;
                None
            }
            "worker" => {
                fields(v, &["type", "dead_letter_queue", "settings", "script_name"])?;
                fields(
                    &s,
                    &[
                        "batch_size",
                        "max_retries",
                        "retry_delay",
                        "max_wait_time_ms",
                        "max_concurrency",
                    ],
                )?;
                number(&s, "max_wait_time_ms", 5000, 0, 60_000)?;
                if !s["max_concurrency"].is_null() {
                    number(
                        &s,
                        "max_concurrency",
                        discovery::MAX_CONCURRENCY,
                        1,
                        discovery::MAX_CONCURRENCY,
                    )?;
                }
                let script = string(v, "script_name")?;
                discovery::check_script(script)?;
                Some(script.to_owned())
            }
            _ => return Err(invalid("Invalid consumer type").into()),
        };
        number(&s, "batch_size", 5, 1, MAX_BATCH as u32)?;
        number(&s, "max_retries", 3, 0, MAX_RETRIES)?;
        number(&s, "retry_delay", 0, 0, MAX_DELAY)?;
        let dlq = match v.get("dead_letter_queue") {
            None => None,
            Some(d) if d == "" => None,
            Some(_) => Some(self.target(db, string(v, "dead_letter_queue")?, now)?.id),
        };
        let modified = iso(now)?;
        let consumer = Consumer {
            consumer_id: consumer_id.clone(),
            created_on: self
                .consumer
                .as_ref()
                .map(|c| c.created_on.clone())
                .unwrap_or_else(|| modified.clone()),
            kind: kind.to_owned(),
            script_name,
            settings: s,
        };
        db.execute(
            "UPDATE queues SET consumer=?,dlq=?,modified=? WHERE id=?",
            params![serde_json::to_string(&consumer)?, dlq, modified, self.id],
        )?;
        Self::load(db, &self.account, &self.id)?.find_consumer(&consumer_id)
    }

    fn require_pull(&self) -> Result<()> {
        ensure!(
            self.consumer
                .as_ref()
                .is_some_and(|c| c.kind == "http_pull"),
            conflict("HTTP pull consumer required")
        );
        Ok(())
    }

    fn visibility(&self, v: &Value) -> Result<u32> {
        number(
            v,
            "visibility_timeout_ms",
            self.setting("visibility_timeout_ms", VISIBILITY_MS),
            1,
            MAX_VISIBILITY_MS,
        )
    }

    fn messages(&self, db: &Connection, action: &[&str], v: &Value, now: i64) -> Result<Value> {
        match action {
            [] | ["batch"] => {
                let mut delay = self.settings.delivery_delay;
                let messages = if action.is_empty() {
                    std::slice::from_ref(v)
                } else {
                    fields(v, &["delay_seconds", "messages"])?;
                    delay = number(v, "delay_seconds", delay, 0, MAX_DELAY)?;
                    array(v, "messages", true)?
                };
                let metrics = self.send(db, messages, delay, false, now)?;
                Ok(json!({"metadata":{"metrics":metrics}}))
            }
            ["pull"] => {
                self.require_pull()?;
                fields(v, &["batch_size", "visibility_timeout_ms"])?;
                let size = number(
                    v,
                    "batch_size",
                    self.setting("batch_size", 5),
                    1,
                    MAX_BATCH as u32,
                )?;
                let messages =
                    self.read(db, Read::Pull, size as usize, self.visibility(v)?, now)?;
                let metrics = self.metrics(db)?;
                Ok(
                    json!({"messages":messages,"message_backlog_count":metrics.backlog_count,"metadata":{"metrics":metrics}}),
                )
            }
            ["peek"] | ["preview"] => {
                fields(v, &["batch_size"])?;
                let mode = if action == ["peek"] {
                    Read::Peek
                } else {
                    Read::Preview
                };
                let size = number(v, "batch_size", 5, 1, MAX_BATCH as u32)?;
                Ok(json!({"messages":self.read(db,mode,size as usize,0,now)?}))
            }
            ["purge"] | ["preview", "ack"] => self.purge_refs(db, v, action == ["purge"]),
            ["ack"] => self.acknowledge(db, v, now),
            ["extend"] => self.extend(db, v, now),
            _ => Err(unknown().into()),
        }
    }

    fn purge_refs(&self, db: &Connection, v: &Value, purge: bool) -> Result<Value> {
        let mut warnings = json!({});
        let (list, key) = if purge {
            fields(v, &["refs"])?;
            ("refs", "ref")
        } else {
            fields(v, &["acks", "retries"])?;
            ensure!(
                array(v, "retries", false)?.is_empty(),
                invalid("Preview messages cannot be retried")
            );
            ("acks", "lease_id")
        };
        for item in array(v, list, true)? {
            fields(item, &[key])?;
            let reference = string(item, key)?;
            if db.execute(
                "DELETE FROM messages WHERE queue=? AND ref=?",
                [&self.id, reference],
            )? == 0
            {
                warnings[reference] = json!("Unknown message reference");
            }
        }
        Ok(if purge {
            json!({"warnings":warnings,"errors":[]})
        } else {
            json!({"warnings":warnings})
        })
    }

    fn acknowledge(&self, db: &Connection, v: &Value, now: i64) -> Result<Value> {
        self.require_pull()?;
        fields(v, &["acks", "retries"])?;
        let mut warnings = json!({});
        let mut acked = 0;
        let mut retried = 0;
        for item in array(v, "acks", false)? {
            fields(item, &["lease_id"])?;
            let lease = string(item, "lease_id")?;
            if self.ack(db, lease, true)? {
                acked += 1;
            } else {
                warnings[lease] = json!("Unknown or settled lease");
            }
        }
        for item in array(v, "retries", false)? {
            fields(item, &["lease_id", "delay_seconds"])?;
            let lease = string(item, "lease_id")?;
            let delay = number(
                item,
                "delay_seconds",
                self.setting("retry_delay", 0),
                0,
                MAX_DELAY,
            )?;
            if self.retry(
                db,
                lease,
                delay,
                self.setting("max_retries", 3),
                self.dlq.as_deref(),
                now,
            )? {
                retried += 1;
            } else {
                warnings[lease] = json!("Unknown or settled lease");
            }
        }
        Ok(json!({"ackCount":acked,"retryCount":retried,"warnings":warnings}))
    }

    fn extend(&self, db: &Connection, v: &Value, now: i64) -> Result<Value> {
        self.require_pull()?;
        fields(v, &["extend", "visibility_timeout_ms"])?;
        let deadline = now + i64::from(self.visibility(v)?);
        let mut warnings = json!({});
        let mut leases = serde_json::Map::new();
        for item in array(v, "extend", true)? {
            fields(item, &["lease_id"])?;
            let lease = string(item, "lease_id")?;
            let next = id();
            let changed = db.execute(
                "UPDATE messages SET lease=?,deadline=max(deadline,?)
                 WHERE queue=? AND lease=? AND http=1",
                params![next, deadline, self.id, lease],
            )?;
            if changed > 0 {
                leases.insert(lease.into(), json!(next));
            } else {
                warnings[lease] = json!("Unknown or expired lease");
            }
        }
        // OpenAPI describes rotation but omits the replacement IDs from the response schema.
        Ok(json!({"extendCount":leases.len(),"warnings":warnings,"lease_ids":leases}))
    }
}

fn array<'a>(v: &'a Value, name: &str, required: bool) -> Result<&'a [Value]> {
    if !required && v.get(name).is_none() {
        return Ok(&[]);
    }
    Ok(v[name]
        .as_array()
        .ok_or_else(|| invalid(format!("Expected {name} array")))?)
}
