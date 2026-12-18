// Adapt workerd's Queue binding wire format and Workers RPC to local services.
use crate::{Db, basin, listener, queues};
use anyhow::{Context, Result, ensure};
use axum::{
    Json, Router,
    body::Bytes,
    extract::DefaultBodyLimit,
    http::{HeaderMap, Method, StatusCode, Uri},
    response::IntoResponse,
};
use base64::{Engine, engine::general_purpose::STANDARD};
use serde_json::{Value, json};
use std::collections::BTreeSet;
use std::time::Duration;

#[derive(Clone, Debug)]
pub struct Consumer {
    pub name: String,
    size: usize,
    retries: u32,
    dlq: Option<String>,
    delay: u32,
}

fn identifier(s: &str) -> bool {
    !s.is_empty()
        && s.bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

impl std::str::FromStr for Consumer {
    type Err = anyhow::Error;
    fn from_str(spec: &str) -> Result<Self> {
        let mut parts = spec.split(':');
        let name = parts.next().unwrap();
        let size = parts.next().unwrap_or("10").parse()?;
        let retries = parts.next().unwrap_or("3").parse()?;
        let dlq = parts.next().filter(|s| !s.is_empty());
        let delay = parts.next().unwrap_or("0").parse()?;
        ensure!(
            identifier(name)
                && (1..=100).contains(&size)
                && retries <= 100
                && delay <= 86400
                && dlq.is_none_or(|d| identifier(d) && d != name)
                && parts.next().is_none(),
            "Expected QUEUE[:BATCH_SIZE[:MAX_RETRIES[:DLQ[:RETRY_DELAY_SECONDS]]]]"
        );
        Ok(Self {
            name: name.to_owned(),
            size,
            retries,
            dlq: dlq.map(str::to_owned),
            delay,
        })
    }
}

fn batch(uri: &Uri, headers: &HeaderMap, body: &[u8]) -> Result<Value> {
    let delay = headers
        .get("x-msg-delay-secs")
        .map(|v| v.to_str()?.parse::<u64>().map_err(anyhow::Error::from))
        .transpose()?;
    let mut list = match uri.path() {
        "/message" => vec![
            json!({"body":STANDARD.encode(body),"contentType":headers.get("x-msg-fmt").map(|h|h.to_str()).transpose()?.unwrap_or("v8")}),
        ],
        "/batch" => serde_json::from_slice::<Value>(body)?["messages"]
            .as_array()
            .context("missing messages")?
            .clone(),
        _ => anyhow::bail!("Invalid queue operation"),
    };
    ensure!(
        (1..=100).contains(&list.len()),
        "Expected 1 to 100 messages"
    );
    let mut size = 0;
    for message in &mut list {
        let data = STANDARD.decode(message["body"].as_str().context("missing body")?)?;
        size += data.len();
        ensure!(
            data.len() <= 128_000 && size <= 256_000,
            "Message or batch too large"
        );
        let kind = message["contentType"].as_str().unwrap_or("v8");
        ensure!(
            matches!(kind, "text" | "bytes" | "json" | "v8"),
            "Invalid message type"
        );
        let secs = message["delaySecs"].as_u64().or(delay);
        ensure!(secs.is_none_or(|v| v <= 86400), "Invalid delay");
        let mut row = json!({"body":message["body"],"content_type":kind});
        if let Some(s) = secs {
            row["delay_seconds"] = json!(s);
        }
        *message = row;
    }
    Ok(Value::Array(list))
}

fn metrics(connection: &rusqlite::Connection, name: &str, now: i64) -> Result<Value> {
    let (count, bytes, oldest): (i64, i64, Option<i64>) = connection.query_row(
        "SELECT count(*),coalesce(sum(length(m.body)),0),min(m.sent)
         FROM messages m JOIN queues q ON m.queue=q.id
         WHERE q.account='local' AND q.name=? AND m.lease IS NULL AND m.expires>?",
        rusqlite::params![name, now],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    )?;
    Ok(
        json!({"backlogCount":count,"backlogBytes":bytes,"oldestMessageTimestamp":oldest.unwrap_or(0)}),
    )
}

pub(crate) async fn channel(
    db: Db,
    name: String,
    pipeline: bool,
) -> Result<(String, tokio::task::JoinHandle<()>)> {
    let socket = listener(0).await?;
    let address = socket.local_addr()?.to_string();
    let router = Router::new()
        .fallback(
            move |method: Method, uri: Uri, headers: HeaderMap, body: Bytes| async move {
                let inspect = !pipeline && method == Method::GET && uri.path() == "/metrics";
                if method != Method::POST && !inspect {
                    return StatusCode::METHOD_NOT_ALLOWED.into_response();
                }
                let result = tokio::task::spawn_blocking(move || -> Result<Value> {
                    let mut connection = db
                        .lock()
                        .map_err(|_| anyhow::anyhow!("Storage unavailable"))?;
                    let now = crate::control::now();
                    if pipeline {
                        let time = std::time::Instant::now();
                        let result = basin::send(&mut connection, &name, &body, now);
                        crate::observe::event("pipelines", time.elapsed(), result.is_ok());
                        result?;
                        return Ok(json!({}));
                    }
                    if inspect {
                        return metrics(&connection, &name, now);
                    }
                    let messages = batch(&uri, &headers, &body)?;
                    let time = std::time::Instant::now();
                    let result = queues::send_batch(&mut connection, &name, &messages, now);
                    crate::observe::event("queues", time.elapsed(), result.is_ok());
                    result?;
                    Ok(json!({"metadata":{"metrics":metrics(&connection,&name,now)?}}))
                })
                .await;
                match result {
                    Ok(Ok(value)) => Json(value).into_response(),
                    Ok(Err(err)) => (StatusCode::BAD_REQUEST, err.to_string()).into_response(),
                    Err(_) => StatusCode::INTERNAL_SERVER_ERROR.into_response(),
                }
            },
        )
        .layer(DefaultBodyLimit::max(5_000_000));
    let task = tokio::spawn(async move {
        if let Err(e) = axum::serve(socket, router).await {
            eprintln!("Binding server failed: {e}")
        }
    });
    Ok((address, task))
}

pub async fn wire(
    args: &crate::Args,
    queues_db: Db,
    objects: Db,
    names: &mut BTreeSet<String>,
    services: &mut Vec<String>,
) -> Result<Vec<String>> {
    let mut bindings = Vec::new();
    for spec in &args.var {
        let (key, value) = spec.split_once('=').context("Expected --var NAME=value")?;
        ensure!(
            identifier(key) && names.insert(key.into()),
            "Invalid or duplicate binding: {key}"
        );
        bindings.push(format!(
            r#"(name="{key}", text={})"#,
            serde_json::to_string(value)?
        ));
    }
    for (spec, pipeline) in args
        .queue
        .iter()
        .map(|x| (x, false))
        .chain(args.pipeline.iter().map(|x| (x, true)))
    {
        let (key, name) = spec.split_once('=').context("Expected BINDING=name")?;
        ensure!(
            identifier(key) && identifier(name) && names.insert(key.into()),
            "Invalid or duplicate binding: {spec}"
        );
        let db = if pipeline {
            objects.clone()
        } else {
            queues_db.clone()
        };
        let (address, _task) = channel(db, name.to_owned(), pipeline).await?;
        services.push(format!(
            r#"(name="channel-{key}",external=(address="{address}",http=()))"#
        ));
        if pipeline {
            services.push(format!(r#"(name="pipeline-{key}",worker=(compatibilityDate="2026-12-01",globalOutbound="deny",modules=[(name="pipeline.mjs",esModule=embed "pipeline.mjs")],bindings=[(name="INGEST",service="channel-{key}")]))"#));
            bindings.push(format!(r#"(name="{key}",service="pipeline-{key}")"#));
        } else {
            bindings.push(format!(r#"(name="{key}",queue="channel-{key}")"#));
        }
    }
    let mut consumers = BTreeSet::new();
    for consumer in &args.consumer {
        ensure!(consumers.insert(&consumer.name), "Duplicate consumer");
        for name in std::iter::once(&consumer.name).chain(consumer.dlq.iter()) {
            queues::ensure_queue(&mut queues_db.lock().unwrap(), name, crate::control::now())?;
        }
    }
    Ok(bindings)
}

#[derive(Clone)]
pub struct Dispatch {
    pub db: Db,
    pub fleet: crate::workers::Fleet,
    pub consumer: Vec<Consumer>,
    pub port: u64,
    pub token: String,
    pub client: reqwest::Client,
}

impl Dispatch {
    pub async fn run(&self, now: i64, lose_ack: bool) -> Result<usize> {
        let mut count = 0;
        let configured = queues::consumers(&self.db.lock().unwrap(), now)?;
        let mut jobs: Vec<_> = self.consumer.iter().cloned().map(|c| (c, None)).collect();
        for row in configured {
            let settings = &row["settings"];
            let name = row["queue_name"].as_str().context("missing queue")?;
            let script = row["script_name"].as_str().context("missing script")?;
            let consumer = Consumer {
                name: name.into(),
                size: settings["batch_size"].as_u64().unwrap_or(10) as usize,
                retries: settings["max_retries"].as_u64().unwrap_or(3) as u32,
                delay: settings["retry_delay"].as_u64().unwrap_or(0) as u32,
                dlq: row["dead_letter_queue"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .map(str::to_string),
            };
            jobs.retain(|(c, _)| c.name != name);
            jobs.push((consumer, Some(script.to_owned())));
        }
        for (c, script) in jobs {
            let target = if let Some(script) = script {
                let Some(rt) = self.fleet.runner(script).await? else {
                    continue;
                };
                Some(rt)
            } else {
                None
            };
            let (port, token) = target
                .as_ref()
                .map_or((self.port, &self.token), |r| (u64::from(r.port), &r.token));
            let messages = queues::reserve(
                &mut self.db.lock().unwrap(),
                &c.name,
                c.size,
                now,
                c.delay,
                c.retries,
                c.dlq.as_deref(),
            )?;
            if messages.is_empty() {
                continue;
            }
            count += messages.len();
            // The public router cannot invoke the internal dispatch endpoint.
            // Release the database before calling user code, which may itself enqueue.
            let snapshot = metrics(&self.db.lock().unwrap(), &c.name, now)?;
            let started = std::time::Instant::now();
            let response = self
                .client
                .post(format!("http://127.0.0.1:{}/__tinyflare/deliver", port))
                .header("authorization", token)
                .timeout(Duration::from_secs(25))
                .json(&json!({"queue":c.name,"messages":messages,"metrics":snapshot}))
                .send()
                .await?
                .error_for_status()?
                .json::<Value>()
                .await?;
            crate::observe::event("queues", started.elapsed(), response["outcome"] == "ok");
            if lose_ack {
                // User code ran. Lose the first nonempty batch's response
                // before settling any message. Reservation leases survive.
                return Ok(count);
            }
            let retry_all = response["outcome"] != "ok" || response["retryBatch"]["retry"] == true;
            for m in &messages {
                let acked = response["explicitAcks"]
                    .as_array()
                    .is_some_and(|ids| ids.contains(&m["id"]));
                let retry = response["retryMessages"]
                    .as_array()
                    .and_then(|list| list.iter().find(|r| r["msgId"] == m["id"]));
                let delay =
                    if !acked && (retry.is_some() || (retry_all && response["ackAll"] != true)) {
                        Some(
                            retry
                                .and_then(|r| r["delaySeconds"].as_u64())
                                .or_else(|| response["retryBatch"]["delaySeconds"].as_u64())
                                .unwrap_or(c.delay.into()) as u32,
                        )
                    } else {
                        None
                    };
                queues::settle(
                    &mut self.db.lock().unwrap(),
                    &c.name,
                    m["lease_id"].as_str().context("Missing lease")?,
                    delay,
                    c.retries,
                    c.dlq.as_deref(),
                    now,
                )?;
            }
        }
        Ok(count)
    }
}
