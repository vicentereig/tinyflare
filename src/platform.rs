use crate::{
    Args, Db, basin, bridge::Dispatch, catalog, control::now, k2, queues, respond, workers,
};
use anyhow::Result;
use axum::{
    Json,
    body::Bytes,
    http::{HeaderMap, Method, StatusCode, Uri},
    response::{IntoResponse, Response},
};
use rusqlite::Connection;
use serde_json::json;
use std::{
    collections::BTreeSet,
    net::SocketAddr,
    path::PathBuf,
    sync::{Arc, Mutex},
    time::Duration,
};

// Use the bound listener for advertised service URLs, even when the caller
// supplies a virtual Worker Host or Tinyflare was started on port zero.
#[derive(Clone, Copy)]
pub struct LocalServer {
    pub address: SocketAddr,
    pub test_clock: bool,
}

impl LocalServer {
    pub fn request_time(&self, headers: &HeaderMap) -> i64 {
        if self.test_clock {
            headers
                .get("x-test-time")
                .and_then(|v| v.to_str().ok()?.parse().ok())
                .unwrap_or_else(now)
        } else {
            now()
        }
    }
}

#[derive(Clone)]
pub struct Platform {
    pub queues: Db,
    pub fleet: workers::Fleet,
    r2: Db,
    k2: Db,
    workers: Db,
    buckets: Arc<BTreeSet<String>>,
    local: LocalServer,
    workerd: Arc<PathBuf>,
    cron: Vec<crate::schedule::Cron>,
}
impl Platform {
    pub fn open(
        args: &Args,
        db: Db,
        buckets: BTreeSet<String>,
        bin: PathBuf,
        address: SocketAddr,
    ) -> Result<Self> {
        let stream_db = Connection::open(args.state.join("k2.sqlite"))?;
        k2::init(&stream_db)?;
        let queue_db = Connection::open(args.state.join("queues.sqlite"))?;
        queues::init(&queue_db)?;
        let worker_db = Connection::open(args.state.join("workers.sqlite"))?;
        workers::init(&worker_db)?;
        {
            let store = db.lock().unwrap();
            queues::init_r2(&store)?;
            catalog::init(&store, args.test_clock)?;
            basin::init(&store)?;
        }
        let queues = Arc::new(Mutex::new(queue_db));
        let workers = Arc::new(Mutex::new(worker_db));
        let buckets = Arc::new(buckets);
        let workerd = Arc::new(bin);
        let fleet = workers::Fleet::new(
            workers.clone(),
            db.clone(),
            queues.clone(),
            buckets.clone(),
            workerd.clone(),
        );
        fleet.sync()?;
        Ok(Self {
            queues,
            workers,
            r2: db,
            k2: Arc::new(Mutex::new(stream_db)),
            buckets,
            local: LocalServer {
                address,
                test_clock: args.test_clock,
            },
            workerd,
            fleet,
            cron: args.cron.clone(),
        })
    }

    pub fn background(&self, dispatch: Dispatch) {
        if self.local.test_clock {
            return;
        }
        {
            let triggers = self.cron.clone();
            let runner = dispatch.clone();
            tokio::spawn(async move {
                loop {
                    let delay = 60_000 - now().rem_euclid(60_000);
                    tokio::time::sleep(Duration::from_millis(delay as u64)).await;
                    let stamp = now().div_euclid(60_000) * 60_000;
                    if let Err(e) = crate::schedule::tick(&runner, &triggers, stamp).await {
                        eprintln!("Cron: {e:#}");
                    }
                }
            });
        }
        let store = self.r2.clone();
        tokio::spawn(async move {
            let mut tick = tokio::time::interval(Duration::from_secs(1));
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                tick.tick().await;
                if let Err(e) = flush(store.clone(), now()).await {
                    eprintln!("Pipelines: {e:#}");
                }
            }
        });
        {
            tokio::spawn(async move {
                loop {
                    tokio::time::sleep(Duration::from_millis(250)).await;
                    if let Err(e) = dispatch.run(now(), false).await {
                        eprintln!("Queue consumer: {e:#}");
                    }
                }
            });
        }
    }

    pub async fn route(
        &self,
        d: &Dispatch,
        method: &Method,
        uri: &Uri,
        headers: &HeaderMap,
        body: &Bytes,
    ) -> Option<Response> {
        let path = uri.path();
        if path.starts_with("/__tinyflare/") {
            return Some(StatusCode::NOT_FOUND.into_response());
        }
        if path == "/cdn-cgi/local/cron/tick"
            || path == "/cdn-cgi/local/pipelines/flush"
            || path == "/cdn-cgi/local/queues/dispatch"
        {
            if method != Method::POST {
                return Some(StatusCode::METHOD_NOT_ALLOWED.into_response());
            }
            let time = self.local.request_time(headers);
            let result = if path.ends_with("/tick") {
                crate::schedule::tick(d, &self.cron, time)
                    .await
                    .map(|count| json!({"fired":count}))
            } else if path.ends_with("/flush") {
                flush(self.r2.clone(), time)
                    .await
                    .map(|_| json!({"success":true}))
            } else {
                let lose_ack = self.local.test_clock
                    && headers.get("x-test-fault").is_some_and(|v| v == "lost-ack");
                match d.run(time, lose_ack).await {
                    Ok(0) if lose_ack => return Some(StatusCode::CONFLICT.into_response()),
                    Ok(_) if lose_ack => {
                        return Some(StatusCode::SERVICE_UNAVAILABLE.into_response());
                    }
                    result => result.map(|count| json!({"dispatched":count})),
                }
            };
            return Some(respond(result.map(|v| Json(v).into_response())));
        }
        let resource = if path.starts_with("/k2/") {
            "k2"
        } else if path.starts_with("/cdn-cgi/local/r2/s3/") {
            "r2"
        } else if path.starts_with("/basin/streams/") {
            "pipelines"
        } else if path.starts_with("/iceberg/")
            || path.starts_with("/api/v1/accounts/") && path.contains("/basin-sql/")
        {
            "basin-catalog"
        } else if path.starts_with("/cdn-cgi/local/workers/") {
            "workers"
        } else {
            let mut parts = path.strip_prefix("/client/v4/")?.split('/');
            match (parts.next(), parts.next(), parts.next()) {
                (Some("accounts" | "zones"), Some(_), Some(name)) => name,
                _ => return Some(StatusCode::NOT_FOUND.into_response()),
            }
        };
        let owned = self.clone();
        let (method, uri, headers, body, resource) = (
            method.clone(),
            uri.clone(),
            headers.clone(),
            body.clone(),
            resource.to_owned(),
        );
        let res = tokio::task::spawn_blocking(move || match resource.as_str() {
            "r2" => {
                let mut store = owned
                    .r2
                    .lock()
                    .map_err(|_| anyhow::anyhow!("R2 connection unavailable"))?;
                crate::s3::handle(
                    &mut store,
                    &owned.buckets,
                    &method,
                    &uri,
                    &headers,
                    &body,
                    owned.local.test_clock,
                )
            }
            "k2" => {
                let _pending = match k2::guard(&uri, &headers, &body, owned.local.test_clock)? {
                    Ok(g) => g,
                    Err(r) => return Ok(r),
                };
                let mut store = owned
                    .k2
                    .lock()
                    .map_err(|_| anyhow::anyhow!("K2 connection unavailable"))?;
                k2::handle(&mut store, &method, &uri, &headers, &body, owned.local)
            }
            "queues" | "event_notifications" => queues::handle(
                &mut owned.queues.lock().unwrap(),
                &method,
                &uri,
                &headers,
                &body,
                owned.local.test_clock,
            ),
            "pipelines" => basin::handle(
                &mut owned.r2.lock().unwrap(),
                &owned.buckets,
                &method,
                &uri,
                &headers,
                &body,
                owned.local,
            ),
            "basin-catalog" => catalog::handle(
                &mut owned.r2.lock().unwrap(),
                &method,
                &uri,
                &headers,
                &body,
                owned.local,
            ),
            "workers" => {
                let response = workers::handle(
                    &mut owned.workers.lock().unwrap(),
                    &method,
                    &uri,
                    &headers,
                    &body,
                    &owned.workerd,
                    &owned.fleet,
                )?;
                if !matches!(method, Method::GET | Method::HEAD) && response.status().is_success() {
                    owned.fleet.sync()?;
                }
                Ok(response)
            }
            _ => Ok(StatusCode::NOT_IMPLEMENTED.into_response()),
        })
        .await;
        Some(respond(res.unwrap_or_else(|e| Err(e.into()))))
    }
}
async fn flush(db: Db, time: i64) -> Result<()> {
    tokio::task::spawn_blocking(move || basin::flush(&mut db.lock().unwrap(), time)).await?
}
