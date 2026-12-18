//! Resolve a committed deployment once per event. Never hold the workers
//! database while running user code, which may call back into local bindings.
use super::*;
use crate::{Db, bridge, queues, schedule::Cron};
use anyhow::{Context as _, ensure};
use runtime::Runtime;
use std::{
    collections::{BTreeSet, VecDeque},
    path::PathBuf,
    sync::{Arc, Mutex},
};

// Several independent splits can yield exponentially many combinations.
// Keep the most recently used graphs, leaving in-flight requests their Arc.
const CACHE_SIZE: usize = 32;
type Runtimes = VecDeque<(Vec<String>, Arc<Runtime>)>;

#[derive(Clone)]
pub struct Fleet {
    db: Db,
    objects: Db,
    queues: Db,
    buckets: Arc<BTreeSet<String>>,
    bin: Arc<PathBuf>,
    live: Arc<Mutex<Runtimes>>,
}

pub(super) fn resource_name(b: &Value) -> Result<&str> {
    let key = match b["type"].as_str() {
        Some("queue") => &b["queue_name"],
        Some("r2_bucket") => &b["bucket_name"],
        Some("pipeline" | "pipelines") => b
            .get("pipeline")
            .or_else(|| b.get("stream"))
            .ok_or_else(invalid)?,
        Some("assets") => return Ok("assets"),
        _ => return Err(unsupported()),
    };
    key.as_str()
        .filter(|s| upload::safe_name(s))
        .ok_or_else(invalid)
}

// One native workerd service per selected Worker. Bindings point to indices
// rather than user-supplied names, so cycles and aliases share an isolate.
pub(super) struct Graph {
    pub workers: Vec<Version>,
    pub targets: BTreeMap<String, usize>,
    // Exports required at publication. None denotes the default export.
    pub checks: BTreeSet<(usize, Option<String>)>,
}

impl Graph {
    pub fn resolve(
        db: &Connection,
        account: &str,
        root: &Worker,
        version: Version,
        headers: Option<&HeaderMap>,
    ) -> Result<Self> {
        let mut graph = Self {
            workers: vec![version],
            targets: BTreeMap::from([(root.name.clone(), 0)]),
            checks: BTreeSet::new(),
        };
        let mut alternatives = BTreeMap::new();
        let mut index = 0;
        while index < graph.workers.len() {
            let mut pending = Vec::new();
            for binding in graph.workers[index].services() {
                let (name, entrypoint) = upload::service(binding)?;
                if !graph.targets.contains_key(name) {
                    let unavailable = || reject(400, 10021, "Service binding target unavailable");
                    let target = Worker::load(db, account, name, false)?.ok_or_else(unavailable)?;
                    let selected = target.active(db, headers, true)?.ok_or_else(unavailable)?;
                    graph
                        .targets
                        .insert(name.to_owned(), graph.workers.len() + pending.len());
                    pending.push(selected);
                    // During validation also link the other half of a split.
                    if headers.is_none() {
                        let d = target.deployment(db, None)?.ok_or_else(unavailable)?;
                        if let Some(id) = d["versions"][1]["version_id"].as_str() {
                            alternatives
                                .insert(name.to_owned(), graph.workers.len() + pending.len());
                            pending.push(target.version(db, id, true)?.ok_or_else(unavailable)?);
                        }
                    }
                }
                if headers.is_none() {
                    // Workerd links named bindings to the selected target itself,
                    // but allows unnamed links to modules without a default.
                    if entrypoint.is_none() {
                        graph.checks.insert((graph.targets[name], None));
                    }
                    if let Some(&alt) = alternatives.get(name) {
                        graph.checks.insert((alt, entrypoint.map(str::to_owned)));
                    }
                }
            }
            if pending.iter().any(|v| v.assets_only) {
                return Err(unsupported());
            }
            graph.workers.extend(pending);
            index += 1;
        }
        Ok(graph)
    }
}

fn resources(db: &Connection) -> Result<Vec<Worker>> {
    db.prepare("SELECT metadata FROM workers WHERE account='local' ORDER BY name")?
        .query_map([], |r| r.get::<_, String>(0))?
        .map(|r| Ok(serde_json::from_str(&r?)?))
        .collect()
}

fn routed(db: &Connection, headers: &HeaderMap, uri: &Uri) -> Result<Option<String>> {
    let Some(host) = headers
        .get("host")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.split(':').next())
    else {
        return Ok(None);
    };
    let host = host.to_ascii_lowercase();
    let path = uri.path_and_query().map_or("/", |v| v.as_str());
    let mut domain = None;
    let mut best = None;
    let mut stmt=db.prepare("SELECT kind,data FROM resources WHERE kind='routes' OR owner='local' AND kind IN ('domains','subdomain') ORDER BY rowid")?;
    let mut rows = stmt.query([])?;
    while let Some(row) = rows.next()? {
        let v: Value = serde_json::from_str(&row.get::<_, String>(1)?)?;
        match row.get::<_, String>(0)?.as_str() {
            "domains"
                if v["enabled"] != false
                    && v["hostname"]
                        .as_str()
                        .is_some_and(|s| s.eq_ignore_ascii_case(&host)) =>
            {
                domain = v["service"].as_str().map(str::to_string)
            }
            "subdomain" => {
                if let Some(sub) = v["subdomain"].as_str()
                    && let Some(script) = host.strip_suffix(&format!(".{sub}.workers.dev"))
                    && let Some(w) = Worker::load(db, "local", script, false)?
                    && w.subdomain["enabled"] == true
                {
                    domain = Some(script.into());
                }
            }
            "routes" => {
                let Some(pattern) = v["pattern"].as_str() else {
                    continue;
                };
                let (scheme, pattern) = pattern.split_once("://").unwrap_or(("", pattern));
                if !scheme.is_empty()
                    && scheme
                        != headers
                            .get("x-forwarded-proto")
                            .and_then(|v| v.to_str().ok())
                            .unwrap_or("http")
                {
                    continue;
                }
                let (h, p) = pattern.split_once('/').unwrap_or((pattern, "*"));
                let h = h.to_ascii_lowercase();
                let host_ok = if let Some(suffix) = h.strip_prefix('*') {
                    host.ends_with(suffix)
                } else {
                    host == h
                };
                let p = format!("/{p}");
                let path_ok = if let Some(prefix) = p.strip_suffix('*') {
                    path.starts_with(prefix)
                } else {
                    path == p
                };
                let score = (
                    pattern.trim_matches('*').len(),
                    !h.starts_with('*'),
                    !p.ends_with('*'),
                    !scheme.is_empty(),
                );
                if host_ok && path_ok && best.as_ref().is_none_or(|(s, _)| *s < score) {
                    best = Some((score, v["script"].as_str().map(str::to_owned)));
                }
            }
            _ => {}
        }
    }
    Ok(best.and_then(|(_, name)| name).or(domain))
}

struct Ports(Vec<tokio::task::JoinHandle<()>>);
impl Drop for Ports {
    fn drop(&mut self) {
        for p in &self.0 {
            p.abort();
        }
    }
}
impl Fleet {
    pub fn new(
        db: Db,
        objects: Db,
        queues: Db,
        buckets: Arc<BTreeSet<String>>,
        bin: Arc<PathBuf>,
    ) -> Self {
        Self {
            db,
            objects,
            queues,
            buckets,
            bin,
            live: Default::default(),
        }
    }

    // Check dependencies before committing a version or changing traffic.
    // Bind queue identities so a replacement with the same name cannot
    // receive an older deployment's traffic during rollback.
    pub(super) fn validate(&self, account: &str, v: &Version) -> Result<BTreeMap<String, String>> {
        let mut ids = BTreeMap::new();
        for b in v.bindings() {
            match b["type"].as_str() {
                Some("r2_bucket")
                    if (account != "local"
                        || !self.buckets.contains(resource_name(b)?)
                        || !b["jurisdiction"].is_null() && b["jurisdiction"] != "default") =>
                {
                    return Err(reject(400, 10021, "R2 bucket or jurisdiction unavailable"));
                }
                Some("queue") => {
                    let queue = resource_name(b)?;
                    let key: String = self
                        .queues
                        .lock()
                        .unwrap()
                        .query_row(
                            "SELECT id FROM queues WHERE account=? AND name=?",
                            [account, queue],
                            |r| r.get(0),
                        )
                        .optional()?
                        .ok_or_else(|| reject(400, 10021, "Queue unavailable"))?;
                    if v.queue_ids.get(queue).is_some_and(|id| id != &key) {
                        return Err(conflict());
                    }
                    ids.insert(queue.to_owned(), key);
                }
                Some("pipeline" | "pipelines") => {
                    let stream = resource_name(b)?;
                    let enabled:bool=self.objects.lock().unwrap().query_row("SELECT EXISTS(SELECT 1 FROM basin_resources WHERE account=?1 AND kind='streams' AND (name=?2 OR id=?2) AND json_extract(doc,'$.worker_binding.enabled')=1)",[account,stream],|r|r.get(0))?;
                    if !enabled {
                        return Err(reject(400, 10021, "Stream unavailable for Worker binding"));
                    }
                }
                _ => {}
            }
        }
        Ok(ids)
    }

    pub fn sync(&self) -> Result<()> {
        let db = self.db.lock().unwrap();
        let mut producers = Vec::new();
        let mut active = BTreeSet::new();
        for w in resources(&db)? {
            if let Some(d) = w.deployment(&db, None)? {
                for split in d["versions"].as_array().ok_or_else(invalid)? {
                    let id = split["version_id"].as_str().ok_or_else(invalid)?;
                    active.insert(id.to_string());
                    let v = w.version(&db, id, false)?.ok_or_else(missing)?;
                    for b in v.bindings().iter().filter(|b| b["type"] == "queue") {
                        producers.push((resource_name(b)?.to_string(), w.name.clone()));
                    }
                }
            }
        }
        producers.sort();
        producers.dedup();
        self.live
            .lock()
            .unwrap()
            .retain(|(ids, _)| ids.iter().all(|id| active.contains(id)));
        queues::sync_producers(
            &self.queues.lock().unwrap(),
            &producers,
            crate::control::now(),
        )?;
        Ok(())
    }

    fn runtime(&self, graph: Graph) -> Result<Arc<Runtime>> {
        let key: Vec<_> = graph.workers.iter().map(|v| v.id.clone()).collect();
        let mut live = self.live.lock().unwrap();
        if let Some(pos) = live.iter().position(|(ids, _)| ids == &key)
            && let Some((_, mut rt)) = live.remove(pos)
            && Arc::get_mut(&mut rt).is_none_or(Runtime::alive)
        {
            live.push_back((key, rt.clone()));
            return Ok(rt);
        }
        let mut endpoints = BTreeMap::new();
        let mut tasks = Ports(vec![]);
        let handle = tokio::runtime::Handle::current();
        for (worker, v) in graph.workers.iter().enumerate() {
            for (i, b) in v.bindings().iter().enumerate() {
                let (addr, task) = match b["type"].as_str() {
                    Some("r2_bucket") => {
                        let bucket = resource_name(b)?;
                        ensure!(self.buckets.contains(bucket), "Unconfigured R2 bucket");
                        handle
                            .block_on(crate::r2_service(self.objects.clone(), bucket.to_owned()))?
                    }
                    Some("queue") => handle.block_on(bridge::channel(
                        self.queues.clone(),
                        resource_name(b)?.to_owned(),
                        false,
                    ))?,
                    Some("pipeline" | "pipelines") => handle.block_on(bridge::channel(
                        self.objects.clone(),
                        resource_name(b)?.to_owned(),
                        true,
                    ))?,
                    Some("assets") => {
                        handle.block_on(asset_service(self.db.clone(), v.config.clone()))?
                    }
                    _ => continue,
                };
                endpoints.insert((worker, i), addr);
                tasks.0.push(task);
            }
        }
        let mut runtime = Runtime::launch(&self.bin, &graph, &endpoints)?;
        runtime.tasks = std::mem::take(&mut tasks.0);
        let rt = Arc::new(runtime);
        if live.len() >= CACHE_SIZE {
            live.pop_front();
        }
        live.push_back((key, rt.clone()));
        Ok(rt)
    }

    fn select(&self, method: &Method, uri: Uri, headers: &HeaderMap) -> Result<Target> {
        let db = self.db.lock().unwrap();
        let (script, target) =
            if let Some(tail) = uri.path().strip_prefix("/cdn-cgi/local/workers/") {
                let (name, suffix) = tail.split_once('/').unwrap_or((tail, ""));
                let mut path = format!("/{suffix}");
                if let Some(query) = uri.query() {
                    path.push('?');
                    path.push_str(query);
                }
                (name.to_owned(), path.parse()?)
            } else if let Some(name) = routed(&db, headers, &uri)? {
                (name, uri)
            } else {
                return Ok(Target::Main(uri));
            };
        let Some(w) = Worker::load(&db, "local", &script, false)? else {
            return Ok(Target::Response(StatusCode::NOT_FOUND.into_response()));
        };
        let Some(v) = w.active(&db, Some(headers), true)? else {
            return Ok(Target::Response(StatusCode::NOT_FOUND.into_response()));
        };
        if v.assets_only {
            return Ok(Target::Response(assets::fetch(
                &db, &v.config, method, &target, headers,
            )?));
        }
        if v.config.get("assets").is_some()
            && let Some(response) = assets::serve(&db, &v.config, method, &target, headers)?
        {
            return Ok(Target::Response(response));
        }
        let graph = Graph::resolve(&db, "local", &w, v, Some(headers))?;
        drop(db);
        Ok(Target::Deployed(self.runtime(graph)?, target))
    }

    pub async fn http(
        &self,
        client: &reqwest::Client,
        main_port: u64,
        method: Method,
        uri: Uri,
        mut headers: HeaderMap,
        body: Body,
    ) -> Result<Response> {
        let (fleet, m, h) = (self.clone(), method.clone(), headers.clone());
        let target = tokio::task::spawn_blocking(move || fleet.select(&m, uri, &h)).await??;
        match target {
            Target::Response(r) => Ok(r),
            Target::Main(uri) => crate::proxy(client, main_port, method, uri, headers, body).await,
            Target::Deployed(rt, uri) => {
                if headers
                    .get("authorization")
                    .is_some_and(|v| v == "Bearer tinyflare-local")
                {
                    headers.remove("authorization");
                }
                let mut response =
                    crate::proxy(client, rt.port.into(), method, uri, headers, body).await?;
                response.extensions_mut().insert(rt);
                Ok(response)
            }
        }
    }

    pub async fn runner(&self, name: String) -> Result<Option<Arc<Runtime>>> {
        let fleet = self.clone();
        tokio::task::spawn_blocking(move || {
            let db = fleet.db.lock().unwrap();
            let Some(w) = Worker::load(&db, "local", &name, false)? else {
                return Ok(None);
            };
            let headers = HeaderMap::new();
            let Some(v) = w.active(&db, Some(&headers), true)? else {
                return Ok(None);
            };
            let graph = Graph::resolve(&db, "local", &w, v, Some(&headers))?;
            drop(db);
            Ok(Some(fleet.runtime(graph)?))
        })
        .await?
    }

    pub async fn scheduled(&self, client: &reqwest::Client, ms: i64) -> Result<usize> {
        let db = self.db.clone();
        let scripts = tokio::task::spawn_blocking(move || resources(&db.lock().unwrap())).await??;
        let time = chrono::DateTime::from_timestamp_millis(ms).context("Invalid timestamp")?;
        let mut count = 0;
        for w in scripts {
            for entry in w.schedules.as_array().ok_or_else(invalid)? {
                let expr = entry["cron"].as_str().ok_or_else(invalid)?;
                if !expr.parse::<Cron>()?.matches(time)? {
                    continue;
                }
                let Some(rt) = self.runner(w.name.clone()).await? else {
                    continue;
                };
                client
                    .get(format!(
                        "http://127.0.0.1:{}/cdn-cgi/local/scheduled",
                        rt.port
                    ))
                    .header("authorization", &rt.token)
                    .query(&[("cron", expr), ("time", &ms.to_string())])
                    .timeout(std::time::Duration::from_secs(60))
                    .send()
                    .await?
                    .error_for_status()?;
                count += 1;
            }
        }
        Ok(count)
    }
}

enum Target {
    Main(Uri),
    Deployed(Arc<Runtime>, Uri),
    Response(Response),
}

async fn asset_service(db: Db, config: Value) -> Result<(String, tokio::task::JoinHandle<()>)> {
    let socket = crate::listener(0).await?;
    let address = socket.local_addr()?.to_string();
    let router = axum::Router::new().fallback(
        move |method: Method, uri: Uri, headers: HeaderMap| async move {
            crate::respond(
                tokio::task::spawn_blocking(move || {
                    assets::fetch(&db.lock().unwrap(), &config, &method, &uri, &headers)
                })
                .await
                .unwrap_or_else(|e| Err(e.into())),
            )
        },
    );
    let task = tokio::spawn(async move {
        let _ = axum::serve(socket, router).await;
    });
    Ok((address, task))
}
