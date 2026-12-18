//! Process-local telemetry. Keep filesystem scans, OTLP encoding and network I/O off requests.
use anyhow::{Result, ensure};
use axum::{
    Json,
    body::HttpBody,
    extract::Request,
    http::{HeaderMap, Method, StatusCode, header},
    middleware::Next,
    response::{IntoResponse, Response},
};
use serde::Serialize;
use serde_json::json;
use std::{
    collections::{BTreeMap, VecDeque},
    path::PathBuf,
    sync::{
        Mutex, OnceLock,
        atomic::{AtomicU64, Ordering::Relaxed},
    },
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};
use tokio::sync::mpsc;
use uuid::Uuid;

mod otlp;
mod sample;

static MONITOR: OnceLock<Monitor> = OnceLock::new();
const ROOT: &str = "/cdn-cgi/local/observe";

pub fn init(state: PathBuf, endpoint: Option<String>) -> Result<()> {
    let exporter = endpoint.map(otlp::Exporter::new).transpose()?;
    let (tx, rx) = mpsc::channel(1024);
    let monitor = Monitor {
        started_ns: now_ns(),
        active: AtomicU64::default(),
        history: Mutex::default(),
        spans: exporter.as_ref().map(|_| tx),
        dropped: AtomicU64::default(),
    };
    ensure!(MONITOR.set(monitor).is_ok(), "Already observing");
    let monitor = MONITOR.get().unwrap();
    sample::start(state, monitor)?;
    if let Some(exporter) = exporter {
        exporter.start(monitor, rx);
    }
    Ok(())
}

struct Monitor {
    started_ns: u64,
    active: AtomicU64,
    history: Mutex<History>,
    spans: Option<mpsc::Sender<Span>>,
    dropped: AtomicU64,
}

#[derive(Default, Clone)]
struct History {
    requests: u64,
    errors: u64,
    services: BTreeMap<&'static str, Service>,
    samples: VecDeque<sample::Sample>,
    recent: VecDeque<Recent>,
}

#[derive(Default, Clone)]
struct Service {
    requests: u64,
    errors: u64,
    bytes_in: u64,
    bytes_out: u64,
    durations: VecDeque<Duration>,
    http: BTreeMap<&'static str, otlp::Histogram>,
}

#[derive(Serialize, Clone)]
struct Recent {
    ts_ms: u64,
    service: &'static str,
    method: &'static str,
    status: u16,
    duration_ms: f64,
    trace_id: String,
}

struct Span {
    start_ns: u64,
    elapsed: Duration,
    trace: Trace,
    service: &'static str,
    method: &'static str,
    status: u16,
}

fn now_ns() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_nanos() as u64
}

impl Monitor {
    fn record(&self, span: Span, bytes_in: u64, bytes_out: u64) {
        let error = u64::from(span.status >= 400);
        let mut h = self.history.lock().unwrap();
        h.requests += 1;
        h.errors += error;
        let s = h.services.entry(span.service).or_default();
        s.requests += 1;
        s.errors += error;
        s.bytes_in = s.bytes_in.saturating_add(bytes_in);
        s.bytes_out = s.bytes_out.saturating_add(bytes_out);
        if s.durations.len() == 256 {
            s.durations.pop_front();
        }
        s.durations.push_back(span.elapsed);
        if self.spans.is_some() && span.method != "EVENT" {
            s.http.entry(span.method).or_default().record(span.elapsed);
        }
        if h.recent.len() == 100 {
            h.recent.pop_back();
        }
        h.recent.push_front(Recent {
            ts_ms: now_ns() / 1_000_000,
            service: span.service,
            method: span.method,
            status: span.status,
            duration_ms: span.elapsed.as_secs_f64() * 1000.,
            trace_id: span.trace.id.clone(),
        });
        drop(h);
        if span.trace.sampled
            && let Some(tx) = &self.spans
            && tx.try_send(span).is_err()
        {
            self.dropped.fetch_add(1, Relaxed);
        }
    }

    fn snapshot(&self) -> Response {
        let h = self.history.lock().unwrap().clone();
        let services: Vec<_> = h
            .services
            .into_iter()
            .map(|(name, mut s)| {
                let times = s.durations.make_contiguous();
                times.sort_unstable();
                let percentile =
                    |p: usize| times[(times.len() * p).div_ceil(100) - 1].as_secs_f64() * 1000.;
                json!({"name":name, "requests":s.requests, "errors":s.errors,
                "bytes_in":s.bytes_in, "bytes_out":s.bytes_out,
                "p50_ms":percentile(50), "p95_ms":percentile(95)})
            })
            .collect();
        let data = json!({
            "started_ms":self.started_ns/1_000_000, "now_ms":now_ns()/1_000_000,
            "requests":h.requests, "errors":h.errors, "active":self.active.load(Relaxed),
            "services": services, "samples":h.samples, "recent":h.recent
        });
        ([(header::CACHE_CONTROL, "no-store")], Json(data)).into_response()
    }
}

// Never retain arbitrary methods, resource names or URL components as labels.
fn service(path: &str) -> &'static str {
    if let Some(api) = path.strip_prefix("/client/v4/") {
        return match api.split('/').nth(2) {
            Some("workers") => "workers",
            Some("queues" | "event_notifications") => "queues",
            Some("k2") => "k2",
            Some("pipelines") => "pipelines",
            Some("basin-catalog") => "catalog",
            Some("r2") => "r2",
            _ => "api",
        };
    }
    if path.starts_with("/api/v1/accounts/") && path.contains("/basin-sql/") {
        return "sql";
    }
    for (prefix, name) in [
        ("/k2/", "k2"),
        ("/cdn-cgi/local/r2/", "r2"),
        ("/cdn-cgi/local/queues/", "queues"),
        ("/cdn-cgi/local/cron/", "cron"),
        ("/cdn-cgi/local/scheduled", "cron"),
        ("/cdn-cgi/local/pipelines/", "pipelines"),
        ("/basin/", "pipelines"),
        ("/iceberg/", "catalog"),
    ] {
        if path.starts_with(prefix) {
            return name;
        }
    }
    "workers"
}

struct Trace {
    id: String,
    parent: Option<String>,
    span_id: String,
    sampled: bool,
}

impl Trace {
    fn new(parent: Option<(&str, &str, bool)>) -> Self {
        let (id, parent, sampled) = match parent {
            Some((id, span, sampled)) => (id.to_owned(), Some(span.to_owned()), sampled),
            None => (Uuid::new_v4().simple().to_string(), None, true),
        };
        let span_id = hex::encode(&Uuid::new_v4().as_bytes()[..8]);
        Self {
            id,
            parent,
            span_id,
            sampled,
        }
    }
}

fn parse_parent(headers: &HeaderMap) -> Option<(&str, &str, bool)> {
    let mut values = headers.get_all("traceparent").iter();
    let mut fields = values.next()?.to_str().ok()?.split('-');
    let (version, id, parent, flags) = (
        fields.next()?,
        fields.next()?,
        fields.next()?,
        fields.next()?,
    );
    let hex = |v: &str, len| {
        v.len() == len
            && v.bytes()
                .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
    };
    if values.next().is_some()
        || !hex(version, 2)
        || version == "ff"
        || version == "00" && fields.next().is_some()
        || !hex(id, 32)
        || !hex(parent, 16)
        || !hex(flags, 2)
        || id.bytes().all(|b| b == b'0')
        || parent.bytes().all(|b| b == b'0')
    {
        return None;
    }
    Some((id, parent, u8::from_str_radix(flags, 16).ok()? & 1 == 1))
}

struct Active(&'static Monitor);
impl Drop for Active {
    fn drop(&mut self) {
        self.0.active.fetch_sub(1, Relaxed);
    }
}

pub async fn middleware(mut req: Request, next: Next) -> Response {
    let Some(monitor) = MONITOR.get() else {
        return next.run(req).await;
    };
    let path = req.uri().path();
    if path == ROOT || path.starts_with("/cdn-cgi/local/observe/") {
        if path == "/cdn-cgi/local/observe/data" {
            return if req.method() == Method::GET {
                monitor.snapshot()
            } else {
                (StatusCode::METHOD_NOT_ALLOWED, [(header::ALLOW, "GET")]).into_response()
            };
        }
        return next.run(req).await;
    }
    let started = Instant::now();
    let start_ns = now_ns();
    monitor.active.fetch_add(1, Relaxed);
    let _active = Active(monitor);
    let service = service(path);
    let method = match *req.method() {
        Method::GET => "GET",
        Method::HEAD => "HEAD",
        Method::POST => "POST",
        Method::PUT => "PUT",
        Method::PATCH => "PATCH",
        Method::DELETE => "DELETE",
        Method::OPTIONS => "OPTIONS",
        Method::CONNECT => "CONNECT",
        Method::TRACE => "TRACE",
        _ => "_OTHER",
    };
    let bytes_in = req.body().size_hint().exact().unwrap_or_default();
    // Signed R2 requests must reach the verifier with the original headers.
    let trace = Trace::new(parse_parent(req.headers()));
    if service != "r2" {
        if trace.parent.is_none() {
            req.headers_mut().remove("tracestate");
        }
        let value = format!(
            "00-{}-{}-0{}",
            trace.id,
            trace.span_id,
            u8::from(trace.sampled)
        );
        req.headers_mut()
            .insert("traceparent", value.parse().unwrap());
    }
    let res = next.run(req).await;
    let bytes_out = if method == "HEAD" {
        0
    } else {
        res.body().size_hint().exact().unwrap_or_default()
    };
    monitor.record(
        Span {
            start_ns,
            elapsed: started.elapsed(),
            trace,
            service,
            method,
            status: res.status().as_u16(),
        },
        bytes_in,
        bytes_out,
    );
    res
}

pub fn event(service: &str, elapsed: Duration, ok: bool) {
    let Some(monitor) = MONITOR.get() else { return };
    let service = match service {
        "r2" => "r2",
        "cron" | "scheduled" => "cron",
        "queues" | "queue" => "queues",
        "pipelines" | "pipeline" => "pipelines",
        _ => "background",
    };
    monitor.record(
        Span {
            start_ns: now_ns().saturating_sub(elapsed.as_nanos() as u64),
            elapsed,
            trace: Trace::new(None),
            service,
            method: "EVENT",
            status: if ok { 200 } else { 500 },
        },
        0,
        0,
    );
}
