//! OTLP/HTTP JSON mapping uses numeric enums, hex IDs and decimal strings for 64-bit integers.
use super::{Monitor, Span, now_ns};
use anyhow::{Context, Result, ensure};
use reqwest::{Client, redirect::Policy};
use serde_json::{Value, json};
use std::{sync::atomic::Ordering::Relaxed, time::Duration};
use tokio::{sync::mpsc, time};
use url::{Host, Url};
use uuid::Uuid;

pub(super) struct Exporter {
    base: String,
    client: Client,
}

impl Exporter {
    pub fn new(endpoint: String) -> Result<Self> {
        const INVALID: &str = "--otlp-endpoint requires a loopback HTTP base URL without credentials, query or fragment";
        let mut url = Url::parse(&endpoint).context(INVALID)?;
        ensure!(
            url.scheme() == "http"
                && url.username().is_empty()
                && url.password().is_none()
                && url.query().is_none()
                && url.fragment().is_none()
                && url.port() != Some(0),
            INVALID
        );
        match url.host() {
            Some(Host::Ipv4(ip)) if ip.is_loopback() => (),
            Some(Host::Ipv6(ip)) if ip.is_loopback() => (),
            Some(Host::Domain("localhost")) => url.set_host(Some("127.0.0.1"))?,
            _ => anyhow::bail!(INVALID),
        }
        let client = Client::builder()
            .no_proxy()
            .redirect(Policy::none())
            .timeout(Duration::from_secs(2))
            .build()?;
        Ok(Self {
            base: url.as_str().trim_end_matches('/').to_owned(),
            client,
        })
    }

    pub fn start(self, monitor: &'static Monitor, mut rx: mpsc::Receiver<Span>) {
        let traces = self.client.clone();
        let url = format!("{}/v1/traces", self.base);
        tokio::spawn(async move {
            let mut failed = false;
            while let Some(first) = rx.recv().await {
                time::sleep(Duration::from_millis(100)).await;
                let mut batch = vec![span(first)];
                while batch.len() < 128
                    && let Ok(next) = rx.try_recv()
                {
                    batch.push(span(next));
                }
                let count = batch.len() as u64;
                let body = json!({"resourceSpans":[{"resource":resource(), "scopeSpans":[
                    {"scope":{"name":"tinyflare"}, "spans":batch}
                ]}]});
                let rejected = send(&traces, &url, body, &mut failed)
                    .await
                    .unwrap_or(count);
                monitor.dropped.fetch_add(rejected.min(count), Relaxed);
            }
        });
        tokio::spawn(async move {
            let url = format!("{}/v1/metrics", self.base);
            let mut failed = false;
            loop {
                time::sleep(Duration::from_secs(2)).await;
                let _ = send(&self.client, &url, metrics(monitor), &mut failed).await;
            }
        });
    }
}

// Bounded retries keep a stalled collector from blocking the sampler or filling memory.
// Return the number of rejected spans, or None for a failed batch.
async fn send(client: &Client, url: &str, body: Value, failed: &mut bool) -> Option<u64> {
    let payload = axum::body::Bytes::from(serde_json::to_vec(&body).unwrap());
    'attempts: for attempt in 0..3 {
        let response = client
            .post(url)
            .header("content-type", "application/json")
            .body(payload.clone())
            .send()
            .await;
        let mut delay =
            Duration::from_millis((200 << attempt) + u64::from(Uuid::new_v4().as_bytes()[0]));
        if let Ok(mut res) = response {
            match res.status().as_u16() {
                200 => {
                    // Drain small acknowledgements for connection reuse. Never log replies.
                    let mut ack = Vec::new();
                    loop {
                        match res.chunk().await {
                            Ok(Some(chunk)) if ack.len() + chunk.len() <= 8192 => {
                                ack.extend_from_slice(&chunk)
                            }
                            Ok(None) => break,
                            _ => break 'attempts,
                        }
                    }
                    let Ok(Value::Object(reply)) = serde_json::from_slice(&ack) else {
                        break;
                    };
                    let partial = reply.get("partialSuccess");
                    if partial.is_some() && !*failed {
                        eprintln!("Tinyflare: OTLP collector reported partial success");
                    }
                    *failed = partial.is_some();
                    let rejected = partial.and_then(|v| v.get("rejectedSpans"));
                    return Some(
                        rejected
                            .and_then(|n| n.as_u64().or_else(|| n.as_str()?.parse().ok()))
                            .unwrap_or(0),
                    );
                }
                408 | 429 | 502..=504 => {
                    if let Some(wait) = res
                        .headers()
                        .get("retry-after")
                        .and_then(|v| v.to_str().ok()?.parse::<u64>().ok())
                    {
                        if wait > 5 {
                            break;
                        }
                        delay = delay.max(Duration::from_secs(wait));
                    }
                }
                _ => break,
            }
        }
        if attempt < 2 {
            time::sleep(delay).await;
        }
    }
    if !*failed {
        eprintln!("Tinyflare: OTLP export failed, dropping batch");
    }
    *failed = true;
    None
}

fn attr(key: &str, value: &str) -> Value {
    json!({"key":key, "value":{"stringValue":value}})
}

fn resource() -> Value {
    json!({"attributes":[attr("service.name","tinyflare"), attr("service.version",env!("CARGO_PKG_VERSION"))]})
}

fn span(s: Span) -> Value {
    let event = s.method == "EVENT";
    let mut attrs = vec![attr("tinyflare.service", s.service)];
    if !event {
        attrs.extend([
            attr("http.request.method", s.method),
            attr("url.scheme", "http"),
            json!({"key":"http.response.status_code","value":{"intValue":s.status.to_string()}}),
        ]);
    }
    let error = s.status >= 500;
    if error {
        attrs.push(attr("error.type", &s.status.to_string()));
    }
    let mut value = json!({
        "name": if event { format!("{} dispatch",s.service) } else { s.method.to_owned() },
        "traceId":s.trace.id, "spanId":s.trace.span_id,
        // W3C sampled bit, plus OTLP's known and remote bits for a remote parent.
        "flags":if s.trace.parent.is_some() { 0x301 } else { 1 },
        "kind":if event { 1 } else { 2 },
        "startTimeUnixNano":s.start_ns.to_string(),
        "endTimeUnixNano":(s.start_ns + s.elapsed.as_nanos() as u64).to_string(),
        "attributes":attrs, "status":{"code":if error { 2 } else { 0 }}
    });
    if let Some(id) = s.trace.parent {
        value["parentSpanId"] = Value::String(id);
    }
    value
}

const BOUNDS: [f64; 14] = [
    0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1., 2.5, 5., 7.5, 10.,
];

#[derive(Default, Clone)]
pub(super) struct Histogram {
    sum: f64,
    buckets: [u64; BOUNDS.len() + 1],
}

impl Histogram {
    pub fn record(&mut self, elapsed: Duration) {
        let seconds = elapsed.as_secs_f64();
        self.sum += seconds;
        self.buckets[BOUNDS.partition_point(|&b| b < seconds)] += 1;
    }
}

fn metrics(monitor: &Monitor) -> Value {
    let h = monitor.history.lock().unwrap().clone();
    let start = monitor.started_ns.to_string();
    let now = now_ns().to_string();
    let mut metrics = Vec::new();
    let sum = |name: &str, unit: &str, points: Vec<Value>| {
        json!({"name":name, "unit":unit,
        "sum":{"aggregationTemporality":2, "isMonotonic":true, "dataPoints":points}})
    };
    if !h.services.is_empty() {
        for (name, unit, index) in [
            ("tinyflare.requests", "{request}", 0),
            ("tinyflare.errors", "{error}", 1),
            ("tinyflare.bytes_in", "By", 2),
            ("tinyflare.bytes_out", "By", 3),
        ] {
            let points = h
                .services
                .iter()
                .map(|(service, s)| {
                    let value = [s.requests, s.errors, s.bytes_in, s.bytes_out][index];
                    json!({"attributes":[attr("tinyflare.service",service)],
                    "startTimeUnixNano":start, "timeUnixNano":now, "asInt":value.to_string()})
                })
                .collect();
            metrics.push(sum(name, unit, points));
        }
    }
    let mut durations = Vec::new();
    for (service, s) in &h.services {
        for (method, d) in &s.http {
            durations.push(json!({"attributes":[attr("tinyflare.service",service),
                attr("http.request.method", method), attr("url.scheme","http")],
                "startTimeUnixNano":start, "timeUnixNano":now,
                "count":d.buckets.iter().sum::<u64>().to_string(), "sum":d.sum,
                "explicitBounds":BOUNDS, "bucketCounts":d.buckets.map(|v|v.to_string())}));
        }
    }
    if !durations.is_empty() {
        metrics.push(json!({"name":"http.server.request.duration","unit":"s",
            "histogram":{"aggregationTemporality":2,"dataPoints":durations}}));
    }
    metrics.push(sum("tinyflare.spans.dropped","{span}",vec![json!({
        "startTimeUnixNano":start, "timeUnixNano":now, "asInt":monitor.dropped.load(Relaxed).to_string()
    })]));
    let gauge = |name: &str, unit: &str, time: &str, value: f64| {
        json!({"name":name, "unit":unit,
        "gauge":{"dataPoints":[{"timeUnixNano":time, "asDouble":value}]}})
    };
    metrics.push(gauge(
        "tinyflare.active",
        "{request}",
        &now,
        monitor.active.load(Relaxed) as f64,
    ));
    if let Some(s) = h.samples.back() {
        let at = (s.ts_ms * 1_000_000).to_string();
        if let Some(cpu) = s.cpu_percent {
            metrics.push(gauge("tinyflare.cpu.percent", "%", &at, f64::from(cpu)));
        }
        if let Some(rss) = s.rss_bytes {
            metrics.push(gauge("tinyflare.rss", "By", &at, rss as f64));
        }
        if let Some(peak) = s.cgroup_peak_bytes {
            metrics.push(gauge(
                "tinyflare.cgroup.memory.peak",
                "By",
                &at,
                peak as f64,
            ));
        }
        if let Some(limit) = s.cgroup_limit_bytes {
            metrics.push(gauge(
                "tinyflare.cgroup.memory.limit",
                "By",
                &at,
                limit as f64,
            ));
        }
        if let Some(disk) = s.disk_bytes {
            metrics.push(gauge("tinyflare.state.size", "By", &at, disk as f64));
        }
    }
    json!({"resourceMetrics":[{"resource":resource(), "scopeMetrics":[
        {"scope":{"name":"tinyflare"}, "metrics":metrics}
    ]}]})
}
