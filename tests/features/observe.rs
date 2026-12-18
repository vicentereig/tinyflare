use super::*;
use axum::{
    Json, Router,
    http::{HeaderMap, StatusCode, Uri},
};
use std::{
    net::TcpListener,
    sync::{Arc, Mutex},
    time::Instant,
};

const ROOT: &str = "/cdn-cgi/local/observe";
const DATA: &str = "/cdn-cgi/local/observe/data";
const ID: &str = "4bf92f3577b34da6a3ce929d0e0e4736";
const PARENT: &str = "00f067aa0ba902b7";
const WORKER: &str = r#"
export default {
  async fetch(req) {
    if (new URL(req.url).pathname === "/hold") await req.text();
    return new Response(req.headers.get("traceparent") ?? "off",
      {status:req.method === "POST" ? 503 : 200});
  },
  scheduled() {}
}"#;

fn data(t: &Twin) -> Value {
    let r = send(t.request(Method::GET, DATA), 200);
    assert_eq!(r.headers()["cache-control"], "no-store");
    r.json().unwrap()
}

fn wait_for(t: &Twin, ready: impl Fn(&Value) -> bool) -> Value {
    let start = Instant::now();
    loop {
        let v = data(t);
        if ready(&v) {
            return v;
        }
        assert!(
            start.elapsed() < TIMEOUT,
            "did not see expected telemetry in {v}"
        );
        thread::sleep(Duration::from_millis(40));
    }
}

fn service<'a>(v: &'a Value, name: &str) -> &'a Value {
    v["services"]
        .as_array()
        .unwrap()
        .iter()
        .find(|s| s["name"] == name)
        .unwrap()
}

#[test]
fn explicit_opt_in_only_and_restart_resets_history() {
    let sink = Collector::start(200);
    let mut t = Twin::start(&[], &[("worker.mjs", WORKER)]);
    t.command.env("OTEL_EXPORTER_OTLP_ENDPOINT", &sink.endpoint);
    t.restart();
    for path in [ROOT, DATA] {
        send(t.request(Method::GET, path), 404);
    }
    assert_eq!(
        send(t.request(Method::GET, "/"), 200).text().unwrap(),
        "off"
    );
    let state = t._dir.path().join("state/objects");
    fs::create_dir_all(&state).unwrap();
    fs::File::create(state.join("private-file"))
        .unwrap()
        .set_len(8 << 20)
        .unwrap();
    let outside = t._dir.path().join("outside");
    fs::File::create(&outside)
        .unwrap()
        .set_len(64 << 20)
        .unwrap();
    #[cfg(unix)]
    std::os::unix::fs::symlink(outside, state.join("link")).unwrap();
    t.command.arg("--observe");
    t.restart();
    let ui = send(t.request(Method::GET, ROOT), 200);
    assert!(
        ui.headers()["content-type"]
            .to_str()
            .unwrap()
            .starts_with("text/html")
    );
    assert!(ui.text().unwrap().contains(DATA));
    send(
        t.request(Method::GET, "/cdn-cgi/local/observe/unknown"),
        404,
    );
    send(t.request(Method::POST, DATA), 405);
    assert_eq!(data(&t)["requests"], 0);

    send(
        t.s3(Method::PUT, "tinyflare/private-key").body("saved"),
        200,
    );
    send(
        t.request(Method::POST, "/k2/events/produce")
            .bearer_auth("private-token")
            .json(&json!({})),
        401,
    );
    let v = wait_for(&t, |v| {
        v["samples"].as_array().unwrap().last().is_some_and(|s| {
            s["requests"] == 2
                && s["cpu_percent"].is_number()
                && s["disk_bytes"].as_u64().unwrap_or_default() > 0
        })
    });
    let samples = v["samples"].as_array().unwrap();
    assert!(samples[0]["cpu_percent"].is_null());
    let sample = samples.last().unwrap();
    assert!((8 << 20..64 << 20).contains(&sample["disk_bytes"].as_u64().unwrap()));
    // A separate read of the runner alone must be smaller than the combined RSS.
    let mut system = sysinfo::System::new();
    let pid = sysinfo::Pid::from_u32(t.server.as_ref().unwrap().child.id());
    system.refresh_processes_specifics(
        sysinfo::ProcessesToUpdate::Some(&[pid]),
        true,
        sysinfo::ProcessRefreshKind::nothing()
            .without_tasks()
            .with_memory(),
    );
    let runner = system.process(pid).unwrap().memory();
    assert!(sample["rss_bytes"].as_u64().unwrap() > runner);
    assert_eq!(samples.last().unwrap()["errors"], 1);
    assert!(v["started_ms"].as_u64().unwrap() <= v["now_ms"].as_u64().unwrap());
    assert_eq!(v["requests"], 2);
    assert_eq!(v["active"], 0);
    assert_eq!(v["recent"][0]["status"], 401);
    assert_eq!(v["recent"][1]["method"], "PUT");
    assert_eq!(service(&v, "r2")["bytes_in"], 5);
    assert_eq!(service(&v, "k2")["errors"], 1);
    assert!(!v.to_string().contains("private-"));
    // The full first metrics interval passes without any implicit exports.
    assert!(matches!(
        sink.posts.recv_timeout(Duration::from_millis(2100)),
        Err(mpsc::RecvTimeoutError::Timeout)
    ));
    t.restart();
    let reset = data(&t);
    assert_eq!(reset["requests"], 0);
    assert_eq!(reset["recent"], json!([]));
    assert_eq!(t.read("tinyflare/private-key"), b"saved");
    assert_eq!(service(&data(&t), "r2")["bytes_out"], 5);
}

#[test]
fn in_flight_stream_history_bound_and_dispatch() {
    use std::{io::Write, net::TcpStream};
    let t = Twin::start(
        &["--observe", "--cron", "* * * * *"],
        &[("worker.mjs", WORKER)],
    );
    let mut stream = TcpStream::connect(t.origin.strip_prefix("http://").unwrap()).unwrap();
    stream
        .write_all(b"POST /hold HTTP/1.1\r\nHost: localhost\r\nContent-Length: 2\r\n\r\na")
        .unwrap();
    wait_for(&t, |v| v["active"] == 1);
    stream.write_all(b"b").unwrap();
    let v = wait_for(&t, |v| v["active"] == 0 && v["requests"] == 1);
    assert_eq!(v["errors"], 1);
    for _ in 0..101 {
        send(t.request(Method::GET, "/__tinyflare/hidden"), 404);
    }
    send(
        t.request(Method::POST, "/cdn-cgi/local/cron/tick")
            .header("x-test-time", t.now),
        200,
    );
    let v = data(&t);
    assert_eq!(v["requests"], 104);
    assert_eq!(v["recent"].as_array().unwrap().len(), 100);
    assert_eq!(v["recent"][0]["method"], "POST");
    assert_eq!(v["recent"][1]["method"], "EVENT");
    assert_eq!(v["recent"][1]["service"], "cron");
    assert_eq!(v["recent"][1]["status"], 200);
    let workers = service(&v, "workers");
    assert_eq!(workers["errors"], 102);
    assert!(workers["p50_ms"].as_f64().unwrap() <= workers["p95_ms"].as_f64().unwrap());
}

#[test]
fn rejects_unsafe_collectors_before_startup() {
    let dir = tempfile::tempdir().unwrap();
    for bad in [
        "http://192.0.2.1:4318",
        "http://[::]:4318",
        "http://localhost.example.invalid",
        "https://127.0.0.1:4318",
        "http://user:private-secret@localhost",
        "http://127.0.0.1?private-secret",
        "http://127.0.0.1/#private-secret",
        "file:///tmp/collector",
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_tinyflare"))
            .arg("--state")
            .arg(dir.path())
            .args([
                "--port",
                "0",
                "--otlp-endpoint",
                bad,
                "--workerd",
                "missing-workerd-for-test",
            ])
            .output()
            .unwrap();
        assert!(!output.status.success());
        let err = String::from_utf8_lossy(&output.stderr);
        assert!(
            err.contains("loopback") && !err.contains("private-secret"),
            "{err}"
        );
    }
}

// Real HTTP collector. Only the next traces response is overridden.
struct Collector {
    endpoint: String,
    posts: mpsc::Receiver<(String, Value)>,
    reply: Arc<Mutex<(u16, Value)>>,
    _shutdown: tokio::sync::oneshot::Sender<()>,
}

impl Collector {
    fn start(status: u16) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let endpoint = format!(
            "http://localhost:{}/local/",
            listener.local_addr().unwrap().port()
        );
        let (tx, posts) = mpsc::channel();
        let (shutdown, rx) = tokio::sync::oneshot::channel::<()>();
        let reply = Arc::new(Mutex::new((status, json!({}))));
        let next = reply.clone();
        thread::spawn(move || {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap()
                .block_on(async {
                    let listener = tokio::net::TcpListener::from_std(listener).unwrap();
                    let router = Router::new().fallback(
                        move |method: Method, uri: Uri, h: HeaderMap, Json(body): Json<Value>| {
                            assert_eq!(method, Method::POST);
                            assert_eq!(h["content-type"], "application/json");
                            let success = (200, json!({}));
                            let (code, response) = if uri.path().ends_with("/traces") {
                                std::mem::replace(&mut *next.lock().unwrap(), success)
                            } else {
                                success
                            };
                            let _ = tx.send((uri.to_string(), body));
                            async move {
                                (
                                    StatusCode::from_u16(code).unwrap(),
                                    [("location", "/unexpected")],
                                    Json(response),
                                )
                            }
                        },
                    );
                    tokio::select! {
                        _=rx=>{},
                        result=axum::serve(listener,router)=>result.unwrap(),
                    }
                });
        });
        Self {
            endpoint,
            posts,
            reply,
            _shutdown: shutdown,
        }
    }

    fn next(&self) -> (String, Value) {
        let (path, body) = self
            .posts
            .recv_timeout(TIMEOUT)
            .expect("missing collector request");
        assert!(!body.to_string().contains("private-"), "{body}");
        assert!(
            matches!(path.as_str(), "/local/v1/traces" | "/local/v1/metrics"),
            "{path}"
        );
        (path, body)
    }

    fn traces(&self) -> Value {
        loop {
            let (path, body) = self.next();
            if path.ends_with("/traces") {
                return body["resourceSpans"][0]["scopeSpans"][0]["spans"].clone();
            }
        }
    }
}

#[test]
fn otlp_context_privacy_and_cumulative_metrics() {
    let sink = Collector::start(200);
    let t = Twin::start(
        &["--otlp-endpoint", &sink.endpoint],
        &[("worker.mjs", WORKER)],
    );
    let propagated = send(
        t.request(Method::POST, "/private-path?secret=private-query")
            .header("traceparent", format!("00-{ID}-{PARENT}-01"))
            .header("tracestate", "foo=private-state")
            .header("cookie", "private-cookie")
            .bearer_auth("private-auth")
            .body("private-body"),
        503,
    )
    .text()
    .unwrap();
    let unsampled = send(
        t.request(Method::GET, "/")
            .header("traceparent", format!("00-{ID}-{PARENT}-00")),
        200,
    )
    .text()
    .unwrap();
    assert!(unsampled.starts_with(&format!("00-{ID}-")) && unsampled.ends_with("-00"));
    let v = data(&t);
    assert_eq!(v["recent"][1]["trace_id"], ID);
    assert!(!v.to_string().contains("private-"));
    let batch = sink.traces();
    assert_eq!(batch.as_array().unwrap().len(), 1);
    let span = &batch[0];
    assert_eq!(span["kind"], 2);
    assert_eq!(span["name"], "POST");
    assert_eq!(span["traceId"], ID);
    assert_eq!(span["parentSpanId"], PARENT);
    assert_eq!(span["status"]["code"], 2);
    let child = span["spanId"].as_str().unwrap();
    assert_ne!(child, PARENT);
    assert_eq!(propagated, format!("00-{ID}-{child}-01"));
    assert!(
        span["endTimeUnixNano"]
            .as_str()
            .unwrap()
            .parse::<u64>()
            .unwrap()
            > span["startTimeUnixNano"]
                .as_str()
                .unwrap()
                .parse::<u64>()
                .unwrap()
    );
    let restarted = send(
        t.request(Method::GET, "/")
            .header("traceparent", format!("00-{ID}-0000000000000000-01")),
        200,
    )
    .text()
    .unwrap();
    assert!(!restarted.contains(ID));
    let next = sink.traces();
    assert_eq!(next.as_array().unwrap().len(), 1);
    assert!(next[0].get("parentSpanId").is_none());
    assert_eq!(next[0]["traceId"], &restarted[3..35]);
    let (path, body) = sink.next();
    assert_eq!(path, "/local/v1/metrics");
    let resource = &body["resourceMetrics"][0];
    assert_eq!(
        resource["resource"]["attributes"][0]["value"]["stringValue"],
        "tinyflare"
    );
    let metrics = resource["scopeMetrics"][0]["metrics"].as_array().unwrap();
    let metric = |name: &str| metrics.iter().find(|m| m["name"] == name).unwrap();
    assert_eq!(
        metric("tinyflare.requests")["sum"]["aggregationTemporality"],
        2
    );
    assert_eq!(
        metric("tinyflare.requests")["sum"]["dataPoints"][0]["asInt"],
        "3"
    );
    assert_eq!(
        metric("tinyflare.errors")["sum"]["dataPoints"][0]["asInt"],
        "1"
    );
    assert_eq!(
        metric("tinyflare.bytes_in")["sum"]["dataPoints"][0]["asInt"],
        "12"
    );
    let hist = &metric("http.server.request.duration")["histogram"]["dataPoints"];
    assert_eq!(hist[0]["count"], "2");
    assert_eq!(hist[1]["count"], "1");
    assert_eq!(hist[0]["bucketCounts"].as_array().unwrap().len(), 15);
    assert!(
        metric("tinyflare.rss")["gauge"]["dataPoints"][0]["asDouble"]
            .as_f64()
            .unwrap()
            > 0.
    );
}

#[test]
fn collector_retries_then_recovers_and_never_follows_redirects() {
    let sink = Collector::start(503);
    let t = Twin::start(
        &["--otlp-endpoint", &sink.endpoint],
        &[("worker.mjs", WORKER)],
    );
    send(t.request(Method::GET, "/"), 200);
    let failed = sink.traces();
    assert_eq!(data(&t)["requests"], 1);
    assert_eq!(sink.traces(), failed);
    *sink.reply.lock().unwrap() = (307, json!({}));
    send(t.request(Method::GET, "/"), 200);
    let redirected = sink.traces();
    *sink.reply.lock().unwrap() = (
        200,
        json!({"partialSuccess":{"rejectedSpans":"1","errorMessage":"private-reason"}}),
    );
    let custom = Method::from_bytes(b"private-method").unwrap();
    send(t.request(custom, "/__tinyflare/private-key"), 404);
    let partial = sink.traces();
    assert_ne!(redirected, partial);
    assert_eq!(partial[0]["name"], "_OTHER");
    assert_eq!(partial[0]["status"]["code"], 0);
    send(t.request(Method::GET, "/"), 200);
    let recovered = sink.traces();
    assert_ne!(partial, recovered);
    assert_eq!(recovered[0]["traceId"], data(&t)["recent"][0]["trace_id"]);
    let (path, body) = sink.next();
    assert_eq!(path, "/local/v1/metrics");
    let dropped = body["resourceMetrics"][0]["scopeMetrics"][0]["metrics"]
        .as_array()
        .unwrap()
        .iter()
        .find(|m| m["name"] == "tinyflare.spans.dropped")
        .unwrap();
    assert_eq!(dropped["sum"]["dataPoints"][0]["asInt"], "2");
}
