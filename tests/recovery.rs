//! Exercise the real binary, standalone workerd, and offline CLI in isolation.
use reqwest::{
    Method,
    blocking::{Client, RequestBuilder, Response},
};
use serde_json::{Value, json};
use std::{
    fs,
    io::{BufRead, BufReader},
    os::unix::process::CommandExt,
    path::Path,
    process::{Child, Command, Stdio},
    sync::mpsc,
    thread,
    time::Duration,
};
use tempfile::tempdir;

const CLOCK: &str = "/cdn-cgi/local/clock";
const TIME: i64 = 1_577_836_800_000;
const DISPATCH: &str = "/cdn-cgi/local/queues/dispatch";
const QUEUES: &str = "/client/v4/accounts/local/queues";
const SCRIPT: &str = "/client/v4/accounts/local/workers/scripts/project";
const RUN: &str = "/cdn-cgi/local/workers/project/";
const TOKEN: &str = "tinyflare-local";
const WAIT: Duration = Duration::from_secs(15);

fn command(root: &Path) -> Command {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_tinyflare"));
    cmd.current_dir(root).env("TMPDIR", root);
    for key in [
        "PRODUCE_TOKEN",
        "CONSUME_TOKEN",
        "CONFIG_READ_TOKEN",
        "CONFIG_WRITE_TOKEN",
        "RETENTION_SECONDS",
    ] {
        cmd.env_remove(format!("TINYFLARE_K2_{key}"));
    }
    cmd
}

fn cli(root: &Path, args: &[&str], success: bool) -> String {
    let output = command(root).args(args).output().unwrap();
    let err = String::from_utf8_lossy(&output.stderr);
    assert_eq!(output.status.success(), success, "{args:?}: {err}");
    err.into()
}

struct Server {
    child: Child,
    client: Client,
    origin: String,
}

impl Drop for Server {
    fn drop(&mut self) {
        let pid = self.child.id().to_string();
        let _ = Command::new("kill").args(["-TERM", &pid]).status();
        for _ in 0..200 {
            if self.child.try_wait().unwrap().is_some() {
                return;
            }
            thread::sleep(Duration::from_millis(10));
        }
        let _ = Command::new("sh")
            .args(["-c", r#"kill -KILL "-$1""#, "stop", &pid])
            .status();
        let _ = self.child.wait();
    }
}

impl Server {
    fn start(root: &Path, state: &str, test: bool) -> Self {
        Self::with_args(root, state, test, &[])
    }

    fn with_args(root: &Path, state: &str, test: bool, args: &[&str]) -> Self {
        let mut cmd = command(root);
        cmd.args(["--state", state, "--port", "0"]).args(args);
        if test {
            cmd.arg("--test-clock");
        }
        let mut server = Server {
            child: cmd.process_group(0).stdout(Stdio::piped()).spawn().unwrap(),
            client: Client::builder().no_proxy().timeout(WAIT).build().unwrap(),
            origin: String::new(),
        };
        let out = server.child.stdout.take().unwrap();
        let (tx, rx) = mpsc::channel();
        thread::spawn(move || {
            for line in BufReader::new(out).lines().map_while(Result::ok) {
                if let Some(origin) = line.strip_prefix("Worker ") {
                    let _ = tx.send(origin.to_owned());
                }
            }
        });
        server.origin = rx.recv_timeout(WAIT).expect("Tinyflare readiness");
        server
    }

    fn request(&self, method: Method, path: &str) -> RequestBuilder {
        self.client
            .request(method, format!("{}{path}", self.origin))
            .bearer_auth(TOKEN)
    }

    fn post(&self, path: &str, body: Value) -> RequestBuilder {
        self.request(Method::POST, path).json(&body)
    }

    fn set(&self, time: i64) {
        let result = ok(self
            .request(Method::PUT, CLOCK)
            .json(&json!({"time_ms":time})));
        assert_eq!(result, json!({"time_ms":time,"frozen":true}));
    }
}

fn send(req: RequestBuilder, status: u16) -> Response {
    let res = req.send().unwrap();
    if res.status() != status {
        panic!(
            "Expected {status}, got {}: {}",
            res.status(),
            res.text().unwrap()
        );
    }
    res
}

fn ok(req: RequestBuilder) -> Value {
    send(req, 200).json().unwrap()
}

fn lost(req: RequestBuilder) {
    let err = req
        .header("x-test-fault", "lost-reply")
        .send()
        .and_then(Response::bytes)
        .unwrap_err();
    assert!(!err.is_connect() && !err.is_timeout(), "{err}");
}

fn version(req: RequestBuilder, label: &str) -> Value {
    let metadata = json!({"main_module":"app.js","compatibility_date":"2025-11-11","bindings":[
        {"name":"INFO","type":"version_metadata"},
        {"name":"STORE","type":"r2_bucket","bucket_name":"tinyflare"},
        {"name":"TASKS","type":"queue","queue_name":"tasks"}
    ]});
    let source = r#"export default {
        async fetch(req, env) {
            if (req.method === "POST") {
                await env.STORE.put("before", "LABEL");
                await env.TASKS.send("pending", {contentType:"text", delaySeconds:10});
            }
            const before = await env.STORE.get("before");
            const receipt = await env.STORE.get("receipt");
            return Response.json(["LABEL",env.INFO.id, before && await before.text(),receipt && await receipt.json()]);
        },
        async queue(batch, env) {
            for (const msg of batch.messages) {
                await env.STORE.put("receipt",JSON.stringify(["LABEL",env.INFO.id,msg.body,msg.attempts]));
                msg.ack();
            }
        }
    }"#.replace("LABEL", label);
    let form = format!(
        "--upload\r\nContent-Disposition: form-data; name=\"metadata\"\r\nContent-Type: application/json\r\n\r\n{metadata}\r\n--upload\r\nContent-Disposition: form-data; name=\"app.js\"; filename=\"app.js\"\r\nContent-Type: application/javascript+module\r\n\r\n{source}\r\n--upload--\r\n"
    );
    ok(req
        .header("Content-Type", "multipart/form-data; boundary=upload")
        .body(form))["result"]
        .take()
}

#[test]
fn restored_deployment_processes_pending_delivery_and_recovers_subscription_position() {
    let dir = tempdir().unwrap();
    let root = dir.path();
    let s = Server::start(root, "origin", true);
    s.set(TIME);
    let queue = ok(s.post(QUEUES, json!({"queue_name":"tasks"})))["result"]["queue_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let first = version(s.request(Method::PUT, SCRIPT), "first")["version_id"].take();
    let versions = format!("{SCRIPT}/versions");
    let second = version(s.request(Method::POST, &versions), "second")["id"].take();
    assert!(first.is_string() && second.is_string() && first != second);
    let saved_versions = ok(s.request(Method::GET, &versions));
    ok(s.post(&format!("{QUEUES}/{queue}/consumers"),json!({"type":"worker","script_name":"project","settings":{"batch_size":1,"max_wait_time_ms":0}})));
    assert_eq!(
        ok(s.post(RUN, json!({}))),
        json!(["first", first, "first", null])
    );

    lost(s.post(
        "/k2/events/produce",
        json!({"records":[{"content":"QQ=="},{"content":"Qg=="}]}),
    ));
    let sub = ok(s.post(
        "/k2/events/subscriptions",
        json!({"name":"reader","start_at":{"type":"earliest"}}),
    ))["result"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let subscription = format!("/k2/events/subscriptions/{sub}");
    let consume = |s: &Server| {
        ok(s.post(
            &format!("{subscription}/consume"),
            json!({"worker_id":"w","max_records":1}),
        ))["result"]
            .take()
    };
    let ack = |s: &Server, batch: &Value| {
        s.post(
            &format!(
                "{subscription}/batches/{}/ack",
                batch["batch_id"].as_str().unwrap()
            ),
            json!({"worker_id":"w"}),
        )
    };
    let one = consume(&s);
    assert_eq!(
        one["records"],
        json!([{"content":"QQ==","timestamp_ms":TIME}])
    );
    lost(ack(&s, &one));
    let two = consume(&s);
    assert_eq!(two["records"][0]["content"], "Qg==");
    assert_eq!(two["leased_until_ms"], TIME + 300_000);
    drop(s);
    cli(root, &["--state", "origin", "snapshot", "backup"], true);

    // Advance the original independently, then recover the earlier cut.
    let deploy = |s: &Server| {
        s.post(
            &format!("{SCRIPT}/deployments"),
            json!({"strategy":"percentage","versions":[{"version_id":second,"percentage":100}]}),
        )
    };
    let s = Server::start(root, "origin", true);
    ok(deploy(&s));
    ok(ack(&s, &two));
    s.set(TIME + 10_000);
    send(
        s.post(DISPATCH, json!({}))
            .header("x-test-fault", "lost-ack"),
        503,
    );
    assert_eq!(
        ok(s.request(Method::GET, RUN))[3],
        json!(["second", second, "pending", 1])
    );
    drop(s);
    // The handler committed its side effect, but no ack reached Queues.
    cli(
        root,
        &["--state", "origin", "snapshot", "outstanding"],
        true,
    );
    cli(root, &["restore", "outstanding", "retry"], true);
    let s = Server::start(root, "retry", true);
    s.set(TIME + 10_000 + 899_999);
    assert_eq!(ok(s.post(DISPATCH, json!({})))["dispatched"], 0);
    s.set(TIME + 10_000 + 900_000);
    assert_eq!(ok(s.post(DISPATCH, json!({})))["dispatched"], 1);
    assert_eq!(
        ok(s.request(Method::GET, RUN))[3],
        json!(["second", second, "pending", 2])
    );
    drop(s);

    cli(root, &["restore", "backup", "branch"], true);
    let s = Server::start(root, "branch", true);
    assert_eq!(ok(s.request(Method::GET, CLOCK))["time_ms"], TIME);
    assert_eq!(ok(s.request(Method::GET, &versions)), saved_versions);
    assert_eq!(
        ok(s.request(Method::GET, RUN)),
        json!(["first", first, "first", null])
    );
    assert_eq!(consume(&s), two);
    ok(ack(&s, &two));
    assert_eq!(consume(&s)["records"], json!([]));
    s.set(TIME + 9_999);
    assert_eq!(ok(s.post(DISPATCH, json!({})))["dispatched"], 0);
    s.set(TIME + 10_000);
    send(
        s.post(DISPATCH, json!({}))
            .header("x-test-fault", "before-commit"),
        503,
    );
    lost(s.post(DISPATCH, json!({})));
    drop(s);

    let s = Server::start(root, "branch", true);
    assert_eq!(ok(s.post(DISPATCH, json!({})))["dispatched"], 0);
    assert_eq!(
        ok(s.request(Method::GET, RUN))[3],
        json!(["first", first, "pending", 1])
    );
    assert_eq!(consume(&s)["records"], json!([]));
    ok(deploy(&s));
    assert_eq!(ok(s.request(Method::GET, RUN))[1], second);
}

#[test]
fn snapshot_requires_stopped_writer_and_fresh_verified_destinations() {
    let dir = tempdir().unwrap();
    let root = dir.path();
    let s = Server::start(root, "state", true);
    let snapshot = ["--state", "state", "snapshot", "backup"];
    assert!(cli(root, &snapshot, false).contains("in use"));
    assert!(!root.join("backup").exists());
    drop(s);
    cli(
        root,
        &["--state", "state", "snapshot", "state/nested"],
        false,
    );
    assert!(!root.join("state/nested").exists());
    fs::create_dir(root.join("state/extra")).unwrap();
    fs::write(root.join("state/extra/data"), b"original").unwrap();
    cli(root, &snapshot, true);
    cli(root, &snapshot, false);
    cli(root, &["restore", "backup", "state"], false);
    cli(root, &["restore", "backup", "recovered"], true);
    assert_eq!(
        fs::read(root.join("recovered/extra/data")).unwrap(),
        b"original"
    );
    fs::write(root.join("backup/extra/data"), b"changed").unwrap();
    assert!(cli(root, &["restore", "backup", "corrupt"], false).contains("checksum"));
    assert!(!root.join("corrupt").exists());
    assert_eq!(
        fs::read(root.join("state/extra/data")).unwrap(),
        b"original"
    );
}

#[test]
fn controls_are_opt_in_and_faults_are_scoped_to_one_call() {
    let dir = tempdir().unwrap();
    let root = dir.path();
    let s = Server::start(root, "state", true);
    send(
        s.client
            .put(format!("{}{CLOCK}", s.origin))
            .json(&json!({"time_ms":TIME})),
        401,
    );
    s.set(TIME);
    send(
        s.request(Method::PUT, CLOCK)
            .json(&json!({"time_ms":i64::MAX})),
        400,
    );
    let streams = "/client/v4/accounts/local/k2/streams";
    let created = ok(s.post(streams, json!({"name":"samples"})))["result"].take();
    assert_eq!(created["created_at"], "2020-01-01T00:00:00.000Z");
    let queue = ok(s.post(QUEUES, json!({"queue_name":"pulls"})))["result"]["queue_id"]
        .as_str()
        .unwrap()
        .to_owned();
    let path = format!("{QUEUES}/{queue}");
    ok(s.post(&format!("{path}/consumers"), json!({"type":"http_pull"})));
    let push = |label: &str| {
        s.post(
            &format!("{path}/messages"),
            json!({"content_type":"text","body":label}),
        )
    };
    for (value, status) in [
        ("typo", 400),
        ("lost-ack", 400),
        ("before-commit", 503),
        ("timeout-before", 504),
        ("after-commit", 503),
        ("timeout-after", 504),
    ] {
        send(push(value).header("x-test-fault", value), status);
    }
    send(push("bad time").header("x-test-time", "tomorrow"), 400);
    send(
        s.post(&format!("{path}/messages"), json!({}))
            .header("x-test-fault", "lost-reply"),
        400,
    );
    ok(push("override").header("x-test-time", TIME + 1));
    let pull = || s.post(&format!("{path}/messages/pull"), json!({}));
    let messages = ok(pull())["result"]["messages"].take();
    assert_eq!(messages.as_array().unwrap().len(), 2);
    assert_eq!(messages[0]["body"], "after-commit");
    assert_eq!(messages[1]["body"], "timeout-after");
    assert_eq!(messages[0]["timestamp_ms"], TIME);
    assert_eq!(ok(s.request(Method::GET, CLOCK))["time_ms"], TIME);
    s.set(TIME + 1);
    let last = ok(pull())["result"]["messages"].take();
    assert_eq!(last[0]["body"], "override");
    assert_eq!(last[0]["timestamp_ms"], TIME + 1);
    drop(s);

    let s = Server::start(root, "state", false);
    send(s.request(Method::GET, CLOCK), 404);
    send(
        s.request(Method::PUT, CLOCK).json(&json!({"time_ms":0})),
        404,
    );
    let pushed = ok(s
        .post(QUEUES, json!({"queue_name":"normal"}))
        .header("x-test-time", "tomorrow")
        .header("x-test-fault", "before-commit"));
    assert_eq!(pushed["success"], true);
    assert!(
        !pushed["result"]["created_on"]
            .as_str()
            .unwrap()
            .starts_with("2020-")
    );
    drop(s);
    let s = Server::start(root, "state", true);
    assert_eq!(ok(s.request(Method::GET, CLOCK))["time_ms"], TIME + 1);
    assert_eq!(ok(s.request(Method::DELETE, CLOCK))["frozen"], false);
    drop(s);
    let s = Server::start(root, "state", true);
    assert_eq!(ok(s.request(Method::GET, CLOCK))["frozen"], false);
}

#[test]
fn cron_pipeline_binding_and_restored_roll_share_a_clock() {
    let dir = tempdir().unwrap();
    let root = dir.path();
    fs::write(
        root.join("clock.mjs"),
        r#"export default {
        async scheduled(event, env) { await env.EVENTS.send([{stamp:event.scheduledTime}]); },
        async fetch(req, env) {
            const files = await env.ARCHIVE.list();
            return Response.json(await Promise.all(files.objects.map(async obj => {
                return (await env.ARCHIVE.get(obj.key)).json();
            })));
        }
    }"#,
    )
    .unwrap();
    let start = |state| {
        Server::with_args(
            root,
            state,
            true,
            &[
                "--worker",
                "clock.mjs",
                "--pipeline",
                "EVENTS=events",
                "--cron",
                "0 0 1 JAN *",
            ],
        )
    };
    let s = start("state");
    s.set(TIME);
    let create = |kind, value| {
        ok(s.post(
            &format!("/client/v4/accounts/local/pipelines/v1/{kind}"),
            value,
        ))
    };
    create(
        "streams",
        json!({"name":"events","schema":{"fields":[{"name":"stamp","type":"int64","required":true}]},"worker_binding":{"enabled":true}}),
    );
    create(
        "sinks",
        json!({"name":"archive","type":"r2","config":{
        "bucket":"tinyflare","account_id":"local",
        "credentials":{"access_key_id":"offline","secret_access_key":"test-only"},
        "rolling_policy":{"interval_seconds":10}},"format":{"type":"json","compression":"uncompressed"}}),
    );
    create(
        "pipelines",
        json!({"name":"clock","sql":"INSERT INTO archive SELECT stamp FROM events"}),
    );
    assert_eq!(
        ok(s.post("/cdn-cgi/local/cron/tick", json!({})))["fired"],
        1
    );
    drop(s);
    cli(root, &["--state", "state", "snapshot", "backup"], true);
    cli(root, &["restore", "backup", "branch"], true);
    let s = start("branch");
    let flush = "/cdn-cgi/local/pipelines/flush";
    s.set(TIME + 9_999);
    ok(s.post(flush, json!({})));
    assert_eq!(ok(s.request(Method::GET, "/")), json!([]));
    s.set(TIME + 10_000);
    lost(s.post(flush, json!({})));
    drop(s);
    let s = start("branch");
    ok(s.post(flush, json!({})));
    assert_eq!(ok(s.request(Method::GET, "/")), json!([{"stamp":TIME}]));
}

#[test]
fn restored_r2_notification_reaches_the_queue_through_the_public_router() {
    use base64::{Engine, engine::general_purpose::STANDARD};
    let dir = tempdir().unwrap();
    let root = dir.path();
    fs::write(
        root.join("upload.mjs"),
        r#"export default {
        async fetch(req,env) {
            if (req.method === "DELETE") await env.ARCHIVE.delete("pending");
            else await env.ARCHIVE.put("pending", "saved");
            return new Response("ok");
        }
    }"#,
    )
    .unwrap();
    let s = Server::with_args(
        root,
        "origin",
        true,
        &["--worker", "upload.mjs", "--queue", "EVENTS=events"],
    );
    s.set(TIME);
    let queue = ok(s.request(Method::GET, QUEUES))["result"][0].take();
    let key = queue["queue_id"].as_str().unwrap();
    assert_eq!(
        queue["producers"],
        json!([{"type":"worker","script":"app"}])
    );
    ok(s.post(
        &format!("{QUEUES}/{key}/consumers"),
        json!({"type":"http_pull"}),
    ));
    let rules = format!(
        "/client/v4/accounts/local/event_notifications/r2/tinyflare/configuration/queues/{key}"
    );
    ok(s.request(Method::PUT, &rules)
        .json(&json!({"rules":[{"actions":["PutObject","DeleteObject"]}]})));
    send(s.post("/", json!({})), 200);
    s.set(TIME + 123);
    send(s.request(Method::DELETE, "/"), 200);
    // Stop before any Queue call can import the pending R2 outbox entry.
    drop(s);
    cli(root, &["--state", "origin", "snapshot", "backup"], true);
    cli(root, &["restore", "backup", "branch"], true);
    let s = Server::start(root, "branch", true);
    let pull = || {
        ok(s.post(&format!("{QUEUES}/{key}/messages/pull"), json!({})))["result"]["messages"].take()
    };
    let batch = pull();
    assert_eq!(batch.as_array().unwrap().len(), 2);
    for (i, action, ms) in [(0, "PutObject", TIME), (1, "DeleteObject", TIME + 123)] {
        assert_eq!(batch[i]["timestamp_ms"], TIME + 123);
        let data = STANDARD.decode(batch[i]["body"].as_str().unwrap()).unwrap();
        let event: Value = serde_json::from_slice(&data).unwrap();
        assert_eq!(event["object"]["key"], "pending");
        assert_eq!(event["action"], action);
        assert_eq!(
            chrono::DateTime::parse_from_rfc3339(event["eventTime"].as_str().unwrap())
                .unwrap()
                .timestamp_millis(),
            ms
        );
    }
    assert_eq!(pull(), json!([]));
    let info = ok(s.request(Method::GET, &format!("{QUEUES}/{key}")));
    assert_eq!(
        info["result"]["producers"],
        json!([{"type":"r2_bucket","bucket_name":"tinyflare"}])
    );
}
