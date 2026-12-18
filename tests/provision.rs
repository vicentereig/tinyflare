use reqwest::blocking::Client;
use serde_json::{Value, json};
use std::{
    fs,
    io::{BufRead, BufReader},
    path::Path,
    process::{Child, Command, Stdio},
    sync::mpsc,
    thread,
    time::Duration,
};

const CFG: &str = r#"{
    // Wrangler configuration. Paths resolve from this file.
    "$schema":"node_modules/wrangler/config-schema.json",
    "name":"collector","main":"./src/index.mjs","compatibility_date":"2025-11-11",
    "vars":{"LABEL":"https://host/\"/*data*/","OPTIONS":{"amount":7,}},
    "version_metadata":{"binding":"VERSION"},
    "r2_buckets":[{"binding":"ARCHIVE","bucket_name":"edition-store"},],
    "queues":{
        "producers":[{"binding":"EVENTS","queue":"events"}],
        "consumers":[{"queue":"events","max_batch_size":1,"max_batch_timeout":2,
            "max_retries":2,"retry_delay":1,"dead_letter_queue":"failed"}],
    },
    "pipelines":[{"binding":"PRICES","stream":"prices"}],
    "triggers":{"crons":["* * * * *"]}, /* comment after a trailing comma */
}"#;

const RESOURCES: &str = r#"{
    "streams":[{"name":"prices"}],
    "sinks":[{"name":"archive_sink","bucket":"edition-store","path":"raw","interval_seconds":10}],
    "pipelines":[{"name":"archive","sql":"INSERT INTO archive_sink SELECT * FROM prices"}]
}"#;

const JS: &str = r#"
    import { record } from './lib/record.js';
    export default {
        async fetch(req,env) {
            if (req.method === "POST") {
                const data = record(env);
                await env.ARCHIVE.put('seed',JSON.stringify(data));
                await env.EVENTS.send(data,{contentType:"json"});
                await env.PRICES.send([data]);
                return Response.json(data);
            }
            const read = async key => (await env.ARCHIVE.get(key))?.json();
            const files = await env.ARCHIVE.list({prefix:'raw/'});
            return Response.json({seed:await read('seed'),delivered:await read('delivery'),
                files:await Promise.all(files.objects.map(o=>read(o.key))),
                cron:await read('cron'),version:env.VERSION.id});
        },
        async scheduled(controller,env) {
            await env.ARCHIVE.put('cron',JSON.stringify(controller.cron));
        },
        async queue(batch,env) {
            await env.ARCHIVE.put('delivery',JSON.stringify(batch.messages[0].body));
        }
    };
"#;

fn run(root: &Path, args: &[&str], ok: bool) -> String {
    let mut cmd = Command::new(env!("CARGO_BIN_EXE_tinyflare-provision"));
    cmd.arg("--config").arg(root.join("wrangler.jsonc"));
    if root.join("resources.jsonc").exists() {
        cmd.arg("--resources").arg(root.join("resources.jsonc"));
    }
    let out = cmd.args(args).output().unwrap();
    let err = String::from_utf8_lossy(&out.stderr);
    assert_eq!(out.status.success(), ok, "{cmd:?} {err}");
    if ok {
        String::from_utf8(out.stdout).unwrap().trim().to_owned()
    } else {
        err.into_owned()
    }
}

struct Server {
    child: Child,
    origin: String,
    client: Client,
}

impl Drop for Server {
    fn drop(&mut self) {
        if self.child.try_wait().unwrap().is_none() {
            let pid = self.child.id().to_string();
            let _ = Command::new("kill").args(["-TERM", &pid]).status();
            for _ in 0..100 {
                if self.child.try_wait().unwrap().is_some() {
                    return;
                }
                thread::sleep(Duration::from_millis(10));
            }
            let _ = self.child.kill();
            let _ = self.child.wait();
        }
    }
}

impl Server {
    fn start(dir: &Path) -> Self {
        let flags = run(dir, &["flags"], true);
        let mut server = Self {
            child: Command::new(env!("CARGO_BIN_EXE_tinyflare"))
                .env("TMPDIR", dir)
                .arg("--state")
                .arg(dir.join("state"))
                .args(["--port", "0", "--test-clock"])
                .args(flags.split_whitespace())
                .stdout(Stdio::piped())
                .spawn()
                .unwrap(),
            origin: String::new(),
            client: Client::builder()
                .no_proxy()
                .timeout(Duration::from_secs(10))
                .build()
                .unwrap(),
        };
        let stdout = server.child.stdout.take().unwrap();
        let (tx, rx) = mpsc::channel();
        thread::spawn(move || {
            for line in BufReader::new(stdout).lines().map_while(Result::ok) {
                if let Some(origin) = line.strip_prefix("Worker ") {
                    let _ = tx.send(origin.to_owned());
                }
            }
        });
        server.origin = rx.recv_timeout(Duration::from_secs(15)).unwrap();
        server
    }
    fn apply(&self, dir: &Path, ok: bool) -> String {
        run(dir, &["apply", "--origin", &self.origin], ok)
    }
    fn get(&self, path: &str) -> Value {
        let data: Value = self
            .client
            .get(format!("{}/client/v4/accounts/local/{path}", self.origin))
            .bearer_auth("tinyflare-local")
            .send()
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .unwrap();
        assert_eq!(data["success"], true);
        data["result"].clone()
    }
    fn tick(&self, path: &str) {
        self.client
            .post(format!("{}/cdn-cgi/local/{path}", self.origin))
            .header(
                "x-test-time",
                chrono::Utc::now().timestamp_millis() + 60_000,
            )
            .send()
            .unwrap()
            .error_for_status()
            .unwrap();
    }
}

fn project(dir: &Path) {
    fs::create_dir_all(dir.join("src/lib")).unwrap();
    fs::write(dir.join("wrangler.jsonc"), CFG).unwrap();
    fs::write(dir.join("resources.jsonc"), RESOURCES).unwrap();
    fs::write(dir.join("src/index.mjs"), JS).unwrap();
    fs::write(dir.join("src/lib/record.js"),"export const record = e => ({label:e.LABEL, amount:e.OPTIONS.amount, version:e.VERSION.id});").unwrap();
}

#[test]
fn reapply_preserves_objects_pending_messages_and_pipeline_across_restart() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    project(dir);
    assert_eq!(
        run(dir, &["flags"], true),
        "--r2 TINYFLARE_R2_0=edition-store"
    );
    let server = Server::start(dir);
    let url = server.apply(dir, true);
    let seed: Value = server
        .client
        .post(&url)
        .send()
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .unwrap();
    assert_eq!(seed["label"], "https://host/\"/*data*/");
    assert_eq!(seed["amount"], 7);
    assert!(seed["version"].is_string());
    let metadata = server.get("workers/scripts/collector/settings");
    // Match the pinned workers_binding_item variants, independently of the
    // service accepting local aliases for stream and pipeline.
    let bindings = metadata["bindings"].as_array().unwrap();
    for binding in [
        json!({"type":"r2_bucket","name":"ARCHIVE","bucket_name":"edition-store"}),
        json!({"type":"queue","name":"EVENTS","queue_name":"events"}),
        json!({"type":"pipelines","name":"PRICES","pipeline":"prices"}),
        json!({"type":"json","name":"OPTIONS","json":{"amount":7}}),
    ] {
        assert!(bindings.contains(&binding), "{metadata}");
    }
    let queue = server.get("queues?name=events")[0].clone();
    assert_eq!(queue["consumers"][0]["settings"]["max_wait_time_ms"], 2000);
    assert_eq!(queue["consumers"][0]["dead_letter_queue"], "failed");
    assert_eq!(queue["producers"][0]["script"], "collector");
    let pipeline = server.get("pipelines/v1/pipelines");
    drop(server);
    let server = Server::start(dir);
    let url = server.apply(dir, true);
    assert_eq!(queue, server.get("queues?name=events")[0]);
    assert_eq!(pipeline, server.get("pipelines/v1/pipelines"));
    assert_eq!(
        server.get("workers/scripts/collector/deployments")["deployments"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    server.tick("queues/dispatch");
    server.tick("pipelines/flush");
    server.tick("cron/tick");
    let read = || {
        server
            .client
            .get(&url)
            .send()
            .unwrap()
            .error_for_status()
            .unwrap()
            .json::<Value>()
            .unwrap()
    };
    let data = read();
    assert_eq!(data["seed"], seed);
    assert_eq!(data["delivered"], seed);
    assert_eq!(data["version"], seed["version"]);
    assert_eq!(data["cron"], "* * * * *");
    assert_eq!(data["files"].as_array().unwrap().len(), 1);
    assert!(
        data["files"][0]
            .to_string()
            .contains(seed["version"].as_str().unwrap())
    );
    fs::write(
        dir.join("resources.jsonc"),
        RESOURCES.replace("SELECT *", "SELECT value"),
    )
    .unwrap();
    assert!(server.apply(dir, false).contains("Refusing to replace"));
    assert_eq!(data, read());
    fs::write(dir.join("resources.jsonc"), RESOURCES).unwrap();
    fs::write(
        dir.join("src/lib/record.js"),
        "export const record = () => ({amount:9});",
    )
    .unwrap();
    server.apply(dir, true);
    let changed = read();
    assert_ne!(changed["version"], seed["version"]);
    assert_eq!(changed["seed"], seed);

    // Updating a consumer must retain its identity. A different script may
    // share the producer queue but may not take over this consumer.
    fs::write(
        dir.join("wrangler.jsonc"),
        CFG.replace(r#""retry_delay":1"#, r#""retry_delay":8"#),
    )
    .unwrap();
    server.apply(dir, true);
    let updated = server.get("queues?name=events")[0]["consumers"][0].clone();
    assert_eq!(updated["consumer_id"], queue["consumers"][0]["consumer_id"]);
    assert_eq!(updated["settings"]["retry_delay"], 8);
    fs::write(
        dir.join("wrangler.jsonc"),
        CFG.replace("collector", "other"),
    )
    .unwrap();
    assert!(server.apply(dir, false).contains("different consumer"));
    assert_eq!(server.get("queues?name=events")[0]["consumers"][0], updated);
    assert_eq!(read(), changed);
}

#[test]
fn assets_only_direct_upload_and_changed_file() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    fs::write(
        dir.join("wrangler.jsonc"),
        include_str!("fixtures/hello/wrangler.jsonc"),
    )
    .unwrap();
    fs::create_dir(dir.join("public")).unwrap();
    let path = dir.join("public/index.html");
    let first = include_str!("fixtures/hello/public/index.html");
    fs::write(&path, first).unwrap();
    fs::write(dir.join("public/app.js"), "const a=1;").unwrap();
    let server = Server::start(dir);
    for text in [first, first, "second"] {
        fs::write(&path, text).unwrap();
        let url = server.apply(dir, true);
        assert_eq!(
            server
                .client
                .get(url)
                .send()
                .unwrap()
                .error_for_status()
                .unwrap()
                .text()
                .unwrap(),
            text
        );
    }
    assert_eq!(
        server.get("workers/scripts/hello/deployments")["deployments"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
}

#[test]
fn asset_rules_and_worker_code_reapply_after_restart() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    fs::write(dir.join("wrangler.jsonc"),r#"{"name":"site","main":"app.js","compatibility_date":"2026-12-01","assets":{"directory":"public"}}"#).unwrap();
    fs::write(
        dir.join("app.js"),
        "export default { fetch() { return new Response('dynamic'); } }",
    )
    .unwrap();
    let public = dir.join("public");
    fs::create_dir(&public).unwrap();
    fs::write(public.join("index.html"), "edition").unwrap();
    fs::write(public.join("_redirects"), "/today / 200").unwrap();
    let headers = public.join("_headers");
    fs::write(&headers, "/*\n  X-Edition: one").unwrap();
    let server = Server::start(dir);
    server.apply(dir, true);
    drop(server);
    let server = Server::start(dir);
    let url = server.apply(dir, true);
    let read = |path| {
        server
            .client
            .get(format!("{url}{path}"))
            .send()
            .unwrap()
            .error_for_status()
            .unwrap()
    };
    assert_eq!(read("today").headers()["x-edition"], "one");
    assert_eq!(read("today").text().unwrap(), "edition");
    for path in ["_headers", "_redirects"] {
        assert_eq!(read(path).text().unwrap(), "dynamic");
    }
    fs::write(&headers, [0xff]).unwrap();
    assert!(server.apply(dir, false).contains("UTF-8 _headers"));
    assert_eq!(read("today").headers()["x-edition"], "one");
    fs::write(&headers, "/*\n  X-Edition: two").unwrap();
    server.apply(dir, true);
    assert_eq!(read("today").headers()["x-edition"], "two");
    assert_eq!(
        server.get("workers/scripts/site/deployments")["deployments"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
}

#[test]
fn invalid_inputs_fail_before_mutation() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    project(dir);
    let server = Server::start(dir);
    for (input, error) in [
        (
            CFG.replace("\"name\":", "\"kv_namespaces\":[],\"name\":"),
            "kv_namespaces",
        ),
        (
            CFG.replace("\"bucket_name\":", "\"remote\":true,\"bucket_name\":"),
            "remote",
        ),
        (CFG.replace("EVENTS", "ARCHIVE"), "Duplicate binding"),
        (CFG.replace("edition-store", "x;bad"), "Invalid R2"),
        (CFG.replace("index.mjs", "index.ts"), "index.ts"),
        (format!("{CFG} /*"), "Unterminated"),
        (CFG.replace("7,", "7,,"), "Unexpected comma"),
    ] {
        fs::write(dir.join("wrangler.jsonc"), input).unwrap();
        let msg = server.apply(dir, false);
        assert!(msg.contains(error), "{msg}");
    }
    assert_eq!(server.get("queues"), json!([]));
    assert_eq!(server.get("pipelines/v1/streams"), json!([]));
    fs::write(dir.join("wrangler.jsonc"), CFG).unwrap();
    for origin in [
        "https://example.invalid",
        "http://127.0.0.1:99@elsewhere.invalid",
        "http://127.0.0.1:80/api",
    ] {
        assert!(
            run(dir, &["apply", "--origin", origin], false).contains("printed Tinyflare origin")
        );
    }
}

#[test]
fn two_wrangler_files_link_workers_by_named_rpc_entrypoint() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    let cfg = dir.join("wrangler.jsonc");
    fs::write(
        &cfg,
        r#"{"name":"backend","main":"backend.js","compatibility_date":"2025-11-11"}"#,
    )
    .unwrap();
    fs::write(
        dir.join("backend.js"),
        r#"
        import {WorkerEntrypoint} from 'cloudflare:workers';
        export class Prices extends WorkerEntrypoint { quote(id) { return {id, cents:137}; } }
        export default { fetch() { return new Response('ok'); } };
    "#,
    )
    .unwrap();
    let server = Server::start(dir);
    server.apply(dir, true);
    let frontend = r#"{"name":"frontend","main":"frontend.js","compatibility_date":"2025-11-11",
        "services":[{"binding":"PRICES","service":"backend","entrypoint":"Prices","environment":"production"},
        {"binding":"HTTP","service":"backend","remote":false}]}"#;
    fs::write(
        dir.join("frontend.js"),
        "export default { async fetch(r,e) { return Response.json([await e.PRICES.quote(12), await (await e.HTTP.fetch(r)).text()]); } };",
    )
    .unwrap();
    for (input, message) in [
        (frontend.replace("production", "staging"), "environment"),
        (frontend.replace("false", "true"), "Remote"),
    ] {
        fs::write(&cfg, input).unwrap();
        assert!(server.apply(dir, false).contains(message));
    }
    fs::write(&cfg, frontend).unwrap();
    server.apply(dir, true);
    drop(server);
    let server = Server::start(dir);
    let url = server.apply(dir, true);
    assert_eq!(
        server.get("workers/scripts/frontend/settings")["bindings"],
        json!([{"name":"HTTP","service":"backend","type":"service"},
            {"name":"PRICES","service":"backend","entrypoint":"Prices","environment":"production","type":"service"}])
    );
    let data: Value = server
        .client
        .get(url)
        .send()
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .unwrap();
    assert_eq!(data, json!([{"id":12,"cents":137},"ok"]));
}

#[test]
fn triage_worker_queues_an_alert_and_returns_the_deployment_report() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path();
    for (name, data) in [
        ("worker.mjs", include_str!("fixtures/triage/worker.mjs")),
        (
            "wrangler.jsonc",
            include_str!("fixtures/triage/wrangler.jsonc"),
        ),
        (
            "resources.jsonc",
            include_str!("fixtures/triage/resources.jsonc"),
        ),
    ] {
        fs::write(dir.join(name), data).unwrap();
    }
    let server = Server::start(dir);
    let url = server.apply(dir, true);
    server
        .client
        .put(&url)
        .body(r#"{"revision":"v42"}"#)
        .send()
        .unwrap()
        .error_for_status()
        .unwrap();
    let response = server
        .client
        .post(&url)
        .body(r#"{"run_id":"demo","latency_ms":850}"#)
        .send()
        .unwrap();
    assert_eq!(response.status(), 202);
    server.tick("queues/dispatch");
    let report: Value = server
        .client
        .get(format!("{url}?id=demo"))
        .send()
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .unwrap();
    assert_eq!(
        report,
        json!({"run_id":"demo","tool":"inspect_deploy","revision":"v42"})
    );
}
