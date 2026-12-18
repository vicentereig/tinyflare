use std::{
    fs,
    io::{BufRead, BufReader},
    process::{Child, Command, Stdio},
    sync::{Barrier, mpsc},
    thread,
    time::Duration,
};

use base64::{Engine, engine::general_purpose::STANDARD};
use hmac::{Hmac, Mac};
use reqwest::{
    Method,
    blocking::{Client, RequestBuilder, Response},
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tempfile::TempDir;

const TOKEN: &str = "tinyflare-local";
const SECRET: &str = "local-test-only";
const TIMEOUT: Duration = Duration::from_secs(10);

struct Server {
    child: Child,
    ready: bool,
}

impl Drop for Server {
    fn drop(&mut self) {
        // Let tinyflare reap workerd, even when unwinding a failed test.
        #[cfg(unix)]
        {
            let pid = self.child.id().to_string();
            let group = format!("-{pid}");
            // Before readiness the runner may not have installed its signal handler.
            let target = if self.ready { &pid } else { &group };
            let _ = Command::new("sh")
                .args(["-c", r#"kill -TERM "$1""#, "stop", target])
                .status();
            for _ in 0..100 {
                if matches!(self.child.try_wait(), Ok(Some(_))) {
                    return;
                }
                thread::sleep(Duration::from_millis(10));
            }
            let _ = Command::new("sh")
                .args(["-c", r#"kill -KILL "$1""#, "stop", &group])
                .status();
        }
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

struct Twin {
    server: Option<Server>,
    _dir: TempDir,
    command: Command,
    client: Client,
    origin: String,
    now: u64,
}

impl Twin {
    fn start(args: &[&str], modules: &[(&str, &str)]) -> Self {
        let dir = tempfile::tempdir().unwrap();
        for (name, source) in modules {
            fs::write(dir.path().join(name), source).unwrap();
        }
        let mut command = Command::new(env!("CARGO_BIN_EXE_tinyflare"));
        command
            .env("TMPDIR", dir.path())
            .arg("--state")
            .arg(dir.path().join("state"))
            .args(["--port", "0", "--test-clock"])
            .args(args)
            .stdout(Stdio::piped());
        for (i, (name, _)) in modules.iter().enumerate() {
            command
                .arg(if i == 0 { "--worker" } else { "--module" })
                .arg(dir.path().join(name));
        }
        #[cfg(unix)]
        std::os::unix::process::CommandExt::process_group(&mut command, 0);
        let mut twin = Self {
            server: None,
            _dir: dir,
            command,
            client: Client::builder()
                .no_proxy()
                .timeout(TIMEOUT)
                .build()
                .unwrap(),
            origin: String::new(),
            now: 1_800_000_000_000,
        };
        twin.restart();
        twin
    }

    fn restart(&mut self) {
        self.server = None;
        let mut server = Server {
            child: self.command.spawn().unwrap(),
            ready: false,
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
        self.origin = rx.recv_timeout(TIMEOUT).expect("tinyflare readiness");
        server.ready = true;
        self.server = Some(server);
    }

    fn request(&self, method: Method, path: &str) -> RequestBuilder {
        self.client
            .request(method, format!("{}{path}", self.origin))
    }

    // Object keys from listings include characters such as "=" in date partitions.
    // Canonicalize the path independently of the server. Queries arrive sorted and encoded.
    fn signed(&self, method: Method, key: &str, secret: &str) -> RequestBuilder {
        fn mac(key: &[u8], data: &str) -> Vec<u8> {
            let mut h = Hmac::<Sha256>::new_from_slice(key).unwrap();
            h.update(data.as_bytes());
            h.finalize().into_bytes().to_vec()
        }
        let target = format!("/cdn-cgi/local/r2/s3/{key}");
        let (path, query) = target.split_once('?').unwrap_or((&target, ""));
        let mut encoded = String::new();
        for byte in percent_encoding::percent_decode_str(path) {
            if byte.is_ascii_alphanumeric() || b"/-_.~".contains(&byte) {
                encoded.push(byte as char);
            } else {
                encoded.push_str(&format!("%{byte:02X}"));
            }
        }
        let path = encoded;
        let target = if query.is_empty() {
            path.clone()
        } else {
            format!("{path}?{query}")
        };
        let host = self.origin.strip_prefix("http://").unwrap();
        let stamp = chrono::Utc::now().format("%Y%m%dT%H%M%SZ").to_string();
        let day = &stamp[..8];
        let scope = format!("{day}/auto/s3/aws4_request");
        let headers = "host;x-amz-content-sha256;x-amz-date";
        let canonical = format!(
            "{method}\n{path}\n{query}\nhost:{host}\nx-amz-content-sha256:UNSIGNED-PAYLOAD\n\
             x-amz-date:{stamp}\n\n{headers}\nUNSIGNED-PAYLOAD"
        );
        let hash = hex::encode(Sha256::digest(canonical));
        let input = format!("AWS4-HMAC-SHA256\n{stamp}\n{scope}\n{hash}");
        let signing_key = scope
            .split('/')
            .fold(format!("AWS4{secret}").into_bytes(), |k, s| mac(&k, s));
        let signature = hex::encode(mac(&signing_key, &input));
        self.request(method, &target)
            .header("x-amz-date", stamp)
            .header("x-amz-content-sha256", "UNSIGNED-PAYLOAD")
            .header("authorization", format!(
                "AWS4-HMAC-SHA256 Credential=tinyflare-dev/{scope}, SignedHeaders={headers}, Signature={signature}"
            ))
    }

    fn s3(&self, method: Method, key: &str) -> RequestBuilder {
        self.signed(method, key, SECRET)
    }

    fn read(&self, key: &str) -> Vec<u8> {
        send(self.s3(Method::GET, key), 200)
            .bytes()
            .unwrap()
            .to_vec()
    }

    fn keys(&self, query: &str) -> Vec<String> {
        let xml = String::from_utf8(self.read(query)).unwrap();
        xml.split("<Key>")
            .skip(1)
            .map(|s| s.split_once("</Key>").unwrap().0.to_owned())
            .collect()
    }

    fn post(&self, path: &str, body: Value, status: u16) -> Value {
        let req = self
            .request(Method::POST, &format!("/k2/events/{path}"))
            .bearer_auth(TOKEN)
            .header("x-test-time", self.now)
            .json(&body);
        send(req, status).json().unwrap()
    }

    fn subscribe(&self, name: &str, start: &str) -> String {
        let body = json!({"name":name, "start_at":{"type":start}});
        self.post("subscriptions", body, 200)["result"]["id"]
            .as_str()
            .unwrap()
            .to_owned()
    }

    fn consume(&self, sub: &str, worker: &str, max: u32) -> Value {
        let body = json!({"worker_id":worker, "max_records":max});
        self.post(&format!("subscriptions/{sub}/consume"), body, 200)["result"].take()
    }

    fn finish(&self, sub: &str, batch: &Value, action: &str, worker: &str, status: u16) -> Value {
        let id = batch["batch_id"].as_str().unwrap();
        self.post(
            &format!("subscriptions/{sub}/batches/{id}/{action}"),
            json!({"worker_id":worker}),
            status,
        )
    }
}

fn send(req: RequestBuilder, status: u16) -> Response {
    let resp = req.send().unwrap();
    assert_eq!(
        resp.status(),
        status,
        "{}: {}",
        resp.url().clone(),
        resp.text().unwrap()
    );
    resp
}

fn record(value: &str) -> Value {
    json!({"content": STANDARD.encode(value)})
}

#[test]
fn signed_upload_leases_and_acknowledgements_survive_restart() {
    let mut t = Twin::start(&[], &[]);
    let key = "raw/collection-1.json";
    let raw = r#"{"collection_id":"1"}"#;
    let path = format!("tinyflare/{key}");
    send(t.s3(Method::PUT, &path).body(raw), 200);
    t.post("produce", json!({"records":[record(key)]}), 200);
    let feed = t.subscribe("feed", "earliest");
    let other = t.subscribe("analytics", "earliest");
    let late = t.subscribe("late", "latest");
    let batch = t.consume(&feed, "consumer", 10);
    assert_eq!(batch["records"][0]["content"], record(key)["content"]);
    t.restart();
    let retry = t.consume(&feed, "consumer", 10);
    assert_eq!(retry["batch_id"], batch["batch_id"]);
    assert_eq!(t.read(&path), raw.as_bytes());
    let bytes = STANDARD
        .decode(retry["records"][0]["content"].as_str().unwrap())
        .unwrap();
    let restored = String::from_utf8(bytes).unwrap();
    assert_eq!(t.read(&format!("tinyflare/{restored}")), raw.as_bytes());
    for _ in 0..2 {
        t.finish(&feed, &batch, "ack", "consumer", 200);
    }
    t.restart();
    assert_eq!(t.consume(&feed, "consumer", 10)["records"], json!([]));
    assert_eq!(
        t.consume(&other, "consumer", 10)["records"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        t.consume(&late, "consumer", 10).get("batch_id"),
        Some(&Value::Null)
    );
}

#[test]
fn exclusive_leases_refresh_nack_expiry_and_stale_ack() {
    let mut t = Twin::start(&[], &[]);
    let sub = t.subscribe("feed", "earliest");
    assert_eq!(t.subscribe("FEED", "earliest"), sub);
    let conflict = json!({"name":"feed", "start_at":{"type":"latest"}});
    assert_eq!(
        t.post("subscriptions", conflict, 422)["errors"][0]["code"],
        10201
    );
    t.post("produce", json!({"records":[record("a"),record("b")]}), 200);
    let a = t.consume(&sub, "a", 1);
    let b = t.consume(&sub, "b", 1);
    assert_ne!(a["records"], b["records"]);
    t.now += 1000;
    let retry = t.consume(&sub, "a", 2);
    assert_eq!(retry["batch_id"], a["batch_id"]);
    assert_eq!(
        retry["leased_until_ms"],
        a["leased_until_ms"].as_u64().unwrap() + 1000
    );
    t.finish(&sub, &b, "ack", "b", 200);
    t.finish(&sub, &a, "nack", "a", 200);
    let c = t.consume(&sub, "c", 10);
    assert_eq!(c["records"], a["records"]);
    t.now += 200_000;
    t.finish(&sub, &c, "extend", "c", 200);
    t.now += 120_000;
    assert_eq!(t.consume(&sub, "d", 10).get("batch_id"), Some(&Value::Null));
    t.now += 181_000;
    let d = t.consume(&sub, "d", 10);
    assert_eq!(d["records"], a["records"]);
    assert_ne!(d["batch_id"], c["batch_id"]);
    assert_eq!(
        t.finish(&sub, &c, "extend", "c", 409)["errors"][0]["code"],
        10218
    );
    t.finish(&sub, &c, "ack", "c", 200);
    assert_eq!(t.consume(&sub, "d", 10)["batch_id"], d["batch_id"]);
}

#[test]
fn atomic_rejection_and_duplicate_producer_retry() {
    let t = Twin::start(&[], &[]);
    let sub = t.subscribe("feed", "earliest");
    let bad = json!({"records":[record("a"),{"content":"_!"}]});
    assert_eq!(t.post("produce", bad, 400)["error"]["code"], 10204);
    assert_eq!(t.consume(&sub, "x", 10).get("batch_id"), Some(&Value::Null));
    for _ in 0..2 {
        t.post("produce", json!({"records":[record("a")]}), 200);
    }
    assert_eq!(
        t.consume(&sub, "x", 10)["records"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
}

#[test]
fn retention_expires_unread_events_without_reusing_stream_ids() {
    let mut t = Twin::start(&[], &[]);
    t.post("produce", json!({"records":[record("expired")]}), 200);
    let early = t.subscribe("archive", "earliest");
    let late = t.subscribe("fresh", "latest");
    t.now += 7 * 86_400_000 + 1;
    assert_eq!(
        t.consume(&early, "one", 10).get("batch_id"),
        Some(&Value::Null)
    );
    t.post("produce", json!({"records":[record("new")]}), 200);
    assert_eq!(
        t.consume(&late, "two", 10)["records"][0]["content"],
        record("new")["content"]
    );
}

#[test]
fn capture_requires_opt_in_and_auth_and_preserves_bytes_in_isolation() {
    let a = Twin::start(&["--capture"], &[]);
    let b = Twin::start(&[], &[]);
    let body = "[ { \"collection_id\": \"c1\" } ]\n";
    let capture = |t: &Twin, data: &str, token: &str| {
        t.request(Method::POST, "/basin/events")
            .bearer_auth(token)
            .header("content-type", "application/json")
            .body(data.to_owned())
    };
    send(capture(&b, body, TOKEN), 501);
    send(capture(&a, body, "wrong"), 401);
    send(capture(&a, "{}", TOKEN), 400);
    send(capture(&a, &" ".repeat(5_000_001), TOKEN), 413);
    let stored: Value = send(capture(&a, body, TOKEN), 200).json().unwrap();
    assert_eq!(stored["captureOnly"], true);
    let key = stored["key"].as_str().unwrap();
    assert_eq!(a.keys("tinyflare/?list-type=2"), [key]);
    let path = format!("tinyflare/{key}");
    assert_eq!(a.read(&path), body.as_bytes());
    send(b.s3(Method::GET, &path), 404);
}

#[test]
fn default_worker_serves_assets_metadata_and_conditional_get() {
    let t = Twin::start(&[], &[]);
    let key = "tinyflare/public/index.html";
    send(t.signed(Method::PUT, key, "wrong").body("invalid"), 403);
    send(t.request(Method::GET, "/"), 404);
    let body = "Café Noir";
    send(
        t.s3(Method::PUT, key)
            .header("content-type", "text/html")
            .body(body),
        200,
    );
    let page = send(t.request(Method::GET, "/"), 200);
    assert_eq!(page.headers()["content-type"], "text/html");
    let etag = page.headers()["etag"].clone();
    assert!(!etag.is_empty());
    assert_eq!(page.text().unwrap(), body);
    let head = send(t.request(Method::HEAD, "/index.html"), 200);
    assert_eq!(head.headers()["content-length"], body.len().to_string());
    assert!(head.bytes().unwrap().is_empty());
    send(
        t.request(Method::GET, "/").header("if-none-match", etag),
        304,
    );
    send(t.request(Method::PUT, "/"), 405);
    send(t.s3(Method::DELETE, key), 204);
    send(t.request(Method::GET, "/"), 404);
}

fn custom_worker() -> Twin {
    let worker = r#"
        import {key} from "./keys.mjs";
        export default {
          async scheduled(event, env) {
            await env.FEED.put("cron", String(event.scheduledTime));
          },
          async fetch(req, env) {
            if (new URL(req.url).pathname === "/out") return fetch("https://offline.invalid/");
            if (req.method === "PUT") {
              const saved = await env.FEED.put(key, req.body, {onlyIf:{etagDoesNotMatch:"*"}});
              return new Response(null, {status:saved === null ? 412 : saved?.etag ? 201 : 500});
            }
            const obj = await env.ARCHIVE.get(key, {range:{offset:1,length:2}});
            return new Response(obj.body);
          }
        };
    "#;
    Twin::start(
        &["--r2", "FEED=feed"],
        &[
            ("app.mjs", worker),
            ("keys.mjs", r#"export const key="editions/latest";"#),
        ],
    )
}

#[test]
fn custom_worker_shares_s3_storage_across_restart_and_handles_cron() {
    let mut t = custom_worker();
    let key = "tinyflare/editions/latest";
    let raw = [0, 255, 128, 2];
    send(t.s3(Method::PUT, key).body(raw.to_vec()), 200);
    let check_range = |t: &Twin| {
        let bytes = send(t.request(Method::GET, "/"), 200).bytes().unwrap();
        assert_eq!(bytes[..], raw[1..3]);
    };
    check_range(&t);
    send(t.request(Method::GET, "/out"), 403);
    send(t.request(Method::PUT, "/").body("first"), 201);
    send(t.request(Method::PUT, "/").body("second"), 412);
    let cron = "/cdn-cgi/local/scheduled?format=json&time=1800000000000";
    let result: Value = send(t.request(Method::GET, cron), 200).json().unwrap();
    assert_eq!(result["outcome"], "ok");
    t.restart();
    check_range(&t);
    assert_eq!(t.read("feed/cron"), b"1800000000000");
    assert_eq!(t.read("feed/editions/latest"), b"first");
    assert_eq!(t.read(key), raw);
    assert_eq!(
        t.keys("feed/?list-type=2&prefix=editions%2F"),
        ["editions/latest"]
    );
}

#[test]
fn cli_loads_custom_bucket_alongside_reserved_k2_routes() {
    let worker = r#"
        export default { async fetch(req, env) {
          await env.EDITION.put("edition", "ready");
          return new Response(await (await env.EDITION.get("edition")).text());
        }};
    "#;
    let t = Twin::start(&["--r2", "EDITION=editions"], &[("cli.mjs", worker)]);
    assert_eq!(
        send(t.request(Method::GET, "/"), 200).text().unwrap(),
        "ready"
    );
    send(t.request(Method::POST, "/k2/events/produce"), 401);
}

fn race(mut t: Twin, key: &str, second: RequestBuilder, success: u16) {
    let first = t.s3(Method::PUT, key).header("if-none-match", "*");
    let start = Barrier::new(2);
    let put = |req: RequestBuilder| {
        start.wait();
        req.send().unwrap()
    };
    let (a, b) = thread::scope(|scope| {
        let a = scope.spawn(|| put(first.body("first")));
        let b = put(second.body("second"));
        (a.join().unwrap(), b)
    });
    let precondition = |r: Response| {
        assert!(
            r.text()
                .unwrap()
                .contains("<Code>PreconditionFailed</Code>")
        );
    };
    let winner = match (a.status().as_u16(), b.status().as_u16()) {
        (200, 412) => {
            if success == 200 {
                precondition(b);
            }
            "first"
        }
        (412, code) if code == success => {
            precondition(a);
            "second"
        }
        statuses => panic!("expected exactly one create, got {statuses:?}"),
    };
    t.restart();
    assert_eq!(t.read(key), winner.as_bytes());
}

#[test]
fn signed_create_only_writes_have_one_durable_winner() {
    let t = Twin::start(&[], &[]);
    let key = "tinyflare/snapshots/1";
    let second = t.s3(Method::PUT, key).header("if-none-match", "*");
    race(t, key, second, 200);
}

#[test]
fn s3_and_worker_create_only_writes_have_one_durable_winner() {
    let t = custom_worker();
    let second = t.request(Method::PUT, "/");
    race(t, "feed/editions/latest", second, 201);
}

#[test]
fn binding_list_metadata_and_delete_are_visible_over_s3() {
    let worker = r#"
    export default { async fetch(req,{ARCHIVE:b}) {
        await b.put("stage/zero","",{httpMetadata:{contentType:"text/plain"},customMetadata:{owner:"feed"}});
        await b.put("stage/next","ready");
        await b.put("other","keep");
        const first=await b.list({prefix:"stage/",limit:1});
        const next=await b.list({prefix:"stage/",cursor:first.cursor});
        const obj=await b.get("stage/zero");
        const result=[first.truncated,first.objects[0].key,next.objects[0].key,
          await obj.text(),obj.customMetadata.owner,obj.httpMetadata.contentType];
        await b.delete(["stage/next","other"]);
        return Response.json(result);
    }};"#;
    let t = Twin::start(&[], &[("list.mjs", worker)]);
    let result: Value = send(t.request(Method::GET, "/"), 200).json().unwrap();
    assert_eq!(
        result,
        json!([true, "stage/next", "stage/zero", "", "feed", "text/plain"])
    );
    assert_eq!(t.keys("tinyflare/?list-type=2"), ["stage/zero"]);
}

#[test]
fn worker_can_import_a_compiled_wasm_module() {
    let worker = r#"
    import module from "./empty.wasm";
    export default { fetch() {
        return new Response(String(new WebAssembly.Instance(module) instanceof WebAssembly.Instance));
    }};"#;
    let t = Twin::start(
        &[],
        &[("app.mjs", worker), ("empty.wasm", "\0asm\x01\0\0\0")],
    );
    assert_eq!(
        send(t.request(Method::GET, "/"), 200).text().unwrap(),
        "true"
    );
}

#[test]
fn k2_overlapping_workers_receive_disjoint_batches_and_recover_gaps() {
    let mut t = Twin::start(&[], &[]);
    let sub = t.subscribe("dispatch", "earliest");
    let rows: Vec<_> = (0..8).map(|i| record(&i.to_string())).collect();
    t.post("produce", json!({"records":rows}), 200);
    let barrier = Barrier::new(8);
    let mut batches = thread::scope(|scope| {
        let workers: Vec<_> = (0..8)
            .map(|i| {
                let req = t
                    .request(
                        Method::POST,
                        &format!("/k2/events/subscriptions/{sub}/consume"),
                    )
                    .bearer_auth(TOKEN)
                    .header("x-test-time", t.now)
                    .json(&json!({"worker_id":format!("w{i}"),"max_records":1}));
                let start = &barrier;
                scope.spawn(move || {
                    start.wait();
                    send(req, 200).json::<Value>().unwrap()["result"].take()
                })
            })
            .collect();
        workers
            .into_iter()
            .map(|w| w.join().unwrap())
            .collect::<Vec<_>>()
    });
    batches.sort_by_key(|b| b["records"][0]["content"].as_str().unwrap().to_string());
    let mut expected: Vec<_> = rows
        .iter()
        .map(|v| v["content"].as_str().unwrap())
        .collect();
    expected.sort();
    for (batch, content) in batches.iter().zip(expected) {
        assert_eq!(batch["records"].as_array().unwrap().len(), 1);
        assert_eq!(batch["records"][0]["content"], content);
    }
    for batch in batches[1..].iter().rev() {
        t.finish(&sub, batch, "ack", "coordinator", 200);
    }
    t.restart();
    t.finish(&sub, &batches[0], "nack", "coordinator", 200);
    let retry = t.consume(&sub, "recover", 10);
    assert_eq!(retry["records"], batches[0]["records"]);
    assert_ne!(retry["batch_id"], batches[0]["batch_id"]);
    t.finish(&sub, &batches[0], "ack", "late", 200);
    assert_eq!(t.consume(&sub, "recover", 1), retry);
    t.finish(&sub, &retry, "ack", "recover", 200);
    assert_eq!(t.consume(&sub, "recover", 1)["records"], json!([]));
}

#[test]
fn k2_streams_isolate_subscriptions_and_reject_invalid_requests() {
    let t = Twin::start(&[], &[]);
    let sub = t.subscribe("reader", "earliest");
    let post = |path: &str| {
        t.request(Method::POST, path)
            .bearer_auth(TOKEN)
            .header("x-test-time", t.now)
    };
    let route = "/k2/other/subscriptions";
    let other = send(
        post(route).json(&json!({"name":"reader","start_at":{"type":"earliest"}})),
        200,
    )
    .json::<Value>()
    .unwrap()["result"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_ne!(sub, other);
    let req = json!({"worker_id":"w","max_records":1});
    let err = send(post(&format!("{route}/{sub}/consume")).json(&req), 404)
        .json::<Value>()
        .unwrap();
    assert_eq!(err["errors"][0]["code"], 10215);
    let value = json!({"content":"AP8=","headers":{"city":"València"}});
    t.post("produce", json!({"records":[value]}), 200);
    assert_eq!(
        t.consume(&sub, "w", 1)["records"][0]["headers"],
        value["headers"]
    );
    let other_batch = send(post(&format!("{route}/{other}/consume")).json(&req), 200)
        .json::<Value>()
        .unwrap();
    assert_eq!(other_batch["result"]["records"], json!([]));
    let err = t.post(
        "produce",
        json!({"records":[record("partial"),{"content":"","headers":{"x":"é".repeat(4097)}}]}),
        400,
    );
    assert_eq!(err["error"]["code"], 10204);
    assert_eq!(t.consume(&sub, "different", 1)["records"], json!([]));
}

#[test]
fn k2_repoll_keeps_whole_batch_even_when_requested_size_shrinks() {
    let mut t = Twin::start(&[], &[]);
    let sub = t.subscribe("reader", "earliest");
    t.post("produce", json!({"records":[record("a"),record("b")]}), 200);
    let a = t.consume(&sub, "worker", 2);
    t.now += 60_000;
    let b = t.consume(&sub, "worker", 1);
    assert_eq!(a["records"], b["records"]);
    assert_eq!(a["batch_id"], b["batch_id"]);
    assert_eq!(b["leased_until_ms"], t.now + 300_000);
    assert_eq!(
        t.finish(&sub, &a, "extend", "stranger", 409)["errors"][0]["code"],
        10218
    );
    t.now += 300_001;
    let c = t.consume(&sub, "other", 2);
    assert_eq!(c["records"], a["records"]);
    assert_ne!(c["batch_id"], a["batch_id"]);
}

#[test]
fn k2_gzip_validates_wire_size_and_expanded_size_before_appending() {
    use flate2::{Compression, write::GzEncoder};
    use std::io::Write;
    let t = Twin::start(&[], &[]);
    let sub = t.subscribe("reader", "earliest");
    let compress = |bytes: &[u8]| {
        let mut writer = GzEncoder::new(Vec::new(), Compression::fast());
        writer.write_all(bytes).unwrap();
        writer.finish().unwrap()
    };
    let produce = |bytes: Vec<u8>, status| {
        let req = t
            .request(Method::POST, "/k2/events/produce")
            .bearer_auth(TOKEN)
            .header("x-test-time", t.now)
            .header("content-type", "application/json")
            .header("content-encoding", "gzip")
            .body(bytes);
        send(req, status).json::<Value>().unwrap()
    };
    let bytes = serde_json::to_vec(&json!({"records":[record("exactly one")]})).unwrap();
    let mut broken = compress(&bytes);
    broken.pop();
    assert_eq!(produce(broken, 400)["error"]["code"], 10204);
    assert_eq!(produce(vec![0; 5_000_001], 413)["error"]["code"], 10206);
    assert_eq!(
        produce(compress(&vec![b' '; 5_000_001]), 413)["error"]["code"],
        10206
    );
    assert_eq!(produce(compress(&bytes), 200), json!({"success":true}));
    let batch = t.consume(&sub, "one", 10);
    assert_eq!(batch["records"].as_array().unwrap().len(), 1);
    assert_eq!(
        batch["records"][0]["content"],
        record("exactly one")["content"]
    );
}

#[test]
fn k2_subscription_and_lease_limits_release_capacity_without_losing_records() {
    let t = Twin::start(&[], &[]);
    let sub = t.subscribe("reader", "earliest");
    for i in 1..100 {
        t.subscribe(&format!("sub-{i}"), "earliest");
    }
    assert_eq!(t.subscribe("READER", "earliest"), sub);
    let error = t.post(
        "subscriptions",
        json!({"name":"extra","start_at":{"type":"latest"}}),
        422,
    );
    assert_eq!(error["errors"][0]["code"], 10219);

    let records: Vec<_> = (0..129).map(|i| record(&i.to_string())).collect();
    t.post("produce", json!({"records":records}), 200);
    let first = t.consume(&sub, "worker-0", 1);
    for i in 1..128 {
        let batch = t.consume(&sub, &format!("worker-{i}"), 1);
        assert_eq!(
            batch["records"][0]["content"],
            record(&i.to_string())["content"]
        );
    }
    let error = t.post(
        &format!("subscriptions/{sub}/consume"),
        json!({"worker_id":"extra","max_records":1}),
        429,
    );
    assert_eq!(error["errors"][0]["code"], 10216);
    assert_eq!(
        t.consume(&sub, "worker-0", 1)["batch_id"],
        first["batch_id"]
    );
    t.finish(&sub, &first, "ack", "worker-0", 200);
    assert_eq!(
        t.consume(&sub, "extra", 1)["records"][0]["content"],
        record("128")["content"]
    );
}

#[path = "features/bridge.rs"]
mod bridge;

#[path = "features/modules.rs"]
mod modules;

#[path = "features/queues.rs"]
mod queues;

#[path = "features/catalog.rs"]
mod catalog;

#[path = "features/basin.rs"]
mod basin;

#[path = "features/transform.rs"]
mod transform;

#[path = "features/workers.rs"]
mod workers;

#[path = "features/assets.rs"]
mod assets;

#[path = "features/deploy.rs"]
mod deploy;

#[path = "features/r2.rs"]
mod r2;

#[path = "features/k2_extra.rs"]
mod k2_extra;

#[path = "features/sql.rs"]
mod sql;

#[path = "features/sdk.rs"]
mod sdk;

#[path = "features/observe.rs"]
mod observe;

#[path = "features/audit.rs"]
mod audit;

#[path = "features/protocol_audit.rs"]
mod protocol_audit;
