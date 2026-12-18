//! Black-box regressions from the 0.2 audit. Each test owns its server and state.
use reqwest::{
    Method,
    blocking::{Client, RequestBuilder, Response},
    redirect::Policy,
};
use serde_json::{Value, json};
use std::{
    fs,
    io::{BufRead, BufReader},
    os::unix::process::CommandExt,
    process::{Child, Command, Stdio},
    sync::mpsc,
    thread,
    time::Duration,
};
use tempfile::TempDir;

const WAIT: Duration = Duration::from_secs(20);
const API: &str = "/client/v4/accounts/local";

struct Project {
    child: Child,
    dir: TempDir,
    client: Client,
    origin: String,
}

impl Drop for Project {
    fn drop(&mut self) {
        let pid = self.child.id().to_string();
        let _ = Command::new("kill").args(["-TERM", &pid]).status();
        for _ in 0..200 {
            if matches!(self.child.try_wait(), Ok(Some(_))) {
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

impl Project {
    fn start() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_tinyflare"));
        cmd.current_dir(dir.path())
            .env_clear()
            .env("TMPDIR", dir.path())
            .args(["--port", "0", "--state", "state", "--test-clock"])
            .process_group(0)
            .stdout(Stdio::piped());
        if let Some(bin) = std::env::var_os("WORKERD_BIN") {
            cmd.arg("--workerd").arg(fs::canonicalize(bin).unwrap());
        }
        let mut project = Self {
            client: Client::builder()
                .no_proxy()
                .redirect(Policy::none())
                .timeout(WAIT)
                .build()
                .unwrap(),
            child: cmd.spawn().unwrap(),
            dir,
            origin: String::new(),
        };
        let stdout = project.child.stdout.take().unwrap();
        let (tx, rx) = mpsc::channel();
        thread::spawn(move || {
            for line in BufReader::new(stdout).lines().map_while(Result::ok) {
                if let Some(port) = line.strip_prefix("Worker http://127.0.0.1:") {
                    let _ = tx.send(port.parse::<u16>().unwrap());
                }
            }
        });
        let port = rx.recv_timeout(WAIT).expect("Tinyflare readiness");
        project.origin = format!("http://127.0.0.1:{port}");
        project
    }

    fn apply(&self, mut config: Value, module: Option<&str>) {
        config["compatibility_date"] = json!("2026-12-01");
        if let Some(source) = module {
            config["main"] = json!("index.mjs");
            fs::write(self.dir.path().join("index.mjs"), source).unwrap();
        }
        fs::write(self.dir.path().join("wrangler.jsonc"), config.to_string()).unwrap();
        let output = Command::new(env!("CARGO_BIN_EXE_tinyflare-provision"))
            .current_dir(self.dir.path())
            .env_clear()
            .args(["apply", "--origin", &self.origin])
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
    }

    fn request(&self, method: Method, path: &str) -> RequestBuilder {
        self.client
            .request(method, format!("{}{path}", self.origin))
            .bearer_auth("tinyflare-local")
    }

    fn result(&self, method: Method, path: &str, body: Value) -> Value {
        let envelope: Value = self
            .request(method, path)
            .json(&body)
            .send()
            .unwrap()
            .error_for_status()
            .unwrap()
            .json()
            .unwrap();
        assert_eq!(envelope["success"], true);
        envelope["result"].clone()
    }

    fn invoke(&self, name: &str) -> RequestBuilder {
        self.client
            .get(format!("{}/cdn-cgi/local/workers/{name}/", self.origin))
    }

    fn get(&self, name: &str) -> Response {
        self.invoke(name)
            .send()
            .unwrap()
            .error_for_status()
            .unwrap()
    }
}

#[test]
fn reapply_restores_the_configured_manifest_after_a_json_version_patch() {
    let p = Project::start();
    let assets = p.dir.path().join("public");
    fs::create_dir(&assets).unwrap();
    fs::write(assets.join("index.html"), "original").unwrap();
    let config = json!({"name":"site","assets":{"directory":"public"}});
    p.apply(config.clone(), None);
    let page = p.get("site");
    let hash = page.headers()["etag"]
        .to_str()
        .unwrap()
        .trim_matches('"')
        .to_owned();
    assert_eq!(page.text().unwrap(), "original");

    // Reuse the verified blob at a different path. PATCH inherits the version message.
    let session = p.result(
        Method::POST,
        &format!("{API}/workers/scripts/site/assets-upload-session"),
        json!({"manifest":{"/copy/index.html":{"hash":hash,"size":8}}}),
    );
    assert_eq!(session["buckets"], json!([]));
    p.result(
        Method::PATCH,
        &format!("{API}/workers/workers/site/versions/latest?deploy=true"),
        json!({"assets":{"jwt":session["jwt"],"config":{}}}),
    );
    assert_eq!(p.invoke("site").send().unwrap().status(), 404);
    assert_eq!(p.get("site/copy").text().unwrap(), "original");

    p.apply(config, None);
    let restored = p.invoke("site").send().unwrap();
    assert_eq!(
        restored.status(),
        200,
        "apply left the replacement manifest active"
    );
    assert_eq!(restored.text().unwrap(), "original");
}

#[test]
fn retained_secret_does_not_force_a_new_version_on_every_apply() {
    let p = Project::start();
    let apply = || {
        p.apply(
            json!({"name":"site","version_metadata":{"binding":"META"}}),
            Some("export default { fetch(r,e) { return Response.json([e.META.id, e.KEY === 'dummy']); } }"),
        )
    };
    apply();
    p.result(
        Method::PUT,
        &format!("{API}/workers/scripts/site/secrets"),
        json!({"name":"KEY","type":"secret_text","text":"dummy"}),
    );
    // Let the first apply reconcile any metadata changed by secret creation.
    apply();
    let before: Value = p.get("site").json().unwrap();
    assert!(before[0].is_string() && before[1] == true);
    apply();
    assert_eq!(p.get("site").json::<Value>().unwrap(), before);
}

#[test]
fn removing_the_default_export_must_not_break_active_service_callers() {
    let p = Project::start();
    p.apply(
        json!({"name":"backend"}),
        Some(
            r#"
        import {WorkerEntrypoint} from 'cloudflare:workers';
        export default class extends WorkerEntrypoint {
            fetch() { return new Response('http') }
            quote() { return 1490 }
        }
    "#,
        ),
    );
    p.apply(
        json!({"name":"caller","services":[{"binding":"PEER","service":"backend"}]}),
        Some(
            r#"export default { async fetch(r,e) {
            return Response.json([await (await e.PEER.fetch(r)).text(), await e.PEER.quote()]);
        }}"#,
        ),
    );
    assert_eq!(
        p.get("caller").json::<Value>().unwrap(),
        json!(["http", 1490])
    );
    let update = p
        .request(Method::PUT, &format!("{API}/workers/scripts/backend"))
        .header("content-type", "application/javascript+module")
        .body(
            r#"
            import {WorkerEntrypoint} from 'cloudflare:workers';
            export class Named extends WorkerEntrypoint { quote(){return 1510} }
        "#,
        )
        .send()
        .unwrap();
    let caller = p.invoke("caller").send().unwrap();
    assert!(
        update.status().is_client_error(),
        "replacement returned {}, caller returned {}",
        update.status(),
        caller.status()
    );
    assert_eq!(caller.json::<Value>().unwrap(), json!(["http", 1490]));
}

#[test]
fn multiple_k2_fault_headers_cannot_commit_an_append() {
    let p = Project::start();
    let sub = p.result(
        Method::POST,
        "/k2/events/subscriptions",
        json!({"name":"audit","start_at":{"type":"earliest"}}),
    );
    let reply = p
        .request(Method::POST, "/k2/events/produce")
        .header("x-test-k2-fault", "uncertain-after")
        .header("x-test-k2-fault", "unknown")
        .json(&json!({"records":[{"content":"YQ=="}]}))
        .send()
        .unwrap();
    let path = format!(
        "/k2/events/subscriptions/{}/consume",
        sub["id"].as_str().unwrap()
    );
    let poll = p.result(
        Method::POST,
        &path,
        json!({"worker_id":"reader","max_records":1}),
    );
    assert_eq!(reply.status(), 400, "poll after invalid controls: {poll}");
    assert_eq!(reply.json::<Value>().unwrap()["error"]["code"], 10204);
    assert_eq!(poll["records"], json!([]));
}

#[test]
fn pipeline_stream_endpoints_stay_on_loopback_with_a_virtual_host() {
    let p = Project::start();
    let path = format!("{API}/pipelines/v1/streams");
    let local = p.result(Method::POST, &path, json!({"name":"measurements"}));
    let id = local["id"].as_str().unwrap();
    let expected = format!("{}/basin/streams/{id}", p.origin);
    assert_eq!(local["endpoint"], expected);
    let response = p
        .request(Method::GET, &format!("{path}/{id}"))
        .header("host", "site.invalid")
        .send()
        .unwrap();
    if response.status().is_client_error() {
        return;
    }
    // Inspect the advertised URL without ever following it.
    let stream = response
        .error_for_status()
        .unwrap()
        .json::<Value>()
        .unwrap();
    assert_eq!(stream["result"]["endpoint"], expected);
}

#[test]
fn r2_binding_list_groups_nested_objects_when_given_a_delimiter() {
    let p = Project::start();
    p.apply(
        json!({"name":"site","r2_buckets":[{"binding":"B","bucket_name":"tinyflare"}]}),
        Some(
            r#"export default { async fetch(r, {B}) {
            await B.put('prices/today', 'today');
            await B.put('prices/history/first', 'old');
            const page = await B.list({prefix:'prices/',delimiter:'/'});
            return Response.json([page.objects.map(o => o.key),page.delimitedPrefixes]);
        }}"#,
        ),
    );
    assert_eq!(
        p.get("site").json::<Value>().unwrap(),
        json!([["prices/today"], ["prices/history/"]])
    );
}

#[test]
fn r2_binding_honors_the_range_in_request_headers() {
    let p = Project::start();
    p.apply(
        json!({"name":"site","r2_buckets":[{"binding":"B","bucket_name":"tinyflare"}]}),
        Some(
            r#"export default { async fetch(r, {B}) {
            await B.put('edition', 'abcdef');
            const read = async range => {
                const file = await B.get('edition', {range});
                return [file.range, await file.text()];
            };
            const numeric = await read({offset:1,length:2});
            return Response.json([r.headers.get('range'), numeric, await read(r.headers)]);
        }}"#,
        ),
    );
    let reads: Value = p
        .invoke("site")
        .header("range", "bytes=1-2")
        .send()
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .unwrap();
    assert_eq!(reads[0], "bytes=1-2");
    assert_eq!(reads[1], json!([{"offset":1,"length":2},"bc"]));
    assert_eq!(reads[2], reads[1]);
}

#[test]
fn reapply_checks_asset_routing_even_when_all_paths_match() {
    let p = Project::start();
    let public = p.dir.path().join("public");
    fs::create_dir(&public).unwrap();
    fs::write(public.join("index.html"), "edition").unwrap();
    let apply = || p.apply(json!({"name":"site","assets":{"directory":"public"}}), None);
    apply();
    let version = format!("{API}/workers/workers/site/versions/latest");
    let manifest = p.result(
        Method::GET,
        &format!("{version}?include=asset_manifest"),
        Value::Null,
    );
    assert!(manifest["assets"].get("jwt").is_none());
    assert_eq!(manifest["asset_manifest"]["/index.html"]["size"], 7);
    assert!(
        p.result(Method::GET, &version, Value::Null)
            .get("asset_manifest")
            .is_none()
    );
    let session = p.result(
        Method::POST,
        &format!("{API}/workers/scripts/site/assets-upload-session"),
        json!({"manifest":manifest["asset_manifest"]}),
    );
    p.result(Method::PATCH, &format!("{version}?deploy=true"), json!({
        "assets":{"jwt":session["jwt"],"config":{"not_found_handling":"single-page-application"}}
    }));
    assert_eq!(p.get("site/missing").text().unwrap(), "edition");
    apply();
    assert_eq!(p.invoke("site/missing").send().unwrap().status(), 404);
    // Expiring an upload token must not make a published manifest stale.
    p.request(Method::PUT, "/cdn-cgi/local/clock")
        .json(&json!({"time_ms":4_102_444_800_000_i64}))
        .send()
        .unwrap()
        .error_for_status()
        .unwrap();
    apply();
    let deployments = p.result(
        Method::GET,
        &format!("{API}/workers/scripts/site/deployments"),
        Value::Null,
    );
    assert_eq!(deployments["deployments"].as_array().unwrap().len(), 3);
    assert_eq!(p.get("site").text().unwrap(), "edition");
}

#[test]
fn reapply_keeps_crypto_keys_but_repairs_plain_binding_drift() {
    let p = Project::start();
    let apply = || {
        p.apply(
        json!({"name":"site","vars":{"LABEL":"configured"},"version_metadata":{"binding":"META"}}),
        Some("export default {fetch(r,e){return Response.json([e.META.id,e.LABEL,e.KEY?.extractable,e.EXTRA])}}"),
    )
    };
    apply();
    p.result(
        Method::PUT,
        &format!("{API}/workers/scripts/site/secrets"),
        json!({
            "name":"KEY","type":"secret_key","format":"raw","key_base64":"ZHVtbXk=",
            "algorithm":{"name":"HMAC","hash":"SHA-256"},"usages":["sign"]
        }),
    );
    let read = || p.get("site").json::<Value>().unwrap();
    let secret = read();
    assert_eq!(secret[2], false);
    apply();
    assert_eq!(read(), secret);
    p.result(Method::PATCH, &format!("{API}/workers/workers/site/versions/latest?deploy=true"), json!({
        "env":{"LABEL":{"type":"plain_text","text":"drift"},"EXTRA":{"type":"plain_text","text":"unexpected"}}
    }));
    assert_eq!(read()[3], "unexpected");
    apply();
    let repaired = read();
    assert_ne!(repaired[0], secret[0]);
    assert_eq!(repaired, json!([repaired[0], "configured", false, null]));
    apply();
    assert_eq!(read(), repaired);
}

#[test]
fn duplicate_k2_read_faults_cannot_lease_a_record() {
    let p = Project::start();
    let sub = p.result(
        Method::POST,
        "/k2/events/subscriptions",
        json!({"name":"audit","start_at":{"type":"earliest"}}),
    );
    p.result(
        Method::POST,
        "/k2/events/produce",
        json!({"records":[{"content":"YQ=="}]}),
    );
    let path = format!(
        "/k2/events/subscriptions/{}/consume",
        sub["id"].as_str().unwrap()
    );
    let reply = p
        .request(Method::POST, &path)
        .header("x-test-k2-fault", "lost-reply")
        .header("x-test-k2-fault", "lost-reply")
        .json(&json!({"worker_id":"first","max_records":1}))
        .send()
        .unwrap();
    assert_eq!(reply.status(), 400);
    assert_eq!(reply.json::<Value>().unwrap()["errors"][0]["code"], 10204);
    let poll = p.result(
        Method::POST,
        &path,
        json!({"worker_id":"second","max_records":1}),
    );
    assert_eq!(poll["records"][0]["content"], "YQ==");
}

#[test]
fn pipeline_create_and_list_ignore_virtual_host_and_forwarded_port() {
    let p = Project::start();
    let path = format!("{API}/pipelines/v1/streams");
    let request = |method| {
        p.request(method, &path)
            .header("host", "site.invalid:1234")
            .header("x-forwarded-host", "elsewhere.invalid:5678")
    };
    let created: Value = request(Method::POST)
        .json(&json!({"name":"prices"}))
        .send()
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .unwrap();
    let list: Value = request(Method::GET)
        .send()
        .unwrap()
        .error_for_status()
        .unwrap()
        .json()
        .unwrap();
    let expected = format!(
        "{}/basin/streams/{}",
        p.origin,
        created["result"]["id"].as_str().unwrap()
    );
    assert_eq!(created["result"]["endpoint"], expected);
    assert_eq!(list["result"][0]["endpoint"], expected);
}

#[test]
fn r2_binding_cursor_counts_groups_once_and_skips_children_on_resume() {
    let p = Project::start();
    p.apply(
        json!({"name":"site","r2_buckets":[{"binding":"B","bucket_name":"tinyflare"}]}),
        Some(
            r#"export default {async fetch(r,{B}) {
            for (const key of ['p/a/a','p/a/b','p/b','p/c/x','p/c/y','q/ignored'])
                await B.put(key, key);
            const opts = {prefix:'p/',delimiter:'/',limit:1};
            const show = x => [x.objects.map(o=>o.key),x.delimitedPrefixes,x.truncated];
            const first = await B.list(opts);
            const second = await B.list({...opts,cursor:first.cursor});
            const last = await B.list({...opts,cursor:second.cursor});
            const after = await B.list({...opts,startAfter:'p/a/a'});
            return Response.json([first,second,last,after].map(show));
        }}"#,
        ),
    );
    assert_eq!(
        p.get("site").json::<Value>().unwrap(),
        json!([
            [[], ["p/a/"], true],
            [["p/b"], [], true],
            [[], ["p/c/"], false],
            [["p/b"], [], true]
        ])
    );
}

#[test]
fn r2_header_ranges_cover_suffix_open_clipped_and_invalid_bounds() {
    let p = Project::start();
    p.apply(
        json!({"name":"site","r2_buckets":[{"binding":"B","bucket_name":"tinyflare"}]}),
        Some(r#"export default {async fetch(r,{B}) {
            await B.put('edition','abcdef');
            const results = [];
            for (const value of ['bytes=-2','bytes=2-','bytes=3-99','bytes=6-','bytes=3-1','bytes=0-1,4-5',null]) {
                const range = new Headers();
                if (value) range.set('Range',value);
                try {
                    const file = await B.get('edition',{range});
                    results.push([file.size,file.range,await file.text()]);
                } catch (e) { results.push(e.message.includes('10039')); }
            }
            return Response.json(results);
        }}"#),
    );
    assert_eq!(
        p.get("site").json::<Value>().unwrap(),
        json!([
            [6,{"offset":4,"length":2},"ef"], [6,{"offset":2,"length":4},"cdef"],
            [6,{"offset":3,"length":3},"def"], true,true,true, [6,null,"abcdef"]
        ])
    );
}
