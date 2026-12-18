use super::*;

const ROOT: &str = "/client/v4/accounts/local/workers";
const INVOKE: &str = "/cdn-cgi/local/workers/hello";
const PRIVATE: &str = "private-canary-123";

fn api(t: &Twin, m: Method, path: &str) -> RequestBuilder {
    t.request(m, &format!("{ROOT}/{path}")).bearer_auth(TOKEN)
}

fn result(req: RequestBuilder) -> Value {
    let data: Value = send(req, 200).json().unwrap();
    assert_eq!(data["success"], true);
    assert!(!data.to_string().contains(PRIVATE));
    data["result"].clone()
}
fn get(t: &Twin, path: &str) -> Value {
    result(api(t, Method::GET, path))
}

fn form(
    req: RequestBuilder,
    field: &str,
    data: Value,
    files: &[(&str, &str, &[u8])],
) -> RequestBuilder {
    let mut body=format!("--boundary\r\nContent-Disposition: form-data; name=\"{field}\"\r\nContent-Type: application/json\r\n\r\n{data}\r\n").into_bytes();
    for (name, mime, bytes) in files {
        body.extend(format!("--boundary\r\nContent-Disposition: form-data; name=\"{name}\"; filename=\"{name}\"\r\nContent-Type: {mime}\r\n\r\n").as_bytes());
        body.extend_from_slice(bytes);
        body.extend(b"\r\n");
    }
    body.extend(b"--boundary--\r\n");
    req.header("Content-Type", "multipart/form-data; boundary=\"boundary\"")
        .body(body)
}

#[test]
fn multipart_upload_download_real_invocation_and_restart() {
    let mut t = Twin::start(&[], &[]);
    let src=br#"import {greet} from "./lib/helper.js";
    import bytes from "./data.bin";
    export default {async fetch(r,env){
        const url=new URL(r.url);
        if(url.pathname==="/fetch")return fetch("http://127.0.0.1:1/denied");
        if(url.pathname==="/redirect")return Response.redirect("http://127.0.0.1:1/denied");
        return Response.json([greet(env.TEXT),env.OPTIONS.count,env.PASS?.length,env.BUILD.id,
            url.pathname,url.search,r.method,await r.text(),r.headers.get("X-Test"),r.headers.get("Authorization"),
            new Uint8Array(bytes)[0]],{status:201,headers:{"X-Worker":"yes"}});
    }}"#;
    let data = b"\xff\0\r\n--boundary-fake\r\n";
    let meta = json!({"main_module":"main.js","compatibility_date":"2025-11-11","tags":["test"],
        "bindings":[{"type":"plain_text","name":"TEXT","text":"there"},
        {"type":"json","name":"OPTIONS","json":{"count":5}},
        {"type":"version_metadata","name":"BUILD"},{"type":"secret_text","name":"PASS","text":PRIVATE}]});
    let uploaded = result(form(
        api(&t, Method::PUT, "scripts/hello"),
        "metadata",
        meta,
        &[
            (
                "lib/helper.js",
                "application/javascript+module",
                b"export const greet=s=>'Hello '+s;",
            ),
            ("main.js", "application/javascript+module", src),
            ("data.bin", "application/octet-stream", data),
        ],
    ));
    assert_eq!(uploaded["id"], "hello");
    assert_eq!(get(&t, "scripts?tags=test")[0]["etag"], uploaded["etag"]);
    assert_eq!(get(&t, "scripts/hello/metadata")["entry_point"], "main.js");
    assert_eq!(
        get(&t, "scripts/hello/secrets/PASS"),
        json!({"type":"secret_text","name":"PASS"})
    );
    assert_eq!(
        get(&t, "scripts/hello/settings")["compatibility_date"],
        "2025-11-11"
    );
    let ver = &uploaded["version_id"];
    get(
        &t,
        &format!("scripts/hello/versions/{}", ver.as_str().unwrap()),
    );
    for path in [
        "scripts/hello",
        "scripts/hello/content/v2",
        "services/hello/environments/production/content",
    ] {
        let r = send(api(&t, Method::GET, path), 200);
        assert!(
            r.headers()["content-type"]
                .to_str()
                .unwrap()
                .starts_with("multipart/form-data")
        );
        assert_eq!(r.headers()["cf-entrypoint"], "main.js");
        let body = r.bytes().unwrap();
        assert!(body.windows(data.len()).any(|x| x == data));
        assert!(body.windows(src.len()).any(|x| x == src));
        assert!(!body.windows(PRIVATE.len()).any(|x| x == PRIVATE.as_bytes()));
    }
    t.restart();
    let r = send(
        t.request(Method::POST, &format!("{INVOKE}/sub/path?a=1"))
            .header("x-test", "x")
            .bearer_auth(TOKEN)
            .body("posted"),
        201,
    );
    assert_eq!(r.headers()["x-worker"], "yes");
    assert_eq!(
        r.json::<Value>().unwrap(),
        json!([
            "Hello there",
            5,
            PRIVATE.len(),
            ver,
            "/sub/path",
            "?a=1",
            "POST",
            "posted",
            "x",
            null,
            255
        ])
    );
    send(t.request(Method::GET, &format!("{INVOKE}/fetch")), 403);
    let no_redirect = Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(TIMEOUT)
        .build()
        .unwrap();
    let redirect = send(
        no_redirect.get(format!("{}{INVOKE}/redirect", t.origin)),
        302,
    );
    assert_eq!(redirect.headers()["location"], "http://127.0.0.1:1/denied");
}

fn javascript(req: RequestBuilder, source: &'static str) -> RequestBuilder {
    req.header("content-type", "application/javascript")
        .body(source)
}
const ORIGINAL: &str = "addEventListener('fetch', e=>e.respondWith(new Response('one')))";
const UPDATED: &str = "addEventListener('fetch', e=>e.respondWith(new Response('two')))";
fn run(t: &Twin) -> String {
    send(t.request(Method::GET, INVOKE), 200).text().unwrap()
}

#[test]
fn staged_versions_deployment_rollback_isolation_and_delete() {
    let mut t = Twin::start(&[], &[]);
    let path = format!("{ROOT}/scripts/hello");
    let auth: Value = send(javascript(t.request(Method::PUT, &path), ORIGINAL), 401)
        .json()
        .unwrap();
    assert_eq!(auth["errors"][0]["code"], 10000);
    assert_eq!(get(&t, "scripts"), json!([]));
    let first = result(javascript(api(&t, Method::PUT, "scripts/hello"), ORIGINAL));
    assert_eq!(
        send(api(&t, Method::GET, "scripts/hello"), 200)
            .text()
            .unwrap(),
        ORIGINAL
    );
    let second = result(javascript(
        api(&t, Method::POST, "scripts/hello/versions"),
        UPDATED,
    ));
    assert_eq!(second["number"], 2);
    assert_eq!(
        get(&t, "scripts/hello/versions?per_page=1&page=2")["items"][0]["id"],
        first["version_id"]
    );
    assert_eq!(run(&t), "one");
    let deploy = |t: &Twin, version: &Value, pct: u32| {
        api(t, Method::POST, "scripts/hello/deployments").json(
            &json!({"strategy":"percentage","versions":[{"version_id":version,"percentage":pct}]}),
        )
    };
    send(deploy(&t, &second["id"], 90), 400);
    let d = result(deploy(&t, &second["id"], 100));
    let dpath = format!("scripts/hello/deployments/{}", d["id"].as_str().unwrap());
    assert_eq!(get(&t, &dpath), d);
    send(api(&t, Method::DELETE, &dpath), 409);
    t.restart();
    assert_eq!(run(&t), "two");
    let other = "/client/v4/accounts/other/workers/scripts/hello";
    send(t.request(Method::GET, other).bearer_auth(TOKEN), 404);
    result(javascript(
        t.request(Method::PUT, other).bearer_auth(TOKEN),
        ORIGINAL,
    ));
    assert_eq!(run(&t), "two");
    result(deploy(&t, &first["version_id"], 100));
    assert_eq!(run(&t), "one");
    result(api(&t, Method::DELETE, &dpath));
    assert_eq!(
        get(&t, "scripts/hello/deployments")["deployments"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
    result(api(&t, Method::DELETE, "scripts/hello"));
    send(t.request(Method::GET, INVOKE), 404);
    send(api(&t, Method::GET, "scripts/hello/versions"), 404);
    send(t.request(Method::GET, other).bearer_auth(TOKEN), 200);
}

#[test]
fn secret_changes_settings_and_schedules_are_atomic() {
    let mut t = Twin::start(&[], &[]);
    let source =
        "export default {fetch(r,e){return Response.json([e.TEXT,e.PASS?.length,e.ALT?.length])}}";
    result(
        api(&t, Method::PUT, "scripts/hello")
            .header("content-type", "application/javascript+module")
            .body(source),
    );
    let secret = json!({"name":"PASS","type":"secret_text","text":PRIVATE});
    result(api(&t, Method::PUT, "scripts/hello/secrets").json(&secret));
    let settings = json!({"bindings":[{"type":"plain_text","name":"TEXT","text":"ok"}]});
    result(form(
        api(&t, Method::PATCH, "scripts/hello/settings"),
        "settings",
        settings,
        &[],
    ));
    result(
        api(&t, Method::PATCH, "scripts/hello/script-settings")
            .json(&json!({"tags":["updated"],"logpush":true})),
    );
    assert_eq!(get(&t, "scripts/hello/settings")["tags"][0], "updated");
    let cron = result(
        api(&t, Method::PUT, "scripts/hello/schedules")
            .json(&json!([{"cron":"*/5 * * * *"},{"cron":"0 12 * JAN MON#2"}])),
    );
    send(
        api(&t, Method::PUT, "scripts/hello/schedules").json(&json!([{"cron":"70 * * * *"}])),
        400,
    );
    t.restart();
    assert_eq!(get(&t, "scripts/hello/schedules"), cron);
    assert_eq!(run(&t), json!(["ok", PRIVATE.len(), null]).to_string());
    let bulk = json!({"secrets":{"PASS":null,"ALT":{"type":"secret_text","text":PRIVATE}}});
    result(api(&t, Method::PATCH, "scripts/hello/secrets-bulk").json(&bulk));
    assert_eq!(
        get(&t, "scripts/hello/secrets"),
        json!([{"name":"ALT","type":"secret_text"}])
    );
    assert_eq!(run(&t), json!(["ok", null, PRIVATE.len()]).to_string());
    result(api(&t, Method::DELETE, "scripts/hello/secrets/ALT"));
    assert_eq!(run(&t), json!(["ok", null, null]).to_string());
    assert_eq!(
        result(api(&t, Method::PUT, "scripts/hello/schedules").json(&json!([])))["schedules"],
        json!([])
    );
}

#[test]
fn invalid_upload_does_not_replace_deployed_code() {
    let t = Twin::start(&[], &[]);
    result(javascript(api(&t, Method::PUT, "scripts/hello"), ORIGINAL));
    send(
        javascript(api(&t, Method::PUT, "scripts/hello"), "not valid JS !"),
        400,
    );
    for (name, file) in [
        ("../escape.js", "../escape.js"),
        ("missing.js", "present.js"),
    ] {
        send(
            form(
                api(&t, Method::PUT, "scripts/hello"),
                "metadata",
                json!({"main_module":name}),
                &[(file, "application/javascript+module", b"export default {}")],
            ),
            400,
        );
    }
    let failure: Value = send(
        form(
            api(
                &t,
                Method::POST,
                "scripts/hello/versions?bindings_inherit=strict",
            ),
            "metadata",
            json!({"main_module":"a.js","bindings":[{"type":"inherit","name":"MISSING"}]}),
            &[(
                "a.js",
                "application/javascript+module",
                b"export default {}",
            )],
        ),
        400,
    )
    .json()
    .unwrap();
    assert_eq!(failure["errors"][0]["code"], 10057);
    assert_eq!(
        get(&t, "scripts/hello/versions")["items"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(run(&t), "one");
}

#[test]
fn rejected_changes_keep_secrets_private_and_clean_up_runtime_files() {
    use std::os::unix::fs::PermissionsExt;
    let t = Twin::start(&[], &[]);
    let metadata = json!({"main_module":"main.js","bindings":[
        {"name":"PASS","type":"secret_text","text":PRIVATE},
        {"name":"VAR","type":"plain_text","text":"old"}
    ]});
    let source = b"export default {fetch(r,e){return new Response(e.VAR+e.PASS.length)}}";
    let files = &[(
        "main.js",
        "application/javascript+module",
        source.as_slice(),
    )];
    result(form(
        api(&t, Method::PUT, "scripts/hello"),
        "metadata",
        metadata.clone(),
        files,
    ));
    let patch = json!({"secrets":{"PASS":null,"VAR":{"type":"secret_text","text":PRIVATE}}});
    let failure = send(
        api(&t, Method::PATCH, "scripts/hello/secrets-bulk").json(&patch),
        409,
    );
    assert!(!failure.text().unwrap().contains(PRIVATE));
    let mut invalid = metadata.clone();
    invalid["bindings"][1]["type"] = json!("unsupported");
    let failure = send(
        form(
            api(&t, Method::PUT, "scripts/hello"),
            "metadata",
            invalid,
            files,
        ),
        501,
    );
    assert!(!failure.text().unwrap().contains(PRIVATE));
    let failure = send(
        form(
            api(&t, Method::PUT, "scripts/hello"),
            "metadata",
            metadata,
            &[(
                "main.js",
                "application/javascript+module",
                b"throw new Error('private-canary-123')",
            )],
        ),
        400,
    );
    assert!(!failure.text().unwrap().contains(PRIVATE));
    assert_eq!(run(&t), format!("old{}", PRIVATE.len()));
    assert_eq!(
        get(&t, "scripts/hello/versions")["items"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
    let db = t._dir.path().join("state/workers.sqlite");
    assert_eq!(fs::metadata(db).unwrap().permissions().mode() & 0o077, 0);
    for dir in fs::read_dir(t._dir.path()).unwrap() {
        let path = dir.unwrap().path();
        assert!(!path.join("binding0").exists());
        assert!(!path.join("worker.capnp").exists());
    }
}

#[test]
fn json_versions_merge_env_and_keep_key_material_private() {
    let t = Twin::start(&[], &[]);
    let worker =
        result(api(&t, Method::POST, "workers").json(&json!({"name":"hello","tags":["api"]})));
    let id = worker["id"].as_str().unwrap();
    let source = "export default {async fetch(r,e){return Response.json([e.MSG,e.PASS?.length,e.KEY?.extractable,e.KEY && (await crypto.subtle.sign('HMAC',e.KEY,new Uint8Array([0]))).byteLength])}}";
    let module = json!({"name":"main.js","content_type":"application/javascript+module","content_base64":STANDARD.encode(source)});
    let upload = json!({"modules":[module],"main_module":"main.js","env":{
        "MSG":{"type":"plain_text","text":"old"},
        "PASS":{"type":"secret_text","text":PRIVATE}
    }});
    let versions = format!("workers/{id}/versions");
    let v = result(api(&t, Method::POST, &format!("{versions}?deploy=true")).json(&upload));
    assert_eq!(v["env"]["PASS"], json!({"type":"secret_text"}));
    assert_eq!(
        run(&t),
        json!(["old", PRIVATE.len(), null, null]).to_string()
    );
    let latest = "workers/hello/versions/latest";
    let staged = result(
        api(&t, Method::PATCH, latest)
            .json(&json!({"env":{"MSG":{"type":"plain_text","text":"new"},"PASS":null}})),
    );
    assert_eq!(
        get(&t, &format!("{latest}?include=modules"))["modules"][0],
        module
    );
    assert_eq!(
        staged["env"],
        json!({"MSG":{"type":"plain_text","text":"new"}})
    );
    assert_eq!(
        run(&t),
        json!(["old", PRIVATE.len(), null, null]).to_string()
    );
    result(api(
        &t,
        Method::DELETE,
        &format!("{versions}/{}", staged["id"].as_str().unwrap()),
    ));
    assert_eq!(get(&t, latest)["id"], v["id"]);
    let key = STANDARD.encode(PRIVATE);
    let response = result(api(&t, Method::PUT, "scripts/hello/secrets").json(&json!({
        "name":"KEY","type":"secret_key","format":"raw","key_base64":key,
        "algorithm":{"name":"HMAC","hash":"SHA-256"},"usages":["sign"]
    })));
    assert!(!response.to_string().contains(&key));
    assert!(!get(&t, latest).to_string().contains(&key));
    assert!(!get(&t, "scripts/hello/settings").to_string().contains(&key));
    assert_eq!(
        run(&t),
        json!(["old", PRIVATE.len(), false, 32]).to_string()
    );
    result(api(&t, Method::PATCH, &format!("workers/{id}")).json(&json!({"name":"renamed"})));
    assert_eq!(get(&t, "workers/renamed")["id"], id);
    send(t.request(Method::GET, INVOKE), 404);
    result(api(&t, Method::DELETE, "workers/renamed"));
    assert_eq!(get(&t, "workers"), json!([]));
}

#[test]
fn account_domains_and_zone_routes_are_scoped_and_persistent() {
    let mut t = Twin::start(&[], &[]);
    result(javascript(api(&t, Method::PUT, "scripts/hello"), ORIGINAL));
    result(api(&t, Method::PUT, "subdomain").json(&json!({"subdomain":"tinyflare"})));
    result(api(&t, Method::POST, "scripts/hello/subdomain").json(&json!({"enabled":true})));
    result(
        api(&t, Method::PUT, "account-settings").json(&json!({"default_usage_model":"bundled"})),
    );
    let domain = result(
        api(&t, Method::PUT, "domains")
            .json(&json!({"hostname":"example.test","service":"hello","zone_id":"z"})),
    );
    let routes = "/client/v4/zones/z/workers/routes";
    let route = result(
        t.request(Method::POST, routes)
            .bearer_auth(TOKEN)
            .json(&json!({"pattern":"example.test/*","script":"hello"})),
    );
    let url = format!("{routes}/{}", route["id"].as_str().unwrap());
    t.restart();
    assert_eq!(
        get(&t, "account-settings")["default_usage_model"],
        "bundled"
    );
    assert_eq!(get(&t, "subdomain")["subdomain"], "tinyflare");
    assert_eq!(get(&t, "scripts/hello/subdomain")["enabled"], true);
    assert_eq!(get(&t, "domains?service=hello")[0], domain);
    assert_eq!(
        result(t.request(Method::GET, &url).bearer_auth(TOKEN)),
        route
    );
    assert_eq!(
        result(
            t.request(Method::GET, "/client/v4/zones/other/workers/routes")
                .bearer_auth(TOKEN)
        ),
        json!([])
    );
    result(
        t.request(Method::PUT, &url)
            .bearer_auth(TOKEN)
            .json(&json!({"pattern":"example.test/sub/*"})),
    );
    assert_eq!(
        result(t.request(Method::GET, routes).bearer_auth(TOKEN))[0]["pattern"],
        "example.test/sub/*"
    );
    result(t.request(Method::DELETE, &url).bearer_auth(TOKEN));
    result(api(
        &t,
        Method::DELETE,
        &format!("domains/{}", domain["id"].as_str().unwrap()),
    ));
    assert_eq!(get(&t, "domains"), json!([]));
}

#[test]
fn gradual_deployment_affinity_and_content_only_replacement() {
    let t = Twin::start(&[], &[]);
    let a = result(javascript(api(&t, Method::PUT, "scripts/hello"), ORIGINAL));
    let b = result(javascript(
        api(&t, Method::POST, "scripts/hello/versions"),
        UPDATED,
    ));
    result(api(&t,Method::POST,"scripts/hello/deployments").json(&json!({
        "strategy":"percentage","versions":[{"version_id":a["version_id"],"percentage":50},{"version_id":b["id"],"percentage":50}]
    })));
    for (key, expected) in [("a", "two"), ("b", "one"), ("a", "two")] {
        let text = send(
            t.request(Method::GET, INVOKE)
                .header("cf-workers-version-key", key),
            200,
        )
        .text()
        .unwrap();
        assert_eq!(text, expected);
    }
    result(
        api(&t, Method::PUT, "scripts/hello/secrets")
            .json(&json!({"name":"PASS","type":"secret_text","text":PRIVATE})),
    );
    result(form(
        api(&t, Method::PUT, "scripts/hello/content"),
        "metadata",
        json!({"main_module":"main.js"}),
        &[(
            "main.js",
            "application/javascript+module",
            b"export default {fetch(r,e){return new Response(String(e.PASS.length))}}",
        )],
    ));
    assert_eq!(run(&t), PRIVATE.len().to_string());
}

const SERVICE_TARGET: &[u8] = br#"
    import {WorkerEntrypoint} from "cloudflare:workers";
    export default class extends WorkerEntrypoint {
        async fetch(req) {
            return Response.json([req.url, req.method, await req.text(), req.headers.get("x-call"),
                this.env.BUILD.id, this.env.LABEL, this.env.PASS.length], {
                status: 201, headers: {"x-callee":this.env.LABEL}
            });
        }
        async calculate(n, callback) {
            return [this.env.BUILD.id, String(await callback(n+1n))];
        }
    }
    export class Admin extends WorkerEntrypoint {
        detail() { return [this.env.LABEL, this.env.BUILD.id] }
        fail() { throw new Error("declined") }
    }
"#;

const SERVICE_CALLER: &[u8] = br#"
    export default {
        async fetch(req, env) {
            const response = await env.BACKEND.fetch("https://internal.test/path?a=2", {
                method:"POST", headers:{"x-call":env.LABEL}, body:await req.text()
            });
            const rpc = await env.BACKEND.calculate(41n, n => n * 2n);
            let error;
            try { await env.ADMIN.fail() } catch (e) { error = e.message }
            return Response.json([await response.json(), response.status, response.headers.get("x-callee"),
                rpc, await env.ADMIN.detail(), error, env.PASS ?? null]);
        }
    }
"#;

fn service_upload(req: RequestBuilder, source: &[u8], bindings: Value) -> RequestBuilder {
    form(
        req,
        "metadata",
        json!({"main_module":"main.js","compatibility_date":"2025-11-11","bindings":bindings}),
        &[("main.js", "application/javascript+module", source)],
    )
}

fn service_bindings() -> Value {
    json!([
        {"type":"service","name":"BACKEND","service":"backend"},
        {"type":"service","name":"ADMIN","service":"backend","entrypoint":"Admin","environment":"production"},
        {"type":"plain_text","name":"LABEL","text":"frontend"}
    ])
}

fn backend(req: RequestBuilder, label: &str) -> RequestBuilder {
    service_upload(
        req,
        SERVICE_TARGET,
        json!([
            {"type":"version_metadata","name":"BUILD"},
            {"type":"plain_text","name":"LABEL","text":label},
            {"type":"secret_text","name":"PASS","text":PRIVATE}
        ]),
    )
}

fn traffic(t: &Twin, name: &str, id: &Value) -> RequestBuilder {
    api(t, Method::POST, &format!("scripts/{name}/deployments"))
        .json(&json!({"strategy":"percentage","versions":[{"version_id":id,"percentage":100}]}))
}

fn check_service(t: &Twin, key: &str, id: &Value, label: &str) {
    let resp = send(
        t.request(Method::POST, INVOKE)
            .header("cf-workers-version-key", key)
            .body("request"),
        200,
    );
    assert_eq!(
        resp.json::<Value>().unwrap(),
        json!([
            [
                "https://internal.test/path?a=2",
                "POST",
                "request",
                "frontend",
                id,
                label,
                PRIVATE.len()
            ],
            201,
            label,
            [id, "84"],
            [label, id],
            "declined",
            null
        ])
    );
}

#[test]
fn service_fetch_and_rpc_follow_the_target_split_restart_and_rollback() {
    let mut t = Twin::start(&[], &[]);
    let v1 = result(backend(api(&t, Method::PUT, "scripts/backend"), "blue"))["version_id"].take();
    let caller = result(service_upload(
        api(&t, Method::PUT, "scripts/hello"),
        SERVICE_CALLER,
        service_bindings(),
    ));
    assert_eq!(
        get(&t, "scripts/hello/settings")["bindings"],
        service_bindings()
    );
    assert_eq!(
        get(&t, "workers/backend")["references"]["workers"],
        json!([{"id":caller["tag"],"name":"hello"}])
    );
    check_service(&t, "a", &v1, "blue");
    let v2 = result(backend(
        api(&t, Method::POST, "scripts/backend/versions"),
        "green",
    ))["id"]
        .take();
    check_service(&t, "a", &v1, "blue");
    result(api(&t, Method::POST, "scripts/backend/deployments").json(&json!({
        "strategy":"percentage", "versions":[{"version_id":v1,"percentage":50},{"version_id":v2,"percentage":50}]
    })));
    check_service(&t, "a", &v2, "green");
    check_service(&t, "b", &v1, "blue");
    t.restart();
    check_service(&t, "a", &v2, "green");
    result(traffic(&t, "backend", &v1));
    check_service(&t, "a", &v1, "blue");
    assert_eq!(
        get(&t, "scripts/hello/metadata")["version_id"],
        caller["version_id"]
    );
}

#[test]
fn service_rejects_broken_links_and_preserves_active_callers() {
    let t = Twin::start(&[], &[]);
    let caller = || api(&t, Method::PUT, "scripts/hello");
    let upload = || service_upload(caller(), SERVICE_CALLER, service_bindings());
    result(backend(
        t.request(
            Method::PUT,
            "/client/v4/accounts/other/workers/scripts/backend",
        )
        .bearer_auth(TOKEN),
        "elsewhere",
    ));
    send(upload(), 400);
    let staged = result(backend(
        api(&t, Method::POST, "scripts/backend/versions"),
        "blue",
    ));
    send(upload(), 400);
    result(traffic(&t, "backend", &staged["id"]));
    send(
        service_upload(
            t.request(Method::PUT, &format!("{ROOT}/scripts/hello")),
            SERVICE_CALLER,
            service_bindings(),
        ),
        401,
    );
    let active = result(upload());
    let mut remote = service_bindings();
    remote[0]["remote"] = json!(true);
    send(service_upload(caller(), SERVICE_CALLER, remote), 501);
    for (field, bad, status) in [
        ("entrypoint", "Missing", 400),
        ("entrypoint", "bad\"", 400),
        ("environment", "preview", 501),
        ("service", "", 400),
    ] {
        let mut bindings = service_bindings();
        bindings[1][field] = json!(bad);
        send(service_upload(caller(), SERVICE_CALLER, bindings), status);
    }
    send(api(&t, Method::DELETE, "scripts/backend"), 409);
    send(
        api(&t, Method::PATCH, "workers/backend").json(&json!({"name":"renamed"})),
        409,
    );
    let broken = result(javascript(
        api(&t, Method::POST, "scripts/backend/versions"),
        ORIGINAL,
    ));
    send(traffic(&t, "backend", &broken["id"]), 400);
    check_service(&t, "a", &staged["id"], "blue");
    result(javascript(caller(), ORIGINAL));
    assert_eq!(
        get(&t, "workers/backend")["references"]["workers"],
        json!([])
    );
    result(api(&t, Method::DELETE, "scripts/backend"));
    send(traffic(&t, "hello", &active["version_id"]), 400);
    result(backend(
        api(&t, Method::PUT, "scripts/backend"),
        "replacement",
    ));
    send(traffic(&t, "hello", &active["version_id"]), 409);
    assert_eq!(run(&t), "one");
}

#[test]
fn service_json_patch_links_mutual_workers_with_independent_resource_bindings() {
    let mut t = Twin::start(&["--r2", "SECOND=second"], &[]);
    send(t.s3(Method::PUT, "tinyflare/key").body("left"), 200);
    send(t.s3(Method::PUT, "second/key").body("right"), 200);
    let source = br#"
        import {WorkerEntrypoint} from "cloudflare:workers";
        export default class extends WorkerEntrypoint {
            async read() { return (await this.env.STORE.get("key")).text() }
            async pair() { return [await this.read(), await this.env.PEER.read()] }
            async fetch(req) {
                if (new URL(req.url).pathname === "/pair") return Response.json(await this.pair());
                return this.env.PEER.fetch("https://peer.test/pair");
            }
        }
    "#;
    let left = result(service_upload(
        api(&t, Method::PUT, "scripts/hello"),
        source,
        json!([{"type":"r2_bucket","name":"STORE","bucket_name":"tinyflare"}]),
    ));
    result(service_upload(
        api(&t, Method::PUT, "scripts/backend"),
        source,
        json!([
            {"type":"r2_bucket","name":"STORE","bucket_name":"second"},
            {"type":"service","name":"PEER","service":"hello"}
        ]),
    ));
    let peer = json!({"type":"service","service":"backend"});
    let patch = result(
        api(
            &t,
            Method::PATCH,
            "workers/hello/versions/latest?deploy=true",
        )
        .json(&json!({"env":{"PEER":peer}})),
    );
    assert_eq!(patch["env"]["PEER"], peer);
    assert_eq!(run(&t), r#"["right","left"]"#);
    t.restart();
    assert_eq!(
        send(
            t.request(Method::GET, "/cdn-cgi/local/workers/backend"),
            200
        )
        .json::<Value>()
        .unwrap(),
        json!(["left", "right"])
    );
    result(traffic(&t, "hello", &left["version_id"]));
    result(api(&t, Method::DELETE, "workers/backend"));
}

#[test]
fn service_default_export_is_required_on_either_side_of_a_split() {
    let t = Twin::start(&[], &[]);
    let named = result(service_upload(
        api(&t, Method::PUT, "scripts/backend"),
        br#"import {WorkerEntrypoint} from "cloudflare:workers";
            export class Named extends WorkerEntrypoint { quote(){return 1} }"#,
        json!([]),
    ))["version_id"]
        .take();
    let valid = result(service_upload(
        api(&t, Method::POST, "scripts/backend/versions"),
        br#"const handler = {fetch(){return new Response("ok")}}; export {handler as default}"#,
        json!([]),
    ))["id"]
        .take();
    let caller = || {
        service_upload(
            api(&t, Method::PUT, "scripts/hello"),
            br#"export default {fetch(r,e){return e.PEER.fetch(r)}}"#,
            json!([{"name":"PEER","service":"backend","type":"service"}]),
        )
    };
    let split = || {
        api(&t, Method::POST, "scripts/backend/deployments").json(&json!({
            "strategy":"percentage", "versions":[{"version_id":valid,"percentage":50},{"version_id":named,"percentage":50}]
        }))
    };
    send(caller(), 400);
    result(split());
    send(caller(), 400);
    result(traffic(&t, "backend", &valid));
    result(caller());
    send(split(), 400);
    send(traffic(&t, "backend", &named), 400);
    assert_eq!(get(&t, "scripts/backend/metadata")["version_id"], valid);
    assert_eq!(run(&t), "ok");
}

#[test]
fn service_named_only_rpc_requires_the_export_on_both_target_versions() {
    let t = Twin::start(&[], &[]);
    let v1 = result(service_upload(
        api(&t, Method::PUT, "scripts/backend"),
        br#"import {WorkerEntrypoint} from "cloudflare:workers";
            export class Greeting extends WorkerEntrypoint {
                hello() { return "hola" }
            }"#,
        json!([]),
    ));
    let v2 = result(service_upload(
        api(&t, Method::POST, "scripts/backend/versions"),
        br#"export default { fetch() { return new Response("no RPC") } }"#,
        json!([]),
    ));
    let upload = || {
        service_upload(
        api(&t, Method::PUT, "scripts/hello"),
        br#"export default { async fetch(r,e) { return new Response(await e.GREETER.hello()) } }"#,
        json!([{"name":"GREETER","type":"service","service":"backend","entrypoint":"Greeting"}]),
    )
    };
    let split = || {
        api(&t, Method::POST, "scripts/backend/deployments").json(&json!({
        "strategy":"percentage", "versions":[{"version_id":v1["version_id"],"percentage":50},{"version_id":v2["id"],"percentage":50}]
    }))
    };
    result(split());
    send(upload(), 400);
    result(traffic(&t, "backend", &v1["version_id"]));
    result(upload());
    send(split(), 400);
    assert_eq!(run(&t), "hola");
}
