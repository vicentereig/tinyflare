use super::*;

const SCRIPT: &str = "/client/v4/accounts/local/workers/scripts/site";
const UPLOAD: &str = "/client/v4/accounts/local/workers/assets/upload?base64=true";
const INVOKE: &str = "/cdn-cgi/local/workers/site";
// Independent BLAKE3 fixtures for Wrangler's base64 + extension input.
const A: &str = "44be1d1ce43c4babe2b90c774ffa5d36";
const B: &str = "ae721d3bb14101f71d6cc3e032665d87";
const C: &str = "bc88d1b19523ba52d6a2959dd93cf9c8";
const HTML: &str = "text/html; charset=utf-8";

fn result(req: RequestBuilder, status: u16) -> Value {
    let response: Value = send(req, status).json().unwrap();
    assert_eq!(response["success"], true);
    response["result"].clone()
}

fn session(t: &Twin, manifest: &Value) -> RequestBuilder {
    t.request(Method::POST, &format!("{SCRIPT}/assets-upload-session"))
        .bearer_auth(TOKEN)
        .json(&json!({"manifest":manifest}))
}

fn form(req: RequestBuilder, parts: &[(&str, &str, &str)]) -> RequestBuilder {
    let mut body = String::new();
    for (name, mime, content) in parts {
        body.push_str(&format!("--chunk\r\nContent-Disposition: form-data; name=\"{name}\"; filename=\"{name}\"\r\nContent-Type: {mime}\r\n\r\n{content}\r\n"));
    }
    body.push_str("--chunk--\r\n");
    req.header("content-type", "multipart/form-data; boundary=\"chunk\"")
        .body(body)
}

fn upload(t: &Twin, token: &str, parts: &[(&str, &str, &str)]) -> RequestBuilder {
    form(t.request(Method::POST, UPLOAD).bearer_auth(token), parts)
}

fn script(t: &Twin, path: &str, jwt: &str, options: Value) -> RequestBuilder {
    let method = if path.ends_with("/versions") {
        Method::POST
    } else {
        Method::PUT
    };
    let meta = json!({"main_module":"app.js","compatibility_date":"2025-05-01",
        "bindings":[{"type":"assets","name":"ASSETS"}],
        "assets":{"jwt":jwt,"config":options}});
    let src = r#"export default {async fetch(r,env) {
        if (r.headers.has('x-fetch-asset')) {
            const asset = await env.ASSETS.fetch(r);
            const out = new Response(asset.body,asset);
            out.headers.set('x-via-binding','yes');
            return out;
        }
        return new Response('dynamic');
    }}"#;
    form(
        t.request(method, path).bearer_auth(TOKEN),
        &[
            ("metadata", "application/json", &meta.to_string()),
            ("app.js", "application/javascript+module", src),
        ],
    )
}

fn get(t: &Twin, path: &str) -> RequestBuilder {
    t.request(Method::GET, &format!("{INVOKE}{path}"))
}

fn deploy(t: &Twin, id: &Value) {
    assert!(id.is_string());
    result(
        t.request(Method::POST, &format!("{SCRIPT}/deployments"))
            .bearer_auth(TOKEN)
            .json(
                &json!({"strategy":"percentage","versions":[{"version_id":id,"percentage":100}]}),
            ),
        200,
    );
}

#[test]
fn scoped_upload_is_atomic_resumable_and_idempotent() {
    let mut t = Twin::start(&[], &[]);
    let manifest = json!({"/index.html":{"hash":A,"size":4},"/again.html":{"hash":A,"size":4},
        "/bytes":{"hash":B,"size":3}});
    send(
        t.request(Method::POST, &format!("{SCRIPT}/assets-upload-session"))
            .json(&json!({"manifest":manifest})),
        401,
    );
    for invalid in [
        json!({"x":{"hash":A,"size":1}}),
        json!({"/../x":{"hash":A,"size":1}}),
        json!({"/x":{"hash":A,"size":-1}}),
        json!({"/x":{"hash":"bad","size":1}}),
        json!({"/x":{"hash":A,"size":26_214_401}}),
        json!({"/x":{"hash":A,"size":1},"/y":{"hash":A,"size":2}}),
    ] {
        send(session(&t, &invalid), 400);
    }
    let started = result(session(&t, &manifest), 200);
    assert_eq!(started["buckets"], json!([[A, B]]));
    let token = started["jwt"].as_str().unwrap();
    let first = (A, HTML, "aG9tZQ==");
    let last = (B, "application/null", "AP+A");
    send(upload(&t, TOKEN, &[first]), 401);
    send(
        form(
            t.request(Method::POST, &UPLOAD.replace("local", "other"))
                .bearer_auth(token),
            &[first],
        ),
        401,
    );
    send(
        form(
            t.request(Method::POST, &UPLOAD.replace("true", "false"))
                .bearer_auth(token),
            &[first],
        ),
        400,
    );
    send(upload(&t, token, &[first, first]), 400);
    send(upload(&t, token, &[first, (C, HTML, "AA==")]), 400);
    send(upload(&t, token, &[first, (B, HTML, "!!!!")]), 400);
    send(upload(&t, token, &[(B, HTML, "AA==")]), 400);
    // Correct length and valid base64, wrong bytes. Neither part may be reused.
    send(upload(&t, token, &[first, (B, HTML, "YWJj")]), 400);
    assert_eq!(
        result(session(&t, &manifest), 200)["buckets"],
        json!([[A, B]])
    );
    assert_eq!(result(upload(&t, token, &[first]), 202), json!({}));
    send(script(&t, SCRIPT, token, json!({})), 400);
    t.restart();
    assert_eq!(result(session(&t, &manifest), 200)["buckets"], json!([[B]]));
    let complete = result(upload(&t, token, &[last]), 201);
    let jwt = complete["jwt"].as_str().unwrap();
    assert_ne!(jwt, token);
    assert_eq!(result(upload(&t, token, &[last]), 201), complete);
    send(upload(&t, token, &[(A, HTML, "b29wcw==")]), 409);
    send(upload(&t, token, &[(A, "text/plain", "aG9tZQ==")]), 409);
    send(upload(&t, jwt, &[last]), 401);
    send(
        session(&t, &json!({"/changed.txt":{"hash":A,"size":4}})),
        400,
    );
    send(
        script(&t, &SCRIPT.replace("site", "another"), jwt, json!({})),
        400,
    );
    send(
        script(&t, &SCRIPT.replace("local", "other"), jwt, json!({})),
        400,
    );
    send(script(&t, SCRIPT, &format!("{jwt}x"), json!({})), 400);
    let version = result(script(&t, SCRIPT, jwt, json!({})), 200);
    assert_eq!(version["has_assets"], true);
    assert!(!version.to_string().contains(jwt));
    for suffix in ["/settings", "/versions/latest", "/metadata"] {
        let data = result(
            t.request(Method::GET, &format!("{SCRIPT}{suffix}"))
                .bearer_auth(TOKEN),
            200,
        );
        assert!(!data.to_string().contains(jwt));
    }
    let res = send(get(&t, "/bytes"), 200);
    assert!(!res.headers().contains_key("content-type"));
    assert_eq!(res.bytes().unwrap().as_ref(), b"\x00\xff\x80");
    assert_eq!(send(get(&t, "/again"), 200).text().unwrap(), "home");
    assert_eq!(result(session(&t, &manifest), 200)["buckets"], json!([]));
}

fn local_hash(data: &str) -> String {
    hex::encode(&Sha256::digest(data)[..16])
}

fn publish_assets(t: &Twin, files: &[(&str, &str)]) -> String {
    let mut manifest = json!({});
    let mut parts = vec![];
    for &(path, data) in files {
        let hash = local_hash(data);
        manifest[path] = json!({"hash":hash,"size":data.len()});
        parts.push((hash, HTML, STANDARD.encode(data)));
    }
    let started = result(session(t, &manifest), 200);
    let token = started["jwt"].as_str().unwrap();
    if started["buckets"] == json!([]) {
        return token.to_owned();
    }
    let parts: Vec<_> = parts
        .iter()
        .map(|(h, m, d)| (h.as_str(), *m, d.as_str()))
        .collect();
    result(upload(t, token, &parts), 201)["jwt"]
        .as_str()
        .unwrap()
        .to_owned()
}

#[test]
fn json_rule_modules_round_trip_and_expire_only_for_new_publications() {
    let mut t = Twin::start(&[], &[]);
    let freeze = |t: &Twin, offset: u64| {
        send(
            t.request(Method::PUT, "/cdn-cgi/local/clock")
                .bearer_auth(TOKEN)
                .json(&json!({"time_ms":t.now + offset})),
            200,
        );
    };
    freeze(&t, 0);
    let workers = "/client/v4/accounts/local/workers/workers";
    let versions = format!("{workers}/site/versions");
    let create = result(
        t.request(Method::POST, workers)
            .bearer_auth(TOKEN)
            .json(&json!({"name":"site"})),
        200,
    );
    assert_eq!(
        chrono::DateTime::parse_from_rfc3339(create["created_on"].as_str().unwrap())
            .unwrap()
            .timestamp_millis(),
        t.now as i64
    );
    let pending = result(
        session(&t, &json!({"/index.html":{"hash":A,"size":4}})),
        200,
    );
    let jwt = publish_assets(&t, &[("/index.html", "edition")]);
    let module = |name: &str, data: &[u8]| {
        json!({"name":name,"content_type":"text/plain",
        "content_base64":STANDARD.encode(data)})
    };
    let headers = module("_headers", b"/*\n  X-Rule: one");
    let redirects = module("_redirects", b"/today / 200");
    let upload_version = |t: &Twin, files: Value, config: Value| {
        t.request(Method::POST, &format!("{versions}?deploy=true"))
            .bearer_auth(TOKEN)
            .json(&json!({"assets":{"jwt":jwt,"config":config},"modules":files}))
    };
    let files = json!([headers, redirects]);
    let v = result(upload_version(&t, files.clone(), json!({})), 200);
    assert!(v["assets"].get("jwt").is_none());
    assert_eq!(send(get(&t, "/today"), 200).headers()["x-rule"], "one");
    for path in ["/_headers", "/_redirects"] {
        send(get(&t, path), 404);
    }
    let mut wrong_mime = headers.clone();
    wrong_mime["content_type"] = json!("application/javascript");
    for bad in [
        json!([headers, headers]),
        json!([wrong_mime]),
        json!([module("_headers", &[0xff])]),
    ] {
        send(upload_version(&t, bad, json!({})), 400);
    }
    send(
        upload_version(&t, files.clone(), json!({"_headers":"conflict"})),
        400,
    );
    t.restart();
    let stored = result(
        t.request(Method::GET, &format!("{versions}/latest?include=modules"))
            .bearer_auth(TOKEN),
        200,
    );
    assert_eq!(stored["id"], v["id"]);
    assert_eq!(stored["modules"], files);
    assert!(stored.get("main_module").is_none());
    freeze(&t, 3_600_000);
    send(
        upload(
            &t,
            pending["jwt"].as_str().unwrap(),
            &[(A, HTML, "aG9tZQ==")],
        ),
        401,
    );
    send(upload_version(&t, files, json!({})), 400);
    assert_eq!(send(get(&t, "/today"), 200).text().unwrap(), "edition");
    result(
        t.request(Method::PATCH, &format!("{versions}/latest?deploy=true"))
            .bearer_auth(TOKEN)
            .json(&json!({"modules":[module("_headers",b"/*\n  X-Rule: two")]})),
        200,
    );
    assert_eq!(send(get(&t, "/"), 200).headers()["x-rule"], "two");
    send(get(&t, "/today"), 404);
}

#[test]
fn staged_assets_restart_rollback_and_conditional_cache() {
    let mut t = Twin::start(&[], &[]);
    let jwt = publish_assets(&t, &[("/index.html", "first"), ("/old.html", "old")]);
    let first = result(script(&t, SCRIPT, &jwt, json!({})), 200);
    let res = send(get(&t, "/?v=1"), 200);
    let etag = res.headers()["etag"].to_str().unwrap().to_owned();
    assert_eq!(etag, format!("\"{}\"", local_hash("first")));
    assert_eq!(res.headers()["cf-cache-status"], "MISS");
    assert_eq!(res.headers()["content-type"], HTML);
    assert_eq!(
        res.headers()["cache-control"],
        "public, max-age=0, must-revalidate"
    );
    assert_eq!(res.text().unwrap(), "first");
    let head = send(t.request(Method::HEAD, &format!("{INVOKE}/")), 200);
    assert_eq!(head.headers()["cf-cache-status"], "HIT");
    assert_eq!(head.headers()["content-length"], "5");
    assert!(head.bytes().unwrap().is_empty());
    let fresh = send(
        get(&t, "/").header("if-none-match", format!("\"other\", W/{etag}")),
        304,
    );
    assert_eq!(fresh.headers()["etag"], etag);
    assert!(fresh.bytes().unwrap().is_empty());
    for req in [
        get(&t, "/").bearer_auth("viewer"),
        get(&t, "/").header("range", "bytes=1-3"),
    ] {
        let res = send(req, 200);
        assert!(!res.headers().contains_key("cache-control"));
        assert!(!res.headers().contains_key("content-range"));
        assert_eq!(res.text().unwrap(), "first");
    }
    let next = publish_assets(&t, &[("/index.html", "second")]);
    for options in [
        json!({"html_handling":"maybe"}),
        json!({"run_worker_first":["!/private"]}),
        json!({"not_found_handling":true}),
        json!({"base_path":"../"}),
    ] {
        send(script(&t, SCRIPT, &next, options), 400);
    }
    let second = result(
        script(&t, &format!("{SCRIPT}/versions"), &next, json!({})),
        200,
    );
    assert_eq!(send(get(&t, "/"), 200).text().unwrap(), "first");
    deploy(&t, &second["id"]);
    let res = send(get(&t, "/").header("if-none-match", &etag), 200);
    assert_ne!(res.headers()["etag"], etag);
    assert_eq!(res.text().unwrap(), "second");
    assert_eq!(send(get(&t, "/old"), 200).text().unwrap(), "dynamic");
    t.server = None;
    // Simulate time passing while stopped, without a one-hour wall-clock wait.
    let db = rusqlite::Connection::open(t._dir.path().join("state/workers.sqlite")).unwrap();
    db.execute(
        "UPDATE asset_sessions SET upload_until=0, complete_until=0",
        [],
    )
    .unwrap();
    drop(db);
    t.restart();
    send(script(&t, SCRIPT, &next, json!({})), 400);
    assert_eq!(send(get(&t, "/"), 200).text().unwrap(), "second");
    deploy(&t, &first["version_id"]);
    assert_eq!(send(get(&t, "/"), 200).text().unwrap(), "first");
    assert_eq!(send(get(&t, "/old"), 200).text().unwrap(), "old");
    let retry = publish_assets(&t, &[("/index.html", "second")]);
    result(script(&t, SCRIPT, &retry, json!({})), 200);
    assert_eq!(send(get(&t, "/"), 200).text().unwrap(), "second");
}

fn redirect(t: &Twin, path: &str, destination: &str) {
    expect_redirect(t, path, 307, destination);
}

#[test]
fn mounted_html_canonicalization_and_navigation_fallbacks() {
    let t = Twin::start(&[], &[]);
    let jwt = publish_assets(
        &t,
        &[
            ("/index.html", "home"),
            ("/café.html", "coffee"),
            ("/faq/index.html", "faq"),
        ],
    );
    let publish = |html: &str| {
        let options = json!({"html_handling":html,"not_found_handling":"single-page-application","base_path":"/docs"});
        result(script(&t, SCRIPT, &jwt, options), 200);
    };
    publish("auto-trailing-slash");
    redirect(&t, "/docs", "/docs/");
    redirect(&t, "/docs/faq?ref=hello", "/docs/faq/?ref=hello");
    redirect(&t, "/docs/caf%C3%A9.html", "/docs/caf%C3%A9");
    for (path, expected) in [
        ("/docs/", "home"),
        ("/docs/faq/", "faq"),
        ("/docs/caf%C3%A9", "coffee"),
        ("/docs/FAQ/", "dynamic"),
        ("/faq/", "dynamic"),
        ("/docs/missing", "dynamic"),
    ] {
        assert_eq!(send(get(&t, path), 200).text().unwrap(), expected);
    }
    for (path, expected) in [("/docs/missing", "home"), ("/docstring", "dynamic")] {
        assert_eq!(
            send(get(&t, path).header("sec-fetch-mode", "navigate"), 200)
                .text()
                .unwrap(),
            expected
        );
    }
    publish("drop-trailing-slash");
    redirect(&t, "/docs/faq/", "/docs/faq");
    assert_eq!(send(get(&t, "/docs/faq"), 200).text().unwrap(), "faq");
    publish("force-trailing-slash");
    redirect(&t, "/docs/caf%C3%A9", "/docs/caf%C3%A9/");
    assert_eq!(
        send(get(&t, "/docs/caf%C3%A9/"), 200).text().unwrap(),
        "coffee"
    );
    publish("none");
    assert_eq!(send(get(&t, "/docs/faq"), 200).text().unwrap(), "dynamic");
    assert_eq!(
        send(get(&t, "/docs/faq/index.html"), 200).text().unwrap(),
        "faq"
    );
}

#[test]
fn worker_first_exclusions_and_real_assets_binding() {
    let t = Twin::start(&[], &[]);
    let jwt = publish_assets(
        &t,
        &[
            ("/private/a.txt", "private"),
            ("/private/files/b.txt", "public"),
            ("/private/404.html", "missing"),
        ],
    );
    let options = json!({"run_worker_first":["!/private/files/*","/private/*"],"not_found_handling":"404-page"});
    result(script(&t, SCRIPT, &jwt, options), 200);
    assert_eq!(
        send(get(&t, "/private/a.txt"), 200).text().unwrap(),
        "dynamic"
    );
    assert_eq!(
        send(get(&t, "/private/files/b.txt"), 200).text().unwrap(),
        "public"
    );
    let asset = send(get(&t, "/private/a.txt").header("x-fetch-asset", "1"), 200);
    assert_eq!(asset.headers()["x-via-binding"], "yes");
    assert_eq!(asset.text().unwrap(), "private");
    let fallback = send(
        get(&t, "/private/deep/missing").header("x-fetch-asset", "1"),
        404,
    );
    assert_eq!(fallback.headers()["x-via-binding"], "yes");
    assert_eq!(fallback.text().unwrap(), "missing");
    result(
        script(&t, SCRIPT, &jwt, json!({"run_worker_first":true})),
        200,
    );
    assert_eq!(
        send(get(&t, "/private/files/b.txt"), 200).text().unwrap(),
        "dynamic"
    );
    send(get(&t, "/missing").header("x-fetch-asset", "1"), 404);
    send(
        t.request(Method::POST, &format!("{INVOKE}/private/a.txt"))
            .header("x-fetch-asset", "1"),
        405,
    );
}

#[test]
fn assets_only_domain_reuses_blobs_without_inheriting_other_paths() {
    let t = Twin::start(&[], &[]);
    let initial = publish_assets(&t, &[("/index.html", "first"), ("/unchanged", "reused")]);
    let publish = |jwt: &str| {
        let metadata = json!({"assets":{"jwt":jwt,"config":{"not_found_handling":"404-page"}}});
        result(
            form(
                t.request(Method::PUT, SCRIPT).bearer_auth(TOKEN),
                &[("metadata", "application/json", &metadata.to_string())],
            ),
            200,
        )
    };
    publish(&initial);
    result(
        t.request(Method::PUT, "/client/v4/accounts/local/workers/domains")
            .bearer_auth(TOKEN)
            .json(&json!({"hostname":"static.example.test","service":"site","zone_id":"z"})),
        200,
    );
    let read = |path: &str| {
        t.request(Method::GET, path)
            .header("host", "static.example.test")
    };
    let manifest =
        json!({"/renamed":{"hash":local_hash("reused"),"size":6},"/404.html":{"hash":C,"size":0}});
    let registered = result(session(&t, &manifest), 200);
    assert_eq!(registered["buckets"], json!([[C]]));
    let token = registered["jwt"].as_str().unwrap();
    send(upload(&t, token, &[(C, HTML, "AA==")]), 400);
    assert_eq!(send(read("/"), 200).text().unwrap(), "first");
    let complete = result(upload(&t, token, &[(C, HTML, "")]), 201);
    publish(complete["jwt"].as_str().unwrap());
    assert_eq!(send(read("/renamed"), 200).text().unwrap(), "reused");
    send(read("/unchanged"), 404);
    let missing = send(read("/").header("sec-fetch-mode", "navigate"), 404);
    assert_eq!(missing.headers()["etag"], format!("\"{C}\""));
    assert!(missing.bytes().unwrap().is_empty());
}

#[test]
fn buckets_upload_out_of_order_and_expired_credentials_require_a_new_session() {
    let mut t = Twin::start(&[], &[]);
    let mut manifest = json!({});
    let mut payloads = std::collections::BTreeMap::new();
    for i in 0..513 {
        let data = format!("item{i}");
        let hash = local_hash(&data);
        manifest[format!("/items/{i}")] = json!({"hash":hash,"size":data.len()});
        payloads.insert(hash, STANDARD.encode(&data));
    }
    let started = result(session(&t, &manifest), 200);
    let expired = started["jwt"].as_str().unwrap();
    let buckets = started["buckets"].as_array().unwrap();
    assert_eq!(buckets.len(), 2);
    let tail = buckets[1][0].as_str().unwrap();
    let payload = (tail, "text/plain", payloads[tail].as_str());
    result(upload(&t, expired, &[payload]), 202);
    t.server = None;
    let db = rusqlite::Connection::open(t._dir.path().join("state/workers.sqlite")).unwrap();
    assert_eq!(
        db.execute(
            "UPDATE asset_sessions SET upload_until=0 WHERE upload=?",
            [expired]
        )
        .unwrap(),
        1
    );
    drop(db);
    t.restart();
    send(upload(&t, expired, &[payload]), 401);
    let resumed = result(session(&t, &manifest), 200);
    assert_eq!(resumed["buckets"], json!([buckets[0]]));
    let parts: Vec<_> = buckets[0]
        .as_array()
        .unwrap()
        .iter()
        .map(|hash| {
            let h = hash.as_str().unwrap();
            (h, "text/plain", payloads[h].as_str())
        })
        .collect();
    let complete = result(upload(&t, resumed["jwt"].as_str().unwrap(), &parts), 201);
    result(
        script(&t, SCRIPT, complete["jwt"].as_str().unwrap(), json!({})),
        200,
    );
    assert_eq!(send(get(&t, "/items/0"), 200).text().unwrap(), "item0");
    assert_eq!(send(get(&t, "/items/99"), 200).text().unwrap(), "item99");
}

#[test]
fn assets_only_fallback_and_keep_assets_survive_upload_token_expiration() {
    let mut t = Twin::start(&[], &[]);
    let jwt = publish_assets(&t, &[("/index.html", "first")]);
    let meta =
        json!({"assets":{"jwt":jwt,"config":{"not_found_handling":"single-page-application"}}});
    result(
        form(
            t.request(Method::PUT, SCRIPT).bearer_auth(TOKEN),
            &[("metadata", "application/json", &meta.to_string())],
        ),
        200,
    );
    assert_eq!(
        send(get(&t, "/no-navigation-header"), 200).text().unwrap(),
        "first"
    );
    t.server = None;
    let db = rusqlite::Connection::open(t._dir.path().join("state/workers.sqlite")).unwrap();
    db.execute("UPDATE asset_sessions SET complete_until=0", [])
        .unwrap();
    drop(db);
    t.restart();
    let update = |metadata: Value| {
        form(
            t.request(Method::PUT, SCRIPT).bearer_auth(TOKEN),
            &[
                ("metadata", "application/json", &metadata.to_string()),
                (
                    "app.js",
                    "application/javascript+module",
                    "export default {fetch(){return new Response('fresh')}}",
                ),
            ],
        )
    };
    send(
        update(json!({"main_module":"app.js","keep_assets":true,"assets":{"jwt":jwt}})),
        400,
    );
    assert_eq!(send(get(&t, "/"), 200).text().unwrap(), "first");
    let v = result(
        update(json!({"main_module":"app.js","keep_assets":true})),
        200,
    );
    assert_eq!(v["has_assets"], true);
    assert_eq!(send(get(&t, "/"), 200).text().unwrap(), "first");
    assert_eq!(send(get(&t, "/worker"), 200).text().unwrap(), "fresh");
}

#[test]
fn wrangler_hash_covers_extension_binary_and_chunk_boundaries() {
    let mut t = Twin::start(&[], &[]);
    // Generated independently using the Python blake3 package, with Wrangler's
    // standard base64 text followed by the case-sensitive final extension.
    let chunk = "8c4a611d9382e731979ce784ca695df2";
    let multi = "ec6bdb40518fc6f654ae60b5060dbe0a";
    let empty = "af1349b9f5f9a1a6a0404dea36dcc949";
    let manifest = json!({
        "/full.html":{"hash":chunk,"size":765},
        "/nested/asset.v1.TXT":{"hash":multi,"size":4000},
        "/.empty":{"hash":empty,"size":0}
    });
    let text = STANDARD.encode("x".repeat(4000));
    let binary = STANDARD.encode("x".repeat(765));
    let parts = [
        (chunk, HTML, binary.as_str()),
        (multi, "text/plain", text.as_str()),
        (empty, "application/null", ""),
    ];
    let mut mixed = manifest.clone();
    mixed["/wrong.txt"] = mixed["/nested/asset.v1.TXT"].clone();
    let bad = result(session(&t, &mixed), 200);
    send(upload(&t, bad["jwt"].as_str().unwrap(), &parts), 400);
    let started = result(session(&t, &manifest), 200);
    assert_eq!(started["buckets"][0].as_array().unwrap().len(), 3);
    let done = result(upload(&t, started["jwt"].as_str().unwrap(), &parts), 201);
    result(
        script(&t, SCRIPT, done["jwt"].as_str().unwrap(), json!({})),
        200,
    );
    t.restart();
    assert_eq!(
        send(get(&t, "/nested/asset.v1.TXT"), 200).text().unwrap(),
        "x".repeat(4000)
    );
    assert_eq!(send(get(&t, "/full"), 200).text().unwrap(), "x".repeat(765));
    assert!(send(get(&t, "/.empty"), 200).bytes().unwrap().is_empty());
    assert_eq!(result(session(&t, &manifest), 200)["buckets"], json!([]));
    send(session(&t, &mixed), 400);
    for path in ["/_headers", "/_redirects"] {
        send(session(&t, &json!({(path):{"hash":empty,"size":0}})), 400);
    }
}

fn expect_redirect(t: &Twin, path: &str, status: u16, destination: &str) {
    let client = Client::builder()
        .no_proxy()
        .redirect(reqwest::redirect::Policy::none())
        .timeout(TIMEOUT)
        .build()
        .unwrap();
    let response = send(client.get(format!("{}{INVOKE}{path}", t.origin)), status);
    assert_eq!(response.headers()["location"], destination);
    assert!(!response.headers().contains_key("x-site"));
    assert!(response.bytes().unwrap().is_empty());
}

#[test]
fn redirect_priority_and_single_rewrite_within_mount() {
    let t = Twin::start(&[], &[]);
    let jwt = publish_assets(
        &t,
        &[
            ("/page.html", "asset"),
            ("/other", "other"),
            ("/private", "private"),
        ],
    );
    let options = json!({
        "base_path":"/docs/",
        "run_worker_first":["/docs/private"],
        "_headers":"/*\n  X-Site: original :splat\n/docs/page\n  X-Target: yes",
        "_redirects":r#"
# Authored redirects are public paths.
/docs/page.html /manual 301
/docs/page.html /duplicate
/docs/from /docs/page 200
/docs/page /docs/other 200
/docs/escape /other 200
/docs/unknown /docs/missing 200
/docs/private /docs/page 308
/outside /no
/docs/external https://example.invalid/bad 200
/docs/invalid /ignored 404
/docs/path /target#section # inline
/docs/products/:id/:item /search?q=:item&n=:id#results 303
/docs/archive/* https://example.invalid/new/:splat 308
/docs/archive/later /ignored
/docs/:bad/:bad /ignored
/docs/broken/*/* /ignored
/docs/move/:slug /new/:slug 307
"#
    });
    result(script(&t, SCRIPT, &jwt, options), 200);
    expect_redirect(&t, "/docs/page.html?old=1", 301, "/manual?old=1");
    expect_redirect(&t, "/docs/path?src=1", 302, "/target?src=1#section");
    expect_redirect(
        &t,
        "/docs/products/42/tea?old=1",
        303,
        "/search?q=tea&n=42#results",
    );
    expect_redirect(
        &t,
        "/docs/archive/a/b?ref=2",
        308,
        "https://example.invalid/new/a/b?ref=2",
    );
    expect_redirect(
        &t,
        "/docs/archive/later",
        308,
        "https://example.invalid/new/later",
    );
    expect_redirect(&t, "/docs/move/caf%C3%A9", 307, "/new/caf%C3%A9");
    let from = send(get(&t, "/docs/from"), 200);
    assert_eq!(from.headers()["x-site"], "original docs/from");
    assert!(!from.headers().contains_key("x-target"));
    assert_eq!(from.text().unwrap(), "asset");
    assert_eq!(send(get(&t, "/docs/page"), 200).text().unwrap(), "other");
    for path in ["/docs/escape", "/docs/unknown"] {
        send(get(&t, path), 404);
    }
    for path in [
        "/docs/external",
        "/docs/private",
        "/outside",
        "/docs/invalid",
        "/docs/move/a/b",
        "/docs/broken/a/b",
    ] {
        let response = send(get(&t, path), 200);
        assert!(!response.headers().contains_key("x-site"));
        assert_eq!(response.text().unwrap(), "dynamic");
    }
}

#[test]
fn ordered_headers_follow_the_version_across_restart_and_rollback() {
    let mut t = Twin::start(&[], &[]);
    let jwt = publish_assets(
        &t,
        &[
            ("/public/one.txt", "one"),
            ("/private/two.txt", "two"),
            ("/404.html", "missing"),
        ],
    );
    let first = result(
        script(
            &t,
            SCRIPT,
            &jwt,
            json!({
                "run_worker_first":["/private/*"],
                "not_found_handling":"404-page",
                "_headers":r#"
# Default asset headers
/*
  X-Site: old
  X-Chain: one
  x-chain: two
  Cache-Control: private
  X-Remove: yes
  ! CF-Cache-Status
/public/:file
  ! x-remove
  ! Cache-Control
  cache-control: no-store
  X-Chain: :file
  Content-Type: text/custom
  Content-Length: 888
https://:tenant.example.test/public/*
  X-Owner: :tenant/:splat
https://app.example.test:9000/public/*
  X-Bad: port
/public/*/*
  X-Bad: invalid
"#,
                "_redirects":"/go /old"
            }),
        ),
        200,
    );
    let check_old = |t: &Twin| {
        let response = send(
            get(t, "/public/one.txt?x=3").header("host", "app.example.test:9000"),
            200,
        );
        assert_eq!(response.headers()["x-site"], "old");
        assert_eq!(response.headers()["x-owner"], "app/one.txt");
        assert_eq!(response.headers()["content-type"], "text/custom");
        assert_eq!(response.headers()["x-chain"], "one, two, one.txt");
        assert_eq!(response.headers()["cache-control"], "no-store");
        assert_eq!(response.headers()["content-length"], "3");
        for name in ["x-remove", "x-bad", "cf-cache-status"] {
            assert!(!response.headers().contains_key(name));
        }
        let etag = response.headers()["etag"].clone();
        assert_eq!(response.text().unwrap(), "one");
        let fresh = send(get(t, "/public/one.txt").header("if-none-match", etag), 304);
        assert_eq!(fresh.headers()["cache-control"], "no-store");
        assert!(!fresh.headers().contains_key("x-owner"));
        let head = send(
            t.request(Method::HEAD, &format!("{INVOKE}/public/one.txt")),
            200,
        );
        assert_eq!(head.headers()["x-site"], "old");
        assert!(head.bytes().unwrap().is_empty());
        expect_redirect(t, "/go", 302, "/old");
    };
    check_old(&t);
    let fallback = send(get(&t, "/missing"), 404);
    assert_eq!(fallback.headers()["x-site"], "old");
    assert_eq!(fallback.text().unwrap(), "missing");
    let worker = send(get(&t, "/private/two.txt"), 200);
    assert!(!worker.headers().contains_key("x-site"));
    assert_eq!(worker.text().unwrap(), "dynamic");
    let bound = send(
        get(&t, "/private/two.txt").header("x-fetch-asset", "1"),
        200,
    );
    assert_eq!(bound.headers()["x-via-binding"], "yes");
    assert_eq!(bound.headers()["x-site"], "old");
    assert_eq!(bound.text().unwrap(), "two");
    for invalid in [json!({"_headers":42}), json!({"_redirects":[]})] {
        send(script(&t, SCRIPT, &jwt, invalid), 400);
    }
    // Same token and bytes, different rules.
    let second = result(
        script(
            &t,
            &format!("{SCRIPT}/versions"),
            &jwt,
            json!({"_headers":"/*\n  X-Site: new","_redirects":"/go /new 301"}),
        ),
        200,
    );
    check_old(&t);
    deploy(&t, &second["id"]);
    t.restart();
    expect_redirect(&t, "/go", 301, "/new");
    assert_eq!(
        send(get(&t, "/public/one.txt"), 200).headers()["x-site"],
        "new"
    );
    deploy(&t, &first["version_id"]);
    check_old(&t);
}

#[test]
fn assets_only_obeys_rule_and_line_limits() {
    use std::fmt::Write;
    let t = Twin::start(&[], &[]);
    let jwt = publish_assets(&t, &[("/file", "data")]);
    let mut headers = format!("/file\n  X-Long: {}\n  X-Valid: yes\n", "x".repeat(2000));
    for n in 1..100 {
        writeln!(headers, "/unused-{n}\n  X-Unused: yes").unwrap();
    }
    headers.push_str("/*\n  X-Over: extra");
    let mut redirects = format!("/file /{}\n", "a".repeat(1000));
    for n in 0..2001 {
        writeln!(redirects, "/r{n} /ok").unwrap();
    }
    for n in 0..101 {
        writeln!(redirects, "/d{n}/* /ok/:splat").unwrap();
    }
    let metadata =
        json!({"assets":{"jwt":jwt,"config":{"_headers":headers,"_redirects":redirects}}});
    // Wrangler sends only the metadata string for an assets-only script.
    let body = format!(
        "--rules\r\nContent-Disposition: form-data; name=\"metadata\"\r\n\r\n{metadata}\r\n--rules--"
    );
    result(
        t.request(Method::PUT, SCRIPT)
            .bearer_auth(TOKEN)
            .header("content-type", "multipart/form-data; boundary=rules")
            .body(body),
        200,
    );
    let response = send(get(&t, "/file"), 200);
    assert_eq!(response.headers()["x-valid"], "yes");
    for name in ["x-long", "x-over", "x-unused"] {
        assert!(!response.headers().contains_key(name));
    }
    expect_redirect(&t, "/r1999", 302, "/ok");
    expect_redirect(&t, "/d99/last", 302, "/ok/last");
    for path in ["/r2000", "/d100/extra", "/_headers", "/_redirects"] {
        send(get(&t, path), 404);
    }
}

#[test]
fn unchecked_legacy_blobs_remain_live_but_require_verification_before_reuse() {
    let mut t = Twin::start(&[], &[]);
    let manifest = json!({"/index.html":{"hash":A,"size":4}});
    let part = (A, HTML, "aG9tZQ==");
    let started = result(session(&t, &manifest), 200);
    let complete = result(upload(&t, started["jwt"].as_str().unwrap(), &[part]), 201);
    let jwt = complete["jwt"].as_str().unwrap();
    result(script(&t, SCRIPT, jwt, json!({})), 200);

    // Reproduce the previous schema only in this stopped test server's state.
    t.server = None;
    let db = rusqlite::Connection::open(t._dir.path().join("state/workers.sqlite")).unwrap();
    db.execute("DROP TABLE asset_checks", []).unwrap();
    drop(db);
    t.restart();
    assert_eq!(send(get(&t, "/"), 200).text().unwrap(), "home");
    send(script(&t, SCRIPT, jwt, json!({})), 400);
    let fresh = result(session(&t, &manifest), 200);
    assert_eq!(fresh["buckets"], json!([[A]]));
    let token = fresh["jwt"].as_str().unwrap();
    send(upload(&t, token, &[(A, HTML, "b29wcw==")]), 409);
    assert_eq!(send(get(&t, "/"), 200).text().unwrap(), "home");
    result(upload(&t, token, &[part]), 201);
    assert_eq!(result(session(&t, &manifest), 200)["buckets"], json!([]));
}
