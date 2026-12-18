use super::*;

const SCRIPT: &str = "workers/scripts/audit";
const INVOKE: &str = "/cdn-cgi/local/workers/audit";
const SOURCE: &str = r#"
async function edition(env) {
    const asset = await env.FILES.fetch("https://audit.test/edition.txt");
    return [env.BUILD.id, await asset.text()];
}
export default {
    async fetch(req, env) {
        if (req.method === "POST") await env.OUT.send(env.BUILD.id, {contentType:"text"});
        if (!env.FILES) return new Response(env.BUILD.id);
        const record = await edition(env);
        await env.STORE.put("http", JSON.stringify(record));
        return Response.json(record);
    },
    async queue(batch, env) {
        const record = await edition(env);
        for (const msg of batch.messages) {
            await env.STORE.put(batch.queue, JSON.stringify([...record, msg.body]));
            msg.ack();
        }
    }
}
"#;

// Producer bindings use wall time. Read a minute later on the REST test
// clock, within the retention period, without waiting for a real timer.
fn start() -> Twin {
    let mut t = Twin::start(&["--r2", "SECOND=second"], &[]);
    t.now = chrono::Utc::now().timestamp_millis() as u64 + 60_000;
    t
}

fn api(t: &Twin, method: Method, path: &str) -> RequestBuilder {
    t.request(method, &format!("/client/v4/accounts/local/{path}"))
        .bearer_auth(TOKEN)
        .header("x-test-time", t.now)
}

fn result(req: RequestBuilder) -> Value {
    let mut envelope: Value = send(req, 200).json().unwrap();
    assert_eq!(envelope["success"], true);
    envelope["result"].take()
}

fn multipart(req: RequestBuilder, parts: &[(&str, &str, &str)]) -> RequestBuilder {
    let mut body = String::new();
    for (name, mime, content) in parts {
        body.push_str(&format!("--test\r\nContent-Disposition: form-data; name=\"{name}\"; filename=\"{name}\"\r\nContent-Type: {mime}\r\n\r\n{content}\r\n"));
    }
    body.push_str("--test--\r\n");
    req.header("content-type", "multipart/form-data; boundary=test")
        .body(body)
}

fn upload(t: &Twin, mut meta: Value) -> RequestBuilder {
    meta["main_module"] = json!("app.js");
    meta["compatibility_date"] = json!("2025-11-11");
    meta["bindings"]
        .as_array_mut()
        .unwrap()
        .push(json!({"name":"BUILD","type":"version_metadata"}));
    multipart(
        api(t, Method::PUT, SCRIPT),
        &[
            ("metadata", "application/json", &meta.to_string()),
            ("app.js", "application/javascript+module", SOURCE),
        ],
    )
}

fn producer(t: &Twin, queue: &str) -> Value {
    result(upload(
        t,
        json!({"bindings":[{"name":"OUT","type":"queue","queue_name":queue}]}),
    ))["version_id"]
        .take()
}

fn queue(t: &Twin, name: &str) -> String {
    let info = result(api(t, Method::POST, "queues").json(&json!({"queue_name":name})));
    format!("queues/{}", info["queue_id"].as_str().unwrap())
}

fn deploy(t: &Twin, id: &Value) -> RequestBuilder {
    api(t, Method::POST, &format!("{SCRIPT}/deployments"))
        .json(&json!({"strategy":"percentage","versions":[{"version_id":id,"percentage":100}]}))
}

fn check_producer(t: &Twin, q: &str, id: &Value) {
    assert_eq!(
        result(api(t, Method::GET, q))["producers"],
        json!([{"type":"worker","script":"audit"}])
    );
    let peek = result(api(t, Method::POST, &format!("{q}/messages/peek")).json(&json!({})));
    assert_eq!(peek["messages"].as_array().unwrap().len(), 1, "{peek}");
    assert_eq!(peek["messages"][0]["body"], *id);
}

#[test]
fn deleted_queue_blocks_rollback() {
    let mut t = start();
    let old = queue(&t, "old");
    let new = queue(&t, "new");
    let v1 = producer(&t, "old");
    let v2 = producer(&t, "new");
    result(api(&t, Method::DELETE, &old));
    t.restart();
    let r = deploy(&t, &v1).send().unwrap();
    assert!(
        r.status().is_client_error(),
        "rollback to deleted queue: {r:?}"
    );
    assert_eq!(
        result(api(&t, Method::GET, "queues"))
            .as_array()
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        send(t.request(Method::POST, INVOKE), 200).text().unwrap(),
        v2
    );
    check_producer(&t, &new, &v2);

    // An identically named queue has a different identity. Only a fresh
    // upload may bind the replacement and begin sending messages to it.
    let replacement = queue(&t, "old");
    assert_ne!(replacement, old);
    t.restart();
    assert!(deploy(&t, &v1).send().unwrap().status().is_client_error());
    assert_eq!(
        send(t.request(Method::GET, INVOKE), 200).text().unwrap(),
        v2
    );
    let v3 = producer(&t, "old");
    assert_eq!(
        send(t.request(Method::POST, INVOKE), 200).text().unwrap(),
        v3
    );
    check_producer(&t, &replacement, &v3);
}

fn check_rejection(invalid: Value) {
    let mut t = start();
    let q = queue(&t, "stable");
    let id = producer(&t, "stable");
    let history = |t: &Twin| {
        let versions = result(api(t, Method::GET, &format!("{SCRIPT}/versions")));
        let deployments = result(api(t, Method::GET, &format!("{SCRIPT}/deployments")));
        (versions, deployments)
    };
    let before = history(&t);
    let response = upload(&t, json!({"bindings":[invalid]})).send().unwrap();
    let live = t
        .request(Method::GET, INVOKE)
        .send()
        .unwrap()
        .text()
        .unwrap();
    assert!(
        response.status().is_client_error(),
        "{invalid} returned {}, expected active version {id}, got {live}",
        response.status()
    );
    assert_eq!(live, id);
    t.restart();
    assert_eq!(history(&t), before);
    assert_eq!(
        send(t.request(Method::POST, INVOKE), 200).text().unwrap(),
        id
    );
    check_producer(&t, &q, &id);
}

#[test]
fn invalid_queue_preserves_deployment() {
    check_rejection(json!({"type":"queue","name":"OUT","queue_name":"-bad"}));
}

#[test]
fn missing_bucket_preserves_deployment() {
    check_rejection(json!({"type":"r2_bucket","name":"STORE","bucket_name":"missing"}));
}

#[test]
fn invalid_jurisdiction_preserves_deployment() {
    check_rejection(
        json!({"type":"r2_bucket","name":"STORE","bucket_name":"tinyflare","jurisdiction":"invalid"}),
    );
}

#[test]
fn missing_manifest_preserves_deployment() {
    check_rejection(json!({"type":"assets","name":"FILES"}));
}

#[test]
fn deleting_an_active_queue_cannot_redirect_sends_to_a_replacement() {
    let mut t = start();
    let q = queue(&t, "original");
    let id = producer(&t, "original");
    send(api(&t, Method::DELETE, &q), 409);
    t.restart();
    assert_eq!(
        send(t.request(Method::POST, INVOKE), 200).text().unwrap(),
        id
    );
    check_producer(&t, &q, &id);

    // Releasing the producer permits deletion without transferring its binding.
    result(api(&t, Method::DELETE, SCRIPT));
    result(api(&t, Method::DELETE, &q));
    let replacement = queue(&t, "original");
    assert_ne!(replacement, q);
    t.restart();
    send(t.request(Method::POST, INVOKE), 404);
    assert_eq!(
        result(api(&t, Method::GET, &replacement))["producers_total_count"],
        0
    );
}

#[test]
fn bound_queue_rename_preserves_producer_identity() {
    let mut t = start();
    let q = queue(&t, "original");
    let id = producer(&t, "original");
    for method in [Method::PUT, Method::PATCH] {
        send(
            api(&t, method, &q).json(&json!({"queue_name":"renamed"})),
            409,
        );
    }
    assert_eq!(
        send(t.request(Method::POST, INVOKE), 200).text().unwrap(),
        id
    );
    check_producer(&t, &q, &id);
    t.restart();
    check_producer(&t, &q, &id);
    let queues = result(api(&t, Method::GET, "queues"));
    assert_eq!(queues.as_array().unwrap().len(), 1);
    assert_eq!(queues[0]["queue_name"], "original");
}

fn edition(t: &Twin, name: &str, bucket: &str) -> Value {
    let hash = hex::encode(&Sha256::digest(name)[..16]);
    let session = result(
        api(t, Method::POST, &format!("{SCRIPT}/assets-upload-session")).json(&json!({
            "manifest":{"/edition.txt":{"hash":hash,"size":name.len()}}
        })),
    );
    let req = t
        .request(
            Method::POST,
            "/client/v4/accounts/local/workers/assets/upload?base64=true",
        )
        .bearer_auth(session["jwt"].as_str().unwrap());
    let uploaded: Value = send(
        multipart(req, &[(&hash, "text/plain", &STANDARD.encode(name))]),
        201,
    )
    .json()
    .unwrap();
    let token = uploaded["result"]["jwt"].as_str().unwrap();
    result(upload(
        t,
        json!({
            "assets":{"jwt":token,"config":{}},
            "bindings":[
                {"type":"assets","name":"FILES"},
                {"type":"r2_bucket","name":"STORE","bucket_name":bucket},
                {"type":"queue","name":"OUT","queue_name":name}
            ]
        }),
    ))["version_id"]
        .take()
}

#[test]
fn split_versions_bind_distinct_resources_and_pending_batches_follow_rollback() {
    let mut t = start();
    let old = queue(&t, "old");
    let new = queue(&t, "new");
    let v1 = edition(&t, "old", "tinyflare");
    let v2 = edition(&t, "new", "second");
    let split = json!({
        "strategy":"percentage",
        "versions":[{"version_id":v1,"percentage":50},{"version_id":v2,"percentage":50}]
    });
    result(api(&t, Method::POST, &format!("{SCRIPT}/deployments")).json(&split));
    // Same affinity keys as the Worker contract. Both versions use identical
    // code and binding names. Only the resources and version ID differ.
    for (key, name, bucket, id, q) in [
        ("a", "new", "second", &v2, &new),
        ("b", "old", "tinyflare", &v1, &old),
    ] {
        let request = |method, path: &str| {
            t.request(method, &format!("{INVOKE}{path}"))
                .header("cf-workers-version-key", key)
        };
        assert_eq!(
            send(request(Method::GET, "/edition.txt"), 200)
                .text()
                .unwrap(),
            name
        );
        let expected = json!([id, name]);
        assert_eq!(
            send(request(Method::POST, ""), 200)
                .json::<Value>()
                .unwrap(),
            expected
        );
        assert_eq!(
            serde_json::from_slice::<Value>(&t.read(&format!("{bucket}/http"))).unwrap(),
            expected
        );
        check_producer(&t, q, id);
        result(
            api(&t, Method::POST, &format!("{q}/consumers")).json(&json!({
                "type":"worker","script_name":"audit","settings":{"batch_size":1}
            })),
        );
    }
    t.restart();
    result(deploy(&t, &v1));
    assert_eq!(
        result(api(&t, Method::GET, &new))["producers_total_count"],
        0
    );
    check_producer(&t, &old, &v1);
    let rolled_back = t
        .request(Method::GET, &format!("{INVOKE}/edition.txt"))
        .header("cf-workers-version-key", "a");
    assert_eq!(send(rolled_back, 200).text().unwrap(), "old");
    let dispatch = |t: &Twin| {
        send(
            t.request(Method::POST, "/cdn-cgi/local/queues/dispatch")
                .header("x-test-time", t.now),
            200,
        )
        .json::<Value>()
        .unwrap()["dispatched"]
            .take()
    };
    assert_eq!(dispatch(&t), 2);
    for (name, producer) in [("new", &v2), ("old", &v1)] {
        let record: Value = serde_json::from_slice(&t.read(&format!("tinyflare/{name}"))).unwrap();
        assert_eq!(record, json!([v1, "old", producer]));
    }
    assert_eq!(t.keys("second/?list-type=2"), ["http"]);
    t.restart();
    assert_eq!(dispatch(&t), 0);
}
