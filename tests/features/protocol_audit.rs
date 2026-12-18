use super::*;

#[test]
fn basin_rejects_partial_ndjson_and_detects_damaged_parquet_after_restart() {
    let mut t = Twin::start(&[], &[]);
    let api = "/client/v4/accounts/local/pipelines/v1";
    let sql = "/api/v1/accounts/local/basin-sql/query/tinyflare";
    let post = |t: &Twin, path: &str, body: Value, status| {
        let response = send(
            t.request(Method::POST, path)
                .bearer_auth(TOKEN)
                .header("x-test-time", t.now)
                .json(&body),
            status,
        )
        .json::<Value>()
        .unwrap();
        assert_eq!(response["success"], status == 200, "{response}");
        response
    };
    post(
        &t,
        "/client/v4/accounts/local/basin-catalog/tinyflare/enable",
        json!({}),
        200,
    );
    let schema = json!({"fields":[{"name":"id","type":"int64","required":true}]});
    post(
        &t,
        &format!("{api}/streams"),
        json!({"name":"changes","schema":schema}),
        200,
    );
    post(
        &t,
        &format!("{api}/sinks"),
        json!({
            "name":"warehouse","type":"basin_catalog","schema":schema,
            "format":{"type":"parquet","compression":"snappy"},
            "config":{"account_id":"local","bucket":"tinyflare","namespace":"fuel","table_name":"prices",
                "token":"dummy-local-credential","rolling_policy":{"interval_seconds":60}}
        }),
        200,
    );
    post(
        &t,
        &format!("{api}/pipelines"),
        json!({"name":"publish",
        "sql":"INSERT INTO warehouse SELECT id FROM changes"}),
        200,
    );

    for (body, status) in [
        ("{\"id\":99}\n{\"id\":", 400),
        ("{\"id\":7}\n{\"id\":\"invalid\"}\n{\"id\":8}\n", 200),
    ] {
        send(
            t.request(Method::POST, "/basin/streams/changes")
                .header("x-test-time", t.now)
                .header("content-type", "application/x-ndjson")
                .body(body),
            status,
        );
    }
    t.restart();
    t.now += 60_000;
    send(
        t.request(Method::POST, "/cdn-cgi/local/pipelines/flush")
            .header("x-test-time", t.now),
        200,
    );
    let query = json!({"query":"SELECT count(*) n, sum(id) total FROM fuel.prices"});
    let rows = json!([{"n":2,"total":15}]);
    assert_eq!(post(&t, sql, query.clone(), 200)["result"]["rows"], rows);

    let files: Vec<_> = t
        .keys("tinyflare/?list-type=2")
        .into_iter()
        .filter(|key| key.ends_with(".parquet"))
        .collect();
    assert_eq!(files.len(), 1);
    let key = format!("tinyflare/{}", files[0]);
    let data = t.read(&key);
    let mut damaged = data.clone();
    // Keep the length unchanged to exercise decoding beyond the manifest's size check.
    *damaged.last_mut().unwrap() ^= 1;
    send(t.s3(Method::PUT, &key).body(damaged), 200);
    t.restart();
    let error = post(&t, sql, query.clone(), 400);
    assert!(error["result"].is_null());
    assert!(error["errors"][0]["message"].is_string());
    send(t.s3(Method::PUT, &key).body(data), 200);
    assert_eq!(post(&t, sql, query, 200)["result"]["rows"], rows);
}

#[test]
fn r2_head_ignores_range_while_get_enforces_it_after_restart() {
    let mut t = Twin::start(&[], &[]);
    let key = "tinyflare/archive";
    let put = send(t.s3(Method::PUT, key).body("abcdef"), 200);
    t.restart();
    let partial = send(t.s3(Method::GET, key).header("range", "bytes=1-2"), 206);
    assert_eq!(partial.headers()["content-range"], "bytes 1-2/6");
    assert_eq!(partial.bytes().unwrap().as_ref(), b"bc");
    let invalid = send(t.s3(Method::GET, key).header("range", "bytes=6-"), 416);
    assert_eq!(invalid.headers()["content-range"], "bytes */6");
    // R2 documents Range as having no effect on HeadObject.
    for range in ["bytes=1-2", "bytes=6-"] {
        let head = send(t.s3(Method::HEAD, key).header("range", range), 200);
        assert_eq!(head.headers()["content-length"], "6");
        assert_eq!(head.headers()["etag"], put.headers()["etag"]);
        assert!(!head.headers().contains_key("content-range"));
        assert!(head.bytes().unwrap().is_empty());
    }
}

#[test]
fn k2_lost_extension_survives_restart_and_settlement_is_subscription_scoped() {
    let mut t = Twin::start(&[], &[]);
    let a = t.subscribe("a", "earliest");
    let b = t.subscribe("b", "earliest");
    t.post(
        "produce",
        json!({"records":[record("first"),record("second")]}),
        200,
    );
    let batch = t.consume(&a, "owner", 2);
    let independent = t.consume(&b, "owner", 2);
    assert_eq!(independent["records"], batch["records"]);
    let id = batch["batch_id"].as_str().unwrap();
    t.now += 240_000;
    let err = t
        .request(
            Method::POST,
            &format!("/k2/events/subscriptions/{a}/batches/{id}/extend"),
        )
        .bearer_auth(TOKEN)
        .header("x-test-time", t.now)
        .header("x-test-k2-fault", "lost-reply")
        .json(&json!({"worker_id":"owner"}))
        .send()
        .and_then(Response::bytes)
        .unwrap_err();
    assert!(!err.is_timeout() && !err.is_connect(), "{err}");
    t.restart();
    t.finish(&b, &batch, "ack", "owner", 200);
    assert_eq!(
        t.finish(&b, &batch, "extend", "owner", 409)["errors"][0]["code"],
        10218
    );
    t.finish(&b, &independent, "ack", "owner", 200);
    t.now += 299_999;
    assert_eq!(t.consume(&a, "other", 2)["records"], json!([]));
    t.now += 1;
    let retry = t.consume(&a, "other", 1);
    assert_ne!(retry["batch_id"], batch["batch_id"]);
    assert_eq!(retry["records"], batch["records"]);
    t.finish(&a, &retry, "ack", "other", 200);
    for sub in [a, b] {
        assert_eq!(t.consume(&sub, "owner", 2)["records"], json!([]));
    }
}
