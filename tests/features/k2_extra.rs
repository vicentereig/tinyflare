use super::*;

const PRODUCE: &str = "TINYFLARE_K2_PRODUCE_TOKEN";
const CONSUME: &str = "TINYFLARE_K2_CONSUME_TOKEN";
const RETENTION: &str = "TINYFLARE_K2_RETENTION_SECONDS";
const FAULT: &str = "x-test-k2-fault";

fn request(t: &Twin, path: &str) -> RequestBuilder {
    t.request(Method::POST, &format!("/k2/events/{path}"))
        .header("x-test-time", t.now)
}

fn post(t: &Twin, path: &str, body: &Value) -> RequestBuilder {
    request(t, path).bearer_auth(TOKEN).json(body)
}

fn error(req: RequestBuilder, status: u16, code: u32) {
    let resp = send(req, status);
    let producer = resp.url().path().ends_with("/produce");
    let v = resp.json::<Value>().unwrap();
    let message = if producer {
        &v["error"]["message"]
    } else {
        &v["errors"][0]["message"]
    };
    assert!(message.as_str().is_some_and(|s| !s.is_empty()), "{v}");
    let expected = if producer {
        json!({"success":false,"error":{"code":code,"message":message,"retryable":code==10211}})
    } else {
        json!({"success":false,"result":null,"errors":[{"code":code,"message":message}],"messages":[]})
    };
    assert_eq!(v, expected);
}

fn empty(t: &Twin, sub: &str) {
    assert_eq!(
        t.consume(sub, "probe", 10_000),
        json!({"records":[],"batch_id":null,"leased_until_ms":null})
    );
}

#[test]
fn scoped_tokens_authenticate_before_faults_and_rotate_without_losing_progress() {
    let mut t = Twin::start(&[], &[]);
    t.command.env(PRODUCE, "writer").env(CONSUME, "reader");
    t.restart();
    let produce = json!({"records":[record("A")]});
    let subscribe = json!({"name":"reader","start_at":{"type":"earliest"}});
    for (path, body, wrong) in [
        ("produce", &produce, "reader"),
        ("subscriptions", &subscribe, "writer"),
    ] {
        let req = || request(&t, path).header(FAULT, "unavailable").json(body);
        error(req(), 401, 10208);
        for value in [
            "Basic reader",
            "Bearer",
            "Bearer unknown",
            "Bearer tinyflare-local",
        ] {
            error(req().header("authorization", value), 401, 10209);
        }
        error(
            req().bearer_auth("reader").bearer_auth("writer"),
            401,
            10209,
        );
        error(req().bearer_auth(wrong), 403, 10210);
    }
    send(
        request(&t, "produce").bearer_auth("writer").json(&produce),
        200,
    );
    let id = send(
        request(&t, "subscriptions")
            .bearer_auth("reader")
            .json(&subscribe),
        200,
    )
    .json::<Value>()
    .unwrap()["result"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let path = format!("subscriptions/{id}/consume");
    let poll = json!({"worker_id":"w","max_records":10});
    error(
        request(&t, &path).bearer_auth("writer").json(&poll),
        403,
        10210,
    );
    let batch = send(request(&t, &path).bearer_auth("reader").json(&poll), 200)
        .json::<Value>()
        .unwrap()["result"]
        .take();
    assert_eq!(batch["records"].as_array().unwrap().len(), 1);
    let batch_id = batch["batch_id"].as_str().unwrap();
    for action in ["extend", "ack", "nack"] {
        let path = format!("subscriptions/{id}/batches/{batch_id}/{action}");
        error(
            request(&t, &path)
                .bearer_auth("writer")
                .json(&json!({"worker_id":"w"})),
            403,
            10210,
        );
    }
    t.command.env_remove(PRODUCE).env(CONSUME, TOKEN);
    t.restart();
    error(
        request(&t, &path).bearer_auth("reader").json(&poll),
        401,
        10209,
    );
    error(post(&t, "produce", &produce), 403, 10210);
    assert_eq!(t.consume(&id, "w", 1), batch);
    t.finish(&id, &batch, "ack", "w", 200);
    empty(&t, &id);
}

#[test]
fn invalid_configuration_prevents_startup() {
    let dir = tempfile::tempdir().unwrap();
    for (name, value) in [
        (RETENTION, "3599"),
        (RETENTION, "2592001"),
        (RETENTION, "3600.5"),
        (RETENTION, ""),
        (PRODUCE, ""),
        (CONSUME, "invalid token"),
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_tinyflare"))
            .arg("--state")
            .arg(dir.path())
            .args(["--port", "0", "--workerd", "./absent-workerd"])
            .env(name, value)
            .output()
            .unwrap();
        assert!(!output.status.success());
        let stderr = String::from_utf8_lossy(&output.stderr);
        assert!(stderr.contains(name), "{stderr}");
        assert!(!stderr.contains("invalid token"));
    }
}

#[test]
fn retention_sweeps_unread_and_leased_records_at_both_limits_across_restart() {
    let mut t = Twin::start(&[], &[]);
    for seconds in [3600, 2_592_000] {
        t.command.env(RETENTION, seconds.to_string());
        t.restart();
        let unread = t.subscribe(&format!("unread-{seconds}"), "earliest");
        t.post("produce", json!({"records":[record("kept")]}), 200);
        t.now += seconds * 1000 - 1;
        let before = t.subscribe(&format!("before-{seconds}"), "earliest");
        let lease = t.consume(&before, "owner", 1);
        assert_eq!(lease["records"][0]["content"], record("kept")["content"]);
        t.restart();
        t.now += 1;
        empty(&t, &unread);
        let after = t.subscribe(&format!("after-{seconds}"), "earliest");
        empty(&t, &after);
        assert_eq!(
            t.finish(&before, &lease, "extend", "owner", 409)["errors"][0]["code"],
            10218
        );
        assert_eq!(t.consume(&before, "owner", 1)["records"], json!([]));
    }
}

#[test]
fn only_overlapping_reads_for_the_same_worker_conflict_and_repoll_recovers() {
    let mut t = Twin::start(&[], &[]);
    let sub = t.subscribe("reader", "earliest");
    t.post("produce", json!({"records":[record("A"),record("B")]}), 200);
    let path = format!("subscriptions/{sub}/consume");
    let body = json!({"worker_id":"w","max_records":1});
    let paused = || post(&t, &path, &body).header(FAULT, "pause-read");
    // Either one may win. No sleeps or assumptions about HTTP delivery order.
    let first = paused();
    let second = paused();
    let handle = thread::spawn(move || first.send().unwrap());
    let mut results = [second.send().unwrap(), handle.join().unwrap()];
    results.sort_by_key(Response::status);
    let [success, failure] = results;
    assert_eq!(success.status(), 200);
    let batch = success.json::<Value>().unwrap()["result"].take();
    assert_eq!(failure.status(), 409);
    let failure = failure.json::<Value>().unwrap();
    assert_eq!(failure["errors"][0]["code"], 10217);
    assert_eq!(failure["result"], Value::Null);
    assert_eq!(t.consume(&sub, "w", 2), batch);
    let other = t.consume(&sub, "other", 1);
    assert_ne!(other["records"], batch["records"]);
    t.restart();
    assert_eq!(t.consume(&sub, "w", 2), batch);
}

#[test]
fn controlled_errors_distinguish_rejected_and_committed_appends() {
    let mut t = Twin::start(&[], &[]);
    let sub = t.subscribe("reader", "earliest");
    let data = json!({"records":[record("A"),record("B")]});
    let path = format!("subscriptions/{sub}/consume");
    let body = json!({"worker_id":"w","max_records":2});
    for (fault, status, code) in [
        ("missing-stream", 404, 10200),
        ("unavailable", 503, 10211),
        ("internal", 500, 10213),
        ("uncertain-before", 503, 10212),
        ("read-failure", 400, 10204),
    ] {
        error(
            post(&t, "produce", &data).header(FAULT, fault),
            status,
            code,
        );
        empty(&t, &sub);
    }
    error(
        post(&t, "produce", &data).header(FAULT, "uncertain-after"),
        503,
        10212,
    );
    t.restart();
    for (fault, status, code) in [
        ("missing-stream", 404, 10200),
        ("unavailable", 503, 10211),
        ("internal", 500, 10213),
        ("read-failure", 503, 10214),
        ("uncertain-after", 400, 10204),
    ] {
        error(post(&t, &path, &body).header(FAULT, fault), status, code);
    }
    let batch = t.consume(&sub, "fresh", 10);
    assert_eq!(
        batch["records"],
        json!([{"content":"QQ==","timestamp_ms":t.now},{"content":"Qg==","timestamp_ms":t.now}])
    );
    t.finish(&sub, &batch, "ack", "fresh", 200);
    empty(&t, &sub);
}

fn lost(req: RequestBuilder) {
    let failure = req
        .header(FAULT, "lost-reply")
        .send()
        .and_then(Response::bytes)
        .unwrap_err();
    assert!(!failure.is_timeout() && !failure.is_connect(), "{failure}");
}

#[test]
fn lost_replies_hide_committed_writes_and_cross_worker_acks() {
    let mut t = Twin::start(&[], &[]);
    let sub = t.subscribe("reader", "earliest");
    let produce = json!({"records":[record("A")]});
    lost(post(&t, "produce", &produce));
    t.restart();
    t.post("produce", produce, 200);
    let first = t.consume(&sub, "one", 1);
    let second = t.consume(&sub, "two", 1);
    assert_eq!(first["records"], second["records"]);
    assert_ne!(first["batch_id"], second["batch_id"]);
    t.finish(&sub, &second, "ack", "one", 200);
    t.finish(&sub, &first, "nack", "two", 200);
    let path = format!("subscriptions/{sub}/consume");
    lost(post(
        &t,
        &path,
        &json!({"worker_id":"retry","max_records":1}),
    ));
    t.restart();
    empty(&t, &sub);
    let batch = t.consume(&sub, "retry", 1);
    assert_eq!(batch["records"], first["records"]);
    assert_ne!(batch["batch_id"], first["batch_id"]);
    let id = batch["batch_id"].as_str().unwrap();
    let path = format!("subscriptions/{sub}/batches/{id}/ack");
    lost(post(&t, &path, &json!({"worker_id":"other"})));
    t.restart();
    empty(&t, &sub);
    assert_eq!(t.consume(&sub, "retry", 1)["records"], json!([]));
    assert_eq!(
        t.finish(&sub, &batch, "ack", "other", 200)["result"],
        json!({})
    );
    empty(&t, &sub);
}

#[test]
fn normal_server_ignores_clock_and_fault_headers() {
    let mut t = Twin::start(&[], &[]);
    let mut cmd = Command::new(t.command.get_program());
    cmd.args(t.command.get_args().filter(|s| *s != "--test-clock"))
        .env("TMPDIR", t._dir.path())
        .stdout(Stdio::piped());
    #[cfg(unix)]
    std::os::unix::process::CommandExt::process_group(&mut cmd, 0);
    t.command = cmd;
    t.restart();
    t.now = 0;
    let sub = t.subscribe("reader", "earliest");
    let data = json!({"records":[record("A")]});
    for fault in ["lost-reply", "unavailable", "uncertain-after"] {
        assert_eq!(
            send(post(&t, "produce", &data).header(FAULT, fault), 200)
                .json::<Value>()
                .unwrap(),
            json!({"success":true})
        );
    }
    let batch = t.consume(&sub, "reader", 10);
    assert_eq!(batch["records"].as_array().unwrap().len(), 3);
    assert!(batch["records"][0]["timestamp_ms"].as_u64().unwrap() > 0);
}

#[test]
fn rejects_malformed_fields_and_honors_subscription_and_worker_bounds() {
    let t = Twin::start(&[], &[]);
    for path in ["subscriptions", "produce"] {
        error(request(&t, path).bearer_auth(TOKEN).body("{}"), 415, 10205);
        error(
            request(&t, path)
                .bearer_auth(TOKEN)
                .header("content-type", "text/plain")
                .body("{}"),
            415,
            10205,
        );
        error(
            request(&t, path)
                .bearer_auth(TOKEN)
                .header("content-type", "application/json")
                .body("{"),
            400,
            10204,
        );
        error(post(&t, path, &json!([])), 400, 10204);
    }
    for value in [
        json!({"records":[]}),
        json!({"records":[record("A")],"extra":true}),
        json!({"records":[{"content":"YQ"}]}),
        json!({"records":[{"content":"_w=="}]}),
        json!({"records":[{"content":"" ,"headers":{"k":2}}]}),
        json!({"records":[{"content":"" ,"timestamp_ms":1}]}),
        json!({"records":[{"headers":{}}]}),
    ] {
        error(post(&t, "produce", &value), 400, 10204);
    }
    for value in [
        json!({"name":"","start_at":{"type":"latest"}}),
        json!({"name":"x".repeat(129),"start_at":{"type":"latest"}}),
        json!({"name":"bad name","start_at":{"type":"earliest"}}),
        json!({"name":"x","start_at":{"type":"new"}}),
        json!({"name":"x","start_at":{"type":"earliest","offset":0}}),
        json!({"name":"x","start_at":{"type":"earliest"},"extra":false}),
        json!({"name":"x"}),
    ] {
        error(post(&t, "subscriptions", &value), 400, 10204);
    }
    let sub = t.subscribe("x", "earliest");
    empty(&t, &sub);
    t.post("produce", json!({"records":[record("A")]}), 200);
    let late = t.subscribe(&"_-09".repeat(32), "latest");
    t.post("produce", json!({"records":[record("B")]}), 200);
    let path = format!("subscriptions/{sub}/consume");
    let valid = json!({"worker_id":"w","max_records":1});
    error(post(&t, "subscriptions/absent/consume", &valid), 404, 10215);
    for value in [
        json!({"worker_id":"","max_records":1}),
        json!({"worker_id":"🐾".repeat(257),"max_records":1}),
        json!({"worker_id":"w","max_records":0}),
        json!({"worker_id":"w","max_records":10001}),
        json!({"worker_id":"w","max_records":1.5}),
        json!({"worker_id":"w","max_records":"1"}),
        json!({"worker_id":"w","max_records":1,"extra":true}),
        json!({"worker_id":42,"max_records":1}),
        json!({"worker_id":"w"}),
    ] {
        error(post(&t, &path, &value), 400, 10204);
    }
    let worker = "🐾".repeat(256);
    let batch = t.consume(&sub, &worker, 10_000);
    assert_eq!(batch["records"].as_array().unwrap().len(), 2);
    let id = batch["batch_id"].as_str().unwrap();
    for action in ["ack", "nack", "extend"] {
        let path = format!("subscriptions/{sub}/batches/{id}/{action}");
        for value in [
            json!({"worker_id":""}),
            json!({"worker_id":"a".repeat(257)}),
            json!({"worker_id":worker,"extra":1}),
        ] {
            error(post(&t, &path, &value), 400, 10204);
        }
    }
    assert_eq!(t.consume(&sub, &worker, 1), batch);
    t.finish(&sub, &batch, "ack", &worker, 200);
    assert_eq!(t.subscribe("X", "earliest"), sub);
    empty(&t, &sub);
    let last = t.consume(&late, "w", 1);
    assert_eq!(last["records"][0], batch["records"][1]);
    t.finish(&late, &last, "ack", "w", 200);
    empty(&t, &late);
}

#[test]
fn header_and_decoded_record_sizes_are_byte_exact_and_atomic() {
    let t = Twin::start(&[], &[]);
    let sub = t.subscribe("size", "earliest");
    let count = |n: usize| {
        (0..n)
            .map(|i| (i.to_string(), json!("")))
            .collect::<serde_json::Map<_, _>>()
    };
    let total = |n: usize| {
        (0..8)
            .map(|i| {
                (
                    i.to_string(),
                    json!("a".repeat(8191 + usize::from(i == 0) * n)),
                )
            })
            .collect::<serde_json::Map<_, _>>()
    };
    let content = |n| STANDARD.encode(vec![255u8; n]);
    for headers in [
        json!(count(33)),
        json!({("é".repeat(128)+"x"):""}),
        json!({"k":("é".repeat(4096)+"x")}),
        json!(total(1)),
    ] {
        let body = json!({"records":[record("would leak"),{"content":"","headers":headers}]});
        error(post(&t, "produce", &body), 400, 10204);
    }
    for value in [
        json!({"content":content(1_000_001)}),
        json!({"content":content(999_999),"headers":{"k":"v"}}),
    ] {
        let body = json!({"records":[record("would leak"),value]});
        error(post(&t, "produce", &body), 413, 10207);
    }
    empty(&t, &sub);
    let rows = json!([
        {"content":"","headers":count(32)},
        {"content":"AP8=","headers":{("é".repeat(128)):"é".repeat(4096)}},
        {"content":"","headers":total(0)},
        {"content":content(1_000_000)},
        {"content":content(999_998),"headers":{"k":"v"}},
    ]);
    t.post("produce", json!({"records":rows}), 200);
    let batch = t.consume(&sub, "reader", 10);
    assert_eq!(batch["records"].as_array().unwrap().len(), 5);
    for (i, mut row) in rows.as_array().unwrap().iter().cloned().enumerate() {
        row["timestamp_ms"] = t.now.into();
        assert_eq!(batch["records"][i], row);
    }
}

#[test]
fn plain_and_gzip_bodies_accept_exact_request_limit() {
    use flate2::{Compression, GzBuilder};
    use std::io::Write;
    const LIMIT: usize = 5_000_000;
    let t = Twin::start(&[], &[]);
    let sub = t.subscribe("size", "earliest");
    let plain = |n| {
        let mut bytes = br#"{"records":[{"content":"AP8=","headers":{"key":"\u00e9"}}]}"#.to_vec();
        bytes.resize(n, b' ');
        bytes
    };
    let gzip = |len, extra| {
        let mut output = GzBuilder::new()
            .extra(vec![0; extra])
            .write(Vec::new(), Compression::none());
        output.write_all(&plain(len)).unwrap();
        output.finish().unwrap()
    };
    let req = || {
        request(&t, "produce")
            .bearer_auth(TOKEN)
            .header("content-type", "application/json")
    };
    let compressed = || req().header("content-encoding", "gzip");
    let base = LIMIT - 4096;
    let pad = LIMIT - gzip(base, 0).len();
    let wire = gzip(base, pad);
    assert_eq!(wire.len(), LIMIT);
    error(compressed().body(gzip(base, pad + 1)), 413, 10206);
    error(req().body(plain(LIMIT + 1)), 413, 10206);
    empty(&t, &sub);
    send(req().body(plain(LIMIT)), 200);
    send(compressed().body(wire), 200);
    let mut output = GzBuilder::new().write(Vec::new(), Compression::fast());
    output.write_all(&plain(LIMIT)).unwrap();
    send(compressed().body(output.finish().unwrap()), 200);
    let batch = t.consume(&sub, "reader", 10);
    let row = json!({"content":"AP8=","headers":{"key":"é"},"timestamp_ms":t.now});
    assert_eq!(batch["records"], json!([row, row, row]));
}

#[test]
fn response_boundary_splits_large_polls_without_skipping_records() {
    const LIMIT: usize = 10_000_000;
    let t = Twin::start(&[], &[]);
    let sub = t.subscribe("size", "earliest");
    let record = json!({"content":STANDARD.encode(vec![0u8;1_000_000])});
    for _ in 0..7 {
        t.post("produce", json!({"records":[record]}), 200);
    }
    // Measure the actual envelope, then fill the remaining bytes with one
    // record (base64 uses groups of four) and zero to three header bytes.
    let path = format!("subscriptions/{sub}/consume");
    let poll = |worker| post(&t, &path, &json!({"worker_id":worker,"max_records":10_000}));
    let sample = send(poll("w"), 200).bytes().unwrap();
    let batch = serde_json::from_slice::<Value>(&sample).unwrap()["result"].take();
    let overhead = json!({"content":"","headers":{"x":""},"timestamp_ms":t.now})
        .to_string()
        .len()
        + 1;
    let remaining = LIMIT - sample.len() - overhead;
    let tail = json!({"content":"A".repeat(remaining/4*4),"headers":{"x":"b".repeat(remaining%4)}});
    let all = t.subscribe("all", "earliest");
    t.post("produce", json!({"records":[tail,{"content":"eA=="}]}), 200);
    t.finish(&sub, &batch, "ack", "w", 200);
    let path = format!("subscriptions/{all}/consume");
    let response = send(
        post(&t, &path, &json!({"worker_id":"a","max_records":10_000})),
        200,
    )
    .bytes()
    .unwrap();
    assert_eq!(response.len(), LIMIT);
    let batch = serde_json::from_slice::<Value>(&response).unwrap()["result"].take();
    assert_eq!(batch["records"].as_array().unwrap().len(), 8);
    assert_eq!(batch["records"][7]["headers"], tail["headers"]);
    t.finish(&all, &batch, "ack", "a", 200);
    let rest = t.consume(&all, "b", 10);
    assert_eq!(
        rest["records"],
        json!([{"content":"eA==","timestamp_ms":t.now}])
    );
    t.finish(&all, &rest, "ack", "b", 200);
    empty(&t, &all);
}

#[test]
fn renewed_and_released_batches_remain_whole_and_ignore_stale_settlements() {
    let mut t = Twin::start(&[], &[]);
    let sub = t.subscribe("reader", "earliest");
    t.post(
        "produce",
        json!({"records":[record("A"),record("B"),record("C")]}),
        200,
    );
    let initial = t.consume(&sub, "one", 2);
    t.now += 60_000;
    let refreshed = t.consume(&sub, "one", 1);
    assert_eq!(refreshed["batch_id"], initial["batch_id"]);
    assert_eq!(refreshed["records"], initial["records"]);
    t.now += 60_000;
    let expiry = t.now + 300_000;
    assert_eq!(
        t.finish(&sub, &initial, "extend", "one", 200)["result"]["leased_until_ms"],
        expiry
    );
    t.now -= 1;
    assert_eq!(
        t.finish(&sub, &initial, "extend", "one", 200)["result"]["leased_until_ms"],
        expiry
    );
    t.now = expiry - 1;
    let later = t.consume(&sub, "two", 10);
    assert_eq!(later["records"].as_array().unwrap().len(), 1);
    t.finish(&sub, &later, "ack", "one", 200);
    t.now += 1;
    assert_eq!(
        t.finish(&sub, &initial, "extend", "one", 409)["errors"][0]["code"],
        10218
    );
    let reissued = t.consume(&sub, "three", 1);
    assert_eq!(reissued["records"], initial["records"]);
    assert_ne!(reissued["batch_id"], initial["batch_id"]);
    for action in ["ack", "nack"] {
        t.finish(&sub, &initial, action, "one", 200);
    }
    assert_eq!(t.consume(&sub, "three", 1), reissued);
    t.finish(&sub, &reissued, "nack", "other", 200);
    t.restart();
    t.post("produce", json!({"records":[record("D")]}), 200);
    let after = t.consume(&sub, "four", 1);
    assert_eq!(after["records"], initial["records"]);
    assert_ne!(after["batch_id"], reissued["batch_id"]);
    t.finish(&sub, &after, "ack", "four", 200);
    let last = t.consume(&sub, "four", 1);
    assert_eq!(last["records"][0]["content"], record("D")["content"]);
    t.finish(&sub, &last, "ack", "four", 200);
    empty(&t, &sub);
}

#[test]
fn rejected_controls_never_hide_errors_or_append_partial_data() {
    let t = Twin::start(&[], &[]);
    let sub = t.subscribe("reader", "earliest");
    let body = json!({"records":[record("A")]});
    error(
        t.request(Method::POST, "/k2/events/produce")
            .bearer_auth(TOKEN)
            .header("x-test-time", "tomorrow")
            .json(&body),
        400,
        10204,
    );
    error(post(&t, "produce", &body).header(FAULT, "typo"), 400, 10204);
    let broken = json!({"records":[record("A"),{"content":"!"}]});
    for fault in ["lost-reply", "uncertain-after"] {
        error(
            post(&t, "produce", &broken).header(FAULT, fault),
            400,
            10204,
        );
    }
    empty(&t, &sub);
}

#[test]
fn shorter_retention_removes_only_expired_members_of_released_batches() {
    let mut t = Twin::start(&[], &[]);
    let sub = t.subscribe("released", "earliest");
    let active = t.subscribe("active", "earliest");
    t.post("produce", json!({"records":[record("old")]}), 200);
    t.now += 60_000;
    t.post("produce", json!({"records":[record("new")]}), 200);
    t.now += 3_540_000;
    let both = t.consume(&sub, "reader", 2);
    assert_eq!(both["records"].as_array().unwrap().len(), 2);
    t.finish(&sub, &both, "nack", "reader", 200);
    let lease = t.consume(&active, "reader", 2);
    t.command.env(RETENTION, "3600");
    t.restart();
    let remaining = t.consume(&sub, "reader", 1);
    assert_eq!(remaining["records"], json!([both["records"][1]]));
    assert_ne!(remaining["batch_id"], both["batch_id"]);
    let partial = t.consume(&active, "reader", 1);
    assert_eq!(partial["records"], remaining["records"]);
    assert_eq!(partial["batch_id"], lease["batch_id"]);
    t.finish(&sub, &remaining, "nack", "reader", 200);
    t.now += 60_000;
    empty(&t, &sub);
    t.command.env_remove(RETENTION);
    t.restart();
    let fresh = t.subscribe("new-reader", "earliest");
    empty(&t, &fresh);
}

const STREAMS: &str = "/client/v4/accounts/local/k2/streams";

fn admin(t: &Twin, method: Method, path: &str, data: Value, status: u16) -> Value {
    let mut req = t
        .request(method, path)
        .header("x-test-time", t.now)
        .bearer_auth(TOKEN);
    if !data.is_null() {
        req = req.json(&data);
    }
    let response = send(req, status).json::<Value>().unwrap();
    assert_eq!(response["success"], status == 200);
    response
}

#[test]
fn managed_stream_inputs_cors_pagination_and_restart() {
    let mut t = Twin::start(&[], &[]);
    error(t.request(Method::GET, STREAMS), 401, 10208);
    for bad in [
        json!({"name":"bad-name"}),
        json!({"name":"bad","retention_seconds":3599}),
        json!({"name":"bad","worker_binding":{"enabled":false}}),
        json!({"name":"bad","http":{"authentication":true}}),
        json!({"name":"bad","http":{"enabled":true,"other":true}}),
    ] {
        admin(&t, Method::POST, STREAMS, bad, 400);
    }
    let created = admin(&t, Method::POST, STREAMS, json!({"name":"Orders"}), 200)["result"].take();
    let key = created["id"].as_str().unwrap();
    let path = format!("{STREAMS}/{key}");
    let target = format!("/k2/{key}/produce");
    assert_eq!(created["endpoint"], format!("{}/k2/{key}", t.origin));
    let advertised: Value = send(
        t.request(Method::GET, &path)
            .bearer_auth(TOKEN)
            .header("host", "site.invalid:1234"),
        200,
    )
    .json()
    .unwrap();
    assert_eq!(advertised["result"]["endpoint"], created["endpoint"]);
    error(
        t.request(Method::PATCH, &path)
            .bearer_auth(TOKEN)
            .header(FAULT, "read-failure")
            .header(FAULT, "unknown")
            .json(&json!({"retention_seconds":3600})),
        400,
        10204,
    );
    assert_eq!(created["worker_binding"]["enabled"], true);
    assert_eq!(created["retention_seconds"], 604800);
    admin(&t, Method::POST, STREAMS, json!({"name":"orders"}), 409);
    admin(&t, Method::POST, STREAMS, json!({"name":"orders_2"}), 200);
    admin(&t, Method::POST, STREAMS, json!({"name":"Other"}), 200);
    let list = admin(
        &t,
        Method::GET,
        &format!("{STREAMS}?name=DERs&per_page=1&page=2"),
        Value::Null,
        200,
    );
    assert_eq!(
        list["result_info"],
        json!({"page":2,"per_page":1,"count":1,"total_count":2})
    );
    assert_eq!(list["result"][0]["name"], "orders_2");
    admin(
        &t,
        Method::GET,
        &path.replace("/local/", "/other/"),
        Value::Null,
        404,
    );
    let data = json!({"records":[record("event")]});
    let origin = "https://shop.example";
    let write = |t: &Twin| {
        t.request(Method::POST, &target)
            .header("x-test-time", t.now)
            .header("origin", origin)
            .json(&data)
    };
    error(write(&t).bearer_auth(TOKEN), 404, 10200);
    for origins in [
        json!(["*", origin]),
        json!([origin, origin]),
        json!(["https://example.com/"]),
        json!(["https://a@b"]),
        json!(["https://*.example"]),
        json!(["bogus"]),
        json!([
            "http://a", "http://b", "http://c", "http://d", "http://e", "http://f"
        ]),
    ] {
        admin(
            &t,
            Method::PATCH,
            &path,
            json!({"http":{"enabled":true,"cors":{"origins":origins}}}),
            400,
        );
    }
    assert_eq!(
        admin(&t, Method::GET, &path, Value::Null, 200)["result"],
        created
    );
    t.now += 1;
    let enabled = admin(
        &t,
        Method::PATCH,
        &path,
        json!({"http":{"enabled":true}}),
        200,
    );
    assert_ne!(enabled["result"]["modified_at"], created["created_at"]);
    let denied = send(write(&t), 401);
    assert_eq!(denied.headers()["access-control-allow-origin"], "*");
    admin(
        &t,
        Method::PATCH,
        &path,
        json!({"http":{"enabled":true,"authentication":false,"cors":{"origins":[origin]}}}),
        200,
    );
    let preflight = |t: &Twin, web: &str| {
        send(
            t.request(Method::OPTIONS, &target)
                .header("origin", web)
                .header("access-control-request-method", "POST")
                .header("access-control-request-headers", "content-type"),
            204,
        )
    };
    assert_eq!(
        preflight(&t, origin).headers()["access-control-allow-methods"],
        "POST"
    );
    assert!(
        !preflight(&t, "https://other.example")
            .headers()
            .contains_key("access-control-allow-origin")
    );
    admin(
        &t,
        Method::PATCH,
        &path,
        json!({"http":{"enabled":false}}),
        200,
    );
    error(write(&t), 404, 10200);
    admin(
        &t,
        Method::PATCH,
        &path,
        json!({"worker_binding":{"enabled":false}}),
        400,
    );
    t.restart();
    admin(
        &t,
        Method::PATCH,
        &path,
        json!({"http":{"enabled":true},"worker_binding":{"enabled":false}}),
        200,
    );
    assert_eq!(
        send(write(&t), 200).headers()["access-control-allow-origin"],
        origin
    );
    error(
        t.request(Method::GET, &format!("/k2/{key}/subscriptions")),
        401,
        10208,
    );
    admin(
        &t,
        Method::PATCH,
        &path,
        json!({"http":{"enabled":true,"cors":{"origins":[]}}}),
        200,
    );
    assert!(
        !preflight(&t, origin)
            .headers()
            .contains_key("access-control-allow-origin")
    );
}

#[test]
fn managed_lag_tracks_gaps_retention_and_deleted_subscriptions() {
    let mut t = Twin::start(&[], &[]);
    let created = admin(
        &t,
        Method::POST,
        STREAMS,
        json!({"name":"events","http":{"enabled":true},"retention_seconds":3600}),
        200,
    );
    let key = created["result"]["id"].as_str().unwrap();
    let path = format!("{STREAMS}/{key}");
    let monitor = format!("{path}/subscriptions");
    let request = |t: &Twin, method: Method, suffix: &str| {
        t.request(method, &format!("/k2/{key}/{suffix}"))
            .bearer_auth(TOKEN)
            .header("x-test-time", t.now)
    };
    let post = |t: &Twin, suffix: &str, data: Value| {
        send(request(t, Method::POST, suffix).json(&data), 200)
            .json::<Value>()
            .unwrap()["result"]
            .take()
    };
    post(&t, "produce", json!({"records":[record("A"),record("B")]}));
    let sub = post(
        &t,
        "subscriptions",
        json!({"name":"first","start_at":{"type":"earliest"}}),
    );
    let second = post(
        &t,
        "subscriptions",
        json!({"name":"second","start_at":{"type":"latest"}}),
    );
    let route = format!("subscriptions/{}", sub["id"].as_str().unwrap());
    let list = send(request(&t, Method::GET, "subscriptions"), 200)
        .json::<Value>()
        .unwrap()["result"]
        .take();
    assert_eq!(
        list[0],
        send(request(&t, Method::GET, &route), 200)
            .json::<Value>()
            .unwrap()["result"]
    );
    assert_eq!(list[1]["id"], second["id"]);
    assert!(list[0].get("lag").is_none());
    let poll = |t: &Twin, w: &str| {
        post(
            t,
            &format!("{route}/consume"),
            json!({"worker_id":w,"max_records":1}),
        )
    };
    let ack = |t: &Twin, batch: &Value| {
        post(
            t,
            &format!(
                "{route}/batches/{}/ack",
                batch["batch_id"].as_str().unwrap()
            ),
            json!({"worker_id":"w"}),
        )
    };
    let first = poll(&t, "a");
    let later = poll(&t, "b");
    ack(&t, &later);
    t.restart();
    let lag = |t: &Twin| admin(t, Method::GET, &monitor, Value::Null, 200)["result"].take();
    assert_eq!(
        lag(&t)[0]["lag"],
        json!({"status":"available","records":"2"})
    );
    assert_eq!(lag(&t)[1]["lag"]["records"], "0");
    error(
        t.request(Method::GET, &monitor)
            .bearer_auth(TOKEN)
            .header(FAULT, "read-failure")
            .header(FAULT, "read-failure"),
        400,
        10204,
    );
    let failed = send(
        t.request(Method::GET, &monitor)
            .header("x-test-time", t.now)
            .bearer_auth(TOKEN)
            .header(FAULT, "read-failure"),
        200,
    )
    .json::<Value>()
    .unwrap();
    assert_eq!(
        failed["result"][0]["lag"],
        json!({"status":"unavailable","records":null})
    );
    ack(&t, &first);
    assert_eq!(lag(&t)[0]["lag"]["records"], "0");
    post(&t, "produce", json!({"records":[record("C")]}));
    poll(&t, "c");
    assert_eq!(
        send(request(&t, Method::DELETE, &route), 200)
            .json::<Value>()
            .unwrap()["result"],
        sub
    );
    error(request(&t, Method::GET, &route), 404, 10215);
    let replacement = post(
        &t,
        "subscriptions",
        json!({"name":"FIRST","start_at":{"type":"earliest"}}),
    );
    assert_ne!(replacement, sub);
    assert_eq!(lag(&t)[1]["lag"]["records"], "3");
    t.now += 3_600_000;
    assert_eq!(lag(&t)[1]["lag"]["records"], "0");
    post(&t, "produce", json!({"records":[record("new")]}));
    post(
        &t,
        &format!("subscriptions/{}/consume", second["id"].as_str().unwrap()),
        json!({"worker_id":"w","max_records":10}),
    );
    for _ in 0..2 {
        admin(&t, Method::DELETE, &path, Value::Null, 200);
    }
    t.restart();
    error(
        request(&t, Method::POST, "produce").json(&json!({"records":[record("gone")]})),
        404,
        10200,
    );
    admin(&t, Method::GET, &path, Value::Null, 404);
}

#[test]
fn managed_config_tokens_cannot_grant_data_access() {
    let mut t = Twin::start(&[], &[]);
    t.command
        .env("TINYFLARE_K2_CONFIG_READ_TOKEN", "view")
        .env("TINYFLARE_K2_CONFIG_WRITE_TOKEN", "edit")
        .env(PRODUCE, "writer");
    t.restart();
    let create = |token: &str| {
        t.request(Method::POST, STREAMS)
            .bearer_auth(token)
            .json(&json!({"name":"orders","http":{"enabled":true}}))
    };
    error(create("view"), 403, 10210);
    error(create("writer"), 403, 10210);
    error(create(TOKEN), 401, 10209);
    let response = send(create("edit"), 200).json::<Value>().unwrap();
    let id = response["result"]["id"].as_str().unwrap();
    send(t.request(Method::GET, STREAMS).bearer_auth("view"), 200);
    error(
        t.request(Method::POST, &format!("/k2/{id}/produce"))
            .bearer_auth("edit")
            .json(&json!({"records":[record("x")]})),
        403,
        10210,
    );
}

#[test]
fn managed_stream_limits_are_per_account_and_release_on_delete() {
    let t = Twin::start(&[], &[]);
    for query in ["name=", "page=0", "per_page=101"] {
        admin(
            &t,
            Method::GET,
            &format!("{STREAMS}?{query}"),
            Value::Null,
            400,
        );
    }
    let mut keys = Vec::new();
    for i in 0..20 {
        let v = admin(
            &t,
            Method::POST,
            STREAMS,
            json!({"name":format!("s_{i}")}),
            200,
        );
        keys.push(v["result"]["id"].as_str().unwrap().to_owned());
    }
    admin(&t, Method::POST, STREAMS, json!({"name":"extra"}), 422);
    let other = STREAMS.replace("/local/", "/other/");
    admin(&t, Method::POST, &other, json!({"name":"s_0"}), 200);
    let key = &keys[0];
    admin(
        &t,
        Method::DELETE,
        &format!("{other}/{key}"),
        Value::Null,
        200,
    );
    let path = format!("{STREAMS}/{key}");
    admin(&t, Method::GET, &path, Value::Null, 200);
    admin(&t, Method::DELETE, &path, Value::Null, 200);
    let new = admin(&t, Method::POST, STREAMS, json!({"name":"s_0"}), 200);
    assert_ne!(new["result"]["id"], *key);
}

#[test]
fn subscription_upgrade_preserves_a_legacy_hex_stream_then_deletes_released_batches() {
    let mut t = Twin::start(&[], &[]);
    t.server = None;
    let db = rusqlite::Connection::open(t._dir.path().join("state/k2.sqlite")).unwrap();
    // A pre-management database had no creation timestamps or stream registry.
    db.execute_batch("ALTER TABLE subscriptions DROP COLUMN created; DROP TABLE streams;")
        .unwrap();
    let stream = "0123456789abcdef0123456789abcdef";
    db.execute("INSERT INTO subscriptions(id,stream,name,origin,start) VALUES('legacy',?,'old','earliest',0)",[stream]).unwrap();
    drop(db);
    t.restart();
    let path = format!("/k2/{stream}/subscriptions/legacy");
    let list = send(t.request(Method::GET, &path).bearer_auth(TOKEN), 200)
        .json::<Value>()
        .unwrap();
    assert_eq!(list["result"]["name"], "old");
    let post = |route: &str, data: Value| {
        send(
            t.request(Method::POST, &format!("/k2/{stream}/{route}"))
                .bearer_auth(TOKEN)
                .header("x-test-time", t.now)
                .json(&data),
            200,
        )
        .json::<Value>()
        .unwrap()["result"]
            .take()
    };
    post("produce", json!({"records":[record("A")]}));
    let batch = post(
        "subscriptions/legacy/consume",
        json!({"worker_id":"w","max_records":1}),
    );
    post(
        &format!(
            "subscriptions/legacy/batches/{}/nack",
            batch["batch_id"].as_str().unwrap()
        ),
        json!({"worker_id":"w"}),
    );
    send(
        t.request(Method::DELETE, &path)
            .bearer_auth(TOKEN)
            .header("x-test-time", t.now),
        200,
    );
    error(
        t.request(Method::GET, &path)
            .bearer_auth(TOKEN)
            .header("x-test-time", t.now),
        404,
        10215,
    );
}
