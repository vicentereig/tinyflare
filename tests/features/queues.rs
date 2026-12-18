use super::*;
use rusqlite::Connection;

#[path = "../../src/queues.rs"]
mod store;

const ROOT: &str = "/client/v4/accounts/local/queues";

fn call(t: &Twin, method: Method, path: &str, data: Value, status: u16) -> Value {
    let mut req = t
        .request(method, &format!("{ROOT}{path}"))
        .header("x-test-time", t.now)
        .bearer_auth(TOKEN);
    if !data.is_null() {
        req = req.json(&data);
    }
    let mut v: Value = send(req, status).json().unwrap();
    assert_eq!(v["success"], status == 200, "{v}");
    assert_eq!(v["messages"], json!([]));
    if status == 200 {
        assert_eq!(v["errors"], json!([]));
        v["result"].take()
    } else {
        assert!(v["errors"][0]["code"].is_number());
        v["errors"][0].take()
    }
}

fn post(t: &Twin, path: &str, data: Value) -> Value {
    call(t, Method::POST, path, data, 200)
}

fn get(t: &Twin, path: &str) -> Value {
    call(t, Method::GET, path, Value::Null, 200)
}

fn create(t: &Twin, name: &str, settings: Value) -> String {
    let queue = post(t, "", json!({"queue_name":name,"settings":settings}));
    format!("/{}", queue["queue_id"].as_str().unwrap())
}

fn pull(t: &Twin, queue: &str) -> Value {
    post(t, &format!("{queue}/messages/pull"), json!({}))["messages"].take()
}

fn text_message(body: &str) -> Value {
    json!({"content_type":"text","body":body})
}

#[test]
fn control_plane_is_account_scoped_and_persists_consumer_configuration() {
    let mut t = Twin::start(&[], &[]);
    send(t.request(Method::GET, ROOT), 401);
    let q = create(&t, "jobs", json!({"delivery_delay":3}));
    call(&t, Method::POST, "", json!({"queue_name":"jobs"}), 409);
    let other = "/client/v4/accounts/other/queues";
    send(
        t.request(Method::GET, &format!("{other}{q}"))
            .bearer_auth(TOKEN),
        404,
    );
    send(
        t.request(Method::POST, other)
            .bearer_auth(TOKEN)
            .json(&json!({"queue_name":"jobs"})),
        200,
    );
    for name in ["alpha", "beta"] {
        create(&t, name, json!({}));
    }
    let list: Value = send(
        t.request(
            Method::GET,
            &format!("{ROOT}?perPage=2&per_page=1&page=2&name=jobs&name=alpha"),
        )
        .bearer_auth(TOKEN),
        200,
    )
    .json()
    .unwrap();
    assert_eq!(
        list["result_info"],
        json!({"count":1,"page":2,"per_page":1,"total_count":3,"total_pages":3})
    );
    assert_eq!(list["result"][0]["queue_name"], "jobs");
    let changed = call(
        &t,
        Method::PATCH,
        &q,
        json!({"settings":{"delivery_paused":true}}),
        200,
    );
    assert_eq!(changed["settings"]["delivery_delay"], 3);
    let replaced = call(&t, Method::PUT, &q, json!({"queue_name":"renamed"}), 200);
    assert_eq!(
        replaced["settings"],
        json!({"delivery_delay":0,"delivery_paused":false,"message_retention_period":345600})
    );
    let consumers = format!("{q}/consumers");
    let worker = post(
        &t,
        &consumers,
        json!({"type":"worker","script_name":"aggregate","settings":{"max_concurrency":null,"max_wait_time_ms":1250}}),
    );
    let path = format!("{consumers}/{}", worker["consumer_id"].as_str().unwrap());
    assert_eq!(worker["queue_name"], "renamed");
    call(
        &t,
        Method::POST,
        &consumers,
        json!({"type":"http_pull"}),
        409,
    );
    call(
        &t,
        Method::POST,
        &format!("{q}/messages/pull"),
        json!({}),
        409,
    );
    t.restart();
    assert_eq!(get(&t, &path), worker);
    assert_eq!(get(&t, &consumers), json!([worker]));
    let replacement = call(
        &t,
        Method::PUT,
        &path,
        json!({"type":"http_pull","settings":{"batch_size":1}}),
        200,
    );
    assert_eq!(get(&t, &q)["consumers"], json!([replacement]));
    call(&t, Method::DELETE, &path, Value::Null, 200);
    call(&t, Method::GET, &path, Value::Null, 404);
    assert_eq!(get(&t, &consumers), json!([]));
    assert_eq!(
        call(&t, Method::PUT, &path, json!({"type":"http_pull"}), 200)["consumer_id"],
        worker["consumer_id"]
    );
    call(&t, Method::DELETE, &q, Value::Null, 200);
    call(&t, Method::GET, &q, Value::Null, 404);
}

#[test]
fn partial_ack_retry_delay_lease_rotation_and_expiry_survive_restart() {
    let mut t = Twin::start(&[], &[]);
    let q = create(&t, "events", json!({}));
    post(
        &t,
        &format!("{q}/consumers"),
        json!({"type":"http_pull","settings":{"visibility_timeout_ms":1000,"retry_delay":1}}),
    );
    let m = format!("{q}/messages");
    let sent = post(
        &t,
        &format!("{m}/batch"),
        json!({"messages":[text_message("café"),{"content_type":"json","body":{"n":2}},text_message("third"),text_message("last")]}),
    );
    assert_eq!(
        sent["metadata"]["metrics"],
        json!({"backlog_count":4,"backlog_bytes":21,"oldest_message_timestamp_ms":t.now})
    );
    let batch = pull(&t, &q);
    assert_eq!(batch[0]["body"], "café");
    assert_eq!(batch[1]["metadata"]["CF-Content-Type"], "json");
    assert_eq!(batch[1]["body"], STANDARD.encode(r#"{"n":2}"#));
    assert_eq!(batch[2]["attempts"], 1);
    assert_eq!(batch[3]["timestamp_ms"], t.now);
    let ack = format!("{m}/ack");
    let result = post(
        &t,
        &ack,
        json!({"acks":[{"lease_id":batch[0]["lease_id"]},{"lease_id":"missing"}],"retries":[{"lease_id":batch[1]["lease_id"],"delay_seconds":3}]}),
    );
    assert_eq!(result["ackCount"], 1);
    assert_eq!(result["retryCount"], 1);
    assert!(result["warnings"]["missing"].is_string());
    let old = batch[2]["lease_id"].as_str().unwrap();
    t.now += 500;
    let extended = post(
        &t,
        &format!("{m}/extend"),
        json!({"extend":[{"lease_id":old},{"lease_id":"missing"}],"visibility_timeout_ms":3500}),
    );
    assert_eq!(extended["extendCount"], 1);
    let new = extended["lease_ids"][old].as_str().unwrap();
    assert_ne!(new, old);
    t.restart();
    assert_eq!(
        post(&t, &ack, json!({"acks":[{"lease_id":old}]}))["ackCount"],
        0
    );
    t.now += 1499;
    assert_eq!(pull(&t, &q), json!([]));
    t.now += 1;
    let retry = pull(&t, &q);
    assert_eq!(retry.as_array().unwrap().len(), 1);
    assert_eq!(retry[0]["id"], batch[3]["id"]);
    assert_eq!(retry[0]["attempts"], 2);
    assert_ne!(retry[0]["lease_id"], batch[3]["lease_id"]);
    // Cloudflare accepts late acknowledgements after a timeout.
    assert_eq!(
        post(
            &t,
            &ack,
            json!({"acks":[{"lease_id":batch[3]["lease_id"]}]})
        )["ackCount"],
        1
    );
    t.now += 1000;
    let retry = pull(&t, &q);
    assert_eq!(retry[0]["id"], batch[1]["id"]);
    assert_eq!(retry[0]["attempts"], 2);
    assert_eq!(
        post(
            &t,
            &ack,
            json!({"acks":[{"lease_id":new},{"lease_id":retry[0]["lease_id"]}]})
        )["ackCount"],
        2
    );
    assert_eq!(get(&t, &format!("{q}/metrics"))["backlog_count"], 0);
}

#[test]
fn dead_letter_on_explicit_and_implicit_failure_and_retention_on_delayed_and_leased_messages() {
    let mut t = Twin::start(&[], &[]);
    let source = post(
        &t,
        "",
        json!({"queue_name":"jobs","jurisdiction":"eu","settings":{"message_retention_period":60}}),
    );
    let q = format!("/{}", source["queue_id"].as_str().unwrap());
    let other = create(&t, "global", json!({}));
    call(
        &t,
        Method::POST,
        &format!("{q}/consumers"),
        json!({"type":"http_pull","dead_letter_queue":"global"}),
        400,
    );
    call(&t, Method::PATCH, &other, json!({"jurisdiction":"eu"}), 400);
    post(
        &t,
        &format!("{q}/consumers"),
        json!({"type":"http_pull","settings":{"max_retries":1,"visibility_timeout_ms":1000},"dead_letter_queue":"failed"}),
    );
    let dlq = get(&t, "?name=failed")[0].take();
    assert_eq!(dlq["jurisdiction"], "eu");
    let dead = format!("/{}", dlq["queue_id"].as_str().unwrap());
    post(
        &t,
        &format!("{dead}/consumers"),
        json!({"type":"http_pull"}),
    );
    let m = format!("{q}/messages");
    post(
        &t,
        &format!("{m}/batch"),
        json!({"messages":[text_message("explicit"),text_message("timeout")]}),
    );
    let first = pull(&t, &q);
    t.now += 1000;
    let last = pull(&t, &q);
    assert_eq!(last[1]["attempts"], 2);
    assert_eq!(first[0]["id"], last[0]["id"]);
    post(
        &t,
        &format!("{m}/ack"),
        json!({"retries":[{"lease_id":last[0]["lease_id"]}]}),
    );
    t.restart();
    // The final timeout predates source retention, even after a long outage.
    t.now += 70_000;
    let failed = pull(&t, &dead);
    assert_eq!(failed[0]["body"], "explicit");
    assert_eq!(failed[1]["body"], "timeout");
    assert_eq!(failed[1]["attempts"], 1);
    assert_eq!(pull(&t, &q), json!([]));
    post(&t, &m, text_message("leased"));
    post(
        &t,
        &m,
        json!({"body":"delayed","content_type":"text","delay_seconds":70}),
    );
    post(
        &t,
        &format!("{m}/pull"),
        json!({"visibility_timeout_ms":65000}),
    );
    t.now += 59999;
    assert_eq!(get(&t, &format!("{q}/metrics"))["backlog_count"], 2);
    t.now += 1;
    assert_eq!(get(&t, &format!("{q}/metrics"))["backlog_count"], 0);
    assert_eq!(get(&t, &format!("{dead}/metrics"))["backlog_count"], 2);
}

#[test]
fn pause_peek_preview_selective_purge_and_confirmed_purge() {
    let mut t = Twin::start(&[], &[]);
    let q = create(
        &t,
        "pending",
        json!({"delivery_delay":10,"delivery_paused":true}),
    );
    let m = format!("{q}/messages");
    post(&t, &format!("{q}/consumers"), json!({"type":"http_pull"}));
    post(&t, &m, text_message("delayed"));
    post(
        &t,
        &format!("{m}/batch"),
        json!({"delay_seconds":1,"messages":[text_message("one"),text_message("two"),{"body":"now","content_type":"text","delay_seconds":0}]}),
    );
    assert_eq!(
        call(&t, Method::POST, &format!("{m}/pull"), json!({}), 409)["message"],
        "queue_delivery_paused"
    );
    let peek = format!("{m}/peek");
    let immediate = post(&t, &peek, json!({}))["messages"].take();
    assert_eq!(immediate.as_array().unwrap().len(), 1);
    assert_eq!(immediate[0]["body"], "now");
    assert_eq!(immediate[0]["attempts"], 0);
    assert_eq!(post(&t, &peek, json!({}))["messages"], immediate);
    let purged = post(
        &t,
        &format!("{m}/purge"),
        json!({"refs":[{"ref":immediate[0]["ref"]},{"ref":"unknown"}]}),
    );
    assert!(purged["warnings"]["unknown"].is_string());
    t.now += 1000;
    let preview = post(&t, &format!("{m}/preview"), json!({}));
    post(
        &t,
        &format!("{m}/preview/ack"),
        json!({"acks":[{"lease_id":preview["messages"][0]["lease_id"]}]}),
    );
    call(
        &t,
        Method::PATCH,
        &q,
        json!({"settings":{"delivery_paused":false}}),
        200,
    );
    let batch = pull(&t, &q);
    assert_eq!(batch[0]["body"], "two");
    assert_eq!(batch[0]["attempts"], 1);
    let purge = format!("{q}/purge");
    call(
        &t,
        Method::POST,
        &purge,
        json!({"delete_messages_permanently":false}),
        400,
    );
    assert_eq!(get(&t, &format!("{q}/metrics"))["backlog_count"], 2);
    post(&t, &purge, json!({"delete_messages_permanently":true}));
    t.restart();
    assert_eq!(get(&t, &purge)["completed"], "true");
    assert!(get(&t, &purge)["started_at"].is_string());
    t.now += 60_000;
    assert_eq!(pull(&t, &q), json!([]));
    assert_eq!(
        get(&t, &format!("{q}/metrics")),
        json!({"backlog_count":0,"backlog_bytes":0,"oldest_message_timestamp_ms":0})
    );
}

#[test]
fn rejected_inputs_roll_back_whole_batch_and_ack() {
    let t = Twin::start(&[], &[]);
    for body in [
        json!({"queue_name":"-bad"}),
        json!({"queue_name":"x","settings":{"message_retention_period":59}}),
        json!({"queue_name":"x","settings":{"delivery_delay":86401}}),
    ] {
        call(&t, Method::POST, "", body, 400);
    }
    let q = create(&t, "x", json!({}));
    let bad = t
        .request(Method::POST, &format!("{ROOT}{q}/messages"))
        .bearer_auth(TOKEN);
    send(bad.try_clone().unwrap().body("{}"), 415);
    send(
        bad.header("content-type", "application/json").body("{"),
        400,
    );
    let consumers = format!("{q}/consumers");
    for settings in [
        json!({"batch_size":0}),
        json!({"max_retries":101}),
        json!({"visibility_timeout_ms":43_200_001}),
    ] {
        call(
            &t,
            Method::POST,
            &consumers,
            json!({"type":"http_pull","settings":settings}),
            400,
        );
    }
    post(&t, &consumers, json!({"type":"http_pull"}));
    let m = format!("{q}/messages");
    let batch = format!("{m}/batch");
    for invalid in [
        json!({"content_type":"text","body":4}),
        json!({"body":{},"delay_seconds":-1}),
        json!({"content_type":"other","body":"x"}),
        json!({}),
    ] {
        call(
            &t,
            Method::POST,
            &batch,
            json!({"messages":[text_message("ok"),invalid]}),
            400,
        );
    }
    call(
        &t,
        Method::POST,
        &batch,
        json!({"messages":vec![text_message("hello");101]}),
        400,
    );
    let full = text_message(&"x".repeat(128_000));
    call(
        &t,
        Method::POST,
        &batch,
        json!({"messages":[full,full,text_message("x")]}),
        413,
    );
    call(
        &t,
        Method::POST,
        &m,
        text_message(&"x".repeat(128_001)),
        413,
    );
    assert_eq!(pull(&t, &q), json!([]));
    post(&t, &batch, json!({"messages":[full,full]}));
    let messages = pull(&t, &q);
    let lease = &messages[0]["lease_id"];
    let ack = format!("{m}/ack");
    call(
        &t,
        Method::POST,
        &ack,
        json!({"acks":[{"lease_id":lease}],"retries":[{"lease_id":messages[1]["lease_id"],"delay_seconds":86401}]}),
        400,
    );
    assert_eq!(
        post(&t, &ack, json!({"acks":[{"lease_id":lease}]}))["ackCount"],
        1
    );
    assert_eq!(
        post(&t, &ack, json!({"acks":[{"lease_id":lease}]}))["ackCount"],
        0
    );
}

#[test]
fn concurrent_pullers_get_disjoint_leases_and_exhausted_messages_drop_without_dlq() {
    let mut t = Twin::start(&[], &[]);
    let q = create(&t, "parallel", json!({}));
    post(
        &t,
        &format!("{q}/consumers"),
        json!({"type":"http_pull","settings":{"max_retries":0,"batch_size":2,"visibility_timeout_ms":500}}),
    );
    post(
        &t,
        &format!("{q}/messages/batch"),
        json!({"messages":vec![text_message("job");8]}),
    );
    let barrier = std::sync::Arc::new(Barrier::new(4));
    let tasks: Vec<_> = (0..4)
        .map(|_| {
            let ready = barrier.clone();
            let req = t
                .request(Method::POST, &format!("{ROOT}{q}/messages/pull"))
                .bearer_auth(TOKEN)
                .header("x-test-time", t.now)
                .json(&json!({}));
            thread::spawn(move || {
                ready.wait();
                send(req, 200).json::<Value>().unwrap()["result"]["messages"].take()
            })
        })
        .collect();
    let mut ids = std::collections::HashSet::new();
    for task in tasks {
        let batch = task.join().unwrap();
        assert_eq!(batch.as_array().unwrap().len(), 2);
        for item in batch.as_array().unwrap() {
            assert!(ids.insert(item["id"].as_str().unwrap().to_owned()));
        }
    }
    assert_eq!(pull(&t, &q), json!([]));
    t.now += 500;
    assert_eq!(get(&t, &format!("{q}/metrics"))["backlog_count"], 0);
}

#[test]
fn publish_limit_is_atomic_and_resets_in_the_next_second() {
    let mut t = Twin::start(&[], &[]);
    let q = create(&t, "load", json!({}));
    let batch = format!("{q}/messages/batch");
    let messages = json!({"messages":vec![text_message("a");100]});
    for _ in 0..50 {
        post(&t, &batch, messages.clone());
    }
    t.restart();
    call(&t, Method::POST, &batch, messages, 429);
    assert_eq!(get(&t, &format!("{q}/metrics"))["backlog_count"], 5000);
    t.now += 1000;
    let sent = post(&t, &format!("{q}/messages"), text_message("b"));
    assert_eq!(sent["metadata"]["metrics"]["backlog_count"], 5001);
}

fn subscribe(t: &Twin, queue: &str) -> BufReader<Response> {
    let stream = send(
        t.request(Method::GET, &format!("{ROOT}{queue}/metrics"))
            .bearer_auth(TOKEN)
            .header("x-test-time", t.now)
            .header("accept", "text/event-stream"),
        200,
    );
    assert_eq!(stream.headers()["content-type"], "text/event-stream");
    assert_eq!(stream.headers()["cache-control"], "no-cache");
    BufReader::new(stream)
}

fn expect_metrics(reader: &mut BufReader<Response>, expected: &Value) {
    // Events already buffered by a client can predate the most recent write.
    for _ in 0..10 {
        let mut line = String::new();
        assert_ne!(reader.read_line(&mut line).unwrap(), 0, "SSE ended early");
        let data: Value =
            serde_json::from_str(line.trim().strip_prefix("data: ").unwrap()).unwrap();
        line.clear();
        reader.read_line(&mut line).unwrap();
        assert_eq!(line, "\n");
        if data == *expected {
            return;
        }
    }
    panic!("No matching SSE snapshot for {expected}");
}

#[test]
fn live_metrics_follow_concurrent_clients_settlement_deletion_and_restart() {
    let mut t = Twin::start(&[], &[]);
    // Far in the past, to catch an accidental wall-clock sweep in the reader.
    t.now = 12_345;
    let q = create(&t, "subscribe", json!({}));
    let path = format!("{q}/metrics");
    let request = || {
        t.request(Method::GET, &format!("{ROOT}{path}"))
            .header("x-test-time", t.now)
    };
    send(request().header("accept", "text/event-stream"), 401);
    let json_response = send(
        request()
            .bearer_auth(TOKEN)
            .header("accept", "application/json, text/event-stream;q=0"),
        200,
    );
    assert_eq!(json_response.headers()["content-type"], "application/json");
    let empty = json_response.json::<Value>().unwrap()["result"].take();
    post(&t, &format!("{q}/consumers"), json!({"type":"http_pull"}));
    let mut first = subscribe(&t, &q);
    let mut second = subscribe(&t, &q);
    expect_metrics(&mut first, &empty);
    expect_metrics(&mut second, &empty);
    post(&t, &format!("{q}/messages"), text_message("café"));
    let held = pull(&t, &q);
    let sent = get(&t, &path);
    assert_eq!(
        sent,
        json!({"backlog_count":1,"backlog_bytes":5,"oldest_message_timestamp_ms":t.now})
    );
    expect_metrics(&mut first, &sent);
    expect_metrics(&mut second, &sent);
    drop(first);
    post(
        &t,
        &format!("{q}/messages/ack"),
        json!({"acks":[{"lease_id":held[0]["lease_id"]}]}),
    );
    expect_metrics(&mut second, &empty);
    drop(second);
    post(&t, &format!("{q}/messages"), text_message("café"));
    t.restart();
    let mut resumed = subscribe(&t, &q);
    expect_metrics(&mut resumed, &sent);
    call(&t, Method::DELETE, &q, Value::Null, 200);
    create(&t, "subscribe", json!({}));
    // A replacement with the same name must not take over a subscription.
    let remaining = resumed
        .lines()
        .take(20)
        .collect::<std::io::Result<Vec<_>>>()
        .unwrap();
    assert!(remaining.len() < 20);
    assert!(
        remaining
            .iter()
            .all(|line| line.is_empty() || line.contains(r#""backlog_count":1"#))
    );
    send(
        t.request(Method::GET, &format!("{ROOT}{path}"))
            .bearer_auth(TOKEN)
            .header("accept", "text/event-stream"),
        404,
    );
}

fn local(
    db: &mut Connection,
    method: Method,
    path: &str,
    data: Value,
    now: i64,
) -> axum::response::Response {
    let mut headers = axum::http::HeaderMap::new();
    headers.insert("authorization", format!("Bearer {TOKEN}").parse().unwrap());
    headers.insert("x-test-time", now.to_string().parse().unwrap());
    headers.insert("content-type", "application/json".parse().unwrap());
    if path.ends_with("/metrics") {
        headers.insert("accept", "text/event-stream".parse().unwrap());
    }
    let response = store::handle(
        db,
        &method,
        &format!("{ROOT}{path}").parse().unwrap(),
        &headers,
        &serde_json::to_vec(&data).unwrap(),
        true,
    )
    .unwrap();
    assert_eq!(response.status(), 200);
    response
}

async fn data(response: axum::response::Response) -> Value {
    let body = axum::body::to_bytes(response.into_body(), 1 << 20)
        .await
        .unwrap();
    serde_json::from_slice::<Value>(&body).unwrap()["result"].take()
}

#[tokio::test]
async fn producer_sync_replaces_a_complete_set_atomically_across_restart() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("queues.sqlite");
    let mut db = Connection::open(&file).unwrap();
    store::init(&db).unwrap();
    let a = ("work".to_owned(), "first".to_owned());
    let b = ("work".to_owned(), "second".to_owned());
    store::sync_producers(&db, &[b.clone(), a.clone(), a.clone()], 5).unwrap();
    let id = store::ensure_queue(&mut db, "work", 5).unwrap();
    let expected = json!([{"type":"worker","script":"first"},{"type":"worker","script":"second"}]);
    let queue = data(local(&mut db, Method::GET, &format!("/{id}"), json!({}), 5)).await;
    assert_eq!(queue["producers"], expected);
    assert_eq!(queue["producers_total_count"], 2);
    assert!(
        store::sync_producers(
            &db,
            &[
                ("temporary".into(), "third".into()),
                ("invalid!".into(), "first".into())
            ],
            5
        )
        .is_err()
    );
    assert!(store::sync_producers(&db, &[("work".into(), "".into())], 5).is_err());
    drop(db);
    let mut db = Connection::open(file).unwrap();
    store::init(&db).unwrap();
    let list = data(local(&mut db, Method::GET, "", json!({}), 7)).await;
    assert_eq!(list, json!([queue]));
    store::configure_bindings(
        &db,
        &["FIRST=work".into(), "SECOND=work".into()],
        &Default::default(),
        7,
    )
    .unwrap();
    store::sync_producers(&db, &[], 7).unwrap();
    let cli = data(local(&mut db, Method::GET, &format!("/{id}"), json!({}), 7)).await;
    assert_eq!(cli["producers"], json!([{"type":"worker","script":"app"}]));
    store::configure_bindings(&db, &[], &Default::default(), 7).unwrap();
    store::sync_producers(&db, &[a], 7).unwrap();
    let queue = data(local(&mut db, Method::GET, &format!("/{id}"), json!({}), 7)).await;
    assert_eq!(queue["producers"], json!([expected[0]]));
    store::sync_producers(&db, &[], 7).unwrap();
    let queue = data(local(&mut db, Method::GET, &format!("/{id}"), json!({}), 7)).await;
    assert_eq!(queue["producers_total_count"], 0);
    assert_eq!(queue["producers"], json!([]));
}

#[tokio::test]
async fn memory_metrics_and_worker_defaults_use_only_test_time() {
    use axum::body::HttpBody;
    use std::{future::poll_fn, pin::Pin};
    let mut db = Connection::open_in_memory().unwrap();
    store::init(&db).unwrap();
    let id = store::ensure_queue(&mut db, "jobs", 0).unwrap();
    let consumer = data(local(
        &mut db,
        Method::POST,
        &format!("/{id}/consumers"),
        json!({"type":"worker","script_name":"receive"}),
        100,
    ))
    .await;
    assert_eq!(
        consumer["settings"],
        json!({"batch_size":10,"max_concurrency":null,
        "max_wait_time_ms":5000,"max_retries":3,"retry_delay":0})
    );
    let mut body = local(
        &mut db,
        Method::GET,
        &format!("/{id}/metrics"),
        json!({}),
        100,
    )
    .into_body();
    for count in 0..=1 {
        let frame = tokio::time::timeout(TIMEOUT, poll_fn(|cx| Pin::new(&mut body).poll_frame(cx)))
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .into_data()
            .unwrap();
        let event = std::str::from_utf8(&frame).unwrap();
        let metrics: Value =
            serde_json::from_str(event.trim().strip_prefix("data: ").unwrap()).unwrap();
        assert_eq!(metrics["backlog_count"], count);
        if count == 0 {
            store::send_batch(
                &mut db,
                "jobs",
                &json!([{"body":STANDARD.encode("hi"),"content_type":"text","delay_seconds":2}]),
                100,
            )
            .unwrap();
        }
    }
    assert!(store::consumers(&db, 7099).unwrap().is_empty());
    assert_eq!(
        store::consumers(&db, 7100).unwrap(),
        vec![json!({"queue_name":"jobs","script_name":"receive",
        "settings":consumer["settings"],"dead_letter_queue":""})]
    );
}

#[test]
fn invalid_worker_policy_changes_leave_the_original_consumer_and_dlq_intact() {
    let t = Twin::start(&[], &[]);
    let q = create(&t, "jobs", json!({}));
    let list = format!("{q}/consumers");
    let policy = json!({"batch_size":100,"max_wait_time_ms":60000,"max_concurrency":250,
        "max_retries":100,"retry_delay":86400});
    let original = post(
        &t,
        &list,
        json!({"type":"worker","script_name":"receive",
        "dead_letter_queue":"failed","settings":policy}),
    );
    let path = format!("{list}/{}", original["consumer_id"].as_str().unwrap());
    assert_eq!(original["settings"], policy);
    for settings in [
        json!({"batch_size":101}),
        json!({"max_concurrency":0}),
        json!({"max_concurrency":251}),
        json!({"max_wait_time_ms":60001}),
        json!({"max_wait_time_ms":1.5}),
        json!({"max_retries":-1}),
        json!({"retry_delay":86401}),
        json!({"visibility_timeout_ms":1}),
        json!({"max_batch_timeout":5}),
    ] {
        call(
            &t,
            Method::PUT,
            &path,
            json!({"type":"worker","script_name":"changed",
            "dead_letter_queue":"unwanted","settings":settings}),
            400,
        );
    }
    for bad in [
        json!({"type":"worker"}),
        json!({"type":"worker","script_name":"../invalid"}),
        json!({"type":"worker","script_name":"other","dead_letter_queue":"jobs"}),
        json!({"type":"http_pull","script_name":"receive"}),
    ] {
        call(&t, Method::PUT, &path, bad, 400);
    }
    assert_eq!(get(&t, &path), original);
    assert_eq!(get(&t, "?name=unwanted"), json!([]));
}

#[test]
fn discovery_rechecks_concurrency_and_recovers_an_interrupted_batch_at_its_deadline() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("queues.sqlite");
    let open = || {
        let db = Connection::open(&file).unwrap();
        store::init(&db).unwrap();
        db
    };
    let mut db = open();
    let id = store::ensure_queue(&mut db, "work", 0).unwrap();
    let policy = json!({"batch_size":2,"max_wait_time_ms":1250,"max_retries":1,
        "retry_delay":3,"max_concurrency":1});
    local(
        &mut db,
        Method::POST,
        &format!("/{id}/consumers"),
        json!({"type":"worker",
        "script_name":"consume","settings":policy,"dead_letter_queue":"failed"}),
        0,
    );
    let pause = |paused| json!({"settings":{"delivery_paused":paused}});
    local(&mut db, Method::PATCH, &format!("/{id}"), pause(true), 0);
    local(
        &mut db,
        Method::POST,
        &format!("/{id}/messages/batch"),
        json!({"messages":vec![text_message("item");4]}),
        10,
    );
    assert!(store::consumers(&db, 10).unwrap().is_empty());
    assert!(
        store::reserve(&mut db, "work", 2, 10, 3, 1, Some("failed"))
            .unwrap()
            .is_empty()
    );
    local(&mut db, Method::PATCH, &format!("/{id}"), pause(false), 10);
    let barrier = std::sync::Arc::new(Barrier::new(2));
    let jobs: Vec<_> = (0..2)
        .map(|_| {
            let barrier = barrier.clone();
            let mut connection = open();
            thread::spawn(move || {
                let ready = store::consumers(&connection, 10).unwrap();
                barrier.wait();
                let batch =
                    store::reserve(&mut connection, "work", 100, 10, 3, 1, Some("failed")).unwrap();
                (ready, batch)
            })
        })
        .collect();
    let mut held = Vec::new();
    for job in jobs {
        let (ready, batch) = job.join().unwrap();
        assert_eq!(
            ready,
            vec![json!({"queue_name":"work","script_name":"consume",
            "settings":policy,"dead_letter_queue":"failed"})]
        );
        assert!(batch.is_empty() || batch.len() == 2);
        held.extend(batch);
    }
    assert_eq!(held.len(), 2);
    let lease = |i: usize| held[i]["lease_id"].as_str().unwrap();
    store::settle(&mut db, "work", lease(0), None, 1, Some("failed"), 10).unwrap();
    // Losing the process before the second settlement leaves one slot busy.
    drop(db);
    let mut db = open();
    let deadline = 900_010;
    assert!(store::consumers(&db, deadline - 1).unwrap().is_empty());
    assert_eq!(store::consumers(&db, deadline).unwrap().len(), 1);
    let next = store::reserve(&mut db, "work", 2, deadline, 3, 1, Some("failed")).unwrap();
    assert_eq!(next.len(), 2);
    for message in next {
        assert_eq!(message["attempts"], 1);
        store::settle(
            &mut db,
            "work",
            message["lease_id"].as_str().unwrap(),
            None,
            1,
            Some("failed"),
            deadline,
        )
        .unwrap();
    }
    // A retry only starts filling the next batch once its delay has elapsed.
    assert!(store::consumers(&db, deadline + 4249).unwrap().is_empty());
    assert_eq!(store::consumers(&db, deadline + 4250).unwrap().len(), 1);
    let retry = store::reserve(&mut db, "work", 2, deadline + 4250, 3, 1, Some("failed")).unwrap();
    assert_eq!(retry[0]["id"], held[1]["id"]);
    assert_eq!(retry[0]["attempts"], 2);
    store::settle(
        &mut db,
        "work",
        lease(1),
        None,
        1,
        Some("failed"),
        deadline + 4250,
    )
    .unwrap();
    drop(db);
    let mut db = open();
    let dead = store::ensure_queue(&mut db, "failed", 0).unwrap();
    local(
        &mut db,
        Method::POST,
        &format!("/{dead}/consumers"),
        json!({"type":"worker",
        "script_name":"report","settings":{"max_wait_time_ms":0}}),
        deadline + 4250,
    );
    let final_deadline = deadline + 4250 + 900_000;
    assert!(
        store::consumers(&db, final_deadline - 1)
            .unwrap()
            .is_empty()
    );
    let ready = store::consumers(&db, final_deadline).unwrap();
    assert_eq!(ready.len(), 1);
    assert_eq!(ready[0]["script_name"], "report");
    let failed = store::reserve(&mut db, "failed", 10, final_deadline, 0, 0, None).unwrap();
    assert_eq!(failed.len(), 1);
    assert_eq!(failed[0]["attempts"], 1);
    assert_eq!(failed[0]["body"], STANDARD.encode("item"));
    assert!(store::consumers(&db, final_deadline).unwrap().is_empty());
}

#[test]
fn persisted_worker_dispatch_waits_for_a_script_and_retries_to_the_configured_dlq() {
    fn dispatch(t: &Twin) -> u64 {
        send(
            t.request(Method::POST, "/cdn-cgi/local/queues/dispatch")
                .header("x-test-time", t.now),
            200,
        )
        .json::<Value>()
        .unwrap()["dispatched"]
            .as_u64()
            .unwrap()
    }
    let mut t = Twin::start(&[], &[]);
    let q = create(&t, "ordered", json!({}));
    post(
        &t,
        &format!("{q}/consumers"),
        json!({
            "type":"worker","script_name":"retrying","dead_letter_queue":"failed",
            "settings":{"batch_size":2,"max_wait_time_ms":1250,"max_retries":1,"retry_delay":2}
        }),
    );
    let dead = format!(
        "/{}",
        get(&t, "?name=failed")[0]["queue_id"].as_str().unwrap()
    );
    post(
        &t,
        &format!("{dead}/consumers"),
        json!({"type":"http_pull"}),
    );
    post(
        &t,
        &format!("{q}/messages/batch"),
        json!({"messages":[text_message("ack"),text_message("retry")]}),
    );
    // Discovering an undeployed script must not lease either message.
    assert_eq!(dispatch(&t), 0);
    send(
        t.request(
            Method::PUT,
            "/client/v4/accounts/local/workers/scripts/retrying",
        )
        .bearer_auth(TOKEN)
        .header("content-type", "application/javascript+module")
        .body(
            r#"export default {
            queue(batch) {
                for (const msg of batch.messages) {
                    if (msg.body === "ack") msg.ack();
                    else msg.retry();
                }
            }
        };"#,
        ),
        200,
    );
    assert_eq!(dispatch(&t), 2);
    t.restart();
    t.now += 3249;
    assert_eq!(dispatch(&t), 0);
    assert_eq!(pull(&t, &dead), json!([]));
    t.now += 1;
    assert_eq!(dispatch(&t), 1);
    let failed = pull(&t, &dead);
    assert_eq!(failed.as_array().unwrap().len(), 1);
    assert_eq!(failed[0]["body"], "retry");
    assert_eq!(get(&t, &format!("{q}/metrics"))["backlog_count"], 0);
}

#[test]
fn legacy_leases_survive_upgrade_and_follow_a_renamed_dead_letter_queue() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("queues.sqlite");
    let mut db = Connection::open(&file).unwrap();
    store::init(&db).unwrap();
    store::send_batch(
        &mut db,
        "source",
        &json!([
            {"content_type":"text","body":STANDARD.encode("retry")},
            {"content_type":"text","body":STANDARD.encode("timeout")}
        ]),
        0,
    )
    .unwrap();
    let dead = store::ensure_queue(&mut db, "failed", 0).unwrap();
    let held = store::reserve(&mut db, "source", 2, 0, 0, 0, Some("failed")).unwrap();
    // Reproduce the on-disk schema from before invocation IDs existed.
    db.execute_batch("ALTER TABLE worker_policy DROP COLUMN batch")
        .unwrap();
    drop(db);
    let mut db = Connection::open(&file).unwrap();
    store::init(&db).unwrap();
    local(
        &mut db,
        Method::PATCH,
        &format!("/{dead}"),
        json!({"queue_name":"renamed"}),
        100,
    );
    // The running Worker still has the old name, as does its lost sibling.
    store::settle(
        &mut db,
        "source",
        held[0]["lease_id"].as_str().unwrap(),
        Some(0),
        0,
        Some("failed"),
        101,
    )
    .unwrap();
    drop(db);
    let mut db = Connection::open(file).unwrap();
    store::init(&db).unwrap();
    let messages = store::reserve(&mut db, "renamed", 10, 900_000, 0, 0, None).unwrap();
    assert_eq!(messages.len(), 2);
    assert_eq!(messages[0]["body"], STANDARD.encode("retry"));
    assert_eq!(messages[1]["body"], STANDARD.encode("timeout"));
}

const EVENTS: &str = "/client/v4/accounts/local/event_notifications/r2/tinyflare/configuration";

#[test]
fn upgrading_the_delete_trigger_keeps_pending_events_and_rollback_atomic() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("r2.sqlite");
    let mut db = Connection::open(&path).unwrap();
    db.execute_batch(
        "CREATE TABLE objects(bucket TEXT,key TEXT,data BLOB,etag TEXT,uploaded INTEGER,metadata TEXT,PRIMARY KEY(bucket,key));
         INSERT INTO objects VALUES('tinyflare','raw/a.json',x'00','etag',1,'{}');"
    ).unwrap();
    store::init_r2(&db).unwrap();
    db.execute_batch(
        r#"INSERT INTO notification_rules VALUES('r','tinyflare','q','{"actions":["DeleteObject"],"prefix":"raw/","suffix":".json"}');
        INSERT INTO notification_outbox(queue,body) VALUES('q','pending');
        CREATE TRIGGER notify_delete AFTER DELETE ON objects BEGIN
            INSERT INTO notification_outbox(queue,body) VALUES('q','legacy');
        END;"#
    ).unwrap();
    drop(db);
    db = Connection::open(&path).unwrap();
    store::init_r2(&db).unwrap();
    for (time, commit) in [(100, false), (200, true)] {
        let tx = db.transaction().unwrap();
        store::delete_object(&tx, "tinyflare", "raw/a.json", time).unwrap();
        store::delete_object(&tx, "tinyflare", "raw/a.json", time).unwrap();
        if commit {
            tx.commit().unwrap();
        }
    }
    let events = db
        .prepare("SELECT body FROM notification_outbox ORDER BY seq")
        .unwrap()
        .query_map([], |row| row.get::<_, String>(0))
        .unwrap()
        .collect::<rusqlite::Result<Vec<_>>>()
        .unwrap();
    assert_eq!(events.len(), 2);
    assert_eq!(events[0], "pending");
    let event: Value = serde_json::from_str(&events[1]).unwrap();
    assert_eq!(event["eventTime"], "1970-01-01T00:00:00.200Z");
}

fn notify(t: &Twin, method: Method, path: &str, data: Value, status: u16) -> Value {
    let mut request = t
        .request(method, path)
        .header("x-test-time", t.now)
        .bearer_auth(TOKEN);
    if !data.is_null() {
        request = request.json(&data)
    }
    let result = send(request, status).json::<Value>().unwrap();
    assert_eq!(result["success"], status == 200, "{result}");
    result["result"].clone()
}

#[test]
fn r2_notification_rules_survive_restart_match_committed_writes_and_release_producers() {
    let mut t = Twin::start(&[], &[]);
    let q = create(&t, "inbox", json!({}));
    post(&t, &format!("{q}/consumers"), json!({"type":"http_pull"}));
    let other = create(&t, "other", json!({}));
    let path = format!("{EVENTS}/queues{q}");
    send(t.request(Method::GET, &path), 401);
    for bad in [
        path.replace("/local/", "/other/"),
        path.replace("tinyflare", "missing"),
    ] {
        notify(&t, Method::GET, &bad, Value::Null, 404);
    }
    let create_rule = json!({"prefix":"raw/","suffix":".json","actions":["PutObject","CompleteMultipartUpload"],"description":"incoming"});
    let delete_rule = json!({"actions":["DeleteObject"],"prefix":"raw/"});
    for invalid in [
        json!({"actions":[]}),
        json!({"actions":["DeleteObject","DeleteObject"]}),
        json!({"actions":["Other"]}),
        json!({"actions":["PutObject"],"prefix":1}),
    ] {
        notify(
            &t,
            Method::PUT,
            &path,
            json!({"rules":[create_rule,invalid]}),
            400,
        );
    }
    assert_eq!(
        notify(&t, Method::GET, EVENTS, Value::Null, 200)["queues"],
        json!([])
    );
    notify(&t, Method::PUT, &path, json!({"rules":[create_rule]}), 200);
    notify(&t, Method::PUT, &path, json!({"rules":[delete_rule]}), 200);
    notify(
        &t,
        Method::PUT,
        &format!("{EVENTS}/queues{other}"),
        json!({"rules":[
            {"actions":["PutObject"],"prefix":"raw/sub/","suffix":"abc.json"}
        ]}),
        409,
    );
    let config = notify(&t, Method::GET, &path, Value::Null, 200);
    assert_eq!(config["queueName"], "inbox");
    assert_eq!(config["rules"][0]["description"], "incoming");
    assert_eq!(config["rules"].as_array().unwrap().len(), 2);
    assert_eq!(
        get(&t, &q)["producers"],
        json!([{"type":"r2_bucket","bucket_name":"tinyflare"}])
    );
    call(&t, Method::DELETE, &q, Value::Null, 409);
    for key in [
        "ignored.json",
        "raw/ignored.txt",
        "raw/a.json",
        "raw/a.json",
    ] {
        send(
            t.s3(Method::PUT, &format!("tinyflare/{key}")).body("item"),
            200,
        );
    }
    send(
        t.s3(Method::PUT, "tinyflare/raw/a.json")
            .header("if-none-match", "*")
            .body("reject"),
        412,
    );
    send(t.s3(Method::DELETE, "tinyflare/raw/a.json"), 204);
    send(t.s3(Method::DELETE, "tinyflare/raw/a.json"), 204);
    t.restart();
    let list = notify(&t, Method::GET, EVENTS, Value::Null, 200);
    assert_eq!(list, json!({"bucketName":"tinyflare","queues":[config]}));
    let messages = pull(&t, &q);
    assert_eq!(messages.as_array().unwrap().len(), 3, "{messages}");
    for (i, message) in messages.as_array().unwrap().iter().enumerate() {
        let body: Value =
            serde_json::from_slice(&STANDARD.decode(message["body"].as_str().unwrap()).unwrap())
                .unwrap();
        assert_eq!(body["account"], "local");
        assert_eq!(body["bucket"], "tinyflare");
        assert_eq!(body["object"]["key"], "raw/a.json");
        assert!(body.get("copySource").is_none());
        chrono::DateTime::parse_from_rfc3339(body["eventTime"].as_str().unwrap()).unwrap();
        if i == 2 {
            assert_eq!(body["action"], "DeleteObject");
            assert_eq!(body["object"], json!({"key":"raw/a.json"}));
        } else {
            assert_eq!(body["action"], "PutObject");
            assert_eq!(body["object"]["size"], 4);
            assert_eq!(body["object"]["eTag"].as_str().unwrap().len(), 32);
        }
    }
    notify(&t, Method::DELETE, &path, json!({}), 400);
    notify(
        &t,
        Method::DELETE,
        &path,
        json!({"ruleIds":[config["rules"][0]["ruleId"]]}),
        200,
    );
    send(t.s3(Method::PUT, "tinyflare/raw/b.json").body("item"), 200);
    assert_eq!(pull(&t, &q), json!([]));
    send(t.s3(Method::DELETE, "tinyflare/raw/b.json"), 204);
    notify(&t, Method::DELETE, &path, Value::Null, 200);
    assert_eq!(pull(&t, &q).as_array().unwrap().len(), 1);
    assert_eq!(get(&t, &q)["producers_total_count"], 0);
    t.restart();
    assert_eq!(pull(&t, &q), json!([]));
    call(&t, Method::DELETE, &q, Value::Null, 200);
}

#[test]
fn r2_notifications_reach_a_worker_and_keep_standalone_bindings_distinct() {
    let worker = r#"export default {
        async fetch(req,env) {
            const upload=await env.ARCHIVE.createMultipartUpload("inbox/file");
            const part=await upload.uploadPart(1,"part");
            await upload.complete([part]);
            await env.ARCHIVE.put("inbox/second","second");
            return new Response("ok");
        },
        async queue(batch,env){
            for(const msg of batch.messages) {
                await env.ARCHIVE.put("seen/"+msg.body.action,JSON.stringify(msg.body));
                msg.ack();
            }
        }
    };"#;
    let mut t = Twin::start(
        &[
            "--queue",
            "JOBS=jobs",
            "--queue",
            "EXTRA=jobs",
            "--consumer",
            "jobs:10",
        ],
        &[("app.mjs", worker)],
    );
    let id = get(&t, "")[0]["queue_id"].as_str().unwrap().to_string();
    let path = format!("{EVENTS}/queues/{id}");
    notify(
        &t,
        Method::PUT,
        &path,
        json!({"rules":[{"actions":["PutObject","CompleteMultipartUpload"],"prefix":"inbox/"}]}),
        200,
    );
    let info = notify(&t, Method::GET, &format!("{ROOT}/{id}"), Value::Null, 200);
    assert_eq!(
        info["producers"],
        json!([{"type":"worker","script":"app"},{"type":"r2_bucket","bucket_name":"tinyflare"}])
    );
    send(t.request(Method::GET, "/"), 200);
    t.restart();
    let dispatch = || {
        send(
            t.request(Method::POST, "/cdn-cgi/local/queues/dispatch")
                .header("x-test-time", t.now),
            200,
        )
        .json::<Value>()
        .unwrap()["dispatched"]
            .take()
    };
    assert_eq!(dispatch(), 2);
    assert_eq!(dispatch(), 0);
    for (action, key) in [("CompleteMultipartUpload", "file"), ("PutObject", "second")] {
        let body: Value =
            serde_json::from_slice(&t.read(&format!("tinyflare/seen/{action}"))).unwrap();
        assert_eq!(body["object"]["key"], format!("inbox/{key}"));
    }
}

#[test]
fn r2_notification_rule_limit_is_per_bucket_and_reusable() {
    let t = Twin::start(&["--r2", "OTHER=other"], &[]);
    let q = create(&t, "events", json!({}));
    let path = format!("{EVENTS}/queues{q}");
    let other = path.replace("tinyflare", "other");
    let rules: Vec<_> = (0..100)
        .map(|i| json!({"actions":["PutObject"],"prefix":format!("{i}/")}))
        .collect();
    notify(&t, Method::PUT, &path, json!({"rules":rules}), 200);
    let extra = json!({"rules":[{"actions":["DeleteObject"]}]});
    notify(&t, Method::PUT, &path, extra.clone(), 400);
    notify(&t, Method::PUT, &other, extra.clone(), 200);
    assert_eq!(get(&t, &q)["producers_total_count"], 2);
    let config = notify(&t, Method::GET, &path, Value::Null, 200);
    assert_eq!(config["rules"].as_array().unwrap().len(), 100);
    notify(
        &t,
        Method::DELETE,
        &path,
        json!({"ruleIds":[config["rules"][0]["ruleId"]]}),
        200,
    );
    notify(&t, Method::PUT, &path, extra, 200);
    notify(&t, Method::DELETE, &other, Value::Null, 200);
    assert_eq!(get(&t, &q)["producers_total_count"], 1);
}
