use super::*;

const DOMAIN: &str = "edition.example.test";
const ROUTE: &str = "api.example.test";
const ROUTES: &str = "/client/v4/zones/z/workers/routes";
const SCRIPT: &str = "workers/scripts/edition";
const CRON: &str = "*/5 * * * *";
const INTERVAL: u64 = 5 * 60_000;

// Each event records the executing source, version-specific configuration and
// version metadata separately. A stale binding on otherwise new code must fail.
const SOURCE: &str = r#"
    const build = env => ({code:"__CODE__", label:env.LABEL, id:env.BUILD.id});
    export default {
        async fetch(req, env) {
            const url = new URL(req.url);
            const record = {
                build:build(env), host:url.hostname, path:url.pathname, query:url.search,
                seed:await (await env.STORE.get("seed")).text()
            };
            if (req.method === "POST") {
                const key = await req.text();
                await env.STORE.put("http/"+key, JSON.stringify(record));
                await env.JOBS.send({key, producer:build(env)}, {contentType:"json"});
                return Response.json(record, {status:201});
            }
            return Response.json(record);
        },
        async scheduled(event, env) {
            await env.STORE.put("cron/"+event.scheduledTime,
                JSON.stringify({build:build(env), cron:event.cron}));
        },
        async queue(batch, env) {
            for (const msg of batch.messages) {
                const key = "queue/"+msg.body.key+"/"+msg.attempts;
                await env.STORE.put(key, JSON.stringify({
                    build:build(env), queue:batch.queue, body:msg.body, id:msg.id
                }));
                if (msg.body.retry && msg.attempts === 1) msg.retry({delaySeconds:10});
                else msg.ack();
            }
        }
    };
"#;

fn account(t: &Twin, method: Method, path: &str) -> RequestBuilder {
    t.request(method, &format!("/client/v4/accounts/local/{path}"))
        .bearer_auth(TOKEN)
        .header("x-test-time", t.now)
}

fn result(req: RequestBuilder) -> Value {
    let mut response: Value = send(req, 200).json().unwrap();
    assert_eq!(response["success"], true, "{response}");
    response["result"].take()
}

fn upload(req: RequestBuilder, code: &str, label: &str) -> Value {
    let metadata = json!({
        "main_module":"app.js", "compatibility_date":"2025-11-11",
        "bindings":[
            {"type":"plain_text","name":"LABEL","text":label},
            {"type":"version_metadata","name":"BUILD"},
            {"type":"r2_bucket","name":"STORE","bucket_name":"tinyflare"},
            {"type":"queue","name":"JOBS","queue_name":"jobs"}
        ]
    });
    let source = SOURCE.replace("__CODE__", code);
    let body = format!(
        "--upload\r\nContent-Disposition: form-data; name=\"metadata\"\r\n\
         Content-Type: application/json\r\n\r\n{metadata}\r\n\
         --upload\r\nContent-Disposition: form-data; name=\"app.js\"; filename=\"app.js\"\r\n\
         Content-Type: application/javascript+module\r\n\r\n{source}\r\n--upload--\r\n"
    );
    result(
        req.header("Content-Type", "multipart/form-data; boundary=upload")
            .body(body),
    )
}

fn deployment(t: &Twin, version: &Value, percentage: u32) -> RequestBuilder {
    account(t, Method::POST, &format!("{SCRIPT}/deployments")).json(&json!({
        "strategy":"percentage", "versions":[{"version_id":version["id"],"percentage":percentage}]
    }))
}

fn staged() -> (Twin, String, Value, Value) {
    let fallback = "export default {fetch(){return new Response('unmatched',{status:418})}}";
    let mut t = Twin::start(&[], &[("fallback.mjs", fallback)]);
    // Queue bindings stamp sends with wall time. Dispatch on a future matching
    // UTC minute within retention, then advance only the test clock.
    t.now = (chrono::Utc::now().timestamp_millis() as u64 / INTERVAL + 2) * INTERVAL;
    let q = result(account(&t, Method::POST, "queues").json(&json!({"queue_name":"jobs"})));
    let queue = format!("queues/{}", q["queue_id"].as_str().unwrap());
    let first = upload(account(&t, Method::PUT, SCRIPT), "one", "stable");
    let second = upload(
        account(&t, Method::POST, &format!("{SCRIPT}/versions")),
        "two",
        "candidate",
    );
    let v1 = json!({"code":"one","label":"stable","id":first["version_id"].as_str().unwrap()});
    let v2 = json!({"code":"two","label":"candidate","id":second["id"].as_str().unwrap()});
    assert_ne!(v1["id"], v2["id"]);
    (t, queue, v1, v2)
}

fn consumer(t: &Twin, queue: &str) {
    result(
        account(t, Method::POST, &format!("{queue}/consumers")).json(&json!({
            "type":"worker","script_name":"edition",
            "settings":{"batch_size":1,"max_wait_time_ms":0,"max_retries":2}
        })),
    );
}

fn control(t: &Twin, path: &str, at: u64) -> Value {
    let req = t
        .request(Method::POST, &format!("/cdn-cgi/local/{path}"))
        .header("x-test-time", at);
    send(req, 200).json().unwrap()
}

fn object(t: &Twin, key: &str) -> Value {
    serde_json::from_slice(&t.read(&format!("tinyflare/{key}"))).unwrap()
}

fn check_events(t: &Twin, build: &Value, phase: &str) {
    let path = format!("/publish/{phase}");
    let req = t
        .request(Method::POST, &format!("{path}?city=vlc"))
        .header("host", DOMAIN)
        .body(phase.to_owned());
    let expected =
        json!({"build":build,"host":DOMAIN,"path":path,"query":"?city=vlc","seed":"initial"});
    assert_eq!(send(req, 201).json::<Value>().unwrap(), expected);
    assert_eq!(object(t, &format!("http/{phase}")), expected);

    let req = t
        .request(Method::GET, "/feed/current?area=es")
        .header("host", ROUTE);
    assert_eq!(
        send(req, 200).json::<Value>().unwrap(),
        json!({"build":build,"host":ROUTE,"path":"/feed/current","query":"?area=es","seed":"initial"})
    );

    assert_eq!(control(t, "cron/tick", t.now)["fired"], 1);
    assert_eq!(
        object(t, &format!("cron/{}", t.now)),
        json!({"build":build,"cron":CRON})
    );
    assert_eq!(control(t, "queues/dispatch", t.now)["dispatched"], 1);
    let delivery = object(t, &format!("queue/{phase}/1"));
    assert_eq!(delivery["build"], *build);
    assert_eq!(delivery["queue"], "jobs");
    assert_eq!(delivery["body"], json!({"key":phase,"producer":build}));
    assert_eq!(control(t, "queues/dispatch", t.now + 1)["dispatched"], 0);
}

#[test]
fn domains_routes_cron_and_queue_follow_the_deployment_across_restart_and_rollback() {
    let (mut t, queue, v1, v2) = staged();
    send(t.s3(Method::PUT, "tinyflare/seed").body("initial"), 200);
    result(
        account(&t, Method::PUT, "workers/domains")
            .json(&json!({"hostname":DOMAIN,"service":"edition","zone_id":"z"})),
    );
    result(
        t.request(Method::POST, ROUTES)
            .bearer_auth(TOKEN)
            .json(&json!({"pattern":format!("{ROUTE}/feed/*"),"script":"edition"})),
    );
    result(account(&t, Method::PUT, &format!("{SCRIPT}/schedules")).json(&json!([{"cron":CRON}])));
    consumer(&t, &queue);

    send(
        t.request(
            Method::PUT,
            &format!("/client/v4/accounts/local/{SCRIPT}/schedules"),
        )
        .bearer_auth("wrong")
        .json(&json!([])),
        401,
    );
    for (host, path) in [
        (ROUTE, "/feeds/current"),
        ("other.example.test", "/feed/current"),
    ] {
        send(t.request(Method::GET, path).header("host", host), 418);
    }
    assert_eq!(control(&t, "cron/tick", t.now - 60_000)["fired"], 0);
    send(deployment(&t, &v2, 90), 400);
    check_events(&t, &v1, "staged");

    result(deployment(&t, &v2, 100));
    t.now += INTERVAL;
    check_events(&t, &v2, "promoted");
    t.restart();
    t.now += INTERVAL;
    check_events(&t, &v2, "restarted");

    result(deployment(&t, &v1, 100));
    t.now += INTERVAL;
    check_events(&t, &v1, "restored");
    assert_eq!(object(&t, "queue/promoted/1")["build"], v2);
    assert_eq!(object(&t, "http/staged")["build"], v1);
    let info = result(account(&t, Method::GET, &queue));
    assert_eq!(info["producers_total_count"], 1);
    assert_eq!(
        info["producers"],
        json!([{"type":"worker","script":"edition"}])
    );
    assert_eq!(info["consumers"][0]["script_name"], "edition");
}

#[test]
fn pending_rest_message_retries_on_the_restored_version_after_restart() {
    let (mut t, queue, v1, v2) = staged();
    result(deployment(&t, &v2, 100));
    let body = json!({"key":"pending","retry":true});
    result(
        account(&t, Method::POST, &format!("{queue}/messages"))
            .json(&json!({"content_type":"json","body":body})),
    );
    assert_eq!(control(&t, "queues/dispatch", t.now)["dispatched"], 0);
    consumer(&t, &queue);
    assert_eq!(control(&t, "queues/dispatch", t.now)["dispatched"], 1);
    let first = object(&t, "queue/pending/1");
    assert_eq!(first["build"], v2);
    assert_eq!(first["body"], body);
    assert!(first["id"].is_string());

    t.restart();
    result(deployment(&t, &v1, 100));
    t.now += 9_999;
    assert_eq!(control(&t, "queues/dispatch", t.now)["dispatched"], 0);
    send(t.s3(Method::GET, "tinyflare/queue/pending/2"), 404);
    t.now += 1;
    assert_eq!(control(&t, "queues/dispatch", t.now)["dispatched"], 1);
    assert_eq!(
        object(&t, "queue/pending/2"),
        json!({"build":v1,"body":body,"id":first["id"],"queue":"jobs"})
    );
    t.restart();
    t.now += 900_000;
    assert_eq!(control(&t, "queues/dispatch", t.now)["dispatched"], 0);
    let metrics = result(account(&t, Method::GET, &format!("{queue}/metrics")));
    assert_eq!(metrics["backlog_count"], 0);
}
