use super::*;

fn invoke(t: &Twin, path: &str, at: i64) -> Value {
    let request = t.request(Method::POST, path).header("x-test-time", at);
    send(request, 200).json().unwrap()
}

fn dispatch(t: &Twin, at: i64) -> usize {
    invoke(t, "/cdn-cgi/local/queues/dispatch", at)["dispatched"]
        .as_u64()
        .unwrap() as usize
}

#[test]
fn worker_queue_crosses_restart_and_settles_messages_individually() {
    let worker = r#"
    export default {
        async fetch(req,env){
            await env.JOBS.sendBatch([
              {body:"done",contentType:"text"},
              {body:{name:"again"},contentType:"json"},
              {body:new Uint8Array([0,255]),contentType:"bytes",delaySeconds:20}
            ]);
            await env.JOBS.send({name:"v8", data:new Map([["answer",42]])},{contentType:"v8"});
            const stats=await env.JOBS.metrics(); return new Response(env.LABEL+"-"+stats.backlogCount);
        },
        async queue(batch,env){
            for(const msg of batch.messages){
                const name=typeof msg.body==="string"?msg.body:
                   msg.body instanceof ArrayBuffer ? "bytes-"+new Uint8Array(msg.body)[1]:
                   msg.body.data ? "v8-"+msg.body.data.get("answer"):msg.body.name;
                await env.ARCHIVE.put("seen/"+batch.queue+"/"+name+"-"+msg.attempts,msg.id);
                if(name==="again" && msg.attempts===1) msg.retry({delaySeconds:10});
                else msg.ack();
            }
        }
    };"#;
    let mut t = Twin::start(
        &[
            "--queue",
            "JOBS=jobs",
            "--consumer",
            "jobs:10:2",
            "--var",
            "LABEL=ready",
        ],
        &[("app.mjs", worker)],
    );
    assert_eq!(
        send(t.request(Method::GET, "/"), 200).text().unwrap(),
        "ready-4"
    );
    let now = chrono::Utc::now().timestamp_millis();
    t.restart();
    assert_eq!(dispatch(&t, now), 3);
    assert_eq!(
        t.keys("tinyflare/?list-type=2"),
        ["seen/jobs/again-1", "seen/jobs/done-1", "seen/jobs/v8-42-1"]
    );
    assert_eq!(dispatch(&t, now + 9_999), 0);
    t.restart();
    assert_eq!(dispatch(&t, now + 10_000), 1);
    assert_eq!(
        t.read("tinyflare/seen/jobs/again-1"),
        t.read("tinyflare/seen/jobs/again-2")
    );
    assert_eq!(dispatch(&t, now + 21_000), 1);
    assert_eq!(t.keys("tinyflare/?list-type=2").len(), 5);
    assert!(!t.read("tinyflare/seen/jobs/bytes-255-1").is_empty());
    assert_eq!(dispatch(&t, now + 99_000), 0);
    send(t.request(Method::POST, "/__tinyflare/deliver"), 404);
}

#[test]
fn worker_queue_retries_then_dead_letters_once() {
    let worker = r#"
    export default {
        async fetch(req,env){
            await env.JOBS.send("failed",{contentType:"text"});
            return new Response("ok");
        },
        async queue(batch,env){
            if(batch.queue==="jobs"){ batch.retryAll({delaySeconds:1}); return; }
            for(const m of batch.messages){
              await env.ARCHIVE.put("dead/"+m.id,m.body);
            }
            batch.ackAll();
        }
    };"#;
    let mut t = Twin::start(
        &[
            "--queue",
            "JOBS=jobs",
            "--consumer",
            "jobs:1:1:dead",
            "--consumer",
            "dead",
        ],
        &[("app.mjs", worker)],
    );
    send(t.request(Method::GET, "/"), 200);
    let now = chrono::Utc::now().timestamp_millis();
    assert_eq!(dispatch(&t, now), 1);
    assert!(t.keys("tinyflare/?list-type=2").is_empty());
    t.restart();
    assert_eq!(dispatch(&t, now + 1000), 2);
    let keys = t.keys("tinyflare/?list-type=2");
    assert_eq!(keys.len(), 1);
    assert!(keys[0].starts_with("dead/"));
    assert_eq!(t.read(&format!("tinyflare/{}", keys[0])), b"failed");
    assert_eq!(dispatch(&t, now + 100_000), 0);
}

#[test]
fn queue_worker_sends_to_pipeline_after_restart_and_publishes_to_s3_once() {
    let worker = r#"
    export default {
        async fetch(req,env){
            await env.JOBS.send({station:"vlc",delta:-3},{contentType:"json"});
            return new Response("ok");
        },
        async queue(batch,env){
            await env.PRICES.send(batch.messages.map(m=>m.body));
            batch.ackAll();
        }
    };"#;
    let mut t = Twin::start(
        &[
            "--queue",
            "JOBS=jobs",
            "--consumer",
            "jobs",
            "--pipeline",
            "PRICES=prices",
        ],
        &[("app.mjs", worker)],
    );
    let create = |resource: &str, body: Value| {
        let req = t
            .request(
                Method::POST,
                &format!("/client/v4/accounts/local/pipelines/v1/{resource}"),
            )
            .bearer_auth(TOKEN)
            .json(&body);
        let r = req.send().unwrap();
        let status = r.status();
        let result = r.text().unwrap();
        assert!(status.is_success(), "{resource} {status} {result}");
    };
    create(
        "streams",
        json!({"name":"prices","schema":{"fields":[{"name":"station","type":"string","required":true},{"name":"delta","type":"int64","required":true}]},"worker_binding":{"enabled":true}}),
    );
    create(
        "sinks",
        json!({"name":"changes","type":"r2","config":{"bucket":"tinyflare","account_id":"local",
      "credentials":{"access_key_id":"tinyflare-dev","secret_access_key":"local-test-only"},
      "rolling_policy":{"interval_seconds":10}},"format":{"type":"json","compression":"uncompressed"}}),
    );
    create(
        "pipelines",
        json!({"name":"events","sql":"INSERT INTO changes SELECT station, delta * 2 AS doubled FROM prices WHERE delta < 0"}),
    );
    send(t.request(Method::GET, "/"), 200);
    t.restart();
    let now = chrono::Utc::now().timestamp_millis();
    assert_eq!(dispatch(&t, now), 1);
    assert!(t.keys("tinyflare/?list-type=2").is_empty());
    t.restart();
    let flush = "/cdn-cgi/local/pipelines/flush";
    invoke(&t, flush, now + 15_000);
    let keys = t.keys("tinyflare/?list-type=2");
    assert_eq!(keys.len(), 1);
    let row: Value = serde_json::from_slice(&t.read(&format!("tinyflare/{}", keys[0]))).unwrap();
    assert_eq!(row["station"], "vlc");
    assert_eq!(row["doubled"].as_f64(), Some(-6.0));
    t.restart();
    assert_eq!(dispatch(&t, now + 40_000), 0);
    invoke(&t, flush, now + 40_000);
    assert_eq!(keys, t.keys("tinyflare/?list-type=2"));
}

#[test]
fn worker_streams_before_completion_and_finishes_background_writes() {
    use std::io::Read;
    let worker = r#"
    export default {
        async fetch(req,env,ctx){
            const ready = (async () => {
                for (let i=0;i<200;i++) {
                    if (await env.ARCHIVE.head("release")) return;
                    await new Promise(resolve=>setTimeout(resolve,10));
                }
                throw new Error("Client never received the first chunk");
            })();
            ctx.waitUntil(ready.then(()=>env.ARCHIVE.put("complete",req.headers.get("x-write"))));
            return new Response(new ReadableStream({
                async start(c) {
                    const encoder = new TextEncoder();
                    c.enqueue(encoder.encode("first"));
                    await ready;
                    c.enqueue(encoder.encode("last"));
                    c.close();
                }
            }));
        }
    };"#;
    let t = Twin::start(&[], &[("stream.mjs", worker)]);
    let mut resp = send(
        t.request(Method::GET, "/").header("x-write", "durable"),
        200,
    );
    let mut first = [0; 5];
    resp.read_exact(&mut first).unwrap();
    assert_eq!(&first, b"first");
    send(t.s3(Method::PUT, "tinyflare/release").body("ok"), 200);
    let mut last = String::new();
    resp.read_to_string(&mut last).unwrap();
    assert_eq!(last, "last");
    for _ in 0..100 {
        if t.keys("tinyflare/?list-type=2")
            .iter()
            .any(|k| k == "complete")
        {
            break;
        }
        thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(t.read("tinyflare/complete"), b"durable");
}

#[test]
fn cron_tick_maps_last_weekday_and_sunday_to_real_scheduled_events() {
    let worker = r#"export default {
      async scheduled(event,env,ctx){
        ctx.waitUntil(env.ARCHIVE.put("tick/"+event.scheduledTime,event.cron));
      }
    };"#;
    let t = Twin::start(
        &["--cron", "0 18 * * friL", "--cron", "0 17 * * 1"],
        &[("clock.mjs", worker)],
    );
    for (date, expected) in [
        ("2026-12-18T18:00:00Z", None),
        ("2026-12-25T18:00:00Z", Some("0 18 * * friL")),
        ("2026-12-27T17:00:00Z", Some("0 17 * * 1")),
    ] {
        let at = chrono::DateTime::parse_from_rfc3339(date)
            .unwrap()
            .timestamp_millis();
        assert_eq!(
            invoke(&t, "/cdn-cgi/local/cron/tick", at)["fired"],
            u64::from(expected.is_some())
        );
        if let Some(expr) = expected {
            assert_eq!(t.read(&format!("tinyflare/tick/{at}")), expr.as_bytes());
        }
    }
}

#[test]
fn rejected_queue_handler_preserves_explicit_acks_and_retries_the_rest() {
    let source = r#"
        export default {
            async fetch(req,env) {
                await env.JOBS.sendBatch(["saved","pending"].map(body=>({body,contentType:"text"})));
                return new Response("queued");
            },
            async queue(batch,env) {
                for (const msg of batch.messages) {
                    if (msg.attempts===1 && msg.body==="pending") continue;
                    await env.ARCHIVE.put(msg.body, String(msg.attempts));
                    msg.ack();
                }
                if (batch.messages.some(m=>m.attempts===1)) throw new Error("planned failure");
            }
        };
    "#;
    let mut t = Twin::start(
        &["--queue", "JOBS=jobs", "--consumer", "jobs:10:2::3"],
        &[("app.mjs", source)],
    );
    send(t.request(Method::GET, "/"), 200);
    let at = chrono::Utc::now().timestamp_millis();
    assert_eq!(dispatch(&t, at), 2);
    t.restart();
    assert_eq!(dispatch(&t, at + 2999), 0);
    assert_eq!(dispatch(&t, at + 3000), 1);
    assert_eq!(t.read("tinyflare/saved"), b"1");
    assert_eq!(t.read("tinyflare/pending"), b"2");
    assert_eq!(dispatch(&t, at + 6000), 0);
}

#[test]
fn interrupted_worker_delivery_keeps_original_dead_letter_policy() {
    let source = r#"
    export default {
        async fetch(req,env){ await env.JOBS.send("lost",{contentType:"text"}); return new Response("ok"); },
        async queue(batch,env){
            if(batch.queue==="dead") {
                await env.ARCHIVE.put("recovered",batch.messages[0].body);
                return;
            }
            await env.ARCHIVE.put("started","yes");
            await new Promise(resolve=>setTimeout(resolve,30000));
        }
    };"#;
    let mut t = Twin::start(
        &[
            "--queue",
            "JOBS=jobs",
            "--consumer",
            "dead",
            "--consumer",
            "jobs:1:0:dead",
        ],
        &[("app.mjs", source)],
    );
    send(t.request(Method::GET, "/"), 200);
    let at = chrono::Utc::now().timestamp_millis();
    let req = t
        .request(Method::POST, "/cdn-cgi/local/queues/dispatch")
        .header("x-test-time", at);
    let pending = thread::spawn(move || req.send());
    for _ in 0..200 {
        if !t.keys("tinyflare/?list-type=2").is_empty() {
            break;
        }
        thread::sleep(Duration::from_millis(10));
    }
    assert_eq!(t.read("tinyflare/started"), b"yes");
    t.restart();
    let _ = pending.join().unwrap();
    assert_eq!(dispatch(&t, at + 899_999), 0);
    assert_eq!(dispatch(&t, at + 900_000), 1);
    assert_eq!(t.read("tinyflare/recovered"), b"lost");
    assert_eq!(dispatch(&t, at + 1_800_000), 0);
}
