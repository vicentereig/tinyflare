//! Trusted request recipes. Cassettes are comparison data, never executable input.
use reqwest::Method;
use serde_json::{Value, json};

pub enum Body {
    None,
    Json(Value),
    Bytes(&'static str, String),
}

pub struct Step {
    pub name: &'static str,
    pub method: Method,
    pub route: &'static str,
    pub body: Body,
    pub auth: bool,
    pub restart: bool,
    pub offset: u64,
}

impl Step {
    pub fn service(&self) -> &str {
        self.name.split_once('.').unwrap().0
    }

    pub fn rest(&self) -> bool {
        self.route.starts_with("/accounts/") || self.service() == "k2"
    }

    pub fn path(&self) -> String {
        let prefix = if self.service() == "k2" {
            "/k2/events"
        } else if self.rest() {
            "/client/v4"
        } else {
            ""
        };
        format!("{prefix}{}", self.route)
            .replace("{account_id}", "local")
            .replace("{bucket_name}", "tinyflare")
            .replace("{script_name}", "probe")
    }

    fn anonymous(mut self) -> Self {
        self.auth = false;
        self
    }
    fn after_restart(mut self) -> Self {
        self.restart = true;
        self
    }
}

fn get(name: &'static str, route: &'static str) -> Step {
    Step {
        name,
        route,
        method: Method::GET,
        body: Body::None,
        auth: true,
        restart: false,
        offset: 0,
    }
}

fn post(name: &'static str, route: &'static str, value: Value) -> Step {
    Step {
        method: Method::POST,
        body: Body::Json(value),
        ..get(name, route)
    }
}

fn put(name: &'static str, route: &'static str, mime: &'static str, data: &str) -> Step {
    Step {
        method: Method::PUT,
        body: Body::Bytes(mime, data.into()),
        ..get(name, route)
    }
}

const WORKER: &str = r#"export default {
  async fetch(req, env) {
    const path = new URL(req.url).pathname;
    if (path === '/redirect') return new Response(null,{status:302, headers:{location:'/ping'}});
    if (path === '/ping') return Response.json({alive:true});
    if (req.method === 'PUT') {
      const obj = await env.STORE.put('probe', req.body, {onlyIf:{etagDoesNotMatch:'*'}});
      return obj ? new Response(null,{status:201,headers:{etag:obj.httpEtag}})
                 : new Response(null,{status:412});
    }
    const obj = await env.STORE.get('probe');
    return obj ? new Response(obj.body,{headers:{etag:obj.httpEtag,'content-type':'text/plain'}})
               : new Response(null,{status:404});
  }
}"#;

pub fn steps() -> Vec<Step> {
    const SCRIPT: &str = "/accounts/{account_id}/workers/scripts/{script_name}";
    const OBJECT: &str = "/cdn-cgi/local/workers/probe/object";
    const QUEUES: &str = "/accounts/{account_id}/queues";
    const PULL: &str = "/accounts/{account_id}/queues/{queue_id}/messages/pull";
    const POLL: &str = "/subscriptions/{subscription_id}/consume";
    const CAT: &str = "/accounts/{account_id}/basin-catalog/{bucket_name}";
    const TABLE: &str = "/iceberg/local/tinyflare/v1/namespaces/fuel/tables/prices";
    const SQL: &str = "/api/v1/accounts/{account_id}/basin-sql/query/{bucket_name}";
    let meta = json!({"main_module":"probe.js","compatibility_date":"2025-11-11",
        "bindings":[{"type":"r2_bucket","name":"STORE","bucket_name":"tinyflare"}]});
    let multipart = format!(
        "--probe\r\nContent-Disposition: form-data; name=\"metadata\"\r\n\r\n{meta}\r\n\
        --probe\r\nContent-Disposition: form-data; name=\"probe.js\"; filename=\"probe.js\"\r\n\
        Content-Type: application/javascript+module\r\n\r\n{WORKER}\r\n--probe--\r\n"
    );
    let sub = json!({"name":"reader","start_at":{"type":"earliest"}});
    let poll = json!({"worker_id":"reader","max_records":10});
    let schema = json!({"fields":[{"name":"milli","type":"int64","required":true}]});
    let query = json!({"query":"SELECT milli FROM fuel.prices ORDER BY milli"});
    let mut steps = vec![
        put("workers.denied", SCRIPT, "application/javascript", "").anonymous(),
        put(
            "workers.upload",
            SCRIPT,
            "multipart/form-data; boundary=probe",
            &multipart,
        ),
        put(
            "workers.invalid",
            SCRIPT,
            "application/javascript",
            "invalid !",
        ),
        get(
            "workers.versions",
            "/accounts/{account_id}/workers/scripts/{script_name}/versions",
        ),
        get("workers.invoke", "/cdn-cgi/local/workers/probe/ping").anonymous(),
        get("workers.redirect", "/cdn-cgi/local/workers/probe/redirect").anonymous(),
        get("r2.absent", OBJECT).anonymous(),
        put("r2.create", OBJECT, "text/plain", "payload-A").anonymous(),
        put("r2.conflict", OBJECT, "text/plain", "payload-B").anonymous(),
        get("r2.read", OBJECT).anonymous().after_restart(),
        post("queues.create", QUEUES, json!({"queue_name":"jobs"})),
        post("queues.duplicate", QUEUES, json!({"queue_name":"jobs"})),
        get("queues.lookup", "/accounts/{account_id}/queues/{queue_id}"),
        post(
            "queues.consumer",
            "/accounts/{account_id}/queues/{queue_id}/consumers",
            json!({"type":"http_pull"}),
        ),
        post(
            "queues.push",
            "/accounts/{account_id}/queues/{queue_id}/messages",
            json!({"content_type":"text","body":"payload-A"}),
        ),
        post("queues.pull", PULL, json!({})),
        post(
            "queues.ack",
            "/accounts/{account_id}/queues/{queue_id}/messages/ack",
            json!({"acks":[{"lease_id":"{lease_id}"}],"retries":[]}),
        ),
        post("queues.empty", PULL, json!({})),
        post("k2.subscribe", "/subscriptions", sub.clone()),
        post("k2.repeat", "/subscriptions", sub),
        post(
            "k2.invalid",
            "/produce",
            json!({"records":[{"content":"YQ=="},{"content":"!"}]}),
        ),
        post(
            "k2.produce",
            "/produce",
            json!({"records":[{"content":"Yg=="}]}),
        ),
        post("k2.first", POLL, poll.clone()),
        post(
            "k2.nack",
            "/subscriptions/{subscription_id}/batches/{batch_id}/nack",
            json!({"worker_id":"reader"}),
        ),
        post("k2.again", POLL, poll.clone()).after_restart(),
        post(
            "k2.ack",
            "/subscriptions/{subscription_id}/batches/{batch_id}/ack",
            json!({"worker_id":"reader"}),
        ),
        post("k2.empty", POLL, poll),
        get("catalog.denied", CAT).anonymous(),
        post(
            "catalog.enable",
            "/accounts/{account_id}/basin-catalog/{bucket_name}/enable",
            json!({}),
        ),
        get("catalog.lookup", CAT),
        post(
            "pipelines.stream",
            "/accounts/{account_id}/pipelines/v1/streams",
            json!({"name":"events","schema":schema,"http":{"enabled":true,"authentication":true}}),
        ),
        post(
            "pipelines.sink",
            "/accounts/{account_id}/pipelines/v1/sinks",
            json!({"name":"archive","type":"basin_catalog","schema":schema,
                "format":{"type":"parquet","compression":"snappy"},
                "config":{"account_id":"local","bucket":"tinyflare","namespace":"fuel",
                    "table_name":"prices","token":"dummy-local-credential","rolling_policy":{"interval_seconds":60}}}),
        ),
        post(
            "pipelines.invalid",
            "/accounts/{account_id}/pipelines/v1/validate_sql",
            json!({"sql":"INSERT INTO archive SELECT missing FROM events"}),
        ),
        post(
            "pipelines.create",
            "/accounts/{account_id}/pipelines/v1/pipelines",
            json!({"name":"publish","sql":"INSERT INTO archive SELECT * FROM events"}),
        ),
        get(
            "pipelines.lookup",
            "/accounts/{account_id}/pipelines/v1/pipelines/{pipeline_id}",
        ),
        get("catalog.before", TABLE),
        post(
            "pipelines.ingest",
            "/basin/streams/{stream_id}",
            json!([{"milli":1523},{"milli":1490}]),
        ),
        post("sql.before", SQL, query.clone()),
        post(
            "pipelines.flush",
            "/cdn-cgi/local/pipelines/flush",
            json!({}),
        )
        .after_restart(),
        get("catalog.after", TABLE),
        post(
            "sql.invalid",
            SQL,
            json!({"query":"SELECT missing FROM fuel.prices"}),
        ),
        post("sql.read", SQL, query),
    ];
    let mut offset = 0;
    for step in &mut steps {
        if step.name == "pipelines.flush" {
            offset = 61_000;
        }
        step.offset = offset;
    }
    steps
}
