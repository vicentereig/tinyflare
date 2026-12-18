use super::*;
use apache_avro::Reader;
use axum::body::Bytes;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;

const CATALOG: &str = "/client/v4/accounts/local/basin-catalog/tinyflare";
const API: &str = "/client/v4/accounts/local/pipelines/v1";
const REST: &str = "/iceberg/local/tinyflare/v1";
const SQL: &str = "/api/v1/accounts/local/basin-sql/query/tinyflare";
const TABLE: &str = "/namespaces/fuel/tables/prices";

fn get(t: &Twin, path: &str) -> Value {
    send(t.request(Method::GET, path).bearer_auth(TOKEN), 200)
        .json()
        .unwrap()
}

fn post(t: &Twin, path: &str, body: Value, status: u16) -> Value {
    let response: Value = send(
        t.request(Method::POST, path)
            .bearer_auth(TOKEN)
            .header("x-test-time", t.now)
            .json(&body),
        status,
    )
    .json()
    .unwrap();
    assert_eq!(response["success"], status == 200, "{response}");
    response["result"].clone()
}

fn activate(t: &Twin) -> Value {
    post(t, &format!("{CATALOG}/enable"), json!({}), 200)
}

fn sink(name: &str, namespace: &str) -> Value {
    json!({"name":name,"type":"basin_catalog","format":{"type":"parquet","compression":"snappy"},
        "config":{"account_id":"local","bucket":"tinyflare","namespace":namespace,
            "token":"dummy-local-credential","table_name":"prices","rolling_policy":{"interval_seconds":60}}})
}

fn load(t: &Twin) -> Value {
    get(t, &format!("{REST}{TABLE}"))
}

fn read(t: &Twin, uri: &Value) -> Vec<u8> {
    t.read(uri.as_str().unwrap().strip_prefix("s3://").unwrap())
}

fn query(t: &Twin, statement: &str) -> Value {
    post(t, SQL, json!({"query":statement}), 200)
}

#[test]
fn catalog_activation_discovery_isolation_and_disable_preserve_identity() {
    let mut t = Twin::start(&[], &[]);
    for path in [CATALOG, &format!("{REST}/config"), SQL] {
        send(t.request(Method::GET, path), 401);
    }
    let sinks = &format!("{API}/sinks");
    post(&t, sinks, sink("prices_sink", "fuel"), 409);
    let active = activate(&t);
    assert_eq!(active["name"], "local_tinyflare");
    assert_eq!(
        active["catalog_uri"],
        format!("{}/iceberg/local/tinyflare", t.origin)
    );
    let advertised: Value = send(
        t.request(Method::GET, CATALOG)
            .bearer_auth(TOKEN)
            .header("host", "site.invalid:1234"),
        200,
    )
    .json()
    .unwrap();
    assert_eq!(advertised["result"]["catalog_uri"], active["catalog_uri"]);
    assert_eq!(get(&t, CATALOG)["result"]["status"], "active");
    let config = get(&t, &format!("{REST}/config?warehouse=local_tinyflare"));
    assert_eq!(config["defaults"], json!({}));
    send(
        t.request(Method::GET, &format!("{REST}/config?warehouse=other"))
            .bearer_auth(TOKEN),
        404,
    );
    assert_eq!(
        get(&t, &format!("{REST}/namespaces"))["namespaces"],
        json!([])
    );
    let created = post(&t, sinks, sink("prices_sink", "fuel"), 200);
    assert!(created["config"].get("token").is_none());
    post(&t, sinks, sink("duplicate", "fuel"), 409);
    post(&t, sinks, sink("other", "madrid"), 200);
    assert_eq!(
        get(&t, &format!("{REST}/namespaces"))["namespaces"],
        json!([["fuel"], ["madrid"]])
    );
    assert_eq!(
        get(&t, &format!("{REST}/namespaces/fuel/tables"))["identifiers"],
        json!([{"namespace":["fuel"],"name":"prices"}])
    );
    let empty = load(&t);
    assert_eq!(empty["metadata"]["format-version"], 2);
    assert_eq!(empty["metadata"]["snapshots"], json!([]));
    assert_eq!(
        serde_json::from_slice::<Value>(&read(&t, &empty["metadata-location"])).unwrap(),
        empty["metadata"]
    );
    send(
        t.request(Method::GET, "/iceberg/another/tinyflare/v1/namespaces")
            .bearer_auth(TOKEN),
        404,
    );
    send(
        t.request(Method::POST, &format!("{REST}{TABLE}"))
            .bearer_auth(TOKEN)
            .json(&json!({})),
        400,
    );
    send(
        t.request(Method::POST, &format!("{CATALOG}/disable"))
            .bearer_auth(TOKEN),
        204,
    );
    assert_eq!(get(&t, CATALOG)["result"]["status"], "inactive");
    send(
        t.request(Method::GET, &format!("{REST}{TABLE}"))
            .bearer_auth(TOKEN),
        404,
    );
    post(&t, SQL, json!({"query":"SELECT * FROM fuel.prices"}), 404);
    t.restart();
    assert_eq!(activate(&t)["id"], active["id"]);
    assert_eq!(load(&t), empty);
}

fn provision(t: &Twin, declared: bool) {
    activate(t);
    let schema = json!({"fields":[{"name":"station","type":"string","required":true},
        {"name":"id","type":"int32","required":true},{"name":"price","type":"float64"}]});
    let mut destination = sink("prices_sink", "fuel");
    if declared {
        destination["schema"] = schema.clone();
    }
    post(t, &format!("{API}/sinks"), destination, 200);
    post(
        t,
        &format!("{API}/streams"),
        json!({"name":"measurements","schema":schema}),
        200,
    );
    post(
        t,
        &format!("{API}/pipelines"),
        json!({"name":"publish",
        "sql":"INSERT INTO prices_sink SELECT * FROM measurements"}),
        200,
    );
}

fn flush(t: &Twin) {
    send(
        t.request(Method::POST, "/cdn-cgi/local/pipelines/flush")
            .bearer_auth(TOKEN)
            .header("x-test-time", t.now),
        200,
    );
}

fn ingest(t: &Twin, rows: Value) {
    let output = post(t, "/basin/streams/measurements", rows.clone(), 200);
    assert_eq!(output["accepted"], rows.as_array().unwrap().len());
}

#[test]
fn scoped_copy_survives_restart_and_reaches_sql_before_k2_ack() {
    use object_store::{ObjectStore, aws::AmazonS3Builder, path::Path};

    let worker = r#"export default {
        async queue(batch, env) {
            for (const msg of batch.messages) {
                const event = msg.body;
                const obj = await env.ARCHIVE.get(event.object.key);
                await env.PRICES.send(await obj.json());
                await env.ARCHIVE.put("receipt", JSON.stringify(event));
                msg.ack();
            }
        }
    };"#;
    let mut t = Twin::start(
        &["--pipeline", "PRICES=measurements"],
        &[("copy.mjs", worker)],
    );
    // Keep the independent SDK's wall-clock signature within the allowed skew.
    t.now = (chrono::Utc::now().timestamp_millis() - 120_000) as u64;
    let freeze = |t: &Twin, time| {
        send(
            t.request(Method::PUT, "/cdn-cgi/local/clock")
                .bearer_auth(TOKEN)
                .json(&json!({"time_ms":time})),
            200,
        );
    };
    freeze(&t, t.now);
    t.command.args(["--consumer", "copies:1"]);
    t.restart();
    provision(&t, true);
    let queues = get(&t, "/client/v4/accounts/local/queues");
    let queue = &queues["result"][0];
    let stamp = chrono::DateTime::from_timestamp_millis(t.now as i64)
        .unwrap()
        .to_rfc3339_opts(chrono::SecondsFormat::Millis, true);
    assert_eq!(queue["created_on"], stamp);
    let id = queue["queue_id"].as_str().unwrap();
    let rules = format!(
        "/client/v4/accounts/local/event_notifications/r2/tinyflare/configuration/queues/{id}"
    );
    send(
        t.request(Method::PUT, &rules)
            .bearer_auth(TOKEN)
            .json(&json!({"rules":[{"actions":["CopyObject"],"prefix":"ready/"}]})),
        200,
    );

    let issue = "/client/v4/accounts/local/r2/temp-access-credentials";
    let scope = json!({"bucket":"tinyflare","parentAccessKeyId":"tinyflare-dev",
        "ttlSeconds":60,"actions":["PutObject","CopyObject","GetObject"],
        "prefixes":["raw/","ready/"]});
    send(t.request(Method::POST, issue).json(&scope), 401);
    let response = send(
        t.request(Method::POST, issue)
            .bearer_auth(TOKEN)
            .json(&scope),
        200,
    );
    assert_eq!(response.headers()["cache-control"], "no-store");
    let session = response.json::<Value>().unwrap()["result"].take();
    let store = AmazonS3Builder::new()
        .with_bucket_name("tinyflare")
        .with_region("auto")
        .with_endpoint(format!("{}/cdn-cgi/local/r2/s3", t.origin))
        .with_access_key_id(session["accessKeyId"].as_str().unwrap())
        .with_secret_access_key(session["secretAccessKey"].as_str().unwrap())
        .with_token(session["sessionToken"].as_str().unwrap())
        .with_allow_http(true)
        .build()
        .unwrap();
    let io = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let source = Path::parse("raw/València latest.json").unwrap();
    let target = Path::from("ready/edition.json");
    let rows =
        json!([{"id":1,"station":"Altea","price":1.5},{"id":2,"station":"Vigo","price":1.4}]);
    io.block_on(async {
        store.put(&source, rows.to_string().into()).await.unwrap();
        assert!(matches!(
            store.copy(&source, &Path::from("private")).await,
            Err(object_store::Error::PermissionDenied { .. })
        ));
        store.copy(&source, &target).await.unwrap();
    });
    freeze(&t, t.now + 60_000);
    assert!(matches!(
        io.block_on(store.get(&target)),
        Err(object_store::Error::PermissionDenied { .. })
    ));
    let sub = t.subscribe("edition", "earliest");
    t.post("produce", json!({"records":[record(target.as_ref())]}), 200);
    let batch = t.consume(&sub, "reader", 1);
    assert_eq!(
        batch["records"][0]["content"],
        record(target.as_ref())["content"]
    );

    // Restart once with the R2 notification pending and again with buffered rows.
    t.restart();
    let dispatch = |t: &Twin| {
        send(
            t.request(Method::POST, "/cdn-cgi/local/queues/dispatch"),
            200,
        )
        .json::<Value>()
        .unwrap()["dispatched"]
            .take()
    };
    assert_eq!(dispatch(&t), 1);
    let receipt: Value = serde_json::from_slice(&t.read("tinyflare/receipt")).unwrap();
    assert_eq!(receipt["action"], "CopyObject");
    assert_eq!(receipt["eventTime"], stamp);
    assert_eq!(
        receipt["copySource"],
        json!({"bucket":"tinyflare","object":source.as_ref()})
    );
    assert_eq!(receipt["object"]["key"], target.as_ref());
    t.restart();
    t.now += 120_000;
    freeze(&t, t.now);
    assert_eq!(dispatch(&t), 0);
    flush(&t);
    assert_eq!(
        query(
            &t,
            "SELECT station, row_number() OVER (ORDER BY price) AS rn FROM fuel.prices ORDER BY rn"
        )["rows"],
        json!([{"station":"Vigo","rn":1},{"station":"Altea","rn":2}])
    );
    assert_eq!(t.consume(&sub, "reader", 1)["batch_id"], batch["batch_id"]);
    t.finish(&sub, &batch, "ack", "reader", 200);
    assert_eq!(t.consume(&sub, "reader", 1)["records"], json!([]));
}

fn avro(bytes: &[u8]) -> Vec<Value> {
    let reader = Reader::new(bytes).unwrap();
    assert_eq!(reader.user_metadata()["format-version"], b"2");
    let schema = serde_json::to_value(reader.writer_schema()).unwrap();
    assert!(
        schema["fields"]
            .as_array()
            .unwrap()
            .iter()
            .all(|f| f["field-id"].is_number())
    );
    if schema["name"] == "manifest_entry" {
        assert_eq!(schema["fields"][4]["type"]["fields"][1]["field-id"], 100);
    }
    reader
        .map(|row| apache_avro::from_value(&row.unwrap()).unwrap())
        .collect()
}

#[test]
fn catalog_two_iceberg_commits_are_readable_from_r2_and_survive_restart() {
    let mut t = Twin::start(&[], &[]);
    provision(&t, true);
    let initial = load(&t);
    ingest(
        &t,
        json!([{"id":2,"price":1.5,"station":"Altea"},{"id":1,"station":"Alzira"}]),
    );
    t.now += 59_999;
    flush(&t);
    assert_eq!(
        query(&t, "SELECT count(*) AS n FROM fuel.prices")["rows"],
        json!([{"n":0}])
    );
    assert_eq!(load(&t), initial);
    t.now += 1;
    flush(&t);
    let first = load(&t);
    assert_eq!(first["metadata"]["last-sequence-number"], 1, "{first}");
    t.restart();
    ingest(&t, json!([{"id":3,"station":"Cheste","price":1.75}]));
    t.now += 60_000;
    flush(&t);
    flush(&t);
    let latest = load(&t);
    let metadata = &latest["metadata"];
    assert_eq!(metadata["last-sequence-number"], 2);
    assert_eq!(
        metadata["metadata-log"][1]["metadata-file"],
        first["metadata-location"]
    );
    assert_eq!(
        metadata["refs"]["main"]["snapshot-id"],
        metadata["current-snapshot-id"]
    );
    assert_eq!(
        metadata["snapshots"][1]["parent-snapshot-id"],
        first["metadata"]["current-snapshot-id"]
    );
    let old_list = avro(&read(&t, &metadata["snapshots"][0]["manifest-list"]));
    let list = avro(&read(&t, &metadata["snapshots"][1]["manifest-list"]));
    assert_eq!(old_list.len(), 1);
    assert_eq!(list.len(), 2);
    assert_eq!(old_list[0], list[0]);
    assert_eq!(
        list[1]["added_snapshot_id"],
        metadata["current-snapshot-id"]
    );
    for (i, item) in list.iter().enumerate() {
        let bytes = read(&t, &item["manifest_path"]);
        assert_eq!(item["manifest_length"], bytes.len());
        let reader = Reader::new(bytes.as_slice()).unwrap();
        assert_eq!(reader.user_metadata()["content"], b"data");
        assert_eq!(
            serde_json::from_slice::<Value>(&reader.user_metadata()["schema"]).unwrap(),
            metadata["schemas"][0]
        );
        let entry = &avro(&bytes)[0];
        assert_eq!(entry["status"], 1);
        let file = &entry["data_file"];
        assert_eq!(file["file_format"], "PARQUET");
        assert_eq!(file["record_count"], 2 - i);
        let data = read(&t, &file["file_path"]);
        assert_eq!(file["file_size_in_bytes"], data.len());
        let builder = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(data)).unwrap();
        assert_eq!(
            builder.metadata().row_group(0).column(0).compression(),
            parquet::basic::Compression::SNAPPY
        );
        for (index, field) in builder
            .parquet_schema()
            .root_schema()
            .get_fields()
            .iter()
            .enumerate()
        {
            let spec = &metadata["schemas"][0]["fields"][index];
            assert_eq!(spec["id"], field.get_basic_info().id());
            assert_eq!(spec["name"], field.name());
        }
        let batch = builder.build().unwrap().next().unwrap().unwrap();
        assert_eq!(batch.num_rows(), 2 - i);
        assert_eq!(
            batch.column_by_name("id").unwrap().data_type(),
            &arrow::datatypes::DataType::Int32
        );
    }
    let detail = get(&t, &format!("{CATALOG}{TABLE}"));
    assert_eq!(
        detail["result"]["metadata_location"],
        latest["metadata-location"]
    );
    assert_eq!(detail["result"]["total_snapshots"], 2);
    let out = query(&t, "SELECT * FROM fuel.prices ORDER BY id");
    assert_eq!(out["metrics"]["files_scanned"], 2);
    assert_eq!(
        out["rows"],
        json!([{"id":1,"station":"Alzira","price":null},
        {"id":2,"station":"Altea","price":1.5},{"id":3,"station":"Cheste","price":1.75}])
    );
    assert_eq!(
        query(
            &t,
            "SELECT station AS place FROM fuel.prices WHERE id > 1 ORDER BY id DESC LIMIT 1"
        )["rows"],
        json!([{"place":"Cheste"}])
    );
    let manifest = avro(&read(&t, &list[0]["manifest_path"]));
    let data = manifest[0]["data_file"]["file_path"]
        .as_str()
        .unwrap()
        .strip_prefix("s3://")
        .unwrap();
    send(
        t.s3(Method::PUT, "tinyflare/loose.parquet")
            .body(t.read(data)),
        200,
    );
    assert_eq!(
        query(&t, "SELECT count(*) AS n FROM fuel.prices")["rows"],
        json!([{"n":3}])
    );
    send(t.s3(Method::DELETE, data), 204);
    post(&t, SQL, json!({"query":"SELECT * FROM fuel.prices"}), 400);
}

#[test]
fn catalog_sql_limits_and_inferred_schema() {
    let mut t = Twin::start(&[], &[]);
    provision(&t, false);
    let rows: Vec<_> = (0..501)
        .map(|id| json!({"id":id,"station":"X","price":1.25}))
        .collect();
    ingest(&t, Value::Array(rows));
    t.now += 60_000;
    flush(&t);
    let latest = load(&t);
    assert_eq!(latest["metadata"]["current-schema-id"], 1);
    assert_eq!(
        query(&t, "SELECT * FROM fuel.prices")["rows"]
            .as_array()
            .unwrap()
            .len(),
        500
    );
    assert_eq!(
        query(&t, "SELECT id FROM fuel.prices LIMIT 10000")["rows"]
            .as_array()
            .unwrap()
            .len(),
        501
    );
    for invalid in [
        "DROP TABLE fuel.prices",
        "SELECT * FROM fuel.prices LIMIT 0",
        "SELECT * FROM fuel.prices LIMIT 10001",
        "SELECT * FROM fuel.prices; SELECT 1",
        "SELECT * FROM other.prices",
        "SELECT unknown FROM fuel.prices",
    ] {
        post(&t, SQL, json!({"query":invalid}), 400);
    }
    assert_eq!(load(&t), latest);
}

#[test]
fn catalog_a_stale_table_pointer_rolls_back_the_whole_roll() {
    let mut t = Twin::start(&[], &[]);
    provision(&t, false);
    ingest(&t, json!([{"id":42,"station":"A","price":1.1}]));
    let before = load(&t);
    let objects = t.keys("tinyflare/?list-type=2");
    let db = rusqlite::Connection::open(t._dir.path().join("state/r2.sqlite")).unwrap();
    // Simulate a compare-and-swap which matched no row after staging all files.
    db.execute_batch(
        "CREATE TRIGGER stale_pointer BEFORE UPDATE OF metadata ON catalog_tables
        BEGIN SELECT RAISE(IGNORE); END;",
    )
    .unwrap();
    t.now += 60_000;
    flush(&t);
    assert_eq!(load(&t), before);
    assert_eq!(t.keys("tinyflare/?list-type=2"), objects);
    let batches: i64 = db
        .query_row("SELECT count(*) FROM catalog_batches", [], |r| r.get(0))
        .unwrap();
    assert_eq!(batches, 0);
    db.execute_batch("DROP TRIGGER stale_pointer").unwrap();
    let pipeline = &get(&t, &format!("{API}/pipelines"))["result"][0];
    assert_eq!(pipeline["status"], "failed");
    let pipeline_id = pipeline["id"].as_str().unwrap();
    post(
        &t,
        &format!("{API}/pipelines/{pipeline_id}/update_tables"),
        json!({}),
        200,
    );
    flush(&t);
    let committed = load(&t);
    assert_eq!(committed["metadata"]["last-sequence-number"], 1);
    // Re-deliver the same durable batch, then try changing its payload under
    // the same identity. Only the exact replay may be acknowledged.
    for (station, status) in [("A", "running"), ("B", "failed")] {
        let event = json!({"id":42,"station":station,"price":1.1});
        db.execute(
            "INSERT INTO basin_output(seq,pipeline,sink,received,event)
            SELECT 1,pipeline,sink,?,? FROM basin_routes",
            rusqlite::params![t.now - 60_000, event.to_string()],
        )
        .unwrap();
        flush(&t);
        assert_eq!(
            get(&t, &format!("{API}/pipelines/{pipeline_id}"))["result"]["status"],
            status
        );
        assert_eq!(load(&t), committed);
    }
    assert_eq!(
        query(&t, "SELECT station FROM fuel.prices")["rows"],
        json!([{"station":"A"}])
    );
}

#[test]
fn catalog_rest_keeps_full_history_when_api_prunes_snapshot_details() {
    let mut t = Twin::start(&[], &[]);
    activate(&t);
    post(
        &t,
        &format!("{API}/sinks"),
        sink("prices_sink", "fuel"),
        200,
    );
    post(
        &t,
        &format!("{API}/streams"),
        json!({"name":"measurements"}),
        200,
    );
    post(
        &t,
        &format!("{API}/pipelines"),
        json!({"name":"publish",
        "sql":"INSERT INTO prices_sink SELECT * FROM measurements"}),
        200,
    );
    for id in 1..=11 {
        ingest(&t, json!([{"id":id,"fuels":["diesel","unleaded"]}]));
        t.now += 60_000;
        flush(&t);
    }
    let full = load(&t);
    let url = format!("{REST}{TABLE}");
    let response = send(t.request(Method::GET, &url).bearer_auth(TOKEN), 200);
    let etag = response.headers()["etag"].clone();
    send(
        t.request(Method::GET, &url)
            .bearer_auth(TOKEN)
            .header("if-none-match", etag.clone()),
        304,
    );
    let refs = send(
        t.request(Method::GET, &format!("{url}?snapshots=refs"))
            .bearer_auth(TOKEN)
            .header("if-none-match", etag.clone()),
        200,
    );
    assert_ne!(refs.headers()["etag"], etag);
    let refs: Value = refs.json().unwrap();
    assert_eq!(
        refs["metadata"]["snapshots"],
        json!([full["metadata"]["snapshots"][10]])
    );
    send(
        t.request(Method::GET, &format!("{url}?snapshots=unknown"))
            .bearer_auth(TOKEN),
        400,
    );
    let metadata = &full["metadata"];
    assert_eq!(metadata["snapshots"].as_array().unwrap().len(), 11);
    assert_eq!(metadata["snapshots"][10]["summary"]["total-records"], "11");
    let value = &metadata["schemas"][1]["fields"][0];
    assert_eq!(value["name"], "value");
    assert_eq!(value["type"]["type"], "struct");
    let fuels = &value["type"]["fields"][0];
    assert_eq!(fuels["name"], "fuels");
    assert_eq!(fuels["type"]["type"], "list");
    assert_eq!(fuels["type"]["element-id"], metadata["last-column-id"]);
    assert_eq!(
        query(&t, "SELECT value FROM fuel.prices LIMIT 1 OFFSET 10")["rows"],
        json!([{"value":{"id":11,"fuels":["diesel","unleaded"]}}])
    );
    let detail = get(&t, &format!("{CATALOG}{TABLE}"));
    let pruned = &detail["result"];
    assert_eq!(pruned["total_snapshots"], 11);
    assert_eq!(pruned["returned_snapshots"], 10);
    for key in ["snapshots", "snapshot-log", "metadata-log"] {
        assert_eq!(
            pruned["metadata"][key].as_array().unwrap(),
            &metadata[key].as_array().unwrap()[1..]
        );
    }
}

fn rest_post(t: &Twin, path: &str, payload: Value, status: u16) -> Value {
    let response = send(
        t.request(Method::POST, &format!("{REST}{path}"))
            .bearer_auth(TOKEN)
            .header("x-test-time", t.now)
            .json(&payload),
        status,
    );
    if status == 204 {
        return Value::Null;
    }
    let body: Value = response.json().unwrap();
    if status >= 400 {
        assert_eq!(body["error"]["code"], status);
    }
    body
}

#[test]
fn catalog_writable_rest_namespace_transactions_and_schema_conflicts() {
    let mut t = Twin::start(&[], &[]);
    activate(&t);
    let ns = json!({"namespace":["fuel"],"properties":{"owner":"test"}});
    rest_post(&t, "/namespaces", json!({"namespace":["a","b"]}), 400);
    assert_eq!(rest_post(&t, "/namespaces", ns.clone(), 200), ns);
    rest_post(&t, "/namespaces", ns, 409);
    let changes = rest_post(
        &t,
        "/namespaces/fuel/properties",
        json!({"updates":{"day":"monday"},"removals":["owner","other"]}),
        200,
    );
    assert_eq!(
        changes,
        json!({"updated":["day"],"removed":["owner"],"missing":["other"]})
    );
    t.restart();
    assert_eq!(
        get(&t, &format!("{REST}/namespaces/fuel"))["properties"],
        json!({"day":"monday"})
    );
    let path = "/namespaces/fuel/tables";
    let mut create = json!({"name":"prices","schema":{"type":"struct","schema-id":0,"fields":[{"name":"id","id":1,"type":"int","required":true}]}});
    create["location"] = json!("s3://tinyflare/unrelated");
    rest_post(&t, path, create.clone(), 400);
    create.as_object_mut().unwrap().remove("location");
    let created = rest_post(&t, path, create.clone(), 200);
    rest_post(&t, path, create.clone(), 409);
    create["name"] = json!("other");
    rest_post(&t, path, create, 200);
    send(
        t.request(Method::HEAD, &format!("{REST}{TABLE}"))
            .bearer_auth(TOKEN),
        200,
    );
    send(
        t.request(Method::DELETE, &format!("{REST}/namespaces/fuel"))
            .bearer_auth(TOKEN),
        409,
    );
    let before = t.keys("tinyflare/?list-type=2");
    let id = json!({"namespace":["fuel"],"name":"prices"});
    let req = json!({"type":"assert-current-schema-id","current-schema-id":0});
    let schema = json!({"type":"struct","schema-id":1,"fields":[
        {"id":1,"name":"station","type":"long","required":true},
        {"id":2,"name":"city","type":"string","required":false}]});
    let change = json!({"identifier":id,"requirements":[req,{"type":"assert-table-uuid","uuid":created["metadata"]["table-uuid"]}],
        "updates":[{"action":"add-schema","schema":schema},{"action":"set-current-schema","schema-id":-1}]});
    let failed = json!({"identifier":{"namespace":["fuel"],"name":"other"},"requirements":[{"type":"assert-ref-snapshot-id","ref":"main","snapshot-id":123}],"updates":[]});
    rest_post(
        &t,
        "/transactions/commit",
        json!({"table-changes":[change,failed]}),
        409,
    );
    assert_eq!(t.keys("tinyflare/?list-type=2"), before);
    assert_eq!(load(&t), created);
    let next = rest_post(&t, TABLE, change.clone(), 200);
    assert_eq!(next["metadata"]["schemas"][1], schema);
    assert_eq!(next["metadata"]["last-column-id"], 2);
    assert_eq!(
        rest_post(&t, TABLE, change, 409)["error"]["type"],
        "CommitFailedException"
    );
    for update in [
        json!({"action":"set-properties","updates":{"write.data.path":"s3://tinyflare/bad"}}),
        json!({"action":"set-location","location":"/tmp"}),
        json!({"action":"add-schema","schema":{"type":"struct","schema-id":2,"fields":[{"id":1,"name":"station","required":true,"type":"int"}]}}),
        json!({"action":"set-current-schema","schema-id":-1}),
        json!({"action":"add-spec","spec":{"spec-id":1,"fields":[{"source-id":3,"field-id":1000,"transform":"identity","name":"wrong"}]}}),
    ] {
        rest_post(
            &t,
            TABLE,
            json!({"requirements":[],"updates":[update]}),
            400,
        );
    }
    let location = next["metadata"]["location"].as_str().unwrap();
    for uri in [
        "https://example.invalid/snap",
        "file:///tmp/no",
        "s3://tinyflare/secret",
        &format!("{location}/metadata/../bad"),
        &format!("{location}/%2e%2e/bad"),
    ] {
        rest_post(
            &t,
            TABLE,
            json!({"requirements":[],"updates":[{"action":"add-snapshot","snapshot":{"snapshot-id":3,"sequence-number":1,"manifest-list":uri,"timestamp-ms":t.now,"summary":{"operation":"append"}}}]}),
            400,
        );
    }
    t.restart();
    assert_eq!(load(&t), next);
    let renamed = json!({"namespace":["fuel"],"name":"renamed"});
    rest_post(
        &t,
        "/tables/rename",
        json!({"source":id,"destination":renamed}),
        204,
    );
    for name in ["renamed", "other"] {
        send(
            t.request(Method::DELETE, &format!("{REST}{path}/{name}"))
                .bearer_auth(TOKEN),
            204,
        );
    }
    assert_eq!(
        serde_json::from_slice::<Value>(&read(&t, &next["metadata-location"])).unwrap(),
        next["metadata"]
    );
    send(
        t.request(Method::DELETE, &format!("{REST}/namespaces/fuel"))
            .bearer_auth(TOKEN),
        204,
    );
    assert_eq!(
        get(&t, &format!("{REST}/namespaces"))["namespaces"],
        json!([])
    );
}

fn partition_sink(t: &Twin) {
    rest_post(
        t,
        TABLE,
        json!({"requirements":[{"type":"assert-default-spec-id","default-spec-id":0}],
        "updates":[{"action":"add-spec","spec":{"spec-id":1,"fields":[
            {"field-id":1000,"source-id":1,"name":"place","transform":"identity"},
            {"field-id":1001,"source-id":2,"name":"bin","transform":"truncate[10]"}]}},
            {"action":"set-default-spec","spec-id":-1}]}),
        200,
    );
}

fn queue_maintenance(t: &Twin, op: &str) -> String {
    let url = format!("{CATALOG}{TABLE}/maintenance-configs/{op}/queue");
    let id = uuid::Uuid::new_v4().to_string();
    let result: Value = send(
        t.request(Method::POST, &url)
            .bearer_auth(TOKEN)
            .header("x-test-time", t.now)
            .json(&json!({"request_id":id})),
        202,
    )
    .json()
    .unwrap();
    assert_eq!(result["result"]["request_id"], id);
    assert_eq!(result["result"]["queued"], true);
    id
}

fn runs(t: &Twin) -> Value {
    let url = format!("{CATALOG}{TABLE}/maintenance-runs?page_size=1");
    let result: Value = send(
        t.request(Method::GET, &url)
            .bearer_auth(TOKEN)
            .header("x-test-time", t.now),
        200,
    )
    .json()
    .unwrap();
    result["result"].clone()
}

#[test]
fn catalog_partitioned_roll_maintenance_failure_recovery_and_expiration() {
    let mut t = Twin::start(&[], &[]);
    provision(&t, true);
    partition_sink(&t);
    for id in [-1, -2] {
        ingest(
            &t,
            json!([{"id":id,"station":"A"},{"id":-id,"station":"B"}]),
        );
        t.now += 60_000;
        flush(&t);
    }
    let before = load(&t);
    let list = avro(&read(
        &t,
        &before["metadata"]["snapshots"][1]["manifest-list"],
    ));
    assert_eq!(list.len(), 2);
    let mut files = vec![];
    for m in list {
        assert_eq!(m["partition_spec_id"], 1);
        assert_eq!(m["added_files_count"], 2);
        let entries = avro(&read(&t, &m["manifest_path"]));
        assert_eq!(
            entries[0]["data_file"]["partition"],
            json!({"place":"A","bin":-10})
        );
        assert_eq!(
            entries[1]["data_file"]["partition"],
            json!({"place":"B","bin":0})
        );
        files.push(entries[0]["data_file"]["file_path"].clone());
    }
    let query_text = "SELECT count(*) AS n FROM fuel.prices";
    assert_eq!(query(&t, query_text)["rows"], json!([{"n":4}]));
    let url = format!("{CATALOG}/maintenance-configs");
    post(&t, &url, json!({"compaction":{"target_size_mb":"67"}}), 400);
    post(&t, &url, json!({"compaction":{"target_size_mb":"64"}}), 200);
    let table_config = format!("{CATALOG}{TABLE}/maintenance-configs");
    let cfg = post(
        &t,
        &table_config,
        json!({"snapshot_expiration":{"max_snapshot_age":"1s","min_snapshots_to_keep":1}}),
        200,
    );
    assert_eq!(cfg["compaction"]["target_size_mb"], "64");
    post(
        &t,
        &format!("{CATALOG}/credential"),
        json!({"token":"offline"}),
        200,
    );
    let db = rusqlite::Connection::open(t._dir.path().join("state/r2.sqlite")).unwrap();
    db.execute_batch("CREATE TRIGGER stale_maintenance BEFORE UPDATE OF metadata ON catalog_tables BEGIN SELECT RAISE(IGNORE); END;").unwrap();
    let keys = t.keys("tinyflare/?list-type=2");
    let req = queue_maintenance(&t, "compaction");
    t.restart();
    let failed = runs(&t);
    assert_eq!(failed["runs"][0]["request_id"], req);
    assert_eq!(failed["runs"][0]["status"], "failed");
    assert_eq!(load(&t), before);
    assert_eq!(t.keys("tinyflare/?list-type=2"), keys);
    db.execute_batch("DROP TRIGGER stale_maintenance").unwrap();
    queue_maintenance(&t, "compaction");
    let result = runs(&t);
    assert_eq!(result["runs"][0]["status"], "succeeded", "{result}");
    assert!(result["next_page_token"].is_string());
    let latest = load(&t);
    assert_eq!(
        latest["metadata"]["snapshots"][2]["summary"]["operation"],
        "replace"
    );
    assert_eq!(query(&t, query_text)["metrics"]["files_scanned"], 2);
    let old = read(&t, &files[0]);
    let loose = format!(
        "{}/data/loose.parquet",
        latest["metadata"]["location"]
            .as_str()
            .unwrap()
            .strip_prefix("s3://")
            .unwrap()
    );
    send(t.s3(Method::PUT, &loose).body(old.clone()), 200);
    t.now += 60_000;
    queue_maintenance(&t, "snapshot_expiration");
    let result = runs(&t);
    assert_eq!(result["runs"][0]["status"], "succeeded", "{result}");
    t.restart();
    assert_eq!(
        load(&t)["metadata"]["snapshots"].as_array().unwrap().len(),
        1
    );
    assert_eq!(t.read(&loose), old);
    send(
        t.s3(
            Method::GET,
            files[0].as_str().unwrap().strip_prefix("s3://").unwrap(),
        ),
        404,
    );
    assert_eq!(query(&t, query_text)["rows"], json!([{"n":4}]));
    ingest(&t, json!([{"id":99,"station":"C"}]));
    t.now += 60_000;
    flush(&t);
    assert_eq!(query(&t, query_text)["rows"], json!([{"n":5}]));
}

// Optional external client. The interpreter and its packages must already be
// installed. No dependency resolution or cloud credential lookup during tests.
#[test]
#[ignore = "requires PyIceberg, PyArrow and s3fs in PYICEBERG_PYTHON"]
fn catalog_pyiceberg_reads_pipeline_files_and_commits_partitioned_snapshots() {
    let mut t = Twin::start(&[], &[]);
    provision(&t, true);
    partition_sink(&t);
    ingest(
        &t,
        json!([{"id":11,"station":"Altea","price":1.5},{"id":3,"station":"Vigo"}]),
    );
    t.now += 60_000;
    flush(&t);
    let status =
        Command::new(std::env::var("PYICEBERG_PYTHON").unwrap_or_else(|_| "python3".into()))
            .env("AWS_EC2_METADATA_DISABLED", "true")
            .env("AWS_RESPONSE_CHECKSUM_VALIDATION", "when_required")
            .env("AWS_REQUEST_CHECKSUM_CALCULATION", "when_required")
            .env("NO_PROXY", "127.0.0.1,localhost")
            .env("HOME", t._dir.path())
            .arg("-c")
            .arg(
                r#"
import sys
import pyarrow as pa
from pyiceberg.catalog.rest import RestCatalog
from pyiceberg.types import StringType
from pyiceberg.transforms import IdentityTransform
catalog = RestCatalog("local", uri=sys.argv[1] + "/iceberg/local/tinyflare",
    warehouse="local_tinyflare", token="tinyflare-local", **{
        "rest-page-size":"1", "py-io-impl":"pyiceberg.io.fsspec.FsspecFileIO"})
assert catalog.namespace_exists("fuel")
assert catalog.table_exists("fuel.prices")
prices=catalog.load_table("fuel.prices")
config = catalog.load_credentials("fuel.prices", prices.metadata_location)
assert config["s3.session-token"] and config["s3.endpoint"] == sys.argv[1] + "/cdn-cgi/local/r2/s3"
assert prices.io.properties["s3.access-key-id"] == "tinyflare-dev"
assert sorted(prices.scan().to_arrow()["id"].to_pylist()) == [3,11]
assert prices.scan(row_filter="station = 'Vigo'").to_arrow()["id"].to_pylist()==[3]
catalog.create_namespace("client")
data=pa.table({"city":["Altea","Vigo"],"units":[4,8]})
with catalog.create_table_transaction("client.orders",schema=data.schema) as tx:
    tx.append(data)
orders=catalog.load_table("client.orders")
with orders.update_schema() as edit:
    edit.rename_column("units","n")
    edit.add_column("description",StringType())
with orders.update_spec() as edit:
    edit.add_field("city",IdentityTransform(),"city")
orders.append(pa.table({"city":["Vigo","Altea"],"n":[3,6],"description":["x","y"]}))
loaded=catalog.load_table("client.orders")
assert sorted(loaded.scan().to_arrow()["n"].to_pylist()) == [3,4,6,8]
assert len(loaded.metadata.snapshots) == 2
replacement=catalog.create_table("client.replaced",schema=data.schema)
replacement.append(data)
replacement.overwrite(pa.table({"city":["Madrid"],"units":[7]}))
assert catalog.load_table("client.replaced").scan().to_arrow().to_pylist()==[{"city":"Madrid","units":7}]
assert catalog.list_namespaces() == [("client",), ("fuel",)]
assert catalog.list_tables("client") == [("client","orders"), ("client","replaced")]
assert catalog.list_namespaces("fuel") == []
"#,
            )
            .arg(&t.origin)
            .status()
            .unwrap();
    assert!(status.success());
    t.restart();
    assert_eq!(
        query(&t, "SELECT city,units FROM client.replaced")["rows"],
        json!([{"city":"Madrid","units":7}])
    );
    assert_eq!(
        query(&t, "SELECT n FROM client.orders ORDER BY n")["rows"],
        json!([{"n":3},{"n":4},{"n":6},{"n":8}])
    );
}

#[test]
fn catalog_client_manifest_commit_validates_membership_and_serializes_writers() {
    let mut t = Twin::start(&[], &[]);
    provision(&t, true);
    ingest(&t, json!([{"id":2,"station":"Altea","price":1.5}]));
    t.now += 60_000;
    flush(&t);
    let initial = load(&t);
    let m = &initial["metadata"];
    let root = m["location"].as_str().unwrap();
    let bytes = read(&t, &m["snapshots"][0]["manifest-list"]);
    // A REST client can replace a manifest list while retaining an old data manifest.
    let upload = |id: i64, foreign: bool| {
        let mut reader = Reader::new(&bytes[..]).unwrap();
        let mut record = reader.next().unwrap().unwrap();
        if foreign {
            use apache_avro::types::Value as Avro;
            let Avro::Record(ref mut fields) = record else {
                panic!()
            };
            fields
                .iter_mut()
                .find(|(k, _)| k == "manifest_path")
                .unwrap()
                .1 = Avro::String("s3://tinyflare/other/manifest.avro".into());
        }
        let mut writer = apache_avro::Writer::new(reader.writer_schema(), vec![]);
        for (k, v) in [
            ("snapshot-id", id),
            ("parent-snapshot-id", 1),
            ("sequence-number", 2),
            ("format-version", 2),
        ] {
            writer.add_user_metadata(k.into(), v.to_string()).unwrap();
        }
        writer.append(record).unwrap();
        let path = format!("{root}/metadata/client-{id}.avro");
        send(
            t.s3(Method::PUT, path.strip_prefix("s3://").unwrap())
                .body(writer.into_inner().unwrap()),
            200,
        );
        json!({"requirements":[{"type":"assert-ref-snapshot-id","ref":"main","snapshot-id":1}],
            "updates":[{"action":"add-snapshot","snapshot":{"snapshot-id":id,"parent-snapshot-id":1,
            "sequence-number":2,"timestamp-ms":t.now,"schema-id":0,"manifest-list":path,
            "summary":{"operation":"replace","total-records":"1","total-data-files":"1"}}},
            {"action":"set-snapshot-ref","ref-name":"main","snapshot-id":id,"type":"branch"}]})
    };
    let rejected = rest_post(&t, TABLE, upload(40, true), 400);
    assert_eq!(rejected["error"]["message"], "Object outside table");
    assert_eq!(load(&t), initial);
    let barrier = std::sync::Arc::new(Barrier::new(2));
    let handles = [41, 42].map(|id| {
        let req = t
            .request(Method::POST, &format!("{REST}{TABLE}"))
            .bearer_auth(TOKEN)
            .header("x-test-time", t.now)
            .json(&upload(id, false));
        let barrier = barrier.clone();
        thread::spawn(move || {
            barrier.wait();
            req.send().unwrap().status().as_u16()
        })
    });
    let mut statuses = handles.map(|h| h.join().unwrap());
    statuses.sort();
    assert_eq!(statuses, [200, 409]);
    let committed = load(&t);
    let winner = &committed["metadata"]["current-snapshot-id"];
    assert!(winner == 41 || winner == 42);
    rest_post(
        &t,
        TABLE,
        json!({"requirements":[],"updates":[{"action":"remove-snapshots","snapshot-ids":[winner]}]}),
        409,
    );
    t.restart();
    assert_eq!(load(&t), committed);
    ingest(&t, json!([{"id":3,"station":"B"}]));
    t.now += 60_000;
    flush(&t);
    let next = load(&t);
    assert_eq!(
        next["metadata"]["snapshots"][2]["parent-snapshot-id"],
        *winner
    );
    assert_eq!(
        next["metadata"]["snapshots"][2]["summary"]["total-records"],
        "2"
    );
    assert_eq!(
        query(&t, "SELECT count(*) AS n FROM fuel.prices")["rows"],
        json!([{"n":2}])
    );
}

#[test]
fn catalog_automatic_maintenance_keeps_referenced_files_across_partition_changes() {
    let mut t = Twin::start(&[], &[]);
    provision(&t, true);
    ingest(&t, json!([{"id":99,"station":"unpartitioned"}]));
    t.now += 60_000;
    flush(&t);
    let initial = load(&t);
    let old_snapshot = &initial["metadata"]["snapshots"][0];
    let old_manifest = avro(&read(&t, &old_snapshot["manifest-list"]));
    let old_entry = avro(&read(&t, &old_manifest[0]["manifest_path"]));
    let old_file = &old_entry[0]["data_file"]["file_path"];
    partition_sink(&t);
    for id in [1, 2] {
        ingest(&t, json!([{"id":id,"station":"A"}]));
        t.now += 60_000;
        flush(&t);
    }
    rest_post(
        &t,
        TABLE,
        json!({"requirements":[],"updates":[
            {"action":"set-snapshot-ref","ref-name":"keep","type":"tag","snapshot-id":2}
        ]}),
        200,
    );
    post(
        &t,
        &format!("{CATALOG}/credential"),
        json!({"token":"offline"}),
        200,
    );
    post(
        &t,
        &format!("{CATALOG}/maintenance-configs"),
        json!({
            "compaction":{"state":"enabled","target_size_mb":"64"},
            "snapshot_expiration":{"state":"enabled","max_snapshot_age":"1s","min_snapshots_to_keep":1}
        }),
        200,
    );
    t.now += 60_000;
    let history = runs(&t);
    assert_eq!(history["runs"][0]["status"], "succeeded", "{history}");
    assert!(history["runs"][0]["request_id"].is_null());
    let latest = load(&t);
    let snapshots = latest["metadata"]["snapshots"].as_array().unwrap();
    assert_eq!(snapshots.len(), 2, "{latest}");
    assert_eq!(snapshots[0]["snapshot-id"], 2);
    assert_eq!(snapshots[1]["snapshot-id"], 4);
    let manifests = avro(&read(&t, &snapshots[1]["manifest-list"]));
    assert_eq!(manifests.len(), 2);
    assert_eq!(manifests[0]["existing_files_count"], 1);
    assert_eq!(manifests[0]["min_sequence_number"], 1);
    assert_eq!(manifests[1]["added_files_count"], 1);
    rest_post(
        &t,
        TABLE,
        json!({"requirements":[],"updates":[{"action":"remove-snapshot-ref","ref-name":"keep"}]}),
        200,
    );
    t.now += 3_600_000;
    t.restart();
    let history = runs(&t);
    assert_eq!(history["runs"][0]["status"], "succeeded", "{history}");
    assert_eq!(
        load(&t)["metadata"]["snapshots"].as_array().unwrap().len(),
        1
    );
    assert!(!read(&t, old_file).is_empty());
    assert_eq!(
        query(&t, "SELECT id FROM fuel.prices ORDER BY id")["rows"],
        json!([{"id":1},{"id":2},{"id":99}])
    );
}

#[test]
fn catalog_delete_and_explicit_purge_have_separate_storage_effects() {
    let mut t = Twin::start(&[], &[]);
    let active = post(
        &t,
        &format!("{CATALOG}/enable"),
        json!({"credential":{"token":"offline"}}),
        200,
    );
    assert_eq!(
        get(&t, &format!("{CATALOG}/credential/status"))["result"]["status"],
        "valid"
    );
    rest_post(&t, "/namespaces", json!({"namespace":["fuel"]}), 200);
    let create = |name: &str| {
        rest_post(
            &t,
            "/namespaces/fuel/tables",
            json!({"name":name,"schema":{"type":"struct","fields":[{"id":1,"name":"x","type":"long","required":false}]}}),
            200,
        )
    };
    let first = create("prices");
    let other = create("other");
    let key = first["metadata-location"]
        .as_str()
        .unwrap()
        .strip_prefix("s3://")
        .unwrap();
    let loose = format!(
        "{}/data/uncommitted",
        first["metadata"]["location"]
            .as_str()
            .unwrap()
            .strip_prefix("s3://")
            .unwrap()
    );
    send(t.s3(Method::PUT, &loose).body("loose"), 200);
    send(
        t.request(
            Method::DELETE,
            &format!("{REST}{TABLE}?purgeRequested=true"),
        ),
        401,
    );
    assert_eq!(load(&t), first);
    send(
        t.request(
            Method::DELETE,
            &format!("{REST}{TABLE}?purgeRequested=true"),
        )
        .bearer_auth(TOKEN),
        204,
    );
    send(t.s3(Method::GET, key), 404);
    assert_eq!(t.read(&loose), b"loose");
    let url = format!("{CATALOG}/delete");
    send(t.request(Method::POST, &url).bearer_auth(TOKEN), 409);
    send(
        t.request(Method::POST, &format!("{url}?force=true"))
            .bearer_auth(TOKEN),
        204,
    );
    t.restart();
    send(t.request(Method::GET, CATALOG).bearer_auth(TOKEN), 404);
    assert_eq!(
        serde_json::from_slice::<Value>(&read(&t, &other["metadata-location"])).unwrap(),
        other["metadata"]
    );
    assert_ne!(activate(&t)["id"], active["id"]);
    assert_eq!(
        get(&t, &format!("{CATALOG}/credential/status"))["result"]["status"],
        "absent"
    );
}

#[test]
fn catalog_lists_use_scoped_cursors_and_stable_ids_after_restart() {
    let mut t = Twin::start(&[], &[]);
    activate(&t);
    for ns in ["fuel", "c", "a", "b"] {
        rest_post(&t, "/namespaces", json!({"namespace":[ns]}), 200);
    }
    let create = |t: &Twin, name: &str| {
        rest_post(
            t,
            "/namespaces/fuel/tables",
            json!({
                "name":name,"schema":{"type":"struct","fields":[{"id":1,"name":"x","type":"long","required":false}]}
            }),
            200,
        )
    };
    let first = create(&t, "prices");
    create(&t, "rates");
    let namespaces = format!("{REST}/namespaces");
    let tables = format!("{namespaces}/fuel/tables");
    let all = get(&t, &format!("{namespaces}?pageSize=1"));
    assert_eq!(
        all,
        json!({"namespaces":[["a"],["b"],["c"],["fuel"]],"next-page-token":null})
    );
    let page = get(&t, &format!("{namespaces}?pageSize=2&pageToken="));
    assert_eq!(page["namespaces"], json!([["a"], ["b"]]));
    let token = page["next-page-token"].as_str().unwrap();
    let table_page = get(&t, &format!("{tables}?pageSize=1&pageToken="));
    assert_eq!(
        table_page["identifiers"],
        json!([{"namespace":["fuel"],"name":"prices"}])
    );
    let table_token = table_page["next-page-token"].as_str().unwrap();

    let manage = format!("{CATALOG}/namespaces");
    let opts = "page_size=1&return_uuids=true&return_details=true";
    let details = get(&t, &format!("{manage}/fuel/tables?{opts}"))["result"].clone();
    assert_eq!(details["table_uuids"][0], first["metadata"]["table-uuid"]);
    assert_eq!(
        details["details"][0]["identifier"],
        table_page["identifiers"][0]
    );
    assert_eq!(
        details["details"][0]["metadata_location"],
        first["metadata-location"]
    );
    assert_eq!(
        details["details"][0]["location"],
        first["metadata"]["location"]
    );
    assert!(details["details"][0]["created_at"].is_string());
    assert!(details["details"][0]["updated_at"].is_null());
    let management_token = details["next_page_token"].as_str().unwrap();
    let ns_details = get(&t, &format!("{manage}?{opts}"))["result"].clone();
    let ns_id = ns_details["namespace_uuids"][0].as_str().unwrap();
    uuid::Uuid::parse_str(ns_id).unwrap();
    assert_eq!(ns_details["details"][0]["namespace_uuid"], ns_id);
    for path in [
        format!("{tables}?pageToken={token}"),
        format!("{namespaces}/b/tables?pageToken={table_token}"),
        format!("{namespaces}?pageToken=bogus"),
        format!("{namespaces}?pageSize=0"),
        format!("{namespaces}?pageSize=2&pageSize=3"),
        format!("{manage}?page_size=1001"),
        format!("{manage}?return_details=no"),
        format!("{manage}/fuel/tables?page_token={table_token}"),
    ] {
        send(t.request(Method::GET, &path).bearer_auth(TOKEN), 400);
    }
    send(
        t.request(Method::DELETE, &format!("{namespaces}/b"))
            .bearer_auth(TOKEN),
        204,
    );
    create(&t, "before");
    t.now += 1000;
    rest_post(
        &t,
        "/namespaces/a/properties",
        json!({"updates":{"owner":"reader"}}),
        200,
    );
    t.restart();
    let next = get(&t, &format!("{namespaces}?pageToken={token}&pageSize=2"));
    assert_eq!(
        next,
        json!({"namespaces":[["c"],["fuel"]],"next-page-token":null})
    );
    assert_eq!(
        get(&t, &format!("{namespaces}?parent=fuel"))["namespaces"],
        json!([])
    );
    let after = get(&t, &format!("{tables}?pageToken={table_token}"));
    assert_eq!(
        after,
        json!({"identifiers":[{"namespace":["fuel"],"name":"rates"}],"next-page-token":null})
    );
    let more = get(
        &t,
        &format!("{manage}/fuel/tables?{opts}&page_token={management_token}"),
    );
    assert_eq!(more["result"]["identifiers"], after["identifiers"]);
    assert!(more["result"]["next_page_token"].is_null());
    let updated = get(&t, &format!("{manage}?{opts}"));
    assert_eq!(updated["result"]["namespace_uuids"][0], ns_id);
    assert_ne!(
        updated["result"]["details"][0]["updated_at"],
        ns_details["details"][0]["created_at"]
    );
}

#[test]
fn catalog_delegation_enforces_read_only_prefix_and_expiry_in_s3() {
    use object_store::{ObjectStore, aws::AmazonS3Builder, path::Path};
    let t = Twin::start(&[], &[]);
    provision(&t, true);
    let url = format!("{REST}{TABLE}");
    let credentials = format!("{url}/credentials");
    let reader = "tinyflare-local-read-only";
    send(t.request(Method::GET, &credentials), 401);
    send(
        t.request(Method::POST, &url)
            .bearer_auth(reader)
            .json(&json!({"requirements":[],"updates":[]})),
        403,
    );
    send(
        t.request(Method::GET, &format!("{url}_missing/credentials"))
            .bearer_auth(TOKEN),
        404,
    );
    send(
        t.request(Method::GET, &credentials)
            .bearer_auth(TOKEN)
            .header("host", "example.invalid:1234"),
        400,
    );
    send(
        t.request(Method::GET, &credentials)
            .bearer_auth(TOKEN)
            .header("host", "127.0.0.1:1"),
        400,
    );
    assert!(load(&t).get("storage-credentials").is_none());
    let delegated = send(
        t.request(Method::GET, &url).bearer_auth(reader).header(
            "X-Iceberg-Access-Delegation",
            "remote-signing, vended-credentials",
        ),
        200,
    );
    assert!(
        delegated.headers()["cache-control"]
            .to_str()
            .unwrap()
            .contains("no-store")
    );
    let delegated: Value = delegated.json().unwrap();
    assert_eq!(
        delegated["storage-credentials"][0]["config"],
        delegated["config"]
    );
    assert_ne!(delegated["config"]["s3.secret-access-key"], SECRET);
    let metadata = delegated["metadata-location"]
        .as_str()
        .unwrap()
        .strip_prefix("s3://tinyflare/")
        .unwrap();
    let key = Path::parse(metadata).unwrap();
    let write = get(&t, &credentials);
    let prefix = write["storage-credentials"][0]["prefix"].as_str().unwrap();
    assert_eq!(
        prefix,
        format!("{}/", delegated["metadata"]["location"].as_str().unwrap())
    );
    let file = Path::parse(format!(
        "{}data/test",
        prefix.strip_prefix("s3://tinyflare/").unwrap()
    ))
    .unwrap();
    let expired: Value = send(
        t.request(Method::GET, &credentials)
            .bearer_auth(TOKEN)
            .header(
                "x-test-time",
                chrono::Utc::now().timestamp_millis() - 3_600_000,
            ),
        200,
    )
    .json()
    .unwrap();
    let build = |access: &Value| {
        let config = &access["storage-credentials"][0]["config"];
        AmazonS3Builder::new()
            .with_bucket_name("tinyflare")
            .with_region(config["s3.region"].as_str().unwrap())
            .with_endpoint(config["s3.endpoint"].as_str().unwrap())
            .with_access_key_id(config["s3.access-key-id"].as_str().unwrap())
            .with_secret_access_key(config["s3.secret-access-key"].as_str().unwrap())
            .with_token(config["s3.session-token"].as_str().unwrap())
            .with_allow_http(true)
            .build()
            .unwrap()
    };
    send(t.s3(Method::PUT, "tinyflare/sibling").body("private"), 200);
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap()
        .block_on(async {
            let ro = build(&delegated);
            let rw = build(&write);
            let bytes = ro.get(&key).await.unwrap().bytes().await.unwrap();
            assert_eq!(
                serde_json::from_slice::<Value>(&bytes).unwrap(),
                delegated["metadata"]
            );
            rw.put(&file, "ok".into()).await.unwrap();
            assert!(matches!(
                ro.delete(&file).await,
                Err(object_store::Error::PermissionDenied { .. })
            ));
            assert!(matches!(
                rw.get(&Path::from("sibling")).await,
                Err(object_store::Error::PermissionDenied { .. })
            ));
            assert!(matches!(
                build(&expired).get(&key).await,
                Err(object_store::Error::PermissionDenied { .. })
            ));
            assert_eq!(ro.get(&file).await.unwrap().bytes().await.unwrap(), "ok");
        });
}

#[test]
fn catalog_background_scheduler_compacts_without_requests_then_resumes_after_restart() {
    let mut t = Twin::start(&[], &[]);
    t.now = chrono::Utc::now().timestamp_millis() as u64 - 600_000;
    provision(&t, true);
    for id in 1..=2 {
        ingest(&t, json!([{"station":"A","id":id}]));
        t.now += 60_000;
        flush(&t);
    }
    let cfg = format!("{CATALOG}/maintenance-configs");
    post(&t, &cfg, json!({"compaction":{"state":"enabled"}}), 200);
    let job = format!("{CATALOG}{TABLE}/maintenance-configs/snapshot_expiration/queue");
    post(&t, &job, json!({}), 409);
    post(
        &t,
        &format!("{CATALOG}/credential"),
        json!({"token":" "}),
        400,
    );
    post(
        &t,
        &format!("{CATALOG}/credential"),
        json!({"token":"offline"}),
        200,
    );
    let queued = queue_maintenance(&t, "snapshot_expiration");
    send(
        t.request(Method::POST, &job)
            .bearer_auth(TOKEN)
            .json(&json!({"request_id":queued})),
        202,
    );
    // Restart the same temp state with the production scheduler enabled.
    t.command = Command::new(env!("CARGO_BIN_EXE_tinyflare"));
    t.command
        .env("TMPDIR", t._dir.path())
        .arg("--state")
        .arg(t._dir.path().join("state"))
        .args(["--port", "0"])
        .stdout(Stdio::piped());
    #[cfg(unix)]
    std::os::unix::process::CommandExt::process_group(&mut t.command, 0);
    t.restart();
    let db = rusqlite::Connection::open_with_flags(
        t._dir.path().join("state/r2.sqlite"),
        rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let count = || {
        db.query_row("SELECT count(*) FROM catalog_runs", [], |r| {
            r.get::<_, usize>(0)
        })
        .unwrap()
    };
    let wait = |n| {
        let deadline = std::time::Instant::now() + TIMEOUT;
        while count() < n && std::time::Instant::now() < deadline {
            thread::sleep(Duration::from_millis(50));
        }
        assert_eq!(count(), n);
    };
    wait(2);
    let history = get(&t, &format!("{CATALOG}{TABLE}/maintenance-runs"));
    let completed = &history["result"]["runs"];
    assert_eq!(completed[0]["request_id"], queued);
    assert_eq!(completed[1]["configuration_type"], "compaction");
    assert_eq!(completed[1]["status"], "succeeded");
    assert_eq!(
        query(&t, "SELECT count(*) AS n FROM fuel.prices")["metrics"]["files_scanned"],
        1
    );
    t.restart();
    // A replay of the completed manual job must not schedule a second run.
    send(
        t.request(Method::POST, &job)
            .bearer_auth(TOKEN)
            .json(&json!({"request_id":queued})),
        202,
    );
    let manual = queue_maintenance(&t, "compaction");
    wait(3);
    assert_eq!(runs(&t)["runs"][0]["request_id"], manual);
    assert_eq!(count(), 3);
    assert_eq!(
        query(&t, "SELECT count(*) AS n FROM fuel.prices")["rows"],
        json!([{"n":2}])
    );
}

#[test]
fn catalog_directory_upgrade_preserves_table_and_assigns_namespace_id_once() {
    let mut t = Twin::start(&[], &[]);
    provision(&t, true);
    let initial = load(&t);
    t.server = None;
    let db = rusqlite::Connection::open(t._dir.path().join("state/r2.sqlite")).unwrap();
    // Restore the on-disk columns from before directory pagination.
    db.execute_batch(
        "ALTER TABLE catalog_namespaces DROP COLUMN id;
         ALTER TABLE catalog_namespaces DROP COLUMN created;
         ALTER TABLE catalog_namespaces DROP COLUMN updated;
         ALTER TABLE catalog_tables DROP COLUMN created;
         ALTER TABLE catalog_tables DROP COLUMN updated;",
    )
    .unwrap();
    drop(db);
    t.restart();
    let path = format!("{CATALOG}/namespaces?return_details=true");
    let before = get(&t, &path);
    let directory = &before["result"]["details"][0];
    assert!(directory["created_at"].is_null());
    uuid::Uuid::parse_str(directory["namespace_uuid"].as_str().unwrap()).unwrap();
    assert_eq!(load(&t), initial);
    t.restart();
    assert_eq!(get(&t, &path), before);
    assert_eq!(load(&t), initial);
}
