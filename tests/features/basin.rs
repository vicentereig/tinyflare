use super::*;

const API: &str = "/client/v4/accounts/local/pipelines/v1";

fn call(t: &Twin, method: Method, path: &str, body: Value, status: u16) -> Value {
    let req = t
        .request(method, &format!("{API}/{path}"))
        .bearer_auth(TOKEN)
        .header("x-test-time", t.now);
    let req = if body.is_null() { req } else { req.json(&body) };
    let envelope: Value = send(req, status).json().unwrap();
    assert_eq!(envelope["success"], status == 200, "{envelope}");
    if status != 200 {
        assert!(envelope["errors"][0]["message"].is_string());
    }
    envelope
}

fn create(t: &Twin, path: &str, body: Value) -> Value {
    call(t, Method::POST, path, body, 200)["result"].take()
}

fn get(t: &Twin, path: &str) -> Value {
    call(t, Method::GET, path, Value::Null, 200)["result"].take()
}

fn sink(name: &str, seconds: u64) -> Value {
    json!({"name":name,"type":"r2","format":{"type":"json"},
        "config":{"bucket":"tinyflare","account_id":"local","credentials":{
            "access_key_id":"test-access-key","secret_access_key":"test-secret-key"},
            "path":name,"rolling_policy":{"interval_seconds":seconds}}})
}

fn ingest(t: &Twin, name: &str, body: Value) -> Value {
    let path = format!("/basin/streams/{name}");
    let req = t
        .request(Method::POST, &path)
        .header("x-test-time", t.now)
        .bearer_auth(TOKEN)
        .json(&body);
    send(req, 200).json::<Value>().unwrap()["result"].take()
}

fn flush(t: &Twin, offset: u64) {
    send(
        t.request(Method::POST, "/cdn-cgi/local/pipelines/flush")
            .header("x-test-time", t.now + offset),
        200,
    );
}

fn keys(t: &Twin) -> Vec<String> {
    t.keys("tinyflare/?list-type=2")
}

fn object(t: &Twin, key: &str) -> Vec<u8> {
    t.read(&format!("tinyflare/{key}"))
}

#[test]
fn provision_inspect_upgrade_and_delete_pipeline_tables() {
    let mut t = Twin::start(&[], &[]);
    send(t.request(Method::GET, &format!("{API}/streams")), 401);
    let stream = create(
        &t,
        "streams",
        json!({"name":"prices","http":{"enabled":true,"authentication":true}}),
    );
    let source = format!("streams/{}", stream["id"].as_str().unwrap());
    assert_eq!(stream["worker_binding"]["enabled"], true);
    assert_eq!(get(&t, &source), stream);
    assert_eq!(stream["endpoint"], format!("{}/basin/{source}", t.origin));
    let raw = create(&t, "sinks", sink("raw", 10));
    let dest = format!("sinks/{}", raw["id"].as_str().unwrap());
    assert!(raw["config"].get("credentials").is_none());
    let sql = "INSERT INTO raw SELECT * FROM prices";
    let graph = create(&t, "validate_sql", json!({"sql":sql}));
    assert_eq!(graph["tables"]["prices"]["id"], stream["id"]);
    assert_eq!(graph["tables"]["raw"]["version"], 1);
    let p = create(&t, "pipelines", json!({"name":"route","sql":sql}));
    let id = p["id"].as_str().unwrap();
    let route = format!("pipelines/{id}");
    assert_eq!(get(&t, "pipelines?name=OUT")[0], p);
    assert_eq!(
        get(&t, &format!("streams?pipeline_id={id}"))[0]["id"],
        stream["id"]
    );
    assert_eq!(
        get(&t, &format!("sinks?pipeline_id={id}"))[0]["id"],
        raw["id"]
    );
    assert_eq!(get(&t, &dest)["used_by"][0]["id"], id);
    assert_eq!(get(&t, &route)["outdated"], false);
    call(&t, Method::DELETE, &dest, Value::Null, 409);
    call(
        &t,
        Method::PATCH,
        &source,
        json!({"schema":{"fields":[]}}),
        400,
    );
    call(
        &t,
        Method::PATCH,
        &dest,
        json!({"config":{"path":"forbidden"}}),
        400,
    );
    call(
        &t,
        Method::PATCH,
        &source,
        json!({"worker_binding":{"enabled":false}}),
        200,
    );
    let changed = call(
        &t,
        Method::PATCH,
        &dest,
        json!({"config":{"credentials":{"secret_access_key":"rotated-test-key"},"rolling_policy":{"interval_seconds":20}}}),
        200,
    );
    assert_eq!(changed["result"]["latest"], 2);
    assert!(!changed.to_string().contains("rotated-test-key"));
    let stale = get(&t, &route);
    assert_eq!(stale["outdated"], true);
    for table in stale["tables"].as_array().unwrap() {
        assert_eq!(table["version"], 1);
        assert_eq!(table["latest"], 2);
    }
    ingest(&t, "prices", json!([{"id":1}]));
    flush(&t, 10_000);
    assert_eq!(keys(&t).len(), 1);
    t.now += 11_000;
    let upgraded = create(&t, &format!("{route}/update_tables"), Value::Null);
    assert_eq!(upgraded["outdated"], false);
    assert_eq!(upgraded["tables"][1]["version"], 2);
    ingest(&t, "prices", json!([{"id":2}]));
    t.restart();
    flush(&t, 19_999);
    assert_eq!(keys(&t).len(), 1);
    flush(&t, 20_000);
    assert_eq!(keys(&t).len(), 2);
    for path in [&route, &dest, &source] {
        call(&t, Method::DELETE, path, Value::Null, 200);
        call(&t, Method::GET, path, Value::Null, 404);
    }
    for file in fs::read_dir(t._dir.path().join("state")).unwrap().flatten() {
        if file.file_name().to_string_lossy().starts_with("r2.sqlite") {
            let contents = fs::read(file.path()).unwrap();
            for key in ["test-access-key", "test-secret-key", "rotated-test-key"] {
                assert!(!contents.windows(key.len()).any(|w| w == key.as_bytes()));
            }
        }
    }
}

#[test]
fn durable_fanout_drops_invalid_events_and_rolls_each_sink_independently() {
    let mut t = Twin::start(&[], &[]);
    let s = create(
        &t,
        "streams",
        json!({"name":"events","schema":{"fields":[
            {"name":"id","type":"int32","required":true},
            {"name":"tags","type":"list","items":{"type":"string","required":true}},
            {"name":"site","type":"struct","fields":[{"name":"active","type":"bool","required":true}]}
        ]}}),
    );
    create(&t, "sinks", sink("fast", 10));
    create(&t, "sinks", sink("slow", 20));
    call(
        &t,
        Method::POST,
        "validate_sql",
        json!({"sql":"INSERT INTO fast SELECT upper(missing) FROM events"}),
        422,
    );
    call(
        &t,
        Method::POST,
        "pipelines",
        json!({"name":"split","sql":"INSERT INTO fast SELECT id FROM events; INSERT INTO slow SELECT id FROM events WHERE absent = 1"}),
        422,
    );
    assert_eq!(get(&t, "pipelines"), json!([]));
    let sql = "INSERT INTO fast SELECT id FROM events; INSERT INTO slow SELECT id, 'a;b' AS tag FROM events WHERE id > 1;";
    let p = create(&t, "pipelines", json!({"name":"split","sql":sql}));
    let accepted = ingest(
        &t,
        s["id"].as_str().unwrap(),
        json!([{"id":1,"tags":["ok"]},{"id":"1"},{"id":3,"site":{}},{"id":4,"tags":[1]},{"id":2147483648i64}]),
    );
    assert_eq!(accepted["accepted"], 5);
    t.restart();
    t.now += 1000;
    ingest(&t, "events", json!([{"id":2,"site":{"active":false}}]));
    flush(&t, 8999);
    assert!(keys(&t).is_empty());
    t.restart();
    flush(&t, 9000);
    let fast = keys(&t);
    assert_eq!(fast.len(), 1);
    assert!(fast[0].starts_with("fast/year=2027/month=01/day=15/"));
    assert_eq!(object(&t, &fast[0]), b"{\"id\":1}\n{\"id\":2}\n");
    t.restart();
    flush(&t, 19_999);
    assert_eq!(keys(&t), fast);
    flush(&t, 20_000);
    let both = keys(&t);
    assert_eq!(both.len(), 2);
    assert!(both[1].starts_with("slow/"));
    assert_eq!(
        serde_json::from_slice::<Value>(&object(&t, &both[1])).unwrap(),
        json!({"id":2,"tag":"a;b"})
    );
    t.restart();
    flush(&t, 90_000);
    assert_eq!(keys(&t), both);
    call(
        &t,
        Method::DELETE,
        &format!("streams/{}", s["id"].as_str().unwrap()),
        Value::Null,
        200,
    );
    call(
        &t,
        Method::GET,
        &format!("pipelines/{}", p["id"].as_str().unwrap()),
        Value::Null,
        404,
    );
}

#[test]
fn validation_auth_limits_and_pagination_are_account_scoped() {
    let t = Twin::start(&[], &[]);
    for sql in [
        "DROP TABLE objects",
        "INSERT INTO absent SELECT * FROM unknown",
    ] {
        let error = call(&t, Method::POST, "validate_sql", json!({"sql":sql}), 422);
        assert!(error["diagnostics"][0]["message"].is_string());
    }
    call(&t, Method::POST, "sinks", sink("early", 9), 400);
    call(
        &t,
        Method::POST,
        "streams",
        json!({"name":"invalid","schema":{"fields":[{"name":"id","type":"uint5"}]}}),
        400,
    );
    let stream = create(
        &t,
        "streams",
        json!({"name":"protected","http":{"enabled":true,"authentication":true,"cors":{"origins":["https://local.test"]}}}),
    );
    let path = "/basin/streams/protected";
    send(t.request(Method::POST, path).json(&json!([])), 401);
    send(
        t.request(Method::POST, path).bearer_auth(TOKEN).body("[]"),
        415,
    );
    send(
        t.request(Method::POST, path)
            .bearer_auth(TOKEN)
            .json(&json!({})),
        400,
    );
    send(
        t.request(Method::POST, path)
            .bearer_auth(TOKEN)
            .header("content-type", "application/json")
            .body(" ".repeat(5_000_001)),
        413,
    );
    let cors = send(
        t.request(Method::OPTIONS, path)
            .header("origin", "https://local.test"),
        204,
    );
    assert_eq!(
        cors.headers()["access-control-allow-origin"],
        "https://local.test"
    );
    let id = stream["id"].as_str().unwrap();
    send(
        t.request(
            Method::GET,
            &format!("/client/v4/accounts/other/pipelines/v1/streams/{id}"),
        )
        .bearer_auth(TOKEN),
        404,
    );
    call(
        &t,
        Method::PATCH,
        &format!("streams/{id}"),
        json!({"http":{"enabled":false,"authentication":false}}),
        200,
    );
    send(
        t.request(Method::POST, path)
            .bearer_auth(TOKEN)
            .json(&json!([])),
        404,
    );
    call(
        &t,
        Method::POST,
        "streams",
        json!({"name":"protected"}),
        409,
    );
    for n in 0..19 {
        create(&t, "streams", json!({"name":format!("entry{n:02}")}));
    }
    call(&t, Method::POST, "streams", json!({"name":"overflow"}), 429);
    let page = call(
        &t,
        Method::GET,
        "streams?name=ENTRY&order_by=name&direction=desc&page=2&per_page=3",
        Value::Null,
        200,
    );
    assert_eq!(
        page["result_info"],
        json!({"count":3,"total_count":19,"per_page":3,"page":2})
    );
    assert_eq!(page["result"][0]["name"], "entry15");
    call(&t, Method::GET, "streams?page=0", Value::Null, 400);
}

#[test]
fn size_and_idle_rolls_survive_failed_commit_without_overwriting_r2() {
    let mut t = Twin::start(&[], &[]);
    create(&t, "streams", json!({"name":"events"}));
    let mut raw = sink("output", 300);
    raw["config"]["partitioning"] = json!({"time_pattern":""});
    raw["config"]["file_naming"] = json!({"strategy":"serial","prefix":"part-","suffix":".ndjson"});
    raw["config"]["rolling_policy"] = json!({"file_size_bytes":18,"inactivity_seconds":2});
    create(&t, "sinks", raw);
    let p = create(
        &t,
        "pipelines",
        json!({"name":"route","sql":"INSERT INTO output SELECT * FROM events"}),
    );
    let route = format!("pipelines/{}", p["id"].as_str().unwrap());
    send(
        t.s3(Method::PUT, "tinyflare/output/part-1.ndjson")
            .body("original"),
        200,
    );
    ingest(&t, "events", json!([1, 2, 3]));
    flush(&t, 0);
    assert_eq!(get(&t, &route)["status"], "failed");
    assert_eq!(t.read("tinyflare/output/part-1.ndjson"), b"original");
    t.restart();
    send(t.s3(Method::DELETE, "tinyflare/output/part-1.ndjson"), 204);
    create(&t, &format!("{route}/update_tables"), Value::Null);
    flush(&t, 1999);
    assert_eq!(
        t.read("tinyflare/output/part-1.ndjson"),
        b"{\"value\":1}\n{\"value\":2}\n"
    );
    assert_eq!(keys(&t).len(), 1);
    flush(&t, 2000);
    assert_eq!(t.read("tinyflare/output/part-3.ndjson"), b"{\"value\":3}\n");
    t.restart();
    flush(&t, 600_000);
    assert_eq!(keys(&t).len(), 2);
}

#[test]
fn catalog_rollback_retains_work_and_leaves_other_pipeline_committed() {
    use std::io::Read;
    let mut t = Twin::start(&[], &[]);
    send(
        t.request(
            Method::POST,
            "/client/v4/accounts/local/basin-catalog/tinyflare/enable",
        )
        .bearer_auth(TOKEN),
        200,
    );
    let mut catalog = json!({"name":"warehouse","type":"r2_data_catalog",
       "config":{"bucket":"tinyflare","account_id":"local","token":"dummy-token","namespace":"fuel",
        "table_name":"prices","rolling_policy":{"interval_seconds":59}}});
    call(&t, Method::POST, "sinks", catalog.clone(), 400);
    catalog["config"]["rolling_policy"]["interval_seconds"] = json!(60);
    let target = create(&t, "sinks", catalog);
    let path = format!("sinks/{}", target["id"].as_str().unwrap());
    assert!(target["config"].get("token").is_none());
    let mut raw = sink("backup", 10);
    raw["format"]["compression"] = json!("gzip");
    create(&t, "sinks", raw);
    create(
        &t,
        "streams",
        json!({"name":"changes","schema":{"fields":[{"name":"id","type":"int64","required":true}]}}),
    );
    create(
        &t,
        "pipelines",
        json!({"name":"copy","sql":"INSERT INTO backup SELECT * FROM changes"}),
    );
    let pipeline = create(
        &t,
        "pipelines",
        json!({"name":"load","sql":"INSERT INTO warehouse SELECT * FROM changes"}),
    );
    let route = format!("pipelines/{}", pipeline["id"].as_str().unwrap());
    ingest(&t, "changes", json!([{"id":7}]));
    flush(&t, 10_000);
    let before = keys(&t);
    let gz = before.iter().find(|k| k.ends_with(".json.gz")).unwrap();
    let data = object(&t, gz);
    let mut text = String::new();
    flate2::read::GzDecoder::new(data.as_slice())
        .read_to_string(&mut text)
        .unwrap();
    assert_eq!(text, "{\"id\":7}\n");

    // Fail after the Catalog has written its files and advanced its pointer.
    // The failed flush must roll back both, preserving the earlier raw file.
    let db = rusqlite::Connection::open(t._dir.path().join("state/r2.sqlite")).unwrap();
    db.execute_batch("CREATE TRIGGER abort_commit BEFORE INSERT ON catalog_batches BEGIN SELECT RAISE(ABORT,'test failure'); END;").unwrap();
    flush(&t, 60_000);
    assert_eq!(keys(&t), before);
    assert_eq!(get(&t, &route)["status"], "failed");
    db.execute_batch("DROP TRIGGER abort_commit").unwrap();
    drop(db);
    t.restart();
    let patched = call(
        &t,
        Method::PATCH,
        &path,
        json!({"config":{"token":"new-dummy-token"}}),
        200,
    );
    assert!(patched["result"]["config"].get("token").is_none());
    create(&t, &format!("{route}/update_tables"), Value::Null);
    flush(&t, 60_001);
    let committed = keys(&t);
    assert_eq!(
        committed.iter().filter(|x| x.ends_with(".parquet")).count(),
        1
    );
    t.restart();
    flush(&t, 300_000);
    assert_eq!(keys(&t), committed);
    let answer: Value = send(
        t.request(
            Method::POST,
            "/api/v1/accounts/local/basin-sql/query/tinyflare",
        )
        .bearer_auth(TOKEN)
        .json(&json!({"query":"SELECT * FROM fuel.prices"})),
        200,
    )
    .json()
    .unwrap();
    assert_eq!(answer["result"]["rows"], json!([{"id":7}]));
}

#[test]
fn raw_parquet_uses_typed_timestamps_and_late_flush_keeps_roll_boundaries() {
    use arrow::array::TimestampMicrosecondArray;
    use axum::body::Bytes;
    use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
    let mut t = Twin::start(&[], &[]);
    create(
        &t,
        "streams",
        json!({"name":"measurements","schema":{"fields":[
        {"name":"event_time","sql_name":"instant","type":"timestamp","unit":"millisecond","required":true},
        {"name":"blob","type":"binary","required":true}]}}),
    );
    let mut raw = sink("analytics", 10);
    raw["config"]["file_naming"] = json!({"strategy":"serial"});
    raw["format"] = json!({"type":"parquet","compression":"snappy"});
    create(&t, "sinks", raw);
    create(
        &t,
        "pipelines",
        json!({"name":"publish","sql":"INSERT INTO analytics SELECT instant FROM measurements"}),
    );
    ingest(
        &t,
        "measurements",
        json!([{"event_time":1234,"blob":"YQ=="},{"event_time":1235,"blob":"!!!"}]),
    );
    t.now += 10_000;
    ingest(
        &t,
        "measurements",
        json!([{"event_time":"1970-01-01T00:00:02Z","blob":"Yg=="},{"event_time":"invalid","blob":"Yw=="}]),
    );
    t.restart();
    flush(&t, 10_000);
    let paths = keys(&t);
    assert_eq!(paths.len(), 2);
    for (key, micros) in paths.iter().zip([1_234_000, 2_000_000]) {
        assert!(key.ends_with(".parquet"));
        let reader =
            ParquetRecordBatchReaderBuilder::try_new(Bytes::from(object(&t, key))).unwrap();
        let batch = reader.build().unwrap().next().unwrap().unwrap();
        assert_eq!(batch.num_rows(), 1);
        let column = batch
            .column_by_name("instant")
            .unwrap()
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap();
        assert_eq!(column.value(0), micros);
    }
}

#[test]
fn validate_nested_scopes_and_run_documented_sql_over_http() {
    let mut t = Twin::start(&[], &[]);
    create(
        &t,
        "streams",
        json!({"name":"sales","schema":{"fields":[
            {"name":"id","type":"int32","required":true},
            {"name":"meta","type":"json"},
            {"name":"items","type":"list","items":{"type":"struct","fields":[
                {"name":"sku","type":"string"},{"name":"qty","type":"int64"}
            ]}}
        ]}}),
    );
    create(&t, "sinks", sink("lines", 10));
    let mut totals = sink("totals", 10);
    totals["schema"] =
        json!({"fields":[{"name":"amount","sql_name":"price","type":"int64","required":true}]});
    create(&t, "sinks", totals);
    for select in [
        "SELECT id FROM sales WHERE id",
        "SELECT id FROM sales WHERE id AND TRUE",
        "SELECT * FROM sales WHERE id IN (1,missing)",
        "SELECT * FROM sales WHERE id LIKE '1%'",
        "SELECT *, id FROM sales",
        "SELECT upper(id) FROM sales",
        "SELECT id + true FROM sales",
        "SELECT list_sort(id) FROM sales",
        "SELECT unnest(id) FROM sales",
        "SELECT items[false] FROM sales",
        "SELECT CASE WHEN false THEN missing ELSE 1 END FROM sales",
        "SELECT CASE WHEN true THEN true ELSE id END FROM sales",
        "SELECT x FROM (SELECT id FROM sales) s",
        "WITH t AS (SELECT UNNEST(items) AS part FROM sales) SELECT part.wrong FROM t",
        "WITH t AS (SELECT id FROM sales) SELECT id FROM t WHERE missing IS NULL",
        "WITH t AS (SELECT id FROM absent) SELECT id FROM sales",
        "SELECT [true, 1] FROM sales",
        "SELECT array_sort() FROM sales",
        "SELECT range(1,10,0) FROM sales",
        "SELECT string_to_array(id, ',') FROM sales",
        "SELECT rank() OVER (ORDER BY id) FROM sales",
        "SELECT id FROM sales UNION ALL SELECT id FROM sales",
        "SELECT array_sort([1,2], 'SIDEWAYS') FROM sales",
        "SELECT regexp_like('x','[') FROM sales",
        "SELECT date_trunc('century', now()) FROM sales",
        "SELECT extract_json(meta,'invalid') FROM sales",
        "SELECT arrow_cast(id, 'unsupported') FROM sales",
        "SELECT id FROM sales WHERE false AND EXISTS (SELECT * FROM objects)",
    ] {
        let sql = format!("INSERT INTO lines {select}");
        let result = call(&t, Method::POST, "validate_sql", json!({"sql":sql}), 422);
        assert!(result["diagnostics"][0]["message"].is_string(), "{sql}");
    }
    for expr in [
        "id AS wrong",
        "'text' AS price",
        "NULL AS price",
        "id AS price,id AS extra",
    ] {
        call(
            &t,
            Method::POST,
            "pipelines",
            json!({"name":"invalid","sql":format!("INSERT INTO totals SELECT {expr} FROM sales")}),
            422,
        );
    }
    assert_eq!(get(&t, "pipelines"), json!([]));
    let sql = r#"INSERT INTO lines
        WITH expanded AS (
            SELECT id, UNNEST(items) AS item, meta FROM sales WHERE meta ? 'zone'
        ), picked AS (
            SELECT id, item.sku AS sku, item.qty AS qty, meta ->> 'zone' AS zone
            FROM expanded WHERE item.qty > 0
        )
        SELECT lpad(sku, 4, '0') AS code, zone, arrow_typeof(id) AS kind,
            array_sort([qty,2,1,NULL], 'DESC', 'NULLS FIRST') AS sorted,
            list_resize([qty], 3, 5) AS resized, array_repeat(sku, 2) AS copies,
            array_position([1,1,1],1,2) AS found, array_slice([1,2,3,4],1,4,2) AS odds,
            overlay('Txxxxas' placing 'hom' from 2 for 4) AS changed,
            substr_index('foo.bar.baz','.',-2) AS suffix,
            repeat(rpad('é',2,'!'),2) AS repeated, levenshtein('café','cafe') AS distance,
            find_in_set('b','a,b,c') AS pos, encode(X'00FF','hex') AS bin,
            encode(decode('ff00','hex'),'base64') AS b64,
            encode(sha256('abc'),'hex') AS hash, now() AS at_time,
            arrow_cast(-5,'Int8') AS tiny, arrow_typeof(arrow_cast(-5,'Int8')) AS tiny_type,
            arrow_cast('foo','Dictionary(Int32, Utf8)') AS dict, arrow_cast('bar','LargeUtf8') AS big,
            arrow_cast('2023-01-02T12:53:02','Timestamp(Microsecond, Some("+08:00"))') AS zoned,
            date_bin(INTERVAL '1' MONTH, to_timestamp('2024-02-29T10:00:00Z')) AS month_start,
            date_bin(INTERVAL '10 nanoseconds', from_unixtime(29)) AS nano,
            regexp_replace('foobarbaz', 'b(..)', 'X\1Y', 'g') AS captures,
            CASE WHEN qty IS DISTINCT FROM 1 THEN TRUE ELSE FALSE END AS multiple
        FROM (SELECT * FROM picked) p WHERE sku IS NOT NULL;
        INSERT INTO totals SELECT id + 1 AS price FROM sales"#;
    create(&t, "validate_sql", json!({"sql":sql}));
    create(&t, "pipelines", json!({"name":"report","sql":sql}));
    t.now += 15_000;
    ingest(
        &t,
        "sales",
        json!([{"id":1,"meta":{"zone":"ES"},"items":[{"sku":"A","qty":3},{"sku":"B","qty":0}]}]),
    );
    t.restart();
    flush(&t, 10_000);
    let paths = keys(&t);
    assert_eq!(paths.len(), 2);
    assert_eq!(
        serde_json::from_slice::<Value>(&object(&t, &paths[0])).unwrap(),
        json!({
            "code":"000A","zone":"ES","kind":"Int32","sorted":[null,3,2,1],
            "resized":[3,5,5],"copies":["A","A"],"found":2,"odds":[1,3],
            "changed":"Thomas","suffix":"bar.baz","repeated":"é!é!","distance":1,
            "pos":2,"bin":"00ff","b64":"/wA=","hash":"ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
            "at_time":"2027-01-15T08:00:00Z","multiple":true,
        "tiny":-5,"tiny_type":"Int8","dict":"foo","big":"bar","zoned":"2023-01-02T12:53:02+08:00",
        "month_start":"2024-02-01T00:00:00Z","nano":"1970-01-01T00:00:00.000000020Z","captures":"fooXarYXazY"
        })
    );
    assert_eq!(object(&t, &paths[1]), b"{\"amount\":2}\n");
}

#[test]
fn parquet_requests_are_atomic_typed_and_replayable() {
    use arrow::{
        array::{
            Array, BinaryArray, Int32Array, Int64Array, RecordBatch, StringArray,
            TimestampMillisecondArray,
        },
        datatypes::DataType,
    };
    use axum::body::Bytes;
    use parquet::arrow::{ArrowWriter, arrow_reader::ParquetRecordBatchReaderBuilder};
    use std::sync::Arc;
    let mut t = Twin::start(&[], &[]);
    create(
        &t,
        "streams",
        json!({"name":"packed","format":{"type":"parquet"},
        "http":{"enabled":true,"authentication":true},
        "schema":{"fields":[
            {"name":"id","type":"int32","required":true},
            {"name":"data","type":"binary","required":true},
            {"name":"label","type":"string"},
            {"name":"missing","type":"int64"},
            {"name":"ts","type":"timestamp"}
        ]}}),
    );
    let mut dest = sink("typed", 10);
    dest["format"] = json!({"type":"parquet","compression":"snappy"});
    dest["config"]["rolling_policy"]["file_size_bytes"] = json!(500);
    create(&t, "sinks", dest);
    let mut json_sink = sink("millis", 10);
    json_sink["format"]["timestamp_format"] = json!("unix_millis");
    create(&t, "sinks", json_sink);
    create(
        &t,
        "pipelines",
        json!({"name":"convert","sql":"INSERT INTO typed SELECT * FROM packed; INSERT INTO millis SELECT label,ts, encode(data,'hex') AS hex FROM packed"}),
    );
    let batch = RecordBatch::try_from_iter(vec![
        (
            "id",
            Arc::new(Int64Array::from(vec![Some(3), None, Some(2147483648)]))
                as arrow::array::ArrayRef,
        ),
        (
            "data",
            Arc::new(BinaryArray::from(vec![&b"\x00\xff"[..], b"x", b"y"])),
        ),
        (
            "label",
            Arc::new(StringArray::from(vec!["1970-01-01T00:00:00Z", "x", "y"])),
        ),
        (
            "ts",
            Arc::new(TimestampMillisecondArray::from(vec![1234, 20, 30])),
        ),
    ])
    .unwrap();
    let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    let bytes = writer.into_inner().unwrap();
    let request = |media: &str| {
        t.request(Method::POST, "/basin/streams/packed")
            .header("content-type", media)
            .header("x-test-time", t.now)
    };
    let mime = "application/vnd.apache.parquet";
    send(request(mime).body(bytes.clone()), 401);
    send(
        request("application/json").bearer_auth(TOKEN).body("[]"),
        415,
    );
    send(
        request(mime)
            .bearer_auth(TOKEN)
            .body(bytes[..bytes.len() - 1].to_vec()),
        400,
    );
    let answer: Value = send(request(mime).bearer_auth(TOKEN).body(bytes), 200)
        .json()
        .unwrap();
    assert_eq!(answer["result"]["accepted"], 3);
    t.restart();
    flush(&t, 0);
    let paths = keys(&t);
    assert_eq!(paths.len(), 1);
    let data = object(&t, &paths[0]);
    assert!(data.len() >= 500);
    let reader = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(data)).unwrap();
    assert_eq!(reader.metadata().file_metadata().num_rows(), 1);
    let batch = reader.build().unwrap().next().unwrap().unwrap();
    let col = |key: &str| batch.column_by_name(key).unwrap();
    assert_eq!(
        col("id")
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap()
            .value(0),
        3
    );
    assert_eq!(
        col("data")
            .as_any()
            .downcast_ref::<BinaryArray>()
            .unwrap()
            .value(0),
        b"\x00\xff"
    );
    assert_eq!(col("label").data_type(), &DataType::Utf8);
    assert_eq!(col("missing").data_type(), &DataType::Int64);
    assert!(col("missing").is_null(0));
    flush(&t, 10_000);
    let paths = keys(&t);
    assert_eq!(paths.len(), 2);
    assert_eq!(
        serde_json::from_slice::<Value>(&object(&t, &paths[0])).unwrap(),
        json!({"label":"1970-01-01T00:00:00Z","ts":1234,"hex":"00ff"})
    );
    t.restart();
    flush(&t, 60_000);
    assert_eq!(keys(&t), paths);
}

#[test]
fn compressed_rolls_use_final_bytes_and_idle_deadlines_across_restart() {
    use std::io::{Read, Write};
    let mut t = Twin::start(&[], &[]);
    let gzip = |s: &str| {
        let mut writer = flate2::write::GzEncoder::new(vec![], flate2::Compression::default());
        writer.write_all(s.as_bytes()).unwrap();
        writer.finish().unwrap()
    };
    create(
        &t,
        "streams",
        json!({"name":"logs","schema":{"fields":[{"name":"s","type":"string"}]}}),
    );
    let line = format!("{}\n", json!({"s":"a".repeat(4096)}));
    let encoded = gzip(&line).len();
    for (name, size) in [("exact", encoded), ("later", encoded + 1)] {
        let mut out = sink(name, 10);
        out["format"]["compression"] = json!("gzip");
        out["config"]["rolling_policy"] =
            json!({"inactivity_seconds":2,"interval_seconds":10,"file_size_bytes":size});
        create(&t, "sinks", out);
    }
    create(
        &t,
        "pipelines",
        json!({"name":"route","sql":"INSERT INTO exact SELECT * FROM logs; INSERT INTO later SELECT * FROM logs"}),
    );
    let request = |body: Vec<u8>| {
        t.request(Method::POST, "/basin/streams/logs")
            .header("content-type", "application/x-ndjson; charset=UTF-8")
            .header("content-encoding", "gzip")
            .header("x-test-time", t.now)
            .body(body)
    };
    send(request(gzip(&format!("{line}bad"))), 400);
    send(request(vec![1, 2, 3]), 400);
    send(request(gzip(&line)), 200);
    flush(&t, 0);
    let first = keys(&t);
    assert_eq!(first.len(), 1);
    assert!(first[0].starts_with("exact/"));
    assert_eq!(object(&t, &first[0]).len(), encoded);
    t.restart();
    flush(&t, 1999);
    assert_eq!(keys(&t), first);
    t.now += 2000;
    ingest(&t, "logs", json!([{"s":"second"}]));
    t.restart();
    flush(&t, 1999);
    let files = keys(&t);
    assert_eq!(files.len(), 2);
    assert!(files[1].starts_with("later/"));
    let data = object(&t, &files[1]);
    let mut decoded = String::new();
    flate2::read::GzDecoder::new(data.as_slice())
        .read_to_string(&mut decoded)
        .unwrap();
    assert_eq!(decoded, line);
    flush(&t, 2000);
    assert_eq!(keys(&t).len(), 4);
}

#[test]
fn catalog_and_raw_parquet_measure_full_files_without_publishing_probes() {
    let mut t = Twin::start(&[], &[]);
    send(
        t.request(
            Method::POST,
            "/client/v4/accounts/local/basin-catalog/tinyflare/enable",
        )
        .bearer_auth(TOKEN),
        200,
    );
    let schema = json!({"fields":[{"name":"id","type":"int32","required":true}]});
    create(&t, "streams", json!({"name":"samples","schema":schema}));
    let catalog = create(
        &t,
        "sinks",
        json!({"name":"warehouse","type":"basin_catalog","schema":schema,
        "config":{"bucket":"tinyflare","account_id":"local","token":"test","table_name":"sizes",
        "rolling_policy":{"file_size_bytes":1,"interval_seconds":60}}}),
    );
    let mut raw = sink("batch", 60);
    raw["format"] = json!({"type":"parquet"});
    raw["config"]["rolling_policy"]["file_size_bytes"] = json!(1);
    let target = create(&t, "sinks", raw);
    let p = create(
        &t,
        "pipelines",
        json!({"name":"copy","sql":"INSERT INTO warehouse SELECT id FROM samples; INSERT INTO batch SELECT id FROM samples"}),
    );
    let route = format!("pipelines/{}/update_tables", p["id"].as_str().unwrap());
    ingest(&t, "samples", json!([{"id":7}]));
    flush(&t, 0);
    let before = keys(&t);
    let size = |prefix: &str| {
        let path = before
            .iter()
            .find(|k| k.starts_with(prefix) && k.ends_with(".parquet"))
            .unwrap();
        object(&t, path).len()
    };
    let sizes = [
        (target, size("batch/")),
        (catalog, size("__r2_data_catalog/")),
    ];
    let update = |t: &Twin, extra: usize| {
        for (sink, size) in &sizes {
            call(
                t,
                Method::PATCH,
                &format!("sinks/{}", sink["id"].as_str().unwrap()),
                json!({"config":{"rolling_policy":{"file_size_bytes":size+extra}}}),
                200,
            );
        }
        create(t, &route, Value::Null);
    };
    update(&t, 1);
    t.now += 1000;
    ingest(&t, "samples", json!([{"id":7}]));
    flush(&t, 0);
    assert_eq!(keys(&t), before);
    t.restart();
    flush(&t, 59_999);
    assert_eq!(keys(&t), before);
    update(&t, 0);
    flush(&t, 59_999);
    let after = keys(&t);
    assert_eq!(after.iter().filter(|k| k.ends_with(".parquet")).count(), 4);
    let result: Value = send(
        t.request(
            Method::POST,
            "/api/v1/accounts/local/basin-sql/query/tinyflare",
        )
        .bearer_auth(TOKEN)
        .json(&json!({"query":"SELECT * FROM default.sizes"})),
        200,
    )
    .json()
    .unwrap();
    assert_eq!(result["result"]["rows"], json!([{"id":7},{"id":7}]));
    t.restart();
    flush(&t, 100_000);
    assert_eq!(keys(&t), after);
}

#[test]
fn mixed_http_formats_replay_into_queryable_catalog_rows() {
    use arrow::array::{ArrayRef, Int64Array, RecordBatch, StringArray};
    use parquet::arrow::ArrowWriter;
    use std::{io::Write, sync::Arc};
    let mut t = Twin::start(&[], &[]);
    send(
        t.request(
            Method::POST,
            "/client/v4/accounts/local/basin-catalog/tinyflare/enable",
        )
        .bearer_auth(TOKEN)
        .json(&json!({})),
        200,
    );
    let query = |t: &Twin, sql: &str| {
        send(
            t.request(
                Method::POST,
                "/api/v1/accounts/local/basin-sql/query/tinyflare",
            )
            .bearer_auth(TOKEN)
            .json(&json!({"query":sql})),
            200,
        )
        .json::<Value>()
        .unwrap()["result"]["rows"]
            .take()
    };
    for (name, format) in [("events", "json"), ("packed", "parquet")] {
        create(
            &t,
            "streams",
            json!({"name":name,"format":{"type":format},
            "http":{"enabled":true,"authentication":true},
            "schema":{"fields":[{"name":"id","type":"int64","required":true},{"name":"tags","type":"string"}]}}),
        );
        create(
            &t,
            "sinks",
            json!({"name":format!("{name}_out"),"type":"basin_catalog",
            "schema":{"fields":[{"name":"id","type":"int64","required":true},{"name":"tag","type":"string"}]},
            "config":{"account_id":"local","bucket":"tinyflare","namespace":"fuel","table_name":name,
                "token":"local-test","rolling_policy":{"interval_seconds":60}}}),
        );
        create(
            &t,
            "pipelines",
            json!({"name":format!("publish_{name}"),
            "sql":format!("INSERT INTO {name}_out SELECT id, UNNEST(string_to_array(tags, ',', '-')) AS tag FROM {name}")}),
        );
    }
    let gzip = |body: &[u8]| {
        let mut writer = flate2::write::GzEncoder::new(vec![], flate2::Compression::default());
        writer.write_all(body).unwrap();
        writer.finish().unwrap()
    };
    let request = |name: &str, media: &str| {
        t.request(Method::POST, &format!("/basin/streams/{name}"))
            .header("content-type", media)
            .header("x-test-time", t.now)
    };
    let seq = "application/json-seq";
    let good = b"\x1e{\n\"id\":2,\"tags\":\"b,-\"}\n\x1e{\"id\":null,\"tags\":\"dropped\"}\n";
    send(request("events", seq).body(good.to_vec()), 401);
    for bad in [
        b"{}\n".as_slice(),
        b"\x1e{\"id\":99,\"tags\":\"lost\"}\n\x1e4",
        b"\x1e{}\n\x1e!\n",
    ] {
        send(
            request("events", seq).bearer_auth(TOKEN).body(bad.to_vec()),
            400,
        );
    }
    send(
        request("events", seq)
            .bearer_auth(TOKEN)
            .header("content-encoding", "br")
            .body(good.to_vec()),
        415,
    );
    let accepted: Value = send(
        request("events", seq)
            .bearer_auth(TOKEN)
            .header("content-encoding", "gzip")
            .body(gzip(good)),
        200,
    )
    .json()
    .unwrap();
    assert_eq!(accepted["result"]["accepted"], 2);
    ingest(&t, "events", json!([{"id":1,"tags":"a"}]));
    send(
        request("events", "application/ndjson")
            .bearer_auth(TOKEN)
            .body("{\"id\":3,\"tags\":\"c\"}\r\n"),
        200,
    );
    let batch = RecordBatch::try_from_iter(vec![
        ("id", Arc::new(Int64Array::from(vec![4])) as ArrayRef),
        ("tags", Arc::new(StringArray::from(vec!["d,e"])) as ArrayRef),
    ])
    .unwrap();
    let mut writer = ArrowWriter::try_new(Vec::new(), batch.schema(), None).unwrap();
    writer.write(&batch).unwrap();
    let data = writer.into_inner().unwrap();
    send(
        request("packed", "application/octet-stream")
            .bearer_auth(TOKEN)
            .header("content-encoding", "gzip")
            .body(gzip(&data)),
        200,
    );
    let sql =
        "SELECT id,tag FROM fuel.events UNION ALL SELECT id,tag FROM fuel.packed ORDER BY id,tag";
    t.restart();
    assert_eq!(query(&t, sql), json!([]));
    flush(&t, 60000);
    let expected = json!([{"id":1,"tag":"a"},{"id":2,"tag":"b"},{"id":2,"tag":null},
        {"id":3,"tag":"c"},{"id":4,"tag":"d"},{"id":4,"tag":"e"}]);
    assert_eq!(query(&t, sql), expected);
    t.restart();
    flush(&t, 120000);
    assert_eq!(query(&t, sql), expected);
}
