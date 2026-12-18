use super::*;

const SQL: &str = "/api/v1/accounts/local/basin-sql/query/tinyflare";
const API: &str = "/client/v4/accounts/local/pipelines/v1";
const CATALOG: &str = "/client/v4/accounts/local/basin-catalog/tinyflare/enable";
const REST: &str = "/iceberg/local/tinyflare/v1/namespaces/fuel/tables/prices";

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
    response
}

fn query(t: &Twin, sql: &str) -> Value {
    post(t, SQL, json!({"query":sql}), 200)["result"].take()
}

fn rejected(t: &Twin, sql: &str) -> String {
    let response = post(t, SQL, json!({"query":sql}), 400);
    assert!(response["result"].is_null());
    assert!(response["errors"][0]["code"].is_number());
    response["errors"][0]["message"]
        .as_str()
        .unwrap()
        .to_owned()
}

fn table(t: &Twin, name: &str, fields: Value) {
    let schema = json!({"fields":fields});
    post(
        t,
        &format!("{API}/streams"),
        json!({"name":name,"schema":schema}),
        200,
    );
    post(
        t,
        &format!("{API}/sinks"),
        json!({"name":format!("{name}_out"),"type":"basin_catalog",
        "format":{"type":"parquet","compression":"snappy"},"schema":schema,
        "config":{"account_id":"local","bucket":"tinyflare","namespace":"fuel","table_name":name,
        "token":"dummy-local-credential","rolling_policy":{"interval_seconds":60}}}),
        200,
    );
    post(
        t,
        &format!("{API}/pipelines"),
        json!({"name":format!("publish_{name}"),
        "sql":format!("INSERT INTO {name}_out SELECT * FROM {name}")}),
        200,
    );
}

fn start() -> Twin {
    let t = Twin::start(&[], &[]);
    post(&t, CATALOG, json!({}), 200);
    table(
        &t,
        "prices",
        json!([{"name":"id","type":"int64","required":true},
        {"name":"price","type":"float64"},{"name":"active","type":"bool"}]),
    );
    t
}

fn roll(t: &mut Twin, rows: Value) {
    post(t, "/basin/streams/prices", rows, 200);
    t.now += 60_000;
    send(
        t.request(Method::POST, "/cdn-cgi/local/pipelines/flush")
            .bearer_auth(TOKEN)
            .header("x-test-time", t.now),
        200,
    );
}

fn metadata(t: &Twin) -> Value {
    send(t.request(Method::GET, REST).bearer_auth(TOKEN), 200)
        .json::<Value>()
        .unwrap()["metadata"]
        .take()
}

#[test]
fn sql_joins_and_grouping_on_persisted_tables() {
    let mut t = start();
    table(
        &t,
        "stations",
        json!([{"name":"id","type":"int64","required":true},{"name":"city","type":"string"}]),
    );
    post(
        &t,
        "/basin/streams/stations",
        json!([{"id":1,"city":"Altea"},{"id":2,"city":"ALTEA"},{"id":3,"city":"X"}]),
        200,
    );
    roll(
        &mut t,
        json!([{"id":1,"price":1.5,"active":true},{"id":1,"price":2.0,"active":false},
        {"id":2,"active":false},{"id":4,"price":3.0,"active":true}]),
    );
    t.restart();
    let result = query(&t,
        "SELECT lower(s.city) AS city, count(*) AS n, count(distinct p.id) AS ids,
        count(price) AS priced, sum(price) AS total, avg(price) AS mean, min(price) AS low, max(price) AS high,
        bool_or(active) AS any_active, sum(CASE WHEN active THEN 1 ELSE 0 END) AS running
        FROM fuel.stations s LEFT JOIN fuel.prices p ON s.id=p.id
        GROUP BY lower(s.city) HAVING count(*) > 1 ORDER BY n DESC, city",
    );
    assert_eq!(
        result["rows"],
        json!([{"city":"altea","n":3,"ids":2,"priced":2,"total":3.5,"mean":1.75,"low":1.5,"high":2.0,"any_active":true,"running":1}])
    );
    assert_eq!(result["metrics"]["files_scanned"], 2);
    assert_eq!(result["metrics"]["r2_requests_count"], 8);
    assert!(result["metrics"]["bytes_scanned"].as_u64().unwrap() > 0);
    assert!(result["request_id"].is_string());
    let schema: Vec<_> = result["schema"]
        .as_array()
        .unwrap()
        .iter()
        .map(|f| f["type"].as_str().unwrap())
        .collect();
    assert_eq!(
        schema,
        [
            "Utf8", "Int64", "Int64", "Int64", "Float64", "Float64", "Float64", "Float64",
            "Boolean", "Int64"
        ]
    );
    for (join, count) in [("INNER", 3), ("LEFT", 4), ("RIGHT", 4), ("FULL OUTER", 5)] {
        assert_eq!(
            query(
                &t,
                &format!(
                    "SELECT count(*) n FROM fuel.prices p {join} JOIN fuel.stations s ON p.id=s.id"
                )
            )["rows"],
            json!([{"n":count}])
        );
    }
    assert_eq!(
        query(
            &t,
            "SELECT count(*) n FROM fuel.prices CROSS JOIN fuel.stations"
        )["rows"],
        json!([{"n":12}])
    );
    assert_eq!(
        query(
            &t,
            "SELECT DISTINCT s.city FROM fuel.prices p, fuel.stations s WHERE p.id=s.id AND price IS NOT NULL"
        )["rows"],
        json!([{"city":"Altea"}])
    );
    assert_eq!(
        query(
            &t,
            "WITH totals AS (SELECT id, SUM(price) total FROM fuel.prices GROUP BY id)
        SELECT s.city, t.total FROM totals t RIGHT JOIN fuel.stations s ON s.id=t.id
        ORDER BY t.total DESC NULLS LAST, s.id LIMIT 2 OFFSET 1"
        )["rows"],
        json!([{"city":"ALTEA","total":null},{"city":"X","total":null}])
    );
    assert_eq!(
        query(
            &t,
            "SELECT p.* FROM fuel.prices p WHERE active AND price BETWEEN 1 AND 2"
        )["rows"],
        json!([{"id":1,"price":1.5,"active":true}])
    );
}

#[test]
fn sql_time_travel_and_manifest_recovery_after_restart() {
    let mut t = start();
    assert_eq!(
        query(
            &t,
            "SELECT count(*) n, avg(price) a, sum(id) total FROM fuel.prices"
        )["rows"],
        json!([{"n":0,"a":null,"total":null}])
    );
    roll(&mut t, json!([{"id":42,"price":1.5}]));
    let first = metadata(&t);
    let id = first["current-snapshot-id"].as_i64().unwrap();
    let ms = first["snapshots"][0]["timestamp-ms"].as_i64().unwrap();
    let time = chrono::DateTime::from_timestamp_millis(ms)
        .unwrap()
        .to_rfc3339();
    roll(&mut t, json!([{"id":43,"price":2.0}]));
    t.restart();
    for clause in [
        format!("VERSION AS OF {id}"),
        format!("FOR VERSION AS OF {id}"),
        format!("FOR SYSTEM_TIME AS OF '{time}'"),
        format!("TIMESTAMP AS OF {}", ms + 1),
        format!("FOR TIMESTAMP AS OF TIMESTAMP '{time}'"),
    ] {
        let result = query(&t, &format!("SELECT id FROM fuel.prices {clause}"));
        assert_eq!(result["rows"], json!([{"id":42}]), "{clause}");
        assert_eq!(result["metrics"]["files_scanned"], 1);
    }
    assert_eq!(
        query(
            &t,
            &format!(
                "SELECT p.id FROM fuel.prices p LEFT JOIN fuel.prices VERSION AS OF {id} old ON p.id=old.id WHERE old.id IS NULL"
            )
        )["rows"],
        json!([{"id":43}])
    );
    rejected(&t, "SELECT * FROM fuel.prices VERSION AS OF 999");
    rejected(
        &t,
        &format!("SELECT * FROM fuel.prices TIMESTAMP AS OF {}", ms - 1),
    );
    rejected(&t, "SELECT * FROM fuel.prices TIMESTAMP AS OF 'invalid'");
    let latest = metadata(&t);
    let path = latest["snapshots"][1]["manifest-list"]
        .as_str()
        .unwrap()
        .strip_prefix("s3://")
        .unwrap();
    let contents = t.read(path);
    send(t.s3(Method::DELETE, path), 204);
    rejected(&t, "SELECT * FROM fuel.prices");
    assert_eq!(
        query(
            &t,
            &format!("SELECT count(*) n FROM fuel.prices VERSION AS OF {id}")
        )["rows"],
        json!([{"n":1}])
    );
    send(t.s3(Method::PUT, path).body(contents), 200);
    t.restart();
    assert_eq!(
        query(&t, "SELECT id FROM fuel.prices ORDER BY id")["rows"],
        json!([{"id":42},{"id":43}])
    );
    assert_eq!(metadata(&t), latest);
}

#[test]
fn sql_validation_is_read_only_even_in_nested_clauses() {
    let mut t = start();
    roll(&mut t, json!([{"id":42,"price":1.5}]));
    let before = metadata(&t);
    send(
        t.request(Method::POST, SQL)
            .json(&json!({"query":"SELECT * FROM fuel.prices"})),
        401,
    );
    assert_eq!(
        rejected(&t, "DELETE FROM fuel.prices"),
        "only read-only queries are allowed"
    );
    assert_eq!(
        rejected(&t, "SELECT * FROM fuel.prices LIMIT 10001"),
        "maximum LIMIT is 10000"
    );
    for sql in [
        "SELECT id, count(*) FROM fuel.prices",
        "SELECT price FROM fuel.prices GROUP BY id",
        "SELECT id FROM fuel.prices a JOIN fuel.prices b ON a.id=b.id",
        "SELECT id, price AS id FROM fuel.prices",
        "SELECT sum(active) FROM fuel.prices",
        "SELECT avg(sum(id)) FROM fuel.prices",
        "SELECT sum(id) FROM fuel.prices WHERE count(*) > 1",
        "SELECT * FROM fuel.prices WHERE price",
        "SELECT * FROM fuel.prices OFFSET 1",
        "SELECT * FROM fuel.prices LIMIT ALL",
        "SELECT * FROM fuel.prices LIMIT 1.5",
        "SELECT * FROM fuel.prices LIMIT 1 OFFSET -1",
        "SELECT * FROM fuel.prices FOR UPDATE",
        "SELECT * INTO outside FROM fuel.prices",
        "SELECT * FROM fuel.prices; ATTACH 'x' AS other",
        "SELECT * FROM sqlite_schema",
        "SELECT * FROM main.objects",
        "SELECT rowid FROM fuel.prices",
        "SELECT * FROM pragma_table_info('objects')",
        "SELECT load_extension('x') FROM fuel.prices",
        "SELECT id FROM fuel.prices ORDER BY readfile('x')",
        "WITH t AS (SELECT * FROM fuel.prices) DELETE FROM t",
        "SELECT * FROM (SELECT * FROM sqlite_master) m",
        "SELECT * FROM fuel.prices WHERE id IN (SELECT id FROM objects)",
        "SELECT * FROM fuel.prices WHERE",
    ] {
        assert!(!rejected(&t, sql).is_empty(), "{sql}");
    }
    rejected(
        &t,
        &format!("SELECT {} FROM fuel.prices", vec!["id"; 50].join("+")),
    );
    rejected(
        &t,
        &format!(
            "SELECT {}id{} FROM fuel.prices",
            "(".repeat(45),
            ")".repeat(45)
        ),
    );
    let value = query(
        &t,
        r#"SELECT 'VERSION AS OF 5; ''text''' AS "from", id AS "x"";--" FROM fuel.prices"#,
    );
    assert_eq!(
        value["rows"],
        json!([{"from":"VERSION AS OF 5; 'text'","x\";--":42}])
    );
    assert_eq!(metadata(&t), before);
}

#[test]
fn sql_aggregate_filters_grouping_sets_and_nulls() {
    let mut t = start();
    roll(
        &mut t,
        json!([{"id":1,"price":1.0,"active":true},{"id":1,"price":1.5,"active":true},{"id":2,"active":false}]),
    );
    for grouping in [
        "ROLLUP(active)",
        "CUBE(active)",
        "GROUPING SETS ((active), ())",
    ] {
        let result=query(&t,&format!("SELECT active, COUNT(*) n, count(*) FILTER (WHERE price > 1) high,
            sum(price) total, count(DISTINCT id) ids FROM fuel.prices GROUP BY {grouping} ORDER BY active"));
        assert_eq!(result["metrics"]["files_scanned"], 1);
        assert_eq!(
            result["rows"],
            json!([
                {"active":false,"n":1,"high":0,"total":null,"ids":1},
                {"active":true,"n":2,"high":1,"total":2.5,"ids":1},
                {"active":null,"n":3,"high":1,"total":2.5,"ids":2}
            ]),
            "{grouping}"
        );
    }
    let result = query(
        &t,
        "SELECT a.id, a.active, count(*) n FROM fuel.prices a GROUP BY CUBE (a.id, a.active) ORDER BY n DESC, a.id, a.active",
    );
    assert_eq!(result["rows"].as_array().unwrap().len(), 7);
    assert_eq!(result["rows"][0], json!({"id":null,"active":null,"n":3}));
    let summary = query(
        &t,
        "SELECT count(*) AS n, sum(DISTINCT id) AS total, avg(price) AS mean,
            bool_and(active) AS all_active, approx_distinct(id) AS unique_ids
         FROM fuel.prices HAVING n>1",
    );
    assert_eq!(
        summary["rows"],
        json!([{"n":3,"total":3,"mean":1.25,"all_active":false,"unique_ids":2}])
    );
    assert_eq!(
        query(
            &t,
            "SELECT array_agg(DISTINCT id) AS ids, string_agg(CAST(id AS TEXT), ',') AS names
        FROM fuel.prices WHERE active"
        )["rows"],
        json!([{"ids":[1],"names":"1,1"}])
    );
    rejected(
        &t,
        "SELECT count(*) n FROM fuel.prices GROUP BY CUBE(id,active,price,id,active,price)",
    );
}

#[test]
fn sql_schema_history_preserves_field_ids_and_empty_result_types() {
    let mut t = start();
    roll(
        &mut t,
        json!([{"id":9007199254740993_i64,"price":1.5,"active":true}]),
    );
    let snapshot = metadata(&t)["current-snapshot-id"].clone();
    let schema = json!({"type":"struct","schema-id":1,"fields":[
        {"id":2,"name":"value","type":"double","required":false},
        {"id":1,"name":"station","type":"long","required":true},
        {"id":4,"name":"price","type":"float","required":false},
        {"id":5,"name":"rating","type":"int","required":false}]});
    send(
        t.request(Method::POST, REST)
            .bearer_auth(TOKEN)
            .header("x-test-time", t.now + 1)
            .json(
                &json!({"requirements":[],"updates":[{"action":"add-schema","schema":schema},
        {"action":"set-current-schema","schema-id":-1}]}),
            ),
        200,
    );
    t.restart();
    let result = query(&t, "SELECT * FROM fuel.prices");
    assert_eq!(
        result["rows"],
        json!([{"value":1.5,"station":9007199254740993_i64,"price":null,"rating":null}])
    );
    let empty = query(&t, "SELECT * FROM fuel.prices WHERE rating IS NOT NULL");
    assert_eq!(empty["rows"], json!([]));
    assert_eq!(
        empty["schema"],
        json!([{"name":"value","type":"Float64"},{"name":"station","type":"Int64"},
        {"name":"price","type":"Float32"},{"name":"rating","type":"Int32"}])
    );
    assert_eq!(
        query(
            &t,
            &format!("SELECT id,price,active FROM fuel.prices VERSION AS OF {snapshot}")
        )["rows"],
        json!([{"id":9007199254740993_i64,"price":1.5,"active":true}])
    );
    rejected(&t, "SELECT id FROM fuel.prices");
}

#[test]
fn sql_set_precedence_types_and_branch_limits_across_snapshots() {
    let mut t = start();
    roll(&mut t, json!([{"id":1,"price":2.5},{"id":1},{"id":2}]));
    let snapshot = metadata(&t)["current-snapshot-id"].clone();
    roll(&mut t, json!([{"id":3,"price":3.0}]));
    t.restart();
    let result = query(
        &t,
        &format!(
            "WITH old AS (SELECT id FROM fuel.prices VERSION AS OF {snapshot})
         SELECT id AS station FROM old UNION ALL
         (SELECT price AS amount FROM fuel.prices ORDER BY price DESC LIMIT 1)
         ORDER BY station DESC LIMIT 2 OFFSET 1"
        ),
    );
    assert_eq!(result["rows"], json!([{"station":2.0},{"station":1.0}]));
    assert_eq!(
        result["schema"],
        json!([{"name":"station","type":"Float64"}])
    );
    assert_eq!(result["metrics"]["files_scanned"], 3);
    assert_eq!(
        query(
            &t,
            "SELECT id FROM fuel.prices WHERE id=1
        UNION SELECT id FROM fuel.prices INTERSECT SELECT id FROM fuel.prices WHERE id=2
        ORDER BY 1"
        )["rows"],
        json!([{"id":1},{"id":2}])
    );
    assert_eq!(
        query(
            &t,
            &format!(
                "SELECT id FROM fuel.prices EXCEPT SELECT id FROM fuel.prices VERSION AS OF {snapshot}"
            )
        )["rows"],
        json!([{"id":3}])
    );
    assert_eq!(
        query(
            &t,
            "SELECT price AS x FROM fuel.prices INTERSECT SELECT NULL FROM fuel.prices"
        )["rows"],
        json!([{"x":null}])
    );
    assert_eq!(
        query(
            &t,
            "SELECT count(*) n FROM (SELECT id FROM fuel.prices UNION ALL SELECT id FROM fuel.prices) AS both_rows"
        )["rows"],
        json!([{"n":8}])
    );
    assert_eq!(
        query(
            &t,
            "SELECT 9007199254740993 AS n FROM fuel.prices UNION SELECT 9007199254740992.0 FROM fuel.prices"
        )["rows"],
        json!([{"n":9007199254740992.0}])
    );
    let before = metadata(&t);
    for tail in [
        "UNION SELECT active FROM fuel.prices",
        "UNION SELECT id, price FROM fuel.prices",
        "UNION ALL SELECT id AS other FROM fuel.prices ORDER BY other",
        "UNION SELECT id FROM sqlite_master",
        "INTERSECT ALL SELECT id FROM fuel.prices",
        "EXCEPT SELECT readfile('x') FROM fuel.prices",
        "UNION SELECT id INTO other FROM fuel.prices",
        "UNION SELECT id FROM fuel.prices LIMIT 10001",
        "LIMIT 1 UNION SELECT id FROM fuel.prices",
    ] {
        rejected(&t, &format!("SELECT id FROM fuel.prices {tail}"));
    }
    assert_eq!(metadata(&t), before);
}

#[test]
fn sql_inline_windows_and_qualify_apply_before_pagination() {
    let mut t = start();
    roll(
        &mut t,
        json!([{"id":1,"price":2.0},{"id":1,"price":1.0},{"id":1},{"id":2,"price":4.0}]),
    );
    t.restart();
    let result = query(&t, "SELECT id,price,
            row_number() OVER (PARTITION BY id ORDER BY price) AS rn,
            lag(price,1,0) OVER (PARTITION BY id ORDER BY price) AS prev,
            lead(price) OVER (PARTITION BY id ORDER BY price) AS next_price,
            sum(price) OVER (PARTITION BY id ORDER BY price ROWS BETWEEN 1 PRECEDING AND CURRENT ROW) AS running,
            count(*) FILTER (WHERE price IS NOT NULL) OVER (PARTITION BY id) AS n
        FROM fuel.prices QUALIFY rn <= 2 ORDER BY id,rn");
    assert_eq!(
        result["rows"],
        json!([
            {"id":1,"price":1.0,"rn":1,"prev":0.0,"next_price":2.0,"running":1.0,"n":2},
            {"id":1,"price":2.0,"rn":2,"prev":1.0,"next_price":null,"running":3.0,"n":2},
            {"id":2,"price":4.0,"rn":1,"prev":0.0,"next_price":null,"running":4.0,"n":1}
        ])
    );
    assert_eq!(result["schema"][2], json!({"name":"rn","type":"Int64"}));
    assert_eq!(result["schema"][3]["type"], "Float64");
    assert_eq!(
        query(
            &t,
            "SELECT id FROM fuel.prices
        QUALIFY row_number() OVER (PARTITION BY id ORDER BY price DESC)=1
        ORDER BY price DESC LIMIT 1 OFFSET 1"
        )["rows"],
        json!([{"id":1}])
    );
    assert_eq!(
        query(
            &t,
            "SELECT DISTINCT id FROM fuel.prices QUALIFY row_number() OVER (ORDER BY id)<=2"
        )["rows"],
        json!([{"id":1}])
    );
    assert_eq!(
        query(
            &t,
            "SELECT id, count(*) n, rank() OVER (ORDER BY count(*) DESC) AS r,
        sum(count(*)) OVER () total FROM fuel.prices GROUP BY id QUALIFY r = 1"
        )["rows"],
        json!([{"id":1,"n":3,"r":1,"total":4}])
    );
    let stats = query(&t, "SELECT rank() OVER (ORDER BY id) r, dense_rank() OVER (ORDER BY id) dr,
        percent_rank() OVER (ORDER BY id) p, cume_dist() OVER (ORDER BY id) c,
        ntile(2) OVER (ORDER BY id) tile, first_value(price) OVER (ORDER BY price) first_price,
        last_value(price) OVER (ORDER BY price ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) last_price,
        nth_value(price,2) OVER (ORDER BY price) second_price FROM fuel.prices QUALIFY id=2");
    assert_eq!(
        stats["rows"],
        json!([{"r":4,"dr":2,"p":1.0,"c":1.0,"tile":2,"first_price":1.0,"last_price":null,"second_price":2.0}])
    );
    assert_eq!(
        query(&t, "SELECT id,
            count(*) OVER (ORDER BY id RANGE BETWEEN 1 PRECEDING AND CURRENT ROW) AS nearby,
            count(*) OVER (ORDER BY id GROUPS CURRENT ROW) AS peers
            FROM fuel.prices QUALIFY row_number() OVER (PARTITION BY id ORDER BY price)=1 ORDER BY id")["rows"],
        json!([{"id":1,"nearby":3,"peers":3},{"id":2,"nearby":4,"peers":1}])
    );
    for sql in [
        "SELECT count(*) OVER (ORDER BY CAST(id AS TEXT) RANGE 1 PRECEDING) FROM fuel.prices",
        "SELECT row_number() OVER w FROM fuel.prices WINDOW w AS (ORDER BY id)",
        "SELECT row_number() OVER (PARTITION BY missing) FROM fuel.prices",
        "SELECT count(*) OVER (ORDER BY readfile('x')) FROM fuel.prices",
        "SELECT id FROM fuel.prices WHERE row_number() OVER ()=1",
        "SELECT id FROM fuel.prices GROUP BY row_number() OVER ()",
        "SELECT count(*) n FROM fuel.prices HAVING row_number() OVER ()=1",
        "SELECT sum(row_number() OVER ()) FROM fuel.prices",
        "SELECT lag(rank() OVER ()) OVER () FROM fuel.prices",
        "SELECT sum(id) OVER (ROWS BETWEEN 1 FOLLOWING AND CURRENT ROW) FROM fuel.prices",
        "SELECT sum(id) OVER (ROWS BETWEEN id PRECEDING AND CURRENT ROW) FROM fuel.prices",
        "SELECT sum(id) OVER (PARTITION BY price) FROM fuel.prices GROUP BY id",
        "SELECT count(DISTINCT id) OVER () FROM fuel.prices",
        "SELECT abs(id) OVER () FROM fuel.prices",
        "SELECT ntile(0) OVER () FROM fuel.prices",
        "SELECT lag(price,1,active) OVER () FROM fuel.prices",
        "SELECT id FROM fuel.prices QUALIFY id>1",
        "SELECT id FROM fuel.prices QUALIFY row_number() OVER ()",
    ] {
        rejected(&t, sql);
    }
}

#[test]
fn sql_scalar_expressions_and_typed_failures() {
    let mut t = start();
    roll(&mut t, json!([{"id":42,"price":2.25},{"id":43}]));
    let result = query(
        &t,
        "SELECT
        concat_ws('/', 'a', NULL, CAST(id AS TEXT)) AS label,
        trim(leading '!' FROM '!!ok!') AS trimmed, substring('aéz' FROM 2 FOR 1) AS letter,
        contains('north','or') AS matched, starts_with('north','or') AS prefix,
        replace('a.b','.','-') AS replaced, octet_length('é') AS bytes,
        EXTRACT(YEAR FROM '2024-01-01T00:30:00+01:00') AS yr, date_part('month','2024-02-29') AS mo,
        nvl2(price,'set','missing') AS state, ifnull(price,0) AS p,
        TRY_CAST(nvl2(price,'123','123x') AS BIGINT) AS parsed,
        TRY_CAST('9223372036854775808' AS INT) AS overflow,
        TRY_CAST('1.25e2' AS DOUBLE) AS amount
        FROM fuel.prices ORDER BY id",
    );
    assert_eq!(
        result["rows"][0],
        json!({"label":"a/42","trimmed":"ok!","letter":"é","matched":true,
        "prefix":false,"replaced":"a-b","bytes":2,"yr":2023,"mo":2,"state":"set","p":2.25,
        "parsed":123,"overflow":null,"amount":125.0})
    );
    assert_eq!(result["rows"][1]["state"], "missing");
    assert_eq!(result["rows"][1]["p"], 0.0);
    assert_eq!(result["rows"][1]["parsed"], Value::Null);
    for (sql, code) in [
        ("SELECT * FROM fuel.prices WHERE", 40003),
        ("SELECT 'unterminated FROM fuel.prices", 40003),
        ("DELETE FROM fuel.prices", 40004),
        ("SELECT missing FROM fuel.prices", 40004),
        ("SELECT trim(id) FROM fuel.prices", 40004),
        ("SELECT nvL2(price,active,id) FROM fuel.prices", 40004),
        (
            "SELECT sum(price) OVER (ORDER BY readfile('x')) FROM fuel.prices",
            40004,
        ),
        (
            "SELECT id FROM fuel.prices UNION SELECT active FROM fuel.prices",
            40004,
        ),
    ] {
        let response = post(&t, SQL, json!({"query":sql}), 400);
        assert_eq!(response["errors"][0]["code"], code, "{response}");
        assert!(response["errors"][0]["message"].is_string());
        assert_eq!(response["result"], Value::Null);
    }
}
