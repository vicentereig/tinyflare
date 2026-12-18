use super::*;
#[allow(clippy::module_inception)]
#[path = "../../src/transform.rs"]
mod transform;

use arrow::array::{
    Array, Date32Array, Float64Array, Int64Array, StringArray, TimestampMicrosecondArray,
};
use axum::body::Bytes;
use parquet::{arrow::arrow_reader::ParquetRecordBatchReaderBuilder, basic::Compression};
use std::io::Read;

#[test]
fn pipeline_sql_to_r2_parquet() {
    let twin = Twin::start(&[], &[]);
    let post = |path: &str, body: Value, status: u16| {
        let req = twin
            .request(
                Method::POST,
                &format!("/client/v4/accounts/local/pipelines/v1/{path}"),
            )
            .bearer_auth(TOKEN)
            .header("x-test-time", twin.now)
            .json(&body);
        send(req, status).json::<Value>().unwrap()["result"].take()
    };
    let stream = post(
        "streams",
        json!({"name":"prices","http":{"enabled":true,"authentication":true},
        "schema":{"fields":[
            {"name":"name","type":"string"},
            {"name":"price","type":"float64"},
            {"name":"seen","type":"string"},
            {"name":"seen_ms","type":"int64"}
        ]}}),
        200,
    );
    post(
        "sinks",
        json!({"name":"prices_out","type":"r2",
        "format":{"type":"parquet","compression":"snappy"},
        "config":{"bucket":"tinyflare","account_id":"local",
            "credentials":{"access_key_id":"test-access","secret_access_key":"test-secret"},
            "path":"daily","rolling_policy":{"interval_seconds":10}}}),
        200,
    );
    post(
        "validate_sql",
        json!({"sql":"INSERT INTO prices_out SELECT read_file(path) FROM prices"}),
        422,
    );
    let sql = r#"INSERT INTO "prices_out" SELECT upper(trim(p.name)) AS "Station",
        round(p.price * 100, 1) AS cents, CAST(p.seen AS DATE) AS day,
        to_timestamp_millis(p.seen_ms) AS stamp
        FROM "prices" AS p WHERE p.price BETWEEN 1 AND 2 AND p.name IS NOT NULL;"#;
    post("pipelines", json!({"name":"daily_prices","sql":sql}), 200);
    send(
        twin.request(
            Method::POST,
            &format!("/basin/streams/{}", stream["id"].as_str().unwrap()),
        )
        .bearer_auth(TOKEN)
        .header("x-test-time", twin.now)
        .json(&json!([
            {"name":" outside ","price":0.5},
            {"name":" valència ","price":1.675,"seen":"2024-02-29","seen_ms":1709164800001_i64}
        ])),
        200,
    );
    send(
        twin.request(Method::POST, "/cdn-cgi/local/pipelines/flush")
            .header("x-test-time", twin.now + 11000),
        200,
    );
    let keys = twin.keys("tinyflare/?list-type=2");
    assert_eq!(keys.len(), 1);
    assert!(keys[0].starts_with("daily/") && keys[0].ends_with(".parquet"));
    let bytes = send(twin.s3(Method::GET, &format!("tinyflare/{}", keys[0])), 200)
        .bytes()
        .unwrap();
    let reader = ParquetRecordBatchReaderBuilder::try_new(bytes).unwrap();
    let meta = reader.metadata();
    assert_eq!(meta.file_metadata().num_rows(), 1);
    assert_eq!(
        meta.row_group(0).column(0).compression(),
        Compression::SNAPPY
    );
    for (i, column) in meta
        .file_metadata()
        .schema()
        .get_fields()
        .iter()
        .enumerate()
    {
        assert_eq!(column.get_basic_info().id(), i as i32 + 1);
    }
    let batch = reader.build().unwrap().next().unwrap().unwrap();
    let col = |name: &str| batch.column_by_name(name).unwrap().as_any();
    assert_eq!(
        col("Station")
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0),
        "VALÈNCIA"
    );
    assert_eq!(
        col("cents")
            .downcast_ref::<Float64Array>()
            .unwrap()
            .value(0),
        167.5
    );
    assert_eq!(
        col("day").downcast_ref::<Date32Array>().unwrap().value(0),
        19782
    );
    assert_eq!(
        col("stamp")
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap()
            .value(0),
        1709164800001000
    );
}

#[test]
fn projection_ctes_unzip_array_and_preserve_sql_null_logic() {
    let sql = r#"INSERT INTO "sink-name"
        WITH src AS (
            SELECT e."user-id" AS uid, e.items, e.active, e.detail
            FROM "stream-name" e WHERE e.kind IN ('ok','later') AND e.kind LIKE 'o_'
        ), lines AS (
            SELECT uid, UNNEST(items) AS item, detail FROM src WHERE active OR active IS NULL
        )
        SELECT uid, item.name AS label, item.qty * 2 AS qty,
            coalesce(detail->>'area', 'unknown') AS area,
            CASE WHEN item.qty > 0 THEN 10 / item.qty ELSE 0 END AS ratio
        FROM (SELECT * FROM lines) l WHERE item.qty IS NOT NULL"#;
    assert_eq!(
        transform::parse(sql).unwrap(),
        ("stream-name".into(), "sink-name".into())
    );
    let rows=transform::execute(sql,&[
        json!({"user-id":1,"kind":"ok","items":[{"name":"a","qty":2},{"name":"b","qty":0},{"name":"c"}],"detail":{"area":"V"}}),
        json!({"user-id":2,"kind":"later","items":[{"name":"d","qty":1}]}),
        json!({"user-id":3,"kind":"ok","items":[]}),
    ]).unwrap();
    assert_eq!(
        rows,
        vec![
            json!({"uid":1,"label":"a","qty":4,"area":"V","ratio":5}),
            json!({"uid":1,"label":"b","qty":0,"area":"V","ratio":0})
        ]
    );
}

#[test]
fn scalar_functions_keep_nested_values_and_convert_time_zones() {
    let sql = r#"INSERT INTO output SELECT
        json_get_int(payload, 'k') AS k, extract_json(payload,'$.list[*].id') AS ids,
        json_get_str(payload, 'missing') AS empty, data[1] AS first,
        struct(lower(data[2]), array_length(data)) AS summary,
        array_distinct([1, 2, 1]) AS uniq, substr('AÉB',2,1) AS letter,
        regexp_replace('a1b2', '[0-9]', '', 'g') AS letters,
        md5('abc') AS h, TRY_CAST('xyz' AS INT) AS bad,
        extract(year FROM '2024-04-13'::date) AS y,
        date_trunc('hour',to_timestamp(ts)) AS hour_start,
        date_bin(INTERVAL '15 minutes', to_timestamp(ts)) AS bin_start,
        to_char(make_date(2024,2,29), '%d/%m/%Y') AS leap
        FROM events WHERE regexp_like(ts,'^2024') AND NOT false"#;
    let rows = transform::execute(
        sql,
        &[json!({"payload":r#"{"k":2,"list":[{"id":42},{"id":11}]}"#,
        "data":["A","B"],"ts":"2024-05-01T01:39:27+02:00"})],
    )
    .unwrap();
    assert_eq!(
        rows[0],
        json!({"k":2,"ids":["42","11"],"empty":"","first":"A","summary":{"c0":"b","c1":2},
        "uniq":[1,2],"letter":"É","letters":"ab","h":"900150983cd24fb0d6963f7d28e17f72","bad":null,"y":2024,
        "hour_start":"2024-04-30T23:00:00Z","bin_start":"2024-04-30T23:30:00Z","leap":"29/02/2024"})
    );
}

#[test]
fn json_operators_distinguish_missing_and_null_keys() {
    let sql = "INSERT INTO output SELECT value -> 'p' ->> 'nested' AS n,
        value ? 'present' AS present, json_contains(value,'absent') AS absent
        FROM input WHERE value ? 'p'";
    let rows = transform::execute(
        sql,
        &[
            json!({"value":{"p":{"nested":42},"present":null}}),
            json!({"value":{"x":1}}),
        ],
    )
    .unwrap();
    assert_eq!(rows, vec![json!({"n":"42","present":true,"absent":false})]);
}

#[test]
fn validation_does_not_depend_on_rows_or_run_external_sql() {
    for sql in [
        "DROP TABLE objects",
        "SELECT * FROM x",
        "INSERT INTO outbox VALUES (1)",
        "INSERT INTO outbox SELECT * FROM x; DELETE FROM objects",
        "INSERT INTO outbox SELECT * FROM read_parquet('https://invalid.test/a')",
        "INSERT INTO outbox SELECT * FROM main.objects",
        "INSERT INTO outbox SELECT (SELECT name FROM objects) FROM x",
        "INSERT INTO outbox SELECT CASE WHEN false THEN readfile('secret') ELSE '' END AS t FROM x",
        "INSERT INTO outbox SELECT a AS x, b AS x FROM x",
        "INSERT INTO outbox SELECT upper(a,b) FROM x",
        "INSERT INTO outbox SELECT count(*) FROM x GROUP BY a",
        "INSERT INTO outbox SELECT x.a FROM x JOIN y ON x.id=y.id",
        "INSERT INTO outbox SELECT * FROM x WHERE unnest(data)",
        "INSERT INTO outbox SELECT unnest(a) AS a, unnest(b) AS b FROM x",
        "INSERT INTO outbox SELECT a FROM x LIMIT 1",
    ] {
        assert!(transform::parse(sql).is_err(), "{sql}");
        assert!(transform::execute(sql, &[]).is_err(), "{sql}");
    }
    for expr in [
        "1/0",
        "9223372036854775807 + 1",
        "CAST('bad' AS INT)",
        "to_char('2024-01-01','%Q')",
    ] {
        assert!(
            transform::execute(
                &format!("INSERT INTO dst SELECT {expr} AS v FROM src"),
                &[json!({})]
            )
            .is_err()
        );
    }
}

#[test]
fn parquet_codecs_merge_sparse_columns_and_preserve_nested_types() {
    let rows = transform::execute(
        "INSERT INTO dst SELECT s.* FROM src s",
        &[
            json!({"big":9007199254740993_i64,"price":1,"details":{"open":true},"tags":[]}),
            json!({"price":1.25,"extra":"B","details":{"open":false},"tags":["a",null]}),
        ],
    )
    .unwrap();
    for codec in ["snappy", "zstd", "gzip", "lz4", "uncompressed"] {
        let bytes = transform::encode(
            &rows,
            &json!({"type":"parquet","compression":codec,"row_group_bytes":1}),
        )
        .unwrap();
        let builder = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(bytes)).unwrap();
        assert_eq!(builder.metadata().num_row_groups(), 2);
        let batch = builder.build().unwrap().next().unwrap().unwrap();
        let big = batch
            .column_by_name("big")
            .unwrap()
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(big.value(0), 9007199254740993);
        assert!(big.is_null(1));
        assert!(batch.column_by_name("extra").unwrap().is_null(0));
        assert_eq!(
            batch
                .column_by_name("price")
                .unwrap()
                .as_any()
                .downcast_ref::<Float64Array>()
                .unwrap()
                .value(1),
            1.25
        );
        assert!(matches!(
            batch.column_by_name("tags").unwrap().data_type(),
            arrow::datatypes::DataType::List(_)
        ));
        assert!(matches!(
            batch.column_by_name("details").unwrap().data_type(),
            arrow::datatypes::DataType::Struct(_)
        ));
    }
    assert!(
        transform::encode(
            &[json!({"v":1}), json!({"v":"x"})],
            &json!({"type":"parquet"})
        )
        .is_err()
    );
}

#[test]
fn ndjson_framing_compression_and_timestamps() {
    let rows = transform::execute(
        "INSERT INTO archive SELECT * FROM events",
        &[
            json!({"s":"line\n\"quoted\"","ts":"1970-01-01T00:00:00.001Z"}),
            json!({"s":null}),
        ],
    )
    .unwrap();
    let plain = transform::encode(&rows, &json!({"type":"json"})).unwrap();
    assert!(plain.ends_with(b"\n"));
    let decoded: Vec<Value> = std::str::from_utf8(&plain)
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    assert_eq!(decoded, rows);
    let bytes = transform::encode(
        &rows,
        &json!({"type":"json","compression":"gzip","timestamp_format":"unix_millis"}),
    )
    .unwrap();
    let mut decompressed = String::new();
    flate2::read::GzDecoder::new(bytes.as_slice())
        .read_to_string(&mut decompressed)
        .unwrap();
    assert_eq!(
        serde_json::from_str::<Value>(decompressed.lines().next().unwrap()).unwrap()["ts"],
        1
    );
    assert!(transform::encode(&rows, &json!({"type":"json","compression":"zstd"})).is_err());
}

#[test]
fn typed_array_casts_slices_and_nulls_flow_to_parquet() {
    let stream = json!({"name":"input","schema":{"fields":[
        {"name":"tags","type":"list","items":{"type":"string"}},
        {"name":"blob","type":"binary"}
    ]}});
    let sql = r#"INSERT INTO archive SELECT
        CAST(tags AS INT[]) AS numbers, tags[2:3] AS tail,
        list_sort(tags, 'ASC', 'NULLS LAST') AS sorted,
        array_slice(tags,-1,1,-1) AS backwards,
        struct(blob, [blob]) AS nested,
        encode(digest('abc','md5'),'hex') AS h, octet_length(blob) AS size,
        arrow_typeof(arrow_cast(1,'Int32')) AS kind, current_timestamp AS stamp
        FROM input"#;
    let columns = transform::validate(sql, &stream, &Value::Null).unwrap();
    let rows = transform::execute_typed(
        sql,
        &stream,
        &[json!({"tags":["2",null,"1"],"blob":"//8="})],
        0,
    )
    .unwrap();
    assert_eq!(
        rows[0],
        json!({
            "numbers":[2,null,1],"tail":[null,"1"],"sorted":["1","2",null],
            "backwards":["1",null,"2"],"nested":{"c0":"//8=","c1":["//8="]},
            "h":"900150983cd24fb0d6963f7d28e17f72","size":2,"kind":"Int32",
            "stamp":"1970-01-01T00:00:00Z"
        })
    );
    let data = transform::encode(&rows, &json!({"type":"parquet","columns":columns})).unwrap();
    let batch = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(data))
        .unwrap()
        .build()
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
    use arrow::array::{AsArray, types::Int32Type};
    let nested = batch.column_by_name("nested").unwrap().as_struct();
    assert_eq!(nested.column(0).as_binary::<i32>().value(0), b"\xff\xff");
    assert_eq!(
        nested
            .column(1)
            .as_list::<i32>()
            .value(0)
            .as_binary::<i32>()
            .value(0),
        b"\xff\xff"
    );
    let values = batch
        .column_by_name("numbers")
        .unwrap()
        .as_list::<i32>()
        .value(0);
    assert_eq!(values.as_primitive::<Int32Type>().value(0), 2);
    assert!(values.is_null(1));
}

#[test]
fn pipeline_array_functions_validate_and_round_trip_typed_lists() {
    let stream = json!({"name":"input","schema":{"fields":[
        {"name":"tags","type":"string"},{"name":"id","type":"int64"}
    ]}});
    let sql = "INSERT INTO archive SELECT make_list(1,NULL,id) AS ids,
        string_to_list(tags,'::','missing') AS words, trim_array(range(1,8,2),1) AS trimmed,
        generate_series(id,0,-1) AS series, empty(range(0)) AS blank,
        list_empty(make_array(NULL)) AS filled,
        range(DATE '2024-01-31', DATE '2024-04-01', INTERVAL '1' MONTH) AS dates
        FROM input";
    let columns = transform::validate(sql, &stream, &Value::Null).unwrap();
    let rows = transform::execute_typed(sql, &stream, &[json!({"tags":"é::missing::c","id":2})], 0)
        .unwrap();
    assert_eq!(
        rows[0],
        json!({"ids":[1,null,2],"words":["é",null,"c"],"trimmed":[1,3,5],
        "series":[2,1,0],"blank":1,"filled":0,"dates":["2024-01-31","2024-02-29","2024-03-31"]})
    );
    let bytes = transform::encode(&rows, &json!({"type":"parquet","columns":columns})).unwrap();
    let batch = ParquetRecordBatchReaderBuilder::try_new(Bytes::from(bytes))
        .unwrap()
        .build()
        .unwrap()
        .next()
        .unwrap()
        .unwrap();
    use arrow::{array::AsArray, datatypes::DataType};
    let dates = batch
        .column_by_name("dates")
        .unwrap()
        .as_list::<i32>()
        .value(0);
    assert_eq!(dates.data_type(), &DataType::Date32);
    let words = batch
        .column_by_name("words")
        .unwrap()
        .as_list::<i32>()
        .value(0);
    assert!(words.is_null(1));
    for expr in [
        "make_list(id,tags)",
        "range(id,5,0)",
        "range(tags)",
        "empty(id)",
        "generate_series(DATE '2025-01-01', id, INTERVAL '1' MONTH)",
        "string_to_array(tags,id)",
    ] {
        let sql = format!("INSERT INTO archive SELECT {expr} AS bad FROM input");
        assert!(
            transform::validate(&sql, &stream, &Value::Null).is_err(),
            "{expr}"
        );
    }
}
