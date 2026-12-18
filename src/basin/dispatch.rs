use super::{Fault, field, save};
use anyhow::{Result, ensure};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use std::collections::BTreeSet;

struct Plan {
    source: Value,
    outputs: Vec<(Value, String)>,
}

fn invalid(message: impl ToString) -> Fault {
    Fault(422, message.to_string())
}

fn compile(db: &Connection, account: &str, sql: &str) -> Result<Plan> {
    let lookup = |kind: &str, name: &str| -> Result<Value> {
        let doc: String = db
            .query_row(
                "SELECT doc FROM basin_resources WHERE account=? AND kind=? AND name=?",
                [account, kind, name],
                |r| r.get(0),
            )
            .optional()?
            .ok_or_else(|| invalid(format!("Unknown table {name}")))?;
        Ok(serde_json::from_str(&doc)?)
    };
    // Split at SQL statement boundaries, preserving semicolons in strings.
    let statements = crate::transform::statements(sql).map_err(invalid)?;
    let mut source = None;
    let mut sinks = BTreeSet::new();
    let mut outputs = Vec::new();
    for statement in statements {
        let text = statement.to_string();
        let (from, to) = crate::transform::parse(&text).map_err(invalid)?;
        let stream = lookup("streams", &from)?;
        let mut sink = lookup("sinks", &to)?;
        let types = crate::transform::validate(&text, &stream, &sink).map_err(invalid)?;
        if sink["type"] == "r2"
            && (sink["format"]["type"] == "parquet"
                || sink["format"]["timestamp_format"] == "unix_millis")
        {
            // Only the pinned route holds these private encoding hints.
            sink["format"]["columns"] = types;
        }
        ensure!(
            source.get_or_insert(stream.clone()) == &stream,
            invalid("Expected one source stream")
        );
        ensure!(
            sinks.insert(field(&sink, "id")?.to_owned()),
            invalid("Duplicate destination")
        );
        outputs.push((sink, text));
    }
    Ok(Plan {
        source: source.ok_or_else(|| invalid("Expected an INSERT statement"))?,
        outputs,
    })
}

fn table(doc: &Value, kind: &str) -> Value {
    json!({"id":doc["id"],"name":doc["name"],"type":kind,"version":doc["version"]})
}

pub(super) fn validate(db: &Connection, account: &str, sql: &str) -> Result<Value> {
    let plan = compile(db, account, sql)?;
    let mut tables = json!({});
    let name = field(&plan.source, "name")?;
    tables[name] = table(&plan.source, "stream");
    let mut nodes =
        vec![json!({"node_id":0,"operator":"source","description":name,"parallelism":1})];
    let mut edges = Vec::new();
    for (sink, statement) in plan.outputs {
        let id = nodes.len();
        tables[field(&sink, "name")?] = table(&sink, "sink");
        nodes.push(json!({"node_id":id,"operator":"sink","description":statement,"parallelism":1}));
        edges.push(json!({"src_id":0,"dest_id":id,"edge_type":"forward","key_type":"none","value_type":"json"}));
    }
    Ok(json!({"tables":tables,"graph":{"nodes":nodes,"edges":edges}}))
}

pub(super) fn link(db: &Connection, account: &str, id: &str, sql: &str) -> Result<()> {
    let plan = compile(db, account, sql)?;
    for (sink, statement) in plan.outputs {
        db.execute(
            "INSERT INTO basin_routes(pipeline,source,sink,source_version,sink_doc,statement) VALUES(?,?,?,?,?,?)",
            params![
                id,field(&plan.source,"id")?,field(&sink,"id")?,
                plan.source["version"].as_i64(),sink.to_string(),statement
            ],
        )?;
    }
    Ok(())
}

pub(super) fn describe(db: &Connection, doc: &mut Value) -> Result<()> {
    let mut stmt = db.prepare(
        "SELECT src.doc,dst.doc,r.source_version,json_extract(r.sink_doc,'$.version')
        FROM basin_routes r JOIN basin_resources src ON r.source=src.id
        JOIN basin_resources dst ON r.sink=dst.id WHERE r.pipeline=? ORDER BY r.rowid",
    )?;
    let mut tables = Vec::new();
    let mut rows = stmt.query([field(doc, "id")?])?;
    while let Some(row) = rows.next()? {
        for (index, kind) in [(0, "stream"), (1, "sink")] {
            if index == 0 && !tables.is_empty() {
                continue;
            }
            let mut item = table(&serde_json::from_str(&row.get::<_, String>(index)?)?, kind);
            item["latest"] = item["version"].clone();
            item["version"] = json!(row.get::<_, i64>(index + 2)?);
            tables.push(item);
        }
    }
    doc["outdated"] = json!(tables.iter().any(|t| t["latest"] != t["version"]));
    doc["tables"] = Value::Array(tables);
    Ok(())
}

pub(super) fn upgrade(db: &Connection, account: &str, doc: &mut Value, ts: &str) -> Result<()> {
    let id = field(doc, "id")?;
    let plan = compile(db, account, field(doc, "sql")?)?;
    for (sink, _) in plan.outputs {
        db.execute(
            "UPDATE basin_routes SET source_version=?,sink_doc=? WHERE pipeline=? AND sink=?",
            params![
                plan.source["version"].as_i64(),
                sink.to_string(),
                id,
                field(&sink, "id")?
            ],
        )?;
    }
    doc["modified_at"] = json!(ts);
    doc["status"] = json!("running");
    doc.as_object_mut().unwrap().remove("failure_reason");
    save(db, doc)
}
