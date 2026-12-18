//! Basin Pipelines v1. All state, including R2 objects and Catalog commits,
//! lives on the same connection. No operation needs a cloud credential.
use anyhow::{Context, Result, ensure};
use axum::{
    Json,
    http::{HeaderMap, Method, StatusCode, Uri},
    response::{IntoResponse, Response},
};
use chrono::DateTime;
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use std::collections::{BTreeMap, BTreeSet};
use uuid::Uuid;

mod config;
mod dispatch;
mod ingest;
mod processing;
mod schema;

pub fn init(db: &Connection) -> Result<()> {
    db.execute_batch("PRAGMA foreign_keys=ON;
        CREATE TABLE IF NOT EXISTS basin_resources(
            id TEXT PRIMARY KEY, account TEXT NOT NULL, kind TEXT NOT NULL,
            name TEXT NOT NULL COLLATE NOCASE, doc TEXT NOT NULL,
            UNIQUE(account,kind,name)
        );
        CREATE TABLE IF NOT EXISTS basin_routes(
            pipeline TEXT REFERENCES basin_resources ON DELETE CASCADE,
            source TEXT REFERENCES basin_resources ON DELETE CASCADE,
            sink TEXT REFERENCES basin_resources ON DELETE CASCADE,
            source_version INTEGER NOT NULL, sink_doc TEXT NOT NULL, statement TEXT NOT NULL,
            PRIMARY KEY(pipeline,sink)
        );
        CREATE TABLE IF NOT EXISTS basin_inputs(
            seq INTEGER PRIMARY KEY AUTOINCREMENT, stream TEXT REFERENCES basin_resources ON DELETE CASCADE,
            received INTEGER NOT NULL, payload TEXT NOT NULL
        );
        CREATE TABLE IF NOT EXISTS basin_work(
            input INTEGER REFERENCES basin_inputs ON DELETE CASCADE,
            pipeline TEXT NOT NULL, sink TEXT NOT NULL, PRIMARY KEY(input,pipeline,sink),
            FOREIGN KEY(pipeline,sink) REFERENCES basin_routes ON DELETE CASCADE
        );
        CREATE TABLE IF NOT EXISTS basin_output(
            seq INTEGER PRIMARY KEY AUTOINCREMENT, pipeline TEXT NOT NULL, sink TEXT NOT NULL,
            received INTEGER NOT NULL, event TEXT NOT NULL,
            FOREIGN KEY(pipeline,sink) REFERENCES basin_routes ON DELETE CASCADE
        );
        CREATE INDEX IF NOT EXISTS basin_by_sink ON basin_output(sink,seq);
        CREATE TABLE IF NOT EXISTS basin_stats(
            stream TEXT PRIMARY KEY REFERENCES basin_resources ON DELETE CASCADE,
            second INTEGER NOT NULL, bytes INTEGER NOT NULL, accepted INTEGER NOT NULL, dropped INTEGER NOT NULL
        );")?;
    Ok(())
}

#[derive(Debug)]
struct Fault(u16, String);

impl std::fmt::Display for Fault {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.1)
    }
}
impl std::error::Error for Fault {}

fn bad(message: &str) -> Fault {
    Fault(400, message.into())
}
fn missing() -> Fault {
    Fault(404, "Resource not found".into())
}
fn field<'a>(input: &'a Value, key: &str) -> Result<&'a str> {
    input[key]
        .as_str()
        .filter(|s| !s.trim().is_empty() && !s.contains('\0'))
        .ok_or_else(|| bad(&format!("Expected non-empty {key}")).into())
}

fn stamp(now: i64) -> Result<String> {
    Ok(DateTime::from_timestamp_millis(now)
        .ok_or_else(|| bad("Invalid timestamp"))?
        .to_rfc3339_opts(chrono::SecondsFormat::Millis, true))
}

fn success(result: Value) -> Value {
    json!({"success":true,"result":result,"errors":[],"messages":[]})
}

fn authenticate(headers: &HeaderMap) -> Result<()> {
    ensure!(
        headers
            .get("authorization")
            .is_some_and(|v| v == "Bearer tinyflare-local"),
        Fault(401, "Local token required".into())
    );
    Ok(())
}

fn content_type(headers: &HeaderMap) -> Result<()> {
    ensure!(
        headers
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.split(';').next())
            .is_some_and(|s| s.trim().eq_ignore_ascii_case("application/json")),
        Fault(415, "Expected application/json".into())
    );
    Ok(())
}

fn input(body: &[u8], headers: &HeaderMap) -> Result<Value> {
    content_type(headers)?;
    serde_json::from_slice(body).map_err(|_| bad("Invalid JSON").into())
}

pub fn handle(
    db: &mut Connection,
    buckets: &BTreeSet<String>,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    body: &[u8],
    local: crate::platform::LocalServer,
) -> Result<Response> {
    let now = local.request_time(headers);
    let path = uri.path().trim_matches('/').split('/').collect::<Vec<_>>();
    let result = (|| -> Result<Response> {
        let ts = stamp(now)?;
        if let ["basin", "streams", stream] = path.as_slice() {
            return processing::ingest(db, stream, method, headers, body, now);
        }
        let [
            "client",
            "v4",
            "accounts",
            account,
            "pipelines",
            "v1",
            kind,
            tail @ ..,
        ] = path.as_slice()
        else {
            return Err(missing().into());
        };
        authenticate(headers)?;
        ensure!(!account.is_empty(), bad("Expected account"));
        let tx = db.transaction()?;
        let mut envelope = match (*kind, method.as_str(), tail) {
            ("validate_sql", "POST", []) => {
                let request = input(body, headers)?;
                success(dispatch::validate(&tx, account, field(&request, "sql")?)?)
            }
            ("pipelines", "POST", [id, "update_tables"]) => {
                let mut doc = get(&tx, account, kind, id)?;
                dispatch::upgrade(&tx, account, &mut doc, &ts)?;
                success(details(&tx, account, kind, doc)?)
            }
            ("pipelines" | "streams" | "sinks", _, _) => match (method.as_str(), tail) {
                ("GET", []) => list(&tx, account, kind, uri)?,
                ("GET", [id]) => {
                    success(details(&tx, account, kind, get(&tx, account, kind, id)?)?)
                }
                ("POST", []) => success(create(
                    &tx,
                    buckets,
                    account,
                    kind,
                    &input(body, headers)?,
                    now,
                    &ts,
                )?),
                ("PATCH", [id]) if *kind != "pipelines" => {
                    let mut doc = get(&tx, account, kind, id)?;
                    let req = input(body, headers)?;
                    if *kind == "streams" {
                        config::stream(&mut doc, &req, false)?;
                    } else {
                        config::patch_sink(&mut doc, &req)?;
                    }
                    doc["modified_at"] = json!(ts);
                    doc["version"] = json!(doc["version"].as_i64().context("missing version")? + 1);
                    save(&tx, &doc)?;
                    success(details(&tx, account, kind, doc)?)
                }
                ("DELETE", [id]) => {
                    get(&tx, account, kind, id)?;
                    // A deleted stream removes its dependent pipelines and buffered data.
                    if *kind == "streams" {
                        tx.execute(
                            "DELETE FROM basin_resources WHERE id IN
                            (SELECT pipeline FROM basin_routes WHERE source=?)",
                            [id],
                        )?;
                    }
                    if *kind == "sinks" {
                        let used: bool = tx.query_row(
                            "SELECT EXISTS(SELECT 1 FROM basin_routes WHERE sink=?)",
                            [id],
                            |r| r.get(0),
                        )?;
                        ensure!(!used, Fault(409, "Sink is in use".into()));
                    }
                    tx.execute("DELETE FROM basin_resources WHERE id=?", [id])?;
                    if *kind == "pipelines" {
                        tx.execute(
                            "DELETE FROM basin_inputs WHERE NOT EXISTS
                             (SELECT 1 FROM basin_work WHERE input=basin_inputs.seq)",
                            [],
                        )?;
                    }
                    success(json!({}))
                }
                (_, [] | [_]) => return Err(Fault(405, "Unsupported method".into()).into()),
                _ => return Err(missing().into()),
            },
            _ => return Err(missing().into()),
        };
        tx.commit()?;
        if *kind == "streams" {
            let endpoint = |doc: &mut Value| {
                if let Some(id) = doc["id"].as_str() {
                    doc["endpoint"] = json!(format!("http://{}/basin/streams/{id}", local.address));
                }
            };
            if let Some(list) = envelope["result"].as_array_mut() {
                list.iter_mut().for_each(endpoint);
            } else {
                endpoint(&mut envelope["result"]);
            }
        }
        Ok(Json(envelope).into_response())
    })();
    match result {
        Err(err) if err.is::<Fault>() => {
            let Fault(status, message) = err.downcast::<Fault>()?;
            let mut answer = json!({"success":false,"result":null,"messages":[],"errors":[{"code":status,"message":message}]});
            if status == 422 {
                answer["diagnostics"] = json!([{"message":message,"span":null}]);
            }
            Ok((StatusCode::from_u16(status)?, Json(answer)).into_response())
        }
        result => result,
    }
}

fn save(db: &Connection, doc: &Value) -> Result<()> {
    db.execute(
        "UPDATE basin_resources SET doc=? WHERE id=?",
        params![doc.to_string(), field(doc, "id")?],
    )?;
    Ok(())
}

fn get(db: &Connection, account: &str, kind: &str, id: &str) -> Result<Value> {
    let text: String = db
        .query_row(
            "SELECT doc FROM basin_resources WHERE account=? AND kind=? AND id=?",
            [account, kind, id],
            |row| row.get(0),
        )
        .optional()?
        .ok_or_else(missing)?;
    Ok(serde_json::from_str(&text)?)
}

fn details(db: &Connection, account: &str, kind: &str, mut doc: Value) -> Result<Value> {
    match kind {
        "pipelines" => dispatch::describe(db, &mut doc)?,
        "sinks" => {
            doc["latest"] = doc["version"].clone();
            let mut stmt =
                db.prepare("SELECT pipeline FROM basin_routes WHERE sink=? ORDER BY rowid")?;
            let links = stmt
                .query_map([field(&doc, "id")?], |r| r.get::<_, String>(0))?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            if !links.is_empty() {
                doc["used_by"] = Value::Array(
                    links
                        .into_iter()
                        .map(|id| {
                            let href = format!(
                                "/client/v4/accounts/{account}/pipelines/v1/pipelines/{id}"
                            );
                            json!({"type":"pipeline","id":id,"href":href})
                        })
                        .collect(),
                );
            }
        }
        _ => (),
    }
    Ok(doc)
}

fn create(
    db: &Connection,
    buckets: &BTreeSet<String>,
    account: &str,
    kind: &str,
    req: &Value,
    now: i64,
    ts: &str,
) -> Result<Value> {
    let name = field(req, "name")?;
    ensure!(name.chars().count() <= 128, bad("Name too long"));
    let count: i64 = db.query_row(
        "SELECT count(*) FROM basin_resources WHERE account=? AND kind=?",
        [account, kind],
        |r| r.get(0),
    )?;
    ensure!(
        count < 20,
        Fault(429, format!("Account limit of 20 {kind} reached"))
    );
    // Streams and sinks share the SQL table namespace.
    let duplicate: bool = db.query_row(
        "SELECT EXISTS(SELECT 1 FROM basin_resources WHERE account=? AND name=?
         AND (kind='pipelines')=(?='pipelines'))",
        [account, name, kind],
        |r| r.get(0),
    )?;
    ensure!(!duplicate, Fault(409, "Name already in use".into()));
    let id = Uuid::new_v4().simple().to_string();
    let mut doc = json!({"id":id,"name":name,"created_at":ts,"modified_at":ts});
    if kind == "pipelines" {
        schema::keys(req, &["name", "sql"])?;
        doc["sql"] = json!(field(req, "sql")?);
        doc["status"] = json!("running");
    } else {
        doc["version"] = json!(1);
        if kind == "streams" {
            config::stream(&mut doc, req, true)?;
        } else {
            config::sink(&mut doc, req, account, buckets)?;
            if doc["type"] != "r2" {
                crate::catalog::create(db, account, &doc, now)
                    .map_err(|err| Fault(409, err.to_string()))?;
            }
        }
    }
    db.execute(
        "INSERT INTO basin_resources(id,account,kind,name,doc) VALUES(?,?,?,?,?)",
        params![id, account, kind, name, doc.to_string()],
    )?;
    if kind == "pipelines" {
        dispatch::link(db, account, &id, field(&doc, "sql")?)?;
    }
    Ok(doc)
}

fn list(db: &Connection, account: &str, kind: &str, uri: &Uri) -> Result<Value> {
    let query = url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
        .collect::<BTreeMap<_, _>>();
    let number = |key: &str, default: usize| -> Result<usize> {
        let Some(v) = query.get(key) else {
            return Ok(default);
        };
        Ok(v.parse()
            .ok()
            .filter(|n| *n > 0)
            .ok_or_else(|| bad("Expected positive page and per_page"))?)
    };
    let page = number("page", 1)?;
    let per_page = number("per_page", 20)?;
    let order = query
        .get("order_by")
        .map(|v| v.as_ref())
        .unwrap_or("created_at");
    let direction = query.get("direction").map(|v| v.as_ref()).unwrap_or("asc");
    ensure!(
        matches!(order, "name" | "created_at") && matches!(direction, "asc" | "desc"),
        bad("Invalid sort parameters")
    );
    let name = query.get("name");
    ensure!(
        name.is_none_or(|v| (1..=128).contains(&v.chars().count())),
        bad("Invalid name filter")
    );
    let pipeline = query.get("pipeline_id").map(|s| s.as_ref());
    let mut stmt=db.prepare(
        "SELECT doc FROM basin_resources WHERE account=?1 AND kind=?2
        AND instr(lower(name),lower(?3))>0 AND (?4 IS NULL OR EXISTS(
           SELECT 1 FROM basin_routes WHERE pipeline=?4 AND basin_resources.id IN(source,sink))) ORDER BY rowid"
    )?;
    let docs = stmt.query_map(
        params![
            account,
            kind,
            name.map(|s| s.as_ref()).unwrap_or(""),
            pipeline
        ],
        |r| r.get::<_, String>(0),
    )?;
    let mut result = Vec::new();
    for doc in docs {
        result.push(serde_json::from_str::<Value>(&doc?)?);
    }
    result.sort_by(|a, b| a[order].as_str().cmp(&b[order].as_str()));
    if direction == "desc" {
        result.reverse();
    }
    let total = result.len();
    let entries = result
        .into_iter()
        .skip((page - 1).saturating_mul(per_page))
        .take(per_page)
        .collect::<Vec<_>>();
    let mut answer = success(json!(entries));
    answer["result_info"] =
        json!({"count":entries.len(),"total_count":total,"page":page,"per_page":per_page});
    Ok(answer)
}

pub fn send(db: &mut Connection, stream: &str, body: &[u8], now: i64) -> Result<()> {
    processing::worker(db, stream, body, now)
}

pub fn flush(db: &mut Connection, now: i64) -> Result<()> {
    processing::flush(db, now)
}
