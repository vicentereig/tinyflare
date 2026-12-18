//! Local Workers management API and invocation of uploaded scripts.
use anyhow::Result;
use axum::{
    Json,
    body::Body,
    http::{HeaderMap, Method, StatusCode, Uri},
    response::{IntoResponse, Response},
};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use std::{collections::BTreeMap, path::Path};
use uuid::Uuid;

mod assets;
mod deployed;
pub use deployed::Fleet;
mod management;
mod model;
mod runtime;
mod upload;

use model::{Version, Worker};
use upload::Module;

pub fn init(db: &Connection) -> Result<()> {
    use std::os::unix::fs::PermissionsExt;
    if let Some(path) = db.path().filter(|s| !s.is_empty()) {
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))?;
    }
    db.execute_batch(
        "PRAGMA foreign_keys=ON;
         PRAGMA secure_delete=ON;
         PRAGMA journal_mode=WAL;
         CREATE TABLE IF NOT EXISTS workers(
           id TEXT PRIMARY KEY,account TEXT NOT NULL,name TEXT NOT NULL,metadata TEXT NOT NULL,
           UNIQUE(account,name)
         );
         CREATE TABLE IF NOT EXISTS versions(
           id TEXT PRIMARY KEY,worker TEXT NOT NULL REFERENCES workers(id) ON DELETE CASCADE,
           number INTEGER NOT NULL,metadata TEXT NOT NULL,files TEXT NOT NULL,UNIQUE(worker,number)
         );
         CREATE TABLE IF NOT EXISTS deployments(
           id TEXT PRIMARY KEY,worker TEXT NOT NULL REFERENCES workers(id) ON DELETE CASCADE,data TEXT NOT NULL
         );
         CREATE INDEX IF NOT EXISTS deployment_order ON deployments(worker);
         CREATE TABLE IF NOT EXISTS resources(
           owner TEXT NOT NULL,kind TEXT NOT NULL,id TEXT NOT NULL,data TEXT NOT NULL,PRIMARY KEY(owner,kind,id)
         );")?;
    assets::init(db)
}

#[derive(Debug)]
struct Failure(u16, u32, &'static str);

impl std::fmt::Display for Failure {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str(self.2)
    }
}
impl std::error::Error for Failure {}

fn reject(status: u16, code: u32, message: &'static str) -> anyhow::Error {
    Failure(status, code, message).into()
}
fn missing() -> anyhow::Error {
    reject(404, 10007, "Worker or resource not found")
}
fn invalid() -> anyhow::Error {
    reject(400, 10021, "Invalid Worker request")
}
fn unsupported() -> anyhow::Error {
    reject(501, 10000, "Unsupported Workers operation or configuration")
}
fn conflict() -> anyhow::Error {
    reject(409, 10013, "Worker resource conflict")
}
fn now() -> String {
    chrono::DateTime::from_timestamp_millis(crate::control::now())
        .expect("validated local clock")
        .to_rfc3339_opts(chrono::SecondsFormat::Micros, true)
}
fn object(body: &[u8]) -> Result<Value> {
    serde_json::from_slice::<Value>(body)
        .ok()
        .filter(Value::is_object)
        .ok_or_else(invalid)
}
fn merge(to: &mut Value, from: Value) {
    if let (Value::Object(to), Value::Object(from)) = (to, from) {
        to.extend(from)
    }
}
fn envelope(result: Value) -> Value {
    json!({"success":true,"result":result,"errors":[],"messages":[]})
}
fn ok(result: Value) -> Response {
    Json(envelope(result)).into_response()
}

struct Context<'a> {
    db: &'a Connection,
    account: &'a str,
    method: &'a str,
    headers: &'a HeaderMap,
    body: &'a [u8],
    query: BTreeMap<String, String>,
    workerd: &'a Path,
    fleet: &'a Fleet,
}

pub fn handle(
    db: &mut Connection,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    body: &[u8],
    workerd: &Path,
    fleet: &Fleet,
) -> Result<Response> {
    let mut execute = || -> Result<Response> {
        if let Some(response) = assets::handle(db, method, uri, headers, body)? {
            return Ok(response);
        }
        if headers
            .get("authorization")
            .is_none_or(|h| h != "Bearer tinyflare-local")
        {
            return Err(reject(401, 10000, "Authentication error"));
        }
        let decoded = uri
            .path()
            .trim_end_matches('/')
            .split('/')
            .map(|s| {
                percent_encoding::percent_decode_str(s)
                    .decode_utf8()
                    .map_err(|_| invalid())
            })
            .collect::<Result<Vec<_>>>()?;
        let parts: Vec<&str> = decoded.iter().map(|s| s.as_ref()).collect();
        let ["", "client", "v4", scope, account, "workers", tail @ ..] = parts.as_slice() else {
            return Err(missing());
        };
        if !upload::safe_name(account) {
            return Err(invalid());
        }
        let tx = db.transaction()?;
        let ctx = Context {
            db: &tx,
            account,
            method: method.as_str(),
            headers,
            body,
            workerd,
            fleet,
            query: url::form_urlencoded::parse(uri.query().unwrap_or("").as_bytes())
                .into_owned()
                .collect(),
        };
        let result = match *scope {
            "zones" => ctx.resource(tail, true),
            "accounts" => ctx.route(tail),
            _ => Err(missing()),
        }?;
        tx.commit()?;
        Ok(result)
    };
    match execute() {
        Err(err) if err.is::<Failure>() => {
            let Failure(status, code, message) = err.downcast::<Failure>().unwrap();
            let body = json!({
                "success":false, "result":null, "messages":[],
                "errors":[{"code":code,"message":message}]
            });
            Ok((StatusCode::from_u16(status)?, Json(body)).into_response())
        }
        result => result,
    }
}

impl Context<'_> {
    fn param(&self, key: &str) -> Option<&str> {
        self.query.get(key).map(String::as_str)
    }
    fn content_type(&self) -> &str {
        self.headers
            .get("content-type")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("")
    }

    fn page(&self, items: Vec<Value>, key: Option<&str>) -> Result<Response> {
        let number = |key, default| -> Result<usize> {
            match self.param(key) {
                Some(n) => n
                    .parse::<usize>()
                    .ok()
                    .filter(|n| *n > 0)
                    .ok_or_else(invalid),
                None => Ok(default),
            }
        };
        let total = items.len();
        let all = key == Some("items") && self.param("deployable") == Some("true");
        let page = if all { 1 } else { number("page", 1)? };
        let per = if all {
            total.max(1)
        } else {
            number("per_page", if key.is_some() { 10 } else { total.max(20) })?
        };
        if key == Some("deployments") && per > 100 {
            return Err(invalid());
        }
        let items: Vec<_> = items
            .into_iter()
            .skip((page - 1).saturating_mul(per))
            .take(per)
            .collect();
        let count = items.len();
        let mut response = envelope(match key {
            Some(k) => json!({(k):items}),
            None => json!(items),
        });
        response["result_info"] = json!({"count":count,"page":page,"per_page":per,"total_count":total,"total_pages":total.div_ceil(per)});
        Ok(Json(response).into_response())
    }

    fn list(&self, kind: &str) -> Result<Response> {
        let mut stmt = self
            .db
            .prepare("SELECT metadata FROM workers WHERE account=? ORDER BY name")?;
        let mut rows = stmt.query([self.account])?;
        let mut items = vec![];
        while let Some(row) = rows.next()? {
            let w: Worker = serde_json::from_str(&row.get::<_, String>(0)?)?;
            if self.param("name").is_some_and(|q| !w.name.contains(q))
                || self.param("id").is_some_and(|q| w.id != q && w.name != q)
                || self.param("tags").is_some_and(|tags| {
                    !tags.split(',').all(|t| {
                        w.settings["tags"]
                            .as_array()
                            .is_some_and(|l| l.iter().any(|a| a == t))
                    })
                })
            {
                continue;
            }
            items.push(match kind {
                "workers" => w.info(self)?,
                "scripts-search" => {
                    let metadata = w.metadata(None);
                    json!({
                        "id":w.id, "script_name":w.name, "service_name":w.name,
                        "environment_name":"production", "environment_is_default":true,
                        "created_on":metadata["created_on"],"modified_on":metadata["modified_on"]
                    })
                }
                _ => w.metadata(w.active(self.db, None, false)?.as_ref()),
            });
        }
        self.page(items, None)
    }

    fn route(&self, path: &[&str]) -> Result<Response> {
        match (self.method, path) {
            ("GET", [kind @ ("scripts" | "scripts-search" | "workers")]) => self.list(kind),
            ("POST", ["workers"]) => {
                let patch = object(self.body)?;
                let name = patch["name"].as_str().ok_or_else(invalid)?;
                if Worker::load(self.db, self.account, name, false)?.is_some() {
                    return Err(conflict());
                }
                let mut w = Worker::new(name)?;
                self.update_worker(&mut w, patch)
            }
            (_, ["workers", key, tail @ ..]) => {
                let mut worker =
                    Worker::load(self.db, self.account, key, true)?.ok_or_else(missing)?;
                match (self.method, tail) {
                    ("GET", []) => Ok(ok(worker.info(self)?)),
                    ("PATCH" | "PUT", []) => self.update_worker(&mut worker, object(self.body)?),
                    ("DELETE", []) => self.delete(&worker),
                    (_, ["versions", sub @ ..]) => self.versions(&mut worker, sub, true),
                    _ => Err(unsupported()),
                }
            }
            (_, ["services", _, "environments", _, tail @ ..])
                if !matches!(tail, ["settings"] | ["content"]) =>
            {
                Err(unsupported())
            }
            (_, ["services", name, "environments", "production", tail @ ..])
            | (_, ["scripts", name, tail @ ..]) => {
                let mut w = match Worker::load(self.db, self.account, name, false)? {
                    Some(w) => w,
                    None if matches!((self.method, tail), ("PUT", []) | ("POST", ["versions"])) => {
                        Worker::new(name)?
                    }
                    None => return Err(missing()),
                };
                match (self.method, tail) {
                    ("DELETE", []) => self.delete(&w),
                    ("PUT", [] | ["content"]) => self.upload(&mut w, true, !tail.is_empty()),
                    ("GET", [] | ["content"] | ["content", "v2"]) => {
                        match w.active(self.db, None, true)? {
                            Some(v) => upload::download(&v, self.headers),
                            None => Ok(StatusCode::NO_CONTENT.into_response()),
                        }
                    }
                    ("GET", ["metadata"]) => {
                        Ok(ok(w.metadata(w.active(self.db, None, false)?.as_ref())))
                    }
                    (_, ["versions", sub @ ..]) => self.versions(&mut w, sub, false),
                    (_, ["deployments", sub @ ..]) => self.deployments(&mut w, sub),
                    (_, ["secrets" | "secrets-bulk", ..]) => self.secrets(&mut w, tail),
                    _ => self.settings(&mut w, tail),
                }
            }
            _ => self.resource(path, false),
        }
    }

    fn update_worker(&self, w: &mut Worker, patch: Value) -> Result<Response> {
        if let Some(name) = patch.get("name") {
            let name = name.as_str().ok_or_else(invalid)?;
            if name != w.name {
                if Worker::load(self.db, self.account, name, false)?.is_some()
                    || !w.references(self)?.workers.is_empty()
                {
                    return Err(conflict());
                }
                let new_name = Worker::new(name)?.name;
                self.db.execute(
                    "UPDATE resources SET data=json_set(data,'$.service',?)
                    WHERE owner=? AND kind='domains' AND json_extract(data,'$.service')=?",
                    params![new_name, self.account, w.name],
                )?;
                w.name = new_name;
            }
        }
        w.update_settings(&patch)?;
        if let Some(s) = patch.get("subdomain") {
            management::set_subdomain(w, s)?;
        }
        w.save(self.db, self.account)?;
        Ok(ok(w.info(self)?))
    }

    fn delete(&self, w: &Worker) -> Result<Response> {
        if w.references(self)?.workers.values().any(|id| id != &w.id) {
            return Err(conflict());
        }
        self.db.execute(
            "DELETE FROM resources WHERE owner=? AND kind='domains'
            AND json_extract(data,'$.service')=?",
            params![self.account, w.name],
        )?;
        self.db.execute("DELETE FROM workers WHERE id=?", [&w.id])?;
        Ok(ok(Value::Null))
    }

    fn upload(&self, w: &mut Worker, deploy: bool, content_only: bool) -> Result<Response> {
        let (patch, files) = upload::parse(self.content_type(), self.body)?;
        let version = if content_only {
            let mut v = w.active(self.db, None, false)?.ok_or_else(missing)?;
            v.assets_only = false;
            v.files = files;
            for k in ["main_module", "body_part"] {
                v.config.as_object_mut().unwrap().remove(k);
                if let Some(value) = patch.get(k) {
                    v.config[k] = value.clone()
                }
            }
            v
        } else {
            let previous = w.version(self.db, "latest", false)?;
            let mut v = Version::new(files);
            v.patch(
                &patch,
                previous.as_ref(),
                self.param("bindings_inherit") == Some("strict"),
            )?;
            if deploy {
                w.update_settings(&patch)?
            }
            v
        };
        let v = w.publish(self, version, deploy, "upload")?;
        Ok(ok(if deploy {
            w.metadata(Some(&v))
        } else {
            v.details(true)
        }))
    }

    fn versions(&self, w: &mut Worker, path: &[&str], modern: bool) -> Result<Response> {
        match (self.method, path) {
            ("GET", []) => self.page(w.versions(self.db, modern)?, (!modern).then_some("items")),
            ("GET", [id]) => {
                let include = |field: &str| {
                    modern
                        && self
                            .param("include")
                            .is_some_and(|p| p.split(',').any(|s| s == field))
                };
                let modules = include("modules");
                let mut v = w.version(self.db, id, modules)?.ok_or_else(missing)?;
                if modules && !include("sourcemaps") {
                    v.files
                        .retain(|f| f.content_type != "application/source-map");
                }
                if !modern {
                    return Ok(ok(v.details(true)));
                }
                let mut data = v.info(modules);
                if include("asset_manifest")
                    && let Some(jwt) = v.config["assets"]["jwt"].as_str()
                {
                    data["asset_manifest"] = assets::manifest(self.db, jwt)?;
                }
                Ok(ok(data))
            }
            ("POST", []) if !modern => self.upload(w, false, false),
            ("POST", []) | ("PATCH", ["latest"]) if modern => {
                let patch = object(self.body)?;
                let mut previous = w.version(self.db, "latest", self.method == "PATCH")?;
                let mut v = if self.method == "PATCH" {
                    previous.take().ok_or_else(missing)?
                } else {
                    Version::new(vec![])
                };
                v.patch_json(patch, previous.as_ref())?;
                let v = w.publish(self, v, self.param("deploy") == Some("true"), "upload")?;
                Ok(ok(v.info(false)))
            }
            ("DELETE", [id]) if modern && *id != "latest" => {
                let used:bool=self.db.query_row(
                    "SELECT EXISTS(SELECT 1 FROM deployments, json_each(deployments.data,'$.versions') AS v
                     WHERE worker=? AND json_extract(v.value,'$.version_id')=?)",
                    params![w.id,id],|r|r.get(0))?;
                if used {
                    return Err(conflict());
                }
                if self.db.execute(
                    "DELETE FROM versions WHERE worker=? AND id=?",
                    params![w.id, id],
                )? == 0
                {
                    return Err(missing());
                }
                Ok(ok(Value::Null))
            }
            _ => Err(unsupported()),
        }
    }

    fn deployments(&self, w: &mut Worker, path: &[&str]) -> Result<Response> {
        match (self.method, path) {
            ("GET", []) => {
                let date = |s: &str| chrono::DateTime::parse_from_rfc3339(s).map_err(|_| invalid());
                let since = self.param("since").map(date).transpose()?;
                let until = self.param("until").map(date).transpose()?;
                let mut stmt = self
                    .db
                    .prepare("SELECT data FROM deployments WHERE worker=? ORDER BY rowid DESC")?;
                let mut rows = stmt.query([&w.id])?;
                let mut items = vec![];
                while let Some(row) = rows.next()? {
                    let data: Value = serde_json::from_str(&row.get::<_, String>(0)?)?;
                    let created = date(data["created_on"].as_str().ok_or_else(invalid)?)?;
                    if since.is_some_and(|d| d > created) || until.is_some_and(|d| d < created) {
                        continue;
                    }
                    items.push(data);
                }
                self.page(items, Some("deployments"))
            }
            ("GET", [id]) => Ok(ok(w.deployment(self.db, Some(id))?.ok_or_else(missing)?)),
            ("POST", []) => {
                let data = w.deploy(self, object(self.body)?, "deployment")?;
                w.save(self.db, self.account)?;
                Ok(ok(data))
            }
            ("DELETE", [id]) => {
                if w.deployment(self.db, None)?.is_some_and(|d| d["id"] == *id) {
                    return Err(conflict());
                }
                if self.db.execute(
                    "DELETE FROM deployments WHERE worker=? AND id=?",
                    params![w.id, id],
                )? == 0
                {
                    return Err(missing());
                }
                Ok(ok(Value::Null))
            }
            _ => Err(unsupported()),
        }
    }
}
