//! Local Basin Catalog. The caller owns the transaction for each sink operation.
use anyhow::{Context, Result, bail, ensure};
use axum::{
    Json,
    http::{HeaderMap, Method, StatusCode, Uri},
    response::{IntoResponse, Response},
};
use md5::{Digest, Md5};
use rusqlite::{Connection, OptionalExtension, params};
use serde_json::{Value, json};
use uuid::Uuid;

mod iceberg;
mod maintenance;
mod manifest;
mod partition;
mod query;
mod rest;
mod updates;

pub fn init(db: &Connection, test_clock: bool) -> Result<()> {
    db.execute_batch(
        "CREATE TABLE IF NOT EXISTS catalogs(
            account TEXT NOT NULL, bucket TEXT NOT NULL, id TEXT UNIQUE NOT NULL,
            active INTEGER NOT NULL, PRIMARY KEY(account,bucket));
         CREATE TABLE IF NOT EXISTS catalog_tables(
            warehouse TEXT NOT NULL, namespace TEXT NOT NULL, name TEXT NOT NULL,
            id TEXT UNIQUE NOT NULL, sink TEXT NOT NULL, metadata TEXT NOT NULL,
            created INTEGER, updated INTEGER, PRIMARY KEY(warehouse,namespace,name));
         CREATE TABLE IF NOT EXISTS catalog_batches(
            table_id TEXT NOT NULL, batch TEXT NOT NULL, digest BLOB NOT NULL,
            PRIMARY KEY(table_id,batch));
         CREATE TABLE IF NOT EXISTS catalog_namespaces(
            warehouse TEXT NOT NULL, namespace TEXT NOT NULL, properties TEXT NOT NULL DEFAULT '{}',
            id TEXT, created INTEGER, updated INTEGER, PRIMARY KEY(warehouse,namespace));
         INSERT OR IGNORE INTO catalog_namespaces(warehouse,namespace)
            SELECT warehouse,namespace FROM catalog_tables;
         CREATE TABLE IF NOT EXISTS catalog_staged(
            id TEXT PRIMARY KEY, warehouse TEXT NOT NULL, namespace TEXT NOT NULL, name TEXT NOT NULL);",
    )?;
    // Older catalogs have no directory IDs for namespaces or creation times.
    // Preserve them and leave unknown times null instead of dating them at restart.
    let tx = db.unchecked_transaction()?;
    if !db
        .prepare("SELECT 1 FROM pragma_table_info('catalog_namespaces') WHERE name='id'")?
        .exists([])?
    {
        db.execute_batch(
            "ALTER TABLE catalog_namespaces ADD COLUMN id TEXT;
             ALTER TABLE catalog_namespaces ADD COLUMN created INTEGER;
             ALTER TABLE catalog_namespaces ADD COLUMN updated INTEGER;",
        )?;
    }
    if !db
        .prepare("SELECT 1 FROM pragma_table_info('catalog_tables') WHERE name='created'")?
        .exists([])?
    {
        db.execute_batch(
            "ALTER TABLE catalog_tables ADD COLUMN created INTEGER;
             ALTER TABLE catalog_tables ADD COLUMN updated INTEGER;",
        )?;
    }
    let missing = db
        .prepare("SELECT rowid FROM catalog_namespaces WHERE id IS NULL")?
        .query_map([], |r| r.get::<_, i64>(0))?
        .collect::<rusqlite::Result<Vec<_>>>()?;
    for row in missing {
        db.execute(
            "UPDATE catalog_namespaces SET id=? WHERE rowid=?",
            params![Uuid::new_v4().to_string(), row],
        )?;
    }
    tx.commit()?;
    maintenance::init(db, test_clock)
}

fn identifier(value: &str) -> bool {
    !value.is_empty()
        && value.len() <= 255
        && value
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'-'))
}

fn text<'a>(value: &'a Value, key: &str) -> Result<&'a str> {
    value[key]
        .as_str()
        .filter(|s| !s.is_empty())
        .with_context(|| format!("Missing {key}"))
}

fn catalog(db: &Connection, account: &str, bucket: &str) -> Result<Option<(String, bool)>> {
    Ok(db
        .query_row(
            "SELECT id,active FROM catalogs WHERE account=? AND bucket=?",
            [account, bucket],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .optional()?)
}

struct Table<'a> {
    db: &'a Connection,
    bucket: &'a str,
    warehouse: String,
    namespace: &'a str,
    name: &'a str,
}

impl<'a> Table<'a> {
    fn destination(db: &'a Connection, account: &str, sink: &'a Value) -> Result<Self> {
        let config = &sink["config"];
        ensure!(
            text(config, "account_id")? == account,
            "Catalog account mismatch"
        );
        let bucket = text(config, "bucket")?;
        let namespace = match config.get("namespace") {
            Some(_) => text(config, "namespace")?,
            None => "default",
        };
        let name = text(config, "table_name")?;
        ensure!(
            identifier(namespace) && identifier(name),
            "Unsupported namespace or table name"
        );
        let Some((warehouse, true)) = catalog(db, account, bucket)? else {
            bail!("Enable Basin Catalog for this bucket first")
        };
        Ok(Self {
            db,
            bucket,
            warehouse,
            namespace,
            name,
        })
    }

    fn lookup(&self) -> Result<Option<(String, String, String)>> {
        Ok(self.db.query_row("SELECT id,sink,metadata FROM catalog_tables WHERE warehouse=? AND namespace=? AND name=?",
            [&self.warehouse,self.namespace,self.name], |r| Ok((r.get(0)?,r.get(1)?,r.get(2)?))).optional()?)
    }

    fn root(&self, id: &str) -> String {
        format!(
            "s3://{}/__r2_data_catalog/{}/{id}",
            self.bucket, self.warehouse
        )
    }

    fn key<'b>(&self, id: &str, uri: &'b str) -> Result<&'b str> {
        let relative = uri
            .strip_prefix(&format!("{}/", self.root(id)))
            .context("Object outside table")?;
        ensure!(
            relative
                .split('/')
                .all(|segment| !matches!(segment, "" | "." | ".."))
                && !relative.contains(['?', '#', '\\'])
                && !relative.chars().any(char::is_control)
                && !relative.to_ascii_lowercase().contains("%2f")
                && !relative.to_ascii_lowercase().contains("%2e")
                && !relative.to_ascii_lowercase().contains("%5c")
                && !relative.contains("%25"),
            "Invalid object path"
        );
        uri.strip_prefix(&format!("s3://{}/", self.bucket))
            .context("Invalid R2 path")
    }

    fn put(&self, id: &str, uri: &str, bytes: &[u8], now: i64) -> Result<()> {
        let key = self.key(id, uri)?;
        let mime = if key.ends_with(".json") {
            "application/json"
        } else if key.ends_with(".parquet") {
            "application/vnd.apache.parquet"
        } else {
            "application/octet-stream"
        };
        self.db.execute(
            "INSERT INTO objects(bucket,key,data,etag,uploaded,metadata) VALUES(?,?,?,?,?,?)",
            params![
                self.bucket,
                key,
                bytes,
                hex::encode(Md5::digest(bytes)),
                now,
                json!({"content-type":mime}).to_string()
            ],
        )?;
        Ok(())
    }

    fn read(&self, id: &str, uri: &str) -> Result<Vec<u8>> {
        self.db
            .query_row(
                "SELECT data FROM objects WHERE bucket=? AND key=?",
                [self.bucket, self.key(id, uri)?],
                |r| r.get(0),
            )
            .optional()?
            .context("Missing Iceberg object")
    }

    fn load(&self, id: &str, uri: &str) -> Result<Value> {
        let metadata: Value = serde_json::from_slice(&self.read(id, uri)?)?;
        ensure!(
            metadata["table-uuid"] == id
                && metadata["location"] == self.root(id)
                && metadata["format-version"] == 2,
            "Invalid Iceberg table metadata"
        );
        ensure!(
            metadata["refs"].is_object() && metadata["properties"].is_object(),
            "Invalid metadata maps"
        );
        for key in [
            "schemas",
            "partition-specs",
            "sort-orders",
            "snapshots",
            "snapshot-log",
            "metadata-log",
        ] {
            updates::items(&metadata, key)?;
        }
        for snapshot in updates::items(&metadata, "snapshots")? {
            self.key(id, text(snapshot, "manifest-list")?)?;
        }
        for prior in updates::items(&metadata, "metadata-log")? {
            self.key(id, text(prior, "metadata-file")?)?;
        }
        Ok(metadata)
    }
}

pub fn create(db: &Connection, account: &str, sink: &Value, now: i64) -> Result<()> {
    let table = Table::destination(db, account, sink)?;
    ensure!(
        sink["format"]["type"] == "parquet",
        "Catalog requires Parquet"
    );
    ensure!(table.lookup()?.is_none(), "Iceberg table already exists");
    let id = Uuid::new_v4().to_string();
    let location = table.root(&id);
    let metadata = iceberg::initial(sink, &id, &location, now)?;
    let uri = format!("{location}/metadata/00000-{}.metadata.json", Uuid::new_v4());
    table.put(&id, &uri, &serde_json::to_vec(&metadata)?, now)?;
    db.execute(
        "INSERT OR IGNORE INTO catalog_namespaces(warehouse,namespace,id,created) VALUES(?,?,?,?)",
        params![
            table.warehouse,
            table.namespace,
            Uuid::new_v4().to_string(),
            now
        ],
    )?;
    db.execute(
        "INSERT INTO catalog_tables(warehouse,namespace,name,id,sink,metadata,created) VALUES(?,?,?,?,?,?,?)",
        params![
            table.warehouse,
            table.namespace,
            table.name,
            id,
            text(sink, "id")?,
            uri, now
        ],
    )?;
    Ok(())
}

pub fn append(
    db: &Connection,
    account: &str,
    sink: &Value,
    rows: &[Value],
    batch_id: &str,
    now: i64,
) -> Result<()> {
    use sha2::Sha256;
    let table = Table::destination(db, account, sink)?;
    let (id, owner, previous) = table.lookup()?.context("Unknown Iceberg table")?;
    ensure!(owner == text(sink, "id")?, "Sink does not own this table");
    let digest = Sha256::digest(serde_json::to_vec(rows)?).to_vec();
    if let Some(prior) = db
        .query_row(
            "SELECT digest FROM catalog_batches WHERE table_id=? AND batch=?",
            [&id, batch_id],
            |r| r.get::<_, Vec<u8>>(0),
        )
        .optional()?
    {
        ensure!(digest == prior, "Conflicting replay of committed batch");
        return Ok(());
    }
    if !rows.is_empty() {
        let uri = iceberg::commit(&table, &id, &previous, &sink["format"], rows, now)?;
        ensure!(
            db.execute(
                "UPDATE catalog_tables SET metadata=?,updated=? WHERE id=? AND metadata=?",
                params![uri, now, id, previous]
            )? == 1,
            "Conflicting Iceberg commit"
        );
    }
    db.execute(
        "INSERT INTO catalog_batches(table_id,batch,digest) VALUES(?,?,?)",
        params![id, batch_id, digest],
    )?;
    Ok(())
}

fn success(result: Value) -> Response {
    Json(json!({"success":true,"result":result,"errors":[],"messages":[]})).into_response()
}

fn error(rest: bool, code: StatusCode, message: &str) -> Response {
    let value = if rest {
        let kind = match code {
            StatusCode::NOT_FOUND if message.contains("namespace") => "NoSuchNamespaceException",
            StatusCode::NOT_FOUND => "NoSuchTableException",
            StatusCode::CONFLICT if message.contains("already exists") => "AlreadyExistsException",
            StatusCode::CONFLICT if message.contains("not empty") => "NamespaceNotEmptyException",
            StatusCode::CONFLICT => "CommitFailedException",
            StatusCode::INTERNAL_SERVER_ERROR => "ServiceFailureException",
            StatusCode::UNAUTHORIZED => "NotAuthorizedException",
            StatusCode::FORBIDDEN => "ForbiddenException",
            StatusCode::METHOD_NOT_ALLOWED => "UnsupportedOperationException",
            _ => "BadRequestException",
        };
        json!({"error":{"message":message,"type":kind,"code":code.as_u16()}})
    } else {
        json!({"success":false,"result":null,"errors":[{"code":code.as_u16(),"message":message}],"messages":[]})
    };
    (code, Json(value)).into_response()
}

fn description(origin: &str, account: &str, bucket: &str, id: &str, active: bool) -> Value {
    json!({"name":format!("{account}_{bucket}"),"bucket":bucket,"id":id,
        "catalog_uri":format!("{origin}/iceberg/{account}/{bucket}"),
        "status":if active {"active"} else {"inactive"},"jurisdiction":"default"})
}

fn valid_credential(input: &Value) -> bool {
    text(input, "token").is_ok_and(|token| !token.trim().is_empty())
}

pub fn handle(
    db: &mut Connection,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    body: &[u8],
    local: crate::platform::LocalServer,
) -> Result<Response> {
    let rest = uri.path().starts_with("/iceberg/");
    let token = headers.get("authorization").and_then(|v| v.to_str().ok());
    let read_only = rest && token == Some("Bearer tinyflare-local-read-only");
    if headers.get_all("authorization").iter().count() != 1
        || (!read_only && token != Some("Bearer tinyflare-local"))
    {
        return Ok(error(
            rest,
            StatusCode::UNAUTHORIZED,
            "Invalid local credentials",
        ));
    }
    if read_only && !matches!(*method, Method::GET | Method::HEAD) {
        return Ok(error(
            true,
            StatusCode::FORBIDDEN,
            "Catalog write permission required",
        ));
    }
    let path: Vec<_> = uri.path().trim_matches('/').split('/').collect();
    let origin = format!("http://{}", local.address);
    let missing = || error(rest, StatusCode::NOT_FOUND, "Catalog not found or inactive");
    let invalid = |msg: &str| error(rest, StatusCode::BAD_REQUEST, msg);
    let (account, bucket, route) = match path.as_slice() {
        ["client", "v4", "accounts", account, "basin-catalog"] if method == Method::GET => {
            let mut stmt = db
                .prepare("SELECT bucket,id,active FROM catalogs WHERE account=? ORDER BY bucket")?;
            let items = stmt
                .query_map([account], |r| {
                    Ok(description(
                        &origin,
                        account,
                        &r.get::<_, String>(0)?,
                        &r.get::<_, String>(1)?,
                        r.get(2)?,
                    ))
                })?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            return Ok(success(json!({"warehouses":items})));
        }
        [
            "client",
            "v4",
            "accounts",
            account,
            "basin-catalog",
            bucket,
            route @ ..,
        ] => (*account, *bucket, route),
        ["iceberg", account, bucket, "v1", route @ ..] => (*account, *bucket, route),
        [
            "api",
            "v1",
            "accounts",
            account,
            "basin-sql",
            "query",
            bucket,
        ] if method == Method::POST => {
            let Some((warehouse, true)) = catalog(db, account, bucket)? else {
                return Ok(missing());
            };
            return Ok(match query::run(db, &warehouse, bucket, body) {
                Ok(value) => success(value),
                Err(e) => e.into_response(),
            });
        }
        _ => return Ok(missing()),
    };
    if !identifier(account)
        || !(3..=63).contains(&bucket.len())
        || bucket.starts_with('-')
        || bucket.ends_with('-')
        || !bucket
            .bytes()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'-')
    {
        return Ok(invalid("Invalid account or bucket"));
    }
    let now = local.request_time(headers);
    if !rest && route == ["enable"] && method == Method::POST {
        let with_credential = if body.is_empty() {
            false
        } else {
            let Ok(request) = serde_json::from_slice::<Value>(body) else {
                return Ok(invalid("Invalid activation request"));
            };
            if request != json!({})
                && (!valid_credential(&request["credential"])
                    || request.as_object().is_none_or(|o| o.len() != 1))
            {
                return Ok(invalid("Expected an optional credential"));
            }
            request.get("credential").is_some()
        };
        let tx = db.transaction()?;
        let warehouse: String = tx.query_row(
            "INSERT INTO catalogs(account,bucket,id,active) VALUES(?,?,?,1)
            ON CONFLICT(account,bucket) DO UPDATE SET active=1 RETURNING id",
            [account, bucket, &Uuid::new_v4().to_string()],
            |r| r.get(0),
        )?;
        if with_credential {
            maintenance::credential(&tx, &warehouse)?;
        }
        tx.commit()?;
    }
    let Some((warehouse, active)) = catalog(db, account, bucket)? else {
        return Ok(missing());
    };
    if !rest {
        if route == ["delete"] && method == Method::POST {
            return maintenance::delete(db, &warehouse, uri);
        }
        match (method, route) {
            (&Method::GET, []) | (&Method::POST, ["enable"]) => {
                let mut details = description(&origin, account, bucket, &warehouse, active);
                details["maintenance_config"] = maintenance::config(db, &warehouse, &warehouse)?;
                details["credential_status"] =
                    json!(if maintenance::credential_present(db, &warehouse)? {
                        "present"
                    } else {
                        "absent"
                    });
                return Ok(success(details));
            }
            (&Method::POST, ["disable"]) => {
                db.execute("UPDATE catalogs SET active=0 WHERE id=?", [&warehouse])?;
                return Ok(StatusCode::NO_CONTENT.into_response());
            }
            _ => {}
        }
    }
    if !active {
        return Ok(missing());
    }
    if local.test_clock && !read_only && method == Method::GET {
        maintenance::poll(db, &warehouse, bucket, now)?;
    }
    if !rest
        && matches!(
            route,
            ["credential" | "maintenance-configs", ..]
                | [
                    "namespaces",
                    _,
                    "tables",
                    _,
                    "maintenance-configs" | "maintenance-runs",
                    ..
                ]
        )
    {
        return Ok(
            maintenance::handle(db, &warehouse, now, route, method, uri, body)
                .unwrap_or_else(|e| invalid(&e.to_string())),
        );
    }
    let credentials = rest && matches!(route, ["namespaces", _, "tables", _, "credentials"]);
    let delegated = headers
        .get_all("x-iceberg-access-delegation")
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .any(|v| v.trim() == "vended-credentials");
    let delegation = if credentials
        || (rest
            && delegated
            && matches!(
                (method, route),
                (&Method::GET, ["namespaces", _, "tables", _])
                    | (&Method::POST, ["namespaces", _, "tables"])
            )) {
        let host = headers
            .get("host")
            .and_then(|v| v.to_str().ok())
            .unwrap_or("");
        let Ok(access) = rest::Delegation::new(host, local.address.port(), bucket, read_only, now)
        else {
            return Ok(invalid("Credential vending requires the local listener"));
        };
        Some(access)
    } else {
        None
    };
    if rest && matches!(*method, Method::POST | Method::DELETE) {
        return Ok(rest::Catalog {
            db,
            warehouse: &warehouse,
            bucket,
            now,
            delegation,
        }
        .write(route, method, uri, body));
    }
    if method != Method::GET && !(rest && method == Method::HEAD) {
        return Ok(error(
            rest,
            StatusCode::METHOD_NOT_ALLOWED,
            "Unsupported catalog operation",
        ));
    }
    let reply = |value: Value| {
        if rest {
            Json(value).into_response()
        } else {
            success(value)
        }
    };
    match route {
        ["config"] if rest => {
            let name = format!("{account}_{bucket}");
            if url::form_urlencoded::parse(uri.query().unwrap_or("").as_bytes())
                .any(|(key, value)| key == "warehouse" && value != name && value != bucket)
            {
                return Ok(missing());
            }
            Ok(reply(rest::config()))
        }
        ["namespaces"] => Ok(match rest::list(db, &warehouse, bucket, None, uri, rest) {
            Ok(page) => reply(page),
            Err(e) => invalid(&e.to_string()),
        }),
        ["namespaces", namespace, tail @ ..] => {
            let Some(properties) = rest::namespace(db, &warehouse, namespace)? else {
                return Ok(error(rest, StatusCode::NOT_FOUND, "Unknown namespace"));
            };
            let identifier = |name: &str| json!({"namespace":[namespace],"name":name});
            match tail {
                [] if rest => Ok(reply(
                    json!({"namespace":[namespace],"properties":properties}),
                )),
                ["tables"] => Ok(
                    match rest::list(db, &warehouse, bucket, Some(namespace), uri, rest) {
                        Ok(page) => reply(page),
                        Err(e) => invalid(&e.to_string()),
                    },
                ),
                ["tables", name, suffix @ ..] if suffix.is_empty() || credentials => {
                    let table = Table {
                        db,
                        bucket,
                        warehouse,
                        namespace,
                        name,
                    };
                    let Some((id, _, location)) = table.lookup()? else {
                        return Ok(error(rest, StatusCode::NOT_FOUND, "Unknown table"));
                    };
                    if credentials {
                        let access = delegation.context("Missing credential request")?;
                        return Ok(access.credentials(&table.root(&id)));
                    }
                    let Ok(mut metadata) = table.load(&id, &location) else {
                        return Ok(error(
                            rest,
                            StatusCode::INTERNAL_SERVER_ERROR,
                            "Unreadable Iceberg metadata",
                        ));
                    };
                    if rest {
                        return Ok(rest::load(
                            metadata,
                            &location,
                            uri,
                            headers,
                            delegation.as_ref(),
                        )
                        .unwrap_or_else(|e| invalid(&e.to_string())));
                    }
                    let total = metadata["snapshots"]
                        .as_array()
                        .context("Missing snapshots")?
                        .len();
                    for key in ["snapshots", "snapshot-log", "metadata-log"] {
                        let log = metadata[key].as_array_mut().context("Missing log")?;
                        log.drain(..log.len().saturating_sub(10));
                    }
                    Ok(reply(
                        json!({"identifier":identifier(name),"metadata":metadata,"metadata_location":location,
                        "table_uuid":id,"total_snapshots":total,"returned_snapshots":total.min(10)}),
                    ))
                }
                _ => Ok(error(rest, StatusCode::NOT_FOUND, "Unknown catalog route")),
            }
        }
        _ => Ok(error(rest, StatusCode::NOT_FOUND, "Unknown catalog route")),
    }
}
