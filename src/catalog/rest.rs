//! All mutation paths run inside one transaction, including multi-table commits.
use super::*;

pub(super) fn config() -> Value {
    json!({"defaults":{},"overrides":{},"endpoints":[
        "GET /v1/{prefix}/namespaces","POST /v1/{prefix}/namespaces",
        "GET /v1/{prefix}/namespaces/{namespace}","HEAD /v1/{prefix}/namespaces/{namespace}",
        "DELETE /v1/{prefix}/namespaces/{namespace}","POST /v1/{prefix}/namespaces/{namespace}/properties",
        "GET /v1/{prefix}/namespaces/{namespace}/tables","POST /v1/{prefix}/namespaces/{namespace}/tables",
        "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}","HEAD /v1/{prefix}/namespaces/{namespace}/tables/{table}",
        "POST /v1/{prefix}/namespaces/{namespace}/tables/{table}","DELETE /v1/{prefix}/namespaces/{namespace}/tables/{table}",
        "GET /v1/{prefix}/namespaces/{namespace}/tables/{table}/credentials",
        "POST /v1/{prefix}/tables/rename","POST /v1/{prefix}/transactions/commit"]})
}

pub(super) fn namespace(db: &Connection, warehouse: &str, name: &str) -> Result<Option<Value>> {
    db.query_row(
        "SELECT properties FROM catalog_namespaces WHERE warehouse=? AND namespace=?",
        [warehouse, name],
        |r| r.get::<_, String>(0),
    )
    .optional()?
    .map(|s| Ok(serde_json::from_str(&s)?))
    .transpose()
}

fn name(s: &str) -> Result<&str> {
    ensure!(identifier(s), "Invalid identifier");
    Ok(s)
}
fn ns(v: &Value) -> Result<&str> {
    ensure!(
        v["namespace"].as_array().is_some_and(|a| a.len() == 1),
        "Expected one namespace component"
    );
    name(v["namespace"][0].as_str().context("Missing namespace")?)
}

fn properties(v: &Value) -> Result<Value> {
    let obj = v.as_object().context("Expected string properties")?;
    ensure!(
        obj.values().all(Value::is_string) && !obj.contains_key("location"),
        "Invalid namespace properties"
    );
    Ok(v.clone())
}

fn mutate_namespace(
    db: &Connection,
    warehouse: &str,
    namespace: &str,
    input: &Value,
    mut props: Value,
    now: i64,
) -> Result<Response> {
    let mut result = json!({"updated":[],"removed":[],"missing":[]});
    if let Some(updates) = input.get("updates") {
        for (k, v) in properties(updates)?.as_object().unwrap() {
            props[k] = v.clone();
            result["updated"].as_array_mut().unwrap().push(json!(k));
        }
    }
    if let Some(keys) = input.get("removals") {
        for k in keys.as_array().context("Invalid removals")? {
            let key = k.as_str().context("Invalid property")?;
            ensure!(
                input["updates"].get(key).is_none(),
                "Cannot both update and remove a property"
            );
            let list = if props.as_object_mut().unwrap().remove(key).is_some() {
                "removed"
            } else {
                "missing"
            };
            result[list].as_array_mut().unwrap().push(k.clone());
        }
    }
    db.execute(
        "UPDATE catalog_namespaces SET properties=?,updated=? WHERE warehouse=? AND namespace=?",
        params![props.to_string(), now, warehouse, namespace],
    )?;
    Ok(Json(result).into_response())
}

pub(super) struct Catalog<'a> {
    pub db: &'a Connection,
    pub warehouse: &'a str,
    pub bucket: &'a str,
    pub now: i64,
    pub delegation: Option<Delegation<'a>>,
}

impl Catalog<'_> {
    fn table<'a>(&'a self, namespace: &'a str, table: &'a str) -> Result<Table<'a>> {
        ensure!(self.exists(namespace)?, "Unknown namespace");
        Ok(Table {
            db: self.db,
            bucket: self.bucket,
            warehouse: self.warehouse.into(),
            namespace,
            name: name(table)?,
        })
    }

    fn exists(&self, n: &str) -> Result<bool> {
        Ok(namespace(self.db, self.warehouse, name(n)?)?.is_some())
    }

    pub fn write(&self, route: &[&str], method: &Method, uri: &Uri, body: &[u8]) -> Response {
        let run = || -> Result<Response> {
            let tx = rusqlite::Transaction::new_unchecked(
                self.db,
                rusqlite::TransactionBehavior::Immediate,
            )?;
            let response = if method == Method::DELETE {
                self.drop_object(route, uri)?
            } else {
                let input: Value = serde_json::from_slice(body)?;
                ensure!(input.is_object(), "Expected JSON object");
                self.post(route, &input)?
            };
            tx.commit()?;
            Ok(response)
        };
        run().unwrap_or_else(|e| {
            let msg = e.to_string();
            let status = if msg.starts_with("Unknown namespace") || msg.starts_with("Unknown table")
            {
                StatusCode::NOT_FOUND
            } else if msg.starts_with("Conflict")
                || msg.contains("already exists")
                || msg.contains("not empty")
            {
                StatusCode::CONFLICT
            } else if msg.starts_with("Unsupported endpoint") {
                StatusCode::METHOD_NOT_ALLOWED
            } else if e.is::<rusqlite::Error>() {
                StatusCode::INTERNAL_SERVER_ERROR
            } else {
                StatusCode::BAD_REQUEST
            };
            error(true, status, &msg)
        })
    }

    fn post(&self, route: &[&str], input: &Value) -> Result<Response> {
        let db = self.db;
        let warehouse = self.warehouse;
        match route {
            ["namespaces"] => {
                let n = ns(input)?;
                let props = properties(input.get("properties").unwrap_or(&json!({})))?;
                ensure!(!self.exists(n)?, "Namespace already exists");
                db.execute(
                    "INSERT INTO catalog_namespaces(warehouse,namespace,properties,id,created) VALUES(?,?,?,?,?)",
                    params![warehouse, n, props.to_string(), Uuid::new_v4().to_string(),self.now],
                )?;
                Ok(Json(json!({"namespace":[n],"properties":props})).into_response())
            }
            ["namespaces", n, "properties"] => mutate_namespace(
                db,
                warehouse,
                n,
                input,
                namespace(db, warehouse, n)?.context("Unknown namespace")?,
                self.now,
            ),
            ["namespaces", n, "tables"] => {
                let table = self.table(n, text(input, "name")?)?;
                ensure!(table.lookup()?.is_none(), "Table already exists");
                let id = Uuid::new_v4().to_string();
                let mut metadata = updates::create(input, &id, &table.root(&id), self.now)?;
                if input
                    .get("stage-create")
                    .map(|v| v.as_bool().context("Invalid stage-create"))
                    .transpose()?
                    .unwrap_or(false)
                {
                    db.execute(
                        "INSERT INTO catalog_staged VALUES(?,?,?,?)",
                        params![id, warehouse, n, table.name],
                    )?;
                    return Ok(table_response(metadata, None, self.delegation.as_ref()));
                }
                let location = publish(&table, &mut metadata, None, self.now)?;
                Ok(table_response(
                    metadata,
                    Some(&location),
                    self.delegation.as_ref(),
                ))
            }
            ["namespaces", n, "tables", t] => commit(&self.table(n, t)?, input, self.now),
            ["transactions", "commit"] => {
                let changes = input["table-changes"]
                    .as_array()
                    .context("Missing table-changes")?;
                let mut seen = std::collections::HashSet::new();
                for change in changes {
                    let ident = &change["identifier"];
                    let table = self.table(ns(ident)?, text(ident, "name")?)?;
                    ensure!(
                        seen.insert((table.namespace, table.name)),
                        "Duplicate table"
                    );
                    commit(&table, change, self.now)?;
                }
                Ok(StatusCode::NO_CONTENT.into_response())
            }
            ["tables", "rename"] => {
                let from = &input["source"];
                let to = &input["destination"];
                let source = self.table(ns(from)?, text(from, "name")?)?;
                let target = self.table(ns(to)?, text(to, "name")?)?;
                let (id, owner, _) = source.lookup()?.context("Unknown table")?;
                ensure!(owner.is_empty(), "Conflict with pipeline ownership");
                ensure!(target.lookup()?.is_none(), "Table already exists");
                db.execute(
                    "UPDATE catalog_tables SET namespace=?, name=?, updated=? WHERE id=?",
                    params![target.namespace, target.name, self.now, id],
                )?;
                Ok(StatusCode::NO_CONTENT.into_response())
            }
            _ => bail!("Unsupported endpoint"),
        }
    }

    fn drop_object(&self, route: &[&str], uri: &Uri) -> Result<Response> {
        let db = self.db;
        match route {
            ["namespaces", n] => {
                ensure!(self.exists(n)?, "Unknown namespace");
                let params = [self.warehouse, *n];
                ensure!(
                    !db.prepare("SELECT 1 FROM catalog_tables WHERE warehouse=? AND namespace=?")?
                        .exists(params)?,
                    "Namespace not empty"
                );
                db.execute(
                    "DELETE FROM catalog_namespaces WHERE warehouse=? AND namespace=?",
                    params,
                )?;
                db.execute(
                    "DELETE FROM catalog_staged WHERE warehouse=? AND namespace=?",
                    params,
                )?;
            }
            ["namespaces", n, "tables", t] => {
                let table = self.table(n, t)?;
                let (id, owner, previous) = table.lookup()?.context("Unknown table")?;
                ensure!(owner.is_empty(), "Conflict with pipeline ownership");
                let mut purge = false;
                for (key, value) in
                    url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes())
                {
                    if key == "purgeRequested" {
                        purge = value.parse()?;
                    }
                }
                if purge {
                    maintenance::purge(&table, &id, &previous, self.now)?;
                }
                maintenance::forget(db, &id)?;
                db.execute("DELETE FROM catalog_tables WHERE id=?", [id])?;
            }
            _ => bail!("Unsupported endpoint"),
        }
        Ok(StatusCode::NO_CONTENT.into_response())
    }
}

fn commit(table: &Table, input: &Value, now: i64) -> Result<Response> {
    if let Some(ident) = input.get("identifier") {
        ensure!(
            ns(ident)? == table.namespace && text(ident, "name")? == table.name,
            "Identifier does not match route"
        );
    }
    let changes = input["updates"].as_array().context("Missing updates")?;
    let requirements = input["requirements"]
        .as_array()
        .context("Missing requirements")?;
    let (mut metadata, previous) = if let Some((id, _, previous)) = table.lookup()? {
        let meta = table.load(&id, &previous)?;
        for r in requirements {
            updates::require(&meta, r)?;
        }
        if changes.is_empty() {
            return Ok(table_response(meta, Some(&previous), None));
        }
        (meta, Some(previous))
    } else {
        ensure!(
            requirements.as_slice() == [json!({"type":"assert-create"})],
            "Unknown table"
        );
        let assign = changes
            .iter()
            .find(|c| c["action"] == "assign-uuid")
            .context("Missing staged UUID")?;
        let id = text(assign, "uuid")?;
        ensure!(
            table.db.execute(
                "DELETE FROM catalog_staged WHERE id=? AND warehouse=? AND namespace=? AND name=?",
                params![id, table.warehouse, table.namespace, table.name]
            )? == 1,
            "Conflict with staged creation"
        );
        let mut meta = iceberg::initial(&Value::Null, id, &table.root(id), now)?;
        for key in ["schemas", "partition-specs", "sort-orders"] {
            meta[key] = json!([]);
        }
        meta["properties"] = json!({});
        (meta, None)
    };
    updates::apply(table, &mut metadata, changes, now)?;
    let location = publish(table, &mut metadata, previous.as_deref(), now)?;
    Ok(table_response(metadata, Some(&location), None))
}

pub(super) fn publish(
    table: &Table,
    metadata: &mut Value,
    previous: Option<&str>,
    now: i64,
) -> Result<String> {
    let uri = iceberg::write_metadata(table, metadata, previous, now)?;
    let id = text(metadata, "table-uuid")?;
    if let Some(previous) = previous {
        ensure!(
            table.db.execute(
                "UPDATE catalog_tables SET metadata=?,updated=? WHERE id=? AND metadata=?",
                params![uri, now, id, previous]
            )? == 1,
            "Conflict updating table pointer"
        );
    } else {
        table.db.execute("INSERT INTO catalog_tables(warehouse,namespace,name,id,sink,metadata,created) VALUES(?,?,?,?,'',?,?)",params![table.warehouse,table.namespace,table.name,id,uri,now])?;
    }
    Ok(uri)
}

// Keep cursors independent of offsets. Deleting the last result or inserting
// an earlier name between requests must not skip the following entry.
pub(super) fn list(
    db: &Connection,
    warehouse: &str,
    bucket: &str,
    namespace: Option<&str>,
    uri: &Uri,
    iceberg: bool,
) -> Result<Value> {
    use base64::{Engine, engine::general_purpose::URL_SAFE_NO_PAD};

    let (size_key, token_key, next_key) = if iceberg {
        ("pageSize", "pageToken", "next-page-token")
    } else {
        ("page_size", "page_token", "next_page_token")
    };
    let mut size = 100u64;
    let mut token = None;
    let mut details = false;
    let mut uuids = false;
    let mut parent = String::new();
    let mut seen = std::collections::HashSet::new();
    for (key, value) in url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes()) {
        ensure!(seen.insert(key.clone()), "Duplicate list parameter");
        match key.as_ref() {
            k if k == size_key => {
                size = value.parse().context("Invalid page size")?;
                ensure!(size > 0 && (iceberg || size <= 1000), "Invalid page size");
            }
            k if k == token_key => token = Some(value),
            "parent" if namespace.is_none() => parent = value.into_owned(),
            "return_uuids" if !iceberg => uuids = value.parse()?,
            "return_details" if !iceberg => details = value.parse()?,
            _ => {}
        }
    }
    // Iceberg distinguishes pageToken= (first page) from no pageToken
    // (legacy clients must receive all results, even with pageSize set).
    let limit = if iceberg && token.is_none() {
        -1
    } else {
        size.min(1000) as i64 + 1
    };
    let scope = (warehouse, iceberg, namespace, &parent);
    let mut after = String::new();
    if let Some(raw) = token.filter(|v| !v.is_empty()) {
        let bytes = URL_SAFE_NO_PAD
            .decode(raw.as_bytes())
            .context("Invalid page token")?;
        let (prefix, last): (Value, String) =
            serde_json::from_slice(&bytes).context("Invalid page token")?;
        ensure!(
            prefix == json!(scope) && identifier(&last),
            "Invalid page token"
        );
        after = last;
    }

    let (sql, array, ids) = if namespace.is_some() {
        (
            "SELECT name,id,created,updated,metadata FROM catalog_tables
          WHERE warehouse=?1 AND namespace=?2 AND name>?3 ORDER BY name LIMIT ?4",
            "identifiers",
            "table_uuids",
        )
    } else {
        // Only one level is supported. A nonempty parent has no children.
        ensure!(
            parent.is_empty() || identifier(&parent),
            "Nested namespaces are unsupported"
        );
        (
            "SELECT namespace,id,created,updated,NULL FROM catalog_namespaces
          WHERE warehouse=?1 AND ?2='' AND namespace>?3 ORDER BY namespace LIMIT ?4",
            "namespaces",
            "namespace_uuids",
        )
    };
    let mut stmt = db.prepare(sql)?;
    let mut rows = stmt.query(params![
        warehouse,
        namespace.unwrap_or(&parent),
        after,
        limit
    ])?;
    let mut names = Vec::new();
    let mut identities = Vec::new();
    let mut info = Vec::new();
    let mut next = None;
    while let Some(row) = rows.next()? {
        if names.len() as i64 + 1 == limit {
            next = Some(URL_SAFE_NO_PAD.encode(serde_json::to_vec(&(scope, after))?));
            break;
        }
        after = row.get(0)?;
        let item = match namespace {
            Some(ns) => json!({"namespace":[ns],"name":after}),
            None => json!([after]),
        };
        if details || uuids {
            let id: String = row.get(1)?;
            if details {
                let timestamp = |i: usize| {
                    row.get::<_, Option<i64>>(i)?
                        .map(maintenance::time)
                        .transpose()
                };
                let mut detail = json!({"created_at":timestamp(2)?,"updated_at":timestamp(3)?});
                if namespace.is_some() {
                    detail["identifier"] = item.clone();
                    detail["table_uuid"] = json!(id);
                    detail["metadata_location"] = json!(row.get::<_, String>(4)?);
                    detail["location"] =
                        json!(format!("s3://{bucket}/__r2_data_catalog/{warehouse}/{id}"));
                } else {
                    detail["namespace"] = item.clone();
                    detail["namespace_uuid"] = json!(id);
                }
                info.push(detail);
            }
            if uuids {
                identities.push(id);
            }
        }
        names.push(item);
    }
    let mut result = json!({(array):names,(next_key):next});
    if uuids {
        result[ids] = json!(identities);
    }
    if details {
        result["details"] = json!(info);
    }
    Ok(result)
}

// Client-signed R2 sessions verified by s3/session.rs. Never copy a caller's
// bearer token or the maintenance credential into a table or file.
pub(super) struct Delegation<'a> {
    host: &'a str,
    bucket: &'a str,
    read_only: bool,
    issued: i64,
}

impl<'a> Delegation<'a> {
    pub fn new(
        host: &'a str,
        port: u16,
        bucket: &'a str,
        read_only: bool,
        now: i64,
    ) -> Result<Self> {
        let addr = host.parse::<axum::http::uri::Authority>()?;
        ensure!(
            !host.contains('@')
                && matches!(addr.host(), "127.0.0.1" | "localhost")
                && addr.port_u16() == Some(port),
            "Expected local endpoint"
        );
        Ok(Self {
            host,
            bucket,
            read_only,
            issued: now.div_euclid(1000),
        })
    }

    fn storage(&self, root: &str) -> Value {
        use base64::{
            Engine,
            engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD},
        };
        use hmac::{Hmac, Mac};
        use sha2::Sha256;

        let prefix = format!("{root}/");
        let key = prefix
            .strip_prefix(&format!("s3://{}/", self.bucket))
            .expect("catalog assigned table root");
        let claims = json!({
            "iss":"tinyflare-dev","aud":self.host,"sub":"local","iat":self.issued,
            "exp":self.issued + 3600, "bucket":self.bucket,
            "scope":if self.read_only {"object-read-only"}else{"object-read-write"},
            "paths":{"prefixPaths":[key]}
        });
        let input = format!(
            "{}.{}",
            URL_SAFE_NO_PAD.encode(br#"{"alg":"HS256","typ":"JWT"}"#),
            URL_SAFE_NO_PAD.encode(claims.to_string())
        );
        let mut mac =
            Hmac::<Sha256>::new_from_slice(b"local-test-only").expect("fixed local signing key");
        mac.update(input.as_bytes());
        let jwt = format!(
            "{input}.{}",
            URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes())
        );
        json!({"prefix":prefix,"config":{
            "s3.endpoint":format!("http://{}/cdn-cgi/local/r2/s3",self.host),
            "s3.path-style-access":"true","s3.region":"auto","client.region":"auto",
            "s3.access-key-id":"tinyflare-dev","s3.secret-access-key":hex::encode(Sha256::digest(&jwt)),
            "s3.session-token":STANDARD.encode(format!("jwt/{jwt}"))
        }})
    }

    pub fn credentials(&self, root: &str) -> Response {
        private_response(json!({"storage-credentials":[self.storage(root)]}))
    }
}

fn private_response(body: Value) -> Response {
    ([("cache-control", "private, no-store")], Json(body)).into_response()
}

fn table_response(
    metadata: Value,
    location: Option<&str>,
    delegation: Option<&Delegation>,
) -> Response {
    let mut body = json!({"config":{}});
    if let Some(location) = location {
        body["metadata-location"] = json!(location);
    }
    if let Some(access) = delegation {
        let storage = access.storage(metadata["location"].as_str().expect("validated table root"));
        // Staged tables lack metadata-location. Clients matching credentials
        // against that field need the config fallback before the first commit.
        body["config"] = storage["config"].clone();
        body["storage-credentials"] = Value::Array(vec![storage]);
    }
    body["metadata"] = metadata;
    private_response(body)
}

pub(super) fn load(
    mut metadata: Value,
    location: &str,
    uri: &Uri,
    headers: &HeaderMap,
    delegation: Option<&Delegation>,
) -> Result<Response> {
    let mut mode = None;
    for (key, value) in url::form_urlencoded::parse(uri.query().unwrap_or_default().as_bytes()) {
        if key == "snapshots" {
            ensure!(
                mode.is_none() && matches!(value.as_ref(), "all" | "refs"),
                "Invalid snapshots selection"
            );
            mode = Some(value);
        }
    }
    let refs_only = mode.as_deref() == Some("refs");
    if refs_only {
        let refs = metadata["refs"]
            .as_object()
            .context("Missing refs")?
            .values()
            .filter_map(|r| r["snapshot-id"].as_i64())
            .collect::<std::collections::HashSet<_>>();
        iceberg::array(&mut metadata, "snapshots")?.retain(|s| {
            s["snapshot-id"]
                .as_i64()
                .is_some_and(|id| refs.contains(&id))
        });
    }
    // A delegated load must always deliver usable credentials to the caller.
    if delegation.is_some() {
        return Ok(table_response(metadata, Some(location), delegation));
    }
    let etag = format!(
        "\"{:x}\"",
        sha2::Sha256::digest(format!("{location}/{refs_only}"))
    );
    let matches = headers
        .get_all("if-none-match")
        .iter()
        .filter_map(|v| v.to_str().ok())
        .flat_map(|v| v.split(','))
        .map(str::trim)
        .any(|v| v == "*" || v.strip_prefix("W/").unwrap_or(v) == etag);
    let mut response = if matches {
        StatusCode::NOT_MODIFIED.into_response()
    } else {
        table_response(metadata, Some(location), None)
    };
    response.headers_mut().insert("etag", etag.parse()?);
    Ok(response)
}
