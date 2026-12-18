//! Account management and subscription metadata share the data plane transaction.
use super::*;
use chrono::{DateTime, SecondsFormat, Utc};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Input {
    enabled: bool,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Cors {
    origins: Vec<String>,
}
#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Http {
    pub enabled: bool,
    pub authentication: bool,
    cors: Cors,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Settings {
    pub retention_seconds: i64,
    pub http: Http,
    worker_binding: Input,
}

impl Default for Settings {
    fn default() -> Self {
        Self {
            retention_seconds: 604800,
            http: Http {
                enabled: false,
                authentication: true,
                cors: Cors {
                    origins: vec!["*".into()],
                },
            },
            worker_binding: Input { enabled: true },
        }
    }
}

fn origin(s: &str) -> bool {
    let Some(rest) = s
        .strip_prefix("https://")
        .or_else(|| s.strip_prefix("http://"))
    else {
        return false;
    };
    !rest.contains(['/', '?', '#', '@', '*', '\\'])
        && !rest.chars().any(|c| c.is_whitespace() || c.is_control())
        && url::Url::parse(s).is_ok_and(|url| url.has_host())
}

impl Settings {
    fn update(&self, changes: &Value) -> Option<Self> {
        let map = changes.as_object()?;
        let mut merged = json!(self);
        for (k, v) in map {
            match k.as_str() {
                "retention_seconds" => merged[k] = v.clone(),
                "worker_binding" if v.is_object() => merged[k] = v.clone(),
                "http" => {
                    v.get("enabled")?.as_bool()?;
                    for (field, value) in v.as_object()? {
                        if field == "cors" && value.as_object()?.is_empty() {
                            continue;
                        }
                        merged[k][field] = value.clone();
                    }
                }
                _ => return None,
            }
        }
        let next: Self = serde_json::from_value(merged).ok()?;
        let origins = &next.http.cors.origins;
        ((next.http.enabled || next.worker_binding.enabled)
            && (3600..=2592000).contains(&next.retention_seconds)
            && origins.len() <= 5
            && origins.iter().collect::<BTreeSet<_>>().len() == origins.len()
            && origins
                .iter()
                .all(|s| origin(s) || (s == "*" && origins.len() == 1)))
        .then_some(next)
    }

    pub(super) fn cors(
        &self,
        headers: &HeaderMap,
        mut response: Response,
        preflight: bool,
    ) -> Response {
        let out = response.headers_mut();
        out.append("vary", "Origin".parse().unwrap());
        let Some(requested) = headers.get("origin") else {
            return response;
        };
        if !self.http.enabled {
            return response;
        }
        let allow = &self.http.cors.origins;
        if allow.first().is_some_and(|s| s == "*") {
            out.insert("access-control-allow-origin", "*".parse().unwrap());
        } else if allow.iter().any(|s| requested == s.as_str()) {
            out.insert("access-control-allow-origin", requested.clone());
        } else {
            return response;
        }
        if preflight {
            out.insert("access-control-allow-methods", "POST".parse().unwrap());
            out.insert(
                "access-control-allow-headers",
                "authorization, content-type, content-encoding"
                    .parse()
                    .unwrap(),
            );
        }
        response
    }
}

fn iso(ms: i64) -> Result<String> {
    Ok(DateTime::<Utc>::from_timestamp_millis(ms)
        .ok_or_else(|| anyhow::anyhow!("Bad K2 timestamp"))?
        .to_rfc3339_opts(SecondsFormat::Millis, true))
}

pub(super) fn settings(db: &Connection, stream: &str) -> Result<Option<Settings>> {
    // Managed IDs can never implicitly create a new stream after deletion.
    if stream.len() == 32 && stream.bytes().all(|b| b.is_ascii_hexdigit()) {
        let raw: Option<String> = db
            .query_row("SELECT settings FROM streams WHERE id=?", [stream], |r| {
                r.get(0)
            })
            .optional()?;
        if let Some(raw) = raw {
            return Ok(Some(serde_json::from_str(&raw)?));
        }
        // An older state directory may already use a hex ID as a local alias.
        if !db.query_row(
            "SELECT EXISTS(SELECT 1 FROM records WHERE stream=?1) OR
                          EXISTS(SELECT 1 FROM subscriptions WHERE stream=?1)",
            [stream],
            |r| r.get::<_, bool>(0),
        )? {
            return Ok(None);
        }
    }

    let mut legacy = Settings::default();
    legacy.http.enabled = true;
    legacy.retention_seconds = controls::retention_ms() / 1000;
    Ok(Some(legacy))
}

fn missing() -> Response {
    fail(false, StatusCode::NOT_FOUND, 10200, "Unknown stream")
}

pub(super) fn handle(
    db: &mut Connection,
    method: &Method,
    uri: &Uri,
    headers: &HeaderMap,
    body: &[u8],
    local: crate::platform::LocalServer,
) -> Result<Response> {
    if let Some(error) = controls::config_denied(headers, method != Method::GET) {
        return Ok(error);
    }
    let parts: Vec<_> = uri.path().trim_end_matches('/').split('/').collect();
    let [
        "",
        "client",
        "v4",
        "accounts",
        account,
        "k2",
        "streams",
        path @ ..,
    ] = parts.as_slice()
    else {
        return Ok(missing());
    };
    let unavailable = match controls::fault_header(headers, local.test_clock, false) {
        Ok(None) => false,
        Ok(Some(b"read-failure"))
            if method == Method::GET && matches!(path, [_, "subscriptions"]) =>
        {
            true
        }
        Ok(Some(_)) => return Ok(invalid(false)),
        Err(response) => return Ok(*response),
    };
    let Some(now) = clock(headers, local.test_clock) else {
        return Ok(invalid(false));
    };
    if account.is_empty() || DateTime::from_timestamp_millis(now).is_none() {
        return Ok(invalid(false));
    }
    if uri.query().is_some() && !(method == Method::GET && path.is_empty()) {
        return Ok(invalid(false));
    }
    let mut changes = if matches!(*method, Method::POST | Method::PATCH) {
        if !media_ok(headers) {
            return Ok(fail(
                false,
                StatusCode::UNSUPPORTED_MEDIA_TYPE,
                10205,
                "JSON required",
            ));
        }
        let Some(value) = json_body(body).filter(|v| v.as_object().is_some_and(|o| !o.is_empty()))
        else {
            return Ok(invalid(false));
        };
        value
    } else {
        if !body.is_empty() {
            return Ok(invalid(false));
        }
        Value::Null
    };
    let tx = db.transaction_with_behavior(TransactionBehavior::Immediate)?;
    let describe = |key: &str| -> Result<Option<(Settings, Value)>> {
        let row = tx
            .query_row(
                "SELECT name,settings,created,modified FROM streams WHERE id=? AND account=?",
                [key, account],
                |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, i64>(2)?,
                        r.get::<_, i64>(3)?,
                    ))
                },
            )
            .optional()?;
        let Some((name, raw, created, modified)) = row else {
            return Ok(None);
        };
        let settings: Settings = serde_json::from_str(&raw)?;
        let mut data = json!(settings);
        data["name"] = name.into();
        data["id"] = key.into();
        data["created_at"] = iso(created)?.into();
        data["modified_at"] = iso(modified)?.into();
        data["endpoint"] = format!("http://{}/k2/{key}", local.address).into();
        Ok(Some((settings, data)))
    };
    let response = match (method.as_str(), path) {
        ("GET", []) => {
            let (mut name, mut page, mut size) = (String::new(), 1u32, 25u32);
            for (k, v) in url::form_urlencoded::parse(uri.query().unwrap_or("").as_bytes()) {
                match k.as_ref() {
                    "name" if (1..=128).contains(&v.chars().count()) => {
                        name = v.to_ascii_lowercase()
                    }
                    "page" => page = v.parse().unwrap_or(0),
                    "per_page" => size = v.parse().unwrap_or(0),
                    _ => return Ok(invalid(false)),
                }
            }
            if page == 0 || !(1..=100).contains(&size) {
                return Ok(invalid(false));
            }
            let mut list = Vec::new();
            let mut total = 0;
            let mut stmt = tx.prepare(
                "SELECT id FROM streams WHERE account=? AND instr(lower(name),?)>0 ORDER BY rowid",
            )?;
            for key in stmt.query_map([*account, name.as_str()], |r| r.get::<_, String>(0))? {
                let key = key?;
                if total / size == page - 1 {
                    list.push(describe(&key)?.unwrap().1);
                }
                total += 1;
            }
            let mut result = envelope(json!(list));
            result["result_info"] =
                json!({"page":page,"per_page":size,"total_count":total,"count":list.len()});
            Json(result).into_response()
        }
        ("POST", []) => {
            let Some(Value::String(name)) = changes.as_object_mut().unwrap().remove("name") else {
                return Ok(invalid(false));
            };
            if !identifier(&name) || name.contains('-') || name.len() > 128 {
                return Ok(invalid(false));
            }
            let Some(settings) = Settings::default().update(&changes) else {
                return Ok(invalid(false));
            };
            if tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM streams WHERE account=? AND name=?)",
                [*account, &name],
                |r| r.get::<_, bool>(0),
            )? {
                return Ok(fail(
                    false,
                    StatusCode::CONFLICT,
                    10201,
                    "Stream name in use",
                ));
            }
            if tx.query_row(
                "SELECT count(*) FROM streams WHERE account=?",
                [account],
                |r| r.get::<_, i64>(0),
            )? >= 20
            {
                return Ok(fail(
                    false,
                    StatusCode::UNPROCESSABLE_ENTITY,
                    10204,
                    "Stream limit reached",
                ));
            }
            let key = id();
            tx.execute("INSERT INTO streams(id,account,name,settings,created,modified) VALUES(?,?,?,?,?,?)",
                params![key,account,name,serde_json::to_string(&settings)?,now,now])?;
            ok(describe(&key)?.unwrap().1)
        }
        (verb, [key, rest @ ..]) => {
            let Some((current, data)) = describe(key)? else {
                return Ok(if verb == "DELETE" && rest.is_empty() {
                    ok(json!({}))
                } else {
                    missing()
                });
            };
            let stream = Stream {
                db: &tx,
                stream: key,
                now,
            };
            match (verb, rest) {
                ("GET", []) => ok(data),
                ("PATCH", []) => {
                    let Some(updated) = current.update(&changes) else {
                        return Ok(invalid(false));
                    };
                    tx.execute(
                        "UPDATE streams SET settings=?,modified=? WHERE id=?",
                        params![serde_json::to_string(&updated)?, now, key],
                    )?;
                    stream.sweep(updated.retention_seconds * 1000)?;
                    ok(describe(key)?.unwrap().1)
                }
                ("DELETE", []) => {
                    stream.remove_subscriptions(None)?;
                    tx.execute("DELETE FROM records WHERE stream=?", [key])?;
                    tx.execute("DELETE FROM streams WHERE id=?", [key])?;
                    ok(json!({}))
                }
                ("GET", ["subscriptions"]) => {
                    stream.sweep(current.retention_seconds * 1000)?;
                    ok(Value::Array(stream.metadata(
                        None,
                        if unavailable {
                            Lag::Unavailable
                        } else {
                            Lag::Measure
                        },
                    )?))
                }
                _ => return Ok(StatusCode::NOT_IMPLEMENTED.into_response()),
            }
        }
        _ => return Ok(StatusCode::NOT_IMPLEMENTED.into_response()),
    };
    tx.commit()?;
    Ok(response)
}

enum Lag {
    Omit,
    Measure,
    Unavailable,
}

impl Stream<'_> {
    fn remove_subscriptions(&self, key: Option<&str>) -> Result<usize> {
        // Remove receipts before leases so remember_release has no rows to save.
        for table in ["deliveries", "released", "leases"] {
            self.db.execute(
                &format!(
                    "DELETE FROM {table} WHERE sub IN
                (SELECT id FROM subscriptions WHERE stream=?1 AND (?2 IS NULL OR id=?2))"
                ),
                params![self.stream, key],
            )?;
        }
        Ok(self.db.execute(
            "DELETE FROM subscriptions WHERE stream=?1 AND (?2 IS NULL OR id=?2)",
            params![self.stream, key],
        )?)
    }

    fn metadata(&self, key: Option<&str>, lag: Lag) -> Result<Vec<Value>> {
        let mut stmt = self.db.prepare(
            "SELECT id,name,origin,start,created FROM subscriptions
            WHERE stream=?1 AND (?2 IS NULL OR id=?2) ORDER BY created,rowid",
        )?;
        let mut rows = stmt.query(params![self.stream, key])?;
        let mut list = Vec::new();
        while let Some(row) = rows.next()? {
            let sub = row.get::<_, String>(0)?;
            let created = iso(row.get(4)?)?;
            let mut item = json!({"id":sub,"name":row.get::<_,String>(1)?,
                "start_at":{"type":row.get::<_,String>(2)?},"created_at":created,"modified_at":created});
            if !matches!(lag, Lag::Omit) {
                // Out-of-order acks beyond the first outstanding record still count.
                let count = if matches!(lag, Lag::Unavailable) {
                    None
                } else {
                    self.db.query_row("SELECT count(*) FROM records WHERE stream=?1 AND seq>=(
                        SELECT min(r.seq) FROM records r WHERE r.stream=?1 AND r.seq>?2
                        AND NOT EXISTS (SELECT 1 FROM deliveries d WHERE d.sub=?3 AND d.seq=r.seq AND d.batch IS NULL))",
                        params![self.stream,row.get::<_,i64>(3)?,sub], |r|r.get::<_,i64>(0)).ok()
                };
                item["lag"] = match count {
                    Some(n) => json!({"status":"available","records":n.to_string()}),
                    None => json!({"status":"unavailable","records":null}),
                };
            }
            list.push(item);
        }
        Ok(list)
    }

    pub(super) fn subscriptions(&self, method: &Method, path: &[&str]) -> Result<Response> {
        let missing = || fail(false, StatusCode::NOT_FOUND, 10215, "Unknown subscription");
        Ok(match (method.as_str(), path) {
            ("GET", ["subscriptions"]) => ok(Value::Array(self.metadata(None, Lag::Omit)?)),
            ("GET", ["subscriptions", key]) => self
                .metadata(Some(key), Lag::Omit)?
                .pop()
                .map_or_else(missing, ok),
            ("DELETE", ["subscriptions", key]) => {
                if self.remove_subscriptions(Some(key))? == 0 {
                    missing()
                } else {
                    ok(json!({"id":key}))
                }
            }
            _ => StatusCode::NOT_IMPLEMENTED.into_response(),
        })
    }
}
