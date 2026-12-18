use super::*;
use std::collections::HashSet;

pub(super) fn set_subdomain(w: &mut Worker, input: &Value) -> Result<()> {
    if !input.is_object() {
        return Err(invalid());
    }
    for key in ["enabled", "previews_enabled"] {
        if let Some(value) = input.get(key) {
            w.subdomain[key] = json!(value.as_bool().ok_or_else(invalid)?)
        }
    }
    Ok(())
}

pub(super) fn is_secret(binding: &Value) -> bool {
    matches!(binding["type"].as_str(), Some("secret_text" | "secret_key"))
}

pub(super) fn secret_info(binding: &Value) -> Value {
    let mut info = json!({"name":binding["name"],"type":binding["type"]});
    if binding["type"] == "secret_key" {
        for field in ["algorithm", "format", "usages"] {
            info[field] = binding[field].clone()
        }
    }
    info
}

fn change_secret(v: &mut Version, name: &str, value: &Value) -> Result<()> {
    if !upload::safe_name(name) {
        return Err(invalid());
    }
    let list = v.config["bindings"].as_array_mut().ok_or_else(invalid)?;
    if let Some(i) = list.iter().position(|b| b["name"] == name) {
        if !is_secret(&list[i]) {
            return Err(conflict());
        }
        list.remove(i);
    }
    if !value.is_null() {
        if !is_secret(value) {
            return Err(invalid());
        }
        let mut binding = value.clone();
        binding["name"] = json!(name);
        list.push(binding);
    }
    Ok(())
}

impl Context<'_> {
    pub(super) fn secrets(&self, w: &mut Worker, path: &[&str]) -> Result<Response> {
        let mut v = w
            .active(self.db, None, self.method != "GET")?
            .ok_or_else(missing)?;
        let secrets: Vec<_> = v
            .bindings()
            .iter()
            .filter(|b| is_secret(b))
            .map(secret_info)
            .collect();
        let result = match (self.method, path) {
            ("GET", ["secrets"]) => return Ok(ok(json!(secrets))),
            ("GET", ["secrets", name]) => {
                return Ok(ok(secrets
                    .into_iter()
                    .find(|b| b["name"] == *name)
                    .ok_or_else(missing)?));
            }
            ("DELETE", ["secrets", name]) => {
                if !secrets.iter().any(|b| b["name"] == *name) {
                    return Err(missing());
                }
                change_secret(&mut v, name, &Value::Null)?;
                Value::Null
            }
            ("PUT", ["secrets"]) => {
                let data = object(self.body)?;
                let name = data["name"].as_str().ok_or_else(invalid)?;
                change_secret(&mut v, name, &data)?;
                secret_info(&data)
            }
            ("PATCH", ["secrets-bulk"]) => {
                let data = object(self.body)?;
                let mut out = json!({});
                let changes = data["secrets"].as_object().ok_or_else(invalid)?;
                if changes.is_empty() || changes.len() > 100 {
                    return Err(invalid());
                }
                for (name, value) in changes {
                    change_secret(&mut v, name, value)?;
                }
                for b in v.bindings().iter().filter(|b| is_secret(b)) {
                    out[b["name"].as_str().unwrap()] = secret_info(b);
                }
                out
            }
            _ => return Err(unsupported()),
        };
        v.config["annotations"] = json!({});
        w.publish(self, v, true, "secret")?;
        Ok(ok(result))
    }

    pub(super) fn settings(&self, w: &mut Worker, path: &[&str]) -> Result<Response> {
        let data = match (self.method, path) {
            ("GET" | "PATCH", ["settings"]) | ("GET" | "PUT", ["usage-model"]) => {
                let mut v = w
                    .active(self.db, None, self.method != "GET")?
                    .ok_or_else(missing)?;
                if self.method != "GET" {
                    let patch = upload::settings(self.content_type(), self.body)?;
                    if path == ["usage-model"] && !patch["usage_model"].is_string() {
                        return Err(invalid());
                    }
                    if patch.get("main_module").is_some() || patch.get("body_part").is_some() {
                        return Err(invalid());
                    }
                    w.update_settings(&patch)?;
                    v.config["annotations"] = json!({});
                    v.patch(&patch, None, true)?;
                    v = w.publish(self, v, true, "settings")?;
                }
                if path == ["usage-model"] {
                    return Ok(ok(
                        json!({"usage_model":v.config["usage_model"],"user_limits":{}}),
                    ));
                }
                let mut data = v.public_config();
                merge(&mut data, w.settings.clone());
                return Ok(ok(data));
            }
            ("GET" | "PATCH", ["script-settings"]) => {
                if self.method == "PATCH" {
                    w.update_settings(&object(self.body)?)?
                }
                w.settings.clone()
            }
            ("GET" | "DELETE" | "POST", ["subdomain"]) => {
                match self.method {
                    "POST" => set_subdomain(w, &object(self.body)?)?,
                    "DELETE" => w.subdomain = json!({"enabled":false,"previews_enabled":false}),
                    _ => {}
                }
                w.subdomain.clone()
            }
            ("GET" | "PUT", ["schedules"]) => {
                if self.method == "PUT" {
                    let input: Vec<Value> =
                        serde_json::from_slice(self.body).map_err(|_| invalid())?;
                    let mut list = vec![];
                    let mut seen = HashSet::new();
                    for entry in &input {
                        let cron = entry["cron"].as_str().ok_or_else(invalid)?;
                        if cron.len() > 256
                            || cron.parse::<crate::schedule::Cron>().is_err()
                            || !seen.insert(cron)
                        {
                            return Err(invalid());
                        }
                        let previous = w
                            .schedules
                            .as_array()
                            .unwrap()
                            .iter()
                            .find(|v| v["cron"] == cron);
                        let time = now();
                        list.push(previous.cloned().unwrap_or_else(
                            || json!({"cron":cron,"created_on":time,"modified_on":time}),
                        ));
                    }
                    w.schedules = json!(list);
                }
                json!({"schedules":w.schedules})
            }
            _ => return Err(unsupported()),
        };
        if self.method != "GET" {
            w.save(self.db, self.account)?
        }
        Ok(ok(data))
    }

    fn store(&self, kind: &str, id: &str, data: &Value) -> Result<Response> {
        self.db.execute(
            "INSERT INTO resources(owner,kind,id,data) VALUES(?,?,?,?)
            ON CONFLICT(owner,kind,id) DO UPDATE SET data=excluded.data",
            params![self.account, kind, id, data.to_string()],
        )?;
        Ok(ok(data.clone()))
    }
    fn remove(&self, kind: &str, id: &str) -> Result<Response> {
        if self.db.execute(
            "DELETE FROM resources WHERE owner=? AND kind=? AND id=?",
            [self.account, kind, id],
        )? == 0
        {
            return Err(missing());
        }
        Ok(ok(if kind == "routes" {
            json!({"id":id})
        } else {
            Value::Null
        }))
    }
    pub(super) fn resource(&self, path: &[&str], zone: bool) -> Result<Response> {
        let [kind, tail @ ..] = path else {
            return Err(unsupported());
        };
        if (zone && *kind != "routes")
            || (!zone && !matches!(*kind, "domains" | "account-settings" | "subdomain"))
        {
            return Err(unsupported());
        }
        let mut stmt = self
            .db
            .prepare("SELECT data FROM resources WHERE owner=? AND kind=? ORDER BY rowid")?;
        let mut rows = stmt.query([self.account, kind])?;
        let mut list = vec![];
        while let Some(row) = rows.next()? {
            list.push(serde_json::from_str::<Value>(&row.get::<_, String>(0)?)?)
        }
        if matches!(*kind, "subdomain" | "account-settings") && tail.is_empty() {
            let mut data = list
                .pop()
                .unwrap_or_else(|| json!({"default_usage_model":"standard","green_compute":false}));
            return match (self.method, *kind) {
                ("GET", "subdomain") if data["subdomain"].is_null() => Err(missing()),
                ("GET", _) => Ok(ok(data)),
                ("DELETE", "subdomain") => self.remove(kind, ""),
                ("PUT", "subdomain") => {
                    let input = object(self.body)?;
                    let name = input["subdomain"]
                        .as_str()
                        .filter(|s| {
                            !s.is_empty()
                                && s.len() <= 63
                                && s.bytes().all(|c| {
                                    c.is_ascii_lowercase() || c.is_ascii_digit() || c == b'-'
                                })
                        })
                        .ok_or_else(invalid)?;
                    self.store(kind, "", &json!({"subdomain":name}))
                }
                ("PUT", "account-settings") => {
                    let input = object(self.body)?;
                    if let Some(model) = input.get("default_usage_model") {
                        if !matches!(model.as_str(), Some("standard" | "bundled" | "unbound")) {
                            return Err(invalid());
                        }
                        data["default_usage_model"] = model.clone();
                    }
                    if let Some(green) = input.get("green_compute") {
                        data["green_compute"] = json!(green.as_bool().ok_or_else(invalid)?)
                    }
                    self.store(kind, "", &data)
                }
                _ => Err(unsupported()),
            };
        }
        let get = |id: &str| {
            list.iter()
                .find(|v| v["id"] == id)
                .cloned()
                .ok_or_else(missing)
        };
        match (self.method, *kind, tail) {
            ("GET", "domains" | "routes", []) => {
                list.retain(|v| {
                    ["service", "hostname", "zone_id", "zone_name", "environment"]
                        .iter()
                        .all(|p| self.param(p).is_none_or(|s| v[*p] == s))
                });
                self.page(list, None)
            }
            ("GET", "domains" | "routes", [id]) => Ok(ok(get(id)?)),
            ("DELETE", "domains" | "routes", [id]) => self.remove(kind, id),
            ("POST", "routes", []) | ("PUT", "routes", [_]) => {
                let input = object(self.body)?;
                let pattern = input["pattern"]
                    .as_str()
                    .filter(|s| !s.is_empty())
                    .ok_or_else(invalid)?;
                if !input["script"].is_null() && !input["script"].is_string() {
                    return Err(invalid());
                }
                let id = if let Some(id) = tail.first() {
                    get(id)?;
                    id.to_string()
                } else {
                    Uuid::new_v4().simple().to_string()
                };
                if list
                    .iter()
                    .any(|v| v["pattern"] == pattern && v["id"] != id)
                {
                    return Err(conflict());
                }
                self.store(
                    kind,
                    &id,
                    &json!({"id":id,"pattern":pattern,"script":input["script"]}),
                )
            }
            ("PUT", "domains", []) => {
                let input = object(self.body)?;
                let host = input["hostname"]
                    .as_str()
                    .filter(|s| s.contains('.'))
                    .ok_or_else(invalid)?;
                let name = input["service"].as_str().ok_or_else(invalid)?;
                Worker::load(self.db, self.account, name, false)?.ok_or_else(missing)?;
                let id = list
                    .iter()
                    .find(|d| d["hostname"] == host)
                    .and_then(|d| d["id"].as_str())
                    .map(str::to_string)
                    .unwrap_or_else(|| Uuid::new_v4().simple().to_string());
                self.store(kind,&id,&json!({"id":id,"service":name,"hostname":host,"zone_id":input["zone_id"],"zone_name":input["zone_name"],
                    "environment":input["environment"].as_str().unwrap_or("production"),"enabled":input["enabled"].as_bool().unwrap_or(true)}))
            }
            _ => Err(unsupported()),
        }
    }
}
