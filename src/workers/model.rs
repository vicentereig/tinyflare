use super::*;
use base64::{Engine, engine::general_purpose::STANDARD};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeSet, HashSet};

#[derive(Default)]
pub(super) struct References {
    pub workers: BTreeMap<String, String>,
    entrypoints: BTreeSet<Option<String>>,
}

#[derive(Serialize, Deserialize)]
pub(super) struct Worker {
    pub id: String,
    pub name: String,
    created: String,
    updated: String,
    number: i64,
    pub settings: Value,
    pub subdomain: Value,
    pub schedules: Value,
    deployed: Option<String>,
}

#[derive(Serialize, Deserialize)]
pub(super) struct Version {
    pub id: String,
    number: i64,
    pub created: String,
    pub config: Value,
    pub etag: String,
    #[serde(default)]
    pub assets_only: bool,
    #[serde(default)]
    pub queue_ids: BTreeMap<String, String>,
    #[serde(default)]
    service_ids: BTreeMap<String, String>,
    #[serde(skip)]
    pub fresh_assets: bool,
    #[serde(skip)]
    pub files: Vec<Module>,
}

fn read_version(row: &rusqlite::Row) -> Result<Version> {
    let mut v: Version = serde_json::from_str(&row.get::<_, String>(0)?)?;
    if row.as_ref().column_count() > 1 {
        v.files = serde_json::from_str(&row.get::<_, String>(1)?)?;
    }
    Ok(v)
}

pub(super) const SCRIPT_FIELDS: [&str; 4] = ["tags", "logpush", "tail_consumers", "observability"];

impl Worker {
    pub fn new(name: &str) -> Result<Self> {
        if name.is_empty()
            || name.len() > 63
            || !name
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, b'-' | b'_'))
        {
            return Err(invalid());
        }
        let created = now();
        Ok(Self {
            id: Uuid::new_v4().simple().to_string(),
            name: name.into(),
            updated: created.clone(),
            created,
            settings: json!({"tags":[],"logpush":false,"tail_consumers":[],"observability":{"enabled":false}}),
            subdomain: json!({"enabled":false,"previews_enabled":false}),
            schedules: json!([]),
            number: 0,
            deployed: None,
        })
    }

    pub fn save(&mut self, db: &Connection, account: &str) -> Result<()> {
        self.updated = now();
        db.execute(
            "INSERT INTO workers(id,account,name,metadata) VALUES(?,?,?,?)
            ON CONFLICT(id) DO UPDATE SET name=excluded.name,metadata=excluded.metadata",
            params![self.id, account, self.name, serde_json::to_string(self)?],
        )?;
        Ok(())
    }

    pub fn load(db: &Connection, account: &str, key: &str, by_id: bool) -> Result<Option<Self>> {
        let sql = if by_id {
            "SELECT metadata FROM workers WHERE account=?1 AND (id=?2 OR name=?2)
             ORDER BY id=?2 DESC LIMIT 1"
        } else {
            "SELECT metadata FROM workers WHERE account=? AND name=?"
        };
        let row: Option<String> = db.query_row(sql, [account, key], |r| r.get(0)).optional()?;
        Ok(row.map(|s| serde_json::from_str(&s)).transpose()?)
    }

    // Only the latest deployment per caller is live. Both halves of a
    // gradual deployment contribute references, even if they use aliases.
    pub fn references(&self, ctx: &Context) -> Result<References> {
        let mut stmt = ctx.db.prepare(
            "SELECT DISTINCT w.name,w.id,json_extract(b.value,'$.entrypoint') FROM workers w
             JOIN deployments d ON d.rowid=(SELECT max(rowid) FROM deployments WHERE worker=w.id)
             JOIN json_each(d.data,'$.versions') split
             JOIN versions v ON v.id=json_extract(split.value,'$.version_id')
             JOIN json_each(v.metadata,'$.config.bindings') b
             WHERE w.account=? AND json_extract(b.value,'$.type')='service'
             AND json_extract(b.value,'$.service')=?",
        )?;
        let mut rows = stmt.query([ctx.account, &self.name])?;
        let mut references = References::default();
        while let Some(row) = rows.next()? {
            let id: String = row.get(1)?;
            // A self-binding is already checked in the candidate itself.
            if id != self.id {
                let ep: Option<String> = row.get(2)?;
                if ep.as_deref().is_some_and(|name| !upload::safe_name(name)) {
                    return Err(invalid());
                }
                references.entrypoints.insert(ep);
            }
            references.workers.insert(row.get(0)?, id);
        }
        Ok(references)
    }

    pub fn info(&self, ctx: &Context) -> Result<Value> {
        let mut info = self.settings.clone();
        merge(
            &mut info,
            json!({"name":self.name,"id":self.id,"subdomain":self.subdomain,
            "created_on":self.created,"updated_on":self.updated,"deployed_on":self.deployed,
            "references":{"dispatch_namespace_outbounds":[],"domains":[],"durable_objects":[],"queues":[],"workers":[]}}),
        );
        info["references"]["workers"] = self
            .references(ctx)?
            .workers
            .into_iter()
            .map(|(name, id)| json!({"name":name,"id":id}))
            .collect();
        Ok(info)
    }

    pub fn metadata(&self, v: Option<&Version>) -> Value {
        let mut meta = self.settings.clone();
        merge(
            &mut meta,
            json!({"id":self.name,"tag":self.id,"created_on":self.created,"modified_on":self.updated,"has_assets":false}),
        );
        if let Some(v) = v {
            merge(&mut meta, v.script());
            merge(&mut meta, v.runtime());
            meta["entry_point"] = v.config["main_module"].clone();
            meta["version_id"] = json!(v.id);
            meta["has_assets"] = json!(v.config.get("assets").is_some());
            meta["has_modules"] = json!(v.config.get("main_module").is_some());
        }
        meta
    }

    pub fn update_settings(&mut self, patch: &Value) -> Result<()> {
        for field in SCRIPT_FIELDS {
            if let Some(value) = patch.get(field) {
                let valid = match field {
                    "tags" => value
                        .as_array()
                        .is_some_and(|tags| tags.iter().all(Value::is_string)),
                    "logpush" => value.is_boolean(),
                    "tail_consumers" => value.is_array(),
                    "observability" => value.is_object() || value.is_null(),
                    _ => false,
                };
                if !valid {
                    return Err(invalid());
                }
                self.settings[field] = value.clone();
            }
        }
        Ok(())
    }

    pub fn deployment(&self, db: &Connection, key: Option<&str>) -> Result<Option<Value>> {
        let data: Option<String> = db
            .query_row(
                "SELECT data FROM deployments WHERE worker=?1 AND (?2 IS NULL OR id=?2)
             ORDER BY rowid DESC LIMIT 1",
                params![self.id, key],
                |r| r.get(0),
            )
            .optional()?;
        Ok(data.map(|s| serde_json::from_str(&s)).transpose()?)
    }

    fn validate_graph(&self, ctx: &Context, version: Version, deploy: bool) -> Result<()> {
        let mut graph = deployed::Graph::resolve(ctx.db, ctx.account, self, version, None)?;
        if deploy {
            // Validate all entrypoints used by existing callers even if
            // this target does not itself call them back.
            let references = self.references(ctx)?;
            if graph.workers[0].assets_only && !references.workers.is_empty() {
                return Err(unsupported());
            }
            graph
                .checks
                .extend(references.entrypoints.into_iter().map(|ep| (0, ep)));
        }
        drop(runtime::Runtime::launch(
            ctx.workerd,
            &graph,
            &BTreeMap::new(),
        )?);
        Ok(())
    }

    pub fn deploy(&mut self, ctx: &Context, input: Value, trigger: &str) -> Result<Value> {
        let db = ctx.db;
        let versions = input["versions"].as_array().ok_or_else(invalid)?;
        if !(1..=2).contains(&versions.len()) || input["strategy"] != "percentage" {
            return Err(invalid());
        }
        let mut seen = HashSet::new();
        let mut total = 0.;
        let mut split = vec![];
        let mut mounts = HashSet::new();
        for v in versions {
            let pct = v["percentage"]
                .as_f64()
                .filter(|n| (0.01..=100.).contains(n))
                .ok_or_else(invalid)?;
            let id = v["version_id"].as_str().ok_or_else(invalid)?;
            if !seen.insert(id) || id == "latest" {
                return Err(invalid());
            }
            let version = self.version(db, id, true)?.ok_or_else(invalid)?;
            ctx.fleet.validate(ctx.account, &version)?;
            if versions.len() > 1 {
                let base = version.config["assets"]["config"]["base_path"]
                    .as_str()
                    .unwrap_or("/");
                mounts.insert(base.trim_end_matches('/').to_owned());
                if mounts.len() > 1 {
                    return Err(reject(
                        400,
                        10021,
                        "Asset base paths differ across versions",
                    ));
                }
            }
            version.service_ids(ctx, self)?;
            self.validate_graph(ctx, version, true)?;
            total += pct;
            split.push(json!({"version_id":id,"percentage":v["percentage"]}));
        }
        if (total - 100.).abs() > 1e-8 {
            return Err(invalid());
        }
        let id = Uuid::new_v4().to_string();
        let mut annotations = json!({"workers/triggered_by":trigger});
        if let Some(message) = input["annotations"]["workers/message"].as_str() {
            annotations["workers/message"] = json!(message)
        }
        self.deployed = Some(now());
        let deployment = json!({"id":id,"strategy":"percentage","versions":split,"created_on":self.deployed,
            "annotations":annotations,"source":"api","author_email":"local@localhost"});
        db.execute(
            "INSERT INTO deployments(id,worker,data) VALUES(?,?,?)",
            params![id, self.id, deployment.to_string()],
        )?;
        Ok(deployment)
    }

    pub fn version(&self, db: &Connection, key: &str, files: bool) -> Result<Option<Version>> {
        let columns = if files { "metadata,files" } else { "metadata" };
        let mut stmt = db.prepare(&format!(
            "SELECT {columns} FROM versions WHERE worker=?1 AND (id=?2 OR ?2='latest')
             ORDER BY number DESC LIMIT 1"
        ))?;
        let mut rows = stmt.query(params![self.id, key])?;
        rows.next()?.map(read_version).transpose()
    }

    pub fn active(
        &self,
        db: &Connection,
        headers: Option<&HeaderMap>,
        files: bool,
    ) -> Result<Option<Version>> {
        let Some(deployment) = self.deployment(db, None)? else {
            return Ok(None);
        };
        let versions = deployment["versions"].as_array().ok_or_else(invalid)?;
        let mut index = 0;
        if let Some(headers) = headers
            && versions.len() == 2
        {
            let hash = if let Some(key) = headers.get("cf-workers-version-key") {
                Sha256::digest(key.as_bytes())
            } else {
                Sha256::digest(Uuid::new_v4().as_bytes())
            };
            let n = u32::from_be_bytes(hash[..4].try_into().unwrap());
            let percentage = n as f64 * 100. / (u32::MAX as f64 + 1.);
            if percentage >= versions[0]["percentage"].as_f64().ok_or_else(invalid)? {
                index = 1
            }
        }
        self.version(
            db,
            versions[index]["version_id"].as_str().ok_or_else(invalid)?,
            files,
        )
    }

    pub fn versions(&self, db: &Connection, modern: bool) -> Result<Vec<Value>> {
        let mut stmt =
            db.prepare("SELECT metadata FROM versions WHERE worker=? ORDER BY number DESC")?;
        let mut rows = stmt.query([&self.id])?;
        let mut list = vec![];
        while let Some(row) = rows.next()? {
            let v = read_version(row)?;
            list.push(if modern {
                v.info(false)
            } else {
                v.details(false)
            });
        }
        Ok(list)
    }

    pub fn publish(
        &mut self,
        ctx: &Context,
        mut v: Version,
        deploy: bool,
        trigger: &str,
    ) -> Result<Version> {
        if v.config.get("assets").is_some() {
            if v.fresh_assets {
                assets::validate(ctx.db, ctx.account, &self.name, &v.config)?;
            }
            if v.files.is_empty()
                && v.config.get("main_module").is_none()
                && v.config.get("body_part").is_none()
            {
                v.assets_only = true;
                let (meta, files) = upload::parse(
                    "application/javascript+module",
                    b"export default {fetch(){return new Response(null,{status:404})}}",
                )?;
                v.files = files;
                v.config["main_module"] = meta["main_module"].clone();
            }
        }
        v.queue_ids = ctx.fleet.validate(ctx.account, &v)?;
        upload::validate_files(&v.config, &mut v.files)?;
        v.id = Uuid::new_v4().to_string();
        self.number += 1;
        v.number = self.number;
        v.created = now();
        if !v.config["annotations"].is_object() {
            v.config["annotations"] = json!({})
        }
        v.config["annotations"]["workers/triggered_by"] = json!(trigger);
        let files = serde_json::to_string(&v.files)?;
        v.etag = hex::encode(Sha256::digest(files.as_bytes()));
        v.service_ids = v.service_ids(ctx, self)?;
        self.save(ctx.db, ctx.account)?;
        ctx.db.execute(
            "INSERT INTO versions(id,worker,number,metadata,files) VALUES(?,?,?,?,?)",
            params![
                v.id,
                self.id,
                self.number,
                serde_json::to_string(&v)?,
                files
            ],
        )?;
        if deploy {
            self.deploy(
                ctx,
                json!({"strategy":"percentage","versions":[{"version_id":v.id,"percentage":100}]}),
                trigger,
            )?;
            self.save(ctx.db, ctx.account)?;
        } else {
            self.validate_graph(
                ctx,
                self.version(ctx.db, &v.id, true)?.ok_or_else(invalid)?,
                false,
            )?;
        }
        Ok(v)
    }
}

impl Version {
    pub fn new(files: Vec<Module>) -> Self {
        Self {
            id: String::new(),
            number: 0,
            created: String::new(),
            etag: String::new(),
            assets_only: false,
            queue_ids: BTreeMap::new(),
            service_ids: BTreeMap::new(),
            fresh_assets: false,
            files,
            config: json!({"bindings":[],"compatibility_date":"2026-12-01","compatibility_flags":[],"usage_model":"standard"}),
        }
    }

    pub fn bindings(&self) -> &[Value] {
        self.config["bindings"]
            .as_array()
            .map(Vec::as_slice)
            .unwrap_or_default()
    }

    pub fn services(&self) -> impl Iterator<Item = &Value> {
        self.bindings().iter().filter(|b| b["type"] == "service")
    }

    fn service_ids(&self, ctx: &Context, root: &Worker) -> Result<BTreeMap<String, String>> {
        let mut ids = BTreeMap::new();
        for b in self.services() {
            let (name, _) = upload::service(b)?;
            let id = if name == root.name {
                root.id.clone()
            } else {
                Worker::load(ctx.db, ctx.account, name, false)?
                    .ok_or_else(|| reject(400, 10021, "Service binding target unavailable"))?
                    .id
            };
            if self
                .service_ids
                .get(name)
                .is_some_and(|existing| existing != &id)
            {
                return Err(conflict());
            }
            ids.insert(name.to_owned(), id);
        }
        Ok(ids)
    }

    // The JSON API accepts either an array replacement or a merge by name.
    // Resolve explicit inherit bindings against the latest uploaded version.
    pub fn patch_json(&mut self, mut patch: Value, previous: Option<&Self>) -> Result<()> {
        let modules = patch.as_object_mut().unwrap().remove("modules");
        if modules.is_some() && self.assets_only {
            // The synthetic fetch handler belongs to the old version.
            self.config.as_object_mut().unwrap().remove("main_module");
            self.assets_only = false;
        }
        if let Some(env) = patch.as_object_mut().unwrap().remove("env") {
            if patch.get("bindings").is_some() {
                return Err(invalid());
            }
            let mut list = self.bindings().to_vec();
            for (name, value) in env.as_object().ok_or_else(invalid)? {
                list.retain(|b| b["name"] != name.as_str());
                if value.is_null() {
                    continue;
                }
                if !value.is_object() || value.get("name").is_some() {
                    return Err(invalid());
                }
                let mut b = value.clone();
                b["name"] = json!(name);
                list.push(b);
            }
            patch["bindings"] = json!(list);
        }
        if patch.get("bindings").is_some() || previous.is_some() {
            patch["keep_bindings"] = json!([]);
        }
        self.patch(&patch, previous, true)?;
        if let Some(modules) = modules {
            let files: Vec<Module> = serde_json::from_value(modules).map_err(|_| invalid())?;
            self.files.clear();
            // JSON clients send rules as modules. Keep a single representation
            // for routing and never pass the control files to workerd.
            if !self.fresh_assets
                && let Some(config) = self
                    .config
                    .pointer_mut("/assets/config")
                    .and_then(Value::as_object_mut)
            {
                config.remove("_headers");
                config.remove("_redirects");
            }
            for file in files {
                if !matches!(file.name.as_str(), "_headers" | "_redirects") {
                    self.files.push(file);
                    continue;
                }
                let assets = self
                    .config
                    .get_mut("assets")
                    .and_then(Value::as_object_mut)
                    .ok_or_else(invalid)?;
                let config = assets
                    .entry("config")
                    .or_insert_with(|| json!({}))
                    .as_object_mut()
                    .ok_or_else(invalid)?;
                if file.content_type != "text/plain" || config.contains_key(&file.name) {
                    return Err(invalid());
                }
                let text = String::from_utf8(file.bytes()?).map_err(|_| invalid())?;
                config.insert(file.name, Value::String(text));
            }
        }
        Ok(())
    }

    pub fn patch(&mut self, patch: &Value, previous: Option<&Self>, strict: bool) -> Result<()> {
        self.fresh_assets = patch.get("assets").is_some();
        if let Some(keep) = patch.get("keep_assets")
            && keep.as_bool().ok_or_else(invalid)?
            && !self.fresh_assets
        {
            let assets = previous
                .unwrap_or(self)
                .config
                .get("assets")
                .cloned()
                .ok_or_else(invalid)?;
            self.config["assets"] = assets;
        }
        for field in [
            "main_module",
            "body_part",
            "compatibility_date",
            "compatibility_flags",
            "usage_model",
            "limits",
            "placement",
            "assets",
            "cache_options",
            "annotations",
        ] {
            if let Some(value) = patch.get(field) {
                self.config[field] = value.clone()
            }
        }
        if !matches!(
            self.config["usage_model"].as_str(),
            Some("standard" | "bundled" | "unbound")
        ) {
            return Err(invalid());
        }
        if patch.get("containers").is_some()
            || patch.get("migrations").is_some()
            || patch.get("env").is_some()
        {
            return Err(unsupported());
        }
        let old = previous.unwrap_or(self).bindings();
        let mut bindings = vec![];
        let mut names = HashSet::new();
        if let Some(list) = patch.get("bindings") {
            for b in list.as_array().ok_or_else(invalid)? {
                let name = b["name"]
                    .as_str()
                    .filter(|n| upload::safe_name(n))
                    .ok_or_else(invalid)?;
                if !names.insert(name) {
                    return Err(invalid());
                }
                if b["type"] == "inherit" {
                    if let Some(binding) = old.iter().find(|x| x["name"] == name) {
                        bindings.push(binding.clone())
                    } else if strict {
                        return Err(reject(400, 10057, "Cannot inherit binding"));
                    }
                } else {
                    bindings.push(b.clone());
                }
            }
        }
        for b in old {
            let keep = match patch.get("keep_bindings") {
                Some(types) => types.as_array().ok_or_else(invalid)?.contains(&b["type"]),
                None => {
                    management::is_secret(b)
                        || (previous.is_none() && patch.get("bindings").is_none())
                }
            };
            if keep && !names.contains(b["name"].as_str().ok_or_else(invalid)?) {
                bindings.push(b.clone())
            }
        }
        self.config["bindings"] = json!(bindings);
        Ok(())
    }

    fn script(&self) -> Value {
        json!({"etag":self.etag,"handlers":["fetch"],"last_deployed_from":"api","named_handlers":[]})
    }
    fn runtime(&self) -> Value {
        json!({"compatibility_date":self.config["compatibility_date"],"compatibility_flags":self.config["compatibility_flags"],"usage_model":self.config["usage_model"]})
    }
    pub fn public_config(&self) -> Value {
        let mut cfg = self.config.clone();
        if let Some(assets) = cfg.get_mut("assets").and_then(Value::as_object_mut) {
            assets.remove("jwt");
        }
        for b in cfg["bindings"].as_array_mut().unwrap() {
            if management::is_secret(b) {
                *b = management::secret_info(b);
            }
        }
        cfg
    }
    pub fn info(&self, include: bool) -> Value {
        let mut data = self.public_config();
        let mut env = json!({});
        for binding in data["bindings"].as_array().unwrap() {
            let mut value = binding.clone();
            value.as_object_mut().unwrap().remove("name");
            env[binding["name"].as_str().unwrap()] = value;
        }
        data["env"] = env;
        merge(
            &mut data,
            json!({"id":self.id,"number":self.number,"source":"api","created_on":self.created,
            "author_id":"local","author_email":"local@localhost","urls":[]}),
        );
        if include {
            let mut modules = if self.assets_only {
                data.as_object_mut().unwrap().remove("main_module");
                Vec::new()
            } else {
                self.files.iter().map(|file| json!(file)).collect()
            };
            if let Some(config) = data
                .pointer_mut("/assets/config")
                .and_then(Value::as_object_mut)
            {
                for name in ["_headers", "_redirects"] {
                    if let Some(Value::String(text)) = config.remove(name) {
                        modules.push(json!({"name":name, "content_type":"text/plain", "content_base64":STANDARD.encode(text)}));
                    }
                }
            }
            data["modules"] = Value::Array(modules);
        }
        data
    }
    pub fn details(&self, full: bool) -> Value {
        let mut data = json!({"id":self.id,"number":self.number,"annotations":self.config["annotations"],
            "metadata":{"source":"api","created_on":self.created,"modified_on":self.created,"author_id":"local",
            "author_email":"local@localhost","hasPreview":false}});
        if full {
            data["resources"] = json!({"bindings":self.public_config()["bindings"],"script":self.script(),"script_runtime":self.runtime()});
        }
        data
    }
}
