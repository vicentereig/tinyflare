mod api;
mod config;
mod jsonc;
mod upload;

use anyhow::{Context, Result, ensure};
use api::Api;
pub use config::Plan;
use reqwest::Method;
use serde_json::{Value, json};
use std::collections::BTreeMap;

impl Plan {
    pub fn apply(self, origin: &str) -> Result<()> {
        let api = Api::new(origin)?;
        let script = format!("workers/scripts/{}", self.name);
        let active = api.active_version(&self.name)?;
        for id in &self.stream_ids {
            let stream = api.get(&format!("pipelines/v1/streams/{id}"))?;
            ensure!(
                stream["worker_binding"]["enabled"] == true,
                "Worker binding disabled for {id}"
            );
        }
        let mut queues = BTreeMap::new();
        for name in &self.queues {
            let result = api.get(&format!("queues?name={name}"))?;
            let matches = result.as_array().context("Expected queues")?;
            if let Some(q) = matches.first() {
                ensure!(
                    matches.len() == 1 && q["queue_name"] == *name,
                    "Unexpected queue for {name}"
                );
                if self.consumers.contains_key(name)
                    && let Some(c) = q["consumers"]
                        .as_array()
                        .context("Expected consumers")?
                        .first()
                {
                    ensure!(
                        c["type"] == "worker" && c["script_name"] == self.name,
                        "Queue {name} has a different consumer"
                    );
                }
                queues.insert(name, q.clone());
            }
        }

        // Check for conflicts before creating resources. Never delete or
        // recreate a table, which would discard pending deliveries.
        let mut create = vec![];
        for (kind, wanted) in [
            ("streams", &self.streams),
            ("sinks", &self.sinks),
            ("pipelines", &self.pipelines),
        ] {
            if wanted.is_empty() {
                continue;
            }
            let path = format!("pipelines/v1/{kind}");
            let list = api.get(&format!("{path}?per_page=20"))?;
            let existing = list.as_array().context("Expected pipeline resources")?;
            for doc in wanted.values() {
                let name = doc["name"].as_str().context("Missing resource name")?;
                if let Some(found) = existing.iter().find(|r| {
                    r["name"]
                        .as_str()
                        .is_some_and(|n| n.eq_ignore_ascii_case(name))
                }) {
                    ensure!(
                        doc.as_object()
                            .unwrap()
                            .iter()
                            .all(|(k, v)| found.get(k) == Some(v)),
                        "Existing {kind}/{name} differs. Refusing to replace it"
                    );
                    if kind == "streams" {
                        ensure!(
                            found["worker_binding"]["enabled"] == true,
                            "Worker binding disabled for {name}"
                        );
                    }
                } else {
                    let mut body = doc.clone();
                    if kind == "sinks" {
                        // Required shape in the local R2 sink API. The service discards both literals.
                        body["config"]["credentials"] =
                            json!({"access_key_id":"local","secret_access_key":"local"});
                    }
                    create.push((path.clone(), body));
                }
            }
        }
        let flags = self.flags();
        for (path, body) in create {
            api.json(Method::POST, &path, &body).with_context(|| {
                format!("Creating {}. Check startup flags {flags}", body["name"])
            })?;
        }
        for name in &self.queues {
            if !queues.contains_key(name) {
                let q = api.json(Method::POST, "queues", &json!({"queue_name":name}))?;
                queues.insert(name, q);
            }
        }
        self.upload
            .deploy(&api, &script, active)
            .with_context(|| format!("Deploying {}. Check startup flags {flags}", self.name))?;
        for (name, body) in self.consumers {
            let q = &queues[&name];
            let id = q["queue_id"].as_str().context("Expected queue_id")?;
            let path = format!("queues/{id}/consumers");
            if let Some(c) = q["consumers"]
                .as_array()
                .context("Expected consumers")?
                .first()
            {
                let key = c["consumer_id"].as_str().context("Expected consumer_id")?;
                if c["dead_letter_queue"].as_str().unwrap_or("")
                    == body["dead_letter_queue"].as_str().unwrap_or("")
                    && body["settings"]
                        .as_object()
                        .unwrap()
                        .iter()
                        .all(|(k, v)| c["settings"].get(k) == Some(v))
                {
                    continue;
                }
                api.json(Method::PUT, &format!("{path}/{key}"), &body)?;
            } else {
                api.json(Method::POST, &path, &body)?;
            }
        }
        if let Some(schedules) = self.schedules {
            let path = format!("{script}/schedules");
            let current = api.get(&path)?;
            let entries = current["schedules"]
                .as_array()
                .context("Expected Worker schedules")?;
            if !entries
                .iter()
                .map(|s| &s["cron"])
                .eq(schedules.iter().map(|s| &s["cron"]))
            {
                api.json(Method::PUT, &path, &Value::Array(schedules))?;
            }
        }
        println!("{}/cdn-cgi/local/workers/{}/", api.origin, self.name);
        Ok(())
    }
}
