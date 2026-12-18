//! Project onto a closed vocabulary. Never serialize or log a raw exchange.
use super::scenario::{Body, Step};
use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use std::collections::BTreeMap;

#[derive(Default)]
pub struct Recorder {
    // Equality is meaningful across responses, including across restarts.
    values: BTreeMap<&'static str, Vec<String>>,
    current: BTreeMap<&'static str, String>,
}

fn count(value: &Value) -> Value {
    json!(value.as_array().map(Vec::len))
}

impl Recorder {
    fn alias(&mut self, kind: &'static str, value: &Value) -> Value {
        let Some(raw) = value.as_str().filter(|s| !s.is_empty()) else {
            return if value.is_null() {
                Value::Null
            } else {
                json!("invalid")
            };
        };
        let values = self.values.entry(kind).or_default();
        let index = values.iter().position(|v| v == raw).unwrap_or_else(|| {
            values.push(raw.to_owned());
            values.len() - 1
        });
        self.current.insert(kind, raw.to_owned());
        json!(format!("{kind}#{}", index + 1))
    }

    pub fn request(&self, step: &Step) -> Result<Value> {
        let mut refs = json!({});
        for kind in [
            "queue_id",
            "lease_id",
            "subscription_id",
            "batch_id",
            "stream_id",
            "pipeline_id",
        ] {
            if step.route.contains(&format!("{{{kind}}}"))
                || (step.name == "queues.ack" && kind == "lease_id")
            {
                let raw = self
                    .current
                    .get(kind)
                    .context("unbound request reference")?;
                let index = self.values[kind].iter().position(|v| v == raw).unwrap();
                refs[kind] = json!(format!("{kind}#{}", index + 1));
            }
        }
        let mime = match step.body {
            Body::None => None,
            Body::Bytes(mime, _) => Some(mime.split(';').next().unwrap()),
            Body::Json(_) => Some("application/json"),
        };
        Ok(
            json!({"case":step.name,"method":step.method.as_str(),"path":step.route,
            "rest":step.rest(),"auth":step.auth,"mime":mime,"refs":refs}),
        )
    }

    // Only IDs observed from this run's child are ever expanded into a URL.
    pub fn expand(&self, step: &Step) -> Result<(String, Body)> {
        let mut path = step.path();
        for (kind, raw) in &self.current {
            let placeholder = format!("{{{kind}}}");
            if path.contains(&placeholder) {
                ensure!(
                    raw.len() <= 256
                        && raw
                            .bytes()
                            .all(|b| b.is_ascii_alphanumeric() || b"-_".contains(&b)),
                    "unsafe path ID"
                );
                path = path.replace(&placeholder, raw);
            }
        }
        ensure!(!path.contains('{'), "missing path ID");
        let body = match &step.body {
            Body::None => Body::None,
            Body::Bytes(mime, s) => Body::Bytes(mime, s.clone()),
            Body::Json(data) => {
                let mut value = data.clone();
                if step.name == "queues.ack" {
                    value["acks"][0]["lease_id"] =
                        json!(self.current.get("lease_id").context("missing lease")?);
                }
                Body::Json(value)
            }
        };
        Ok((path, body))
    }

    pub fn response(&mut self, step: &Step, raw: &Value, now: u64) -> Result<Value> {
        let status = raw["status"]
            .as_u64()
            .filter(|s| (100..600).contains(s))
            .context("invalid HTTP status")?;
        let headers = &raw["headers"];
        let mime =
            headers["content-type"]
                .as_str()
                .map(|s| match s.split(';').next().unwrap().trim() {
                    "application/json" => "application/json",
                    "text/plain" => "text/plain",
                    _ => "other",
                });
        let body = &raw["body"];
        let r = &body["result"];
        let mut out = json!({"status":status,"mime":mime});
        if let Some(ok) = body["success"].as_bool() {
            out["success"] = json!(ok);
        }
        if let Some(errors) = body["errors"].as_array() {
            out["errors"] = json!(errors.len());
        }
        if status >= 400 {
            let error = if body["error"].is_object() {
                &body["error"]
            } else {
                &body["errors"][0]
            };
            out["error"] = json!({
                "code":error["code"].as_u64().filter(|n| *n <= 999_999),
                "message":error["message"].as_str().is_some_and(|s| !s.is_empty()),
                "retryable":error["retryable"].as_bool()
            });
            return Ok(out);
        }
        out["effect"] = match step.name {
            "workers.upload" => json!({"version":self.alias("version",&r["version_id"])}),
            "workers.versions" => {
                json!({"versions":count(&r["items"]),"version":self.alias("version",&r["items"][0]["id"])})
            }
            "workers.redirect" => json!({"redirect_to_ping":headers["location"]=="/ping"}),
            "workers.invoke" => json!({"alive":body["alive"] == true}),
            "r2.create" | "r2.read" => {
                out["etag"] = self.alias("etag", &headers["etag"]);
                if step.name == "r2.read" {
                    json!({"matches_first_write":body == "payload-A"})
                } else {
                    json!({"empty":body==""})
                }
            }
            "queues.create" | "queues.lookup" => {
                json!({"queue":self.alias("queue_id",&r["queue_id"]),"name_matches":r["queue_name"]=="jobs"})
            }
            "queues.consumer" => json!({"pull":r["type"]=="http_pull"}),
            "queues.push" => json!({"one_pending":r["metadata"]["metrics"]["backlog_count"]==1}),
            "queues.pull" | "queues.empty" => {
                let m = &r["messages"][0];
                json!({"messages":count(&r["messages"]),"lease":self.alias("lease_id",&m["lease_id"]),
                    "first_attempt":m["attempts"]==1,"payload_matches":m["body"]=="payload-A"})
            }
            "queues.ack" => json!({"acknowledged":r["ackCount"]==1,"no_retry":r["retryCount"]==0}),
            "k2.subscribe" | "k2.repeat" => {
                json!({"subscription":self.alias("subscription_id",&r["id"])})
            }
            "k2.first" | "k2.again" | "k2.empty" => {
                let row = &r["records"][0];
                let duration = r["leased_until_ms"]
                    .as_u64()
                    .map(|end| i128::from(end) - i128::from(now));
                json!({"batch":self.alias("batch_id",&r["batch_id"]),
                    "lease_ms":duration.filter(|d| d.abs() <= 86_400_000),
                    "null_lease":r.get("leased_until_ms")==Some(&Value::Null),
                    "null_batch":r.get("batch_id")==Some(&Value::Null),
                    "records":count(&r["records"]),"payload_matches":row["content"]=="Yg==",
                    "timestamp":self.alias("record_time",&json!(row["timestamp_ms"].as_u64().map(|ms| ms.to_string())))})
            }
            "k2.ack" | "k2.nack" => json!({"settled":r==&json!({})}),
            "catalog.enable" | "catalog.lookup" => {
                json!({"catalog":self.alias("catalog",&r["id"]),"active":r["status"]=="active"})
            }
            "catalog.before" | "catalog.after" => {
                let m = &body["metadata"];
                json!({"table":self.alias("table",&m["table-uuid"]),"v2":m["format-version"]==2,
                    "snapshots":count(&m["snapshots"]),"current":m["current-snapshot-id"].is_number() &&
                        m["current-snapshot-id"]==m["snapshots"][0]["snapshot-id"]})
            }
            "pipelines.stream" => {
                json!({"id":self.alias("stream_id",&r["id"]),"authenticated":r["http"]["authentication"]==true})
            }
            "pipelines.sink" => {
                json!({"id":self.alias("sink_id",&r["id"]),"token_absent":r["config"].get("token").is_none()})
            }
            "pipelines.create" => {
                json!({"id":self.alias("pipeline_id",&r["id"]),"running":r["status"]=="running"})
            }
            "pipelines.lookup" => {
                json!({"id":self.alias("pipeline_id",&r["id"]),"tables":count(&r["tables"]),
                "stream":self.alias("stream_id",&r["tables"][0]["id"]),
                "sink":self.alias("sink_id",&r["tables"][1]["id"])})
            }
            "pipelines.ingest" => json!({"accepted_both":r["accepted"]==2}),
            "sql.before" | "sql.read" => json!({
                "rows":count(&r["rows"]),"ordered_values":r["rows"]==json!([{"milli":1490},{"milli":1523}]),
                "schema":r["schema"]==json!([{"name":"milli","type":"Int64"}]),
                "request":self.alias("request_id",&r["request_id"])}),
            _ => Value::Null,
        };
        Ok(out)
    }
}
