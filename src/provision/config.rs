use super::{jsonc, upload::Upload};
use anyhow::{Context, Result, ensure};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
};

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Wrangler {
    #[serde(rename = "$schema")]
    _schema: Option<String>,
    name: String,
    main: Option<PathBuf>,
    compatibility_date: String,
    #[serde(default)]
    compatibility_flags: Vec<String>,
    #[serde(default)]
    vars: BTreeMap<String, Value>,
    #[serde(default)]
    r2_buckets: Vec<Bucket>,
    #[serde(default)]
    queues: Queues,
    #[serde(default)]
    pipelines: Vec<PipelineBinding>,
    #[serde(default)]
    services: Vec<Service>,
    triggers: Option<Triggers>,
    version_metadata: Option<Binding>,
    assets: Option<Assets>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Service {
    binding: String,
    service: String,
    entrypoint: Option<String>,
    environment: Option<String>,
    #[serde(default)]
    remote: bool,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Binding {
    binding: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Triggers {
    crons: Vec<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Bucket {
    binding: String,
    bucket_name: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct PipelineBinding {
    binding: String,
    #[serde(alias = "pipeline")]
    stream: String,
}

#[derive(Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
struct Queues {
    producers: Vec<Producer>,
    consumers: Vec<Consumer>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Producer {
    binding: String,
    queue: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Consumer {
    queue: String,
    max_batch_size: Option<u32>,
    max_batch_timeout: Option<u32>,
    max_retries: Option<u32>,
    retry_delay: Option<u32>,
    dead_letter_queue: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Assets {
    #[serde(skip_serializing)]
    directory: PathBuf,
    #[serde(skip_serializing)]
    binding: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    html_handling: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    not_found_handling: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    run_worker_first: Option<bool>,
}

// Pipeline SQL and destination definitions live outside the Wrangler schema.
#[derive(Deserialize, Default)]
#[serde(default, deny_unknown_fields)]
struct Resources {
    streams: Vec<Stream>,
    sinks: Vec<Sink>,
    pipelines: Vec<Pipeline>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Stream {
    name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    schema: Option<Value>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Sink {
    name: String,
    bucket: String,
    path: String,
    interval_seconds: u32,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Pipeline {
    name: String,
    sql: String,
}

pub struct Plan {
    pub name: String,
    pub upload: Upload,
    buckets: BTreeSet<String>,
    pub queues: BTreeSet<String>,
    pub consumers: BTreeMap<String, Value>,
    pub schedules: Option<Vec<Value>>,
    pub streams: BTreeMap<String, Value>,
    pub stream_ids: BTreeSet<String>,
    pub sinks: BTreeMap<String, Value>,
    pub pipelines: BTreeMap<String, Value>,
}

fn identifier(name: &str, max: usize) -> bool {
    (1..=max).contains(&name.len())
        && name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b"-_".contains(&b))
}

fn queue(name: &str) -> Result<()> {
    ensure!(
        identifier(name, 63)
            && !name.contains('_')
            && !name.starts_with('-')
            && !name.ends_with('-'),
        "Invalid queue name {name:?}"
    );
    Ok(())
}

fn bucket(name: &str) -> Result<()> {
    ensure!(
        name.len() >= 3
            && identifier(name, 63)
            && !name.contains('_')
            && !name.starts_with('-')
            && !name.ends_with('-')
            && !name.bytes().any(|b| b.is_ascii_uppercase()),
        "Invalid R2 bucket name {name:?}"
    );
    Ok(())
}

impl Plan {
    pub fn flags(&self) -> String {
        self.buckets
            .iter()
            .filter(|b| *b != "tinyflare")
            .enumerate()
            .map(|(i, b)| format!("--r2 TINYFLARE_R2_{i}={b}"))
            .collect::<Vec<_>>()
            .join(" ")
    }

    pub fn read(path: &Path, resources: Option<&Path>) -> Result<Self> {
        let cfg: Wrangler = jsonc::read(path)?;
        let extra: Resources = resources.map(jsonc::read).transpose()?.unwrap_or_default();
        let dir = path.parent().context("Expected configuration file")?;
        ensure!(identifier(&cfg.name, 63), "Invalid Worker name");
        ensure!(
            cfg.compatibility_date.len() == 10
                && chrono::NaiveDate::parse_from_str(&cfg.compatibility_date, "%Y-%m-%d").is_ok(),
            "Invalid compatibility_date"
        );
        ensure!(
            cfg.main.is_some() || cfg.assets.is_some(),
            "Expected main or assets.directory"
        );
        let mut upload = Upload::default();
        let mut bindings = BTreeMap::new();
        let mut bind = |name: String, mut v: Value| -> Result<()> {
            ensure!(identifier(&name, 256), "Invalid binding {name:?}");
            v["name"] = json!(name);
            ensure!(
                bindings.insert(name.clone(), v).is_none(),
                "Duplicate binding {name}"
            );
            Ok(())
        };
        for (name, value) in cfg.vars {
            bind(
                name,
                if value.is_string() {
                    json!({"type":"plain_text","text":value})
                } else {
                    json!({"type":"json","json":value})
                },
            )?;
        }
        if let Some(v) = cfg.version_metadata {
            bind(v.binding, json!({"type":"version_metadata"}))?;
        }
        for service in cfg.services {
            ensure!(identifier(&service.service, 63), "Invalid service name");
            ensure!(!service.remote, "Remote service bindings are unsupported");
            let mut value = json!({"type":"service","service":service.service});
            if let Some(environment) = service.environment {
                ensure!(
                    environment == "production",
                    "Unsupported service environment"
                );
                value["environment"] = json!(environment);
            }
            if let Some(entry) = service.entrypoint {
                ensure!(
                    identifier(&entry, 256) && entry != "default",
                    "Invalid service entrypoint"
                );
                value["entrypoint"] = json!(entry);
            }
            bind(service.binding, value)?;
        }
        let mut buckets = BTreeSet::new();
        for b in cfg.r2_buckets {
            bucket(&b.bucket_name)?;
            bind(
                b.binding,
                json!({"type":"r2_bucket","bucket_name":b.bucket_name}),
            )?;
            buckets.insert(b.bucket_name);
        }
        let mut queues = BTreeSet::new();
        for p in cfg.queues.producers {
            queue(&p.queue)?;
            bind(p.binding, json!({"type":"queue","queue_name":p.queue}))?;
            queues.insert(p.queue);
        }
        let mut consumers = BTreeMap::new();
        for c in cfg.queues.consumers {
            queue(&c.queue)?;
            queues.insert(c.queue.clone());
            let batch = c.max_batch_size.unwrap_or(10);
            let wait = c.max_batch_timeout.unwrap_or(5);
            let retries = c.max_retries.unwrap_or(3);
            let delay = c.retry_delay.unwrap_or(0);
            ensure!(
                (1..=100).contains(&batch) && wait <= 60 && retries <= 100 && delay <= 86400,
                "Invalid consumer settings for {}",
                c.queue
            );
            let mut consumer = json!({"type":"worker","script_name":cfg.name,"settings":{
                "batch_size":batch,"max_wait_time_ms":wait*1000,"max_retries":retries,"retry_delay":delay}});
            if let Some(dlq) = c.dead_letter_queue {
                queue(&dlq)?;
                ensure!(dlq != c.queue, "Queue cannot dead-letter to itself");
                consumer["dead_letter_queue"] = json!(dlq);
                queues.insert(dlq);
            }
            ensure!(
                consumers.insert(c.queue, consumer).is_none(),
                "Duplicate queue consumer"
            );
        }
        let mut streams = BTreeMap::new();
        let mut sinks = BTreeMap::new();
        let mut pipelines = BTreeMap::new();
        let mut tables = BTreeSet::new();
        for s in extra.streams {
            ensure!(
                identifier(&s.name, 128) && tables.insert(s.name.to_lowercase()),
                "Invalid or duplicate stream {}",
                s.name
            );
            streams.insert(s.name.clone(), json!(s));
        }
        for s in extra.sinks {
            ensure!(
                identifier(&s.name, 128)
                    && tables.insert(s.name.to_lowercase())
                    && s.interval_seconds >= 10,
                "Invalid or duplicate sink {}",
                s.name
            );
            bucket(&s.bucket)?;
            sinks.insert(
                s.name.clone(),
                json!({"name":s.name,"type":"r2","format":{"type":"json"},
                "config":{"bucket":s.bucket,"account_id":"local","path":s.path,
                "rolling_policy":{"interval_seconds":s.interval_seconds}}}),
            );
            buckets.insert(s.bucket);
        }
        for p in extra.pipelines {
            ensure!(
                identifier(&p.name, 128)
                    && !p.sql.trim().is_empty()
                    && pipelines.insert(p.name.to_lowercase(), json!(p)).is_none(),
                "Invalid or duplicate pipeline {}",
                p.name
            );
        }
        let mut stream_ids = BTreeSet::new();
        for p in cfg.pipelines {
            ensure!(identifier(&p.stream, 128), "Invalid stream {}", p.stream);
            bind(p.binding, json!({"type":"pipelines","pipeline":p.stream}))?;
            // ID references must resolve to an existing stream on the target.
            if p.stream.len() == 32 && p.stream.bytes().all(|b| b.is_ascii_hexdigit()) {
                stream_ids.insert(p.stream);
            } else if !streams.contains_key(&p.stream) {
                ensure!(
                    tables.insert(p.stream.to_lowercase()),
                    "Stream name conflict {}",
                    p.stream
                );
                streams.insert(p.stream.clone(), json!({"name":p.stream}));
            }
        }
        let schedules = cfg.triggers.map(|t| {
            t.crons
                .into_iter()
                .map(|cron| json!({"cron":cron}))
                .collect()
        });
        if let Some(a) = cfg.assets {
            ensure!(
                matches!(
                    a.html_handling.as_deref(),
                    None | Some(
                        "auto-trailing-slash"
                            | "force-trailing-slash"
                            | "drop-trailing-slash"
                            | "none"
                    )
                ),
                "Unsupported assets.html_handling"
            );
            ensure!(
                matches!(
                    a.not_found_handling.as_deref(),
                    None | Some("none" | "404-page" | "single-page-application")
                ),
                "Unsupported assets.not_found_handling"
            );
            upload.assets(&dir.join(&a.directory), serde_json::to_value(&a)?)?;
            if let Some(name) = a.binding {
                bind(name, json!({"type":"assets"}))?;
            }
        }
        upload.metadata = json!({"compatibility_date":cfg.compatibility_date,"compatibility_flags":cfg.compatibility_flags,
            "bindings":bindings.into_values().collect::<Vec<_>>()});
        if let Some(main) = cfg.main {
            upload.modules(&dir.join(main))?;
        }
        Ok(Self {
            name: cfg.name,
            upload,
            buckets,
            queues,
            consumers,
            schedules,
            streams,
            stream_ids,
            sinks,
            pipelines,
        })
    }
}
