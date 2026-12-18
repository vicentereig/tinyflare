#[path = "../workers/assets/blake3.rs"]
mod blake3;

use super::api::{Api, Form};
use anyhow::{Context, Result, ensure};
use base64::{Engine, engine::general_purpose::STANDARD};
use reqwest::Method;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, fs, path::Path};

#[derive(Default)]
pub struct Upload {
    pub metadata: Value,
    modules: Vec<File>,
    assets: BTreeMap<String, File>,
    manifest: BTreeMap<String, Value>,
    options: Option<Value>,
}

struct File {
    name: String,
    mime: &'static str,
    bytes: Vec<u8>,
}

// Share the main binary's static import scanner, including its traversal checks.
// The scanner helpers are private to modules.rs, which also emits Cap'n Proto
// for the main Worker. The companion only needs the source graph.
#[allow(dead_code)]
mod graph {
    include!("../modules.rs");

    pub(super) fn load(entry: &Path) -> Result<Vec<super::File>> {
        let entry = entry
            .canonicalize()
            .with_context(|| format!("Reading {}", entry.display()))?;
        let root = entry.parent().context("Expected main file")?;
        let mut pending = VecDeque::from([entry.strip_prefix(root)?.to_owned()]);
        let mut files = vec![];
        let mut seen = HashSet::new();
        while let Some(path) = pending.pop_front() {
            if !seen.insert(path.clone()) {
                continue;
            }
            let name = path.to_str().context("Expected UTF-8 module path")?;
            ensure!(
                name.len() <= 512
                    && name
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b"._/-$".contains(&b)),
                "Invalid module name {name:?}"
            );
            let file = root
                .join(&path)
                .canonicalize()
                .with_context(|| format!("Reading module {name}"))?;
            ensure!(
                file.starts_with(root) && file.is_file(),
                "Module outside Worker directory or not a file: {name}"
            );
            let (kind, mime) = match path.extension().and_then(|s| s.to_str()) {
                Some("js" | "mjs") => ("esModule", "application/javascript+module"),
                Some("cjs") => ("commonJsModule", "application/javascript"),
                Some("txt" | "text" | "html" | "sql") => ("text", "text/plain"),
                Some("bin" | "data") => ("data", "application/octet-stream"),
                Some("json") => ("json", "application/json"),
                Some("wasm") => ("wasm", "application/wasm"),
                _ => anyhow::bail!(
                    "Unsupported module {name}. Supply built JavaScript or a supported asset module"
                ),
            };
            ensure!(
                !files.is_empty() || kind == "esModule",
                "main must be a JavaScript ES module"
            );
            let bytes = fs::read(file)?;
            for spec in dependencies(name, kind, &bytes)? {
                if let Some(dep) = resolve(&path, spec)? {
                    pending.push_back(dep);
                } else {
                    ensure!(
                        spec.starts_with("cloudflare:") || spec.starts_with("node:"),
                        "Bundle dependency {spec:?} before provisioning"
                    );
                }
            }
            files.push(super::File {
                name: name.into(),
                mime,
                bytes,
            });
        }
        Ok(files)
    }
}

impl Upload {
    pub fn modules(&mut self, entry: &Path) -> Result<()> {
        self.modules = graph::load(entry)?;
        self.metadata["main_module"] = json!(self.modules[0].name);
        Ok(())
    }

    pub fn assets(&mut self, dir: &Path, mut options: Value) -> Result<()> {
        let mut pending = vec![dir.to_owned()];
        while let Some(folder) = pending.pop() {
            for item in
                fs::read_dir(&folder).with_context(|| format!("Reading {}", folder.display()))?
            {
                let item = item?;
                let path = item.path();
                let name = path
                    .strip_prefix(dir)?
                    .to_str()
                    .context("Expected UTF-8 asset path")?;
                let leaf = item.file_name();
                let leaf = leaf.to_str().context("Expected UTF-8 asset name")?;
                let ty = item.file_type()?;
                if matches!(name, "_headers" | "_redirects") {
                    ensure!(
                        ty.is_file() && item.metadata()?.len() <= 25 * 1024 * 1024,
                        "Expected regular rule file up to 25 MiB: {name}"
                    );
                    options[name] = Value::String(
                        fs::read_to_string(&path)
                            .with_context(|| format!("Reading UTF-8 {name}"))?,
                    );
                    continue;
                }
                ensure!(
                    !matches!(
                        leaf,
                        ".assetsignore" | "_headers" | "_redirects" | "_worker.js"
                    ) && !leaf.starts_with('.'),
                    "Unsupported asset or control file {name}"
                );
                if ty.is_dir() {
                    pending.push(path);
                    continue;
                }
                ensure!(
                    ty.is_file() && item.metadata()?.len() <= 25 * 1024 * 1024,
                    "Expected regular asset up to 25 MiB: {name}"
                );
                let ext = path.extension().and_then(|s| s.to_str()).unwrap_or("");
                let mime = match ext {
                    "html" | "htm" => "text/html; charset=utf-8",
                    "css" => "text/css; charset=utf-8",
                    "js" | "mjs" => "text/javascript; charset=utf-8",
                    "txt" => "text/plain; charset=utf-8",
                    "json" => "application/json",
                    "svg" => "image/svg+xml",
                    "png" => "image/png",
                    "jpg" | "jpeg" => "image/jpeg",
                    "gif" => "image/gif",
                    "webp" => "image/webp",
                    "ico" => "image/x-icon",
                    "woff2" => "font/woff2",
                    "wasm" => "application/wasm",
                    _ => "application/octet-stream",
                };
                let bytes = fs::read(&path)?;
                let encoded = STANDARD.encode(&bytes);
                let hash = blake3::prefix([encoded.as_str(), ext].concat().as_bytes());
                self.manifest
                    .insert(format!("/{name}"), json!({"hash":hash,"size":bytes.len()}));
                self.assets.entry(hash.clone()).or_insert(File {
                    name: hash,
                    mime,
                    bytes: encoded.into_bytes(),
                });
            }
        }
        ensure!(!self.manifest.is_empty(), "Empty assets directory");
        self.options = Some(options);
        Ok(())
    }

    fn register(&self, api: &Api, script: &str) -> Result<Value> {
        let session = api.json(
            Method::POST,
            &format!("{script}/assets-upload-session"),
            &json!({"manifest":self.manifest}),
        )?;
        let token = session["jwt"].as_str().context("Missing asset JWT")?;
        let mut completion = session["jwt"].clone();
        for bucket in session["buckets"]
            .as_array()
            .context("Missing asset buckets")?
        {
            let mut form = Form::new();
            for key in bucket.as_array().context("Invalid asset bucket")? {
                let file = self
                    .assets
                    .get(key.as_str().context("Invalid asset hash")?)
                    .context("Unexpected asset hash")?;
                form.add(&file.name, file.mime, &file.bytes)?;
            }
            let result = api.multipart(
                Method::POST,
                "workers/assets/upload?base64=true",
                form,
                Some(token),
            )?;
            completion = result["jwt"].clone();
        }
        ensure!(completion.is_string(), "Asset upload incomplete");
        Ok(json!({"jwt":completion,"config":self.options}))
    }

    fn assets_match(&self, version: &Value) -> bool {
        let Some(mut config) = self.options.clone() else {
            return version.get("assets").is_none();
        };
        // The version API returns the rule files as text modules.
        for rule in ["_headers", "_redirects"] {
            config.as_object_mut().unwrap().remove(rule);
        }
        version["assets"]["config"] == config
            && version["asset_manifest"].as_object().is_some_and(|stored| {
                stored.len() == self.manifest.len()
                    && self
                        .manifest
                        .iter()
                        .all(|(path, file)| stored.get(path) == Some(file))
            })
    }

    pub fn deploy(mut self, api: &Api, script: &str, active: Option<Value>) -> Result<()> {
        let mut hash = Sha256::new();
        hash.update(serde_json::to_vec(&(
            &self.metadata,
            &self.options,
            &self.manifest,
        ))?);
        for file in &self.modules {
            hash.update(serde_json::to_vec(&(&file.name, file.mime))?);
            hash.update(Sha256::digest(&file.bytes));
        }
        let message = format!("tinyflare-provision {}", hex::encode(hash.finalize()));
        if let Some(mut version) = active {
            // Secrets are managed independently and retained by script PUT.
            if let Some(bindings) = version["bindings"].as_array_mut() {
                bindings
                    .retain(|b| !matches!(b["type"].as_str(), Some("secret_text" | "secret_key")));
            }
            // Content PUT and JSON PATCH can retain the original annotation.
            // Compare the active files and routing options as well.
            let rules = ["_headers", "_redirects"].into_iter().filter_map(|name| {
                let text = self.options.as_ref()?[name].as_str()?;
                Some((name, "text/plain", text.as_bytes()))
            });
            let modules = self
                .modules
                .iter()
                .map(|f| (f.name.as_str(), f.mime, f.bytes.as_slice()))
                .chain(rules);
            let matches = version["modules"].as_array().is_some_and(|files| {
                let mut stored = files.iter();
                for (name, mime, bytes) in modules {
                    let Some(file) = stored.next() else {
                        return false;
                    };
                    if file["name"] != name
                        || file["content_type"] != mime
                        || file["content_base64"] != STANDARD.encode(bytes)
                    {
                        return false;
                    }
                }
                stored.next().is_none()
            });
            // A secret change clears the message. An absent digest is fine
            // when the declared deployment itself still matches.
            if matches
                && version["annotations"]
                    .get("workers/message")
                    .is_none_or(|m| m == &message)
                && self.assets_match(&version)
                && self
                    .metadata
                    .as_object()
                    .unwrap()
                    .iter()
                    .all(|(k, v)| version.get(k) == Some(v))
            {
                return Ok(());
            }
        }
        self.metadata["annotations"] = json!({"workers/message":message});
        if self.options.is_some() {
            self.metadata["assets"] = self.register(api, script)?;
        }
        let mut form = Form::new();
        form.add(
            "metadata",
            "application/json",
            &serde_json::to_vec(&self.metadata)?,
        )?;
        for file in self.modules {
            form.add(&file.name, file.mime, &file.bytes)?;
        }
        api.multipart(Method::PUT, script, form, None)?;
        Ok(())
    }
}
