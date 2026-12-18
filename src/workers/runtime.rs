use super::*;
use base64::{Engine, engine::general_purpose::STANDARD};
use deployed::Graph;
use std::{
    fs,
    io::{BufRead, BufReader, Read},
    process::{Child, Command, Stdio},
    sync::mpsc,
    thread,
    time::Duration,
};

pub(crate) struct Runtime {
    child: Child,
    pub port: u16,
    pub token: String,
    pub tasks: Vec<tokio::task::JoinHandle<()>>,
}

impl Drop for Runtime {
    fn drop(&mut self) {
        for task in &self.tasks {
            task.abort();
        }
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn crypto_key(dir: &Path, index: &str, name: &str, b: &Value) -> Result<String> {
    let format = b["format"].as_str().ok_or_else(invalid)?;
    let key = match format {
        "jwk" if b["key_jwk"].is_object() => b["key_jwk"].to_string().into_bytes(),
        "raw" | "pkcs8" | "spki" => {
            let encoded = b["key_base64"].as_str().ok_or_else(invalid)?;
            let bytes = STANDARD.decode(encoded).map_err(|_| invalid())?;
            if format == "raw" {
                bytes
            } else {
                let kind = if format == "pkcs8" {
                    "PRIVATE"
                } else {
                    "PUBLIC"
                };
                format!("-----BEGIN {kind} KEY-----\n{encoded}\n-----END {kind} KEY-----\n")
                    .into_bytes()
            }
        }
        _ => return Err(invalid()),
    };
    if !b["algorithm"].is_object() {
        return Err(invalid());
    }
    let usages = b["usages"]
        .as_array()
        .ok_or_else(invalid)?
        .iter()
        .map(|s| {
            s.as_str()
                .filter(|s| {
                    matches!(
                        *s,
                        "encrypt"
                            | "decrypt"
                            | "sign"
                            | "verify"
                            | "deriveKey"
                            | "deriveBits"
                            | "wrapKey"
                            | "unwrapKey"
                    )
                })
                .ok_or_else(invalid)
        })
        .collect::<Result<Vec<_>>>()?;
    fs::write(dir.join(format!("key{index}")), key)?;
    fs::write(
        dir.join(format!("algorithm{index}")),
        b["algorithm"].to_string(),
    )?;
    Ok(format!(
        r#"(name="{name}",cryptoKey=({format}=embed "key{index}",algorithm=(json=embed "algorithm{index}"),extractable=false,usages=[{}]))"#,
        usages.join(",")
    ))
}

type Endpoints = BTreeMap<(usize, usize), String>;

fn worker_config(
    dir: &Path,
    graph: &Graph,
    worker: usize,
    endpoints: &Endpoints,
) -> Result<String> {
    let v = &graph.workers[worker];
    let date = v.config["compatibility_date"]
        .as_str()
        .ok_or_else(invalid)?;
    if date.len() != 10 || chrono::NaiveDate::parse_from_str(date, "%Y-%m-%d").is_err() {
        return Err(invalid());
    }
    let mut flags = Vec::new();
    for flag in v.config["compatibility_flags"]
        .as_array()
        .ok_or_else(invalid)?
    {
        let flag = flag
            .as_str()
            .filter(|s| upload::safe_name(s))
            .ok_or_else(invalid)?;
        flags.push(format!("\"{flag}\""));
    }
    let mut modules = vec![];
    if graph.checks.contains(&(worker, None))
        && let Some(entry) = v.config["main_module"].as_str()
    {
        // A service with no entrypoint can start even without a default
        // export. Make the ES linker require it during validation only.
        // '@' cannot occur in an uploaded module name.
        modules.push(format!(
            r#"(name="@tinyflare-check.mjs",esModule="export {{default}} from './{entry}'; export * from './{entry}';")"#
        ));
    }
    for (i, file) in v.files.iter().enumerate() {
        let mut kind = file.kind()?;
        if kind == "sourceMap" {
            continue;
        }
        if i == 0 {
            kind = "esModule"
        }
        // Only generated numbers ever become filesystem paths. Names and flags
        // are restricted to safe ASCII, arbitrary values are separate files.
        fs::write(dir.join(format!("module{worker}-{i}")), file.bytes()?)?;
        modules.push(format!(
            r#"(name="{}",{kind}=embed "module{worker}-{i}")"#,
            file.name
        ));
    }
    let source = if v.config.get("main_module").is_some() {
        format!("modules=[{}]", modules.join(","))
    } else {
        format!(r#"serviceWorkerScript=embed "module{worker}-0""#)
    };
    let mut services = String::new();
    let mut bindings = vec![];
    for (i, b) in v.bindings().iter().enumerate() {
        let name = b["name"]
            .as_str()
            .filter(|s| upload::safe_name(s))
            .ok_or_else(invalid)?;
        let index = format!("{worker}-{i}");
        let (kind, value) = match b["type"].as_str() {
            Some("service") => {
                let (target, ep) = upload::service(b)?;
                let target = graph.targets.get(target).ok_or_else(invalid)?;
                let ep = ep
                    .map(|s| format!(r#",entrypoint="{s}""#))
                    .unwrap_or_default();
                bindings.push(format!(
                    r#"(name="{name}",service=(name="worker-{target}"{ep}))"#
                ));
                continue;
            }
            Some(kind @ ("r2_bucket" | "queue" | "pipelines" | "pipeline" | "assets")) => {
                let key = deployed::resource_name(b)?;
                if kind == "assets" && v.config.get("assets").is_none() {
                    return Err(invalid());
                }
                if key.is_empty() {
                    return Err(invalid());
                }
                // Validation only starts the module graph. No binding port is opened then.
                let address = endpoints
                    .get(&(worker, i))
                    .map(String::as_str)
                    .unwrap_or("127.0.0.1:1");
                services.push_str(&format!(
                    r#"(name="resource-{index}",external=(address="{address}",http=())),"#
                ));
                let binding = match kind {
                    "r2_bucket" => format!(r#"r2Bucket="resource-{index}""#),
                    "queue" => format!(r#"queue="resource-{index}""#),
                    "assets" => format!(r#"service="resource-{index}""#),
                    _ => {
                        services.push_str(&format!(r#"(name="pipe-{index}",worker=(compatibilityDate="2026-12-01",globalOutbound="deny",modules=[(name="pipeline.mjs",esModule=embed "pipeline.mjs")],bindings=[(name="INGEST",service="resource-{index}")])),"#));
                        format!(r#"service="pipe-{index}""#)
                    }
                };
                bindings.push(format!(r#"(name="{name}",{binding})"#));
                continue;
            }
            Some("secret_key") => {
                bindings.push(crypto_key(dir, &index, name, b)?);
                continue;
            }
            Some("plain_text" | "secret_text") => {
                ("text", b["text"].as_str().ok_or_else(invalid)?.to_string())
            }
            Some("json") => ("json", b.get("json").ok_or_else(invalid)?.to_string()),
            Some("version_metadata") => (
                "json",
                json!({
                    "id":v.id,
                    "tag":v.config["annotations"]["workers/tag"].as_str().unwrap_or(""),
                    "timestamp":v.created
                })
                .to_string(),
            ),
            _ => return Err(unsupported()),
        };
        fs::write(dir.join(format!("binding{index}")), value)?;
        bindings.push(format!(r#"(name="{name}",{kind}=embed "binding{index}")"#));
    }
    Ok(format!(
        r#"{services}(name="worker-{worker}",worker=(compatibilityDate="{date}",compatibilityFlags=[{}],
   globalOutbound="deny",{source},bindings=[{}]))"#,
        flags.join(","),
        bindings.join(",")
    ))
}

fn config(dir: &Path, graph: &Graph, endpoints: &Endpoints, token: &str) -> Result<String> {
    fs::write(dir.join("gateway.mjs"), include_bytes!("../../gateway.mjs"))?;
    fs::write(
        dir.join("pipeline.mjs"),
        include_bytes!("../../pipeline.mjs"),
    )?;
    let mut services = Vec::new();
    for i in 0..graph.workers.len() {
        services.push(worker_config(dir, graph, i, endpoints)?);
    }
    let mut checks = String::new();
    for (i, (worker, ep)) in graph.checks.iter().enumerate() {
        let Some(ep) = ep else { continue };
        checks.push_str(&format!(
            r#",(name="CHECK{i}",service=(name="worker-{worker}",entrypoint="{ep}"))"#
        ));
    }
    Ok(format!(
        r#"using W = import "/workerd/workerd.capnp";
const config :W.Config = (
 sockets=[(name="http",address="127.0.0.1:0",http=(),service="gateway")],
 services=[
  (name="gateway",worker=(compatibilityFlags=["service_binding_extra_handlers"],compatibilityDate="2026-12-01",globalOutbound="deny",
   modules=[(name="gateway.mjs",esModule=embed "gateway.mjs")],bindings=[(name="DELIVERY_KEY",text="{token}"),(name="APP",service="worker-0"){checks}])) ,
  (name="deny",worker=(compatibilityDate="2026-12-01",globalOutbound="deny",
   modules=[(name="deny.js",esModule="export default {{fetch(){{return new Response(null,{{status:403}})}}}};")])),
  {}
 ]);
"#,
        services.join(",")
    ))
}

impl Runtime {
    pub(super) fn launch(bin: &Path, graph: &Graph, endpoints: &Endpoints) -> Result<Self> {
        let token = Uuid::new_v4().simple().to_string();
        let dir = tempfile::Builder::new()
            .permissions(private_permissions())
            .tempdir()?;
        let path = dir.path().join("worker.capnp");
        fs::write(&path, config(dir.path(), graph, endpoints, &token)?)?;
        let child = Command::new(bin)
            .env_clear()
            .args(["serve", "--experimental", "--control-fd=1"])
            .arg(path)
            .stdin(Stdio::null())
            .stdout(Stdio::piped())
            // Workerd diagnostics and user console output may include secrets.
            .stderr(Stdio::null())
            .spawn()?;
        let mut runtime = Self {
            child,
            token,
            tasks: vec![],
            port: 0,
        };
        let stdout = runtime.child.stdout.take().unwrap();
        let (tx, rx) = mpsc::channel();
        thread::spawn(move || {
            let mut line = String::new();
            if BufReader::new(stdout.take(4096))
                .read_line(&mut line)
                .is_ok()
            {
                let _ = tx.send(line);
            }
        });
        let line = rx
            .recv_timeout(Duration::from_secs(4))
            .map_err(|_| reject(400, 10021, "Worker startup failed or timed out"))?;
        runtime.port = serde_json::from_str::<Value>(&line)
            .ok()
            .and_then(|v| v["port"].as_u64())
            .and_then(|p| u16::try_from(p).ok())
            .filter(|p| *p > 0)
            .ok_or_else(|| reject(400, 10021, "Worker failed validation"))?;
        Ok(runtime)
    }

    pub fn alive(&mut self) -> bool {
        matches!(self.child.try_wait(), Ok(None))
    }
}

fn private_permissions() -> fs::Permissions {
    use std::os::unix::fs::PermissionsExt;
    fs::Permissions::from_mode(0o700)
}
