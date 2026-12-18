//! Only a child-owned numeric loopback socket. No fixture or environment endpoints.
use super::scenario::{Body, Step};
use anyhow::{Context, Result, ensure};
use reqwest::{blocking::Client, redirect::Policy};
use serde_json::{Value, json};
use std::io::{BufRead, BufReader, Read};
use std::os::unix::process::CommandExt;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::sync::mpsc;
use std::thread;
use std::time::Duration;

const TIMEOUT: Duration = Duration::from_secs(20);
pub const EPOCH: u64 = 1_800_000_000_000;

pub struct Server {
    child: Child,
    port: u16,
    client: Client,
}

impl Drop for Server {
    fn drop(&mut self) {
        let pid = self.child.id().to_string();
        let _ = Command::new("kill").args(["-TERM", &pid]).status();
        for _ in 0..200 {
            if matches!(self.child.try_wait(), Ok(Some(_))) {
                return;
            }
            thread::sleep(Duration::from_millis(10));
        }
        let _ = Command::new("sh")
            .args(["-c", r#"kill -KILL "-$1""#, "stop", &pid])
            .status();
        let _ = self.child.wait();
    }
}

fn port(line: &str) -> Option<u16> {
    let n: u16 = line
        .strip_prefix("Worker http://127.0.0.1:")?
        .parse()
        .ok()?;
    (n != 0).then_some(n)
}

impl Server {
    pub fn start(dir: &Path) -> Result<Self> {
        let client = Client::builder()
            .no_proxy()
            .redirect(Policy::none())
            .timeout(TIMEOUT)
            .build()?;
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_tinyflare"));
        cmd.current_dir(dir)
            .env_clear()
            .env("TMPDIR", dir)
            .args(["--state", "state", "--port", "0", "--test-clock"])
            .process_group(0)
            .stdout(Stdio::piped());
        if let Some(bin) = std::env::var_os("WORKERD_BIN") {
            cmd.arg("--workerd").arg(std::fs::canonicalize(bin)?);
        }
        let mut server = Server {
            client,
            child: cmd.spawn()?,
            port: 0,
        };
        let stdout = server.child.stdout.take().unwrap();
        let (tx, rx) = mpsc::channel();
        thread::spawn(move || {
            for line in BufReader::new(stdout).lines().map_while(Result::ok) {
                if let Some(n) = port(&line) {
                    let _ = tx.send(n);
                }
            }
        });
        server.port = rx.recv_timeout(TIMEOUT).context("Tinyflare readiness")?;
        Ok(server)
    }

    pub fn send(&self, step: &Step, path: &str, body: Body) -> Result<Value> {
        let origin = format!("http://127.0.0.1:{}", self.port);
        ensure!(
            path.starts_with('/') && !path.starts_with("//"),
            "invalid route"
        );
        let url = reqwest::Url::parse(&format!("{origin}{path}"))?;
        ensure!(
            url.origin().ascii_serialization() == origin && url.path() == path,
            "off-origin request"
        );
        let mut request = self
            .client
            .request(step.method.clone(), url)
            .header("x-test-time", EPOCH + step.offset);
        if step.auth {
            request = request.bearer_auth("tinyflare-local");
        }
        let request = match body {
            Body::None => request,
            Body::Json(value) => request.json(&value),
            Body::Bytes(mime, bytes) => request.header("content-type", mime).body(bytes),
        };
        let response = request.send().map_err(|e| e.without_url())?;
        let status = response.status().as_u16();
        let header = |key| {
            response
                .headers()
                .get(key)
                .and_then(|v| v.to_str().ok())
                .map(str::to_owned)
        };
        let headers = json!({"content-type":header("content-type"),"etag":header("etag"),"location":header("location")});
        let mut bytes = vec![];
        response.take(1_048_577).read_to_end(&mut bytes)?;
        ensure!(bytes.len() <= 1_048_576, "response too large");
        let value: Value = serde_json::from_slice(&bytes)
            .unwrap_or_else(|_| Value::String(String::from_utf8_lossy(&bytes).into_owned()));
        Ok(json!({"status":status, "headers":headers, "body":value}))
    }
}

#[test]
fn rejects_alternate_origins() {
    assert_eq!(port("Worker http://127.0.0.1:1234"), Some(1234));
    for origin in [
        "127.0.0.1:0",
        "127.0.0.1:80@other",
        "localhost:80",
        "10.0.0.1:1234",
        "127.0.0.1:80/",
    ] {
        assert!(port(&format!("Worker http://{origin}")).is_none());
    }
}
