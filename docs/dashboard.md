# Tinyflare observability

From the repository root, start `cargo run --offline --locked -- --observe` and open [Local activity](http://127.0.0.1:8787/cdn-cgi/local/observe). For a different port, use the Dashboard URL printed at startup. The [single HTML file](../dashboard.html) loads no external resources. The browser polls [the local snapshot](http://127.0.0.1:8787/cdn-cgi/local/observe/data) every two seconds after the last response, with a five-second timeout.

**Pause** freezes the display and stops polling. Tinyflare keeps recording. If the server goes away, the page labels the last good reading and retries. A restart resets the in-memory history. **Resume** reads the latest snapshot. Keep the listener private. Anyone who can reach the dashboard can inspect process metrics and trace IDs.

## Read the instrument

- Pick 30 seconds, one minute or five minutes. The range ends at the server’s snapshot time and starts no earlier than process startup. Times use the browser’s local clock zone. Hover over the chart or use the slider and arrow keys to inspect a sample. End returns to the latest values. Each chart starts at zero and scales to its own peak. Missing gauge values display as dashes.
- Throughput divides the change in cumulative counts by elapsed sample seconds. The first visible interval can start before the window. The [sampler](../src/observe/sample.rs) keeps up to 300 readings roughly one second apart. No rate appears before the second reading. The newest request can appear in the log before the next sample.
- The [monitor](../src/observe.rs) counts completed HTTP requests and internal events. A single client request can cause several records. In flight counts active HTTP handlers. Errors include every status of 400 or above and failed events. The log shows status, timing and trace ID. Exception messages and stack traces are unavailable.
- The chart shows individual durations and the nearest-rank p95 of retained records in range. Tinyflare keeps only the newest 100 across all services. Service totals cover the process lifetime, with p50 and p95 over the last 256 durations per service. Byte counts use known body sizes and can miss streamed data.
- Select a service to filter the log. Status and trace filters apply only to the log. The URL remembers range, status and service. Trace fragments stay in the page.
- CPU is the percentage of one logical CPU used by Tinyflare and direct children. It can exceed 100%. Summed resident memory can count shared pages twice or miss transient peaks. When available, the Linux cgroup peak covers the whole group over its lifetime. State disk is logical file size, refreshed about every five samples. It excludes the OS image and unrelated application files.

## Offline verification

Run `cargo test --offline --locked --test contracts observe::` in the repository root for the [service contracts](../tests/features/observe.rs). With a local Chromium executable in `CHROMIUM`, run `rustdoc --edition 2024 --test docs/dashboard.md` there as well. This additional test starts the debug binary with standalone workerd, records a rejected write, checks the rendered request log and resource charts, then restarts against the same state and checks recovery. It uses curl on loopback and an isolated browser profile.

<details>
<summary>Executable dashboard integration test</summary>

```rust
use std::{
    env, fs,
    io::{BufRead, BufReader},
    path::Path,
    process::{Child, Command, Stdio},
};

struct Server(Child);
impl Drop for Server {
    fn drop(&mut self) {
        // Tinyflare handles SIGTERM and reaps standalone workerd before exit.
        let _ = Command::new("kill")
            .args(["-TERM", &self.0.id().to_string()])
            .status();
        let _ = self.0.wait();
    }
}

fn visit(state: &Path, send_error: bool) -> String {
    let mut server = Server(
        Command::new("target/debug/tinyflare")
            .args(["--port", "0", "--observe", "--state"])
            .arg(state)
            .stdout(Stdio::piped())
            .spawn()
            .unwrap(),
    );
    let mut lines = BufReader::new(server.0.stdout.take().unwrap()).lines();
    let line = lines.next().unwrap().unwrap();
    let origin = line.strip_prefix("Worker ").unwrap();
    assert!(origin.starts_with("http://127.0.0.1:"));
    if send_error {
        let response = Command::new("curl")
            .args([
                "-qsS",
                "--noproxy",
                "*",
                "-X",
                "POST",
                "-o",
                "/dev/null",
                "-w",
                "%{http_code}",
            ])
            .arg(format!("{origin}/k2/events/produce"))
            .output()
            .unwrap();
        assert_eq!(response.stdout, b"401");
    }
    let browser = Command::new(env::var_os("CHROMIUM").unwrap())
        .args([
            "--headless",
            "--disable-background-networking",
            "--no-first-run",
            "--virtual-time-budget=3000",
            "--dump-dom",
        ])
        .arg(format!(
            "--user-data-dir={}",
            state.with_extension("profile").display()
        ))
        .arg(format!("{origin}/cdn-cgi/local/observe?status=4"))
        .output()
        .unwrap();
    assert!(
        browser.status.success(),
        "{}",
        String::from_utf8_lossy(&browser.stderr)
    );
    String::from_utf8(browser.stdout).unwrap()
}

fn main() {
    let dir = env::temp_dir().join(format!("tinyflare-dashboard-{}", std::process::id()));
    fs::create_dir(&dir).unwrap();
    let state = dir.join("state");
    let before = visit(&state, true);
    let after = visit(&state, false);
    fs::remove_dir_all(&dir).unwrap();
    assert!(before.contains("1 of 1 in range"));
    assert!(before.contains(">401</td>"));
    assert!(before.contains("100% CPU equals one core."));
    assert!(!before.contains("Fly.io"));
    assert!(!before.contains("id=\"estimate\""));
    assert!(after.contains("0 of 0 in range"));
    assert!(!after.contains(">401</td>"));
    assert!(after.contains(">Live</span>"));
}
```

</details>
