# Tinyflare — Run your Cloudflare stack locally.

Workers, R2, Queues and streaming infrastructure in a single local development environment. Built with Rust. Powered by workerd. No Node.js required.

Run a Worker on your laptop, write an object to R2, and follow its notification through a queue. Restart the server to check that pending deliveries survive. Tinyflare stores state in local SQLite files, so your integration tests can start from an empty directory or restore a snapshot.

Tinyflare 0.2 is an independent project. It implements a [subset of Cloudflare APIs](docs/README.md). Local tests do not establish hosted parity.

## Serve your first page

On macOS or Linux, install Rust 1.95 and a C compiler. You'll also need curl, tar and either sha512sum or shasum. Run these commands from the repository root.

```sh
./install-workerd.sh
cargo build --locked --bins
./target/debug/tinyflare --observe
```

The installer downloads a pinned workerd archive, verifies its SHA-512 digest and extracts the binary into `.bin/`. If you already have workerd, set `WORKERD_BIN` to its absolute path and skip the installer.

Leave the server running. In a second terminal at the repository root, deploy the [integration test site](tests/fixtures/hello) and fetch its page.

```sh
url=$(./target/debug/tinyflare-provision apply \
  --config tests/fixtures/hello/wrangler.jsonc \
  --origin http://127.0.0.1:8787)
curl -fsS "$url"
```

Look for **Hello from Tinyflare**. Open [the page](http://127.0.0.1:8787/cdn-cgi/local/workers/hello/) and [the activity dashboard](http://127.0.0.1:8787/cdn-cgi/local/observe). The root URL belongs to a separate Worker and returns 404 until you populate its bucket.

Stop the server with Ctrl+C. Start it again with the same command and refresh the page. The deployment persists in `.state/`.

## Run an agent harness on Tinyflare

Suppose an on-call agent gets a latency alert. Its [JavaScript Worker](tests/fixtures/triage/worker.mjs) queues the alert with `env.JOBS.send()` and returns HTTP 202. The queue handler runs the harness. Each message selects a tool, saves the result and emits a trace before acknowledgement.

```js
function plan(latencyMs) {
  return latencyMs > 500 ? "inspect_deploy" : "monitor";
}

export default {
  // HTTP handler omitted
  async queue(batch, env) {
    for (const message of batch.messages) {
      const { run_id, latency_ms } = message.body;
      const tool = plan(latency_ms);
      const deploy = tool === "inspect_deploy" ? await env.REPORTS.get("deploy.json") : null;
      const decision = { run_id, tool, revision: deploy ? (await deploy.json()).revision : "none" };
      await env.REPORTS.put("runs/" + run_id, JSON.stringify(decision));
      await env.TRACE.send([decision]);
      message.ack();
    }
  }
};
```

For offline testing, `plan()` selects a deployment lookup above 500 ms and monitoring otherwise. Replace it with your tool selector. R2 holds the latest report for each run. A [Basin Pipeline](tests/fixtures/triage/resources.jsonc) streams the decisions into JSON files under `traces/` in R2.

With the quickstart server running, deploy the [bindings](tests/fixtures/triage/wrangler.jsonc) and pipeline from a second terminal.

```sh
project=tests/fixtures/triage
agent=$(./target/debug/tinyflare-provision apply \
  --origin http://127.0.0.1:8787 \
  --config "$project/wrangler.jsonc" --resources "$project/resources.jsonc")
```

Seed a deployment, submit an alert and poll for the report.

```sh
curl -fsS -X PUT "$agent" -d '{"revision":"v42"}'
curl -fsS "$agent" -d '{"run_id":"demo","latency_ms":850}'
curl -fs --retry 5 --retry-all-errors --retry-delay 1 "${agent}?id=demo"
# {"run_id":"demo","tool":"inspect_deploy","revision":"v42"}
```

Try 120 ms with a fresh run ID to see `monitor`. Open [Local activity](http://127.0.0.1:8787/cdn-cgi/local/observe) to follow the calls. Queue retries can repeat tool calls and trace events, so use the run ID to deduplicate side effects.

## Bring your own project

- [Provision a Worker](docs/provision.md) from Wrangler JSONC, built JavaScript and static assets. Run `tinyflare-provision flags` before startup to find any extra bucket arguments.
- [Configure the runtime](docs/cli.md) with bindings, scheduled events, queue consumers and a separate state directory per test.
- [Inspect service calls](docs/observability.md) or export traces and metrics to a local OTLP collector.

Use trusted code and dummy credentials. Tinyflare listens on loopback, trusts local processes and stores Worker secrets unencrypted. Keep your state directory private.

## Test offline

The first run downloads Rust test dependencies. With those dependencies and workerd cached, repeat the suite offline.

```sh
cargo test --locked
cargo test --locked --offline
```

The [provisioning tests](tests/provision.rs) deploy the page above, reapply it unchanged and check that editing the page creates one new deployment. A [cross-service test](tests/features/catalog.rs) follows a signed R2 copy through a queue and a Worker into Iceberg, restarts the server twice and checks the result with SQL before acknowledging a K2 message.

For a larger integration run, execute `python3 -B tests/replay_capture.py` after building both binaries. It generates 11,508 records and checks every row after delivery, restart and SQL pagination.

## License

Tinyflare is available under the [MIT License](LICENSE).
