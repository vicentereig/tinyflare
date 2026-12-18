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

## Run an incident triage agent

Should the agent check the latest deployment or keep monitoring? After building both binaries above, run this integration test with Python 3.9+. It starts its own temporary server and deploys a [Worker](tests/fixtures/triage/worker.mjs) using [Wrangler JSONC](tests/fixtures/triage/wrangler.jsonc). A deterministic rule stands in for a model, so you can test the whole path offline.

```sh
python3 -B tests/agent_harness.py
```

1. **Stream incidents.** The [Python harness](tests/agent_harness.py) publishes two latency readings to K2, leases them through a subscription and posts each to the Worker.
2. **Queue the work.** The Worker returns HTTP 202 after enqueueing each job. Its queue handler calls `plan()`. Above 500 ms it reads the latest deployment from R2. Otherwise it keeps monitoring.
3. **Check the decisions.** The handler saves each report in R2 and sends a trace to a Basin Pipeline. The harness advances the test clock to flush the Iceberg table, compares the SQL rows with the reports and acknowledges the K2 batch.

You should see one line per run, with the run ID, selected tool and revision.

```text
a inspect_deploy v42
b monitor none
```

To adapt this to your agent, replace `plan()` with your tool selector. Keep the run ID stable across retries. K2 and Queues can redeliver, so deduplicate trace events and guard any tool that changes external state.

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
