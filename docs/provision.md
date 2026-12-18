# Provision Tinyflare from Wrangler JSONC

The [Rust companion](../src/bin/tinyflare-provision.rs) reads one [Wrangler configuration](https://developers.cloudflare.com/workers/wrangler/configuration/) and deploys a Worker to a running loopback Tinyflare instance. It uses standalone workerd through the local server. No Wrangler installation, Node.js, cloud credentials or hosted account is needed.

## Deploy the static asset fixture

From the repository root, install standalone workerd as described in the [setup guide](../README.md). With Rust dependencies cached, run these commands in a POSIX shell.

```sh
cargo build --offline --locked --bins
flags=$(target/debug/tinyflare-provision flags --config tests/fixtures/hello/wrangler.jsonc) &&
  target/debug/tinyflare --state "$(mktemp -d)" --port 0 $flags
```

The [hello configuration](../tests/fixtures/hello/wrangler.jsonc) serves [public/index.html](../tests/fixtures/hello/public/index.html) without a Worker script, so its flag list is empty. For other projects, `flags` emits one space-separated `--r2 TINYFLARE_R2_N=bucket` pair per extra bucket. Names are validated before printing. These are startup bindings on the main Worker. Uploaded Workers receive the names from their own configurations. The server already includes `tinyflare`. Preserve the same state directory and bucket set across restarts. When running several Workers together, include the union of their bucket names at startup, with a unique flag binding name per bucket.

In a second terminal in the repository root, set `ORIGIN` to the URL printed after `Worker` by that server. Run the following command twice.

```sh
target/debug/tinyflare-provision apply --config tests/fixtures/hello/wrangler.jsonc --origin "$ORIGIN"
```

Open the returned URL under `/cdn-cgi/local/workers/hello/`. The main Worker at the origin root stays separate. Only `http://127.0.0.1:PORT` is accepted. Proxies and redirects are disabled. The companion uses Tinyflare's fixed local management token and account `local`. Use trusted source files and development data. Worker variables persist in cleartext.

## Supported inputs

`--config` defaults to `wrangler.jsonc`. Both input files accept UTF-8 JSON with line comments, block comments and trailing commas. Worker and asset paths resolve against the configuration directory. Unknown configuration fields fail. The optional `$schema` string is never fetched.

| Setting | Behavior |
| --- | --- |
| `name`, `compatibility_date`, `compatibility_flags` | Name and date are required. Flags pass through to workerd. |
| `main` | A built JavaScript ES module ending in .js or .mjs. The [module loader](../src/provision/upload.rs) discovers static relative dependencies under its directory, including CommonJS, JSON, text, data and Wasm modules. Bundle package dependencies first. TypeScript compilation, build scripts and dynamic import discovery are outside this subset. |
| `assets` | Supply `directory`, with optional `binding`, `html_handling`, `not_found_handling` and boolean `run_worker_first`. Assets can stand alone or accompany `main`. The client reads root `_headers` and `_redirects` as UTF-8 version settings, excluding them from the manifest. It buffers files, rejects hidden entries, symbolic links within the directory and unsupported control files, and uses a small MIME type table. See [Direct Upload](https://developers.cloudflare.com/workers/static-assets/direct-upload/) and [local limits](assets.md). |
| `vars`, `version_metadata.binding` | Strings become plain text bindings. Other JSON values become JSON bindings. Version metadata identifies the running deployment. |
| `r2_buckets[]` | Each entry requires `binding` and `bucket_name`. Run `flags` before starting the server. |
| [Queues](https://developers.cloudflare.com/queues/configuration/configure-queues/) | `queues.producers[]` takes `binding` and `queue`. Each `queues.consumers[]` entry takes `queue` and optional `max_batch_size`, `max_batch_timeout` in seconds, `max_retries`, `retry_delay` and `dead_letter_queue`. The client creates missing queues including dead letters, converts batch timeout to milliseconds and updates a matching Worker consumer in place. |
| [Pipeline bindings](https://developers.cloudflare.com/basin-pipelines/streams/writing-to-streams/) | `pipelines[]` takes `binding` and `stream`. The old `pipeline` spelling also works. A 32-digit hexadecimal ID must already exist locally. As a local convenience other names create missing streams with default settings. A binding alone does not declare a sink or SQL. |
| [Service bindings](https://developers.cloudflare.com/workers/runtime-apis/bindings/service-bindings/rpc/) | `services[]` takes `binding`, `service` and optional `entrypoint`. Omit the entrypoint for the default export. Only `production` is supported for an explicit `environment`. Remote services are rejected. Apply the target Worker before its caller. For cycles, add the return binding after both Workers exist. |
| `triggers.crons` | When supplied, replace the schedule list. An empty list clears it. Omission leaves schedules unchanged. |

## Local pipeline declarations

Pass the same `--resources PATH` to both commands to declare [Basin resources](pipelines.md). This optional JSONC file is specific to Tinyflare. The [integration test](../tests/provision.rs) contains both input files and exercises the resulting delivery.

* `streams[]` supplies `name` and optionally a REST `schema` object.
* `sinks[]` supplies `name`, `bucket`, `path` and `interval_seconds` of at least 10. The companion generates startup flags for sink buckets, creates raw R2 JSON sinks and supplies disposable local placeholders required by the API.
* `pipelines[]` supplies `name` and `sql`. The server validates SQL after streams and sinks exist.

## Reapplying and verification

The client compares named resources before creating missing ones. It refuses to replace conflicting declarations, take over another consumer or overwrite an active traffic split. Changes use the [multipart script upload API](https://developers.cloudflare.com/workers/configuration/multipart-upload-metadata/) and create an immediate deployment. Removed resources and consumers are never pruned.

The companion reads the active version with `include=modules,asset_manifest`. The local `asset_manifest` extension returns the published paths, hashes and sizes without the upload token. Reapply compares these entries, routing options, module and rule bytes, declared bindings and compatibility settings. A JSON version patch can preserve the original version message, so a matching digest alone cannot skip a repair. A secret update can clear the message. Matching deployments still keep their version IDs in that case. The comparison excludes independently managed text and cryptographic secrets. [Regression tests](../tests/milestone_audit.rs) check both retained secrets and repair of changed ordinary bindings.

Requests commit separately. If a later API call fails, earlier changes can remain. Fix the issue and reapply. Use the same startup flags each time, since the client cannot inventory the running server's R2 buckets. The local service validates schema details, cron syntax, SQL, bindings and executable code. `flags` checks the input files without running those server validations.

Run `cargo test --offline --locked --test provision`. The suite starts standalone workerd under Tinyflare on ephemeral ports with fresh state. It covers restart with pending deliveries, object persistence, SQL output, cron, consumer changes and conflicts, assets, multi-Worker RPC, unsupported settings and origin restrictions. The request shapes follow the [pinned REST schema](https://github.com/cloudflare/api-schemas/blob/b616d12ded42680c940c8afeca241e359c3081eb/openapi.json), including the Worker metadata binding of type `pipelines` with field `pipeline`. The suite uses local fixtures. External Wrangler execution, hosted exchanges and full Wrangler configuration compatibility remain unverified.
