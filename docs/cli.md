# Tinyflare CLI

Run these commands from the repository root. See the [quickstart](../README.md) for installation.

## Configuration

Pass flags after `cargo run --locked --` or to the compiled binary. Paths resolve from the launch directory. Restart to pick up source changes.

| Flag | Behavior |
|---|---|
| `--worker <path>` | JavaScript ES module with a default Worker export. Bundle package dependencies ahead of time. |
| `--module <path>` | Explicit additional module under the entry directory. Static relative imports are discovered automatically. |
| `--r2 BINDING=bucket` | Add an R2 binding. Repeat for more buckets. The default `env.ARCHIVE` maps to `tinyflare`. |
| `--state <directory>` | Persist R2 and Basin together in r2.sqlite. Workers, Queues and K2 have separate SQLite files. Defaults to ignored .state/. Isolate parallel runs. |
| `--port <number>` | Loopback port. Pass 0 for an ephemeral port. |
| `--var NAME=value` | Add a text binding to the main Worker. |
| `--compatibility-date DATE`, `--compatibility-flag FLAG` | Configure workerd compatibility. Repeat the flag for multiple features. |
| `--cron EXPRESSION` | Invoke the main scheduled handler on matching UTC minutes. |
| `--queue NAME=queue` | Bind a producer to a local queue. |
| `--consumer QUEUE[:BATCH_SIZE[:MAX_RETRIES[:DLQ[:RETRY_DELAY_SECONDS]]]]` | Deliver batches to the main Worker's queue handler. |
| `--pipeline NAME=stream` | Bind the main Worker to a provisioned stream. |
| `--test-clock` | Suspend background jobs and enable persisted time and failure controls. |
| `--capture` | Enable the local Basin diagnostic endpoint. |
| `--workerd <path>` | Override the standalone executable. |

The manual scheduled event endpoint is GET `/cdn-cgi/local/scheduled?format=json`. It accepts a URL-encoded cron expression in `cron` and epoch milliseconds in `time`. This uses workerd’s experimental service binding handlers. K2 and Basin reserve `/k2/` and `/basin/`. See the [API matrix](README.md) for client settings.

## Workers, Queues and Basin

Use the loopback origin with bearer token `tinyflare-local` for local management. The [Worker tests](../tests/features/workers.rs) exercise uploads, versions and execution. CLI flags configure the main Worker independently of uploaded scripts. See [Worker API coverage](workers.md). Use dummy secrets only. Uploaded versions keep secrets unencrypted in owner-only SQLite storage.

See the [Queues contract](queues.md), [Pipeline routes](pipelines.md) and [Catalog and SQL limits](catalog.md). The [Queues suite](../tests/features/queues.rs) covers management and HTTP consumers under `/client/v4/accounts/local/queues`. Configure automatic Worker delivery with `--consumer`. The [binding tests](../tests/features/bridge.rs) exercise partial retries, delayed messages, dead letters and delivery through a Worker into a Pipeline.

Provision streams, sinks and SQL pipelines under `/client/v4/accounts/local/pipelines/v1`. Send records via `/basin/streams/{id}` or the Worker binding. The background loop checks for due rolls every second. Check the resulting objects through S3 or query committed Catalog tables. The separate `--capture` endpoint at `/basin/events` only archives raw requests.

[Basin Catalog](catalog.md) supports Iceberg v2 reads and writes, pagination, table-scoped S3 credentials and scheduled maintenance. [Basin SQL](sql.md) queries committed snapshots, including set operations, inline windows and `QUALIFY`. SQLite types and conversions can differ from hosted execution.

## Time, faults and recovery

With `--test-clock`, use an authenticated PUT to `/cdn-cgi/local/clock` with integer `time_ms` to freeze time across restart and nested bindings. Changing the clock alone runs no jobs. POST to `/cdn-cgi/local/queues/dispatch`, `/cdn-cgi/local/pipelines/flush` or `/cdn-cgi/local/cron/tick` to run a pass. `X-Test-Time` is a single-request override on supported services. JavaScript timers and telemetry use real time.

See [recovery tests and fault headers](recovery.md) for before-commit failures, lost replies and lost acknowledgements. Stop the instance before running `tinyflare --state SOURCE snapshot SNAPSHOT`. Use `tinyflare restore SNAPSHOT DESTINATION` with a fresh destination. Reapply startup flags and external Worker files. Snapshots contain private local data.

## K2 event streams

The [Rust K2 service](../src/k2.rs) accepts HTTP POST requests under `/k2/<stream>/`. Use the local bearer token `tinyflare-local`. Each stream has independent subscriptions and at-least-once delivery. Acknowledge only after committing consumer state. A retry of a successful produce can append duplicates. Produce accepts gzip and checks the 5,000,000-byte limit on both compressed and expanded bodies.

Use the [K2 management and data API](tinyflare-contract.md) to create and configure streams under `/client/v4/accounts/local/k2/streams`, inspect subscription lag and manage subscriptions. Set `http.enabled` explicitly when creating a managed stream for HTTP production. On-demand aliases such as `/k2/events` remain available. Retention defaults to seven days. The configuration, producer and consumer token scopes are independent. Worker input settings persist, but Worker production is unavailable. The older workerd prototype's `streams/` data stays separate.

## Storage and isolation

Use path-style S3 with SigV4, region `auto`, access key `tinyflare-dev`, secret `local-test-only` and the printed endpoint ending in `/cdn-cgi/local/r2/s3`. Both [S3](../src/s3.rs) and [Worker R2](../src/binding.rs) use a shared SQLite connection. The [integration tests](../tests/contracts.rs) race competing conditional writes across both interfaces and verify the winning bytes after restart.

For scoped sessions POST to `/client/v4/accounts/local/r2/temp-access-credentials` on the same origin. See [R2 credentials and checksums](r2.md). Temporary credentials are bound to the host and port. Configure [bucket notifications](queues.md#r2-event-notifications) to publish committed puts, copies, multipart completions and deletions. Queue access or dispatch transfers pending events. A host crash during the transfer between SQLite files can interrupt it.

Use trusted modules and development data only. The main listener and internal binding services are loopback-only. Internal ports trust local processes. Worker outbound fetch returns 403. Main Worker responses stream. Main Worker requests stream as well. Management and storage routes buffer requests with a 64 MiB ceiling and smaller service-specific limits. The [R2 implementation](r2.md) supports multipart uploads, presigned URLs, copy, signature freshness and signed chunks. Multipart completion buffers up to 512 MiB. Tinyflare stores data independently of Miniflare and does not import old Miniflare profiles.

## Docker

Build from the repository root. The [CI build](ci.md) pins base images and disables networking for the release tests after fetching dependencies. The final image runs as UID 65534 with a writable `/data`. Its entrypoint is `tinyflare`. Run `tinyflare-provision` with `docker exec` in the same container so it can reach the loopback origin. Mount persistent storage at `/data` when needed.

```sh
scratch=$(mktemp -d)
docker buildx build --load --iidfile "$scratch/image" .
bash tests/ci/image.sh "$(cat "$scratch/image")"
```

The [image probe](../tests/ci/image.sh) starts an isolated container with networking disabled, provisions a Worker, writes an R2 edition, restarts the container and reads the same bytes from both Workers without reapplying.
