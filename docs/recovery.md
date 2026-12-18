# Tinyflare recovery tests

These are local test controls. They make it possible to repeat a delivery, compare two deployments from the same starting point, or inspect a write after losing its response. They do not model hosted outage timing.

## Save and restore a project

Stop the Tinyflare process and wait for it to exit. Run the following operations with the same Tinyflare build. The offline commands start neither workerd nor an HTTP listener.

| Command | Effect |
|---|---|
| `tinyflare --state SOURCE snapshot SNAPSHOT` | Read a stopped project and create a new snapshot directory. The default source is `.state`. |
| `tinyflare restore SNAPSHOT DESTINATION` | Verify a snapshot and create a new, independent state directory. |
| `tinyflare --port 0 --state DESTINATION --test-clock` | Start the restored instance on a free loopback port. Reapply the original startup options. |

Both outputs require a new path outside the source and an existing parent directory. There is no overwrite mode. Restore separately for each CI job. Startup refuses snapshot directories and incomplete copies. [The offline copier](../src/control/snapshot.rs) and the server take an exclusive advisory lock on the directory. Use a local filesystem with directory locking. Stop older binaries and external SQLite writers separately because they do not participate in this lock.

The copy includes the state tree, including K2 subscription positions and leases, Queue messages and reservations, Worker versions and deployment selections, assets, R2 objects, Pipeline buffers, Catalog data and saved test time. Symlinks and special files are rejected. SQLite recovers any remaining write-ahead logs on a private copy and rebuilds shared-memory indexes. Tinyflare checks all four stores, records a versioned SHA-256 inventory and verifies it before restoring. An interrupted publication leaves a marker that blocks startup. Use a fresh destination after failure.

Treat snapshots as sensitive. The inventory detects accidental changes and provides no authentication or encryption. Only restore trusted snapshots. The snapshot contains local data and any secrets saved in that data. It excludes process memory, active HTTP requests, files outside the state tree, CLI settings and environment variables. Reuse matching bucket names, CLI Worker files, bindings, consumer settings and compatibility flags.

## Set test time

Start with `--test-clock`. This stops automatic cron, dispatch and flush ticks. The [clock endpoint](../src/control.rs) at `/cdn-cgi/local/clock` requires `Authorization: Bearer tinyflare-local`. Without the flag it returns 404, ignores any saved time and disables fault injection.

| Method | Behavior |
|---|---|
| GET | Return `time_ms` and `frozen`. The initial clock uses UTC wall time. |
| PUT | Set a fixed instant with JSON `{"time_ms":1577836800000}`. Accept integer Unix milliseconds from 0 through 253402300799999. Persist the setting across restart and restore. |
| DELETE | Remove the saved time and use wall time again. Background ticks remain disabled until restart without the flag. |

Set time between operations. Advancing the clock does not run jobs. POST to `/cdn-cgi/local/cron/tick`, `/cdn-cgi/local/queues/dispatch` or `/cdn-cgi/local/pipelines/flush` to run a pass. Moving time backwards cannot undo a sweep, release a lease or roll back a write.

K2, Queue HTTP operations, Pipeline ingestion and rolls, Catalog maintenance, S3 authentication and upload aging, cron and dispatch use the fixed time. Worker Queue and Pipeline bindings use that same process clock. On K2, Queue, Pipeline, Catalog, S3 and manual tick routes, `X-Test-Time` overrides the instant on one request. Worker metadata and asset credentials use the shared clock. It never changes the shared clock or propagates through workerd to other requests. Freeze the clock to align nested binding calls. Use a matching S3 signing instant or override the request time.

The shared clock also sets Worker management timestamps, asset upload and completion token lifetimes, startup Queue creation times, Worker R2 writes and multipart aging. Put, copy, completion and delete notifications retain the operation time. The Queue message timestamp records when the pending event enters the queue. JavaScript timers and `Date.now()`, transport deadlines, elapsed durations and observability use real time.

## Fail one operation

With `--test-clock`, send one `X-Test-Fault` value on a service API request or a manual tick. These controls exclude application HTTP traffic, dashboard and clock requests. Unknown or repeated values and combinations with `X-Test-K2-Fault` return 400. [K2-specific faults](tinyflare-contract.md#local-clock-and-fault-controls) retain their own error envelopes.

| Value | Boundary |
|---|---|
| `before-commit` | Return 503 before dispatch, including before service authentication and validation. No service code runs. |
| `timeout-before` | Return 504 at the same point. |
| `after-commit` | Replace a successful service reply with 503. |
| `timeout-after` | Replace a successful service reply with 504. |
| `lost-reply` | Truncate a successful HTTP/1 response. The client can fail during send or body consumption. HEAD is unsupported. |
| `lost-ack` | Only on POST to Queue dispatch. Run the first ready batch, discard its Worker response before settlement and return 503. With no ready batch return 409. The original reservations remain until lease expiry. |

Timeouts are synthetic gateway statuses. Response faults preserve service errors. They run after the handler returns, so a successful write remains committed. One tick can involve several independent transactions. A lost dispatch reply follows settlement, while a lost Worker acknowledgement leaves the batch eligible for redelivery after expiry. Account for duplicate side effects when retrying.

## Offline evidence

Run `cargo test --offline --locked --test recovery` in the repository root with standalone workerd installed. [The integration tests](../tests/recovery.rs) use temporary projects and ephemeral ports. They verify the clock and its opt-in boundary, failure ordering, lost K2 replies, restored subscription progress and lease IDs, original and staged Worker versions, delayed and unacknowledged delivery, exact lease expiry, cron and Pipeline rollover into R2, a pending R2 notification delivered through the restored Queue API, restart, writer exclusion, checksums and refusal to overwrite.

The tests use the pinned API operations for [Queue messages](https://developers.cloudflare.com/queues/configuration/pull-consumers/) and [Worker versions](https://developers.cloudflare.com/workers/versions-and-deployments/). See the [REST inventory](rest-inventory.csv) for the public surfaces. The clock, fault headers and snapshots are Tinyflare extensions. No hosted comparison ran.
