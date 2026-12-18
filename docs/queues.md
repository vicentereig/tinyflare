# Tinyflare Queues

The Rust [store](../src/queues.rs) and [HTTP handler](../src/queues/api.rs) share `queues.sqlite` with the local Worker bridge. The [pinned OpenAPI inventory](rest-inventory.csv) contains **23 method and path pairs** under `/accounts/{account_id}/queues`, including two deprecated calls. All 23 have loopback integration coverage in [queues.rs](../tests/features/queues.rs). No hosted requests or recordings were used.

Run `cargo test --offline --locked --test contracts queue` in the repository root with standalone workerd installed. The [Worker bridge](../tests/features/bridge.rs) and [deployment](../tests/features/deploy.rs) tests exercise actual Worker deliveries. The store tests also open independent SQLite connections to race two dispatches and use a private in-memory database to check metrics.

## REST contract

Use the loopback origin with `/client/v4/accounts/{account}/queues` and `Authorization: Bearer tinyflare-local`. Workers use account `local`. With `--test-clock`, `x-test-time` supplies Unix milliseconds for a request. Provide JSON for nonempty request bodies. Successful JSON calls use HTTP 200, `success: true`, empty errors and messages, and a result except on DELETE. Failures carry numeric error codes and a message.

The table abbreviates the path from the queues collection to an individual queue as `Q`, and its `/messages` subresource as `M`.

| Path | Methods | Locally tested behavior |
| --- | --- | --- |
| Collection | GET, POST | Account isolation, [name rules](https://developers.cloudflare.com/queues/get-started/), repeated exact name filters and pagination. The page size defaults to 100 and caps at 500. `per_page` wins over `perPage`. Totals cover the whole account. |
| Q | GET, PATCH, PUT, DELETE | PATCH merges settings. PUT requires a name and resets omitted settings. [Jurisdiction](https://developers.cloudflare.com/queues/configuration/data-location/) is fixed at creation. |
| Q/consumers | GET, POST | One HTTP pull or [Worker consumer](https://developers.cloudflare.com/api/queues/consumers/methods/create/) per queue. Worker responses include the effective settings. |
| Q/consumers/{id} | GET, PUT, DELETE | Fetch, replace or create, and remove. Renaming a queue preserves its ID and DLQ relationships. |
| M, M/batch | POST | [HTTP ingestion](https://developers.cloudflare.com/api/queues/messages/methods/push/) accepts text strings or JSON objects. A message delay overrides the batch delay, then the queue default. Zero overrides either delay. Invalid batches roll back completely. |
| M/pull, M/ack | POST | Concurrent clients get disjoint leases. Ack and retry arrays settle individual messages. Unknown IDs produce warnings. Invalid fields roll back the request. |
| M/extend | POST | [Extension](https://developers.cloudflare.com/api/queues/messages/methods/extend-leases/) rotates each valid lease, preserves attempts and never shortens a deadline. The schema omits a field for replacement IDs. Tinyflare adds `lease_ids`, mapping old IDs to new ones, alongside `extendCount` and `warnings`. |
| M/peek, M/purge | POST | [Peek](https://developers.cloudflare.com/api/queues/messages/methods/peek/) returns available messages without leasing or incrementing attempts. Delete individual messages with their opaque refs. |
| M/preview, M/preview/ack | POST | Deprecated preview exposes refs as `lease_id`. Ack deletes by ref. Preview retries are unsupported. |
| Q/metrics | GET | Exact local count, payload bytes and oldest send time across delayed, leased and ready messages. Empty queues report zeros. Choose a JSON snapshot or a live event stream. |
| Q/purge | POST, GET | Require `delete_messages_permanently: true`. Delete all messages synchronously, including delayed and leased messages. Store the start time and completion status. |

## Deployment and dispatch

[Queue details](https://developers.cloudflare.com/api/queues/methods/get/) and listings include the local deployment’s Worker producers as `{"type":"worker","script":"…"}`. [Producer sync](../src/queues/discovery.rs) replaces the full set in one transaction at startup and after Worker changes. It creates missing queues, deduplicates script bindings and removes stale producers while preserving queued messages. The producer count covers distinct scripts and R2 buckets. The standalone workerd app appears as `app` once per queue bound through `--queue`. Its bindings are connection-local and separate from the deployed script set. A Worker can consume from a queue without being its producer.

The local dispatcher looks up the active version of each ready consumer’s `script_name` before leasing messages. A missing deployment leaves them available. In test mode, POST to `/cdn-cgi/local/queues/dispatch` with `x-test-time` to evaluate readiness at that instant. An empty, paused or HTTP pull queue never triggers a Worker. A delayed or retried message starts its [batch timer](https://developers.cloudflare.com/queues/configuration/batching-retries/) when it becomes available. Dispatch starts once the batch fills or the oldest available message reaches its timeout.

| Worker REST setting | Default | Accepted values |
| --- | --- | --- |
| `batch_size` | 10 | 1–100 messages |
| `max_wait_time_ms` | 5000 | 0–60000 milliseconds |
| `max_concurrency` | `null` | `null` or 1–250 concurrent invocations |
| `max_retries` | 3 | 0–100 retries |
| `retry_delay` | 0 | 0–86400 seconds |

The reservation transaction checks readiness again. It records an invocation ID, retry delay, retry limit and dead-letter destination with the 15-minute leases. A partially settled batch occupies one concurrency slot until its last message settles or expires. Each outstanding lease from a database created before invocation IDs counts as one slot. Renaming a dead-letter queue also updates the destinations saved on outstanding leases. The [interruption test](../tests/features/bridge.rs) restarts Tinyflare mid-handler, then polls the destination first at the lease deadline.

## R2 event notifications

The [notification handler](../src/queues/notifications.rs) accepts the four [R2 notification operations](https://developers.cloudflare.com/r2/buckets/event-notifications/) in the pinned schema. Use the local account and an existing configured bucket and queue. R2 jurisdiction overrides are unsupported.

| Path below `/client/v4/accounts/local/event_notifications/r2/{bucket}/configuration` | Method | Effect |
|---|---|---|
| Collection | GET | Return `bucketName` and rules grouped by queue. |
| `/queues/{queue_id}` | GET | Return `queueId`, `queueName` and rules with IDs and timestamps. |
| `/queues/{queue_id}` | PUT | Append a nonempty `rules` array atomically. Each rule has unique actions and optional description, prefix and suffix. Reject overlapping actions and filters across the bucket and more than 100 rules. |
| `/queues/{queue_id}` | DELETE | Pass `ruleIds` to remove selected rules. Omit the body to remove all rules for this queue and bucket. |

A queue reports one `r2_bucket` producer per configured bucket until the last rule disappears. A matching object mutation saves the notification in an outbox in `r2.sqlite` in the same transaction. The next successful queue HTTP operation or Worker dispatch transfers events to `queues.sqlite`. Delay and retention start at transfer. The two WAL databases do not guarantee atomic recovery from a machine failure during transfer. Live metrics alone do not drain the outbox. The transfer bypasses the local producer rate and backlog checks.

The [tests](../tests/features/queues.rs) cover committed S3 puts, overwrites and deletes, failed conditions, Worker puts and multipart completion, restart before delivery, HTTP pull and Worker receipt. Delete events omit size and ETag. The [signed copy test](../tests/features/catalog.rs) verifies `CopyObject` and the decoded `copySource.bucket` and `copySource.object`. The [restore test](../tests/recovery.rs) verifies that put and delete events retain their own operation times across snapshot and restore. Startup replaces the former wall-clock delete trigger. S3, Worker and Catalog deletes write their matching events inside the deletion transaction. Lifecycle rules can be stored but Tinyflare has no lifecycle deletion scheduler.

## Metrics

[GET metrics](https://developers.cloudflare.com/api/queues/metrics/methods/get/) returns a JSON envelope by default. With `Accept: text/event-stream`, [the stream](../src/queues/metrics.rs) sends the metrics object in a `data` event immediately and every 500 ms thereafter. This interval is a local choice. A queue deletion ends the stream even if a new queue reuses the name. Reconnect after restart for a fresh snapshot.

The file reader takes a separate read-only SQLite snapshot per sample. In-memory stores publish updates after a successful transaction. Neither keeps the queue lock while waiting for the client. With `--test-clock`, stream sampling observes committed changes without advancing retention or lease deadlines.

## Delivery and recovery

- [Pull consumers](https://developers.cloudflare.com/queues/configuration/pull-consumers/) default to five messages and 30 seconds of visibility. Request settings override consumer settings. HTTP text is UTF-8. JSON and bytes are base64. Worker sends and reservations carry base64 for every type, including opaque V8 data. HTTP cannot interpret the V8 format.
- [Pause](https://developers.cloudflare.com/queues/configuration/pause-purge/) stops delivery while allowing new messages and retention expiry. Paused pulls return 409 with `queue_delivery_paused`.
- SQLite immediate transactions protect selection and reservation, settlement and DLQ transfer. The first delivery has one attempt. On timeout, retry from the lease deadline using the consumer's [retry delay](https://developers.cloudflare.com/queues/configuration/batching-retries/). Expired HTTP IDs permit late acknowledgement of a surviving message, including after redelivery. Superseded IDs from explicit retry or extension cannot settle the replacement.
- Three retries by default permit four attempts. A failed last attempt drops the message or publishes a new copy to the [dead-letter queue](https://developers.cloudflare.com/queues/configuration/dead-letter-queues/). A missing DLQ is created in the source jurisdiction. A DLQ poll also sweeps incoming sources, so final timeouts take effect without another source poll.
- Retention starts at ingestion. Tinyflare stores an expiry per message. Changing the setting affects subsequent sends. Access sweeps elapsed deadlines and retention in time order, including across restart.
- [Limits](https://developers.cloudflare.com/queues/platform/limits/) use paid-plan retention of 60 to 1,209,600 seconds, default 345,600. Maximums are 100 messages, 128,000 payload bytes per message, 256,000 per batch, 100 retries, 24 hours delay and 12 hours visibility. Local producer checks use 5,000 writes per fixed UTC second and 25 GB of backlog. Internal metadata overhead and platform throttling algorithms are excluded.

## Local differences

Cloudflare selects delivery order independently. Tinyflare sorts by availability then insertion order for repeatable tests. Sweep timing, HTTP error codes outside documented cases, inferred types for untagged REST bodies, DLQ identity and extension response details still need hosted comparison. The local runner enforces concurrency as a ceiling. It does not simulate Cloudflare autoscaling, geographic placement, plan billing, remote script lookup, account permissions or event subscriptions.
