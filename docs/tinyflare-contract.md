# Tinyflare 0.2 · K2 HTTP contract

Tinyflare implements the six account operations and nine stream endpoint operations in the [pinned REST inventory](rest-inventory.csv). **Local** marks choices beyond Cloudflare’s documented guarantees.

## Stream administration

Use `/client/v4/accounts/{account}/k2/streams` with a local configuration token. The [handler](../src/k2/admin.rs) stores managed streams by account and returns the current loopback `endpoint`. Refresh the endpoint if the server port changes. Stream IDs are stable across restart.

| Method and suffix | Behavior |
|---|---|
| GET collection | Case-insensitive substring filter `name`, one-based `page`, `per_page` from 1 to 100, default 25. The filtered total appears in `result_info`. |
| [POST collection](https://developers.cloudflare.com/api/k2/streams/methods/create/) | Require an account-unique name of 1–128 ASCII letters, digits or underscores, ignoring case. Limit each account to 20 managed streams. Default to seven days of retention, disabled HTTP and enabled Worker input. At least one input must remain enabled. |
| GET /{id} | Return the name, ID, endpoint, retention, HTTP and Worker settings, creation and modification times. |
| [PATCH /{id}](https://developers.cloudflare.com/api/k2/streams/methods/update/) | Change retention (3,600–2,592,000 seconds) or inputs. Include `enabled` in each supplied input. Omitted authentication and origins survive disabling and re-enabling HTTP. Names are immutable. |
| DELETE /{id} | Remove the stream, records, subscriptions, receipts and leases. Repeated deletion succeeds. A stale endpoint returns 404. |
| [GET /{id}/subscriptions](https://developers.cloudflare.com/api/k2/streams/subscriptions/methods/list/) | Return metadata oldest first, plus `lag.status` and decimal-string `lag.records`. Tinyflare counts retained records from the first outstanding record through the tail, including later acknowledgements beyond a gap. With `--test-clock`, `X-Test-K2-Fault: read-failure` preserves metadata and returns unavailable lag with null records. |

**Local** follows the pinned API schema where the [configuration guide](https://developers.cloudflare.com/k2/configuration/) differs. Enabled HTTP defaults to authenticated writes and wildcard CORS. Set `http.authentication` to false for public writes. Disabling HTTP disables only production. Consumers always need a token.

The produce endpoint responds to OPTIONS with 204 and advertises POST, authorization, content-type and content-encoding for allowed origins. Set `http.cors.origins` to at most five distinct HTTP or HTTPS origins without paths or credentials, a lone wildcard, or an empty list. Disallowed origins receive no allow-origin header. CORS controls browser access. It cannot authenticate callers.

## Data operations

Replace `https://<stream_id>.k2.cloudflarestorage.com` with the returned `http://127.0.0.1:<port>/k2/<id>`. Existing local aliases such as `/k2/events` remain available on demand, separate from managed streams. Tinyflare reserves 32-digit hexadecimal IDs for managed streams while retaining access to pre-existing data. Use `Content-Type: application/json` on POST and `Authorization: Bearer <token>` for authenticated inputs and consumers. The [OpenAPI schemas](https://github.com/cloudflare/api-schemas/blob/b616d12ded42680c940c8afeca241e359c3081eb/openapi.json) reject extra fields in request bodies, records and `start_at`.

GET `/subscriptions` lists subscriptions oldest first. GET `S` returns one subscription. Both expose ID, name, start policy and creation and modification timestamps. Legacy rows with unknown creation times use the Unix epoch. DELETE `S` returns the ID and removes the subscription's position, leases and outstanding deliveries. Creating the name again starts a fresh subscription.

All successes return HTTP 200. Produce returns only `{"success":true}`. Other routes return `{"success":true,"result":R,"errors":[],"messages":[]}`. Below, `S` means `/subscriptions/{id}` and `B` means `S/batches/{batch_id}`. IDs are opaque strings. Times are Unix milliseconds.

| POST route | Required JSON fields | Effect and result |
|---|---|---|
| [`/produce`](https://developers.cloudflare.com/api/resources/k2/subresources/data/methods/produce/) | Nonempty `records` array. Each record requires standard padded base64 `content` (empty string valid). Optional `headers` maps strings to strings. | Reject extra body or record fields. Accept plain JSON or `Content-Encoding: gzip`. Append atomically at server receipt time. Preserve duplicates. |
| [`/subscriptions`](https://developers.cloudflare.com/api/resources/k2/subresources/data/subresources/subscriptions/methods/create/) | Case-insensitive `name` (1–128 letters, digits, underscores or hyphens), `start_at.type` | `earliest` includes retained history. `latest` begins after the current tail. Return `{id}`. Identical creation preserves ID and progress. Settings are immutable. |
| [`S/consume`](https://developers.cloudflare.com/api/resources/k2/subresources/data/subresources/subscriptions/methods/consume/) | `worker_id` (string, 1–256 characters), `max_records` (integer, 1–10,000) | Return `{batch_id,leased_until_ms,records}`. Each record adds `timestamp_ms` and omits absent headers. New batches may be short. Empty polls return `{"batch_id":null,"leased_until_ms":null,"records":[]}` without leasing. |
| [`B/ack`](https://developers.cloudflare.com/api/resources/k2/subresources/data/subresources/subscriptions/subresources/batches/methods/ack/) | `worker_id` | Mark the whole batch processed for this subscription, free its lease and return `{}`. |
| [`B/nack`](https://developers.cloudflare.com/api/resources/k2/subresources/data/subresources/subscriptions/subresources/batches/methods/nack/) | `worker_id` | Release immediately for redelivery and return `{}`. |
| [`B/extend`](https://developers.cloudflare.com/api/resources/k2/subresources/data/subresources/subscriptions/subresources/batches/methods/extend/) | `worker_id` | Only the active owner can renew. Return `{leased_until_ms}` with deadline `max(old_deadline, now_ms + 300000)`. |

[Delivery](https://developers.cloudflare.com/k2/reference/delivery-guarantees/) is at least once per subscription within retention. Each worker holds at most one exclusive five-minute lease per subscription. Repolling refreshes it with identical ID and records regardless of the new valid `max_records`. Workers may finish out of order. Nack or expiry sends the whole batch to the next eligible poll under a fresh ID. Progress cannot pass that gap until acknowledged. Ack and nack require a valid worker ID but no owner match. Unknown, settled or superseded batch IDs succeed without affecting current leases.

**Local** counts worker IDs in Unicode scalar values. Expiry occurs at the deadline. A late ack cannot settle expired records, even before reassignment. Released batches survive restart and take priority over new records. A smaller `max_records` does not split a released batch. Retention can remove part or all of a batch.

## Local configuration

Set these environment variables on the Tinyflare process before startup. Token settings apply to every local stream. Managed streams persist their own retention. Restart with the same `--state` directory to change tokens or retention while preserving subscriptions, receipts and leases in `k2.sqlite`.

| Variable | Effect |
|---|---|
| `TINYFLARE_K2_RETENTION_SECONDS` | Local aliases only. Integer from 3,600 to 2,592,000 inclusive. Defaults to 604,800. |
| `TINYFLARE_K2_PRODUCE_TOKEN` | Bearer token for `/produce`. |
| `TINYFLARE_K2_CONSUME_TOKEN` | Bearer token for subscription administration on the stream endpoint, polling and batch actions. |
| `TINYFLARE_K2_CONFIG_READ_TOKEN` | Bearer token for account GET operations, including lag. |
| `TINYFLARE_K2_CONFIG_WRITE_TOKEN` | Bearer token for account reads and mutations. |

With all four token variables unset, `tinyflare-local` grants all permissions. Setting any token variable disables that fallback. Assign the same token to multiple variables to grant several permissions. Use local credentials consisting of one or more visible ASCII characters without spaces. Invalid settings prevent startup. Tokens stay in process memory.

Each successful data operation, retention update or lag observation sweeps the addressed stream in the same transaction. A record expires when its receipt time plus the configured retention is less than or equal to the request time. Increasing retention cannot restore swept records. [Cloudflare sweeps asynchronously](https://developers.cloudflare.com/k2/configuration/#retention).

## Failures and limits

[Produce](https://developers.cloudflare.com/k2/features/produce/#handle-errors) returns `{success:false,error:{code,message,retryable}}`. [Consumer routes](https://developers.cloudflare.com/k2/features/consume/#handle-errors) return `{success:false,result:null,errors:[{code,message}],messages:[]}`. Codes are numeric. Test the following HTTP status/code pairs with one fault at a time.

| Condition | HTTP/code |
|---|---|
| Missing authorization, malformed or invalid token, insufficient permission | 401/10208, 401/10209, 403/10210 respectively |
| Invalid JSON, fields or header limits · wrong media type | 400/10204 · 415/10205 |
| Missing stream or disabled produce input · missing subscription | 404/10200 · 404/10215 |
| Oversized produce request · oversized record | 413/10206 · 413/10207 |
| Conflicting subscription settings · 101st distinct subscription | 422/10201 · 422/10219 |
| 128 active leases and another worker · same worker read pending · invalid extension | 429/10216 · 409/10217 · 409/10218 |
| Unavailable · internal failure · uncertain append · storage read failure | 503/10211 · 500/10213 · 503/10212 · 503/10214 |

Produce sets `retryable:true` only for 10211. Nothing was stored in that case. Retry with exponential backoff. A 10212 or lost reply can hide a committed append. Consumers back off on empty polls and retry unchanged failures only for 10211, 10214, 10216 or 10217. On 10218 stop processing and poll anew.

[Limits](https://developers.cloudflare.com/k2/platform/limits/) apply before and after decompression (5,000,000 bytes including internal metadata), to decoded content alone and with headers (~1,000,000 bytes), and to consume responses (10 MB). Allow 32 headers per record with UTF-8 byte caps of 256 per name, 8,192 per value and 65,536 total. **Local** counts body bytes without internal overhead, sums name and value bytes, caps records at 1,000,000 and compact JSON responses at 10,000,000 bytes.

## Local clock and fault controls

Start Tinyflare with `--test-clock` to enable two request headers. Without the flag both are ignored. `X-Test-Time` supplies Unix milliseconds for this request only. Omit it for the shared test clock or wall time. Use consistent timestamps across all requests to the same stream, including subscription creation and retries. A malformed timestamp returns 400/10204.

Set `X-Test-K2-Fault` to one value per request. Authentication still applies. Duplicate headers, unknown values and faults on the wrong operation return 400/10204 before an append, lease or configuration change. The only supported management fault is `read-failure` when listing subscription lag. Remove the header to resume normal service.

| Value | Operation | Effect |
|---|---|---|
| `missing-stream` | Any | 404/10200 before storage access. Also models a disabled produce input. |
| `unavailable` | Any | 503/10211 before storage access. |
| `internal` | Any | 500/10213 before storage access. |
| `read-failure` | Consume | 503/10214 before assigning a lease. |
| `uncertain-before` | Produce | 503/10212 without appending. |
| `uncertain-after` | Produce | Commit the complete append, then return 503/10212. |
| `lost-reply` | Any | After a successful commit, truncate the HTTP/1 reply. Clients see a transport error while sending or reading the response. Validation errors still arrive normally. |
| `pause-read` | Consume | Reserve the stream, subscription and worker tuple before locking SQLite. Wait for a competing poll of that tuple or five seconds, then continue. |

Pending-read detection also runs without the test flag. To force a conflict deterministically, issue two concurrent consume requests with the same tuple and `pause-read` on both. The first request waits, the second receives 409/10217 and wakes the first. Retry without the header to recover the lease. A completed request releases its reservation even on failure. Restart clears pending reads and preserves committed leases.

## Offline integration tests

From the repository root, run `cargo test --offline --locked --test contracts k2` with standalone workerd installed. The [base suite](../tests/contracts.rs) and [additional K2 tests](../tests/features/k2_extra.rs) exercise loopback HTTP against temporary state directories.

Use fresh loopback streams, a virtual clock and deterministic fault injection. Assert status, envelope and subsequent reads for each matrix row. Test field ranges at both endpoints and one step outside. Rejected inputs must leave state unchanged.

1. Send valid bytes followed by invalid base64 in one request. Expect 400/10204 and an empty poll. Round-trip gzip, binary bytes, empty content and Unicode headers. At each local size cap accept equality, reject one byte over with the mapped error. Split large reads without losing records.
2. Produce A, create earliest and latest, produce B. Drain and ack each independently. Expect A+B and B respectively. Recreate earliest with changed case and verify the same ID and empty poll. Changing its start must fail.
3. Lease two records at t=0. Repoll for one at 60 s and expect both with expiry at 360 s. Another worker gets none and cannot extend. Owner extends at 120 s to 420 s. At 421 s another worker gets both with a fresh ID. Stale ack and nack must leave that lease intact.
4. Lease disjoint batches to two workers. Have each settle the other's batch. Ack the later batch first, then nack the earlier one. Only the earlier batch returns, under a new ID. Drop its ack response after settlement, repeat ack and expect an empty poll.
5. Hold 128 single-record leases with one record waiting. Worker 129 must fail until a slot frees. Pause a read and overlap another for the same worker to force 10217. Inject 10211 before append and 10212 both before and after append. Verify zero, zero and one stored batch respectively.
6. [Retention](https://developers.cloudflare.com/k2/configuration/#retention) runs from receipt for 3,600–2,592,000 seconds (default 604,800). Sweep locally just before and after one hour with minimum retention. A fresh earliest subscription must see the unread record only before deletion. Cloudflare deletes asynchronously.

## Boundaries and live conformance

The Worker input flag is stored and validated. Worker production, numeric seek, per-record ack, byte quotas and throughput simulation remain outside this contract. Exact administrative error codes, CORS behavior and retention boundaries need hosted verification. Unsupported routes must fail locally without forwarding.

Only in a separately authorized run, replay portable cases against a disposable authenticated stream. Record sanitized HTTP fixtures, preserve ID relationships and compare statuses, codes, payloads and lease intervals allowing for measured latency. Report mismatches by case. Probe metadata overhead, response sizing, smaller redelivery requests and late ack before reassignment separately. Keep forced faults and exact sweep timing local.
