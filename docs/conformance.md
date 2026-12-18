# Tinyflare 0.2 protocol conformance

The [integration test](../tests/conformance.rs) replays 42 exchanges against a new Tinyflare process and standalone workerd. The baseline was recorded locally. Five public assertions come from Cloudflare documentation. **There are no hosted recordings or verified hosted operations.**

## Run offline

From the repository root, with locked dependencies cached and standalone workerd in `.bin/workerd` or supplied via `WORKERD_BIN`, run

```sh
cargo test --offline --locked --test conformance
python3 tests/conformance/coverage.py > target/conformance.csv
```

The Python standard library is needed only for the report. The Rust suite uses a temporary state directory, ephemeral ports and three restarts. The [client](../tests/conformance/server.rs) accepts only a numeric port from its child's loopback readiness line. It constructs every origin from `127.0.0.1`, checks each parsed URL, disables proxies and redirects and clears the server's inherited environment. The server uses dummy local authorization and the fixed Worker in the test. No mode accepts a remote endpoint. A redirect case checks that a 302 reaches the recorder. These controls apply to this harness and its trusted scripts. Use separate process isolation for untrusted code.

## Evidence by service

| Surface | Local exchanges | Distinct inventory operations | Observed effects |
|---|---:|---:|---|
| [Workers](https://developers.cloudflare.com/workers/configuration/multipart-upload-metadata/) | 6 | 2 | Unauthorized upload, valid multipart deployment, invalid replacement, version identity, invocation and redirect |
| [R2 binding](https://developers.cloudflare.com/r2/api/workers/workers-api-reference/) | 4 | 0 | Missing object, conditional create and failed overwrite. The Worker returns the original bytes and ETag after restart. The HTTP statuses come from the test Worker. |
| [Queues](https://developers.cloudflare.com/queues/configuration/pull-consumers/) | 8 | 6 | Duplicate creation, lookup by returned ID, HTTP consumer, push, pull, acknowledge by lease and empty pull |
| [K2](https://developers.cloudflare.com/k2/features/consume/) | 9 | 5 | Idempotent subscription, rejected mixed batch, produce, consume, nack, redelivery after restart under a different batch ID, ack and empty poll |
| [Pipelines](https://developers.cloudflare.com/basin-pipelines/streams/writing-to-streams/) | 7 | 5 | Stream and sink creation, invalid SQL, pipeline table references, ingestion, restart and local test clock flush |
| [Catalog](https://developers.cloudflare.com/basin-catalog/manage-catalogs/) | 5 | 2 | Denied access, activation and identity, Iceberg table before and after the first snapshot |
| [SQL](https://developers.cloudflare.com/basin-sql/query-data/) | 3 | 0 | Typed empty result before publication, unknown column error and two ordered values after publication |

The [report generator](../tests/conformance/coverage.py) checks the SHA-256 of the [REST inventory](rest-inventory.csv). When `.data/cloudflare-openapi.json` exists it also regenerates all rows in memory with the [pinned generator](../inventory.py) and checks equality. The CSV lists each method, path template, operation ID, deprecation flag, recorded local cases with HTTP statuses, public assertions and hosted evidence. Multiple calls to one operation count once. An error-only observation such as `pipelines.invalid` counts as an exercised route.

Of 4,014 operations, **20 have local cassette evidence and 3,994 are unknown to this suite**. All 4,014 hosted entries are unknown. Other Tinyflare tests can cover additional operations. The 13 exchanges outside this inventory include Worker invocation, R2 binding calls, Iceberg REST, stream ingestion, local flush and SQL. K2 data paths match the pinned schema relative to the stream endpoint.

## Record and review

```sh
TINYFLARE_CASSETTE=record-local cargo test --offline --locked --test conformance cassette_tool -- --ignored
diff -u tests/conformance/local.jsonl target/local.jsonl
```

Recording writes only a candidate in ignored build output. Review every change before promoting a new [local baseline](../tests/conformance/local.jsonl). Keep intentional differences from public or hosted results visible. Routine tests and `--include-ignored` with the mode unset leave candidates untouched.

* **Local** rows contain the method, path template, authorization presence, MIME type, reference aliases, case, restart and virtual time offset. The case selects a fixed [request recipe](../tests/conformance/scenario.rs). Recipes supply the synthetic bodies and code. Change the case identifier when changing request semantics. A cassette cannot inject a request, script, header or URL.
* **Public** [rules](../tests/conformance/public.jsonl) check selected response fields independently of the recording. Sources cover [invalid K2 batches](https://developers.cloudflare.com/k2/features/produce/), [leases and redelivery](https://developers.cloudflare.com/k2/reference/delivery-guarantees/), [empty polls](https://developers.cloudflare.com/k2/features/consume/) and [SQL error codes](https://developers.cloudflare.com/basin-sql/reference/limitations-best-practices/). These rules are documentation assertions only.
* **Hosted** input requires an independently collected, authorized exchange from disposable resources. The harness provides an offline importer and differential replay. It contains no cloud collector and makes no account calls. The source label is a declaration by the collector. Review provenance separately.

The [recorder](../tests/conformance/record.rs) keeps status, selected header and envelope fields, numeric error codes, retry flags, counts and case-specific comparisons. Payloads, unknown keys, error text, authorization headers, cookies, signed URLs and credentials are discarded. Opaque identifiers, ETags and record timestamps receive per-kind aliases in first-seen order across restarts. Repeated values reuse aliases. A new K2 batch must change alias while the delivered record keeps its timestamp. The local client substitutes actual identifiers from its own responses in subsequent paths and acknowledgements.

Replay compares the ordered exchanges and their projections. It cannot detect drift in discarded fields, arbitrary payload changes outside the selected checks or semantically different requests that reuse the same case descriptor. Regression tests mutate status, ETag, lease reference, batch identity, duration, pipeline linkage, snapshot count, SQL code and row order. Other tests cover canary redaction, invalid origins, unsafe IDs, reordered cases and provenance confusion.

## Import a separately authorized recording

Only use these commands with an authentic capture. Feed JSON Lines directly on standard input, keeping raw material out of Git and logs. Each line needs the following fields.

| Field | Contract |
|---|---|
| `source` | `hosted` |
| `request` | The exact normalized request descriptor for the executed case, using the same logical paths and aliases as the local baseline. The collector maps account, bucket, script and endpoint configuration to the recipe and verifies the request body separately. |
| `response` | Object with numeric HTTP `status`, lower-case `headers` and decoded JSON `body` or a text string. Use an empty string for no body. |
| `observed_ms` | Unix milliseconds at request start on a synchronized clock |
| `elapsed_ms` | Measured round trip for `k2.first` and `k2.again`, capped at 20 seconds. The five-minute lease may start anywhere in that interval. |

Supply an ordered subset of cases including those that bind referenced IDs. Keep all related observations together so aliases remain comparable. Omit the local `pipelines.flush` control and observe publication separately. The importer rejects unknown or repeated cases, mismatched descriptors, missing references and inputs over 8 MiB. It writes the sanitized candidate to `target/hosted.jsonl`. Replay executes the local scenario and compares only the recorded cases. A difference fails the command and identifies the case without echoing raw input.

```sh
TINYFLARE_CASSETTE=sanitize-hosted cargo test --offline --locked --test conformance cassette_tool -- --ignored < "$CAPTURE"
TINYFLARE_CASSETTE=replay-hosted cargo test --offline --locked --test conformance cassette_tool -- --ignored < target/hosted.jsonl
```

Candidates are excluded from the coverage report. A hosted evidence update requires a reviewed recording, the comparison result and a corresponding report change. Hosted timing, authorization, error details and protocol parity remain open.
