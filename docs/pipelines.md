# Basin Pipelines in Tinyflare

Tinyflare stores Basin resources, pending requests, transformed events, R2 objects and Catalog state in the same `r2.sqlite` database. The [Rust implementation](../src/basin.rs) and [integration tests](../tests/features/basin.rs) target the 16 current operations in the pinned Cloudflare OpenAPI schema. See the [REST inventory](rest-inventory.csv). All requests stay local. No production credentials are needed.

## Control plane

Use the printed loopback origin with `/client/v4/accounts/{account}/pipelines/v1` and `Authorization: Bearer tinyflare-local`. Use JSON for request bodies. The [Cloudflare Pipelines API](https://developers.cloudflare.com/api/resources/pipelines/) defines the resource shapes.

| Relative path | Methods | Local behavior |
| --- | --- | --- |
| `/streams`, `/sinks`, `/pipelines` | GET, POST | List or create resources within the account |
| `/streams/{id}`, `/sinks/{id}` | GET, PATCH, DELETE | Read, change mutable settings or delete |
| `/pipelines/{id}` | GET, DELETE | Inspect pinned and latest table versions or remove the pipeline |
| `/pipelines/{id}/update_tables` | POST | Adopt current connection versions and resume a failed pipeline |
| `/validate_sql` | POST | Resolve stream and sink names and return a graph, or HTTP 422 with diagnostics |

Lists support `name`, `page` and `per_page`. Connections also support `pipeline_id`, `order_by` and `direction`. Identifiers are 32 hexadecimal characters. Stream and sink names share one SQL namespace per account. The [limits](https://developers.cloudflare.com/basin-pipelines/platform/limits/) allow 20 of each resource per account. A stream's HTTP and Worker settings can change independently. Schemas and pipeline SQL are immutable. Updating a [sink](https://developers.cloudflare.com/basin-pipelines/sinks/manage-sinks/) changes its credentials or rolling policy. The local service checks placeholder credentials for shape and discards them before any SQL write.

[Pipeline updates](https://developers.cloudflare.com/basin-pipelines/pipelines/manage-pipelines/) keep queued work and adopt the new policy for buffered rows. A failed write leaves its rows pending and marks the pipeline failed. Repair the destination, then POST `update_tables` to retry. Deleting a pipeline drops its pending work. Deleting a stream also deletes its dependent pipelines. A referenced sink returns HTTP 409 on deletion. Previously written objects and Iceberg tables survive deletion.

## Ingestion

POST to the local endpoint returned by the stream, `/basin/streams/{id}`. Tinyflare uses the bound loopback address and port for stream metadata, including requests with a virtual Host or forwarded host. Names also resolve under account `local`. HTTP is enabled without authentication by default. When authentication is enabled, use the local bearer token. A Worker binding sends an array of records to a local stream by name or ID, independently of HTTP settings.

[Cloudflare documents JSON arrays for HTTP and Worker ingestion](https://developers.cloudflare.com/basin-pipelines/streams/writing-to-streams/). The [pinned OpenAPI schema](https://github.com/cloudflare/api-schemas/blob/b616d12ded42680c940c8afeca241e359c3081eb/openapi.json) also lists Parquet as a stream format. The additional HTTP framing choices below are local conventions without hosted recordings.

| Stream format | HTTP request |
| --- | --- |
| JSON, the default | An `application/json` array or newline-delimited records with `application/x-ndjson` or `application/ndjson` |
| JSON text sequences, local | `application/json-seq` on a JSON stream. Start each record with byte `0x1e` and end it with a newline. A record may span lines. |
| Parquet | One file with `application/vnd.apache.parquet`, `application/parquet`, `application/x-parquet` or `application/octet-stream` |
| All HTTP formats | Optional `Content-Encoding: gzip` |

The [decoder](../src/basin/ingest.rs) rejects malformed bodies with HTTP 400 and unsupported media or content encodings with HTTP 415. The local rate counter uses fixed Unix seconds and decimal limits of 5 MB per request and 1 GB per second per stream. Local safeguards limit gzip expansion and Parquet decoding to 64 MiB each, with at most one million records per Parquet file or JSON text sequence. The decoder checks Parquet batch and file record counts before accepting the request. Parquet binary fields become base64 and timestamps without a time zone use UTC. A malformed record or incomplete final frame rejects the whole JSON sequence before any event enters the queue.

Ingestion commits decoded records and current recipients before acknowledging `result.accepted`. Each retry is another request. A newly connected pipeline only receives subsequent events. Processing checks the [stream schema](https://developers.cloudflare.com/basin-pipelines/streams/manage-streams/) recursively and drops invalid events individually. Numeric timestamps use the declared field unit, then the stream's `unix_millis` setting, then seconds. Unstructured input occupies one JSON column named `value`.

## SQL and types

Each [INSERT statement](https://developers.cloudflare.com/basin-pipelines/sql-reference/select-statements/) reads the same stream and targets a distinct sink. The [local compiler](../src/transform.rs) accepts projections, aliases, wildcards, nonrecursive CTEs, derived tables, boolean filters and one projected `UNNEST` per SELECT. The REST validator, pipeline creation and table updates share the same checks. Invalid SQL returns HTTP 422 with diagnostics. Pipeline SQL never executes against SQLite. Joins, aggregation, external readers and unsupported statements fail validation.

The [type checker](../src/transform/types.rs) resolves [field types](https://developers.cloudflare.com/basin-pipelines/sql-reference/sql-data-types/), including nested structs, list elements, SQL field names, CTE outputs and declared sink columns. It checks operands, function signatures, predicates and branches even when there are no rows. JSON values remain dynamic. Numeric range, required values and data-dependent casts are checked during processing. A failed expression marks the pipeline failed and retains the request. `TRY_CAST` can turn conversion errors into nulls.

[Array functions](https://developers.cloudflare.com/basin-pipelines/sql-reference/scalar-functions/array/) include `make_array`, `string_to_array`, their list aliases, `trim_array` and `empty` (1 for empty, 0 otherwise). `range` excludes the end and `generate_series` includes it when the step reaches it. Both accept integers or two dates with a positive interval in days, weeks, months or years. Calendar steps use the original start date as the anchor. Splitting a string or generating a series produces at most 100,000 elements per call. Stream transforms reject set operations and windows. Use [Basin SQL](sql.md) on committed Catalog rows for those queries.

The evaluator includes [JSON operators and functions](https://developers.cloudflare.com/basin-pipelines/sql-reference/scalar-functions/json/), array operations and list aliases, struct construction, conditional, math, string, regex, binary, digest and [time functions](https://developers.cloudflare.com/basin-pipelines/sql-reference/scalar-functions/time-and-date/). The local `now()` and `CURRENT_TIMESTAMP` use the persisted pipeline creation time, including after a restart. Raw Parquet preserves declared widths, typed nulls, lists, structs and binary data. Timestamp columns use microseconds. JSON sinks with `unix_millis` convert typed timestamps and preserve timestamp-shaped strings.

## Delivery and recovery

1. A transaction replaces completed work with transformed rows. Other pipelines can consume the same stream independently.
2. The first buffered arrival starts the interval. Each subsequent arrival resets the inactivity timer. An event at either deadline belongs to the next file. The default interval is 300 seconds. [Raw R2](https://developers.cloudflare.com/basin-pipelines/sinks/available-sinks/r2/) accepts intervals of at least 10 seconds and writes NDJSON or Parquet under UTC time partitions. [Basin Catalog](https://developers.cloudflare.com/basin-pipelines/sinks/available-sinks/r2-data-catalog/) requires an enabled catalog and a new table, uses Parquet and requires at least 60 seconds. Both `basin_catalog` and `r2_data_catalog` are accepted.
3. A positive `file_size_bytes` closes the file after the first complete row that brings its encoded size to or above the threshold. Measurements include line endings, compression and Parquet footers. For Catalog, a SQLite savepoint measures the largest partition data file after Iceberg encoding and rolls back all probe writes. No metadata or manifest bytes count toward the threshold.
4. A single SQLite transaction writes the R2 object or commits the Catalog snapshot and removes exactly those buffered rows. A crash before commit leaves the rows available to retry. A crash after commit leaves no work for that batch. The Catalog batch ID combines the sink ID with the first persisted output sequence.

With `--test-clock`, periodic ticks stop. Use the same Unix millisecond clock in `x-test-time` on ingestion and POST `/cdn-cgi/local/pipelines/flush`. A tick only closes eligible files. A late tick honors elapsed roll boundaries between arrivals.

## Verification and limits

Run `cargo test --offline --locked --test contracts -- basin:: transform::` from the repository root. The [wire tests](../tests/features/basin.rs) exercise every route, SQL fanout, validation failures, authentication, mixed valid and invalid rows, malformed input, encoded size boundaries, idle deadlines, restarts, R2 key conflicts and a forced Catalog failure. The mixed-format test sends arrays, NDJSON, gzipped JSON text sequences and gzipped Parquet, restarts before the roll, queries both Catalog tables with `UNION ALL` and checks the same rows after a second restart and flush. The [transformation tests](../tests/features/transform.rs) also inspect Arrow types and nested data after Parquet round trips.

These are offline checks. Error codes, graph details, timestamp defaults, CORS responses, rate windows and the precise roll rules have no live recordings here. Local error codes use the HTTP status. JSONPath supports keys, indices and wildcards. BLAKE digests, nonfinite floats, arbitrary Arrow types and decimal-specific encoding are unavailable. Dynamic JSON in Parquet still requires compatible types within a file. Encoding runs in memory. Exact compressed and Parquet size checks can require quadratic work because each candidate prefix may need encoding. Use small batches when testing size thresholds.

All accounts share the configured local bucket set. IAM, cross-account buckets, jurisdiction enforcement, metadata injection, GraphQL metrics and cloud throughput simulation are outside this implementation.
