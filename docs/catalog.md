# Tinyflare Basin Catalog

Tinyflare serves [Basin Catalog](https://developers.cloudflare.com/basin-catalog/) and an [Iceberg REST catalog](https://iceberg.apache.org/rest-catalog-spec/) over the same local R2 objects used by Pipelines, S3 clients and Workers. The REST and management APIs accept `Bearer tinyflare-local`. Use a dummy token for a [catalog sink](https://developers.cloudflare.com/basin-pipelines/sinks/available-sinks/r2-data-catalog/) or maintenance credential. Tinyflare discards the token and stores only whether a maintenance credential was supplied.

## HTTP surface

Catalog management follows the [pinned Cloudflare OpenAPI schema](https://github.com/cloudflare/api-schemas/blob/b616d12ded42680c940c8afeca241e359c3081eb/openapi.json) in `.data/cloudflare-openapi.json`. Paths below start at `/client/v4/accounts/{account}/basin-catalog`.

| Method and suffix | Behavior |
| --- | --- |
| GET on the collection | Return the account’s warehouses. |
| POST `/{bucket}/enable` | Accept an empty body or JSON object with an optional credential. Return a stable catalog ID, warehouse name and loopback catalog URI. |
| GET `/{bucket}` | Report the active or inactive state, credential status and maintenance configuration. |
| POST `/{bucket}/disable` | Return 204. [Re-enabling](https://developers.cloudflare.com/basin-catalog/manage-catalogs/) restores the existing tables. The R2 files remain accessible throughout. |
| POST `/{bucket}/delete` | Remove catalog state. Nonempty catalogs require `force=true`. Bucket objects survive. |
| POST `/{bucket}/credential`, GET `/{bucket}/credential/status` | Set the local credential flag or check its status. |
| GET `/{bucket}/namespaces` | List one-level namespace identifiers. |
| GET `/{bucket}/namespaces/{namespace}/tables` | List table identifiers. |
| GET `/{bucket}/namespaces/{namespace}/tables/{table}` | Return table metadata and snapshot counts. Limit each history array to its ten most recent entries. |

The returned `catalog_uri` points to `/iceberg/{account}/{bucket}` on the bound loopback listener even when the request uses a virtual Host. Iceberg credential requests require `127.0.0.1` or `localhost` and the actual listener port. Supply the warehouse name or local bucket name for config discovery.

| Iceberg operation relative to the catalog URI | Support |
| --- | --- |
| GET `/v1/config` | Discover supported endpoints. |
| GET or POST `/v1/namespaces` | List or create namespaces. |
| GET, HEAD or DELETE `/v1/namespaces/{namespace}` | Read, check or drop an empty namespace. Update string properties with POST on its `/properties` suffix. |
| GET or POST `/v1/namespaces/{namespace}/tables` | List tables or create a table, including staged creation with `assert-create`. |
| GET, HEAD, POST or DELETE on an individual table | Load metadata and `metadata-location`, check existence, commit changes or drop. Explicit `purgeRequested=true` removes referenced objects. |
| GET on a table’s `/credentials` suffix | Return fresh local R2 session credentials for that table. |
| POST `/v1/tables/rename` | Move a REST-created table within a warehouse. Pipeline destinations keep their names and cannot be dropped through REST. |
| POST `/v1/transactions/commit` | Apply a set of table changes atomically. |

Namespace and table names allow ASCII letters, numbers, underscores and hyphens. A sink creates its namespace if needed, defaults to `default`, and requires a new table in an active catalog on a configured bucket. Nested namespaces, external table registration, views and OAuth are outside this subset.

### Listing namespaces and tables

* Management lists accept `page_size` from 1 to 1000, defaulting to 100. Pass `next_page_token` back as `page_token`. Set `return_uuids=true` for the parallel UUID array or `return_details=true` for identifiers, UUIDs, timestamps and table locations. Namespace IDs persist across restarts. Earlier databases get UUIDs on upgrade and unknown timestamps remain null.
* The [Iceberg REST OpenAPI contract](https://github.com/apache/iceberg/blob/main/open-api/rest-catalog-open-api.yaml) distinguishes an empty `pageToken=` from an omitted token. Start pagination with the empty token and an optional positive `pageSize`. The local default is 100 with a cap of 1000. Continue with `next-page-token` until null. Omitting `pageToken` returns the complete list even if `pageSize` is set. This applies to PyIceberg 0.12.0, which omits the initial token.
* Both interfaces order results by name. Cursors resume after the last name and survive restart. They belong to the warehouse, interface and collection that issued them. The list can change between pages. A namespace `parent` has no children in this one-level catalog.
* Table loads accept `snapshots=all` (default) or `snapshots=refs` for just the branch and tag targets. Loads without delegation support `If-None-Match` and HTTP 304 with a separate ETag for each selection. Delegated loads always return credentials.

### Local credentials

The Iceberg API accepts `tinyflare-local` for read and write or `tinyflare-local-read-only` for reads. The latter is a local test token for Iceberg, with no management access. Following the [Basin authentication model](https://developers.cloudflare.com/basin-catalog/manage-catalogs/#authenticate-your-iceberg-engine), the token used by the engine determines storage access. The maintenance credential flag is separate.

Request `X-Iceberg-Access-Delegation: vended-credentials` on table creation (including staged creation) and load. The response provides `storage-credentials` with a table prefix and a `config` fallback for clients without a metadata location. Tinyflare uses [client-signed temporary credentials](https://developers.cloudflare.com/r2/api/s3/temporary-credentials/) with a local one-hour lifetime. The S3 verifier checks the loopback host and port, bucket, table key prefix and read or write scope. Reload credentials after the endpoint changes or the session expires. Disabling a catalog prevents new grants. Existing sessions remain valid until expiry on the same origin.

These are simulations with public local signing keys. Anyone with the [local R2 defaults](r2.md) can access storage independently. No cloud IAM, hosted credential probing, remote signing or revocation is involved. Clients without delegation can still supply the path-style S3 settings directly. Configure SDK request and response checksums to run only when required.

## Iceberg commits

The [Iceberg v2 files](https://iceberg.apache.org/spec/) live under `s3://{bucket}/__r2_data_catalog/{warehouse-uuid}/{table-uuid}/`. The catalog assigns the location. Object lookups use exact keys in local SQLite. The server rejects custom locations, traversal and cross-table references. Before publishing a client snapshot it follows the uploaded Avro manifest list and data manifests through to Parquet, checking file sizes, field IDs, record counts and supplied totals. It supports multiple files per manifest and skips deleted entries. Row-level delete files, non-Parquet data files, statistics updates and Iceberg v1/v3 are unsupported.

Commits validate requirements against the previous metadata, including table UUID, ref snapshot IDs, schema and spec IDs, sort order and last assigned IDs. A stale requirement or pointer returns HTTP 409. Schema changes retain field IDs through renames and reordering, allow optional additions and drops, and support int to long and float to double promotion. Updates also cover partition specs, sort order metadata, string properties, snapshots, branches and tags. Sort orders do not force a pipeline to sort its output. Client uploads made before a failed commit stay in R2.

A declared sink schema supports strings, booleans, signed 32/64-bit integers and 32/64-bit floats. Otherwise the first nonempty batch assigns field IDs from Parquet, including inferred dates, UTC timestamps, structs and lists. Inferred all-null columns start as strings. Evolve a table explicitly through REST. A batch that no longer matches the sink’s output schema fails.

Each pipeline roll writes one Parquet file per partition, an Avro data manifest, an updated manifest list and versioned metadata. Top-level primitive partition keys support identity, void, bucket, truncate and time transforms where compatible. A partition change applies to subsequent writes. R2 files, the table pointer, batch identity and removal of buffered events commit together. Replaying a committed batch ID succeeds only when the SHA-256 digest of its rows matches. This does not deduplicate separate ingestion requests.

## Maintenance

GET and POST `/maintenance-configs` work under the bucket and individual management table paths. Tables inherit catalog settings with per-field overrides. Both operations start disabled. Defaults follow the pinned API schema, with a 128 MB compaction target, seven days of history and a minimum of 100 snapshots. The [maintenance guide](https://developers.cloudflare.com/basin-catalog/table-maintenance/) gives different CLI defaults for expiration. Supply both retention settings explicitly for repeatable results.

* Compaction groups small Parquet files by partition spec, partition value and physical schema. It writes `compacted-` files and a replacement snapshot. The target is approximate, based on input file sizes.
* Expiration applies both the age threshold and the minimum retained count. It protects named snapshot references and removes only objects referenced by expired snapshots that no retained snapshot uses. Loose files and metadata JSON remain.
* POST `/maintenance-configs/{configuration_type}/queue` under a table accepts `compaction` or `snapshot_expiration` and an optional UUID `request_id`. A 202 response acknowledges the durable queue entry. GET `/maintenance-runs` lists results with `page_size` and `page_token`.
* In normal mode a background task scans active catalogs about once per second, including after restart. No client traffic is required. Automatic runs require a configured credential and an enabled operation. The first run is immediately eligible. Later runs wait one hour from the previous start for that table and operation. Manual requests bypass this interval and the enable flag but still require a credential. Replaying a request UUID for the same table and operation returns the original acceptance without rerunning the job.
* With `--test-clock`, background polling stops. Authenticated catalog GETs with the read-write token, including the table run history, poll the selected active catalog using the test clock. This keeps restart, failure and hourly eligibility checks deterministic.
* The scheduler rechecks eligibility under a SQLite write lock. Job removal and the run record commit with any file and pointer changes. A failed operation rolls back the file and pointer updates and records the failure. Slow maintenance can delay other writers. The polling interval, request deduplication and one-hour schedule are local choices. Hosted quotas, fleet timing and error codes are unverified.

## Querying a snapshot

The [Basin SQL endpoint](https://developers.cloudflare.com/basin-sql/query-data/) accepts POST at `/api/v1/accounts/{account}/basin-sql/query/{bucket}`. It follows the selected snapshot’s manifest list and data manifests, then reads each live Parquet file. A missing file fails the query. A loose file contributes no rows. The [SQL tests](../tests/features/sql.rs) cover joins, grouping, aggregates, time travel and validation. The evaluator runs locally in memory and reports local scan metrics.

## Verification

Run `cargo test --offline --locked --test contracts catalog` from the repository root. The [catalog tests](../tests/features/catalog.rs) exercise both pagination contracts, conditional loads, scoped S3 sessions with Rust `object_store`, racing clients, failed multi-table commits, partition evolution, automatic and queued maintenance, rollback and restart. The background test observes completed jobs directly in SQLite before sending another request. They use signed S3 requests and decode Avro and Parquet independently of the query route. The [pipeline rollback test](../tests/features/basin.rs) injects a late SQLite failure.

The opt-in test `catalog_pyiceberg_reads_pipeline_files_and_commits_partitioned_snapshots` uses an external Python interpreter with PyIceberg, PyArrow and s3fs already installed. Set `PYICEBERG_PYTHON` to that interpreter and run `cargo test --offline --locked --test contracts catalog_pyiceberg -- --ignored`. PyIceberg 0.12.0 used vended sessions with no S3 settings supplied by the test. It listed namespaces and tables, read and filtered pipeline files, staged a new table, evolved its schema and partition spec, appended another batch, read both snapshots locally and overwrote a separate table. Basin SQL verified the resulting rows after restart. No live Cloudflare account was used.
