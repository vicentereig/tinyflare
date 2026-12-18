# Tinyflare Basin SQL

POST a JSON object with a `query` string to `/api/v1/accounts/{account}/basin-sql/query/{bucket}`. Use `Bearer tinyflare-local` and an active [Basin Catalog](catalog.md). The route follows [Cloudflare’s HTTP API](https://developers.cloudflare.com/basin-sql/query-data/). It runs locally in Rust with standalone workerd.

## Reading committed data

The [reader](../src/catalog/query/snapshot.rs) pins one catalog read transaction for every table in the query. It resolves the metadata pointer, checks the selected snapshot’s Avro manifest list, follows live data manifests and reads the referenced Parquet files. Missing objects or inconsistent file and record counts fail the query. Loose files and pending pipeline batches contribute no rows. Top-level field IDs preserve values across renames and reordering. New optional fields read as null in older files.

By default, the query reads the current snapshot with the current schema. Tinyflare also supports these **local extensions** after a qualified table name and before its alias. Cloudflare’s [SQL reference](https://developers.cloudflare.com/basin-sql/sql-reference/) does not specify a Basin SQL time travel syntax.

| Selector | Behavior |
| --- | --- |
| `VERSION AS OF` or `FOR VERSION AS OF` | Select a retained integer snapshot ID. |
| `TIMESTAMP AS OF`, `FOR TIMESTAMP AS OF` or `FOR SYSTEM_TIME AS OF` | Select the last entry in the main snapshot log at or before the requested instant. Accept an RFC3339 string, a UTC date and time string or integer epoch milliseconds. |

An explicit selector uses the snapshot’s schema ID when recorded. Each side of a join can select a different snapshot. Unknown or expired IDs and instants before the retained history return an error.

## Query support

| Area | Local behavior |
| --- | --- |
| Sources | Qualified tables, aliases, nonrecursive top-level CTEs and derived tables. Inner, left, right and full outer joins use `ON`. Cross, comma, multi-way and self joins also work. |
| Projection | Named and qualified columns, wildcards, aliases, `DISTINCT` and expressions. Duplicate output names require explicit aliases because rows are JSON objects. |
| Expressions | Comparisons, Boolean logic, null tests, arithmetic, concatenation, `BETWEEN`, literal lists, `LIKE`, `ILIKE`, `CASE`, `CAST`, `TRY_CAST`, `EXTRACT`, absolute value and rounding. [Scalar functions](https://developers.cloudflare.com/basin-sql/sql-reference/scalar-functions/) include `DATE_PART`, `COALESCE`, `NULLIF`, `NVL`, `NVL2`, `IFNULL`, case conversion, character and byte lengths, substring, trimming, `CONCAT`, `CONCAT_WS`, `REPLACE`, `CONTAINS` and `STARTS_WITH`. |
| Grouping | `GROUP BY`, `HAVING`, `ROLLUP`, `CUBE` and `GROUPING SETS`. Multiple grouping sets require projected sort expressions, an aggregate for the empty set and no outer `SELECT DISTINCT`. |
| [Aggregates](https://developers.cloudflare.com/basin-sql/sql-reference/aggregate-functions/) | `COUNT`, `SUM`, `AVG`, `MEAN`, `MIN`, `MAX`, `BOOL_AND`, `BOOL_OR`, two-argument `STRING_AGG` and scalar `ARRAY_AGG`. Single-argument aggregates accept `DISTINCT`. Aggregate predicates use `FILTER`. `APPROX_DISTINCT` computes an exact distinct count locally. |
| [Set operations](https://developers.cloudflare.com/basin-sql/sql-reference/#set-operations) | `UNION`, `UNION ALL`, `INTERSECT` and `EXCEPT` match scalar columns by position. Both sides need the same column count and compatible types. The first query names the result. A combined sort uses these names or positions. Parentheses keep a branch’s own sort and limit. |
| [Windows](https://developers.cloudflare.com/basin-sql/sql-reference/#window-functions) | Inline `OVER` supports partitioning, sorting, frames, ranking, `NTILE`, `LAG`, `LEAD`, `FIRST_VALUE`, `LAST_VALUE`, `NTH_VALUE` and ordinary aggregates. `QUALIFY` accepts a Boolean expression with a window call or a projected window alias. It runs before `DISTINCT`, sort and pagination. |
| Pagination | `ORDER BY` supports expressions, aliases, positions, directions and explicit null placement. Nulls default to last. The outer limit defaults to 500. Explicit limits accept 1 through 10,000. A nonnegative `OFFSET` requires `LIMIT`. |

The response follows [Wrangler’s result shape](https://github.com/cloudflare/workers-sdk/blob/main/packages/wrangler/src/basin/sql.ts). It contains a local request ID, ordered schema, JSON rows and metrics. Scalar type names follow [Wrangler’s test fixtures](https://github.com/cloudflare/workers-sdk/blob/main/packages/wrangler/src/__tests__/basin/sql.test.ts), including `Int64` and `Utf8`. Empty results retain their schema. Nested values remain JSON and use simple type names. Metrics count local object reads, data files and Parquet bytes per table reference.

## Boundaries and verification

The [planner](../src/catalog/query/plan.rs) accepts one read-only query. It generates internal table and column names and [restricts expressions and functions](../src/catalog/query/expr.rs). SQLite executes the generated selection against a separate in-memory database with memory-only temporary storage and query-only mode. There is no SQL access to the state database, file readers, extensions or network services.

Local safeguards include 64 KiB of SQL, 64 KiB per compiled expression, 1 MiB per expanded query, 768 tokens, 16 table references, 32 grouping sets, 128 MiB of Parquet input, 256 MiB of decoded Arrow batches, a 32 MiB estimated result budget and a five-second SQLite execution interrupt. These checks do not cap every intermediate allocation. Use development-sized inputs.

The [window compiler](../src/catalog/query/window.rs) accepts literal integer offsets, frame distances, bucket counts and positions. Local frames use SQLite semantics. A `RANGE` offset requires one numeric sort key. Named windows, nested windows, distinct window aggregates and windows across multiple grouping sets fail validation. Pipelines use a separate streaming SQL subset.

Local `TRY_CAST` supports integer, floating-point and text targets. Numeric text must follow JSON number syntax. A failed conversion returns null. Ordinary casts retain SQLite’s permissive conversions. Date parts use SQLite UTC calendar fields and whole seconds. Arithmetic, case folding, timestamp comparisons and type coercion may differ from hosted execution. Unsupported features include `DISTINCT ON`, expression subqueries, ordered and statistical aggregates, most advanced scalar functions, complex field expressions and schema discovery commands.

SQL failures return HTTP 400. The [documented codes](https://developers.cloudflare.com/basin-sql/reference/limitations-best-practices/#common-error-codes) are `40003` for tokenizer and parser errors and `40004` for invalid queries. Tinyflare also uses `40004` for local size, snapshot and execution errors. The service does not simulate Cloudflare’s cost estimator or edge connection failures. No live recordings verify the exact error text or result types.

Run `cargo test --offline --locked --test contracts -- sql catalog` from the repository root. The [SQL contracts](../tests/features/sql.rs) create real pipeline snapshots over HTTP, restart the server, check set precedence, mixed numeric types, window frames, filtering, joins and aggregate results, verify error codes over HTTP, change the schema, reject unsafe queries and restore a deleted manifest list through signed S3. The [catalog contracts](../tests/features/catalog.rs) also check pagination limits, loose files, partitioned snapshots and maintenance.
