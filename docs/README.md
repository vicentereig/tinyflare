# Tinyflare documentation

Tinyflare runs Cloudflare client integration tests on loopback. Start with the [installation and startup instructions](../README.md), then [deploy the static asset fixture](provision.md). Run commands in these guides from the repository root.

## Services

| Guide | What you can test locally |
| --- | --- |
| [Workers](workers.md) | Upload modules, deploy versions, call services over RPC and run scheduled events. |
| [Static assets](assets.md) | Upload manifests, route requests, apply redirects and headers, and roll back a deployment. |
| [R2](r2.md) | Access the same objects through signed S3 requests and Worker bindings. Test temporary credentials, multipart uploads and conditional writes. |
| [Queues](queues.md) | Dispatch work to consumers, retry failed messages, route dead letters and receive R2 notifications. |
| [K2](tinyflare-contract.md) | Replay a stream independently for each subscription and test lease expiry and redelivery. |
| [Basin Pipelines](pipelines.md) | Ingest records, transform them with SQL and roll files into R2. |
| [Basin Catalog](catalog.md) | Commit Iceberg snapshots, manage tables and test maintenance. |
| [Basin SQL](sql.md) | Query committed snapshots and check time travel, joins and window functions. |

## Running and testing

- [CLI reference](cli.md) covers startup flags, bindings and Docker.
- [Runtime boundaries](tinyflare-boundaries.md) covers isolation, credentials and compatibility limits.
- [Recovery](recovery.md) explains how to restore state, control time and inject failures.
- [Dashboard](dashboard.md) and [observability](observability.md) describe local request history, resource measurements and optional OpenTelemetry export.
- [Continuous integration](ci.md) covers the offline test suite, Docker checks and optional clients.
- [Protocol conformance](conformance.md) explains how to replay recorded exchanges and generate a coverage report.

The [REST inventory](rest-inventory.csv) lists operations in the [pinned Cloudflare schema](https://github.com/cloudflare/api-schemas/blob/b616d12ded42680c940c8afeca241e359c3081eb/openapi.json), including unsupported operations. To regenerate it for comparison, run `python3 inventory.py .data/cloudflare-openapi.json > target/rest-inventory.csv` after building Tinyflare and saving the schema locally. The [generator](../inventory.py) checks the schema digest before emitting rows.
