# Tinyflare local observability

Monitoring is off by default. With `--observe`, open the dashboard URL printed at startup. The HTML lives at `/cdn-cgi/local/observe` and its data at `GET /cdn-cgi/local/observe/data`. Neither the dashboard nor its subpaths contribute to the counters. Both routes return 404 when disabled. Treat the loopback listener as local and trusted. Other applications with access to that listener can read the dashboard.

Only an explicit `--otlp-endpoint` enables export. It also enables the dashboard. No telemetry configuration comes from environment variables. The [Rust monitor](../src/observe.rs) keeps its history in memory and starts fresh after restart. Stored service data survives independently.

## Reading the dashboard

| Field | What Tinyflare measures |
| --- | --- |
| `started_ms`, `now_ms`, `ts_ms` | Unix milliseconds from the host clock. The service test clock has no effect. Elapsed times use a monotonic clock. |
| `requests`, `errors` | Cumulative completed HTTP operations and instrumented internal calls. Errors include HTTP 4xx and 5xx and failed internal calls. A single client request may trigger several operations. |
| `active` | Public HTTP handlers awaiting a response. Cancellation releases the count. Requests cancelled before response headers do not enter the completed history. |
| `services` | Totals by fixed service label. HTTP labels come from route families, so an asset served on a Worker route counts under Workers. The nearest-rank p50 and p95 cover the last 256 completions per service, in milliseconds. |
| `bytes_in`, `bytes_out` | Sum of exact body size hints available at dispatch and response headers. Unknown lengths, internal calls, HEAD responses and protocol overhead add zero. These totals can miss streamed data or include declared bytes the peer never transferred. |
| `recent` | Latest 100 completions, newest first. Each row has a completion time, service, method, status, duration and trace ID. Internal calls show `EVENT` and synthetic 200 or 500 status. |
| `samples` | Up to 300 readings, oldest first, with cumulative operation and error counts. Missing gauges are null. |

Timing ends at response headers so the monitor never drains or buffers a body. This excludes stream lifetime and later transfer failures. The event hooks cover R2 bindings, queue and pipeline bindings, queue delivery and cron dispatch. They report the result seen at the hook. A successful dispatch can still include application-level retries.

The [sampler](../src/observe/sample.rs) runs on its own thread roughly once per second. It sums [sysinfo process measurements](https://docs.rs/sysinfo/0.37.2/sysinfo/struct.Process.html) for Tinyflare and its direct children, including standalone workerd processes. CPU uses one logical CPU as 100% and starts with a null reading. RSS can count shared pages more than once. Sampling can miss short-lived processes and peaks. These are local process measurements, without per-isolate attribution.

Disk usage sums regular file lengths beneath `--state` at startup, again after one second and every five samples thereafter. The scan skips symlinks and stops at 100,000 directory entries or 32 nested levels. Failed or incomplete scans produce null until the next successful scan. Sparse files count at their logical length. SQLite journals count while present.

## Local OpenTelemetry collector

Supply an HTTP base URL on IPv4 loopback, IPv6 `::1` or `localhost` (pinned to `127.0.0.1`). A base path is optional. Credentials, query strings, fragments, redirects, proxies and non-loopback hosts are excluded. The [exporter](../src/observe/otlp.rs) appends `/v1/traces` and `/v1/metrics` and sends [OTLP/HTTP JSON](https://opentelemetry.io/docs/specs/otlp/#otlphttp) with resource name `tinyflare`. This is a local debugging feature. [Cloudflare destinations](https://developers.cloudflare.com/observability/export/opentelemetry/) for hosted logs and traces, provider authentication and account APIs are outside its scope.

- HTTP server spans follow the incoming [W3C traceparent](https://www.w3.org/TR/trace-context/). Workers receive the same trace ID and a new parent span ID. Invalid or missing context starts a sampled trace. An unsampled parent suppresses span export while local history and metrics continue. Signed R2 headers remain intact. Internal operations start separate traces.
- The allowlist excludes request paths, hosts, queries, arbitrary method strings, headers, payloads, response bodies and collector diagnostics. Valid incoming trace IDs are visible. Keep secrets out of trace IDs. [HTTP server span status](https://opentelemetry.io/docs/specs/semconv/http/http-spans/#status) marks 5xx as errors and leaves 4xx unset. The dashboard counts both.
- Metrics include cumulative `tinyflare.requests`, `tinyflare.errors`, `tinyflare.bytes_in` and `tinyflare.bytes_out` by service. The [HTTP duration histogram](https://opentelemetry.io/docs/specs/semconv/http/http-metrics/#metric-httpserverrequestduration) uses seconds and groups by service and method. Gauges cover active handlers, CPU percent, RSS and state bytes. Missing gauges are omitted.
- Export runs asynchronously. Metrics wait two seconds between exports. Traces batch for 100 ms with up to 128 spans per batch and 1,024 queued spans. The exporter expects HTTP 200 with a JSON object up to 8 KiB. It retries transport failures and HTTP 408, 429, 502, 503 or 504 up to twice with jitter and exponential backoff. Each attempt times out after two seconds. Numeric retry delays above five seconds discard the batch. Partial success never retries.
- `tinyflare.spans.dropped` counts queue overflow, failed batches and reported rejections. An ambiguous timeout can cause duplicates. Shutdown can lose pending telemetry. There is no persistent spool or guaranteed delivery.

## Offline verification

Run `cargo test --offline --locked --test contracts observe::` from the repository root with standalone workerd installed. The [integration tests](../tests/features/observe.rs) run real Tinyflare processes and an in-process loopback HTTP collector. They cover opt-in behavior, signed storage, restart, sampling, incomplete requests, bounded history, cron, trace propagation, redaction, invalid endpoints, retries, redirects, partial acceptance and recovery. No hosted account or recorded credentials are required.

On bounded Linux cgroup v2 systems, the dashboard also shows lifetime memory peak and limit. OTLP exports these as `tinyflare.cgroup.memory.peak` and `tinyflare.cgroup.memory.limit`. They include every process in that group. See [dashboard controls](dashboard.md) for inspecting resource usage.
