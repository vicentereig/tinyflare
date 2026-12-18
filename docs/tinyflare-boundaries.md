# Runtime boundaries

Tinyflare runs a Rust server and uses standalone workerd to execute Worker modules. The [service guides](README.md) describe the supported API subsets and their limits. Local tests can check response bodies, errors, persistence and delivery behavior. They cannot establish hosted IAM behavior, global ordering, throughput or availability.

## Isolate a test

Start the server with `--port 0` and a fresh `--state` directory. Use the printed loopback addresses and local credentials. The [R2](r2.md) endpoint uses path-style SigV4 with region `auto`, access key `tinyflare-dev` and secret `local-test-only`. The default Worker binding `env.ARCHIVE` accesses the same `tinyflare` bucket.

Use trusted modules and disposable data. Local processes can reach internal services and Worker variables persist in cleartext. Configure clients to reject remote endpoints and disable external network access when running offline tests. The [CI workflow](ci.md) shows how to isolate tests on Linux.

## Reproduce a failure

Restart with the same state directory and bucket flags to resume pending work. Refresh client endpoints if the port changes. Use [recovery controls](recovery.md) to advance the test clock, simulate a lost reply or restore an earlier snapshot. The [recovery tests](../tests/recovery.rs) exercise these operations across restarts.

Use [offline replay](conformance.md) to compare a run with the recorded local baseline. Hosted compatibility requires separate evidence.
