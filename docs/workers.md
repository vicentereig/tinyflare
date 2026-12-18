# Uploaded Workers in Tinyflare

The [Workers integration tests](../tests/features/workers.rs) run against the loopback server and the installed standalone workerd. Run `cargo test --locked --offline --test contracts workers::` from the repository root with the dependencies already cached. These are local contract tests. No hosted comparison or recordings have run.

Use the printed origin with `/client/v4/accounts/{account}/workers` or `/client/v4/zones/{zone}/workers` and bearer token `tinyflare-local`. Invoke a deployed script in account `local` at `/cdn-cgi/local/workers/{name}/...`. The Worker sees the remaining path, query, method, request body and application headers. Requests to this invocation path require no token. The main CLI Worker and its bindings are independent.

## Contract and evidence

The [pinned REST schema](https://github.com/cloudflare/api-schemas/blob/b616d12ded42680c940c8afeca241e359c3081eb/openapi.json) defines the operations and response shapes. The paths in the table are relative to the Workers prefix. `S` means `scripts/{name}` and `W` means `workers/{id-or-name}`.

| Methods and paths | Local evidence |
| --- | --- |
| PUT, GET and DELETE `S`, GET `scripts`, GET `S/content/v2`, PUT `S/content` | Legacy JavaScript and [multipart modules](https://developers.cloudflare.com/workers/configuration/multipart-upload-metadata/), binary part preservation, entry point, tags, content replacement, isolated accounts and deletion. |
| POST and GET `S/versions`, GET `S/versions/{id}`, POST and GET `S/deployments`, GET and DELETE `S/deployments/{id}` | Staging leaves traffic unchanged. Tests cover restart, rollback, invalid percentages, active deployment protection and [two-version traffic splitting](https://developers.cloudflare.com/workers/versions-and-deployments/gradual-deployments/). |
| GET and PATCH `S/settings`, PATCH `S/script-settings`, GET and PUT `S/schedules` | Multipart binding updates, tags, persistence and atomic replacement of [cron expressions](https://developers.cloudflare.com/workers/configuration/cron-triggers/). |
| GET and PUT `S/secrets`, GET and DELETE `S/secrets/{name}`, PATCH `S/secrets-bulk` | [Secret changes](https://developers.cloudflare.com/workers/configuration/secrets/) create a version and deploy it. Tests cover text secrets, raw non-extractable HMAC keys, rollback on binding conflicts and redaction. |
| POST and GET `workers`, GET, PATCH and DELETE `W`, POST `W/versions`, GET and PATCH `W/versions/latest`, DELETE `W/versions/{id}` | Name and ID lookup, rename, base64 modules, per-binding JSON environment updates, staged deletion and version reads with modules. |
| GET and PUT `account-settings` and `subdomain`, GET and POST `S/subdomain`, GET and PUT `domains`, DELETE `domains/{id}`, zone GET and POST `routes`, GET, PUT and DELETE `routes/{id}` | Configuration survives restart. Zone and account state stay separate. These operations only manage local records. |
| Local invocation and error paths | Real module imports, JSON, text and version metadata bindings, HTTP status and header forwarding, blocked outbound fetch, unfollowed redirects, invalid source, missing parts, private files and cleanup. |

Other implemented paths include script search, usage model, account and script subdomain deletion, individual domain reads, production environment content and settings, Worker PUT and JSON version listing and detail. These paths have partial or no dedicated test coverage. Local extensions include GET `S/metadata`, GET `S/content` and single-file `application/javascript+module`. Use `application/javascript` or `text/javascript` for service-worker scripts.

## Service bindings and RPC

Run `cargo test --locked --offline --test contracts workers::service_` for the [loopback tests](../tests/features/workers.rs). They exercise native [service bindings](https://developers.cloudflare.com/workers/runtime-apis/bindings/service-bindings/) in standalone workerd. A caller can forward HTTP requests with `env.BINDING.fetch(request)` and invoke public methods on a [WorkerEntrypoint](https://developers.cloudflare.com/workers/runtime-apis/bindings/service-bindings/rpc/). Tests cover default and named exports, callback arguments, BigInt, exceptions, independent R2 buckets and calls in both directions. No public domain is needed.

### Provisioning

1. Deploy the target script in the same account first. Use `PUT scripts/{name}` or publish a staged version through `POST scripts/{name}/deployments`. A staged version alone cannot receive calls.
2. Map each Wrangler `services[]` item to a multipart upload metadata `bindings[]` item. Set `type` to `service`, copy `binding` to `name`, and copy `service` unchanged. The service value is the deployed script name. Copy `entrypoint` only for a named export. Omit the field for the default export. Omit `environment` or set it to `production`. For a separately deployed environment, use its full script name, including the suffix. Reject remote bindings. This describes the REST mapping independently of which fields the local configuration reader accepts.
3. For JSON version updates, use the binding name as the key under `env` and omit `name` from its value. To add a return binding after deploying both Workers, send `PATCH workers/{name}/versions/latest?deploy=true` with that change. This starts from the latest upload, which may be staged. For cycles, provision one Worker without the return binding first.
4. Inspect `GET scripts/{caller}/settings` for the active binding list and `GET workers/{target}` for `references.workers`. Tinyflare rejects deletion or renaming of a target used by another active deployment. Remove the binding from all active caller versions first. Rollback checks the original Worker identity, so a deleted target cannot silently redirect calls to a replacement of the same name.

Tinyflare selects one version of each reachable Worker when the outer event starts. The incoming `CF-Workers-Version-Key` applies throughout the graph. Without a key, each Worker samples its own split. Aliases, repeated calls and calls back into the original Worker reuse that selection. New events follow target deployments and rollbacks without a caller upload. The tests verify this across restart. These rules describe local routing only.

Validation links both sides of a target split and checks the named and default exports required by active callers. For a default service binding to an ES module, a temporary validation module re-exports its default. This lets workerd reject a missing export when linking the caller or replacing or rolling back the target. Named-only targets still work with named bindings. Workerd resolves individual RPC methods at call time. Handler metadata still assumes a fetch handler and does not enumerate named exports.

Calls go directly to Worker code, bypassing host routes and automatic static file routing. A target with code may use its own assets binding. Assets-only targets and non-production environment selectors are unsupported. Hosted routing, call limits and exact error codes remain unverified.

## Storage and execution

One SQLite transaction covers each management request. The [version model](../src/workers/model.rs) stores code, bindings and compatibility settings per version in `workers.sqlite`. Script settings and schedules belong to the Worker. Successful immediate uploads add a deployment. The newest deployment directs traffic. With two versions, Tinyflare samples each request independently or hashes the `CF-Workers-Version-Key` header for affinity. Content and settings reads select the first deployed version during a split. The local hash and generated metadata can differ from Cloudflare.

[Validation](../src/workers/runtime.rs) starts a separate workerd process. [Deployed scripts](../src/workers/deployed.rs) reuse a workerd process for each selected combination of root and dependency versions. The cache keeps up to 32 combinations. Different roots can have separate isolates for the same dependency. Eviction or restart loses isolate state. Version selection applies to local HTTP routes, cron and persisted queue consumers. A missing resource or a replaced queue blocks rollback. Active producers prevent queue deletion or renaming. See [deployment tests](../tests/features/deploy.rs) and [rollback and binding tests](../tests/features/audit.rs).

**Use trusted code and dummy secrets only.** Management reads redact secret values. Downloads contain only code parts. The local bearer token is stripped before invocation and workerd diagnostics are suppressed. The database is owner-only and stores unencrypted version history. Removing a secret from the current version leaves it available to older versions. Worker code can read its text secrets and include them in its own responses. Local processes can reach loopback sockets. Standalone workerd does not provide a hardened sandbox for hostile code.

## Limits

* The [version and deployment model](https://developers.cloudflare.com/workers/versions-and-deployments/) has no automatic retention, hosted preview URLs, global rollout simulation or comprehensive cross-service dependency checks. Version removal requires deleting all referencing deployments first. Pagination, merge semantics, validation limits, error codes, conditional requests and timestamps still need hosted comparison.
* Uploaded scripts support text, JSON, secret, version metadata and inherited bindings. Only raw HMAC key import has integration coverage among cryptographic key formats. Local bindings also cover other Workers, R2, Queues, Pipelines and [static assets](assets.md). Migrations, containers, remote bindings, tails, profiling and preview deployments remain unsupported.
* Zone routes, domains and workers.dev settings select scripts by Host on loopback. DNS and certificate issuance remain external. Usage model, placement, limits, logging and observability settings have no local billing or enforcement effects.
