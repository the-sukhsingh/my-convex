# Implementation status

Updated: 12 December 2026.

## Current milestone

The durable engine has authenticated HTTP/WebSocket transport, a bounded database-owner queue, server-enforced schema deployment, and a TypeScript SDK with optional React hooks. Rust uses DuckDB 1.4.4 compiled from bundled native sources. Background staged validation and isolated JavaScript function execution remain subsequent milestones. See the [server protocol](server-protocol.md), [TypeScript guide](typescript-sdk.md), and [schema deployment contract](schema-deployment.md).

Implemented:

- One private writer connection behind mutable engine access.
- Atomic source events, minute count/sum rollups, deduplication receipts, commit sequence, and change journal.
- Canonical payload hashing and tenant-scoped request/event identity.
- Bounded input batches and query result size.
- Pinned native snapshots for coherent groups of local queries.
- Journal-backed subscription refresh, including empty initial results and late events.
- CLI demo, persistent ingestion, and minute-series queries.
- A small benchmark that verifies totals while refreshing one subscription after each batch.
- Project commit instructions in `AGENTS.md`.
- A dedicated owner thread with bounded, immediate queue admission and graceful draining.
- Tenant-scoped API keys with separate read/ingest/deploy permissions and constant-time digest comparison.
- HTTP ingestion/query routes, JSON errors, body/deadline limits, and exact browser-origin checks.
- WebSocket authentication deadlines, connection limits, live updates, visibility advances, reconnect reset snapshots, and shutdown signals.
- An authentication-file generator that uses OS randomness, never prints keys, and refuses overwrites.
- Strict immutable TypeScript validators, event-specific property inference, and deployable data-only schema descriptors.
- Named typed query/mutation references binding existing operations, without a code-generation or handler-deployment step.
- An ESM HTTP/WebSocket client with exact bigint boundaries, explicit mutation request IDs, bounded messages, cancellation, and reset-based reconnect.
- Optional React provider, query/state/mutation hooks, skip behavior, and lifecycle-owned subscriptions.
- A typechecked product-analytics example and end-to-end SDK tests against the native server.
- Durable tenant schema versions, expected-version checks, deployment receipts, compatibility scans, and server enforcement on every new ingestion path.
- Atomic schema activation/commit/journal writes, subscription visibility advances, and an additive physical format-1 to format-2 migration.
- SDK `deploySchema`/`getSchema` operations and a separate trusted deployment example.

## Validation

Validated on Windows x86_64 with Rust 1.89.0 and the MSVC target:

- `cargo test --locked --offline -j 4`: 48 tests passed (7 library tests, 20 core integration/harness tests, 9 schema integration/harness tests, and 12 live-server integration tests).
- `cargo clippy --locked --offline --all-targets -j 4 -- -D warnings`: passed.
- `cargo fmt --all --check`: passed.
- The owner-queue tests cover overload rejection, cancelled queued writes, durable commit notifications, accepted-work draining, and notification closure when the owner stops.
- Loopback HTTP/WebSocket tests cover authentication, scoped permissions, tenant isolation, retries/conflicts, body limits, slow-body deadlines, late-event updates, handoff/reconnect, origins, socket limits/authentication deadlines, version rejection, and shutdown.
- Credential-generation tests verify key shape, non-disclosure to stdout/stderr, refusal to overwrite existing files, and Unix file-mode assertions when running on Unix.
- Schema checks cover validator wire semantics, whole-batch rejection, tenant scope, history compatibility, concurrent/stale deployments, old-receipt replay, scan budgets, catalog rollback after injected failure, persistence/reopen, abrupt-exit WAL recovery, and migration preserving source/rollup/journal fixtures.
- Loopback admin routes verify the separate deployment scope, raw HTTP validation, existing-data checks, expected-version conflicts, redacted errors, and schema-only visibility advances.
- A separate executable smoke check generated a temporary key, launched the actual daemon on an ephemeral loopback port, loaded its scoped configuration, and verified HTTP ingestion/replay/query. The temporary daemon, key, and log were removed afterwards.

Windows compilation reported nonfatal incremental-cache hard-link failures and copied those artifacts instead. Tests and Clippy still exited successfully. CLI binaries have no empty duplicate test harnesses; executable behavior remains covered by integration/smoke checks.

TypeScript increment validated on Node 22.16.0, npm 11.7.0, TypeScript 5.9.3, and React 19.2.0:

- `npm test`: strict package/declaration build, typechecked example, expected compile-time rejection cases, and 27 passing runtime tests.
- SDK tests cover immutable schemas, event-specific validation, exact integer wire values, unsafe response rejection, request identity, cancellation, error redaction, reconnect/reset, visibility ordering, callback isolation, and React Strict Mode/skip/argument-change cleanup.
- `npm run test:server`: the parent integration test and seven subtests passed against the actual Rust daemon. Verified lost deployment/ingestion acknowledgments and receipt recovery, server enforcement through raw HTTP, schema evolution/conflicts, initial/live snapshots, exact amounts, duplicate-only advances, late events, credential scope/tenant isolation, and reconnect after a reset in-memory restart. Temporary processes and credentials are cleaned up; persistent/abrupt recovery is covered separately by Rust tests.
- The prior SDK package dry run included only its manifest and built ESM/declaration files, with no credentials or tests. Build output remains ignored in Git; package exports/packaging rules did not change in the schema increment.
- Rust regression tests, Clippy, formatting, and the SDK type/runtime checks all passed for this schema increment. No new throughput or large-dataset deployment measurement is claimed.

The React renderer fixture emits its upstream deprecation notice. A browser DOM/hydration run, Linux validation, load testing, and published-package compatibility remain pending; passing Node/lifecycle tests does not establish those results. The SDK is currently a private local workspace package, not an npm release.

The 1-million, 10-million, and 100-million-event workloads, concurrent capacity targets, Linux build, and engine comparison have not been validated.

### Previous core-only smoke measurement

The earlier core increment also passed its local CLI demo and persistent CLI ingestion/replay/precision checks. Its 10,000-event in-memory smoke count was verified, but timing overlapped Clippy and is not treated as a clean performance measurement. The following 100,000-event measurement predates the server layer and is not an HTTP/WebSocket capacity result.

Windows development machine, unoptimized build, DuckDB v1.4.4, one tenant, one subscription, batches of 1,000 events, and one subscription refresh after each batch:

| Measurement | Observed |
| --- | --- |
| Events ingested and verified | 100,000 |
| Elapsed ingestion plus refresh loop | 44.87 seconds |
| Throughput including refreshes | 2,228.61 events/second |
| Commit p50 | 353.46 ms |
| Commit p95 | 523.90 ms |
| Commit p99 | 722.94 ms |
| Final query, including snapshot setup | 76.02 ms |
| Final result rows | 7,200 |

The debug commit p95 exceeds the provisional 500 ms target. This is an initial smoke measurement, not the reference Linux machine, a release build, or the concurrent product workload. It neither establishes production capacity nor closes the engine-selection gate. Release profiling and large-table deduplication measurements are still required.

The generator uses five event names, 1,000 repeating subjects, empty properties, and events spread over one UTC day. It does not represent skewed tenants, wide properties, or distinct concurrent queries. The local generated database and raw JSON report are excluded from Git under `data/` and `benchmark-results/`.

### Windows native linking

Bundled DuckDB's file-lock diagnostics required linking the Windows Restart Manager system library. `build.rs` supplies that link only for Windows targets; the cached native compilation is reused. Microsoft's [Restart Manager API requirements](https://learn.microsoft.com/en-us/windows/win32/api/restartmanager/nf-restartmanager-rmendsession) identify `Rstrtmgr.lib`.

## Important limits

This is a server prototype with scoped static API keys, not application user sessions. The generated operator key now grants read/ingest/deploy for one tenant; existing key files retain their explicit permissions. Credential rotation requires restart. There is no sandbox, general query compiler, funnel/retention operator, or operator dashboard yet.

Schemas are optional until first deployment, then enforced on all new ingestion paths. Each deployment checks stored events before atomic activation. Synchronous checks have hard limits of 100,000 events, 64 MiB property JSON, 2,000,000 validator visits, and five elapsed seconds checked between native queries/rows. They occupy the shared owner queue and cannot forcibly cancel native work. Larger deployments fail safely; no background staged validator or data-rewriting migration is implemented.

Query/mutation references bind fixed operations and do not upload or execute handlers. Named API types flow through imports rather than generated files. The declared `events` table does not create new physical tables, typed columns, or indexes. Deployment/version records are retained indefinitely. These are explicit limits against the full developer contract.

Events, receipts, and journal entries are retained indefinitely. Deletion and retention are not implemented, and manual truncation would break the contract. The server drops native snapshots before replying, but native database execution/memory limits and low-level snapshot lifetimes are not forcibly enforced. A response timeout does not cancel an already executing native transaction.

The first server serializes reads, subscription refreshes, and writes on one owner queue. It has no reserved interactive lanes or per-tenant rate/fairness controls yet; slow reads can delay ingestion. WebSocket notifications coalesce, but query execution is not yet shared across connections and separate sockets are not one snapshot group. These are implementation limits against the broader design, not claims that those design gates are complete.

The current staged conflict/deduplication queries need large-dataset profiling. A passing small benchmark does not establish that they scale to the design's target. The one-tenant benchmark also does not validate competing readers, many distinct subscriptions, or realistic data distributions.

## Next work

1. Extend unclean-exit recovery testing to termination during I/O, and validate snapshot lifetime limits and large-table deduplication behavior.
2. Profile the server path and introduce bounded parallel reads and fair admission before making throughput/freshness claims.
3. Extend subscription groups, shared execution, stalled-client stress tests, and resumable replay after defining journal retention.
4. Extend schema deployment to background staged validation and compatible data/physical-column/index migrations, then isolated application functions. Extend React validation to real browser rendering/hydration.
5. Expand the benchmark to skewed tenants, concurrent reads, more views, and larger retained datasets before making the final engine decision.
