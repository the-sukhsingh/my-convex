# Implementation status

Updated: 12 December 2026.

## Current milestone

The durable engine now has a fixed authenticated HTTP/WebSocket transport and a bounded database-owner queue. Rust uses DuckDB 1.4.4 compiled from bundled native sources. The TypeScript schema/SDK and JavaScript function runtime remain subsequent milestones. See [server protocol version 1](server-protocol.md).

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
- Tenant-scoped API keys with separate read/ingest permissions and constant-time digest comparison.
- HTTP ingestion/query routes, JSON errors, body/deadline limits, and exact browser-origin checks.
- WebSocket authentication deadlines, connection limits, live updates, visibility advances, reconnect reset snapshots, and shutdown signals.
- An authentication-file generator that uses OS randomness, never prints keys, and refuses overwrites.

## Validation

Validated on Windows x86_64 with Rust 1.89.0 and the MSVC target:

- `cargo test --locked --offline -j 4`: 35 tests passed (5 library tests, 20 core integration/harness tests, and 10 live-server integration tests).
- `cargo clippy --locked --offline --all-targets -j 4 -- -D warnings`: passed.
- `cargo fmt --all --check`: passed.
- The owner-queue tests cover overload rejection, cancelled queued writes, durable commit notifications, accepted-work draining, and notification closure when the owner stops.
- Loopback HTTP/WebSocket tests cover authentication, scoped permissions, tenant isolation, retries/conflicts, body limits, slow-body deadlines, late-event updates, handoff/reconnect, origins, socket limits/authentication deadlines, version rejection, and shutdown.
- Credential-generation tests verify key shape, non-disclosure to stdout/stderr, refusal to overwrite existing files, and Unix file-mode assertions when running on Unix.
- A separate executable smoke check generated a temporary key, launched the actual daemon on an ephemeral loopback port, loaded its scoped configuration, and verified HTTP ingestion/replay/query. The temporary daemon, key, and log were removed afterwards.

Windows compilation reported nonfatal incremental-cache hard-link failures and copied those artifacts instead. Tests and Clippy still exited successfully. CLI binaries have no empty duplicate test harnesses; executable behavior remains covered by integration/smoke checks.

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

This is a server prototype with scoped static API keys, not application user sessions. The generated development key grants read/ingest for one tenant. Credential rotation requires restart. There is no TypeScript schema/SDK, sandbox, arbitrary query compiler, funnel/retention operator, or operator dashboard yet.

Events, receipts, and journal entries are retained indefinitely. Deletion and retention are not implemented, and manual truncation would break the contract. The server drops native snapshots before replying, but native database execution/memory limits and low-level snapshot lifetimes are not forcibly enforced. A response timeout does not cancel an already executing native transaction.

The first server serializes reads, subscription refreshes, and writes on one owner queue. It has no reserved interactive lanes or per-tenant rate/fairness controls yet; slow reads can delay ingestion. WebSocket notifications coalesce, but query execution is not yet shared across connections and separate sockets are not one snapshot group. These are implementation limits against the broader design, not claims that those design gates are complete.

The current staged conflict/deduplication queries need large-dataset profiling. A passing small benchmark does not establish that they scale to the design's target. The one-tenant benchmark also does not validate competing readers, many distinct subscriptions, or realistic data distributions.

## Next work

1. Extend unclean-exit recovery testing to termination during I/O, and validate snapshot lifetime limits and large-table deduplication behavior.
2. Profile the server path and introduce bounded parallel reads and fair admission before making throughput/freshness claims.
3. Extend subscription groups, shared execution, stalled-client stress tests, and resumable replay after defining journal retention.
4. Introduce the TypeScript schema/validator contract and client bindings over the versioned transport without executing untrusted JavaScript in the server process.
5. Expand the benchmark to skewed tenants, concurrent reads, more views, and larger retained datasets before making the final engine decision.
