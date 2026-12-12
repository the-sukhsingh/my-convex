# Implementation status

Updated: 12 December 2026.

## Current milestone

Phase 0 engine spike and the first durable core slice. Rust uses DuckDB 1.4.4 compiled from bundled native sources. The TypeScript developer experience remains a subsequent milestone; no JavaScript sandbox or network service is claimed.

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

## Validation

Validated on Windows x86_64 with Rust 1.89.0 and the MSVC target:

- `cargo test --locked --offline -j 4`: 21 tests passed (1 library test and 20 integration/harness tests), including abrupt subprocess exit, WAL recovery, and lost-ack retry.
- `cargo clippy --locked --offline --all-targets -j 4 -- -D warnings`: passed.
- `cargo fmt --all --check`: passed.
- The CLI demo produced an initial snapshot, committed update, refreshed result, and idempotent retry.
- Separate CLI processes ingested, reopened, queried, and replayed a persistent database while preserving the full signed 64-bit amount value.
- A 10,000-event in-memory smoke run verified its final count. Its timing overlapped Clippy and is not treated as a clean performance measurement.

The 1-million, 10-million, and 100-million-event workloads, concurrent capacity targets, Linux build, and engine comparison have not been validated.

### Persistent smoke measurement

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

This is a trusted local prototype. Tenant scoping is implemented; authentication is not. There is no HTTP/WebSocket server, automatic refresh scheduler, bounded server queue, TypeScript schema/SDK, sandbox, arbitrary query compiler, funnel/retention operator, or operator dashboard yet.

Events, receipts, and journal entries are retained indefinitely. Deletion and retention are not implemented, and manual truncation would break the contract. Snapshot lifetimes and database resource use are not yet enforced. Keep snapshots short and use test data.

The current staged conflict/deduplication queries need large-dataset profiling. A passing small benchmark does not establish that they scale to the design's target. The one-tenant benchmark also does not validate competing readers, many distinct subscriptions, or realistic data distributions.

## Next work

1. Extend unclean-exit recovery testing to termination during I/O, and validate snapshot lifetime limits and large-table deduplication behavior.
2. Add the bounded owner queue, authenticated HTTP ingestion/query endpoints, and commit notifications.
3. Add WebSocket delivery with reconnect, backpressure, and versioned snapshot transitions.
4. Introduce the TypeScript schema/validator contract and client bindings without executing untrusted JavaScript in the server process.
5. Expand the benchmark to skewed tenants, concurrent reads, more views, and larger retained datasets before making the final engine decision.
