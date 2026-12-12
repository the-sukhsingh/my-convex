# Reactive analytics database

An early Rust/DuckDB prototype of a self-hostable analytical database with a Convex-inspired TypeScript workflow. The product API and TypeScript runtime are still planned; the first implemented slice is a local Rust library and CLI.

Read the [system design](docs/system-design.md), [implemented core contract](docs/api-contract.md), and [implementation status](docs/implementation-status.md).

## Requirements

- Rust 1.89 or newer, including Cargo.
- A C++ toolchain for bundled DuckDB: Visual Studio C++ Build Tools on Windows, or a supported C++ compiler on Linux/macOS.
- Network access for the initial Cargo dependency download.

DuckDB is compiled from pinned native sources. The first build can take tens of minutes on a development machine; later Rust-only builds reuse Cargo's native cache.

## Run

```sh
cargo run --bin analytics-db -- demo
cargo test --locked
cargo clippy --locked --all-targets -- -D warnings
cargo fmt --all --check
```

The demo prints an initial snapshot, an ingestion receipt, a refreshed query result, and an idempotent retry. It uses an in-memory database unless you pass a database path. The same persistent demo is intentionally idempotent when rerun.

For a persistent database, create a local `data` directory, then use:

```sh
cargo run --bin analytics-db -- demo data/analytics.duckdb
cargo run --bin analytics-db -- query data/analytics.duckdb demo-project 0 120000
```

To ingest your own events, send a JSON array to standard input:

```json
[{"eventId":"event-1","subjectId":"user-1","event":"purchase","eventTimeMs":65000,"amountMicros":"9990000","properties":{}}]
```

POSIX shell:

```sh
cargo run --bin analytics-db -- ingest data/analytics.duckdb my-project request-1 < events.json
```

PowerShell:

```powershell
Get-Content -Raw events.json | cargo run --bin analytics-db -- ingest data/analytics.duckdb my-project request-1
```

The CLI is a trusted local administrative interface. It does not authenticate the supplied tenant name and should not be exposed as a remote service.

## Measure

```sh
cargo run --bin benchmark -- 10000 1000
cargo run --release --bin benchmark -- 100000 1000 data/benchmark.duckdb
```

Arguments are event count, batch size, and optional database path. Use a fresh database. The benchmark interleaves batches with one reactive query and checks the final event count. It reports throughput and commit percentiles, but it does not establish concurrent production capacity or crash durability.

## Current boundaries

Implemented: atomic batches, tenant-scoped event/request deduplication, exact minute count/sum rollups, pinned snapshots, durable journal invalidation, a local subscription primitive, and CLI commands.

Pending: HTTP/WebSocket transport, authorization, TypeScript schemas and generated SDK, sandboxed functions, funnels, retention queries, deletion/TTL jobs, bounded replay, query caching, mixed-workload benchmarks, and Docker packaging.
