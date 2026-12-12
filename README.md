# Reactive analytics database

An early Rust/DuckDB prototype of a self-hostable analytical database with a Convex-inspired TypeScript workflow. It includes an authenticated HTTP/WebSocket server, durable server-enforced event schemas with background staged validation, query/mutation references, a reactive TypeScript SDK, and optional React hooks. Isolated function execution remains future work.

Read the [system design](docs/system-design.md), [core contract](docs/api-contract.md), [server protocol](docs/server-protocol.md), [TypeScript guide](docs/typescript-sdk.md), [schema deployment guide](docs/schema-deployment.md), and [implementation status](docs/implementation-status.md).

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

## Run the server

```powershell
cargo run --bin analytics-db-server -- init-auth data/auth.json my-project
$env:ANALYTICS_AUTH_FILE = (Resolve-Path data/auth.json).Path
cargo run --bin analytics-db-server -- data/analytics.duckdb 127.0.0.1:3210
```

The generated operator key is saved to the ignored data directory, never printed, and grants read/ingest/deploy for `my-project`. Provision separate narrow keys for collectors and authorized dashboards. The command refuses to overwrite an existing key file. See the [protocol guide](docs/server-protocol.md) for scoped keys, HTTP examples, allowed browser origins, WebSocket authentication, limits, and graceful shutdown. Default access is loopback; remote deployment needs TLS and proxy connection limits.

## Current boundaries

Implemented: atomic batches, tenant-scoped event/request deduplication, exact minute count/sum rollups, pinned snapshots, durable journal invalidation, a bounded database-owner queue, scoped API keys, HTTP ingestion/query/schema endpoints, WebSocket updates/reconnect snapshots, local CLI commands, typed SDK validation/references, server schema deployment/compatibility checks, and React query/mutation hooks.

Pending: data/physical-index migrations, generated function deployment, user-session authentication, sandboxed functions, funnels, retention queries, deletion/TTL jobs, bounded journal replay, query caching/sharing, general parallel read scheduling, mixed-workload benchmarks, and Docker packaging.

## TypeScript development

With Node 22.15 or newer:

```sh
npm ci --ignore-scripts
npm test
cargo build --locked --bin analytics-db-server
npm run test:server
```

The [typechecked example](examples/product-analytics.ts) defines event properties, named `mutation`/`query` references, a background deployment helper, typed calls, and a live listener. Submit `admin.stageSchema(schema, { requestId, expectedVersion: 0n })`, then wait and check for active state with `admin.waitForSchemaStage(requestId)`. The [staging guide](docs/staged-schema-validation.md) covers durable progress, concurrent ingestion, cancellation, scan budgets, and the automatic physical format-3 upgrade. The [SDK guide](docs/typescript-sdk.md) covers React hooks, exact bigint values, retry identities, and reconnect semantics. Deployment sends data, not executable application JavaScript.
