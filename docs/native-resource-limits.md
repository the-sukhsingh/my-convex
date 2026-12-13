# Native resource budgets

Every production engine now opens DuckDB with explicit instance-wide budgets, before catalog initialization and before creating writer, foreground-reader, or staged-reader connections. `Engine::open`, `Coordinator::start`, and `start_with_read_timeout` use the defaults below. This replaces implicit native host-dependent memory, spill, and thread defaults; it is a material execution-policy change, without a storage-format change.

| Daemon environment variable | Default | Accepted values |
| --- | --- | --- |
| `ANALYTICS_MEMORY_LIMIT_BYTES` | `536870912` (512 MiB) | 16777216 through 9223372036854775807 bytes |
| `ANALYTICS_MAX_TEMP_BYTES` | `1073741824` (1 GiB) | 0 through 9223372036854775807 bytes; zero disables spilling |
| `ANALYTICS_NATIVE_THREADS` | `2` | 1 through 256 |
| `ANALYTICS_TEMP_DIRECTORY` | DuckDB's default for the database | Nonempty UTF-8 filesystem path without NUL |

Numeric variables accept decimal digits only. Units, signs, whitespace, overflow, and out-of-range budgets fail startup. Invalid budget/path syntax rejects before opening or creating the database. A syntactically valid directory may still fail when native storage first needs it; startup does not reserve capacity or prove filesystem permissions. Relative paths resolve against the daemon's working directory. Paths go through DuckDB's configuration API; they never enter SQL text. Changes require restart.

The pinned native version needs a spill-limit workaround. Its opening configuration records `maximum_swap_space`, and `current_setting` reports that value, but the buffer manager does not inherit it. Immediately after native open, the engine issues a fixed `SET GLOBAL max_temp_directory_size` statement containing only the validated decimal byte count. This updates the actual spill manager before application catalog initialization, migrations, or reader creation. The [pinned setter](https://github.com/duckdb/duckdb/blob/v1.4.4/src/main/settings/custom_settings.cpp) distinguishes configuration-only setup from the runtime buffer-manager update. Exhaustion tests verify enforcement rather than relying only on reported settings. Native WAL recovery runs inside the preceding open call, so this workaround does not establish the requested spill cap during that bootstrap phase; an OS/filesystem limit is needed to bound that phase independently.

Generate credentials using the [local server setup](server-protocol.md#start-locally) before this example:

```powershell
$env:ANALYTICS_AUTH_FILE = (Resolve-Path data/auth.json).Path
$env:ANALYTICS_MEMORY_LIMIT_BYTES = "536870912"
$env:ANALYTICS_MAX_TEMP_BYTES = "1073741824"
$env:ANALYTICS_NATIVE_THREADS = "2"
$env:ANALYTICS_TEMP_DIRECTORY = "E:\analytics-spill\my-project"
New-Item -ItemType Directory -Force -Path $env:ANALYTICS_TEMP_DIRECTORY | Out-Null
cargo run --bin analytics-db-server -- data/analytics.duckdb 127.0.0.1:3210
```

Use a dedicated spill directory for each running database instance. Keep it separate from credentials and application files, provision space for it, and restrict filesystem access. Do not change/delete files inside a live spill directory. The budget governs DuckDB-managed spill files; it does not reserve free space or impose a filesystem/volume quota. The durable database, WAL, backups, and unrelated files do not count toward it.

Rust callers can supply `NativeLimits` to `Engine::open_with_limits(path, &limits)` or `Coordinator::start_with_limits(path, capacity, read_timeout, limits)`. No raw connection or client SQL capability is added. The CLI uses default limits; custom CLI flags remain future work.

## Scope and failure behavior

The memory setting constrains DuckDB's buffer manager. Allocations outside it, Rust/JavaScript state, network buffers, and native cleanup can consume additional memory. A thread budget configures DuckDB's execution scheduler; it does not bound all process threads. These limits are shared by ingestion, foreground queries, and staged validation, rather than multiplied per connection or reserved per tenant. A large query can still compete with a writer. DuckDB documents these [memory limitations](https://duckdb.org/docs/current/operations_manual/limits) and [spill behavior](https://duckdb.org/2024/07/09/memory-management).

Native resource failures return the existing redacted HTTP 500 / WebSocket `database_error`. There is no production error classification by matching native diagnostic strings and no automatic resource-error reconnect policy. Native analytical errors return after snapshot cleanup and discard partial results/cursor movement. An earlier deadline or cancellation can determine the returned error instead. Accepted mutations retain their transactional commit/receipt rules; a response timeout still cannot establish rollback.

Staged jobs retain their existing durable failure/cancellation policy and share the same native budgets. Page payload/time checks and foreground deadlines provide separate controls; neither creates a hard process-memory or native cleanup boundary. For hard process resource isolation, use OS/container controls with measured headroom. Process termination requires recovery and receipt-based retry.

## Validation boundary

Pinned DuckDB 1.4.4 tests inspect settings on the writer, a snapshot, and a maintenance clone. A fixed four-million-group aggregation exercises memory exhaustion with spilling disabled. A separate fixed million-row sort uses DuckDB's session-local `debug_force_external` testing setting and consumes sorted rows directly to preserve the order-dependent plan: a tiny spill allowance rejects it and a larger allowance completes with the exact expected result. This setting exists only in compiled test fixtures and is not enabled in production. Tests repeat resource errors through query/setup/refresh on one available native worker, then verify ingestion, exact counts, fresh commit IDs, cleanup, and physical reopen. Daemon tests reject invalid configuration before creating a database and recover an acknowledged HTTP write after abrupt exit under explicit limits.

These fixtures establish the tested behavior on Windows x86_64. They do not measure RSS ceilings, spill high-water marks, operating-system thread counts, fairness under load, Linux operation, or production capacity. Earlier benchmark results predate these explicit defaults and are not performance evidence for this configuration.
