# Operator telemetry

Set `ANALYTICS_TELEMETRY_INTERVAL_MS` to 100–60000 to emit one JSON line periodically to daemon stderr. Zero, the default, disables reporting. Invalid values reject startup before opening the database. This uses a dedicated sampling thread and requires no service or sidecar. Operators must continuously drain stderr: a blocked log sink can block reporting and delay shutdown while the reporter joins. Reporting is diagnostic, not a hard shutdown or resource bound.

Trusted Rust hosts can call `AnalyticsServer::telemetry_snapshot()` directly. There is no telemetry HTTP route and no new credential permission. Global measurements must not be exposed to tenant read keys. Samples contain fixed counter names, process ID, uptime, and resource values; they omit tokens, tenant identifiers, query arguments, events, and SQL. Existing non-JSON startup/error diagnostics can still appear on stderr.

Each JSON sample has `type: "analytics_telemetry"`, `formatVersion: 1`, `pid`, `elapsedMs`, `process`, `counters`, and `gauges`. Uptime is monotonic time since server construction. Counters are cumulative since that server instance started; process CPU can include work before server construction. Individual atomic counters, gauges, and resource calls are sampled separately, so a sample is not a transactional snapshot. Restart resets counters. Unknown resource values are JSON null, never zero substituted for unavailable data.

## Process measurements

| Field | Meaning |
| --- | --- |
| `process.cpuMs` | Cumulative user plus kernel/system CPU milliseconds across the process's threads |
| `process.rssBytes` | Current resident working set on Windows; Linux `VmRSS`; null when unavailable |
| `process.privateBytes` | Windows private committed bytes; null on other platforms |

Windows uses the current-process handle with [GetProcessTimes](https://learn.microsoft.com/windows/win32/api/processthreadsapi/nf-processthreadsapi-getprocesstimes) and [K32GetProcessMemoryInfo](https://learn.microsoft.com/en-us/windows/win32/api/psapi/nf-psapi-getprocessmemoryinfo). Its [memory counters](https://learn.microsoft.com/en-us/windows/win32/api/psapi/ns-psapi-process_memory_counters_ex) distinguish resident working set from private commit charge. Unix CPU uses [`getrusage(RUSAGE_SELF)`](https://man7.org/linux/man-pages/man2/getrusage.2.html); Linux RSS reads `/proc/self/status`. No subprocess is spawned per sample. The Windows x86_64 path has been executed; Unix compilation/execution remains a separate validation gate.

CPU percentage is `100 * delta(cpuMs) / delta(elapsedMs)`: 200% means two CPU cores on average, not 200% of the machine. Process memory includes allocations outside DuckDB's buffer manager. Sampled peaks can miss short spikes; private commit is not resident memory. These values establish neither container quotas nor per-tenant resource attribution. See [native budgets](native-resource-limits.md) for the different scope of engine limits.

## Transport counters

| Counter | Increment point |
| --- | --- |
| `http_requests` | Request enters the HTTP admission middleware |
| `http_rejected` | HTTP work semaphore rejects admission |
| `http_timeouts` | Outer HTTP processing deadline expires |
| `query_attempts`, `query_overloaded` | Authenticated query submitted; query returns coordinator Busy |
| `setup_attempts`, `setup_overloaded` | Initial subscription evaluation attempted; setup returns Busy |
| `refresh_attempts`, `refresh_overloaded` | Established subscription evaluation attempted; refresh returns Busy |
| `refresh_deferred` | Busy refresh retained for another admission attempt |
| `refresh_admission_timeouts` | Dirty subscription exhausts its admission retry window |
| `socket_sessions` | Upgraded session enters the handler, including unauthenticated sessions |
| `socket_limit_rejected` | Upgrade rejected by the socket semaphore |
| `socket_native_deadlines` | Setup/refresh returns native read-budget exhaustion |
| `socket_transport_deadlines` | Outer setup/refresh evaluation deadline expires |
| `socket_database_errors` | Setup/refresh returns a database error |
| `socket_peer_closed` | Peer teardown observed inside the evaluation helper |
| `data_send_failures` | Initial snapshot, update, or advance send fails/times out |
| `heartbeat_expired` | Session's heartbeat grace period expires |

`gauges.httpActive` and `gauges.websocketsActive` are occupied admission permits, including in-progress or unauthenticated work. Counters distinguish selected overload/deadline layers; they are not a census of every socket close, HTTP error, Ping/Pong send, mutation rejection, or native queue lifetime. `socket_peer_closed` excludes peer teardown handled outside evaluation. There are no queue-delay histograms, active-native-snapshot gauges, per-key labels, or tenant metrics yet.

The [mixed benchmark](mixed-workload-benchmark.md) drains stderr and stores only recognized telemetry JSON from its owned first daemon. Its CPU summary spans sampled daemon lifetime, including warmup/drain, rather than exactly matching the load interval. Resource/counter overhead is part of the instrumented workload and has not been independently quantified.
