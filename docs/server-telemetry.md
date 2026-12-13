# Operator telemetry

Set `ANALYTICS_TELEMETRY_INTERVAL_MS` to 100–60000 to emit one JSON line periodically to daemon stderr. Zero, the default, disables reporting. Invalid values reject startup before opening the database. This uses a dedicated sampling thread and requires no service or sidecar. Operators must continuously drain stderr: a blocked log sink can block reporting and delay shutdown while the reporter joins. Reporting is diagnostic, not a hard shutdown or resource bound.

Trusted Rust hosts can call `AnalyticsServer::telemetry_snapshot()` directly. There is no telemetry HTTP route and no new credential permission. Global measurements must not be exposed to tenant read keys. Samples contain fixed counter names, process ID, uptime, and resource values; they omit tokens, tenant identifiers, query arguments, events, and SQL. Existing non-JSON startup/error diagnostics can still appear on stderr.

Each JSON sample has `type: "analytics_telemetry"`, `formatVersion: 1`, `pid`, `elapsedMs`, `process`, `counters`, `gauges`, and the additive `reads` object. Uptime is monotonic time since server construction. Transport counters are cumulative since that server instance started; read counters belong to its shared coordinator/read pool and can predate server construction. Process CPU can also include earlier work. Individual atomic counters, gauges, and resource calls are sampled separately, so a sample is not a transactional snapshot. Recreating the owning instance resets its counters. Unknown resource values are JSON null, never zero substituted for unavailable data.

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
| `socket_pongs` | Pong received inside evaluation or the outer session loop |

`gauges.httpActive` and `gauges.websocketsActive` are occupied admission permits, including in-progress or unauthenticated work. Counters distinguish selected overload/deadline layers; they are not a census of every socket close, HTTP error, Ping/Pong send, mutation rejection, or native queue lifetime. `socket_peer_closed` excludes peer teardown handled outside evaluation. There are no per-key labels or tenant metrics.

## Foreground read lifecycle

`reads` combines fixed queries, subscription setup, and refresh across the foreground pool. It excludes writer/staging/direct trusted Engine snapshots, connection cloning before snapshot construction, and transport admission waits. Counters and timing sums use unsigned 64-bit integers; collectors must handle their JSON number precision appropriately at long lifetimes.

| Field | Meaning |
| --- | --- |
| `admitted` | Work successfully placed in the foreground read queue |
| `overloaded`, `unavailable` | Queue admission rejected for quota/capacity or queue closure |
| `waiting` | Current queued entries, including entries not yet reclaimed after cancellation/expiry |
| `dequeued` | Entries removed to a worker; a subsequent cancellation can still skip snapshot creation |
| `discarded` | Entries reclaimed or rejected while queued, including shutdown draining |
| `activeSnapshots` | Snapshot construction attempts currently inside BEGIN/catalog/evaluation/cleanup; includes failed opens until cleanup finishes |
| `queueWait` | Time from submission just before queue admission through dequeue or queued discard; includes admission-lock contention |
| `snapshotLifetime` | Time from snapshot guard construction before BEGIN through rollback and native connection destruction |
| `snapshotCleanup` | Time from snapshot Drop entry, including watchdog unregister fencing, rollback, and native connection destruction |

Each timing object has `count`, `sumUs`, `maxUs`, `upperBoundsUs`, and `bucketCounts`. Durations are whole microseconds rounded down. Buckets are disjoint, with inclusive upper bounds `[100, 1000, 10000, 100000, 1000000, 5000000, null]`; the final null means greater than five seconds. They are not cumulative Prometheus buckets or exact percentiles. `sumUs / count` is the mean of completed observations only. In-flight work has no completed duration, so inspect active/waiting gauges as well. At quiescence after all accepted work leaves the queue, `admitted = dequeued + discarded = queueWait.count`; live samples may transiently differ because atomics are read separately.

The lifetime guard is the snapshot's final field. It records completion after the native connection has been destroyed, including constructor-error and interrupted-read paths. This relies on [Rust's documented destructor ordering](https://doc.rust-lang.org/reference/destructors.html#destructors.operation): the Drop body runs before fields, which then drop in declaration order. Instrumentation preserves unregister-before-rollback/disconnect ordering. Cleanup duration does not include cancellation-to-native-return delay or prove a hard bound; no cancellation-to-release histogram or oldest-active-age gauge exists yet. These measurements add no database writes or query arguments to diagnostics. Counter/timing overhead has not been independently quantified.

The [mixed benchmark](mixed-workload-benchmark.md) drains stderr and stores only recognized telemetry JSON from its owned first daemon. Its CPU summary spans sampled daemon lifetime, including warmup/drain, rather than exactly matching the load interval. Resource/counter overhead is part of the instrumented workload and has not been independently quantified.
