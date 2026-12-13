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
| `data_send_failures` | Initial snapshot, update, or advance send fails, times out, or is abandoned for server shutdown |
| `heartbeat_expired` | Session's heartbeat grace period expires |
| `socket_pongs` | Pong received inside evaluation or the outer session loop |

`gauges.httpActive` and `gauges.websocketsActive` are occupied admission permits, including in-progress or unauthenticated work. Counters distinguish selected overload/deadline layers; they are not a census of every socket close, HTTP error, Ping/Pong send, mutation rejection, or native queue lifetime. `socket_peer_closed` excludes peer teardown handled outside evaluation. There are no per-key labels or tenant metrics.

`gauges.dataSendsActive` counts initial-snapshot and refresh sends in the size-check/TCP-write stage. It excludes evaluation, construction and synchronous serialization of the JSON value, and independent control/error sends. Shutdown is checked after encoding as well as while awaiting I/O. A drop guard decrements the gauge on completion, timeout, shutdown or task teardown. It has no tenant/query labels and performs no database writes. Like other diagnostics, it is sampled separately from counters: a zero value does not prove that a peer received a complete frame. A data send interrupted by shutdown drops its transport rather than attempting Close behind a partial frame; its normal handler exit increments `data_send_failures`. Forced teardown of the entire handler can bypass that failure counter while still releasing the gauge.

## Foreground read lifecycle

`reads` combines fixed queries, subscription setup, and refresh across the foreground pool. It excludes writer/staging/direct trusted Engine snapshots and transport admission waits. Snapshot ages/lifetimes begin after connection cloning and watchdog registration; stop-to-release can begin earlier if a stop was recorded during that startup. Counters and timing sums use unsigned 64-bit integers; collectors must handle their JSON number precision appropriately at long lifetimes.

| Field | Meaning |
| --- | --- |
| `admitted` | Work successfully placed in the foreground read queue |
| `overloaded`, `unavailable` | Queue admission rejected for quota/capacity or queue closure |
| `waiting` | Current queued entries, including entries not yet reclaimed after cancellation/expiry |
| `dequeued` | Entries removed to a worker; a subsequent cancellation can still skip snapshot creation |
| `discarded` | Entries reclaimed or rejected while queued, including shutdown draining |
| `activeSnapshots` | Snapshot construction attempts currently inside BEGIN/catalog/evaluation/cleanup; includes failed opens until cleanup finishes |
| `oldestSnapshotAgeUs` | Age of the oldest currently registered snapshot construction/evaluation/cleanup; null when none remain |
| `stoppingSnapshots` | Active snapshots whose request has a recorded cancellation, deadline, or shutdown stop |
| `oldestStoppingSnapshotAgeUs` | Time since the earliest recorded stop among active snapshots; null when none have a recorded stop |
| `queueWait` | Time from submission just before queue admission through dequeue or queued discard; includes admission-lock contention |
| `snapshotLifetime` | Time from snapshot guard construction before BEGIN through rollback and native connection destruction |
| `snapshotCleanup` | Time from snapshot Drop entry, including watchdog unregister fencing, rollback, and native connection destruction |
| `stopToRelease.cancelled`, `.deadline`, `.shutdown` | Completed time from the request's first recorded stop through native connection destruction, grouped by that first cause |

Each timing object has `count`, `sumUs`, `maxUs`, `upperBoundsUs`, and `bucketCounts`. Durations are whole microseconds rounded down. Buckets are disjoint, with inclusive upper bounds `[100, 1000, 10000, 100000, 1000000, 5000000, null]`; the final null means greater than five seconds. They are not cumulative Prometheus buckets or exact percentiles. `sumUs / count` is the mean of completed observations only. In-flight work has no completed duration, so inspect active/waiting gauges as well. At quiescence after all accepted work leaves the queue, `admitted = dequeued + discarded = queueWait.count`; live samples may transiently differ because atomics are read separately.

The lifetime guard is the snapshot's final field. It records completion after the native connection has been destroyed, including constructor-error and interrupted-read paths. This relies on [Rust's documented destructor ordering](https://doc.rust-lang.org/reference/destructors.html#destructors.operation): the Drop body runs before fields, which then drop in declaration order. Instrumentation preserves unregister-before-rollback/disconnect ordering. Cleanup duration starts at Drop entry; stop-to-release also includes any native execution delay between the recorded stop and Drop.

The first stop's cause and monotonic timestamp are published together and never reset by later watchdog ticks, competing causes, or future drops. A deadline duration starts when the watchdog or request path records expiry, rather than at the scheduled deadline; detection delay is excluded. Cancellation starts when server-side future teardown records the stop, rather than when a client sends an abort. Shutdown starts when the active request records shutdown, rather than when the operator initiates shutdown. A stop already recorded before snapshot construction can include part of connection startup. Stops recorded during rollback/disconnect count; observations after the guard's release timestamp do not. These are first-cause diagnostics, not counters of all cancellation attempts or of wire error codes.

Sampling and final guard destruction inspect already recorded stops without detecting new deadline expiry. In particular, dropping the async cancellation guard after a successful native result must not manufacture a cancelled snapshot. Queued work that never constructs a snapshot has no stop-to-release observation. A deadline first detected by the final result check after native release can still produce a deadline error without a stopped-snapshot timing. Stops not yet published at the release sample can also be missed. There is no equality promised between transport error counters and stop-to-release counts.

Live ages use a small mutex-protected registry bounded by the foreground worker count (currently two), with no request, tenant, or query labels. Registry access does not acquire a watchdog identity lock, call native code, or perform I/O. The active count and ages share one registry sample; stop publication and completed timing counters can race that sample. Microsecond ages round down and are null when absent, so zero is a valid present age. A stopping snapshot remains active through rollback and connection destruction. An unfinished or stuck read contributes live age but no completed stop-to-release timing; inspect both. None of these measurements proves a hard cleanup bound, worker availability during connection cloning, per-tenant attribution, or reclamation of historical storage. Instrumentation adds no database writes, and its overhead has not been independently quantified.

The [mixed benchmark](mixed-workload-benchmark.md) drains stderr and stores only recognized telemetry JSON from its owned first daemon. Its CPU summary spans sampled daemon lifetime, including warmup/drain, rather than exactly matching the load interval. Resource/counter overhead is part of the instrumented workload and has not been independently quantified.
