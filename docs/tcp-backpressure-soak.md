# Full-session TCP backpressure checks

These private Rust fixtures run the real Axum router, authentication, upgrade, native subscription evaluation, result serialization, data-send helper, socket admission and reset recovery on loopback TCP. The original initial-send soak forwards I/O directly. The newer refresh/shutdown regressions impose deterministic backpressure at the accepted-stream I/O boundary, as described below; they execute the complete session rather than substituting a send result.

Run the normal one-cycle regression:

```powershell
cargo test --locked --offline --lib server::read_tests::tcp::full_sessions_reclaim_tcp_backpressure_and_reset_without_snapshot_leaks -j 4 -- --exact --nocapture
```

Run the longer opt-in test separately, without concurrent builds or workloads:

```powershell
cargo test --locked --offline --lib server::read_tests::tcp::three_minute_tcp_backpressure_soak -j 4 -- --ignored --exact --nocapture
```

The longer test is ignored by the normal suite. Its monotonic soak clock starts after seeding and initial healthy reset verification. It repeats complete cycles until at least 180 seconds have elapsed; it ends at a cycle boundary. An outer 300-second fixture timeout includes setup and shutdown. The normal case has a 90-second outer guard. These guards do not establish production cleanup deadlines.

Each run seeds 8,000 minute buckets with a 240-byte event name through eight coordinated batches. The serialized query result is larger than 2 MiB and below the 4 MiB wire cap; the summary's `snapshotBytes` excludes the WebSocket envelope/framing. The fixture requests a 4 KiB listener send buffer and 4 KiB receive buffers on two deliberately unread TCP clients. Operating systems can round or adjust buffer requests; this is not a socket-memory ceiling. The fixture has two socket slots, a ten-second send deadline, a sixty-second heartbeat interval and a thirty-second native read budget. Production defaults and socket settings are unchanged.

Both peers submit valid subscriptions, then remain open without polling. Before any send failure, the test requires both native snapshots to finish, zero queued/active native reads, and two occupied socket permits. A third upgrade must receive HTTP 503. During the stall, both tenants ingest an event with deliberately colliding event/request IDs and replay their receipts. HTTP queries and the other tenant's query must still return exact scoped counts and the expected global commit head. The peers are retained until both data-send failures release their socket permits, preventing client teardown from substituting for backpressure.

After each cycle, a healthy client resubmits the same wide query and receives a full reset. It verifies the exact head, number of rows, total count and integer amount sum across the entire result. Queue accounting must balance, native snapshots must be inactive, and heartbeat expiry/native deadline counters must remain zero. The fixture then starts another pair of stalled sessions. One `tcp_soak` JSON summary reports completed cycles, elapsed soak time, payload bytes, progress writes, replays, send failures and verification success; it contains no credentials.

Two further normal-suite regressions exercise blocked refresh delivery and shutdown:

```powershell
cargo test --locked --offline --lib server::read_tests::tcp::blocked_refresh_send_times_out_then_resets_to_all_acknowledged_writes -j 4 -- --exact
cargo test --locked --offline --lib server::read_tests::tcp::shutdown_drops_backpressured_initial_and_refresh_sends_before_the_send_deadline -j 4 -- --exact
```

The refresh test consumes an empty initial snapshot, then stops polling before eight ingestion batches build the wide result. An auxiliary unread initial-snapshot client adds pressure. The test-only listener forwards the first 1,024 outbound bytes of each accepted connection to the real TCP stream, then returns `Pending` permanently on further nonempty writes. That budget includes the HTTP upgrade and, for the refresh peer, its empty baseline; a prefix of the large data frame is transmitted before the stall. No release notification exists: timeout or shutdown must wake the task. The budget is captured at accept time; disabling it for subsequent healthy connections cannot release an already stalled send. Ordinary tests and the original soak use an unlimited budget.

This avoids relying on buffer-size requests: Windows loopback probes could accept even a near-limit frame without a sustained I/O wait. A zero-send-buffer variant did not meet the shutdown fixture guard and is not supported by these results. The deterministic adapter establishes cooperative transport behavior, not kernel-only TCP flow control or OS cancellation guarantees. It adds no runtime dependency or production listener setting.

The `dataSendsActive` I/O-stage gauge must reach two alongside released native snapshots and two occupied socket slots. Further writes, receipt replay and HTTP reads complete during the refresh workload. Both thirty-second data-send budgets expire before client teardown; a new reset must include all acknowledged events at commit 9.

The shutdown test runs initial and refresh backpressure against fresh persistent databases, with an auxiliary initial send in each case. Durable-write checks precede the final observation of two active data writes, so a gap between sends cannot masquerade as blocked sends. Unread peers remain alive while server/worker shutdown and upgrade-task reclamation must complete within a five-second fixture guard, before the configured thirty-second send budget. Socket permits, data sends and native snapshots clear; physical reopen through a new coordinator verifies the acknowledged head, event counts, integer sums and original receipt replay. Initial/refresh data sends now observe shutdown after synchronous JSON encoding and while awaiting I/O, abandon pending frames and drop their transports without appending Close behind them. Intentional abandonment increments `data_send_failures`. Ordinary control/error sends keep their existing deadlines, and native cleanup remains cooperative.

Hours-long soaks, process-memory trend analysis, release/Linux runs and separate load hosts remain additional gates. These checks establish neither throughput/freshness SLOs nor a hard RSS, TCP-buffer, or native-cleanup bound. The [implementation status](implementation-status.md) records executed results.
