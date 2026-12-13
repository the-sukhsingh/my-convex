# Full-session TCP backpressure checks

These private Rust fixtures run the real Axum router, authentication, upgrade, native subscription evaluation, result serialization, TCP send, timeout, socket admission, and reset recovery on loopback. No send hook or in-memory transport replaces the session.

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

This exercises backpressure during initial snapshot delivery. Refresh-send stalls, shutdown during blocked sends, hours-long soaks, process-memory trend analysis, release/Linux runs and separate load hosts remain additional gates. These checks establish neither throughput/freshness SLOs nor a hard RSS, TCP-buffer, or native-cleanup bound. The [implementation status](implementation-status.md) records executed results.
