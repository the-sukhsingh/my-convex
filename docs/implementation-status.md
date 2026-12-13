# Implementation status

Updated: 13 December 2026.

## Current milestone

The durable engine has authenticated transport, a bounded mutation owner, server-enforced schemas with resumable background validation, and a TypeScript SDK with optional React hooks. Rust uses DuckDB 1.4.4 compiled from bundled native sources. Isolated JavaScript function execution remains a subsequent milestone. See the [server protocol](server-protocol.md), [TypeScript guide](typescript-sdk.md), [schema deployment contract](schema-deployment.md), and [staging contract](staged-schema-validation.md).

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
- Tenant-scoped API keys with separate read/ingest/deploy permissions and constant-time digest comparison.
- HTTP ingestion/query routes, JSON errors, body/deadline limits, and exact browser-origin checks.
- WebSocket authentication deadlines, connection limits, live updates, visibility advances, reconnect reset snapshots, and shutdown signals.
- An authentication-file generator that uses OS randomness, never prints keys, and refuses overwrites.
- Strict immutable TypeScript validators, event-specific property inference, and deployable data-only schema descriptors.
- Named typed query/mutation references binding existing operations, without a code-generation or handler-deployment step.
- An ESM HTTP/WebSocket client with exact bigint boundaries, explicit mutation request IDs, bounded messages, cancellation, and reset-based reconnect.
- Optional React provider, query/state/mutation hooks, skip behavior, and lifecycle-owned subscriptions.
- A typechecked product-analytics example and end-to-end SDK tests against the native server.
- Durable tenant schema versions, expected-version checks, deployment receipts, compatibility scans, and server enforcement on every new ingestion path.
- Atomic schema activation/commit/journal writes, subscription visibility advances, and transactional physical format-1/2 to format-3 upgrades.
- SDK `deploySchema`/`getSchema` operations and a separate trusted deployment example.
- Durable staged jobs, a bounded separate native reader, checkpointed baseline validation, automatic resume, cancellation, and transactional forward checks on concurrent ingestion.
- SDK stage/status/cancel/wait methods with exact bigint counters and cancellation of polling independently from server execution.
- Companion ingestion commit markers written atomically with new event batches; no whole-deployment 100,000-row cap on the staged path.
- Job-scoped native reader interruption on explicit cancellation and shutdown, with cooperative cancellation checks and identity-guarded retry of native interruption.
- Target-specific MSVC `/EHsc` configuration and a build guard for bundled DuckDB exception cleanup.
- A bounded two-worker native read pool for fixed queries and subscription evaluations, independent of mutation admission and the staged-schema reader.
- Snapshot-based subscription evaluation/cursor refresh, independent foreground queue overload, and joining read workers during shutdown.
- Configurable admission-to-evaluation analytical deadlines, cancelled-future guards, and an independent native read watchdog with request-scoped interruption.
- Snapshot-owned registration that fences interruption before native rollback/disconnect, startup-error cleanup, active/queued read cancellation on shutdown, and WebSocket teardown handling during evaluation.
- Round-robin foreground read scheduling by trusted tenant, FIFO within a tenant, and a per-tenant waiting cap of half the global read capacity rounded up. Query/setup/refresh share the quota; abandoned entries are reclaimed before admission/dequeue, and reader exit rejects orphaned work.
- Explicit shared native buffer-manager memory, spill-storage, and execution-thread budgets applied before catalog initialization and reader cloning. `NativeLimits` and daemon environment variables replace implicit host-dependent defaults; see [native resource budgets](native-resource-limits.md).
- A bounded mixed HTTP/WebSocket load driver with a hot tenant, varying query ranges, duplicates/replays, late events, client cancellations, persistent reopen, and an independent commit-prefix result oracle. It records per-tenant/overall latency and outcomes, acknowledgment-to-subscription visibility, binary/driver hashes, and sampled file/client metrics. See the [benchmark guide](mixed-workload-benchmark.md).
- Aggregate read/write attempt pacing without catch-up bursts, process CPU measurements separate from client event-loop utilization, and operator-only native CPU/resident/private samples with transport-cause counters. The daemon reporter defaults off; the driver collects its owned daemon's samples. See [server telemetry](server-telemetry.md).
- Bounded deferral of established subscription refresh admission overload, preserving the cursor and a coalesced dirty flag without requiring another notification. Initial setup overload and accepted-read deadline/error behavior are unchanged. No reserved read priority or persistent replay cursor was added.
- Fixed-cardinality foreground queue wait/admission/discard telemetry and active/completed snapshot lifetime/cleanup measurements, including constructor errors and native interruption. Completion is recorded after native connection destruction; staging/direct Engine snapshots remain outside these metrics.
- Oldest active/stopping snapshot ages and completed stop-to-release distributions for the first recorded cancellation, deadline, or shutdown. Causes and timestamps publish together; successful-future teardown and never-started queued work do not create stopped-snapshot timings. Live state stays bounded by the native worker count and contains no tenant/query labels.
- A separate owned Node HTTP-reader process with private credential IPC, bounded outstanding attempt summaries, causal acknowledgment watermarks, its own CPU/RSS/event-loop samples, and forced-timeout/disconnect cleanup. The writer/subscription process still performs the final reference validation.
- Heartbeat liveness shared by both socket receive paths: Pongs received during evaluation refresh the session timestamp, avoiding false expiry under read pressure while preserving silent-peer expiry.

## Validation

Validated on Windows x86_64 with Rust 1.89.0 and the MSVC target:

- `cargo test --locked --offline -j 4`: 107 tests passed (58 library tests, 20 core integration/harness tests, 9 schema integration/harness tests, 13 live-server integration tests, 3 staging integration/harness tests, 1 parallel-read integration test, 1 native-error recovery test, and 2 native-budget/telemetry daemon integration tests). One opt-in three-minute TCP soak is ignored by this command; its earlier explicit run passed as described below and was not repeated for the refresh/shutdown increment.
- `cargo clippy --locked --offline --all-targets -j 4 -- -D warnings`: passed.
- `cargo fmt --all --check`: passed.
- The owner-queue tests cover overload rejection, cancelled queued writes, durable commit notifications, accepted-work draining, and notification closure when the owner stops.
- Reader barrier tests pin two real snapshots while ingestion commits, verify independent read/write overload, keep the other worker available during a blocked read, and reject queued reads on shutdown before file reopen. A snapshot handoff fixture checks commits made before initial delivery and rejects backward cursor movement.
- Eight additional scheduling tests cover round-robin/FIFO ordering, even/odd/single-slot capacity bounds, removal/re-entry, trusted identity across query/setup/refresh, and a sole native worker taking other tenants' turns behind a busy tenant. While a real snapshot remains pinned, cancelled/expired entries free global and tenant slots, retain typed errors, and replacement queries return tenant-isolated exact totals. Closed receivers, shutdown wakeups, and an injected thread panic exercise queue reclamation and fail-closed reader ownership. These are correctness fixtures, not fairness/latency measurements under load.
- Native-budget tests verify shared settings on writer/snapshot/maintenance connections, path handling with quotes/Unicode, invalid syntax/range rejection before database creation, and memory/spill exhaustion through query/setup/refresh. One reader remains pinned while the other fails and recovers repeatedly; subsequent coordinated writes, fresh exact counts, and file reopen are checked. A test-only external sort verifies tiny spill-budget rejection and larger-budget completion; this mode is not enabled in production. Actual daemon checks exercise explicit environment budgets and acknowledged-write WAL recovery after abrupt exit. These fixtures do not measure RSS ceilings, spill high-water marks, or operating-system thread counts.
- Deliberately long native reads verify query/setup/refresh deadlines while the mutation owner is blocked, repeated future-abort cleanup and worker reuse, shutdown interruption/file reopen with receipt replay, and constructor-error unregistration. Expired/cancelled queued work never enters a snapshot; invalid budgets reject before database creation. Timing assertions are fixture bounds, not latency guarantees.
- Native/outer HTTP deadline tests verify redacted 504 errors and recovery. WebSocket tests cover native deadline frames and repeated disconnects during initial evaluation and refresh, requiring both workers to be reclaimed before more work can start.
- Deterministic saturation fixtures occupy both read workers and fill tenant waiting quota. A busy refresh keeps the same socket, coalesces two commits, and catches up to exact totals after readers are released with no further notification. Persistent admission overload emits overloaded after a bounded retry window. Process telemetry checks fixed-cardinality counters and Windows CPU/resident/private values; actual-daemon coverage checks invalid telemetry intervals before database creation, sampled query activity/RSS, and credential non-disclosure.
- Lifecycle telemetry fixtures verify zero active snapshots and completed cleanup after failed opens and native deadlines, discarded queued requests without snapshot creation, and queue-accounting consistency after drain. Added checks cover coherent first-cause timestamps under concurrent stops, oldest-age removal, stops during cleanup, and exclusion of unobserved expiry or future teardown after release. Native query/setup/refresh deadlines, repeated aborts with ingestion/worker reuse, and shutdown/file reopen require the expected completed cause counts and cleared live gauges. Queued expiry creates no native timing; the actual daemon verifies successful HTTP reads do not manufacture cancellation timings. A blocked-refresh heartbeat fixture acknowledges while evaluation owns socket receive, then requires an update and a subsequent Ping without expiry; stopping replies still expires the same session. Timing values remain observations, not hard cleanup bounds.
- Three stress fixtures cover repeated overload and stalled consumers. Three saturation cycles hold both native readers and the tenant waiting quota while 120 unique two-tenant writes and 120 receipt replays continue. Notifications outlast the shortened admission window without renewing it; each drain checks queue accounting, exact tenant totals/sums and commit heads, followed by reset recovery. Three non-reading loopback peers expire and release socket permits before a new reset snapshot. A real WebSocket frame blocks on a 64-byte in-memory transport while coordinated reads/writes complete, then the shared data-send deadline helper returns failure with cleared live snapshot gauges. The bounded transport case does not execute the complete Axum session or establish OS TCP buffering limits. Held-reader barriers are excluded from snapshot telemetry and explicitly released before drain assertions. An initial fixture incorrectly expected HTTP 429; the documented read-admission result is 503, and the assertion was corrected without changing the protocol.
- A full Axum/WebSocket loopback TCP fixture now seeds 8,000 minute buckets, requests small socket buffers, and blocks two initial snapshots while requiring native snapshot release and occupied socket permits. A third upgrade receives 503; HTTP queries, two-tenant writes and receipt replays continue, followed by exact wide-query reset recovery. The normal regression runs one cycle. The opt-in ignored soak was explicitly executed without concurrent builds/tests: 16 cycles over 189,266 ms after seed/baseline setup, 32 reclaimed stalled sessions, 32 unique progress writes and 32 receipt replays all passed. The full test took 195.75 seconds, with 2,518,178 serialized result bytes before the WebSocket envelope. Each cycle cleared active/waiting snapshot state and balanced queue accounting; heartbeat expiry/native deadline counters stayed zero. This Windows debug correctness run does not establish capacity, RSS/TCP memory bounds, multi-hour stability, or Linux behavior. See the [TCP soak guide](tcp-backpressure-soak.md); raw output remains ignored at `target/tcp-soak.log`.
- New refresh/shutdown regressions run full Axum sessions over TCP with a private accepted-stream write budget: 1,024 real outbound bytes, then permanent `Pending` writes. Native snapshots must drain while two I/O-stage data sends remain active. Refresh timeout precedes client teardown and reset recovery includes all acknowledged events. Persistent initial/refresh shutdown cases include upgrade-task reclamation in a five-second guard against a thirty-second send budget, then reopen through a new coordinator and verify exact counts/sums and receipt replay. Early socket-occupancy and serialization-stage observations could misidentify a blocked send; Windows loopback also accepted a near-limit frame despite buffer requests. A zero-send-buffer variant missed the shutdown guard. The final fixtures deliberately impose cooperative transport pressure and do not establish kernel-only cancellation bounds. The original initial-send TCP regression still passes with unlimited adapter writes. `dataSendsActive` now exposes the I/O stage, and production initial/refresh sends observe shutdown after encoding and while awaiting I/O, drop partial transports and retain reset semantics. Ordinary control/error send deadlines are unchanged.
- Eight concurrent callers compare every returned snapshot's tenant counts/exact sums to an independent commit-prefix oracle while 32 alternating-tenant batches arrive in reverse event-time order and replay their request IDs. Tenant event/request IDs deliberately collide. This is a correctness fixture, not a throughput measurement.
- Loopback HTTP/WebSocket tests cover authentication, scoped permissions, tenant isolation, retries/conflicts, body limits, slow-body deadlines, late-event updates, handoff/reconnect, origins, socket limits/authentication deadlines, version rejection, and shutdown.
- Credential-generation tests verify key shape, non-disclosure to stdout/stderr, refusal to overwrite existing files, and Unix file-mode assertions when running on Unix.
- Schema checks cover validator wire semantics, whole-batch rejection, tenant scope, history compatibility, concurrent/stale deployments, old-receipt replay, scan budgets, catalog rollback after injected failure, persistence/reopen, abrupt-exit WAL recovery, and migration preserving source/rollup/journal fixtures.
- Loopback admin routes verify the separate deployment scope, raw HTTP validation, existing-data checks, expected-version conflicts, redacted errors, and schema-only visibility advances.
- Staging tests cover inserts behind the cursor, duplicate page delivery, candidate failure with accepted active-valid ingestion, cancellation and competing publication, persisted cursor resume, and automatic resume after abrupt process exit.
- A deterministic barrier test blocks the schema reader while proving ingestion and query completion. Rollback injection verifies source/marker/candidate-failure atomicity and final job/receipt/catalog publication.
- Cancellation tests cover a queued page, wrong-tenant and stale cancellation identities, interruption of a deliberately long native read, continued ingestion, and another tenant's subsequent activation. Shutdown interruption is followed by physical file reopen and automatic resume of the pending deployment.
- A native conversion/constraint-error fixture verifies repeated execution failures, successful queries on the same connection, and physical file reopen. MSVC builds require C++ exception unwinding through the committed Cargo environment configuration; the native library is rebuilt with `/EHsc`.
- A 100,001-event historical fixture validates through the staged path while genuine foreground ingestion continues; totals and historical progress are checked. Fixture generation uses native set operations and does not measure application ingestion throughput.
- A separate executable smoke check generated a temporary key, launched the actual daemon on an ephemeral loopback port, loaded its scoped configuration, and verified HTTP ingestion/replay/query. The temporary daemon, key, and log were removed afterwards.

Windows compilation reported nonfatal incremental-cache hard-link failures and copied those artifacts instead. Tests and Clippy still exited successfully. CLI binaries have no empty duplicate test harnesses; executable behavior remains covered by integration/smoke checks.

One initial native-budget regression run returned a Windows sharing violation while reopening the legacy migration fixture. The isolated migration check and a complete 92-test rerun passed without source changes. The cause was not isolated, and no automatic open retry was added; investigate this intermittent reopen failure before claiming reliable Windows production operation. Spill exhaustion also exposed that pinned opening configuration reports a spill cap without applying it to the native spill manager. The engine reapplies it immediately after open; native WAL bootstrap inside open remains outside that spill-cap guarantee, as recorded in the resource guide.

TypeScript increment validated on Node 22.16.0, npm 11.7.0, TypeScript 5.9.3, and React 19.2.0:

- `npm test`: strict package/declaration build, typechecked example, expected compile-time rejection cases, and 45 passing runtime tests, including nine workload/oracle/pacing/measurement helper tests and three owned-reader process fixtures. Reader checks cover separate resources, private credential transport, drained summaries, rejection of a stale acknowledged watermark, and termination during a held HTTP request.
- SDK tests cover immutable schemas, event-specific validation, exact integer wire values, unsafe response rejection, request identity, cancellation, error redaction, reconnect/reset, visibility ordering, callback isolation, and React Strict Mode/skip/argument-change cleanup.
- Native `deadline_exceeded` subscription errors use capped reconnect backoff and reset snapshots, retain stale rows while reconnecting, and honor `reconnect: false`.
- `npm run test:server`: the parent integration test and eight subtests passed against the actual Rust daemon. Verified lost staged/synchronous deployment and ingestion acknowledgments, job/receipt recovery, server enforcement through raw HTTP, schema evolution/conflicts, staged failure/cancellation, live visibility, exact amounts, late events, tenant scope, and reconnect after a reset in-memory restart. Temporary processes/credentials are cleaned up; persistent/abrupt recovery is covered separately by Rust tests.
- `npm run test:benchmark`: three actual-process integration cases passed, covering intermediate snapshots, receipts, subscription convergence, read/process telemetry capture (including cleared live ages and per-cause timing histograms), persisted reopen, invalid-executable startup cleanup, and a forced load timeout that retains received samples and verifies the owned reader has exited. The command also built the SDK package before running `node --test packages/sdk/tests/mixed-benchmark.integration.mjs`.
- The prior SDK package dry run included only its manifest and built ESM/declaration files, with no credentials or tests. Build output remains ignored in Git; package exports/packaging rules did not change in the schema increment.
- Rust regression tests, Clippy, formatting, and SDK checks passed for the staging increment. The 100,001-row case is a correctness/concurrency smoke check, not a production capacity or throughput measurement.

Recovery testing exposed a DuckDB WAL replay failure when altering the events table with its existing timestamp default. The format-3 migration instead creates a companion marker table and passes the existing abrupt-exit tests without a checkpoint workaround. The [staging guide](staged-schema-validation.md) records the storage tradeoff and related upstream report.

The React renderer fixture emits its upstream deprecation notice. A browser DOM/hydration run, Linux validation, load testing, and published-package compatibility remain pending; passing Node/lifecycle tests does not establish those results. The SDK is currently a private local workspace package, not an npm release.

The 1-million, 10-million, and 100-million-event workloads, concurrent capacity targets, Linux build, and engine comparison have not been validated.

### Mixed transport development probes

Two sequential, small, closed-loop runs on 13 December 2026 used Windows x86_64, an Intel i5-12450H with 12 logical CPUs and about 16.8 GB host RAM, Node 22.16.0, and the existing debug-path daemon. Each started with a new persistent database, 4,000 unique events, four tenants, 44 commits and 52 successful deliveries. Both used 512 MiB buffer-manager memory, 1 GiB spill allowance and two native execution threads. The binary SHA-256 was `2c2466c4ebd7b3415971c3d77db534ff38cb2718bf872c554cb3924255ac2cef`; raw reports also retain driver hashes and full configuration.

| Observed measurement | 8 readers, queue 16, cancel every 11 | 16 readers, queue 2, cancel every 3 |
| --- | --- | --- |
| Ingestion interval | 10.89 s | 15.19 s |
| Unique events / ingestion second | 367.42 | 263.32 |
| HTTP successes / attempts | 541 / 594 | 532 / 3,434 |
| HTTP overloaded | 0 | 2,391 (69.63%) |
| Client-aborted HTTP attempts | 53 | 511 |
| Successful HTTP p95 | 363.59 ms | 149.81 ms |
| Successful write-delivery p95, including replays | 351.11 ms | 448.94 ms |
| Hot-tenant acknowledgment-to-subscription p95, 36 samples | 411.80 ms | 2,032.97 ms |
| Subscription reconnect transitions across four tenants | 0 | 84 |
| Result observations checked | 723 | 665 |
| Client event-loop utilization | 35.67% | 99.11% |

Both runs matched every captured result digest to its reported commit prefix, covered all acknowledged commits in subscription visibility, and verified full-day results after physical reopen. No unexpected HTTP/write error or HTTP `deadline_exceeded` response was observed. Both sampled a 1,532,589-byte WAL peak and no spill files during load; that is not a hard peak or an exercise of spill saturation. Credentials were removed. Raw reports/databases remain local and ignored under `benchmark-results/mixed-7AgPtq` and `benchmark-results/mixed-OKyWhD`.

These are development observations, not production throughput or freshness guarantees. The pressure run's lower successful-query p95 excludes thousands of rejected/aborted requests and is not evidence of better overall latency. Its client event loop was nearly fully active; CPU usage and server RSS were not measured in these earlier runs, so native capacity cannot be inferred. Multiple load knobs changed, the cold tenants had only two or three visibility samples, and no repeatability/confidence interval, release/Linux, open-loop, large retained-data, or fairness-SLO gate was completed. The paced diagnostic increment below adds server telemetry and investigates reconnects; separate-process generation remains pending.

### Paced reconnect diagnosis

Two sequential diagnostic runs on the same Windows development host used identical driver hashes and workload configuration: `--queue 2 --readers 16 --cancel-every 3 --read-rate 100`, default unpaced writes, and 250 ms telemetry samples. Both generated 4,000 unique events, 44 commits, and 52 successful deliveries. No builds or test workloads ran concurrently with these measurements. The baseline had telemetry but retained immediate disconnect on Busy refresh; the second binary included bounded refresh deferral. These are separately built debug-path binaries, not repeated release measurements or an isolated CPU-cost experiment.

| Observation | Instrumented baseline | Bounded refresh deferral |
| --- | --- | --- |
| Subscription reconnect transitions | 95 | 0 |
| Published overloaded retry errors | 145 | 0 |
| Server socket sessions / setup overloads | 149 / 50 | 4 / 0 |
| Server refresh attempts / overloads | 175 / 95 | 265 / 89 |
| Deferred refreshes / admission-window expirations | 0 / 0 | 89 / 0 |
| Native/transport socket deadlines, heartbeat expiry, data-send failures | All zero | All zero |
| HTTP successes / attempts | 429 / 924 | 357 / 674 |
| HTTP overloaded / client-aborted | 226 / 269 | 112 / 205 |
| Successful HTTP p95 | 143.78 ms | 90.08 ms |
| Successful write-delivery p95 | 516.63 ms | 300.17 ms |
| Hot-tenant acknowledgment-to-subscription p95, 36 samples | 388.63 ms | 226.03 ms |
| Ingestion interval / unique events per second | 14.91 s / 268.29 | 10.40 s / 384.72 |
| Server sampled mean CPU, one core = 100% | 193.14% | 226.62% |
| Server sampled resident peak | 64,700,416 bytes | 60,715,008 bytes |
| Client mean CPU, one core = 100% | 43.99% | 41.31% |
| Captured observations checked | 616 | 545 |

The baseline's 95 refresh Busy results match its 95 reconnect transitions; adding 50 rejected reconnect setups accounts for all 145 published overloaded retry errors. The corresponding deadline, heartbeat, and data-send failure counters stayed zero. The code path and deterministic saturation fixtures establish admission overload closing established sockets as the observed reconnect mechanism. After deferral, 89 rejected refresh attempts retained the existing four sessions, and all acknowledged commits still reached tenant subscriptions. This does not identify every possible reconnect cause or establish progress under indefinitely saturated queues.

Both runs passed the commit-prefix oracle, receipt checks, tenant scope/exact sums, and persistent reopen; neither observed unexpected HTTP/write errors or deadline responses. Both sampled the same 1,532,589-byte WAL peak and no spill files. Samples numbered 61 and 44 respectively; server CPU/memory cover sampled daemon lifetime including warmup/drain, while client CPU covers load/drain. Actual HTTP attempt rates were below the 100/second cap. The shorter second run generated fewer HTTP attempts; the latency/throughput differences are observations, not fixed-arrival-rate capacity improvements or confidence intervals. Cold-tenant visibility had only two or three samples each. Higher CPU percentage in the shorter run is not evidence of reduced CPU demand. Linux/release, separate-generator processes, repeated profiles, large retained data, hard cleanup bounds, and fairness SLOs remain unverified.

Baseline artifacts are retained locally under `benchmark-results/mixed-Khyd9S`, binary SHA-256 `11bafd3e1f6a89c919b9bf707508503f21aa0b598c51e622a3c3a0cdaa8397ad`; deferral artifacts are under `benchmark-results/mixed-uqmADZ`, binary SHA-256 `897f92b683afe6bd7784f95f9c63e0753ef3433709a93600753d2c31e43eab96`. Each includes its report, raw server telemetry, database, full configuration, and driver hashes. Credentials were removed; artifacts remain Git-ignored.

### Separate readers and heartbeat diagnosis

The next increment moved HTTP query parsing/hashing/pacing into one owned Node process and added foreground queue/snapshot telemetry. Two sequential Windows debug-path probes used the same four-module driver and native binary, with no concurrent builds or tests. Both used queue capacity 2, 16 readers, cancellation every third iteration, 512 MiB buffer memory, 1 GiB spill allowance, and two native execution threads. The first retained the 4,000-event/100-read-per-second-cap configuration; the second used 10,000 events and a 300-read-per-second cap with a 120-second load budget. Writes were unpaced. These are different workloads, not repeatability or fixed-offered-rate comparisons.

| Observation | 4,000 events, read cap 100/s | 10,000 events, read cap 300/s |
| --- | --- | --- |
| Ingestion / total load-drain interval | 16.61 / 16.72 s | 39.56 / 40.10 s |
| HTTP successes / attempts | 398 / 964 | 1,140 / 4,229 |
| HTTP overloaded / client-aborted | 316 / 250 | 2,257 / 832 |
| Subscription reconnects / heartbeat expirations | 0 / 0 | 1 / 1 |
| Deferred refresh attempts / admission-window expirations | 191 / 0 | 722 / 0 |
| Queue residence mean / maximum | 20.41 / 199.26 ms | 24.45 / 391.83 ms |
| Completed snapshot lifetime maximum | 248.10 ms | 533.31 ms |
| Cleanup mean / maximum | 3.12 / 22.81 ms | 2.89 / 50.00 ms |
| Queued discards / completed snapshots | 135 / 663 | 410 / 1,697 |
| Final queued entries / active snapshots | 0 / 0 | 0 / 0 |
| Main-client mean CPU, one core = 100% | 10.75% | 9.54% |
| Reader mean CPU, one core = 100% | 28.92% | 38.18% |
| Server sampled mean CPU, one core = 100% | 157.62% | 178.91% |
| Server sampled resident peak | 64,217,088 bytes | 79,097,856 bytes |
| Result observations / durable receipts checked | 586 / 52 | 1,578 / 130 |

Both runs passed exact commit-prefix/reference checks, subscription visibility for all acknowledged commits, and persistent reopen. The larger run covered 110 commits. Neither observed a native/outer socket deadline, HTTP deadline response/processing timeout, socket database error, or data-send failure. Native queue counters balance at the final sample; cleanup timings are completed-observation measurements, not bounds or cancellation-to-release measurements. Zero active snapshots excludes connection cloning and does not prove no other native work exists. Client/server CPU windows differ; main-client CPU no longer includes HTTP readers. Separate processes improve attribution, not an established capacity result. Observed rates stayed below configured caps.

The longer run exposed one hot-tenant heartbeat expiry, followed by two overloaded reconnect setup attempts. Refresh-admission timeout stayed zero. Inspection found Pongs consumed inside the evaluation helper without updating the outer session's liveness timestamp. Both receive paths now update the same timestamp and increment `socket_pongs`. The regression fixture deliberately holds refresh admission beyond the old heartbeat grace period, acknowledges while the helper owns receive, then verifies update/Ping continuity; the same peer still expires when replies stop. Its initial 200 ms setup heartbeat was too short under the parallel full test suite; setup keepalives and a one-second interval retain the expired-timestamp scenario without relying on that initial setup race.

These pre-heartbeat-fix artifacts remain local and ignored under `benchmark-results/mixed-iUUmLi` and `benchmark-results/mixed-XErudw`, with binary SHA-256 `e7b080884003dd1042c8bc5cc2285438cffa024431589b61be8685d0b3ceb5c9`. Reports retain full configuration, the four driver hashes, process resources, raw telemetry, and databases. Credentials were removed. The WAL peaks were 1,532,589 and 3,817,443 bytes respectively; neither sampled spill files. None of these runs validates Linux/release, large retained data, hard cleanup limits, tenant fairness SLOs, or a final engine choice.

After the heartbeat fix, a third sequential probe used the same 10,000 events, 110 commits, 130 deliveries, queue 2, 16 readers, read cap 300/s, and cancellation schedule, with an added write-attempt cap of 2/s and a 120-second load budget. Pacing deliberately extended the run across several default heartbeat intervals; this changed workload is not a before/after throughput comparison. It ran 82.23 seconds through ingestion and 82.41 seconds through drain, without concurrent builds or tests. All four sessions remained open with zero reconnects, setup overloads, heartbeat expirations, or refresh-admission expirations. Telemetry counted 16 Pongs and 1,222 deferred refresh attempts. Native/outer socket deadlines, HTTP timeouts, database errors, and data-send failures remained zero.

The driver checked 1,901 result observations, every acknowledged commit's subscription visibility, all 130 receipt deliveries, and persistent reopen. HTTP outcomes were 1,461 successes, 4,400 overloaded responses, and 1,366 client aborts across 7,227 attempts. Successful HTTP p95 was 316.45 ms; hot-tenant acknowledgment-to-subscription p95 was 1,142.88 ms over 90 samples. These overload-heavy conditional latency values establish no freshness SLO. The final native queue sample had 2,590 admissions, 1,990 dequeues, 600 queued discards, zero waiting entries, and zero active snapshots. Completed snapshot lifetime/cleanup counts were 1,989; dequeued work can still be skipped before opening a snapshot. Queue/lifetime/cleanup maxima were 324.54 / 330.39 / 66.31 ms. They are observations of completed work, not hard deadlines.

Server sampled mean CPU was 123.17% of one core and resident peak 73,777,152 bytes across 317 samples. Main-client and reader mean CPU were 7.59% and 31.83% over their respective windows; reader resident peak was 109,993,984 bytes. WAL sampled peak was 3,817,443 bytes with no sampled spill files. Raw artifacts are local and ignored under `benchmark-results/mixed-7GtNvD`, binary SHA-256 `be877f6ac6059efe0eedda3b3deb423fe7b246bb50032d4c57908d557687a941`. The reader/daemon stopped and credentials were removed. Repeated identical profiles on release/Linux and larger retained data remain pending.

### Previous core-only smoke measurement

The earlier core increment also passed its local CLI demo and persistent CLI ingestion/replay/precision checks. Its 10,000-event in-memory smoke count was verified, but timing overlapped Clippy and is not treated as a clean performance measurement. The following 100,000-event measurement predates the server layer and explicit native budget defaults; it is not an HTTP/WebSocket capacity result or performance evidence for the current resource configuration.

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

Cancellation/error-recovery testing additionally exposed missing C++ exception unwinding in the pinned bundled build. `.cargo/config.toml` supplies target-specific `/EHsc` for MSVC; custom target flags must preserve it. `build.rs` rejects MSVC builds without the required flag. Build from the workspace root to load this configuration. See [DuckDB Rust issue 774](https://github.com/duckdb/duckdb-rs/issues/774) and the [staging contract](staged-schema-validation.md) for the failure/recovery context. This changes the native build configuration without upgrading DuckDB or the storage format. ARM64/i686 configuration is included but only Windows x86_64 has been executed.

## Important limits

This is a server prototype with scoped static API keys, not application user sessions. The generated operator key now grants read/ingest/deploy for one tenant; existing key files retain their explicit permissions. Credential rotation requires restart. There is no sandbox, general query compiler, funnel/retention operator, or operator dashboard yet.

Schemas are optional until first deployment, then enforced on new ingestion. The original synchronous checks retain their total 100,000-row/byte/work/time gates and occupy the owner. Background staging instead uses short read pages, immutable commit markers, and transactional live-write candidate checks; it has no total historical row/byte/time scan cap. It admits one validating job per tenant and 16 globally, with one separate reader. It is not a general analytics read pool or distributed scheduler.

Staged pages have cooperative row/byte/work/time budgets, while native sort/join execution and memory remain unbounded by those budgets. Explicit cancellation and shutdown interrupt the dedicated staging reader under a separate policy from foreground read deadlines. Neither path guarantees hard cleanup completion time. Running writes/synchronous deployments are not interrupted by HTTP timeouts. Million-row staging performance, wide/skewed workloads, terminal-job cleanup, and data-rewriting migrations remain unimplemented/unverified. Shutdown waits for native cleanup. Source rows must remain immutable until retention/deletion/correction are integrated with the staged baseline contract.

Query/mutation references bind fixed operations and do not upload or execute handlers. Named API types flow through imports rather than generated files. The declared `events` table does not create new physical tables, typed columns, or indexes. Deployment/version records are retained indefinitely. These are explicit limits against the full developer contract.

Events, receipts, and journal entries are retained indefinitely. Deletion and retention are not implemented, and manual truncation would break the contract. Foreground success/native errors follow snapshot cleanup. An outer transport deadline may reply earlier while read cancellation finishes; client abort does not prove the server already observed disconnection. Mutations can still commit after a response timeout. Shared native buffer-manager/spill/thread budgets default to 512 MiB, 1 GiB, and two execution threads. Allocations outside the buffer manager, process RSS, database/WAL size, cleanup duration, and direct trusted Engine snapshot lifetimes are not forcibly bounded. These budgets are shared across lanes and tenants, not isolation reservations.

The server separates a bounded mutation/admin queue from a bounded two-worker foreground read queue. Foreground read turns are round-robin by tenant, with a `ceil(C / 2)` per-tenant waiting cap for global capacity `C`. Reclamation scans at most `C` waiting entries on admission/dequeue; its load cost remains unmeasured. One tenant can still occupy both executing workers, and a globally full queue can reject any new tenant. There are no per-key rate limits, write-lane fairness controls, reserved priorities, or equal native CPU/memory shares. An independent watchdog applies the default five-second analytical budget and future/shutdown cancellation; staged validation retains its dedicated reader. A full read queue cannot consume mutation slots, and pinned snapshots allow ingestion to proceed; shared native CPU/memory/storage/locks and cooperative cleanup can still affect it. Synchronous schema deployment still occupies the owner. WebSocket notifications coalesce, but query execution is not yet shared across connections and separate sockets are not one snapshot group. No mixed-workload capacity target is established by the concurrency correctness tests.

The current staged conflict/deduplication queries need large-dataset profiling. A passing small benchmark does not establish that they scale to the design's target. The one-tenant benchmark also does not validate competing readers, many distinct subscriptions, or realistic data distributions.

## Next work

1. Extend unclean-exit recovery testing to termination during I/O, and validate snapshot lifetime limits and large-table deduplication behavior.
2. Run repeated release/Linux mixed workloads with separate load hosts and larger retained datasets. Extend the Windows initial/refresh backpressure and shutdown fixtures to hours-long runs, repeated shutdown/restart workloads and memory-trend analysis on target operating systems before changing priorities or making throughput/freshness claims. Independently measure instrumentation cost; recorded-stop timings exclude detection and client-abort propagation delay.
3. Extend subscription groups, shared execution, stalled-client stress tests, and resumable replay after defining journal retention.
4. Profile and harden staged scheduling/cancellation/cleanup, then compatible data/physical-column/index migrations and isolated application functions. Extend React validation to real browser rendering/hydration.
5. Expand the benchmark to skewed tenants, concurrent reads, more views, and larger retained datasets before making the final engine decision.
