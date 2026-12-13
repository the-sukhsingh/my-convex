# Mixed HTTP/WebSocket benchmark

Run this from the workspace root with Node 22 and a locally built daemon. The driver uses the actual SDK, authenticated HTTP routes, WebSocket subscriptions, and a new persistent database. It needs no managed service and adds no Node dependency to the production Rust daemon.

```powershell
cargo build --locked --bin analytics-db-server
npm run bench:mixed
npm run bench:mixed -- --queue 2 --readers 16 --cancel-every 3 --read-rate 100
```

Build first, then run measurements sequentially with other builds/tests stopped. On Windows, rebuilding a running daemon can fail because the executable is locked. `--release` selects `target/release/analytics-db-server`; build that profile explicitly first. `ANALYTICS_SERVER_BIN` selects a trusted external binary and is labeled `external-unverified`. A directory name is not proof of compiler optimization settings; reports retain SHA-256 hashes of the binary and three driver modules.

## Workload

Defaults are 40 batches of 100 unique events, four tenants, eight closed-loop HTTP readers, and one full-day subscription per tenant. Tenant zero receives 80% of event batches. Every tenant gets one HTTP reader; remaining readers target tenant zero. Each reader changes its twelve-hour window and optional event filter between requests. Subscriptions use full-day results and do not share one cross-tenant snapshot group.

The deterministic generator uses four event names, repeating subjects, 128-character ASCII property payloads with distinct prefixes, event times arriving out of order across a fixed UTC day, null amounts, and signed int64 values above JavaScript's exact-number boundary. Event and request IDs intentionally collide across tenants. Each new event batch contains one repeated event. Every fifth batch also replays the exact request, and every tenth adds a new duplicate-only request. The default run therefore checks 52 successful deliveries, 44 new commits, and 4,000 unique events. The first operation has index zero for these schedules.

One producer awaits receipts in manifest order. Only an explicit `overloaded` response is retried, using the same request ID and payload, up to 100 attempts with a 10 ms pause. Other write errors stop the run with an unknown-outcome failure rather than assuming rollback. HTTP reads share an aggregate cap of 60 attempted starts/second by default; writes default to unpaced. `--read-rate` and `--write-rate` cap attempted starts, including write retries. Zero disables that cap and reproduces the previous unpaced scheduling. Waiting for a pacing slot is outside request latency and cancellation timing. Late timers issue one slot without catch-up bursts. Readers still await responses and the single writer still awaits receipts, so these are maximum rates rather than a promised offered rate or an open-loop SLO/capacity test. Shared pacing does not guarantee equal reader shares. Subscriptions are not paced by the HTTP cap.

Cancellation is scheduled after 2 ms for every eleventh reader iteration, offset by reader number. A scheduled cancellation can lose the race to success. Reports distinguish scheduled cancellations from actual client-aborted outcomes. Client abort does not establish that the server has already observed disconnection or released native work. Native cancellation/cleanup remains covered by the separate Rust correctness fixtures.

## Correctness and timing

The driver records a SHA-256 digest of each HTTP result and each distinct live subscription result, including replacement baselines after reconnect. An independent in-memory reference replays tenant-scoped source identities and exact bigint sums through each observed commit, then checks bucket ordering, half-open windows, optional event filters, counts, and sums. Full reference validation runs after the measured interval; response parsing and row hashing still consume load-generator CPU during load.

Receipts are checked against the manifest, including replay identity, inserted/duplicate counts, and commit sequence. Each HTTP reader must advance monotonically and a request started after a known acknowledgment must observe at least that commit. Subscription cursors must not regress. A successful report requires intermediate HTTP snapshot commits, final subscription visibility for every acknowledged commit, and successful full-day reads after reopening the database. It verifies returned snapshots, not unobserved intermediate states or arbitrary analytical operators.

HTTP latency starts before the SDK call and ends after SDK decoding, before digest calculation. Percentiles use nearest rank. Success, overload, deadline, cancellation, and unexpected-error samples are separate. Overall distributions merge raw samples rather than averaging tenant percentiles. Fractions use all HTTP attempts as the denominator, including intentional cancellations. The `overloaded` and `deadline_exceeded` wire codes do not identify which internal admission/deadline layer caused them.

`ingestionSeconds` covers the producer's first request through its last receipt, including replays, overload retry waits, and competing readers. The throughput numerator counts unique events only. `totalSeconds` also includes finishing in-flight reads and catching subscriptions up, ending before reopen/reference validation. Startup, binary hashing, baseline checks, percentile calculation, and reference validation are outside the ingestion interval.

Acknowledgment-to-subscription visibility matches each new commit to that tenant's first received subscription result at or beyond it. One coalesced result can cover several commits. Results observed before the acknowledgment count separately and contribute zero, rather than a negative latency. This metric is not native commit latency or event-time freshness. Small cold-tenant sample counts cannot establish tail-latency guarantees.

## Options and artifacts

| Option | Default | Bounds |
| --- | --- | --- |
| `--batches` | 40 | 10–10,000 |
| `--batch-size` | 100 | 1–1,000 |
| `--tenants` | 4 | 2–8 |
| `--readers` | 8 | At least tenant count; at most 64 |
| `--read-rate` | 60 | 0–10,000 aggregate HTTP read attempts/second; zero unpaced |
| `--write-rate` | 0 | 0–10,000 write attempts/second; zero unpaced |
| `--telemetry-ms` | 250 | 250–5,000 ms server sampling interval |
| `--queue` | 16 | 1–1,024, applied to both independent foreground queues |
| `--property-bytes` | 128 | 0–512 ASCII payload characters |
| `--cancel-every` | 11 | 0 disables scheduling; otherwise 1–100,000 |
| `--max-ms` | 60,000 | 1,000–300,000 for the measured load/drain phase |
| `--memory-mib` | 512 | 16–8,192 |
| `--temp-mib` | 1,024 | 0–8,192; zero disables spilling after native open |
| `--native-threads` | 2 | 1–32 |
| `--read-timeout-ms` | 5,000 | 1–300,000 |
| `--artifact-root` | `benchmark-results` | Parent for a newly generated run directory |
| `--release` | Off | Select the release binary path |

Total generated unique events are capped at 100,000 and observations at 100,000 to bound this first driver/reference implementation. Batches must cover at least one cold write per tenant: `10 * ceil((tenants - 1) / 2)`. These harness limits are not database limits. Large retained-data, open-loop, multiple-producer, and million-event gates remain future work. Client HTTP requests and subscription establishment have 15-second limits. Daemon readiness and final convergence have separate 15-second budgets; process termination has bounded graceful/forced attempts. These are driver controls, not native hard cleanup guarantees.

Each run creates a new `mixed-*` directory containing its database, possible WAL/spill files, `report.json` (format version 2), and, after a successful measured phase, `server-telemetry.json`. These generated artifacts are Git-ignored and retained for inspection. The report is also printed as JSON. A successful run exits zero; failures exit nonzero and retain a failed report with a redacted phase/reason when reporting is possible. Invalid arguments fail before creating artifacts. Aggregate outcome samples are retained on runtime failure as well.

Temporary tenant credentials are randomly generated, never printed or put in reports, and removed after owned daemons stop, including startup failure. Files use mode 0600 on Unix and inherited directory permissions on Windows. The driver closes SDK clients and stops only daemons it starts. On Windows, termination can be abrupt; the subsequent persistent reopen checks acknowledged data, outside performance timing. The driver never deletes retained databases or other user files.

File lengths for the database, WAL, and direct spill files are sampled every 100 ms over load/drain, excluding startup and reopen, and may miss peaks. Client RSS, CPU percentage, and event-loop utilization describe the load generator. Event-loop utilization measures active-loop time rather than CPU usage, as defined by [Node 22's measurement API](https://nodejs.org/download/release/v22.16.0/docs/api/perf_hooks.html#performanceeventlooputilizationutilization1-utilization2). Client CPU uses user/system CPU deltas over the measured load/drain window; 100% means one CPU core.

`serverTelemetry` replaces the old null `serverRssBytes` field. The driver enables [operator telemetry](server-telemetry.md), drains the owned daemon's stderr, and captures at most 2,000 recognized samples from its matching process ID. A successful run requires at least two samples and no discarded samples. It waits two sampling intervals outside timing before stopping the first daemon, then saves its raw samples and summary. Reopen-process samples are excluded. Server mean CPU and sampled resident/private peaks cover the sampled first-daemon lifetime, including warmup/drain, rather than exact load boundaries. Counter snapshots have the same scope and are not transactional. Failed early runs may have no telemetry artifact. Unknown platform resource values remain null.

Subscription reports distinguish transitions into reconnecting from published retry errors by code; repeated rejected setup attempts can increase retry errors without another state transition. Server setup/refresh overload, deferred retry, deadline, heartbeat, and data-send counters help attribute observed failures, but do not count every possible socket failure. File lengths do not measure index memory, total native allocation, exact spill high-water marks, storage amplification, or a hard filesystem quota. See [native resource budgets](native-resource-limits.md) for buffer-manager scope and the WAL-bootstrap spill-cap gap.

Run `npm test` for the reference/measurement unit tests and `npm run test:benchmark` for the actual-daemon smoke and failed-startup cleanup cases. The separate `npm run test:server` suite covers the existing SDK/server contracts. No release/Linux capacity result or production freshness claim follows from these fixtures.
