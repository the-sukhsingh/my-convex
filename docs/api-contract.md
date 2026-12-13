# Executable core contract, version 0

This document describes the Rust engine API implemented in `src/`. Its fixed HTTP/WebSocket transport is specified separately in [server protocol version 1](server-protocol.md). The larger product plan remains in `system-design.md`.

## Scope

One process owns a persistent DuckDB database. One `Engine` receives all writes serially through mutable access. Its native database connection is private. The server retains this ownership rule behind a bounded queue instead of opening independent writer engines.

The low-level Rust API assumes a trusted caller. `TenantContext` alone is not proof of authentication, and the CLI remains a local administrative tool. The network server authenticates scoped keys and creates tenant contexts. Writes and schema administration use the bounded owner queue. Fixed minute-series queries and subscription evaluations use a separate bounded two-worker read pool; staged history validation retains its dedicated reader. There is no JavaScript function runtime, general analytical compiler, or retention worker yet.

Each read evaluation pins a native transaction and reads the logical commit catalog in that transaction. Rollup data, dependency checks, and `freshThroughCommit` therefore describe one snapshot even while ingestion commits concurrently. Subscription cursors move only after successful evaluation; retained journal entries close the gap between initial evaluation and registration. Separate requests can complete out of order and are not a dashboard snapshot group. A query submitted after awaiting a successful mutation receipt sees at least that commit; a query already in flight may describe an earlier snapshot.

Both foreground queues have the configured capacity, independently: up to that many waiting mutations/admin commands and that many waiting read commands, plus executing work. The read queue uses round-robin tenant turns with FIFO order within each tenant. With global waiting capacity `C`, the per-tenant waiting cap is `ceil(C / 2)` (including one when `C = 1`); active reads are excluded. Queries, subscription setup, and refresh share the same authenticated tenant quota; a refresh derives that identity from its server-owned subscription. Global or tenant exhaustion returns the existing retryable overload error without occupying mutation slots. This explicitly replaces global FIFO for foreground reads; mutation/admin admission remains unchanged.

Admission and dequeue reclaim expired, cancelled, and closed-receiver entries before checking capacity or starting work. Removed requests receive their recorded stop error when a receiver remains. Shutdown or a reader-thread exit closes admission, rejects pending reads, wakes idle readers, and requests active-read cancellation. New tenant turns join the tail, and a remaining tenant rotates after one dequeue. With two workers, completion order can differ from dequeue order. Running reads are not preempted for fairness: one tenant may occupy both workers, and its deadline/cleanup policy still applies. These are waiting-work bounds, not equal native CPU shares, rate limits, guaranteed admission for a new tenant at global capacity, or hard latency/memory bounds.

Coordinated analytical reads have a default five-second monotonic budget starting at admission, including queue wait, snapshot startup, and evaluation. `Coordinator::start_with_read_timeout` accepts a duration from one millisecond to 300 seconds; `start` uses the default. Expired/cancelled queued jobs do not open a snapshot. A dedicated watchdog checks running requests about every 10 milliseconds independently of the mutation owner and async executor, repeatedly interrupting only the actual evaluation connection. The request's first observed cancellation/deadline/shutdown cause determines its error; partial results are discarded. Dropping an awaiting read future requests cancellation. This applies to query, initial subscription, and refresh operations, not direct trusted `Engine` reads or mutations.

Snapshot ownership includes its interrupt registration. Snapshot drop unregisters under the same identity lock used by the watchdog before rollback/disconnect, including native startup errors. This fences interruption from native connection destruction and replacement requests. Native budget errors are delivered after snapshot cleanup; an outer HTTP timeout may reply earlier while cancellation completes. Observed WebSocket close/shutdown cancels an in-flight initial evaluation or refresh. HTTP client disconnect detection depends on the transport dropping the handler; the independent native budget still applies.

Shutdown closes read admission, requests cancellation of active reads, rejects queued reads, drains accepted mutations/admin commands, and joins all native workers before completing. This replaces the earlier policy of evaluating every accepted read during shutdown. Read interruption and rollback/disconnect remain cooperative: the configured budget is not a hard response/cleanup deadline or a process kill. Process RSS, cleanup time, and low-level snapshot lifetimes are not forcibly bounded. Mutation timeouts still do not establish rollback or cancel a running write.

All engine opens now configure shared native buffer-manager/spill/thread budgets before catalog initialization or reader cloning: defaults are 512 MiB, 1 GiB, and two native execution threads. `NativeLimits`, `Engine::open_with_limits`, and `Coordinator::start_with_limits` provide trusted local configuration; daemon environment variables provide the same controls. This replaces implicit native host-dependent defaults without a physical-format change. Foreground native resource failures discard partial results, release their snapshots, and preserve the existing redacted transport `database_error`. These controls are not process RSS caps or tenant reservations. See [native resource budgets](native-resource-limits.md) for ranges, recovery behavior, and validation limits.

## Deployed event schemas

`Engine::deploy_schema` and the coordinator's deployment operation validate a tenant's existing events, then atomically append its active schema version, deployment receipt, global commit ID, and `schema` journal entry. New ingestion requests validate against that active catalog in their own write transaction, before touching source or derived state. This applies to local CLI ingestion as well as network callers. An identical committed ingestion replay returns its original receipt first, without new writes.

Before the first deployment, property/event-name ingestion is schemaless. Activation requires a stable deployment request ID and expected tenant schema version. Existing-data incompatibility, version conflict, malformed descriptors, or scan limits reject activation. Schema-only journal entries advance subscription visibility without generating event contributions or rerunning unchanged minute results. See the [schema deployment contract](schema-deployment.md) for the supported language, permissions, resource gates, persistence upgrade, and SDK calls.

For large deployments, `stage_schema` persists a job and returns without scanning history on the owner. A separate same-process reader scans a fixed ingestion-commit baseline with short native snapshots. Ingestion checks the candidate alongside active enforcement; a candidate mismatch fails the job while accepting an active-valid write. Only the owner checkpoints progress or publishes activation. Job bookkeeping does not change analytical visibility; final activation commits the job receipt, version, visibility commit, and journal together. The [staging contract](staged-schema-validation.md) defines cancellation, resume, resource limits, and decimal progress counters.

## Ingestion

`Engine::ingest(tenant, request_id, events)` accepts one atomic, nonempty batch:

- At most 10,000 input events and 1 MiB of canonical serialized JSON.
- Identifiers contain 1–256 UTF-8 bytes, are not blank, and have no control characters.
- Event timestamps are nonnegative UTC milliseconds through year 9999.
- Each event has `eventId`, `subjectId`, `event`, `eventTimeMs`, optional `amountMicros`, and an object of `properties`.
- JSON `amountMicros` is a signed 64-bit integer encoded as a decimal string or null. A JSON number is rejected to prevent browser precision loss. Timestamps remain safe JSON integers within the supported range.
- Unknown top-level fields are rejected. Properties cannot override trusted tenant scope.

The transaction writes source rows, synchronous minute aggregates, receipt, journal, and a monotonically increasing commit ID together. A receipt is returned only after native commit succeeds. An error rolls everything back.

Transport retries are expected. Within one tenant:

| Situation | Result |
| --- | --- |
| New event ID | Insert once and update the rollup |
| Same event ID, same canonical event, in the same or another batch | Count as duplicate; no additional aggregate contribution |
| Same event ID, different event | Reject the whole batch |
| Same request ID, same canonical ordered batch | Return original receipt with `replayed: true`; no new commit |
| Same request ID, different canonical ordered batch | Reject |
| New request containing only duplicate events | Persist a zero-insert receipt and advance the commit sequence; no data-change journal entry |

Canonical JSON follows serde_json's sorted object-key representation; array order remains significant. An idempotency conflict includes changes to subject, event name, event time, amount, or properties. Identity and request keys are tenant-scoped.

Receipt example:

```json
{"commitId":"1","inserted":2,"duplicates":0,"replayed":false}
```

On replay, the counts describe the original commit, not new writes made by that replay. Commit IDs are decimal strings at the JSON boundary. Input counts remain bounded safe integers.

The spike retains receipts, events, and journal indefinitely. A replay/retention horizon will only become enforceable after implementing expiry and a journal replay floor. Do not truncate these tables manually.

## Analytical reads

`Engine::snapshot()` returns an owned read snapshot. It begins a native transaction and reads the commit catalog before returning. All `Snapshot::timeseries` calls share that pinned snapshot, even if the engine commits later writes. Drop snapshots promptly; this spike does not enforce snapshot lifetimes yet.

`TimeseriesQuery` requires minute-aligned `[fromMs, toMs)` boundaries, a nonempty interval of at most 31 days, and an optional exact event-name filter. Results:

- Use UTC minute starts and sparse buckets: missing buckets are omitted.
- Are grouped by minute and event name, ordered by those fields.
- Include exact event counts and signed amount totals. Null amounts contribute zero to this particular sum.
- Encode counts, totals, and commit IDs as decimal strings. Totals use native 128-bit accumulation.
- Fail if more than 10,000 result rows are required; never silently truncate.
- Are scoped to the trusted tenant context on every query.

The first version intentionally rejects partial-minute boundaries. Combining raw boundary reads with whole-bucket rollups is a later extension.

```json
{
  "freshThroughCommit":"1",
  "rows":[{"bucketStartMs":60000,"event":"purchase","count":"2","totalAmountMicros":"19980000"}]
}
```

Freshness means database writes visible through that commit, not proof that all events for that real-world time interval have arrived. Late events are accepted within the supported timestamp range in this spike; retention and lateness policy will narrow that contract later.

## Reactive reads

`Engine::subscribe(tenant, query)` returns a subscription and its initial result. The subscription remembers the same native snapshot's commit ID. The caller invokes `Subscription::refresh(engine)` after a commit signal:

1. Pin a new snapshot and its commit sequence.
2. Read journal records after the subscription cursor through that sequence.
3. Check tenant and time-range overlap.
4. If affected, query the rollup in that same snapshot and return a replacement result.
5. Advance the cursor only after success.

Changes between initial evaluation and the first refresh remain in the journal, so they cannot be missed. Repeated refreshes without relevant changes return `None`. Several commits may coalesce into one result.

Invalidation is conservative: a journal entry's min/max range can include gaps and different event names. Those false positives cause reruns, not incorrect results. No data dependency is narrowed using only the rows an earlier query returned.

This is the engine primitive used by the server's push subscriptions. The primitive itself does not schedule refreshes, open WebSockets, share executions, enforce client backpressure, or persist subscription state across reconnects; the transport drives refresh and delivery. `Subscription::fresh_through_commit()` exposes the last checked visibility point even when rows did not change. A subscription belongs to its database; switching it to a different database is unsupported. A restored database with an older sequence requires a fresh subscription.

## Storage and recovery

DuckDB is pinned to the 1.4.4 Rust package with bundled native sources. The native database and WAL provide recovery. The application journal supplies invalidation, not physical recovery. Physical catalog formats 1 and 2 upgrade transactionally to format 3 on open; unsupported formats are rejected. New event commit markers are written atomically in a companion table; absent legacy markers mean commit zero. This physical format number is independent of each tenant's deployment version and the JSON descriptor format version.

Normal reopening verifies persisted rollups, receipts, and journal entries. A subprocess test also exits without running Rust destructors, leaves an uncheckpointed WAL, and checks recovery plus a retry after the missing acknowledgment. Termination during I/O, disk-full behavior, storage-device durability, and backup/restore still need dedicated validation before production guarantees can be made.

## Validation and remaining gates

Tests cover atomic rollback after an injected source write, batch conflicts, replay, duplicate counts, tenant scoping, late-event invalidation, empty subscriptions, snapshot consistency, time boundaries, integer precision, batch limits, persistent reopening, and unclean subprocess exit with WAL recovery.

The smoke benchmark verifies aggregate totals while interleaving ingestion and one subscription refresh. It is not the design's concurrent mixed-workload benchmark, and it must not be used to claim production capacity. Next gates are forced-crash tests, the bounded server coordinator, runtime resource limits, arbitrary query dependencies, and the broader engine comparison.
