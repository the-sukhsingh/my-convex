# Convex-inspired database for live product analytics

Status: proposed system design with a Rust/DuckDB core, fixed authenticated transport, and an initial TypeScript SDK. See [implementation status](implementation-status.md), [implemented core contract](api-contract.md), and [SDK guide](typescript-sdk.md) for the current boundary.

Prepared: 12 December 2026.

## 1. Product decisions

The first product serves live product analytics: event collection, live dashboards, event exploration, funnels, and retention. It should provide Convex's TypeScript developer experience through a new SDK. Existing Convex SDK, wire-protocol, application, and storage compatibility are not requirements.

Self-hosting is a product constraint from the beginning. Packaging can come later, but the architecture must work on one Linux VM without mandatory cloud services. The deployment target is a documented Linux environment with persistent local storage, rather than a promise to support every machine or filesystem.

The core product is a reactive analytical application database: typed schemas and server functions around an analytical execution engine, with reliable ingestion and automatic client subscriptions.

### Proposed MVP envelope

These are validation targets, not measured capabilities or contractual limits:

| Dimension | Initial target |
| --- | --- |
| Reference machine | 8 vCPU, 32 GiB RAM, local SSD/NVMe; size disk from benchmark results |
| Sustained collection | 100 events/second while serving the benchmark dashboard workload |
| Burst collection | 1,000 events/second for 10 minutes, with explicit queue and freshness limits |
| Benchmark datasets | 1 million, 10 million, and 100 million events |
| Default raw and derived retention | 7 days; configurable, subject to provisioned storage |
| Normal-load ingestion acknowledgment | p95 below 500 ms after durable commit |
| Cached or rollup-backed dashboard query | p95 below 250 ms |
| Committed event to live simple dashboard | p95 below 2 seconds |
| Bounded funnel/retention query | Initial budget of 5 seconds; live refresh target below 10 seconds |
| Reference subscriber workload | 100 connected clients, each watching 5 small queries; test both shared and distinct arguments |

At 100 events/second, seven days is about 60.5 million events. At an illustrative 500 bytes/event, input payload alone is about 30 GB before compression, indexes, rollups, journal, temporary space, and backups. Storage sizing must measure all of these. A 100-million-row benchmark is not a guarantee for every row width or query shape.

The freshness targets apply under the declared benchmark workload, including concurrency and view count. Burst behavior must be reported separately. The server exposes queue delay and freshness instead of silently returning results as current.

## 2. What Convex actually does

### Schemas and API generation

Convex schemas describe document tables and validators in TypeScript. Schemas are optional, but supplying them enables runtime shape enforcement and stronger generated types. System fields include document identity and creation time. The schema participates in deployment and API generation; it is more than a TypeScript interface. [Convex schemas](https://docs.convex.dev/database/schemas)

### Queries, mutations, and actions

A query is a read-only server function. Its database reads see a consistent snapshot, and deterministic execution supports caching and subscriptions. Queries do not perform external network calls. [Convex queries](https://docs.convex.dev/functions/query-functions)

A mutation performs business logic and database writes as one transaction. Convex uses optimistic concurrency control: it can execute transactions concurrently, detect an intervening write that invalidates a read, and retry the function. Determinism and the absence of external side effects make retries safe. [Convex OCC and atomicity](https://docs.convex.dev/database/advanced/occ)

Actions are the separate execution path for external APIs and other side effects. They interact with database transactions by calling queries and mutations; an entire action is not one database transaction. [Convex actions](https://docs.convex.dev/functions/actions)

### Storage and commit processing

Convex's published architecture describes an ordered transaction log and multiversioned indexes. Functions execute against a chosen snapshot and produce read and write sets. A committer assigns an order, checks for conflicting intervening writes, and commits accepted changes. The logical database machinery is distinct from the underlying persistence adapter. [How Convex Works](https://stack.convex.dev/how-convex-works)

The current public Rust source makes this concrete: the committer checks a transaction's reads against published and pending writes, and coordinates persistence and snapshot publication. There are concurrency optimizations beyond a simplistic single-threaded implementation, so the published architecture should be treated as a conceptual explanation rather than a line-by-line description of every current internal optimization. [Committer source](https://github.com/convex/convex-backend/blob/main/crates/database/src/committer.rs)

The self-hosted backend defaults to SQLite persistence and also documents external SQL persistence options. SQLite or Postgres here does not mean application query functions are simply translated into arbitrary SQL statements against a normal relational schema. Convex supplies the surrounding transaction, indexing, runtime, and synchronization behavior. [Self-hosting implementation guide](https://github.com/convex/convex-backend/blob/main/self-hosted/README.md)

### Indexes and dependency tracking

Convex database indexes have ordered fields. The developer selects an index and constrains its leading fields through the query API. Index creation includes backfill, and deployment coordinates index readiness before functions rely on it. [Convex indexes](https://docs.convex.dev/database/reading-data/indexes)

Read dependencies include index intervals, not just the identities of rows returned by a query. This matters for empty results: a later insertion into the queried interval can invalidate the query even though the original result contained no documents. The source represents indexed reads using interval sets. [Read-set source](https://github.com/convex/convex-backend/blob/main/crates/database/src/reads.rs)

### Realtime and caching

Convex tracks dependencies, invalidates affected results, reruns queries, and pushes results through subscriptions. Its client synchronization also keeps a client's subscribed queries consistent with a common database snapshot. This is stronger than forwarding row-change messages to a browser. [Convex realtime](https://docs.convex.dev/realtime)

The subscription implementation also handles the race between query execution and subscription registration by refreshing read tokens against changes already processed. Any replacement system needs an equivalent no-missed-update protocol. [Subscription source](https://github.com/convex/convex-backend/blob/main/crates/database/src/subscription.rs)

### Analytics already exists in the Convex ecosystem

Convex is not incapable of analytics. Its Aggregate component maintains counts and sums transactionally, and its documentation discusses reactive reruns, contention, and optional queued updates. There is also a product analytics component with event, funnel, and retention APIs. Our differentiation must be analytical storage and execution, predictable resource use, bulk ingestion, and self-hosted operation at the chosen workload. API resemblance alone is insufficient. [Aggregate component](https://github.com/convex/aggregate), [Convex analytics component](https://www.convex.dev/components/vllnt/convex-analytics)

### Implementation reuse boundary

The backend's documented license is FSL with an Apache conversion after two years, with a restriction concerning products competing with hosted Convex. The plan assumes an independent implementation and research into public behavior. Any decision to incorporate Convex code requires checking the exact files, versions, and applicable license first. [Convex self-hosting and license documentation](https://docs.convex.dev/self-hosting)

## 3. Architectural recommendation

Start with a Rust database service embedding DuckDB, TypeScript developer tooling, isolated JavaScript function workers, and a custom subscription coordinator.

Own the product semantics: schema deployment, typed APIs, ingestion idempotency, mutation ordering, analytical operators, incremental rollups, query dependencies, and the synchronization protocol. Reuse an established engine for columnar execution, native transactions, persistence, compression, and SQL planning.

This is a new database product built on an existing storage/query engine. It is not initially a new storage engine.

| Option | Strength | Cost or limitation for this project | Decision |
| --- | --- | --- | --- |
| Embedded DuckDB | Analytical execution and ACID transactions with a small deployment footprint | One native-file owner process in our MVP; serialized application mutations limit write scalability | Provisional MVP choice |
| ClickHouse service | Strong candidate for larger event workloads and deployment scale | Cross-table mutation semantics and reactive materializations need additional coordination | Benchmark challenger; reconsider if the initial workload needs it |
| DataFusion with Arrow/Parquet and a custom storage layer | Extensible Rust query engine and control over database internals | We must also build transaction storage, snapshot manifests, recovery, compaction, and much more | Later option if an original storage engine is a strategic requirement |
| Fork Convex and add an analytical backend | Potential reuse of developer-facing behavior | License review and major execution/storage integration work | Not the default path |

DuckDB documents native transactions with snapshot isolation; that alone is not Convex's serializability guarantee. Its in-process concurrency model also needs to be respected. [DuckDB transactions](https://www.duckdb.org/docs/1.4/sql/statements/transactions), [DuckDB concurrency](https://www.duckdb.org/docs/current/connect/concurrency)

DataFusion supplies an extensible analytical query engine using Arrow; a complete durable database would still be our responsibility. [DataFusion introduction](https://datafusion.apache.org/user-guide/introduction.html)

ClickHouse incremental materialized views illustrate a key semantic trap: source inserts can update a view without automatically accounting for later changes to joined dimension tables. We should never describe a restricted insert-trigger mechanism as arbitrary incremental query maintenance. [ClickHouse incremental views](https://clickhouse.com/docs/concepts/features/materialized-views/incremental-materialized-view)

### Logical architecture

```mermaid
flowchart TD
    A[Browser or server SDK] --> G[HTTP and WebSocket gateway]
    C[Collector SDK / batch API] --> I[Validate, authorize, bound ingestion]
    G --> U[Isolated TypeScript function workers]
    U --> Q[Typed query plan compiler]
    U --> M[Serialized mutation coordinator]
    I --> M
    Q --> D[Embedded DuckDB owner process]
    M --> D
    D --> T[Events, dimensions, catalog, rollups]
    D --> J[Transactional change journal and commit sequence]
    D --> P[Native database file and WAL]
    J --> R[Dependency and subscription coordinator]
    R --> Q
    R --> G
```

These are logical modules, not mandatory microservices. The database owner and coordinators initially live together. Function workers can be separate restricted processes while using RPC for all database access. A worker never opens the database file itself.

## 4. Durable data model

Use one persistent DuckDB database for the authoritative MVP state:

- Project catalog: schemas, active deployment, function hashes, view definitions, and migration states.
- Event tables: immutable facts with event ID, tenant, subject, event time, ingestion time, and typed properties.
- Dimension tables: small mutable entities such as accounts, plans, and feature definitions.
- Materialized rollups: declared aggregate state with definition version and provenance.
- Commit catalog and bounded change journal.
- Mutation request deduplication records, event uniqueness constraints, and result receipts.

Avoid a separate metadata database and external message broker in the initial write path. Otherwise an event, its metadata, and its notification can diverge across independent commits.

Distinguish immutable event tables from mutable dimension tables in the schema. Do not silently offer unlimited per-event patching or deletion at OLTP costs. Event correction, deletion, and erasure go through explicit operations that also repair affected views.

Use explicit database types for timestamps, signed 64-bit integers, decimals, nullability, and structured fields. Preserve integers/decimals across the wire with a defined tagged encoding; JavaScript floating-point numbers cannot represent every database value. Validate both inputs and function results.

Promote frequently filtered properties into typed columns. Keep flexible JSON properties for exploration, but document their scan costs. Avoid creating an index or a rollup for every possible property combination.

Subject identity is scoped to a tenant. The MVP accepts a stable application-provided subject ID. Anonymous-to-known identity merging is a later, explicit feature because retroactive merging changes funnels, cohorts, and distinct-user metrics.

## 5. Developer contract

### Implemented first slice and deviations

The SDK declares a single `events` table with event-name-specific property validators. Named `mutation({ schema })` and `query({ schema, event? })` references bind existing ingestion and minute-series operations. Ordinary TypeScript imports infer argument/result types without generation. It includes framework-neutral subscriptions and optional React hooks. `deploySchema` now validates existing events and activates a durable tenant schema; every new ingestion path enforces that catalog inside its write transaction.

Catalog deployments use a separate tenant-scoped administrative permission, expected-version comparison, durable idempotency, and atomic schema/commit/journal publication through the coordinator. Physical formats 1 and 2 upgrade transactionally to 3. Large deployments now have a background staged path: a bounded same-process reader scans an immutable commit baseline, the owner checkpoints progress, and accepted ingestion transactionally validates the candidate. A candidate-invalid write fails the staged job while preserving active-schema ingestion semantics. Final publication rechecks state/version/cursor; restart resumes checkpoints. The original synchronous path retains its total scan limits. Schemas are optional before first deployment, then enforced without a disable API.

The staged implementation uses one separate read connection and one job per tenant (16 pending jobs globally), with round-robin page scheduling. Explicit staged cancellation/shutdown interrupt that maintenance reader; job identity guards repeated interrupts. MSVC builds enable C++ exception unwinding for the pinned native library so interrupted executions release their locks. Shutdown preserves pending checkpoints for restart. Neither maintenance nor foreground read interruption guarantees a hard cleanup completion deadline. This maintenance reader is independent of the fixed-plan foreground read pool/watchdog described below and is not a distributed lease service. Source events must remain immutable until deletion/correction/retention are integrated with the baseline proof. Bookkeeping uses owner transactions without advancing analytical visibility; activation advances it. See the [staging contract](staged-schema-validation.md) for the marker-table layout, recovery rationale, resource limits, and outstanding native resource/performance gates.

There are no uploaded handlers, new physical typed columns, mutable dimension tables, schema/index backfills, general plans, or data-rewriting migrations yet. Isolated function execution and broader deployment tooling remain required to reach the full contract below. See the [SDK guide](typescript-sdk.md) and [schema deployment contract](schema-deployment.md); the existing bounded implementation does not complete Phase 2.

### Full proposed contract

Provide a project directory with `schema.ts`, server functions, generated API types, a CLI, and framework-neutral/React clients.

Proposed API sketch, not an existing library:

```ts
export default defineSchema({
  events: defineEventTable({
    eventId: v.string(),
    subjectId: v.string(),
    event: v.string(),
    eventTime: v.timestamp(),
    amountMicros: v.optional(v.int64()),
  }).retention("7d"),

  accounts: defineTable({
    plan: v.string(),
  }).index("by_plan", ["plan"]),
});

export const track = mutation({
  args: { events: v.array(eventInput) },
  handler: (ctx, args) => ctx.db.insertMany("events", args.events),
});

export const activity = query({
  args: { from: v.timestamp(), to: v.timestamp() },
  handler: (ctx, args) => ctx.analytics.timeseries("events", {
    range: [args.from, args.to],
    timeField: "eventTime",
    bucket: "1m",
    groupBy: ["event"],
    measures: { events: count() },
  }),
});

const activity = useQuery(api.metrics.activity, { from, to });
```

The engine assigns tenant scope from trusted authorization context. The example omits a caller-supplied tenant field deliberately: authorization is enforced at every host database operation, independently of handler code.

Typed functions remain general TypeScript for bounded application logic. Large group-bys, joins, funnels, and scans execute as engine plans rather than JavaScript loops over millions of documents. `ctx.db.query` supports bounded record reads; `ctx.analytics` exposes analytical operations. Both participate in snapshot reads and subscription dependency tracking.

The compiler lowers a validated typed plan into parameterized SQL. Parameters are values, while table and column references come from the active catalog. The query API does not accept a JavaScript filter callback and pretend arbitrary code can be optimized into a columnar scan.

The initial plan operators cover filter, projection, bounded sorting, limit, group-by, aggregation, time bucketing, and small-dimension joins. Product operators add explicitly defined funnels and retention.

Provide `explain()` with the selected execution mode, rollup use, scan estimates, dependency scope, output limit, and subscription eligibility. Estimates are advisory; actual runtime budgets still enforce limits.

## 6. Mutation execution and ingestion

### Mutation correctness

All state-changing work passes through one coordinator. It owns one active write transaction at a time. A mutation begins its database snapshot only when it reaches the front of the queue, executes its reads and writes inside that transaction, and either commits all effects or rolls them back.

In the same native transaction, write:

1. Source events or dimension changes.
2. Event/request deduplication state.
3. Changes to supported synchronous rollups.
4. A new monotonic logical commit sequence.
5. A change-journal record and mutation receipt.

Acknowledgment follows durable native commit. This serial execution provides an easily reasoned-about mutation order without implementing Convex-style concurrent OCC immediately. It only holds if ingestion, maintenance, backfill publication, erasure, and administrative writes also use the coordinator. Read-only queries use consistent snapshots and do not perform hidden writes.

The implemented foreground reader uses two native workers with an independent bounded queue for the fixed minute-series query and subscription evaluations. Tenant turns are round-robin, with FIFO within each tenant; a tenant holds at most `ceil(C / 2)` waiting reads for configured global capacity `C`. Query/setup/refresh share this quota, derived from trusted tenant context or the server-owned subscription. Expired/cancelled/closed-receiver entries are reclaimed on admission and dequeue. This replaces the prototype's previous global read FIFO; mutation/admin scheduling remains unchanged. Queue saturation on one foreground lane does not consume the other's waiting capacity. A new tenant joins the rotation tail; a globally full queue can still reject it. Both workers can execute one tenant's reads, with no fairness preemption or equal CPU guarantee. Priority lanes, tenant resource reservations, and measured mixed-workload resource budgets remain pending. The embedded engine's CPU, memory, storage, and locks remain shared.

The transport now deliberately replaces immediate disconnect on an established subscription's Busy refresh with bounded admission deferral. Each socket keeps its last successful cursor and one dirty flag, retries every 50 ms without requiring a new notification, and coalesces intervening commits. Notifications are marked before evaluation, never after. The outer request timeout (default 10 seconds) bounds the admission retry window and is not extended by new commits. Exhaustion sends overloaded and closes; initial setup still fails immediately, and accepted reads keep their native/transport deadlines. No new database writes, reserved priorities, SDK wire changes, or durable subscription state are introduced. Deterministic saturation tests cover catch-up after the last notification and persistent-overload termination. See the [protocol](server-protocol.md).

Repeated stress fixtures now hold both native readers and fill a tenant's waiting quota across three overload/recovery cycles while coordinated writes and duplicate receipts continue for two tenants. Continuous notifications must not renew the admission window; final results remain tenant-scoped and exact. Separate fixtures verify real non-reading peers release socket permits after heartbeat expiry and a WebSocket send over a bounded in-memory transport times out without retaining a native snapshot. The shared data-send timeout helper preserves the existing policy. These checks do not change scheduling priorities or establish production capacity, long-soak stability, TCP buffer limits, or hard cleanup deadlines; the bounded transport fixture does not execute the complete Axum session. Test-held native barriers are excluded from foreground snapshot telemetry and are explicitly released before checking drain.

The [full-session TCP fixtures](tcp-backpressure-soak.md) execute real Axum sessions with unread loopback clients and multi-megabyte initial or refresh results. Native evaluation finishes while socket slots remain occupied; new socket admission rejects while HTTP queries and coordinated writes continue. Healthy resets verify acknowledged results after stalled sessions are reclaimed. The opt-in three-minute variant repeats initial-send cycles with direct TCP I/O. New refresh/shutdown regressions use a test-only accepted-stream adapter that transmits a 1,024-byte prefix over TCP and permanently returns `Pending` on subsequent writes. This is an explicit refinement of the test strategy: loopback buffer requests could not reliably force a sustained I/O wait, so the fixtures impose cooperative transport pressure and observe two active I/O stages. They do not establish kernel-only flow-control/cancellation behavior. The adapter defaults to unlimited writes and never replaces the session or send helper. Production listener settings and defaults are unchanged. Long-duration memory trends and release/Linux validation remain separate gates.

Shutdown policy is refined for initial/refresh data writes: recheck the signal after synchronous JSON encoding and select shutdown alongside pending TCP I/O. When shutdown wins, abandon the frame and drop the transport; do not queue Close behind partially written data or advance the last-sent cursor. A later connection must reset. Ordinary control/error sends retain their existing deadlines and idle shutdown still attempts Close 1001. The operator-only `dataSendsActive` drop guard covers size checks and TCP writes, excluding encoding/native evaluation; intentional data-send abandonment contributes to the existing failure counter. Persistent shutdown fixtures include upgrade-task reclamation within a five-second test guard against a thirty-second send budget, then physically reopen through a new coordinator and verify exact counts/sums and receipt replay. Axum's HTTP serve future alone does not join spawned upgrade callbacks. This changes no mutation outcome, journal atomicity, native cancellation policy, or hard cleanup bound.

Operator diagnostics now include foreground queue admission/discard counters, waiting entries, active snapshot construction/evaluation/cleanup, and fixed timing distributions for queue residence, completed snapshot lifetime, and cleanup. A final snapshot field records completion after connection destruction; constructor errors retain the same unregister-before-disconnect ordering. A registry bounded by the foreground worker count also reports the oldest active age and oldest recorded-stop age. Completed stop-to-release durations are grouped by the request's first recorded cancellation, deadline, or shutdown cause; later causes cannot reset its timestamp. Sampling and final cleanup do not create new deadline observations, and future teardown after native release is excluded. Deadline detection delay and client-to-server abort propagation are outside these durations. These diagnostics neither write database state nor expose tenant labels. They exclude staging/direct Engine work and establish no hard cancellation-to-release bound. See the [telemetry contract](server-telemetry.md) for race and sampling limits. A longer pressure probe also exposed received Pongs being consumed inside evaluation without refreshing session liveness; both receive paths now update the same timestamp. The native read budget and silent-peer expiry policy are unchanged.

All engine opens now configure explicit instance-wide buffer-manager memory, temporary spill storage, and native scheduler threads before catalog initialization or connection cloning. Defaults are 512 MiB, 1 GiB, and two threads; trusted Rust options and daemon environment variables can replace them. This deliberately replaces implicit host-dependent native defaults, without changing the physical format. Pinned DuckDB requires reapplying the spill cap immediately after native open to update its actual spill manager; native WAL recovery inside that preceding open remains outside this spill-cap guarantee. The budgets are shared across the writer, foreground pool, and staged reader; native allocations outside the buffer manager, process RSS, durable database/WAL growth, and other process threads remain outside these limits. Native resource errors discard partial analytical results and clean up before returning the existing redacted error. They do not automatically retry or redefine transactional receipts. See [native resource budgets](native-resource-limits.md) for configuration, validation, and outstanding isolation/load gates.

Foreground reads now have a configurable monotonic admission-to-evaluation budget (default five seconds, one millisecond to 300 seconds). A dedicated watchdog retries interruption of the exact evaluation connection about every 10 milliseconds, independently of owner/network progress. Dropping the awaiting future requests cancellation; observed WebSocket close/shutdown does so during both initial evaluation and refresh. Expired/cancelled queued work skips snapshot creation. The snapshot owns its interrupt registration and unregisters under the watchdog's identity lock before rollback/disconnect, including startup errors. Success/native budget errors wait for cleanup; transport timeouts may reply earlier while cancellation proceeds. No partial read result advances a subscription. This is cooperative native cancellation, without a hard cleanup/response deadline or process RSS ceiling; direct trusted Engine reads inherit native instance limits but do not inherit the pool deadline.

Shutdown policy is refined from the earlier read-draining increment: cancel active reads and reject queued reads, continue draining accepted mutations/admin commands, and join native workers/watchdog before completion. No interrupt handle targets the writer. Ingestion, receipts, rollups, schema publication, logical commits, and journal atomicity remain under the mutation coordinator; read cancellation does not change their outcome.

The logical commit sequence is an application-level visibility marker. The native WAL supplies physical crash recovery. A change journal is not a replacement for a physical WAL.

Mutation functions have a short execution budget and bounded reads, writes, and results. Long analytical scans cannot run inside a mutation. A slow handler would otherwise block all writes. Initial target: warn around 100 ms and impose a configurable hard wall-clock limit, starting at one second for the prototype.

### Collection path

The high-volume collector uses a restricted built-in append operation instead of spinning up a TypeScript function for every event. It still enforces schema, tenant scope, deduplication, transaction boundaries, and rollup maintenance.

Start microbatches with a maximum wait around 100 ms, plus row and byte caps. Tune from measurements. An SDK buffer or server memory queue is not an acknowledgment of durable storage. If the server fails before commit, the producer retries.

Transport is at least once. Event IDs and mutation request IDs provide idempotent effects within a documented retention horizon, initially seven days. Reusing an event ID with a conflicting payload returns a defined conflict result. Batch validation is initially all-or-nothing, and the SDK respects byte limits when splitting batches.

Keep queues bounded. Return retryable overload responses with retry guidance when capacity is exhausted. Reserve scheduling capacity for interactive mutations and retention work; ingestion must not starve the system indefinitely. Record rejected and accepted counts separately.

Do not promise unlimited exactly-once semantics: retention, producer identity, retry horizons, and payload conflicts must be part of the contract. Browser collection credentials are write-only and separately rate-limited; they do not authorize analytical reads.

## 7. Analytical indexing and rollups

Keep schema-declared indexes, but define what each declaration actually guarantees. DuckDB's native indexing differs from Convex's ordered index API. Do not promise compound ordered range scans solely because an ART index exists.

Initial physical tools:

- Native constraints and selectively used ART indexes for identities and supported selective lookups.
- Column pruning and automatic min/max statistics for analytical scans.
- Benchmark-guided ordering of ingested data to improve pruning.
- Explicit materialized rollups for common dashboard aggregations.

Ordering helps DuckDB zonemaps; ART indexes do not generally accelerate group-by, join, or sorting workloads. A query still needs an explicit sort when order is part of its result contract. [DuckDB indexing guide](https://www.duckdb.org/docs/current/guides/performance/indexing)

Start with declared rollups over tenant, event type, and minute bucket. Support count, sum, and average represented as sum/count. Insert-time min/max is possible, but deletion or correction requires additional state or a bucket rebuild. Exact distinct, percentiles, global top-k, and arbitrary joins need separate maintenance strategies; none is a sum of arbitrary per-batch answers.

Cap the number of views and group cardinality. Synchronous view maintenance adds ingestion cost, so the benchmark must state the active view count. Native DuckDB does not provide the entire custom incremental rollup layer proposed here; we implement and test it.

For an exact rolling window, minute rollups alone are insufficient at partial-minute edges. Combine whole-bucket aggregates with raw boundary reads, or expose explicitly bucket-aligned semantics.

Dynamic analytical query arguments can prevent a rollup match. Fall back to a bounded native scan and disclose this through `explain()`.

## 8. Realtime execution

### Dependency model

Record dependencies on source tables, tenant scope, conservative time ranges, dimension tables, rollup definitions, deployment versions, and any explicit clock ticks. Start broad when necessary. False-positive invalidations cost work; false negatives return stale data.

Dependencies cover predicates even when they return zero rows. A dimension join depends on both sides. Updates include both old and new key/time ranges in their invalidations so moved or removed rows do not disappear from tracking.

### Two execution modes behind one query API

1. Incrementally maintained rollup, followed by a cheap result query.
2. Dependency-triggered recomputation of a bounded analytical query, with coalescing and admission control.

The second mode is automatic reactivity, but it is not arbitrary incremental view maintenance. Initial funnels and retention use this mode. Hot expensive queries can later gain dedicated maintained state.

### No-missed-update protocol

1. Pin a native read transaction and read the logical commit catalog to identify snapshot S.
2. Execute the query and collect dependencies at S.
3. Coordinate registration with the journal consumer and check changes after S through its registration barrier.
4. If overlapping changes already occurred, mark the result dirty and rerun; otherwise install the subscription.
5. Continue consuming later committed journal records.

Journal truncation cannot race past an unfinished registration. If the required history is already unavailable, rerun from a new snapshot. Apply the same discipline to replacing dependencies after a rerun.

### Shared execution and safe caching

Cache and subscription keys include project, tenant, function/deployment version, canonical arguments, authorization scope/version, and clock dependency when applicable. Sharing is permitted only for equivalent authorization contexts. An auth change reauthorizes and invalidates subscriptions; logout clears client data.

Many clients watching the same authorized query share one execution. Coalesce relevant writes over a short interval, initially 250–1,000 ms for simple dashboards, with longer explicit budgets for expensive queries. Push changed results and freshness metadata; clients do not need an application polling loop.

### Snapshot-coherent dashboards

Evaluate a subscription group against one pinned read snapshot and publish one transition containing its results and commit sequence. Results served from cache must be proven valid through that sequence. If one query fails, publish an explicit group error/stale state rather than silently mixing old results with fresh results.

The SDK can expose a dashboard group and make the default session group cover normal small queries. Expensive queries need separate budgets so one large funnel does not indefinitely block a lightweight counter. This is a documented scope for snapshot coherence, not an assertion that all clients observe a commit simultaneously.

DuckDB native snapshots are held by active transactions; arbitrary reopening of any historical logical commit is not assumed. This design requires pinning the snapshot during a group evaluation. Bound snapshot lifetimes to control retained versions and checkpoint pressure.

Mutation responses return commit IDs. The client can wait until a relevant subscription group has advanced through that ID before showing a write as reflected in its results. Reconnect resumes when possible or obtains a fresh full snapshot. Delivery may repeat messages; sequence checks make applying transitions idempotent.

Slow clients get bounded buffers and a replacement snapshot when necessary. Disconnecting them is preferable to unbounded server memory growth. Intermediate states may be coalesced while the latest committed state remains observable.

### Time is a dependency

A last-hour query changes even without new writes. Provide an explicit tracked clock/tick API, or require an `asOf` argument. Freeze its value for one evaluation and schedule invalidation at the relevant boundary. Do not allow an untracked wall clock to make cached results silently wrong.

## 9. Product analytics semantics

### Events and timestamps

Persist event time and ingestion time separately. Commit sequence tells us which writes are visible; it does not prove every real-world event for an event-time interval has arrived. Validate implausible future timestamps, define an allowed late-arrival range, and expose provisional/finalization policy separately from database freshness. Browser sources generally cannot prove event-time completeness.

Late events within the retained/allowed range update their historical bucket and invalidate affected queries. Events older than the accepted horizon receive an explicit error or enter a future backfill workflow. There is no silent historical rewrite outside the declared policy.

### Funnels

Initially support an ordered subsequence of event predicates for one stable subject, with a specified conversion window and entry time range. Define tie-breaking for equal event timestamps, repeated attempts, and whether one subject contributes at most once. Use distinct event records for distinct steps. Query planning must read far enough beyond the entry range to observe conversions allowed by the window.

Start with unique-subject conversion, one contribution per subject, explicit event predicates, and UTC timestamps. Expose the semantics in the API rather than leaving different query implementations to choose different meanings.

Incremental funnels require maintained per-subject state and rules for out-of-order events, expiration, and retractions. Defer this optimization until the recomputation reference implementation is correct.

### Retention

Define a cohort entry predicate, return predicate, reporting timezone, interval unit, and retention mode. Start with exact day-N retention rather than silently switching between day-N, rolling, and bracketed retention.

Distinguish first qualifying event inside a cohort selection window from first-ever event. First-ever semantics require retained first-seen history and cannot be inferred from an arbitrary short slice of raw events.

Mark immature cohorts as incomplete rather than zero. A D7 result needs enough history and observation time; a seven-day raw-retention deployment cannot automatically provide complete arbitrary D7 cohorts. Validate required history and permit longer configured retention. Keeping compact user/day state beyond raw retention is a later storage policy with its own rebuild and deletion implications.

### Dimensions and history

Make enrichment semantics explicit: event-time properties embedded in the fact preserve history; a join to current dimensions answers a different question. A change to current plan information must invalidate current-dimension queries. Materialized current-dimension joins require rebuilding affected state or a dedicated maintenance strategy.

### Exactness and limits

Start with exact results over bounded ranges. Later approximate distinct counts or quantiles must be opt-in and labeled with method/precision metadata. Define null handling, zero filling, ordering ties, maximum breakdown cardinality, result size, and timezone behavior consistently across native scans and rollups.

## 10. Runtime and security

Use TypeScript compilation and bundling at deployment time, plus generated types for server context, arguments, results, tables, and callable functions.

A V8-backed runtime is a candidate, not a dependency already selected and integrated. Its prototype must demonstrate bounded CPU, memory, cancellation, deterministic host calls, and safe shutdown. Run function workers with restricted OS privileges and expose only the intended database RPC surface. A JavaScript VM context or isolate by itself is not the entire security boundary.

Queries and mutations cannot access network, filesystem, process state, dynamic extension loading, or untracked entropy. SQL nondeterminism is also controlled: a restricted plan/function allowlist must prevent native `random()` or external table readers from bypassing the contract. Do not expose arbitrary SQL to browser callers.

Actions/connectors that need external side effects run separately. They can call mutations but do not inherit one transaction across an external network request. Implement an outbox and retry policy before claiming reliable scheduled external delivery.

DuckDB can read files, access networks, and load extensions. Configure it defensively and keep untrusted SQL out of the initial public API. Parameterizing values does not make arbitrary user-written SQL safe. [DuckDB security](https://www.duckdb.org/docs/2.0/operations_manual/securing_duckdb/overview)

Treat application code deployment as an administrative permission. End-user tenants cannot upload code. Every database host call enforces tenant and role scope even when a deployed function accidentally omits a filter. Start with one project/database per instance to simplify administrative isolation, with multiple application tenants enforced inside it.

## 11. Schema evolution and materialization rebuilds

Maintain schema and view versions in the catalog. Favor additive optional fields first. Define how missing, null, renamed, removed, and widened values behave; avoid rewriting the entire dataset for every deployment.

Activation follows: build and typecheck the bundle, validate the proposed catalog, prepare required physical structures, validate/backfill them, and atomically switch the active deployment pointer. Invalidate old query results when code or policy changes. Rollback of code is distinct from reversal of an irreversible data migration.

For a new materialized view:

1. Capture a snapshot at commit C and build a shadow version from that snapshot.
2. Pin the necessary change-journal history while the build runs.
3. Replay subsequent relevant changes exactly once into the shadow state, tracking a durable cursor.
4. Catch up through a publication barrier using the mutation coordinator.
5. Atomically activate the new definition and invalidate affected queries.

Do not sum the baseline and a log that includes baseline events. Update/delete replay requires before-images or a correct reconstruction/rebuild strategy. Publish only after correctness checks pass.

This is a future maintenance subsystem, not a claim that native index builds are automatically online. Prototype DuckDB DDL and long snapshot behavior; native index creation may require a bounded maintenance period. Document that limitation instead of promising zero-impact builds.

Bound maintenance snapshot lifetimes and retained journal bytes. If a rebuild cannot catch up within its resource budget, abort it safely and retain the active version. Chunked jobs must not accidentally combine unrelated snapshots while claiming a single consistent baseline.

## 12. Retention, deletion, and recovery

The first version keeps raw data and rollups on the same declared retention horizon. Longer-lived rollups are a future explicit policy. Expiration and user deletion are logical changes with corresponding aggregate repair and subscription invalidation.

For count and sum, subtraction can work when the removed contribution is known. For non-invertible state, rebuild affected buckets. Keep public queries from presenting an unrepaired view as current. Erasure jobs report completion only after source data, affected derived state, and applicable journal copies have been handled. Backup retention and recovery policy must prevent accidental resurrection of erased data.

Keep the change journal bounded, initially around 24 hours by time with a byte budget; pin necessary ranges for active maintenance. Clients older than the replay horizon get a full resync. The journal is not an unlimited historical audit store.

Physical recovery uses DuckDB's database file and WAL. On restart, recover native state, load the active deployment, resume durable jobs, and reestablish subscriptions from snapshots. A crash after commit but before the response must be safe to retry using the stored receipt.

Backups must be coordinated consistent backups, not an arbitrary copy of an active file. Start with an administrative quiesce/checkpoint/backup procedure, include deployment artifacts and catalog state, and validate restores on a clean instance. Online backup and point-in-time recovery can follow as separately engineered features. [DuckDB checkpoints](https://duckdb.org/docs/lts/sql/statements/checkpoint)

The initial deployment is a single node. Durable commit survives a process crash under the verified storage configuration; it does not provide continued availability through a VM failure or survive losing the only disk. Declare backup RPO/RTO from measured procedures rather than implying replication.

## 13. Self-hosting boundaries

Design for one database-owner service with persistent data and temp directories, separate function workers, and an optional dashboard. Package these later through a documented Docker Compose setup and a supported binary distribution if practical.

Required contracts now:

- Configurable bind address, public URL, storage path, memory/thread budgets, temporary-space limits, and credentials.
- No mandatory vendor account, cloud queue, managed object store, or hosted license check.
- Persistent deployment bundles and job state; restart must not depend on a developer laptop.
- Health and readiness checks, graceful shutdown, versioned migrations, and upgrade preflight checks.
- Metrics for ingestion lag, queue depth, commit latency, scans, invalidations, reruns, view cardinality, subscriber backlog, disk use, and checkpoint duration.
- Authenticated administration and a clear separation from write-only collector credentials.

Do not put two owner processes on the same writable database file or assume a shared network filesystem supplies coordination. Horizontal expansion will need a different ownership/replication design.

## 14. Delivery plan and decision gates

### Phase 0: executable specification and engine spike

Write the API and consistency contract, event/funnel/retention semantics, benchmark generator, and expected-result oracle. Pin exact engine/runtime versions after validation.

Build a throwaway vertical prototype for batched writes, one mutable dimension, one rollup, snapshot reads, change-journal invalidation, and a small WebSocket query. Compare DuckDB with ClickHouse on the same generated workload if DuckDB's ingestion, ART memory, retention deletes, or long reads threaten the target.

Exit: measured mixed-workload results and a deliberate engine decision. Do not finalize the public API around undocumented physical-engine assumptions.

### Phase 1: reliable analytical core

Implement the catalog, collector API, validators, identity/idempotency rules, mutation coordinator, native transaction integration, bounded journal, query compiler, and restart recovery.

Exit: retries do not duplicate events; failures do not partially commit source and rollup state; scan and ingestion budgets hold under load.

### Phase 2: TypeScript developer experience

Implement project initialization, schema compilation, generated APIs, function deployment, sandboxed queries/mutations, authenticated context, typed client calls, and `explain()`.

Exit: a developer can define a schema, deploy a function, insert a batch, and call a typed analytical query against a local instance.

### Phase 3: reactive execution

Implement dependency extraction, snapshot/journal registration barriers, shared query cache, WebSocket sessions, subscription groups, reconnect, monotonic transitions, clock ticks, and overload handling.

Exit: a live dashboard stays snapshot-coherent through concurrent writes, delayed consumers, reconnects, and redeployments without missed invalidations.

### Phase 4: product analytics

Implement declared incremental time-series/count/sum views, event exploration, exact bounded funnels, day-N retention, late-arrival correction, explicit deletion/repair, and safe view backfill.

Exit: analytical results match the reference oracle across duplicates, equal timestamps, late events, boundary windows, dimension changes, and deletions.

### Phase 5: operational hardening and self-hosted beta

Implement/document container packaging, supported Linux environments, backup/restore, retention scheduling, resource limits, observability, upgrade testing, and a minimal operator dashboard.

Exit: a fresh VM can start the system, recover after forced termination, restore a backup, and upgrade using a tested procedure.

These phases are dependencies and validation gates, not a calendar estimate. Team size and prototype findings are needed for a credible schedule.

## 15. Verification plan

Use generated datasets with realistic tenant skew, event-name distributions, property cardinalities, out-of-order arrival, and repeat producers. Include a hot tenant and many distinct dashboard arguments; shared identical subscriptions alone make caching appear unrealistically effective.

Correctness checks:

- Compare every optimized rollup/funnel/retention implementation to a simple offline reference.
- Inject failure before commit, after commit but before acknowledgment, and during recovery.
- Reproduce writes between query execution and subscription registration/replacement.
- Test empty-result invalidation, old/new dimension keys, moving time windows, and late historical writes.
- Check tenant separation in direct reads, nested calls, aggregate results, caches, reconnect, and authorization changes.
- Verify snapshot-coherent group transitions during ingestion and deployment.
- Check replay/backfill overlap, journal truncation, aborted builds, retention, and erasure.
- Exercise infinite-loop functions, memory growth, query cancellation, queue saturation, slow clients, full disk, and shutdown.
- Restore on a separate clean instance and compare catalog, committed events, receipts, views, and deployment behavior.

Performance checks:

The first executable mixed transport probe is now `npm run bench:mixed`, documented in [mixed workload benchmark](mixed-workload-benchmark.md). It uses a fresh persistent database, an 80% hot-tenant producer, varying HTTP query arguments, one WebSocket subscription per tenant, duplicates/replays, late events, and requested client cancellations. An independent commit-prefix oracle checks every captured result digest after load, including persisted reopen. Reports separate per-tenant/overall outcomes, latency distributions, acknowledgment-to-subscription visibility, and sampled files/client resource use. Aggregate read/write attempt caps pace generation without catch-up bursts; response-dependent loops can deliver less than the configured cap. The driver retains binary/module hashes and explicit configuration. Optional [operator telemetry](server-telemetry.md) samples process CPU/resident/private memory and fixed-cardinality transport counters on stderr, without a network metrics route or tenant labels; the driver captures its owned daemon's samples. Server measurements include warmup/drain and are distinct from client CPU/event-loop utilization. HTTP SDK parsing/hashing/pacing now runs in one owned child process; writer/subscriptions and final reference validation remain in the main process. Ordered IPC carries credentials privately, attempt summaries with bounded outstanding sends, and monotonic acknowledged watermarks. Reader freshness checks use the watermark received before each request; the final barrier verifies all attempts and the final watermark. Format-3 reports separate reader resources from main-client resources. Process separation does not isolate host resources or establish a distributed offered rate. This is a bounded closed-loop Windows development probe, not the release/Linux, open-loop, large retained-data, resource-isolation, or engine-selection gate below. Separate load hosts and repeatability/confidence measurements remain pending.

- Test all dataset sizes with ingestion and reads concurrently.
- Report p50/p95/p99 latency, throughput, freshness, rejection rate, memory, journal/WAL growth, temporary disk, index size, and restart time.
- Include cold-cache and warm-cache results, varying view counts and subscriber sharing.
- Measure retention deletes, native index builds, checkpointing, and backfill impact.
- Record raw-to-stored size and index memory separately; uniqueness indexes can dominate small-event workloads.

The original research did not include implementation measurements. Subsequent test and benchmark results are tracked in [implementation status](implementation-status.md); the targets in this design remain validation goals.

## 16. What stays outside the first release

Multi-node write consensus, automatic sharding, transparent cross-shard transactions, arbitrary incrementally maintained SQL, external BI protocol compatibility, anonymous identity merging, arbitrary long-running mutations, automatic current-dimension materialized joins, unlimited historical replay, and fully compatible Convex clients are outside the MVP.

Expand by measured need: first improve batching, plans, rollup coverage, and resource isolation; then consider project-level partitioning across independent owner instances. A single project requiring multiple writable nodes is a separate distributed database design. It must address replication, failover, commit ordering, distributed snapshots, view-state placement, and subscription routing rather than assuming the embedded engine can simply be replaced.

If owning a novel storage engine becomes a requirement, introduce a separate design for Arrow execution, Parquet segments, a durable mutation log, mutable state, snapshot manifests, compaction, and distributed ownership. Preserve SDK concepts, but expect substantial internal redesign.

## 17. Decisions to carry forward

Accepted from the product discussion: live product analytics first, a new SDK with Convex-like TypeScript workflow, sensible MVP targets, and self-hostability.

Proposed defaults: Rust service, embedded DuckDB pending the spike, isolated TypeScript functions, serial transactional mutations, native columnar analytical plans, synchronous simple rollups, bounded reactive recomputation, stable supplied subject IDs, and one Linux node.

The immediate next design artifact should be an executable API/semantics specification and the engine spike benchmark. The highest-risk questions are mixed-workload engine performance, native index memory, runtime cancellation/isolation, and correct snapshot-to-subscription handoff. Resolve those before investing in a broad dashboard or deployment platform.
