# Background staged schema validation

Use staged deployment for retained datasets that cannot fit the synchronous deployment scan. Admission persists a job and returns promptly; a separate native reader validates history while the mutation owner continues serving ingestion and queries. The staged path has no total 100,000-event, 64 MiB, or five-second scan limit. The existing synchronous `deploySchema` operation remains available with its original limits.

## Developer workflow

```ts
const current = await admin.getSchema();
const options = {
  requestId: "release-background-1",
  expectedVersion: current.active?.version ?? 0n,
};
await admin.stageSchema(schema, options);
const job = await admin.waitForSchemaStage(options.requestId, {
  pollIntervalMs: 250,
  signal: cancellationSignal, // optional; stops waiting, not server execution
});
if (job.state !== "active") {
  throw new Error(`Schema ${job.state}: ${job.errorCode}`);
}
console.log(job.receipt?.version, job.validatedEvents);
```

The client requires a tenant-scoped `deploy` key. Staging does not upload code. The [typechecked example](../examples/product-analytics.ts) uses background staging in `deployExample`.

`getSchemaStage(requestId)` reads progress. `cancelSchemaStage(requestId)` explicitly cancels pending validation. `waitForSchemaStage` returns any terminal state (`active`, `failed`, or `cancelled`), so callers must check it. It has no overall deployment deadline; individual HTTP requests retain their normal timeout. Aborting its signal or closing the SDK client stops polling without cancelling the persisted job. HTTP/network errors are surfaced rather than automatically retried.

Retry admission with the same request ID, expected version, and descriptor after a lost response. This returns the same durable job, even if it has already activated, failed, or been cancelled. Reusing an admitted ID with different content is a conflict. Failed/cancelled jobs retain their IDs; use a new ID for a new attempt. Staged-job IDs and synchronous deployment receipt IDs have separate tenant-scoped namespaces.

Activation is automatic after validation succeeds. This API does not leave a validated candidate waiting for manual promotion. Cancellation cannot undo activation: if publication wins the race, cancellation returns `active` with its receipt.

Once cancellation commits, the coordinator also requests interruption of that job's running or queued reader page. The durable `cancelled` response does not wait for native execution to unwind. Cancellation is matched by tenant and request ID, so a late repeat cannot interrupt a replacement job. It never interrupts the mutation connection.

## States and progress

| State | Meaning |
| --- | --- |
| `validating` | Durable admission or checkpointed historical scan; active schema remains unchanged |
| `active` | Schema version, activation receipt, commit ID, and journal entry published atomically |
| `failed` | Validation, resource, reader, or expected-version check failed; prior active schema preserved |
| `cancelled` | Pending job stopped; late page results cannot publish it |

`baselineCommit`, `validatedEvents`, and `validatedBytes` are canonical nonnegative int64 decimal strings on the wire and bigint in the SDK. Counts cover only the fixed historical baseline; concurrent writes are checked separately and do not inflate historical progress. The staged activation receipt's `validatedEvents` is also a decimal string, unlike the bounded synchronous receipt's numeric count. The SDK checks response request identity and rejects contradictory states or lossy counters.

The receipt records the version that this job activated. Later schema deployments do not change that historical receipt. `getSchema()` reports the currently active catalog. Job status omits source row identifiers/property values and exposes redacted error codes.

## Snapshot and live-write correctness

Admission runs on the mutation owner, compares the expected active version, and records the current global analytics commit as a fixed baseline. No long-lived native snapshot is pinned.

Every newly inserted event gets an ingestion commit marker in the same transaction as its source row, rollup, ingestion receipt, global commit, and journal entry. Markers live in a private companion table. Older events without a marker are treated as legacy commit zero.

The reader walks immutable event IDs in ascending order, filtering markers to commits at or before the job's baseline. Each page uses a short native read snapshot. This is a complete historical baseline because old events cannot change or disappear in the current append-only engine. New events are excluded even when their IDs sort behind the persisted cursor. The cursor/count/byte checkpoint is saved atomically by the mutation owner after a successful page.

While the job is pending, accepted ingestion also checks the candidate inside the event's write transaction. A candidate mismatch or candidate work-budget failure marks the job failed **without rejecting a write that satisfies the active schema**. That failure commits with the source write; if the source transaction rolls back, the job failure rolls back too. Writes rejected by active-schema validation or idempotency conflict cannot poison the candidate. Already-committed request replays do not write new data.

Final publication runs on the owner. It rechecks job state, the expected active version, and the page's starting cursor. Cancelled/failed/stale page results are discarded. After all historical rows have been checked, it appends the schema version and atomically stores the active job/receipt, global commit, and schema journal entry. Forward checks remain in effect until that transaction completes, leaving no unchecked handoff gap.

A competing synchronous publication makes an older candidate fail its final version check. Immutable job identity plus cursor comparison prevents duplicate page results from double-counting. Crash/restart resumes from the last committed checkpoint; uncommitted progress is rescanned. Pending jobs are discovered automatically when the coordinator starts.

The current engine has no event deletion, retention, or correction jobs. Such features must integrate with staged validation and marker maintenance before being enabled; this baseline proof must not be reused for mutable or disappearing rows.

## Scheduling, resources, and recovery

There is one read worker and one bounded request/result slot. Jobs take turns by tenant/request key between pages. Foreground commands and completed pages are serviced by the owner without waiting for a whole history scan. A deterministic test blocks the reader and verifies ingestion/query completion while the stage remains pending.

At most one job may be validating per tenant and 16 across an instance. This bounds candidate checks and active job state. Descriptor limits and active-ingestion limits are unchanged.

The reader first measures maximum property-JSON width in the immutable baseline, outside the mutation owner. It caches that sizing hint for at most 16 jobs. Each page then selects between 1 and 4,096 rows, sized to keep the selected property payload at approximately 4 MiB or less. This avoids thousands of tiny scan/checkpoint transactions for small events while shrinking pages for wide events. Validation also yields at 4,000,000 validator visits or 50 milliseconds of validation work. These are cooperative page budgets, not whole-deployment limits. A row that exhausts remaining page work is retried from the last checked cursor on a fresh page; a single row that exceeds a fresh budget fails safely.

These page budgets do not bound native query duration or DuckDB's sort/join memory. Explicit cancellation and shutdown request native interruption on the dedicated read connection. A cancellation token also skips queued pages and stops validation between rows/queries. While a cancelled page still owns the reader, interruption is retried every 10 milliseconds when the owner can service its timer, covering a cancellation racing native query startup. The identity lock prevents a late interrupt from reaching a replacement job. No hard cancellation or per-request latency deadline is guaranteed; native execution must cooperate, and foreground owner work can delay timer service.

The pinned bundled DuckDB build requires MSVC C++ exception unwinding. The workspace supplies `/EHsc` through target-specific CXXFLAGS in `.cargo/config.toml`, and the application build rejects MSVC configurations without that flag. Initial cancellation testing without it left native locks/context state behind, breaking subsequent reads and physical file reopening. This matches the build defect described in [DuckDB Rust issue 774](https://github.com/duckdb/duckdb-rs/issues/774). Custom MSVC compiler flags must retain `/EHsc`; invoke Cargo from the workspace root so its configuration is loaded. Cancellation tests require reader reuse and file reopen/resume to succeed, in addition to observing interruption. No dependency version or storage-format change is needed for this build correction.

Native result metadata and engine execution need additional memory beyond the property-payload budget. The reader shares CPU, disk, cache, and native engine resources with ingestion. All connections now share startup [native resource budgets](native-resource-limits.md): defaults are 512 MiB of buffer-manager memory, 1 GiB of spill storage, and two native execution threads. They are instance-wide controls, not per-page/tenant reservations or a process RSS ceiling. Native failures retain the staged job's existing safe failure behavior; no successful partial validation is published. Keyset queries and marker joins still need profiling on larger/realistic datasets. Normal fixed analytical queries and subscription evaluations use a separate bounded two-worker pool with its own deadline/cancellation watchdog; the legacy synchronous deployment still occupies the mutation owner. Staging retains its own dedicated reader and scheduling. Foreground read deadlines do not apply to staged jobs; HTTP timeouts do not interrupt synchronous deployments or cancel persisted staging jobs. A job failed by a concurrent candidate check may still occupy the staging reader until its current page returns.

Short job-bookkeeping transactions use the same owner but do not advance the analytics commit or emit analytical notifications: source/active-schema visibility has not changed. Activation does. Ingestion that invalidates a candidate advances its ordinary event commit, with the candidate failure in that same native transaction.

Reader failures mark pending jobs failed when the owner can persist the result. A failed progress transaction leaves the old checkpoint intact and retries with backoff. Process restart recreates the reader and resumes durable pending jobs. Shutdown stops scheduling new pages, requests interruption, drains accepted foreground work, and closes/joins the read connection before acknowledging. During the final join it repeats interruption until the worker exits. Interrupted shutdown results are discarded; jobs remain pending at their last durable checkpoint for restart. Shutdown still waits for native cleanup and has no hard upper bound.

Jobs, receipts, and marker rows are retained indefinitely in this prototype. There is no external queue, mandatory managed service, or distributed lease system.

## HTTP API

All endpoints require `deploy` authorization before parsing input:

| Endpoint | Input | Result |
| --- | --- | --- |
| `POST /v1/schema/stages` | Same `{requestId, expectedVersion, schema}` as synchronous deployment | 202 and current durable job status |
| `GET /v1/schema/stages?requestId=...` | URL-encoded request ID | 200 status or 404 `schema_stage_not_found` |
| `POST /v1/schema/stages/cancel` | `{ "requestId": "release-background-1" }` | 200 current status after cancellation attempt |

Status example:

```json
{"requestId":"release-background-1","state":"validating","baselineCommit":"7","validatedEvents":"100001","validatedBytes":"200002","schemaHash":"<64 lowercase hex>","errorCode":null,"receipt":null}
```

An active receipt has `version`, `commitId`, `schemaHash`, and `validatedEvents`, with all integer fields encoded as decimal strings. Pending/failed/cancelled statuses have a null receipt.

Admission uses the existing descriptor/expected-version/idempotency errors. A second pending job for a tenant returns 409 `schema_stage_busy`; exhausted global capacity or unavailable reader returns 503 `schema_stage_capacity`. Read/ingest-only keys cannot inspect or cancel jobs. A different tenant receives 404 for another tenant's request ID.

Accepted-job failures appear in `state`/`errorCode`, not as later HTTP admission errors. Codes include `candidate_mismatch`, `validation_budget`, `schema_version_conflict`, `reader_error`, `reader_unavailable`, and `invalid_catalog`. Native diagnostics and source property values are not exposed. `cancelled` is the explicit cancellation code.

## Physical format and validation

Physical catalog formats 1 and 2 upgrade transactionally to format 3. It adds staged jobs and event commit markers without rewriting existing source rows. The marker companion table deliberately avoids altering the existing events table: recovery testing exposed a DuckDB 1.4.4 WAL replay failure when its timestamp default was rebound during ALTER. A related [upstream report](https://github.com/duckdb/duckdb/issues/21490) describes the default-binding recovery failure. The implemented migration must pass abrupt-exit recovery without relying on a post-migration checkpoint window. Older binaries must not write format 3; downgrade is not implemented.

The reader uses a cloned connection in the same database-owner process, following DuckDB's [in-process concurrency model](https://www.duckdb.org/docs/1.4/connect/concurrency). It executes fixed parameterized reads; all writes remain on the owner. It is not an executable-code sandbox.

Tests exercise cursor resume, inserts behind the cursor, concurrent candidate failure, cancellation races, competing schema versions, duplicate page delivery, transaction rollback, blocked-reader foreground progress, restart after abrupt process exit, and a 100,001-row historical fixture with concurrent genuine ingestion. Additional tests interrupt a deliberately long native read, verify subsequent deployment by another tenant and continued ingestion, skip a cancelled queued page, reject stale/cross-tenant interrupt identity, and interrupt shutdown before reopening/resuming the pending job. Fixture construction uses native set operations and is not an ingestion throughput measurement. Linux execution, production latency, million-row staging, realistic wide/skewed properties, and fault injection during native I/O remain validation gates.
