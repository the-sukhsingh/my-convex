# Server-enforced event schemas

Schemas are tenant-scoped, durable database state. Once a schema is deployed, every new ingestion request is checked against it inside the same native transaction as source events, rollups, receipts, commit IDs, and journal changes. HTTP, the SDK, and the local CLI share that engine enforcement. A caller cannot bypass it by skipping SDK validators or supplying a different tenant field.

Before a tenant's first deployment, ingestion remains schemaless at the property/event-name level, with the existing envelope and resource checks. This preserves existing deployments and the optional-schema workflow. There is no API to disable or remove enforcement after activation.

The implementation follows the core [Convex schema validation behavior](https://docs.convex.dev/database/schemas): validate existing data before activating a schema and validate future writes. Use [background staged validation](staged-schema-validation.md) for large retained datasets. Bounded synchronous deployment remains supported for small datasets and compatibility.

## Deploy from TypeScript

For background deployment, call `admin.stageSchema(schema, options)`, then `admin.waitForSchemaStage(options.requestId)` and check for `state === "active"`. The full [staging guide](staged-schema-validation.md) covers durable progress, cancellation, concurrent writes, and recovery. The following example uses the original bounded synchronous path:

Keep a separate deployment key in trusted tooling. The credential must explicitly grant `deploy` for the target tenant. Existing read/ingest keys do not acquire deployment rights automatically. The current `init-auth` command generates an operator key with read, ingest, and deploy; narrow keys for collectors and dashboards must be provisioned separately in the authentication file. Restart to load changed key configuration.

```ts
import { AnalyticsClient } from "@analytics-db/sdk";
import { schema } from "./schema.js";

const admin = new AnalyticsClient({ url: "http://127.0.0.1:3210", token: deployKey });
try {
  const current = await admin.getSchema();
  const receipt = await admin.deploySchema(schema, {
    requestId: "release-2026-12-12-schema-1",
    expectedVersion: current.active?.version ?? 0n,
  });
  console.log(receipt.version, receipt.commitId, receipt.validatedEvents);
} finally {
  admin.close();
}
```

The [product analytics example](../examples/product-analytics.ts) exposes a background `deployExample` helper separately from ordinary event collection. There is no automatic deployment on module import or frontend startup. The server receives a data-only JSON descriptor, not executable TypeScript.

Persist the exact request ID, expected version, and schema for retries. A timeout/lost response can occur after activation. Retry the identical request to recover its receipt. Fetching the new active version and silently replacing `expectedVersion` changes the request and is not an idempotent retry. The SDK does not auto-retry or overwrite a conflicting deployment.

Schema deployment and event ingestion have separate request-ID namespaces. All are tenant-scoped. A successful replay returns the original version/commit/hash/count with `replayed: true`, including after a later schema version has become active. A replay does not reactivate that old version; `getSchema()` reports current state.

## Atomic activation and compatibility

All publication and ingestion writes run on the same bounded owner queue. Background history reads use a separate native connection and a fixed commit baseline, with transactional forward checks for new writes. A synchronous deployment:

1. Parses the supported schema language and checks request identity.
2. Returns a previously committed matching deployment receipt, or rejects a reused ID with different content.
3. Compares the supplied expected version with the tenant's latest version. `0` means no deployment exists.
4. Checks every stored event for that tenant against the candidate, inside the deployment transaction.
5. Appends the next schema version, advances the global commit ID, and writes its receipt and a `schema` journal entry in one native commit.
6. Publishes its commit notification after durable commit, even if the network caller has disconnected.

A concurrent writer therefore runs either before validation (and is included in the scan) or after activation (and must match the new schema). It cannot enter an unchecked gap. A failed/cancelled queued deployment does not activate; an executing deployment can finish after an HTTP timeout. Native execution is not forcibly cancelled.

Compatibility is determined by actual stored events. Adding optional properties usually succeeds. Adding a required field fails if historical rows lack it. Changing a property type/literal, removing an event, or removing a property fails if it invalidates any stored row. No source data is rewritten or silently dropped. A failed validation, stale version, resource limit, or injected failure before commit leaves the active version, receipts, journal, and global commit unchanged.

Existing ingestion request receipts are checked before active-schema validation. Replaying an already committed write returns its original receipt without new writes. New request IDs, including duplicate-only batches, still validate against the active schema. One invalid event rejects the entire batch without consuming event IDs or request IDs.

Schema changes do not alter the current minute-series query operators. Their journal entries advance subscription visibility without treating them as new event contributions. Data rows/rollups stay unchanged. A deployment's commit ID is a database visibility marker, not event-time completeness. A failed/replayed deployment emits no new commit notification.

## HTTP contract

Both routes require Bearer authorization with `deploy`; read/ingest permission alone is insufficient. Origin/body/concurrency/deadline handling is shared with the existing transport.

`GET /v1/schema` returns a consistent snapshot:

```json
{"freshThroughCommit":"12","active":{"version":"2","commitId":"10","schemaHash":"<64 lowercase hex>","schema":{"version":1,"tables":{"events":{"kind":"immutable-events","events":{"purchase":{"type":"object","fields":{}}}}}}}}
```

`active` is null before first deployment. `POST /v1/schema` accepts:

```json
{"requestId":"release-1","expectedVersion":"0","schema":{"version":1,"tables":{"events":{"kind":"immutable-events","events":{"purchase":{"type":"object","fields":{"plan":{"type":"Unicode string"}}}}}}}}
```

Success is HTTP 200:

```json
{"version":"1","commitId":"1","schemaHash":"<64 lowercase hex>","validatedEvents":0,"replayed":false}
```

Versions and commits are canonical decimal strings on the wire and bigint in the SDK. Versions increase per tenant; commits increase across the whole database. `schemaHash` is SHA-256 of the server's canonical JSON representation (sorted object keys, significant array order), including descriptor format version. It is an identity/diagnostic field, not a client authorization token. Receipts and versions are retained indefinitely in this prototype.

| Status/code | Meaning |
| --- | --- |
| 400 `invalid_input` / `invalid_json` | Malformed/unsupported schema, invalid version/ID, or envelope |
| 400 `schema_validation_failed` | New event properties/name violate the active schema |
| 401 / 403 | Missing credential, wrong scope, or forbidden origin |
| 409 `schema_version_conflict` | Another deployment changed the expected version |
| 409 `schema_incompatible` | Existing events fail candidate validation |
| 409 `idempotency_conflict` | Committed request ID reused with different content |
| 422 `schema_validation_limit` | Scan/work limit reached; no new state committed |
| 413 / 503 / 504 | Existing body/admission/deadline behavior; a deadline can have unknown write outcome |

Validation errors do not echo stored property values. Deployment credentials are tenant-scoped and do not automatically grant query or ingestion permissions. There is no arbitrary SQL or uploaded-code path.

## Supported descriptor and bounds

Descriptor format 1 supports the SDK's single immutable `events` table. Event definitions are strict property objects. Supported node tags are `Unicode string`, `finite number`, `boolean`, `null`, `UTC millisecond timestamp`, `signed int64 bigint`, `literal`, `optional`, `array`, `object`, and `union`. Object fields are strict; missing and explicit null differ. An optional property can be absent, but null needs an explicit null/union validator. Nested int64 values must be canonical signed 64-bit decimal strings on the wire. JSON number literals follow JavaScript numeric equality; exact integer properties should use int64 strings.

- At most 256 event names, 4,096 validator nodes, and 32 validator nesting levels.
- At most 256 KiB canonical descriptor JSON; the overall HTTP body still has the 1 MiB cap.
- A generic descriptor-tree guard additionally limits JSON depth to 80 and values to 16,384 before AST parsing.
- Arrays have at most 10,000 elements. New-batch validation has a shared budget of 1,000,000 validator visits.
- Synchronous existing-data validation allows at most 100,000 events, 64 MiB of property JSON, 2,000,000 validator visits, and a five-second elapsed budget, whichever is reached first. These total limits do not apply to the staged path.

Existing rows are read in keyset pages of 64. Time checks happen between native queries/rows; they do not interrupt a running native scan, enforce a process RSS ceiling, or guarantee a five-second wall-clock response. Shared startup [native resource budgets](native-resource-limits.md) now apply to synchronous validation as well: default buffer-manager memory is 512 MiB, spill storage 1 GiB, and native execution threads two. These are instance-wide controls, not additional per-deployment allocations. Repeated native page queries and sorting still need large-table profiling. The owner queue is occupied during synchronous validation, so ingestion and schema administration can be delayed/rejected. Fixed analytical queries and subscription evaluations have a separate bounded read pool, but still share native engine resources. These limits are hard prototype gates, not tested capacity targets. There is no sampling or successful partial validation.

A synchronous deployment above these limits fails safely; submit a background job instead. Background jobs support native reader interruption on explicit cancellation/shutdown; synchronous deployments still cannot be forcibly cancelled. Foreground analytical read deadlines/cancellation use their own watchdog and do not change deployment behavior. Hard native cleanup deadlines, stronger scheduling guarantees, scan sharing, and data migration jobs remain future work. The schema currently validates JSON properties; it does not create typed physical columns, indexes, dimension tables, retention rules, or executable functions. Unused old schema versions cannot currently be pruned.

## Persistence upgrade and verification

Opening a physical format-1 or format-2 database upgrades it transactionally to format 3. Format 2 introduced schema versions/receipts and journal kinds; format 3 adds staged jobs and companion ingestion markers without rewriting source rows. Existing source, rollups, receipts, and commits remain intact. See the [staging guide](staged-schema-validation.md) for recovery constraints. Take a coordinated backup before a persistent upgrade; older binaries must not write format 3. No downgrade tool is implemented.

Rust tests cover tenant isolation, direct ingestion enforcement, historical compatibility, malformed descriptors, canonical int64 properties, stale/concurrent deployments, idempotent replay, synchronous scan gates, injected failure after catalog writes, reopen, abrupt process exit/WAL recovery, and a format-1 migration fixture. Loopback HTTP/SDK tests exercise authorization, raw-protocol bypass attempts, live visibility, replacements, staged jobs, and lost acknowledgments. Linux operation, production large-data deployment performance, and real browser hydration remain separate validation gates.
