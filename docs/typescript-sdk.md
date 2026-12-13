# TypeScript schemas and SDK, version 0.1

The SDK provides typed event declarations, named query/mutation references, an HTTP/WebSocket client, optional React hooks, and server-enforced schema deployment. It supports [resumable background validation](staged-schema-validation.md) for large deployments as well as the bounded synchronous [schema deployment contract](schema-deployment.md). The package is a private local workspace package, not a published npm release.

## Install and check

From the repository root, with Node 22.15 or newer:

```sh
npm ci --ignore-scripts
npm test
cargo build --locked --bin analytics-db-server
npm run test:server
```

`npm test` builds ESM JavaScript/declarations, checks the example and negative TypeScript cases, and runs unit/React lifecycle tests. The separate server test starts the real Rust executable on loopback, generates temporary credentials, verifies HTTP/WebSocket behavior and restart, and cleans up. Set `ANALYTICS_SERVER_BIN` to test a different executable. The native build may take tens of minutes on a clean machine.

For another local npm project, build here, then install `./packages/sdk` from this checkout (or use a workspace link). Package exports are `@analytics-db/sdk`, `@analytics-db/sdk/values`, `@analytics-db/sdk/server`, and `@analytics-db/sdk/react`. The core has no runtime dependencies. React is an optional peer, tested with React 19.2.0; TypeScript declarations were checked with 5.9.3. Browser APIs appear in client types, so TypeScript projects need DOM declarations or equivalent environment types.

## Schema and named API

```ts
import {
  defineSchema, defineEventTable, v, mutation, query,
} from "@analytics-db/sdk";

export const schema = defineSchema({
  events: defineEventTable({
    purchase: v.object({
      plan: v.union(v.literal("pro"), v.literal("team")),
      seats: v.number(),
    }),
    page_view: v.object({
      path: v.string(),
      referrer: v.optional(v.string()),
    }),
  }),
});

export const api = {
  events: { track: mutation({ schema }) },
  metrics: {
    purchases: query({ schema, event: "purchase" }),
    activity: query({ schema }),
  },
} as const;
```

`events` is the one physical immutable event table currently supported. Its declaration keys are event names, and each object's fields describe that event's `properties`. Every event also has `eventId`, `subjectId`, `eventTimeMs`, and optional `amountMicros`. Event names discriminate the inferred input union: a `purchase` cannot contain `page_view` properties.

Available validators: `v.string()`, finite `v.number()`, `v.boolean()`, `v.null()`, `v.literal(...)`, `v.optional(...)`, `v.array(...)`, strict `v.object(...)`, `v.union(...)`, `v.timestamp()`, and `v.int64()`. Timestamps are safe integer UTC milliseconds; int64 values are signed-range `bigint`. Optional object fields may be omitted. Unknown fields, custom prototypes, accessors, lone surrogate strings, and invalid values are rejected. Objects/arrays are copied and frozen, with nesting limited to 32 and arrays to 10,000 elements. `v.number()` is a JavaScript floating-point value; use `v.int64()` for exact integer properties.

`Infer<typeof validator>`, `InferEvent<typeof schema>`, `FunctionArgs<typeof reference>`, and `FunctionReturnType<typeof reference>` expose inferred application types. `schema.parseEvent(unknown)` validates untyped input directly. `schema.toJSON()` produces an immutable deployment descriptor, including format version 1.

The SDK validates inputs locally and exports a descriptor for deployment. **Submit `admin.stageSchema(schema, { requestId, expectedVersion })`, wait with `admin.waitForSchemaStage(requestId)`, and check that its state is `active`.** Use a tenant-scoped deploy key. `admin.getSchema()` returns the current active version/descriptor; use `0n` as expected version before first deployment. Bounded synchronous `admin.deploySchema(...)` remains available for small datasets. The server checks existing events before activation and enforces the active schema on all new ingestion paths, including raw HTTP and the CLI. Until first deployment, property/event-name ingestion is schemaless. Never treat SDK validation alone as an authorization boundary. Query result event names remain typed as string because a reference need not be bound to the currently deployed schema version.

These references bind the existing atomic ingestion and minute-series operations; their names are local imports, not server function identifiers. Types flow through ordinary imports without a code-generation step. Deployment persists a data-only schema catalog and checks compatibility; it does not upload handlers, rewrite data, create physical typed columns/indexes, configure retention, or introduce a general analytical plan compiler. See the [deployment guide](schema-deployment.md) for admin permissions, exact retry/CAS semantics, synchronous validation limits, and persistence upgrades.

For background progress, `getSchemaStage(requestId)` returns immutable state and exact bigint historical counts. `cancelSchemaStage(requestId)` explicitly cancels pending work. `waitForSchemaStage(requestId, { signal, pollIntervalMs })` returns active/failed/cancelled state without a global deployment timeout. Signal abort or `client.close()` cancels polling while the server job persists. Staged activation receipts encode their historical count as a decimal string/bigint, so they do not inherit the synchronous receipt's 100,000-row bound. See the [staging guide](staged-schema-validation.md) for its snapshot/forward-check contract and terminal error codes.

## Typed HTTP calls and exact numbers

```ts
import { AnalyticsClient } from "@analytics-db/sdk";
import { api } from "./api.js";

const client = new AnalyticsClient({
  url: "http://127.0.0.1:3210",
  token: readIngestKeyFromTrustedConfiguration,
});

const receipt = await client.mutation(api.events.track, {
  requestId: "purchase-batch-1",
  events: [{
    event: "purchase", eventId: "purchase-1", subjectId: "user-1",
    eventTimeMs: 65_000, amountMicros: 9_990_000n,
    properties: { plan: "pro", seats: 1 },
  }],
});
const result = await client.query(api.metrics.purchases, {
  fromMs: 0, toMs: 120_000,
});
console.log(receipt.commitId, result.rows[0]?.count); // bigint
client.close();
```

See the complete, typechecked [example](../examples/product-analytics.ts). A query range is half open, UTC, minute-aligned, nonempty, and at most 31 days. Queries return sparse count/sum buckets. The optional event filter is fixed by the reference; callers cannot override it in arguments. This API does not yet implement funnels or retention.

In JavaScript, event `amountMicros` and `v.int64()` properties are `bigint`; their wire representation is an exact decimal string. Returned commit IDs, counts, and 128-bit amount totals become `bigint`. Timestamps and bounded receipt counts remain numbers. Nested int64 properties are stored as JSON decimal strings by the current server. This API has no raw-property read method yet. Native `JSON.stringify(result)` rejects bigint; convert it explicitly for your own output boundary.

The SDK snapshots/validates inputs and serializes before awaiting credentials. The HTTP envelope and canonical-event estimate are each bounded to 1 MiB; responses are capped at 4 MiB and validated before delivery. The server remains authoritative for limits. SDK byte checks allocate serialized strings locally and are not a memory isolation mechanism.

Every mutation requires an explicit stable `requestId`. Keep the same ordered events and ID when retrying a lost response. The SDK never automatically retries HTTP calls or invents retry identities. Changing a validated payload under the same request ID is a conflict. An aborted, timed-out, or disconnected write can already have committed.

`ApiError` exposes `code`, `status`, optional `retryAfterMs`, and a conservative `outcomeUnknown` for server failures. `TransportError.outcomeUnknown` is true for mutation transport/result failures after sending begins. Local validation throws `ValidationError`. Error flags cannot prove rollback. HTTP error classification deliberately errs toward treating server failures as potentially committed. Read-only calls never write, regardless of error classification.

`token` can also be an async provider, invoked on every HTTP request and reconnect. Provider failures are redacted and terminal for that subscription; create a new watch after fixing configuration. HTTP defaults to a 15-second client timeout; `timeoutMs` and a per-call `{ signal }` support cancellation. Closing the client aborts its HTTP requests and closes its subscriptions. Running writes can still commit after cancellation. The server interrupts analytical reads when their awaiting handler is dropped or their native budget expires; HTTP client abort does not prove immediate server-side disconnect detection. Observed WebSocket close cancels in-flight subscription evaluation. Native cleanup is cooperative. Custom `fetch` implementations must honor AbortSignal.

Base URLs may include a reverse-proxy path prefix. Credentials, URL query parameters, and fragments are rejected. HTTP requests omit cookies and refuse redirects. Browser access still requires configuring the server's exact allowed origins. Use separate tenant-scoped read keys for authorized dashboards and ingest keys for collectors; keep write keys out of public frontend bundles.

## Live subscriptions

```ts
const unsubscribe = client.onUpdate(api.metrics.purchases,
  { fromMs: 0, toMs: 120_000 },
  result => console.log(result.freshThroughCommit, result.rows),
  error => console.error(error.message));

// Later:
unsubscribe();
```

For connection/freshness state, use `const watch = client.watchQuery(reference, args)`, `watch.subscribe(listener)`, `watch.getSnapshot()`, and `watch.close()`. `subscribe` receives a zero-argument notification when immutable state changes; read initial state with `getSnapshot()`. Its returned cleanup removes that listener; closing the watch releases the socket. States are `connecting`, `live`, `reconnecting`, `error`, and `closed`.

Each watch owns one socket. Authentication is its first frame; keys never enter socket URLs. Snapshot/update messages replace rows; `advance` preserves rows and advances visibility. Commit comparison uses bigint. A visibility marker describes database commits, not event-time completeness. Late data can revise an old bucket.

Reconnect uses capped exponential backoff with jitter, obtains credentials again, and waits for a full `reset` snapshot. Defaults are a 250 ms initial backoff cap, 15-second maximum cap, and 10-second connection/initial-snapshot deadline. `watchQuery` options can override those values or set `reconnect: false`. Prior rows are retained while reconnecting and can be stale; only `live` means the socket has a current baseline. A restored server can legitimately reset to a lower commit ID. Within one connection, regression, update-before-baseline, duplicate snapshots, unsupported versions, binary frames, and invalid/oversized payloads are terminal protocol errors.

Transient transport failures and `unavailable`/`overloaded`/`timeout`/`deadline_exceeded` frames reconnect, including deadlines before the first snapshot. Reconnect opt-out makes these terminal instead. Authentication/policy failures stop. Callback exceptions are isolated from synchronization; `onListenerError` can report them. Watches do not share sockets/executions, provide cross-query snapshot consistency, implement optimistic updates, follow a moving time window, or resume deltas. There is no SDK durable offline queue.

## React

React hooks are an optional export and do not load React in framework-neutral clients:

```tsx
import { AnalyticsProvider, useQuery, useMutation, useQueryState } from "@analytics-db/sdk/react";
import { api } from "./api.js";

function Purchases() {
  const result = useQuery(api.metrics.purchases, { fromMs: 0, toMs: 120_000 });
  const track = useMutation(api.events.track);
  // Call track({ requestId, events }) from an event handler/collector as appropriate.
  return <span>{result ? (result.rows[0]?.count ?? 0n).toString() : "Loading…"}</span>;
}

// Create one client outside render. Provider does not own/close it.
// <AnalyticsProvider client={client}><Purchases /></AnalyticsProvider>
```

`useQuery` returns undefined while loading, retains prior rows while reconnecting, and throws terminal subscription errors to an error boundary. `useQueryState` exposes the complete state for stale/reconnecting UI. Pass `"skip"` instead of arguments to disable either hook. `useMutation` returns a stable typed callback. No optimistic mutation projection is applied.

Hooks use React's [external store contract](https://react.dev/reference/react/useSyncExternalStore), cached immutable snapshots, and lifecycle-owned subscriptions. Equal inline range objects preserve the connection. Changing client, reference, or argument values replaces it. Unmount/skip cleans it up; Strict Mode cleanup cannot resurrect a cancelled connection. Render and the server snapshot path do not open sockets; SSR initially displays loading. Real browser hydration and DOM integration remain validation gates; current React checks use a renderer fixture, whose deprecation notice is nonfatal.

The API borrows the declaration/validator workflow described in [Convex schemas](https://docs.convex.dev/database/schemas), while remaining a separate analytical protocol and implementation. ESM package exports/declarations follow the [TypeScript module model](https://www.typescriptlang.org/docs/handbook/modules/reference.html).
