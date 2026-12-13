# Analytics server protocol, version 1

This is the fixed event-ingestion and minute-series API around the Rust core. It does not deploy TypeScript functions, execute SQL supplied by clients, or implement a general Convex-compatible protocol.

The [TypeScript SDK](typescript-sdk.md) binds this protocol with typed declarations, exact bigint conversion, live subscriptions, and optional React hooks. [Schema deployment](schema-deployment.md) activates durable, tenant-scoped enforcement in the server, including for raw HTTP ingestion.

## Start locally

Generate an authentication file without printing its key. The command creates missing parent directories and refuses to overwrite an existing file:

```powershell
cargo run --bin analytics-db-server -- init-auth data/auth.json my-project
$env:ANALYTICS_AUTH_FILE = (Resolve-Path data/auth.json).Path
cargo run --bin analytics-db-server -- data/analytics.duckdb 127.0.0.1:3210
```

The generated file contains one 256-bit random operator token, represented by 64 hexadecimal characters. It grants `read`, `ingest`, and `deploy` for the specified tenant. The generator uses mode 0600 on Unix; Windows inherits the destination directory's ACL, which the operator must restrict. Authentication files in `data/` are excluded from Git. Existing key files are unchanged; grant deployment rights explicitly to a trusted operator key and restart to load configuration.

The server requires `ANALYTICS_AUTH_FILE`. It binds to `127.0.0.1:3210` unless a different numeric socket address is provided. `ANALYTICS_QUEUE_CAPACITY` sets each of two independent waiting queue sizes (mutation/admin and analytical reads), from 1 to 1024, default 64 each, in addition to executing work. The analytical pool has two native worker threads; schema staging keeps its separate reader. Create the database's parent directory before starting if it differs from the generated authentication directory.

`ANALYTICS_READ_TIMEOUT_MS` sets the analytical read budget, from 1 to 300000 milliseconds, default 5000. It includes waiting in the read queue, native snapshot startup, and evaluation for queries, subscription setup, and each refresh. It does not change ingestion/synchronous deployment limits or the separate staged-job policy. Native interruption and cleanup are cooperative; this value is not a guaranteed response or cleanup completion time.

Native defaults are now 512 MiB of buffer-manager memory, 1 GiB of spill space, and two native execution threads, shared by the writer and all readers. `ANALYTICS_MEMORY_LIMIT_BYTES`, `ANALYTICS_MAX_TEMP_BYTES`, `ANALYTICS_NATIVE_THREADS`, and `ANALYTICS_TEMP_DIRECTORY` configure them at startup; zero temporary bytes disables spilling. See [native resource budgets](native-resource-limits.md) for ranges, filesystem behavior, API options, and the distinction from process/container limits. This replaces host-dependent native defaults. Resource exhaustion retains the redacted `database_error` response; it is not classified by matching engine messages.

Use TLS termination and connection/header/write timeout limits at a reverse proxy for remote deployment. Built-in limits cover request processing and upgraded WebSockets; they do not bound every raw TCP connection lifetime. Docker packaging and production deployment hardening are still pending.

`ANALYTICS_TELEMETRY_INTERVAL_MS` enables operator-only JSON diagnostics on stderr, default off. See [server telemetry](server-telemetry.md) for ranges, process metrics, counter meanings, platform coverage, and log-draining requirements. There is no network telemetry route.

## Credentials and origins

The startup JSON has this shape. The placeholder is intentionally too short to be a valid credential; use generated keys:

```json
{
  "keys": [
    {"token":"<GENERATED_TOKEN>","tenantId":"my-project","permissions":["read","ingest"]}
  ],
  "allowedOrigins": ["http://localhost:5173"]
}
```

Keys are opaque API keys, not user sessions or JWTs. Each is scoped to exactly one tenant. `ingest` can append events; `read` can query and subscribe; `deploy` can inspect and replace the tenant's schema catalog. Deployment rights do not imply read or ingest rights. Provision separate collector, authorized dashboard, and trusted deployment keys. A read key grants access to the configured tenant's analytics and belongs only in authorized clients.

Keys must be 32–256 non-whitespace ASCII characters. Configuration rejects duplicate tokens, empty scopes, unknown fields, and invalid origins. The file is limited to 1 MiB, 256 keys, and 64 origins. After parsing, the authorization layer retains SHA-256 digests and compares them in constant time. The process does not log credentials or accept credentials in query parameters.

Restart the server to rotate or revoke keys or change allowed origins. The file is not watched for live updates. Graceful restart closes old WebSocket sessions and new sessions authenticate against the new configuration.

Browser origins must match an allowed `http://host[:port]` or `https://host[:port]` exactly, without a trailing slash. The generated configuration initially allows no browser origins. Clients without an Origin header, such as native SDKs, still require a valid key. Origin checks are not a substitute for authentication.

Allowed-origin preflight uses `GET, POST, OPTIONS` and `Authorization, Content-Type`. Responses use `Cache-Control: no-store` and `Vary: Origin`. No cookie authentication or wildcard origins are used.

## HTTP API

| Method and path | Authorization | Result |
| --- | --- | --- |
| `GET /health` | None | Shutdown-aware process/owner availability and protocol version |
| `POST /v1/ingest` | Bearer key with `ingest` | Durable ingestion receipt |
| `POST /v1/query` | Bearer key with `read` | One snapshot of the minute-series query |
| `GET /v1/schema` | Bearer key with `deploy` | Current tenant schema and visibility point |
| `POST /v1/schema` | Bearer key with `deploy` | Atomic schema validation/activation receipt |
| `POST /v1/schema/stages` | Bearer key with `deploy` | 202 durable background validation job |
| `GET /v1/schema/stages?requestId=...` | Bearer key with `deploy` | Job progress/terminal receipt |
| `POST /v1/schema/stages/cancel` | Bearer key with `deploy` | Cancel pending job using JSON requestId |
| `GET /v1/subscribe` | First WebSocket message with `read` | See below |

HTTP data routes authenticate before parsing JSON. Tenant identity comes solely from the credential, never a request field or `X-Tenant-ID` header.

### Ingestion

```json
{
  "requestId":"batch-1",
  "events":[
    {"eventId":"event-1","subjectId":"user-1","event":"purchase","eventTimeMs":65000,"amountMicros":"9990000","properties":{}}
  ]
}
```

Use `Authorization: Bearer <token>` and `Content-Type: application/json`. The entire HTTP body is limited to 1 MiB. The core additionally enforces 10,000 events and 1 MiB of canonical event JSON; omitted defaults can increase canonical size. Unknown envelope or event fields are rejected.

Success is HTTP 200 with the existing core receipt:

```json
{"commitId":"1","inserted":1,"duplicates":0,"replayed":false}
```

A response follows native commit, including source events, rollups, request receipt, commit sequence, and journal. Repeating the same request ID and canonical ordered batch returns the original receipt with `replayed: true`. Conflicting request or event IDs reject the complete batch with HTTP 409.

After the tenant's first schema deployment, a new request must match its active event names/property definitions. Validation occurs inside the coordinator's native write transaction and rejects the whole batch with `schema_validation_failed`; it cannot be bypassed through raw HTTP. Previously committed request replays recover their original receipts before schema validation. Before first deployment, event properties retain the earlier schemaless behavior.

### Query

```json
{"fromMs":0,"toMs":120000,"event":"purchase"}
```

`event` is optional. The range is UTC, minute-aligned, half open, and at most 31 days. Results are sparse minute buckets ordered by minute and event. Amounts and counts are exact decimal strings. More than 10,000 result rows is an error, not truncation. See the [core contract](api-contract.md) for details.

```json
{
  "freshThroughCommit":"1",
  "rows":[{"bucketStartMs":60000,"event":"purchase","count":"1","totalAmountMicros":"9990000"}]
}
```

### Errors and retry behavior

Data-route errors use an `error` object with a stable code and a human-readable message. Clients should branch on code/status, not message text. Unknown routes and invalid HTTP/WebSocket handshakes can use framework error responses.

| HTTP status | Meaning |
| --- | --- |
| 400 | Invalid JSON, query, batch, or protocol input |
| 401 | Missing/invalid key, with `WWW-Authenticate: Bearer` |
| 403 | Missing permission or disallowed Origin |
| 408 | Analytical read cancelled (`read_cancelled`), when an awaiting caller remains |
| 409 | Idempotency or schema version/compatibility conflict |
| 413 | HTTP body exceeds 1 MiB |
| 422 | Schema validation scan/work limit reached; no new state committed |
| 503 | Queue/concurrency limit or shutdown, with `Retry-After: 1` |
| 504 | Request deadline expired; write outcome can be unknown |
| 500 | Database failure; internal storage details are redacted |

On timeout or lost response, retry a write with the **same request ID and same events**. Cancelling a queued request skips it before execution when possible. A request already executing is allowed to commit, updates subscriptions, and preserves its receipt even if the caller has disconnected. A timeout is not evidence of rollback.

Analytical budget expiration returns `deadline_exceeded` with HTTP 504, or the same error code in a WebSocket error frame. No partial analytical result is published. Native budget errors follow snapshot cleanup; the separate outer HTTP deadline can return earlier while the dropped handler requests native cancellation. A client abort does not prove that the server has already observed disconnection. WebSocket sessions continue receiving close/shutdown while evaluating a read and cancel that evaluation when teardown is observed. The SDK reconnects after deadline errors using backoff and a fresh reset snapshot unless reconnect is disabled.

For schema deployment, retry the same request ID, expected version, and descriptor. The [deployment contract](schema-deployment.md) specifies `schema_version_conflict`, `schema_incompatible`, the deploy-only admin scope, history validation, and synchronous scan limits. A schema commit triggers subscription visibility advances while leaving minute rows unchanged.

The [background staging API](staged-schema-validation.md) removes total history scan limits from the staged path. It uses the same deployment input but persists a job with exact decimal-string progress counters. Candidate failure/cancellation is represented by job state; successful activation publishes its receipt automatically. Ingestion remains governed by the current active schema while transactional candidate checks protect the final handoff. Admission/progress/cancellation metadata alone does not advance the analytical commit sequence.

## WebSocket API

Connect to `/v1/subscribe` without URL query parameters. Browser WebSocket APIs cannot generally set Authorization headers, so authentication is the first text message:

```json
{"type":"subscribe","protocolVersion":1,"token":"<READ_KEY>","query":{"fromMs":0,"toMs":120000}}
```

The first message must arrive within five seconds by default. It must fit in 8 KiB, use protocol version 1, and carry a key with `read`. Invalid authentication/handshake input receives an error and closes the connection. Each connection carries one fixed query; reconnect to change its arguments.

Initial state and every reconnect use a full reset snapshot:

```json
{"type":"snapshot","protocolVersion":1,"reset":true,"result":{"freshThroughCommit":"1","rows":[]}}
```

Relevant committed events, including late events, trigger replacement results:

```json
{"type":"update","protocolVersion":1,"result":{"freshThroughCommit":"2","rows":[]}}
```

An unrelated or duplicate-only commit can advance the proven visibility point without changing rows:

```json
{"type":"advance","protocolVersion":1,"freshThroughCommit":"3"}
```

Clients replace rows on snapshot/update; they do not append or add counts. On advance, keep the rows and update the visibility point. Commit IDs are decimal strings; compare them as integers, not lexicographically. They order database visibility, not event time or event-time completeness. A write becomes reflected once the relevant subscription reaches its receipt's commit ID.

The server coalesces commit notifications and queries the durable journal after the subscription cursor. It creates the notification receiver before initial evaluation and consumes each notification version before refreshing, so commits during initial evaluation or refresh remain discoverable. Each returned result and its commit ID come from one native snapshot.

An established subscription whose refresh is rejected by read admission retains its original cursor and one dirty flag, then retries admission every 50 ms. New commits coalesce without resetting the wait window; retry does not require another commit notification. The window uses the outer request timeout (10 seconds by default). On expiration, the server sends `overloaded` and closes, allowing the SDK's existing reconnect policy to obtain a reset snapshot. Initial setup overload still errors and closes immediately. An admitted evaluation retains its native/outer read deadlines and normal error handling; the admission window is not a hard total evaluation/cleanup deadline. This policy reserves no workers and guarantees no progress under persistent saturation.

Client reconnect must open a new socket and resubmit the query and credential. Version 1 has no resumable delta cursor: `reset: true` replaces any prior connection's baseline, including after a restored database. Separate WebSocket connections do not yet provide a shared snapshot group or shared query execution.

The server sends Ping frames every 20 seconds by default. Browsers answer these automatically. A client that does not respond is disconnected. Sends have a five-second deadline and bounded buffers; a slow or disconnected client resynchronizes with a fresh snapshot. Outgoing JSON is capped at 4 MiB; oversized results produce `result_too_large` and Close 1009. Ordinary shutdown attempts Close 1001; policy errors normally close with 1008, server errors with 1011. Initial-snapshot and refresh data sends also observe shutdown while writing: an interrupted data send drops the transport without appending Close behind a partial frame or advancing the last-sent cursor. A Close frame is not guaranteed in that case. The client reconnects with a reset snapshot. Control/error sends retain their existing deadlines; this is not a hard total shutdown bound.

Pong frames received during subscription evaluation update the same heartbeat timestamp used between evaluations. Read pressure therefore cannot discard a received heartbeat acknowledgment. The session still expires an unresponsive peer after its existing grace policy; evaluation/send waits can delay when the outer heartbeat check runs, so this is not a hard disconnect deadline. Operator telemetry counts received Pongs separately from heartbeat expiry.

Stress regression fixtures repeat three admission-overload/recovery cycles while two tenants continue writing and replaying receipts. Notifications continue past a shortened two-second admission window; they must not renew it. Each cycle checks exact tenant counts/sums and queue drain; a final reconnect verifies reset visibility. Three real loopback sessions deliberately stop polling after their initial snapshot, then verify heartbeat expiry, permit reclamation, and exact reset recovery. A separate WebSocket fixture fills a 64-byte in-memory transport and exercises the same data-send deadline helper while coordinated reads/writes complete with no active native snapshot. This last fixture tests framing/backpressure and the send helper, rather than the complete Axum session or operating-system TCP buffering. These are bounded correctness checks, not a long-duration soak, resource ceiling, or throughput/freshness guarantee.

## Scheduling and current limits

The [full-session TCP fixtures](tcp-backpressure-soak.md) use real loopback sockets and multi-megabyte results to exercise initial/refresh send backpressure, socket-slot exhaustion, native snapshot release, continued reads/writes and exact reset recovery. Separate persistent fixtures shut down during blocked initial and refresh sends and verify physical reopen/receipt replay. The opt-in initial-send soak repeats cycles for at least three minutes. Buffer requests and fixture transport limits are confined to private tests; cross-platform long soaks remain a separate validation gate.

- After startup, one named owner thread executes writes and schema administration. Two dedicated native read workers execute fixed minute-series queries and subscription evaluations. Async network handlers never directly access a native connection.
- Both bounded foreground queues use immediate admission. The read queue serves tenants in round-robin order and preserves FIFO within each tenant. With configured capacity `C`, one tenant can hold at most `ceil(C / 2)` waiting reads; executing reads do not count toward that cap. Query, initial subscription, and refresh share the quota using the authenticated tenant, including across multiple keys for that tenant. Global or tenant exhaustion returns HTTP 503 / initial WebSocket `overloaded` with `database admission capacity exhausted; retry later`; established refreshes use the bounded deferral policy above. This replaces the read queue's global FIFO policy; mutation/admin scheduling is unchanged.
- Expired, cancelled, and closed-receiver read entries are reclaimed on admission and dequeue without opening native snapshots. A new tenant joins the tail of the tenant rotation. A sole tenant can use both workers, and running work is not preempted when another tenant arrives. This is bounded waiting-work admission and scheduling, not an equal CPU share, rate limit, reserved worker, or response-time guarantee. When the global queue is full, even a previously idle tenant can be rejected. Read saturation does not consume mutation queue capacity.
- Reads begin their snapshot at execution, rather than queue admission. In-flight reads may return an older commit than a concurrent write; a query started after awaiting a mutation receipt observes at least that commit. Independent reads can finish out of order and do not form one dashboard snapshot.
- Default active HTTP request work is limited to 32 and upgraded WebSocket sessions to 64, including unauthenticated sessions.
- The HTTP/body-processing deadline is 10 seconds. The independent native read budget defaults to five seconds. Dropping an analytical request future, including at the HTTP deadline, cancels that read; running writes and synchronous deployments remain allowed to commit.
- A dedicated watchdog retries read interruption about every 10 milliseconds without depending on mutation-owner progress. Each request registers its actual evaluation connection; the writer and staging reader are never interrupted by this watchdog.
- Analytical snapshots remain inside synchronous read commands. They unregister interruption before rollback/disconnect and clean up before success/native error delivery. Shared buffer-manager/spill/thread budgets apply, but process RSS and cleanup duration still have no hard limit; an outer transport timeout can reply while cleanup is pending.
- Shutdown stops admission, closes WebSocket tasks, cancels executing analytical reads, rejects queued reads, drains accepted mutation/admin commands, and joins the owner/read workers before completing. Staged jobs retain their separate interrupt-and-resume policy.

The daemon handles Ctrl+C and has a Unix SIGTERM path. Linux execution remains a separate validation gate; the current development checks run on Windows.

The journal, staged jobs, commit markers, schema versions, receipts, and raw events are still retained indefinitely. Per-key rate limits, distributed coordination, query caches, persisted subscriptions, TypeScript function deployment, funnels/retention, and production benchmark claims remain outside this transport. Synchronous deployments still occupy the mutation owner; use staged validation for large histories. The read pool isolates foreground scheduling, but its workers still share the same embedded database's CPU, memory, storage, and native locks with ingestion.

## PowerShell HTTP example

Run in another terminal while the server is running. Assigning the token to a variable keeps it out of process arguments and command output:

```powershell
$token = (Get-Content -Raw data/auth.json | ConvertFrom-Json).keys[0].token
$headers = @{ Authorization = "Bearer $token" }
$body = @{
  requestId = "example-batch-1"
  events = @(@{ eventId = "example-event-1"; subjectId = "example-user"; event = "purchase"; eventTimeMs = 65000; amountMicros = "9990000" })
} | ConvertTo-Json -Depth 5 -Compress
Invoke-RestMethod -Method Post -Uri http://127.0.0.1:3210/v1/ingest -Headers $headers -ContentType application/json -Body $body
Invoke-RestMethod -Method Post -Uri http://127.0.0.1:3210/v1/query -Headers $headers -ContentType application/json -Body '{"fromMs":0,"toMs":120000}'
```
