import test from "node:test";
import assert from "node:assert/strict";
import { AnalyticsClient, ApiError, TransportError, ValidationError,
  defineSchema, defineEventTable, mutation, query, v } from "@analytics-db/sdk";

const token = "test-only-key-".padEnd(64, "x");
const schema = defineSchema({ events: defineEventTable({ purchase: v.object({ plan: v.string(), sequence: v.optional(v.int64()) }) }) });
const track = mutation({ schema }), activity = query({ schema, event: "purchase" });
const range = { fromMs: 0, toMs: 120000 };
const args = () => ({ requestId: "request-1", events: [{ event: "purchase", eventId: "event-1", subjectId: "user-1",
  eventTimeMs: 65000, amountMicros: 9223372036854775807n, properties: { plan: "pro", sequence: 9223372036854775807n } }] });
const receipt = { commitId: "9007199254740993", inserted: 1, duplicates: 0, replayed: false };
const result = { freshThroughCommit: "9007199254740993", rows: [{ bucketStartMs: 60000,
  event: "purchase", count: "9007199254740993", totalAmountMicros: "18446744073709551614" }] };

test("typed HTTP calls use scoped headers, exact decimal strings and immutable bigint results", async () => {
  const calls = [];
  const client = new AnalyticsClient({ url: "https://example.test/proxy", token,
    fetch: async (url, init) => { calls.push({ url, init }); return Response.json(calls.length === 1 ? receipt : result); } });
  const saved = await client.mutation(track, args());
  const series = await client.query(activity, range);
  assert.equal(calls[0].url.href, "https://example.test/proxy/v1/ingest");
  assert.equal(calls[0].init.headers.Authorization, `Bearer ${token}`);
  assert.equal(calls[0].init.redirect, "error");
  assert.equal(calls[0].init.credentials, "omit");
  const payload = JSON.parse(calls[0].init.body);
  assert.equal(payload.events[0].amountMicros, "9223372036854775807");
  assert.equal(payload.events[0].properties.sequence, "9223372036854775807");
  assert.equal(saved.commitId, 9007199254740993n);
  assert.equal(series.rows[0].totalAmountMicros, 18446744073709551614n);
  assert.equal(series.rows[0].count, 9007199254740993n);
  assert(Object.isFrozen(series.rows[0]));
  assert.deepEqual(JSON.parse(calls[1].init.body), { ...range, event: "purchase" });
  client.close();
});

test("requests snapshot input before async credentials and retries keep the explicit request ID", async () => {
  let release;
  const pending = new Promise(resolve => { release = resolve; });
  const bodies = [];
  const client = new AnalyticsClient({ url: "http://example.test", token: () => pending,
    fetch: async (_url, init) => { bodies.push(init.body); return Response.json(receipt); } });
  const input = args();
  const write = client.mutation(track, input);
  input.events[0].properties.plan = "tampered";
  release(token);
  await write;
  await client.mutation(track, args());
  assert.equal(bodies[0], bodies[1]);
  assert.equal(JSON.parse(bodies[0]).requestId, "request-1");
  client.close();
});

test("invalid input and oversized bodies fail before fetching or loading credentials", async () => {
  let called = false;
  const client = new AnalyticsClient({ url: "http://example.test", token: () => { called = true; return token; },
    fetch: async () => { called = true; return Response.json(receipt); } });
  await assert.rejects(client.mutation(track, { requestId: "r", events: [] }), ValidationError);
  const input = args(); input.events[0].properties.plan = "x".repeat(1048576);
  await assert.rejects(client.mutation(track, input), ValidationError);
  assert.equal(called, false);
  assert.throws(() => client.mutation(activity, range), /mutation reference/);
  assert.throws(() => client.query(track, args()), /query reference/);
  client.close();
});

test("structured API errors expose code/status/retry delay without automatic mutation retries", async () => {
  let calls = 0;
  const client = new AnalyticsClient({ url: "http://example.test", token,
    fetch: async () => { calls++; return Response.json({ error: { code: "overloaded", message: "try later" } },
      { status: 503, headers: { "Retry-After": "1" } }); } });
  await assert.rejects(client.mutation(track, args()), error => error instanceof ApiError
    && error.code === "overloaded" && error.status === 503 && error.retryAfterMs === 1000);
  assert.equal(calls, 1);
  client.close();
});

test("network or malformed successful write responses preserve unknown-outcome semantics and redact errors", async () => {
  for (const provider of [() => { throw new Error(token); }, () => { throw new ValidationError("$", token); }]) {
    const client = new AnalyticsClient({ url: "http://example.test", token: provider });
    await assert.rejects(client.mutation(track, args()), error => error instanceof TransportError
      && !error.outcomeUnknown && !String(error).includes(token));
    client.close();
  }
  const invalid = new AnalyticsClient({ url: "http://example.test", token: "short" });
  await assert.rejects(invalid.query(activity, range), ValidationError);
  invalid.close();
  for (const fetch of [async () => { throw new Error(`secret: ${token}`); }, async () => Response.json({ ...receipt, commitId: 9007199254740992 })]) {
    const client = new AnalyticsClient({ url: "http://example.test", token, fetch });
    await assert.rejects(client.mutation(track, args()), error => error instanceof TransportError
      && error.outcomeUnknown && !String(error).includes(token));
    client.close();
  }
  const client = new AnalyticsClient({ url: "http://example.test", token,
    fetch: async () => Response.json({ error: { code: "timeout", message: "deadline" } }, { status: 504 }) });
  await assert.rejects(client.mutation(track, args()), error => error instanceof ApiError && error.outcomeUnknown);
  client.close();
});

test("unsafe numeric responses and oversized response streams fail closed", async () => {
  for (const response of [() => Response.json({ ...result, freshThroughCommit: "01" }),
    () => Response.json({ ...result, rows: [{ ...result.rows[0], count: 9007199254740992 }] }),
    () => Response.json({ ...result, rows: [{ ...result.rows[0], totalAmountMicros: (1n << 127n).toString() }] }),
    () => new Response("x".repeat(4 * 1048576 + 1))]) {
    const client = new AnalyticsClient({ url: "http://example.test", token, fetch: async () => response() });
    await assert.rejects(client.query(activity, range), error => error instanceof TransportError && !error.outcomeUnknown);
    client.close();
  }
});

test("cancellation covers slow token providers, fetch and client shutdown", async () => {
  const client = new AnalyticsClient({ url: "http://example.test", token: () => new Promise(() => {}), timeoutMs: 15 });
  await assert.rejects(client.mutation(track, args()), error => error instanceof TransportError && !error.outcomeUnknown);
  client.close();
  const controller = new AbortController(); controller.abort();
  const other = new AnalyticsClient({ url: "http://example.test", token });
  await assert.rejects(other.query(activity, range, { signal: controller.signal }), TransportError);
  other.close();
  await assert.rejects(other.query(activity, range), /closed/);
  const active = new AnalyticsClient({ url: "http://example.test", token,
    fetch: (_url, init) => new Promise((_resolve, reject) => init.signal.addEventListener("abort", () => reject(new Error("aborted")))) });
  const request = active.mutation(track, args());
  await new Promise(resolve => setImmediate(resolve));
  active.close();
  await assert.rejects(request, error => error instanceof TransportError && error.outcomeUnknown);
});

test("configuration forbids URL credentials and misleading timeouts", () => {
  for (const url of ["http://user:pass@example.test", "http://example.test?token=x", "http://example.test#key", "file:///tmp/test"]) {
    assert.throws(() => new AnalyticsClient({ url, token }), TypeError);
  }
  for (const timeoutMs of [0, -1, Infinity, 300001]) assert.throws(() => new AnalyticsClient({ url: "http://example.test", token, timeoutMs }), RangeError);
});
