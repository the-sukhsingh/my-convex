import test from "node:test";
import assert from "node:assert/strict";
import { AnalyticsClient, TransportError, ValidationError, defineSchema, defineEventTable, v } from "@analytics-db/sdk";

const token = "synthetic-staging-key".padEnd(64, "x");
const schema = defineSchema({ events: defineEventTable({ visit: v.object({}) }) });
const job = (extra = {}) => ({ requestId: "id", state: "validating", baselineCommit: "1",
  validatedEvents: "100001", validatedBytes: "200002", schemaHash: "a".repeat(64), errorCode: null, receipt: null, ...extra });
const active = () => job({ state: "active", receipt: { version: "1", commitId: "2", schemaHash: "a".repeat(64), validatedEvents: "100001" } });

test("staging sends a data-only candidate and preserves large exact progress counters", async () => {
  const calls = [];
  const client = new AnalyticsClient({ url: "https://example.test/prefix", token, fetch: async (url, init) => {
    calls.push({ url, init });
    const payload = init.method === "POST" ? job({ validatedEvents: "0", validatedBytes: "0" }) : active();
    payload.requestId = init.method === "POST" ? JSON.parse(init.body).requestId : url.searchParams.get("requestId");
    return Response.json(payload, { status: init.method === "POST" ? 202 : 200 });
  } });
  const accepted = await client.stageSchema(schema, { requestId: "release/../雪?", expectedVersion: 0n });
  assert.equal(accepted.state, "validating");
  assert.deepEqual(JSON.parse(calls[0].init.body), { requestId: "release/../雪?", expectedVersion: "0", schema: schema.toJSON() });
  const done = await client.getSchemaStage("release/../雪?");
  assert.equal(calls[1].url.pathname, "/prefix/v1/schema/stages");
  assert.equal(calls[1].url.searchParams.get("requestId"), "release/../雪?");
  assert(!calls[1].url.href.includes(token));
  assert.equal(done.validatedEvents, 100001n);
  assert.equal(done.receipt.validatedEvents, 100001n);
  assert(Object.isFrozen(done.receipt));
  client.close();
});

test("staged status parser fails closed on malformed counters and contradictory terminal states", async () => {
  for (const bad of [job({ requestId: "wrong-job" }), job({ validatedEvents: 100001 }), job({ state: "active" }), job({ state: "failed" }),
    job({ state: "cancelled", errorCode: "cancelled", receipt: active().receipt }),
    activeWith({ commitId: "1" }), activeWith({ schemaHash: "b".repeat(64) }), activeWith({ validatedEvents: "1" })]) {
    const client = new AnalyticsClient({ url: "http://example.test", token, fetch: async () => Response.json(bad) });
    await assert.rejects(client.getSchemaStage("id"), error => error instanceof TransportError && !error.outcomeUnknown);
    client.close();
  }
  function activeWith(extra) { const value = active(); value.receipt = { ...value.receipt, ...extra }; return value; }
});

test("waiting polls until a terminal result without treating a failed job as successful activation", async () => {
  let calls = 0;
  const client = new AnalyticsClient({ url: "http://example.test", token,
    fetch: async () => Response.json(++calls < 3 ? job() : job({ state: "failed", errorCode: "candidate_mismatch" })) });
  const result = await client.waitForSchemaStage("id", { pollIntervalMs: 1 });
  assert.equal(result.state, "failed");
  assert.equal(result.errorCode, "candidate_mismatch");
  assert.equal(calls, 3);
  client.close();
});

test("aborting a wait or closing its client cancels polling without cancelling the server job", async () => {
  for (const mode of ["abort", "close"]) {
    const methods = [];
    let fetched;
    const read = new Promise(resolve => { fetched = resolve; });
    const client = new AnalyticsClient({ url: "http://example.test", token, fetch: async (_url, init) => {
      methods.push(init.method); fetched(); return Response.json(job());
    } });
    const controller = new AbortController();
    const waiting = client.waitForSchemaStage("id", { signal: controller.signal, pollIntervalMs: 30000 });
    await read;
    await new Promise(resolve => setImmediate(resolve));
    if (mode === "abort") controller.abort(); else client.close();
    await assert.rejects(waiting, error => error instanceof TransportError && !error.outcomeUnknown);
    assert.deepEqual(methods, ["GET"]);
    client.close();
  }
});

test("explicit cancellation uses an authenticated body and staging transport failures have unknown outcome", async () => {
  let body;
  const client = new AnalyticsClient({ url: "http://example.test", token, fetch: async (url, init) => {
    assert.equal(url.pathname, "/v1/schema/stages/cancel");
    body = JSON.parse(init.body); return Response.json(job({ requestId: body.requestId, state: "cancelled", errorCode: "cancelled" }));
  } });
  assert.equal((await client.cancelSchemaStage("release/../雪?")).state, "cancelled");
  assert.deepEqual(body, { requestId: "release/../雪?" });
  assert.throws(() => client.getSchemaStage(""), ValidationError);
  await assert.rejects(client.waitForSchemaStage("id", { pollIntervalMs: 0 }), RangeError);
  client.close();
  const lost = new AnalyticsClient({ url: "http://example.test", token, fetch: async () => { throw new Error("lost response"); } });
  await assert.rejects(lost.stageSchema(schema, { requestId: "r", expectedVersion: 0n }), error => error instanceof TransportError && error.outcomeUnknown);
  lost.close();
});
