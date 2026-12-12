import test from "node:test";
import assert from "node:assert/strict";
import { AnalyticsClient, ApiError, TransportError, ValidationError, defineSchema, defineEventTable, v } from "@analytics-db/sdk";

const schema = defineSchema({ events: defineEventTable({ purchase: v.object({ plan: v.string() }) }) });
const token = "synthetic-deploy-key".padEnd(64, "x");
const receipt = { version: "1", commitId: "9007199254740993", schemaHash: "a".repeat(64), validatedEvents: 4, replayed: false };

test("schema deployment sends the descriptor and explicit CAS/retry identity through the authenticated transport", async () => {
  const calls = [];
  const client = new AnalyticsClient({ url: "https://example.test", token, fetch: async (url, init) => {
    calls.push({ url, init });
    return Response.json(init.method === "POST" ? receipt : { freshThroughCommit: receipt.commitId,
      active: { version: "1", commitId: receipt.commitId, schemaHash: receipt.schemaHash, schema: schema.toJSON() } });
  } });
  const deployed = await client.deploySchema(schema, { requestId: "deployment-1", expectedVersion: 0n });
  const status = await client.getSchema();
  assert.equal(deployed.commitId, 9007199254740993n);
  assert.equal(deployed.version, 1n);
  assert.equal(calls[0].url.pathname, "/v1/schema");
  assert.deepEqual(JSON.parse(calls[0].init.body), { requestId: "deployment-1", expectedVersion: "0", schema: schema.toJSON() });
  assert.equal(calls[1].init.method, "GET");
  assert.equal(calls[1].init.body, undefined);
  assert.equal(status.active.version, 1n);
  assert(Object.isFrozen(status.active.schema.tables.events.events.purchase.fields));
  client.close();
});

test("deployment options are validated before credentials and no HTTP retries hide conflicts", async () => {
  let calls = 0;
  const client = new AnalyticsClient({ url: "http://example.test", token, fetch: async () => {
    calls++; return Response.json({ error: { code: "schema_version_conflict", message: "changed" } }, { status: 409 });
  } });
  for (const args of [{ requestId: "x", expectedVersion: 0 }, { requestId: "x", expectedVersion: -1n },
    { requestId: "x", expectedVersion: 1n << 63n }, { requestId: "", expectedVersion: 0n },
    { requestId: "x", expectedVersion: 0n, tenantId: "victim" }]) {
    assert.throws(() => client.deploySchema(schema, args), ValidationError);
  }
  assert.equal(calls, 0);
  await assert.rejects(client.deploySchema(schema, { requestId: "x", expectedVersion: 0n }), error => error instanceof ApiError && error.code === "schema_version_conflict");
  assert.equal(calls, 1);
  client.close();
});

test("schema response integrity and unknown deployment outcomes are preserved", async () => {
  for (const payload of [{ ...receipt, version: 1 }, { ...receipt, schemaHash: "not-a-hash" },
    { ...receipt, validatedEvents: 100001 }]) {
    const client = new AnalyticsClient({ url: "http://example.test", token, fetch: async () => Response.json(payload) });
    await assert.rejects(client.deploySchema(schema, { requestId: "x", expectedVersion: 0n }),
      error => error instanceof TransportError && error.outcomeUnknown);
    client.close();
  }
  const client = new AnalyticsClient({ url: "http://example.test", token,
    fetch: async () => Response.json({ freshThroughCommit: "0", active: null }) });
  assert.equal((await client.getSchema()).active, null);
  client.close();
});
