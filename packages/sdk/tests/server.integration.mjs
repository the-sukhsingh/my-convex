// Deliberately separate from unit tests: requires the real, locally built daemon.
import test from "node:test";
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { randomBytes } from "node:crypto";
import { mkdtemp, readFile, writeFile, unlink, rmdir } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join, resolve } from "node:path";
import { once } from "node:events";
import { AnalyticsClient, ApiError, TransportError, defineSchema, defineEventTable, mutation, query, v } from "@analytics-db/sdk";

const binary = process.env.ANALYTICS_SERVER_BIN ?? resolve("target", "debug", process.platform === "win32" ? "analytics-db-server.exe" : "analytics-db-server");
async function waitFor(predicate) {
  const deadline = Date.now() + 10000;
  while (!predicate()) {
    if (Date.now() > deadline) throw new Error("live SDK state did not converge");
    await new Promise(resolve => setTimeout(resolve, 10));
  }
}
async function start(authFile, address = "127.0.0.1:0") {
  const child = spawn(binary, [":memory:", address], { env: { ...process.env, ANALYTICS_AUTH_FILE: authFile },
    windowsHide: true, stdio: ["ignore", "ignore", "pipe"] });
  const exited = new Promise(resolve => child.once("exit", resolve));
  const listening = new Promise((resolve, reject) => {
    let buffer = "";
    child.on("error", reject);
    child.once("exit", () => reject(new Error("daemon exited before readiness")));
    child.stderr.on("data", chunk => {
      buffer = (buffer + chunk.toString()).slice(-16384);
      const match = /listening at (127\.0\.0\.1:\d+);/.exec(buffer);
      if (match) resolve(match[1]);
    });
  });
  let timer;
  try {
    const address = await Promise.race([listening, new Promise((_resolve, reject) => {
      timer = setTimeout(() => reject(new Error("daemon readiness timed out")), 10000);
    })]);
    return { address, stop: async () => { if (child.exitCode === null && child.signalCode === null) child.kill(); await exited; } };
  } catch (error) {
    child.kill();
    throw error;
  } finally { clearTimeout(timer); }
}

test("TypeScript schema and SDK work against real authenticated Rust HTTP/WebSocket routes", { timeout: 45000 }, async t => {
  const directory = await mkdtemp(join(tmpdir(), "analytics-sdk-"));
  const authFile = join(directory, "auth.json");
  let daemon;
  const clients = [];
  t.after(async () => {
    clients.forEach(client => client.close());
    await daemon?.stop();
    await unlink(authFile).catch(error => { if (error.code !== "ENOENT") throw error; });
    await rmdir(directory);
  });
  const generator = spawn(binary, ["init-auth", authFile, "tenant-a"], { windowsHide: true, stdio: "ignore" });
  const [exit] = await once(generator, "exit");
  assert.equal(exit, 0);
  const config = JSON.parse(await readFile(authFile, "utf8"));
  const token = config.keys[0].token;
  const readKey = randomBytes(32).toString("hex"), ingestKey = randomBytes(32).toString("hex"), otherKey = randomBytes(32).toString("hex");
  config.keys.push({ token: readKey, tenantId: "tenant-a", permissions: ["read"] },
    { token: ingestKey, tenantId: "tenant-a", permissions: ["ingest"] },
    { token: otherKey, tenantId: "tenant-b", permissions: ["read", "ingest"] });
  await writeFile(authFile, JSON.stringify(config), { mode: 0o600 });
  daemon = await start(authFile);
  const url = `http://${daemon.address}`;
  const client = key => {
    const value = new AnalyticsClient({ url, token: key }); clients.push(value); return value;
  };
  const sdk = client(token), reader = client(readKey), collector = client(ingestKey), other = client(otherKey);
  const schema = defineSchema({ events: defineEventTable({ purchase: v.object({ plan: v.string(), sequence: v.int64() }) }) });
  const track = mutation({ schema }), purchases = query({ schema, event: "purchase" });
  const range = { fromMs: 0, toMs: 120000 };
  const args = { requestId: "batch-1", events: [{ event: "purchase", eventId: "event-1", subjectId: "user-1",
    eventTimeMs: 65000, amountMicros: (1n << 63n) - 1n, properties: { plan: "pro", sequence: 9007199254740993n } }] };
  const watched = reader.watchQuery(purchases, range, { minReconnectMs: 10, maxReconnectMs: 20 });

  await t.test("schema deployment is durable before acknowledgment and raw HTTP cannot bypass it", async () => {
    await waitFor(() => watched.getSnapshot().status === "live");
    const lossy = new AnalyticsClient({ url, token, fetch: async (...input) => {
      const response = await fetch(...input); await response.arrayBuffer();
      throw new Error("simulated lost deployment acknowledgment");
    } });
    clients.push(lossy);
    const options = { requestId: "deploy-1", expectedVersion: 0n };
    await assert.rejects(lossy.deploySchema(schema, options), error => error instanceof TransportError && error.outcomeUnknown);
    const receipt = await sdk.deploySchema(schema, options);
    assert.equal(receipt.replayed, true);
    assert.equal(receipt.version, 1n);
    const status = await sdk.getSchema();
    assert.equal(status.active.schemaHash, receipt.schemaHash);
    assert.deepEqual(status.active.schema, schema.toJSON());
    await waitFor(() => watched.getSnapshot().result.freshThroughCommit >= receipt.commitId);
    assert.deepEqual(watched.getSnapshot().result.rows, []);
    for (const restricted of [reader, collector, other]) {
      await assert.rejects(restricted.deploySchema(schema, { requestId: "forbidden", expectedVersion: 0n }),
        error => error instanceof ApiError && error.status === 403);
    }
    const response = await fetch(`${url}/v1/ingest`, { method: "POST",
      headers: { Authorization: `Bearer ${token}`, "Content-Type": "application/json" },
      body: JSON.stringify({ requestId: "bypass", events: [{ event: "purchase", eventId: "bypass", subjectId: "user", eventTimeMs: 1,
        properties: { plan: 12, sequence: "1" } }] }) });
    assert.equal(response.status, 400);
    assert.equal((await response.json()).error.code, "schema_validation_failed");
  });

  await t.test("initial snapshot, ingestion, exact int64 aggregate and live visibility", async () => {
    await waitFor(() => watched.getSnapshot().status === "live");
    assert.deepEqual(watched.getSnapshot().result.rows, []);
    const receipt = await sdk.mutation(track, args);
    assert.equal(receipt.inserted, 1);
    await waitFor(() => watched.getSnapshot().result.freshThroughCommit >= receipt.commitId);
    const result = await reader.query(purchases, range);
    assert.equal(result.rows[0].totalAmountMicros, (1n << 63n) - 1n);
    assert.equal(watched.getSnapshot().result.rows[0].count, 1n);
  });
  await t.test("lost-response retries, conflict rejection and duplicate-only visibility advances", async () => {
    const lossy = new AnalyticsClient({ url, token, fetch: async (...input) => {
      const response = await fetch(...input);
      await response.arrayBuffer(); // Native commit/response completed; hide the acknowledgment.
      throw new Error("simulated lost acknowledgment");
    } });
    clients.push(lossy);
    const lostBatch = { requestId: "lost-ack", events: [{ ...args.events[0], eventId: "lost-ack-event", amountMicros: 1n }] };
    await assert.rejects(lossy.mutation(track, lostBatch), error => error instanceof TransportError && error.outcomeUnknown);
    const recovered = await sdk.mutation(track, lostBatch);
    assert.equal(recovered.replayed, true);
    assert.equal(recovered.inserted, 1);
    await waitFor(() => watched.getSnapshot().result.freshThroughCommit >= recovered.commitId);
    assert.equal(watched.getSnapshot().result.rows[0].count, 2n);
    const replay = await sdk.mutation(track, args);
    assert.equal(replay.replayed, true);
    await assert.rejects(sdk.mutation(track, { ...args, events: [{ ...args.events[0], amountMicros: 1n }] }),
      error => error instanceof ApiError && error.status === 409);
    const rows = watched.getSnapshot().result.rows;
    const duplicate = await sdk.mutation(track, { ...args, requestId: "batch-duplicate" });
    assert.equal(duplicate.duplicates, 1);
    await waitFor(() => watched.getSnapshot().result.freshThroughCommit >= duplicate.commitId);
    assert.equal(watched.getSnapshot().result.rows, rows);
  });
  await t.test("late events replace the analytical result", async () => {
    const receipt = await sdk.mutation(track, { requestId: "late", events: [{ ...args.events[0], eventId: "late-event", eventTimeMs: 1, amountMicros: -100n }] });
    await waitFor(() => watched.getSnapshot().result.freshThroughCommit >= receipt.commitId);
    assert.equal(watched.getSnapshot().result.rows.length, 2);
    assert.equal(watched.getSnapshot().result.rows[0].totalAmountMicros, -100n);
  });
  await t.test("credential permissions and tenant isolation remain server-enforced", async () => {
    await assert.rejects(reader.mutation(track, args), error => error instanceof ApiError && error.status === 403);
    await assert.rejects(collector.query(purchases, range), error => error instanceof ApiError && error.status === 403);
    assert.deepEqual((await other.query(purchases, range)).rows, []);
    await other.mutation(track, args);
    assert.equal((await reader.query(purchases, range)).rows.length, 2);
    assert.equal((await other.query(purchases, range)).rows.length, 1);
  });
  await t.test("schema replacement validates history and rejects incompatible or stale deployment", async () => {
    const evolved = defineSchema({ events: defineEventTable({ purchase: v.object({
      plan: v.string(), sequence: v.int64(), coupon: v.optional(v.string()),
    }) }) });
    const receipt = await sdk.deploySchema(evolved, { requestId: "deploy-2", expectedVersion: 1n });
    assert.equal(receipt.version, 2n);
    assert.equal(receipt.validatedEvents, 3);
    const incompatible = defineSchema({ events: defineEventTable({ purchase: v.object({ plan: v.number(), sequence: v.int64() }) }) });
    await assert.rejects(sdk.deploySchema(incompatible, { requestId: "bad-schema", expectedVersion: 2n }),
      error => error instanceof ApiError && error.code === "schema_incompatible");
    await assert.rejects(sdk.deploySchema(schema, { requestId: "stale-schema", expectedVersion: 1n }),
      error => error instanceof ApiError && error.code === "schema_version_conflict");
    assert.equal((await sdk.getSchema()).active.version, 2n);
  });
  await t.test("staged deployment survives a lost admission response, activates live, and exposes safe failure/cancellation", async () => {
    const evolved = defineSchema({ events: defineEventTable({ purchase: v.object({ plan: v.string(), sequence: v.int64(), coupon: v.optional(v.string()) }) }) });
    const options = { requestId: "stage/../雪?", expectedVersion: 2n };
    const lossy = new AnalyticsClient({ url, token, fetch: async (...input) => {
      const response = await fetch(...input); await response.arrayBuffer(); throw new Error("lost staged admission");
    } }); clients.push(lossy);
    await assert.rejects(lossy.stageSchema(evolved, options), error => error instanceof TransportError && error.outcomeUnknown);
    await sdk.stageSchema(evolved, options); // Same ID resumes the durable job, never starts another.
    const done = await sdk.waitForSchemaStage(options.requestId, { pollIntervalMs: 5 });
    assert.equal(done.state, "active");
    assert.equal(done.receipt.version, 3n);
    assert.equal(done.validatedEvents, 3n);
    await waitFor(() => watched.getSnapshot().result.freshThroughCommit >= done.receipt.commitId);
    for (const restricted of [reader, collector, other]) {
      await assert.rejects(restricted.getSchemaStage(options.requestId), error => error instanceof ApiError && error.status === 403);
    }
    const bad = defineSchema({ events: defineEventTable({ purchase: v.object({ plan: v.number(), sequence: v.int64() }) }) });
    await sdk.stageSchema(bad, { requestId: "failed-stage", expectedVersion: 3n });
    const failed = await sdk.waitForSchemaStage("failed-stage", { pollIntervalMs: 5 });
    assert.equal(failed.state, "failed");
    assert.equal(failed.errorCode, "candidate_mismatch");
    assert.equal((await sdk.getSchema()).active.version, 3n);
    await sdk.stageSchema(evolved, { requestId: "cancel-stage", expectedVersion: 3n });
    const cancelled = await sdk.cancelSchemaStage("cancel-stage");
    assert(["active", "cancelled"].includes(cancelled.state)); // Activation may win the cancellation race.
  });
  await t.test("server restart resets the baseline and the existing watch reconnects", async () => {
    const address = daemon.address;
    await daemon.stop();
    await waitFor(() => watched.getSnapshot().status === "reconnecting");
    daemon = await start(authFile, address);
    await waitFor(() => watched.getSnapshot().status === "live" && watched.getSnapshot().result.freshThroughCommit === 0n);
    assert.deepEqual(watched.getSnapshot().result.rows, []);
    assert.equal((await sdk.getSchema()).active, null); // This fixture intentionally restarts :memory:.
    const receipt = await sdk.mutation(track, args);
    await waitFor(() => watched.getSnapshot().result.freshThroughCommit >= receipt.commitId);
    assert.equal(watched.getSnapshot().result.rows[0].count, 1n);
  });
});
