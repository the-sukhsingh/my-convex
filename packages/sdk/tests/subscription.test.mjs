import test from "node:test";
import assert from "node:assert/strict";
import { AnalyticsClient, ProtocolError, defineSchema, defineEventTable, query, v } from "@analytics-db/sdk";

const token = "test-only-read-key-".padEnd(64, "x");
const schema = defineSchema({ events: defineEventTable({ purchase: v.object({}) }) });
const activity = query({ schema, event: "purchase" });
const range = { fromMs: 0, toMs: 120000 };
const result = (commit, count = "1") => ({ freshThroughCommit: commit, rows: [{ bucketStartMs: 60000, event: "purchase", count, totalAmountMicros: "100" }] });
const tick = () => new Promise(resolve => setImmediate(resolve));
async function until(predicate) {
  const start = Date.now();
  while (!predicate()) {
    if (Date.now() - start > 2000) throw new Error("condition timed out");
    await new Promise(resolve => setTimeout(resolve, 2));
  }
}

class Socket extends EventTarget {
  readyState = 0;
  sent = [];
  open() { this.readyState = 1; this.dispatchEvent(new Event("open")); }
  send(data) { this.sent.push(JSON.parse(data)); }
  message(value) { this.dispatchEvent(new MessageEvent("message", { data: JSON.stringify({ protocolVersion: 1, ...value }) })); }
  close(code = 1006) { this.readyState = 3; this.dispatchEvent(Object.assign(new Event("close"), { code })); }
}
function fixture(options = {}) {
  const sockets = [], urls = [];
  const client = new AnalyticsClient({ url: "https://example.test/proxy", token,
    webSocket: url => { urls.push(url); const socket = new Socket(); sockets.push(socket); return socket; }, ...options });
  return { client, sockets, urls };
}

test("auth travels in the first frame and immutable snapshot/update/advance transitions replace rows", async () => {
  const { client, sockets, urls } = fixture();
  const sub = client.watchQuery(activity, range);
  assert.equal(sub.getSnapshot().status, "connecting");
  await tick(); const socket = sockets[0]; socket.open();
  assert.equal(urls[0], "wss://example.test/proxy/v1/subscribe");
  assert(!urls[0].includes(token));
  assert.deepEqual(socket.sent[0], { type: "subscribe", protocolVersion: 1, token, query: { ...range, event: "purchase" } });
  socket.message({ type: "snapshot", reset: true, result: result("9007199254740993") });
  const first = sub.getSnapshot();
  assert.equal(first.status, "live");
  assert.equal(first.result.freshThroughCommit, 9007199254740993n);
  socket.message({ type: "update", result: result("9007199254740994", "2") });
  const second = sub.getSnapshot();
  assert.equal(second.result.rows[0].count, 2n);
  assert.equal(first.result.rows[0].count, 1n);
  socket.message({ type: "advance", freshThroughCommit: "9007199254740995" });
  assert.equal(sub.getSnapshot().result.rows, second.result.rows);
  assert.equal(sub.getSnapshot().result.freshThroughCommit, 9007199254740995n);
  client.close();
  assert.equal(sub.getSnapshot().status, "closed");
});

test("reconnect obtains credentials again and accepts a fresh reset after database restore", async () => {
  let auth = 0;
  const { client, sockets } = fixture({ token: () => { auth++; return token; } });
  const sub = client.watchQuery(activity, range, { minReconnectMs: 1, maxReconnectMs: 1 });
  await tick(); sockets[0].open(); sockets[0].message({ type: "snapshot", reset: true, result: result("10") });
  sockets[0].close(1001);
  assert.equal(sub.getSnapshot().status, "reconnecting");
  assert.equal(sub.getSnapshot().result.freshThroughCommit, 10n);
  await until(() => sockets.length === 2);
  sockets[1].open(); sockets[1].message({ type: "snapshot", reset: true, result: result("1", "3") });
  assert.equal(auth, 2);
  assert.equal(sub.getSnapshot().result.freshThroughCommit, 1n);
  assert.equal(sub.getSnapshot().result.rows[0].count, 3n);
  const latest = sub.getSnapshot();
  sockets[0].message({ type: "update", result: result("100", "100") });
  assert.equal(sub.getSnapshot(), latest);
  client.close();
});

test("protocol errors stop retries: update before baseline, regressions, repeated snapshots and version mismatch", async () => {
  for (const mode of ["early", "regression", "repeat", "version", "binary"]) {
    const { client, sockets } = fixture();
    const sub = client.watchQuery(activity, range, { minReconnectMs: 1, maxReconnectMs: 1 });
    await tick(); const socket = sockets[0]; socket.open();
    if (mode !== "early") socket.message({ type: "snapshot", reset: true, result: result("10") });
    if (mode === "early") socket.message({ type: "update", result: result("11") });
    if (mode === "regression") socket.message({ type: "advance", freshThroughCommit: "9" });
    if (mode === "repeat") socket.message({ type: "snapshot", reset: true, result: result("12") });
    if (mode === "version") socket.message({ type: "update", protocolVersion: 2, result: result("12") });
    if (mode === "binary") socket.dispatchEvent(new MessageEvent("message", { data: new Blob(["x"]) }));
    assert.equal(sub.getSnapshot().status, "error");
    assert(sub.getSnapshot().error instanceof ProtocolError);
    await new Promise(resolve => setTimeout(resolve, 5));
    assert.equal(sockets.length, 1);
    client.close();
  }
});

test("authorization and policy errors are terminal and do not leak keys", async () => {
  for (const mode of ["frame", "close"]) {
    const { client, sockets } = fixture();
    const sub = client.watchQuery(activity, range);
    await tick(); sockets[0].open();
    if (mode === "frame") sockets[0].message({ type: "error", error: { code: "unauthorized", message: "invalid key" } });
    else sockets[0].close(1008);
    assert.equal(sub.getSnapshot().status, "error");
    assert(!String(sub.getSnapshot().error).includes(token));
    client.close();
  }
});

test("native read deadlines reconnect with retained data and honor reconnect opt-out", async () => {
  for (const baseline of [false, true]) {
    const { client, sockets } = fixture();
    const sub = client.watchQuery(activity, range, { minReconnectMs: 1, maxReconnectMs: 1 });
    await tick(); sockets[0].open();
    if (baseline) sockets[0].message({ type: "snapshot", reset: true, result: result("1") });
    sockets[0].message({ type: "error", error: { code: "deadline_exceeded", message: "analytical read deadline exceeded" } });
    assert.equal(sub.getSnapshot().status, "reconnecting");
    assert.equal(sub.getSnapshot().result?.freshThroughCommit, baseline ? 1n : undefined);
    await until(() => sockets.length === 2);
    sockets[1].open();
    sockets[1].message({ type: "snapshot", reset: true, result: result("2") });
    assert.equal(sub.getSnapshot().status, "live");
    assert.equal(sub.getSnapshot().result.freshThroughCommit, 2n);
    client.close();
  }
  const { client, sockets } = fixture();
  const sub = client.watchQuery(activity, range, { reconnect: false });
  await tick(); sockets[0].open();
  sockets[0].message({ type: "error", error: { code: "deadline_exceeded", message: "analytical read deadline exceeded" } });
  assert.equal(sub.getSnapshot().status, "error");
  assert.equal(sub.getSnapshot().error.code, "deadline_exceeded");
  client.close();
});

test("cancelled token provider and reconnect timers cannot resurrect a closed subscription", async () => {
  let resolveToken;
  const { client, sockets } = fixture({ token: () => new Promise(resolve => { resolveToken = resolve; }) });
  const sub = client.watchQuery(activity, range);
  await tick(); sub.close(); resolveToken(token); await tick();
  assert.equal(sockets.length, 0);
  assert.equal(sub.getSnapshot().status, "closed");
  client.close();
  const other = fixture();
  const watched = other.client.watchQuery(activity, range, { minReconnectMs: 10, maxReconnectMs: 10 });
  await tick(); other.sockets[0].close(); watched.close();
  await new Promise(resolve => setTimeout(resolve, 20));
  assert.equal(other.sockets.length, 1);
  other.client.close();
});

test("authentication/snapshot deadlines and reconnect opt-out terminate bounded work", async () => {
  const { client } = fixture({ token: () => new Promise(() => {}) });
  assert.throws(() => client.watchQuery(activity, range, { connectTimeoutMs: 0 }), RangeError);
  assert.throws(() => client.watchQuery(activity, range, { minReconnectMs: 10, maxReconnectMs: 1 }), RangeError);
  const sub = client.watchQuery(activity, range, { connectTimeoutMs: 10, reconnect: false });
  await until(() => sub.getSnapshot().status === "error");
  client.close();
  const other = fixture();
  const watched = other.client.watchQuery(activity, range, { connectTimeoutMs: 10, reconnect: false });
  await until(() => watched.getSnapshot().status === "error");
  assert.equal(other.sockets[0].readyState, 3);
  other.client.close();
});

test("listener exceptions, including the reporting callback, cannot corrupt synchronization", async () => {
  let reported = 0, notifications = 0;
  const { client, sockets } = fixture({ onListenerError: () => { reported++; throw new Error("observer failed"); } });
  const sub = client.watchQuery(activity, range);
  sub.subscribe(() => { throw new Error("listener failed"); });
  const unsubscribe = sub.subscribe(() => { notifications++; });
  await tick(); sockets[0].open(); sockets[0].message({ type: "snapshot", reset: true, result: result("1") });
  assert.equal(sub.getSnapshot().status, "live");
  assert.equal(notifications, 1);
  assert.equal(reported, 1);
  unsubscribe(); sockets[0].message({ type: "advance", freshThroughCommit: "2" });
  assert.equal(notifications, 1);
  client.close();
});

test("onUpdate returns an idempotent unsubscribe that closes the owned socket", async () => {
  const { client, sockets } = fixture();
  const values = [];
  const unsubscribe = client.onUpdate(activity, range, value => values.push(value));
  await tick(); sockets[0].open(); sockets[0].message({ type: "snapshot", reset: true, result: result("1") });
  unsubscribe(); unsubscribe();
  sockets[0].message({ type: "update", result: result("2") });
  assert.equal(values.length, 1);
  assert.equal(sockets[0].readyState, 3);
  client.close();
});
