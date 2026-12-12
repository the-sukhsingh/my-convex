import test from "node:test";
import assert from "node:assert/strict";
import React from "react";
import { act, create } from "react-test-renderer";
import { AnalyticsProvider, useMutation, useQuery, useQueryState } from "@analytics-db/sdk/react";
import { AnalyticsClient, defineSchema, defineEventTable, mutation, query, v } from "@analytics-db/sdk";

globalThis.IS_REACT_ACT_ENVIRONMENT = true;
const token = "test-only-react-key".padEnd(64, "x");
const schema = defineSchema({ events: defineEventTable({ purchase: v.object({}) }) });
const activity = query({ schema }), track = mutation({ schema });
class Socket extends EventTarget {
  readyState = 0;
  open() { this.readyState = 1; this.dispatchEvent(new Event("open")); }
  send() {}
  close() { this.readyState = 3; this.dispatchEvent(Object.assign(new Event("close"), { code: 1000 })); }
  snapshot(commit, count) {
    this.dispatchEvent(new MessageEvent("message", { data: JSON.stringify({ protocolVersion: 1,
      type: "snapshot", reset: true, result: { freshThroughCommit: commit,
        rows: [{ bucketStartMs: 0, event: "purchase", count, totalAmountMicros: "0" }] } }) }));
  }
}

test("React query hooks keep stable inline arguments, support skip, and release sockets on change/unmount", async t => {
  const sockets = [];
  const client = new AnalyticsClient({ url: "http://example.test", token,
    webSocket: () => { const socket = new Socket(); sockets.push(socket); return socket; } });
  t.after(() => client.close());
  let state;
  function Dashboard({ to = 60000, skip = false, rerender = 0 }) {
    state = useQueryState(activity, skip ? "skip" : { fromMs: 0, toMs: to });
    return React.createElement("span", null, `${state.result?.rows[0]?.count ?? "loading"}/${rerender}`);
  }
  const render = props => React.createElement(React.StrictMode, null,
    React.createElement(AnalyticsProvider, { client }, React.createElement(Dashboard, props)));
  let root;
  await act(async () => { root = create(render({})); });
  const active = sockets.filter(socket => socket.readyState < 2);
  assert.equal(active.length, 1);
  await act(async () => { active[0].open(); active[0].snapshot("1", "2"); });
  assert.equal(root.toJSON().children[0], "2/0");
  const count = sockets.length;
  await act(async () => { root.update(render({ rerender: 1 })); });
  assert.equal(sockets.length, count);
  assert.equal(state.status, "live");
  await act(async () => { root.update(render({ to: 120000 })); });
  assert.equal(active[0].readyState, 3);
  assert.equal(state.status, "connecting");
  assert.equal(sockets.filter(socket => socket.readyState < 2).length, 1);
  await act(async () => { root.update(render({ skip: true })); });
  assert.equal(state.status, "skipped");
  assert.equal(sockets.filter(socket => socket.readyState < 2).length, 0);
  await act(async () => { root.unmount(); });
});

test("useQuery provides loading/data and useMutation preserves typed client calls and function identity", async t => {
  const sockets = [], bodies = [];
  const client = new AnalyticsClient({ url: "http://example.test", token,
    webSocket: () => { const socket = new Socket(); sockets.push(socket); return socket; },
    fetch: async (_url, init) => { bodies.push(JSON.parse(init.body)); return Response.json({ commitId: "1", inserted: 1, duplicates: 0, replayed: false }); } });
  t.after(() => client.close());
  let mutate, firstMutation;
  function App() {
    const result = useQuery(activity, { fromMs: 0, toMs: 60000 });
    mutate = useMutation(track);
    firstMutation ??= mutate;
    return React.createElement("span", null, result?.rows[0]?.count.toString() ?? "loading");
  }
  let root;
  await act(async () => { root = create(React.createElement(AnalyticsProvider, { client }, React.createElement(App))); });
  assert.equal(root.toJSON().children[0], "loading");
  await act(async () => { sockets[0].open(); sockets[0].snapshot("1", "4"); });
  assert.equal(root.toJSON().children[0], "4");
  assert.equal(mutate, firstMutation);
  const receipt = await mutate({ requestId: "r", events: [{ event: "purchase", eventId: "e", subjectId: "s", eventTimeMs: 1, properties: {} }] });
  assert.equal(receipt.commitId, 1n);
  assert.equal(bodies[0].requestId, "r");
  await act(async () => { root.unmount(); });
  assert.equal(sockets[0].readyState, 3);
});
