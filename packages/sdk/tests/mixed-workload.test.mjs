import test from "node:test";
import assert from "node:assert/strict";
import { createWorkload, digestRows, observation, parseOptions, verifyObservations,
  visibilitySamples, distribution, summarize, combineMetrics, viewFor, Pacer, telemetrySummary } from "../../../scripts/mixed-workload.mjs";

test("mixed workload bounds reject malformed arguments and excessive retained input", () => {
  const defaults = parseOptions([]);
  assert.equal(defaults.batches, 40);
  for (const args of [["--wat", "1"], ["--batches", "-1"], ["--batches", "10", "--batches", "20"],
    ["--batches", "10000", "--batch-size", "1000"], ["--tenants", "8", "--readers", "2"],
    ["--memory-mib", "15"], ["--artifact-root"], ["--release", "extra"]]) {
    assert.throws(() => parseOptions(args));
  }
  assert.equal(parseOptions(["--temp-mib", "0", "--release"]).tempMiB, 0);
});

test("manifest includes tenant skew, colliding IDs, exact signed amounts, duplicates and late events", () => {
  const plan = createWorkload(parseOptions(["--batches", "10", "--batch-size", "8", "--tenants", "2"]));
  assert.equal(plan.uniqueEvents, 80);
  assert.equal(plan.steps.length, 11);
  assert.equal(plan.deliveries.filter(d => d.replay).length, 2);
  assert.equal(plan.steps.filter(s => s.inserted > 0 && s.tenant === "tenant-0").length, 8);
  const cold = plan.steps.find(s => s.tenant === "tenant-1");
  assert.equal(cold.args.requestId, "request-0");
  assert.equal(cold.args.events[0].eventId, plan.steps[0].args.events[0].eventId);
  assert.notDeepEqual(cold.args.events[1], plan.steps[0].args.events[1]);
  assert.equal(plan.steps[0].args.events[0].amountMicros, null);
  assert(plan.steps[0].args.events[1].amountMicros < -(1n << 53n));
  assert(plan.steps[0].args.events[1].eventTimeMs < plan.steps[0].args.events[0].eventTimeMs);
});

test("oracle checks tenant scope, duplicate-only visibility and half-open filtered rows", () => {
  const event = { eventId: "same", event: "visit", eventTimeMs: 60000, amountMicros: 9007199254740993n };
  const steps = [{ commit: 1, tenant: "a", args: { events: [event, event] } },
    { commit: 2, tenant: "b", args: { events: [{ ...event, amountMicros: -7n }] } },
    { commit: 3, tenant: "a", args: { events: [event] } }];
  const view = { fromMs: 60000, toMs: 120000, event: "visit" };
  const row = { bucketStartMs: 60000, event: "visit", count: 1n, totalAmountMicros: event.amountMicros };
  const observations = [observation("a", view, { freshThroughCommit: 3n, rows: [row] }),
    observation("b", view, { freshThroughCommit: 2n, rows: [{ ...row, totalAmountMicros: -7n }] }),
    observation("a", { fromMs: 0, toMs: 60000 }, { freshThroughCommit: 1n, rows: [] }),
    observation("a", view, { freshThroughCommit: 0n, rows: [] })];
  assert.equal(verifyObservations(observations, steps).observations, 4);
  assert.throws(() => verifyObservations([{ ...observations[0], tenant: "b" }], steps));
  assert.throws(() => verifyObservations([{ ...observations[0], commit: 4 }], steps));
  assert.throws(() => verifyObservations([{ ...observations[0], digest: digestRows([{ ...row, count: 2n }]) }], steps));
});

test("oracle rejects conflicting source identities and retains exact integer distinctions", () => {
  const event = { eventId: "x", event: "visit", eventTimeMs: 0, amountMicros: 1n };
  const steps = [{ tenant: "a", commit: 1, args: { events: [event, { ...event, amountMicros: 2n }] } }];
  const observed = observation("a", { fromMs: 0, toMs: 60000 }, { freshThroughCommit: 1n, rows: [] });
  assert.throws(() => verifyObservations([observed], steps));
  assert.notEqual(digestRows([{ bucketStartMs: 0, event: "v", count: 1n, totalAmountMicros: 9007199254740992n }]),
    digestRows([{ bucketStartMs: 0, event: "v", count: 1n, totalAmountMicros: 9007199254740993n }]));
  assert.throws(() => observation("a", {}, { freshThroughCommit: 1n << 63n, rows: [] }));
});

test("visibility handles coalesced advances, arrivals before acknowledgments and missing results", () => {
  const result = visibilitySamples([{ tenant: "a", commit: 1, atMs: 20 },
    { tenant: "a", commit: 2, atMs: 25 }, { tenant: "b", commit: 3, atMs: 30 }],
  [{ tenant: "a", commit: 2, atMs: 22 }]);
  assert.equal(result.samples, 2);
  assert.equal(result.p50Ms, 0);
  assert.equal(result.maxMs, 2);
  assert.equal(result.observedBeforeAck, 1);
  assert.deepEqual(result.missingCommits, [3]);
});

test("percentiles use nearest rank and views vary without exceeding aligned day bounds", () => {
  assert.deepEqual(distribution([]), { samples: 0, p50Ms: null, p95Ms: null, p99Ms: null, maxMs: null });
  assert.deepEqual(distribution([3, 1, 2]), { samples: 3, p50Ms: 2, p95Ms: 3, p99Ms: 3, maxMs: 3 });
  assert.notDeepEqual(viewFor(1, 0), viewFor(1, 1));
  for (let i = 0; i < 64; i++) {
    const view = viewFor(i, 100);
    assert(view.fromMs >= 0 && view.toMs <= 86400000 && view.fromMs % 60000 === 0);
  }
});

test("outcome rates include cancelled attempts and keep empty samples unknown", () => {
  const summary = summarize({ success: [1, 2], overloaded: [3], deadline_exceeded: [], cancelled: [4], unexpected: [] });
  assert.equal(summary.attempts, 4);
  assert.equal(summary.overloadFraction, .25);
  assert.equal(summary.cancelledFraction, .25);
  assert.equal(summary.outcomes.success.p95Ms, 2);
  assert.equal(summarize({ success: [], overloaded: [], deadline_exceeded: [], cancelled: [], unexpected: [] }).overloadFraction, null);
  const cold = { success: [], overloaded: [3], deadline_exceeded: [], cancelled: [], unexpected: [] };
  const hot = { success: Array(9).fill(1), overloaded: [], deadline_exceeded: [], cancelled: [], unexpected: [] };
  assert.equal(summarize(combineMetrics([cold, hot])).overloadFraction, .1);
});

test("aggregate pacer bounds admission and does not release catch-up bursts after stalls", () => {
  const pacer = new Pacer(10);
  assert.equal(pacer.delay(0), 0);
  assert.equal(pacer.delay(0), 100);
  assert.equal(pacer.delay(50), 50);
  assert.equal(pacer.delay(1000), 0);
  assert.equal(pacer.delay(1000), 100);
  assert.equal(pacer.grants, 2);
  assert.equal(new Pacer(0).delay(0), 0);
  assert.throws(() => parseOptions(["--read-rate", "-1"]));
});

test("telemetry keeps server RSS distinct and reports process CPU against one core", () => {
  const sample = (elapsedMs, cpuMs, rssBytes) => ({ elapsedMs, process: { cpuMs, rssBytes, privateBytes: null }, counters: {} });
  const result = telemetrySummary([sample(100, 50, 1000), sample(300, 350, 2000)]);
  assert.equal(result.cpuPercentOneCore, 150);
  assert.equal(result.rssSampledPeakBytes, 2000);
  assert.equal(result.privateSampledPeakBytes, null);
  assert.equal(telemetrySummary([]).cpuPercentOneCore, null);
});
