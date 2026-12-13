// Independent workload/oracle and reporting helpers. No SDK or native SQL here.
import { createHash } from "node:crypto";

export class BenchmarkError extends Error {
  constructor(code) { super(code); this.code = code; }
}

export const eventNames = ["view", "click", "purchase", "signup"];
export const dayMs = 86_400_000;
const defaults = { batches: 40, batchSize: 100, tenants: 4, readers: 8, queue: 16,
  propertyBytes: 128, cancelEvery: 11, maxMs: 60000, memoryMiB: 512, tempMiB: 1024,
  nativeThreads: 2, readTimeoutMs: 5000, readRate: 60, writeRate: 0, telemetryMs: 250,
  release: false, artifactRoot: "benchmark-results" };
const options = new Map([
  ["batches", ["batches", 10, 10000]], ["batch-size", ["batchSize", 1, 1000]],
  ["tenants", ["tenants", 2, 8]], ["readers", ["readers", 2, 64]],
  ["queue", ["queue", 1, 1024]], ["property-bytes", ["propertyBytes", 0, 512]],
  ["cancel-every", ["cancelEvery", 0, 100000]], ["max-ms", ["maxMs", 1000, 300000]],
  ["memory-mib", ["memoryMiB", 16, 8192]], ["temp-mib", ["tempMiB", 0, 8192]],
  ["native-threads", ["nativeThreads", 1, 32]], ["read-timeout-ms", ["readTimeoutMs", 1, 300000]],
  ["read-rate", ["readRate", 0, 10000]], ["write-rate", ["writeRate", 0, 10000]],
  ["telemetry-ms", ["telemetryMs", 250, 5000]],
]);

export function parseOptions(args) {
  const config = { ...defaults }, seen = new Set();
  for (let i = 0; i < args.length; i++) {
    const name = args[i].replace(/^--/, "");
    if (!args[i].startsWith("--") || seen.has(name)) throw new BenchmarkError("invalid-options");
    seen.add(name);
    if (name === "release") { config.release = true; continue; }
    const value = args[++i];
    if (name === "artifact-root") {
      if (typeof value !== "string" || !value || value.startsWith("--")) throw new BenchmarkError("invalid-artifact-root");
      config.artifactRoot = value; continue;
    }
    const entry = options.get(name);
    if (!entry || !/^\d+$/.test(value ?? "")) throw new BenchmarkError("invalid-options");
    const [key, min, max] = entry, number = Number(value);
    if (!Number.isSafeInteger(number) || number < min || number > max) throw new BenchmarkError("option-bounds");
    config[key] = number;
  }
  if (config.readers < config.tenants || config.batches * config.batchSize > 100000
    || config.batches < 10 * Math.ceil((config.tenants - 1) / 2)) throw new BenchmarkError("workload-bounds");
  return config;
}

export class Pacer {
  constructor(rate) { this.interval = rate ? 1000 / rate : 0; this.next = 0; this.grants = 0; }
  delay(now) {
    if (this.interval && now < this.next) return this.next - now;
    // Late calls grant one slot, never a backlog of catch-up tokens.
    this.next = now + this.interval; this.grants++; return 0;
  }
}

export function telemetrySummary(samples) {
  const first = samples[0], last = samples.at(-1);
  const present = key => samples.map(s => s.process[key]).filter(v => typeof v === "number" && Number.isFinite(v));
  const cpuSpan = first && last && first.process.cpuMs !== null && last.process.cpuMs !== null
    && last.elapsedMs > first.elapsedMs ? 100 * (last.process.cpuMs - first.process.cpuMs) / (last.elapsedMs - first.elapsedMs) : null;
  const rss = present("rssBytes"), privateBytes = present("privateBytes");
  return { scope: "first daemon sampled lifetime, including warmup/drain; not exact load boundaries",
    samples: samples.length, rssSampledPeakBytes: rss.length ? Math.max(...rss) : null,
    privateSampledPeakBytes: privateBytes.length ? Math.max(...privateBytes) : null,
    cpuPercentOneCore: cpuSpan, first: first ?? null, last: last ?? null };
}

export function createWorkload(config) {
  const tenants = Array.from({ length: config.tenants }, (_, i) => `tenant-${i}`);
  const eventSequence = tenants.map(() => 0), requestSequence = tenants.map(() => 0);
  const steps = [], deliveries = [];
  for (let batch = 0; batch < config.batches; batch++) {
    const slot = batch % 10;
    const tenantIndex = slot < 8 ? 0 : 1 + ((Math.floor(batch / 10) * 2 + slot - 8) % (tenants.length - 1));
    const tenant = tenants[tenantIndex];
    const events = Array.from({ length: config.batchSize }, () => {
      const sequence = eventSequence[tenantIndex]++;
      return { eventId: `event-${sequence}`, subjectId: `user-${sequence % 1000}`,
        event: eventNames[sequence % eventNames.length],
        eventTimeMs: (1439 - (sequence * 37 % 1440)) * 60000 + sequence % 59000,
        amountMicros: sequence % 7 === 0 ? null : ((1n << 53n) + BigInt(sequence + tenantIndex * 1000)) * (sequence % 2 ? -1n : 1n),
        properties: { plan: sequence % 3 ? "free" : "pro", sequence: BigInt(sequence),
          payload: `${tenant}:${sequence}:`.padEnd(config.propertyBytes, "x").slice(0, config.propertyBytes) } };
    });
    // Same event twice in a new request; logical effects remain idempotent.
    const args = { requestId: `request-${requestSequence[tenantIndex]++}`, events: [...events, events[0]] };
    const step = { tenant, args, commit: steps.length + 1, inserted: events.length, duplicates: 1 };
    steps.push(step); deliveries.push({ step, replay: false });
    if (batch % 5 === 0) deliveries.push({ step, replay: true });
    if (batch % 10 === 0) {
      const duplicate = { tenant, args: { ...args, requestId: `request-${requestSequence[tenantIndex]++}` },
        commit: steps.length + 1, inserted: 0, duplicates: args.events.length };
      steps.push(duplicate); deliveries.push({ step: duplicate, replay: false });
    }
  }
  return { tenants, steps, deliveries, uniqueEvents: config.batches * config.batchSize };
}

export function viewFor(reader, iteration = 0) {
  const minute = (reader * 17 + iteration * 13) % 720;
  return { fromMs: minute * 60000, toMs: (minute + 720) * 60000,
    ...(reader % 3 ? { event: eventNames[(reader + iteration) % eventNames.length] } : {}) };
}

export function digestRows(rows) {
  const hash = createHash("sha256");
  for (const row of rows) hash.update(JSON.stringify([row.bucketStartMs, row.event,
    row.count.toString(), row.totalAmountMicros.toString()]) + "\n");
  return hash.digest("hex");
}

export function observation(tenant, view, result) {
  const commit = Number(result.freshThroughCommit);
  if (!Number.isSafeInteger(commit) || commit < 0) throw new BenchmarkError("observation-commit");
  return { tenant, view, commit, digest: digestRows(result.rows) };
}

export function verifyObservations(observations, steps) {
  const tenants = new Map(), cache = new Map();
  let applied = 0;
  for (const observed of [...observations].sort((a, b) => a.commit - b.commit)) {
    if (!Number.isSafeInteger(observed.commit) || observed.commit < 0 || observed.commit > steps.length) throw new BenchmarkError("snapshot-commit");
    while (applied < observed.commit) {
      const step = steps[applied++];
      if (step.commit !== applied) throw new BenchmarkError("manifest-gap");
      if (!tenants.has(step.tenant)) tenants.set(step.tenant, { events: new Map(), buckets: new Map() });
      const reference = tenants.get(step.tenant);
      for (const event of step.args.events) {
        const encoded = JSON.stringify(event, (_key, value) => typeof value === "bigint" ? value.toString() : value);
        if (reference.events.has(event.eventId)) {
          if (reference.events.get(event.eventId) !== encoded) throw new BenchmarkError("event-conflict");
          continue;
        }
        reference.events.set(event.eventId, encoded);
        const bucketStartMs = Math.floor(event.eventTimeMs / 60000) * 60000;
        const key = `${bucketStartMs}:${event.event}`;
        const row = reference.buckets.get(key) ?? { bucketStartMs, event: event.event, count: 0n, totalAmountMicros: 0n };
        row.count++; row.totalAmountMicros += event.amountMicros ?? 0n;
        reference.buckets.set(key, row);
      }
    }
    const key = JSON.stringify([observed.commit, observed.tenant, observed.view]);
    if (!cache.has(key)) {
      const { fromMs, toMs, event } = observed.view;
      const rows = [...(tenants.get(observed.tenant)?.buckets.values() ?? [])]
        .filter(row => row.bucketStartMs >= fromMs && row.bucketStartMs < toMs && (event === undefined || row.event === event))
        .sort((a, b) => a.bucketStartMs - b.bucketStartMs || (a.event < b.event ? -1 : a.event > b.event ? 1 : 0));
      cache.set(key, digestRows(rows));
    }
    if (cache.get(key) !== observed.digest) throw new BenchmarkError("snapshot-mismatch");
  }
  return { observations: observations.length, distinctSnapshotsAndViews: cache.size };
}

export function distribution(values) {
  if (!values.length) return { samples: 0, p50Ms: null, p95Ms: null, p99Ms: null, maxMs: null };
  const sorted = [...values].sort((a, b) => a - b);
  const at = p => sorted[Math.ceil(sorted.length * p) - 1];
  return { samples: sorted.length, p50Ms: at(.5), p95Ms: at(.95), p99Ms: at(.99), maxMs: sorted.at(-1) };
}

export function summarize(value) {
  const attempts = Object.values(value).reduce((sum, list) => sum + list.length, 0);
  return { attempts,
    overloadFraction: attempts ? value.overloaded.length / attempts : null,
    deadlineFraction: attempts ? value.deadline_exceeded.length / attempts : null,
    cancelledFraction: attempts ? value.cancelled.length / attempts : null,
    outcomes: Object.fromEntries(Object.entries(value).map(([name, list]) => [name, distribution(list)])) };
}

export function combineMetrics(metrics) {
  // Merge samples before computing percentiles/rates; never average tenant p95s
  // or tenant percentages with different request counts.
  return Object.fromEntries(["success", "overloaded", "deadline_exceeded", "cancelled", "unexpected"]
    .map(name => [name, metrics.flatMap(metric => metric[name])]));
}

export function visibilitySamples(acks, arrivals) {
  const samples = [], missing = [], beforeAck = [];
  for (const ack of acks) {
    const arrival = arrivals.find(item => item.tenant === ack.tenant && item.commit >= ack.commit);
    if (!arrival) { missing.push(ack.commit); continue; }
    if (arrival.atMs < ack.atMs) beforeAck.push(ack.commit);
    samples.push(Math.max(0, arrival.atMs - ack.atMs));
  }
  return { ...distribution(samples), missingCommits: missing, observedBeforeAck: beforeAck.length };
}
