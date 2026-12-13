// Closed-loop measurement against an owned, authenticated, persistent daemon.
import { randomBytes } from "node:crypto";
import { mkdir, mkdtemp, unlink, writeFile } from "node:fs/promises";
import { cpus, release as osRelease, totalmem } from "node:os";
import { join, resolve } from "node:path";
import { performance } from "node:perf_hooks";
import { AnalyticsClient, ApiError, defineSchema, defineEventTable, mutation, query, v } from "@analytics-db/sdk";
import { binaryHash, launch, launchReaders, sampleFiles, waitFor } from "./benchmark-process.mjs";
import { BenchmarkError, combineMetrics, createWorkload, dayMs, eventNames, observation, parseOptions, Pacer, telemetrySummary,
  summarize, verifyObservations, visibilitySamples } from "./mixed-workload.mjs";

const pause = ms => new Promise(resolve => setTimeout(resolve, ms));
const metric = () => ({ success: [], overloaded: [], deadline_exceeded: [], cancelled: [], unexpected: [] });

async function main() {
  let config;
  try { config = parseOptions(process.argv.slice(2)); }
  catch { console.error("Invalid mixed benchmark options; see docs/mixed-workload-benchmark.md"); process.exitCode = 1; return; }
  const root = resolve(config.artifactRoot);
  await mkdir(root, { recursive: true });
  const directory = await mkdtemp(join(root, "mixed-"));
  const database = join(directory, "analytics.duckdb"), authFile = join(directory, "auth.json"), spill = join(directory, "spill");
  const binary = resolve(process.env.ANALYTICS_SERVER_BIN ?? join("target", config.release ? "release" : "debug",
    process.platform === "win32" ? "analytics-db-server.exe" : "analytics-db-server"));
  const report = { formatVersion: 3, kind: "mixed-http-websocket", status: "failed", config,
    artifacts: directory, platform: { os: process.platform, architecture: process.arch, release: osRelease(),
      node: process.version, logicalCpus: cpus().length, cpu: cpus()[0]?.model, hostMemoryBytes: totalmem() },
    binary: { path: binary, profile: process.env.ANALYTICS_SERVER_BIN ? "external-unverified" : config.release ? "release-path" : "debug-path" },
    limitations: ["closed-loop single-producer local workload; no production capacity or open-loop SLO claim",
      "HTTP readers run in a separate owned process; IPC and main-process subscription hashing still consume client CPU",
      "file/process peaks are sampled and may miss peaks; server telemetry includes warmup/drain",
      "ack-to-subscription visibility is not event freshness; coalesced advances cover multiple commits",
      "no funnel/retention/staging workload, schema deployment, reconnect cursor replay, or cold retained-data gate",
      "persistent data retained; termination may be abrupt on Windows; reopen validation is outside timing"] };
  const clients = [], watches = [], observations = [], arrivals = [], acks = [];
  const http = [], writes = [], transitions = [], readHeads = [];
  const writePacer = new Pacer(config.writeRate);
  let daemon, readerProcess, sampler, timer, failure, phase = "setup", done = false, cancelScheduled = 0, latestAcknowledged = 0;
  const fail = error => { failure ??= error; };
  const check = () => { if (failure) throw failure; };
  const pace = async pacer => {
    for (;;) { const delay = pacer.delay(performance.now()); if (!delay || done || failure) return; await pause(Math.ceil(delay)); }
  };
  const append = value => {
    if (observations.length >= 100000) throw new BenchmarkError("observation-budget");
    observations.push(value);
  };
  const record = (tenant, view, result) => append(observation(tenant, view, result));
  const outcome = (error, signal) => signal?.aborted ? "cancelled"
    : error instanceof ApiError && ["overloaded", "deadline_exceeded"].includes(error.code) ? error.code : "unexpected";
  try {
    report.binary.sha256 = await binaryHash(binary);
    report.driverSha256 = Object.fromEntries(await Promise.all([
      "benchmark-mixed.mjs", "benchmark-process.mjs", "benchmark-readers.mjs", "mixed-workload.mjs",
    ].map(async name => [name, await binaryHash(new URL(name, import.meta.url))])));
    const plan = createWorkload(config);
    const keys = plan.tenants.map(tenantId => ({ token: randomBytes(32).toString("hex"), tenantId, permissions: ["read", "ingest"] }));
    await writeFile(authFile, JSON.stringify({ keys }), { mode: 0o600, flag: "wx" });
    daemon = launch(binary, database, authFile, spill, config);
    const startup = performance.now(), url = await daemon.ready;
    report.startupMs = performance.now() - startup;
    const schema = defineSchema({ events: defineEventTable(Object.fromEntries(eventNames.map(name => [name,
      v.object({ plan: v.string(), sequence: v.int64(), payload: v.string() })]))) });
    const track = mutation({ schema }), all = query({ schema });
    const full = { fromMs: 0, toMs: dayMs };
    for (const key of keys) {
      const client = new AnalyticsClient({ url, token: key.token, timeoutMs: 15000, onListenerError: fail });
      clients.push(client); http.push(metric()); writes.push(metric()); transitions.push({ reconnecting: 0, error: 0, liveResults: 0, retryErrors: {} });
      const watch = client.watchQuery(all, full, { minReconnectMs: 20, maxReconnectMs: 200, connectTimeoutMs: 15000 });
      let lastState, head = -1, lastResult;
      watch.subscribe(() => {
        try {
          const state = watch.getSnapshot();
          const index = keys.indexOf(key), counters = transitions[index];
          if (state.status === "reconnecting") {
            const reason = state.error instanceof ApiError && ["overloaded", "deadline_exceeded", "unavailable"].includes(state.error.code)
              ? state.error.code : "connection";
            counters.retryErrors[reason] = (counters.retryErrors[reason] ?? 0) + 1;
          }
          if (state.status !== lastState && ["reconnecting", "error"].includes(state.status)) counters[state.status]++;
          lastState = state.status;
          if (state.status === "error") throw new BenchmarkError("subscription-terminal");
          if (state.status === "live" && state.result && state.result !== lastResult) {
            const next = Number(state.result.freshThroughCommit);
            if (next < head) throw new BenchmarkError("subscription-regression");
            head = next; lastResult = state.result; counters.liveResults++;
            arrivals.push({ tenant: key.tenantId, commit: head, atMs: performance.now() });
            record(key.tenantId, full, state.result);
          }
        } catch (error) { fail(error); }
      });
      watches.push(watch);
    }
    await waitFor(() => watches.every(watch => watch.getSnapshot().status === "live"), check);
    for (let index = 0; index < keys.length; index++) {
      const baseline = await clients[index].query(all, full);
      if (baseline.freshThroughCommit !== 0n || baseline.rows.length) throw new BenchmarkError("nonempty-baseline");
      record(keys[index].tenantId, full, baseline);
    }
    readerProcess = launchReaders(url, keys, config, { fail, record: attempt => {
      if (!Number.isInteger(attempt.index) || !http[attempt.index]?.[attempt.kind]
        || !Number.isFinite(attempt.latencyMs) || attempt.latencyMs < 0) throw new BenchmarkError("reader-protocol");
      http[attempt.index][attempt.kind].push(attempt.latencyMs);
      if (attempt.cancelScheduled) cancelScheduled++;
      if (attempt.observation) { append(attempt.observation); readHeads.push(attempt.observation.commit); }
    } });
    report.readerProcess = { pid: readerProcess.pid };
    await readerProcess.ready;
    phase = "load";
    const loopStart = performance.eventLoopUtilization(), cpuStart = process.cpuUsage(), started = performance.now();
    sampler = sampleFiles(database, spill);
    timer = setTimeout(() => {
      fail(new BenchmarkError("load-timeout")); done = true; clients.forEach(client => client.close());
      readerProcess.close().catch(fail);
    }, config.maxMs);
    await readerProcess.start();
    for (const delivery of plan.deliveries) {
      check();
      const { step, replay } = delivery, index = plan.tenants.indexOf(step.tenant);
      let receipt;
      for (let attempt = 0; attempt < 100; attempt++) {
        check();
        await pace(writePacer); check();
        const requested = performance.now();
        try {
          receipt = await clients[index].mutation(track, step.args);
          writes[index].success.push(performance.now() - requested);
          break;
        } catch (error) {
          const kind = outcome(error);
          writes[index][kind].push(performance.now() - requested);
          if (kind !== "overloaded") throw new BenchmarkError("write-outcome-unknown");
          await pause(10);
        }
      }
      if (!receipt || receipt.commitId !== BigInt(step.commit) || receipt.replayed !== replay
        || receipt.inserted !== step.inserted || receipt.duplicates !== step.duplicates) throw new BenchmarkError("receipt-mismatch");
      latestAcknowledged = Math.max(latestAcknowledged, Number(receipt.commitId));
      if (!replay) acks.push({ tenant: step.tenant, commit: step.commit, atMs: performance.now() });
      await readerProcess.acknowledge(latestAcknowledged);
    }
    const ingestionEnded = performance.now();
    done = true;
    const readerReport = await readerProcess.stop(); check();
    report.readerProcess = readerReport.resources;
    if (readerReport.attempts !== http.reduce((count, metric) => count + Object.values(metric).reduce((n, list) => n + list.length, 0), 0)
      || readerReport.acknowledgedThroughCommit !== latestAcknowledged) throw new BenchmarkError("reader-incomplete");
    await waitFor(() => watches.every(watch => watch.getSnapshot().status === "live"
      && watch.getSnapshot().result.freshThroughCommit === BigInt(plan.steps.length)), check);
    clearTimeout(timer); timer = undefined;
    report.files = await sampler.stop(); sampler = undefined;
    report.load = { ingestionSeconds: (ingestionEnded - started) / 1000, totalSeconds: (performance.now() - started) / 1000,
      uniqueEvents: plan.uniqueEvents, uniqueCommits: plan.steps.length, deliveries: plan.deliveries.length,
      eventsPerIngestionSecond: plan.uniqueEvents / ((ingestionEnded - started) / 1000), cancelScheduled,
      intermediateHttpSnapshots: readHeads.filter(head => head > 0 && head < plan.steps.length).length,
      clientEventLoopUtilization: performance.eventLoopUtilization(loopStart).utilization,
      clientCpuPercentOneCore: (() => { const cpu = process.cpuUsage(cpuStart);
        return (cpu.user + cpu.system) / 10 / (performance.now() - started); })(),
      readRateCap: config.readRate, writeRateCap: config.writeRate,
      clientMeasurementScope: "writer/subscriptions process; HTTP readers reported in readerProcess" };
    if (!report.load.intermediateHttpSnapshots) throw new BenchmarkError("no-overlap");
    report.tenants = plan.tenants.map((tenant, index) => ({ tenant,
      insertedEvents: plan.steps.filter(step => step.tenant === tenant).reduce((sum, step) => sum + step.inserted, 0),
      http: summarize(http[index]), writes: summarize(writes[index]), subscription: transitions[index],
      ackToSubscriptionVisibility: visibilitySamples(acks.filter(ack => ack.tenant === tenant), arrivals) }));
    if (report.tenants.some(tenant => tenant.ackToSubscriptionVisibility.missingCommits.length)) throw new BenchmarkError("missing-visibility");
    phase = "reopen";
    await pause(config.telemetryMs * 2); // Outside timing, allow the final counters to reach the collector.
    clients.forEach(client => client.close());
    await daemon.stop();
    const telemetry = daemon.telemetry();
    await writeFile(join(directory, "server-telemetry.json"), JSON.stringify(telemetry) + "\n", { flag: "wx" });
    report.serverTelemetry = telemetrySummary(telemetry.samples);
    if (telemetry.discarded || telemetry.samples.length < 2) throw new BenchmarkError("telemetry-incomplete");
    daemon = launch(binary, database, authFile, spill, config);
    const reopenedUrl = await daemon.ready;
    for (const key of keys) {
      const client = new AnalyticsClient({ url: reopenedUrl, token: key.token }); clients.push(client);
      const result = await client.query(all, full);
      if (result.freshThroughCommit !== BigInt(plan.steps.length)) throw new BenchmarkError("reopen-visibility");
      record(key.tenantId, full, result);
    }
    phase = "verify";
    report.verification = { ...verifyObservations(observations, plan.steps), reopened: true, receipts: plan.deliveries.length };
    report.status = "passed";
  } catch (error) { const reason = failure ?? error; report.failurePhase = phase; report.failureReason = reason instanceof BenchmarkError ? reason.code : "unexpected"; }
  finally {
    done = true; clearTimeout(timer); clients.forEach(client => client.close());
    try { await readerProcess?.close(); } catch { report.status = "failed"; report.failurePhase = "reader-cleanup"; }
    try { if (sampler) report.files = await sampler.stop(); } catch { report.status = "failed"; report.failurePhase = "file-sampling"; }
    try { await daemon?.stop(); } catch { report.status = "failed"; report.failurePhase = "daemon-cleanup"; }
    try { await unlink(authFile); } catch (error) { if (error.code !== "ENOENT") { report.status = "failed"; report.failurePhase = "credential-cleanup"; } }
    report.summary = { http: summarize(combineMetrics(http)), writes: summarize(combineMetrics(writes)),
      acknowledgedCommits: acks.length, observationsRecorded: observations.length };
  }
  await writeFile(join(directory, "report.json"), JSON.stringify(report, null, 2) + "\n", { flag: "wx" });
  console.log(JSON.stringify(report, null, 2));
  if (report.status !== "passed") process.exitCode = 1;
}

main().catch(() => { console.error("Mixed benchmark failed before a report could be written"); process.exitCode = 1; });
