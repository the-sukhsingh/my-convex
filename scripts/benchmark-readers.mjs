// Owned HTTP load process. Credentials arrive over IPC, never argv or stdout.
import { performance } from "node:perf_hooks";
import { AnalyticsClient, ApiError, defineSchema, defineEventTable, query, v } from "@analytics-db/sdk";
import { BenchmarkError, eventNames, observation, Pacer, viewFor } from "./mixed-workload.mjs";

const pause = ms => new Promise(resolve => setTimeout(resolve, ms));
const send = message => new Promise((resolve, reject) => {
  if (!process.connected) { reject(new BenchmarkError("reader-ipc")); return; }
  process.send(message, error => error ? reject(new BenchmarkError("reader-ipc")) : resolve());
});
let clients = [], options, running, stopping = false, finishing = false, knownCommit = 0;
let attempts = 0, refs, pacer, sampleTimer, started, cpuStart, loopStart, rssPeak = 0;
const sample = () => { rssPeak = Math.max(rssPeak, process.memoryUsage().rss); };

async function run() {
  started = performance.now(); cpuStart = process.cpuUsage(); loopStart = performance.eventLoopUtilization();
  sample(); sampleTimer = setInterval(sample, 100);
  await Promise.all(Array.from({ length: options.config.readers }, (_, reader) => (async () => {
    const index = reader < clients.length ? reader : 0, client = clients[index];
    let previous = 0;
    for (let iteration = 0; !stopping; iteration++) {
      for (;;) {
        const delay = pacer.delay(performance.now());
        if (!delay || stopping) break;
        await pause(Math.ceil(delay));
      }
      if (stopping) break;
      if (++attempts > 100000) throw new BenchmarkError("reader-attempt-budget");
      const view = viewFor(reader, iteration), controller = new AbortController();
      const cancel = options.config.cancelEvery > 0 && (reader + iteration) % options.config.cancelEvery === 0;
      let abortTimer;
      if (cancel) abortTimer = setTimeout(() => controller.abort(), 2);
      const requested = performance.now(), minimumCommit = knownCommit;
      let result, error;
      try { result = await client.query(refs.get(view.event), { fromMs: view.fromMs, toMs: view.toMs }, { signal: controller.signal }); }
      catch (caught) { error = caught; }
      finally { clearTimeout(abortTimer); }
      const ended = performance.now(), kind = !error ? "success" : controller.signal.aborted ? "cancelled"
        : error instanceof ApiError && ["overloaded", "deadline_exceeded"].includes(error.code) ? error.code : "unexpected";
      let observed;
      if (result) {
        const head = Number(result.freshThroughCommit);
        if (head < previous || head < minimumCommit) throw new BenchmarkError("http-visibility-regression");
        previous = head;
        observed = observation(options.keys[index].tenantId, view, result);
      }
      // Await IPC completion outside latency timing; at most one pending
      // summary per reader. Never send complete rows or credentials back.
      await send({ type: "attempt", value: { index, kind, latencyMs: ended - requested,
        cancelScheduled: cancel, observation: observed } });
      if (kind === "unexpected") throw new BenchmarkError("http-query-error");
      if (kind !== "success") await pause(10);
    }
  })()));
}

async function handle(message) {
  if (message.type === "init" && !options) {
    options = message;
    const schema = defineSchema({ events: defineEventTable(Object.fromEntries(eventNames.map(name => [name,
      v.object({ plan: v.string(), sequence: v.int64(), payload: v.string() })]))) });
    const all = query({ schema });
    refs = new Map([[undefined, all], ...eventNames.map(event => [event, query({ schema, event })])]);
    clients = options.keys.map(key => new AnalyticsClient({ url: options.url, token: key.token, timeoutMs: 15000 }));
    pacer = new Pacer(options.config.readRate);
    await send({ type: "ready" });
  } else if (message.type === "start" && options && !running) {
    running = run(); running.catch(failed);
  } else if (message.type === "ack" && options) {
    if (!Number.isSafeInteger(message.commit) || message.commit < knownCommit) throw new BenchmarkError("reader-ack");
    knownCommit = message.commit;
  } else if (message.type === "stop" && running && !finishing) {
    finishing = true; stopping = true;
    await running;
    clearInterval(sampleTimer); sample();
    const elapsedMs = performance.now() - started, cpu = process.cpuUsage(cpuStart);
    clients.forEach(client => client.close());
    await send({ type: "finished", value: { attempts,
      acknowledgedThroughCommit: knownCommit,
      resources: { pid: process.pid, elapsedMs, cpuPercentOneCore: (cpu.user + cpu.system) / 10 / elapsedMs,
        eventLoopUtilization: performance.eventLoopUtilization(loopStart).utilization, rssSampledPeakBytes: rssPeak } } });
    process.disconnect();
  } else throw new BenchmarkError("reader-protocol");
}

let failedOnce = false;
async function failed(error) {
  if (failedOnce) return;
  failedOnce = true; stopping = true; clearInterval(sampleTimer);
  clients.forEach(client => client.close());
  try { await send({ type: "failed", reason: error instanceof BenchmarkError ? error.code : "reader-failed" }); }
  catch { /* Parent disappeared; no credential-bearing diagnostics. */ }
  process.exit(1);
}
process.on("message", message => { handle(message).catch(failed); });
process.on("disconnect", () => {
  stopping = true; clearInterval(sampleTimer); clients.forEach(client => client.close());
  process.exit(finishing && !failedOnce ? 0 : 1);
});
