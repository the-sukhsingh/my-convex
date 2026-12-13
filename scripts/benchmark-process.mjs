import { spawn, fork } from "node:child_process";
import { createReadStream } from "node:fs";
import { createHash } from "node:crypto";
import { readdir, stat } from "node:fs/promises";
import { join } from "node:path";
import { BenchmarkError } from "./mixed-workload.mjs";

const pause = ms => new Promise(resolve => setTimeout(resolve, ms));
const deadline = async (promise, ms) => {
  let timer;
  try { return await Promise.race([promise, new Promise((_resolve, reject) => {
    timer = setTimeout(() => reject(new BenchmarkError("daemon-timeout")), ms);
  })]); } finally { clearTimeout(timer); }
};

export async function binaryHash(path) {
  const hash = createHash("sha256");
  for await (const bytes of createReadStream(path)) hash.update(bytes);
  return hash.digest("hex");
}

export function launchReaders(url, keys, config, { record, fail }) {
  const child = fork(new URL("./benchmark-readers.mjs", import.meta.url), [], {
    windowsHide: true, execArgv: [], stdio: ["ignore", "ignore", "pipe", "ipc"],
  });
  // Drain but never copy child diagnostics into reports.
  child.stderr?.resume();
  let closing = false, closed = false, receivedResult = false, stopping, exitCode;
  let readyResolve, readyReject, resultResolve, resultReject;
  const readiness = new Promise((resolve, reject) => { readyResolve = resolve; readyReject = reject; });
  const finished = new Promise((resolve, reject) => { resultResolve = resolve; resultReject = reject; });
  // Cleanup can happen before the caller awaits these promises.
  readiness.catch(() => {}); finished.catch(() => {});
  const exited = new Promise(resolve => child.once("close", code => {
    closed = true; exitCode = code;
    const error = new BenchmarkError("reader-exit");
    readyReject(error);
    if (!receivedResult) { resultReject(error); if (!closing) fail(error); }
    else if (code !== 0 && !closing) fail(error);
    resolve();
  }));
  const reject = error => { readyReject(error); resultReject(error); if (!closing) fail(error); };
  child.on("error", () => reject(new BenchmarkError("reader-start")));
  child.on("message", message => {
    try {
      if (message.type === "ready") readyResolve();
      else if (message.type === "attempt") record(message.value);
      else if (message.type === "finished") { receivedResult = true; resultResolve(message.value); }
      else if (message.type === "failed") reject(new BenchmarkError(message.reason));
      else reject(new BenchmarkError("reader-protocol"));
    } catch { reject(new BenchmarkError("reader-observation")); }
  });
  const send = message => new Promise((resolve, rejectSend) => {
    if (!child.connected) { rejectSend(new BenchmarkError("reader-ipc")); return; }
    child.send(message, error => error ? rejectSend(new BenchmarkError("reader-ipc")) : resolve());
  });
  send({ type: "init", url, keys: keys.map(({ tenantId, token }) => ({ tenantId, token })), config }).catch(reject);
  const ready = deadline(readiness, 15000); ready.catch(() => {});
  return { ready, finished, pid: child.pid,
    start: () => send({ type: "start" }),
    acknowledge: commit => send({ type: "ack", commit }),
    async stop() {
      if (!stopping) stopping = (async () => {
        await send({ type: "stop" });
        const result = await deadline(finished, 35000);
        await deadline(exited, 5000);
        if (exitCode !== 0) throw new BenchmarkError("reader-exit");
        return result;
      })();
      return stopping;
    },
    async close() {
      closing = true;
      if (!closed) child.kill();
      try { await deadline(exited, 5000); }
      catch { if (!closed) child.kill("SIGKILL"); await deadline(exited, 5000); }
    },
  };
}

export function launch(binary, database, authFile, spill, config) {
  const env = { ...process.env, ANALYTICS_AUTH_FILE: authFile,
    ANALYTICS_QUEUE_CAPACITY: String(config.queue), ANALYTICS_READ_TIMEOUT_MS: String(config.readTimeoutMs),
    ANALYTICS_MEMORY_LIMIT_BYTES: String(config.memoryMiB * 1048576),
    ANALYTICS_MAX_TEMP_BYTES: String(config.tempMiB * 1048576),
    ANALYTICS_NATIVE_THREADS: String(config.nativeThreads), ANALYTICS_TEMP_DIRECTORY: spill,
    ANALYTICS_TELEMETRY_INTERVAL_MS: String(config.telemetryMs) };
  const child = spawn(binary, [database, "127.0.0.1:0"], { env, windowsHide: true, stdio: ["ignore", "ignore", "pipe"] });
  let closed = false, buffer = "", stopping, discarded = 0;
  const samples = [];
  const exited = new Promise(resolve => child.once("close", () => { closed = true; resolve(); }));
  const listening = new Promise((resolve, reject) => {
    child.once("error", () => reject(new BenchmarkError("daemon-start")));
    child.once("close", () => reject(new BenchmarkError("daemon-exit")));
    child.stderr?.on("data", chunk => {
      // Drain diagnostics without persisting credentials, SQL, or native errors.
      buffer += chunk.toString();
      const lines = buffer.split("\n"); buffer = lines.pop().slice(-16384);
      for (const line of lines) {
        const match = /analytics server listening at (127\.0\.0\.1:\d+);/.exec(line);
        if (match) resolve(`http://${match[1]}`);
        if (line.startsWith("{")) {
          try {
            const sample = JSON.parse(line);
            if (sample.type === "analytics_telemetry" && sample.formatVersion === 1 && sample.pid === child.pid
              && typeof sample.elapsedMs === "number" && sample.process && sample.counters) {
              if (samples.length < 2000) samples.push(sample); else discarded++;
            }
          } catch { /* Native diagnostics are never copied into reports. */ }
        }
      }
    });
  });
  const ready = deadline(listening, 15000);
  // The caller owns cleanup immediately, even if readiness subsequently fails.
  return { ready, telemetry: () => ({ samples: [...samples], discarded }), async stop() {
    if (stopping) return stopping;
    stopping = (async () => {
      if (!closed) child.kill();
      try { await deadline(exited, 5000); }
      catch { if (!closed) child.kill("SIGKILL"); await deadline(exited, 5000); }
    })();
    return stopping;
  } };
}

async function size(path) {
  try { return (await stat(path)).size; }
  catch (error) { if (error.code === "ENOENT") return 0; throw error; }
}

export function sampleFiles(database, spill, intervalMs = 100) {
  const result = { intervalMs, samples: 0, databasePeakBytes: 0, walPeakBytes: 0, spillPeakBytes: 0, clientRssPeakBytes: 0 };
  let pending = Promise.resolve(), busy = false, failure;
  async function sample() {
    const databaseBytes = await size(database), walBytes = await size(`${database}.wal`);
    let files;
    try { files = await readdir(spill, { withFileTypes: true }); }
    catch (error) { if (error.code === "ENOENT") files = []; else throw error; }
    const spillBytes = (await Promise.all(files.filter(file => file.isFile()).map(file => size(join(spill, file.name)))))
      .reduce((a, b) => a + b, 0);
    result.samples++;
    result.databasePeakBytes = Math.max(result.databasePeakBytes, databaseBytes);
    result.walPeakBytes = Math.max(result.walPeakBytes, walBytes);
    result.spillPeakBytes = Math.max(result.spillPeakBytes, spillBytes);
    result.clientRssPeakBytes = Math.max(result.clientRssPeakBytes, process.memoryUsage().rss);
  }
  const timer = setInterval(() => {
    if (!busy) {
      busy = true;
      pending = sample().catch(error => { failure = error; }).finally(() => { busy = false; });
    }
  }, intervalMs);
  return { async stop() {
    clearInterval(timer); await pending; await sample();
    if (failure) throw failure;
    return result;
  } };
}

export async function waitFor(predicate, fail, timeoutMs = 15000) {
  const started = performance.now();
  while (!predicate()) {
    fail();
    if (performance.now() - started > timeoutMs) throw new BenchmarkError("convergence-timeout");
    await pause(5);
  }
  fail();
}
