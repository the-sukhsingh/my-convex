// Requires the locally built daemon; kept out of the normal SDK unit suite.
import test from "node:test";
import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { access, lstat, mkdtemp, readFile, readdir, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { basename, dirname, join, resolve } from "node:path";

async function fixture(t) {
  const directory = await mkdtemp(join(tmpdir(), "analytics-mixed-test-"));
  t.after(async () => {
    // This fixture owns the mkdtemp root. Verify the absolute boundary and root
    // type before recursive removal, including on Windows.
    const target = resolve(directory);
    assert.equal(dirname(target), resolve(tmpdir()));
    assert(basename(target).startsWith("analytics-mixed-test-"));
    const info = await lstat(target);
    assert(info.isDirectory() && !info.isSymbolicLink());
    await rm(target, { recursive: true, force: true });
  });
  return directory;
}

async function run(root, env = {}, maxMs = "30000", writeRate = "0") {
  const child = spawn(process.execPath, ["scripts/benchmark-mixed.mjs", "--artifact-root", root,
    "--batches", "10", "--batch-size", "12", "--tenants", "2", "--readers", "8",
    "--queue", "2", "--cancel-every", "3", "--property-bytes", "32", "--max-ms", maxMs, "--write-rate", writeRate],
  { env: { ...process.env, ...env }, windowsHide: true, stdio: ["ignore", "pipe", "pipe"] });
  let stdout = "", stderr = "";
  child.stdout.on("data", chunk => { stdout += chunk; });
  child.stderr.on("data", chunk => { stderr += chunk; });
  const code = await new Promise((resolve, reject) => { child.once("error", reject); child.once("close", resolve); });
  assert(stdout.length < 200000, "unbounded benchmark output");
  const report = JSON.parse(stdout);
  assert.equal(dirname(report.artifacts), root);
  assert.deepEqual(JSON.parse(await readFile(join(report.artifacts, "report.json"), "utf8")), report);
  await assert.rejects(access(join(report.artifacts, "auth.json")));
  return { code, report, stderr };
}

test("mixed HTTP/WebSocket benchmark verifies overlapping snapshots, receipts and persisted reopen", { timeout: 90000 }, async t => {
  const root = await fixture(t);
  const { code, report } = await run(root);
  assert.equal(code, 0, JSON.stringify(report));
  assert.equal(report.status, "passed");
  assert.equal(report.formatVersion, 3);
  assert.equal(report.load.uniqueEvents, 120);
  assert.equal(report.load.uniqueCommits, 11);
  assert.equal(report.verification.receipts, 13);
  assert(report.load.intermediateHttpSnapshots > 0);
  assert(report.verification.observations > 0);
  assert.equal(report.verification.reopened, true);
  assert.equal(report.tenants.length, 2);
  assert.equal(report.tenants[0].insertedEvents, 96);
  assert.equal(report.tenants[1].insertedEvents, 24);
  assert(report.tenants.every(tenant => tenant.ackToSubscriptionVisibility.missingCommits.length === 0));
  assert(report.serverTelemetry.samples >= 2);
  assert(report.serverTelemetry.last.counters.refresh_attempts > 0);
  assert.equal(report.serverTelemetry.last.reads.waiting, 0);
  assert.equal(report.serverTelemetry.last.reads.activeSnapshots, 0);
  assert(report.serverTelemetry.last.reads.snapshotCleanup.count > 0);
  assert.equal(report.serverTelemetry.last.reads.oldestSnapshotAgeUs, null);
  assert.equal(report.serverTelemetry.last.reads.oldestStoppingSnapshotAgeUs, null);
  assert.equal(report.serverTelemetry.last.reads.stoppingSnapshots, 0);
  // The final sample must retain the additive lifecycle fields, even when no stop
  // was observed. This profile does not promise server-observed HTTP aborts.
  for (const cause of ["cancelled", "deadline", "shutdown"]) {
    const timing = report.serverTelemetry.last.reads.stopToRelease[cause];
    assert(Number.isSafeInteger(timing.count) && timing.count >= 0);
    assert.equal(timing.bucketCounts.reduce((sum, count) => sum + count, 0), timing.count);
  }
  assert(report.readerProcess.rssSampledPeakBytes > 0);
  assert(report.readerProcess.cpuPercentOneCore >= 0);
  assert.notEqual(report.readerProcess.pid, report.serverTelemetry.last.pid);
  assert.equal(report.driverSha256["benchmark-readers.mjs"].length, 64);
  if (process.platform === "win32") assert(report.serverTelemetry.rssSampledPeakBytes > 0);
  assert.equal(report.load.readRateCap, 60);
  assert.equal(report.binary.sha256.length, 64);
  assert((await readdir(report.artifacts)).includes("analytics.duckdb"));
  assert.throws(() => process.kill(report.readerProcess.pid, 0), { code: "ESRCH" });
});

test("load deadline stops the reader process and retains received outcome samples", { timeout: 30000 }, async t => {
  const root = await fixture(t);
  const { code, report } = await run(root, {}, "1000", "1");
  assert.notEqual(code, 0);
  assert.equal(report.failurePhase, "load");
  assert.equal(report.failureReason, "load-timeout");
  assert(report.summary.http.attempts > 0);
  assert.throws(() => process.kill(report.readerProcess.pid, 0), { code: "ESRCH" });
});

test("failed daemon startup produces a failed report and removes temporary credentials", { timeout: 30000 }, async t => {
  const root = await fixture(t);
  // A real executable which cannot serve this protocol exercises process exit,
  // startup failure, report redaction, and credential cleanup.
  const { code, report } = await run(root, { ANALYTICS_SERVER_BIN: process.execPath });
  assert.notEqual(code, 0);
  assert.equal(report.status, "failed");
  assert.equal(report.failurePhase, "setup");
  assert.equal(report.failureReason, "daemon-exit");
  assert.equal(report.summary.http.attempts, 0);
  assert.equal(report.verification, undefined);
  assert.equal(report.binary.profile, "external-unverified");
});
