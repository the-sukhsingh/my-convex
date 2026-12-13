import test from "node:test";
import assert from "node:assert/strict";
import { createServer } from "node:http";
import { launchReaders, waitFor } from "../../../scripts/benchmark-process.mjs";
import { parseOptions } from "../../../scripts/mixed-workload.mjs";

const token = "synthetic-reader-process-test-token-00000";
async function fixture(t, response) {
  const server = createServer(async (req, res) => {
    assert.equal(req.headers.authorization, `Bearer ${token}`);
    const chunks = []; for await (const chunk of req) chunks.push(chunk);
    const body = JSON.parse(Buffer.concat(chunks).toString());
    assert(Number.isInteger(body.fromMs));
    res.writeHead(200, { "content-type": "application/json" });
    res.end(JSON.stringify(await response()));
  });
  await new Promise(resolve => server.listen(0, "127.0.0.1", resolve));
  t.after(() => new Promise(resolve => { server.closeAllConnections(); server.close(resolve); }));
  const attempts = [], errors = [];
  const readers = launchReaders(`http://127.0.0.1:${server.address().port}`,
    [{ token, tenantId: "one" }, { token, tenantId: "two" }],
    { ...parseOptions([]), readers: 2, cancelEvery: 0, readRate: 30 },
    { record: sample => attempts.push(sample), fail: error => errors.push(error) });
  t.after(() => readers.close());
  await readers.ready;
  return { readers, attempts, errors };
}

test("owned reader process uses IPC credentials, drains attempts and reports separate resources", { timeout: 15000 }, async t => {
  let commit = "0";
  const { readers, attempts, errors } = await fixture(t, () => ({ freshThroughCommit: commit, rows: [] }));
  assert.notEqual(readers.pid, process.pid);
  await readers.start();
  await waitFor(() => attempts.length >= 2, () => { if (errors.length) throw errors[0]; });
  commit = "7"; await readers.acknowledge(7);
  await waitFor(() => attempts.some(a => a.observation.commit === 7), () => { if (errors.length) throw errors[0]; });
  const report = await readers.stop();
  assert.equal(report.attempts, attempts.length);
  assert.equal(report.acknowledgedThroughCommit, 7);
  assert(report.resources.cpuPercentOneCore >= 0);
  assert(report.resources.rssSampledPeakBytes > 0);
  assert(attempts.every(a => a.kind === "success" && a.latencyMs >= 0));
  assert(!JSON.stringify({ report, attempts }).includes(token));
  assert.deepEqual(errors, []);
});

test("reader process rejects a result behind its delivered acknowledgment watermark", { timeout: 15000 }, async t => {
  const { readers, errors } = await fixture(t, () => ({ freshThroughCommit: "0", rows: [] }));
  await readers.acknowledge(7); // Ordered IPC delivers this before start.
  await readers.start();
  await assert.rejects(readers.finished, error => error.code === "http-visibility-regression");
  assert(errors.some(error => error.code === "http-visibility-regression"));
});

test("closing an owned reader process aborts work and settles pending completion", { timeout: 15000 }, async t => {
  let entered = false, release;
  const held = new Promise(resolve => { release = resolve; });
  const { readers } = await fixture(t, async () => {
    entered = true; await held;
    return { freshThroughCommit: "0", rows: [] };
  });
  await readers.start();
  await waitFor(() => entered, () => {});
  await readers.close();
  release();
  await assert.rejects(readers.finished, error => error.code === "reader-exit");
  await readers.close();
});
