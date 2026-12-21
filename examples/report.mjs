import assert from "node:assert/strict";
import { createHash, randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { SandboxClient, SandboxError, UnknownOutcome } from "@zstack/zsandbox-sdk";

const [csvPath, cellsPath, outputDir] = process.argv.slice(2);
assert(csvPath && cellsPath && outputDir, "Provide a CSV, analysis cells JSON and output directory");
const data = await readFile(csvPath);
const cells = JSON.parse(await readFile(cellsPath, "utf8"));
const main = () => new SandboxClient(process.env.ZSANDBOX_ENDPOINT, () => process.env.ZSANDBOX_TOKEN);
const reader = new SandboxClient(process.env.ZSANDBOX_ENDPOINT, () => process.env.ZSANDBOX_REPORT_READER_TOKEN);
const owner = main();
const recipient = process.env.ZSANDBOX_REPORT_READER_ID;
const deadline = AbortSignal.timeout(240_000);
const sha256 = (bytes) => createHash("sha256").update(bytes).digest("hex");
const key = "node-report-" + randomUUID();

async function replay(operation) {
  try {
    return await operation();
  } catch (error) {
    if (!(error instanceof UnknownOutcome)) throw error;
    return operation();
  }
}

const created = await replay(() => owner.create(process.env.ZSANDBOX_TEMPLATE, key, { reference: key }, deadline));
const id = created.sandboxId;
const published = [];
let results;
try {
  const connected = await owner.waitReady(id, deadline);
  const size = connected.fileTransfer.chunkBytes;
  const tid = randomUUID();
  const first = data.subarray(0, size);
  await replay(() => owner.beginUpload(id, tid, [{ path: "input.csv", length: data.length, sha256: sha256(data) }], deadline));
  const chunk = { action: "chunk", file: 0, offset: 0, content: first.toString("base64"), sha256: sha256(first) };
  const receipt = await replay(() => owner.transfer(id, "upload", tid, chunk, deadline));
  assert.equal(receipt.confirmedOffset, first.length);
  await replay(() => main().uploadFromConfirmedOffset(id, tid, 0, data, deadline));

  const sid = await replay(() => owner.openPython(id, key + "-open", deadline));
  const setup = await replay(() => owner.evaluatePython(id, sid, cells.setup, key + "-setup", deadline));
  assert.equal(setup.exitCode, 0);
  const failed = await replay(() => owner.evaluatePython(id, sid, cells.failed, key + "-failed", deadline));
  assert.notEqual(failed.exitCode, 0);
  results = await replay(() => owner.evaluatePython(id, sid, cells.report, key + "-evaluate", deadline));
  assert.equal(results.exitCode, 0);
  const repeated = await owner.evaluatePython(id, sid, cells.report, key + "-evaluate", deadline);
  assert.equal(repeated.executionId, results.executionId);
  await assert.rejects(owner.evaluatePython(id, sid, cells.failed, key + "-evaluate", deadline),
    (error) => error instanceof SandboxError && error.status === 409);

  for (const [index, { path, contentType }] of cells.artifacts.entries()) {
    const content = await owner.readFile(id, path, deadline);
    const artifact = { executionId: results.executionId, path, contentType, length: content.length,
      sha256: sha256(content), retentionSeconds: 300 };
    const saved = await replay(() => owner.publishArtifact(id, artifact, key + "-publish-" + index, deadline));
    assert.equal(saved.sha256, artifact.sha256);
    await owner.changeArtifactAccess(id, saved.artifactId, { action: "grant", recipient, permission: "content" }, deadline);
    published.push({ path, id: saved.artifactId, sha256: saved.sha256 });
  }
  await replay(() => owner.closePython(id, sid, key + "-close", deadline));
} finally {
  const cleanup = AbortSignal.timeout(180_000);
  await replay(() => owner.destroy(id, key + "-destroy", cleanup));
  await owner.waitReclaimed(id, cleanup);
}

const download = AbortSignal.timeout(60_000);
for (const artifact of published) {
  const output = join(outputDir, artifact.path.replaceAll("/", "-"));
  await reader.downloadArtifact(id, artifact.id, output, artifact.sha256, download);
  await owner.changeArtifactAccess(id, artifact.id, { action: "revoke", recipient }, download);
  await assert.rejects(reader.downloadArtifact(id, artifact.id, output + ".revoked", artifact.sha256, download),
    (error) => error instanceof SandboxError && [403, 404].includes(error.status));
}
console.log(JSON.stringify({ sandboxId: id, totals: JSON.parse(results.stdout), artifacts: published }));
