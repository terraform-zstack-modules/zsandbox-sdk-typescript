// Run in a consumer project with the installed SDK and a unique operation prefix.
import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { mkdtemp, readFile, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { setTimeout as sleep } from "node:timers/promises";
import { SandboxClient } from "@zstack/zsandbox-sdk";

const key = process.env.ZSANDBOX_REQUEST_KEY;
assert.match(key, /^[0-9a-f]{32}$/);
const client = new SandboxClient(process.env.ZSANDBOX_ENDPOINT, () => process.env.ZSANDBOX_TOKEN);
const signal = AbortSignal.timeout(300_000);
const digest = data => createHash("sha256").update(data).digest("hex");
const sha256 = digest("zsandbox");
const { sandboxId, operationId } = await client.create(process.env.ZSANDBOX_TEMPLATE,
  key + "-create", { ttlSeconds: 600, reference: key }, signal);
try {
  console.log(JSON.stringify({ sandboxId, operationId }));
  await client.waitReady(sandboxId, signal);
  let script = "printf zsandbox > result.txt";
  if (process.env.ZSANDBOX_CHECK_FILE === "1") {
    await client.network(sandboxId, signal);
    const { generation } = await client.get(sandboxId, signal);
    await client.createFile(sandboxId, "input.txt", Buffer.from("zsandbox"), key + "-input", generation, signal);
    script = "cat input.txt > result.txt";
  }
  let result = await client.startExecution(sandboxId,
    ["/bin/sh", "-c", script], key + "-exec", signal);
  const { executionId } = result;
  while (result.state === "Running") {
    await sleep(500, undefined, { signal });
    result = await client.execution(sandboxId, executionId, signal);
  }
  assert.equal(result.state, "Exited");
  assert.equal(result.exitCode, 0);
  const { artifactId } = await client.publishArtifact(sandboxId,
    { executionId, path: "result.txt", length: 8, contentType: "text/plain", sha256, retentionSeconds: 60 },
    key + "-publish", signal);
  const dir = await mkdtemp(join(tmpdir(), "zsandbox-example-"));
  try {
    const file = join(dir, "result.txt");
    await client.downloadArtifact(sandboxId, artifactId, file, sha256, signal);
    assert.equal(digest(await readFile(file)), sha256);
    console.log(JSON.stringify({ executionId, artifactId, exitCode: 0, sha256 }));
  } finally {
    await rm(dir, { recursive: true });
  }
} finally {
  const cleanup = AbortSignal.timeout(180_000);
  await client.destroy(sandboxId, key + "-destroy", cleanup);
  const { reclaimedAt } = await client.waitReclaimed(sandboxId, cleanup);
  console.log(JSON.stringify({ sandboxId, reclaimedAt }));
}
