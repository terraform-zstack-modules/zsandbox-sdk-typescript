import assert from "node:assert/strict";
import { test } from "node:test";
import { SandboxClient, sandboxErrorCodes } from "../dist/index.js";

const id = "01900000-0000-7000-8000-000000000001";
const version = "sandbox-tpl-00000000000000000000000000000001";
const at = "2026-12-20T00:00:00Z";
const tpl = { version, state: "Published", available: false, protocol: 2, vcpus: 1,
  memoryMiB: 128, diskBytes: 64, artifactDigest: "a".repeat(64) };
const artifact = { artifactId: id, executionId: id, sandboxId: id, contentType: "text/plain",
  state: "Ready", length: 0, guestGeneration: 1, expiresAt: at, cleanupAttempts: 0,
  permission: "metadata", sha256: "a".repeat(64) };
const page = (...items) => ({ asOf: at, hasMore: true, nextCursor: "n", items });

test("discovery reads one scoped page with opaque cursor and no mutation", async t => {
  const requests = [];
  let result;
  t.mock.method(globalThis, "fetch", async (url, init) => {
    requests.push(url);
    assert.equal(init.method, "GET");
    assert.equal(init.headers.get("authorization"), "Bearer test");
    assert.equal(init.headers.get("Idempotency-Key"), null);
    return Response.json(result);
  });
  const c = new SandboxClient("https://example.invalid", () => "test");
  result = { ...page({ name: "src", kind: "directory", length: 0 }), version: "v", truncated: true };
  assert.equal((await c.directory(id, { path: "src/lib", limit: 1, cursor: "+/=" })).truncated, true);
  assert.deepEqual(Object.fromEntries(requests.at(-1).searchParams), { path: "src/lib", limit: "1", cursor: "+/=" });
  result = page(artifact);
  assert.equal((await c.artifacts(id)).items[0].length, 0);
  assert.equal((await c.artifactInbox()).items[0].permission, "metadata");
  result = page({ applicationId: id, expiresAt: at });
  await c.artifactRecipients(id);
  result = page({ workspaceId: id, phase: "Idle", lease: 0, versionCount: 0, templateVersion: version });
  const filter = { name: "工作 +", sandboxId: id, templateVersion: version, phase: "Idle" };
  await c.workspaces(filter);
  assert.deepEqual(Object.fromEntries(requests.at(-1).searchParams), filter);
  result = page(tpl);
  await c.templates({ q: "dev", capability: "files" });
  result = tpl;
  assert.equal((await c.template(version)).available, false);
  result = page({ buildId: id, state: "Unconfirmed", createdAt: at });
  const query = { version, state: "Unconfirmed", start: at };
  await c.templateBuilds(query);
  assert.deepEqual(Object.fromEntries(requests.at(-1).searchParams), query);
  result = { ...page(), redacted: true, evidenceMissing: true };
  assert.equal((await c.templateBuildLogs(id)).evidenceMissing, true);
  result = page({ version: "", previous: version, tag: "dev", reason: "remove", at, revision: 2 });
  await c.templateTags(version, { tag: "dev" });
  assert.deepEqual(requests.map(url => url.pathname.slice("/api/v1alpha1/".length)), [
    "sandboxes/" + id + "/directory", "sandboxes/" + id + "/artifacts", "artifact-inbox",
    "sandboxes/" + id + "/artifact-recipients", "workspaces", "templates", "templates/" + version,
    "template-builds", "template-builds/" + id + "/logs", "templates/" + version + "/tags"
  ]);
});

test("discovery rejects malformed pages, unsafe navigation and denied requests without retrying", async t => {
  const c = new SandboxClient("https://example.invalid", () => "test");
  let calls = 0, result, status = 200;
  t.mock.method(globalThis, "fetch", async () => {
    calls++;
    return Response.json(result, { status });
  });
  await assert.rejects(c.artifactInbox({ cursor: "n" }, AbortSignal.abort()), { code: "LOCAL_ABORT" });
  await assert.rejects(c.template("../admin"), TypeError);
  await assert.rejects(c.workspaces({ limit: 101 }), TypeError);
  await assert.rejects(c.submitWorkspace({ action: "bind", displayName: "bad" }, "key"), TypeError);
  assert.equal(calls, 0);
  for (result of [{ asOf: at, items: [] }, { ...page(), nextCursor: "" }, page({ ...tpl, state: "Unknown" })]) {
    await assert.rejects(c.templates(), { code: "INVALID_REPLY" });
  }
  result = {};
  status = 403;
  await assert.rejects(c.artifactInbox(), { code: "FORBIDDEN" });
  status = 404;
  await assert.rejects(c.template(version), { status: 404 });
  assert.equal(calls, 5);
});

test("explicit deployment rejections retain service error codes and never replay a write", async t => {
  const keys = [];
  let error, status;
  t.mock.method(globalThis, "fetch", async (_, init) => {
    keys.push(init.headers.get("idempotency-key"));
    return Response.json({ error }, { status });
  });
  const c = new SandboxClient("https://example.invalid", () => "test");
  const intent = { action: "wake", mode: "memory", workspaceId: id, versionId: id, lease: 1, ttlSeconds: 60 };
  status = 409;
  error = "DISK_REQUIRED";
  await assert.rejects(c.submitWorkspace(intent, "wake-1"), { code: sandboxErrorCodes.diskRequired, status });
  error = "TEMPLATE_UNAVAILABLE";
  await assert.rejects(c.create(version, "create-1"), { code: sandboxErrorCodes.templateUnavailable, status });
  status = 501;
  error = "DIRECTORY_UNSUPPORTED";
  await assert.rejects(c.directory(id), { code: sandboxErrorCodes.directoryUnsupported, status });
  assert.deepEqual(keys, ["wake-1", "create-1", null]);
});

test("workspace continuity preserves optional timestamps, refusals and provenance without writes", async t => {
  let doc = { workspaceId: id, phase: "Idle", lease: 1, versions: [{ versionId: id, sourceLease: 0 }] };
  t.mock.method(globalThis, "fetch", async (url, init) => {
    assert.equal(init.method, "GET");
    return Response.json(url.pathname.endsWith("/workspaces")
      ? page({ ...doc, templateVersion: version, versionCount: 1 }) : doc);
  });
  const c = new SandboxClient("https://example.invalid", () => "test");
  assert.equal((await c.workspace(id)).renewable, undefined);
  doc.versions[0].recovery = {disk:"RECHECK"};
  assert.equal((await c.workspace(id)).versions[0].recovery.disk,"RECHECK");
  doc.versions[0].recovery.disk = true;
  await assert.rejects(c.workspace(id), {code:"INVALID_REPLY"});
  delete doc.versions[0].recovery;
  doc = { ...doc, renewable: false, renewalReason: "QUOTA", serverTime: at, lastLease: 0 };
  const item = (await c.workspaces()).items[0];
  assert.equal(item.renewable, false);
  assert.equal(item.lastLease, 0);
  const w = await c.workspace(id);
  assert.equal(w.serverTime, at);
  assert.equal(w.versions[0].sourceLease, 0);
  doc.serverTime = "tomorrow";
  await assert.rejects(c.workspace(id), {code: "INVALID_REPLY"});
  await assert.rejects(c.workspaces(), {code: "INVALID_REPLY"});
});

test("conditional creates never fall back to a replacement", async t => {
  let editor;
  const requests = [];
  t.mock.method(globalThis, "fetch", async (_, init) => {
    requests.push(init.method);
    return Response.json({ asOf: at, items: [], hasMore: false, version: "1", truncated: false, editor });
  });
  const c = new SandboxClient("https://example.invalid", () => "test");
  const create = () => c.createFile(id, "x", Buffer.from("x"), "stable", 3);
  await assert.rejects(create(), { code: "EDITOR_UNSUPPORTED" });
  editor = { sandboxId: id, protocol: 1, generation: 4, createOnly: true };
  await assert.rejects(create(), { code: "STALE_GENERATION" });
  editor.generation = 3;
  editor.createOnly = false;
  await assert.rejects(create(), { code: "EDITOR_UNSUPPORTED" });
  for (const extra of [{ protocol: 0 }, { protocol: 2 }, { createOnly: "false" }]) {
    editor = { sandboxId: id, protocol: 1, generation: 3, createOnly: true, ...extra };
    await assert.rejects(create(), { code: "EDITOR_UNSUPPORTED" });
  }
  assert.deepEqual(requests, Array(6).fill("GET"));
});

test("directory check preserves unknown and rejects contradictory equality", async t => {
  const digest = "a".repeat(64);
  const result = { version: digest, asOf: at, items: [], truncated: true, hasMore: false, change: "unknown" };
  t.mock.method(globalThis, "fetch", async url => {
    assert.deepEqual(Object.fromEntries(url.searchParams), { checkVersion: digest, generation: "7" });
    return Response.json(result);
  });
  const c = new SandboxClient("https://example.invalid", () => "test");
  const query = { checkVersion: digest, generation: 7 };
  assert.equal((await c.directory(id, query)).change, "unknown");
  result.change = "unchanged";
  await assert.rejects(c.directory(id, query));
  result.truncated = false;
  assert.equal((await c.directory(id, query)).change, "unchanged");
  await assert.rejects(c.directory(id, { ...query, limit: 10 }), TypeError);
});
