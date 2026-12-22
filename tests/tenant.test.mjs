import assert from "node:assert/strict";
import { createHash } from "node:crypto";
import { mkdtemp, readdir, readFile, rm, writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { once } from "node:events";
import { test } from "node:test";
import { SandboxClient, UnknownOutcome } from "../dist/index.js";

async function fixture(t, serve) {
  const server = createServer(serve);
  server.listen(0, "127.0.0.1");
  await once(server, "listening");
  t.after(() => {
    server.closeAllConnections();
    return new Promise(resolve => server.close(resolve));
  });
  return `http://127.0.0.1:${server.address().port}`;
}

test("stream resumes from the last consumed cursor and abort stays local", async t => {
  const endpoint = await fixture(t, (req, res) => {
    assert.equal(req.method, "GET");
    assert.equal(req.headers.authorization, "Bearer synthetic-tenant");
    res.setHeader("Content-Type", "text/event-stream");
    if (req.headers["last-event-id"] === "0") {
      res.end('id: 1\nevent: stdout\ndata: {"cursor":1,"type":"stdout","data":"NDI="}\n\n');
      return;
    }
    assert.equal(req.headers["last-event-id"], "1");
    res.end('id: 2\nevent: exit\ndata: {"cursor":2,"type":"exit","exitCode":0}\n\nevent: end\ndata: {}\n\n');
  });
  const client = new SandboxClient(endpoint, () => "synthetic-tenant");
  let cursor = 0;
  await assert.rejects(async () => {
    for await (const event of client.events("sandbox", "execution")) cursor = event.cursor;
  }, { code: "EVENTS_INTERRUPTED" });
  assert.equal(cursor, 1);
  for await (const event of client.events("sandbox", "execution", cursor)) {
    assert.deepEqual(event, { cursor: 2, type: "exit", exitCode: 0 });
  }
  await assert.rejects(client.waitReady("sandbox", AbortSignal.abort()), { code: "LOCAL_ABORT" });
});

test("readiness waits for the guest and rejects unsupported protocols and authorization", async t => {
  let calls = 0;
  const endpoint = await fixture(t, (req, res) => {
    res.setHeader("Content-Type", "application/json");
    if (req.url.includes("/denied/")) return res.writeHead(403).end('{"error":"FORBIDDEN"}');
    if (req.url.includes("/older/")) return res.end('{"ready":true,"protocolVersion":1}');
    assert.match(req.url, /\/building\/connect$/);
    calls += 1;
    if (calls === 1) return res.writeHead(503).end('{"error":"GUEST_UNAVAILABLE"}');
    if (calls === 2) return res.end('{"ready":false,"protocolVersion":2}');
    return res.end('{"ready":true,"protocolVersion":2}');
  });
  const client = new SandboxClient(endpoint, () => "synthetic-tenant");
  const deadline = AbortSignal.timeout(3000);
  assert.deepEqual(await client.waitReady("building", deadline), { ready: true, protocolVersion: 2 });
  assert.equal(calls, 3);
  await assert.rejects(client.waitReady("older", deadline), { code: "UNSUPPORTED_VERSION" });
  await assert.rejects(client.waitReady("denied", deadline), { code: "FORBIDDEN" });
});

test("artifact publication to a local path verifies content and preserves existing files", async t => {
  const data = Buffer.from("42");
  const expected = createHash("sha256").update(data).digest("hex");
  let allow = true;
  let corrupt = true;
  const endpoint = await fixture(t, (_req, res) => {
    if (!allow) {
      res.writeHead(403).end('{"error":"FORBIDDEN"}');
      return;
    }
    res.writeHead(200, { "Content-Type": "application/octet-stream", "X-Content-SHA256": expected });
    res.end(corrupt ? "00" : data);
  });
  const root = await mkdtemp(join(tmpdir(), "zsandbox-node-test-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const client = new SandboxClient(endpoint, () => "synthetic-tenant");
  const out = join(root, "report");
  await writeFile(out, "keep");
  await assert.rejects(client.downloadArtifact("sandbox", "artifact", out, expected), { code: "INTEGRITY" });
  assert.deepEqual(await readdir(root), ["report"]);
  assert.equal(await readFile(out, "utf8"), "keep");
  corrupt = false;
  await assert.rejects(client.downloadArtifact("sandbox", "artifact", out, expected), { code: "EEXIST" });
  const next = join(root, "report-2");
  await client.downloadArtifact("sandbox", "artifact", next, expected);
  assert.equal(await readFile(next, "utf8"), "42");
  allow = false;
  await assert.rejects(client.downloadArtifact("sandbox", "artifact", join(root, "denied"), expected), { code: "FORBIDDEN" });
  assert.deepEqual((await readdir(root)).sort(), ["report", "report-2"]);
});

test("failed write acknowledgement preserves the request key and the reported execution", async t => {
  const endpoint = await fixture(t, (req, res) => {
    assert.equal(req.headers["idempotency-key"], "replay-key");
    res.writeHead(409, { "X-Execution-ID": "original-execution" }).end('{"error":"OUTCOME_UNKNOWN"}');
  });
  const client = new SandboxClient(endpoint, () => "synthetic-tenant");
  await assert.rejects(client.startExecution("sandbox", ["echo", "42"], "replay-key"),
    err => err instanceof UnknownOutcome && err.requestKey === "replay-key" && err.executionId === "original-execution");
  assert.throws(() => new SandboxClient("http://example.com", () => "synthetic-tenant"), TypeError);
});

test("resuming an event stream rejects a duplicate cursor", async t => {
  const endpoint = await fixture(t, (_req, res) => {
    res.setHeader("Content-Type", "text/event-stream");
    res.end('id: 1\nevent: exit\ndata: {"cursor":1,"type":"exit","exitCode":0}\n\n');
  });
  const client = new SandboxClient(endpoint, () => "synthetic-tenant");
  await assert.rejects(async () => {
    for await (const event of client.events("sandbox", "execution", 1)) assert.fail(JSON.stringify(event));
  }, { code: "CURSOR_GAP" });
});

test("an interrupted artifact leaves no partial file", async t => {
  const digest = createHash("sha256").update("42").digest("hex");
  const endpoint = await fixture(t, (_req, res) => {
    res.writeHead(200, { "Content-Length": 2, "X-Content-SHA256": digest });
    res.write("4", () => res.destroy());
  });
  const root = await mkdtemp(join(tmpdir(), "zsandbox-node-test-"));
  t.after(() => rm(root, { recursive: true, force: true }));
  const client = new SandboxClient(endpoint, () => "synthetic-tenant");
  await assert.rejects(client.downloadArtifact("sandbox", "artifact", join(root, "report"), digest));
  assert.deepEqual(await readdir(root), []);
});

test("registered reads reject impossible dates before submitting", async t => {
  const id = "01900000-0000-7000-8000-000000000001";
  let calls = 0;
  const endpoint = await fixture(t, (req, res) => {
    calls++;
    res.end(JSON.stringify({requestId: id, state: "Succeeded", amount: 42}));
  });
  const c = new SandboxClient(endpoint, () => "test");
  for (const day of ["2023-02-29", "2024-02-30", "2026-04-31", "2026-00-10", "2026-13-01", "2026-01-00"]) {
    await assert.rejects(c.submitRead(id, "summary", day, "invalid"), TypeError);
  }
  assert.equal(calls, 0);
  for (const day of ["2000-02-29", "2024-02-29", "2099-12-31"]) {
    await c.submitRead(id, "summary", day, day);
  }
  assert.equal(calls, 3);
});

test("registered reads recover after local cancellation without another submit", async t => {
  const id = "01900000-0000-7000-8000-000000000001";
  const cancel = new AbortController();
  const methods = [];
  const endpoint = await fixture(t, (req, res) => {
    methods.push(req.method);
    if (req.method === "POST") return cancel.abort();
    res.setHeader("X-Execution-ID", "PRIVATE_MARKER");
    if (methods.length === 3) {
      res.writeHead(502);
      return res.end(JSON.stringify({error: "PRIVATE_MARKER"}));
    }
    res.end(JSON.stringify({requestId: id, state: "Succeeded", amount: 42, raw: "PRIVATE_MARKER"}));
  });
  const c = new SandboxClient(endpoint, () => "test");
  await assert.rejects(c.submitRead(id, "summary", "2026-12-15", "stable", cancel.signal), {code: "LOCAL_ABORT"});
  assert.deepEqual(await c.readStatus(id, "stable"), {requestId: id, state: "Succeeded", amount: 42});
  await assert.rejects(c.readStatus(id, "stable"), {code: "REJECTED", executionId: undefined});
  assert.deepEqual(methods, ["POST", "GET", "GET"]);
});

test("aborting a workspace lookup leaves the original clone queryable", async t => {
  let writes = 0;
  const endpoint = await fixture(t, (req, res) => {
    if (req.method === "POST") {
      assert.equal(req.headers["idempotency-key"], "original");
      writes++;
    } else assert.equal(req.url, "/api/v1alpha1/workspace-operations/original");
    res.setHeader("Content-Type", "application/json");
    res.end(JSON.stringify({ key: "original", workspaceId: "workspace", intent: { action: "clone" },
      state: req.method === "POST" ? "Pending" : "Applied" }));
  });
  const client = new SandboxClient(endpoint, () => "synthetic-tenant");
  assert.equal((await client.submitWorkspace({ action: "clone", workspaceId: "source", versionId: "v1", ttlSeconds: 300 }, "original")).state, "Pending");
  await assert.rejects(client.workspaceOperation("original", AbortSignal.abort()), {code: "LOCAL_ABORT"});
  assert.equal((await client.workspaceOperation("original")).state, "Applied");
  assert.equal(writes, 1);
});

test("wake returns a closed capacity refusal without submitting a second writer", async t => {
  const methods = [];
  const endpoint = await fixture(t, (req, res) => {
    methods.push(req.method);
    res.setHeader("Content-Type", "application/json");
    res.end(JSON.stringify({key:"wake", workspaceId:"ws", versionId:"point",
      intent:{action:"wake", mode:"memory"}, mode:"memory", state:"NoCapacity"}));
  });
  const client = new SandboxClient(endpoint, () => "synthetic-tenant");
  const r = await client.submitWorkspace({action:"wake", mode:"memory", workspaceId:"ws",
    lease:1, versionId:"point", ttlSeconds:60}, "wake");
  assert.equal(r.state, "NoCapacity");
  assert.equal(r.versionId, "point");
  await assert.rejects(client.workspaceOperation("wake", AbortSignal.abort()), {code:"LOCAL_ABORT"});
  assert.deepEqual(methods, ["POST"]);
});

test("developer input is sent once and abort never cancels the task", async t => {
  let count = 0;
  const executionId = "01900000-0000-7000-8000-000000000013";
  const endpoint = await fixture(t, (req, res) => {
    count++;
    if (count === 1) return req.socket.destroy();
    res.setHeader("Content-Type", "application/json");
    if (count === 2) { res.statusCode = 501; return res.end("{}"); }
    res.end(JSON.stringify({ executionId, sequence: 1, events: [], state: "Cancelled" }));
  });
  const client = new SandboxClient(endpoint, () => "owner");
  const id = "01900000-0000-7000-8000-000000000012";
  await assert.rejects(client.developer(id, { action: "input", input: Buffer.from("test"), sequence: 1, executionId }, "one"), UnknownOutcome);
  await assert.rejects(client.developer(id, { action: "poll", executionId }, "two", AbortSignal.abort()), {code: "LOCAL_ABORT"});
  assert.equal(count, 1);
  await assert.rejects(client.developer(id, { action: "status", executionId }, "three"), {code: "DEVELOPMENT_UNSUPPORTED"});
  assert.equal((await client.developer(id, { action: "close", executionId }, "four")).state, "Cancelled");
});

test("governance cancellation stops pagination without returning partial rows", async t => {
  const controller = new AbortController();
  const endpoint = await fixture(t, (req, res) => {
    controller.abort();
    res.end();
  });
  const client = new SandboxClient(endpoint, () => "fixture");
  await assert.rejects(client.governance({project:"a",start:1,end:2,layer:"inner",offset:0,limit:1},
    "report", controller.signal));
  assert.equal(controller.signal.aborted, true);
});

test("preview lookup preserves pending and cancellation never triggers open", async t => {
  let calls = 0;
  const endpoint = await fixture(t, (req, res) => {
    calls++;
    res.writeHead(409, { "Content-Type": "application/json" });
    res.end('{"error":"PREVIEW_UNCONFIRMED"}');
  });
  const client = new SandboxClient(endpoint, () => "synthetic");
  const args = ["01900000-0000-7000-8000-000000000012", "01900000-0000-7000-8000-000000000013", 120, "original"];
  await assert.rejects(client.lookupPreview(...args), {code: "PREVIEW_UNCONFIRMED"});
  await assert.rejects(client.lookupPreview(...args, AbortSignal.abort()), {code: "LOCAL_ABORT"});
  assert.equal(calls,1);
});
