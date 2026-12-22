import assert from "node:assert/strict";
import { test } from "node:test";
import { SandboxClient, UnknownOutcome } from "../dist/index.js";

const id = "01900000-0000-7000-8000-000000000001";
const at = "2026-12-19T00:00:00Z";

test("inventory, diagnostic pages and metric gaps preserve the wire values", async t => {
  const requests = [];
  let status = 200, result;
  t.mock.method(globalThis, "fetch", async (url, init) => {
    requests.push({ url, init });
    assert.equal(init.headers.get("authorization"), "Bearer test");
    return Response.json(result, { status });
  });
  const c = new SandboxClient("https://example.invalid", () => "test");
  result = { revision: "console-v1", serverTime: at, features: { inventory: true } };
  assert.equal((await c.capabilities()).features.inventory, true);
  result = { sandboxId: id, operationId: "one" };
  status = 202;
  const labels = { team: "评审 + b" };
  await c.createLabeled("agent-linux-v3", labels, "stable");
  assert.equal(requests.at(-1).init.headers.get("Idempotency-Key"), "stable");
  assert.deepEqual(JSON.parse(requests.at(-1).init.body).metadata, labels);
  status = 200;
  result = { asOf: at, items: [{ sandboxId: id, state: "Future" }], hasMore: true, nextCursor: "next" };
  const page = await c.inventory({ cursor: "+/=", labelKey: "team", labelValue: labels.team, memoryMiB: 128 });
  assert.equal(page.items[0].state, "Future");
  assert.equal(page.nextCursor, "next");
  assert.deepEqual(Object.fromEntries(requests.at(-1).url.searchParams),
    { cursor: "+/=", labelKey: "team", labelValue: labels.team, memoryMiB: "128" });
  result = { asOf: at, items: [{ executionId: "abc", exitCode: 0 }] };
  assert.equal((await c.executions(id)).items[0].exitCode, 0);
  result = { asOf: at, items: [], partial: true };
  assert.equal((await c.lifecycle(id)).partial, true);
  assert.equal((await c.logs(id, { q: "FAILED" })).partial, true);
  assert.equal(requests.at(-1).url.searchParams.get("q"), "FAILED");
  result = { asOf: at, controlledRead: "denied", preview: "disabled" };
  assert.equal((await c.network(id)).preview, "disabled");
  result = { asOf: at, step: 60, items: [{ sandboxId: id, quality: "partial", cpuPercent: null, diskBytes: 0 }] };
  assert.equal((await c.metrics(id, { step: 60 })).items[0].cpuPercent, null);
  assert.equal((await c.latestMetrics([id])).items[0].diskBytes, 0);
  result = { asOf: at, project: "demo", items: [], limits: [], coverage: null };
  assert.equal((await c.concurrency()).coverage, null);
  assert.deepEqual(requests.map(r => r.url.pathname.slice("/api/v1alpha1/".length)), [
    "capabilities", "sandboxes/inventory", "sandboxes/inventory",
    ...["executions", "lifecycle", "logs", "network", "metrics"].map(op => "sandboxes/" + id + "/" + op),
    "sandboxes/metrics/latest", "governance/concurrency"
  ]);
});

test("exact sandbox and stable inventory ordering preserve action decisions", async t => {
  const filter = { sandboxId: id, sort: "expiresAt", order: "asc", cursor: "a+=" };
  let calls = 0;
  t.mock.method(globalThis, "fetch", async url => {
    calls++;
    assert.deepEqual(Object.fromEntries(url.searchParams), filter);
    return Response.json({ asOf: at, items: [{ sandboxId: id, destroyAction: { state: "unknown", reason: "STALE" } }],
      createAction: { state: "denied", reason: "LIMIT", resource: "vcpus" } });
  });
  const c = new SandboxClient("https://example.invalid", () => "test");
  const page = await c.inventory(filter);
  assert.equal(page.createAction.resource, "vcpus");
  assert.equal(page.items[0].destroyAction.state, "unknown");
  for (const invalid of [{ sandboxId: "bad" }, { sort: "q" }, { order: "up" }]) {
    await assert.rejects(c.inventory(invalid), TypeError);
  }
  assert.equal(calls, 1);
});

test("forward diagnostic reads use watermark, independent of history cursor", async t => {
  let calls = 0;
  t.mock.method(globalThis, "fetch", async url => {
    if (++calls === 4) return Response.json({ asOf: at, items: [], hasMore: false });
    assert.deepEqual(Object.fromEntries(url.searchParams), { generation: "0", executionId: id, after: "n+/=" });
    return Response.json({ asOf: at, items: [{ executionId: id, kind: "command", level: "error", sequence: "9007199254740993" }],
      hasMore: true, watermark: "next", expired: false, truncated: true });
  });
  const c = new SandboxClient("https://example.invalid", () => "test");
  for (const op of ["executions", "logs", "lifecycle"]) {
    const page = await c[op](id, { generation: 0, executionId: id, after: "n+/=" });
    assert.equal(page.items[0].sequence, "9007199254740993");
    assert.equal(page.watermark, "next");
    for (const invalid of [{ generation: -1 }, { executionId: "x" }, { after: "n", cursor: "old" }]) {
      await assert.rejects(c[op](id, invalid), TypeError);
    }
  }
  await assert.rejects(c.logs(id, { after: "n" }), { code: "INVALID_REPLY" });
  assert.equal(calls, 4);
});

test("cancelled pagination, denial, missing fields and lost labelled create never retry", async t => {
  let calls = 0, status = 200;
  t.mock.method(globalThis, "fetch", async () => {
    calls++;
    return Response.json({}, { status });
  });
  const c = new SandboxClient("https://example.invalid", () => "test");
  await assert.rejects(c.inventory({ cursor: "next" }, AbortSignal.abort()), { code: "LOCAL_ABORT" });
  await assert.rejects(c.latestMetrics([id, id]), TypeError);
  await assert.rejects(c.inventory({ cursor: "next", offset: 0 }), TypeError);
  await assert.rejects(c.metrics(id), { code: "INVALID_REPLY" });
  status = 403;
  await assert.rejects(c.network(id), { code: "FORBIDDEN" });
  status = 404;
  await assert.rejects(c.capabilities(), { status });
  status = 503;
  await assert.rejects(c.createLabeled("agent-linux-v3", { team: "qa" }, "stable"),
    error => error instanceof UnknownOutcome && error.requestKey === "stable");
  assert.equal(calls, 4);
});

test("network observations preserve absent times and reject a reversed leg", async t => {
  const facts = { inbound: { direction: "inbound" }, outbound: { direction: "outbound" },
    lastDenial: { reason: "READ_DENIED", generation: 1 }, unavailable: ["dns"] };
  t.mock.method(globalThis, "fetch", async () =>
    Response.json({ asOf: at, preview: "disabled", controlledRead: "denied", facts }));
  const c = new SandboxClient("https://example.invalid", () => "test");
  assert.deepEqual((await c.network(id)).facts, facts);
  facts.operations = [{operation:"query", target:"docs", source:"application-grant",
    version:1, status:"idle", expiresAt:at, reason:"UNOBSERVED"}];
  assert.equal((await c.network(id)).facts.operations[0].reason,"UNOBSERVED");
  facts.operations[0].reason = 7;
  await assert.rejects(c.network(id), { code: "INVALID_REPLY" });
  delete facts.operations;
  facts.outbound.observedAt = 7;
  await assert.rejects(c.network(id), { code: "INVALID_REPLY" });
  facts.outbound.observedAt = at;
  facts.inbound.direction = "outbound";
  await assert.rejects(c.network(id), { code: "INVALID_REPLY" });
});

test("inventory suggestions are standalone and label pairs preserve Unicode", async t => {
  const calls = [];
  t.mock.method(globalThis,"fetch",async url => {
    calls.push(url.searchParams);
    return Response.json({asOf:at,items:[],hasMore:false,
      ...(url.searchParams.has("suggest") ? {suggestions:["team=评审+b"]} : {})});
  });
  const c = new SandboxClient("https://example.invalid", () => "test");
  assert.deepEqual((await c.inventory({suggest:"team="})).suggestions, ["team=评审+b"]);
  const labels = [["team","评审+b"],["stage","x=y"]];
  await c.inventory({labels});
  assert.deepEqual(JSON.parse(calls[1].get("labels")),labels);
  await assert.rejects(c.inventory({labels, suggest:"team"}), TypeError);
  await assert.rejects(c.inventory({labels, labelKey:"team", labelValue:"a"}), TypeError);
  assert.equal(calls.length,2);
});

test("diagnostic anchor is exact above 2^53 and incompatible with live follow", async t => {
  const query = { asOf: "2026-12-19T00:00:00.123456Z", anchor: "9007199254740993", direction: "older" };
  const result = { asOf: query.asOf, items: [{ level: "info", sequence: query.anchor }] };
  t.mock.method(globalThis, "fetch", async url => {
    assert.deepEqual(Object.fromEntries(url.searchParams), query);
    return Response.json(result);
  });
  const c = new SandboxClient("https://example.invalid", () => "test");
  assert.equal((await c.logs(id, query)).items[0].sequence, query.anchor);
  await assert.rejects(c.logs(id, { ...query, after: "token" }), TypeError);
  await assert.rejects(c.logs(id, { ...query, anchor: "9223372036854775808" }), TypeError);
  result.asOf = "2026-12-19T00:00:00.123457Z";
  await assert.rejects(c.logs(id, query));
  result.asOf = query.asOf;
  result.items = [];
  await assert.rejects(c.logs(id, query));
});
