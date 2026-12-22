import { Buffer } from "node:buffer";
import { createHash } from "node:crypto";
import { createWriteStream } from "node:fs";
import { link, mkdtemp, rm } from "node:fs/promises";
import { dirname, join, resolve } from "node:path";
import { Readable, Transform } from "node:stream";
import { pipeline } from "node:stream/promises";
import { setTimeout } from "node:timers/promises";
import { asDocument, readBounded, responseChunks, SandboxError, stringField, TenantTransport, UnknownOutcome } from "./transport.js";
import type { Credentials, TenantDocument } from "./transport.js";

import { consolePage, diagnosticPage, diagnosticQuery, encodeQuery, inventoryQuery, validLabelPair } from "./console.js";
import type { Capabilities, ExecutionQuery, InventoryItem, InventoryQuery, LifecycleQuery,
  LogQuery, MetricSample, MetricsQuery, NetworkPolicy, ProjectConcurrency } from "./console.js";
export type * from "./console.js";
import * as discovery from "./discovery.js";
export type * from "./discovery.js";

export { SandboxError, UnknownOutcome, sandboxErrorCodes } from "./transport.js";
export { contractSHA256 } from "./wire.js";
export type { Credentials, TenantDocument } from "./transport.js";

type Signal = AbortSignal | undefined;
type TransferFile = { path: string; length: number; sha256: string };
type Artifact = { executionId: string; path: string; length: number; sha256: string; contentType: string; retentionSeconds?: number };
export type SandboxEvent = { cursor: number; type: "stdout" | "stderr" | "truncated" | "exit"; data?: string; exitCode?: number };
const digest = (data: Uint8Array) => createHash("sha256").update(data).digest("hex");

export type RegisteredRead =
  | { requestId: string; state: "Succeeded"; amount: number }
  | { requestId: string; state: "Failed" | "Unknown" | "Cancelled" | "Revoked" };

function registeredRead(doc: TenantDocument): RegisteredRead {
  const { requestId, state, amount } = doc;
  if (typeof requestId === "string" && /^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$/.test(requestId)) {
    if (state === "Succeeded" && typeof amount === "number" && Number.isInteger(amount) && amount >= 0 && amount <= 2147483647) {
      return { requestId, state, amount };
    }
    if (state === "Failed" || state === "Unknown" || state === "Cancelled" || state === "Revoked") {
      return { requestId, state };
    }
  }
  throw new SandboxError("INVALID_REPLY");
}

export type WorkspaceIntent =
  | { action: "create"; displayName?: string; templateVersion: string; storageBytes: number; retentionSeconds: number; idleSeconds?: number; mode?: "disk" | "memory" }
  | { action: "pause"; mode: "memory"; workspaceId: string; sandboxId: string; lease: number; deadlineVersion: number }
  | { action: "hibernate"; mode?: "disk" | "memory"; workspaceId: string; sandboxId: string; lease: number; deadlineVersion: number }
  | { action: "wake"; mode: "disk" | "memory"; workspaceId: string; versionId: string; lease: number; ttlSeconds: number }
  | { action: "recover"; mode: "disk"; workspaceId: string; versionId: string; lease: number; ttlSeconds: number }
  | { action: "bind"; workspaceId: string; lease: number; ttlSeconds: number }
  | { action: "restore"; workspaceId: string; lease: number; versionId: string; ttlSeconds: number }
  | { action: "clone"; workspaceId: string; versionId: string; ttlSeconds: number }
  | { action: "release" | "snapshot"; workspaceId: string; sandboxId: string; lease: number; deadlineVersion: number }
  | { action: "renew"; workspaceId: string; sandboxId: string; lease: number; deadlineVersion: number; ttlSeconds: number }
  | { action: "deleteVersion"; workspaceId: string; versionId: string }
  | { action: "delete"; workspaceId: string };

export type WorkspaceOperation = TenantDocument & {
  state: "Applied" | "Pending" | "Conflict" | "Expired" | "NoCapacity" | "DiskRequired";
  mode?: "disk" | "memory";
  capturedAt?: string | null;
  elapsedMs?: number | null;
  lossWindowMs?: number | null;
  lease?: number | null;
  key: string;
  workspaceId: string;
  sandboxId?: string | null;
  versionId?: string | null;
};

function workspaceOperation(doc: TenantDocument, key: string): WorkspaceOperation {
  if (doc.key !== key || typeof doc.workspaceId !== "string" || !doc.workspaceId ||
      !doc.intent || !["Applied", "Pending", "Conflict", "Expired", "NoCapacity", "DiskRequired"].includes(stringField(doc, "state"))) {
    throw new SandboxError("INVALID_REPLY");
  }
  return doc as WorkspaceOperation;
}

export type DeveloperCommand =
  | { action: "open"; rows: number; cols: number; seconds: number }
  | { action: "background"; argv: string[]; seconds: number }
  | { action: "input"; executionId: string; sequence: number; input: Uint8Array }
  | { action: "resize"; executionId: string; sequence: number; rows: number; cols: number }
  | { action: "interrupt"; executionId: string; sequence: number }
  | { action: "status" | "close"; executionId: string }
  | { action: "poll"; executionId: string; after?: number };

export type DeveloperResult = {
  executionId: string; state: "Running" | "Exited" | "Cancelled" | "TimedOut" | "Unknown";
  sequence: number; ready: boolean; group: number; truncated: boolean; exitCode?: number;
  events: { cursor: number; type: string; data?: string; state?: string; exitCode?: number }[];
};

export type PreviewCommand =
  | { action: "lookup"; executionId: string; port: 8080; seconds: number; originalKey: string }
  | { action: "open"; executionId: string; port: 8080; seconds: number }
  | { action: "approve"; executionId: string; previewId: string; browser: string }
  | { action: "close"; executionId: string; previewId: string };

export type PreviewReceipt = { observedAt?: string; previewId: string; executionId: string; url: string; expiresAt: string; closed: boolean };

export type GovernanceQuery = { project: string; layer: "inner"; start: number; end: number; snapshot?: string; offset: number; limit: number };
export type GovernancePage = { snapshot: string; rows: string[]; columns: string[]; count: number; quota: string; hash: string; precision: number; rounding: string; totals: Record<string, string> };

export class SandboxClient {
  private readonly wire: TenantTransport;

  constructor(endpoint: string, credentials: Credentials) {
    this.wire = new TenantTransport(endpoint, credentials);
  }

  async capabilities(signal?: AbortSignal): Promise<Capabilities> {
    const doc = await this.wire.json("getSandboxCapabilities", { signal });
    stringField(doc, "revision");
    stringField(doc, "serverTime");
    if (Object.values(asDocument(doc.features)).some(v => typeof v !== "boolean")) throw new SandboxError("INVALID_REPLY");
    return doc as Capabilities;
  }

  async createLabeled(templateVersion: string, metadata: Record<string, string>, key: string,
                      options: { reference?: string; ttlSeconds?: number } = {}, signal?: AbortSignal) {
    const labels = Object.values(metadata);
    if (!labels.length || labels.length > 16 || labels.some(v => typeof v !== "string")) throw new TypeError("Invalid metadata");
    const doc = await this.wire.json("createLabeledSandbox", { key, body: { ...options, templateVersion, metadata }, signal });
    try {
      return { sandboxId: stringField(doc, "sandboxId"), operationId: stringField(doc, "operationId") };
    } catch { throw new UnknownOutcome(key); }
  }

  async directory(id: string, query: discovery.DirectoryQuery = {}, signal?: AbortSignal) {
    return discovery.directory(await this.wire.json("listAgentSandboxDirectory",
      { path: { id }, query: discovery.directoryQuery(query), signal }), query.limit, query.checkVersion);
  }

  async artifacts(id: string, query: discovery.PageQuery = {}, signal?: AbortSignal) {
    return discovery.artifacts(await this.wire.json("listAgentSandboxArtifacts",
      { path: { id }, query: discovery.discoveryQuery(query), signal }), query.limit);
  }

  async artifactRecipients(id: string, query: discovery.PageQuery = {}, signal?: AbortSignal) {
    return discovery.recipients(await this.wire.json("listArtifactRecipients",
      { path: { id }, query: discovery.discoveryQuery(query), signal }), query.limit);
  }

  async artifactInbox(query: discovery.PageQuery = {}, signal?: AbortSignal) {
    return discovery.artifacts(await this.wire.json("listArtifactInbox",
      { query: discovery.discoveryQuery(query), signal }), query.limit);
  }

  async workspaces(query: discovery.WorkspacesQuery = {}, signal?: AbortSignal) {
    return discovery.workspaces(await this.wire.json("listWorkspaces",
      { query: discovery.discoveryQuery(query), signal }), query.limit);
  }

  async templates(query: discovery.TemplatesQuery = {}, signal?: AbortSignal) {
    return discovery.templates(await this.wire.json("listTemplates",
      { query: discovery.discoveryQuery(query), signal }), query.limit);
  }

  async template(version: string, signal?: AbortSignal) {
    return discovery.template(await this.wire.json("getTemplate", { path: { version }, signal }), version);
  }

  async templateBuilds(query: discovery.TemplateBuildsQuery = {}, signal?: AbortSignal) {
    return discovery.builds(await this.wire.json("listTemplateBuilds",
      { query: discovery.discoveryQuery(query), signal }), query.limit);
  }

  async templateBuildLogs(id: string, query: discovery.PageQuery = {}, signal?: AbortSignal) {
    return discovery.logs(await this.wire.json("listTemplateBuildLogs",
      { path: { id }, query: discovery.discoveryQuery(query), signal }), query.limit);
  }

  async templateTags(version: string, query: discovery.TemplateTagsQuery = {}, signal?: AbortSignal) {
    return discovery.tags(await this.wire.json("listTemplateTags",
      { path: { version }, query: discovery.discoveryQuery(query), signal }), query.limit);
  }

  async inventory(query: InventoryQuery = {}, signal?: AbortSignal) {
    if (query.cursor !== undefined && query.offset !== undefined) throw new TypeError("Use either cursor or offset");
    if ((query.sort !== undefined && !["createdAt", "expiresAt"].includes(query.sort)) ||
        (query.order !== undefined && !["asc", "desc"].includes(query.order)) ||
        (query.sandboxId !== undefined && !/^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/.test(query.sandboxId))) {
      throw new TypeError("Invalid inventory filter");
    }
    const page = consolePage<InventoryItem>(await this.wire.json("queryAgentSandboxes",
      { query: inventoryQuery(query), signal }), "sandboxId");
    if (query.suggest !== undefined && (page.items.length || page.hasMore || !Array.isArray(page.suggestions)
        || page.suggestions.length > 10 || !page.suggestions.every(v => typeof v === "string" && v.includes("=")
          && validLabelPair([v.slice(0,v.indexOf("=")), v.slice(v.indexOf("=")+1)]))))
      throw new SandboxError("INVALID_REPLY");
    return page;
  }

  async executions(id: string, query: ExecutionQuery = {}, signal?: AbortSignal) {
    return diagnosticPage(await this.wire.json("listAgentSandboxExecutions",
      { path: { id }, query: diagnosticQuery(query), signal }), "executionId", query);
  }

  async lifecycle(id: string, query: LifecycleQuery = {}, signal?: AbortSignal) {
    return diagnosticPage(await this.wire.json("listAgentSandboxLifecycle",
      { path: { id }, query: diagnosticQuery(query), signal }), "kind", query);
  }

  async logs(id: string, query: LogQuery = {}, signal?: AbortSignal) {
    return diagnosticPage(await this.wire.json("listAgentSandboxLogs",
      { path: { id }, query: diagnosticQuery(query), signal }), "level", query);
  }

  async network(id: string, signal?: AbortSignal): Promise<NetworkPolicy> {
    const doc = await this.wire.json("getAgentSandboxNetwork", {
      path: { id }, headers: { Prefer: 'include="operations"', "X-Console-Facts": "v1" }, signal });
    for (const k of ["asOf", "controlledRead", "preview"]) stringField(doc, k);
    if (doc.facts !== undefined) discovery.networkFacts(doc.facts);
    return doc as NetworkPolicy;
  }

  async metrics(id: string, query: MetricsQuery = {}, signal?: AbortSignal) {
    const doc = await this.wire.json("listAgentSandboxMetrics", { path: { id }, query: encodeQuery(query), signal });
    if (![15, 60, 300].includes(Number(doc.step))) throw new SandboxError("INVALID_REPLY");
    return { ...consolePage<MetricSample>(doc, "quality"), step: Number(doc.step) };
  }

  async latestMetrics(ids: readonly string[], signal?: AbortSignal) {
    const remaining = new Set(ids);
    if (!ids.length || ids.length > 50 || remaining.size !== ids.length ||
        ids.some(id => !/^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/.test(id))) {
      throw new TypeError("Expected 1 to 50 distinct sandbox IDs");
    }
    const page = consolePage<MetricSample & { sandboxId: string }>(await this.wire.json("getLatestSandboxMetrics",
      { query: { ids: ids.join(",") }, signal }), "quality");
    for (const row of page.items) if (!remaining.delete(row.sandboxId)) throw new SandboxError("INVALID_REPLY");
    return page;
  }

  async concurrency(signal?: AbortSignal): Promise<ProjectConcurrency> {
    const doc = await this.wire.json("getProjectConcurrency", { signal });
    stringField(doc, "asOf");
    stringField(doc, "project");
    if (!Array.isArray(doc.items) || !Array.isArray(doc.limits) ||
        doc.coverage != null && (typeof doc.coverage !== "number" || doc.coverage < 0 || doc.coverage > 1)) {
      throw new SandboxError("INVALID_REPLY");
    }
    return doc as ProjectConcurrency;
  }

  async importSource(id: string, repository: string, commit: string, key: string, signal?: AbortSignal) {
    if (!/^[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}$/.test(repository) || !/^[a-f0-9]{40}([a-f0-9]{24})?$/.test(commit)) {
      throw new SandboxError("INVALID_ARGUMENT");
    }
    const doc = await this.wire.json("importSource", { path: { id }, body: { repository, commit }, key, signal });
    const sha256 = stringField(doc, "sha256");
    if (doc.sandboxId !== id || doc.repository !== repository || doc.commit !== commit || !/^[a-f0-9]{64}$/.test(sha256)) {
      throw new SandboxError("INVALID_REPLY");
    }
    return { sandboxId: id, repository, commit, sha256 };
  }

  async developer(id: string, frame: DeveloperCommand, key: string, signal?: AbortSignal): Promise<DeveloperResult> {
    const body = frame.action === "input" ? { ...frame, input: Buffer.from(frame.input).toString("base64") } : frame;
    const doc = await this.wire.json("developerSession", { path: { id }, body, key, signal });
    const cursor = frame.action === "poll" ? frame.after ?? 0 : 0;
    if (typeof doc.executionId !== "string" || !doc.executionId || ("executionId" in frame && doc.executionId !== frame.executionId)
        || !["Running", "Exited", "Cancelled", "TimedOut", "Unknown"].includes(stringField(doc, "state"))
        || !Number.isSafeInteger(doc.sequence) || !Array.isArray(doc.events) || doc.events.length > 16
        || doc.events.some((e, i) => frame.action !== "poll" || e?.cursor !== cursor + i + 1)) {
      throw new SandboxError("INVALID_REPLY");
    }
    return doc as DeveloperResult;
  }

  async lookupPreview(id: string, executionId: string, seconds: number, key: string, signal?: AbortSignal) {
    if (!Number.isInteger(seconds) || seconds < 1 || seconds > 600) throw new TypeError("Expected original preview lifetime");
    return this.preview(id, { action: "lookup", executionId, port: 8080, seconds, originalKey: key }, key, signal);
  }

  async preview(id: string, body: PreviewCommand, key: string, signal?: AbortSignal): Promise<PreviewReceipt> {
    const doc = await this.wire.json("developerPreview", { path: { id }, body, key, signal });
    let url: URL;
    try { url = new URL(stringField(doc, "url")); } catch { throw new SandboxError("INVALID_REPLY"); }
    if (body.action === "lookup") {
      for (const field of ["observedAt","expiresAt"]) {
        const value = stringField(doc, field);
        if (!/^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d{1,9})?(Z|[+-]\d\d:\d\d)$/.test(value)
          || !Number.isFinite(Date.parse(value))) throw new SandboxError("INVALID_REPLY");
      }
    }
    if (typeof doc.closed !== "boolean" || doc.executionId !== body.executionId || ("previewId" in body && doc.previewId !== body.previewId)
        || url.protocol !== "https:" || url.username || url.password || url.pathname !== "/" || url.hash || url.search
        || !url.hostname.startsWith(stringField(doc, "previewId") + ".")) throw new SandboxError("INVALID_REPLY");
    return doc as PreviewReceipt;
  }

  async governancePage(query: GovernanceQuery, key: string, signal?: AbortSignal): Promise<GovernancePage> {
    const doc = await this.wire.json("queryGovernance", { body: { ...query, csv: false }, key, signal });
    if (!Array.isArray(doc.rows) || typeof doc.count !== "number" || !Number.isSafeInteger(doc.count) ||
        doc.count < 0 || doc.precision !== 6 || doc.rounding !== "half-away-from-zero" ||
        !stringField(doc, "snapshot") || (query.snapshot !== undefined && doc.snapshot !== query.snapshot) ||
        doc.rows.length !== Math.min(query.limit, Math.max(0, doc.count - query.offset)))
      throw new SandboxError("INVALID_REPLY");
    return doc as GovernancePage;
  }

  async governance(query: GovernanceQuery, key: string, signal?: AbortSignal): Promise<GovernancePage> {
    if (!Number.isSafeInteger(query.limit) || query.limit < 1 || query.limit > 100) throw new RangeError("page size");
    const first = await this.governancePage({ ...query, offset: 0 }, key, signal);
    while (first.rows.length < first.count) {
      const next = await this.governancePage({ ...query, snapshot: first.snapshot, offset: first.rows.length }, key, signal);
      if (next.hash !== first.hash || next.count !== first.count || next.quota !== first.quota ||
          JSON.stringify(next.totals) !== JSON.stringify(first.totals) ||
          JSON.stringify(next.columns) !== JSON.stringify(first.columns)) throw new SandboxError("INVALID_REPLY");
      first.rows.push(...next.rows);
    }
    const hash = createHash("sha256");
    const sums = new Map<string, bigint>();
    first.rows.sort((a,b) => Buffer.compare(Buffer.from(a), Buffer.from(b)));
    for (const row of first.rows) {
      hash.update(row + "\n");
      const f: unknown = JSON.parse(row);
      if (!Array.isArray(f) || f.length !== 22 || typeof f[19] !== "string") throw new SandboxError("INVALID_REPLY");
      if (f[19]) {
        if (!/^-?[0-9]+\.[0-9]{6}$/.test(f[19])) throw new SandboxError("INVALID_REPLY");
        sums.set(f[17], (sums.get(f[17]) ?? 0n) + BigInt(f[19].replace(".", "")));
      }
    }
    if (first.hash !== hash.digest("hex") || Object.keys(first.totals).length !== sums.size)
      throw new SandboxError("INVALID_REPLY");
    for (const [currency, n] of sums) {
      const digits = (n < 0n ? -n : n).toString().padStart(7, "0");
      if ((n < 0n ? "-" : "") + digits.slice(0,-6) + "." + digits.slice(-6) !== first.totals[currency])
        throw new SandboxError("INVALID_REPLY");
    }
    signal?.throwIfAborted();
    return first;
  }

  async submitWorkspace(intent: WorkspaceIntent, key: string, signal?: AbortSignal): Promise<WorkspaceOperation> {
    if ("displayName" in intent && (intent.action !== "create" || typeof intent.displayName !== "string")) {
      throw new TypeError("displayName is a string accepted only on create");
    }
    const doc = await this.wire.json("submitWorkspace", { body: intent, key, signal });
    try { return workspaceOperation(doc, key); } catch { throw new UnknownOutcome(key); }
  }

  async workspaceOperation(key: string, signal?: AbortSignal): Promise<WorkspaceOperation> {
    return workspaceOperation(await this.wire.json("getWorkspaceOperation", { path: { key }, signal }), key);
  }

  async workspace(id: string, signal?: AbortSignal) {
    const doc = await this.wire.json("getWorkspace", { path: { id }, headers: { "X-Console-Facts": "v1" }, signal });
    if (doc.workspaceId !== id || !Array.isArray(doc.versions) || typeof doc.lease !== "number" ||
        typeof doc.phase !== "string" || !discovery.validContinuity(doc) ||
        !doc.versions.every(v => v && typeof v.versionId === "string" &&
          (v.recovery === undefined || (v.recovery && typeof v.recovery === "object" &&
            !Array.isArray(v.recovery) && Object.values(v.recovery).every(reason => typeof reason === "string" && reason.length))) &&
          (v.sourceLease == null || (Number.isSafeInteger(v.sourceLease) && v.sourceLease >= 0)))) {
      throw new SandboxError("INVALID_REPLY");
    }
    return doc as discovery.WorkspaceView;
  }

  async submitRead(id: string, operation: string, date: string, key: string, signal?: AbortSignal): Promise<RegisteredRead> {
    if (!/^[a-z][a-z0-9-]{0,47}$/.test(operation) || !/^20[0-9]{2}-[0-9]{2}-[0-9]{2}$/.test(date)) {
      throw new TypeError("Invalid registered read");
    }
    const day = new Date(date);
    if (!Number.isFinite(day.getTime()) || day.toISOString().slice(0, 10) !== date) {
      throw new TypeError("Invalid registered read");
    }
    const doc = await this.wire.json("submitAgentSandboxRead", { path: { id }, key, body: { operation, date }, signal });
    try { return registeredRead(doc); } catch { throw new UnknownOutcome(key); }
  }

  async readStatus(id: string, key: string, signal?: AbortSignal): Promise<RegisteredRead> {
    return registeredRead(await this.wire.json("getAgentSandboxRead", { path: { id, key }, signal }));
  }

  create(templateVersion: string, key: string, options: { reference?: string; ttlSeconds?: number } = {}, signal?: AbortSignal) {
    return this.wire.json("createAgentSandbox", { key, body: { ...options, templateVersion }, signal });
  }

  list(query: Record<string, string> = {}, signal?: AbortSignal) {
    return this.wire.json("listAgentSandboxes", { query, signal });
  }

  get(id: string, signal?: AbortSignal) {
    return this.wire.json("getAgentSandbox", { path: { id }, signal });
  }

  connect(id: string, signal?: AbortSignal) {
    return this.wire.json("connectAgentSandbox", { path: { id }, signal });
  }

  waitReady(id: string, signal: AbortSignal) {
    return this.poll(async () => {
      try {
        return await this.connect(id, signal);
      } catch (error) {
        if (error instanceof SandboxError && error.status === 503 && error.code === "GUEST_UNAVAILABLE") {
          return { ready: false };
        }
        throw error;
      }
    }, reply => {
      if (reply.ready === true && reply.protocolVersion !== 2) throw new SandboxError("UNSUPPORTED_VERSION");
      return reply.ready === true;
    }, signal);
  }

  async readFile(id: string, name: string, signal?: AbortSignal) {
    const response = await this.wire.send("readAgentSandboxFile", { path: { id, name }, accept: "application/octet-stream", signal });
    const data = await readBounded(response, 8 << 20);
    if (digest(data) !== response.headers.get("X-Content-SHA256")) throw new SandboxError("INTEGRITY");
    return data;
  }

  async createFile(id: string, name: string, data: Uint8Array, key: string, generation: number,
                   signal: AbortSignal = AbortSignal.timeout(165000)) {
    if (!Number.isSafeInteger(generation) || generation < 1 || !(data instanceof Uint8Array) || data.length > 65536) {
      throw new RangeError("Expected a positive generation and up to 65536 bytes");
    }
    const content = Buffer.from(data);
    const { editor } = await this.directory(id, {}, signal);
    if (editor?.protocol !== 1 || editor.createOnly !== true || editor.sandboxId !== id) throw new SandboxError("EDITOR_UNSUPPORTED", 501);
    if (editor.generation !== generation) throw new SandboxError("STALE_GENERATION", 409);
    const reply = await this.wire.json("writeAgentSandboxFile", {
      path: { id, name }, key, body: { content: content.toString("base64"), createAtGeneration: generation }, signal,
    });
    const sha256 = digest(content);
    if (reply.sha256 !== sha256) throw new SandboxError("INTEGRITY");
    return sha256;
  }

  async writeFile(id: string, name: string, data: Uint8Array, key: string, signal?: AbortSignal) {
    if (data.length > 8 << 20) throw new RangeError("Workspace file exceeds 8 MiB");
    const sha256 = digest(data);
    const reply = await this.wire.json("writeAgentSandboxFile", {
      path: { id, name }, key, body: { content: Buffer.from(data).toString("base64") }, signal,
    });
    if (reply.sha256 !== sha256) throw new SandboxError("INTEGRITY");
    return sha256;
  }

  startExecution(id: string, argv: string[], key: string, signal?: AbortSignal) {
    return this.wire.json("executeAgentSandboxCommand", { path: { id }, key, body: { argv }, signal });
  }

  execution(id: string, eid: string, signal?: AbortSignal) {
    return this.wire.json("getAgentSandboxExecution", { path: { id, eid }, signal });
  }

  cancelExecution(id: string, eid: string, key: string, signal?: AbortSignal) {
    return this.wire.json("cancelAgentSandboxExecution", { path: { id, eid }, key, signal });
  }

  async *events(id: string, eid: string, after = 0, signal?: AbortSignal): AsyncGenerator<SandboxEvent> {
    if (!Number.isSafeInteger(after) || after < 0) throw new RangeError("Invalid event cursor");
    const response = await this.wire.send("subscribeAgentSandboxExecution", {
      path: { id, eid }, headers: { "Last-Event-ID": String(after) }, accept: "text/event-stream", signal,
    });
    const reader = response.body?.getReader();
    if (!reader) throw new SandboxError("EVENTS_INTERRUPTED");
    const decoder = new TextDecoder("utf-8", { fatal: true });
    let pending = "";
    let fields = new Map<string, string>();
    try {
      while (true) {
        const { done, value } = await reader.read();
        if (done) throw new SandboxError("EVENTS_INTERRUPTED");
        pending += decoder.decode(value, { stream: true });
        for (let lineEnd = pending.indexOf("\n"); lineEnd >= 0; lineEnd = pending.indexOf("\n")) {
          const line = pending.slice(0, lineEnd).replace(/\r$/, "");
          pending = pending.slice(lineEnd + 1);
          if (line.length > 128 << 10) throw new SandboxError("LIMIT");
          if (line === "" && fields.size > 0) {
            const kind = fields.get("event");
            const data = fields.get("data") ?? "";
            if (fields.size === 2 && kind === "end" && data === "{}") return;
            const event = asDocument(JSON.parse(data));
            if (fields.get("id") !== String(after + 1) || event.cursor !== after + 1 || event.type !== kind
              || !["stdout", "stderr", "truncated", "exit"].includes(kind ?? "")) throw new SandboxError("CURSOR_GAP");
            yield event as SandboxEvent;
            after += 1;
            fields = new Map();
          }
          const match = /^(id|event|data): ?(.*)$/.exec(line);
          if (match?.[1] !== undefined && match[2] !== undefined) {
            if (fields.has(match[1])) throw new SandboxError("INVALID_REPLY");
            fields.set(match[1], match[2]);
          }
        }
        if (pending.length > 128 << 10) throw new SandboxError("LIMIT");
      }
    } catch (error) {
      if (signal?.aborted) throw new SandboxError("LOCAL_ABORT");
      if (error instanceof SyntaxError) throw new SandboxError("INVALID_REPLY");
      throw error;
    } finally {
      await reader.cancel().catch(() => {});
      reader.releaseLock();
    }
  }

  async openPython(id: string, key: string, signal: AbortSignal) {
    const started = await this.wire.json("openAgentSandboxPythonSession", { path: { id }, key, signal });
    const result = await this.finishExecution(id, started, signal);
    const execution = stringField(result, "executionId");
    if (result.state === "Unknown") throw new UnknownOutcome(key, undefined, execution);
    if (result.state !== "Exited" || result.exitCode !== 0) throw new SandboxError("PYTHON_START_FAILED", undefined, execution);
    return execution;
  }

  async evaluatePython(id: string, sid: string, source: string, key: string, signal: AbortSignal) {
    if (!source || source.includes("\0") || Buffer.byteLength(source) > 8192) throw new RangeError("Expected 1 to 8192 UTF-8 source bytes");
    return this.finishExecution(id, await this.wire.json("evaluateAgentSandboxPythonSession", {
      path: { id, sid }, key, body: { source }, signal,
    }), signal);
  }

  async closePython(id: string, sid: string, key: string, signal: AbortSignal) {
    return this.finishExecution(id, await this.wire.json("closeAgentSandboxPythonSession", { path: { id, sid }, key, signal }), signal);
  }

  transfer(id: string, direction: "upload" | "download", tid: string, body: TenantDocument, signal?: AbortSignal) {
    return this.wire.json("operateAgentSandboxFileTransfer", { path: { id, direction, tid }, key: tid, body, signal });
  }

  beginUpload(id: string, tid: string, files: TransferFile[], signal?: AbortSignal) {
    return this.transfer(id, "upload", tid, { action: "begin", files }, signal);
  }

  async uploadFromConfirmedOffset(id: string, tid: string, file: number, data: Uint8Array, signal?: AbortSignal) {
    const status = await this.transfer(id, "upload", tid, { action: "status" }, signal);
    const item = asDocument(Array.isArray(status.files) ? status.files[file] : undefined);
    const offset = item.confirmedOffset;
    const limits = asDocument(status.limits);
    const chunkSize = limits.chunkBytes;
    if (typeof offset !== "number" || !Number.isSafeInteger(offset) || offset < 0 || offset > data.length
      || typeof chunkSize !== "number" || !Number.isSafeInteger(chunkSize) || chunkSize < 1 || chunkSize > 256 << 10
      || item.length !== data.length || item.sha256 !== digest(data)) throw new SandboxError("INTEGRITY");
    for (let cursor = offset; cursor < data.length; cursor += chunkSize) {
      const chunk = data.subarray(cursor, cursor + chunkSize);
      const receipt = await this.transfer(id, "upload", tid, {
        action: "chunk", file, offset: cursor, content: Buffer.from(chunk).toString("base64"), sha256: digest(chunk),
      }, signal);
      if (receipt.confirmedOffset !== cursor + chunk.length) throw new SandboxError("INTEGRITY");
    }
    return this.transfer(id, "upload", tid, { action: "commit", file }, signal);
  }

  publishArtifact(id: string, artifact: Artifact, key: string, signal?: AbortSignal) {
    return this.wire.json("publishAgentSandboxArtifact", { path: { id }, body: artifact, key, signal });
  }

  artifact(id: string, aid: string, signal?: AbortSignal) {
    return this.wire.json("getAgentSandboxArtifact", { path: { id, aid }, signal });
  }

  changeArtifactAccess(id: string, aid: string, body: { action: "grant" | "revoke"; recipient: string; permission?: "metadata" | "content" }, signal?: AbortSignal) {
    return this.wire.json("changeAgentSandboxArtifactAccess", { path: { id, aid }, body, signal });
  }

  async downloadArtifact(id: string, aid: string, target: string, expectedSHA256: string, signal?: AbortSignal) {
    if (!/^[a-f0-9]{64}$/.test(expectedSHA256)) throw new TypeError("Expected a published SHA-256 digest");
    const destination = resolve(target);
    const directory = await mkdtemp(join(dirname(destination), ".zsandbox-download-"));
    const staging = join(directory, "artifact");
    try {
      const response = await this.wire.send("downloadAgentSandboxArtifact", {
        path: { id, aid }, accept: "application/octet-stream", signal,
      });
      if (!response.body || response.headers.get("X-Content-SHA256") !== expectedSHA256) {
        await response.body?.cancel().catch(() => {});
        throw new SandboxError("INTEGRITY");
      }
      const hash = createHash("sha256");
      let bytes = 0;
      const verify = new Transform({
        transform(chunk: Buffer, _encoding, done) {
          bytes += chunk.length;
          if (bytes > 16 << 20) return done(new SandboxError("LIMIT"));
          hash.update(chunk);
          done(null, chunk);
        },
      });
      await pipeline(Readable.from(responseChunks(response.body)), verify, createWriteStream(staging, { flags: "wx", mode: 0o600 }), { signal });
      if (hash.digest("hex") !== expectedSHA256) throw new SandboxError("INTEGRITY");
      if (signal?.aborted) throw new SandboxError("LOCAL_ABORT");
      await link(staging, destination);
    } catch (error) {
      if (signal?.aborted) throw new SandboxError("LOCAL_ABORT");
      throw error;
    } finally {
      await rm(directory, { recursive: true, force: true });
    }
  }

  destroy(id: string, key: string, signal?: AbortSignal) {
    return this.wire.json("destroyAgentSandbox", { path: { id }, key, signal });
  }

  waitReclaimed(id: string, signal: AbortSignal) {
    return this.poll(() => this.get(id, signal), reply => typeof reply.reclaimedAt === "string", signal);
  }

  private finishExecution(id: string, started: TenantDocument, signal: AbortSignal) {
    const execution = stringField(started, "executionId");
    return started.state === "Running"
      ? this.poll(() => this.execution(id, execution, signal), result => result.state !== "Running", signal)
      : Promise.resolve(started);
  }

  private async poll(query: () => Promise<TenantDocument>, complete: (result: TenantDocument) => boolean, signal: Signal) {
    try {
      while (true) {
        const result = await query();
        if (complete(result)) return result;
        await setTimeout(250, undefined, { signal });
      }
    } catch (error) {
      if (signal?.aborted) throw new SandboxError("LOCAL_ABORT");
      throw error;
    }
  }
}
