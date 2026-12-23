import { consolePage, encodeQuery } from "./console.js";
import type { ConsolePage, TimeQuery } from "./console.js";
import { asDocument, SandboxError, stringField } from "./transport.js";
import type { TenantDocument } from "./transport.js";

export type PageQuery = { cursor?: string; limit?: number };
export type DirectoryQuery = PageQuery & { path?: string; checkVersion?: string; generation?: number };
export type WorkspacesQuery = PageQuery & { name?: string; templateVersion?: string; sandboxId?: string; phase?: string };
export type TemplatesQuery = PageQuery & { q?: string; capability?: string };
export type TemplateBuildsQuery = TimeQuery & { state?: string; version?: string };
export type TemplateTagsQuery = PageQuery & { tag?: string };
export type Discovery<T> = ConsolePage<T> & { hasMore: boolean };
export type DirectoryEntry = { name: string; kind: "file" | "directory"; length: number };
export type VisibleArtifact = {
  artifactId: string; sandboxId: string; executionId: string; guestGeneration: number;
  contentType: string; length: number; sha256: string; state: "Ready"; cleanupAttempts: number;
  expiresAt: string; publishedAt?: string; permission: "owner" | "metadata" | "content";
};
export type ArtifactRecipient = { applicationId: string; expiresAt: string };
const phases = ["Idle", "Binding", "Active", "Freezing", "Frozen", "Stopped", "Closing"] as const;
export type WorkspaceContinuity = {
  lifecycleKind?: string; costSource?: string; idleMode?: string; pauseReason?: string;
  memoryReason?: string; recoveryReason?: string; recoveryVersionId?: string;
  recoveryBytes?: number; recoveryExpiresAt?: string; recoveryMemoryUntilMs?: number;
  serverTime?: string; instanceExpiresAt?: string; leaseExpiresAt?: string; renewalLimitAt?: string;
  renewable?: boolean; renewalReason?: string; sourceVersionId?: string; lastSandboxId?: string; lastLease?: number;
};
export type WorkspaceView = TenantDocument & WorkspaceContinuity & {
  workspaceId: string; lease: number; phase: string; sandboxId?: string; deadlineVersion?: number;
  versions: Array<{ versionId: string; expiresAt: string; sizeBytes: number; capturedAt?: string;
    memoryBytes?: number; memoryUntilMs?: number; sourceSandboxId?: string; sourceLease?: number;
    recovery?: Partial<Record<"disk" | "memory" | "clone" | "delete", string>>;
    sourceAction?: string; sourceMode?: string; sourceParentVersionId?: string }>;
};
export type WorkspaceSummary = WorkspaceContinuity & {
  workspaceId: string; templateVersion: string; displayName?: string; phase: typeof phases[number];
  lease: number; sandboxId?: string; deadlineVersion?: number; deadlineMs?: number; activityAt?: string;
  versionCount: number; lastCapturedAt?: string;
};
const states = ["Queued", "Building", "Unconfirmed", "Failed", "Succeeded", "Approved", "Published", "Withdrawn"] as const;
export type TemplateVersion = {
  version: string; state: typeof states[number]; available: boolean; artifactDigest: string; protocol: number;
  vcpus: number; memoryMiB: number; diskBytes: number; capabilities?: string[]; publishedAt?: string;
  buildId?: string; tags?: string[];
};
export type TemplateBuild = {
  buildId: string; version?: string; state: typeof states[number]; createdAt: string; source?: string;
  commit?: string; definitionSha256?: string; reason?: string; artifactDigest?: string;
  evidenceAt?: string; canApprove?: boolean;
};
export type TemplateBuildLog = { stage: string; reason: string; at: string };
export type TemplateTag = { tag: string; version: string; previous?: string; revision: number; reason: string; at: string };

function check(valid: boolean): asserts valid {
  if (!valid) throw new SandboxError("INVALID_REPLY");
}
function timestamp(value: unknown) {
  return typeof value === "string" && /^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(\.\d+)?(Z|[+-]\d\d:\d\d)$/.test(value) &&
    Number.isFinite(Date.parse(value));
}
function integer(n: unknown, min = 0) {
  return typeof n === "number" && Number.isSafeInteger(n) && n >= min;
}
export function discoveryQuery(query: PageQuery) {
  if (query.limit !== undefined && (!integer(query.limit, 1) || query.limit > 100)) throw new TypeError("Invalid page size");
  return encodeQuery(query);
}
function page<T>(doc: TenantDocument, limit: number | undefined, field: string, validate: (item: T) => boolean) {
  const p = consolePage<T>(doc, field);
  check(timestamp(p.asOf) && typeof p.hasMore === "boolean" && p.items.length <= (limit ?? 100) && p.items.every(validate));
  return p as Discovery<T>;
}
export function directoryQuery(query: DirectoryQuery) {
  if (query.checkVersion !== undefined || query.generation !== undefined) {
    if (typeof query.checkVersion !== "string" || !/^[a-f0-9]{64}$/.test(query.checkVersion)
      || !integer(query.generation, 1) || query.limit !== undefined || query.cursor !== undefined)
      throw new TypeError("Expected version and generation without paging");
  }
  return discoveryQuery(query);
}
export function directory(doc: TenantDocument, limit?: number, checkVersion?: string) {
  const version = stringField(doc, "version");
  const { truncated } = doc;
  check(typeof truncated === "boolean");
  const raw = doc.editor === undefined ? undefined : asDocument(doc.editor);
  const editor = raw?.protocol === 1 && typeof raw.sandboxId === "string" && integer(raw.generation, 1)
    ? { protocol: 1, sandboxId: raw.sandboxId, generation: Number(raw.generation),
        createOnly: raw.createOnly === true, workingDirectory: raw.workingDirectory === true,
        requiresWorkspaceForTerminal: raw.requiresWorkspaceForTerminal === true } : undefined;
  const entries = page<DirectoryEntry>(doc, limit, "name", d =>
    /^[\w][\w.-]{0,127}$/.test(d.name) && ["file", "directory"].includes(d.kind) && integer(d.length));
  let change: "changed" | "unchanged" | "unknown" | undefined;
  if (checkVersion !== undefined) {
    const expected = checkVersion === version ? "unchanged" : "changed";
    check(!entries.items.length && !entries.hasMore && (doc.change === "unknown" ||
      (!truncated && /^[a-f0-9]{64}$/.test(version) && doc.change === expected)));
    change = doc.change === "unknown" ? "unknown" : expected;
  }
  return { ...entries, editor, version, truncated, change };
}
export function artifacts(doc: TenantDocument, limit?: number) {
  return page<VisibleArtifact>(doc, limit, "artifactId", a =>
    ["owner", "metadata", "content"].includes(a.permission) && a.state === "Ready" && !("deletedAt" in a) &&
    ["executionId", "sandboxId", "contentType"].every(k => stringField(a, k)) && timestamp(a.expiresAt) &&
    integer(a.length) && integer(a.guestGeneration, 1) && integer(a.cleanupAttempts) &&
    /^[a-f0-9]{64}$/.test(stringField(a, "sha256")));
}
export function recipients(doc: TenantDocument, limit?: number) {
  return page<ArtifactRecipient>(doc, limit, "applicationId", a => timestamp(a.expiresAt));
}
export function validContinuity(w: WorkspaceContinuity) {
  return [w.serverTime, w.instanceExpiresAt, w.leaseExpiresAt, w.renewalLimitAt].every(t => t == null || timestamp(t)) &&
    (w.renewable == null || typeof w.renewable === "boolean") &&
    (w.lastLease == null || integer(w.lastLease)) &&
    [w.renewalReason, w.sourceVersionId, w.lastSandboxId].every(s => s == null || typeof s === "string");
}
export function workspaces(doc: TenantDocument, limit?: number) {
  return page<WorkspaceSummary>(doc, limit, "workspaceId", w =>
    validContinuity(w) && phases.includes(w.phase) && integer(w.lease) && integer(w.versionCount) && !!stringField(w, "templateVersion"));
}
function validTemplate(t: TemplateVersion) {
  return states.includes(t.state) && typeof t.available === "boolean" && (!t.available || t.state === "Published") &&
    [t.protocol, t.vcpus, t.memoryMiB, t.diskBytes].every(n => integer(n, 1)) &&
    /^(sha256:)?[a-f0-9]{64}$/.test(stringField(t, "artifactDigest")) &&
    [t.tags, t.capabilities].every(v => v === undefined || Array.isArray(v) && v.every(e => typeof e === "string"));
}
export function templates(doc: TenantDocument, limit?: number) {
  return page(doc, limit, "version", validTemplate);
}
export function template(doc: TenantDocument, version: string) {
  check(doc.version === version && validTemplate(doc as TemplateVersion));
  return doc as TemplateVersion;
}
export function builds(doc: TenantDocument, limit?: number) {
  return page<TemplateBuild>(doc, limit, "buildId", b => states.includes(b.state) && timestamp(b.createdAt));
}
export function logs(doc: TenantDocument, limit?: number) {
  const { evidenceMissing, redacted } = doc;
  check(typeof evidenceMissing === "boolean" && typeof redacted === "boolean");
  return { ...page<TemplateBuildLog>(doc, limit, "stage", l => !!stringField(l, "reason") && timestamp(l.at)),
    evidenceMissing, redacted };
}
export function tags(doc: TenantDocument, limit?: number) {
  return page<TemplateTag>(doc, limit, "tag", t =>
    !!stringField(t, "reason") && integer(t.revision, 1) && timestamp(t.at) &&
    (t.version === "" ? t.reason === "remove" && !!stringField(t, "previous") : !!stringField(t, "version")));
}


export function networkFacts(raw: unknown) {
  const facts = asDocument(raw);
  check(Array.isArray(facts.unavailable) && facts.unavailable.every(x => typeof x === "string"));
  for (const key of ["inbound", "outbound"]) {
    const leg = asDocument(facts[key]);
    check(leg.direction === key && (leg.observedAt === undefined || timestamp(leg.observedAt)));
    for (const field of ["target", "source", "status"]) if (leg[field] !== undefined) stringField(leg, field);
  }
  if (facts.operations !== undefined) {
    check(Array.isArray(facts.operations));
    for (const row of facts.operations) {
      const op = asDocument(row);
      check(op.source === "application-grant" && integer(op.version, 1) && timestamp(op.expiresAt)
        && (op.observedAt === undefined || timestamp(op.observedAt))
        && (op.rateLimitedCount === undefined || integer(op.rateLimitedCount, 0))
        && (op.rateWindowSeconds === undefined || integer(op.rateWindowSeconds, 1))
        && (op.unresolved === undefined || typeof op.unresolved === "boolean"));
      if (op.reason !== undefined) stringField(op, "reason");
      for (const field of ["operation", "target", "status"]) stringField(op, field);
    }
  }
  if (facts.lastDenial !== undefined) {
    const denial = asDocument(facts.lastDenial);
    check(integer(denial.generation) && (denial.at === undefined || timestamp(denial.at)));
    stringField(denial, "reason");
    if (denial.source !== undefined) stringField(denial, "source");
  }
}
