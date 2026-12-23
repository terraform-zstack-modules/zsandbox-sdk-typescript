import { asDocument, SandboxError, stringField } from "./transport.js";
import type { TenantDocument } from "./transport.js";

export type Capabilities = {
  revision: string; serverTime: string; features: Record<string, boolean>; reasons?: Record<string, string>;
};

export type InventoryQuery = {
  labels?: ReadonlyArray<readonly [string, string]>; suggest?: string;
  sandboxId?: string; sort?: "createdAt" | "expiresAt"; order?: "asc" | "desc";
  reference?: string; templateVersion?: string; state?: string; createdFrom?: string; createdTo?: string;
  vcpus?: number; memoryMiB?: number; diskBytes?: number; labelKey?: string; labelValue?: string;
  limit?: number; offset?: number; cursor?: string;
};

export type ActionDecision = { state: "allowed" | "denied" | "unknown"; reason: string; resource?: string };

export type InventoryItem = {
  connectAction?: ActionDecision; workspaceAction?: ActionDecision; destroyAction?: ActionDecision;
  sandboxId: string; templateVersion: string; reference?: string; state: string; runtimeState: string;
  metadata?: Record<string, string>; vcpus?: number; memoryMiB?: number; diskBytes?: number;
  generation?: number; quality?: string; observedAt?: string | null; createdAt?: string;
  expiresAt?: string | null; reclaimedAt?: string | null; admissionClosedAt?: string | null;
};

export type ConsolePage<T> = {
  suggestions?: string[];
  createAction?: ActionDecision;
  watermark?: string; expired?: boolean; truncated?: boolean;
  asOf: string; items: T[]; partial?: boolean; hasMore?: boolean; nextCursor?: string;
  coverageStart?: string | null; retainedFrom?: string;
};

export type TimeQuery = { start?: string; end?: string; limit?: number; cursor?: string };
export type DiagnosticQuery = TimeQuery & { anchor?: string; direction?: "older" | "newer"; asOf?: string; generation?: number; after?: string; executionId?: string };
export type ExecutionQuery = DiagnosticQuery & { kind?: string; state?: string };
export type LifecycleQuery = DiagnosticQuery & { kind?: string };
export type LogQuery = DiagnosticQuery & { level?: string; source?: string; q?: string };
export type MetricsQuery = TimeQuery & { step?: 15 | 60 | 300 };

export type DiagnosticEvent = {
  sequence?: string;
  at: string; kind: string; generation?: number; source?: string; reason?: string; level?: string;
  late?: boolean; executionId?: string; state?: string; exitCode?: number | null;
};

export type NetworkLeg = {
  direction: string; target?: string; source?: string; status?: string; observedAt?: string;
};
export type NetworkFacts = {
  operations?: Array<{ operation: string; target: string; version: number; source: "application-grant";
    rateLimitedCount?: number; rateWindowSeconds?: number;
    status: string; expiresAt: string; observedAt?: string; unresolved?: boolean; reason?: string }>;
  inbound: NetworkLeg; outbound: NetworkLeg; unavailable: string[];
  lastDenial?: { at?: string; generation: number; reason: string; source?: string };
};
export type NetworkPolicy = {
  facts?: NetworkFacts;
  asOf: string; controlledRead: string; preview: string; controlledReadUntil?: string;
  previewUntil?: string; dns?: string; proxy?: string; domains?: string[];
};

export type MetricSample = {
  sandboxId?: string; sampledAt?: string; generation?: number; quality: string; source?: string;
  cpuPercent?: number | null; memoryBytes?: number | null; diskBytes?: number | null;
  cpuPeak?: number | null; memoryPeak?: number | null; diskPeak?: number | null;
  memoryTotalBytes?: number; diskTotalBytes?: number; valid?: number; expected?: number; cpuValid?: number;
};

export type ProjectConcurrency = {
  asOf: string; observedAt?: string; project: string; running?: number | null; unknown?: number | null;
  peak?: number | null; coverage?: number | null;
  items: { at: string; running?: number | null; unknown?: number | null }[];
  limits: { resource: string; source: string; held: number; limit: number | null; remaining: number | null }[];
};

export function encodeQuery(fields: Record<string, string | number | undefined>) {
  const result: Record<string, string> = Object.create(null);
  for (const [name, value] of Object.entries(fields)) {
    if (value !== undefined) result[name] = String(value);
  }
  return result;
}

export function validLabelPair(pair: unknown): pair is [string,string] {
  return Array.isArray(pair) && pair.length === 2 && typeof pair[0] === "string" && typeof pair[1] === "string"
    && /^[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}$/.test(pair[0]) && !/^(system|zsandbox)\./i.test(pair[0])
    && Buffer.byteLength(pair[1]) <= 256 && !/[\x00-\x1f\x7f-\x9f]/.test(pair[1]);
}

export function inventoryQuery(query: InventoryQuery) {
  const { labels, ...rest } = query;
  if (labels !== undefined && (!Array.isArray(labels) || !labels.length)) throw new TypeError("Expected label pairs");
  const pairs = [...(labels ?? [])];
  if (query.labelKey !== undefined || query.labelValue !== undefined) pairs.push([query.labelKey!, query.labelValue!]);
  if (pairs.length > 5 || !pairs.every(validLabelPair) || new Set(pairs.map(p => p[0])).size !== pairs.length)
    throw new TypeError("Invalid inventory labels");
  const encoded = encodeQuery(rest);
  if (labels !== undefined) {
    encoded.labels = JSON.stringify(labels);
    if (Buffer.byteLength(encoded.labels) > 2048) throw new TypeError("Inventory labels too long");
  }
  if (query.suggest !== undefined && (typeof query.suggest !== "string" || !query.suggest ||
      /[\x00-\x1f\x7f-\x9f]/.test(query.suggest) || Buffer.byteLength(query.suggest) > 128 || Object.keys(encoded).length !== 1))
    throw new TypeError("Use only a label prefix for suggestions");
  return encoded;
}

function pinnedTime(value: unknown) {
  if (typeof value !== "string" || !/^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d(?:\.\d{1,9})?(?:Z|[+-]\d\d:\d\d)$/.test(value)
      || !Number.isFinite(Date.parse(value))) return undefined;
  const subsecond = (value.match(/\.(\d+)/)?.[1] ?? "").padEnd(9, "0");
  return Math.floor(Date.parse(value) / 1000) + ":" + subsecond;
}

export function diagnosticPage(doc: TenantDocument, field: string, query: DiagnosticQuery) {
  const page = consolePage<DiagnosticEvent>(doc, field, query.after);
  if ((query.anchor !== undefined && query.cursor === undefined && page.items[0]?.sequence !== query.anchor) ||
      (query.asOf !== undefined && pinnedTime(query.asOf) !== pinnedTime(page.asOf)))
    throw new SandboxError("INVALID_REPLY");
  return page;
}

export function diagnosticQuery(query: DiagnosticQuery) {
  const { anchor, direction, asOf } = query;
  if ((anchor !== undefined || direction !== undefined) && (typeof anchor !== "string" ||
      !/^[1-9]\d{0,18}$/.test(anchor) || BigInt(anchor) > 9223372036854775807n ||
      (direction !== "older" && direction !== "newer") || query.after !== undefined))
    throw new TypeError("Invalid diagnostic anchor");
  if (asOf !== undefined && (!pinnedTime(asOf) || query.after !== undefined))
    throw new TypeError("Invalid diagnostic time");
  if ((query.after !== undefined && (query.cursor !== undefined || typeof query.after !== "string" || !query.after)) ||
      (query.executionId !== undefined && !/^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/.test(query.executionId)) ||
      (query.generation !== undefined && (!Number.isSafeInteger(query.generation) || query.generation < 0))) {
    throw new TypeError("Invalid diagnostic query");
  }
  return encodeQuery(query);
}

export function consolePage<T>(doc: TenantDocument, rowField: string, after?: string): ConsolePage<T> {
  stringField(doc, "asOf");
  if (!Array.isArray(doc.items) ||
      doc.partial !== undefined && typeof doc.partial !== "boolean" ||
      doc.nextCursor !== undefined && typeof doc.nextCursor !== "string" ||
      doc.hasMore !== undefined && typeof doc.hasMore !== "boolean" ||
      doc.watermark !== undefined && typeof doc.watermark !== "string" ||
      doc.expired !== undefined && typeof doc.expired !== "boolean" ||
      doc.truncated !== undefined && typeof doc.truncated !== "boolean" ||
      (after === undefined ? (doc.hasMore ?? false) !== Boolean(doc.nextCursor)
                           : Boolean(doc.nextCursor) || !doc.watermark)) throw new SandboxError("INVALID_REPLY");
  for (const item of doc.items) stringField(asDocument(item), rowField);
  return doc as ConsolePage<T>;
}
