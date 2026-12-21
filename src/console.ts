import { asDocument, SandboxError, stringField } from "./transport.js";
import type { TenantDocument } from "./transport.js";

export type Capabilities = {
  revision: string; serverTime: string; features: Record<string, boolean>; reasons?: Record<string, string>;
};

export type InventoryQuery = {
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
  createAction?: ActionDecision;
  watermark?: string; expired?: boolean; truncated?: boolean;
  asOf: string; items: T[]; partial?: boolean; hasMore?: boolean; nextCursor?: string;
  coverageStart?: string | null; retainedFrom?: string;
};

export type TimeQuery = { start?: string; end?: string; limit?: number; cursor?: string };
export type DiagnosticQuery = TimeQuery & { generation?: number; after?: string; executionId?: string };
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
    status: string; expiresAt: string; observedAt?: string; unresolved?: boolean }>;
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

export function diagnosticQuery(query: DiagnosticQuery) {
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
