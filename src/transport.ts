import { Buffer } from "node:buffer";
import { operations } from "./wire.js";

export type TenantDocument = Record<string, unknown>;
export type Operation = keyof typeof operations;
export type Credentials = () => string | Promise<string>;

type Input = {
  path?: Record<string, string>;
  headers?: Record<string, string>;
  query?: Record<string, string>;
  key?: string;
  accept?: string;
  body?: TenantDocument;
  signal?: AbortSignal;
};

// A service rejection is distinct from a successful operation state.
// Callers decide whether to submit a new recovery intent.
export const sandboxErrorCodes = {
  diskRequired: "DISK_REQUIRED",
  templateUnavailable: "TEMPLATE_UNAVAILABLE",
  directoryUnsupported: "DIRECTORY_UNSUPPORTED",
  workspaceFenced: "WORKSPACE_FENCED",
  workspaceConflict: "WORKSPACE_CONFLICT",
} as const;

export class SandboxError extends Error {
  constructor(readonly code: string, readonly status?: number, readonly executionId?: string) {
    super(code);
    this.name = "SandboxError";
  }

  /** Advice only. Never change the key or replay an uncertain write. */
  recovery(write: boolean): "stop" | "not_created" | "check_original" | "retry_read" {
    if (this.status === 401 || this.status === 403 || this.status === 501) return "stop";
    if (this.status === 404 && this.code === "PREVIEW_NOT_CREATED") return "not_created";
    if (this.status === 409 && this.code === "PREVIEW_UNCONFIRMED") return "check_original";
    if (this.status === 408 || this.status === 429 || (this.status ?? 0) >= 500 ||
        ["OUTCOME_UNKNOWN", "LOCAL_ABORT", "UNAVAILABLE", "INVALID_REPLY"].includes(this.code)) {
      return write ? "check_original" : "retry_read";
    }
    return "stop";
  }
}

export class UnknownOutcome extends SandboxError {
  constructor(readonly requestKey: string | undefined, status?: number, executionId?: string) {
    super("OUTCOME_UNKNOWN", status, executionId);
    this.name = "UnknownOutcome";
  }
}

export function asDocument(value: unknown): TenantDocument {
  if (typeof value !== "object" || value === null || Array.isArray(value)) throw new SandboxError("INVALID_REPLY");
  return value as TenantDocument;
}

export function stringField(doc: TenantDocument, key: string): string {
  const value = doc[key];
  if (typeof value !== "string" || !value) throw new SandboxError("INVALID_REPLY");
  return value;
}

export async function readBounded(response: Response, maximum: number): Promise<Buffer> {
  if (!response.body) return Buffer.alloc(0);
  const chunks: Uint8Array[] = [];
  let count = 0;
  for await (const value of responseChunks(response.body)) {
    count += value.length;
    if (count > maximum) throw new SandboxError("LIMIT");
    chunks.push(value);
  }
  return Buffer.concat(chunks, count);
}

export async function* responseChunks(body: ReadableStream<Uint8Array>) {
  const reader = body.getReader();
  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) return;
      yield value;
    }
  } finally {
    await reader.cancel().catch(() => {});
    reader.releaseLock();
  }
}

export class TenantTransport {
  private readonly origin: URL;
  constructor(endpoint: string, private readonly credentials: Credentials) {
    const origin = new URL(endpoint);
    const loopback = ["127.0.0.1", "[::1]", "localhost"].includes(origin.hostname);
    if (origin.protocol !== "https:" && (origin.protocol !== "http:" || !loopback)
      || origin.username || origin.password || origin.pathname !== "/" || origin.search || origin.hash) {
      throw new TypeError("Use an HTTPS tenant origin or a loopback test origin");
    }
    this.origin = origin;
  }

  async json(operation: Operation, input: Input = {}): Promise<TenantDocument> {
    const response = await this.send(operation, input);
    if (response.status === 204) return {};
    try {
      return asDocument(JSON.parse((await readBounded(response, 12 << 20)).toString("utf8")));
    } catch (error) {
      if (input.signal?.aborted) throw new SandboxError("LOCAL_ABORT");
      if (operations[operation].method !== "GET") {
        throw new UnknownOutcome(input.key, response.status, this.executionId(response, operation));
      }
      throw error instanceof SandboxError ? error : new SandboxError("INVALID_REPLY", response.status);
    }
  }

  async send(operation: Operation, input: Input = {}): Promise<Response> {
    const wire = operations[operation];
    if (!wire) throw new TypeError("Unknown tenant operation");
    const pathname = wire.path.replace(/\{(\w+)\}/g, (_, field: string) => {
      const value = input.path?.[field];
      if (!value || !value.split("/").every(segment => /^[\w][\w.-]{0,127}$/.test(segment)) || field !== "name" && value.includes("/")) {
        throw new TypeError("Invalid tenant resource path");
      }
      return value.split("/").map(encodeURIComponent).join("/");
    });
    const url = new URL(pathname, this.origin);
    for (const [name, value] of Object.entries(input.query ?? {})) {
      if (!(wire.query as readonly string[]).includes(name)) throw new TypeError("Invalid tenant query parameter");
      url.searchParams.set(name, value);
    }
    const headers = new Headers({ Accept: input.accept ?? "application/json" });
    if ((wire.headers as readonly string[]).includes("Idempotency-Key")) {
      if (!input.key || !/^[\w][\w.-]{0,127}$/.test(input.key)) throw new TypeError("Supply the original request key");
      headers.set("Idempotency-Key", input.key);
    }
    for (const [name, value] of Object.entries(input.headers ?? {})) {
      if (!(wire.headers as readonly string[]).includes(name)) throw new TypeError("Invalid tenant header");
      headers.set(name, value);
    }
    if (input.body !== undefined) headers.set("Content-Type", "application/json");
    if (input.signal?.aborted) throw new SandboxError("LOCAL_ABORT");
    const token = await this.credentials();
    if (!token || !/^[!-~]+$/.test(token)) throw new SandboxError("UNAUTHENTICATED");
    headers.set("Authorization", "Bearer " + token);
    let response: Response;
    try {
      response = await fetch(url, {
        method: wire.method, headers, redirect: "manual", signal: input.signal, cache: "no-store",
        body: input.body === undefined ? undefined : JSON.stringify(input.body),
      });
    } catch {
      if (input.signal?.aborted) throw new SandboxError("LOCAL_ABORT");
      throw wire.method === "GET" ? new SandboxError("UNAVAILABLE") : new UnknownOutcome(input.key);
    }
    if ((wire.statuses as readonly number[]).includes(response.status)) return response;
    const id = this.executionId(response, operation);
    const status = response.status;
    let reason = "REJECTED";
    try {
      const body = asDocument(JSON.parse((await readBounded(response, 8 << 10)).toString("utf8")));
      if (typeof body.error === "string" && /^[A-Z][A-Z0-9_]{0,39}$/.test(body.error)) reason = body.error;
    } catch {
      if (input.signal?.aborted) throw new SandboxError("LOCAL_ABORT");
    }
    const previewAction = operation === "developerPreview" ? input.body?.action : undefined;
    if ((reason === "PREVIEW_NOT_CREATED" && (status !== 404 || !["lookup","open"].includes(String(previewAction))))
        || (reason === "PREVIEW_UNCONFIRMED" && (status !== 409 || previewAction !== "lookup"))) {
      reason = "REJECTED";
    }
    if (operation === "submitAgentSandboxRead" || operation === "getAgentSandboxRead") {
      if (input.key && (status >= 500 || status === 408)) throw new UnknownOutcome(input.key, status);
      throw new SandboxError(status === 403 || status === 401 ? "FORBIDDEN" : status === 409 ? "CONFLICT" : "REJECTED", status);
    }
    if (status === 501 && ["importSource", "developerSession", "developerPreview"].includes(operation)) {
      throw new SandboxError("DEVELOPMENT_UNSUPPORTED", status, id);
    }
    if (operation === "writeAgentSandboxFile" && status === 501 && reason === "EDITOR_UNSUPPORTED") {
      throw new SandboxError(reason, status);
    }
    if (reason === "OUTCOME_UNKNOWN" || wire.method !== "GET" && status >= 500) {
      throw new UnknownOutcome(input.key, status, id);
    }
    if (status === 401 || status === 403) throw new SandboxError("FORBIDDEN", status, id);
    throw new SandboxError(status === 409 && reason === "REJECTED" ? "CONFLICT" : reason, status, id);
  }

  private executionId(response: Response, operation: Operation): string | undefined {
    if (operation === "submitAgentSandboxRead" || operation === "getAgentSandboxRead") return undefined;
    const id = response.headers.get("X-Execution-ID");
    return id && /^[\w][\w.-]{0,127}$/.test(id) ? id : undefined;
  }
}
