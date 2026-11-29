/**
 * Typed REST client for the Movexa API.
 *
 * This wraps the documented Phase 1 REST contract (see repo root
 * docs/ARCHITECTURE.md "Surfaces" + docs/ROADMAP.md Phase 1). The live
 * backend (`internal/api`) may not be running wherever this client is used —
 * that's fine, this file is a hand-written client against the *documented*
 * shape, not generated from a live OpenAPI spec (none exists yet).
 *
 * Phase 1 simplification (auth): a single static bearer token is read from
 * NEXT_PUBLIC_MOVEXA_API_TOKEN. There is no login flow, no token refresh, no
 * per-user session/RBAC (that's Phase 7 per ROADMAP.md). Because
 * NEXT_PUBLIC_* env vars are inlined into the client bundle at build time,
 * this token is visible to anyone with access to the built JS — acceptable
 * for a Phase 1 internal/admin stub talking to a trusted local API, not a
 * pattern to carry into a real multi-tenant deployment.
 */

export const API_BASE_URL =
  process.env.NEXT_PUBLIC_MOVEXA_API_URL ?? "http://localhost:8080/api/v1";

const API_TOKEN = process.env.NEXT_PUBLIC_MOVEXA_API_TOKEN ?? "";

// ---------------------------------------------------------------------------
// Domain types (mirroring the Go `movexatypes` / `internal/api` JSON shapes)
// ---------------------------------------------------------------------------

/** `pkg/movexatypes.SyncMode` — how a job compares source and dest over its lifetime. */
export type SyncMode = "oneshot" | "mirror" | "incremental" | "continuous" | (string & {});

/** `pkg/movexatypes.VerifyMode` — how thorough post-transfer verification is. */
export type VerifyMode = "none" | "size" | "quick" | "checksum" | "deep" | (string & {});

/** `pkg/movexatypes.ItemMode` — how one item is being moved. */
export type ItemMode = "whole" | "chunked" | "multipart" | "serverside" | (string & {});

/**
 * Run status. Derived from the state machine described in
 * docs/ARCHITECTURE.md: `planning -> planned -> running -> verifying ->
 * done|failed`, plus cancel/resume support implied by the `/cancel` and
 * `/resume` endpoints. Kept as a widened literal union (instead of a strict
 * enum) since the exact full set isn't nailed down in the documented
 * contract and this is a stub — unrecognized strings still type-check and
 * render sensibly (see `runStatusVariant` below).
 */
export type RunStatus =
  | "planning"
  | "planned"
  | "running"
  | "verifying"
  | "done"
  | "failed"
  | "cancelled"
  | (string & {});

/**
 * Transfer item status. Matches the `transfer_items` row lifecycle from
 * docs/ARCHITECTURE.md: `pending -> active -> verifying -> done|failed|skipped`.
 */
export type ItemStatus =
  | "pending"
  | "active"
  | "verifying"
  | "done"
  | "failed"
  | "skipped"
  | (string & {});

const TERMINAL_RUN_STATUSES: ReadonlySet<string> = new Set([
  "done",
  "failed",
  "cancelled",
  "canceled",
]);

export function isTerminalRunStatus(status: string | undefined | null): boolean {
  return !!status && TERMINAL_RUN_STATUSES.has(status);
}

const CANCELLABLE_RUN_STATUSES: ReadonlySet<string> = new Set([
  "planning",
  "planned",
  "running",
  "verifying",
]);

export function isCancellableRunStatus(status: string | undefined | null): boolean {
  return !!status && CANCELLABLE_RUN_STATUSES.has(status);
}

const RESUMABLE_RUN_STATUSES: ReadonlySet<string> = new Set(["failed", "cancelled", "canceled"]);

export function isResumableRunStatus(status: string | undefined | null): boolean {
  return !!status && RESUMABLE_RUN_STATUSES.has(status);
}

export interface JobEndpointSpec {
  uri: string;
  /** Secret reference, e.g. `env:SOME_VAR` or `vault:path#key` — never a literal secret. */
  secret?: string;
}

export interface VerifySpec {
  mode: VerifyMode;
  hash?: string;
  perms?: boolean;
}

export interface JobOptions {
  concurrency?: number;
  part_size?: string;
  /** Only "none" or omitted; gzip/zstd/auto are rejected — compression is not implemented. */
  compression?: string;
  dedup?: boolean;
  retries?: number;
  bw_limit?: string;
  /** Reserved: no Phase 1 transport wires this into the transfer path yet (docs/DEFERRED.md) — not exposed in the New Job form. */
  encrypt?: boolean;
  atomic?: boolean;
}

export interface JobFilters {
  include?: string[];
  exclude?: string[];
  min_size?: string;
  max_size?: string;
}

/** Body for `POST /jobs` — matches the Go `JobSpec` struct. */
export interface JobSpec {
  version: string;
  name: string;
  source: JobEndpointSpec;
  dest: JobEndpointSpec;
  mode: SyncMode;
  transport: string;
  verify: VerifySpec;
  options: JobOptions;
  filters: JobFilters;
  schedule?: string;
}

/**
 * A stored job. The documented contract only spells out `JobSpec` as the
 * POST body; `id` + timestamps are the conservative superset a stored REST
 * resource needs (and what the jobs-list page's columns require).
 */
export interface Job {
  id: string;
  name: string;
  spec: JobSpec;
  schedule?: string;
  created_at: string;
  created_by?: string;
}

export interface PlanCounts {
  create: number;
  update: number;
  delete: number;
  skip: number;
}

/**
 * `PlanItem` shape isn't spelled out in the documented contract beyond
 * "items: PlanItem[]" — inferred conservatively from `PlanCounts` and the
 * sibling `TransferItem` shape.
 */
export interface PlanItem {
  key: string;
  action: "create" | "update" | "delete" | "skip" | (string & {});
  size: number;
  reason?: string;
}

/** Response of `POST /jobs/{id}/plan`. */
export interface Plan {
  run_id: string;
  transport: string;
  reason: string;
  counts: PlanCounts;
  total_bytes: number;
  items: PlanItem[];
}

/** Response of `POST /jobs/{id}/runs`. */
export interface CreateRunResult {
  run_id: string;
}

export interface Run {
  id: string;
  job_id: string;
  status: RunStatus;
  transport: string;
  bytes_done: number;
  total_bytes: number;
  items_done: number;
  items_total: number;
  error?: string;
  started_at?: string;
  finished_at?: string;
}

export interface TransferItem {
  id: string;
  src_key: string;
  dst_key: string;
  size: number;
  mode: ItemMode;
  status: ItemStatus;
  bytes_done: number;
}

export interface VerifyResult {
  item_id: string;
  level: string;
  ok: boolean;
  method: string;
  detail?: string;
}

/** One `data:` payload from `GET /runs/{id}/progress` (SSE). */
export interface RunProgressEvent {
  key: string;
  bytes_done: number;
  bytes_total: number;
  speed_bps: number;
}

export interface ConnectorCapabilities {
  random_read?: boolean;
  random_write?: boolean;
  server_copy?: boolean;
  multipart?: boolean;
  native_hash?: string;
  location?: string;
}

export interface ConnectorInfo {
  scheme: string;
  capabilities: ConnectorCapabilities;
}

export interface EndpointObject {
  key: string;
  kind: string;
  size: number;
  mod_time: string;
  /** Unix mode bits, and owner ids on connectors that expose them (local/sftp). */
  mode?: number;
  uid?: number;
  gid?: number;
}

/** Actual `GET /endpoints/ls` envelope: the object list plus the URI it resolved. */
export interface EndpointListing {
  uri: string;
  objects: EndpointObject[];
}

// ---------------------------------------------------------------------------
// Fetch plumbing
// ---------------------------------------------------------------------------

export class ApiError extends Error {
  readonly status: number;
  readonly body: unknown;

  constructor(status: number, message: string, body?: unknown) {
    super(message);
    this.name = "ApiError";
    this.status = status;
    this.body = body;
  }
}

function authHeaders(): HeadersInit {
  return API_TOKEN ? { Authorization: `Bearer ${API_TOKEN}` } : {};
}

async function parseErrorBody(res: Response): Promise<unknown> {
  const text = await res.text().catch(() => "");
  if (!text) return undefined;
  try {
    return JSON.parse(text);
  } catch {
    return text;
  }
}

function errorMessageFrom(body: unknown, fallback: string): string {
  if (body && typeof body === "object") {
    const record = body as Record<string, unknown>;
    if (typeof record.error === "string") return record.error;
    if (typeof record.message === "string") return record.message;
  }
  if (typeof body === "string" && body.trim()) return body;
  return fallback;
}

async function apiFetch<T>(path: string, init?: RequestInit): Promise<T> {
  let res: Response;
  try {
    res = await fetch(`${API_BASE_URL}${path}`, {
      ...init,
      headers: {
        Accept: "application/json",
        ...(init?.body ? { "Content-Type": "application/json" } : {}),
        ...authHeaders(),
        ...init?.headers,
      },
    });
  } catch (cause) {
    throw new ApiError(
      0,
      `Could not reach Movexa API at ${API_BASE_URL}${path}. Is the server running?`,
      cause,
    );
  }

  if (!res.ok) {
    const body = await parseErrorBody(res);
    throw new ApiError(res.status, errorMessageFrom(body, `${res.status} ${res.statusText}`), body);
  }

  if (res.status === 204) {
    return undefined as T;
  }

  const text = await res.text();
  if (!text) return undefined as T;
  return JSON.parse(text) as T;
}

function toQueryString(params: Record<string, string | undefined>): string {
  const search = new URLSearchParams();
  for (const [key, value] of Object.entries(params)) {
    if (value !== undefined && value !== "") search.set(key, value);
  }
  const qs = search.toString();
  return qs ? `?${qs}` : "";
}

// ---------------------------------------------------------------------------
// Jobs
// ---------------------------------------------------------------------------

export function listJobs(): Promise<Job[]> {
  return apiFetch<Job[]>("/jobs");
}

export function createJob(spec: JobSpec): Promise<Job> {
  return apiFetch<Job>("/jobs", { method: "POST", body: JSON.stringify(spec) });
}

export function getJob(id: string): Promise<Job> {
  return apiFetch<Job>(`/jobs/${encodeURIComponent(id)}`);
}

export function updateJob(id: string, spec: JobSpec): Promise<Job> {
  return apiFetch<Job>(`/jobs/${encodeURIComponent(id)}`, { method: "PUT", body: JSON.stringify(spec) });
}

export function deleteJob(id: string): Promise<void> {
  return apiFetch<void>(`/jobs/${encodeURIComponent(id)}`, { method: "DELETE" });
}

export function planJob(id: string): Promise<Plan> {
  return apiFetch<Plan>(`/jobs/${encodeURIComponent(id)}/plan`, { method: "POST" });
}

export function runJob(id: string, opts?: { detach?: boolean }): Promise<CreateRunResult> {
  return apiFetch<CreateRunResult>(`/jobs/${encodeURIComponent(id)}/runs`, {
    method: "POST",
    body: JSON.stringify(opts ?? {}),
  });
}

const ADJECTIVES = ["swift", "cosmic", "hyper", "nimble", "quantum", "stellar", "atomic", "turbo", "silent", "vertex"];
const NOUNS = ["sync", "transfer", "backup", "pipeline", "job", "flow", "vault", "bridge", "mirror", "relay"];

export function generateRandomJobName(): string {
  const adj = ADJECTIVES[Math.floor(Math.random() * ADJECTIVES.length)];
  const noun = NOUNS[Math.floor(Math.random() * NOUNS.length)];
  const num = Math.floor(100 + Math.random() * 900);
  return `${adj}-${noun}-${num}`;
}

/** Sensible defaults matching the example JobSpec in the API contract. */
export function createDefaultJobSpec(): JobSpec {
  return {
    version: "1",
    name: generateRandomJobName(),
    source: { uri: "", secret: "" },
    dest: { uri: "", secret: "" },
    mode: "oneshot",
    transport: "auto",
    verify: { mode: "checksum", hash: "blake3", perms: false },
    options: { concurrency: 4, part_size: "16MiB", compression: "none", dedup: false, retries: 5, bw_limit: "", atomic: false },
    filters: { include: [], exclude: [], min_size: "", max_size: "" },
    schedule: "",
  };
}

// ---------------------------------------------------------------------------
// Runs
// ---------------------------------------------------------------------------

export function listRuns(filters?: { job_id?: string; status?: string }): Promise<Run[]> {
  const qs = toQueryString({ job_id: filters?.job_id, status: filters?.status });
  return apiFetch<Run[]>(`/runs${qs}`);
}

export function getRun(id: string): Promise<Run> {
  return apiFetch<Run>(`/runs/${encodeURIComponent(id)}`);
}

export interface PagedResponse<T> {
  items: T[];
  total: number;
  limit: number;
  offset: number;
}

export async function listRunItems(id: string): Promise<TransferItem[]> {
  const res = await apiFetch<PagedResponse<TransferItem> | TransferItem[]>(`/runs/${encodeURIComponent(id)}/items`);
  if (Array.isArray(res)) return res;
  return res?.items ?? [];
}

export function listRunVerify(id: string): Promise<VerifyResult[]> {
  return apiFetch<VerifyResult[]>(`/runs/${encodeURIComponent(id)}/verify`);
}

export function cancelRun(id: string): Promise<void> {
  return apiFetch<void>(`/runs/${encodeURIComponent(id)}/cancel`, { method: "POST" });
}

export function resumeRun(id: string): Promise<void> {
  return apiFetch<void>(`/runs/${encodeURIComponent(id)}/resume`, { method: "POST" });
}

/**
 * Builds the SSE URL for live run progress. Deliberately NOT passed through
 * `apiFetch` — this is consumed via a plain `EventSource` (see
 * `components/runs/run-view.tsx`), not `fetch`.
 *
 * Phase 1 simplification: `EventSource` cannot set an `Authorization`
 * header, so the bearer token (when configured) is passed as a `token`
 * query param instead. That's a real, known limitation of browser SSE, not
 * an oversight — a hardened version would put a same-origin proxy route (or
 * a short-lived signed URL) in front of this endpoint so the long-lived
 * token never appears in a URL/logs.
 */
export function runProgressStreamUrl(id: string): string {
  const qs = toQueryString({ token: API_TOKEN || undefined });
  return `${API_BASE_URL}/runs/${encodeURIComponent(id)}/progress${qs}`;
}

// ---------------------------------------------------------------------------
// Connectors / transports / endpoint browser / connector configs
// ---------------------------------------------------------------------------

export interface ConnectorConfig {
  name: string;
  scheme: string;
  config: Record<string, any>;
  secret_ref?: string;
  has_oauth_token?: boolean;
}

export function listConnectorConfigs(): Promise<ConnectorConfig[]> {
  return apiFetch<ConnectorConfig[]>("/connector-configs");
}

export function createConnectorConfig(data: {
  name: string;
  scheme: string;
  config?: Record<string, any>;
  secret_ref?: string;
}): Promise<ConnectorConfig> {
  return apiFetch<ConnectorConfig>("/connector-configs", {
    method: "POST",
    body: JSON.stringify(data),
  });
}

export function deleteConnectorConfig(name: string): Promise<void> {
  return apiFetch<void>(`/connector-configs/${encodeURIComponent(name)}`, {
    method: "DELETE",
  });
}

export function listConnectors(): Promise<ConnectorInfo[]> {
  return apiFetch<ConnectorInfo[]>("/connectors");
}

export function listTransports(): Promise<string[]> {
  return apiFetch<string[]>("/transports");
}

/**
 * The live daemon answers with `{"uri": …, "objects": [...]}`, not the bare
 * array the documented contract implies — reading it as an array meant
 * `objects.map` blew up on the first successful browse and took the whole
 * Endpoints page down with a "Something went wrong!" boundary, which is why
 * that page had only ever been seen in its pre-browse state. Unwrapped here
 * (tolerating either shape) for the same reason `listRunItems` tolerates both
 * a paged envelope and a raw list.
 */
export async function browseEndpoint(uri: string): Promise<EndpointObject[]> {
  const qs = toQueryString({ uri });
  const res = await apiFetch<EndpointListing | EndpointObject[]>(`/endpoints/ls${qs}`);
  if (Array.isArray(res)) return res;
  return res?.objects ?? [];
}

// ---------------------------------------------------------------------------
// Audit logs
// ---------------------------------------------------------------------------

export interface AuditLog {
  id: number;
  actor: string;
  action: string;
  target?: string;
  meta?: Record<string, unknown>;
  created_at: string;
}

export function listAuditLogs(target?: string, limit: number = 100): Promise<AuditLog[]> {
  const qs = toQueryString({ target, limit: String(limit) });
  return apiFetch<AuditLog[]>(`/audit-logs${qs}`);
}

// ---------------------------------------------------------------------------
// Health
// ---------------------------------------------------------------------------

export function healthz(): Promise<unknown> {
  return apiFetch<unknown>("/healthz");
}

export function readyz(): Promise<unknown> {
  return apiFetch<unknown>("/readyz");
}
