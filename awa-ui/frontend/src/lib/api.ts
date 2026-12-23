import { ApiError, checkedJson, currentReadSignal, ReadProtocolError } from "./observation/read-control.ts";
/** Typed fetch wrapper for the AWA API. */
import { apiPath } from "./base-path.ts";

export interface JobRow {
  id: number;
  kind: string;
  queue: string;
  args: unknown;
  state: string;
  priority: number;
  attempt: number;
  max_attempts: number;
  /** The attempt's lease number; absent from servers that don't send it. */
  run_lease?: number;
  run_at: string;
  heartbeat_at: string | null;
  deadline_at: string | null;
  attempted_at: string | null;
  finalized_at: string | null;
  created_at: string;
  errors: unknown[] | null;
  metadata: unknown;
  tags: string[];
  progress: unknown | null;
  /** The completed attempt's output (ADR-048). Null on list reads, which do
   *  not load it, and for jobs that did not complete with one. */
  output?: unknown | null;
  // Webhook callback fields
  callback_id: string | null;
  callback_timeout_at: string | null;
  callback_filter: string | null;
  callback_on_complete: string | null;
  callback_on_fail: string | null;
  callback_transform: string | null;
  // Computed by the API — the priority assigned at enqueue time,
  // before maintenance-based aging.
  original_priority: number;
  queue_descriptor: DescriptorFields | null;
  kind_descriptor: (DescriptorFields & { output?: OutputDescriptor | null }) | null;
  /** Populated when the job has been moved to the Dead Letter Queue.
   *  When set, retry/cancel actions must route through `/api/dlq/*`. */
  dlq?: DlqMetadata;
}

export interface DlqMetadata {
  reason: string;
  dlq_at: string;
  original_run_lease: number;
}

export type DlqRow = JobRow & {
  dlq_reason: string;
  dlq_at: string;
  original_run_lease: number;
};

/** The output type a job kind declares (ADR-048), with its JSON Schema when
 *  the declaring runtime published one. */
export interface OutputDescriptor {
  type: string;
  schema?: unknown;
}

export interface DescriptorFields {
  display_name: string | null;
  description: string | null;
  owner: string | null;
  docs_url: string | null;
  tags: string[];
  extra: unknown;
}

export interface QueueOverview extends DescriptorFields {
  queue: string;
  descriptor_last_seen_at: string | null;
  descriptor_stale: boolean;
  descriptor_mismatch: boolean;
  total_queued: number;
  scheduled: number;
  available: number;
  /** Absent on servers that predate the exact-count limit. */
  available_is_estimate?: boolean;
  retryable: number;
  running: number;
  failed: number;
  waiting_external: number;
  completed_last_hour: number;
  lag_seconds: number | null;
  paused: boolean;
  /** When a paused queue was paused; null while it isn't paused. Absent
   * from servers before 0.7. */
  paused_at?: string | null;
  /** Who paused it, as the pause gave it; null while it isn't paused or
   * when the pause named no one. Absent from servers before 0.7. */
  paused_by?: string | null;
}

export type QueueStats = QueueOverview;

export interface JobKindOverview extends DescriptorFields {
  kind: string;
  output: OutputDescriptor | null;
  descriptor_last_seen_at: string | null;
  descriptor_stale: boolean;
  descriptor_mismatch: boolean;
  job_count: number;
  queue_count: number;
  completed_last_hour: number;
  /* The fields below are absent from servers before 0.7. */
  /** The queues `queue_count` counts, sorted. */
  queues?: string[];
  available?: number;
  retryable?: number;
  /** Running jobs, not counting those waiting for a callback. */
  running?: number;
  /** Failed jobs, not counting dead letters. */
  failed?: number;
  dead_lettered?: number;
}

export interface RateLimitSnapshot {
  max_rate: number;
  burst: number;
}

export interface QueueRuntimeConfigSnapshot {
  mode: "hard_reserved" | "weighted";
  max_workers: number | null;
  min_workers: number | null;
  weight: number | null;
  global_max_workers: number | null;
  poll_interval_ms: number;
  deadline_duration_secs: number;
  priority_aging_interval_secs: number;
  dlq_enabled?: boolean | null;
  rate_limit: RateLimitSnapshot | null;
  /** The runtime's heartbeat interval; absent or null from a runtime that doesn't report it. */
  heartbeat_interval_ms?: number | null;
}

export interface QueueRuntimeSnapshot {
  queue: string;
  in_flight: number;
  overflow_held: number | null;
  config: QueueRuntimeConfigSnapshot;
}

export interface RuntimeInstance {
  instance_id: string;
  hostname: string | null;
  pid: number;
  version: string;
  /**
   * Worker's storage capability — populated by schema v10+. On earlier
   * deployments the field is absent; treat as "canonical" when reading.
   */
  storage_capability?: string | null;
  /**
   * Operator-selected execution role during a 0.5→0.6 transition. Populated
   * by schema v14+ — older deployments report as "auto".
   */
  transition_role?: string | null;
  started_at: string;
  last_seen_at: string;
  snapshot_interval_ms: number;
  stale: boolean;
  healthy: boolean;
  postgres_connected: boolean;
  poll_loop_alive: boolean;
  heartbeat_alive: boolean;
  maintenance_alive: boolean;
  shutting_down: boolean;
  leader: boolean;
  /**
   * False for a runtime started with `maintenance_leader(false)`, which never
   * contends for maintenance leadership. Absent from servers that predate it.
   */
  maintenance_leader?: boolean;
  global_max_workers: number | null;
  queues: QueueRuntimeSnapshot[];
}

export interface RuntimeOverview {
  total_instances: number;
  live_instances: number;
  stale_instances: number;
  healthy_instances: number;
  leader_instances: number;
  /** Live runtimes that may take maintenance leadership. */
  leader_eligible_instances?: number;
  instances: RuntimeInstance[];
}

export interface QueueRuntimeSummary {
  queue: string;
  instance_count: number;
  live_instances: number;
  stale_instances: number;
  healthy_instances: number;
  total_in_flight: number;
  overflow_held_total: number | null;
  config_mismatch: boolean;
  config: QueueRuntimeConfigSnapshot | null;
}

export interface CronJobRow {
  owner_id: string | null;
  retired_at: string | null;
  retired_by: string | null;
  retired_revision: string | null;
  name: string;
  cron_expr: string;
  timezone: string;
  kind: string;
  queue: string;
  args: unknown;
  priority: number;
  max_attempts: number;
  tags: string[];
  metadata: unknown;
  last_enqueued_at: string | null;
  next_fire_at: string | null;
  created_at: string;
  updated_at: string;
  paused_at: string | null;
  paused_by: string | null;
}

export interface StateCounts {
  counts: Record<string, number>;
  /** `counts.available` is a head-sequence estimate for an over-deep lane. */
  available_is_estimate: boolean;
}

/** @deprecated The shape of the deprecated `GET /api/stats/timeseries`. */
export interface TimeseriesBucket {
  bucket: string;
  state: string;
  count: number;
}

/** Jobs that reached each terminal outcome within one bucket; null where
 * the bucket starts before that series' coverage (unknown, not zero). */
export interface OutcomeBucket {
  /** The bucket's start. */
  bucket: string;
  completed: number | null;
  failed: number | null;
  cancelled: number | null;
  /** Dead letters from this bucket still in the DLQ: retry and purge
   * delete rows, so a past bucket's count goes down. */
  dead_lettered: number | null;
}

/** `GET /api/stats/outcomes`. */
export interface JobOutcomes {
  /** The earliest time the completed, failed and cancelled counts are
   * complete from; null when they are complete for no time, as both engines
   * report until prune or a rollup records when terminal rows leave. */
  covered_since: string | null;
  /** The earliest time the dead-lettered counts are complete from. */
  dead_lettered_covered_since: string;
  /** Oldest first, from the earlier coverage time; the last holds the current time. */
  buckets: OutcomeBucket[];
}

export interface OutcomeParams {
  minutes: number;
  /** Bucket width in seconds: 60, 300, 900 or 3600. */
  bucketSeconds: number;
  queue?: string;
  kind?: string;
}

/** How many jobs match one condition, with up to five of their ids, the
 * one longest in the condition first. */
export interface AttentionCount {
  count: number;
  examples: number[];
}

/** `GET /api/stats/attention`: running jobs that need an operator and
 * callbacks about to time out, counted over every job on the server. */
export interface AttentionCounts {
  observed_at: string;
  /** Past their deadline, with a stale heartbeat, or both; each job once. */
  stuck: AttentionCount;
  past_deadline: AttentionCount;
  /** Last heartbeat (or claim, before the first) older than `stale_after_ms`. */
  stale_heartbeat: AttentionCount;
  heartbeat_interval_ms: number;
  /** "runtime" when a live runtime reported the interval, else "default". */
  heartbeat_interval_source: "runtime" | "default";
  stale_after_ms: number;
  /** Waiting jobs whose callback times out within `callback_minutes` or has, earliest first. */
  callback_timeouts: AttentionCount;
  /** Of `callback_timeouts`, those already past their timeout. */
  callbacks_overdue: number;
  callback_minutes: number;
}

export interface AttentionParams {
  /** How far ahead a callback timeout counts, in minutes: 1 to 1440. */
  callbackMinutes: number;
}

/** A named link to a peer Awa UI serving a different database. */
export interface PeerLink {
  name: string;
  url: string;
}

export interface Capabilities {
  read_only: boolean;
  /** Server-suggested polling interval in milliseconds. */
  poll_interval_ms: number;
  /** Operator-assigned name identifying this instance/database. */
  instance_name: string | null;
  /** Accent color (CSS hex) tinting the header badge and favicon. */
  instance_color: string | null;
  /** Static links to peer Awa UIs, rendered as plain links. */
  peers: PeerLink[];
}

export type BatchOperationKind =
  | "set_priority"
  | "move_queue"
  | "retry"
  | "cancel"
  | "discard"
  | "move_to_dlq"
  | "retry_from_dlq"
  | "purge_dlq";
export type BatchOperationState =
  | "pending"
  | "scanning"
  | "running"
  | "cancelling"
  | "completed"
  | "cancelled"
  | "failed";

/**
 * The JSON form of the shared job filter (ADR-049). Several tags or states go
 * under `tag` or `state` as a list: a server from before ADR-049 refuses a
 * list there, where it would ignore a new key and act on more jobs.
 */
export interface BatchOperationFilter {
  kind?: string;
  queue?: string;
  ids?: number[];
  /** All of these tags. */
  tag?: string | string[];
  /** Any of these states. */
  state?: string | string[];
  dead_lettered?: boolean;
  created_at_gte?: string;
  created_at_lt?: string;
  /** The cron schedule that enqueued the job. */
  cron_name?: string;
  /** The exact DLQ reason; only dead-lettered jobs have one. */
  dlq_reason?: string;
}

export interface BatchOperationPayload {
  op_kind: BatchOperationKind;
  filter: BatchOperationFilter;
  spec: Record<string, unknown>;
  all?: boolean;
  submitted_by?: string;
}

export interface BatchOperation {
  id: string;
  op_kind: BatchOperationKind;
  filter: BatchOperationFilter;
  spec: unknown;
  state: BatchOperationState;
  submitted_by: string | null;
  submitted_at: string;
  started_at: string | null;
  finalized_at: string | null;
  cursor: unknown | null;
  total_matched: number | null;
  processed: number;
  skipped: number;
  errored: number;
  last_error: string | null;
  runner_instance: string | null;
  retention_until: string | null;
  updated_at: string;
}

export interface BatchOperationPreview {
  /** A plain number is exact. */
  total_matched: number | JobCount;
  sample: JobRow[];
}

export interface StorageBacklogSample {
  /** ISO-8601 server timestamp when the sample was recorded. */
  at: string;
  canonical_live_backlog: number;
}

export interface StorageStatusReport {
  current_engine: string;
  active_engine: string;
  prepared_engine: string | null;
  state: string;
  transition_epoch: number;
  details: unknown;
  entered_at: string;
  updated_at: string;
  finalized_at: string | null;
  canonical_live_backlog: number;
  prepared_queue_storage_schema: string | null;
  prepared_schema_ready: boolean;
  live_runtime_capability_counts: Record<string, number>;
  can_enter_mixed_transition: boolean;
  enter_mixed_transition_blockers: string[];
  can_finalize: boolean;
  finalize_blockers: string[];
  /** Optional: present only when fetchStorage was called with
   *  `?history=true`. The 0.6 server always returns an empty array
   *  because no audit table exists (issue #180); clients accumulate
   *  samples themselves keyed by `transition_epoch`. */
  history?: StorageBacklogSample[];
}

/**
 * The engine an instance is actually executing on, derived from the fields
 * snapshots publish today. `storage_capability` is what the runtime COULD
 * execute — a default-built worker reports `queue_storage` even while it
 * executes canonical on a canonical cluster — so it must never be rendered
 * as the engine in use. Mirrors the worker's `resolve_effective_storage`:
 * an explicit transition role wins, otherwise the cluster's routing state
 * decides. Returns null when the cluster state is unknown (old backend,
 * /api/storage 404) rather than guessing.
 */
export function effectiveEngine(
  instance: Pick<RuntimeInstance, "storage_capability" | "transition_role">,
  storage: Pick<StorageStatusReport, "state" | "active_engine"> | null | undefined
): "canonical" | "queue_storage" | null {
  const capability = instance.storage_capability ?? "canonical";
  if (capability === "canonical" || capability === "canonical_drain_only") {
    return "canonical";
  }
  const role = instance.transition_role ?? "auto";
  if (role === "canonical_drain") return "canonical";
  if (role === "queue_storage_target") return "queue_storage";
  if (!storage) return null;
  const routed =
    (storage.state === "mixed_transition" || storage.state === "active") &&
    storage.active_engine === "queue_storage";
  return routed ? "queue_storage" : "canonical";
}

/** A job filter (ADR-049), as the jobs and DLQ endpoints take it. */
export interface JobFilterParams {
  kind?: string;
  queue?: string;
  /** Any of these states. */
  states?: string[];
  /** All of these tags. */
  tags?: string[];
  ids?: number[];
  dead_lettered?: boolean;
  created_at_gte?: string;
  created_at_lt?: string;
  /** The cron schedule that enqueued the job; `cron=` on the wire. */
  cron_name?: string;
  /** The exact DLQ reason; `reason=` on the wire. */
  dlq_reason?: string;
}

/** Query parameters whose name differs from the filter field. */
const QUERY_NAMES: Record<string, string> = { tags: "tag", states: "state", cron_name: "cron", dlq_reason: "reason" };

export interface ListJobsParams extends JobFilterParams {
  /** One state; kept for callers that predate `states`. */
  state?: string;
  /** One tag; kept for callers that predate `tags`. */
  tag?: string;
  before_id?: number;
  limit?: number;
}

/** `kind` is `at_least` when more jobs match than the server counts. */
export interface JobCount {
  kind: "exact" | "at_least";
  value: number;
}

/** Query string for a filter: `tag` and `state` repeat, `ids` is a list. */
function jobFilterQuery(params: ListJobsParams): URLSearchParams {
  const qs = new URLSearchParams();
  for (const [k, v] of Object.entries(params)) {
    if (v === undefined || v === null || v === "") continue;
    if (k === "tags" || k === "states") {
      for (const item of v as string[]) qs.append(QUERY_NAMES[k]!, item);
    } else if (k === "ids") {
      if ((v as number[]).length > 0) qs.set("ids", (v as number[]).join(","));
    } else {
      qs.append(QUERY_NAMES[k] ?? k, String(v));
    }
  }
  return qs;
}

export { ApiError } from "./observation/read-control.ts";

async function apiFetch<T>(path: string, init?: RequestInit): Promise<T> {
  const res = await fetch(apiPath(path), {
    headers: { "Content-Type": "application/json" },
    credentials: "same-origin", cache: "no-store", redirect: "error",
    ...init,
  });
  return checkedJson<T>(res);
}

/** Explicit observation-read intent, including future JSON POST read adapters.
 * Mutations use apiFetch directly and never inherit the scheduler's signal. */
export function apiRead<T>(path: string, init?: RequestInit): Promise<T> {
  return apiFetch(path, { ...init, signal: currentReadSignal() ?? init?.signal });
}

// Jobs
export function fetchJobs(params: ListJobsParams = {}): Promise<JobRow[]> {
  const query = jobFilterQuery(params).toString();
  return apiRead(`/jobs${query ? `?${query}` : ""}`);
}

/** How many jobs a filter selects; exact up to the server's cap. */
export function fetchJobCount(params: ListJobsParams = {}): Promise<JobCount> {
  const { before_id: _before, limit: _limit, ...filter } = params;
  const query = jobFilterQuery(filter).toString();
  return apiRead(`/jobs/count${query ? `?${query}` : ""}`);
}

export function fetchJob(id: number): Promise<JobRow> {
  return apiRead(`/jobs/${id}`);
}

/** Resolves to null when the job was no longer eligible and nothing changed. */
export function retryJob(id: number): Promise<JobRow | null> {
  return apiFetch(`/jobs/${id}/retry`, { method: "POST" });
}

/** Resolves to null when the job was no longer eligible and nothing changed. */
export function cancelJob(id: number): Promise<JobRow | null> {
  return apiFetch(`/jobs/${id}/cancel`, { method: "POST" });
}

export function bulkRetry(ids: number[]): Promise<JobRow[]> {
  return apiFetch("/jobs/bulk-retry", {
    method: "POST",
    body: JSON.stringify({ ids }),
  });
}

export function bulkCancel(ids: number[]): Promise<JobRow[]> {
  return apiFetch("/jobs/bulk-cancel", {
    method: "POST",
    body: JSON.stringify({ ids }),
  });
}

// Batch operations
export function fetchBatchOperations(params: {
  state?: string;
  limit?: number;
  /** With `before_id`, a keyset cursor: the last row's `submitted_at`. */
  before_submitted_at?: string;
  before_id?: string;
} = {}): Promise<BatchOperation[]> {
  const qs = new URLSearchParams();
  for (const [k, v] of Object.entries(params)) {
    if (v !== undefined && v !== null && v !== "") qs.set(k, String(v));
  }
  const query = qs.toString();
  return apiRead(`/batch-ops${query ? `?${query}` : ""}`);
}

export function fetchBatchOperation(id: string): Promise<BatchOperation> {
  return apiRead(`/batch-ops/${encodeURIComponent(id)}`);
}

export function previewBatchOperation(
  payload: BatchOperationPayload
): Promise<BatchOperationPreview> {
  return apiRead("/batch-ops/preview", {
    method: "POST",
    body: JSON.stringify(payload),
  });
}

export function submitBatchOperation(
  payload: BatchOperationPayload
): Promise<BatchOperation> {
  return apiFetch("/batch-ops", {
    method: "POST",
    body: JSON.stringify(payload),
  });
}

export function cancelBatchOperation(id: string): Promise<BatchOperation> {
  return apiFetch(`/batch-ops/${encodeURIComponent(id)}`, {
    method: "PATCH",
    body: JSON.stringify({ state: "cancelling" }),
  });
}

// Dead Letter Queue
export interface ListDlqParams extends JobFilterParams {
  tag?: string;
  before_id?: number;
  /** Pair with `before_id` for a race-free `(dlq_at, id)` cursor matching
   *  the response sort order. ISO-8601 timestamp. */
  before_dlq_at?: string;
  limit?: number;
}

export interface DlqDepthResponse {
  total: number;
  by_queue: Array<{ queue: string; count: number }>;
}

export interface DlqBulkResult {
  count: number;
}

export function fetchDlq(params: ListDlqParams = {}): Promise<DlqRow[]> {
  const query = jobFilterQuery(params).toString();
  return apiRead(`/dlq${query ? `?${query}` : ""}`);
}

export function fetchDlqDepth(): Promise<DlqDepthResponse> {
  return apiRead("/dlq/depth");
}

/** Dead letters sharing a reason, queue and kind. */
export interface DlqReasonGroup {
  reason: string;
  queue: string;
  kind: string;
  count: number;
  /** When the group's earliest row was dead-lettered. */
  oldest: string;
  /** When its latest row was. */
  newest: string;
}

/**
 * The DLQ grouped by reason, queue and kind, largest first, or null when
 * the server has no such endpoint. A server without it answers 404, or 400
 * where its `/api/dlq/{id}` route reads `reasons` as an id.
 */
export async function fetchDlqReasons(
  params: { queue?: string; kind?: string; limit?: number } = {}
): Promise<DlqReasonGroup[] | null> {
  const qs = new URLSearchParams();
  if (params.queue) qs.set("queue", params.queue);
  if (params.kind) qs.set("kind", params.kind);
  if (params.limit !== undefined) qs.set("limit", String(params.limit));
  const query = qs.toString();
  try {
    return await apiRead<DlqReasonGroup[]>(`/dlq/reasons${query ? `?${query}` : ""}`);
  } catch (error) {
    if (error instanceof ApiError && (error.status === 404 || error.status === 400)) return null;
    throw error;
  }
}

export function fetchDlqJob(id: number): Promise<DlqRow | null> {
  return apiRead(`/dlq/${id}`);
}

export function retryDlqJob(
  id: number,
  opts: { run_at?: string; priority?: number; queue?: string } = {}
): Promise<JobRow | null> {
  return apiFetch(`/dlq/${id}/retry`, {
    method: "POST",
    body: JSON.stringify(opts),
  });
}

export function purgeDlqJob(id: number): Promise<DlqBulkResult> {
  return apiFetch(`/dlq/${id}`, { method: "DELETE" });
}

/** A filter in its JSON form: one value bare, several as a list. */
export function toWireFilter(filter: JobFilterParams): BatchOperationFilter {
  const { tags = [], states = [], ids, ...rest } = filter;
  const wire: BatchOperationFilter = {};
  for (const [k, v] of Object.entries(rest)) {
    if (v !== undefined && v !== null && v !== "") (wire as Record<string, unknown>)[k] = v;
  }
  if (ids && ids.length > 0) wire.ids = ids;
  if (tags.length > 0) wire.tag = tags.length === 1 ? tags[0] : tags;
  if (states.length > 0) wire.state = states.length === 1 ? states[0] : states;
  return wire;
}

// The full filter goes to the `*-matching` endpoints, which a server from
// before ADR-049 doesn't have, so it refuses rather than reading the body as
// its flat fields. Each submits a `retry_from_dlq` or `purge_dlq` batch
// operation and resolves to it; the rows change as the operation runs.
export function bulkRetryDlq(filter: JobFilterParams): Promise<BatchOperation> {
  return apiFetch("/dlq/retry-matching", {
    method: "POST",
    body: JSON.stringify({ filter: toWireFilter(filter) }),
  });
}

export function bulkPurgeDlq(filter: JobFilterParams): Promise<BatchOperation> {
  return apiFetch("/dlq/purge-matching", {
    method: "POST",
    body: JSON.stringify({ filter: toWireFilter(filter) }),
  });
}

export function bulkMoveFailedToDlq(body: {
  kind?: string;
  queue?: string;
  reason?: string;
}): Promise<DlqBulkResult> {
  return apiFetch("/dlq/bulk-move", {
    method: "POST",
    body: JSON.stringify(body),
  });
}

// Queues
export function fetchQueues(): Promise<QueueOverview[]> {
  return apiRead("/queues");
}

export function fetchQueue(queue: string): Promise<QueueOverview> {
  return apiRead(`/queues/${encodeURIComponent(queue)}`);
}

export function fetchKinds(): Promise<JobKindOverview[]> {
  return apiRead("/kinds");
}

export function fetchQueueRuntime(): Promise<QueueRuntimeSummary[]> {
  return apiRead("/queues/runtime");
}

export function pauseQueue(
  queue: string,
  pausedBy?: string
): Promise<{ ok: boolean }> {
  return apiFetch(`/queues/${encodeURIComponent(queue)}/pause`, {
    method: "POST",
    body: JSON.stringify({ paused_by: pausedBy }),
  });
}

export function resumeQueue(queue: string): Promise<{ ok: boolean }> {
  return apiFetch(`/queues/${encodeURIComponent(queue)}/resume`, {
    method: "POST",
  });
}

export function drainQueue(queue: string): Promise<{ drained: number }> {
  return apiFetch(`/queues/${encodeURIComponent(queue)}/drain`, {
    method: "POST",
  });
}

// Cron
export function fetchCronJobs(): Promise<CronJobRow[]> {
  return apiRead("/cron");
}

export function triggerCronJob(name: string): Promise<JobRow> {
  return apiFetch(`/cron/${encodeURIComponent(name)}/trigger`, {
    method: "POST",
  });
}

export function pauseCronJob(
  name: string,
  pausedBy?: string,
): Promise<{ ok: boolean }> {
  return apiFetch(`/cron/${encodeURIComponent(name)}/pause`, {
    method: "POST",
    body: JSON.stringify({ paused_by: pausedBy ?? null }),
  });
}

export function resumeCronJob(name: string): Promise<{ ok: boolean }> {
  return apiFetch(`/cron/${encodeURIComponent(name)}/resume`, {
    method: "POST",
  });
}

// Stats
export function fetchStats(): Promise<StateCounts> {
  return apiRead("/stats");
}

export function fetchRuntime(): Promise<RuntimeOverview> {
  return apiRead("/runtime");
}

/** One runtime's part in the prune control's status. */
export interface RuntimeControlRuntime {
  instance_id: string;
  hostname: string | null;
  pid: number;
  version: string;
  live: boolean;
  observation_status: string;
}

export interface PruneControlStatus {
  requested: {
    /** Set while an operator's halt stands. */
    halt_id: string | null;
    reason: string | null;
    actor: string | null;
    updated_at: string;
  };
  state: "running" | "degraded" | "unconfirmed" | "pending" | "unknown" | "draining" | "halted";
  runtimes: RuntimeControlRuntime[];
  /** Live runtimes that can't show they follow the control. */
  unobserving_runtimes: RuntimeControlRuntime[];
  leader_eligible_runtimes: number;
}

export interface RuntimeControls {
  prune: PruneControlStatus | null;
  /** Why there is no status; null when there is one. */
  unavailable: "not_installed" | "not_permitted" | "row_missing" | null;
}

/** Null from a server without the endpoint. */
export async function fetchRuntimeControls(): Promise<RuntimeControls | null> {
  const res = await fetch(apiPath("/runtime/controls"), {
    headers: { "Content-Type": "application/json" }, credentials: "same-origin", cache: "no-store",
    redirect: "error", signal: currentReadSignal(),
  });
  if (res.status === 404) return null;
  return checkedJson<RuntimeControls>(res);
}

// Returns null if the backend is older than 0.5.5-alpha and lacks /storage.
export async function fetchStorage(options: { history?: boolean } = {}): Promise<StorageStatusReport | null> {
  const res = await fetch(apiPath(`/storage${options.history ? "?history=true" : ""}`), {
    headers: { "Content-Type": "application/json" }, credentials: "same-origin", cache: "no-store",
    redirect: "error", signal: currentReadSignal(),
  });
  if (res.status === 404) return null;
  return checkedJson<StorageStatusReport>(res);
}

let capabilitiesAttempt: Promise<Capabilities> | null = null;
let capabilitiesSignal: AbortSignal | undefined;
export function fetchCapabilities(): Promise<Capabilities> {
  if (capabilitiesAttempt && !capabilitiesSignal?.aborted) return capabilitiesAttempt;
  capabilitiesSignal = currentReadSignal();
  const pending = apiRead<Capabilities>("/capabilities").then(value => {
    if (!value || typeof value.read_only !== "boolean" || (value.poll_interval_ms !== undefined
      && (!Number.isSafeInteger(value.poll_interval_ms) || value.poll_interval_ms < 1))) {
      throw new ReadProtocolError("Invalid capabilities response");
    }
    return value;
  }).finally(() => { if (capabilitiesAttempt === pending) capabilitiesAttempt = null; });
  capabilitiesAttempt = pending;
  return pending;
}

/** Terminal outcomes over time; null from a server without the endpoint. */
export async function fetchOutcomes(params: OutcomeParams): Promise<JobOutcomes | null> {
  const search = new URLSearchParams({ minutes: String(params.minutes), bucket: `${params.bucketSeconds}s` });
  if (params.queue) search.set("queue", params.queue);
  if (params.kind) search.set("kind", params.kind);
  const res = await fetch(apiPath(`/stats/outcomes?${search}`), {
    headers: { "Content-Type": "application/json" }, credentials: "same-origin", cache: "no-store",
    redirect: "error", signal: currentReadSignal(),
  });
  if (res.status === 404) return null;
  return checkedJson<JobOutcomes>(res);
}

/** Stuck jobs and callbacks nearing their timeout; null from a server without the endpoint. */
export async function fetchAttention(params: AttentionParams): Promise<AttentionCounts | null> {
  const search = new URLSearchParams({ callback_minutes: String(params.callbackMinutes) });
  const res = await fetch(apiPath(`/stats/attention?${search}`), {
    headers: { "Content-Type": "application/json" }, credentials: "same-origin", cache: "no-store",
    redirect: "error", signal: currentReadSignal(),
  });
  if (res.status === 404) return null;
  return checkedJson<AttentionCounts>(res);
}

/** @deprecated `GET /api/stats/timeseries` is deprecated; use {@link fetchOutcomes}. */
export function fetchTimeseries(
  minutes?: number
): Promise<TimeseriesBucket[]> {
  const qs = minutes ? `?minutes=${minutes}` : "";
  return apiRead(`/stats/timeseries${qs}`);
}

export function fetchDistinctKinds(): Promise<string[]> {
  return apiRead("/stats/kinds");
}

export function fetchDistinctQueues(): Promise<string[]> {
  return apiRead("/stats/queues");
}


export interface CronReconciliationPlan {
  owner_id: string;
  desired_hash: string | null;
  blockers: string[];
  blocking_instances: string[];
  conflicts: string[];
  additions: string[];
  updates: string[];
  retirements: string[];
  grace_remaining_ms: number;
  agreed_since: string | null;
  evaluated_at: string;
  declarations: { instance_id: string; revision: string; desired_hash: string; expires_at: string }[];
}
export type CronOwnerAction =
  | { action: "adopt"; name: string; owner_id: string; expected_owner: string | null }
  | { action: "retire" | "restore"; name: string }
  | { action: "retire_owner" | "restore_owner"; owner_id: string };
export interface CronActionPlan {
  action: CronOwnerAction;
  schedules: string[];
  applied: boolean;
}
export function fetchCronReconciliation(): Promise<CronReconciliationPlan[]> {
  return apiRead("/cron/reconciliation");
}
export function cronOwnerAction(action: CronOwnerAction, apply = false): Promise<CronActionPlan> {
  return apiFetch("/cron/owner-action", {
    method: "POST",
    body: JSON.stringify({ ...action, apply }),
  });
}
