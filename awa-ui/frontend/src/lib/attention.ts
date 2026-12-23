/**
 * The Overview's health strip and attention list, computed from reads other
 * pages already make. Every function here is pure; `now` is passed in.
 */
import type {
  AttentionCounts,
  BatchOperation,
  CronJobRow,
  DlqDepthResponse,
  JobOutcomes,
  JobRow,
  QueueOverview,
  QueueRuntimeSummary,
  RuntimeControls,
  RuntimeInstance,
  RuntimeOverview,
} from "@/lib/api";
import { groupFailures } from "@/lib/errors";
import { isOverdue } from "@/lib/cron";
import { ACTIVE_BATCH_STATES } from "@/lib/shared-queries";
import {
  ATTENTION_FAILURE_GROUPS,
  ATTENTION_FAMILY_LIMIT,
  BATCH_FAILURE_WINDOW_MS,
  FAILURE_RATE_ATTENTION,
  LAG_ATTENTION_SECONDS,
  OVERVIEW_FAILED_SAMPLE,
  OVERVIEW_RUNNING_SAMPLE,
  STUCK_HEARTBEAT_MS,
} from "@/lib/constants";
import { pruneSummary } from "@/lib/controls";
import { formatDuration, formatRelative } from "@/lib/time";
import { pausedLabel } from "@/lib/pause";
import { formatNumber, formatPercent, plural } from "@/lib/number";

/** "action" needs an operator now, "warning" soon; a "notice" is worth knowing. */
export type AttentionSeverity = "action" | "warning" | "notice";

/** Where an attention item leads: a route and its params and search. */
export type AttentionTarget =
  | { to: "/jobs"; search: { state?: string; q?: string } }
  | { to: "/jobs/$id"; params: { id: string } }
  | { to: "/queues/$name"; params: { name: string } }
  | { to: "/queues/$name/jobs"; params: { name: string }; search: { state?: string } }
  | { to: "/queues/$name/dlq"; params: { name: string } }
  | { to: "/queues/$name/config"; params: { name: string } }
  | { to: "/queues"; search: { view?: "attention" | "paused"; sort?: string } }
  | { to: "/dlq" }
  | { to: "/cron" }
  | { to: "/batch-ops" }
  | { to: "/runtime" }
  | { to: "/runtime/$instanceId"; params: { instanceId: string } }
  | { to: "/batch-ops/$id"; params: { id: string } }
  | { to: "/cron/$name"; params: { name: string } };

export interface AttentionItem {
  /** Stable across polls, for React keys and tests. */
  id: string;
  severity: AttentionSeverity;
  title: string;
  detail?: string;
  target: AttentionTarget;
}

export interface AttentionInput {
  now: number;
  queues?: QueueOverview[];
  queueRuntime?: QueueRuntimeSummary[];
  runtime?: RuntimeOverview;
  dlqDepth?: DlqDepthResponse;
  batchOps?: BatchOperation[];
  cron?: CronJobRow[];
  /** Null from a server without the endpoint. */
  controls?: RuntimeControls | null;
  /** The newest failed jobs, at most `OVERVIEW_FAILED_SAMPLE`. */
  failedJobs?: JobRow[];
  /** Stuck jobs and callbacks nearing their timeout, counted by the
   * server; null from a server without the endpoint, which leaves the
   * running sample to find stuck jobs. */
  attention?: AttentionCounts | null;
  /** The newest running jobs, at most `OVERVIEW_RUNNING_SAMPLE`, read only
   * from a server without the attention counts. The jobs API lists newest
   * first only, so older running jobs go unchecked when there are more. */
  runningJobs?: JobRow[];
  /** Outcomes over the last two hours in `outcomeBucketSeconds` buckets;
   * null from a server without the endpoint. */
  outcomes?: JobOutcomes | null;
  outcomeBucketSeconds?: number;
}

/** One hour's finished (completed or failed) jobs and the failed share. */
export interface HourOutcomes {
  finished: number;
  failed: number;
  /** failed / finished; null when no job finished. */
  rate: number | null;
}

export interface OutcomeTrends {
  /** The last hour and the one before; null unless the counts cover both. */
  failureRate: { current: HourOutcomes; previous: HourOutcomes } | null;
  /** Dead letters from the last hour still in the DLQ (retry and purge
   * lower it); null unless the counts cover the hour. */
  deadLetteredLastHour: number | null;
}

const HOUR_MS = 3600_000;

/**
 * Hourly figures from outcome buckets. The hours end with the newest bucket.
 * Each series counts for an hour only when its own coverage reaches back to
 * the hour's start: the server reports a bucket it cannot count completely
 * as null, which is not a zero. Dead letters stay out of the failure rate.
 */
export function outcomeTrends(outcomes: JobOutcomes | null | undefined, bucketSeconds: number): OutcomeTrends {
  const none = { failureRate: null, deadLetteredLastHour: null };
  const newest = outcomes?.buckets[outcomes.buckets.length - 1];
  if (!outcomes || !newest) return none;
  const end = Date.parse(newest.bucket) + bucketSeconds * 1000;
  const sum = (start: number, series: (bucket: JobOutcomes["buckets"][number]) => number | null) =>
    outcomes.buckets
      .filter((bucket) => {
        const at = Date.parse(bucket.bucket);
        return at >= start && at < start + HOUR_MS;
      })
      .reduce((total, bucket) => total + (series(bucket) ?? 0), 0);
  const hour = (start: number): HourOutcomes => {
    const failed = sum(start, (b) => b.failed);
    const finished = failed + sum(start, (b) => b.completed);
    return { finished, failed, rate: finished > 0 ? failed / finished : null };
  };
  const terminalSince = outcomes.covered_since === null ? Infinity : Date.parse(outcomes.covered_since);
  const deadLetteredSince = Date.parse(outcomes.dead_lettered_covered_since);
  const lastHour = end - HOUR_MS;
  const previousHour = end - 2 * HOUR_MS;
  return {
    failureRate:
      terminalSince <= previousHour ? { current: hour(lastHour), previous: hour(previousHour) } : null,
    deadLetteredLastHour: deadLetteredSince <= lastHour ? sum(lastHour, (b) => b.dead_lettered) : null,
  };
}

/** Whether the last hour's failure rate rose sharply over the previous hour's. */
export function failureRateRising(trend: OutcomeTrends["failureRate"]): boolean {
  if (!trend || trend.current.rate === null || trend.previous.rate === null) return false;
  const { minFailed, minRate, factor } = FAILURE_RATE_ATTENTION;
  return (
    trend.current.failed >= minFailed &&
    trend.current.rate >= minRate &&
    trend.current.rate >= factor * trend.previous.rate
  );
}

const SEVERITY_ORDER: Record<AttentionSeverity, number> = { action: 0, warning: 1, notice: 2 };

function queueName(queues: QueueOverview[] | undefined, queue: string): string {
  const name = queues?.find((q) => q.queue === queue)?.display_name?.trim();
  return name ? name : queue;
}

function kindName(jobs: JobRow[], kind: string): string {
  const name = jobs.find((job) => job.kind === kind)?.kind_descriptor?.display_name?.trim();
  return name ? name : kind;
}

function instanceLabel(instance: Pick<RuntimeInstance, "hostname" | "pid">): string {
  return instance.hostname ?? `pid ${instance.pid}`;
}

/** Whether a running job has passed its deadline or stopped heartbeating. */
export function isStuck(job: Pick<JobRow, "state" | "deadline_at" | "heartbeat_at">, now: number): boolean {
  if (job.state !== "running") return false;
  if (job.deadline_at && new Date(job.deadline_at).getTime() < now) return true;
  return job.heartbeat_at !== null && now - new Date(job.heartbeat_at).getTime() > STUCK_HEARTBEAT_MS;
}

/**
 * Where a count's example jobs are: the job itself for one, the jobs list
 * filtered to their ids for several (in whatever state they have reached
 * since), and `fallback` for none.
 */
export function exampleJobsTarget(examples: number[], fallback: AttentionTarget): AttentionTarget {
  if (examples.length === 1) return { to: "/jobs/$id", params: { id: String(examples[0]) } };
  if (examples.length > 1) return { to: "/jobs", search: { q: `id:${examples.join(",")}` } };
  return fallback;
}

/** "2 past deadline · 1 without a heartbeat for 1m 30s": what a server stuck count is made of. */
export function stuckBreakdown(attention: AttentionCounts): string {
  const { past_deadline, stale_heartbeat, stale_after_ms } = attention;
  return [
    past_deadline.count > 0 && `${formatNumber(past_deadline.count)} past deadline`,
    stale_heartbeat.count > 0 &&
      `${formatNumber(stale_heartbeat.count)} without a heartbeat for ${formatDuration(stale_after_ms / 1000)}`,
  ]
    .filter(Boolean)
    .join(" · ");
}

/** The distinct versions that live instances report, newest-looking last. */
export function liveVersions(runtime: RuntimeOverview): string[] {
  return [...new Set(runtime.instances.filter((i) => !i.stale).map((i) => i.version))].sort();
}

/** Problems that many queues, schedules or workers can have at once. */
type AttentionFamily =
  | "fleet:degraded"
  | "batch:failed"
  | "batch:active"
  | "queue:paused"
  | "queue:lag"
  | "queue:drift"
  | "dlq"
  | "cron:overdue"
  | "cron:paused";

interface RankedItem extends AttentionItem {
  order: number;
  weight: number;
  /** The family, and what the item is about, for when it is rolled up. */
  member?: { family: AttentionFamily; name: string };
}

/** The one item that stands for a whole family: its title and its list. */
const FAMILY_SUMMARY: Record<AttentionFamily, { title: (count: number, weight: number) => string; target: AttentionTarget }> = {
  "fleet:degraded": { title: (n) => `${formatNumber(n)} instances are unhealthy`, target: { to: "/runtime" } },
  "batch:failed": { title: (n) => `${formatNumber(n)} bulk operations failed`, target: { to: "/batch-ops" } },
  "batch:active": { title: (n) => `${formatNumber(n)} bulk operations in progress`, target: { to: "/batch-ops" } },
  "queue:paused": {
    title: (n, jobs) => `${formatNumber(n)} paused queues hold ${plural(jobs, "ready job")}`,
    target: { to: "/queues", search: { view: "paused", sort: "-ready" } },
  },
  "queue:lag": {
    title: (n) => `${formatNumber(n)} queues have jobs waiting over ${formatDuration(LAG_ATTENTION_SECONDS)}`,
    target: { to: "/queues", search: { view: "attention", sort: "-oldest" } },
  },
  "queue:drift": {
    title: (n) => `Workers declare different descriptors for ${formatNumber(n)} queues`,
    target: { to: "/queues", search: { view: "attention" } },
  },
  dlq: { title: (n, jobs) => `${plural(jobs, "dead letter")} across ${formatNumber(n)} queues`, target: { to: "/dlq" } },
  "cron:overdue": { title: (n) => `${formatNumber(n)} schedules are overdue`, target: { to: "/cron" } },
  "cron:paused": { title: (n) => `${formatNumber(n)} schedules are paused`, target: { to: "/cron" } },
};

/** Replaces each family of more than `ATTENTION_FAMILY_LIMIT` items with one
 * item, so a problem across hundreds of queues doesn't bury the others. */
function rollUp(items: RankedItem[]): RankedItem[] {
  const families = new Map<AttentionFamily, RankedItem[]>();
  for (const item of items) {
    if (item.member) families.set(item.member.family, [...(families.get(item.member.family) ?? []), item]);
  }
  const summaries: RankedItem[] = [];
  for (const [family, members] of families) {
    if (members.length <= ATTENTION_FAMILY_LIMIT) continue;
    const worst = [...members].sort((a, b) => b.weight - a.weight).slice(0, ATTENTION_FAMILY_LIMIT);
    const weight = members.reduce((sum, item) => sum + item.weight, 0);
    const { title, target } = FAMILY_SUMMARY[family];
    summaries.push({
      id: family,
      severity: members[0]!.severity,
      title: title(members.length, weight),
      detail: `${worst.map((item) => item.member!.name).join(", ")} and ${formatNumber(members.length - worst.length)} more`,
      target,
      order: members[0]!.order,
      weight,
    });
  }
  const rolledUp = new Set(summaries.map((item) => item.id));
  return [...items.filter((item) => !item.member || !rolledUp.has(item.member.family)), ...summaries];
}

/** Ranked problems, most urgent first. Inputs that failed to load are skipped. */
export function attentionItems(input: AttentionInput): AttentionItem[] {
  const { now, queues, queueRuntime, runtime, dlqDepth, batchOps, cron, failedJobs, runningJobs } = input;
  const trends = outcomeTrends(input.outcomes, input.outcomeBucketSeconds ?? 60);
  const items: RankedItem[] = [];
  const push = (order: number, weight: number, item: AttentionItem, family?: AttentionFamily, name = "") =>
    items.push({ ...item, order, weight, member: family && { family, name } });

  if (runtime) {
    const claimable = readyIn((queues ?? []).filter((q) => !q.paused));
    const ready = claimable.jobs;
    if (runtime.live_instances === 0) {
      push(0, ready, {
        id: "fleet:none-live",
        severity: ready > 0 ? "action" : "warning",
        title: "No live workers",
        detail: ready > 0 ? `${pluralReady(ready, claimable.isEstimate)} waiting and nothing is claiming them` : "Nothing is claiming jobs",
        target: { to: "/runtime" },
      });
    } else {
      for (const instance of runtime.instances.filter((i) => !i.stale && !i.healthy)) {
        push(1, 1, {
          id: `fleet:degraded:${instance.instance_id}`,
          severity: "action",
          title: `Instance ${instanceLabel(instance)} is unhealthy`,
          detail: [
            !instance.postgres_connected && "no database connection",
            !instance.poll_loop_alive && "poll loop down",
            !instance.heartbeat_alive && "heartbeat loop down",
            !instance.maintenance_alive && instance.leader && "maintenance loop down",
            instance.shutting_down && "shutting down",
          ]
            .filter(Boolean)
            .join(", ") || undefined,
          target: { to: "/runtime/$instanceId", params: { instanceId: instance.instance_id } },
        }, "fleet:degraded", instanceLabel(instance));
      }
      if (runtime.leader_instances !== 1) {
        push(6, 1, {
          id: "fleet:leader",
          severity: "warning",
          title: runtime.leader_instances === 0 ? "No maintenance leader" : `${runtime.leader_instances} maintenance leaders`,
          detail: "Expected exactly one; scheduled promotion, rescue and cron depend on it",
          target: { to: "/runtime" },
        });
      }
      const versions = liveVersions(runtime);
      if (versions.length > 1) {
        push(12, versions.length, {
          id: "fleet:versions",
          severity: "notice",
          title: `Live workers run ${versions.length} versions`,
          detail: versions.join(", "),
          target: { to: "/runtime" },
        });
      }
    }
  }

  const prune = input.controls?.prune;
  const pruning = pruneSummary(input.controls);
  if (prune && pruning?.halted) {
    push(6, 2, {
      id: "control:prune",
      severity: "warning",
      title: "Pruning is halted, so storage keeps growing",
      detail: [
        prune.requested.reason,
        `halted ${formatRelative(prune.requested.updated_at, now)}${prune.requested.actor ? ` by ${prune.requested.actor}` : ""}`,
        prune.state !== "halted" && `${pruning.label.toLowerCase()}: ${pruning.note}`,
      ]
        .filter(Boolean)
        .join(" · "),
      target: { to: "/runtime" },
    });
  } else if (input.controls?.unavailable === "row_missing") {
    push(6, 2, {
      id: "control:prune",
      severity: "warning",
      title: "Pruning is off, so storage keeps growing",
      detail: "The control row that allows it is missing from awa.runtime_controls",
      target: { to: "/runtime" },
    });
  }

  const { attention } = input;
  if (attention) {
    const { stuck, callback_timeouts: callbacks, callbacks_overdue: overdue } = attention;
    if (stuck.count > 0) {
      push(2, stuck.count, {
        id: "jobs:stuck",
        severity: "action",
        title: `${plural(stuck.count, "running job")} past deadline or without a recent heartbeat`,
        detail:
          stuckBreakdown(attention) +
          (stuck.count > stuck.examples.length ? `; opens the ${formatNumber(stuck.examples.length)} stuck longest` : ""),
        target: exampleJobsTarget(stuck.examples, { to: "/jobs", search: { state: "running" } }),
      });
    }
    if (callbacks.count > 0) {
      const minutes = attention.callback_minutes;
      push(2, callbacks.count, {
        id: "jobs:callbacks",
        severity: overdue > 0 ? "action" : "warning",
        title:
          overdue === callbacks.count
            ? `${plural(overdue, "callback")} past ${overdue === 1 ? "its" : "their"} timeout`
            : `${plural(callbacks.count, "callback")} time${callbacks.count === 1 ? "s" : ""} out within ${plural(minutes, "minute")}`,
        detail: [
          overdue > 0 &&
            overdue < callbacks.count &&
            `${formatNumber(overdue)} already past ${overdue === 1 ? "its" : "their"} timeout`,
          overdue > 0 && "Rescue hasn't reached them; check the maintenance leader",
          callbacks.count > callbacks.examples.length &&
            `Opens the ${formatNumber(callbacks.examples.length)} timing out first`,
        ]
          .filter(Boolean)
          .join(" · ") || undefined,
        target: exampleJobsTarget(callbacks.examples, { to: "/jobs", search: { state: "waiting_external" } }),
      });
    }
  } else if (runningJobs) {
    const stuck = runningJobs.filter((job) => isStuck(job, now));
    if (stuck.length > 0) {
      push(2, stuck.length, {
        id: "jobs:stuck",
        severity: "action",
        title: `${plural(stuck.length, "running job")} past deadline or without a recent heartbeat`,
        detail:
          runningJobs.length >= OVERVIEW_RUNNING_SAMPLE
            ? `Only the ${formatNumber(runningJobs.length)} newest running jobs were checked; older ones may be stuck too`
            : `Of ${plural(runningJobs.length, "running job")}`,
        target: { to: "/jobs", search: { state: "running" } },
      });
    }
  }

  if (failedJobs) {
    const sampled = failedJobs.length >= OVERVIEW_FAILED_SAMPLE;
    for (const group of groupFailures(failedJobs).slice(0, ATTENTION_FAILURE_GROUPS)) {
      push(3, group.count, {
        id: `failures:${group.kind}:${group.key}`,
        severity: "action",
        title:
          `${formatNumber(group.count)}× ${group.key} in ${kindName(failedJobs, group.kind)}` +
          (sampled ? ` among the newest ${formatNumber(failedJobs.length)} failed jobs` : ""),
        detail: group.summary,
        target: { to: "/jobs", search: { state: "failed", q: `kind:${group.kind}` } },
      });
    }
  }

  if (failureRateRising(trends.failureRate)) {
    const { current, previous } = trends.failureRate!;
    push(3, current.failed, {
      id: "jobs:failure-rate",
      severity: "warning",
      title: `Failure rate rose to ${formatPercent(current.rate!)} in the last hour`,
      detail: `${formatNumber(current.failed)} of ${plural(current.finished, "finished job")} failed, against ${formatPercent(previous.rate!)} the hour before`,
      target: { to: "/jobs", search: { state: "failed" } },
    });
  }

  if (batchOps) {
    for (const op of batchOps) {
      if (op.state === "failed" && now - new Date(op.finalized_at ?? op.updated_at).getTime() < BATCH_FAILURE_WINDOW_MS) {
        push(4, 1, {
          id: `batch:failed:${op.id}`,
          severity: "action",
          title: `Bulk ${op.op_kind.replace(/_/g, " ")} failed`,
          detail: op.last_error ?? undefined,
          target: { to: "/batch-ops/$id", params: { id: op.id } },
        }, "batch:failed", op.op_kind.replace(/_/g, " "));
      } else if (ACTIVE_BATCH_STATES.has(op.state)) {
        push(13, 1, {
          id: `batch:active:${op.id}`,
          severity: "notice",
          title: `Bulk ${op.op_kind.replace(/_/g, " ")} ${op.state}`,
          detail: op.total_matched !== null ? `${formatNumber(op.processed + op.skipped + op.errored)} of ${formatNumber(op.total_matched)} done` : undefined,
          target: { to: "/batch-ops/$id", params: { id: op.id } },
        }, "batch:active", op.op_kind.replace(/_/g, " "));
      }
    }
  }

  if (queues) {
    for (const q of queues) {
      if (q.paused && q.available > 0) {
        push(5, q.available, {
          id: `queue:paused:${q.queue}`,
          severity: "warning",
          title: `${queueName(queues, q.queue)} is paused with ${pluralReady(q.available, q.available_is_estimate)}`,
          detail: [
            (q.paused_at || q.paused_by) && pausedLabel(q, now),
            q.lag_seconds !== null && `Oldest has waited ${formatDuration(q.lag_seconds)}`,
          ].filter(Boolean).join(" · ") || undefined,
          target: { to: "/queues/$name", params: { name: q.queue } },
        }, "queue:paused", queueName(queues, q.queue));
      } else if (!q.paused && q.lag_seconds !== null && q.lag_seconds >= LAG_ATTENTION_SECONDS) {
        push(7, q.lag_seconds, {
          id: `queue:lag:${q.queue}`,
          severity: "warning",
          title: `${queueName(queues, q.queue)}: oldest ready job has waited ${formatDuration(q.lag_seconds)}`,
          detail: pluralReady(q.available, q.available_is_estimate),
          target: { to: "/queues/$name/jobs", params: { name: q.queue }, search: { state: "available" } },
        }, "queue:lag", queueName(queues, q.queue));
      }
      if (q.descriptor_mismatch) {
        push(11, 1, {
          id: `queue:drift:${q.queue}`,
          severity: "notice",
          title: `${queueName(queues, q.queue)}: workers declare different descriptors`,
          target: { to: "/queues/$name", params: { name: q.queue } },
        }, "queue:drift", queueName(queues, q.queue));
      }
    }
  }

  if (dlqDepth) {
    for (const row of dlqDepth.by_queue) {
      if (row.count <= 0) continue;
      push(8, row.count, {
        id: `dlq:${row.queue}`,
        severity: "warning",
        title: `${plural(row.count, "dead letter")} in ${queueName(queues, row.queue)}`,
        target: { to: "/queues/$name/dlq", params: { name: row.queue } },
      }, "dlq", queueName(queues, row.queue));
    }
  }

  if (queueRuntime) {
    const mismatched = queueRuntime.filter((q) => q.config_mismatch);
    if (mismatched.length === 1) {
      const q = mismatched[0]!;
      push(9, 1, {
        id: `queue:config:${q.queue}`,
        severity: "warning",
        title: `${queueName(queues, q.queue)}: workers run different configs`,
        target: { to: "/queues/$name/config", params: { name: q.queue } },
      });
    } else if (mismatched.length > 1) {
      push(9, mismatched.length, {
        id: "queue:config",
        severity: "warning",
        title: `Workers run different configs for ${mismatched.length} queues`,
        detail: mismatched.map((q) => queueName(queues, q.queue)).join(", "),
        target: { to: "/runtime" },
      });
    }
  }

  if (cron) {
    for (const schedule of cron) {
      if (schedule.retired_at) continue;
      if (isOverdue(schedule, now)) {
        push(10, 1, {
          id: `cron:overdue:${schedule.name}`,
          severity: "warning",
          title: `Schedule ${schedule.name} is overdue`,
          detail: "Its next fire has passed without an enqueue; check the maintenance leader",
          target: { to: "/cron/$name", params: { name: schedule.name } },
        }, "cron:overdue", schedule.name);
      } else if (schedule.paused_at) {
        push(14, 1, {
          id: `cron:paused:${schedule.name}`,
          severity: "notice",
          title: `Schedule ${schedule.name} is paused`,
          detail: schedule.paused_by ? `By ${schedule.paused_by}` : undefined,
          target: { to: "/cron/$name", params: { name: schedule.name } },
        }, "cron:paused", schedule.name);
      }
    }
  }

  return rollUp(items)
    .sort(
      (a, b) =>
        SEVERITY_ORDER[a.severity] - SEVERITY_ORDER[b.severity] || a.order - b.order || b.weight - a.weight
    )
    .map(({ order: _order, weight: _weight, member: _member, ...item }) => item);
}

/** Ready jobs over some queues; an estimate when any queue's count is one. */
export interface ReadyCount {
  jobs: number;
  isEstimate: boolean;
}

function readyIn(queues: QueueOverview[]): ReadyCount {
  return {
    jobs: queues.reduce((sum, q) => sum + q.available, 0),
    isEstimate: queues.some((q) => q.available > 0 && q.available_is_estimate === true),
  };
}

function pluralReady(jobs: number, isEstimate?: boolean): string {
  return `${isEstimate ? "≈" : ""}${plural(jobs, "ready job")}`;
}

/** One figure of the health strip and the line under it; null where unknown. */
export interface HealthFigures {
  /** Ready jobs in unpaused queues. */
  ready: ReadyCount | null;
  /** The longest wait among unpaused queues' ready jobs. */
  oldestReady: { seconds: number; queue: string } | null;
  /** Ready jobs held in paused queues, and how many such queues. */
  pausedReady: (ReadyCount & { queues: number }) | null;
  /** The queue with the most retryable jobs. */
  topRetrying: { queue: string; count: number } | null;
  /** Jobs completed in the last hour across queues. */
  completedLastHour: number | null;
  /** Failed share of finished jobs, last hour and the one before; null
   * unless the outcome counts cover both hours. */
  failureRate: OutcomeTrends["failureRate"];
  /** Dead letters from the last hour still in the DLQ; null unless covered. */
  deadLetteredLastHour: number | null;
  /** The queue with the most dead letters. */
  topDeadLetters: { queue: string; count: number } | null;
  /** Stuck running jobs: counted over every job by the server, or found
   * among the running sample, with the sample's size, from a server without
   * the attention counts. */
  stuck:
    | { source: "server"; count: number; examples: number[]; breakdown: string }
    | { source: "sample"; count: number; sampled: number }
    | null;
  /** Bulk operations still changing jobs. */
  activeBatchOps: number | null;
  /** The newest failed bulk operation within the failure window. */
  latestFailedBatchOp: BatchOperation | null;
}

export function healthFigures(input: AttentionInput): HealthFigures {
  const { now, queues, dlqDepth, batchOps, runningJobs, attention } = input;
  const trends = outcomeTrends(input.outcomes, input.outcomeBucketSeconds ?? 60);
  let oldestReady: HealthFigures["oldestReady"] = null;
  let topRetrying: HealthFigures["topRetrying"] = null;
  for (const q of queues ?? []) {
    if (!q.paused && q.available > 0 && q.lag_seconds !== null && (!oldestReady || q.lag_seconds > oldestReady.seconds)) {
      oldestReady = { seconds: q.lag_seconds, queue: q.queue };
    }
    if (q.retryable > 0 && (!topRetrying || q.retryable > topRetrying.count)) {
      topRetrying = { queue: q.queue, count: q.retryable };
    }
  }
  const pausedQueues = (queues ?? []).filter((q) => q.paused && q.available > 0);
  const topDlq = [...(dlqDepth?.by_queue ?? [])].sort((a, b) => b.count - a.count)[0];
  const failedOps = (batchOps ?? [])
    .filter((op) => op.state === "failed" && now - new Date(op.finalized_at ?? op.updated_at).getTime() < BATCH_FAILURE_WINDOW_MS)
    .sort((a, b) => (b.finalized_at ?? b.updated_at).localeCompare(a.finalized_at ?? a.updated_at));
  return {
    ready: queues ? readyIn(queues.filter((q) => !q.paused)) : null,
    oldestReady,
    pausedReady: queues
      ? { ...readyIn(pausedQueues), queues: pausedQueues.length }
      : null,
    topRetrying,
    completedLastHour: queues ? queues.reduce((sum, q) => sum + q.completed_last_hour, 0) : null,
    failureRate: trends.failureRate,
    deadLetteredLastHour: trends.deadLetteredLastHour,
    topDeadLetters: topDlq && topDlq.count > 0 ? topDlq : null,
    stuck: attention
      ? {
          source: "server",
          count: attention.stuck.count,
          examples: attention.stuck.examples,
          breakdown: stuckBreakdown(attention),
        }
      : runningJobs
        ? { source: "sample", count: runningJobs.filter((job) => isStuck(job, now)).length, sampled: runningJobs.length }
        : null,
    activeBatchOps: batchOps ? batchOps.filter((op) => ACTIVE_BATCH_STATES.has(op.state)).length : null,
    latestFailedBatchOp: failedOps[0] ?? null,
  };
}

/**
 * Failed jobs still in the jobs tables. The server's `failed` counts include
 * dead letters, so a figure shown beside a dead-letter count subtracts them.
 */
export function liveFailedCount(failed: number, deadLetters: number | null | undefined): number {
  return Math.max(0, failed - (deadLetters ?? 0));
}

/**
 * How pressing a queue's figures are, and 0 for a queue with nothing to look
 * at. `deadLetters` is null when their depth is unknown, which leaves a queue
 * ranked by all its failed jobs.
 */
export function queueAttentionScore(q: QueueOverview, deadLetters: number | null): number {
  return (
    liveFailedCount(q.failed, deadLetters) * 3 +
    (deadLetters ?? 0) * 2 +
    q.retryable +
    (q.paused && q.available > 0 ? q.available : 0) +
    (!q.paused && (q.lag_seconds ?? 0) >= LAG_ATTENTION_SECONDS ? q.available : 0)
  );
}

/**
 * Queues with something to look at, most pressing first. `liveFailed` is the
 * queue's failed jobs less its dead letters, and null when the dead-letter
 * depth is unknown, since the server's `failed` includes dead letters. Such a
 * queue is still ranked by all its failed jobs.
 */
export function queuesNeedingAttention(
  queues: QueueOverview[],
  dlqDepth: DlqDepthResponse | undefined,
  limit: number
): (QueueOverview & { deadLetters: number | null; liveFailed: number | null })[] {
  const dlq = new Map((dlqDepth?.by_queue ?? []).map((row) => [row.queue, row.count]));
  return queues
    .map((q) => ({
      ...q,
      deadLetters: dlqDepth ? dlq.get(q.queue) ?? 0 : null,
      liveFailed: dlqDepth ? liveFailedCount(q.failed, dlq.get(q.queue)) : null,
      score: queueAttentionScore(q, dlqDepth ? dlq.get(q.queue) ?? 0 : null),
    }))
    .filter((q) => q.score > 0)
    .sort((a, b) => b.score - a.score)
    .slice(0, limit)
    .map(({ score: _score, ...q }) => q);
}
