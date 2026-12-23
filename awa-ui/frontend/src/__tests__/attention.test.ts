import { describe, expect, it } from "vitest";
import {
  attentionItems,
  exampleJobsTarget,
  failureRateRising,
  healthFigures,
  isStuck,
  liveFailedCount,
  outcomeTrends,
  queuesNeedingAttention,
  type AttentionInput,
} from "@/lib/attention";
import { pruneSummary } from "@/lib/controls";
import { FAILURE_RATE_ATTENTION, OVERVIEW_FAILED_SAMPLE, OVERVIEW_RUNNING_SAMPLE } from "@/lib/constants";
import { formatPercent } from "@/lib/number";
import type {
  AttentionCounts,
  BatchOperation,
  CronJobRow,
  JobOutcomes,
  JobRow,
  QueueOverview,
  PruneControlStatus,
  RuntimeControls,
  RuntimeInstance,
  RuntimeOverview,
} from "@/lib/api";

const NOW = Date.parse("2026-11-28T12:00:00Z");
const ago = (ms: number) => new Date(NOW - ms).toISOString();

function queue(overrides: Partial<QueueOverview> = {}): QueueOverview {
  return {
    queue: "default",
    display_name: null,
    description: null,
    owner: null,
    docs_url: null,
    tags: [],
    extra: null,
    descriptor_last_seen_at: null,
    descriptor_stale: false,
    descriptor_mismatch: false,
    total_queued: 0,
    scheduled: 0,
    available: 0,
    retryable: 0,
    running: 0,
    failed: 0,
    waiting_external: 0,
    completed_last_hour: 0,
    lag_seconds: null,
    paused: false,
    ...overrides,
  };
}

function instance(overrides: Partial<RuntimeInstance> = {}): RuntimeInstance {
  return {
    instance_id: "i-1",
    hostname: "worker-1",
    pid: 1,
    version: "0.7.0",
    started_at: ago(3600_000),
    last_seen_at: ago(1000),
    snapshot_interval_ms: 10_000,
    stale: false,
    healthy: true,
    postgres_connected: true,
    poll_loop_alive: true,
    heartbeat_alive: true,
    maintenance_alive: true,
    shutting_down: false,
    leader: true,
    global_max_workers: null,
    queues: [],
    ...overrides,
  };
}

function runtime(instances: RuntimeInstance[]): RuntimeOverview {
  const live = instances.filter((i) => !i.stale);
  return {
    total_instances: instances.length,
    live_instances: live.length,
    stale_instances: instances.length - live.length,
    healthy_instances: live.filter((i) => i.healthy).length,
    leader_instances: live.filter((i) => i.leader).length,
    instances,
  };
}

function job(overrides: Partial<JobRow> = {}): JobRow {
  return {
    id: 1,
    kind: "send_email",
    queue: "default",
    args: {},
    state: "failed",
    priority: 2,
    attempt: 1,
    max_attempts: 5,
    run_at: ago(0),
    heartbeat_at: null,
    deadline_at: null,
    attempted_at: null,
    finalized_at: null,
    created_at: ago(0),
    errors: null,
    metadata: {},
    tags: [],
    progress: null,
    callback_id: null,
    callback_timeout_at: null,
    callback_filter: null,
    callback_on_complete: null,
    callback_on_fail: null,
    callback_transform: null,
    original_priority: 2,
    queue_descriptor: null,
    kind_descriptor: null,
    ...overrides,
  };
}

function batchOp(overrides: Partial<BatchOperation> = {}): BatchOperation {
  return {
    id: "op-1",
    op_kind: "retry",
    filter: { queue: "default" },
    spec: {},
    state: "completed",
    submitted_by: "ui",
    submitted_at: ago(60_000),
    started_at: ago(60_000),
    finalized_at: ago(30_000),
    cursor: null,
    total_matched: 10,
    processed: 10,
    skipped: 0,
    errored: 0,
    last_error: null,
    runner_instance: null,
    retention_until: null,
    updated_at: ago(30_000),
    ...overrides,
  };
}

function schedule(overrides: Partial<CronJobRow> = {}): CronJobRow {
  return {
    owner_id: null,
    retired_at: null,
    retired_by: null,
    retired_revision: null,
    name: "nightly",
    cron_expr: "0 0 * * *",
    timezone: "UTC",
    kind: "report",
    queue: "default",
    args: {},
    priority: 2,
    max_attempts: 3,
    tags: [],
    metadata: {},
    last_enqueued_at: null,
    next_fire_at: new Date(NOW + 3600_000).toISOString(),
    created_at: ago(0),
    updated_at: ago(0),
    paused_at: null,
    paused_by: null,
    ...overrides,
  };
}

const ids = (input: AttentionInput) => attentionItems(input).map((item) => item.id);

describe("attentionItems", () => {
  it("is empty when nothing is wrong", () => {
    expect(
      attentionItems({
        now: NOW,
        queues: [queue({ available: 3, lag_seconds: 1 })],
        queueRuntime: [],
        runtime: runtime([instance()]),
        dlqDepth: { total: 0, by_queue: [] },
        batchOps: [batchOp()],
        cron: [schedule()],
        failedJobs: [],
        runningJobs: [job({ state: "running", heartbeat_at: ago(1000) })],
      })
    ).toEqual([]);
  });

  it("flags a paused queue only while it holds ready jobs", () => {
    const items = attentionItems({
      now: NOW,
      queues: [queue({ queue: "imports", paused: true, available: 140, lag_seconds: 540 }), queue({ queue: "idle", paused: true })],
    });
    expect(items.map((i) => i.id)).toEqual(["queue:paused:imports"]);
    expect(items[0]).toMatchObject({
      severity: "warning",
      title: "imports is paused with 140 ready jobs",
      detail: "Oldest has waited 9m",
      target: { to: "/queues/$name", params: { name: "imports" } },
    });
  });

  it("says when and by whom a paused queue was paused, when the server reports it", () => {
    const [item] = attentionItems({
      now: NOW,
      queues: [queue({ queue: "imports", paused: true, available: 2, lag_seconds: 60, paused_at: ago(25 * 60_000), paused_by: "ops" })],
    });
    expect(item!.detail).toBe("Paused 25m ago by ops · Oldest has waited 1m");
  });

  it("flags lag only on unpaused queues past the threshold", () => {
    expect(
      ids({
        now: NOW,
        queues: [queue({ queue: "slow", available: 5, lag_seconds: 120 }), queue({ queue: "fast", available: 5, lag_seconds: 59 })],
      })
    ).toEqual(["queue:lag:slow"]);
  });

  it("groups failures by kind and error class, biggest first, linking to the failed jobs of the kind", () => {
    const failed = [
      job({ id: 3, kind: "charge", errors: [{ error: "GatewayTimeout: slow", attempt: 4 }] }),
      job({ id: 2, kind: "charge", errors: [{ error: "GatewayTimeout: slower", attempt: 4 }] }),
      job({ id: 1, kind: "sync", errors: [{ error: "KeyError: 'x'", attempt: 5 }] }),
    ];
    const items = attentionItems({ now: NOW, failedJobs: failed });
    expect(items.map((i) => i.title)).toEqual(["2× GatewayTimeout in charge", "1× KeyError in sync"]);
    expect(items[0]).toMatchObject({
      severity: "action",
      detail: "GatewayTimeout: slow",
      target: { to: "/jobs", search: { state: "failed", q: "kind:charge" } },
    });
  });

  it("lists dead letters per queue, linking to the queue's tab", () => {
    const items = attentionItems({
      now: NOW,
      queues: [queue({ queue: "billing", display_name: "Billing" })],
      dlqDepth: { total: 5, by_queue: [{ queue: "billing", count: 4 }, { queue: "email", count: 1 }, { queue: "none", count: 0 }] },
    });
    expect(items.map((i) => i.title)).toEqual(["4 dead letters in Billing", "1 dead letter in email"]);
    expect(items[0]!.target).toEqual({ to: "/queues/$name/dlq", params: { name: "billing" } });
  });

  it("reports no live workers as an action when work is ready", () => {
    const items = attentionItems({
      now: NOW,
      runtime: runtime([instance({ stale: true })]),
      queues: [queue({ available: 2 })],
    });
    expect(items[0]).toMatchObject({ id: "fleet:none-live", severity: "action" });
    expect(attentionItems({ now: NOW, runtime: runtime([]), queues: [] })[0]).toMatchObject({ severity: "warning" });
  });

  it("reports unhealthy instances, leader drift and mixed versions, but not stale instances", () => {
    const items = attentionItems({
      now: NOW,
      runtime: runtime([
        instance({ instance_id: "a", leader: false, healthy: false, poll_loop_alive: false }),
        instance({ instance_id: "b", leader: false, version: "0.7.1" }),
        instance({ instance_id: "c", stale: true, version: "0.6.0" }),
      ]),
    });
    expect(items.map((i) => i.id)).toEqual(["fleet:degraded:a", "fleet:leader", "fleet:versions"]);
    expect(items[0]!.detail).toBe("poll loop down");
    expect(items[2]!.detail).toBe("0.7.0, 0.7.1");
  });

  it("counts stuck running jobs past their deadline or heartbeat", () => {
    const running = [
      job({ id: 1, state: "running", deadline_at: ago(1000) }),
      job({ id: 2, state: "running", heartbeat_at: ago(5 * 60_000) }),
      job({ id: 3, state: "running", heartbeat_at: ago(5000) }),
      job({ id: 4, state: "running", heartbeat_at: null }),
    ];
    const items = attentionItems({ now: NOW, runningJobs: running });
    expect(items).toHaveLength(1);
    expect(items[0]).toMatchObject({
      id: "jobs:stuck",
      title: "2 running jobs past deadline or without a recent heartbeat",
      detail: "Of 4 running jobs",
    });
  });

  it("says when the running jobs checked for stuck ones are only the newest", () => {
    const running = Array.from({ length: OVERVIEW_RUNNING_SAMPLE }, (_, i) =>
      job({ id: i + 1, state: "running", heartbeat_at: i === 0 ? ago(5 * 60_000) : ago(1000) })
    );
    const [item] = attentionItems({ now: NOW, runningJobs: running });
    expect(item!.detail).toBe(
      `Only the ${OVERVIEW_RUNNING_SAMPLE} newest running jobs were checked; older ones may be stuck too`
    );
  });

  it("says a failure count comes from the newest failed jobs when the sample is full", () => {
    const failed = Array.from({ length: OVERVIEW_FAILED_SAMPLE }, (_, i) =>
      job({ id: i + 1, kind: "charge", errors: [{ error: "GatewayTimeout: slow", attempt: 4 }] })
    );
    expect(attentionItems({ now: NOW, failedJobs: failed }).map((i) => i.title)).toEqual([
      `${OVERVIEW_FAILED_SAMPLE}× GatewayTimeout in charge among the newest ${OVERVIEW_FAILED_SAMPLE} failed jobs`,
    ]);
  });

  it("shows recent failed bulk operations as actions and running ones as notices", () => {
    const items = attentionItems({
      now: NOW,
      batchOps: [
        batchOp({ id: "old", state: "failed", finalized_at: ago(48 * 3600_000) }),
        batchOp({ id: "new", state: "failed", last_error: "boom" }),
        batchOp({ id: "run", state: "running", processed: 2, total_matched: 10 }),
      ],
    });
    expect(items.map((i) => [i.id, i.severity, i.detail])).toEqual([
      ["batch:failed:new", "action", "boom"],
      ["batch:active:run", "notice", "2 of 10 done"],
    ]);
  });

  it("flags overdue schedules as warnings and paused ones as notices, skipping retired ones", () => {
    expect(
      ids({
        now: NOW,
        cron: [
          schedule({ name: "late", next_fire_at: ago(5 * 60_000) }),
          schedule({ name: "held", paused_at: ago(0) }),
          schedule({ name: "gone", retired_at: ago(0), paused_at: ago(0) }),
        ],
      })
    ).toEqual(["cron:overdue:late", "cron:paused:held"]);
  });

  it("names a failing kind by its display name", () => {
    const items = attentionItems({
      now: NOW,
      failedJobs: [job({ kind: "charge", kind_descriptor: { display_name: "Charge invoice", description: null, owner: null, docs_url: null, tags: [], extra: null }, errors: [{ error: "Boom: x" }] })],
    });
    expect(items[0]!.title).toBe("1× Boom in Charge invoice");
  });

  it("folds config mismatch on several queues into one item", () => {
    const summary = (queue: string) => ({ queue, instance_count: 2, live_instances: 2, stale_instances: 0, healthy_instances: 2, total_in_flight: 0, overflow_held_total: null, config_mismatch: true, config: null });
    const items = attentionItems({ now: NOW, queues: [queue({ queue: "a", display_name: "A" })], queueRuntime: [summary("a"), summary("b")] });
    expect(items).toHaveLength(1);
    expect(items[0]).toMatchObject({ id: "queue:config", title: "Workers run different configs for 2 queues", detail: "A, b", target: { to: "/runtime" } });
  });

  it("flags config mismatch and descriptor drift", () => {
    expect(
      ids({
        now: NOW,
        queues: [queue({ queue: "q", descriptor_mismatch: true })],
        queueRuntime: [
          { queue: "q", instance_count: 2, live_instances: 2, stale_instances: 0, healthy_instances: 2, total_in_flight: 0, overflow_held_total: null, config_mismatch: true, config: null },
        ],
      })
    ).toEqual(["queue:config:q", "queue:drift:q"]);
  });

  it("orders by severity, then by rule, then by size", () => {
    expect(
      ids({
        now: NOW,
        queues: [queue({ queue: "p", paused: true, available: 1 })],
        dlqDepth: { total: 1, by_queue: [{ queue: "a", count: 1 }, { queue: "b", count: 9 }] },
        failedJobs: [job({ errors: [{ error: "Boom: x" }] })],
        cron: [schedule({ paused_at: ago(0) })],
      })
    ).toEqual(["failures:send_email:Boom", "queue:paused:p", "dlq:b", "dlq:a", "cron:paused:nightly"]);
  });
});

describe("families of attention items", () => {
  const lagging = (count: number) =>
    Array.from({ length: count }, (_, i) => queue({ queue: `q${i}`, available: 1, lag_seconds: 100 + i }));

  it("lists three queues one by one and rolls up four", () => {
    expect(attentionItems({ now: NOW, queues: lagging(3) }).map((i) => i.id)).toEqual([
      "queue:lag:q2",
      "queue:lag:q1",
      "queue:lag:q0",
    ]);
    expect(attentionItems({ now: NOW, queues: lagging(4) })).toEqual([
      {
        id: "queue:lag",
        severity: "warning",
        title: "4 queues have jobs waiting over 1m",
        detail: "q3, q2, q1 and 1 more",
        target: { to: "/queues", search: { view: "attention", sort: "-oldest" } },
      },
    ]);
  });

  it("adds up the jobs of a family and leaves small families alone", () => {
    const by_queue = Array.from({ length: 300 }, (_, i) => ({ queue: `d${i}`, count: 10 }));
    const items = attentionItems({
      now: NOW,
      queues: [queue({ queue: "held", paused: true, available: 5 })],
      dlqDepth: { total: 3000, by_queue },
    });
    expect(items.map((i) => i.title)).toEqual([
      "held is paused with 5 ready jobs",
      "3,000 dead letters across 300 queues",
    ]);
  });
});

describe("the prune control", () => {
  const status = (overrides: Partial<PruneControlStatus>, halt_id: string | null = "h-1"): RuntimeControls => ({
    prune: {
      requested: { halt_id, reason: "lock pressure", actor: "ops", updated_at: ago(2 * 3600_000) },
      state: "halted",
      runtimes: [],
      unobserving_runtimes: [],
      leader_eligible_runtimes: 1,
      ...overrides,
    },
    unavailable: null,
  });
  const items = (controls: RuntimeControls | null) => attentionItems({ now: NOW, controls });

  it("warns while a halt stands, with who, why and since when", () => {
    expect(items(status({}))).toEqual([
      {
        id: "control:prune",
        severity: "warning",
        title: "Pruning is halted, so storage keeps growing",
        detail: "lock pressure · halted 2h ago by ops",
        target: { to: "/runtime" },
      },
    ]);
  });

  it("says when workers haven't confirmed the halt", () => {
    const worker = { instance_id: "i", hostname: "old", pid: 1, version: "0.6.1", live: true, observation_status: "missing" };
    const controls = status({ state: "unconfirmed", runtimes: [worker], unobserving_runtimes: [worker] });
    expect(items(controls)[0]!.detail).toContain("halt unconfirmed: 1 worker can't confirm it");
    expect(pruneSummary(status({ state: "unconfirmed" }))!.note).toBe("no live workers");
  });

  it("is quiet when pruning runs, when its status can't be read and on an older server", () => {
    expect(items(status({ state: "running" }, null))).toEqual([]);
    expect(items(status({ state: "degraded" }, null))).toEqual([]);
    expect(items({ prune: null, unavailable: "not_permitted" })).toEqual([]);
    expect(items(null)).toEqual([]);
  });

  it("warns when the control row is missing, which stops pruning", () => {
    expect(items({ prune: null, unavailable: "row_missing" }).map((i) => i.id)).toEqual(["control:prune"]);
  });
});

describe("healthFigures", () => {
  it("counts ready work in unpaused queues and keeps paused queues apart", () => {
    const figures = healthFigures({
      now: NOW,
      queues: [
        queue({ queue: "a", available: 10, lag_seconds: 30, retryable: 2, completed_last_hour: 5 }),
        queue({ queue: "b", available: 5, lag_seconds: 90, retryable: 7, completed_last_hour: 1 }),
        queue({ queue: "p", available: 140, lag_seconds: 900, paused: true }),
        queue({ queue: "s", scheduled: 3000 }),
      ],
    });
    expect(figures.ready).toEqual({ jobs: 15, isEstimate: false });
    expect(figures.oldestReady).toEqual({ seconds: 90, queue: "b" });
    expect(figures.pausedReady).toEqual({ jobs: 140, isEstimate: false, queues: 1 });
    expect(figures.topRetrying).toEqual({ queue: "b", count: 7 });
    expect(figures.completedLastHour).toBe(6);
  });

  it("marks a ready count as an estimate when any counted queue's is", () => {
    const deep = queue({ queue: "deep", available: 1_000_000, available_is_estimate: true });
    const queues = [deep, queue({ queue: "held", available: 3, paused: true })];
    const figures = healthFigures({ now: NOW, queues });
    expect(figures.ready).toEqual({ jobs: 1_000_000, isEstimate: true });
    expect(figures.pausedReady).toEqual({ jobs: 3, isEstimate: false, queues: 1 });
    const items = attentionItems({ now: NOW, queues: [{ ...deep, paused: true }] });
    expect(items[0]?.title).toContain(`≈${(1_000_000).toLocaleString()} ready jobs`);
  });

  it("is null wherever a read is missing", () => {
    const figures = healthFigures({ now: NOW });
    expect(figures.ready).toBeNull();
    expect(figures.pausedReady).toBeNull();
    expect(figures.completedLastHour).toBeNull();
    expect(figures.stuck).toBeNull();
    expect(figures.activeBatchOps).toBeNull();
  });

  it("finds the busiest dead-letter queue, active bulk operations and the newest failure", () => {
    const figures = healthFigures({
      now: NOW,
      dlqDepth: { total: 5, by_queue: [{ queue: "a", count: 1 }, { queue: "b", count: 4 }] },
      batchOps: [
        batchOp({ id: "1", state: "running" }),
        batchOp({ id: "2", state: "failed", finalized_at: ago(10_000), last_error: "older" }),
        batchOp({ id: "3", state: "failed", finalized_at: ago(1_000), last_error: "newer" }),
      ],
      runningJobs: [job({ state: "running", deadline_at: ago(1) }), job({ state: "running" })],
    });
    expect(figures.topDeadLetters).toEqual({ queue: "b", count: 4 });
    expect(figures.activeBatchOps).toBe(1);
    expect(figures.latestFailedBatchOp?.last_error).toBe("newer");
    expect(figures.stuck).toEqual({ source: "sample", count: 1, sampled: 2 });
  });
});

function counts(overrides: Partial<AttentionCounts> = {}): AttentionCounts {
  const none = { count: 0, examples: [] };
  return {
    observed_at: ago(0),
    stuck: none,
    past_deadline: none,
    stale_heartbeat: none,
    heartbeat_interval_ms: 30_000,
    heartbeat_interval_source: "default",
    stale_after_ms: 90_000,
    callback_timeouts: none,
    callbacks_overdue: 0,
    callback_minutes: 10,
    ...overrides,
  };
}

describe("server attention counts", () => {
  const stuck = counts({
    stuck: { count: 7, examples: [11, 12, 13, 14, 15] },
    past_deadline: { count: 2, examples: [11, 12] },
    stale_heartbeat: { count: 6, examples: [12, 13, 14, 15, 16] },
  });

  it("count every running job rather than the newest, and link to the examples", () => {
    const items = attentionItems({ now: NOW, attention: stuck });
    expect(items).toEqual([
      {
        id: "jobs:stuck",
        severity: "action",
        title: "7 running jobs past deadline or without a recent heartbeat",
        detail: "2 past deadline · 6 without a heartbeat for 1m 30s; opens the 5 stuck longest",
        target: { to: "/jobs", search: { q: "id:11,12,13,14,15" } },
      },
    ]);
    expect(healthFigures({ now: NOW, attention: stuck }).stuck).toEqual({
      source: "server",
      count: 7,
      examples: [11, 12, 13, 14, 15],
      breakdown: "2 past deadline · 6 without a heartbeat for 1m 30s",
    });
  });

  it("take precedence over a running sample and leave it unread", () => {
    const running = [job({ id: 1, state: "running", deadline_at: ago(1000) })];
    expect(attentionItems({ now: NOW, attention: counts(), runningJobs: running })).toEqual([]);
    expect(healthFigures({ now: NOW, attention: counts() }).stuck).toMatchObject({ source: "server", count: 0 });
    // Null from an older server: the sample decides.
    expect(attentionItems({ now: NOW, attention: null, runningJobs: running }).map((i) => i.id)).toEqual(["jobs:stuck"]);
  });

  it("warn about callbacks about to time out and escalate overdue ones", () => {
    const soon = attentionItems({
      now: NOW,
      attention: counts({ callback_timeouts: { count: 3, examples: [21, 22, 23] } }),
    });
    expect(soon).toEqual([
      {
        id: "jobs:callbacks",
        severity: "warning",
        title: "3 callbacks time out within 10 minutes",
        detail: undefined,
        target: { to: "/jobs", search: { q: "id:21,22,23" } },
      },
    ]);
    const mixed = attentionItems({
      now: NOW,
      attention: counts({ callback_timeouts: { count: 8, examples: [1, 2, 3, 4, 5] }, callbacks_overdue: 2 }),
    });
    expect(mixed[0]).toMatchObject({
      severity: "action",
      title: "8 callbacks time out within 10 minutes",
      detail:
        "2 already past their timeout · Rescue hasn't reached them; check the maintenance leader · Opens the 5 timing out first",
    });
    const overdue = attentionItems({
      now: NOW,
      attention: counts({ callback_timeouts: { count: 1, examples: [9] }, callbacks_overdue: 1 }),
    });
    expect(overdue[0]).toMatchObject({
      severity: "action",
      title: "1 callback past its timeout",
      target: { to: "/jobs/$id", params: { id: "9" } },
    });
  });
});

describe("exampleJobsTarget", () => {
  it("opens one job, filters to several and falls back for none", () => {
    const fallback = { to: "/jobs", search: { state: "running" } } as const;
    expect(exampleJobsTarget([5], fallback)).toEqual({ to: "/jobs/$id", params: { id: "5" } });
    expect(exampleJobsTarget([5, 6], fallback)).toEqual({ to: "/jobs", search: { q: "id:5,6" } });
    expect(exampleJobsTarget([], fallback)).toBe(fallback);
  });
});

describe("isStuck", () => {
  it("ignores jobs that are not running", () => {
    expect(isStuck(job({ state: "failed", deadline_at: ago(1000) }), NOW)).toBe(false);
  });
});

describe("queuesNeedingAttention", () => {
  it("ranks queues with failures, dead letters, retries or held work and leaves quiet ones out", () => {
    const result = queuesNeedingAttention(
      [
        queue({ queue: "quiet", available: 3, lag_seconds: 1, scheduled: 3000 }),
        queue({ queue: "retry", retryable: 2 }),
        queue({ queue: "fail", failed: 4 }),
        queue({ queue: "held", paused: true, available: 1 }),
      ],
      { total: 1, by_queue: [{ queue: "retry", count: 1 }] },
      3
    );
    expect(result.map((q) => [q.queue, q.deadLetters])).toEqual([
      ["fail", 0],
      ["retry", 1],
      ["held", 0],
    ]);
  });

  it("counts a queue's dead letters once, not again among its failures", () => {
    const result = queuesNeedingAttention(
      [queue({ queue: "dead", failed: 10 }), queue({ queue: "live", failed: 6 })],
      { total: 10, by_queue: [{ queue: "dead", count: 10 }] },
      5
    );
    // dead: 0 live failures * 3 + 10 dead letters * 2 = 20; live: 6 * 3 = 18.
    expect(result.map((q) => [q.queue, q.liveFailed, q.deadLetters])).toEqual([
      ["dead", 0, 10],
      ["live", 6, 0],
    ]);
  });

  it("leaves live failures unknown, but still ranks by failures, when the dead-letter depth is unknown", () => {
    // The server's failed count includes dead letters, so it isn't live failures.
    const result = queuesNeedingAttention(
      [queue({ queue: "a", failed: 4 }), queue({ queue: "b", retryable: 1 })],
      undefined,
      5
    );
    expect(result.map((q) => [q.queue, q.liveFailed, q.deadLetters])).toEqual([
      ["a", null, null],
      ["b", null, null],
    ]);
  });
});

describe("liveFailedCount", () => {
  it("subtracts dead letters from failed jobs, never below zero", () => {
    expect(liveFailedCount(10, 3)).toBe(7);
    expect(liveFailedCount(2, 5)).toBe(0);
    expect(liveFailedCount(4, undefined)).toBe(4);
    expect(liveFailedCount(4, null)).toBe(4);
  });
});

/** An Overview input with nothing loaded but the time. */
const input = (): AttentionInput => ({ now: NOW });

/** Two hours of one-minute buckets ending with the minute of NOW, with the
 * given per-minute counts in each hour. The terminal series is covered from
 * `coveredSince` and dead letters from `deadLetteredSince`, each the first
 * bucket unless given; a series is null before its coverage. */
function outcomes(
  previous: { completed?: number; failed?: number; dead_lettered?: number },
  current: { completed?: number; failed?: number; dead_lettered?: number },
  coveredSince?: number,
  deadLetteredSince?: number,
): JobOutcomes {
  const first = NOW - 119 * 60_000;
  const terminal = coveredSince ?? first;
  const dead = deadLetteredSince ?? first;
  const buckets = Array.from({ length: 120 }, (_, n) => {
    const counts = n < 60 ? previous : current;
    const at = first + n * 60_000;
    const covered = at >= terminal;
    return {
      bucket: new Date(at).toISOString(),
      completed: covered ? counts.completed ?? 0 : null,
      failed: covered ? counts.failed ?? 0 : null,
      cancelled: covered ? 0 : null,
      dead_lettered: at >= dead ? counts.dead_lettered ?? 0 : null,
    };
  });
  return {
    covered_since: new Date(terminal).toISOString(),
    dead_lettered_covered_since: new Date(dead).toISOString(),
    buckets: buckets.filter((b) => Date.parse(b.bucket) >= Math.min(terminal, dead)),
  };
}

describe("outcomeTrends", () => {
  it("compares the last hour's failed share with the hour before's", () => {
    const trends = outcomeTrends(outcomes({ completed: 9, failed: 1 }, { completed: 3, failed: 1, dead_lettered: 2 }), 60);
    expect(trends.failureRate).toEqual({
      current: { finished: 240, failed: 60, rate: 0.25 },
      previous: { finished: 600, failed: 60, rate: 0.1 },
    });
    expect(trends.deadLetteredLastHour).toBe(120);
  });

  it("leaves out an hour a series does not cover, never reading null buckets as zero", () => {
    // Both series covered from halfway through the previous hour.
    const half = outcomes({ failed: 1 }, { completed: 1 }, NOW - 89 * 60_000, NOW - 89 * 60_000);
    expect(outcomeTrends(half, 60)).toEqual({ failureRate: null, deadLetteredLastHour: 0 });
    // Both covered from inside the last hour.
    const recent = outcomes({ failed: 1 }, { dead_lettered: 1 }, NOW - 30 * 60_000, NOW - 30 * 60_000);
    expect(outcomeTrends(recent, 60)).toEqual({ failureRate: null, deadLetteredLastHour: null });
  });

  it("uses each series' own coverage", () => {
    // Terminal rows pruned to the last few minutes, dead letters covered throughout.
    const busy = outcomes({ dead_lettered: 1 }, { completed: 5, dead_lettered: 2 }, NOW - 5 * 60_000);
    expect(outcomeTrends(busy, 60)).toEqual({ failureRate: null, deadLetteredLastHour: 120 });
    // Dead letters covered only recently, the terminal series throughout.
    const fresh = outcomes({ completed: 1 }, { completed: 1, dead_lettered: 1 }, undefined, NOW - 10 * 60_000);
    const trends = outcomeTrends(fresh, 60);
    expect(trends.deadLetteredLastHour).toBeNull();
    expect(trends.failureRate?.current).toEqual({ finished: 60, failed: 0, rate: 0 });
  });

  it("has no failure rate without terminal coverage, as either engine reports today", () => {
    const reserved = { ...outcomes({}, { dead_lettered: 2 }, NOW + 3600_000), covered_since: null };
    expect(outcomeTrends(reserved, 60)).toEqual({ failureRate: null, deadLetteredLastHour: 120 });
  });

  it("keeps dead letters out of the failure rate", () => {
    const trends = outcomeTrends(outcomes({ completed: 1 }, { completed: 1, dead_lettered: 5 }), 60);
    expect(trends.failureRate?.current).toEqual({ finished: 60, failed: 0, rate: 0 });
  });

  it("is empty without outcomes or buckets, as from an older server", () => {
    const empty = { failureRate: null, deadLetteredLastHour: null };
    expect(outcomeTrends(null, 60)).toEqual(empty);
    expect(outcomeTrends(undefined, 60)).toEqual(empty);
    const at = new Date(NOW).toISOString();
    expect(outcomeTrends({ covered_since: at, dead_lettered_covered_since: at, buckets: [] }, 60)).toEqual(empty);
  });

  it("has no rate for an hour in which no job finished", () => {
    const trends = outcomeTrends(outcomes({}, { failed: 1 }), 60);
    expect(trends.failureRate?.previous).toEqual({ finished: 0, failed: 0, rate: null });
    expect(trends.failureRate?.current.rate).toBe(1);
  });
});

describe("failureRateRising", () => {
  const trend = (current: [number, number], previous: [number, number]) => ({
    current: { finished: current[1], failed: current[0], rate: current[1] ? current[0] / current[1] : null },
    previous: { finished: previous[1], failed: previous[0], rate: previous[1] ? previous[0] / previous[1] : null },
  });
  const { minFailed, minRate, factor } = FAILURE_RATE_ATTENTION;

  it("needs enough failures, a high enough rate and a sharp enough rise", () => {
    expect(failureRateRising(trend([40, 400], [5, 500]))).toBe(true);
    // Rate just at both thresholds.
    expect(failureRateRising(trend([minFailed, minFailed / minRate], [1, (factor * minFailed) / minRate]))).toBe(true);
    // Too few failures, however high the rate.
    expect(failureRateRising(trend([minFailed - 1, minFailed], [0, 100]))).toBe(false);
    // A low rate, however sharp the rise.
    expect(failureRateRising(trend([30, 1000], [1, 1000]))).toBe(false);
    // High but steady.
    expect(failureRateRising(trend([60, 400], [40, 400]))).toBe(false);
  });

  it("does not compare against an hour with no finished jobs or an uncovered one", () => {
    expect(failureRateRising(trend([50, 100], [0, 0]))).toBe(false);
    expect(failureRateRising(null)).toBe(false);
  });
});

describe("failure rate in the Overview", () => {
  it("raises a warning when the failure rate rises sharply, linking to failed jobs", () => {
    const items = attentionItems({ ...input(), outcomes: outcomes({ completed: 99, failed: 1 }, { completed: 8, failed: 2 }) });
    const item = items.find((i) => i.id === "jobs:failure-rate");
    expect(item).toEqual({
      id: "jobs:failure-rate",
      severity: "warning",
      title: "Failure rate rose to 20% in the last hour",
      detail: "120 of 600 finished jobs failed, against 1% the hour before",
      target: { to: "/jobs", search: { state: "failed" } },
    });
  });

  it("stays quiet for a steady rate, an uncovered hour, no terminal coverage or an older server", () => {
    const steady = outcomes({ completed: 8, failed: 2 }, { completed: 8, failed: 2 });
    const uncovered = outcomes({ completed: 99, failed: 1 }, { completed: 8, failed: 2 }, NOW - 60 * 60_000);
    const reserved = { ...outcomes({}, {}, NOW + 3600_000), covered_since: null };
    for (const value of [steady, uncovered, reserved, null]) {
      expect(attentionItems({ ...input(), outcomes: value }).map((i) => i.id)).not.toContain("jobs:failure-rate");
    }
  });

  it("gives the strip both hours' rates and the last hour's dead letters still in the DLQ", () => {
    const figures = healthFigures({ ...input(), outcomes: outcomes({ completed: 1 }, { completed: 3, failed: 1, dead_lettered: 1 }) });
    expect(figures.failureRate?.current.rate).toBe(0.25);
    expect(figures.failureRate?.previous.rate).toBe(0);
    expect(figures.deadLetteredLastHour).toBe(60);
    expect(healthFigures(input())).toMatchObject({ failureRate: null, deadLetteredLastHour: null });
  });
});

describe("formatPercent", () => {
  it("keeps one decimal below ten percent", () => {
    expect(formatPercent(0)).toBe("0%");
    expect(formatPercent(0.0004)).toBe("<0.1%");
    expect(formatPercent(0.004)).toBe("0.4%");
    expect(formatPercent(0.01)).toBe("1%");
    expect(formatPercent(0.025)).toBe("2.5%");
    expect(formatPercent(0.384)).toBe("38%");
    expect(formatPercent(1)).toBe("100%");
  });
});
