//! Internal OpenTelemetry metric definitions shared across Awa crates.
//!
//! `AwaMetrics` is the single source of truth for Awa's OTel metric names and
//! attribute sets. It lives in this crate (rather than in `awa-worker`) so
//! `awa-ui` and `awa-cli` callers can emit the same counters as the worker
//! without pulling in the dispatcher/runtime crate graph.
//!
//! Metrics are published via the global OTel meter provider — callers
//! configure their exporter (Prometheus, OTLP, etc.) before starting the
//! client.
//!
//! All metrics use the `awa` meter name and follow OpenTelemetry naming and
//! unit guidance:
//! - Dot-separated hierarchical namespaces (`awa.job.*`, `awa.dispatch.*`)
//! - Singular nouns for namespaces (not pluralized)
//! - Units declared via `.with_unit()` using UCUM notation
//! - No unit suffix in metric names (exporters append automatically)
//!
//! Metric-name string constants live in [`names`] for tests asserting
//! against an OTLP exporter.

use awa_model::storage::StorageStatus;
use opentelemetry::metrics::{Counter, Gauge, Histogram, Meter, UpDownCounter};
use std::time::Duration;

/// Public metric-name constants. Useful for tests asserting against an OTLP
/// exporter without copy-pasting string literals.
pub mod names {
    pub const JOB_INSERTED: &str = "awa.job.inserted";
    pub const ENQUEUE_BATCH_SIZE: &str = "awa.enqueue.batch_size";
    pub const ENQUEUE_DURATION: &str = "awa.enqueue.duration";
    pub const JOB_COMPLETED: &str = "awa.job.completed";
    pub const JOB_FAILED: &str = "awa.job.failed";
    pub const JOB_RETRIED: &str = "awa.job.retried";
    pub const COMPLETION_DEADLOCK_RETRY: &str = "awa.completion.deadlock_retry";
    pub const COMPLETION_RECONNECT_RETRY: &str = "awa.completion.reconnect_retry";
    pub const STAGED_FOLLOW_UPS_DISCARDED: &str = "awa.job.staged_follow_ups_discarded";
    pub const JOB_OUTPUT_RECORDED: &str = "awa.job.output_recorded";
    pub const JOB_OUTPUT_SIZE: &str = "awa.job.output_size";
    pub const JOB_OUTPUT_DROPPED: &str = "awa.job.output_dropped";
    pub const STAGED_FOLLOW_UPS_COMMITTED: &str = "awa.job.staged_follow_ups_committed";
    pub const JOB_CANCELLED: &str = "awa.job.cancelled";
    pub const JOB_CLAIMED: &str = "awa.job.claimed";
    pub const JOB_DURATION: &str = "awa.job.duration";
    pub const JOB_IN_FLIGHT: &str = "awa.job.in_flight";
    pub const JOB_WAIT_DURATION: &str = "awa.job.wait_duration";
    pub const JOB_WAITING_EXTERNAL: &str = "awa.job.waiting_external";
    pub const JOB_DLQ_MOVED: &str = "awa.job.dlq_moved";
    pub const JOB_DLQ_RETRIED: &str = "awa.job.dlq_retried";
    pub const JOB_DLQ_PURGED: &str = "awa.job.dlq_purged";
    pub const JOB_DLQ_DEPTH: &str = "awa.job.dlq_depth";
    pub const QUEUE_DEPTH: &str = "awa.queue.depth";
    pub const QUEUE_LAG: &str = "awa.queue.lag";
    pub const QUEUE_WORKER_IN_USE: &str = "awa.queue.worker.in_use";
    pub const QUEUE_WORKER_CAPACITY: &str = "awa.queue.worker.capacity";
    pub const QUEUE_FLEET_SHARE_STALE: &str = "awa.queue.fleet_share.stale";
    pub const QUEUE_DUE_LAG: &str = "awa.queue.due.lag";
    pub const QUEUE_DUE_DEPTH: &str = "awa.queue.due.depth";
    pub const QUEUE_INFO: &str = "awa.queue.info";
    pub const JOB_KIND_INFO: &str = "awa.job_kind.info";
    pub const RUNTIME_INFO: &str = "awa.runtime.info";
    pub const CRON_FIRE_DELAY: &str = "awa.cron.fire.delay";
    pub const DISPATCH_CLAIM_BATCHES: &str = "awa.dispatch.claim_batches";
    pub const DISPATCH_WAKEUPS: &str = "awa.dispatch.wakeups";
    pub const DISPATCH_WAKE_TO_CLAIM_DURATION: &str = "awa.dispatch.wake_to_claim_duration";
    pub const DISPATCH_CAPACITY_AVAILABLE: &str = "awa.dispatch.capacity_available";
    pub const DISPATCH_EMPTY_CLAIMS: &str = "awa.dispatch.empty_claims";
    pub const DISPATCH_UNUSED_PERMITS: &str = "awa.dispatch.unused_permits";
    pub const DISPATCH_RATE_LIMITED: &str = "awa.dispatch.rate_limited";
    pub const DISPATCH_CLAIM_BATCH_SIZE: &str = "awa.dispatch.claim_batch_size";
    pub const DISPATCH_CLAIM_DURATION: &str = "awa.dispatch.claim_duration";
    pub const DISPATCH_RING_PIN_ESCALATED_CLAIMS: &str = "awa.dispatch.ring_pin_escalated_claims";
    pub const DISPATCH_RING_PIN_ESCALATION_OVERFLOWS: &str =
        "awa.dispatch.ring_pin_escalation_overflows";
    pub const COMPLETION_FLUSHES: &str = "awa.completion.flushes";
    pub const COMPLETION_FLUSH_BATCH_SIZE: &str = "awa.completion.flush_batch_size";
    pub const COMPLETION_FLUSH_DURATION: &str = "awa.completion.flush_duration";
    pub const HEARTBEAT_BATCHES: &str = "awa.heartbeat.batches";
    pub const HEARTBEAT_PASS_DURATION: &str = "awa.heartbeat.pass.duration";
    pub const MAINTENANCE_RESCUES: &str = "awa.maintenance.rescues";
    pub const MAINTENANCE_RESCUE_PASS_SIZE: &str = "awa.maintenance.rescue.pass_size";
    pub const MAINTENANCE_RESCUE_OLDEST_AGE: &str = "awa.maintenance.rescue.oldest_attempt_age";
    pub const MAINTENANCE_LEADER: &str = "awa.maintenance.leader";
    pub const MAINTENANCE_LEADER_ELIGIBLE: &str = "awa.maintenance.leader_eligible";
    pub const MAINTENANCE_LEADER_ELIGIBLE_RUNTIMES: &str =
        "awa.maintenance.leader_eligible_runtimes";
    pub const MAINTENANCE_PROMOTE_BATCHES: &str = "awa.maintenance.promote_batches";
    pub const MAINTENANCE_PROMOTE_BATCH_SIZE: &str = "awa.maintenance.promote_batch_size";
    pub const MAINTENANCE_PROMOTE_DURATION: &str = "awa.maintenance.promote_duration";
    pub const MAINTENANCE_PROMOTE_LANE_CONTENTION: &str = "awa.maintenance.promote.lane_contention";
    pub const MAINTENANCE_BRANCH_DURATION: &str = "awa.maintenance.branch.duration";
    pub const MAINTENANCE_BRANCH_RUNNING_AGE: &str = "awa.maintenance.branch.running_age";
    pub const MAINTENANCE_BRANCH_OVERRUN: &str = "awa.maintenance.branch.overrun";
    pub const MAINTENANCE_ROTATE_ATTEMPTS: &str = "awa.maintenance.rotate.attempts";
    pub const MAINTENANCE_ROTATE_SKIPPED_ROWS: &str = "awa.maintenance.rotate.skipped_rows";
    pub const MAINTENANCE_PRUNE_ATTEMPTS: &str = "awa.maintenance.prune.attempts";
    pub const MAINTENANCE_PRUNE_SKIPPED_ROWS: &str = "awa.maintenance.prune.skipped_rows";
    pub const MAINTENANCE_PRUNE_PINNED_READY_AGE: &str = "awa.maintenance.prune.pinned_ready_age";
    pub const MAINTENANCE_PRUNE_DURATION: &str = "awa.maintenance.prune.duration";
    pub const MAINTENANCE_PRUNE_CLAIM_CURSOR_ADVANCES: &str =
        "awa.maintenance.prune.claim_cursor_advances";
    pub const MAINTENANCE_PRUNE_PARKED_ROWS: &str = "awa.maintenance.prune.parked_rows";
    pub const MAINTENANCE_PRUNE_PARKED_ATTEMPTS: &str = "awa.maintenance.prune.parked_attempts";
    pub const STORAGE_TRANSITION_READY: &str = "awa.storage.transition_ready";
    pub const STORAGE_CANONICAL_LIVE_BACKLOG: &str = "awa.storage.canonical_live_backlog";
    pub const STORAGE_LIVE_RUNTIME_CAPABILITY: &str = "awa.storage.live_runtime_capability";
    pub const STORAGE_STATE: &str = "awa.storage.state";
    pub const STORAGE_RING_LEDGER: &str = "awa.storage.ring_ledger";
    pub const RING_CURRENT_SLOT: &str = "awa.ring.current_slot";
    pub const RING_GENERATION: &str = "awa.ring.generation";
}

const WAIT_DURATION_BUCKETS_SECONDS: [f64; 14] = [
    0.001, 0.005, 0.010, 0.025, 0.050, 0.100, 0.250, 0.500, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0,
];

/// Latency histograms for sub-millisecond-to-seconds operations (claim,
/// wake-to-claim, completion flush, promote), 0.5 ms to 30 s.
const LATENCY_BUCKETS_SECONDS: [f64; 15] = [
    0.0005, 0.001, 0.0025, 0.005, 0.010, 0.025, 0.050, 0.100, 0.250, 0.500, 1.0, 2.5, 5.0, 10.0,
    30.0,
];

/// Job execution time, 1 ms to 1 hour.
const JOB_DURATION_BUCKETS_SECONDS: [f64; 16] = [
    0.001, 0.005, 0.010, 0.050, 0.100, 0.500, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0, 300.0, 600.0,
    1800.0, 3600.0,
];

/// Batch sizes, capacities and row counts, powers of two up to 8192.
const COUNT_BUCKETS: [f64; 15] = [
    0.0, 1.0, 2.0, 4.0, 8.0, 16.0, 32.0, 64.0, 128.0, 256.0, 512.0, 1024.0, 2048.0, 4096.0, 8192.0,
];

/// Awa worker metrics backed by OpenTelemetry.
#[derive(Clone)]
pub struct AwaMetrics {
    /// Reconciliation decisions, labelled by bounded outcome/refusal reason.
    pub cron_reconciliation_decisions: Counter<u64>,
    /// Schedules retired automatically after fleet convergence.
    pub cron_retired: Counter<u64>,

    /// Total jobs inserted.
    pub jobs_inserted: Counter<u64>,
    /// Per-batch size distribution for the direct queue-storage COPY enqueue
    /// path (`QueueStorage::enqueue_params_copy` / Python
    /// `Client.enqueue_many_copy`). Lets producers see how chunky their
    /// batches actually land — useful when a target enqueue rate isn't being
    /// hit and you need to disambiguate "batches are tiny" from "batches are
    /// slow."
    pub enqueue_batch_size: Histogram<u64>,
    /// Per-batch wall-clock duration for the direct queue-storage COPY
    /// enqueue path. Pair with [`enqueue_batch_size`](Self::enqueue_batch_size)
    /// to read jobs-per-second and per-batch latency in one Grafana row.
    pub enqueue_duration_seconds: Histogram<f64>,
    /// Total jobs completed successfully.
    pub jobs_completed: Counter<u64>,
    /// Total jobs that failed (terminal).
    pub jobs_failed: Counter<u64>,
    /// Total jobs marked retryable.
    pub jobs_retried: Counter<u64>,
    /// Finalize transactions Postgres aborted to break a lock cycle and the
    /// executor re-ran. A non-zero rate means job transitions are still
    /// waiting on each other somewhere in the hot path.
    pub completion_deadlock_retries: Counter<u64>,
    /// Finalize retries started after database writes became unavailable,
    /// including connection failures, pool timeouts, and read-only failover.
    /// This counts retries, not successful recoveries.
    pub completion_reconnect_retries: Counter<u64>,
    /// Follow-ups a handler staged (ADR-046) and then discarded by returning
    /// `WaitForCallback`, which parks the job without completing it.
    pub staged_follow_ups_discarded: Counter<u64>,
    /// Outputs (ADR-048) published with an attempt's transition, by outcome:
    /// `completed` for the job's output, `failed` for an error entry.
    pub job_output_recorded: Counter<u64>,
    /// Size of published outputs, in bytes of JSON text.
    pub job_output_size: Histogram<u64>,
    /// Outputs a handler recorded that were not published, by reason.
    pub job_output_dropped: Counter<u64>,
    /// Staged follow-ups (ADR-046) whose completion committed, by
    /// `awa.follow_up.result`: `inserted`, or `duplicate` when a job with
    /// the same unique key already existed.
    pub staged_follow_ups_committed: Counter<u64>,
    /// Total jobs cancelled.
    pub jobs_cancelled: Counter<u64>,
    /// Total jobs claimed (dequeued) for execution.
    pub jobs_claimed: Counter<u64>,
    /// Number of dispatcher claim queries executed.
    pub claim_batches: Counter<u64>,
    /// Number of dispatcher wake-ups by reason.
    pub dispatch_wakeups: Counter<u64>,
    /// Time from wake-up to the first claim attempt.
    pub dispatch_wake_to_claim_seconds: Histogram<f64>,
    /// Number of permits available when a dispatcher wake is processed.
    pub dispatch_capacity_available: Histogram<u64>,
    /// Number of wakes that found no jobs despite available capacity.
    pub dispatch_empty_claims: Counter<u64>,
    /// Number of pre-acquired permits released unused after a claim round.
    pub dispatch_unused_permits: Counter<u64>,
    /// Number of wakes that were blocked by rate limiting.
    pub dispatch_rate_limited: Counter<u64>,
    /// Number of claims made with an aging interval shortened because a lane
    /// of the queue pins the queue ring.
    pub dispatch_ring_pin_escalated_claims: Counter<u64>,
    /// Number of claims made with an escalated aging interval that failed on
    /// a row older than the interval allows and were made again with the
    /// configured interval.
    pub dispatch_ring_pin_escalation_overflows: Counter<u64>,
    /// Claim batch size distribution.
    pub claim_batch_size: Histogram<u64>,
    /// Claim query duration.
    pub claim_duration_seconds: Histogram<f64>,
    /// Job execution duration.
    pub job_duration_seconds: Histogram<f64>,
    /// Number of completion batch flushes executed.
    pub completion_flushes: Counter<u64>,
    /// Completion flush batch size distribution.
    pub completion_flush_batch_size: Histogram<u64>,
    /// Completion flush duration.
    pub completion_flush_duration_seconds: Histogram<f64>,
    /// Number of scheduled/retryable promotion batches executed.
    pub promotion_batches: Counter<u64>,
    /// Promotion batch size distribution.
    pub promotion_batch_size: Histogram<u64>,
    /// Promotion query duration.
    pub promotion_duration_seconds: Histogram<f64>,
    /// Promotion lanes whose locks were busy past the leader's wait budget,
    /// attributed to (state, queue, outcome): `handed_off` to a dedicated
    /// waiter, `waiter_limit` when every waiter was busy, `waiter_timed_out`
    /// when a waiter's own budget ran out.
    pub promotion_lane_contention: Counter<u64>,
    /// Current in-flight jobs (can go up and down).
    pub jobs_in_flight: UpDownCounter<i64>,
    /// Total heartbeat batches sent.
    pub heartbeat_batches: Counter<u64>,
    /// Time one pass takes to refresh every attempt the runtime holds; not
    /// recorded when it holds none. An attempt can go without a heartbeat
    /// for about the interval plus this, so rescue takes live attempts once
    /// that passes the staleness.
    pub heartbeat_pass_duration_seconds: Histogram<f64>,
    /// Total maintenance rescue operations.
    pub maintenance_rescues: Counter<u64>,
    /// Attempts rescued per queue-storage rescue pass, attributed by
    /// `awa.rescue.kind` and why the pass stopped (`awa.rescue.pass_end`).
    pub maintenance_rescue_pass_size: Histogram<u64>,
    /// Age of the oldest attempt the latest queue-storage rescue pass
    /// rescued, per `awa.rescue.kind`; 0 when it rescued nothing. Rescue
    /// works oldest claim first, so a value well above the heartbeat
    /// staleness or deadline means a backlog of abandoned claims.
    pub maintenance_rescue_oldest_attempt_age_seconds: Gauge<f64>,
    /// Whether this runtime holds the maintenance leader lock (1) or not
    /// (0), by `awa.runtime.instance_id`, so several clients in one process
    /// each keep a series of their own. Summed over a fleet it should be 1:
    /// 0 means no runtime runs promotion, rescue or prune, and more than 1
    /// for longer than a handover means two leaders.
    pub maintenance_leader: Gauge<i64>,
    /// Whether this runtime contends for maintenance leadership (1) or was
    /// started with `maintenance_leader(false)` (0).
    pub maintenance_leader_eligible: Gauge<i64>,
    /// Live runtimes, not shutting down, that may take maintenance
    /// leadership, as seen by a runtime that has opted out. Only opted-out
    /// runtimes record it; 0 means nothing visible will take leadership.
    pub maintenance_leader_eligible_runtimes: Gauge<i64>,
    /// Total jobs parked for external callback.
    pub jobs_waiting_external: Counter<u64>,
    /// Current queue depth per state — how many jobs are in each state per queue.
    pub queue_depth: Gauge<i64>,
    /// Queue lag — age of the oldest available job per queue.
    pub queue_lag_seconds: Gauge<f64>,
    /// Worker slots of a queue held by attempts in this runtime: a handler
    /// running, or a finished handler waiting for finalizer capacity.
    pub queue_worker_in_use: Gauge<i64>,
    /// 1 while this runtime starts jobs on its share of the queue's fleet
    /// rate limit although its snapshot is past the stale cutoff, so the
    /// other runtimes have taken up that share too.
    pub queue_fleet_share_stale: Gauge<i64>,
    /// Worker slots this runtime can give a queue: `max_workers` in
    /// hard-reserved mode, `min_workers` plus the whole overflow pool in
    /// weighted mode.
    pub queue_worker_capacity: Gauge<i64>,
    /// Age of the oldest deferred job that is due but not yet promoted, per
    /// queue and `awa.job.state` (`scheduled` or `retryable`); 0 when none
    /// is due. The deferred counterpart of [`queue_lag_seconds`]: it grows
    /// when promotion stops, which `awa.queue.depth{state="scheduled"}`
    /// cannot tell from work scheduled for later.
    ///
    /// [`queue_lag_seconds`]: Self::queue_lag_seconds
    pub queue_due_lag_seconds: Gauge<f64>,
    /// Deferred jobs that are due but not yet promoted, per queue and
    /// `awa.job.state` (`scheduled` or `retryable`).
    pub queue_due_depth: Gauge<i64>,
    /// Time from job creation to claim — the user-visible queuing latency.
    pub wait_duration_seconds: Histogram<f64>,
    /// Total jobs moved into the Dead Letter Queue.
    pub dlq_moved: Counter<u64>,
    /// Total jobs retried out of the Dead Letter Queue.
    pub dlq_retried: Counter<u64>,
    /// Total DLQ rows purged.
    pub dlq_purged: Counter<u64>,
    /// Current DLQ depth per queue.
    pub dlq_depth: Gauge<i64>,
    /// Info gauge for declared queue descriptors — value is always 1, the
    /// useful payload is the attribute set (display_name, owner, tags).
    /// Dashboards join it into throughput / latency panels with a
    /// `* on(awa_job_queue) group_left(awa_queue_display_name, awa_queue_owner)`
    /// Prometheus expression, which keeps descriptor fields out of the
    /// high-cardinality per-metric label set.
    pub queue_info: Gauge<i64>,
    /// Info gauge for declared job-kind descriptors. Same pattern as
    /// [`queue_info`][Self::queue_info].
    pub job_kind_info: Gauge<i64>,
    /// Always `1`, one series per runtime, with the awa version it runs.
    pub runtime_info: Gauge<i64>,
    /// Time from a periodic job's scheduled fire time to its enqueue.
    pub cron_fire_delay_seconds: Histogram<f64>,
    /// Readiness gauge for storage transition actions such as
    /// `enter_mixed_transition` and `finalize` (1 = ready, 0 = blocked).
    pub storage_transition_ready: Gauge<i64>,
    /// Current canonical live backlog observed by queue-storage-capable runtimes.
    pub storage_canonical_live_backlog: Gauge<i64>,
    /// Current live runtime count per reported storage capability.
    pub storage_live_runtime_capability: Gauge<i64>,
    /// One-hot info gauge for the current storage transition state and engines.
    pub storage_state: Gauge<i64>,
    /// Whether the storage rings keep their cursors in the ledger (1), so that
    /// 0.6 workers can't turn them, or still in the columns 0.6 uses (0). Only
    /// the maintenance leader reports it and a former leader repeats its last
    /// value, so take the maximum.
    pub storage_ring_ledger: Gauge<i64>,
    /// Maintenance ring rotation attempts, attributed to (ring, outcome,
    /// blocker). For Rotated outcomes the `awa.ring.blocker` attribute is
    /// "none"; for SkippedBusy it carries the per-ring blocker label
    /// ("queue.ready_rows", "queue.claim_attempt_batches",
    /// "queue.done_rows", "queue.tombstone_rows", "queue.ready_segments",
    /// "queue.receipt_completion_batch_rows",
    /// "queue.receipt_completion_tombstone_rows",
    /// "queue.terminal_delta_rows", "lease.rows", "claim.rows",
    /// "claim.closure_rows", "claim.closure_batch_rows"). One increment per
    /// non-zero blocker means a single SkippedBusy with multiple populated
    /// fields emits multiple events; that's intentional so dashboards can
    /// attribute blame independently.
    pub maintenance_rotate_attempts: Counter<u64>,
    /// Magnitudes of the per-blocker row counts when a rotation is
    /// SkippedBusy. Histogram so dashboards can show whether the ring is
    /// pinned by handfuls of stragglers or by mountains of unfinished work.
    pub maintenance_rotate_skipped_rows: Histogram<u64>,
    /// Maintenance ring prune attempts, attributed to (ring, outcome, reason).
    /// Outcomes: `pruned`, `noop`, `blocked` (the exclusive locks were not
    /// available within the prune lock timeout), `skipped_active`,
    /// `already_pruned`, `backed_off` (the tick skipped prune after repeated
    /// `skipped_active` results) and `error`. reason="none" except for
    /// `skipped_active`, which carries the SkipReason discriminator (e.g.
    /// "queue.active_leases", "queue.pending_ready", "claim.open").
    pub maintenance_prune_attempts: Counter<u64>,
    /// Magnitude of the reason count when prune returns SkippedActive.
    pub maintenance_prune_skipped_rows: Histogram<u64>,
    /// While queue prune skips the oldest sealed queue ring slot with reason
    /// `queue.pending_ready`, the age of the first pending ready row of each
    /// lane holding that slot, by `awa.job.queue`, `awa.job.priority` and
    /// `awa.queue.enqueue_shard`. A lane drops to 0 once it no longer pins the
    /// slot. Updated when queue prune runs and, while a lane pins the slot, at
    /// least every 15 seconds or queue rotation tick, whichever is longer.
    pub maintenance_prune_pinned_ready_age_seconds: Gauge<f64>,
    /// Successful destructive prune phase latency, attributed by ring and
    /// phase (`lock`, `truncate`, `commit`).
    pub maintenance_prune_duration_seconds: Histogram<f64>,
    /// Claim-cursor advances the maintenance leader made, or failed to make,
    /// over the spent head rows (tombstoned or already claimed) of a lane
    /// pinning the oldest sealed queue ring slot, by `awa.job.queue`,
    /// `awa.job.priority`, `awa.queue.enqueue_shard` and `awa.ring.outcome`
    /// (`advanced` or `failed`). One per lane per attempt, however many rows
    /// it passed.
    pub maintenance_prune_claim_cursor_advances: Counter<u64>,
    /// Unclaimed ready rows the maintenance leader moved out of the oldest
    /// sealed queue ring slot into a parked slot, by `awa.job.queue`,
    /// `awa.job.priority` and `awa.queue.enqueue_shard`.
    pub maintenance_prune_parked_rows: Counter<u64>,
    /// Long-running attempts the maintenance leader moved out of the queue,
    /// claim and lease rings.
    pub maintenance_prune_parked_attempts: Counter<u64>,
    /// Per-branch wall-clock duration for the maintenance leader's main
    /// `tokio::select!` loop, attributed by `awa.maintenance.branch`. Records
    /// the time from the moment a select arm fires to the moment its body
    /// returns — so each sample is the body's contribution to head-of-line
    /// delay for every other branch on the same loop. Dashboards alert on
    /// `histogram_quantile(0.99, ...)` per branch to see whether any one
    /// branch is dominating select-loop time. Issue #242.
    pub maintenance_branch_duration_seconds: Histogram<f64>,
    /// Age of a maintenance branch's run in progress on the leader, `0`
    /// between runs. The duration histogram only sees runs that end.
    pub maintenance_branch_running_age_seconds: Gauge<f64>,
    /// Counter of "delayed tick" transitions per maintenance branch. One
    /// increment is emitted when a branch fires after running longer than
    /// its own tick interval in the previous iteration — i.e. the timer
    /// was already overdue at the moment it fired. Emits on transition
    /// (on-time -> delayed) only, not on every subsequent overrun tick,
    /// so a sustained slow branch produces one event per "overrun episode"
    /// rather than one per tick. Fleets alert on this rather than
    /// scraping the matching `tracing::warn!` line. Issue #242.
    pub maintenance_branch_overrun_total: Counter<u64>,
    /// Current ring `current_slot` per ring, sampled from each rotate call.
    /// The slot number itself isn't meaningful but the rate of advance is —
    /// dashboards plot `rate(slot_changes)` to see whether rotation is
    /// healthy or pinned.
    pub ring_current_slot: Gauge<i64>,
    /// Current ring `generation` per ring. Always-increasing; dashboards
    /// show its derivative as "rotations per minute".
    pub ring_generation: Gauge<i64>,
}

impl AwaMetrics {
    /// Create metrics from an OpenTelemetry meter.
    ///
    /// Instrument names come from [`names`] so the public constants and the
    /// registered instruments can't drift — a rename in `names::*` updates
    /// the registration too.
    pub fn new(meter: &Meter) -> Self {
        Self {
            cron_reconciliation_decisions: meter.u64_counter("awa.cron.reconciliation.decisions").with_description("Periodic reconciliation decisions by outcome").build(),
            cron_retired: meter.u64_counter("awa.cron.retired").with_description("Periodic schedules retired by authoritative reconciliation").build(),
            jobs_inserted: meter
                .u64_counter(names::JOB_INSERTED)
                .with_description("Number of jobs inserted")
                .with_unit("{job}")
                .build(),
            enqueue_batch_size: meter
                .u64_histogram(names::ENQUEUE_BATCH_SIZE)
                .with_description(
                    "Direct queue-storage COPY enqueue: per-batch job count",
                )
                .with_unit("{job}")
                .with_boundaries(COUNT_BUCKETS.to_vec())
                .build(),
            enqueue_duration_seconds: meter
                .f64_histogram(names::ENQUEUE_DURATION)
                .with_description(
                    "Direct queue-storage COPY enqueue: per-batch wall-clock duration",
                )
                .with_unit("s")
                .with_boundaries(WAIT_DURATION_BUCKETS_SECONDS.to_vec())
                .build(),
            jobs_completed: meter
                .u64_counter(names::JOB_COMPLETED)
                .with_description("Number of jobs completed successfully")
                .with_unit("{job}")
                .build(),
            jobs_failed: meter
                .u64_counter(names::JOB_FAILED)
                .with_description("Number of jobs that failed terminally")
                .with_unit("{job}")
                .build(),
            jobs_retried: meter
                .u64_counter(names::JOB_RETRIED)
                .with_description("Number of jobs marked retryable")
                .with_unit("{job}")
                .build(),
            completion_deadlock_retries: meter
                .u64_counter(names::COMPLETION_DEADLOCK_RETRY)
                .with_description(
                    "Number of finalize transactions re-run after a deadlock abort (SQLSTATE 40P01)",
                )
                .with_unit("{transaction}")
                .build(),
            completion_reconnect_retries: meter
                .u64_counter(names::COMPLETION_RECONNECT_RETRY)
                .with_description(
                    "Number of finalize retries started after database writes became unavailable",
                )
                .with_unit("{transaction}")
                .build(),
            staged_follow_ups_discarded: meter
                .u64_counter(names::STAGED_FOLLOW_UPS_DISCARDED)
                .with_description(
                    "Number of staged follow-ups discarded because the handler parked the job with WaitForCallback",
                )
                .with_unit("{follow_up}")
                .build(),
            job_output_recorded: meter
                .u64_counter(names::JOB_OUTPUT_RECORDED)
                .with_description(
                    "Number of job outputs published with an attempt's transition (ADR-048)",
                )
                .with_unit("{output}")
                .build(),
            job_output_size: meter
                .u64_histogram(names::JOB_OUTPUT_SIZE)
                .with_description("Size of published job outputs in bytes of JSON text")
                .with_unit("By")
                .build(),
            job_output_dropped: meter
                .u64_counter(names::JOB_OUTPUT_DROPPED)
                .with_description(
                    "Number of job outputs not published: canonical storage, a schema before migration v052, an outcome that keeps none, an abandoned handler, a completion without a claim, or a recording rejected as too large or invalid",
                )
                .with_unit("{output}")
                .build(),
            staged_follow_ups_committed: meter
                .u64_counter(names::STAGED_FOLLOW_UPS_COMMITTED)
                .with_description(
                    "Number of staged follow-ups whose completion committed, inserted or skipped as duplicates",
                )
                .with_unit("{follow_up}")
                .build(),
            jobs_cancelled: meter
                .u64_counter(names::JOB_CANCELLED)
                .with_description("Number of jobs cancelled")
                .with_unit("{job}")
                .build(),
            jobs_claimed: meter
                .u64_counter(names::JOB_CLAIMED)
                .with_description("Number of jobs claimed for execution")
                .with_unit("{job}")
                .build(),
            claim_batches: meter
                .u64_counter(names::DISPATCH_CLAIM_BATCHES)
                .with_description("Number of dispatcher claim queries executed")
                .with_unit("{batch}")
                .build(),
            dispatch_wakeups: meter
                .u64_counter(names::DISPATCH_WAKEUPS)
                .with_description("Number of dispatcher wake-ups by reason")
                .with_unit("{wake}")
                .build(),
            dispatch_wake_to_claim_seconds: meter
                .f64_histogram(names::DISPATCH_WAKE_TO_CLAIM_DURATION)
                .with_description("Time from dispatcher wake-up to first claim attempt")
                .with_unit("s")
                .with_boundaries(LATENCY_BUCKETS_SECONDS.to_vec())
                .build(),
            dispatch_capacity_available: meter
                .u64_histogram(names::DISPATCH_CAPACITY_AVAILABLE)
                .with_description("Number of permits available when a dispatcher wake is processed")
                .with_unit("{permit}")
                .with_boundaries(COUNT_BUCKETS.to_vec())
                .build(),
            dispatch_empty_claims: meter
                .u64_counter(names::DISPATCH_EMPTY_CLAIMS)
                .with_description("Number of dispatcher wakes that found no jobs despite available capacity")
                .with_unit("{wake}")
                .build(),
            dispatch_unused_permits: meter
                .u64_counter(names::DISPATCH_UNUSED_PERMITS)
                .with_description("Number of pre-acquired permits released unused after claiming fewer jobs than capacity")
                .with_unit("{permit}")
                .build(),
            dispatch_rate_limited: meter
                .u64_counter(names::DISPATCH_RATE_LIMITED)
                .with_description("Number of dispatcher wakes that could not claim because of rate limiting")
                .with_unit("{wake}")
                .build(),
            dispatch_ring_pin_escalated_claims: meter
                .u64_counter(names::DISPATCH_RING_PIN_ESCALATED_CLAIMS)
                .with_description("Number of claims that returned jobs with an aging interval shortened because a lane of the queue pins the queue ring")
                .with_unit("{claim}")
                .build(),
            dispatch_ring_pin_escalation_overflows: meter
                .u64_counter(names::DISPATCH_RING_PIN_ESCALATION_OVERFLOWS)
                .with_description("Number of claims with an escalated aging interval that overflowed on an old row and were made again with the configured interval")
                .with_unit("{claim}")
                .build(),
            claim_batch_size: meter
                .u64_histogram(names::DISPATCH_CLAIM_BATCH_SIZE)
                .with_description("Dispatcher claim batch size")
                .with_unit("{job}")
                .with_boundaries(COUNT_BUCKETS.to_vec())
                .build(),
            claim_duration_seconds: meter
                .f64_histogram(names::DISPATCH_CLAIM_DURATION)
                .with_description("Dispatcher claim query duration")
                .with_unit("s")
                .with_boundaries(LATENCY_BUCKETS_SECONDS.to_vec())
                .build(),
            job_duration_seconds: meter
                .f64_histogram(names::JOB_DURATION)
                .with_description("Job execution duration")
                .with_unit("s")
                .with_boundaries(JOB_DURATION_BUCKETS_SECONDS.to_vec())
                .build(),
            completion_flushes: meter
                .u64_counter(names::COMPLETION_FLUSHES)
                .with_description("Number of completion batch flushes")
                .with_unit("{batch}")
                .build(),
            completion_flush_batch_size: meter
                .u64_histogram(names::COMPLETION_FLUSH_BATCH_SIZE)
                .with_description("Completion batch flush size")
                .with_unit("{job}")
                .with_boundaries(COUNT_BUCKETS.to_vec())
                .build(),
            completion_flush_duration_seconds: meter
                .f64_histogram(names::COMPLETION_FLUSH_DURATION)
                .with_description("Completion batch flush duration")
                .with_unit("s")
                .with_boundaries(LATENCY_BUCKETS_SECONDS.to_vec())
                .build(),
            promotion_batches: meter
                .u64_counter(names::MAINTENANCE_PROMOTE_BATCHES)
                .with_description("Number of scheduled/retryable promotion batches")
                .with_unit("{batch}")
                .build(),
            promotion_batch_size: meter
                .u64_histogram(names::MAINTENANCE_PROMOTE_BATCH_SIZE)
                .with_description("Promotion batch size")
                .with_unit("{job}")
                .with_boundaries(COUNT_BUCKETS.to_vec())
                .build(),
            promotion_duration_seconds: meter
                .f64_histogram(names::MAINTENANCE_PROMOTE_DURATION)
                .with_description("Promotion batch duration")
                .with_unit("s")
                .with_boundaries(LATENCY_BUCKETS_SECONDS.to_vec())
                .build(),
            promotion_lane_contention: meter
                .u64_counter(names::MAINTENANCE_PROMOTE_LANE_CONTENTION)
                .with_description("Promotion lanes whose locks were busy, by state/queue/outcome")
                .with_unit("{lane}")
                .build(),
            jobs_in_flight: meter
                .i64_up_down_counter(names::JOB_IN_FLIGHT)
                .with_description("Current number of in-flight jobs")
                .with_unit("{job}")
                .build(),
            heartbeat_batches: meter
                .u64_counter(names::HEARTBEAT_BATCHES)
                .with_description("Number of heartbeat batch updates sent")
                .with_unit("{batch}")
                .build(),
            heartbeat_pass_duration_seconds: meter
                .f64_histogram(names::HEARTBEAT_PASS_DURATION)
                .with_description("Time to refresh the heartbeat of every in-flight attempt")
                .with_unit("s")
                .with_boundaries(WAIT_DURATION_BUCKETS_SECONDS.to_vec())
                .build(),
            maintenance_rescues: meter
                .u64_counter(names::MAINTENANCE_RESCUES)
                .with_description("Number of jobs rescued by maintenance")
                .with_unit("{job}")
                .build(),
            maintenance_rescue_pass_size: meter
                .u64_histogram(names::MAINTENANCE_RESCUE_PASS_SIZE)
                .with_description("Attempts rescued per queue-storage rescue pass")
                .with_unit("{job}")
                .with_boundaries(COUNT_BUCKETS.to_vec())
                .build(),
            maintenance_rescue_oldest_attempt_age_seconds: meter
                .f64_gauge(names::MAINTENANCE_RESCUE_OLDEST_AGE)
                .with_description(
                    "Age of the oldest attempt rescued by the latest queue-storage rescue pass",
                )
                .with_unit("s")
                .build(),
            maintenance_leader: meter
                .i64_gauge(names::MAINTENANCE_LEADER)
                .with_description(
                    "Whether this runtime holds the maintenance leader lock (1) or not (0)",
                )
                .with_unit("{runtime}")
                .build(),
            maintenance_leader_eligible: meter
                .i64_gauge(names::MAINTENANCE_LEADER_ELIGIBLE)
                .with_description(
                    "Whether this runtime contends for maintenance leadership (1) or not (0)",
                )
                .build(),
            maintenance_leader_eligible_runtimes: meter
                .i64_gauge(names::MAINTENANCE_LEADER_ELIGIBLE_RUNTIMES)
                .with_description(
                    "Live runtimes that may take maintenance leadership, seen by an opted-out runtime",
                )
                .with_unit("{runtime}")
                .build(),
            jobs_waiting_external: meter
                .u64_counter(names::JOB_WAITING_EXTERNAL)
                .with_description("Number of jobs parked for external callback")
                .with_unit("{job}")
                .build(),
            queue_depth: meter
                .i64_gauge(names::QUEUE_DEPTH)
                .with_description("Current number of jobs per queue and state")
                .with_unit("{job}")
                .build(),
            queue_lag_seconds: meter
                .f64_gauge(names::QUEUE_LAG)
                .with_description("Age of the oldest available job per queue")
                .with_unit("s")
                .build(),
            queue_worker_in_use: meter
                .i64_gauge(names::QUEUE_WORKER_IN_USE)
                .with_description("Worker slots per queue held by attempts in this runtime")
                .with_unit("{worker}")
                .build(),
            queue_fleet_share_stale: meter
                .i64_gauge(names::QUEUE_FLEET_SHARE_STALE)
                .with_description(
                    "Whether this runtime keeps a share of the queue's fleet rate limit that the others no longer count (1) or not (0)",
                )
                .build(),
            queue_worker_capacity: meter
                .i64_gauge(names::QUEUE_WORKER_CAPACITY)
                .with_description("Worker slots per queue this runtime can run at once")
                .with_unit("{worker}")
                .build(),
            queue_due_lag_seconds: meter
                .f64_gauge(names::QUEUE_DUE_LAG)
                .with_description(
                    "Age of the oldest due, unpromoted deferred job per queue and state; 0 when none is due",
                )
                .with_unit("s")
                .build(),
            queue_due_depth: meter
                .i64_gauge(names::QUEUE_DUE_DEPTH)
                .with_description("Due, unpromoted deferred jobs per queue and state")
                .with_unit("{job}")
                .build(),
            wait_duration_seconds: meter
                .f64_histogram(names::JOB_WAIT_DURATION)
                .with_description("Time from job creation to claim")
                .with_unit("s")
                .with_boundaries(WAIT_DURATION_BUCKETS_SECONDS.to_vec())
                .build(),
            dlq_moved: meter
                .u64_counter(names::JOB_DLQ_MOVED)
                .with_description("Number of jobs moved into the Dead Letter Queue")
                .with_unit("{job}")
                .build(),
            dlq_retried: meter
                .u64_counter(names::JOB_DLQ_RETRIED)
                .with_description("Number of jobs retried out of the Dead Letter Queue")
                .with_unit("{job}")
                .build(),
            dlq_purged: meter
                .u64_counter(names::JOB_DLQ_PURGED)
                .with_description("Number of DLQ rows deleted")
                .with_unit("{job}")
                .build(),
            dlq_depth: meter
                .i64_gauge(names::JOB_DLQ_DEPTH)
                .with_description("Current Dead Letter Queue depth per queue")
                .with_unit("{job}")
                .build(),
            queue_info: meter
                .i64_gauge(names::QUEUE_INFO)
                .with_description(
                    "Declared queue descriptors (always 1; use as a label-join target)",
                )
                .with_unit("{queue}")
                .build(),
            job_kind_info: meter
                .i64_gauge(names::JOB_KIND_INFO)
                .with_description(
                    "Declared job-kind descriptors (always 1; use as a label-join target)",
                )
                .with_unit("{kind}")
                .build(),
            runtime_info: meter
                .i64_gauge(names::RUNTIME_INFO)
                .with_description("The awa version each runtime runs (always 1)")
                .with_unit("{runtime}")
                .build(),
            cron_fire_delay_seconds: meter
                .f64_histogram(names::CRON_FIRE_DELAY)
                .with_description(
                    "Time from a periodic job's scheduled fire time to its enqueue, or to a failed attempt at it",
                )
                .with_unit("s")
                .with_boundaries(JOB_DURATION_BUCKETS_SECONDS.to_vec())
                .build(),
            storage_transition_ready: meter
                .i64_gauge(names::STORAGE_TRANSITION_READY)
                .with_description("Storage transition readiness by action (1 = ready, 0 = blocked)")
                .with_unit("{state}")
                .build(),
            storage_ring_ledger: meter
                .i64_gauge(names::STORAGE_RING_LEDGER)
                .with_description("Whether the storage rings use the ledger (1) or the columns that 0.6 workers share (0)")
                .with_unit("{state}")
                .build(),
            storage_canonical_live_backlog: meter
                .i64_gauge(names::STORAGE_CANONICAL_LIVE_BACKLOG)
                .with_description("Current canonical live backlog during a storage transition")
                .with_unit("{job}")
                .build(),
            storage_live_runtime_capability: meter
                .i64_gauge(names::STORAGE_LIVE_RUNTIME_CAPABILITY)
                .with_description("Current live runtime count by reported storage capability")
                .with_unit("{runtime}")
                .build(),
            storage_state: meter
                .i64_gauge(names::STORAGE_STATE)
                .with_description(
                    "Current storage transition state and engine combination (always 1)",
                )
                .with_unit("{state}")
                .build(),
            maintenance_rotate_attempts: meter
                .u64_counter(names::MAINTENANCE_ROTATE_ATTEMPTS)
                .with_description(
                    "Ring rotation attempts by ring/outcome/blocker. Multiple increments per call when SkippedBusy has multiple non-zero blockers.",
                )
                .with_unit("{attempt}")
                .build(),
            maintenance_rotate_skipped_rows: meter
                .u64_histogram(names::MAINTENANCE_ROTATE_SKIPPED_ROWS)
                .with_description(
                    "Row count for the blocker side of a SkippedBusy rotation",
                )
                .with_unit("{row}")
                .with_boundaries(COUNT_BUCKETS.to_vec())
                .build(),
            maintenance_prune_attempts: meter
                .u64_counter(names::MAINTENANCE_PRUNE_ATTEMPTS)
                .with_description("Ring prune attempts by ring/outcome/reason")
                .with_unit("{attempt}")
                .build(),
            maintenance_prune_skipped_rows: meter
                .u64_histogram(names::MAINTENANCE_PRUNE_SKIPPED_ROWS)
                .with_description("Magnitude of the reason count on a SkippedActive prune")
                .with_unit("{row}")
                .with_boundaries(COUNT_BUCKETS.to_vec())
                .build(),
            maintenance_prune_pinned_ready_age_seconds: meter
                .f64_gauge(names::MAINTENANCE_PRUNE_PINNED_READY_AGE)
                .with_description(
                    "Age of the first pending ready row of each lane pinning the oldest sealed queue ring slot; 0 once the lane no longer pins it",
                )
                .with_unit("s")
                .build(),
            maintenance_prune_duration_seconds: meter
                .f64_histogram(names::MAINTENANCE_PRUNE_DURATION)
                .with_description(
                    "Successful ring prune latency by ring and database phase (lock/truncate/commit)",
                )
                .with_unit("s")
                .with_boundaries(WAIT_DURATION_BUCKETS_SECONDS.to_vec())
                .build(),
            maintenance_prune_claim_cursor_advances: meter
                .u64_counter(names::MAINTENANCE_PRUNE_CLAIM_CURSOR_ADVANCES)
                .with_description(
                    "Claim-cursor advances over the spent head rows of a lane pinning the oldest sealed queue ring slot",
                )
                .with_unit("{advance}")
                .build(),
            maintenance_prune_parked_rows: meter
                .u64_counter(names::MAINTENANCE_PRUNE_PARKED_ROWS)
                .with_description(
                    "Unclaimed ready rows moved out of the oldest sealed queue ring slot into a parked slot",
                )
                .with_unit("{row}")
                .build(),
            maintenance_prune_parked_attempts: meter
                .u64_counter(names::MAINTENANCE_PRUNE_PARKED_ATTEMPTS)
                .with_description(
                    "Long-running attempts moved out of the storage rings so that their slots can be reclaimed",
                )
                .with_unit("{attempt}")
                .build(),
            maintenance_branch_duration_seconds: meter
                .f64_histogram(names::MAINTENANCE_BRANCH_DURATION)
                .with_description(
                    "Per-branch wall-clock duration of the maintenance leader's tokio::select! arms",
                )
                .with_unit("s")
                .with_boundaries(WAIT_DURATION_BUCKETS_SECONDS.to_vec())
                .build(),
            maintenance_branch_running_age_seconds: meter
                .f64_gauge(names::MAINTENANCE_BRANCH_RUNNING_AGE)
                .with_description(
                    "Age of a maintenance branch's run in progress on the leader, 0 between runs",
                )
                .with_unit("s")
                .build(),
            maintenance_branch_overrun_total: meter
                .u64_counter(names::MAINTENANCE_BRANCH_OVERRUN)
                .with_description(
                    "Maintenance branch overrun episodes: a branch fired after its previous run exceeded its tick interval",
                )
                .with_unit("{episode}")
                .build(),
            ring_current_slot: meter
                .i64_gauge(names::RING_CURRENT_SLOT)
                .with_description("Current slot index per ring (queue/lease/claim)")
                .with_unit("{slot}")
                .build(),
            ring_generation: meter
                .i64_gauge(names::RING_GENERATION)
                .with_description("Current ring generation per ring; derivative is rotations/sec")
                .with_unit("{generation}")
                .build(),
        }
    }

    /// Create metrics using the global OTel meter provider with meter name "awa".
    pub fn from_global() -> Self {
        let meter = opentelemetry::global::meter("awa");
        Self::new(&meter)
    }

    /// Record a job completion with duration and attributes.
    pub fn record_job_completed(&self, kind: &str, queue: &str, duration: Duration) {
        let attrs = [
            opentelemetry::KeyValue::new("awa.job.kind", kind.to_string()),
            opentelemetry::KeyValue::new("awa.job.queue", queue.to_string()),
        ];
        self.jobs_completed.add(1, &attrs);
        self.job_duration_seconds
            .record(duration.as_secs_f64(), &attrs);
    }

    /// Record a job failure.
    pub fn record_job_failed(&self, kind: &str, queue: &str, terminal: bool) {
        let attrs = [
            opentelemetry::KeyValue::new("awa.job.kind", kind.to_string()),
            opentelemetry::KeyValue::new("awa.job.queue", queue.to_string()),
            opentelemetry::KeyValue::new("awa.job.terminal", terminal),
        ];
        self.jobs_failed.add(1, &attrs);
    }

    /// Record a job retry.
    /// Record one re-run of a finalize transaction after Postgres aborted it
    /// as a deadlock victim.
    pub fn record_completion_deadlock_retry(&self, kind: &str, queue: &str) {
        let attrs = [
            opentelemetry::KeyValue::new("awa.job.kind", kind.to_string()),
            opentelemetry::KeyValue::new("awa.job.queue", queue.to_string()),
        ];
        self.completion_deadlock_retries.add(1, &attrs);
    }

    /// Record one re-run of a finalize attempt after the database connection
    /// was lost.
    pub fn record_completion_reconnect_retry(&self, kind: &str, queue: &str) {
        let attrs = [
            opentelemetry::KeyValue::new("awa.job.kind", kind.to_string()),
            opentelemetry::KeyValue::new("awa.job.queue", queue.to_string()),
        ];
        self.completion_reconnect_retries.add(1, &attrs);
    }

    /// Record follow-ups discarded because the handler that staged them
    /// returned `WaitForCallback`.
    pub fn record_staged_follow_ups_discarded(&self, kind: &str, queue: &str, count: u64) {
        let attrs = [
            opentelemetry::KeyValue::new("awa.job.kind", kind.to_string()),
            opentelemetry::KeyValue::new("awa.job.queue", queue.to_string()),
        ];
        self.staged_follow_ups_discarded.add(count, &attrs);
    }

    /// Record an output published as the job's output (`completed`) or in
    /// an error entry (`failed`).
    pub fn record_job_output_recorded(&self, kind: &str, queue: &str, outcome: &str, bytes: u64) {
        let attrs = [
            opentelemetry::KeyValue::new("awa.job.kind", kind.to_string()),
            opentelemetry::KeyValue::new("awa.job.queue", queue.to_string()),
            opentelemetry::KeyValue::new("awa.job.outcome", outcome.to_string()),
        ];
        self.job_output_recorded.add(1, &attrs);
        self.job_output_size.record(bytes, &attrs);
    }

    /// Count an external completion's output: stored, or dropped for
    /// `dropped` (ADR-048).
    pub fn record_external_output(&self, job: &awa_model::JobRow, dropped: Option<&str>) {
        if let Some(reason) = dropped {
            self.record_job_output_dropped(&job.kind, &job.queue, reason);
        } else if let Some(output) = &job.output {
            let bytes = awa_model::output::serialized_len(output).unwrap_or(0) as u64;
            self.record_job_output_recorded(&job.kind, &job.queue, "completed", bytes);
        }
    }

    /// Record an output that was not published, by `awa.output.reason`.
    pub fn record_job_output_dropped(&self, kind: &str, queue: &str, reason: &str) {
        let attrs = [
            opentelemetry::KeyValue::new("awa.job.kind", kind.to_string()),
            opentelemetry::KeyValue::new("awa.job.queue", queue.to_string()),
            opentelemetry::KeyValue::new("awa.output.reason", reason.to_string()),
        ];
        self.job_output_dropped.add(1, &attrs);
    }

    /// Record the staged follow-ups of a completion that committed. `kind`
    /// and `queue` are the completed job's.
    pub fn record_staged_follow_ups_committed(
        &self,
        kind: &str,
        queue: &str,
        inserted: u64,
        duplicates: u64,
    ) {
        for (result, count) in [("inserted", inserted), ("duplicate", duplicates)] {
            if count > 0 {
                let attrs = [
                    opentelemetry::KeyValue::new("awa.job.kind", kind.to_string()),
                    opentelemetry::KeyValue::new("awa.job.queue", queue.to_string()),
                    opentelemetry::KeyValue::new("awa.follow_up.result", result),
                ];
                self.staged_follow_ups_committed.add(count, &attrs);
            }
        }
    }

    pub fn record_job_retried(&self, kind: &str, queue: &str) {
        let attrs = [
            opentelemetry::KeyValue::new("awa.job.kind", kind.to_string()),
            opentelemetry::KeyValue::new("awa.job.queue", queue.to_string()),
        ];
        self.jobs_retried.add(1, &attrs);
    }

    /// Record a producer batch through the direct queue-storage COPY
    /// enqueue path (`QueueStorage::enqueue_params_copy` / Python
    /// `Client.enqueue_many_copy`).
    ///
    /// `batch_size` is the row count that COPY actually wrote; `duration`
    /// is the wall-clock time the producer spent in the COPY call (start
    /// to commit), not including pre-batch row preparation.
    ///
    /// At `batch_size = 0` this is a no-op — empty batches are valid
    /// callers and don't need a metric sample.
    pub fn record_enqueue_batch(&self, queue: &str, batch_size: u64, duration: Duration) {
        if batch_size == 0 {
            return;
        }
        let attrs = [opentelemetry::KeyValue::new(
            "awa.job.queue",
            queue.to_string(),
        )];
        self.enqueue_batch_size.record(batch_size, &attrs);
        self.enqueue_duration_seconds
            .record(duration.as_secs_f64(), &attrs);
    }

    /// Record a job claimed from queue.
    ///
    /// Use this for the canonical engine, which has no per-shard
    /// concept. The queue-storage engine uses
    /// [`record_job_claimed_by_shard`][Self::record_job_claimed_by_shard]
    /// so dashboards can read per-shard fairness directly.
    pub fn record_job_claimed(&self, queue: &str, batch_size: u64) {
        let attrs = [opentelemetry::KeyValue::new(
            "awa.job.queue",
            queue.to_string(),
        )];
        self.jobs_claimed.add(batch_size, &attrs);
    }

    /// Record a job claimed from queue, decorated with the enqueue shard.
    ///
    /// Used by the queue-storage path so dashboards can sum
    /// `awa.job.claimed` by `awa.enqueue.shard` and confirm the claim
    /// ordering is rotating across shards rather than starving the
    /// higher-numbered ones. At `enqueue_shards > 1` this is the only
    /// fairness signal that the operator gets from telemetry alone; at
    /// `enqueue_shards = 1` the attribute is always `0` and the series
    /// is identical to the un-decorated form.
    ///
    /// Call sites must not double-emit — invoke either this OR
    /// `record_job_claimed`, never both for the same claim, or the
    /// `awa.job.claimed` total will count each claim twice when
    /// dashboards sum across all attribute combinations.
    pub fn record_job_claimed_by_shard(&self, queue: &str, enqueue_shard: i16, batch_size: u64) {
        if batch_size == 0 {
            return;
        }
        let attrs = [
            opentelemetry::KeyValue::new("awa.job.queue", queue.to_string()),
            opentelemetry::KeyValue::new("awa.enqueue.shard", enqueue_shard as i64),
        ];
        self.jobs_claimed.add(batch_size, &attrs);
    }

    /// Record a dispatcher claim query batch and its latency.
    pub fn record_claim_batch(&self, queue: &str, batch_size: u64, duration: Duration) {
        let attrs = [opentelemetry::KeyValue::new(
            "awa.job.queue",
            queue.to_string(),
        )];
        self.claim_batches.add(1, &attrs);
        self.claim_batch_size.record(batch_size, &attrs);
        self.claim_duration_seconds
            .record(duration.as_secs_f64(), &attrs);
    }

    /// Record a dispatcher wake-up reason.
    pub fn record_dispatch_wake(&self, queue: &str, reason: &str) {
        let attrs = [
            opentelemetry::KeyValue::new("awa.job.queue", queue.to_string()),
            opentelemetry::KeyValue::new("awa.dispatch.reason", reason.to_string()),
        ];
        self.dispatch_wakeups.add(1, &attrs);
    }

    /// Record time from wake-up to the first claim attempt.
    pub fn record_dispatch_wake_to_claim(&self, queue: &str, reason: &str, duration: Duration) {
        let attrs = [
            opentelemetry::KeyValue::new("awa.job.queue", queue.to_string()),
            opentelemetry::KeyValue::new("awa.dispatch.reason", reason.to_string()),
        ];
        self.dispatch_wake_to_claim_seconds
            .record(duration.as_secs_f64(), &attrs);
    }

    /// Record how many permits were available on a dispatcher wake.
    pub fn record_dispatch_capacity_available(&self, queue: &str, reason: &str, permits: u64) {
        let attrs = [
            opentelemetry::KeyValue::new("awa.job.queue", queue.to_string()),
            opentelemetry::KeyValue::new("awa.dispatch.reason", reason.to_string()),
        ];
        self.dispatch_capacity_available.record(permits, &attrs);
    }

    /// Record a dispatcher wake that found no jobs.
    pub fn record_dispatch_empty_claim(&self, queue: &str, reason: &str) {
        let attrs = [
            opentelemetry::KeyValue::new("awa.job.queue", queue.to_string()),
            opentelemetry::KeyValue::new("awa.dispatch.reason", reason.to_string()),
        ];
        self.dispatch_empty_claims.add(1, &attrs);
    }

    /// Record permits released unused after a claim round.
    pub fn record_dispatch_unused_permits(&self, queue: &str, count: u64) {
        let attrs = [opentelemetry::KeyValue::new(
            "awa.job.queue",
            queue.to_string(),
        )];
        self.dispatch_unused_permits.add(count, &attrs);
    }

    /// Record a wake that could not claim because of rate limiting.
    pub fn record_dispatch_rate_limited(&self, queue: &str, reason: &str) {
        let attrs = [
            opentelemetry::KeyValue::new("awa.job.queue", queue.to_string()),
            opentelemetry::KeyValue::new("awa.dispatch.reason", reason.to_string()),
        ];
        self.dispatch_rate_limited.add(1, &attrs);
    }

    /// Record a claim made with an aging interval shortened because a lane of
    /// the queue pins the queue ring.
    pub fn record_dispatch_ring_pin_escalated_claim(&self, queue: &str) {
        let attrs = [opentelemetry::KeyValue::new(
            "awa.job.queue",
            queue.to_string(),
        )];
        self.dispatch_ring_pin_escalated_claims.add(1, &attrs);
    }

    /// Record a claim with an escalated aging interval that overflowed on an
    /// old row and was made again with the configured interval.
    pub fn record_dispatch_ring_pin_escalation_overflow(&self, queue: &str) {
        let attrs = [opentelemetry::KeyValue::new(
            "awa.job.queue",
            queue.to_string(),
        )];
        self.dispatch_ring_pin_escalation_overflows.add(1, &attrs);
    }

    /// Record a completion batch flush.
    pub fn record_completion_flush(&self, shard: usize, batch_size: u64, duration: Duration) {
        let attrs = [opentelemetry::KeyValue::new(
            "awa.completion.shard",
            shard as i64,
        )];
        self.completion_flushes.add(1, &attrs);
        self.completion_flush_batch_size.record(batch_size, &attrs);
        self.completion_flush_duration_seconds
            .record(duration.as_secs_f64(), &attrs);
    }

    /// Record one queue-storage rescue pass: how many attempts it rescued,
    /// why it stopped, and the age of the oldest attempt it rescued.
    pub fn record_rescue_pass(
        &self,
        kind: &'static str,
        pass_end: &'static str,
        rescued: u64,
        oldest_attempt_age: Duration,
    ) {
        self.maintenance_rescue_pass_size.record(
            rescued,
            &[
                opentelemetry::KeyValue::new("awa.rescue.kind", kind),
                opentelemetry::KeyValue::new("awa.rescue.pass_end", pass_end),
            ],
        );
        self.maintenance_rescue_oldest_attempt_age_seconds.record(
            oldest_attempt_age.as_secs_f64(),
            &[opentelemetry::KeyValue::new("awa.rescue.kind", kind)],
        );
    }

    /// Record a scheduled/retryable promotion batch.
    pub fn record_promotion_batch(&self, state: &str, batch_size: u64, duration: Duration) {
        let attrs = [opentelemetry::KeyValue::new(
            "awa.job.state",
            state.to_string(),
        )];
        self.promotion_batches.add(1, &attrs);
        self.promotion_batch_size.record(batch_size, &attrs);
        self.promotion_duration_seconds
            .record(duration.as_secs_f64(), &attrs);
    }

    /// Record a promotion batch that failed, into
    /// `awa.maintenance.promote_duration` with `error.type`. The batch
    /// counter and size histogram keep counting successful batches only.
    pub fn record_promotion_batch_failure(
        &self,
        state: &str,
        duration: Duration,
        error_type: &'static str,
    ) {
        let attrs = [
            opentelemetry::KeyValue::new("awa.job.state", state.to_string()),
            opentelemetry::KeyValue::new("error.type", error_type),
        ];
        self.promotion_duration_seconds
            .record(duration.as_secs_f64(), &attrs);
    }

    /// Record a promotion lane whose locks were busy past the leader's wait
    /// budget, with what became of it (`handed_off`, `waiter_limit`,
    /// `waiter_timed_out`).
    pub fn record_promotion_lane_contention(
        &self,
        state: &str,
        queue: &str,
        outcome: &'static str,
    ) {
        let attrs = [
            opentelemetry::KeyValue::new("awa.job.state", state.to_string()),
            opentelemetry::KeyValue::new("awa.job.queue", queue.to_string()),
            opentelemetry::KeyValue::new("awa.promote.outcome", outcome),
        ];
        self.promotion_lane_contention.add(1, &attrs);
    }

    /// Record in-flight change.
    pub fn record_in_flight_change(&self, queue: &str, delta: i64) {
        let attrs = [opentelemetry::KeyValue::new(
            "awa.job.queue",
            queue.to_string(),
        )];
        self.jobs_in_flight.add(delta, &attrs);
    }

    /// Record queue depth for a specific state.
    pub fn record_queue_depth(&self, queue: &str, state: &str, count: i64) {
        let attrs = [
            opentelemetry::KeyValue::new("awa.job.queue", queue.to_string()),
            opentelemetry::KeyValue::new("awa.job.state", state.to_string()),
        ];
        self.queue_depth.record(count, &attrs);
    }

    /// Record queue lag: the age of the oldest available job, 0 when there is
    /// none. Record every known queue on each pass: the gauge exports its last
    /// value until it gets a new one, so a drained queue would keep its old age.
    pub fn record_queue_lag(&self, queue: &str, lag_seconds: f64) {
        let attrs = [opentelemetry::KeyValue::new(
            "awa.job.queue",
            queue.to_string(),
        )];
        self.queue_lag_seconds.record(lag_seconds, &attrs);
    }

    /// Record a queue's worker slots in use and its capacity in this runtime,
    /// sampled together so their ratio is the queue's utilization.
    pub fn record_queue_workers(&self, queue: &str, in_use: u32, capacity: u32) {
        let attrs = [opentelemetry::KeyValue::new(
            "awa.job.queue",
            queue.to_string(),
        )];
        self.queue_worker_in_use.record(i64::from(in_use), &attrs);
        self.queue_worker_capacity
            .record(i64::from(capacity), &attrs);
    }

    /// Record whether this runtime's share of the queue's fleet rate limit is
    /// one the other runtimes no longer count. Record 0 once the queue has no
    /// fleet limit or the runtime stops, so the gauge does not stay at 1.
    pub fn record_queue_fleet_share_stale(&self, queue: &str, stale: bool) {
        self.queue_fleet_share_stale.record(
            i64::from(stale),
            &[opentelemetry::KeyValue::new(
                "awa.job.queue",
                queue.to_string(),
            )],
        );
    }

    /// Record the due, unpromoted deferred jobs of one queue and state
    /// (`scheduled` or `retryable`): how many there are, and the age of the
    /// oldest, 0 when there are none. Record every known queue on each pass,
    /// with zeroes, so a gauge falls back to 0 once its backlog is promoted.
    pub fn record_queue_due(&self, queue: &str, state: &str, depth: i64, lag_seconds: f64) {
        let attrs = [
            opentelemetry::KeyValue::new("awa.job.queue", queue.to_string()),
            opentelemetry::KeyValue::new("awa.job.state", state.to_string()),
        ];
        self.queue_due_depth.record(depth, &attrs);
        self.queue_due_lag_seconds.record(lag_seconds, &attrs);
    }

    /// Record job wait duration (time from creation to claim).
    pub fn record_wait_duration(&self, queue: &str, seconds: f64) {
        let attrs = [opentelemetry::KeyValue::new(
            "awa.job.queue",
            queue.to_string(),
        )];
        self.wait_duration_seconds.record(seconds, &attrs);
    }

    /// Record a job moved into the DLQ.
    pub fn record_dlq_moved(&self, kind: &str, queue: &str, reason: &str) {
        let attrs = [
            opentelemetry::KeyValue::new("awa.job.kind", kind.to_string()),
            opentelemetry::KeyValue::new("awa.job.queue", queue.to_string()),
            opentelemetry::KeyValue::new("awa.dlq.reason", reason.to_string()),
        ];
        self.dlq_moved.add(1, &attrs);
    }

    /// Record a bulk admin move into the DLQ.
    pub fn record_dlq_moved_bulk(
        &self,
        kind: Option<&str>,
        queue: Option<&str>,
        reason: &str,
        count: u64,
    ) {
        if count == 0 {
            return;
        }

        let mut attrs = vec![opentelemetry::KeyValue::new(
            "awa.dlq.reason",
            reason.to_string(),
        )];
        if let Some(kind) = kind {
            attrs.push(opentelemetry::KeyValue::new(
                "awa.job.kind",
                kind.to_string(),
            ));
        }
        if let Some(queue) = queue {
            attrs.push(opentelemetry::KeyValue::new(
                "awa.job.queue",
                queue.to_string(),
            ));
        }
        self.dlq_moved.add(count, &attrs);
    }

    /// Record jobs retried out of the DLQ.
    pub fn record_dlq_retried(&self, queue: Option<&str>, count: u64) {
        let attrs: Vec<opentelemetry::KeyValue> = queue
            .map(|q| vec![opentelemetry::KeyValue::new("awa.job.queue", q.to_string())])
            .unwrap_or_default();
        self.dlq_retried.add(count, &attrs);
    }

    /// Record DLQ rows purged.
    pub fn record_dlq_purged(&self, queue: Option<&str>, count: u64) {
        let attrs: Vec<opentelemetry::KeyValue> = queue
            .map(|q| vec![opentelemetry::KeyValue::new("awa.job.queue", q.to_string())])
            .unwrap_or_default();
        self.dlq_purged.add(count, &attrs);
    }

    /// Record current DLQ depth for a queue.
    pub fn record_dlq_depth(&self, queue: &str, count: i64) {
        let attrs = [opentelemetry::KeyValue::new(
            "awa.job.queue",
            queue.to_string(),
        )];
        self.dlq_depth.record(count, &attrs);
    }

    /// Emit the info gauge for a declared queue descriptor. Called once per
    /// descriptor on every runtime snapshot tick — constant value of 1 with
    /// the descriptor fields as attributes. Optional fields that are `None`
    /// are elided so we don't produce `display_name=""` series.
    pub fn record_queue_info(
        &self,
        queue: &str,
        display_name: Option<&str>,
        description: Option<&str>,
        owner: Option<&str>,
        docs_url: Option<&str>,
        tags: &[String],
    ) {
        let mut attrs = vec![opentelemetry::KeyValue::new(
            "awa.job.queue",
            queue.to_string(),
        )];
        if let Some(v) = display_name {
            attrs.push(opentelemetry::KeyValue::new(
                "awa.queue.display_name",
                v.to_string(),
            ));
        }
        if let Some(v) = description {
            attrs.push(opentelemetry::KeyValue::new(
                "awa.queue.description",
                v.to_string(),
            ));
        }
        if let Some(v) = owner {
            attrs.push(opentelemetry::KeyValue::new(
                "awa.queue.owner",
                v.to_string(),
            ));
        }
        if let Some(v) = docs_url {
            attrs.push(opentelemetry::KeyValue::new(
                "awa.queue.docs_url",
                v.to_string(),
            ));
        }
        if !tags.is_empty() {
            attrs.push(opentelemetry::KeyValue::new(
                "awa.queue.tags",
                tags.join(","),
            ));
        }
        self.queue_info.record(1, &attrs);
    }

    /// Emit the info gauge for a declared job-kind descriptor. Same shape
    /// as [`record_queue_info`][Self::record_queue_info].
    pub fn record_job_kind_info(
        &self,
        kind: &str,
        display_name: Option<&str>,
        description: Option<&str>,
        owner: Option<&str>,
        docs_url: Option<&str>,
        tags: &[String],
    ) {
        let mut attrs = vec![opentelemetry::KeyValue::new(
            "awa.job.kind",
            kind.to_string(),
        )];
        if let Some(v) = display_name {
            attrs.push(opentelemetry::KeyValue::new(
                "awa.job_kind.display_name",
                v.to_string(),
            ));
        }
        if let Some(v) = description {
            attrs.push(opentelemetry::KeyValue::new(
                "awa.job_kind.description",
                v.to_string(),
            ));
        }
        if let Some(v) = owner {
            attrs.push(opentelemetry::KeyValue::new(
                "awa.job_kind.owner",
                v.to_string(),
            ));
        }
        if let Some(v) = docs_url {
            attrs.push(opentelemetry::KeyValue::new(
                "awa.job_kind.docs_url",
                v.to_string(),
            ));
        }
        if !tags.is_empty() {
            attrs.push(opentelemetry::KeyValue::new(
                "awa.job_kind.tags",
                tags.join(","),
            ));
        }
        self.job_kind_info.record(1, &attrs);
    }

    /// Record whether a storage transition action is currently ready.
    pub fn record_storage_transition_ready(&self, action: &str, ready: bool) {
        let attrs = [opentelemetry::KeyValue::new(
            "awa.storage.action",
            action.to_string(),
        )];
        self.storage_transition_ready
            .record(if ready { 1 } else { 0 }, &attrs);
    }

    /// Record whether the storage rings keep their cursors in the ledger.
    pub fn record_storage_ring_ledger(&self, ledger: bool) {
        self.storage_ring_ledger.record(i64::from(ledger), &[]);
    }

    /// Record canonical live backlog for the storage transition.
    pub fn record_storage_canonical_live_backlog(&self, count: i64) {
        self.storage_canonical_live_backlog.record(count, &[]);
    }

    /// Record whether the runtime `instance_id` holds the maintenance leader
    /// lock. Without an instance id, every client in the process shares one
    /// series.
    pub fn record_maintenance_leader(&self, instance_id: Option<&str>, leader: bool) {
        match instance_id {
            Some(instance_id) => self.maintenance_leader.record(
                i64::from(leader),
                &[opentelemetry::KeyValue::new(
                    "awa.runtime.instance_id",
                    instance_id.to_string(),
                )],
            ),
            None => self.maintenance_leader.record(i64::from(leader), &[]),
        }
    }

    /// Record the awa version the runtime `instance_id` runs.
    pub fn record_runtime_info(&self, instance_id: &str, version: &str) {
        self.runtime_info.record(
            1,
            &[
                opentelemetry::KeyValue::new("awa.runtime.instance_id", instance_id.to_string()),
                opentelemetry::KeyValue::new("awa.version", version.to_string()),
            ],
        );
    }

    /// Record how long after its scheduled fire time a periodic job was
    /// enqueued. `error_type` marks an attempt that failed; the fire is tried
    /// again, so one late fire can record several failures.
    pub fn record_cron_fire_delay(
        &self,
        queue: &str,
        kind: &str,
        delay: Duration,
        error_type: Option<&'static str>,
    ) {
        let mut attrs = vec![
            opentelemetry::KeyValue::new("awa.job.queue", queue.to_string()),
            opentelemetry::KeyValue::new("awa.job.kind", kind.to_string()),
        ];
        if let Some(error_type) = error_type {
            attrs.push(opentelemetry::KeyValue::new("error.type", error_type));
        }
        self.cron_fire_delay_seconds
            .record(delay.as_secs_f64(), &attrs);
    }

    /// Record whether the runtime `instance_id` contends for maintenance
    /// leadership.
    pub fn record_maintenance_leader_eligible(&self, instance_id: &str, eligible: bool) {
        self.maintenance_leader_eligible.record(
            i64::from(eligible),
            &[opentelemetry::KeyValue::new(
                "awa.runtime.instance_id",
                instance_id.to_string(),
            )],
        );
    }

    /// Record how many live runtimes may take maintenance leadership.
    pub fn record_maintenance_leader_eligible_runtimes(&self, count: i64) {
        self.maintenance_leader_eligible_runtimes.record(count, &[]);
    }

    /// Record the number of live runtimes reporting a given storage capability.
    pub fn record_storage_live_runtime_capability(&self, capability: &str, count: i64) {
        let attrs = [opentelemetry::KeyValue::new(
            "awa.storage.capability",
            capability.to_string(),
        )];
        self.storage_live_runtime_capability.record(count, &attrs);
    }

    /// Emit the current storage transition state as a one-hot info gauge.
    pub fn record_storage_state(&self, status: &StorageStatus) {
        let mut attrs = vec![
            opentelemetry::KeyValue::new("awa.storage.state", status.state.clone()),
            opentelemetry::KeyValue::new(
                "awa.storage.current_engine",
                status.current_engine.clone(),
            ),
            opentelemetry::KeyValue::new("awa.storage.active_engine", status.active_engine.clone()),
        ];
        if let Some(prepared_engine) = &status.prepared_engine {
            attrs.push(opentelemetry::KeyValue::new(
                "awa.storage.prepared_engine",
                prepared_engine.clone(),
            ));
        }
        self.storage_state.record(1, &attrs);
    }

    /// Record a ring rotation outcome.
    ///
    /// `ring` is one of "queue" / "lease" / "claim" — set by the caller based on
    /// which rotate fn returned the outcome. For SkippedBusy, every non-zero
    /// blocker count emits its own counter increment plus a histogram sample,
    /// so a queue rotate skipped on (ready=42, done=17) produces two events
    /// with different `awa.ring.blocker` labels. This makes
    /// `sum by (awa.ring.blocker) (rate(...))` work cleanly in Grafana.
    pub fn record_rotate_outcome(&self, ring: &'static str, outcome: &awa_model::RotateOutcome) {
        match outcome {
            awa_model::RotateOutcome::Rotated { slot, generation } => {
                let attrs = [
                    opentelemetry::KeyValue::new("awa.ring", ring),
                    opentelemetry::KeyValue::new("awa.ring.outcome", "rotated"),
                    opentelemetry::KeyValue::new("awa.ring.blocker", "none"),
                ];
                self.maintenance_rotate_attempts.add(1, &attrs);
                let slot_attrs = [opentelemetry::KeyValue::new("awa.ring", ring)];
                self.ring_current_slot.record(*slot as i64, &slot_attrs);
                self.ring_generation.record(*generation, &slot_attrs);
            }
            awa_model::RotateOutcome::SkippedBusy { slot: _, busy } => {
                let blockers: &[(&str, i64)] = &[
                    ("queue.ready_rows", busy.queue_ready),
                    (
                        "queue.claim_attempt_batches",
                        busy.queue_claim_attempt_batches,
                    ),
                    ("queue.done_rows", busy.queue_done),
                    ("queue.tombstone_rows", busy.queue_tombstones),
                    ("queue.ready_segments", busy.queue_ready_segments),
                    (
                        "queue.receipt_completion_batch_rows",
                        busy.queue_receipt_completion_batches,
                    ),
                    (
                        "queue.receipt_completion_tombstone_rows",
                        busy.queue_receipt_completion_tombstones,
                    ),
                    ("queue.terminal_delta_rows", busy.queue_terminal_deltas),
                    ("lease.rows", busy.leases),
                    ("claim.rows", busy.claims),
                    ("claim.closure_rows", busy.closures),
                    ("claim.closure_batch_rows", busy.closure_batches),
                ];
                let mut emitted_any = false;
                for (label, count) in blockers {
                    if *count > 0 {
                        emitted_any = true;
                        let attrs = [
                            opentelemetry::KeyValue::new("awa.ring", ring),
                            opentelemetry::KeyValue::new("awa.ring.outcome", "skipped_busy"),
                            opentelemetry::KeyValue::new("awa.ring.blocker", *label),
                        ];
                        self.maintenance_rotate_attempts.add(1, &attrs);
                        self.maintenance_rotate_skipped_rows
                            .record(*count as u64, &attrs);
                    }
                }
                // Lost-CAS path can return SkippedBusy with all-zero counts
                // (the row counts we sampled before were stale by the time
                // we lost the race). Emit a single attempt event so the
                // counter still reflects the call.
                if !emitted_any {
                    let attrs = [
                        opentelemetry::KeyValue::new("awa.ring", ring),
                        opentelemetry::KeyValue::new("awa.ring.outcome", "skipped_busy"),
                        opentelemetry::KeyValue::new("awa.ring.blocker", "lost_cas"),
                    ];
                    self.maintenance_rotate_attempts.add(1, &attrs);
                }
            }
            awa_model::RotateOutcome::SkippedIdle { slot, generation } => {
                // Idle skip (#371): the ring received no writes, so
                // rotation deliberately left the cursor in place. Expected
                // steady state on a quiet queue — dashboards should read a
                // flat generation plus `skipped_idle` attempts as healthy,
                // not as a pinned ring (which reports `skipped_busy`).
                let attrs = [
                    opentelemetry::KeyValue::new("awa.ring", ring),
                    opentelemetry::KeyValue::new("awa.ring.outcome", "skipped_idle"),
                    opentelemetry::KeyValue::new("awa.ring.blocker", "none"),
                ];
                self.maintenance_rotate_attempts.add(1, &attrs);
                let slot_attrs = [opentelemetry::KeyValue::new("awa.ring", ring)];
                self.ring_current_slot.record(*slot as i64, &slot_attrs);
                self.ring_generation.record(*generation, &slot_attrs);
            }
            awa_model::RotateOutcome::SkippedFilling { slot, generation } => {
                // The current slot holds rows but is below the cadence's
                // age window or row floor, its byte target and its age
                // ceiling, so it stays open. Expected on most ticks under
                // steady moderate load and at a trickle.
                let attrs = [
                    opentelemetry::KeyValue::new("awa.ring", ring),
                    opentelemetry::KeyValue::new("awa.ring.outcome", "skipped_filling"),
                    opentelemetry::KeyValue::new("awa.ring.blocker", "none"),
                ];
                self.maintenance_rotate_attempts.add(1, &attrs);
                let slot_attrs = [opentelemetry::KeyValue::new("awa.ring", ring)];
                self.ring_current_slot.record(*slot as i64, &slot_attrs);
                self.ring_generation.record(*generation, &slot_attrs);
            }
        }
    }

    /// Record the wall-clock duration of one maintenance `tokio::select!`
    /// arm. `branch` is a static name (e.g. `"promote_scheduled"`,
    /// `"rescue_stale_heartbeats"`) so the attribute set stays bounded.
    /// Issue #242.
    pub fn record_maintenance_branch_duration(&self, branch: &'static str, duration: Duration) {
        self.record_maintenance_branch_outcome(branch, duration, None);
    }

    /// Record one run of a maintenance branch body into
    /// `awa.maintenance.branch.duration`, with `error.type` when the body
    /// failed. `error_type` is a low-cardinality class such as
    /// [`awa_model::AwaError::error_type`] gives, never a message; a branch
    /// that fails on every tick then shows as
    /// `rate(awa_maintenance_branch_duration_seconds_count{error_type!=""}[5m]) > 0`.
    pub fn record_maintenance_branch_outcome(
        &self,
        branch: &'static str,
        duration: Duration,
        error_type: Option<&'static str>,
    ) {
        let branch = opentelemetry::KeyValue::new("awa.maintenance.branch", branch);
        match error_type {
            Some(error_type) => self.maintenance_branch_duration_seconds.record(
                duration.as_secs_f64(),
                &[
                    branch,
                    opentelemetry::KeyValue::new("error.type", error_type),
                ],
            ),
            None => self
                .maintenance_branch_duration_seconds
                .record(duration.as_secs_f64(), &[branch]),
        }
    }

    /// Record how long `branch` has been running on the leader `instance_id`,
    /// zero when it is not running.
    pub fn record_maintenance_branch_running_age(
        &self,
        instance_id: Option<&str>,
        branch: &'static str,
        age: Duration,
    ) {
        let mut attrs = vec![opentelemetry::KeyValue::new(
            "awa.maintenance.branch",
            branch,
        )];
        if let Some(instance_id) = instance_id {
            attrs.push(opentelemetry::KeyValue::new(
                "awa.runtime.instance_id",
                instance_id.to_string(),
            ));
        }
        self.maintenance_branch_running_age_seconds
            .record(age.as_secs_f64(), &attrs);
    }

    /// Record one maintenance branch overrun episode — a transition from
    /// "on-time" to "delayed" for `branch`. Increments
    /// `awa.maintenance.branch.overrun` (Prometheus:
    /// `awa_maintenance_branch_overrun_total{branch="<name>"}`). Issue #242.
    pub fn record_maintenance_branch_overrun(&self, branch: &'static str) {
        let attrs = [opentelemetry::KeyValue::new(
            "awa.maintenance.branch",
            branch,
        )];
        self.maintenance_branch_overrun_total.add(1, &attrs);
    }

    /// Record the age of the first pending ready row of a lane pinning the
    /// oldest sealed queue ring slot. Record [`Duration::ZERO`] once the lane
    /// no longer pins it.
    pub fn record_queue_ring_pinned_ready_age(
        &self,
        queue: &str,
        priority: i16,
        enqueue_shard: i16,
        age: Duration,
    ) {
        let attrs = [
            opentelemetry::KeyValue::new("awa.ring", "queue"),
            opentelemetry::KeyValue::new("awa.job.queue", queue.to_string()),
            opentelemetry::KeyValue::new("awa.job.priority", i64::from(priority)),
            opentelemetry::KeyValue::new("awa.queue.enqueue_shard", i64::from(enqueue_shard)),
        ];
        self.maintenance_prune_pinned_ready_age_seconds
            .record(age.as_secs_f64(), &attrs);
    }

    /// Record that the maintenance leader advanced (`outcome` `advanced`) or
    /// failed to advance (`failed`) the claim cursor of a lane pinning the
    /// oldest sealed queue ring slot over its spent head rows.
    pub fn record_queue_ring_claim_cursor_advance(
        &self,
        queue: &str,
        priority: i16,
        enqueue_shard: i16,
        outcome: &'static str,
    ) {
        let attrs = [
            opentelemetry::KeyValue::new("awa.ring", "queue"),
            opentelemetry::KeyValue::new("awa.ring.outcome", outcome),
            opentelemetry::KeyValue::new("awa.job.queue", queue.to_string()),
            opentelemetry::KeyValue::new("awa.job.priority", i64::from(priority)),
            opentelemetry::KeyValue::new("awa.queue.enqueue_shard", i64::from(enqueue_shard)),
        ];
        self.maintenance_prune_claim_cursor_advances.add(1, &attrs);
    }

    /// Record attempts that the maintenance leader moved out of the rings.
    pub fn record_parked_attempts(&self, attempts: u64) {
        self.maintenance_prune_parked_attempts.add(attempts, &[]);
    }

    /// Record the unclaimed rows of a lane that the maintenance leader moved
    /// out of the oldest sealed queue ring slot.
    pub fn record_queue_ring_parked_rows(
        &self,
        queue: &str,
        priority: i16,
        enqueue_shard: i16,
        rows: u64,
    ) {
        let attrs = [
            opentelemetry::KeyValue::new("awa.ring", "queue"),
            opentelemetry::KeyValue::new("awa.job.queue", queue.to_string()),
            opentelemetry::KeyValue::new("awa.job.priority", i64::from(priority)),
            opentelemetry::KeyValue::new("awa.queue.enqueue_shard", i64::from(enqueue_shard)),
        ];
        self.maintenance_prune_parked_rows.add(rows, &attrs);
    }

    /// Record a ring prune outcome.
    pub fn record_prune_outcome(&self, ring: &'static str, outcome: &awa_model::PruneOutcome) {
        let (label, reason, count) = match outcome {
            awa_model::PruneOutcome::Noop => ("noop", "none", None),
            awa_model::PruneOutcome::Pruned { .. } => ("pruned", "none", None),
            awa_model::PruneOutcome::Blocked { .. } => ("blocked", "none", None),
            awa_model::PruneOutcome::SkippedActive { reason, count, .. } => {
                ("skipped_active", reason.as_str(), Some(*count))
            }
        };
        let attrs = [
            opentelemetry::KeyValue::new("awa.ring", ring),
            opentelemetry::KeyValue::new("awa.ring.outcome", label),
            opentelemetry::KeyValue::new("awa.ring.reason", reason),
        ];
        self.maintenance_prune_attempts.add(1, &attrs);
        if let Some(c) = count {
            self.maintenance_prune_skipped_rows.record(c as u64, &attrs);
        }
        if let awa_model::PruneOutcome::Pruned { durations, .. } = outcome {
            for (phase, duration) in [
                ("lock", durations.lock),
                ("truncate", durations.truncate),
                ("commit", durations.commit),
            ] {
                let phase_attrs = [
                    opentelemetry::KeyValue::new("awa.ring", ring),
                    opentelemetry::KeyValue::new("awa.maintenance.phase", phase),
                ];
                self.maintenance_prune_duration_seconds
                    .record(duration.as_secs_f64(), &phase_attrs);
            }
        }
    }

    /// Record a maintenance tick that skipped prune because the ring's
    /// backoff after repeated `skipped_active` results had not yet elapsed.
    pub fn record_prune_backed_off(&self, ring: &'static str) {
        self.record_prune_attempt_without_reason(ring, "backed_off");
    }

    /// Record a prune attempt that failed with a database error rather than
    /// returning an outcome.
    pub fn record_prune_error(&self, ring: &'static str) {
        self.record_prune_attempt_without_reason(ring, "error");
    }

    fn record_prune_attempt_without_reason(&self, ring: &'static str, outcome: &'static str) {
        let attrs = [
            opentelemetry::KeyValue::new("awa.ring", ring),
            opentelemetry::KeyValue::new("awa.ring.outcome", outcome),
            opentelemetry::KeyValue::new("awa.ring.reason", "none"),
        ];
        self.maintenance_prune_attempts.add(1, &attrs);
    }

    /// Record an idle maintenance tick that skipped destructive prune because
    /// the exact sealed generation was already reclaimed by this leader.
    pub fn record_prune_already_pruned(&self, ring: &'static str) {
        self.record_prune_attempt_without_reason(ring, "already_pruned");
    }
}

/// No-op metrics for when OTel is not configured.
impl Default for AwaMetrics {
    fn default() -> Self {
        Self::from_global()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use opentelemetry::metrics::MeterProvider as _;
    use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData};
    use opentelemetry_sdk::metrics::{InMemoryMetricExporter, SdkMeterProvider};
    use std::collections::{BTreeMap, BTreeSet};

    /// Each attribute set of `name`'s data points, with its value: a gauge's
    /// last value or a histogram's sample count.
    fn exported_points(
        exporter: &InMemoryMetricExporter,
        name: &str,
    ) -> Vec<(BTreeMap<String, String>, f64)> {
        let mut points = Vec::new();
        for resource in exporter.get_finished_metrics().expect("read metrics") {
            for scope in resource.scope_metrics() {
                for metric in scope.metrics().filter(|metric| metric.name() == name) {
                    let attrs = |kvs: &mut dyn Iterator<Item = &opentelemetry::KeyValue>| {
                        kvs.map(|kv| (kv.key.to_string(), kv.value.to_string()))
                            .collect::<BTreeMap<_, _>>()
                    };
                    match metric.data() {
                        AggregatedMetrics::F64(MetricData::Histogram(histogram)) => {
                            for point in histogram.data_points() {
                                points.push((attrs(&mut point.attributes()), point.count() as f64));
                            }
                        }
                        AggregatedMetrics::F64(MetricData::Gauge(gauge)) => {
                            for point in gauge.data_points() {
                                points.push((attrs(&mut point.attributes()), point.value()));
                            }
                        }
                        AggregatedMetrics::I64(MetricData::Gauge(gauge)) => {
                            for point in gauge.data_points() {
                                points.push((attrs(&mut point.attributes()), point.value() as f64));
                            }
                        }
                        _ => {}
                    }
                }
            }
        }
        points.sort_by(|a, b| a.0.cmp(&b.0));
        points
    }

    fn attrs(pairs: &[(&str, &str)]) -> BTreeMap<String, String> {
        pairs
            .iter()
            .map(|(key, value)| (key.to_string(), value.to_string()))
            .collect()
    }

    #[test]
    fn maintenance_health_metrics_carry_their_attributes() {
        let exporter = InMemoryMetricExporter::default();
        let provider = SdkMeterProvider::builder()
            .with_periodic_exporter(exporter.clone())
            .build();
        let metrics = AwaMetrics::new(&provider.meter("awa-metrics-test"));

        metrics.record_maintenance_branch_duration("promote_scheduled", Duration::from_millis(5));
        metrics.record_maintenance_branch_outcome(
            "promote_scheduled",
            Duration::from_millis(5),
            Some("bind_limit"),
        );
        metrics.record_promotion_batch("scheduled", 10, Duration::from_millis(5));
        metrics.record_promotion_batch_failure("scheduled", Duration::from_millis(5), "timeout");
        metrics.record_queue_due("email", "scheduled", 3, 42.0);
        metrics.record_maintenance_leader(Some("leader"), true);
        metrics.record_maintenance_leader(Some("follower"), false);
        metrics.record_maintenance_branch_running_age(
            Some("leader"),
            "promote_scheduled",
            Duration::from_secs(90),
        );
        metrics.record_runtime_info("leader", "1.2.3");
        metrics.record_cron_fire_delay("email", "digest", Duration::from_secs(1), None);
        metrics.record_cron_fire_delay("email", "digest", Duration::from_secs(1), Some("timeout"));
        provider.force_flush().expect("flush metrics");

        assert_eq!(
            exported_points(&exporter, names::RUNTIME_INFO),
            vec![(
                attrs(&[
                    ("awa.runtime.instance_id", "leader"),
                    ("awa.version", "1.2.3"),
                ]),
                1.0
            )]
        );
        let digest = [("awa.job.kind", "digest"), ("awa.job.queue", "email")];
        assert_eq!(
            exported_points(&exporter, names::CRON_FIRE_DELAY),
            vec![
                (attrs(&digest), 1.0),
                (
                    attrs(&[digest[0], digest[1], ("error.type", "timeout")]),
                    1.0
                ),
            ]
        );
        assert_eq!(
            exported_points(&exporter, names::MAINTENANCE_BRANCH_RUNNING_AGE),
            vec![(
                attrs(&[
                    ("awa.maintenance.branch", "promote_scheduled"),
                    ("awa.runtime.instance_id", "leader"),
                ]),
                90.0
            )]
        );
        assert_eq!(
            exported_points(&exporter, names::MAINTENANCE_BRANCH_DURATION),
            vec![
                (
                    attrs(&[("awa.maintenance.branch", "promote_scheduled")]),
                    1.0
                ),
                (
                    attrs(&[
                        ("awa.maintenance.branch", "promote_scheduled"),
                        ("error.type", "bind_limit"),
                    ]),
                    1.0
                ),
            ]
        );
        assert_eq!(
            exported_points(&exporter, names::MAINTENANCE_PROMOTE_DURATION),
            vec![
                (attrs(&[("awa.job.state", "scheduled")]), 1.0),
                (
                    attrs(&[("awa.job.state", "scheduled"), ("error.type", "timeout")]),
                    1.0
                ),
            ]
        );
        let due = attrs(&[("awa.job.queue", "email"), ("awa.job.state", "scheduled")]);
        assert_eq!(
            exported_points(&exporter, names::QUEUE_DUE_DEPTH),
            vec![(due.clone(), 3.0)]
        );
        assert_eq!(
            exported_points(&exporter, names::QUEUE_DUE_LAG),
            vec![(due, 42.0)]
        );
        assert_eq!(
            exported_points(&exporter, names::MAINTENANCE_LEADER),
            vec![
                (attrs(&[("awa.runtime.instance_id", "follower")]), 0.0),
                (attrs(&[("awa.runtime.instance_id", "leader")]), 1.0),
            ],
            "each runtime keeps its own series, so one runtime's 0 can't hide another's 1"
        );
    }

    /// The info gauges are no-op under a default (global) meter provider —
    /// this just confirms the method signatures build and don't panic when
    /// called with a realistic attribute mix. End-to-end OTLP export is
    /// covered by the telemetry integration test.
    #[test]
    fn record_queue_info_does_not_panic_on_mixed_attrs() {
        let metrics = AwaMetrics::from_global();
        metrics.record_queue_info(
            "emails",
            Some("Outbound email"),
            Some("Transactional mail"),
            Some("growth@example.com"),
            Some("https://runbook/emails"),
            &["user-facing".to_string(), "critical".to_string()],
        );
        // With every optional field absent only the queue label is emitted.
        metrics.record_queue_info("minimal", None, None, None, None, &[]);
    }

    #[test]
    fn record_job_kind_info_does_not_panic_on_mixed_attrs() {
        let metrics = AwaMetrics::from_global();
        metrics.record_job_kind_info(
            "send_email",
            Some("Send user email"),
            None,
            Some("growth@example.com"),
            None,
            &["outbound".to_string()],
        );
        metrics.record_job_kind_info("minimal", None, None, None, None, &[]);
    }

    #[test]
    fn prune_metrics_export_database_phases_and_already_pruned_outcome() {
        let exporter = InMemoryMetricExporter::default();
        let provider = SdkMeterProvider::builder()
            .with_periodic_exporter(exporter.clone())
            .build();
        let metrics = AwaMetrics::new(&provider.meter("awa-metrics-test"));

        metrics.record_prune_outcome(
            "queue",
            &awa_model::PruneOutcome::Pruned {
                slot: 3,
                generation: 19,
                carried_failed_rows: 0,
                durations: awa_model::PruneDurations {
                    lock: Duration::from_millis(7),
                    truncate: Duration::from_millis(647),
                    commit: Duration::from_millis(581),
                },
            },
        );
        metrics.record_prune_already_pruned("queue");
        provider.force_flush().expect("flush metrics");
        let resource_metrics = exporter.get_finished_metrics().expect("read metrics");

        let mut phases = BTreeSet::new();
        let mut saw_already_pruned = false;
        for resource in &resource_metrics {
            for scope in resource.scope_metrics() {
                for metric in scope.metrics() {
                    match (metric.name(), metric.data()) {
                        (
                            names::MAINTENANCE_PRUNE_DURATION,
                            AggregatedMetrics::F64(MetricData::Histogram(histogram)),
                        ) => {
                            for point in histogram.data_points() {
                                assert_eq!(point.count(), 1);
                                for attribute in point.attributes() {
                                    if attribute.key.as_str() == "awa.maintenance.phase" {
                                        phases.insert(attribute.value.as_str().into_owned());
                                    }
                                }
                            }
                        }
                        (
                            names::MAINTENANCE_PRUNE_ATTEMPTS,
                            AggregatedMetrics::U64(MetricData::Sum(sum)),
                        ) => {
                            saw_already_pruned |= sum.data_points().any(|point| {
                                point.attributes().any(|attribute| {
                                    attribute.key.as_str() == "awa.ring.outcome"
                                        && attribute.value.as_str() == "already_pruned"
                                })
                            });
                        }
                        _ => {}
                    }
                }
            }
        }

        assert_eq!(
            phases,
            BTreeSet::from(["commit".into(), "lock".into(), "truncate".into()])
        );
        assert!(saw_already_pruned);
    }

    #[test]
    fn promotion_lane_contention_counts_each_outcome_per_state_and_queue() {
        let exporter = InMemoryMetricExporter::default();
        let provider = SdkMeterProvider::builder()
            .with_periodic_exporter(exporter.clone())
            .build();
        let metrics = AwaMetrics::new(&provider.meter("awa-metrics-test"));

        metrics.record_promotion_lane_contention("scheduled", "emails", "handed_off");
        metrics.record_promotion_lane_contention("scheduled", "emails", "handed_off");
        metrics.record_promotion_lane_contention("retryable", "emails", "waiter_limit");
        metrics.record_promotion_lane_contention("scheduled", "billing", "waiter_timed_out");
        provider.force_flush().expect("flush metrics");
        let resource_metrics = exporter.get_finished_metrics().expect("read metrics");

        let mut counts = BTreeMap::new();
        for resource in &resource_metrics {
            for scope in resource.scope_metrics() {
                for metric in scope.metrics() {
                    if let (
                        names::MAINTENANCE_PROMOTE_LANE_CONTENTION,
                        AggregatedMetrics::U64(MetricData::Sum(sum)),
                    ) = (metric.name(), metric.data())
                    {
                        for point in sum.data_points() {
                            let label = |key: &str| {
                                point
                                    .attributes()
                                    .find(|kv| kv.key.as_str() == key)
                                    .map(|kv| kv.value.as_str().into_owned())
                                    .unwrap_or_default()
                            };
                            counts.insert(
                                (
                                    label("awa.job.state"),
                                    label("awa.job.queue"),
                                    label("awa.promote.outcome"),
                                ),
                                point.value(),
                            );
                        }
                    }
                }
            }
        }

        let key = |state: &str, queue: &str, outcome: &str| {
            (state.to_string(), queue.to_string(), outcome.to_string())
        };
        assert_eq!(
            counts,
            BTreeMap::from([
                (key("retryable", "emails", "waiter_limit"), 1),
                (key("scheduled", "billing", "waiter_timed_out"), 1),
                (key("scheduled", "emails", "handed_off"), 2),
            ])
        );
    }

    #[test]
    fn queue_ring_pinned_ready_age_is_a_gauge_per_lane() {
        let exporter = InMemoryMetricExporter::default();
        let provider = SdkMeterProvider::builder()
            .with_periodic_exporter(exporter.clone())
            .build();
        let metrics = AwaMetrics::new(&provider.meter("awa-metrics-test"));

        metrics.record_queue_ring_pinned_ready_age("emails", 4, 0, Duration::from_secs(90));
        metrics.record_queue_ring_pinned_ready_age("emails", 4, 0, Duration::from_secs(120));
        metrics.record_queue_ring_pinned_ready_age("reports", 2, 3, Duration::ZERO);
        provider.force_flush().expect("flush metrics");

        let mut ages = BTreeMap::new();
        for resource in &exporter.get_finished_metrics().expect("read metrics") {
            for scope in resource.scope_metrics() {
                for metric in scope.metrics() {
                    let (
                        names::MAINTENANCE_PRUNE_PINNED_READY_AGE,
                        AggregatedMetrics::F64(MetricData::Gauge(gauge)),
                    ) = (metric.name(), metric.data())
                    else {
                        continue;
                    };
                    for point in gauge.data_points() {
                        let attrs: BTreeMap<String, String> = point
                            .attributes()
                            .map(|kv| (kv.key.to_string(), kv.value.to_string()))
                            .collect();
                        ages.insert(attrs, point.value());
                    }
                }
            }
        }
        let lane = |queue: &str, priority: &str, shard: &str| {
            BTreeMap::from([
                ("awa.ring".to_string(), "queue".to_string()),
                ("awa.job.queue".to_string(), queue.to_string()),
                ("awa.job.priority".to_string(), priority.to_string()),
                ("awa.queue.enqueue_shard".to_string(), shard.to_string()),
            ])
        };
        assert_eq!(
            ages,
            BTreeMap::from([
                (lane("emails", "4", "0"), 120.0),
                (lane("reports", "2", "3"), 0.0)
            ])
        );
    }

    #[test]
    fn ring_pin_escalated_claims_count_per_queue() {
        let exporter = InMemoryMetricExporter::default();
        let provider = SdkMeterProvider::builder()
            .with_periodic_exporter(exporter.clone())
            .build();
        let metrics = AwaMetrics::new(&provider.meter("awa-metrics-test"));

        metrics.record_dispatch_ring_pin_escalated_claim("emails");
        metrics.record_dispatch_ring_pin_escalated_claim("emails");
        metrics.record_dispatch_ring_pin_escalated_claim("reports");
        provider.force_flush().expect("flush metrics");

        let mut claims = BTreeMap::new();
        for resource in &exporter.get_finished_metrics().expect("read metrics") {
            for scope in resource.scope_metrics() {
                for metric in scope.metrics() {
                    let (
                        names::DISPATCH_RING_PIN_ESCALATED_CLAIMS,
                        AggregatedMetrics::U64(MetricData::Sum(sum)),
                    ) = (metric.name(), metric.data())
                    else {
                        continue;
                    };
                    for point in sum.data_points() {
                        let queue: Vec<String> = point
                            .attributes()
                            .map(|kv| format!("{}={}", kv.key, kv.value))
                            .collect();
                        claims.insert(queue, point.value());
                    }
                }
            }
        }
        assert_eq!(
            claims,
            BTreeMap::from([
                (vec!["awa.job.queue=emails".to_string()], 2),
                (vec!["awa.job.queue=reports".to_string()], 1),
            ])
        );
    }

    #[test]
    fn ring_pin_escalation_overflows_count_per_queue() {
        let exporter = InMemoryMetricExporter::default();
        let provider = SdkMeterProvider::builder()
            .with_periodic_exporter(exporter.clone())
            .build();
        let metrics = AwaMetrics::new(&provider.meter("awa-metrics-test"));

        metrics.record_dispatch_ring_pin_escalation_overflow("emails");
        metrics.record_dispatch_ring_pin_escalation_overflow("emails");
        metrics.record_dispatch_ring_pin_escalation_overflow("reports");
        provider.force_flush().expect("flush metrics");

        let mut claims = BTreeMap::new();
        for resource in &exporter.get_finished_metrics().expect("read metrics") {
            for scope in resource.scope_metrics() {
                for metric in scope.metrics() {
                    let (
                        names::DISPATCH_RING_PIN_ESCALATION_OVERFLOWS,
                        AggregatedMetrics::U64(MetricData::Sum(sum)),
                    ) = (metric.name(), metric.data())
                    else {
                        continue;
                    };
                    for point in sum.data_points() {
                        let queue: Vec<String> = point
                            .attributes()
                            .map(|kv| format!("{}={}", kv.key, kv.value))
                            .collect();
                        claims.insert(queue, point.value());
                    }
                }
            }
        }
        assert_eq!(
            claims,
            BTreeMap::from([
                (vec!["awa.job.queue=emails".to_string()], 2),
                (vec!["awa.job.queue=reports".to_string()], 1),
            ])
        );
    }

    #[test]
    fn queue_ring_claim_cursor_advances_count_per_lane() {
        let exporter = InMemoryMetricExporter::default();
        let provider = SdkMeterProvider::builder()
            .with_periodic_exporter(exporter.clone())
            .build();
        let metrics = AwaMetrics::new(&provider.meter("awa-metrics-test"));

        metrics.record_queue_ring_claim_cursor_advance("emails", 4, 0, "advanced");
        metrics.record_queue_ring_claim_cursor_advance("emails", 4, 0, "advanced");
        metrics.record_queue_ring_claim_cursor_advance("reports", 2, 3, "failed");
        provider.force_flush().expect("flush metrics");

        let mut advances = BTreeMap::new();
        for resource in &exporter.get_finished_metrics().expect("read metrics") {
            for scope in resource.scope_metrics() {
                for metric in scope.metrics() {
                    let (
                        names::MAINTENANCE_PRUNE_CLAIM_CURSOR_ADVANCES,
                        AggregatedMetrics::U64(MetricData::Sum(sum)),
                    ) = (metric.name(), metric.data())
                    else {
                        continue;
                    };
                    assert!(sum.is_monotonic(), "advances are a counter");
                    for point in sum.data_points() {
                        let attrs: BTreeMap<String, String> = point
                            .attributes()
                            .map(|kv| (kv.key.to_string(), kv.value.to_string()))
                            .collect();
                        advances.insert(attrs, point.value());
                    }
                }
            }
        }
        let lane = |queue: &str, priority: &str, shard: &str, outcome: &str| {
            BTreeMap::from([
                ("awa.ring".to_string(), "queue".to_string()),
                ("awa.ring.outcome".to_string(), outcome.to_string()),
                ("awa.job.queue".to_string(), queue.to_string()),
                ("awa.job.priority".to_string(), priority.to_string()),
                ("awa.queue.enqueue_shard".to_string(), shard.to_string()),
            ])
        };
        assert_eq!(
            advances,
            BTreeMap::from([
                (lane("emails", "4", "0", "advanced"), 2),
                (lane("reports", "2", "3", "failed"), 1)
            ])
        );
    }

    #[test]
    fn prune_attempts_count_every_outcome_per_ring() {
        use awa_model::{PruneDurations, PruneOutcome, SkipReason};

        let exporter = InMemoryMetricExporter::default();
        let provider = SdkMeterProvider::builder()
            .with_periodic_exporter(exporter.clone())
            .build();
        let metrics = AwaMetrics::new(&provider.meter("awa-metrics-test"));

        for ring in ["queue", "lease", "claim"] {
            metrics.record_prune_outcome(
                ring,
                &PruneOutcome::Pruned {
                    slot: 0,
                    generation: 1,
                    carried_failed_rows: 0,
                    durations: PruneDurations::default(),
                },
            );
            metrics.record_prune_outcome(ring, &PruneOutcome::Blocked { slot: 0 });
            metrics.record_prune_outcome(ring, &PruneOutcome::Noop);
            metrics.record_prune_already_pruned(ring);
            metrics.record_prune_backed_off(ring);
            metrics.record_prune_error(ring);
        }
        metrics.record_prune_outcome("claim", &PruneOutcome::Blocked { slot: 1 });
        metrics.record_prune_outcome(
            "claim",
            &PruneOutcome::SkippedActive {
                slot: 0,
                reason: SkipReason::ClaimOpen,
                count: 3,
            },
        );
        provider.force_flush().expect("flush metrics");
        let resource_metrics = exporter.get_finished_metrics().expect("read metrics");

        let mut counts: std::collections::BTreeMap<(String, String, String), u64> =
            std::collections::BTreeMap::new();
        for resource in &resource_metrics {
            for scope in resource.scope_metrics() {
                for metric in scope.metrics() {
                    let (
                        names::MAINTENANCE_PRUNE_ATTEMPTS,
                        AggregatedMetrics::U64(MetricData::Sum(sum)),
                    ) = (metric.name(), metric.data())
                    else {
                        continue;
                    };
                    for point in sum.data_points() {
                        let label = |key: &str| {
                            point
                                .attributes()
                                .find(|attribute| attribute.key.as_str() == key)
                                .map(|attribute| attribute.value.as_str().into_owned())
                                .unwrap_or_default()
                        };
                        counts.insert(
                            (
                                label("awa.ring"),
                                label("awa.ring.outcome"),
                                label("awa.ring.reason"),
                            ),
                            point.value(),
                        );
                    }
                }
            }
        }

        let count = |ring: &str, outcome: &str, reason: &str| {
            counts
                .get(&(ring.to_string(), outcome.to_string(), reason.to_string()))
                .copied()
        };
        for ring in ["queue", "lease", "claim"] {
            for outcome in ["pruned", "noop", "already_pruned", "backed_off", "error"] {
                assert_eq!(count(ring, outcome, "none"), Some(1), "{ring} {outcome}");
            }
            let expected_blocked = if ring == "claim" { 2 } else { 1 };
            assert_eq!(
                count(ring, "blocked", "none"),
                Some(expected_blocked),
                "{ring} blocked"
            );
        }
        assert_eq!(count("claim", "skipped_active", "claim.open"), Some(1));
        assert_eq!(count("queue", "skipped_active", "claim.open"), None);
    }

    /// A second-scale observation must not fall in the SDK's default
    /// millisecond-scale buckets (upper bounds 5, 10, 25, ...), and every
    /// histogram must export the intended explicit boundaries.
    #[test]
    fn histograms_export_explicit_boundaries() {
        const SECONDS_SAMPLE: f64 = 0.02;
        const COUNT_SAMPLE: u64 = 4096;

        let exporter = InMemoryMetricExporter::default();
        let provider = SdkMeterProvider::builder()
            .with_periodic_exporter(exporter.clone())
            .build();
        let metrics = AwaMetrics::new(&provider.meter("awa-metrics-test"));

        let seconds: [(&str, &Histogram<f64>, &[f64]); 9] = [
            (
                names::ENQUEUE_DURATION,
                &metrics.enqueue_duration_seconds,
                &WAIT_DURATION_BUCKETS_SECONDS,
            ),
            (
                names::JOB_WAIT_DURATION,
                &metrics.wait_duration_seconds,
                &WAIT_DURATION_BUCKETS_SECONDS,
            ),
            (
                names::MAINTENANCE_PRUNE_DURATION,
                &metrics.maintenance_prune_duration_seconds,
                &WAIT_DURATION_BUCKETS_SECONDS,
            ),
            (
                names::MAINTENANCE_BRANCH_DURATION,
                &metrics.maintenance_branch_duration_seconds,
                &WAIT_DURATION_BUCKETS_SECONDS,
            ),
            (
                names::DISPATCH_WAKE_TO_CLAIM_DURATION,
                &metrics.dispatch_wake_to_claim_seconds,
                &LATENCY_BUCKETS_SECONDS,
            ),
            (
                names::DISPATCH_CLAIM_DURATION,
                &metrics.claim_duration_seconds,
                &LATENCY_BUCKETS_SECONDS,
            ),
            (
                names::COMPLETION_FLUSH_DURATION,
                &metrics.completion_flush_duration_seconds,
                &LATENCY_BUCKETS_SECONDS,
            ),
            (
                names::MAINTENANCE_PROMOTE_DURATION,
                &metrics.promotion_duration_seconds,
                &LATENCY_BUCKETS_SECONDS,
            ),
            (
                names::JOB_DURATION,
                &metrics.job_duration_seconds,
                &JOB_DURATION_BUCKETS_SECONDS,
            ),
        ];
        let counts: [(&str, &Histogram<u64>); 8] = [
            (names::ENQUEUE_BATCH_SIZE, &metrics.enqueue_batch_size),
            (
                names::DISPATCH_CAPACITY_AVAILABLE,
                &metrics.dispatch_capacity_available,
            ),
            (names::DISPATCH_CLAIM_BATCH_SIZE, &metrics.claim_batch_size),
            (
                names::COMPLETION_FLUSH_BATCH_SIZE,
                &metrics.completion_flush_batch_size,
            ),
            (
                names::MAINTENANCE_PROMOTE_BATCH_SIZE,
                &metrics.promotion_batch_size,
            ),
            (
                names::MAINTENANCE_RESCUE_PASS_SIZE,
                &metrics.maintenance_rescue_pass_size,
            ),
            (
                names::MAINTENANCE_ROTATE_SKIPPED_ROWS,
                &metrics.maintenance_rotate_skipped_rows,
            ),
            (
                names::MAINTENANCE_PRUNE_SKIPPED_ROWS,
                &metrics.maintenance_prune_skipped_rows,
            ),
        ];

        for (_, histogram, _) in &seconds {
            histogram.record(SECONDS_SAMPLE, &[]);
        }
        for (_, histogram) in &counts {
            histogram.record(COUNT_SAMPLE, &[]);
        }
        provider.force_flush().expect("flush metrics");

        let mut exported: BTreeMap<String, (Vec<f64>, Vec<u64>)> = BTreeMap::new();
        for resource in exporter.get_finished_metrics().expect("read metrics") {
            for scope in resource.scope_metrics() {
                for metric in scope.metrics() {
                    let point = match metric.data() {
                        AggregatedMetrics::F64(MetricData::Histogram(histogram)) => {
                            histogram.data_points().next().map(|point| {
                                (point.bounds().collect(), point.bucket_counts().collect())
                            })
                        }
                        AggregatedMetrics::U64(MetricData::Histogram(histogram)) => {
                            histogram.data_points().next().map(|point| {
                                (point.bounds().collect(), point.bucket_counts().collect())
                            })
                        }
                        _ => None,
                    };
                    if let Some(point) = point {
                        exported.insert(metric.name().to_string(), point);
                    }
                }
            }
        }

        let mut expected_names: Vec<&str> = seconds
            .iter()
            .map(|(name, _, _)| *name)
            .chain(counts.iter().map(|(name, _)| *name))
            .collect();
        expected_names.sort_unstable();
        let exported_names: Vec<&str> = exported.keys().map(String::as_str).collect();
        assert_eq!(
            exported_names, expected_names,
            "every histogram must be covered by this test"
        );

        // Index of the bucket holding the single recorded sample; the last
        // bucket is unbounded.
        let upper_bound_of_sample = |name: &str| -> Option<f64> {
            let (bounds, bucket_counts) = &exported[name];
            let index = bucket_counts
                .iter()
                .position(|count| *count == 1)
                .unwrap_or_else(|| panic!("{name}: sample not recorded"));
            bounds.get(index).copied()
        };

        for (name, _, expected_bounds) in &seconds {
            assert_eq!(&exported[*name].0, expected_bounds, "{name} boundaries");
            let upper = upper_bound_of_sample(name)
                .unwrap_or_else(|| panic!("{name}: sample in the overflow bucket"));
            assert!(
                upper < 1.0,
                "{name}: a {SECONDS_SAMPLE}s observation landed in the le={upper} bucket"
            );
        }
        for (name, _) in &counts {
            assert_eq!(&exported[*name].0, &COUNT_BUCKETS, "{name} boundaries");
            assert_eq!(
                upper_bound_of_sample(name),
                Some(COUNT_SAMPLE as f64),
                "{name}: sample bucket"
            );
        }
    }
}
