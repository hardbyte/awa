use crate::executor::DlqPolicy;
use crate::metrics::AwaMetrics;
use crate::runtime::InFlightMap;
use crate::runtime_control::{LeaderObserver, MaintenanceBranch, PruneControl};
use crate::storage::{QueueStorageRuntime, RuntimeStorage};
use crate::sync::MutexExt;
use awa_model::audited_sql;
use awa_model::cron::{
    atomic_enqueue_evaluated, fire_times_from, list_cron_jobs, upsert_cron_job, CronExpr,
    CronJobRow, CronMissedFirePolicy, Timezone,
};
use awa_model::isolation::BeginReadCommitted;
use awa_model::queue_storage::{
    DlqExpiry, PARK_ATTEMPT_BATCH, PROMOTED_DUPLICATE_ERROR, RESCUED_EXPIRED_DUPLICATE_ERROR,
    RESCUED_STALE_DUPLICATE_ERROR, RESCUED_TIMED_OUT_DUPLICATE_ERROR,
};
use awa_model::LongReadHold;
use awa_model::{
    AttemptParkOutcome, AwaError, JobRow, JobState, LaneParkOutcome, PeriodicJob, PromotionLane,
    PruneOutcome, QueueRingPin, QueueStorage, RescueBatch, RescueBatchOptions, RescueScanProgress,
    RescueSlotOrder, RotateOutcome, SkipReason, SpentClaimHeadAdvance, TerminalDeltaRollupOutcome,
};
use chrono::{DateTime, Utc};
use pg_session_lock::SessionAdvisoryLock;
use sqlx::pool::PoolConnection;
use sqlx::{PgPool, Postgres};
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::task::{JoinHandle, JoinSet};
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};
use uuid::Uuid;

/// Rescue threshold used when the client does not set `heartbeat_staleness`.
pub(crate) const DEFAULT_HEARTBEAT_STALENESS: Duration = Duration::from_secs(90);

/// Detached lifecycle hook tasks maintenance may have outstanding at once.
const MAINTENANCE_LIFECYCLE_EVENT_CAPACITY: usize = 1024;
/// How long shutdown waits for the maintenance branches in flight.
const MAINTENANCE_BRANCH_SHUTDOWN_GRACE: Duration = Duration::from_secs(5);
/// How long the leader's pool may have no connection for maintenance before
/// the leader looks for another runtime to take over.
const LEADER_CONNECTION_WAIT: Duration = Duration::from_secs(10);
const LEADER_CONNECTION_CHECK_INTERVAL: Duration = Duration::from_secs(2);
/// Twice the default election interval.
const MIN_HANDOVER_WAIT: Duration = Duration::from_secs(20);
/// `application_name` of the connection the leader runs ring idle checks on.
const IDLE_CHECK_APPLICATION_NAME: &str = "awa-maintenance-idle-check";

/// Closes an idle check connection, giving up after a second on a session the
/// server no longer answers.
async fn close_idle_check_conn(conn: sqlx::PgConnection) {
    use sqlx::Connection;
    let _ = tokio::time::timeout(Duration::from_secs(1), conn.close()).await;
}

#[derive(Clone, Copy)]
enum GatedRing {
    Queue,
    Lease,
    Claim,
}

/// What per-row canonical promotion did with one due row.
enum PerRowPromotion {
    Promoted(String),
    Cancelled(Box<JobRow>),
    Skipped,
}

fn is_unique_violation(err: &sqlx::Error) -> bool {
    matches!(err, sqlx::Error::Database(db_err) if db_err.code().as_deref() == Some("23505"))
}

/// The canonical unique-claim conflict raised by `awa.sync_job_unique_claims`
/// (SQLSTATE 23505, constraint reported as `idx_awa_jobs_unique`). See #388.
fn is_unique_claim_conflict(err: &awa_model::AwaError) -> bool {
    match err {
        awa_model::AwaError::Database(sqlx::Error::Database(db_err)) => {
            db_err.code().as_deref() == Some("23505")
        }
        _ => false,
    }
}

/// Canonical rescue statements write the physical tables directly — the
/// same `DELETE` from `awa.jobs_hot` + `INSERT` into `awa.scheduled_jobs`
/// move the `awa.jobs` view's canonical UPDATE branch performs. The view
/// itself is unusable here: once routing has flipped it exposes (and
/// raises on writes to) only the queue-storage plane, while stuck
/// canonical rows must keep being rescued until finalize (#456). The
/// table triggers keep unique claims and admin dirty keys in sync, so the
/// #388 unique-claim conflict semantics are unchanged.
///
/// What still makes a canonical attempt eligible for each rescue, rechecked
/// by the duplicate cancellation that follows a conflicted per-row rescue.
/// `$4` is the heartbeat staleness in milliseconds.
const HEARTBEAT_RESCUE_ELIGIBLE: &str = "heartbeat_at < now() - ($4 * interval '1 millisecond')";
const DEADLINE_RESCUE_ELIGIBLE: &str = "deadline_at IS NOT NULL AND deadline_at < now()";
const CALLBACK_RESCUE_ELIGIBLE: &str =
    "callback_timeout_at IS NOT NULL AND callback_timeout_at < now()";

/// Single-row variants of the batched canonical rescue statements, used by
/// the #388 fallback. Bodies mirror the batch statements exactly; only the
/// WHERE clause narrows to one id (re-checking the staleness predicate so a
/// row that recovered between selection and update is left alone).
const HEARTBEAT_RESCUE_PER_ROW_SQL: &str = r#"
    WITH candidates AS (
        SELECT id, attempt, max_attempts FROM awa.jobs_hot
        WHERE id = $1
          AND state = 'running'
          AND heartbeat_at < now() - ($2 * interval '1 millisecond')
        FOR UPDATE
    ),
    failed AS (
        UPDATE awa.jobs_hot
        SET state = 'failed',
            finalized_at = now(),
            heartbeat_at = NULL,
            deadline_at = NULL,
            errors = errors || jsonb_build_object(
                'error', 'heartbeat stale: worker presumed dead',
                'attempt', attempt,
                'at', now()
            )::jsonb
        WHERE id IN (SELECT id FROM candidates WHERE attempt >= max_attempts)
        RETURNING *
    ),
    deleted AS (
        DELETE FROM awa.jobs_hot
        WHERE id IN (SELECT id FROM candidates WHERE attempt < max_attempts)
        RETURNING *
    ),
    moved AS (
        INSERT INTO awa.scheduled_jobs (
            id, kind, queue, args, state, priority, attempt, max_attempts,
            run_at, heartbeat_at, deadline_at, attempted_at, finalized_at,
            created_at, errors, metadata, tags, unique_key, unique_states,
            callback_id, callback_timeout_at, callback_filter,
            callback_on_complete, callback_on_fail, callback_transform,
            run_lease, progress
        )
        SELECT
            id, kind, queue, args, 'retryable', priority, attempt, max_attempts,
            run_at, NULL, NULL, attempted_at, now(),
            created_at,
            errors || jsonb_build_object(
                'error', 'heartbeat stale: worker presumed dead',
                'attempt', attempt,
                'at', now()
            )::jsonb,
            metadata, tags, unique_key, unique_states,
            NULL, NULL, NULL, NULL, NULL, NULL,
            run_lease, progress
        FROM deleted
        RETURNING *
    )
    SELECT * FROM failed
    UNION ALL
    SELECT * FROM moved
"#;

const DEADLINE_RESCUE_PER_ROW_SQL: &str = r#"
    WITH candidates AS (
        SELECT id, attempt, max_attempts FROM awa.jobs_hot
        WHERE id = $1
          AND state = 'running'
          AND deadline_at IS NOT NULL
          AND deadline_at < now()
        FOR UPDATE
    ),
    failed AS (
        UPDATE awa.jobs_hot
        SET state = 'failed',
            finalized_at = now(),
            heartbeat_at = NULL,
            deadline_at = NULL,
            errors = errors || jsonb_build_object(
                'error', 'hard deadline exceeded',
                'attempt', attempt,
                'at', now()
            )::jsonb
        WHERE id IN (SELECT id FROM candidates WHERE attempt >= max_attempts)
        RETURNING *
    ),
    deleted AS (
        DELETE FROM awa.jobs_hot
        WHERE id IN (SELECT id FROM candidates WHERE attempt < max_attempts)
        RETURNING *
    ),
    moved AS (
        INSERT INTO awa.scheduled_jobs (
            id, kind, queue, args, state, priority, attempt, max_attempts,
            run_at, heartbeat_at, deadline_at, attempted_at, finalized_at,
            created_at, errors, metadata, tags, unique_key, unique_states,
            callback_id, callback_timeout_at, callback_filter,
            callback_on_complete, callback_on_fail, callback_transform,
            run_lease, progress
        )
        SELECT
            id, kind, queue, args, 'retryable', priority, attempt, max_attempts,
            run_at, NULL, NULL, attempted_at, now(),
            created_at,
            errors || jsonb_build_object(
                'error', 'hard deadline exceeded',
                'attempt', attempt,
                'at', now()
            )::jsonb,
            metadata, tags, unique_key, unique_states,
            NULL, NULL, NULL, NULL, NULL, NULL,
            run_lease, progress
        FROM deleted
        RETURNING *
    )
    SELECT * FROM failed
    UNION ALL
    SELECT * FROM moved
"#;

const CALLBACK_RESCUE_PER_ROW_SQL: &str = r#"
    WITH candidate AS (
        SELECT id, attempt, max_attempts FROM awa.jobs_hot
        WHERE id = $1
          AND state = 'waiting_external'
          AND callback_timeout_at IS NOT NULL
          AND callback_timeout_at < now()
        FOR UPDATE
    ),
    failed AS (
        UPDATE awa.jobs_hot
        SET state = 'failed',
            finalized_at = now(),
            callback_id = NULL,
            callback_timeout_at = NULL,
            callback_filter = NULL,
            callback_on_complete = NULL,
            callback_on_fail = NULL,
            callback_transform = NULL,
            errors = errors || jsonb_build_object(
                'error', 'callback timed out',
                'attempt', attempt,
                'at', now()
            )::jsonb
        WHERE id IN (SELECT id FROM candidate WHERE attempt >= max_attempts)
        RETURNING *
    ),
    deleted AS (
        DELETE FROM awa.jobs_hot
        WHERE id IN (SELECT id FROM candidate WHERE attempt < max_attempts)
        RETURNING *
    ),
    moved AS (
        INSERT INTO awa.scheduled_jobs (
            id, kind, queue, args, state, priority, attempt, max_attempts,
            run_at, heartbeat_at, deadline_at, attempted_at, finalized_at,
            created_at, errors, metadata, tags, unique_key, unique_states,
            callback_id, callback_timeout_at, callback_filter,
            callback_on_complete, callback_on_fail, callback_transform,
            run_lease, progress
        )
        SELECT
            id, kind, queue, args, 'retryable', priority, attempt, max_attempts,
            now() + awa.backoff_duration(attempt, max_attempts),
            heartbeat_at, deadline_at, attempted_at, now(),
            created_at,
            errors || jsonb_build_object(
                'error', 'callback timed out',
                'attempt', attempt,
                'at', now()
            )::jsonb,
            metadata, tags, unique_key, unique_states,
            NULL, NULL, NULL, NULL, NULL, NULL,
            run_lease, progress
        FROM deleted
        RETURNING *
    )
    SELECT * FROM failed
    UNION ALL
    SELECT * FROM moved
"#;

/// How often the leader scans for attempts past their deadline by default.
pub(crate) const DEFAULT_DEADLINE_RESCUE_INTERVAL: Duration = Duration::from_secs(30);

/// Default wall-clock budget for one queue-storage rescue pass.
pub(crate) const DEFAULT_RESCUE_PASS_BUDGET: Duration = Duration::from_secs(1);

/// Default cap on attempts one queue-storage rescue pass rescues.
pub(crate) const DEFAULT_RESCUE_PASS_MAX_ROWS: usize = 5_000;

/// While a rescue kind still has a backlog, its next pass runs after this
/// rather than after its full interval. With the per-pass row cap this bounds
/// a drain to about `rescue_pass_max_rows` attempts per second per kind.
const RESCUE_BACKLOG_INTERVAL: Duration = Duration::from_secs(1);

/// Claims each slot's cursor walk examines in every batch of a pass that may
/// take more than one: deadline rescue, and stale-heartbeat rescue once its
/// owners are confirmed gone. Every claim examined costs its closure checks,
/// so a narrow window keeps each batch's transaction short; the pass continues
/// while windows come back full. A pass limited to one batch keeps the store's
/// wider default so it can walk past a long closed prefix.
const RESCUE_FOLLOW_UP_SCAN_LIMIT: usize = 2_000;

/// One batch in this many visits the other claim slots before the oldest, so
/// a long drain of the oldest slot leaves the rest at least that share.
const RESCUE_OTHERS_FIRST_EVERY: usize = 4;

/// Runtime snapshots the leader reads before accelerating stale-heartbeat rescue. A runtime is `fresh` while its snapshot is
/// within three effective snapshot intervals. An unconfirmed phase exists only
/// when 3 * max(snapshot_interval, 1s) < heartbeat staleness ($1, milliseconds).
/// With a larger interval a stalled live runtime can pass directly from fresh
/// to gone; this evidence is a bounded heuristic, not proof of process death.
/// `last_gone_heartbeat` estimates the last heartbeat of a gone runtime from
/// its final snapshot and configured interval.
const RESCUE_RUNTIME_EVIDENCE_SQL: &str = r#"
    SELECT
        count(*) FILTER (WHERE fresh AND NOT heartbeat_alive)::bigint AS fresh_without_heartbeat,
        count(*) FILTER (WHERE NOT fresh AND NOT gone)::bigint AS unconfirmed,
        max(last_seen_at + snapshot_interval_ms * 2 * interval '1 millisecond')
            FILTER (WHERE gone) AS last_gone_heartbeat
    FROM (
        SELECT
            heartbeat_alive,
            last_seen_at,
            snapshot_interval_ms,
            last_seen_at >= now() - GREATEST(snapshot_interval_ms, 1000) * 3 * interval '1 millisecond'
                AS fresh,
            last_seen_at < now() - GREATEST(snapshot_interval_ms, 1000) * 3 * interval '1 millisecond'
                AND last_seen_at < now() - $1 * interval '1 millisecond'
                AS gone
        FROM awa.runtime_instances
    ) AS runtimes
"#;

/// Whether each queue dead-letters exhausted jobs, as the workers serving it
/// report in their runtime snapshots. Workers whose snapshot is within three
/// effective snapshot intervals decide. While they differ, as in a rolling
/// deploy, a queue that any of them dead-letters is dead-lettered, because
/// that keeps the job longer. A queue with no such worker follows its latest
/// report, since the attempts being rescued may be those of its last worker.
const RESCUE_DLQ_POLICY_SQL: &str = r#"
    SELECT
        queue,
        COALESCE(
            bool_or(dlq_enabled) FILTER (WHERE fresh),
            (array_agg(dlq_enabled ORDER BY last_seen_at DESC))[1]
        ) AS dlq_enabled
    FROM (
        SELECT
            report ->> 'queue' AS queue,
            (report -> 'config' ->> 'dlq_enabled')::boolean AS dlq_enabled,
            runtime.last_seen_at,
            runtime.last_seen_at >= now()
                - GREATEST(runtime.snapshot_interval_ms, 1000) * 3 * interval '1 millisecond'
                AS fresh
        FROM awa.runtime_instances AS runtime
        CROSS JOIN LATERAL jsonb_array_elements(runtime.queues) AS report
    ) AS reports
    WHERE queue IS NOT NULL AND dlq_enabled IS NOT NULL
    GROUP BY queue
"#;

/// The queue-storage rescue kinds a leader drains in passes of batches.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
enum RescueKind {
    Heartbeat,
    Deadline,
    Callback,
}

impl RescueKind {
    /// The `awa.rescue.kind` attribute value, as on `awa.maintenance.rescues`.
    fn as_str(self) -> &'static str {
        match self {
            Self::Heartbeat => "heartbeat",
            Self::Deadline => "deadline",
            Self::Callback => "callback_timeout",
        }
    }
}

/// Why a queue-storage rescue pass stopped taking batches.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RescuePassEnd {
    /// The last batch found fewer eligible attempts than its limit.
    Drained,
    /// The pass budget is spent.
    TimeBudget,
    /// The pass reached `rescue_pass_max_rows`.
    RowLimit,
    /// Stale-heartbeat only: the runtime snapshots do not yet show that the
    /// owners of stale claims are gone, so the pass keeps to one batch.
    OwnersUnconfirmed,
    Error,
}

impl RescuePassEnd {
    fn as_str(self) -> &'static str {
        match self {
            Self::Drained => "drained",
            Self::TimeBudget => "time_budget",
            Self::RowLimit => "row_limit",
            Self::OwnersUnconfirmed => "owners_unconfirmed",
            Self::Error => "error",
        }
    }

    /// The pass stopped with eligible attempts left that it was allowed to
    /// take, so the next pass should come sooner than the interval.
    fn backlog_remains(self) -> bool {
        matches!(self, Self::TimeBudget | Self::RowLimit)
    }
}

/// The leader's record of whether every runtime that could own a stale
/// claim is gone. A claim does not record its runtime, so the evidence is
/// fleet-wide: every runtime snapshot is either fresh with its heartbeat
/// loop alive, or silent for at least the heartbeat staleness. That must
/// hold at every sample for a full staleness window before a stale-heartbeat
/// rescue may run extra batches or early passes. This settled window may have
/// started before a runtime stalled. If freshness lasts at least the staleness,
/// that runtime can pass directly from fresh to gone without resetting it.
/// A gap between samples longer than half the staleness restarts the window,
/// because a stall the leader did not sample could have hidden behind it.
#[derive(Debug, Default)]
struct RescueOwnerEvidence {
    steady_since: Option<Instant>,
    last_sample: Option<Instant>,
}

impl RescueOwnerEvidence {
    /// Record one sample and return whether the evidence now allows a
    /// stale-heartbeat pass to take more than one batch.
    fn observe(&mut self, now: Instant, settled: bool, staleness: Duration) -> bool {
        let sampled_recently = self
            .last_sample
            .is_some_and(|last| now.saturating_duration_since(last) <= staleness / 2);
        self.last_sample = Some(now);
        if !settled {
            self.steady_since = None;
            return false;
        }
        if !sampled_recently {
            self.steady_since = Some(now);
        }
        let steady_since = *self.steady_since.get_or_insert(now);
        now.saturating_duration_since(steady_since) >= staleness
    }
}

/// A normal interval tick is a baseline visit even if scheduler jitter makes
/// its actual start slightly earlier than one interval after the last start.
/// A reset tick is accelerated work and must retain the owner/cadence gate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RescueTickOrigin {
    Ordinary,
    Backlog,
}

struct RescueTimer {
    interval: tokio::time::Interval,
    next_origin: RescueTickOrigin,
}

impl RescueTimer {
    fn new(period: Duration) -> Self {
        Self {
            interval: leader_loop_interval(period),
            next_origin: RescueTickOrigin::Ordinary,
        }
    }

    async fn tick(&mut self) -> RescueTickOrigin {
        self.interval.tick().await;
        // Consume even when the caller's branch cooldown skips this tick.
        std::mem::replace(&mut self.next_origin, RescueTickOrigin::Ordinary)
    }

    fn reset_after(&mut self, duration: Duration) {
        self.interval.reset_after(duration);
        self.next_origin = RescueTickOrigin::Backlog;
    }
}

/// A sweep survives early re-arms: closed history must not keep the leader
/// scanning once a cursor has made a full revolution. The first window is
/// already visited, so crossing its end after wrapping completes the sweep.
#[derive(Debug, Default)]
struct RescueSweep {
    cursors: HashMap<i32, Vec<RescueSweepCursor>>,
    idle_slots: Vec<i32>,
    last_revisit: Option<Instant>,
}

#[derive(Debug, Default)]
struct RescueSweepCursor {
    first: Option<(DateTime<Utc>, i64, i64)>,
    previous: Option<(DateTime<Utc>, i64, i64)>,
    wrapped: bool,
    /// The latest scan left its window unfilled.
    drained: bool,
    done: bool,
}

impl RescueSweep {
    /// A long drain must revisit slots whose claims have become eligible
    /// since their last scan. Keep unfinished cursors so a large history
    /// sweep still converges across these ordinary-cadence revisits.
    fn revisit(&mut self, now: Instant, interval: Duration, origin: RescueTickOrigin) {
        if origin == RescueTickOrigin::Ordinary
            || self
                .last_revisit
                .is_none_or(|last| now.saturating_duration_since(last) >= interval)
        {
            self.idle_slots.clear();
            for cursor in self.cursors.values_mut().flatten() {
                if cursor.done {
                    *cursor = RescueSweepCursor::default();
                }
            }
            self.last_revisit = Some(now);
        }
    }

    fn observe(&mut self, progress: RescueScanProgress) {
        let cursors = self.cursors.entry(progress.slot).or_default();
        cursors.resize_with(progress.cursors.len(), RescueSweepCursor::default);
        for (cursor, progress) in cursors.iter_mut().zip(progress.cursors) {
            if !progress.saturated {
                cursor.drained = true;
                cursor.done = true;
            } else if cursor.drained {
                // A drained cursor whose window fills again starts a new sweep.
                *cursor = RescueSweepCursor::default();
            }
            if let Some(position) = progress.position {
                if let Some(first) = cursor.first {
                    let crossed = cursor.previous.is_some_and(|previous| position <= previous);
                    cursor.done |= (cursor.wrapped && crossed)
                        || ((cursor.wrapped || crossed) && position >= first);
                    cursor.wrapped |= crossed;
                } else {
                    cursor.first = Some(position);
                }
                cursor.previous = Some(position);
            }
        }
        if !cursors.is_empty() && cursors.iter().all(|cursor| cursor.done) {
            self.idle_slots.push(progress.slot);
        }
    }
}

/// An early re-arm may run after owner evidence disappears. Keep ordinary
/// first batches on their original cadence; every accelerated batch needs
/// the same owner cutoff as follow-up batches.
#[derive(Debug, Default)]
struct RescueHeartbeatCadence {
    last_baseline: Option<Instant>,
}

impl RescueHeartbeatCadence {
    fn select(
        &mut self,
        now: Instant,
        interval: Duration,
        cutoff: Option<DateTime<Utc>>,
        origin: RescueTickOrigin,
    ) -> Option<Option<DateTime<Utc>>> {
        if origin == RescueTickOrigin::Ordinary
            || self
                .last_baseline
                .is_none_or(|last| now.saturating_duration_since(last) >= interval)
        {
            self.last_baseline = Some(now);
            Some(None)
        } else {
            cutoff.map(Some)
        }
    }
}

/// Per-queue or global retention policy for completed and failed/cancelled jobs.
#[derive(Debug, Clone)]
pub struct RetentionPolicy {
    /// How long to keep completed jobs before cleanup.
    pub completed: Duration,
    /// How long to keep failed/cancelled jobs before cleanup.
    pub failed: Duration,
    /// How long to keep DLQ rows before cleanup.
    pub dlq: Option<Duration>,
}

impl Default for RetentionPolicy {
    fn default() -> Self {
        Self {
            completed: Duration::from_secs(86400), // 24h
            failed: Duration::from_secs(259200),   // 72h
            dlq: None,
        }
    }
}

/// Per-branch observability state for the maintenance leader's main
/// `tokio::select!` loop. Tracks the most recent body duration so the
/// next fire of the same branch can decide whether it was already
/// overdue, and an `is_delayed` flag so we only log/count one event per
/// "overrun episode" rather than once per tick.
///
/// Wired through `AwaMetrics` — see [`crate::metrics::AwaMetrics`] for the
/// instrument definitions. Issue #242.
#[derive(Debug, Default)]
struct MaintenanceBranchState {
    /// Body duration of the previous run of this branch. `None` until the
    /// branch has run at least once.
    last_duration: Option<Duration>,
    /// When the run in progress started. `None` between runs.
    running_since: Option<Instant>,
    /// True when we've emitted the on-time -> delayed warning/counter
    /// for the current overrun episode. Cleared on the recovery
    /// transition.
    is_delayed: bool,
    /// Number of consecutive overrun observations (last_duration above
    /// the upper threshold). Samples inside the deadband neither
    /// advance this counter nor reset it.
    consecutive_overrun: u32,
    /// Mirror of `consecutive_overrun` for clearly-on-time samples
    /// (last_duration below the lower threshold). Used to gate
    /// delayed -> on-time recovery with the same K-consecutive
    /// requirement.
    consecutive_ontime: u32,
    /// Wall-clock deadline that suppresses the branch body while the
    /// branch is unhealthy: ticks arriving before it are skipped. Armed on
    /// flip-to-delayed AND on every overrun observation while already
    /// delayed, so a branch that keeps failing keeps quietly waiting
    /// instead of hammering the database.
    cooldown_until: Option<Instant>,
}

/// How many consecutive observations the branch tracker requires before
/// flipping `is_delayed` either direction. Combined with the
/// duration-margin thresholds below: a sample inside the deadband
/// (between `LOWER_FACTOR_*` and `UPPER_FACTOR_*` of `tick_interval`)
/// doesn't advance either counter, so the boundary flap from #316's
/// post-mortem stops at the source. A sample outside the deadband
/// still needs `OVERRUN_HYSTERESIS_K` peers on the same side before
/// the state flips.
const OVERRUN_HYSTERESIS_K: u32 = 3;

/// Duration-margin thresholds. Crossing
/// `last_duration > tick_interval * UPPER` counts as an overrun
/// sample; `last_duration < tick_interval * LOWER` counts as an
/// on-time sample. Everything in between is a deadband that leaves
/// both counters untouched.
///
/// `UPPER = 3/2` and `LOWER = 7/10` give a generous deadband — the
/// branch has to be at 70% of its tick or below to count as recovered,
/// and 50% above its tick to count as overrunning. This prevents
/// 51ms-vs-49ms jitter at the 50ms boundary from advancing either
/// counter, which is what bench evidence on #316 showed was still
/// happening with K-only hysteresis. Integer ratios avoid f64 in the
/// hot path.
const OVERRUN_UPPER_NUM: u32 = 3;
const OVERRUN_UPPER_DEN: u32 = 2;
const OVERRUN_LOWER_NUM: u32 = 7;
const OVERRUN_LOWER_DEN: u32 = 10;

/// Cooldown armed after an overrun, as a multiple of the offending body's
/// duration. A branch that merely runs slower than its interval settles at
/// roughly a one-third duty cycle (`D / (D + 2D)`) instead of going
/// near-silent.
const BRANCH_COOLDOWN_BODY_MULTIPLE: u32 = 2;

/// Upper bound on a single cooldown. The cooldown is a wall-clock duration
/// because the leader loop's ticks are not evenly serviced: under CPU
/// starvation a branch's tick is consumed only once many loop iterations
/// have passed, so a tick-count cooldown stretches to many times its nominal
/// length. Five seconds bounds how long a pathologically slow body (minutes
/// long) can silence a branch, and is shorter than the default interval of
/// every rescue and cleanup branch, so at default settings the cooldown has
/// expired by the next tick.
const BRANCH_COOLDOWN_MAX: Duration = Duration::from_secs(5);

/// How often the leader records the age of its branches in progress.
const BRANCH_AGE_SAMPLE_INTERVAL: Duration = Duration::from_secs(1);

/// The branch label of a prune pass that runs while new long reads are held
/// back. It covers every ring, so it is not a run of any one ring's branch.
const GATED_PRUNE_BRANCH: &str = "gated_prune";

/// Interval for one branch of the leader loop. A tick that is serviced late
/// (the loop was busy with another branch, or the runtime was starved)
/// restarts the period from that moment, so a branch never gets back-to-back
/// catch-up ticks that would crowd out the others. `Skip` would realign to
/// the original grid and could fire again almost immediately after a late
/// tick; `Delay` guarantees a full period between consecutive bodies.
fn leader_loop_interval(period: Duration) -> tokio::time::Interval {
    let mut interval = tokio::time::interval(period);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    interval
}

/// Records the start of one branch body and emits observability when the
/// body returns. Constructed by [`MaintenanceBranchTracker::try_begin`], which
/// also applies the previous-run overrun check before the body starts so
/// the warning/counter line up with the fire moment described in #242.
struct BranchTimer<'a> {
    tracker: &'a MaintenanceBranchTracker,
    branch: &'static str,
    metrics: &'a crate::metrics::AwaMetrics,
    started_at: Instant,
}

impl<'a> BranchTimer<'a> {
    /// Run the branch body, then stop the timer: see [`Self::finish_with`].
    /// A failure the body reports through [`branch_failed`] is recorded as
    /// the sample's `error.type`.
    async fn run<T>(self, body: impl std::future::Future<Output = T>) -> T {
        let (value, failure) = BRANCH_FAILURE
            .scope(std::cell::Cell::new(None), async {
                let value = body.await;
                (value, BRANCH_FAILURE.with(std::cell::Cell::get))
            })
            .await;
        self.finish_with(failure);
        value
    }

    #[cfg(test)]
    fn finish(self) {
        self.finish_with(None);
    }

    /// Stop the timer, record the duration into both the per-branch
    /// histogram, with `error_type` when the body failed, and the tracker's
    /// state. Must be called once after the body returns — there is no
    /// `Drop` impl so a panic-mid-body would leave the histogram
    /// un-recorded, which is fine: a panicking maintenance branch is a
    /// bigger story than the missing sample.
    fn finish_with(self, error_type: Option<&'static str>) {
        let duration = self.started_at.elapsed();
        self.metrics
            .record_maintenance_branch_outcome(self.branch, duration, error_type);
        self.tracker.record_finish(self.branch, duration);
    }
}

tokio::task_local! {
    /// The `error.type` of the first failure the maintenance branch body
    /// running on this task reported, if any. Scoped by [`BranchTimer::run`].
    static BRANCH_FAILURE: std::cell::Cell<Option<&'static str>>;
}

/// An error a maintenance branch reports, by its low-cardinality class.
trait BranchError {
    fn branch_error_type(&self) -> &'static str;
}

impl BranchError for AwaError {
    fn branch_error_type(&self) -> &'static str {
        self.error_type()
    }
}

impl BranchError for sqlx::Error {
    fn branch_error_type(&self) -> &'static str {
        awa_model::sqlx_error_type(self)
    }
}

/// Mark the maintenance branch body running on this task as failed, so its
/// `awa.maintenance.branch.duration` sample carries `error.type`. The first
/// failure of a run names it. Outside a branch body it does nothing.
fn branch_failed(err: &impl BranchError) {
    let error_type = err.branch_error_type();
    let _ = BRANCH_FAILURE.try_with(|failure| {
        if failure.get().is_none() {
            failure.set(Some(error_type));
        }
    });
}

/// Owns the per-branch overrun state for the maintenance leader's loops.
/// The recovery and hygiene loops share it on one task, so access never
/// overlaps, but the task is `tokio::spawn`-ed and must be `Send`, so this
/// is a `std::sync::Mutex` rather than a `RefCell`. State is keyed by
/// branch and the guard is never held across an `.await`; cost is one
/// uncontended lock per branch tick.
#[derive(Default)]
struct MaintenanceBranchTracker {
    branches: std::sync::Mutex<HashMap<&'static str, MaintenanceBranchState>>,
}

impl MaintenanceBranchTracker {
    fn new() -> Self {
        Self {
            branches: std::sync::Mutex::new(HashMap::new()),
        }
    }

    /// Call at the moment a branch arm fires, before running its body.
    /// Applies cooldown + duration-margin hysteresis, then either:
    ///   * returns `Some(BranchTimer)` so the caller runs the body
    ///     and calls `.finish()`, or
    ///   * returns `None` to signal "skip this tick" — the body
    ///     must not run, and no duration sample is recorded for this
    ///     tick (so the K-on-time counter doesn't advance for skipped
    ///     work).
    ///
    /// Two gating phases:
    ///
    /// 1. **Cooldown.** If `cooldown_until` is in the future, return
    ///    `None`. The deadline is wall-clock, set on flip-to-delayed and
    ///    re-armed on every subsequent overrun observation, so an
    ///    unhealthy branch backs off instead of beating on the database
    ///    every tick.
    /// 2. **Duration-margin hysteresis.** Compare `last_duration` to
    ///    `tick_interval * UPPER/LOWER`. Outside the deadband, advance
    ///    the matching K-counter; inside, leave both alone. Crossing
    ///    K-consecutive on either side flips `is_delayed` and may
    ///    arm cooldown.
    fn try_begin<'a>(
        &'a self,
        branch: &'static str,
        tick_interval: Duration,
        metrics: &'a crate::metrics::AwaMetrics,
    ) -> Option<BranchTimer<'a>> {
        self.try_begin_at(branch, tick_interval, metrics, true, Instant::now())
    }

    /// Like [`Self::try_begin`] for latency-critical, cheap, idempotent
    /// branches that must run on every tick: overruns are still tracked,
    /// warned about and counted, but never suppress the body.
    fn try_begin_without_cooldown<'a>(
        &'a self,
        branch: &'static str,
        tick_interval: Duration,
        metrics: &'a crate::metrics::AwaMetrics,
    ) -> Option<BranchTimer<'a>> {
        self.try_begin_at(branch, tick_interval, metrics, false, Instant::now())
    }

    fn try_begin_at<'a>(
        &'a self,
        branch: &'static str,
        tick_interval: Duration,
        metrics: &'a crate::metrics::AwaMetrics,
        arm_cooldown: bool,
        now: Instant,
    ) -> Option<BranchTimer<'a>> {
        let mut branches = self.branches.lock_unpoisoned();
        let state = branches.entry(branch).or_default();

        // Phase 1: cooldown gate. Purely wall-clock; the branch stays
        // quiet until the deadline passes, however many ticks that takes.
        match state.cooldown_until {
            Some(until) if now < until => return None,
            Some(_) => state.cooldown_until = None,
            None => {}
        }

        // Phase 2: duration-margin + K-consecutive hysteresis.
        // `take()` consumes the sample so we evaluate each body's
        // duration exactly once. Without this, when cooldown returns
        // None (no body runs → no new sample), the next post-cooldown
        // `try_begin` would re-read the same pre-flip overrun sample,
        // see `consecutive_overrun >= K` already, and re-arm cooldown
        // forever. The branch would never run its body again until
        // the worker restarts. Codex + CodeRabbit both flagged this
        // on PR #318.
        //
        // Cooldowns are paced by the offending body's own duration so a
        // consistently slow branch keeps a bounded duty cycle (~1/3).
        let cooldown_for = |last_duration: Duration| -> Duration {
            (last_duration * BRANCH_COOLDOWN_BODY_MULTIPLE).min(BRANCH_COOLDOWN_MAX)
        };
        if let Some(last_duration) = state.last_duration.take() {
            // Integer-ratio thresholds — avoid f64 in the hot path.
            let upper_threshold = tick_interval * OVERRUN_UPPER_NUM / OVERRUN_UPPER_DEN;
            let lower_threshold = tick_interval * OVERRUN_LOWER_NUM / OVERRUN_LOWER_DEN;

            if last_duration > upper_threshold {
                state.consecutive_overrun = state.consecutive_overrun.saturating_add(1);
                state.consecutive_ontime = 0;
                let cross_threshold = state.consecutive_overrun >= OVERRUN_HYSTERESIS_K;
                if cross_threshold && !state.is_delayed {
                    state.is_delayed = true;
                    let cooldown = arm_cooldown.then(|| cooldown_for(last_duration));
                    state.cooldown_until = cooldown.map(|cooldown| now + cooldown);
                    warn!(
                        branch,
                        last_duration_ms = last_duration.as_millis() as u64,
                        tick_interval_ms = tick_interval.as_millis() as u64,
                        upper_threshold_ms = upper_threshold.as_millis() as u64,
                        consecutive_overrun = state.consecutive_overrun,
                        cooldown_ms = cooldown.map_or(0, |cooldown| cooldown.as_millis() as u64),
                        "maintenance branch overran tick interval",
                    );
                    metrics.record_maintenance_branch_overrun(branch);
                    if cooldown.is_some() {
                        return None;
                    }
                } else if cross_threshold && state.is_delayed && arm_cooldown {
                    // Already delayed and another overrun arrived —
                    // re-arm a duration-paced cooldown but stay quiet
                    // about it.
                    state.cooldown_until = Some(now + cooldown_for(last_duration));
                    return None;
                }
            } else if last_duration < lower_threshold {
                state.consecutive_ontime = state.consecutive_ontime.saturating_add(1);
                state.consecutive_overrun = 0;
                if state.consecutive_ontime >= OVERRUN_HYSTERESIS_K && state.is_delayed {
                    state.is_delayed = false;
                    warn!(
                        branch,
                        last_duration_ms = last_duration.as_millis() as u64,
                        tick_interval_ms = tick_interval.as_millis() as u64,
                        lower_threshold_ms = lower_threshold.as_millis() as u64,
                        consecutive_ontime = state.consecutive_ontime,
                        "maintenance branch recovered to on-time",
                    );
                }
            } else {
                // Deadband — neither counter advances. This is the
                // explicit no-op that kills the 49ms-vs-51ms flap.
            }
        }
        let started_at = Instant::now();
        state.running_since = Some(started_at);
        drop(branches);
        Some(BranchTimer {
            tracker: self,
            branch,
            metrics,
            started_at,
        })
    }

    /// Every branch that has run on this tracker, with how long its run in
    /// progress has taken at `now`: zero for a branch between runs.
    fn running_ages(&self, now: Instant) -> Vec<(&'static str, Duration)> {
        self.branches
            .lock_unpoisoned()
            .iter()
            .map(|(branch, state)| {
                let age = state
                    .running_since
                    .map_or(Duration::ZERO, |since| now.saturating_duration_since(since));
                (*branch, age)
            })
            .collect()
    }

    /// Internal — called by [`BranchTimer::finish`] to stash the body's
    /// wall-clock duration so the next fire of the same branch can apply
    /// the overrun check.
    fn record_finish(&self, branch: &'static str, duration: Duration) {
        let mut branches = self.branches.lock_unpoisoned();
        let state = branches.entry(branch).or_default();
        state.last_duration = Some(duration);
        state.running_since = None;
    }

    /// Test helper — read the current state for one branch. Not used in
    /// production code paths.
    #[cfg(test)]
    fn snapshot(&self, branch: &'static str) -> Option<(Option<Duration>, bool)> {
        let branches = self.branches.lock_unpoisoned();
        branches
            .get(branch)
            .map(|state| (state.last_duration, state.is_delayed))
    }

    /// Test-only — read the per-branch cooldown deadline and consecutive
    /// counters so tests can assert on the full state machine.
    #[cfg(test)]
    fn cooldown_snapshot(&self, branch: &'static str) -> Option<(Option<Instant>, u32, u32)> {
        let branches = self.branches.lock_unpoisoned();
        branches.get(branch).map(|state| {
            (
                state.cooldown_until,
                state.consecutive_overrun,
                state.consecutive_ontime,
            )
        })
    }
}

/// Per-segment exponential backoff for the prune step of the queue /
/// lease / claim ring-rotation branches. The rotate step is always
/// cheap (cursor advance under an advisory lock); the prune step is
/// what hurts under pinned MVCC: every tick attempts a best-effort child
/// exclusive child lock and liveness checks.
/// Under a pinned snapshot the child can't be reclaimed, so prune
/// returns `SkippedActive` repeatedly. This tracker skips the next
/// 2^level ticks (capped at 32, and at [`MAX_PRUNE_BACKOFF`]) after
/// `SkippedActive`, doubling on each repeat. `Blocked` is transient lock contention and retries next tick;
/// it and a successful `Pruned` reset to no backoff. `Noop` (nothing to
/// consider) leaves state unchanged — backoff is for "I tried and couldn't",
/// not "there's nothing to do."
#[derive(Default)]
struct PruneBackoffTracker {
    branches: std::sync::Mutex<HashMap<&'static str, PruneBackoffState>>,
}

#[derive(Debug, Default)]
struct PruneBackoffState {
    /// Number of upcoming ticks to skip the prune call entirely.
    /// Decremented on every `should_skip` poll; the tick where it
    /// reaches 0 actually runs prune again.
    skip_remaining: u32,
    /// When prune runs again even with ticks left to skip.
    retry_by: Option<Instant>,
    /// Lock contention outcomes since the last other one.
    blocked_in_a_row: u32,
    /// Last backoff exponent applied. Used to set `skip_remaining` to
    /// `1 << level` on the next failure. Reset to 0 on `Pruned`.
    backoff_level: u8,
    /// Last destructive prune committed by this maintenance leader. An idle
    /// cursor derives its oldest sealed target and skips only on an exact
    /// slot/generation match.
    last_pruned: Option<(i32, i64)>,
}

/// Cap on the backoff exponent. `2^5 = 32` ticks; at the 1000ms default
/// `lease_rotate_interval` that is ~32s between prune attempts under
/// sustained pin pressure. Long enough to cut the per-tick scan cost
/// dramatically; short enough that prune resumes promptly once the
/// snapshot is released.
const MAX_PRUNE_BACKOFF_LEVEL: u8 = 5;

/// The longest one backoff lasts. Ticks stretch to several seconds on a busy
/// database, where 32 of them would keep a ring from turning for minutes.
const MAX_PRUNE_BACKOFF: Duration = Duration::from_secs(32);

/// How many times in a row a prune is blocked before the leader holds back
/// long reads for it. One blocked prune is routine and retries next tick.
const BLOCKED_PRUNES_BEFORE_GATE: u32 = 2;

/// How long a gated prune waits for the long reads in progress. New ones wait
/// behind it, so this also bounds how long they are held back.
const GATED_PRUNE_READ_WAIT: Duration = Duration::from_secs(30);

/// How long one gated pass keeps pruning, and so keeps long reads waiting,
/// before it lets them through. The prune in progress then still finishes.
const GATED_PRUNE_BUDGET: Duration = Duration::from_secs(5);

/// The pause before a gated pass tries again after some other statement
/// blocked it.
const GATED_PRUNE_RETRY_GAP: Duration = Duration::from_millis(50);

/// Connections of the pool a gated pass works on: one holds the gate, and a
/// rotation or prune uses at most two.
const GATED_PRUNE_CONNECTIONS: u32 = 3;

/// Long reads held back, and the connections to prune on meanwhile. The reads
/// wait for the gate on connections of their own pool, which can be the
/// leader's: a pass that needed one of those could wait for them while they
/// wait for it.
struct GatedPass {
    gate: LongReadHold,
    pool: PgPool,
}

/// The wait for the gate that holds back long reads, `None` when they outlast
/// it.
type GateWait<'a> =
    std::pin::Pin<Box<dyn std::future::Future<Output = Option<GatedPass>> + Send + 'a>>;

impl PruneBackoffTracker {
    fn new() -> Self {
        Self::default()
    }

    /// Returns true when the caller should skip this tick's prune.
    /// Side effect: decrements `skip_remaining` when non-zero.
    fn should_skip(&self, branch: &'static str) -> bool {
        let mut branches = self.branches.lock_unpoisoned();
        let state = branches.entry(branch).or_default();
        if state
            .retry_by
            .is_some_and(|retry_by| Instant::now() >= retry_by)
        {
            state.skip_remaining = 0;
            state.retry_by = None;
        }
        if state.skip_remaining > 0 {
            state.skip_remaining -= 1;
            true
        } else {
            false
        }
    }

    /// Clears `branch`'s backoff, so its next tick runs prune.
    fn reset(&self, branch: &'static str) {
        let mut branches = self.branches.lock_unpoisoned();
        let state = branches.entry(branch).or_default();
        state.skip_remaining = 0;
        state.backoff_level = 0;
    }

    /// Ends `branch`'s backoff after `wait` if it would last longer.
    fn retry_within(&self, branch: &'static str, wait: Duration) {
        let mut branches = self.branches.lock_unpoisoned();
        let state = branches.entry(branch).or_default();
        let latest = Instant::now() + wait;
        state.retry_by = Some(state.retry_by.map_or(latest, |at| at.min(latest)));
    }

    /// Whether prune of some ring keeps losing its locks to other statements.
    fn wants_gate(&self) -> bool {
        self.branches
            .lock_unpoisoned()
            .values()
            .any(|state| state.blocked_in_a_row >= BLOCKED_PRUNES_BEFORE_GATE)
    }

    /// Starts the count for [`Self::wants_gate`] again on every branch.
    fn forget_blocked(&self) {
        for state in self.branches.lock_unpoisoned().values_mut() {
            state.blocked_in_a_row = 0;
        }
    }

    /// What a repeat of `branch`'s prune would work from: whether the last one
    /// was blocked, and the last slot and generation pruned.
    fn progress(&self, branch: &'static str) -> (bool, Option<(i32, i64)>) {
        self.branches
            .lock_unpoisoned()
            .get(branch)
            .map_or((false, None), |state| {
                (state.blocked_in_a_row > 0, state.last_pruned)
            })
    }

    /// Update backoff state: active data backs off, lock contention retries
    /// next tick, successful pruning resets, and no-work outcomes are neutral.
    fn record_outcome(&self, branch: &'static str, outcome: &PruneOutcome) {
        let mut branches = self.branches.lock_unpoisoned();
        let state = branches.entry(branch).or_default();
        state.blocked_in_a_row = match outcome {
            PruneOutcome::Blocked { .. } => state.blocked_in_a_row.saturating_add(1),
            _ => 0,
        };
        match outcome {
            PruneOutcome::Pruned {
                slot, generation, ..
            } => {
                state.skip_remaining = 0;
                state.backoff_level = 0;
                state.last_pruned = Some((*slot, *generation));
            }
            PruneOutcome::Blocked { .. } => {
                state.skip_remaining = 0;
                state.backoff_level = 0;
            }
            PruneOutcome::SkippedActive { .. } => {
                state.backoff_level = state
                    .backoff_level
                    .saturating_add(1)
                    .min(MAX_PRUNE_BACKOFF_LEVEL);
                state.skip_remaining = 1u32 << state.backoff_level;
                state.retry_by = Some(Instant::now() + MAX_PRUNE_BACKOFF);
            }
            PruneOutcome::Noop => {}
        }
    }

    fn already_pruned_for_cursor(
        &self,
        branch: &'static str,
        current_slot: i32,
        cursor_generation: i64,
        slot_count: usize,
    ) -> Option<(i32, i64)> {
        let initialized_slots = (cursor_generation + 1).min(slot_count as i64);
        if initialized_slots <= 1 {
            return None;
        }
        let offset = initialized_slots - 1;
        let target_generation = cursor_generation - offset;
        let target_slot = (i64::from(current_slot) - offset).rem_euclid(slot_count as i64) as i32;
        let branches = self.branches.lock_unpoisoned();
        let (slot, generation) = branches.get(branch)?.last_pruned?;
        (slot == target_slot && generation == target_generation).then_some((slot, generation))
    }

    #[cfg(test)]
    fn snapshot(&self, branch: &'static str) -> Option<(u32, u8)> {
        let branches = self.branches.lock_unpoisoned();
        branches
            .get(branch)
            .map(|state| (state.skip_remaining, state.backoff_level))
    }
}

/// Longest a ring that keeps reporting idle goes between rotate checks.
const IDLE_ROTATE_MAX_GAP: Duration = Duration::from_secs(4);

/// Thins rotate checks on a ring that keeps reporting idle.
///
/// An idle outcome means every partition of the ring is empty, so the
/// check can only find work once new rows arrive. Each consecutive idle
/// outcome doubles the ticks skipped before the next check, up to
/// [`IDLE_ROTATE_MAX_GAP`]; any other outcome restores every-tick checks.
/// New rows in an idle ring can be observed up to the gap later.
struct IdleRotateBackoff {
    idle_streak: u32,
    skip_remaining: u32,
    max_skip: u32,
}

impl IdleRotateBackoff {
    fn new(interval: Duration) -> Self {
        let ticks = IDLE_ROTATE_MAX_GAP.as_nanos() / interval.as_nanos().max(1);
        Self {
            idle_streak: 0,
            skip_remaining: 0,
            max_skip: u32::try_from(ticks.saturating_sub(1)).unwrap_or(u32::MAX),
        }
    }

    /// True when this tick's rotate check should be skipped.
    fn should_skip(&mut self) -> bool {
        if self.skip_remaining > 0 {
            self.skip_remaining -= 1;
            true
        } else {
            false
        }
    }

    fn record(&mut self, idle: bool) {
        if idle {
            self.idle_streak = self.idle_streak.saturating_add(1);
            self.skip_remaining = ((1u32 << self.idle_streak.min(16)) - 1).min(self.max_skip);
        } else {
            self.idle_streak = 0;
            self.skip_remaining = 0;
        }
    }
}

/// The slot and generation of a ring whose cursor the tick left in place with
/// nothing in the way of its next rotation: the ring is empty, or its current
/// slot is still filling. While the cursor stays, so does the slot prune would
/// pick, and once pruned it takes no new rows until the ring comes round to it.
/// A row that lands there late makes the rotation into it busy, and prune
/// resumes.
fn resting_ring_cursor(outcome: &RotateOutcome) -> Option<(i32, i64)> {
    match outcome {
        RotateOutcome::SkippedIdle { slot, generation }
        | RotateOutcome::SkippedFilling { slot, generation } => Some((*slot, *generation)),
        RotateOutcome::Rotated { .. } | RotateOutcome::SkippedBusy { .. } => None,
    }
}

/// True for a resting ring still at generation 0, which has never sealed a
/// slot and so has nothing to prune.
fn resting_ring_at_genesis(resting_cursor: Option<(i32, i64)>) -> bool {
    matches!(resting_cursor, Some((_, 0)))
}

/// How often the maintenance leader repeats its warning while the same lanes
/// keep pinning the queue ring.
const QUEUE_RING_PIN_WARN_INTERVAL: Duration = Duration::from_secs(300);

/// While lanes pin the queue ring, the leader re-reads them at least this
/// often, on queue rotation ticks where prune is backed off.
const QUEUE_RING_PIN_REFRESH_INTERVAL: Duration = Duration::from_secs(15);

/// The longest one pin read keeps advancing lanes' claim cursors, in windows
/// of at most 1,000 positions, each its own short transaction. A read that
/// uses its whole budget and moved a cursor is followed by another on the
/// next tick, not after [`QUEUE_RING_PIN_REFRESH_INTERVAL`].
const QUEUE_RING_PIN_ADVANCE_BUDGET: Duration = Duration::from_millis(400);

/// The budget of one pin read: [`QUEUE_RING_PIN_ADVANCE_BUDGET`], or half the
/// queue rotation interval when that is shorter, so the read fits in the
/// tick that runs it.
fn queue_ring_pin_advance_budget(runtime: &QueueStorageRuntime) -> Duration {
    #[cfg(test)]
    if let Some(budget) = runtime.ring_pin_advance_budget_override {
        return budget;
    }
    QUEUE_RING_PIN_ADVANCE_BUDGET.min(runtime.queue_rotate_interval / 2)
}

/// How long a full queue ring waits for a lane whose claim cursor stands
/// still, or for the last few rows of the slot, before the lane is parked.
const QUEUE_RING_PARK_AFTER: Duration = Duration::from_secs(60);

/// How long one tick goes on parking long-running attempts. A full ring cannot
/// turn before all of those in its oldest slot have moved, so this is longer
/// than a pin read's budget. Each batch commits on its own. The search for them
/// is not included.
const PARK_ATTEMPTS_BUDGET: Duration = Duration::from_secs(2);

/// Attempts one tick looks for. The search costs the same however many it
/// returns, so a tick searches once and moves what it found batch by batch.
const PARK_ATTEMPTS_SEARCH: usize = 10_000;

/// How soon prune looks again at a full ring held by attempts that are not old
/// enough to park yet. Its own backoff grows to [`MAX_PRUNE_BACKOFF`].
const PARK_ATTEMPTS_RETRY: Duration = Duration::from_secs(5);

/// A lane that is being claimed is parked only while at least this many times
/// as many positions of the slot are spent as are pending. Copying a slot that
/// is mostly backlog would write it twice to reclaim little.
const QUEUE_RING_PARK_SPENT_RATIO: i64 = 3;

/// How often parked slots are compacted and emptied.
const PARKED_SLOTS_INTERVAL: Duration = Duration::from_secs(10);

/// How long a lane that no longer pins the ring keeps its place in
/// [`LaneStalls`], so that a lane parked out of one slot is known to be
/// stalled when the ring reaches its rows in the next.
const LANE_STALL_MEMORY: Duration = Duration::from_secs(3600);

fn queue_ring_park_after(_runtime: &QueueStorageRuntime) -> Duration {
    #[cfg(test)]
    if let Some(after) = _runtime.ring_park_after_override {
        return after;
    }
    QUEUE_RING_PARK_AFTER
}

/// How long lanes and the ring's oldest sealed slot have stood still.
#[derive(Default)]
struct LaneStalls {
    lanes: HashMap<ReadyLaneKey, LaneStall>,
    /// The slot and generation that kept a full ring from rotating, and since
    /// when.
    blocked: Option<((i32, i64), Instant)>,
}

struct LaneStall {
    cursor: i64,
    since: Instant,
    seen: Instant,
}

impl LaneStalls {
    /// Records a lane's claim cursor and returns how long it has been there.
    fn observe(&mut self, lane: ReadyLaneKey, cursor: i64, now: Instant) -> Duration {
        let stall = self.lanes.entry(lane).or_insert(LaneStall {
            cursor,
            since: now,
            seen: now,
        });
        if stall.cursor != cursor {
            stall.cursor = cursor;
            stall.since = now;
        }
        stall.seen = now;
        now.duration_since(stall.since)
    }

    /// Records whether `slot` keeps a full ring from rotating, and returns how
    /// long it has. `None` while the ring has room.
    fn observe_blocked(
        &mut self,
        slot: (i32, i64),
        ring_full: bool,
        now: Instant,
    ) -> Option<Duration> {
        self.lanes
            .retain(|_, stall| now.duration_since(stall.seen) < LANE_STALL_MEMORY);
        if !ring_full {
            self.blocked = None;
            return None;
        }
        let since = match self.blocked {
            Some((blocked, since)) if blocked == slot => since,
            _ => now,
        };
        self.blocked = Some((slot, since));
        Some(now.duration_since(since))
    }
}

/// A `(queue, priority, enqueue_shard)` ready lane.
type ReadyLaneKey = crate::ring_pin::LaneKey;

/// The lanes the leader last reported as pinning the queue ring, so their
/// gauges can be zeroed once they stop, and when it last warned.
#[derive(Default)]
struct QueueRingPinReport {
    lanes: HashSet<ReadyLaneKey>,
    last_warned_at: Option<Instant>,
    last_observed_at: Option<Instant>,
    /// The last advance moved a cursor and either used its whole budget, so
    /// spent rows may remain at lane heads, or could not be followed by a
    /// fresh read of the pin. The next read is due.
    advance_pending: bool,
}

impl QueueRingPinReport {
    /// Records the pinning lanes and their head ages and returns whether to
    /// warn: when a lane starts pinning the ring, or
    /// [`QUEUE_RING_PIN_WARN_INTERVAL`] after the last warning.
    fn observe(
        &mut self,
        pinning: &[(ReadyLaneKey, Duration)],
        metrics: &AwaMetrics,
        now: Instant,
    ) -> bool {
        let lanes: HashSet<ReadyLaneKey> = pinning.iter().map(|(lane, _)| lane.clone()).collect();
        for (queue, priority, enqueue_shard) in self.lanes.difference(&lanes) {
            metrics.record_queue_ring_pinned_ready_age(
                queue,
                *priority,
                *enqueue_shard,
                Duration::ZERO,
            );
        }
        for ((queue, priority, enqueue_shard), age) in pinning {
            metrics.record_queue_ring_pinned_ready_age(queue, *priority, *enqueue_shard, *age);
        }
        let new_lane = !lanes.is_subset(&self.lanes);
        self.lanes = lanes;
        self.last_observed_at = Some(now);
        let warn = new_lane
            || self
                .last_warned_at
                .is_none_or(|at| now.duration_since(at) >= QUEUE_RING_PIN_WARN_INTERVAL);
        if warn {
            self.last_warned_at = Some(now);
        }
        warn
    }

    /// Whether lanes were pinning the ring when last read and either the
    /// advance left spent rows behind or that read is
    /// [`QUEUE_RING_PIN_REFRESH_INTERVAL`] old.
    fn refresh_due(&self, now: Instant) -> bool {
        !self.lanes.is_empty()
            && (self.advance_pending
                || self
                    .last_observed_at
                    .is_none_or(|at| now.duration_since(at) >= QUEUE_RING_PIN_REFRESH_INTERVAL))
    }

    /// Zeroes the gauges of the lanes last reported. Returns whether any were.
    fn clear(&mut self, metrics: &AwaMetrics) -> bool {
        self.last_observed_at = None;
        self.advance_pending = false;
        for (queue, priority, enqueue_shard) in self.lanes.drain() {
            metrics.record_queue_ring_pinned_ready_age(
                &queue,
                priority,
                enqueue_shard,
                Duration::ZERO,
            );
        }
        std::mem::take(&mut self.last_warned_at).is_some()
    }
}

/// Branch keys used by the prune backoff tracker. Kept as `&'static
/// str` so the tracker's HashMap doesn't have to allocate per call.
const PRUNE_BRANCH_LEASE: &str = "lease";
const PRUNE_BRANCH_CLAIM: &str = "claim";
const PRUNE_BRANCH_QUEUE: &str = "queue";
const PRUNE_BRANCH_PARKED: &str = "parked";

/// How long one tick goes on running chunks of batch operations. The branches
/// that share its loop wait meanwhile.
const BATCH_OPERATION_BUDGET: Duration = Duration::from_millis(500);

/// Claims checked per statement of the stale unique claim cleanup, how long
/// one cleanup tick may spend on it, and the rest between whole passes.
const UNIQUE_CLAIM_CLEANUP_BATCH: i64 = 1000;
const UNIQUE_CLAIM_CLEANUP_BUDGET: Duration = Duration::from_secs(1);
const UNIQUE_CLAIM_CLEANUP_REST: Duration = Duration::from_secs(3600);

/// Progress of [`MaintenanceService::cleanup_unique_claims`] through the
/// claims, in key order.
#[derive(Default)]
struct UniqueClaimPass {
    after: Option<Vec<u8>>,
    orphaned: i64,
    expired: i64,
    rest_until: Option<Instant>,
}

/// One queue's depth, lag and DLQ gauges, as the maintenance leader reads them.
struct QueueHealth {
    queue: String,
    available: i64,
    running: i64,
    failed: i64,
    scheduled: i64,
    retryable: i64,
    waiting_external: i64,
    /// `None` on the canonical engine, which has no dead-letter queue.
    dlq: Option<i64>,
    lag_seconds: f64,
}

impl QueueHealth {
    fn empty(queue: String) -> Self {
        Self {
            queue,
            available: 0,
            running: 0,
            failed: 0,
            scheduled: 0,
            retryable: 0,
            waiting_external: 0,
            dlq: Some(0),
            lag_seconds: 0.0,
        }
    }

    fn record(&self, metrics: &crate::metrics::AwaMetrics) {
        for (state, depth) in [
            ("available", self.available),
            ("running", self.running),
            ("failed", self.failed),
            ("scheduled", self.scheduled),
            ("retryable", self.retryable),
            ("waiting_external", self.waiting_external),
        ] {
            metrics.record_queue_depth(&self.queue, state, depth);
        }
        if let Some(dlq) = self.dlq {
            metrics.record_dlq_depth(&self.queue, dlq);
        }
        metrics.record_queue_lag(&self.queue, self.lag_seconds);
    }
}

/// Maintenance service: runs leader-elected background tasks.
///
/// Tasks: heartbeat rescue, deadline rescue, scheduled promotion, cleanup,
/// periodic job sync and evaluation.
pub struct MaintenanceService {
    unique_claim_pass: tokio::sync::Mutex<UniqueClaimPass>,
    control: Arc<PruneControl>,
    /// The runtime this service belongs to, which keys its
    /// `awa.maintenance.leader` series.
    instance_id: Option<Uuid>,
    /// The `(queue, state)` keys the last queue-health pass recorded due
    /// gauges for; see [`DueWork::points`].
    due_recorded: std::sync::Mutex<HashSet<(String, String)>>,
    /// The queues the last queue-health pass recorded depth and lag for; see
    /// [`Self::record_queue_health`].
    health_recorded: std::sync::Mutex<HashSet<String>>,
    pool: PgPool,
    metrics: crate::metrics::AwaMetrics,
    cancel: CancellationToken,
    leader: Arc<AtomicBool>,
    alive: Arc<AtomicBool>,
    periodic_jobs: Arc<Vec<PeriodicJob>>,
    /// ADR-029 follow-up specs registry — used to dispatch `Rescued`
    /// follow-ups (best-effort, separate tx) when this service rescues
    /// jobs from stale heartbeat / expired callback / exceeded deadline.
    enqueue_specs: Arc<
        HashMap<
            crate::enqueue_specs::Outcome,
            HashMap<String, Vec<crate::enqueue_specs::BoxedEnqueueSpec>>,
        >,
    >,
    /// In-process `Rescued` lifecycle hooks (ADR-015), shared with the
    /// executor. Best-effort fire-and-forget per rescued job.
    lifecycle_handlers: Arc<HashMap<String, Vec<crate::events::BoxedUntypedEventHandler>>>,
    /// Bounds the detached lifecycle hook tasks maintenance has outstanding;
    /// events beyond it are dropped and counted.
    lifecycle_event_capacity: Arc<tokio::sync::Semaphore>,
    dropped_lifecycle_events: Arc<AtomicU64>,
    /// In-flight job cancellation flags — used to signal deadline/heartbeat rescue
    /// to running handlers on this worker instance.
    in_flight: InFlightMap,
    storage: RuntimeStorage,
    /// #456: the configured queue-storage runtime of a canonical-resolved
    /// worker. A pre-flip maintenance leader uses it to promote the
    /// queue-storage deferred backlog once routing has flipped — post-flip
    /// runtimes execute that work but may not hold leadership.
    standby_queue_storage: Option<QueueStorageRuntime>,
    heartbeat_rescue_interval: Duration,
    deadline_rescue_interval: Duration,
    callback_rescue_interval: Duration,
    rescue_pass_budget: Duration,
    rescue_pass_max_rows: usize,
    rescue_owner_evidence: std::sync::Mutex<RescueOwnerEvidence>,
    rescue_heartbeat_cadence: std::sync::Mutex<RescueHeartbeatCadence>,
    rescue_sweeps: std::sync::Mutex<HashMap<RescueKind, RescueSweep>>,
    queue_ring_pin: std::sync::Mutex<QueueRingPinReport>,
    /// Where the leader's reads of the queue ring pin are shared with this
    /// runtime's dispatchers.
    ring_pin_watch: Arc<crate::ring_pin::RingPinWatch>,
    lane_stalls: std::sync::Mutex<LaneStalls>,
    /// When parked slots are next compacted.
    parked_slots_due: std::sync::Mutex<Option<Instant>>,
    /// The connection the leader runs the ring idle checks on while it leads,
    /// detached from the pool so it does not take a pool slot.
    idle_check_conn: std::sync::Mutex<Option<sqlx::PgConnection>>,
    /// Batches each rescue kind has started under this service, across
    /// passes, for the slot-order rotation.
    rescue_batches_started: std::sync::Mutex<HashMap<RescueKind, usize>>,
    /// When the leader last warned that it could not advance a pinning lane.
    queue_ring_advance_warned_at: std::sync::Mutex<Option<Instant>>,
    rescue_others_first_offset: AtomicUsize,
    promote_interval: Duration,
    cleanup_interval: Duration,
    cron_sync_interval: Duration,
    cron_eval_interval: Duration,
    leader_check_interval: Duration,
    leader_election_interval: Duration,
    /// Whether this runtime contends for the maintenance advisory lock. A
    /// runtime that does not still syncs its own periodic job declarations.
    leader_eligible: bool,
    heartbeat_staleness: Duration,
    completed_retention: Duration,
    failed_retention: Duration,
    cleanup_batch_size: i64,
    queue_retention_overrides: HashMap<String, RetentionPolicy>,
    queue_stats_interval: Duration,
    dlq_retention: Duration,
    dlq_cleanup_batch_size: i64,
    dlq_policy: DlqPolicy,
    dirty_key_recompute_interval: Duration,
    metadata_reconciliation_interval: Duration,
    /// Interval for priority aging — jobs waiting longer than this have their
    /// priority improved by one level per interval elapsed (default: 60s).
    priority_aging_interval: Duration,
    batch_operations_interval: Duration,
    terminal_count_rollup_interval: Duration,
    /// How long a descriptor catalog row can sit without being refreshed
    /// before the maintenance leader deletes it. Zero disables cleanup.
    /// Default: 30 days.
    descriptor_retention: Duration,
    /// When true, the maintenance leader flips the ring-cursor authority
    /// `columns -> ledger` once the whole fresh fleet has reported flip-aware
    /// (0.7+) continuously for `ring_authority_auto_flip_stable_period`.
    /// Default: false, because the flip ends the way back to 0.6.
    ring_authority_auto_flip: bool,
    /// How long the fleet must be continuously flip-aware (no fresh
    /// NULL-version runtimes) before the leader auto-flips. Default: 10min.
    ring_authority_auto_flip_stable_period: Duration,
    /// Earliest wall-clock instant at which the fleet has been continuously
    /// flip-aware. `None` while any fresh runtime is not flip-aware; reset
    /// whenever a blocking runtime reappears. The auto-flip fires once
    /// `now - since >= stable_period`.
    ring_authority_flip_aware_since: std::sync::Mutex<Option<Instant>>,
    /// Whether the last logged state of the fleet was ready for the flip, so
    /// that only a change is logged.
    ring_authority_ready_reported: std::sync::Mutex<Option<bool>>,
}

const PROMOTE_BATCH_SIZE: i64 = 4_096;
const PROMOTE_MAX_BATCHES_PER_TICK: usize = 32;
const CRON_CATCH_UP_LIMIT: usize = 1_000;
const TERMINAL_COUNT_ROLLUP_MAX_SLOTS_PER_TICK: usize = 4;
type QueueStorageMetricRow = (
    String,
    i64,
    i64,
    i64,
    i64,
    i64,
    i64,
    i64,
    Option<f64>,
    i64,
    i64,
    Option<f64>,
    Option<f64>,
);

/// Due, unpromoted deferred jobs by `(queue, state)`: how many, and the age
/// of the oldest, summed and maxed across the storage planes a leader
/// promotes.
#[derive(Default)]
struct DueWork(HashMap<(String, String), (i64, f64)>);

impl DueWork {
    fn add(&mut self, queue: String, state: String, depth: i64, lag: f64) {
        let entry = self.0.entry((queue, state)).or_insert((0, 0.0));
        entry.0 += depth;
        entry.1 = entry.1.max(lag.max(0.0));
    }

    /// The `(queue, state, depth, lag)` points to record: both states of
    /// every queue in `queues` and every queue with due work, with zeroes
    /// where none is due, and zeroes for each key in `recorded`, the keys the
    /// previous pass recorded, that this pass would leave out. Without the
    /// last, a queue that drops out of the queue list, such as a canonical
    /// queue once a storage transition has drained it, would keep its last
    /// depth and lag. `recorded` becomes this pass's keys.
    fn points(
        mut self,
        queues: impl Iterator<Item = String>,
        recorded: &mut HashSet<(String, String)>,
    ) -> Vec<(String, String, i64, f64)> {
        let mut points = Vec::new();
        for queue in queues {
            for state in ["scheduled", "retryable"] {
                let key = (queue.clone(), state.to_string());
                let (depth, lag) = self.0.remove(&key).unwrap_or((0, 0.0));
                points.push((key.0, key.1, depth, lag));
            }
        }
        for ((queue, state), (depth, lag)) in self.0 {
            points.push((queue, state, depth, lag));
        }
        let current: HashSet<(String, String)> = points
            .iter()
            .map(|(queue, state, _, _)| (queue.clone(), state.clone()))
            .collect();
        for (queue, state) in recorded.drain() {
            if !current.contains(&(queue.clone(), state.clone())) {
                points.push((queue, state, 0, 0.0));
            }
        }
        *recorded = current;
        points
    }
}

/// How long a promotion transaction waits on one lane's locks before the
/// leader hands the lane to a dedicated waiter and goes on without it.
const PROMOTE_LANE_LOCK_TIMEOUT: Duration = Duration::from_millis(50);
/// Lock wait of a dedicated lane waiter. PostgreSQL grants a lock to its
/// waiters in arrival order, so a waiter is served after the producers queued
/// ahead of it, however busy the lane stays.
const PROMOTE_LANE_WAITER_LOCK_TIMEOUT: Duration = Duration::from_secs(30);
/// Most lanes with a dedicated waiter at once. A waiter holds a pool
/// connection while it waits, so smaller pools get fewer: one per eight
/// connections, and always one so a busy lane is still promoted.
const PROMOTE_MAX_LANE_WAITERS: usize = 4;

fn lane_waiter_limit(pool_max_connections: u32) -> usize {
    (pool_max_connections as usize / 8).clamp(1, PROMOTE_MAX_LANE_WAITERS)
}

/// Queue-storage promotion of due scheduled and retryable rows, as the
/// maintenance leader runs it for one store.
///
/// Each lane's share of a batch is promoted in its own transaction under a
/// short `lock_timeout`, so a lane whose enqueue lock is busy delays only its
/// own rows. A lane that times out keeps its rows deferred and is handed to a
/// dedicated waiter task, which promotes it under a long lock timeout while
/// the leader carries on with other lanes and other maintenance branches.
/// Dropping the promoter aborts its waiters.
#[doc(hidden)]
pub struct QueueStoragePromoter {
    pool: PgPool,
    store: Arc<QueueStorage>,
    metrics: AwaMetrics,
    waiting: Arc<std::sync::Mutex<HashSet<(JobState, PromotionLane)>>>,
    waiters: std::sync::Mutex<JoinSet<()>>,
    max_waiters: usize,
    cancelled: Arc<std::sync::Mutex<Vec<JobRow>>>,
}

impl QueueStoragePromoter {
    pub fn new(pool: PgPool, store: Arc<QueueStorage>, metrics: AwaMetrics) -> Self {
        let max_waiters = lane_waiter_limit(pool.options().get_max_connections());
        Self {
            max_waiters,
            pool,
            store,
            metrics,
            waiting: Arc::default(),
            waiters: std::sync::Mutex::new(JoinSet::new()),
            cancelled: Arc::default(),
        }
    }

    /// Rows that promotion, by a tick or a lane waiter, cancelled as
    /// duplicates since the last call.
    pub fn take_cancelled(&self) -> Vec<JobRow> {
        std::mem::take(&mut *self.cancelled.lock_unpoisoned())
    }

    /// One promotion tick for `state`: batches until one selects fewer rows
    /// than the batch size, each skipping lanes that have a waiter or were
    /// contended earlier in the tick. Returns the rows promoted by the tick
    /// itself, not by waiters.
    pub async fn promote_due(
        &self,
        state: JobState,
        cancel: &CancellationToken,
    ) -> Result<usize, AwaError> {
        {
            let mut waiters = self.waiters.lock_unpoisoned();
            while waiters.try_join_next().is_some() {}
        }

        let mut contended: Vec<PromotionLane> = Vec::new();
        let mut promoted = 0usize;
        for _ in 0..PROMOTE_MAX_BATCHES_PER_TICK {
            if cancel.is_cancelled() {
                break;
            }
            let mut skip = self.waiting_lanes(state);
            skip.extend(contended.iter().cloned());
            let batch_started = Instant::now();
            let mut cancelled = Vec::new();
            let outcome = self
                .store
                .promote_due_lanes_with_cancelled(
                    &self.pool,
                    state,
                    PROMOTE_BATCH_SIZE,
                    Some(PROMOTE_LANE_LOCK_TIMEOUT),
                    &skip,
                    &mut cancelled,
                )
                .await;
            // Lanes commit on their own, so record the rows of lanes that
            // committed before a later lane failed.
            record_cancelled(&self.cancelled, cancelled);
            let outcome = match outcome {
                Ok(outcome) => outcome,
                Err(err) => {
                    self.metrics.record_promotion_batch_failure(
                        state.as_str(),
                        batch_started.elapsed(),
                        err.error_type(),
                    );
                    return Err(err);
                }
            };
            self.metrics.record_promotion_batch(
                state.as_str(),
                outcome.promoted as u64,
                batch_started.elapsed(),
            );
            promoted += outcome.promoted;
            for lane in outcome.contended {
                self.hand_off(state, lane.clone());
                contended.push(lane);
            }
            if (outcome.selected as i64) < PROMOTE_BATCH_SIZE {
                break;
            }
        }
        Ok(promoted)
    }

    fn waiting_lanes(&self, state: JobState) -> Vec<PromotionLane> {
        self.waiting
            .lock_unpoisoned()
            .iter()
            .filter(|(waiting_state, _)| *waiting_state == state)
            .map(|(_, lane)| lane.clone())
            .collect()
    }

    fn hand_off(&self, state: JobState, lane: PromotionLane) {
        let key = (state, lane);
        {
            let mut waiting = self.waiting.lock_unpoisoned();
            if waiting.len() >= self.max_waiters {
                self.metrics.record_promotion_lane_contention(
                    state.as_str(),
                    &key.1.queue,
                    "waiter_limit",
                );
                debug!(
                    queue = %key.1.queue,
                    priority = key.1.priority,
                    "Promotion lane contended with every lane waiter busy; retrying next tick"
                );
                return;
            }
            if !waiting.insert(key.clone()) {
                return;
            }
        }
        self.metrics
            .record_promotion_lane_contention(state.as_str(), &key.1.queue, "handed_off");
        let guard = WaitingLane {
            waiting: Arc::clone(&self.waiting),
            key,
        };
        let pool = self.pool.clone();
        let store = Arc::clone(&self.store);
        let metrics = self.metrics.clone();
        let cancelled = Arc::clone(&self.cancelled);
        self.waiters.lock_unpoisoned().spawn(async move {
            promote_waiting_lane(&pool, &store, &metrics, &cancelled, &guard.key).await;
            drop(guard);
        });
    }
}

/// Holds a lane in [`QueueStoragePromoter`]'s waiting set until its waiter
/// finishes, panics or is aborted.
struct WaitingLane {
    waiting: Arc<std::sync::Mutex<HashSet<(JobState, PromotionLane)>>>,
    key: (JobState, PromotionLane),
}

impl Drop for WaitingLane {
    fn drop(&mut self) {
        if let Ok(mut waiting) = self.waiting.lock() {
            waiting.remove(&self.key);
        }
    }
}

fn record_cancelled(into: &std::sync::Mutex<Vec<JobRow>>, cancelled: Vec<JobRow>) {
    if !cancelled.is_empty() {
        into.lock_unpoisoned().extend(cancelled);
    }
}

async fn promote_waiting_lane(
    pool: &PgPool,
    store: &QueueStorage,
    metrics: &AwaMetrics,
    cancelled: &std::sync::Mutex<Vec<JobRow>>,
    (state, lane): &(JobState, PromotionLane),
) {
    for _ in 0..PROMOTE_MAX_BATCHES_PER_TICK {
        let batch_started = Instant::now();
        let mut lane_cancelled = Vec::new();
        let outcome = store
            .promote_due_lane_with_cancelled(
                pool,
                *state,
                lane,
                PROMOTE_BATCH_SIZE,
                Some(PROMOTE_LANE_WAITER_LOCK_TIMEOUT),
                &mut lane_cancelled,
            )
            .await;
        record_cancelled(cancelled, lane_cancelled);
        match outcome {
            Ok(outcome) if !outcome.contended.is_empty() => {
                metrics.record_promotion_lane_contention(
                    state.as_str(),
                    &lane.queue,
                    "waiter_timed_out",
                );
                warn!(
                    queue = %lane.queue,
                    priority = lane.priority,
                    lock_timeout_ms = PROMOTE_LANE_WAITER_LOCK_TIMEOUT.as_millis() as u64,
                    "Promotion of a contended lane timed out waiting for its locks; retrying next tick"
                );
                return;
            }
            Ok(outcome) => {
                metrics.record_promotion_batch(
                    state.as_str(),
                    outcome.promoted as u64,
                    batch_started.elapsed(),
                );
                if (outcome.selected as i64) < PROMOTE_BATCH_SIZE {
                    return;
                }
            }
            Err(err) => {
                metrics.record_promotion_batch_failure(
                    state.as_str(),
                    batch_started.elapsed(),
                    err.error_type(),
                );
                error!(
                    queue = %lane.queue,
                    priority = lane.priority,
                    error = %err,
                    "Failed to promote a contended lane"
                );
                return;
            }
        }
    }
}

/// The leader's queue-storage promoters: its own store's, and the configured
/// store a canonical-resolved leader promotes once routing has flipped
/// (#456). Scoped to one leadership term.
struct LeaderPromoters {
    primary: Option<QueueStoragePromoter>,
    standby: Option<QueueStoragePromoter>,
}

impl LeaderPromoters {
    /// One read-only statement that is true when any plane a promotion tick
    /// covers holds a due scheduled or retryable row: canonical
    /// `scheduled_jobs` and the deferred table of each queue-storage store.
    /// Each arm is an index condition on the index its promotion path scans
    /// (the partial `run_at` indexes on `scheduled_jobs`, `(state, run_at, …)`
    /// on `deferred_jobs`). The canonical arms compare `run_at` with `now()`,
    /// the deferred arms with `statement_timestamp()`.
    fn due_probe_sql(&self) -> String {
        let mut arms = Vec::with_capacity(6);
        for state in ["scheduled", "retryable"] {
            arms.push(format!(
                "EXISTS (SELECT 1 FROM awa.scheduled_jobs \
                 WHERE state = '{state}'::awa.job_state AND run_at <= now())"
            ));
        }
        for promoter in [&self.primary, &self.standby].into_iter().flatten() {
            let schema = promoter.store.schema();
            for state in ["scheduled", "retryable"] {
                arms.push(format!(
                    "EXISTS (SELECT 1 FROM {schema}.deferred_jobs \
                     WHERE state = '{state}'::awa.job_state AND run_at <= statement_timestamp())"
                ));
            }
        }
        format!("SELECT {}", arms.join(" OR "))
    }
}

impl MaintenanceService {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        pool: PgPool,
        metrics: crate::metrics::AwaMetrics,
        leader: Arc<AtomicBool>,
        alive: Arc<AtomicBool>,
        cancel: CancellationToken,
        periodic_jobs: Arc<Vec<PeriodicJob>>,
        in_flight: InFlightMap,
        storage: RuntimeStorage,
        enqueue_specs: Arc<
            HashMap<
                crate::enqueue_specs::Outcome,
                HashMap<String, Vec<crate::enqueue_specs::BoxedEnqueueSpec>>,
            >,
        >,
        lifecycle_handlers: Arc<HashMap<String, Vec<crate::events::BoxedUntypedEventHandler>>>,
    ) -> Self {
        Self {
            unique_claim_pass: tokio::sync::Mutex::default(),
            instance_id: None,
            due_recorded: std::sync::Mutex::new(HashSet::new()),
            health_recorded: std::sync::Mutex::new(HashSet::new()),
            pool,
            metrics,
            cancel,
            leader,
            alive,
            periodic_jobs,
            in_flight,
            storage,
            standby_queue_storage: None,
            enqueue_specs,
            lifecycle_handlers,
            lifecycle_event_capacity: Arc::new(tokio::sync::Semaphore::new(
                MAINTENANCE_LIFECYCLE_EVENT_CAPACITY,
            )),
            dropped_lifecycle_events: Arc::new(AtomicU64::new(0)),
            heartbeat_rescue_interval: Duration::from_secs(30),
            deadline_rescue_interval: DEFAULT_DEADLINE_RESCUE_INTERVAL,
            callback_rescue_interval: Duration::from_secs(30),
            rescue_pass_budget: DEFAULT_RESCUE_PASS_BUDGET,
            rescue_pass_max_rows: DEFAULT_RESCUE_PASS_MAX_ROWS,
            rescue_owner_evidence: std::sync::Mutex::new(RescueOwnerEvidence::default()),
            rescue_heartbeat_cadence: std::sync::Mutex::new(RescueHeartbeatCadence::default()),
            rescue_sweeps: std::sync::Mutex::new(HashMap::new()),
            queue_ring_pin: std::sync::Mutex::new(QueueRingPinReport::default()),
            ring_pin_watch: Arc::new(crate::ring_pin::RingPinWatch::default()),
            lane_stalls: std::sync::Mutex::new(LaneStalls::default()),
            parked_slots_due: std::sync::Mutex::new(None),
            idle_check_conn: std::sync::Mutex::new(None),
            rescue_batches_started: std::sync::Mutex::new(HashMap::new()),
            queue_ring_advance_warned_at: std::sync::Mutex::new(None),
            rescue_others_first_offset: AtomicUsize::new(0),
            promote_interval: Duration::from_millis(250),
            cleanup_interval: Duration::from_secs(60),
            cron_sync_interval: Duration::from_secs(60),
            cron_eval_interval: Duration::from_secs(1),
            leader_check_interval: Duration::from_secs(30),
            leader_election_interval: Duration::from_secs(10),
            leader_eligible: true,
            control: Arc::new(PruneControl::default()),
            heartbeat_staleness: DEFAULT_HEARTBEAT_STALENESS,
            completed_retention: Duration::from_secs(86400), // 24h
            failed_retention: Duration::from_secs(259200),   // 72h
            cleanup_batch_size: 1000,
            queue_retention_overrides: HashMap::new(),
            queue_stats_interval: Duration::from_secs(30),
            dlq_retention: Duration::from_secs(60 * 60 * 24 * 30),
            dlq_cleanup_batch_size: 1000,
            dlq_policy: DlqPolicy::default(),
            dirty_key_recompute_interval: Duration::from_secs(2),
            metadata_reconciliation_interval: Duration::from_secs(60),
            priority_aging_interval: Duration::from_secs(60),
            batch_operations_interval: Duration::from_secs(1),
            terminal_count_rollup_interval: Duration::from_secs(30),
            descriptor_retention: Duration::from_secs(30 * 86400), // 30d
            ring_authority_auto_flip: false,
            ring_authority_auto_flip_stable_period: Duration::from_secs(600), // 10min
            ring_authority_flip_aware_since: std::sync::Mutex::new(None),
            ring_authority_ready_reported: std::sync::Mutex::new(None),
        }
    }

    /// The runtime this service belongs to: its `awa.maintenance.leader`
    /// series carries the id as `awa.runtime.instance_id`.
    pub(crate) fn instance_id(mut self, instance: Uuid) -> Self {
        self.instance_id = Some(instance);
        self
    }

    /// #456: register the configured queue-storage runtime of a
    /// canonical-resolved worker so a pre-flip leader can promote the
    /// queue-storage deferred backlog after the routing flip.
    pub(crate) fn standby_queue_storage(mut self, runtime: Option<QueueStorageRuntime>) -> Self {
        self.standby_queue_storage = runtime;
        self
    }

    /// #371 staged upgrade: enable/disable the maintenance auto-flip of the
    /// ring-cursor authority `columns -> ledger` (default: disabled, so that
    /// `awa storage flip-ring-authority` decides when rolling back to 0.6 ends).
    pub fn ring_authority_auto_flip(mut self, enabled: bool) -> Self {
        self.ring_authority_auto_flip = enabled;
        self
    }

    /// #371 staged upgrade: how long the fleet must be continuously
    /// flip-aware (every fresh runtime reporting a 0.7+ `binary_version`)
    /// before the maintenance leader auto-flips the ring-cursor authority
    /// (default: 10min). A conservative window absorbs a slow rolling deploy
    /// where an old binary briefly disappears and reappears.
    pub fn ring_authority_auto_flip_stable_period(mut self, period: Duration) -> Self {
        self.ring_authority_auto_flip_stable_period = period;
        self
    }

    /// Set the priority aging interval (default: 60s).
    ///
    /// Jobs waiting longer than this per priority level are promoted:
    /// a priority-4 job waiting 180s is treated as priority-1.
    pub fn priority_aging_interval(mut self, interval: Duration) -> Self {
        self.priority_aging_interval = interval;
        self
    }

    /// Set how often the maintenance leader processes batch-operation chunks.
    pub fn batch_operations_interval(mut self, interval: Duration) -> Self {
        self.batch_operations_interval = interval;
        self
    }

    /// Set how often terminal-count delta rows are folded into the live
    /// counter table for sealed queue segments (default: 30s).
    pub fn terminal_count_rollup_interval(mut self, interval: Duration) -> Self {
        self.terminal_count_rollup_interval = interval;
        self
    }

    /// How long a descriptor catalog row can go without being re-synced
    /// before the maintenance leader deletes it (default: 30 days). Set
    /// to `Duration::ZERO` to disable — useful if you maintain the catalog
    /// externally or want to keep historical descriptors forever.
    ///
    /// Descriptors carry no FK from jobs, so deletion is safe: a later
    /// worker restart that re-declares the same queue or kind will
    /// recreate the row from its declaration on the next snapshot tick.
    pub fn descriptor_retention(mut self, retention: Duration) -> Self {
        self.descriptor_retention = retention;
        self
    }

    /// Set the leader election retry interval (default: 10s).
    ///
    /// Controls how often a non-leader instance retries acquiring the
    /// advisory lock. Lower values speed up leader election in tests.
    pub fn leader_election_interval(mut self, interval: Duration) -> Self {
        self.leader_election_interval = interval;
        self
    }

    /// Set whether this runtime contends for maintenance leadership
    /// (default: true). When false the service never takes the leader lock.
    pub fn leader_eligible(mut self, eligible: bool) -> Self {
        self.leader_eligible = eligible;
        self
    }

    /// Share the runtime's prune control, so the leader and the snapshot
    /// reporter act on and report the same observation.
    pub(crate) fn runtime_control(mut self, control: Arc<PruneControl>) -> Self {
        self.control = control;
        self
    }

    /// Set how long the leader goes without a successful read on its lock
    /// session before it probes the session (default: 30s).
    ///
    /// The leader reads the prune control there about every second, so a
    /// closed connection ends leadership without waiting for this interval.
    pub fn leader_check_interval(mut self, interval: Duration) -> Self {
        self.leader_check_interval = interval;
        self
    }

    pub(crate) fn ring_pin_watch(mut self, watch: Arc<crate::ring_pin::RingPinWatch>) -> Self {
        self.ring_pin_watch = watch;
        self
    }

    /// Set the promotion interval for scheduled/retryable jobs.
    pub fn promote_interval(mut self, interval: Duration) -> Self {
        self.promote_interval = interval;
        self
    }

    /// Set the stale-heartbeat rescue interval (default: 30s).
    pub fn heartbeat_rescue_interval(mut self, interval: Duration) -> Self {
        self.heartbeat_rescue_interval = interval;
        self
    }

    /// Set the deadline rescue interval (default: 30s).
    pub fn deadline_rescue_interval(mut self, interval: Duration) -> Self {
        self.deadline_rescue_interval = interval;
        self
    }

    /// Set the callback-timeout rescue interval (default: 30s).
    pub fn callback_rescue_interval(mut self, interval: Duration) -> Self {
        self.callback_rescue_interval = interval;
        self
    }

    /// Set how long one queue-storage rescue pass may keep starting batches
    /// (default: 1s, and never more than half the rescue interval). Zero
    /// keeps every pass to one batch.
    pub fn rescue_pass_budget(mut self, budget: Duration) -> Self {
        self.rescue_pass_budget = budget;
        self
    }

    /// Set how many attempts one queue-storage rescue pass rescues before it
    /// stops (default: 5000). A pass always finishes the batch it started;
    /// zero keeps one batch per ordinary interval, as a zero pass budget does.
    pub fn rescue_pass_max_rows(mut self, max_rows: usize) -> Self {
        self.rescue_pass_max_rows = max_rows;
        self
    }

    /// Set how long a heartbeat must be stale before the job is rescued (default: 90s).
    ///
    /// Should be at least 3× the heartbeat interval to avoid false rescues
    /// from transient delays. The run-lease guard prevents duplicate completions
    /// even if a false rescue occurs, but wasted work is still undesirable.
    pub fn heartbeat_staleness(mut self, staleness: Duration) -> Self {
        self.heartbeat_staleness = staleness;
        self
    }

    /// Set the cleanup interval (default: 60s).
    pub fn cleanup_interval(mut self, interval: Duration) -> Self {
        self.cleanup_interval = interval;
        self
    }

    /// Set retention for completed jobs (default: 24h).
    pub fn completed_retention(mut self, retention: Duration) -> Self {
        self.completed_retention = retention;
        self
    }

    /// Set retention for failed/cancelled jobs (default: 72h).
    pub fn failed_retention(mut self, retention: Duration) -> Self {
        self.failed_retention = retention;
        self
    }

    /// Set the maximum number of jobs to delete per cleanup pass (default: 1000).
    pub fn cleanup_batch_size(mut self, batch_size: i64) -> Self {
        self.cleanup_batch_size = batch_size;
        self
    }

    /// Set the interval for publishing queue depth/lag metrics (default: 30s).
    pub fn queue_stats_interval(mut self, interval: Duration) -> Self {
        self.queue_stats_interval = interval;
        self
    }

    /// Set retention for DLQ rows (default: 30 days).
    pub fn dlq_retention(mut self, retention: Duration) -> Self {
        self.dlq_retention = retention;
        self
    }

    /// Set the maximum number of DLQ rows deleted per cleanup pass (default: 1000).
    pub fn dlq_cleanup_batch_size(mut self, batch_size: i64) -> Self {
        self.dlq_cleanup_batch_size = batch_size;
        self
    }

    /// Set the per-queue DLQ policy.
    pub(crate) fn dlq_policy(mut self, policy: DlqPolicy) -> Self {
        self.dlq_policy = policy;
        self
    }

    /// Set per-queue retention overrides.
    pub fn queue_retention_overrides(
        mut self,
        overrides: HashMap<String, RetentionPolicy>,
    ) -> Self {
        self.queue_retention_overrides = overrides;
        self
    }

    fn record_leader_metric(&self, leader: bool) {
        let instance_id = self.instance_id.map(|id| id.to_string());
        self.metrics
            .record_maintenance_leader(instance_id.as_deref(), leader);
    }

    fn record_branch_age(&self, branch: &'static str, age: Duration) {
        let instance_id = self.instance_id.map(|id| id.to_string());
        self.metrics
            .record_maintenance_branch_running_age(instance_id.as_deref(), branch, age);
    }

    /// Record the age of the leader's branches in progress until dropped. A
    /// branch's duration is recorded only when it ends, so without this a
    /// stuck branch, or one whose leader dies, would leave no trace.
    async fn sample_branch_ages(&self, tracker: &MaintenanceBranchTracker) {
        let mut timer = leader_loop_interval(BRANCH_AGE_SAMPLE_INTERVAL);
        loop {
            timer.tick().await;
            for (branch, age) in tracker.running_ages(Instant::now()) {
                self.record_branch_age(branch, age);
            }
        }
    }

    /// The cron sync a new leader runs before its hygiene loop starts. It is
    /// timed like the later ones, so that a sync waiting on a locked cron row,
    /// which holds that whole loop back, can be seen.
    async fn initial_cron_sync(&self, tracker: &MaintenanceBranchTracker) {
        if let Some(timer) = tracker.try_begin(
            MaintenanceBranch::CronSync.classification().0,
            self.cron_sync_interval,
            &self.metrics,
        ) {
            timer.run(Box::pin(self.sync_periodic_jobs_to_db())).await;
        }
    }

    /// [`Self::run_gated_prune`], timed. It holds up the whole ring loop, so a
    /// slow one has to be visible under a name of its own.
    async fn timed_gated_prune(
        &self,
        pass: GatedPass,
        prune_tracker: &PruneBackoffTracker,
        tracker: &MaintenanceBranchTracker,
    ) {
        if let Some(timer) = tracker.try_begin_without_cooldown(
            GATED_PRUNE_BRANCH,
            GATED_PRUNE_BUDGET,
            &self.metrics,
        ) {
            timer.run(self.run_gated_prune(pass, prune_tracker)).await;
        }
    }

    /// Run the maintenance loop. Attempts leader election first.
    pub async fn run(&self) {
        info!("Maintenance service starting");
        self.alive.store(true, Ordering::SeqCst);
        let _alive_guard = MaintenanceAliveGuard(self.alive.clone());
        self.leader.store(false, Ordering::SeqCst);
        self.record_leader_metric(false);

        if !self.leader_eligible {
            self.run_ineligible().await;
            return;
        }

        loop {
            // Try to acquire advisory lock for leader election.
            // We get back a dedicated connection that holds the lock.
            let leader_conn = match self.try_become_leader().await {
                Ok(Some(conn)) => conn,
                Ok(None) => {
                    // Not leader — back off and try again
                    tokio::select! {
                        _ = self.cancel.cancelled() => {
                            debug!("Maintenance service shutting down (not leader)");
                            self.leader.store(false, Ordering::SeqCst);
                            return;
                        }
                        _ = tokio::time::sleep(self.leader_election_interval) => continue,
                    }
                }
                Err(err) => {
                    warn!(error = %err, "Failed to check leader status");
                    tokio::select! {
                        _ = self.cancel.cancelled() => {
                            debug!("Maintenance service shutting down (leader check failed)");
                            self.leader.store(false, Ordering::SeqCst);
                            return;
                        }
                        _ = tokio::time::sleep(self.leader_election_interval) => continue,
                    }
                }
            };

            debug!("Elected as maintenance leader");
            self.leader.store(true, Ordering::SeqCst);
            self.record_leader_metric(true);
            if let Some(runtime) = self.storage.queue_storage() {
                runtime.store.reset_rotation_observations();
            }

            // The observer holds the lock session: it reads the prune control
            // on it about every second and cancels `lost` when the session
            // ends.
            let observer = match LeaderObserver::start(
                leader_conn,
                self.control.clone(),
                self.leader.clone(),
                self.instance_id,
                self.leader_check_interval,
            )
            .await
            {
                Ok(observer) => observer,
                Err(err) => {
                    self.leader.store(false, Ordering::SeqCst);
                    self.record_leader_metric(false);
                    warn!(error = %err, "Leader observer startup failed");
                    tokio::select! {
                        _ = self.cancel.cancelled() => return,
                        _ = tokio::time::sleep(self.leader_election_interval) => continue,
                    }
                }
            };
            let term = observer.lost.clone();
            let starved = observer.starved.clone();
            let handed_over = observer.handed_over.clone();
            let term_over = || term.is_cancelled() || self.cancel.is_cancelled();

            // Run maintenance tasks as leader
            let mut heartbeat_rescue_timer = RescueTimer::new(self.heartbeat_rescue_interval);
            let mut deadline_rescue_timer = RescueTimer::new(self.deadline_rescue_interval);
            let mut callback_rescue_timer = RescueTimer::new(self.callback_rescue_interval);
            let mut promote_timer = leader_loop_interval(self.promote_interval);
            let mut cleanup_timer = leader_loop_interval(self.cleanup_interval);
            let mut cron_sync_timer = leader_loop_interval(self.cron_sync_interval);
            let mut queue_stats_timer = leader_loop_interval(self.queue_stats_interval);
            let mut dirty_key_timer = leader_loop_interval(self.dirty_key_recompute_interval);
            let mut metadata_reconciliation_timer =
                leader_loop_interval(self.metadata_reconciliation_interval);
            let mut priority_aging_timer = leader_loop_interval(self.priority_aging_interval);
            let mut batch_operations_timer = leader_loop_interval(self.batch_operations_interval);
            let mut terminal_count_rollup_timer =
                leader_loop_interval(self.terminal_count_rollup_interval);
            let mut vacuum_queue_timer = self
                .storage
                .queue_storage()
                .map(|runtime| leader_loop_interval(runtime.queue_rotate_interval));
            let mut vacuum_lease_timer = self
                .storage
                .queue_storage()
                .map(|runtime| leader_loop_interval(runtime.lease_rotate_interval));
            let mut vacuum_claim_timer = self
                .storage
                .queue_storage()
                .map(|runtime| leader_loop_interval(runtime.claim_rotate_interval));
            // Cache rotate intervals alongside the timers so the per-branch
            // observability calls can recover the configured period. Both
            // derive from the same `queue_storage()` source so they are
            // Some/None in lockstep with their corresponding timers.
            let vacuum_queue_interval = self
                .storage
                .queue_storage()
                .map(|runtime| runtime.queue_rotate_interval);
            let vacuum_lease_interval = self
                .storage
                .queue_storage()
                .map(|runtime| runtime.lease_rotate_interval);
            let vacuum_claim_interval = self
                .storage
                .queue_storage()
                .map(|runtime| runtime.claim_rotate_interval);
            *self
                .rescue_owner_evidence
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) =
                RescueOwnerEvidence::default();
            *self
                .rescue_heartbeat_cadence
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner) =
                RescueHeartbeatCadence::default();
            self.rescue_sweeps
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .clear();
            // Per-branch overrun tracker (#242), shared by the recovery,
            // hygiene and ring loops below (#303, ADR-051).
            let branch_tracker = MaintenanceBranchTracker::new();
            // Per-segment prune backoff (#169). Gates the prune step of
            // each rotate branch so a pinned MVCC snapshot doesn't make
            // us repeat the ACCESS-EXCLUSIVE + count(*) attempt every
            // tick. Local to the leader loop so a re-election resets
            // backoff to zero.
            let prune_tracker = PruneBackoffTracker::new();
            let promoters = LeaderPromoters {
                primary: self.storage.queue_storage().map(|runtime| {
                    QueueStoragePromoter::new(
                        self.pool.clone(),
                        Arc::clone(&runtime.store),
                        self.metrics.clone(),
                    )
                }),
                standby: self.standby_queue_storage.as_ref().map(|runtime| {
                    QueueStoragePromoter::new(
                        self.pool.clone(),
                        Arc::clone(&runtime.store),
                        self.metrics.clone(),
                    )
                }),
            };

            // Skip the first immediate tick
            heartbeat_rescue_timer.tick().await;
            deadline_rescue_timer.tick().await;
            callback_rescue_timer.tick().await;
            promote_timer.tick().await;
            cleanup_timer.tick().await;
            cron_sync_timer.tick().await;
            queue_stats_timer.tick().await;
            dirty_key_timer.tick().await;
            metadata_reconciliation_timer.tick().await;
            priority_aging_timer.tick().await;
            batch_operations_timer.tick().await;
            terminal_count_rollup_timer.tick().await;
            if let Some(timer) = &mut vacuum_queue_timer {
                timer.tick().await;
            }
            if let Some(timer) = &mut vacuum_lease_timer {
                timer.tick().await;
            }
            if let Some(timer) = &mut vacuum_claim_timer {
                timer.tick().await;
            }

            // #303 (ADR-051): promotion and rescue run in their own loop, so
            // a hygiene branch waiting on a lock or scanning a large table
            // cannot hold back the work users wait on. All loops run on this
            // task and end with the term: `term` is cancelled on shutdown or
            // when the observer loses the lock session, and each loop returns
            // at its next select. `run_leader_term` then waits for a branch
            // already in flight, for at most the shutdown grace once the
            // service shuts down. Branches never relied on running one at a
            // time: each is its own transaction, kept safe by SQL locks, as it
            // must be when an old leader's branch outlives its lock and
            // overlaps the new leader's.

            // The evaluator starts before the initial sync, on its own task,
            // so a sync waiting on a locked cron row does not stop schedules
            // already in `awa.cron_jobs` from firing. Until the sync commits,
            // a schedule whose declaration changed is evaluated as stored, as
            // the previous leader left it; `last_enqueued_at` still guards
            // against a double fire.
            let cron_eval_cancel = term.child_token();
            let cron_eval_task = tokio::spawn(Self::run_cron_evaluator(
                self.pool.clone(),
                self.metrics.clone(),
                cron_eval_cancel.clone(),
                self.cron_eval_interval,
            ));

            let recovery = async {
                loop {
                    tokio::select! {
                        _ = term.cancelled() => return,
                        origin = heartbeat_rescue_timer.tick() => {
                            if term_over() { return; }
                            if let Some(timer) = branch_tracker.try_begin(MaintenanceBranch::RescueHeartbeat.classification().0, self.heartbeat_rescue_interval, &self.metrics) {
                                let backlog = self.admitted(MaintenanceBranch::RescueHeartbeat, timer, self.rescue_stale_heartbeats(origin)).await;
                                if backlog {
                                    heartbeat_rescue_timer.reset_after(RESCUE_BACKLOG_INTERVAL.min(self.heartbeat_rescue_interval));
                                }
                            }
                        }
                        origin = deadline_rescue_timer.tick() => {
                            if term_over() { return; }
                            if let Some(timer) = branch_tracker.try_begin(MaintenanceBranch::RescueDeadline.classification().0, self.deadline_rescue_interval, &self.metrics) {
                                let backlog = self.admitted(MaintenanceBranch::RescueDeadline, timer, self.rescue_expired_deadlines(origin)).await;
                                if backlog {
                                    deadline_rescue_timer.reset_after(RESCUE_BACKLOG_INTERVAL.min(self.deadline_rescue_interval));
                                }
                            }
                        }
                        origin = callback_rescue_timer.tick() => {
                            if term_over() { return; }
                            if let Some(timer) = branch_tracker.try_begin(MaintenanceBranch::RescueCallback.classification().0, self.callback_rescue_interval, &self.metrics) {
                                let backlog = self.admitted(MaintenanceBranch::RescueCallback, timer, self.rescue_expired_callbacks(origin)).await;
                                if backlog {
                                    callback_rescue_timer.reset_after(RESCUE_BACKLOG_INTERVAL.min(self.callback_rescue_interval));
                                }
                            }
                        }
                        _ = promote_timer.tick() => {
                            if term_over() { return; }
                            if let Some(timer) = branch_tracker.try_begin_without_cooldown(MaintenanceBranch::Promote.classification().0, self.promote_interval, &self.metrics) {
                                self.admitted(MaintenanceBranch::Promote, timer, self.promote_scheduled(&promoters)).await;
                            }
                        }
                    }
                }
            };

            let hygiene = async {
                // Do an initial sync immediately on becoming leader
                self.initial_cron_sync(&branch_tracker).await;
                loop {
                    tokio::select! {
                        _ = term.cancelled() => return,
                        _ = cleanup_timer.tick() => {
                            if term_over() { return; }
                            if let Some(timer) = branch_tracker.try_begin(MaintenanceBranch::Cleanup.classification().0, self.cleanup_interval, &self.metrics) {
                                self.admitted(MaintenanceBranch::Cleanup, timer, async {
                                    self.cleanup_completed().await;
                                    self.cleanup_dlq_rows().await;
                                    self.cleanup_unique_claims().await;
                                    self.cleanup_batch_operations().await;
                                    self.cleanup_stale_runtime_snapshots().await;
                                    self.cleanup_stale_descriptors().await;
                                }).await;
                            }
                        }
                        _ = cron_sync_timer.tick() => {
                            if term_over() { return; }
                            if let Some(timer) = branch_tracker.try_begin(MaintenanceBranch::CronSync.classification().0, self.cron_sync_interval, &self.metrics) {
                                self.admitted(MaintenanceBranch::CronSync, timer, self.sync_periodic_jobs_to_db()).await;
                            }
                        }
                        _ = queue_stats_timer.tick() => {
                            if term_over() { return; }
                            if let Some(timer) = branch_tracker.try_begin(MaintenanceBranch::QueueHealth.classification().0, self.queue_stats_interval, &self.metrics) {
                                self.admitted(MaintenanceBranch::QueueHealth, timer, self.publish_queue_health_metrics()).await;
                            }
                        }
                        _ = dirty_key_timer.tick() => {
                            if term_over() { return; }
                            if let Some(timer) = branch_tracker.try_begin(MaintenanceBranch::DirtyMetadata.classification().0, self.dirty_key_recompute_interval, &self.metrics) {
                                self.admitted(MaintenanceBranch::DirtyMetadata, timer, self.recompute_dirty_admin_metadata()).await;
                            }
                        }
                        _ = metadata_reconciliation_timer.tick() => {
                            if term_over() { return; }
                            if let Some(timer) = branch_tracker.try_begin(MaintenanceBranch::RefreshMetadata.classification().0, self.metadata_reconciliation_interval, &self.metrics) {
                                self.admitted(MaintenanceBranch::RefreshMetadata, timer, self.refresh_admin_metadata()).await;
                            }
                        }
                        // Aging only rewrites waiting priorities, so it is
                        // hygiene, not recovery.
                        _ = priority_aging_timer.tick() => {
                            if term_over() { return; }
                            if let Some(timer) = branch_tracker.try_begin(MaintenanceBranch::Aging.classification().0, self.priority_aging_interval, &self.metrics) {
                                self.admitted(MaintenanceBranch::Aging, timer, self.age_waiting_priorities()).await;
                            }
                        }
                        _ = batch_operations_timer.tick() => {
                            if term_over() { return; }
                            if let Some(timer) = branch_tracker.try_begin(MaintenanceBranch::Batch.classification().0, self.batch_operations_interval, &self.metrics) {
                                self.admitted(MaintenanceBranch::Batch, timer, self.process_batch_operation(&term)).await;
                            }
                        }
                        _ = terminal_count_rollup_timer.tick() => {
                            if term_over() { return; }
                            if let Some(timer) = branch_tracker.try_begin_without_cooldown(MaintenanceBranch::TerminalRollup.classification().0, self.terminal_count_rollup_interval, &self.metrics) {
                                self.admitted(MaintenanceBranch::TerminalRollup, timer, self.rollup_terminal_count_deltas()).await;
                            }
                        }
                    }
                }
            };

            // Rotation and prune run in their own loop: a batch operation scan,
            // a cleanup or a cron sync can take a minute on a busy database,
            // and rings that stop turning for that long make every statement
            // over them slower. One loop for all the rings, the gated pass
            // included, so they still take their locks one at a time.
            let rings = async {
                let mut queue_idle_backoff =
                    IdleRotateBackoff::new(vacuum_queue_interval.unwrap_or(Duration::from_secs(1)));
                let mut lease_idle_backoff =
                    IdleRotateBackoff::new(vacuum_lease_interval.unwrap_or(Duration::from_secs(1)));
                let mut claim_idle_backoff =
                    IdleRotateBackoff::new(vacuum_claim_interval.unwrap_or(Duration::from_secs(1)));
                // Runs beside the ring branches, so that waiting for long reads
                // to end does not hold up the rings they do not block.
                // While it waits, they use its pool: the reads held back keep
                // connections of the leader's, and a branch waiting for one
                // would keep the gate shut once it closes.
                let mut gate_wait: Option<(PgPool, GateWait<'_>)> = None;
                let mut next_gate_wait = Instant::now();
                loop {
                    if gate_wait.is_none()
                        && prune_tracker.wants_gate()
                        && Instant::now() >= next_gate_wait
                    {
                        gate_wait = self.hold_long_reads();
                    }
                    let pool = match &gate_wait {
                        Some((pool, _)) => pool.clone(),
                        None => self.pool.clone(),
                    };
                    tokio::select! {
                        _ = term.cancelled() => return,
                        gate = async {
                            match &mut gate_wait {
                                Some((_, wait)) => wait.as_mut().await,
                                None => std::future::pending().await,
                            }
                        } => {
                            if term_over() { return; }
                            gate_wait = None;
                            match gate {
                                Some(pass) => self.timed_gated_prune(pass, &prune_tracker, &branch_tracker).await,
                                // The reads held back meanwhile get as long to
                                // run before the next wait holds new ones back.
                                None => next_gate_wait = Instant::now() + GATED_PRUNE_READ_WAIT,
                            }
                        }
                        _ = async {
                            if let Some(timer) = &mut vacuum_queue_timer {
                                timer.tick().await;
                            } else {
                                std::future::pending::<()>().await;
                            }
                        }, if vacuum_queue_timer.is_some() => {
                            #[expect(clippy::expect_used, reason = "the arm is guarded by the paired timer being Some")]
                            let interval = vacuum_queue_interval
                                .expect("vacuum_queue_interval Some iff vacuum_queue_timer Some");
                            if term_over() { return; }
                            if queue_idle_backoff.should_skip() {
                                continue;
                            }
                            if let Some(timer) = branch_tracker.try_begin(MaintenanceBranch::RotateQueue.classification().0, interval, &self.metrics) {
                                let idle = self.admitted(MaintenanceBranch::RotateQueue, timer, async {
                                    let idle = self.rotate_queue_storage_queue(&pool, &prune_tracker).await;
                                    self.maintain_parked_slots(&pool, &prune_tracker).await;
                                    idle
                                }).await;
                                queue_idle_backoff.record(idle);
                            }
                        }
                        _ = async {
                            if let Some(timer) = &mut vacuum_lease_timer {
                                timer.tick().await;
                            } else {
                                std::future::pending::<()>().await;
                            }
                        }, if vacuum_lease_timer.is_some() => {
                            #[expect(clippy::expect_used, reason = "the arm is guarded by the paired timer being Some")]
                            let interval = vacuum_lease_interval
                                .expect("vacuum_lease_interval Some iff vacuum_lease_timer Some");
                            if term_over() { return; }
                            if lease_idle_backoff.should_skip() {
                                continue;
                            }
                            if let Some(timer) = branch_tracker.try_begin(MaintenanceBranch::RotateLease.classification().0, interval, &self.metrics) {
                                let idle = self.admitted(MaintenanceBranch::RotateLease, timer, self.rotate_queue_storage_leases(&pool, &prune_tracker)).await;
                                lease_idle_backoff.record(idle);
                            }
                        }
                        _ = async {
                            if let Some(timer) = &mut vacuum_claim_timer {
                                timer.tick().await;
                            } else {
                                std::future::pending::<()>().await;
                            }
                        }, if vacuum_claim_timer.is_some() => {
                            #[expect(clippy::expect_used, reason = "the arm is guarded by the paired timer being Some")]
                            let interval = vacuum_claim_interval
                                .expect("vacuum_claim_interval Some iff vacuum_claim_timer Some");
                            if term_over() { return; }
                            if claim_idle_backoff.should_skip() {
                                continue;
                            }
                            if let Some(timer) = branch_tracker.try_begin(MaintenanceBranch::RotateClaim.classification().0, interval, &self.metrics) {
                                let idle = self.admitted(MaintenanceBranch::RotateClaim, timer, self.rotate_queue_storage_claims(&pool, &prune_tracker)).await;
                                claim_idle_backoff.record(idle);
                            }
                        }
                    }
                }
            };

            let work = async {
                tokio::join!(recovery, hygiene, rings);
            };
            // The leader and queue gauges drop to 0 as soon as the term
            // relinquishes leadership, not after the branch in flight drains.
            // The queue gauges are cleared again below, in case the draining
            // branch recorded them once more.
            let term_work = run_leader_term(observer, &self.cancel, work, || {
                self.record_leader_metric(false);
                self.clear_queue_gauges();
                cron_eval_cancel.cancel();
            });
            // Sampled beside the term rather than in it, so that a branch
            // still draining after leadership was lost keeps its age.
            tokio::select! {
                () = term_work => {}
                () = self.sample_branch_ages(&branch_tracker) => {}
                () = watch_for_starvation(&self.pool, &term, &starved) => {}
            }
            // Dropping the term ended any branch it had not drained.
            for (branch, _) in branch_tracker.running_ages(Instant::now()) {
                self.record_branch_age(branch, Duration::ZERO);
            }
            self.record_leader_metric(false);
            self.clear_queue_gauges();
            self.clear_queue_ring_pin(Instant::now());
            self.release_idle_check_conn().await;
            Self::stop_cron_evaluator(&cron_eval_cancel, &cron_eval_task);
            if handed_over.load(Ordering::SeqCst) {
                // Time for every other runtime to try the lock, unless its
                // interval is longer than both this one's and the default.
                let wait = (self.leader_election_interval * 2).max(MIN_HANDOVER_WAIT);
                tokio::select! {
                    _ = self.cancel.cancelled() => {}
                    _ = tokio::time::sleep(wait) => {}
                }
            }
            if self.cancel.is_cancelled() {
                debug!("Maintenance service shutting down");
                return;
            }
        }
    }

    /// Advisory lock key for Awa maintenance leader election.
    const LOCK_KEY: i64 = 0x_4157_415f_4d41_494e; // "AWA_MAIN" in hex-ish

    /// Try to acquire the advisory lock for leader election.
    ///
    /// Returns a dedicated connection holding the lock, or `None` if another
    /// instance already holds it. The lock is session-scoped, so it stays held
    /// while that connection is alive. The connection closes when it is
    /// dropped rather than returning to the pool with the lock still held.
    async fn try_become_leader(&self) -> Result<Option<PoolConnection<Postgres>>, sqlx::Error> {
        Ok(SessionAdvisoryLock::try_acquire(&self.pool, Self::LOCK_KEY)
            .await?
            .map(SessionAdvisoryLock::into_connection_closed_on_drop))
    }

    /// Runs one maintenance branch under `timer`, unless the prune control
    /// refuses it. A refused branch returns its default: no backlog, not idle.
    ///
    /// Boxes the branch's future before any `await`, so the leader's future
    /// holds a pointer per branch rather than several copies of each one's
    /// state, which overflows a debug build's worker stack.
    fn admitted<'a, T: Default + Send + 'a>(
        &'a self,
        branch: MaintenanceBranch,
        timer: BranchTimer<'a>,
        body: impl std::future::Future<Output = T> + Send + 'a,
    ) -> impl std::future::Future<Output = T> + Send + 'a {
        let body = Box::pin(body);
        timer.run(async move {
            match self.control.admit(branch) {
                Some(admission) => admission.run(body).await,
                None => T::default(),
            }
        })
    }

    /// The maintenance loop of a runtime that never leads. A leader only syncs
    /// the schedules its own runtime declares, so a runtime that never leads
    /// keeps its declarations in `awa.cron_jobs` itself; the leader, wherever
    /// it runs, evaluates every schedule there and reconciles owned ones.
    async fn run_ineligible(&self) {
        info!("Maintenance leadership disabled for this runtime; it will not contend for the leader lock");
        let mut cron_sync_timer = leader_loop_interval(self.cron_sync_interval);
        loop {
            tokio::select! {
                _ = self.cancel.cancelled() => {
                    debug!("Maintenance service shutting down (not eligible to lead)");
                    return;
                }
                _ = cron_sync_timer.tick() => {}
            }
            // A sync can wait on a cron row another session has locked.
            // Shutdown gives it the same grace as a leader's branch, rather
            // than waiting on the lock without bound.
            let sync = self.sync_declared_periodic_jobs();
            tokio::pin!(sync);
            tokio::select! {
                _ = &mut sync => {}
                _ = self.cancel.cancelled() => {
                    if tokio::time::timeout(MAINTENANCE_BRANCH_SHUTDOWN_GRACE, sync)
                        .await
                        .is_err()
                    {
                        warn!("Periodic job sync exceeded shutdown grace");
                    }
                    return;
                }
            }
        }
    }

    async fn run_cron_evaluator(
        pool: PgPool,
        metrics: crate::metrics::AwaMetrics,
        cancel: CancellationToken,
        interval: Duration,
    ) {
        let mut timer = tokio::time::interval(interval);
        timer.tick().await;

        loop {
            tokio::select! {
                _ = cancel.cancelled() => return,
                _ = timer.tick() => {
                    Self::evaluate_cron_schedules(&pool, &metrics).await;
                }
            }
        }
    }

    fn stop_cron_evaluator(cancel: &CancellationToken, task: &JoinHandle<()>) {
        cancel.cancel();
        task.abort();
    }

    /// Sync all registered periodic job schedules to `awa.cron_jobs` via UPSERT.
    ///
    /// Unowned registrations stay additive. Owned schedules reconcile only from
    /// the shared fleet evidence, independently of this leader's local set.
    #[tracing::instrument(skip(self), name = "maintenance.cron_sync")]
    async fn sync_periodic_jobs_to_db(&self) {
        match awa_model::cron_reconciliation::owners(&self.pool).await {
            Ok(owners) => {
                for owner in owners {
                    match awa_model::cron_reconciliation::reconcile(&self.pool, &owner).await {
                        Ok(plan) => {
                            let outcome = plan
                                .blockers
                                .first()
                                .map(String::as_str)
                                .unwrap_or("converged")
                                .to_owned();
                            self.metrics
                                .cron_reconciliation_decisions
                                .add(1, &[opentelemetry::KeyValue::new("outcome", outcome)]);
                            if plan.applied {
                                self.metrics
                                    .cron_retired
                                    .add(plan.retirements.len() as u64, &[]);
                            }

                            if plan.applied
                                && (!plan.retirements.is_empty()
                                    || !plan.updates.is_empty()
                                    || !plan.additions.is_empty())
                            {
                                info!(owner = %owner, retired = plan.retirements.len(), updated = plan.updates.len(), added = plan.additions.len(), "Periodic reconciliation applied changes");
                            }
                            debug!(owner = %owner, hash = ?plan.desired_hash, blockers = ?plan.blockers, blocking_instances = ?plan.blocking_instances, grace_remaining_ms = plan.grace_remaining_ms, proposed_retirements = plan.retirements.len(), applied = plan.applied, "Periodic reconciliation");
                        }
                        Err(err) => {
                            branch_failed(&err);
                            error!(owner = %owner, error = %err, "Periodic reconciliation failed")
                        }
                    }
                }
            }
            Err(err) => {
                branch_failed(&err);
                error!(error = %err, "Failed to load cron reconciliation owners");
            }
        }
        self.sync_declared_periodic_jobs().await;
    }

    /// Upserts the schedules this runtime declares. An owned or retired
    /// schedule is left to the owner's reconciliation.
    async fn sync_declared_periodic_jobs(&self) {
        if self.periodic_jobs.is_empty() {
            return;
        }

        for job in self.periodic_jobs.iter() {
            if let Err(err) = upsert_cron_job(&self.pool, job).await {
                branch_failed(&err);
                error!(name = %job.name, error = %err, "Failed to sync periodic job");
            }
        }

        debug!(
            count = self.periodic_jobs.len(),
            "Synced periodic jobs to database"
        );
    }

    /// Runs batch operations for [`BATCH_OPERATION_BUDGET`], or half the
    /// interval between ticks when that is shorter. Stops between chunks when
    /// `term`, this runtime's time as leader, has ended.
    async fn process_batch_operation(&self, term: &CancellationToken) {
        let budget = BATCH_OPERATION_BUDGET.min(self.batch_operations_interval / 2);
        self.run_batch_operation_chunks(term, budget).await;
    }

    /// Runs at least one chunk, and more until `budget` is spent, no operation
    /// is left, or a chunk gets nothing done. Each chunk commits on its own.
    async fn run_batch_operation_chunks(&self, term: &CancellationToken, budget: Duration) {
        let started = Instant::now();
        let runner_instance = Uuid::new_v4();
        loop {
            match awa_model::batch_operations::run_one_default_chunk(&self.pool, runner_instance)
                .await
            {
                Ok(outcome) if outcome.claimed => {
                    debug!(
                        processed = outcome.processed,
                        skipped = outcome.skipped,
                        errored = outcome.errored,
                        finalized = outcome.finalized,
                        "processed batch operation chunk"
                    );
                    self.record_batch_operation_metrics(&outcome);
                    // Jobs that another transaction holds stay pending. Trying
                    // them again at once would only spin until it ends.
                    let progress = outcome.processed + outcome.skipped + outcome.errored;
                    if progress == 0 && !outcome.finalized {
                        return;
                    }
                }
                Ok(_) => return,
                Err(err) => {
                    branch_failed(&err);
                    warn!(error = %err, "failed to process batch operation chunk");
                    return;
                }
            }
            if started.elapsed() >= budget || term.is_cancelled() || self.cancel.is_cancelled() {
                return;
            }
        }
    }

    /// Counts the DLQ rows a `retry_from_dlq` or `purge_dlq` chunk processed,
    /// as the synchronous DLQ retry and purge paths do.
    fn record_batch_operation_metrics(
        &self,
        outcome: &awa_model::batch_operations::BatchOperationRunOutcome,
    ) {
        use awa_model::batch_operations::BatchOperationKind;
        let Ok(processed) = u64::try_from(outcome.processed) else {
            return;
        };
        if processed == 0 {
            return;
        }
        let queue = outcome.queue.as_deref();
        match outcome.op_kind {
            Some(BatchOperationKind::RetryFromDlq) => {
                self.metrics.record_dlq_retried(queue, processed)
            }
            Some(BatchOperationKind::PurgeDlq) => self.metrics.record_dlq_purged(queue, processed),
            _ => {}
        }
    }

    /// Continue the pass over `awa.job_unique_claims` that deletes claims
    /// whose job no longer exists or whose period has ended. A pass spreads
    /// over as many ticks as its time budget needs, then rests.
    async fn cleanup_unique_claims(&self) {
        if self.storage.queue_storage().is_none() {
            return;
        }
        let started = Instant::now();
        let mut pass = self.unique_claim_pass.lock().await;
        if pass.rest_until.is_some_and(|until| started < until) {
            return;
        }
        while started.elapsed() < UNIQUE_CLAIM_CLEANUP_BUDGET && !self.cancel.is_cancelled() {
            let batch = awa_model::unique_claims::release_stale_unique_claims(
                &self.pool,
                pass.after.as_deref(),
                UNIQUE_CLAIM_CLEANUP_BATCH,
                false,
            )
            .await;
            match batch {
                Ok(batch) => {
                    pass.orphaned += batch.orphaned;
                    pass.expired += batch.expired;
                    pass.after = batch.next;
                    if pass.after.is_none() {
                        if pass.orphaned > 0 {
                            info!(
                                orphaned = pass.orphaned,
                                expired = pass.expired,
                                "Released unique claims whose jobs no longer exist"
                            );
                        }
                        *pass = UniqueClaimPass {
                            rest_until: Some(Instant::now() + UNIQUE_CLAIM_CLEANUP_REST),
                            ..Default::default()
                        };
                        return;
                    }
                }
                // A queue prune holds the job tables: the next tick goes on
                // from the same key.
                Err(awa_model::AwaError::Database(err))
                    if pg_session_lock::is_lock_not_available(&err) =>
                {
                    debug!(error = %err, "Unique claim cleanup waited out by a prune");
                    return;
                }
                Err(err) => {
                    branch_failed(&err);
                    warn!(error = %err, "Failed to clean up stale unique claims");
                    pass.rest_until = Some(Instant::now() + UNIQUE_CLAIM_CLEANUP_REST);
                    return;
                }
            }
        }
    }

    async fn cleanup_batch_operations(&self) {
        match awa_model::batch_operations::cleanup_expired_batch_operations(&self.pool, 1000).await
        {
            Ok(deleted) if deleted > 0 => {
                debug!(deleted, "cleaned up expired batch operations");
            }
            Ok(_) => {}
            Err(err) => {
                self.control.record_reclamation_error(&err);
                branch_failed(&err);
                warn!(error = %err, "failed to clean up expired batch operations");
            }
        }
    }

    async fn rollup_terminal_count_deltas(&self) {
        let Some(runtime) = self.storage.queue_storage() else {
            return;
        };

        match runtime
            .store
            .rollup_terminal_count_deltas(&self.pool, TERMINAL_COUNT_ROLLUP_MAX_SLOTS_PER_TICK)
            .await
        {
            Ok(TerminalDeltaRollupOutcome {
                rolled_slots: 0,
                delta_rows: 0,
                grouped_keys: 0,
                skipped_active_slots: 0,
                blocked_slots: 0,
                skipped_mvcc_pinned: false,
            }) => {}
            Ok(outcome) => {
                debug!(
                    rolled_slots = outcome.rolled_slots,
                    delta_rows = outcome.delta_rows,
                    grouped_keys = outcome.grouped_keys,
                    skipped_active_slots = outcome.skipped_active_slots,
                    blocked_slots = outcome.blocked_slots,
                    skipped_mvcc_pinned = outcome.skipped_mvcc_pinned,
                    "rolled up queue-storage terminal count deltas"
                );
            }
            Err(err) => {
                self.control.record_reclamation_error(&err);
                branch_failed(&err);
                warn!(error = %err, "failed to roll up terminal count deltas");
            }
        }

        // #371: the append-only prune-rollup deltas and ring-rotation
        // ledgers piggyback this tick. Both folds are horizon-gated
        // inside queue-storage (they stand down while another backend
        // pins the MVCC horizon), so calling them every tick is cheap.
        match runtime.store.fold_terminal_rollup_deltas(&self.pool).await {
            Ok(outcome) if outcome.folded_delta_rows > 0 || outcome.skipped_mvcc_pinned => {
                debug!(
                    folded_delta_rows = outcome.folded_delta_rows,
                    folded_keys = outcome.folded_keys,
                    skipped_mvcc_pinned = outcome.skipped_mvcc_pinned,
                    "folded queue-storage terminal rollup deltas"
                );
            }
            Ok(_) => {}
            Err(err) => {
                self.control.record_reclamation_error(&err);
                branch_failed(&err);
                warn!(error = %err, "failed to fold terminal rollup deltas");
            }
        }

        match runtime.store.fold_ring_rotation_ledgers(&self.pool).await {
            Ok(outcome) if outcome.trimmed_rows > 0 || outcome.skipped_mvcc_pinned => {
                debug!(
                    trimmed_rows = outcome.trimmed_rows,
                    skipped_mvcc_pinned = outcome.skipped_mvcc_pinned,
                    "trimmed queue-storage ring rotation ledgers"
                );
            }
            Ok(_) => {}
            Err(err) => {
                self.control.record_reclamation_error(&err);
                branch_failed(&err);
                warn!(error = %err, "failed to trim ring rotation ledgers");
            }
        }

        self.check_ring_authority(runtime.store.schema()).await;
    }

    /// Report which representation holds the ring cursors, and with
    /// `ring_authority_auto_flip` move them from the columns to the ledger once
    /// every live runtime has been able to read it for the stable period.
    ///
    /// The period is tracked in this process: a tick that sees a runtime that
    /// can't read the ledger starts it again, so a slow rolling deploy in which
    /// an old binary disappears for a moment doesn't trigger the flip. The flip
    /// repeats the check in its own transaction and refuses if an old binary
    /// has registered since.
    async fn check_ring_authority(&self, schema: &str) {
        let status = match awa_model::storage::ring_authority_status(&self.pool, schema).await {
            Ok(status) => status,
            Err(err) => {
                debug!(error = %err, schema, "ring authority status unavailable");
                return;
            }
        };

        let on_ledger = status.authority == "ledger";
        self.metrics.record_storage_ring_ledger(on_ledger);
        if on_ledger {
            return;
        }

        // An empty fleet may be one that can't be seen, so it isn't ready.
        let ready = status.blocking_instances == 0 && status.live_instances > 0;
        let was_ready = self
            .ring_authority_ready_reported
            .lock_unpoisoned()
            .replace(ready);
        if was_ready != Some(ready) {
            self.log_ring_authority(schema, &status, ready);
        }

        if !self.ring_authority_auto_flip {
            return;
        }

        let ready_since = {
            let mut since = self.ring_authority_flip_aware_since.lock_unpoisoned();
            if !ready {
                *since = None;
                return;
            }
            *since.get_or_insert_with(Instant::now)
        };
        if ready_since.elapsed() < self.ring_authority_auto_flip_stable_period {
            return;
        }

        match awa_model::storage::flip_ring_authority(&self.pool, schema, false).await {
            Ok(authority) => {
                self.metrics
                    .record_storage_ring_ledger(authority == "ledger");
                warn!(
                    schema,
                    authority = %authority,
                    runtimes = status.flip_aware_instances,
                    "moved the storage rings to their ledger; rolling back to 0.6 is no longer \
                     possible"
                );
            }
            Err(err) => {
                warn!(error = %err, schema, "could not move the storage rings to their ledger; will retry");
                *self.ring_authority_flip_aware_since.lock_unpoisoned() = None;
            }
        }
    }

    fn log_ring_authority(
        &self,
        schema: &str,
        status: &awa_model::storage::RingAuthorityStatus,
        ready: bool,
    ) {
        if !ready {
            info!(
                schema,
                blocking_runtimes = status.blocking_instances,
                "the storage rings still use the cursors that 0.6 workers share, and a live \
                 worker needs them"
            );
        } else if self.ring_authority_auto_flip {
            warn!(
                schema,
                stable_period_secs = self.ring_authority_auto_flip_stable_period.as_secs(),
                "every live worker runs 0.7; if that stays so for the stable period, the storage \
                 rings move to their ledger and rolling back to 0.6 is no longer possible"
            );
        } else {
            info!(
                schema,
                "every live worker runs 0.7, and rolling back to 0.6 is still possible; when you \
                 no longer need that, run `awa storage flip-ring-authority`"
            );
        }
    }

    /// Evaluate all cron schedules and enqueue any that are due.
    ///
    /// For each schedule, computes due fire times ≤ now that are after
    /// `last_enqueued_at`. If fires are due, executes the atomic CTE for each
    /// fire in order so delayed evaluation catches up instead of collapsing
    /// intermediate fires.
    #[tracing::instrument(skip(pool, metrics), name = "maintenance.cron_eval")]
    async fn evaluate_cron_schedules(pool: &PgPool, metrics: &crate::metrics::AwaMetrics) {
        let cron_rows = match list_cron_jobs(pool).await {
            Ok(rows) => rows,
            Err(err) => {
                error!(error = %err, "Failed to load cron jobs for evaluation");
                return;
            }
        };

        if cron_rows.is_empty() {
            return;
        }

        let now = Utc::now();

        for row in &cron_rows {
            if row.is_paused() || row.retired_at.is_some() {
                debug!(cron_name = %row.name, "Skipping paused cron schedule");
                continue;
            }
            let fire_times = compute_fire_times(row, now, CRON_CATCH_UP_LIMIT);
            if fire_times.is_empty() {
                continue;
            }
            if fire_times.len() == CRON_CATCH_UP_LIMIT {
                warn!(
                    cron_name = %row.name,
                    catch_up_limit = CRON_CATCH_UP_LIMIT,
                    "Cron catch-up limit reached; remaining due fires will be retried on the next evaluation"
                );
            }

            let mut previous_enqueued_at = row.last_enqueued_at;
            for fire_time in fire_times {
                let enqueued =
                    atomic_enqueue_evaluated(pool, row, fire_time, previous_enqueued_at).await;
                // The schedule may have moved to another queue or kind since
                // `row` was read. Another leader's fire is that leader's to
                // record.
                let target = match &enqueued {
                    Ok(Some(job)) => Some((&job.queue, &job.kind)),
                    Ok(None) => None,
                    Err(_) => Some((&row.queue, &row.kind)),
                };
                if let Some((queue, kind)) = target {
                    metrics.record_cron_fire_delay(
                        queue,
                        kind,
                        (Utc::now() - fire_time).to_std().unwrap_or_default(),
                        enqueued.as_ref().err().map(BranchError::branch_error_type),
                    );
                }
                match enqueued {
                    Ok(Some(job)) => {
                        previous_enqueued_at = Some(fire_time);
                        info!(
                            cron_name = %row.name,
                            job_id = job.id,
                            fire_time = %fire_time,
                            "Enqueued periodic job"
                        );
                    }
                    Ok(None) => {
                        // Another leader already claimed this fire — not an error
                        debug!(cron_name = %row.name, "Cron fire already claimed");
                        break;
                    }
                    Err(err) => {
                        error!(
                            cron_name = %row.name,
                            error = %err,
                            "Failed to enqueue periodic job"
                        );
                        break;
                    }
                }
            }
        }
    }

    /// Rescue jobs with stale heartbeats (crash detection).
    ///
    /// #456 mirror: during a mixed transition either engine's leader must
    /// sweep both planes — stuck canonical rows would otherwise pin
    /// `canonical_live_backlog` above zero and wedge `finalize --wait`,
    /// and stuck queue-storage rows would wait out a drain-only leader.
    /// Both cross-plane sweeps are cheap no-ops once their tables are empty.
    ///
    /// Returns whether the queue-storage pass left a backlog it may keep
    /// draining, so the next pass should run before the full interval.
    #[tracing::instrument(skip(self), name = "maintenance.rescue_stale")]
    async fn rescue_stale_heartbeats(&self, origin: RescueTickOrigin) -> bool {
        match &self.storage {
            RuntimeStorage::Canonical => {
                let outcome = self.rescue_canonical_stale_heartbeats().await;
                self.process_heartbeat_rescues(outcome, true, None).await;
                if let Some(runtime) = self.active_standby_queue_storage().await {
                    return self
                        .rescue_queue_storage_pass(RescueKind::Heartbeat, runtime, false, origin)
                        .await;
                }
                false
            }
            RuntimeStorage::QueueStorage(runtime) => {
                let backlog = self
                    .rescue_queue_storage_pass(RescueKind::Heartbeat, runtime, true, origin)
                    .await;
                let outcome = self.rescue_canonical_stale_heartbeats().await;
                self.process_heartbeat_rescues(outcome, false, None).await;
                backlog
            }
        }
    }

    /// One queue-storage rescue pass: batches of up to 500 attempts per
    /// source, each in its own transaction, until a batch comes back short,
    /// the pass budget is spent, or the pass reaches `rescue_pass_max_rows`. Most batches visit the oldest claim slot
    /// first, since the ring cannot rotate back into it while it holds open
    /// claims; every [`RESCUE_OTHERS_FIRST_EVERY`]th visits the others first.
    /// A slot a batch found nothing in is left out for the rest of the pass.
    ///
    /// A stale heartbeat cannot tell a dead runtime from a stalled one, so a
    /// stale-heartbeat pass takes more than one batch only when
    /// [`RescueOwnerEvidence`] holds, and its later batches take only claims
    /// last heartbeated before the most recently gone runtime stopped
    /// reporting. This reduces the chance of draining a lagging live runtime,
    /// but snapshot freshness and sampling cannot prove an owner is dead.
    /// Deadline and callback rescues act on a deadline that has passed whoever
    /// owns the attempt.
    ///
    /// Returns whether the pass stopped with a backlog it may keep draining,
    /// so the next pass should run before the full interval.
    async fn rescue_queue_storage_pass(
        &self,
        kind: RescueKind,
        runtime: &QueueStorageRuntime,
        signal_local: bool,
        origin: RescueTickOrigin,
    ) -> bool {
        let started = Instant::now();
        let interval = match kind {
            RescueKind::Heartbeat => self.heartbeat_rescue_interval,
            RescueKind::Deadline => self.deadline_rescue_interval,
            RescueKind::Callback => self.callback_rescue_interval,
        };
        let budget = self.rescue_pass_budget.min(interval / 2);
        let dlq_policy = self.rescue_dlq_policy().await;
        let dlq_enabled = |queue: &str| dlq_policy.enabled_for(queue);
        let bulk_heartbeat_cutoff = if kind == RescueKind::Heartbeat {
            self.stale_claim_owners_gone().await
        } else {
            None
        };
        let first_heartbeat_cutoff = if kind == RescueKind::Heartbeat {
            let selected = self
                .rescue_heartbeat_cadence
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .select(started, interval, bulk_heartbeat_cutoff, origin);
            let Some(cutoff) = selected else {
                self.rescue_sweeps
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .remove(&kind);
                return false;
            };
            cutoff
        } else {
            None
        };
        let mut rescued_total = 0usize;
        let mut oldest_attempt: Option<DateTime<Utc>> = None;
        let mut batches = 0usize;
        let mut sweep = self
            .rescue_sweeps
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&kind)
            .unwrap_or_default();
        sweep.revisit(started, interval, origin);
        let pass_end = loop {
            let batch_number = {
                let mut started = self
                    .rescue_batches_started
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                let started = started.entry(kind).or_default();
                let batch_number = *started;
                *started = started.wrapping_add(1);
                batch_number
            };
            let slot_order =
                if batch_number % RESCUE_OTHERS_FIRST_EVERY == RESCUE_OTHERS_FIRST_EVERY - 1 {
                    RescueSlotOrder::OthersFirst(
                        self.rescue_others_first_offset
                            .fetch_add(1, Ordering::Relaxed),
                    )
                } else {
                    RescueSlotOrder::OldestFirst
                };
            let options = RescueBatchOptions {
                slot_order,
                skip_slots: sweep.idle_slots.clone(),
                cursor_scan_limit: (batches > 0
                    || (!budget.is_zero()
                        && self.rescue_pass_max_rows > 0
                        && match kind {
                            RescueKind::Heartbeat => bulk_heartbeat_cutoff.is_some(),
                            RescueKind::Deadline => true,
                            RescueKind::Callback => false,
                        }))
                .then_some(RESCUE_FOLLOW_UP_SCAN_LIMIT),
                // Follow-up batches take only claims last heartbeated
                // before a runtime known to be gone stopped reporting.
                heartbeated_before: if batches == 0 {
                    first_heartbeat_cutoff
                } else {
                    bulk_heartbeat_cutoff
                },
            };
            let outcome = match kind {
                RescueKind::Heartbeat => {
                    runtime
                        .store
                        .rescue_stale_heartbeats_batch(
                            &self.pool,
                            self.heartbeat_staleness,
                            &dlq_enabled,
                            &options,
                        )
                        .await
                }
                RescueKind::Deadline => {
                    runtime
                        .store
                        .rescue_expired_deadlines_batch(&self.pool, &dlq_enabled, &options)
                        .await
                }
                RescueKind::Callback => {
                    runtime
                        .store
                        .rescue_expired_callbacks_batch(&self.pool, &dlq_enabled, &options)
                        .await
                }
            };
            batches += 1;
            let RescueBatch {
                rescued,
                saturated,
                idle_slots: batch_idle_slots,
                scan_progress,
            } = match outcome {
                Ok(batch) => batch,
                Err(err) => {
                    self.process_queue_storage_rescues(kind, Err(err), signal_local, &dlq_policy)
                        .await;
                    break RescuePassEnd::Error;
                }
            };
            sweep.idle_slots.extend(batch_idle_slots);
            for progress in scan_progress {
                sweep.observe(progress);
            }
            rescued_total += rescued.len();
            if let Some(attempted_at) = rescued.iter().filter_map(|job| job.attempted_at).min() {
                oldest_attempt =
                    Some(oldest_attempt.map_or(attempted_at, |oldest| oldest.min(attempted_at)));
            }
            self.process_queue_storage_rescues(kind, Ok(rescued), signal_local, &dlq_policy)
                .await;

            if !saturated {
                break RescuePassEnd::Drained;
            }
            if budget.is_zero() || self.rescue_pass_max_rows == 0 {
                break RescuePassEnd::TimeBudget;
            }
            if kind == RescueKind::Heartbeat && bulk_heartbeat_cutoff.is_none() {
                break RescuePassEnd::OwnersUnconfirmed;
            }
            if rescued_total >= self.rescue_pass_max_rows {
                break RescuePassEnd::RowLimit;
            }
            if started.elapsed() >= budget {
                break RescuePassEnd::TimeBudget;
            }
        };

        let oldest_attempt_age = oldest_attempt
            .and_then(|attempted_at| (Utc::now() - attempted_at).to_std().ok())
            .unwrap_or_default();
        self.metrics.record_rescue_pass(
            kind.as_str(),
            pass_end.as_str(),
            rescued_total as u64,
            oldest_attempt_age,
        );
        if batches > 1 {
            info!(
                rescue_kind = kind.as_str(),
                rescued = rescued_total,
                batches,
                pass_end = pass_end.as_str(),
                elapsed_ms = started.elapsed().as_millis() as u64,
                oldest_attempt_age_s = oldest_attempt_age.as_secs(),
                "Queue-storage rescue pass drained a backlog"
            );
        }
        let rearm = pass_end.backlog_remains()
            && !budget.is_zero()
            && self.rescue_pass_max_rows > 0
            && (kind != RescueKind::Heartbeat || bulk_heartbeat_cutoff.is_some());
        if rearm {
            self.rescue_sweeps
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .insert(kind, sweep);
        }
        rearm
    }

    async fn process_queue_storage_rescues(
        &self,
        kind: RescueKind,
        outcome: Result<Vec<JobRow>, awa_model::AwaError>,
        signal_local: bool,
        dlq_policy: &DlqPolicy,
    ) {
        match kind {
            RescueKind::Heartbeat => {
                self.process_heartbeat_rescues(outcome, signal_local, Some(dlq_policy))
                    .await
            }
            RescueKind::Deadline => {
                self.process_deadline_rescues(outcome, signal_local, Some(dlq_policy))
                    .await
            }
            RescueKind::Callback => {
                self.process_callback_rescues(outcome, signal_local, Some(dlq_policy))
                    .await
            }
        }
    }

    /// The dead-letter policy for rescued attempts: what the workers serving
    /// each queue report, as when an attempt fails on its own worker, and this
    /// runtime's own setting for a queue without a report. The leader may
    /// serve other queues than the ones it rescues.
    async fn rescue_dlq_policy(&self) -> DlqPolicy {
        match sqlx::query_as::<_, (String, bool)>(RESCUE_DLQ_POLICY_SQL)
            .fetch_all(&self.pool)
            .await
        {
            Ok(reported) => self.dlq_policy.with_reported(reported),
            Err(err) => {
                branch_failed(&err);
                warn!(
                    error = %err,
                    "Failed to read the queues' dead-letter settings; rescue uses this runtime's own"
                );
                self.dlq_policy.clone()
            }
        }
    }

    /// Sample the runtime snapshots and update [`RescueOwnerEvidence`].
    /// Returns the heartbeat cutoff for accelerated stale-heartbeat batches
    /// when the evidence holds and some runtime is known to be gone; `None`
    /// keeps the pass to one batch. A failed read counts as no evidence.
    async fn stale_claim_owners_gone(&self) -> Option<DateTime<Utc>> {
        let staleness_ms = i64::try_from(self.heartbeat_staleness.as_millis()).unwrap_or(i64::MAX);
        let (settled, last_gone_heartbeat) = match sqlx::query_as::<
            _,
            (i64, i64, Option<DateTime<Utc>>),
        >(RESCUE_RUNTIME_EVIDENCE_SQL)
        .bind(staleness_ms)
        .fetch_one(&self.pool)
        .await
        {
            Ok((fresh_without_heartbeat, unconfirmed, last_gone_heartbeat)) => {
                if fresh_without_heartbeat > 0 || unconfirmed > 0 {
                    debug!(
                        fresh_without_heartbeat,
                        unconfirmed,
                        "Stale-heartbeat rescue kept to one batch: runtime snapshots do not show the claim owners gone"
                    );
                }
                (
                    fresh_without_heartbeat == 0 && unconfirmed == 0,
                    last_gone_heartbeat,
                )
            }
            Err(err) => {
                branch_failed(&err);
                warn!(error = %err, "Failed to read runtime snapshots for stale-heartbeat rescue");
                (false, None)
            }
        };
        let steady = self
            .rescue_owner_evidence
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .observe(Instant::now(), settled, self.heartbeat_staleness);
        if steady {
            last_gone_heartbeat
        } else {
            None
        }
    }

    /// Batched canonical stale-heartbeat rescue with the #388 row-at-a-time
    /// fallback on unique-claim conflict. Exhausted attempts fail in place,
    /// as callback timeouts do, so a job that keeps killing or hanging its
    /// worker stops at `max_attempts`; the rest move to `scheduled_jobs` as
    /// `retryable`.
    async fn rescue_canonical_stale_heartbeats(&self) -> Result<Vec<JobRow>, awa_model::AwaError> {
        let staleness_ms = self.heartbeat_staleness.as_millis() as i64;
        let outcome = sqlx::query_as::<_, JobRow>(
            r#"
                WITH candidates AS (
                    SELECT id, attempt, max_attempts FROM awa.jobs_hot
                    WHERE state = 'running'
                      AND heartbeat_at < now() - ($1 * interval '1 millisecond')
                    LIMIT 500
                    FOR UPDATE SKIP LOCKED
                ),
                failed AS (
                    UPDATE awa.jobs_hot
                    SET state = 'failed',
                        finalized_at = now(),
                        heartbeat_at = NULL,
                        deadline_at = NULL,
                        errors = errors || jsonb_build_object(
                            'error', 'heartbeat stale: worker presumed dead',
                            'attempt', attempt,
                            'at', now()
                        )::jsonb
                    WHERE id IN (SELECT id FROM candidates WHERE attempt >= max_attempts)
                    RETURNING *
                ),
                deleted AS (
                    DELETE FROM awa.jobs_hot
                    WHERE id IN (SELECT id FROM candidates WHERE attempt < max_attempts)
                    RETURNING *
                ),
                moved AS (
                    INSERT INTO awa.scheduled_jobs (
                        id, kind, queue, args, state, priority, attempt, max_attempts,
                        run_at, heartbeat_at, deadline_at, attempted_at, finalized_at,
                        created_at, errors, metadata, tags, unique_key, unique_states,
                        callback_id, callback_timeout_at, callback_filter,
                        callback_on_complete, callback_on_fail, callback_transform,
                        run_lease, progress
                    )
                    SELECT
                        id, kind, queue, args, 'retryable', priority, attempt, max_attempts,
                        run_at, NULL, NULL, attempted_at, now(),
                        created_at,
                        errors || jsonb_build_object(
                            'error', 'heartbeat stale: worker presumed dead',
                            'attempt', attempt,
                            'at', now()
                        )::jsonb,
                        metadata, tags, unique_key, unique_states,
                        NULL, NULL, NULL, NULL, NULL, NULL,
                        run_lease, progress
                    FROM deleted
                    RETURNING *
                )
                SELECT * FROM failed
                UNION ALL
                SELECT * FROM moved
                "#,
        )
        .bind(staleness_ms)
        .fetch_all(&self.pool)
        .await
        .map_err(awa_model::AwaError::Database);
        match outcome {
            Err(err) if is_unique_claim_conflict(&err) => {
                warn!(
                    error = %err,
                    "Batched heartbeat rescue hit a unique-claim conflict; retrying row-at-a-time (#388)"
                );
                self.rescue_canonical_per_row(
                    "SELECT id FROM awa.jobs_hot \
                     WHERE state = 'running' \
                       AND heartbeat_at < now() - ($1 * interval '1 millisecond') \
                     LIMIT 500",
                    HEARTBEAT_RESCUE_PER_ROW_SQL,
                    Some(staleness_ms),
                    "running",
                    HEARTBEAT_RESCUE_ELIGIBLE,
                    RESCUED_STALE_DUPLICATE_ERROR,
                    "heartbeat",
                )
                .await
            }
            other => other,
        }
    }

    /// Metrics, cancellation signalling, and lifecycle events for one
    /// plane's stale-heartbeat rescue outcome. `signal_local` is false for
    /// the cross-plane sweep: those jobs never execute on this worker, and
    /// the planes' id sequences are independent, so an `(id, run_lease)`
    /// match in the in-flight map would flag an unrelated local job.
    async fn process_heartbeat_rescues(
        &self,
        outcome: Result<Vec<JobRow>, awa_model::AwaError>,
        signal_local: bool,
        dlq_policy: Option<&DlqPolicy>,
    ) {
        match outcome {
            Ok(rescued) if !rescued.is_empty() => {
                let (cancelled_duplicates, rescued): (Vec<_>, Vec<_>) = rescued
                    .into_iter()
                    .partition(|job| job.state == JobState::Cancelled);
                self.handle_duplicate_cancellations(
                    "heartbeat",
                    &cancelled_duplicates,
                    signal_local,
                )
                .await;
                if rescued.is_empty() {
                    return;
                }
                self.metrics.maintenance_rescues.add(
                    rescued.len() as u64,
                    &[opentelemetry::KeyValue::new("awa.rescue.kind", "heartbeat")],
                );
                warn!(count = rescued.len(), "Rescued stale heartbeat jobs");
                // Signal cancellation to any rescued jobs still running on this instance
                if signal_local {
                    self.signal_cancellation(&rescued).await;
                }
                for job in &rescued {
                    self.emit_rescued(job, crate::events::RescueReason::StaleHeartbeat)
                        .await;
                }
                self.record_rescued_dlq_moves(&rescued, dlq_policy, "heartbeat_stale");
            }
            Err(err) => {
                branch_failed(&err);
                error!(error = %err, "Failed to rescue stale heartbeat jobs");
            }
            _ => {}
        }
    }

    /// The standby queue-storage runtime, but only once routing has flipped
    /// to its schema — the same guard as the promote mirror in
    /// [`Self::promote_due_state`].
    async fn active_standby_queue_storage(&self) -> Option<&QueueStorageRuntime> {
        let runtime = self.standby_queue_storage.as_ref()?;
        match sqlx::query_scalar::<_, Option<String>>("SELECT awa.active_queue_storage_schema()")
            .fetch_one(&self.pool)
            .await
        {
            Ok(active_schema) if active_schema.as_deref() == Some(runtime.store.schema()) => {
                Some(runtime)
            }
            Ok(_) => None,
            Err(err) => {
                branch_failed(&err);
                error!(error = %err, "Failed to resolve the active queue-storage schema");
                None
            }
        }
    }

    /// Rescue jobs that exceeded their hard deadline.
    ///
    /// #456 mirror: sweeps both storage planes; see
    /// [`Self::rescue_stale_heartbeats`].
    #[tracing::instrument(skip(self), name = "maintenance.rescue_deadline")]
    async fn rescue_expired_deadlines(&self, origin: RescueTickOrigin) -> bool {
        match &self.storage {
            RuntimeStorage::Canonical => {
                let outcome = self.rescue_canonical_expired_deadlines().await;
                self.process_deadline_rescues(outcome, true, None).await;
                if let Some(runtime) = self.active_standby_queue_storage().await {
                    return self
                        .rescue_queue_storage_pass(RescueKind::Deadline, runtime, false, origin)
                        .await;
                }
                false
            }
            RuntimeStorage::QueueStorage(runtime) => {
                let backlog = self
                    .rescue_queue_storage_pass(RescueKind::Deadline, runtime, true, origin)
                    .await;
                let outcome = self.rescue_canonical_expired_deadlines().await;
                self.process_deadline_rescues(outcome, false, None).await;
                backlog
            }
        }
    }

    /// Batched canonical deadline rescue with the #388 row-at-a-time
    /// fallback on unique-claim conflict. Exhausted attempts fail in place,
    /// as callback timeouts do, so a job that keeps killing or hanging its
    /// worker stops at `max_attempts`; the rest move to `scheduled_jobs` as
    /// `retryable`.
    async fn rescue_canonical_expired_deadlines(&self) -> Result<Vec<JobRow>, awa_model::AwaError> {
        let outcome = sqlx::query_as::<_, JobRow>(
            r#"
                WITH candidates AS (
                    SELECT id, attempt, max_attempts FROM awa.jobs_hot
                    WHERE state = 'running'
                      AND deadline_at IS NOT NULL
                      AND deadline_at < now()
                    LIMIT 500
                    FOR UPDATE SKIP LOCKED
                ),
                failed AS (
                    UPDATE awa.jobs_hot
                    SET state = 'failed',
                        finalized_at = now(),
                        heartbeat_at = NULL,
                        deadline_at = NULL,
                        errors = errors || jsonb_build_object(
                            'error', 'hard deadline exceeded',
                            'attempt', attempt,
                            'at', now()
                        )::jsonb
                    WHERE id IN (SELECT id FROM candidates WHERE attempt >= max_attempts)
                    RETURNING *
                ),
                deleted AS (
                    DELETE FROM awa.jobs_hot
                    WHERE id IN (SELECT id FROM candidates WHERE attempt < max_attempts)
                    RETURNING *
                ),
                moved AS (
                    INSERT INTO awa.scheduled_jobs (
                        id, kind, queue, args, state, priority, attempt, max_attempts,
                        run_at, heartbeat_at, deadline_at, attempted_at, finalized_at,
                        created_at, errors, metadata, tags, unique_key, unique_states,
                        callback_id, callback_timeout_at, callback_filter,
                        callback_on_complete, callback_on_fail, callback_transform,
                        run_lease, progress
                    )
                    SELECT
                        id, kind, queue, args, 'retryable', priority, attempt, max_attempts,
                        run_at, NULL, NULL, attempted_at, now(),
                        created_at,
                        errors || jsonb_build_object(
                            'error', 'hard deadline exceeded',
                            'attempt', attempt,
                            'at', now()
                        )::jsonb,
                        metadata, tags, unique_key, unique_states,
                        NULL, NULL, NULL, NULL, NULL, NULL,
                        run_lease, progress
                    FROM deleted
                    RETURNING *
                )
                SELECT * FROM failed
                UNION ALL
                SELECT * FROM moved
                "#,
        )
        .fetch_all(&self.pool)
        .await
        .map_err(awa_model::AwaError::Database);
        match outcome {
            Err(err) if is_unique_claim_conflict(&err) => {
                warn!(
                    error = %err,
                    "Batched deadline rescue hit a unique-claim conflict; retrying row-at-a-time (#388)"
                );
                self.rescue_canonical_per_row(
                    "SELECT id FROM awa.jobs_hot \
                     WHERE state = 'running' \
                       AND deadline_at IS NOT NULL \
                       AND deadline_at < now() \
                     LIMIT 500",
                    DEADLINE_RESCUE_PER_ROW_SQL,
                    None,
                    "running",
                    DEADLINE_RESCUE_ELIGIBLE,
                    RESCUED_EXPIRED_DUPLICATE_ERROR,
                    "deadline",
                )
                .await
            }
            other => other,
        }
    }

    /// One plane's deadline rescue outcome; `signal_local` as in
    /// [`Self::process_heartbeat_rescues`].
    async fn process_deadline_rescues(
        &self,
        outcome: Result<Vec<JobRow>, awa_model::AwaError>,
        signal_local: bool,
        dlq_policy: Option<&DlqPolicy>,
    ) {
        match outcome {
            Ok(rescued) if !rescued.is_empty() => {
                let (cancelled_duplicates, rescued): (Vec<_>, Vec<_>) = rescued
                    .into_iter()
                    .partition(|job| job.state == JobState::Cancelled);
                self.handle_duplicate_cancellations(
                    "deadline",
                    &cancelled_duplicates,
                    signal_local,
                )
                .await;
                if rescued.is_empty() {
                    return;
                }
                self.metrics.maintenance_rescues.add(
                    rescued.len() as u64,
                    &[opentelemetry::KeyValue::new("awa.rescue.kind", "deadline")],
                );
                warn!(count = rescued.len(), "Rescued deadline-expired jobs");
                // Signal cancellation so handlers see ctx.is_cancelled() == true
                if signal_local {
                    self.signal_cancellation(&rescued).await;
                }
                for job in &rescued {
                    self.emit_rescued(job, crate::events::RescueReason::DeadlineExceeded)
                        .await;
                }
                self.record_rescued_dlq_moves(&rescued, dlq_policy, "deadline_exceeded");
            }
            Err(err) => {
                branch_failed(&err);
                error!(error = %err, "Failed to rescue deadline-expired jobs");
            }
            _ => {}
        }
    }

    /// Rescue jobs whose callback timeout has expired.
    ///
    /// #456 mirror: sweeps both storage planes; see
    /// [`Self::rescue_stale_heartbeats`]. The canonical sweep matters
    /// doubly here because callback-carrying jobs never migrate off the
    /// canonical plane during a transition.
    #[tracing::instrument(skip(self), name = "maintenance.rescue_callback_timeout")]
    async fn rescue_expired_callbacks(&self, origin: RescueTickOrigin) -> bool {
        match &self.storage {
            RuntimeStorage::Canonical => {
                let outcome = self.rescue_canonical_expired_callbacks().await;
                self.process_callback_rescues(outcome, true, None).await;
                if let Some(runtime) = self.active_standby_queue_storage().await {
                    return self
                        .rescue_queue_storage_pass(RescueKind::Callback, runtime, false, origin)
                        .await;
                }
                false
            }
            RuntimeStorage::QueueStorage(runtime) => {
                let backlog = self
                    .rescue_queue_storage_pass(RescueKind::Callback, runtime, true, origin)
                    .await;
                let outcome = self.rescue_canonical_expired_callbacks().await;
                self.process_callback_rescues(outcome, false, None).await;
                backlog
            }
        }
    }

    /// Batched canonical callback-timeout rescue with the #388
    /// row-at-a-time fallback on unique-claim conflict. Exhausted attempts
    /// fail in place (`failed` rows live in `jobs_hot`); the rest move to
    /// `scheduled_jobs` as `retryable` with backoff, mirroring the view's
    /// state-routed UPDATE.
    async fn rescue_canonical_expired_callbacks(&self) -> Result<Vec<JobRow>, awa_model::AwaError> {
        let outcome = sqlx::query_as::<_, JobRow>(
            r#"
            WITH candidates AS (
                SELECT id, attempt, max_attempts FROM awa.jobs_hot
                WHERE state = 'waiting_external'
                  AND callback_timeout_at IS NOT NULL
                  AND callback_timeout_at < now()
                LIMIT 500
                FOR UPDATE SKIP LOCKED
            ),
            failed AS (
                UPDATE awa.jobs_hot
                SET state = 'failed',
                    finalized_at = now(),
                    callback_id = NULL,
                    callback_timeout_at = NULL,
                    callback_filter = NULL,
                    callback_on_complete = NULL,
                    callback_on_fail = NULL,
                    callback_transform = NULL,
                    errors = errors || jsonb_build_object(
                        'error', 'callback timed out',
                        'attempt', attempt,
                        'at', now()
                    )::jsonb
                WHERE id IN (SELECT id FROM candidates WHERE attempt >= max_attempts)
                RETURNING *
            ),
            deleted AS (
                DELETE FROM awa.jobs_hot
                WHERE id IN (SELECT id FROM candidates WHERE attempt < max_attempts)
                RETURNING *
            ),
            moved AS (
                INSERT INTO awa.scheduled_jobs (
                    id, kind, queue, args, state, priority, attempt, max_attempts,
                    run_at, heartbeat_at, deadline_at, attempted_at, finalized_at,
                    created_at, errors, metadata, tags, unique_key, unique_states,
                    callback_id, callback_timeout_at, callback_filter,
                    callback_on_complete, callback_on_fail, callback_transform,
                    run_lease, progress
                )
                SELECT
                    id, kind, queue, args, 'retryable', priority, attempt, max_attempts,
                    now() + awa.backoff_duration(attempt, max_attempts),
                    heartbeat_at, deadline_at, attempted_at, now(),
                    created_at,
                    errors || jsonb_build_object(
                        'error', 'callback timed out',
                        'attempt', attempt,
                        'at', now()
                    )::jsonb,
                    metadata, tags, unique_key, unique_states,
                    NULL, NULL, NULL, NULL, NULL, NULL,
                    run_lease, progress
                FROM deleted
                RETURNING *
            )
            SELECT * FROM failed
            UNION ALL
            SELECT * FROM moved
            "#,
        )
        .fetch_all(&self.pool)
        .await
        .map_err(awa_model::AwaError::Database);
        match outcome {
            Err(err) if is_unique_claim_conflict(&err) => {
                warn!(
                    error = %err,
                    "Batched callback-timeout rescue hit a unique-claim conflict; retrying row-at-a-time (#388)"
                );
                self.rescue_canonical_per_row(
                    "SELECT id FROM awa.jobs_hot \
                     WHERE state = 'waiting_external' \
                       AND callback_timeout_at IS NOT NULL \
                       AND callback_timeout_at < now() \
                     LIMIT 500",
                    CALLBACK_RESCUE_PER_ROW_SQL,
                    None,
                    "waiting_external",
                    CALLBACK_RESCUE_ELIGIBLE,
                    RESCUED_TIMED_OUT_DUPLICATE_ERROR,
                    "callback_timeout",
                )
                .await
            }
            other => other,
        }
    }

    /// One plane's callback-timeout rescue outcome; `signal_local` as in
    /// [`Self::process_heartbeat_rescues`]. `dlq_policy` is the policy
    /// the rescue applied, when the rescued rows' plane is queue storage;
    /// canonical rows have no DLQ.
    async fn process_callback_rescues(
        &self,
        outcome: Result<Vec<JobRow>, awa_model::AwaError>,
        signal_local: bool,
        dlq_policy: Option<&DlqPolicy>,
    ) {
        match outcome {
            Ok(rescued) if !rescued.is_empty() => {
                let (cancelled_duplicates, rescued): (Vec<_>, Vec<_>) = rescued
                    .into_iter()
                    .partition(|job| job.state == JobState::Cancelled);
                self.handle_duplicate_cancellations(
                    "callback_timeout",
                    &cancelled_duplicates,
                    signal_local,
                )
                .await;
                if rescued.is_empty() {
                    return;
                }
                self.metrics.maintenance_rescues.add(
                    rescued.len() as u64,
                    &[opentelemetry::KeyValue::new(
                        "awa.rescue.kind",
                        "callback_timeout",
                    )],
                );
                warn!(count = rescued.len(), "Rescued callback-timed-out jobs");
                for job in &rescued {
                    self.emit_rescued(job, crate::events::RescueReason::ExpiredCallback)
                        .await;
                }
                self.record_rescued_dlq_moves(&rescued, dlq_policy, "callback_timeout");
            }
            Err(err) => {
                branch_failed(&err);
                error!(error = %err, "Failed to rescue callback-timed-out jobs");
            }
            _ => {}
        }
    }

    /// Count rescued attempts that the queue-storage rescue dead-lettered.
    /// The store moves an exhausted attempt into the DLQ in the rescue
    /// transaction whenever the queue's policy enables it, so every `failed`
    /// row on a DLQ-enabled queue here is already in `dlq_entries`.
    /// `dlq_policy` is the policy that rescue applied, `None` for canonical rows:
    /// canonical rows have no DLQ (see [`Self::process_callback_rescues`]).
    fn record_rescued_dlq_moves(
        &self,
        rescued: &[JobRow],
        dlq_policy: Option<&DlqPolicy>,
        reason: &str,
    ) {
        let Some(dlq_policy) = dlq_policy else {
            return;
        };
        for job in rescued {
            if job.state == JobState::Failed && dlq_policy.enabled_for(&job.queue) {
                self.metrics.record_dlq_moved(&job.kind, &job.queue, reason);
            }
        }
    }

    /// Age priorities for jobs that have been waiting longer than `priority_aging_interval`.
    ///
    /// Decrements `priority` by 1 per pass for available jobs waiting longer than
    /// the aging interval (minimum priority 1). On the first age, stores the
    /// original priority in `metadata._awa_original_priority` so the API can
    /// report it accurately.
    #[tracing::instrument(skip(self), name = "maintenance.priority_aging")]
    async fn age_waiting_priorities(&self) {
        let aging_secs = self.priority_aging_interval.as_secs_f64();
        if aging_secs <= 0.0 {
            return;
        }
        if let Some(runtime) = self.storage.queue_storage() {
            debug!(
                schema = %runtime.store.schema(),
                "Queue storage uses claim-time priority aging; skipping physical reprioritization pass"
            );
            return;
        }

        match sqlx::query_scalar::<_, i64>(
            r#"
            WITH eligible AS (
                SELECT id FROM awa.jobs_hot
                WHERE state = 'available'
                  AND priority > 1
                  AND run_at <= now() - make_interval(secs => $1)
                LIMIT 1000
                FOR UPDATE SKIP LOCKED
            )
            UPDATE awa.jobs_hot
            SET priority = priority - 1,
                metadata = CASE
                    WHEN NOT (metadata ? '_awa_original_priority')
                    THEN metadata || jsonb_build_object('_awa_original_priority', priority)
                    ELSE metadata
                END
            FROM eligible
            WHERE awa.jobs_hot.id = eligible.id
            RETURNING awa.jobs_hot.id
            "#,
        )
        .bind(aging_secs)
        .fetch_all(&self.pool)
        .await
        {
            Ok(ids) if !ids.is_empty() => {
                debug!(count = ids.len(), "Aged job priorities");
            }
            Err(err) => {
                branch_failed(&err);
                error!(error = %err, "Failed to age job priorities");
            }
            _ => {}
        }
    }

    /// Row-at-a-time fallback for the canonical rescue sweeps (#388).
    ///
    /// The batched rescue UPDATEs abort wholesale when any single row's
    /// `running -> retryable` (or `waiting_external -> retryable`) transition
    /// re-enters its unique-claim state set while another job holds the
    /// claim — `awa.sync_job_unique_claims` raises `idx_awa_jobs_unique`.
    /// One poisoned row must not starve rescue for the whole cluster, so on
    /// that specific failure the sweep retries per row: rows that rescue
    /// cleanly are returned as usual; a row whose rescue conflicts is
    /// cancelled instead (the claim holder — the job that superseded it —
    /// wins), and a row that can't even be cancelled (its mask claims
    /// `cancelled` too) is skipped with a loud log so it never blocks the
    /// rest of the batch.
    #[allow(clippy::too_many_arguments)]
    async fn rescue_canonical_per_row(
        &self,
        candidates_sql: &str,
        per_row_sql: &str,
        staleness_ms: Option<i64>,
        from_state: &str,
        still_eligible: &'static str,
        duplicate_error: &str,
        rescue_kind: &'static str,
    ) -> Result<Vec<JobRow>, awa_model::AwaError> {
        let ids: Vec<i64> = {
            let query = sqlx::query_scalar(audited_sql(candidates_sql));
            let query = match staleness_ms {
                Some(ms) => query.bind(ms),
                None => query,
            };
            query
                .fetch_all(&self.pool)
                .await
                .map_err(awa_model::AwaError::Database)?
        };

        let mut rescued = Vec::new();
        for id in ids {
            let attempt = {
                let query = sqlx::query_as::<_, JobRow>(audited_sql(per_row_sql)).bind(id);
                let query = match staleness_ms {
                    Some(ms) => query.bind(ms),
                    None => query,
                };
                query
                    .fetch_optional(&self.pool)
                    .await
                    .map_err(awa_model::AwaError::Database)
            };
            match attempt {
                Ok(Some(row)) => rescued.push(row),
                // The row was completed/claimed/rescued by someone else
                // between candidate selection and the update.
                Ok(None) => {}
                Err(err) if is_unique_claim_conflict(&err) => {
                    let holder = self.unique_claim_holder(id).await;
                    warn!(
                        job_id = id,
                        claim_holder = ?holder,
                        rescue_kind,
                        "Rescue conflicts with a unique claim held by another job; \
                         cancelling the superseded job (#388)"
                    );
                    match self
                        .cancel_unique_conflicted_job(
                            id,
                            from_state,
                            still_eligible,
                            staleness_ms,
                            duplicate_error,
                        )
                        .await
                    {
                        Ok(Some(row)) => rescued.push(row),
                        Ok(None) => {}
                        Err(err) if is_unique_claim_conflict(&err) => {
                            error!(
                                job_id = id,
                                claim_holder = ?holder,
                                rescue_kind,
                                "Cannot rescue or cancel unique-conflicted job: its \
                                 unique_states mask claims 'cancelled' as well; skipping \
                                 so the sweep can proceed — resolve manually (see \
                                 docs/troubleshooting.md, #388)"
                            );
                        }
                        Err(err) => {
                            branch_failed(&err);
                            error!(job_id = id, error = %err, rescue_kind, "Failed to cancel unique-conflicted job");
                        }
                    }
                }
                Err(err) => {
                    branch_failed(&err);
                    error!(job_id = id, error = %err, rescue_kind, "Per-row rescue failed");
                }
            }
        }

        Ok(rescued)
    }

    /// Shared handling for rescue rows that were cancelled because a newer
    /// duplicate held their unique claim (either engine): metrics, local
    /// cancellation signal, and the same terminal lifecycle event a normal
    /// cancellation dispatches. `signal_local` as in
    /// [`Self::process_heartbeat_rescues`].
    async fn handle_duplicate_cancellations(
        &self,
        rescue_kind: &str,
        cancelled: &[JobRow],
        signal_local: bool,
    ) {
        if cancelled.is_empty() {
            return;
        }
        self.metrics.maintenance_rescues.add(
            cancelled.len() as u64,
            &[opentelemetry::KeyValue::new(
                "awa.rescue.kind",
                format!("{rescue_kind}_duplicate_cancelled"),
            )],
        );
        warn!(
            count = cancelled.len(),
            rescue_kind, "Cancelled unique-conflicted jobs superseded by a newer duplicate"
        );
        if signal_local {
            self.signal_cancellation(cancelled).await;
        }
        for job in cancelled {
            let handlers = self.lifecycle_handlers.clone();
            let kind = job.kind.clone();
            let reason = job
                .errors
                .as_ref()
                .and_then(|errors| errors.last())
                .and_then(|entry| entry.get("error"))
                .and_then(|value| value.as_str())
                .unwrap_or("rescued as duplicate: unique claim held by a newer job")
                .to_string();
            let event = crate::events::UntypedJobEvent::Cancelled {
                job: job.clone(),
                reason,
            };
            self.spawn_lifecycle_event(handlers, kind, event);
        }
    }

    /// The job id currently holding the unique claim for `job_id`'s key,
    /// for operator-legible conflict logs.
    async fn unique_claim_holder(&self, job_id: i64) -> Option<i64> {
        sqlx::query_scalar(
            r#"
            SELECT c.job_id
            FROM awa.jobs_hot AS j
            JOIN awa.job_unique_claims AS c ON c.unique_key = j.unique_key
            WHERE j.id = $1 AND c.job_id <> j.id
            "#,
        )
        .bind(job_id)
        .fetch_optional(&self.pool)
        .await
        .ok()
        .flatten()
    }

    /// Terminal fallback for a job whose rescue transition conflicts with a
    /// unique claim: the newer claim holder wins, this job is cancelled with
    /// an error entry naming why. `cancelled` is cleared from the row's mask
    /// so the cancellation claims nothing even when the mask names it, and
    /// the original mask is recorded in the error entry for a retry to
    /// restore; the row keeps its unique key.
    ///
    /// The failed rescue statement released its row lock, so the attempt can
    /// change before this runs: a worker can heartbeat again, or the job can
    /// be rescued and claimed anew. `still_eligible` is the rescue's own
    /// condition (`$4` is the staleness in milliseconds, when given), so an
    /// attempt that no longer meets it is left alone.
    async fn cancel_unique_conflicted_job(
        &self,
        job_id: i64,
        from_state: &str,
        still_eligible: &'static str,
        staleness_ms: Option<i64>,
        error_message: &str,
    ) -> Result<Option<JobRow>, awa_model::AwaError> {
        let query = sqlx::query_as::<_, JobRow>(audited_sql(format!(
            r#"
            UPDATE awa.jobs_hot
            SET state = 'cancelled',
                finalized_at = now(),
                heartbeat_at = NULL,
                deadline_at = NULL,
                callback_id = NULL,
                callback_timeout_at = NULL,
                callback_filter = NULL,
                callback_on_complete = NULL,
                callback_on_fail = NULL,
                callback_transform = NULL,
                errors = errors || jsonb_build_object(
                    'error', $3::text,
                    'attempt', attempt,
                    'at', now(),
                    'terminal', true,
                    'duplicate_unique_states', unique_states::text
                )::jsonb,
                unique_states = set_bit(unique_states, 6, 0)
            WHERE id = $1 AND state = $2::awa.job_state AND ({still_eligible})
            RETURNING *
            "#,
        )))
        .bind(job_id)
        .bind(from_state)
        .bind(error_message);
        let query = match staleness_ms {
            Some(ms) => query.bind(ms),
            None => query,
        };
        Ok(query.fetch_optional(&self.pool).await?)
    }

    /// Signal cancellation to any rescued jobs that are still running on this instance.
    async fn signal_cancellation(&self, rescued_jobs: &[JobRow]) {
        for job in rescued_jobs {
            if let Some(flag) = self.in_flight.get_cancel((job.id, job.run_lease)) {
                flag.store(true, Ordering::SeqCst);
                debug!(job_id = job.id, "Signalled cancellation for rescued job");
            }
        }
    }

    /// Emit a Rescued notification: dispatch the durable follow-up specs
    /// (best-effort, separate tx — see [`Self::dispatch_rescued_followups`])
    /// then fire the in-process hook detached so a slow observer does not
    /// gate the side-effect path or any work the caller does after this
    /// (e.g. the callback-rescue DLQ move in
    /// [`Self::rescue_expired_callbacks`]).
    async fn emit_rescued(&self, job: &JobRow, reason: crate::events::RescueReason) {
        self.dispatch_rescued_followups(job, reason).await;
        let handlers = self.lifecycle_handlers.clone();
        let kind = job.kind.clone();
        let event = crate::events::UntypedJobEvent::Rescued {
            job: job.clone(),
            reason,
        };
        self.spawn_lifecycle_event(handlers, kind, event);
    }

    /// Runs `kind`'s lifecycle hooks for `event` on a detached task, so a slow
    /// hook does not hold up maintenance. At most
    /// [`MAINTENANCE_LIFECYCLE_EVENT_CAPACITY`] such tasks are outstanding; an
    /// event beyond that is dropped rather than retaining its job until the
    /// hooks catch up.
    fn spawn_lifecycle_event(
        &self,
        handlers: Arc<HashMap<String, Vec<crate::events::BoxedUntypedEventHandler>>>,
        kind: String,
        event: crate::events::UntypedJobEvent,
    ) {
        if !handlers.contains_key(&kind) {
            return;
        }
        let Ok(permit) = self.lifecycle_event_capacity.clone().try_acquire_owned() else {
            let dropped = self
                .dropped_lifecycle_events
                .fetch_add(1, Ordering::Relaxed)
                + 1;
            if dropped % 1000 == 1 {
                warn!(
                    kind,
                    dropped,
                    capacity = MAINTENANCE_LIFECYCLE_EVENT_CAPACITY,
                    "Dropped a maintenance lifecycle event: earlier hooks have not returned"
                );
            }
            return;
        };
        tokio::spawn(async move {
            crate::executor::dispatch_lifecycle_event(&handlers, &kind, event).await;
            drop(permit);
        });
    }

    /// ADR-029 best-effort dispatch of `Rescued` follow-up specs.
    ///
    /// Like callback-resolution follow-ups, this runs in a *separate*
    /// transaction from the rescue UPDATE — the rescue UPDATE has already
    /// committed by the time we're here, so we can't be atomic without
    /// teaching every rescue path to take a `&mut tx`. If a spec INSERT
    /// fails it's logged; the rescue itself remains valid.
    async fn dispatch_rescued_followups(&self, job: &JobRow, reason: crate::events::RescueReason) {
        let Some(specs) = self
            .enqueue_specs
            .get(&crate::enqueue_specs::Outcome::Rescued)
            .and_then(|by_kind| by_kind.get(&job.kind))
            .cloned()
        else {
            return;
        };
        if specs.is_empty() {
            return;
        }
        let mut tx = match self.pool.begin_read_committed().await {
            Ok(tx) => tx,
            Err(err) => {
                branch_failed(&err);
                error!(
                    job_id = job.id,
                    kind = %job.kind,
                    rescue_reason = reason.as_str(),
                    error = %err,
                    "Rescued follow-up dispatch: failed to begin transaction"
                );
                return;
            }
        };
        let outcome_ctx = crate::enqueue_specs::OutcomeContext::Rescued { reason };
        let result =
            crate::enqueue_specs::dispatch_specs_in_tx(&mut tx, job, &specs, Some(&outcome_ctx))
                .await;
        match result {
            Ok(()) => {
                if let Err(err) = tx.commit().await {
                    branch_failed(&err);
                    error!(
                        job_id = job.id,
                        kind = %job.kind,
                        rescue_reason = reason.as_str(),
                        error = %err,
                        "Rescued follow-up dispatch: commit failed"
                    );
                }
            }
            Err(err) => {
                branch_failed(&err);
                error!(
                    job_id = job.id,
                    kind = %job.kind,
                    rescue_reason = reason.as_str(),
                    error = %err,
                    "Rescued follow-up dispatch: spec INSERT failed; rolling back"
                );
                let _ = tx.rollback().await;
            }
        }
    }

    /// Promote scheduled jobs that are now due.
    #[tracing::instrument(skip(self, promoters), name = "maintenance.promote")]
    async fn promote_scheduled(&self, promoters: &LeaderPromoters) {
        // Lane waiters commit cancellations between ticks, so deliver them
        // whether or not anything is due now.
        self.deliver_promotion_cancellations(promoters).await;
        // Skip the full pass when nothing is due. A row that becomes due or
        // visible after the probe is promoted on the next tick. A failed
        // probe runs the full pass.
        let probe_started = Instant::now();
        match sqlx::query_scalar::<_, bool>(audited_sql(promoters.due_probe_sql()))
            .fetch_one(&self.pool)
            .await
        {
            Ok(false) => {
                let elapsed = probe_started.elapsed();
                for state in [JobState::Scheduled, JobState::Retryable] {
                    self.metrics
                        .record_promotion_batch(state.as_str(), 0, elapsed);
                }
                return;
            }
            Ok(true) => {}
            Err(err) => {
                debug!(error = %err, "Promotion due probe failed; running the full pass");
            }
        }
        if let Err(err) = self
            .promote_due_state(JobState::Scheduled, "scheduled jobs", promoters)
            .await
        {
            branch_failed(&err);
            error!(error = %err, "Failed to promote scheduled jobs");
        }
        if let Err(err) = self
            .promote_due_state(
                JobState::Retryable,
                "retryable jobs (backoff elapsed)",
                promoters,
            )
            .await
        {
            branch_failed(&err);
            error!(error = %err, "Failed to promote retryable jobs");
        }
        self.deliver_promotion_cancellations(promoters).await;
    }

    /// Emits the `Cancelled` event and rescue metric for every row a
    /// queue-storage promoter, by a tick or a lane waiter, cancelled as a
    /// duplicate since the last delivery.
    async fn deliver_promotion_cancellations(&self, promoters: &LeaderPromoters) {
        for promoter in [&promoters.primary, &promoters.standby]
            .into_iter()
            .flatten()
        {
            self.handle_duplicate_cancellations("promotion", &promoter.take_cancelled(), false)
                .await;
        }
    }

    async fn promote_due_state(
        &self,
        state: JobState,
        label: &'static str,
        promoters: &LeaderPromoters,
    ) -> Result<(), AwaError> {
        let canonical_state = match state {
            JobState::Scheduled => "scheduled",
            JobState::Retryable => "retryable",
            other => {
                return Err(AwaError::Validation(format!(
                    "unsupported promote state: {other:?}"
                )));
            }
        };
        let mut promoted_total = 0usize;
        let mut notified_queues = HashSet::new();

        match &self.storage {
            RuntimeStorage::Canonical => {
                promoted_total += self
                    .promote_canonical_due(canonical_state, &mut notified_queues)
                    .await?;

                // #456 mirror: a canonical-resolved (pre-flip) leader must
                // promote the queue-storage deferred backlog once routing has
                // flipped — re-scheduled canonical jobs migrate there, and
                // post-flip runtimes that would promote them may not hold
                // leadership. The active-schema guard keeps this a no-op until
                // the flip.
                if let (Some(runtime), Some(promoter)) =
                    (&self.standby_queue_storage, &promoters.standby)
                {
                    let active_schema: Option<String> =
                        sqlx::query_scalar("SELECT awa.active_queue_storage_schema()")
                            .fetch_one(&self.pool)
                            .await
                            .map_err(AwaError::Database)?;
                    if active_schema.as_deref() == Some(runtime.store.schema()) {
                        promoted_total += promoter.promote_due(state, &self.cancel).await?;
                    }
                }
            }
            RuntimeStorage::QueueStorage(_) => {
                if let Some(promoter) = &promoters.primary {
                    promoted_total += promoter.promote_due(state, &self.cancel).await?;
                }

                // #456: while a storage transition drains, due jobs can still
                // sit in the canonical deferred backlog. Drain-only runtimes
                // execute canonical work but stop leading maintenance once a
                // post-flip runtime wins the election, so a queue-storage
                // leader must promote the canonical plane too. This is a
                // cheap no-op once the canonical tables are empty (every
                // finalized or fresh install).
                promoted_total += self
                    .promote_canonical_due(canonical_state, &mut notified_queues)
                    .await?;
            }
        }

        if promoted_total > 0 {
            debug!(
                count = promoted_total,
                queues = notified_queues.len(),
                state = canonical_state,
                "Promoted {label}"
            );
        }

        Ok(())
    }

    /// Promote due canonical `scheduled_jobs` rows in batches until one comes
    /// back short.
    async fn promote_canonical_due(
        &self,
        state: &'static str,
        notified_queues: &mut HashSet<String>,
    ) -> Result<usize, AwaError> {
        let mut promoted_total = 0usize;
        for _ in 0..PROMOTE_MAX_BATCHES_PER_TICK {
            if self.cancel.is_cancelled() {
                break;
            }
            let batch_started = Instant::now();
            let batch = match self.promote_due_batch(state).await {
                Err(err) if is_unique_violation(&err) => {
                    warn!(
                        error = %err,
                        state,
                        "Batched promotion hit a unique-claim conflict; promoting row by row"
                    );
                    self.promote_canonical_per_row(state)
                        .await
                        .map(|(promoted, queues, cancelled)| (promoted, queues, Some(cancelled)))
                }
                Err(err) => Err(AwaError::Database(err)),
                Ok((promoted, queues)) => Ok((promoted, queues, None)),
            };
            let (promoted, queues, cancelled) = match batch {
                Ok(batch) => batch,
                Err(err) => {
                    self.metrics.record_promotion_batch_failure(
                        state,
                        batch_started.elapsed(),
                        err.error_type(),
                    );
                    return Err(err);
                }
            };
            let cancelled = match cancelled {
                Some(cancelled) => {
                    self.handle_duplicate_cancellations("promotion", &cancelled, false)
                        .await;
                    cancelled.len()
                }
                None => 0,
            };
            promoted_total += promoted;
            notified_queues.extend(queues);
            if promoted + cancelled < PROMOTE_BATCH_SIZE as usize {
                break;
            }
        }
        Ok(promoted_total)
    }

    /// SQL template for promotion. The state literal is injected directly
    /// (not as a parameter) so the planner can match the partial index on
    /// `(run_at, id) WHERE state = '<state>'`. With a parameter, the planner
    /// cannot prove the partial index applies and falls back to a full
    /// bitmap scan on multi-million-row tables.
    fn promote_sql(state: &'static str) -> String {
        Self::promote_rows_sql(&format!(
            r#"
                    SELECT id
                    FROM awa.scheduled_jobs
                    WHERE state = '{state}'::awa.job_state
                      AND run_at <= now()
                    ORDER BY run_at ASC, id ASC
                    LIMIT $1
                    FOR UPDATE SKIP LOCKED
            "#
        ))
    }

    /// Promotion of the one due `state` row whose id is `$1`.
    fn promote_one_sql(state: &'static str) -> String {
        Self::promote_rows_sql(&format!(
            r#"
                    SELECT id
                    FROM awa.scheduled_jobs
                    WHERE id = $1
                      AND state = '{state}'::awa.job_state
                      AND run_at <= now()
                    FOR UPDATE SKIP LOCKED
            "#
        ))
    }

    fn promote_rows_sql(selection: &str) -> String {
        format!(
            r#"
            WITH due AS (
                DELETE FROM awa.scheduled_jobs
                WHERE id IN ({selection})
                RETURNING *
            ),
            promoted AS (
                INSERT INTO awa.jobs_hot (
                    id, kind, queue, args, state, priority, attempt, max_attempts,
                    run_at, heartbeat_at, deadline_at, attempted_at, finalized_at,
                    created_at, errors, metadata, tags, unique_key, unique_states,
                    callback_id, callback_timeout_at, callback_filter, callback_on_complete,
                    callback_on_fail, callback_transform, run_lease, progress
                )
                SELECT
                    id,
                    kind,
                    queue,
                    args,
                    'available'::awa.job_state,
                    priority,
                    attempt,
                    max_attempts,
                    now(),
                    NULL,
                    NULL,
                    attempted_at,
                    finalized_at,
                    created_at,
                    errors,
                    metadata,
                    tags,
                    unique_key,
                    unique_states,
                    NULL,
                    NULL,
                    NULL,
                    NULL,
                    NULL,
                    NULL,
                    run_lease,
                    progress
                FROM due
                RETURNING queue
            )
            SELECT queue FROM promoted
            "#
        )
    }

    /// Cancels the due `state` row `$1` as a duplicate, writing `$2` to its
    /// errors. The cancelled row keeps its unique key with `cancelled`
    /// cleared from its mask and the original mask recorded in its error
    /// entry, so it never holds the key and a later retry restores the mask
    /// and re-checks ownership.
    fn cancel_promoted_duplicate_sql(state: &'static str) -> String {
        format!(
            r#"
            WITH due AS (
                DELETE FROM awa.scheduled_jobs
                WHERE id = $1
                  AND state = '{state}'::awa.job_state
                  AND run_at <= now()
                RETURNING *
            )
            INSERT INTO awa.jobs_hot (
                id, kind, queue, args, state, priority, attempt, max_attempts,
                run_at, heartbeat_at, deadline_at, attempted_at, finalized_at,
                created_at, errors, metadata, tags, unique_key, unique_states,
                callback_id, callback_timeout_at, callback_filter, callback_on_complete,
                callback_on_fail, callback_transform, run_lease, progress
            )
            SELECT
                id,
                kind,
                queue,
                args,
                'cancelled'::awa.job_state,
                priority,
                attempt,
                max_attempts,
                run_at,
                NULL,
                NULL,
                attempted_at,
                now(),
                created_at,
                errors || jsonb_build_object(
                    'error', $2::text,
                    'attempt', attempt,
                    'at', now(),
                    'terminal', true,
                    'duplicate_unique_states', unique_states::text
                )::jsonb,
                metadata,
                tags,
                unique_key,
                set_bit(unique_states, 6, 0),
                NULL,
                NULL,
                NULL,
                NULL,
                NULL,
                NULL,
                run_lease,
                progress
            FROM due
            RETURNING *
            "#
        )
    }

    /// Promote one batch of due `state` rows a statement per row, cancelling
    /// each row whose promotion conflicts with a unique key another job
    /// holds. Returns the rows promoted, their queues and the cancelled rows.
    /// Like the batched selection, it passes over rows another transaction
    /// holds, so a locked prefix cannot fill the batch; its row locks end
    /// with the selecting statement.
    async fn promote_canonical_per_row(
        &self,
        state: &'static str,
    ) -> Result<(usize, HashSet<String>, Vec<JobRow>), AwaError> {
        let ids: Vec<i64> = sqlx::query_scalar(audited_sql(format!(
            r#"
            SELECT id
            FROM awa.scheduled_jobs
            WHERE state = '{state}'::awa.job_state
              AND run_at <= now()
            ORDER BY run_at ASC, id ASC
            LIMIT $1
            FOR UPDATE SKIP LOCKED
            "#
        )))
        .bind(PROMOTE_BATCH_SIZE)
        .fetch_all(&self.pool)
        .await?;

        let mut promoted = 0usize;
        let mut queues = HashSet::new();
        let mut cancelled = Vec::new();
        for id in ids {
            match self.promote_or_cancel_one(state, id).await {
                Ok(PerRowPromotion::Promoted(queue)) => {
                    promoted += 1;
                    queues.insert(queue);
                }
                Ok(PerRowPromotion::Cancelled(row)) => cancelled.push(*row),
                Ok(PerRowPromotion::Skipped) => {}
                Err(err) => {
                    error!(job_id = id, error = %err, state, "Per-row promotion failed");
                }
            }
        }
        Ok((promoted, queues, cancelled))
    }

    /// Promotes due `state` row `id`, or cancels it when its own unique key
    /// is held by another job. One transaction locks the due row first and
    /// keeps the lock until the promotion or cancellation commits, so a
    /// concurrent change to the row (a postponed `run_at`, a cancel) either
    /// lands before the lock, and the row is skipped, or waits and then finds
    /// the row gone. The promotion runs in a savepoint so a conflict leaves
    /// the lock in place for the cancellation.
    async fn promote_or_cancel_one(
        &self,
        state: &'static str,
        id: i64,
    ) -> Result<PerRowPromotion, sqlx::Error> {
        let mut tx = self.pool.begin_read_committed().await?;
        let unique_key: Option<Option<Vec<u8>>> = sqlx::query_scalar(audited_sql(format!(
            r#"
            SELECT unique_key
            FROM awa.scheduled_jobs
            WHERE id = $1
              AND state = '{state}'::awa.job_state
              AND run_at <= now()
            FOR UPDATE SKIP LOCKED
            "#
        )))
        .bind(id)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(unique_key) = unique_key else {
            return Ok(PerRowPromotion::Skipped);
        };

        let mut savepoint = sqlx::Connection::begin(&mut *tx).await?;
        let conflict =
            match sqlx::query_scalar::<_, String>(audited_sql(Self::promote_one_sql(state)))
                .bind(id)
                .fetch_optional(&mut *savepoint)
                .await
            {
                Ok(queue) => {
                    savepoint.commit().await?;
                    tx.commit().await?;
                    return Ok(queue.map_or(PerRowPromotion::Skipped, PerRowPromotion::Promoted));
                }
                Err(err) if is_unique_violation(&err) => err,
                Err(err) => return Err(err),
            };
        savepoint.rollback().await?;
        #[cfg(test)]
        tests::per_row_conflict_hook(id).await;

        // Cancel only when the conflict is this job's own unique claim: the
        // claim index reported it and another job holds the row's key.
        let constraint = match &conflict {
            sqlx::Error::Database(db_err) => db_err.constraint().map(str::to_owned),
            _ => None,
        };
        let holder: Option<i64> = match unique_key {
            Some(key) if constraint.as_deref() == Some("idx_awa_jobs_unique") => {
                sqlx::query_scalar(
                    "SELECT job_id FROM awa.job_unique_claims WHERE unique_key = $1 AND job_id <> $2",
                )
                .bind(key)
                .bind(id)
                .fetch_optional(&mut *tx)
                .await?
            }
            _ => None,
        };
        let Some(holder) = holder else {
            return Err(conflict);
        };
        warn!(
            job_id = id,
            claim_holder = holder,
            state,
            "Promotion conflicts with a unique claim held by another job; cancelling the duplicate"
        );
        let row =
            sqlx::query_as::<_, JobRow>(audited_sql(Self::cancel_promoted_duplicate_sql(state)))
                .bind(id)
                .bind(PROMOTED_DUPLICATE_ERROR)
                .fetch_optional(&mut *tx)
                .await?;
        tx.commit().await?;
        Ok(row.map_or(PerRowPromotion::Skipped, |row| {
            PerRowPromotion::Cancelled(Box::new(row))
        }))
    }

    async fn promote_due_batch(
        &self,
        state: &'static str,
    ) -> Result<(usize, HashSet<String>), sqlx::Error> {
        let mut tx = self.pool.begin_read_committed().await?;
        let promote_start = std::time::Instant::now();
        let sql = Self::promote_sql(state);
        let promoted_rows: Vec<(String,)> = sqlx::query_as(audited_sql(sql))
            .bind(PROMOTE_BATCH_SIZE)
            .fetch_all(&mut *tx)
            .await?;

        let promoted = promoted_rows.len();
        self.metrics
            .record_promotion_batch(state, promoted as u64, promote_start.elapsed());
        if promoted == 0 {
            tx.commit().await?;
            return Ok((0, HashSet::new()));
        }

        let queues: HashSet<String> = promoted_rows.into_iter().map(|(queue,)| queue).collect();

        tx.commit().await?;
        Ok((promoted, queues))
    }

    /// Rotates `ring` through its idle gate, running the gate's probe on
    /// [`Self::idle_check_conn`]. A failed call closes that connection, and
    /// the next call opens a fresh one.
    async fn gated_rotate(
        &self,
        pool: &PgPool,
        runtime: &QueueStorageRuntime,
        ring: GatedRing,
    ) -> Result<RotateOutcome, AwaError> {
        let mut conn = self.take_idle_check_conn(pool).await?;
        let store = &runtime.store;
        let cadence = runtime.rotation_cadence;
        let outcome = match ring {
            GatedRing::Queue => store.rotate_with_cadence_on(&mut conn, pool, cadence).await,
            GatedRing::Lease => {
                store
                    .rotate_leases_with_cadence_on(&mut conn, pool, cadence)
                    .await
            }
            GatedRing::Claim => {
                store
                    .rotate_claims_with_cadence_on(&mut conn, pool, cadence)
                    .await
            }
        };
        let surplus = if outcome.is_ok() {
            let mut slot = self
                .idle_check_conn
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if slot.is_none() {
                *slot = Some(conn);
                None
            } else {
                Some(conn)
            }
        } else {
            Some(conn)
        };
        if let Some(conn) = surplus {
            close_idle_check_conn(conn).await;
        }
        outcome
    }

    async fn take_idle_check_conn(&self, pool: &PgPool) -> Result<sqlx::PgConnection, AwaError> {
        let held = self
            .idle_check_conn
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        if let Some(conn) = held {
            return Ok(conn);
        }
        // Detached, the connection never returns to the pool and does not count
        // against the pool's size, and the pool may open a replacement.
        let mut conn = pool.acquire().await?.detach();
        if let Err(err) = sqlx::query("SELECT set_config('application_name', $1, false)")
            .bind(IDLE_CHECK_APPLICATION_NAME)
            .execute(&mut conn)
            .await
        {
            close_idle_check_conn(conn).await;
            return Err(err.into());
        }
        Ok(conn)
    }

    async fn release_idle_check_conn(&self) {
        let held = self
            .idle_check_conn
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        if let Some(conn) = held {
            close_idle_check_conn(conn).await;
        }
    }

    async fn rotate_queue_storage_queue(
        &self,
        pool: &PgPool,
        prune_tracker: &PruneBackoffTracker,
    ) -> bool {
        let Some(runtime) = self.storage.queue_storage() else {
            return false;
        };

        let ring_full;
        let idle;
        let resting_cursor = match self.gated_rotate(pool, runtime, GatedRing::Queue).await {
            Ok(outcome) => {
                self.metrics.record_rotate_outcome("queue", &outcome);
                ring_full = matches!(outcome, RotateOutcome::SkippedBusy { .. });
                idle = matches!(outcome, RotateOutcome::SkippedIdle { .. });
                let resting_cursor = resting_ring_cursor(&outcome);
                match outcome {
                    RotateOutcome::Rotated { slot, generation } => {
                        debug!(slot, generation, "Rotated queue storage queue segment");
                    }
                    RotateOutcome::SkippedBusy { slot, busy } => {
                        debug!(
                            slot,
                            ready_rows = busy.queue_ready,
                            claim_attempt_batches = busy.queue_claim_attempt_batches,
                            done_rows = busy.queue_done,
                            ready_segments = busy.queue_ready_segments,
                            receipt_completion_batches = busy.queue_receipt_completion_batches,
                            receipt_completion_tombstones =
                                busy.queue_receipt_completion_tombstones,
                            "Skipped busy queue storage queue segment",
                        );
                    }
                    RotateOutcome::SkippedIdle { slot, generation } => {
                        debug!(slot, generation, "Skipped idle queue storage queue segment");
                    }
                    RotateOutcome::SkippedFilling { slot, generation } => {
                        debug!(
                            slot,
                            generation, "Queue storage queue segment still filling"
                        );
                    }
                }
                resting_cursor
            }
            Err(err) => {
                self.control.record_reclamation_error(&err);
                branch_failed(&err);
                error!(error = %err, "Failed to rotate queue storage queue segments");
                return false;
            }
        };

        if resting_ring_at_genesis(resting_cursor) {
            return idle;
        }
        if let Some((slot, generation)) = resting_cursor.and_then(|(slot, generation)| {
            prune_tracker.already_pruned_for_cursor(
                PRUNE_BRANCH_QUEUE,
                slot,
                generation,
                runtime.store.queue_slot_count(),
            )
        }) {
            self.metrics.record_prune_already_pruned("queue");
            debug!(
                slot,
                generation, "Queue storage queue segment already pruned"
            );
            return idle;
        }

        if prune_tracker.should_skip(PRUNE_BRANCH_QUEUE) {
            debug!(branch = PRUNE_BRANCH_QUEUE, "Prune backed off this tick");
            self.metrics.record_prune_backed_off("queue");
            let refresh_due = self
                .queue_ring_pin
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .refresh_due(Instant::now());
            if refresh_due {
                self.observe_queue_ring_pin(pool, runtime, prune_tracker, ring_full)
                    .await;
            }
            return idle;
        }

        if !self.control.allowed() {
            return idle;
        }
        match runtime
            .store
            .prune_oldest(pool, self.failed_retention)
            .await
        {
            Ok(outcome) => {
                self.metrics.record_prune_outcome("queue", &outcome);
                prune_tracker.record_outcome(PRUNE_BRANCH_QUEUE, &outcome);
                if ring_full
                    && matches!(
                        outcome,
                        PruneOutcome::SkippedActive {
                            reason: SkipReason::QueueActiveLeases
                                | SkipReason::QueueUnclosedClaimRefs,
                            ..
                        }
                    )
                {
                    self.park_long_attempts(pool, runtime, prune_tracker, PRUNE_BRANCH_QUEUE)
                        .await;
                }
                match outcome {
                    // Active leases are checked before pending ready rows, so
                    // that outcome needs the same read.
                    PruneOutcome::SkippedActive {
                        reason: SkipReason::QueuePendingReady | SkipReason::QueueActiveLeases,
                        ..
                    } => {
                        self.observe_queue_ring_pin(pool, runtime, prune_tracker, ring_full)
                            .await
                    }
                    PruneOutcome::Blocked { .. } => {}
                    _ => self.clear_queue_ring_pin(Instant::now()),
                }
                match outcome {
                    PruneOutcome::Noop => {}
                    PruneOutcome::Pruned {
                        slot,
                        generation,
                        carried_failed_rows,
                        durations,
                    } => {
                        debug!(
                            slot,
                            generation,
                            carried_failed_rows,
                            lock_ms = durations.lock.as_secs_f64() * 1000.0,
                            truncate_ms = durations.truncate.as_secs_f64() * 1000.0,
                            commit_ms = durations.commit.as_secs_f64() * 1000.0,
                            "Pruned queue storage queue segment"
                        );
                    }
                    PruneOutcome::Blocked { slot } => {
                        debug!(slot, "Queue storage queue segment prune blocked");
                    }
                    PruneOutcome::SkippedActive {
                        slot,
                        reason,
                        count,
                    } => {
                        debug!(
                            slot,
                            reason = reason.as_str(),
                            count,
                            "Queue storage queue segment still active",
                        );
                    }
                }
            }
            Err(err) => {
                self.metrics.record_prune_error("queue");
                self.control.record_reclamation_error(&err);
                branch_failed(&err);
                error!(error = %err, "Failed to prune queue storage queue segments");
            }
        }
        idle
    }

    /// Reports the lanes with pending ready rows in the oldest sealed queue
    /// ring slot as `awa.maintenance.prune.pinned_ready_age` and a
    /// rate-limited warning, after moving the claim cursors of those whose
    /// head rows are spent (tombstoned or already claimed) over the spent
    /// rows. When that releases a lane from the slot, or the slot itself, it
    /// logs the release and clears queue prune's backoff so prune retries on
    /// the next tick.
    async fn observe_queue_ring_pin(
        &self,
        pool: &PgPool,
        runtime: &QueueStorageRuntime,
        prune_tracker: &PruneBackoffTracker,
        ring_full: bool,
    ) {
        let read_at = Instant::now();
        let pin = match runtime.store.queue_ring_pin(pool).await {
            Ok(Some(pin)) => pin,
            Ok(None) => {
                self.clear_queue_ring_pin(read_at);
                return;
            }
            Err(err) => {
                debug!(error = %err, "Failed to read the lanes pinning the queue ring");
                return;
            }
        };
        let (pin, released, advance_pending) =
            self.release_spent_pinning_lanes(pool, runtime, pin).await;
        if released {
            prune_tracker.reset(PRUNE_BRANCH_QUEUE);
        }
        let Some(pin) = pin else {
            self.clear_queue_ring_pin(read_at);
            return;
        };
        let pin = if self
            .park_pinning_lanes(pool, runtime, &pin, ring_full)
            .await
        {
            prune_tracker.reset(PRUNE_BRANCH_QUEUE);
            // A lane whose rows were moved no longer pins the slot.
            match runtime.store.queue_ring_pin(pool).await {
                Ok(Some(pin)) => pin,
                Ok(None) => {
                    self.clear_queue_ring_pin(read_at);
                    return;
                }
                Err(err) => {
                    debug!(error = %err, "Failed to read the queue ring's pin after parking lanes");
                    return;
                }
            }
        } else {
            pin
        };
        let causes = self.ring_pin_watch.publish(
            crate::ring_pin::read_pin(&runtime.store, pool, &pin).await,
            read_at,
        );
        let pinning: Vec<(ReadyLaneKey, Duration)> = pin
            .lanes
            .iter()
            .map(|lane| {
                (
                    (lane.queue.clone(), lane.priority, lane.enqueue_shard),
                    lane.head_age,
                )
            })
            .collect();
        let warn = {
            let mut report = self
                .queue_ring_pin
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let warn = report.observe(&pinning, &self.metrics, Instant::now());
            report.advance_pending = advance_pending;
            warn
        };
        if warn {
            let oldest = &pin.lanes[0];
            let cause = causes
                .get(&(oldest.queue.clone(), oldest.priority, oldest.enqueue_shard))
                .copied()
                .unwrap_or(crate::ring_pin::PinCause::Unknown);
            warn!(
                cause = %cause.as_str(),
                slot = pin.slot,
                queue = %oldest.queue,
                priority = oldest.priority,
                enqueue_shard = oldest.enqueue_shard,
                oldest_ready_age_secs = oldest.head_age.as_secs(),
                pinning_lanes = pin.lanes.len(),
                "Queue ring prune is pinned by unclaimed ready rows; queue-storage partitions are not reclaimed until this lane is claimed",
            );
        }
    }

    /// While the queue ring is full, moves the pinning lanes nobody is claiming
    /// into the parked slot, and the others too once little of the slot is left
    /// to claim. Runs for one pin read's budget. Returns whether to prune again
    /// on the next tick: rows moved, or a lane could not be locked.
    async fn park_pinning_lanes(
        &self,
        pool: &PgPool,
        runtime: &QueueStorageRuntime,
        pin: &QueueRingPin,
        ring_full: bool,
    ) -> bool {
        if !self.control.allowed() {
            return false;
        }
        let store = &runtime.store;
        match store.parked_slots(pool).await {
            Ok(Some(parked)) if parked.enabled => {}
            Ok(_) => return false,
            Err(err) => {
                debug!(error = %err, "Failed to read the queue ring's parked slots");
                return false;
            }
        }
        let cursors = match store.lane_claim_cursors(pool, &pin.lanes).await {
            Ok(cursors) => cursors,
            Err(err) => {
                debug!(error = %err, "Failed to read the claim cursors of lanes pinning the queue ring");
                return false;
            }
        };
        let park_after = queue_ring_park_after(runtime);
        let now = Instant::now();
        let (stalled, slot_due) = {
            let mut stalls = self
                .lane_stalls
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let stalled: Vec<bool> = pin
                .lanes
                .iter()
                .zip(cursors)
                .map(|(lane, cursor)| {
                    let key = (lane.queue.clone(), lane.priority, lane.enqueue_shard);
                    cursor.is_some_and(|cursor| stalls.observe(key, cursor, now) >= park_after)
                })
                .collect();
            let blocked = stalls.observe_blocked((pin.slot, pin.generation), ring_full, now);
            let Some(blocked) = blocked else {
                return false;
            };
            (stalled, blocked >= park_after)
        };
        let mostly_spent = slot_due
            && match store.queue_slot_usage(pool, pin.slot).await {
                Ok(usage) => {
                    usage.positions - usage.pending >= usage.pending * QUEUE_RING_PARK_SPENT_RATIO
                }
                Err(err) => {
                    debug!(error = %err, "Failed to read how much of the pinned queue ring slot is spent");
                    false
                }
            };

        let started = Instant::now();
        let budget = queue_ring_pin_advance_budget(runtime);
        let mut retry = false;
        for (lane, _) in pin
            .lanes
            .iter()
            .zip(stalled)
            .filter(|(_, stalled)| *stalled || mostly_spent)
        {
            let mut parked_rows = 0;
            loop {
                match store
                    .park_lane(
                        pool,
                        &lane.queue,
                        lane.priority,
                        lane.enqueue_shard,
                        pin.slot,
                    )
                    .await
                {
                    Ok(LaneParkOutcome::Moved { rows, more }) => {
                        retry = true;
                        parked_rows += rows;
                        if !more || started.elapsed() >= budget {
                            break;
                        }
                    }
                    Ok(LaneParkOutcome::Blocked) => {
                        retry = true;
                        break;
                    }
                    Ok(_) => break,
                    Err(err) => {
                        self.control.record_reclamation_error(&err);
                        branch_failed(&err);
                        warn!(
                            slot = pin.slot,
                            queue = %lane.queue,
                            priority = lane.priority,
                            enqueue_shard = lane.enqueue_shard,
                            error = %err,
                            "Failed to park a lane pinning the queue ring",
                        );
                        break;
                    }
                }
            }
            if parked_rows > 0 {
                self.metrics.record_queue_ring_parked_rows(
                    &lane.queue,
                    lane.priority,
                    lane.enqueue_shard,
                    parked_rows,
                );
                info!(
                    slot = pin.slot,
                    queue = %lane.queue,
                    priority = lane.priority,
                    enqueue_shard = lane.enqueue_shard,
                    rows = parked_rows,
                    "Parked unclaimed ready rows so that the queue ring can reclaim their slot; they are still claimed in order",
                );
            }
            if started.elapsed() >= budget {
                break;
            }
        }
        retry
    }

    /// Moves attempts that have run or waited for at least
    /// [`QUEUE_RING_PARK_AFTER`] out of the rings, for [`PARK_ATTEMPTS_BUDGET`].
    /// Called when an open attempt keeps the full ring of `branch` from
    /// reclaiming its oldest slot. Prune then tries again on the next tick if
    /// any moved, and otherwise soon enough to move them once they are old
    /// enough.
    async fn park_long_attempts(
        &self,
        pool: &PgPool,
        runtime: &QueueStorageRuntime,
        prune_tracker: &PruneBackoffTracker,
        branch: &'static str,
    ) {
        match runtime.store.parked_slots(pool).await {
            Ok(Some(parked)) if parked.enabled => {}
            Ok(_) => return,
            Err(err) => {
                debug!(error = %err, "Failed to read the queue ring's parked slots");
                return;
            }
        }
        let attempts = match runtime
            .store
            .long_attempts_in_rings(pool, queue_ring_park_after(runtime), PARK_ATTEMPTS_SEARCH)
            .await
        {
            Ok(attempts) => attempts,
            Err(err) => {
                self.control.record_reclamation_error(&err);
                branch_failed(&err);
                warn!(error = %err, "Failed to look for long-running attempts");
                Vec::new()
            }
        };
        // Counted from here: on a busy database the search alone can outlast the
        // budget, and only one batch would move.
        let started = Instant::now();
        let mut parked = 0;
        for (index, batch) in attempts.chunks(PARK_ATTEMPT_BATCH).enumerate() {
            if self.cancel.is_cancelled()
                || !self.control.allowed()
                || (index > 0 && started.elapsed() >= PARK_ATTEMPTS_BUDGET)
            {
                break;
            }
            match runtime.store.park_attempts_found(pool, batch).await {
                Ok(AttemptParkOutcome::Parked { attempts, .. }) => parked += attempts,
                // The ones behind may be free to move.
                Ok(_) => {}
                Err(err) => {
                    self.control.record_reclamation_error(&err);
                    branch_failed(&err);
                    warn!(error = %err, "Failed to park long-running attempts");
                    break;
                }
            }
        }
        if parked == 0 {
            prune_tracker.retry_within(branch, PARK_ATTEMPTS_RETRY);
            return;
        }
        prune_tracker.reset(branch);
        self.metrics.record_parked_attempts(parked as u64);
        info!(
            attempts = parked,
            "Parked long-running attempts so that the storage rings can reclaim their slots; the attempts go on running",
        );
    }

    /// Starts holding back new long reads for a prune that keeps being blocked,
    /// and waits for those in progress. Overlapping admin reads can keep every
    /// partition locked for as long as dashboards are open, and prune's own
    /// bounded lock requests can't wait them out without stalling claims. A
    /// ring that stays blocked stops rotating, and all work then lands in one
    /// ever larger slot, which makes those reads, and claims, slower still.
    fn hold_long_reads(&self) -> Option<(PgPool, GateWait<'_>)> {
        let runtime = self.storage.queue_storage()?;
        if !self.control.allowed() {
            return None;
        }
        let pool = self
            .pool
            .options()
            .clone()
            .min_connections(0)
            .max_connections(GATED_PRUNE_CONNECTIONS)
            .connect_lazy_with((*self.pool.connect_options()).clone());
        let ring_pool = pool.clone();
        let wait: GateWait<'_> = Box::pin(async move {
            match runtime
                .store
                .hold_long_reads(&pool, GATED_PRUNE_READ_WAIT)
                .await
            {
                Ok(Some(gate)) => Some(GatedPass { gate, pool }),
                Ok(None) => {
                    warn!(
                        waited_secs = GATED_PRUNE_READ_WAIT.as_secs(),
                        "Admin reads outlasted the wait for a gated ring prune"
                    );
                    None
                }
                Err(err) => {
                    warn!(error = %err, "Failed to hold back admin reads for ring prune");
                    None
                }
            }
        });
        Some((ring_pool, wait))
    }

    /// Turns the rings, and empties the parked slots, while `gate` holds back
    /// long reads, until no ring has more to reclaim or
    /// [`GATED_PRUNE_BUDGET`] is spent. Then lets the reads through.
    async fn run_gated_prune(&self, pass: GatedPass, prune_tracker: &PruneBackoffTracker) {
        let GatedPass { gate, pool } = pass;
        if let Some(admission) = self.control.admit(MaintenanceBranch::RotateQueue) {
            let deadline = Instant::now() + GATED_PRUNE_BUDGET;
            admission
                .run(Box::pin(async {
                    for branch in [PRUNE_BRANCH_QUEUE, PRUNE_BRANCH_CLAIM, PRUNE_BRANCH_LEASE] {
                        loop {
                            let (_, pruned_before) = prune_tracker.progress(branch);
                            if branch == PRUNE_BRANCH_QUEUE {
                                self.rotate_queue_storage_queue(&pool, prune_tracker).await;
                            } else if branch == PRUNE_BRANCH_CLAIM {
                                self.rotate_queue_storage_claims(&pool, prune_tracker).await;
                            } else {
                                self.rotate_queue_storage_leases(&pool, prune_tracker).await;
                            }
                            let (blocked, pruned) = prune_tracker.progress(branch);
                            if !blocked && pruned == pruned_before {
                                break;
                            }
                            let gap = if blocked {
                                GATED_PRUNE_RETRY_GAP
                            } else {
                                Duration::ZERO
                            };
                            if Instant::now() + gap >= deadline {
                                break;
                            }
                            tokio::time::sleep(gap).await;
                            // The sleep can overrun on a busy host.
                            if Instant::now() >= deadline {
                                break;
                            }
                        }
                    }
                    // Each ring gets at least one try, and the parked slots what
                    // is left of the budget.
                    if Instant::now() < deadline {
                        *self
                            .parked_slots_due
                            .lock()
                            .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
                        self.maintain_parked_slots(&pool, prune_tracker).await;
                    }
                }))
                .await;
        }
        // Another gated pass takes new evidence that prune is blocked.
        prune_tracker.forget_blocked();
        if let Err(err) = gate.release().await {
            debug!(error = %err, "Failed to close the ring prune gate's connection");
        }
        pool.close().await;
    }

    /// Reclaims what claims have left behind in the parked slots, at most once
    /// per [`PARKED_SLOTS_INTERVAL`] unless the last call ran out of time. A
    /// schema that never enabled parking has none.
    async fn maintain_parked_slots(&self, pool: &PgPool, prune_tracker: &PruneBackoffTracker) {
        let Some(runtime) = self.storage.queue_storage() else {
            return;
        };
        if !self.control.allowed() {
            return;
        }
        let now = Instant::now();
        {
            let mut due = self
                .parked_slots_due
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if due.is_some_and(|due| now < due) {
                return;
            }
            *due = Some(now + PARKED_SLOTS_INTERVAL);
        }
        match runtime
            .store
            .compact_parked_slots(
                pool,
                self.failed_retention,
                queue_ring_pin_advance_budget(runtime),
            )
            .await
        {
            Ok(outcome) => {
                if let Some(prune) = &outcome.prune {
                    prune_tracker.record_outcome(PRUNE_BRANCH_PARKED, prune);
                }
                if outcome.more || outcome.switched {
                    *self
                        .parked_slots_due
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
                }
                if outcome != Default::default() {
                    debug!(?outcome, "Compacted the queue ring's parked slots");
                }
            }
            Err(err) => {
                self.control.record_reclamation_error(&err);
                branch_failed(&err);
                warn!(error = %err, "Failed to compact the queue ring's parked slots");
            }
        }
    }

    /// Advances the claim cursors of `pin`'s lanes over spent head rows.
    /// Returns the pin as it stands afterwards, `None` once no lane pins the
    /// oldest sealed slot, whether an advanced lane stopped pinning the
    /// slot `pin` names, which it logs, and whether the next read should not
    /// wait: the advance moved a cursor, and used its whole budget or could not
    /// read the pin again.
    async fn release_spent_pinning_lanes(
        &self,
        pool: &PgPool,
        runtime: &QueueStorageRuntime,
        pin: QueueRingPin,
    ) -> (Option<QueueRingPin>, bool, bool) {
        let store = &runtime.store;
        let budget = queue_ring_pin_advance_budget(runtime);
        let outcome = match store
            .advance_spent_claim_heads_within(pool, &pin.lanes, budget)
            .await
        {
            Ok(outcome) => outcome,
            Err(err) => {
                branch_failed(&err);
                if self.queue_ring_advance_warn_due() {
                    warn!(
                        slot = pin.slot,
                        error = %err,
                        "Failed to advance the claim cursors of lanes pinning the queue ring",
                    );
                }
                return (Some(pin), false, false);
            }
        };
        for lane in &outcome.failed {
            self.metrics.record_queue_ring_claim_cursor_advance(
                &lane.queue,
                lane.priority,
                lane.enqueue_shard,
                "failed",
            );
        }
        if let Some(lane) = outcome.failed.first() {
            if self.queue_ring_advance_warn_due() {
                warn!(
                    slot = pin.slot,
                    queue = %lane.queue,
                    priority = lane.priority,
                    enqueue_shard = lane.enqueue_shard,
                    error = %lane.error,
                    failed_lanes = outcome.failed.len(),
                    "Failed to advance the claim cursor of a lane pinning the queue ring",
                );
            }
        }
        let advance_pending = outcome.budget_exhausted && !outcome.advanced.is_empty();
        let advanced = outcome.advanced;
        if advanced.is_empty() {
            return (Some(pin), false, false);
        }
        for lane in &advanced {
            self.metrics.record_queue_ring_claim_cursor_advance(
                &lane.queue,
                lane.priority,
                lane.enqueue_shard,
                "advanced",
            );
        }
        let after = match store.queue_ring_pin(pool).await {
            Ok(after) => after,
            Err(err) => {
                debug!(error = %err, "Failed to read the lanes pinning the queue ring");
                return (Some(pin), false, true);
            }
        };
        let still_pinning = |lane: &SpentClaimHeadAdvance| {
            after.as_ref().is_some_and(|after| {
                (after.slot, after.generation) == (pin.slot, pin.generation)
                    && after.lanes.iter().any(|pinning| {
                        pinning.queue == lane.queue
                            && pinning.priority == lane.priority
                            && pinning.enqueue_shard == lane.enqueue_shard
                    })
            })
        };
        let mut released = false;
        for lane in advanced.iter().filter(|lane| !still_pinning(lane)) {
            released = true;
            info!(
                slot = pin.slot,
                queue = %lane.queue,
                priority = lane.priority,
                enqueue_shard = lane.enqueue_shard,
                from_lane_seq = lane.from_seq,
                to_lane_seq = lane.to_seq,
                "Queue ring prune is no longer pinned by this lane: its claim cursor moved over cancelled, moved or claimed rows",
            );
        }
        (after, released, advance_pending)
    }

    /// Whether to warn about a failed claim-cursor advance: the first time,
    /// then at most once per [`QUEUE_RING_PIN_WARN_INTERVAL`].
    fn queue_ring_advance_warn_due(&self) -> bool {
        let mut warned_at = self
            .queue_ring_advance_warned_at
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let now = Instant::now();
        let due = warned_at.is_none_or(|at| now.duration_since(at) >= QUEUE_RING_PIN_WARN_INTERVAL);
        if due {
            *warned_at = Some(now);
        }
        due
    }

    fn clear_queue_ring_pin(&self, read_at: Instant) {
        self.ring_pin_watch.clear(read_at);
        let cleared = self
            .queue_ring_pin
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clear(&self.metrics);
        if cleared {
            info!("Queue ring prune is no longer pinned by unclaimed ready rows");
        }
    }

    async fn rotate_queue_storage_leases(
        &self,
        pool: &PgPool,
        prune_tracker: &PruneBackoffTracker,
    ) -> bool {
        let Some(runtime) = self.storage.queue_storage() else {
            return false;
        };

        let ring_full;
        let idle;
        let resting_cursor = match self.gated_rotate(pool, runtime, GatedRing::Lease).await {
            Ok(outcome) => {
                self.metrics.record_rotate_outcome("lease", &outcome);
                ring_full = matches!(outcome, RotateOutcome::SkippedBusy { .. });
                idle = matches!(outcome, RotateOutcome::SkippedIdle { .. });
                let resting_cursor = resting_ring_cursor(&outcome);
                match outcome {
                    RotateOutcome::Rotated { slot, generation } => {
                        debug!(slot, generation, "Rotated queue storage lease segment");
                    }
                    RotateOutcome::SkippedBusy { slot, busy } => {
                        debug!(
                            slot,
                            lease_rows = busy.leases,
                            "Skipped busy queue storage lease segment",
                        );
                    }
                    RotateOutcome::SkippedIdle { slot, generation } => {
                        debug!(slot, generation, "Skipped idle queue storage lease segment");
                    }
                    RotateOutcome::SkippedFilling { slot, generation } => {
                        debug!(
                            slot,
                            generation, "Queue storage lease segment still filling"
                        );
                    }
                }
                resting_cursor
            }
            Err(err) => {
                self.control.record_reclamation_error(&err);
                branch_failed(&err);
                error!(error = %err, "Failed to rotate queue storage lease segments");
                return false;
            }
        };

        if resting_ring_at_genesis(resting_cursor) {
            return idle;
        }
        if let Some((slot, generation)) = resting_cursor.and_then(|(slot, generation)| {
            prune_tracker.already_pruned_for_cursor(
                PRUNE_BRANCH_LEASE,
                slot,
                generation,
                runtime.store.lease_slot_count(),
            )
        }) {
            self.metrics.record_prune_already_pruned("lease");
            debug!(
                slot,
                generation, "Queue storage lease segment already pruned"
            );
            return idle;
        }

        if prune_tracker.should_skip(PRUNE_BRANCH_LEASE) {
            debug!(branch = PRUNE_BRANCH_LEASE, "Prune backed off this tick");
            self.metrics.record_prune_backed_off("lease");
            return idle;
        }

        if !self.control.allowed() {
            return idle;
        }
        match runtime.store.prune_oldest_leases(pool).await {
            Ok(outcome) => {
                self.metrics.record_prune_outcome("lease", &outcome);
                prune_tracker.record_outcome(PRUNE_BRANCH_LEASE, &outcome);
                if ring_full
                    && matches!(
                        outcome,
                        PruneOutcome::SkippedActive {
                            reason: SkipReason::LeaseActive,
                            ..
                        }
                    )
                {
                    self.park_long_attempts(pool, runtime, prune_tracker, PRUNE_BRANCH_LEASE)
                        .await;
                }
                match outcome {
                    PruneOutcome::Noop => {}
                    PruneOutcome::Pruned { slot, .. } => {
                        debug!(slot, "Pruned queue storage lease segment");
                    }
                    PruneOutcome::Blocked { slot } => {
                        debug!(slot, "Queue storage lease segment prune blocked");
                    }
                    PruneOutcome::SkippedActive {
                        slot,
                        reason,
                        count,
                    } => {
                        debug!(
                            slot,
                            reason = reason.as_str(),
                            count,
                            "Queue storage lease segment still active",
                        );
                    }
                }
            }
            Err(err) => {
                self.metrics.record_prune_error("lease");
                self.control.record_reclamation_error(&err);
                branch_failed(&err);
                error!(error = %err, "Failed to prune queue storage lease segments");
            }
        }
        idle
    }

    /// Claim-ring maintenance tick (see ADR-023). Rotates the claim-ring
    /// cursor and prunes the oldest fully-closed partition, mirroring the
    /// lease-ring rotate/prune pair above.
    async fn rotate_queue_storage_claims(
        &self,
        pool: &PgPool,
        prune_tracker: &PruneBackoffTracker,
    ) -> bool {
        let Some(runtime) = self.storage.queue_storage() else {
            return false;
        };

        let ring_full;
        let idle;
        let resting_cursor = match self.gated_rotate(pool, runtime, GatedRing::Claim).await {
            Ok(outcome) => {
                self.metrics.record_rotate_outcome("claim", &outcome);
                ring_full = matches!(outcome, RotateOutcome::SkippedBusy { .. });
                idle = matches!(outcome, RotateOutcome::SkippedIdle { .. });
                let resting_cursor = resting_ring_cursor(&outcome);
                match outcome {
                    RotateOutcome::Rotated { slot, generation } => {
                        debug!(slot, generation, "Rotated queue storage claim segment");
                    }
                    RotateOutcome::SkippedBusy { slot, busy } => {
                        debug!(
                            slot,
                            claim_rows = busy.claims,
                            closure_rows = busy.closures,
                            closure_batch_rows = busy.closure_batches,
                            "Skipped busy queue storage claim segment",
                        );
                    }
                    RotateOutcome::SkippedIdle { slot, generation } => {
                        debug!(slot, generation, "Skipped idle queue storage claim segment");
                    }
                    RotateOutcome::SkippedFilling { slot, generation } => {
                        debug!(
                            slot,
                            generation, "Queue storage claim segment still filling"
                        );
                    }
                }
                resting_cursor
            }
            Err(err) => {
                self.control.record_reclamation_error(&err);
                branch_failed(&err);
                error!(error = %err, "Failed to rotate queue storage claim segments");
                return false;
            }
        };

        if resting_ring_at_genesis(resting_cursor) {
            return idle;
        }
        if let Some((slot, generation)) = resting_cursor.and_then(|(slot, generation)| {
            prune_tracker.already_pruned_for_cursor(
                PRUNE_BRANCH_CLAIM,
                slot,
                generation,
                runtime.store.claim_slot_count(),
            )
        }) {
            self.metrics.record_prune_already_pruned("claim");
            debug!(
                slot,
                generation, "Queue storage claim segment already pruned"
            );
            return idle;
        }

        if prune_tracker.should_skip(PRUNE_BRANCH_CLAIM) {
            debug!(branch = PRUNE_BRANCH_CLAIM, "Prune backed off this tick");
            self.metrics.record_prune_backed_off("claim");
            return idle;
        }

        if !self.control.allowed() {
            return idle;
        }
        match runtime.store.prune_oldest_claims(pool).await {
            Ok(outcome) => {
                self.metrics.record_prune_outcome("claim", &outcome);
                prune_tracker.record_outcome(PRUNE_BRANCH_CLAIM, &outcome);
                if ring_full
                    && matches!(
                        outcome,
                        PruneOutcome::SkippedActive {
                            reason: SkipReason::ClaimOpen,
                            ..
                        }
                    )
                {
                    self.park_long_attempts(pool, runtime, prune_tracker, PRUNE_BRANCH_CLAIM)
                        .await;
                }
                match outcome {
                    PruneOutcome::Noop => {}
                    PruneOutcome::Pruned { slot, .. } => {
                        debug!(slot, "Pruned queue storage claim segment");
                    }
                    PruneOutcome::Blocked { slot } => {
                        debug!(slot, "Queue storage claim segment prune blocked");
                    }
                    PruneOutcome::SkippedActive {
                        slot,
                        reason,
                        count,
                    } => {
                        debug!(
                            slot,
                            reason = reason.as_str(),
                            count,
                            "Queue storage claim segment still active",
                        );
                    }
                }
            }
            Err(err) => {
                self.metrics.record_prune_error("claim");
                self.control.record_reclamation_error(&err);
                branch_failed(&err);
                error!(error = %err, "Failed to prune queue storage claim segments");
            }
        }
        idle
    }

    /// Clean up completed/failed/cancelled jobs past retention.
    ///
    /// Targets `jobs_hot` directly (bypassing the `awa.jobs` INSTEAD OF trigger)
    /// since terminal-state jobs always reside in `jobs_hot`.
    /// Runs a global pass for queues without overrides, then per-queue passes
    /// for queues with custom retention.
    #[tracing::instrument(skip(self), name = "maintenance.cleanup")]
    async fn cleanup_completed(&self) {
        if matches!(self.storage, RuntimeStorage::QueueStorage(_)) {
            // Queue storage uses rotation/prune rather than row-by-row cleanup.
            return;
        }

        let mut total_deleted: u64 = 0;

        // Collect override queue names for the exclusion clause
        let override_queues: Vec<String> = self.queue_retention_overrides.keys().cloned().collect();

        // Global pass: delete jobs in queues that do NOT have overrides
        let completed_retention_secs =
            i64::try_from(self.completed_retention.as_secs()).unwrap_or(i64::MAX);
        let failed_retention_secs =
            i64::try_from(self.failed_retention.as_secs()).unwrap_or(i64::MAX);

        let global_result = if override_queues.is_empty() {
            sqlx::query(
                r#"
                DELETE FROM awa.jobs_hot
                WHERE id IN (
                    SELECT id FROM awa.jobs_hot
                    WHERE (state = 'completed' AND finalized_at < now() - make_interval(secs => $1::bigint))
                       OR (state IN ('failed', 'cancelled') AND finalized_at < now() - make_interval(secs => $2::bigint))
                    LIMIT $3
                )
                "#,
            )
            .bind(completed_retention_secs)
            .bind(failed_retention_secs)
            .bind(self.cleanup_batch_size)
            .execute(&self.pool)
            .await
        } else {
            sqlx::query(
                r#"
                DELETE FROM awa.jobs_hot
                WHERE id IN (
                    SELECT id FROM awa.jobs_hot
                    WHERE ((state = 'completed' AND finalized_at < now() - make_interval(secs => $1::bigint))
                       OR (state IN ('failed', 'cancelled') AND finalized_at < now() - make_interval(secs => $2::bigint)))
                      AND queue != ALL($4::text[])
                    LIMIT $3
                )
                "#,
            )
            .bind(completed_retention_secs)
            .bind(failed_retention_secs)
            .bind(self.cleanup_batch_size)
            .bind(&override_queues)
            .execute(&self.pool)
            .await
        };

        match global_result {
            Ok(result) if result.rows_affected() > 0 => {
                total_deleted += result.rows_affected();
            }
            Err(err) => {
                self.control.record_reclamation_error(&err);
                branch_failed(&err);
                error!(error = %err, "Failed to clean up old jobs (global pass)");
            }
            _ => {}
        }

        // Per-queue override passes
        for (queue_name, policy) in &self.queue_retention_overrides {
            let queue_completed_secs =
                i64::try_from(policy.completed.as_secs()).unwrap_or(i64::MAX);
            let queue_failed_secs = i64::try_from(policy.failed.as_secs()).unwrap_or(i64::MAX);

            match sqlx::query(
                r#"
                DELETE FROM awa.jobs_hot
                WHERE id IN (
                    SELECT id FROM awa.jobs_hot
                    WHERE queue = $4
                      AND ((state = 'completed' AND finalized_at < now() - make_interval(secs => $1::bigint))
                        OR (state IN ('failed', 'cancelled') AND finalized_at < now() - make_interval(secs => $2::bigint)))
                    LIMIT $3
                )
                "#,
            )
            .bind(queue_completed_secs)
            .bind(queue_failed_secs)
            .bind(self.cleanup_batch_size)
            .bind(queue_name)
            .execute(&self.pool)
            .await
            {
                Ok(result) if result.rows_affected() > 0 => {
                    total_deleted += result.rows_affected();
                    debug!(
                        queue = %queue_name,
                        messaging.destination.name = %queue_name,
                        count = result.rows_affected(),
                        "Cleaned up old jobs (queue override)"
                    );
                }
                Err(err) => {
                    self.control.record_reclamation_error(&err);
                    branch_failed(&err);
                    error!(
                        queue = %queue_name,
                        messaging.destination.name = %queue_name,
                        error = %err,
                        "Failed to clean up old jobs (queue override)"
                    );
                }
                _ => {}
            }
        }

        if total_deleted > 0 {
            info!(count = total_deleted, "Cleaned up old jobs");
        }
    }

    #[tracing::instrument(skip(self), name = "maintenance.cleanup_dlq")]
    async fn cleanup_dlq_rows(&self) {
        let RuntimeStorage::QueueStorage(runtime) = &self.storage else {
            return;
        };

        let override_queues: Vec<&str> = self
            .queue_retention_overrides
            .iter()
            .filter(|(_, policy)| policy.dlq.is_some())
            .map(|(queue, _)| queue.as_str())
            .collect();

        // Deleting through the store releases each row's unique claim. A
        // queue's stripes `q#N` follow `q`'s retention while it stripes.
        let global_result = runtime
            .store
            .delete_expired_dlq_rows(
                &self.pool,
                &DlqExpiry {
                    retention: self.dlq_retention,
                    limit: self.dlq_cleanup_batch_size,
                    queue: None,
                    overridden_queues: &override_queues,
                    stripe_families: true,
                    oldest_first: false,
                },
            )
            .await;

        match global_result {
            Ok(deleted) if deleted > 0 => {
                self.metrics.record_dlq_purged(None, deleted);
            }
            Err(err) => {
                self.control.record_reclamation_error(&err);
                branch_failed(&err);
                error!(error = %err, "Failed to clean up DLQ rows (global pass)");
            }
            _ => {}
        }

        for (queue, policy) in &self.queue_retention_overrides {
            let Some(retention) = policy.dlq else {
                continue;
            };
            match runtime
                .store
                .delete_expired_dlq_rows(
                    &self.pool,
                    &DlqExpiry {
                        retention,
                        limit: self.dlq_cleanup_batch_size,
                        queue: Some(queue),
                        overridden_queues: &override_queues,
                        stripe_families: true,
                        oldest_first: false,
                    },
                )
                .await
            {
                Ok(deleted) if deleted > 0 => {
                    self.metrics.record_dlq_purged(Some(queue), deleted);
                }
                Err(err) => {
                    self.control.record_reclamation_error(&err);
                    branch_failed(&err);
                    error!(queue, error = %err, "Failed to clean up DLQ rows");
                }
                _ => {}
            }
        }
    }
}

/// Run `work` for one leader term. When the leader session is lost or the
/// service shuts down, the term relinquishes leadership at once, calling
/// `relinquished`, and then drains the branch in flight.
async fn run_leader_term(
    observer: LeaderObserver,
    shutdown: &CancellationToken,
    work: impl std::future::Future<Output = ()>,
    relinquished: impl FnOnce(),
) {
    tokio::pin!(work);
    tokio::select! {
        _ = observer.lost.cancelled() => {
            warn!("Leadership ended; draining current maintenance branch");
        }
        _ = shutdown.cancelled() => observer.lost.cancel(),
        _ = &mut work => return,
    }
    drop(observer);
    relinquished();
    tokio::select! {
        _ = &mut work => {},
        _ = shutdown.cancelled() => {
            if tokio::time::timeout(MAINTENANCE_BRANCH_SHUTDOWN_GRACE, work).await.is_err() {
                warn!("Maintenance branch exceeded shutdown grace");
            }
        }
    }
}

/// Keeps `starved` true while the leader's pool has had no connection to give
/// for [`LEADER_CONNECTION_WAIT`]. Maintenance shares the pool with the
/// runtime's jobs, and handlers that hold all of it stop promotion, rescue and
/// ring rotation for every queue in the database. Never returns.
async fn watch_for_starvation(pool: &PgPool, term: &CancellationToken, starved: &AtomicBool) {
    let watch = async {
        let mut timer = leader_loop_interval(LEADER_CONNECTION_CHECK_INTERVAL);
        loop {
            timer.tick().await;
            // An idle leader need not take a connection, and ping the server
            // on it, at every check. A pool that may still grow proves
            // nothing: the server can be out of connections.
            let got_one =
                pool.num_idle() > 0 || connection_within(pool, LEADER_CONNECTION_WAIT).await;
            starved.store(!got_one, Ordering::SeqCst);
        }
    };
    tokio::select! {
        () = watch => {}
        () = term.cancelled() => {}
    }
    std::future::pending().await
}

/// Whether `pool` gives a connection within `wait`, however short the pool's
/// own acquire timeout is.
async fn connection_within(pool: &PgPool, wait: Duration) -> bool {
    let acquire = async {
        while pool.acquire().await.is_err() {
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    };
    tokio::time::timeout(wait, acquire).await.is_ok()
}

struct MaintenanceAliveGuard(Arc<AtomicBool>);

impl Drop for MaintenanceAliveGuard {
    fn drop(&mut self) {
        self.0.store(false, Ordering::SeqCst);
    }
}

/// Compute due fire times for a cron job row, using its expression and timezone.
///
/// Existing schedules can catch up missed fires up to `limit` when configured.
/// First registration always enqueues only the latest due fire to avoid
/// backfilling before the schedule was known to AWA.
fn compute_fire_times(
    row: &CronJobRow,
    now: chrono::DateTime<Utc>,
    limit: usize,
) -> Vec<chrono::DateTime<Utc>> {
    let cron = match CronExpr::new(&row.cron_expr) {
        Ok(c) => c,
        Err(err) => {
            error!(cron_name = %row.name, error = %err, "Invalid cron expression in database");
            return Vec::new();
        }
    };

    let tz = match Timezone::new(&row.timezone) {
        Ok(tz) => tz,
        Err(err) => {
            error!(cron_name = %row.name, error = %err, "Invalid timezone in database");
            return Vec::new();
        }
    };

    let search_start = match row.last_enqueued_at {
        Some(last) => last,
        // First registration: search from one interval before created_at
        // so that the current minute's fire is found. Without this,
        // a schedule created at HH:MM:30 won't find the HH:MM:00 fire
        // because created_at > fire_time, causing up to 60s delay.
        None => row.created_at - chrono::Duration::minutes(1),
    };

    let missed_fire_policy = match CronMissedFirePolicy::parse(&row.missed_fire_policy) {
        Ok(policy) => policy,
        Err(err) => {
            error!(cron_name = %row.name, error = %err, "Invalid cron missed-fire policy in database");
            return Vec::new();
        }
    };
    let should_catch_up =
        row.last_enqueued_at.is_some() && missed_fire_policy == CronMissedFirePolicy::CatchUp;

    if !should_catch_up {
        return latest_due_fire(&cron, tz, search_start, row.last_enqueued_at, now)
            .into_iter()
            .collect();
    }

    let mut fire_times = Vec::new();
    for fire_utc in fire_times_from(&cron, tz, search_start) {
        if fire_utc > now {
            break;
        }

        if let Some(last) = row.last_enqueued_at {
            if fire_utc <= last {
                continue;
            }
        }

        fire_times.push(fire_utc);
        if fire_times.len() >= limit {
            break;
        }
    }

    fire_times
}

fn latest_due_fire(
    cron: &CronExpr,
    tz: Timezone,
    search_start: chrono::DateTime<Utc>,
    last_enqueued_at: Option<chrono::DateTime<Utc>>,
    now: chrono::DateTime<Utc>,
) -> Option<chrono::DateTime<Utc>> {
    let first_due = first_due_fire(cron, tz, search_start, last_enqueued_at, now)?;
    let total_span_seconds = now.signed_duration_since(first_due).num_seconds().max(1);
    let mut lookback_seconds = 1_i64;

    loop {
        // Croner has no previous-occurrence iterator. Search backward from
        // `now` with an exponentially growing window, then scan only that
        // small window to preserve coalesced/latest-only semantics.
        let window_start = (now - chrono::Duration::seconds(lookback_seconds)).max(first_due);
        let next_in_window = fire_times_from(cron, tz, window_start).next();

        if next_in_window.is_some_and(|fire_utc| {
            fire_utc <= now && last_enqueued_at.is_none_or(|last| fire_utc > last)
        }) {
            return latest_due_fire_in_window(cron, tz, window_start, last_enqueued_at, now)
                .or(Some(first_due));
        }

        if lookback_seconds >= total_span_seconds {
            return Some(first_due);
        }

        lookback_seconds = lookback_seconds.saturating_mul(2).min(total_span_seconds);
    }
}

fn first_due_fire(
    cron: &CronExpr,
    tz: Timezone,
    search_start: chrono::DateTime<Utc>,
    last_enqueued_at: Option<chrono::DateTime<Utc>>,
    now: chrono::DateTime<Utc>,
) -> Option<chrono::DateTime<Utc>> {
    for fire_utc in fire_times_from(cron, tz, search_start) {
        if fire_utc > now {
            return None;
        }
        if last_enqueued_at.is_none_or(|last| fire_utc > last) {
            return Some(fire_utc);
        }
    }

    None
}

fn latest_due_fire_in_window(
    cron: &CronExpr,
    tz: Timezone,
    window_start: chrono::DateTime<Utc>,
    last_enqueued_at: Option<chrono::DateTime<Utc>>,
    now: chrono::DateTime<Utc>,
) -> Option<chrono::DateTime<Utc>> {
    let mut latest_fire = None;

    for fire_utc in fire_times_from(cron, tz, window_start) {
        if fire_utc > now {
            break;
        }
        if last_enqueued_at.is_none_or(|last| fire_utc > last) {
            latest_fire = Some(fire_utc);
        }
    }

    latest_fire
}

impl MaintenanceService {
    /// Clean up runtime snapshots older than 24 hours.
    /// Runs as part of the leader's cleanup cycle (not on every snapshot publish).
    #[tracing::instrument(skip(self), name = "maintenance.cleanup_runtime_snapshots")]
    async fn cleanup_stale_runtime_snapshots(&self) {
        let max_age = chrono::TimeDelta::hours(24);
        if let Err(err) = awa_model::admin::cleanup_runtime_snapshots(&self.pool, max_age).await {
            self.control.record_reclamation_error(&err);
            branch_failed(&err);
            tracing::warn!(error = %err, "Failed to clean up stale runtime snapshots");
            return;
        }
        if let Err(err) = awa_model::admin::cleanup_runtime_attempts(&self.pool, max_age).await {
            self.control.record_reclamation_error(&err);
            branch_failed(&err);
            tracing::warn!(error = %err, "Failed to clean up stale runtime attempt lists");
        }
        if let Err(err) = self.control.cleanup_orphan_reports(&self.pool).await {
            self.control.record_reclamation_error(&err);
            branch_failed(&err);
            tracing::warn!(error = %err, "Failed to clean up orphan control observations");
        }
        if let Err(err) =
            awa_model::admin::cleanup_runtime_maintenance_eligibility(&self.pool, max_age).await
        {
            self.control.record_reclamation_error(&err);
            branch_failed(&err);
            tracing::warn!(error = %err, "Failed to clean up orphan maintenance eligibility rows");
        }
    }

    /// Delete catalog rows whose last_seen_at is older than
    /// `descriptor_retention`. Runs alongside the existing cleanup cycle.
    /// When retention is zero this is a no-op, so this stays cheap for
    /// operators who don't want descriptor GC.
    #[tracing::instrument(skip(self), name = "maintenance.cleanup_stale_descriptors")]
    async fn cleanup_stale_descriptors(&self) {
        if self.descriptor_retention.is_zero() {
            return;
        }
        let max_age = chrono::TimeDelta::from_std(self.descriptor_retention)
            .unwrap_or_else(|_| chrono::TimeDelta::days(30));
        for table in ["awa.queue_descriptors", "awa.job_kind_descriptors"] {
            match awa_model::admin::cleanup_stale_descriptors(&self.pool, table, max_age).await {
                Ok(deleted) if deleted > 0 => {
                    tracing::info!(table, deleted, "Cleaned up stale descriptor rows");
                }
                Ok(_) => {}
                Err(err) => {
                    self.control.record_reclamation_error(&err);
                    branch_failed(&err);
                    tracing::warn!(table, error = %err, "Failed to clean up stale descriptors");
                }
            }
        }
    }

    /// Drain dirty keys and recompute exact cached rows for recently-touched
    /// queues and kinds. This is the primary cache update mechanism — called
    /// every ~2s to keep dashboard counters fresh.
    #[tracing::instrument(skip(self), name = "maintenance.recompute_dirty_metadata")]
    async fn recompute_dirty_admin_metadata(&self) {
        if self.storage.queue_storage().is_some() {
            return;
        }
        match awa_model::admin::recompute_dirty_admin_metadata(&self.pool).await {
            Ok(count) if count > 0 => {
                tracing::debug!(count, "Recomputed dirty admin metadata keys");
            }
            Err(err) => {
                branch_failed(&err);
                tracing::warn!(error = %err, "Failed to recompute dirty admin metadata");
            }
            _ => {}
        }
    }

    /// Full reconciliation of admin metadata from base tables.
    /// Safety net for any drift — runs infrequently (~60s).
    #[tracing::instrument(skip(self), name = "maintenance.refresh_admin_metadata")]
    async fn refresh_admin_metadata(&self) {
        if self.storage.queue_storage().is_some() {
            return;
        }
        if let Err(err) = awa_model::admin::refresh_admin_metadata(&self.pool).await {
            self.control.record_reclamation_error(&err);
            branch_failed(&err);
            tracing::warn!(error = %err, "Failed to refresh admin metadata");
        }
    }

    /// Publish queue depth and lag as OTel gauge metrics.
    #[tracing::instrument(skip(self), name = "maintenance.queue_stats")]
    async fn publish_queue_health_metrics(&self) {
        if let RuntimeStorage::QueueStorage(runtime) = &self.storage {
            self.publish_queue_storage_health_metrics(runtime).await;
            return;
        }

        let stats = match awa_model::admin::queue_overviews_for_maintenance(&self.pool).await {
            Ok(stats) => stats,
            Err(err) => {
                branch_failed(&err);
                tracing::warn!(error = %err, "Failed to query queue stats for metrics");
                return;
            }
        };

        self.record_queue_health(
            stats
                .iter()
                .map(|stat| QueueHealth {
                    queue: stat.queue.clone(),
                    available: stat.available,
                    running: stat.running,
                    failed: stat.failed,
                    scheduled: stat.scheduled,
                    retryable: stat.retryable,
                    waiting_external: stat.waiting_external,
                    dlq: None,
                    lag_seconds: stat.lag_seconds.unwrap_or(0.0),
                })
                .collect(),
        );

        // A canonical leader also promotes the active standby queue-storage
        // plane's backlog (#456), so its due work counts here too.
        let mut due = DueWork::default();
        let canonical = self.collect_canonical_due(&mut due).await;
        let standby = match self.active_standby_queue_storage().await {
            Some(standby) => {
                self.collect_queue_storage_due(standby.store.schema(), &mut due)
                    .await
            }
            None => Ok(()),
        };
        if let Err(err) = canonical.and(standby) {
            branch_failed(&err);
            tracing::warn!(error = %err, "Failed to query due deferred jobs for metrics");
            return;
        }
        self.record_due_work(stats.iter().map(|stat| stat.queue.clone()), due);
    }

    /// Due, unpromoted canonical deferred jobs, through the partial due
    /// indexes on `awa.scheduled_jobs (run_at, id, queue) WHERE state = ...`.
    async fn collect_canonical_due(&self, due: &mut DueWork) -> Result<(), sqlx::Error> {
        let rows: Vec<(String, String, i64, f64)> = sqlx::query_as(
            r#"
            SELECT queue, 'scheduled', count(*)::bigint,
                   EXTRACT(EPOCH FROM now() - min(run_at))::double precision
            FROM awa.scheduled_jobs
            WHERE state = 'scheduled' AND run_at <= now()
            GROUP BY queue
            UNION ALL
            SELECT queue, 'retryable', count(*)::bigint,
                   EXTRACT(EPOCH FROM now() - min(run_at))::double precision
            FROM awa.scheduled_jobs
            WHERE state = 'retryable' AND run_at <= now()
            GROUP BY queue
            "#,
        )
        .fetch_all(&self.pool)
        .await?;
        for (queue, state, depth, lag) in rows {
            due.add(queue, state, depth, lag);
        }
        Ok(())
    }

    /// Due, unpromoted deferred jobs of a queue-storage plane other than the
    /// one whose stats query already reports them.
    async fn collect_queue_storage_due(
        &self,
        schema: &str,
        due: &mut DueWork,
    ) -> Result<(), sqlx::Error> {
        let rows: Vec<(String, String, i64, f64)> = sqlx::query_as(audited_sql(format!(
            r#"
            SELECT queue, state::text, count(*)::bigint,
                   EXTRACT(EPOCH FROM now() - min(run_at))::double precision
            FROM {schema}.deferred_jobs
            WHERE state IN ('scheduled', 'retryable') AND run_at <= now()
            GROUP BY queue, state
            "#
        )))
        .fetch_all(&self.pool)
        .await?;
        for (queue, state, depth, lag) in rows {
            due.add(queue, state, depth, lag);
        }
        Ok(())
    }

    /// Record `due` for every queue in `queues`, every queue with due work
    /// and every queue recorded last pass, with zeroes where none is due, so
    /// a gauge falls back to 0 once its backlog is promoted or its queue is
    /// gone. See [`DueWork::points`]. Records nothing once this runtime has
    /// relinquished leadership, so a health pass that drains afterwards cannot
    /// undo [`Self::clear_queue_gauges`]; both hold the lock while they record.
    fn record_due_work(&self, queues: impl Iterator<Item = String>, due: DueWork) {
        let mut recorded = self
            .due_recorded
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !self.leader.load(Ordering::SeqCst) {
            return;
        }
        let points = due.points(queues, &mut recorded);
        for (queue, state, depth, lag) in points {
            self.metrics.record_queue_due(&queue, &state, depth, lag);
        }
    }

    /// Record the depth, lag and DLQ gauges of every queue in `queues`, and
    /// zeroes for each queue the previous pass recorded that is gone. Like
    /// [`Self::record_due_work`], records nothing once this runtime has
    /// relinquished leadership.
    fn record_queue_health(&self, queues: Vec<QueueHealth>) {
        let mut recorded = self
            .health_recorded
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !self.leader.load(Ordering::SeqCst) {
            return;
        }
        let current: HashSet<String> = queues.iter().map(|health| health.queue.clone()).collect();
        for queue in recorded.difference(&current) {
            QueueHealth::empty(queue.clone()).record(&self.metrics);
        }
        for health in &queues {
            health.record(&self.metrics);
        }
        *recorded = current;
    }

    /// Record 0 for every per-queue gauge this runtime recorded as leader,
    /// when it stops leading and so stops updating them. Otherwise it would
    /// export its last values beside the new leader's for as long as it runs.
    fn clear_queue_gauges(&self) {
        {
            let mut recorded = self
                .health_recorded
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            for queue in std::mem::take(&mut *recorded) {
                QueueHealth::empty(queue).record(&self.metrics);
            }
        }
        let mut recorded = self
            .due_recorded
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        for (queue, state) in std::mem::take(&mut *recorded) {
            self.metrics.record_queue_due(&queue, &state, 0, 0.0);
        }
    }

    async fn publish_queue_storage_health_metrics(
        &self,
        runtime: &crate::storage::QueueStorageRuntime,
    ) {
        let schema = runtime.store.schema();
        // This is a high-cadence metrics path, not an admin exact-count
        // endpoint, and it MUST NOT read the receipt-claim tables
        // (`lease_claims` / `lease_claim_batches` / the closure tables):
        // claim-ring rotation/prune takes them ACCESS EXCLUSIVE, and a gauge
        // that blocked on that lock would stall the whole maintenance loop.
        // The `queue_storage_metrics_query_uses_bounded_observability_path`
        // unit test enforces this by locking those tables and requiring this
        // function to still finish within 3s. So the `running` gauge below is
        // intentionally `leases`-only (materialised claims). It therefore
        // UNDER-reports queues whose in-flight work is still on compact
        // `lease_claim_batches` (#246) and has not materialised — that is an
        // accepted approximation for the cheap gauge. Surfaces that need the
        // exact running count (which DOES expand lease_claim_batches) go
        // through QueueStorage::queue_counts_exact() / admin::state_counts().
        let rows: Vec<QueueStorageMetricRow> = match sqlx::query_as(audited_sql(format!(
            "{} SELECT queue, available, running, waiting_external, scheduled, retryable, \
             failed_done, failed_dlq, lag_seconds, due_scheduled, due_retryable, \
             due_scheduled_lag, due_retryable_lag FROM signals ORDER BY queue",
            awa_model::queue_storage::queue_signals_sql(
                schema,
                awa_model::queue_storage::QueueSignalReads::Gauge,
            )
        )))
        .fetch_all(&self.pool)
        .await
        {
            Ok(rows) => rows,
            Err(err) => {
                branch_failed(&err);
                tracing::warn!(error = %err, "Failed to query queue storage stats for metrics");
                return;
            }
        };

        let mut due = DueWork::default();
        let mut queues = Vec::with_capacity(rows.len());
        let mut health = Vec::with_capacity(rows.len());

        for (
            queue,
            available,
            running,
            waiting_external,
            scheduled,
            retryable,
            failed_done,
            failed_dlq,
            lag_seconds,
            due_scheduled,
            due_retryable,
            due_scheduled_lag,
            due_retryable_lag,
        ) in rows
        {
            health.push(QueueHealth {
                queue: queue.clone(),
                available,
                running,
                failed: failed_done + failed_dlq,
                scheduled,
                retryable,
                waiting_external,
                dlq: Some(failed_dlq),
                lag_seconds: lag_seconds.unwrap_or(0.0),
            });
            if due_scheduled > 0 {
                due.add(
                    queue.clone(),
                    "scheduled".into(),
                    due_scheduled,
                    due_scheduled_lag.unwrap_or(0.0),
                );
            }
            if due_retryable > 0 {
                due.add(
                    queue.clone(),
                    "retryable".into(),
                    due_retryable,
                    due_retryable_lag.unwrap_or(0.0),
                );
            }
            queues.push(queue);
        }
        self.record_queue_health(health);

        // A queue-storage leader also promotes the canonical plane while a
        // storage transition drains it (#456), so its due work counts here
        // too. Once the canonical tables are empty this reads nothing.
        if let Err(err) = self.collect_canonical_due(&mut due).await {
            branch_failed(&err);
            tracing::warn!(error = %err, "Failed to query due canonical jobs for metrics");
            return;
        }
        self.record_due_work(queues.into_iter(), due);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[sqlx::test(migrations = false)]
    async fn leadership_loss_finishes_committed_branch_and_releases_leader_lock(pool: PgPool) {
        sqlx::query("CREATE TABLE committed_effects(id integer PRIMARY KEY)")
            .execute(&pool)
            .await
            .unwrap();
        let mut conn = pool.acquire().await.unwrap();
        // advisory-lock: test fixture; LeaderObserver closes this connection on drop.
        sqlx::query("SELECT pg_advisory_lock(42424242)")
            .execute(&mut *conn)
            .await
            .unwrap();
        let observer = LeaderObserver::start(
            conn,
            Arc::new(PruneControl::default()),
            Arc::new(AtomicBool::new(true)),
            None,
            Duration::from_secs(1),
        )
        .await
        .unwrap();
        let lost = observer.lost.clone();
        let (committed, committed_rx) = tokio::sync::oneshot::channel();
        let (finish, finish_rx) = tokio::sync::oneshot::channel();
        let worker = pool.clone();
        let relinquished = Arc::new(AtomicBool::new(false));
        let relinquished_in_term = relinquished.clone();
        let task = tokio::spawn(async move {
            run_leader_term(
                observer,
                &CancellationToken::new(),
                async move {
                    sqlx::query("INSERT INTO committed_effects VALUES (1)")
                        .execute(&worker)
                        .await
                        .unwrap();
                    committed.send(()).unwrap();
                    finish_rx.await.unwrap();
                    sqlx::query("INSERT INTO committed_effects VALUES (2)")
                        .execute(&worker)
                        .await
                        .unwrap();
                },
                move || relinquished_in_term.store(true, Ordering::SeqCst),
            )
            .await;
        });
        committed_rx.await.unwrap();
        lost.cancel();
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            !task.is_finished(),
            "leadership loss must drain post-commit effects"
        );
        assert!(
            relinquished.load(Ordering::SeqCst),
            "the term must relinquish leadership before the branch in flight drains"
        );
        let mut next = pool.acquire().await.unwrap();
        tokio::time::timeout(Duration::from_secs(2), async {
            loop {
                // advisory-lock: test probe on a connection it drops when the test ends.
                let acquired: bool = sqlx::query_scalar("SELECT pg_try_advisory_lock(42424242)")
                    .fetch_one(&mut *next)
                    .await
                    .unwrap();
                if acquired {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("old leadership session is released before its current branch drains");
        sqlx::query("SELECT pg_advisory_unlock(42424242)")
            .execute(&mut *next)
            .await
            .unwrap();
        finish.send(()).unwrap();
        task.await.unwrap();
        let count: i64 = sqlx::query_scalar("SELECT count(*) FROM committed_effects")
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(count, 2);
    }

    use awa_model::{migrations, QueueStorage, QueueStorageConfig};
    use chrono::TimeZone;
    use sqlx::postgres::PgPoolOptions;
    use std::sync::OnceLock;

    fn cron_row(
        cron_expr: &str,
        created_at: chrono::DateTime<Utc>,
        last_enqueued_at: Option<chrono::DateTime<Utc>>,
        missed_fire_policy: CronMissedFirePolicy,
    ) -> CronJobRow {
        CronJobRow {
            owner_id: None,
            retired_at: None,
            retired_by: None,
            retired_revision: None,
            name: "test_cron".to_string(),
            cron_expr: cron_expr.to_string(),
            timezone: "UTC".to_string(),
            kind: "test_job".to_string(),
            queue: "default".to_string(),
            args: serde_json::json!({}),
            priority: 2,
            max_attempts: 25,
            tags: Vec::new(),
            metadata: serde_json::json!({}),
            missed_fire_policy: missed_fire_policy.as_str().to_string(),
            last_enqueued_at,
            created_at,
            updated_at: created_at,
            paused_at: None,
            paused_by: None,
        }
    }

    #[test]
    fn lane_waiters_scale_with_the_pool_and_never_drop_to_zero() {
        assert_eq!(lane_waiter_limit(1), 1);
        assert_eq!(lane_waiter_limit(10), 1);
        assert_eq!(lane_waiter_limit(16), 2);
        assert_eq!(lane_waiter_limit(32), 4);
        assert_eq!(lane_waiter_limit(200), 4);
    }

    #[test]
    fn compute_fire_times_advances_past_the_last_second_before_fall_back() {
        let last = Utc.with_ymd_and_hms(2026, 11, 1, 5, 59, 59).unwrap();
        let now = Utc.with_ymd_and_hms(2026, 11, 1, 7, 0, 1).unwrap();
        let mut row = cron_row(
            "* * * * * *",
            last,
            Some(last),
            CronMissedFirePolicy::CatchUp,
        );
        row.timezone = "America/New_York".into();
        let fires = compute_fire_times(&row, now, CRON_CATCH_UP_LIMIT);
        assert_eq!(fires, [now - chrono::Duration::seconds(1), now]);

        row.missed_fire_policy = CronMissedFirePolicy::Coalesce.as_str().into();
        assert_eq!(compute_fire_times(&row, now, CRON_CATCH_UP_LIMIT), [now]);
    }

    #[test]
    fn compute_fire_times_coalesces_missed_existing_fires_by_default() {
        let last = Utc.with_ymd_and_hms(2026, 5, 7, 12, 0, 0).unwrap();
        let now = Utc.with_ymd_and_hms(2026, 5, 7, 12, 0, 20).unwrap();
        let row = cron_row(
            "*/5 * * * * *",
            last,
            Some(last),
            CronMissedFirePolicy::Coalesce,
        );

        let fires = compute_fire_times(&row, now, CRON_CATCH_UP_LIMIT);

        assert_eq!(
            fires,
            vec![Utc.with_ymd_and_hms(2026, 5, 7, 12, 0, 20).unwrap()]
        );
    }

    #[test]
    fn compute_fire_times_coalesces_to_latest_fire_after_long_outage() {
        let last = Utc.with_ymd_and_hms(2026, 5, 6, 12, 0, 0).unwrap();
        let now = Utc.with_ymd_and_hms(2026, 5, 7, 12, 0, 20).unwrap();
        let row = cron_row(
            "*/1 * * * * *",
            last,
            Some(last),
            CronMissedFirePolicy::Coalesce,
        );

        let fires = compute_fire_times(&row, now, 2);

        assert_eq!(
            fires,
            vec![Utc.with_ymd_and_hms(2026, 5, 7, 12, 0, 20).unwrap()]
        );
    }

    #[test]
    fn compute_fire_times_catches_up_when_policy_requests_it() {
        let last = Utc.with_ymd_and_hms(2026, 5, 7, 12, 0, 0).unwrap();
        let now = Utc.with_ymd_and_hms(2026, 5, 7, 12, 0, 20).unwrap();
        let row = cron_row(
            "*/5 * * * * *",
            last,
            Some(last),
            CronMissedFirePolicy::CatchUp,
        );

        let fires = compute_fire_times(&row, now, CRON_CATCH_UP_LIMIT);

        assert_eq!(
            fires,
            vec![
                Utc.with_ymd_and_hms(2026, 5, 7, 12, 0, 5).unwrap(),
                Utc.with_ymd_and_hms(2026, 5, 7, 12, 0, 10).unwrap(),
                Utc.with_ymd_and_hms(2026, 5, 7, 12, 0, 15).unwrap(),
                Utc.with_ymd_and_hms(2026, 5, 7, 12, 0, 20).unwrap(),
            ]
        );
    }

    #[test]
    fn compute_fire_times_limits_catch_up_work() {
        let last = Utc.with_ymd_and_hms(2026, 5, 7, 12, 0, 0).unwrap();
        let now = Utc.with_ymd_and_hms(2026, 5, 7, 12, 0, 30).unwrap();
        let row = cron_row(
            "*/5 * * * * *",
            last,
            Some(last),
            CronMissedFirePolicy::CatchUp,
        );

        let fires = compute_fire_times(&row, now, 2);

        assert_eq!(
            fires,
            vec![
                Utc.with_ymd_and_hms(2026, 5, 7, 12, 0, 5).unwrap(),
                Utc.with_ymd_and_hms(2026, 5, 7, 12, 0, 10).unwrap(),
            ]
        );
    }

    // ── MaintenanceBranchTracker (#242) ──────────────────────────────

    fn metrics_for_test() -> crate::metrics::AwaMetrics {
        crate::metrics::AwaMetrics::from_global()
    }

    fn database_url() -> String {
        std::env::var("DATABASE_URL")
            .unwrap_or_else(|_| "postgres://postgres:test@localhost:15432/awa_test".to_string())
    }

    fn db_test_mutex() -> &'static tokio::sync::Mutex<()> {
        static MUTEX: OnceLock<tokio::sync::Mutex<()>> = OnceLock::new();
        MUTEX.get_or_init(|| tokio::sync::Mutex::new(()))
    }

    async fn ensure_database_exists(url: &str) {
        let parts = url
            .rsplit_once('/')
            .expect("DATABASE_URL must include a database name");
        let database_name = parts.1.to_string();
        let admin_url = format!("{}/postgres", parts.0);
        let admin_pool = PgPoolOptions::new()
            .max_connections(1)
            .connect(&admin_url)
            .await
            .expect("Failed to connect to admin database for maintenance tests");
        let create_sql = format!("CREATE DATABASE {database_name}");
        match sqlx::query(audited_sql(create_sql))
            .execute(&admin_pool)
            .await
        {
            Ok(_) => {}
            Err(sqlx::Error::Database(db_err)) if db_err.code().as_deref() == Some("42P04") => {}
            Err(err) => panic!("Failed to create maintenance test database {database_name}: {err}"),
        }
    }

    async fn setup_pool(max_connections: u32) -> PgPool {
        let url = database_url();
        ensure_database_exists(&url).await;
        PgPoolOptions::new()
            .max_connections(max_connections)
            .acquire_timeout(Duration::from_secs(5))
            .connect(&url)
            .await
            .expect("Failed to connect to maintenance test database")
    }

    async fn reset_schema(pool: &PgPool) {
        sqlx::raw_sql("DROP SCHEMA IF EXISTS awa CASCADE")
            .execute(pool)
            .await
            .expect("Failed to drop awa schema");
    }

    #[tokio::test]
    async fn cleanup_releases_orphaned_unique_claims_then_rests() {
        let _guard = db_test_mutex().lock().await;
        let pool = setup_pool(4).await;
        reset_schema(&pool).await;
        migrations::run(&pool).await.expect("migrations");
        let runtime = crate::storage::QueueStorageRuntime::new(
            QueueStorageConfig::default(),
            Duration::from_millis(1000),
            Duration::from_millis(250),
        )
        .expect("queue storage runtime");
        runtime.store.install(&pool).await.expect("install");
        let service = MaintenanceService::new(
            pool.clone(),
            metrics_for_test(),
            Arc::new(AtomicBool::new(true)),
            Arc::new(AtomicBool::new(true)),
            CancellationToken::new(),
            Arc::new(Vec::new()),
            InFlightMap::default(),
            RuntimeStorage::QueueStorage(runtime),
            Arc::new(HashMap::new()),
            Arc::new(HashMap::new()),
        );
        let job = awa_model::prepare_raw_job_insert(
            "unique",
            serde_json::json!({}),
            awa_model::InsertOpts {
                unique: Some(awa_model::UniqueOpts::default()),
                ..Default::default()
            },
        )
        .expect("prepare");
        let live = awa_model::insert_prepared(&pool, &job)
            .await
            .expect("insert")
            .id;
        let orphan = |count: i64| {
            let pool = pool.clone();
            async move {
                sqlx::query(
                    "INSERT INTO awa.job_unique_claims (unique_key, job_id)
                     SELECT decode(md5(n::text), 'hex'), 1000000 + n
                     FROM generate_series(1, $1) AS n",
                )
                .bind(count)
                .execute(&pool)
                .await
                .expect("orphan claims");
            }
        };
        let owners = || async {
            sqlx::query_scalar::<_, i64>("SELECT job_id FROM awa.job_unique_claims ORDER BY 1")
                .fetch_all(&pool)
                .await
                .expect("owners")
        };

        // More than one batch.
        orphan(UNIQUE_CLAIM_CLEANUP_BATCH + 500).await;
        for _ in 0..20 {
            service.cleanup_unique_claims().await;
        }
        assert_eq!(owners().await, [live]);

        orphan(1).await;
        service.cleanup_unique_claims().await;
        assert_eq!(owners().await.len(), 2, "a finished pass rests");
        service.unique_claim_pass.lock().await.rest_until = None;
        service.cleanup_unique_claims().await;
        assert_eq!(owners().await, [live]);
    }

    /// One tick runs chunks until its budget is spent, its runtime no longer
    /// leads, or only jobs that another transaction holds are left.
    #[tokio::test]
    async fn a_batch_operation_tick_runs_chunks_until_its_budget_is_spent() {
        use awa_model::batch_operations::{
            submit_batch_operation, BatchOperationSpec, SubmitBatchOperation,
        };
        const PLENTY: Duration = Duration::from_secs(600);

        let _guard = db_test_mutex().lock().await;
        let pool = setup_pool(6).await;
        reset_schema(&pool).await;
        migrations::run(&pool).await.expect("migrations");
        let runtime = crate::storage::QueueStorageRuntime::new(
            QueueStorageConfig::default(),
            Duration::from_millis(1000),
            Duration::from_millis(250),
        )
        .expect("queue storage runtime");
        runtime.store.install(&pool).await.expect("install");
        let service = MaintenanceService::new(
            pool.clone(),
            metrics_for_test(),
            Arc::new(AtomicBool::new(true)),
            Arc::new(AtomicBool::new(true)),
            CancellationToken::new(),
            Arc::new(Vec::new()),
            InFlightMap::default(),
            RuntimeStorage::QueueStorage(runtime),
            Arc::new(HashMap::new()),
            Arc::new(HashMap::new()),
        );
        sqlx::query(
            "INSERT INTO awa.dlq_entries
                 (job_id, kind, queue, args, priority, run_lease, dlq_reason, original_run_lease)
             SELECT nextval('awa.job_id_seq'), 'dead', 'dead', '{}'::jsonb, 2, 1, 'seeded', 1
             FROM generate_series(1, 550)",
        )
        .execute(&pool)
        .await
        .expect("dead letters");
        let submit = |spec, queue: &'static str| {
            let filter = awa_model::JobFilter::new().queue(queue);
            submit_batch_operation(
                &pool,
                SubmitBatchOperation {
                    spec,
                    filter,
                    submitted_by: None,
                    allow_all: false,
                },
            )
        };
        submit(BatchOperationSpec::RetryFromDlq, "dead")
            .await
            .expect("submit");
        let left = || async {
            sqlx::query_scalar::<_, i64>("SELECT count(*) FROM awa.dlq_entries")
                .fetch_one(&pool)
                .await
                .expect("dead letters left")
        };
        let leading = CancellationToken::new();
        let over = CancellationToken::new();
        over.cancel();

        service
            .run_batch_operation_chunks(&leading, Duration::ZERO)
            .await;
        assert_eq!(left().await, 450, "a spent budget allows one chunk");
        service.run_batch_operation_chunks(&over, PLENTY).await;
        assert_eq!(left().await, 350, "a runtime that stopped leading stops");

        service.run_batch_operation_chunks(&leading, PLENTY).await;
        assert_eq!(left().await, 0);

        // A retry passes over a failed job that another transaction holds.
        let ids: Vec<i64> = sqlx::query_scalar(
            "INSERT INTO awa.done_entries
                 (ready_slot, ready_generation, job_id, kind, queue, args, state, priority,
                  attempt, run_lease, max_attempts, lane_seq, enqueue_shard, run_at,
                  finalized_at, created_at)
             SELECT 0, 0, nextval('awa.job_id_seq'), 'failed', 'failed', '{}'::jsonb, 'failed', 2,
                    1, 1, 25, n, 0, now(), now(), now()
             FROM generate_series(1, 150) AS n
             RETURNING job_id",
        )
        .fetch_all(&pool)
        .await
        .expect("failed jobs");
        let mut holder = pool.begin_read_committed().await.expect("holder");
        sqlx::query("SELECT 1 FROM awa.done_entries WHERE job_id = $1 FOR UPDATE")
            .bind(ids[0])
            .execute(holder.as_mut())
            .await
            .expect("hold a failed job");
        submit(BatchOperationSpec::Retry, "failed")
            .await
            .expect("submit");
        let operations = || async {
            sqlx::query_as::<_, (String, i64)>(
                "SELECT state, processed FROM awa.batch_operations ORDER BY submitted_at",
            )
            .fetch_all(&pool)
            .await
            .expect("operations")
        };
        tokio::time::timeout(
            Duration::from_secs(60),
            service.run_batch_operation_chunks(&leading, PLENTY),
        )
        .await
        .expect("a tick ends when only held jobs are left");
        assert_eq!(
            operations().await,
            [("completed".to_owned(), 550), ("running".to_owned(), 149)]
        );
        holder.rollback().await.expect("release the failed job");
        service.run_batch_operation_chunks(&leading, PLENTY).await;
        assert_eq!(operations().await[1], ("completed".to_owned(), 150));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn queue_storage_metrics_query_uses_bounded_observability_path() {
        let _guard = db_test_mutex().lock().await;
        let pool = setup_pool(4).await;
        reset_schema(&pool).await;
        migrations::run(&pool)
            .await
            .expect("migrations should succeed");

        let store = QueueStorage::new(QueueStorageConfig::default()).expect("queue storage");
        store.install(&pool).await.expect("queue storage install");

        let runtime = crate::storage::QueueStorageRuntime::new(
            QueueStorageConfig::default(),
            Duration::from_millis(1000),
            Duration::from_millis(250),
        )
        .expect("queue storage runtime");
        let service = MaintenanceService::new(
            pool,
            metrics_for_test(),
            Arc::new(AtomicBool::new(true)),
            Arc::new(AtomicBool::new(true)),
            CancellationToken::new(),
            Arc::new(Vec::new()),
            InFlightMap::default(),
            RuntimeStorage::QueueStorage(runtime.clone()),
            Arc::new(HashMap::new()),
            Arc::new(HashMap::new()),
        );

        let mut receipt_lock_tx = service
            .pool
            .begin_read_committed()
            .await
            .expect("begin receipt lock transaction");
        sqlx::query(
            "LOCK TABLE awa.lease_claims, awa.lease_claim_batches, awa.lease_claim_closures, awa.lease_claim_closure_batches IN ACCESS EXCLUSIVE MODE",
        )
        .execute(receipt_lock_tx.as_mut())
        .await
        .expect("lock receipt tables");

        tokio::time::timeout(
            Duration::from_secs(3),
            service.publish_queue_storage_health_metrics(&runtime),
        )
        .await
        .expect("queue-storage metrics must not wait on receipt tables");

        receipt_lock_tx
            .rollback()
            .await
            .expect("release receipt table locks");
    }

    /// A canonical promotion pass whose first batch meets a unique duplicate
    /// cancels it and goes on to promote the rest of a backlog larger than
    /// one batch.
    /// A conflicted per-row rescue releases its row lock before the
    /// duplicate cancellation runs, so the attempt can heartbeat in between.
    /// The cancellation rechecks the rescue's condition and leaves a
    /// refreshed attempt running.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn canonical_rescue_duplicate_cancellation_leaves_a_refreshed_attempt_running() {
        let _guard = db_test_mutex().lock().await;
        let pool = setup_pool(4).await;
        reset_schema(&pool).await;
        migrations::run(&pool)
            .await
            .expect("migrations should succeed");

        let id: i64 = sqlx::query_scalar(
            r#"
            INSERT INTO awa.jobs_hot (
                kind, queue, args, state, priority, attempt, max_attempts,
                run_at, heartbeat_at, attempted_at, created_at, errors, metadata,
                tags, unique_key, unique_states, run_lease
            )
            VALUES (
                'rescue_recheck', 'rescue_recheck', '{}'::jsonb, 'running', 2, 1, 25,
                now(), now(), now(), now(), ARRAY[]::jsonb[], '{}'::jsonb,
                ARRAY[]::text[], NULL, NULL, 1
            )
            RETURNING id
            "#,
        )
        .fetch_one(&pool)
        .await
        .expect("seed running attempt");

        let service = MaintenanceService::new(
            pool.clone(),
            metrics_for_test(),
            Arc::new(AtomicBool::new(true)),
            Arc::new(AtomicBool::new(true)),
            CancellationToken::new(),
            Arc::new(Vec::new()),
            InFlightMap::default(),
            RuntimeStorage::Canonical,
            Arc::new(HashMap::new()),
            Arc::new(HashMap::new()),
        );
        let cancel = || {
            service.cancel_unique_conflicted_job(
                id,
                "running",
                HEARTBEAT_RESCUE_ELIGIBLE,
                Some(60_000),
                RESCUED_STALE_DUPLICATE_ERROR,
            )
        };
        let state = || async {
            sqlx::query_scalar::<_, String>("SELECT state::text FROM awa.jobs_hot WHERE id = $1")
                .bind(id)
                .fetch_one(&pool)
                .await
                .expect("job state")
        };

        let refreshed = cancel().await.expect("cancel a refreshed attempt");
        assert!(refreshed.is_none(), "a fresh heartbeat is not rescued");
        assert_eq!(state().await, "running");

        sqlx::query(
            "UPDATE awa.jobs_hot SET heartbeat_at = now() - interval '10 minutes' WHERE id = $1",
        )
        .bind(id)
        .execute(&pool)
        .await
        .expect("make the heartbeat stale");
        let stale = cancel()
            .await
            .expect("cancel a stale attempt")
            .expect("a stale attempt is cancelled");
        assert_eq!(stale.state, JobState::Cancelled);
        assert_eq!(state().await, "cancelled");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn canonical_promotion_pass_continues_past_a_batch_with_a_duplicate() {
        let _guard = db_test_mutex().lock().await;
        let pool = setup_pool(4).await;
        reset_schema(&pool).await;
        crate::test_support::migrate_to_canonical(&pool).await;

        let queue = "canonical_promote_backlog";
        let due = Utc::now() - chrono::Duration::seconds(60);
        let unique = Some(awa_model::UniqueOpts {
            states: 1 << JobState::Available.bit_position(),
            ..Default::default()
        });
        let job = |n: i64, run_at, unique| awa_model::InsertParams {
            kind: "canonical_promote_backlog".to_string(),
            args: serde_json::json!({ "n": n }),
            opts: awa_model::InsertOpts {
                queue: queue.to_string(),
                run_at,
                unique,
                ..Default::default()
            },
        };
        let duplicate = awa_model::insert_many(
            &pool,
            &[job(
                0,
                Some(due - chrono::Duration::seconds(1)),
                unique.clone(),
            )],
        )
        .await
        .expect("insert duplicate")[0]
            .id;
        let holder = awa_model::insert_many(&pool, &[job(0, None, unique)])
            .await
            .expect("insert holder")[0]
            .id;
        let backlog = PROMOTE_BATCH_SIZE + 100;
        let rows: Vec<_> = (1..=backlog).map(|n| job(n, Some(due), None)).collect();
        for chunk in rows.chunks(1_000) {
            awa_model::insert_many(&pool, chunk)
                .await
                .expect("insert backlog");
        }

        let service = MaintenanceService::new(
            pool.clone(),
            metrics_for_test(),
            Arc::new(AtomicBool::new(true)),
            Arc::new(AtomicBool::new(true)),
            CancellationToken::new(),
            Arc::new(Vec::new()),
            InFlightMap::default(),
            RuntimeStorage::Canonical,
            Arc::new(HashMap::new()),
            Arc::new(HashMap::new()),
        );
        let mut queues = HashSet::new();
        let promoted = service
            .promote_canonical_due("scheduled", &mut queues)
            .await
            .expect("one promotion pass");
        assert_eq!(promoted as i64, backlog);

        let scheduled: i64 =
            sqlx::query_scalar("SELECT count(*) FROM awa.scheduled_jobs WHERE queue = $1")
                .bind(queue)
                .fetch_one(&pool)
                .await
                .expect("scheduled count");
        assert_eq!(scheduled, 0);
        let states: Vec<(i64, String)> =
            sqlx::query_as("SELECT id, state::text FROM awa.jobs WHERE id IN ($1, $2) ORDER BY id")
                .bind(duplicate)
                .bind(holder)
                .fetch_all(&pool)
                .await
                .expect("states");
        assert_eq!(
            states,
            vec![
                (duplicate, "cancelled".to_string()),
                (holder, "available".to_string())
            ]
        );
    }

    type ConflictHook = (
        tokio::sync::oneshot::Sender<()>,
        tokio::sync::oneshot::Receiver<()>,
    );

    /// Pauses per-row canonical promotion of a registered job right after its
    /// promotion fails with a unique conflict and before it is cancelled.
    static PER_ROW_CONFLICT_HOOKS: std::sync::Mutex<Option<HashMap<i64, ConflictHook>>> =
        std::sync::Mutex::new(None);

    pub(super) async fn per_row_conflict_hook(job_id: i64) {
        let hook = PER_ROW_CONFLICT_HOOKS
            .lock()
            .expect("hook registry")
            .as_mut()
            .and_then(|hooks| hooks.remove(&job_id));
        if let Some((reached, resume)) = hook {
            let _ = reached.send(());
            let _ = resume.await;
        }
    }

    /// A due duplicate postponed between its promotion conflict and its
    /// cancellation must not be cancelled at its new, future `run_at`. The
    /// per-row promotion holds the due row's lock from before the conflict
    /// until the cancellation commits, so the postponement waits on it and
    /// then finds the row gone; it cannot land in between.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn canonical_per_row_promotion_does_not_cancel_a_row_postponed_after_its_conflict() {
        let _guard = db_test_mutex().lock().await;
        let pool = setup_pool(4).await;
        reset_schema(&pool).await;
        crate::test_support::migrate_to_canonical(&pool).await;

        let queue = "canonical_promote_postponed";
        let unique = Some(awa_model::UniqueOpts {
            states: 1 << JobState::Available.bit_position(),
            ..Default::default()
        });
        let job = |run_at| awa_model::InsertParams {
            kind: "canonical_promote_postponed".to_string(),
            args: serde_json::json!({ "n": 1 }),
            opts: awa_model::InsertOpts {
                queue: queue.to_string(),
                run_at,
                unique: unique.clone(),
                ..Default::default()
            },
        };
        let duplicate = awa_model::insert_many(
            &pool,
            &[job(Some(Utc::now() - chrono::Duration::seconds(60)))],
        )
        .await
        .expect("insert duplicate")[0]
            .id;
        let holder = awa_model::insert_many(&pool, &[job(None)])
            .await
            .expect("insert holder")[0]
            .id;

        let (reached_tx, reached_rx) = tokio::sync::oneshot::channel();
        let (resume_tx, resume_rx) = tokio::sync::oneshot::channel();
        PER_ROW_CONFLICT_HOOKS
            .lock()
            .expect("hook registry")
            .get_or_insert_with(HashMap::new)
            .insert(duplicate, (reached_tx, resume_rx));

        let service = MaintenanceService::new(
            pool.clone(),
            metrics_for_test(),
            Arc::new(AtomicBool::new(true)),
            Arc::new(AtomicBool::new(true)),
            CancellationToken::new(),
            Arc::new(Vec::new()),
            InFlightMap::default(),
            RuntimeStorage::Canonical,
            Arc::new(HashMap::new()),
            Arc::new(HashMap::new()),
        );
        let promotion =
            tokio::spawn(async move { service.promote_canonical_per_row("scheduled").await });
        tokio::time::timeout(Duration::from_secs(10), reached_rx)
            .await
            .expect("promotion reaches the conflict")
            .expect("hook fired");

        // Postpone the row by an hour from another connection.
        let postpone_pool = pool.clone();
        let postpone = tokio::spawn(async move {
            sqlx::query(
                "UPDATE awa.scheduled_jobs SET run_at = now() + interval '1 hour' WHERE id = $1",
            )
            .bind(duplicate)
            .execute(&postpone_pool)
            .await
            .expect("postpone")
            .rows_affected()
        });
        // Wait until the postponement has committed or is waiting on a lock.
        let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
        let mut postpone_waited = false;
        while !postpone.is_finished() {
            postpone_waited = sqlx::query_scalar(
                r#"
                SELECT EXISTS (
                    SELECT 1 FROM pg_stat_activity
                    WHERE wait_event_type = 'Lock'
                      AND query LIKE 'UPDATE awa.scheduled_jobs SET run_at%'
                )
                "#,
            )
            .fetch_one(&pool)
            .await
            .expect("lock wait probe");
            if postpone_waited {
                break;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "postponement neither committed nor waited"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        resume_tx.send(()).expect("resume promotion");

        let (promoted, _, cancelled) = promotion
            .await
            .expect("promotion task")
            .expect("per-row promotion");
        let postponed_rows = tokio::time::timeout(Duration::from_secs(10), postpone)
            .await
            .expect("postponement finishes once promotion commits")
            .expect("postpone task");
        let (state, run_at): (String, DateTime<Utc>) =
            sqlx::query_as("SELECT state::text, run_at FROM awa.jobs WHERE id = $1")
                .bind(duplicate)
                .fetch_one(&pool)
                .await
                .expect("duplicate state");

        assert!(
            !(state == "cancelled" && postponed_rows == 1),
            "a row postponed to {run_at} after its conflict was cancelled anyway"
        );
        // The lock held across the conflict makes the postponement wait, and
        // the cancellation of the still-due row commits first.
        assert!(postpone_waited, "the postponement waits on the row lock");
        assert_eq!(postponed_rows, 0, "the postponement finds the row gone");
        assert_eq!(state, "cancelled");
        assert_eq!(promoted, 0);
        assert_eq!(
            cancelled.iter().map(|row| row.id).collect::<Vec<_>>(),
            vec![duplicate]
        );
        let holder_state: String =
            sqlx::query_scalar("SELECT state::text FROM awa.jobs WHERE id = $1")
                .bind(holder)
                .fetch_one(&pool)
                .await
                .expect("holder state");
        assert_eq!(holder_state, "available");
    }

    /// A lane waiter commits its cancellations between ticks. A later tick
    /// that finds nothing due still delivers them: the `Cancelled` event
    /// fires and the promoter's buffer is empty afterwards.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn promotion_tick_with_nothing_due_delivers_a_waiters_cancellations() {
        let _guard = db_test_mutex().lock().await;
        let pool = setup_pool(4).await;
        reset_schema(&pool).await;
        migrations::run(&pool)
            .await
            .expect("migrations should succeed");
        let store = Arc::new(QueueStorage::new(QueueStorageConfig::default()).expect("store"));
        store.install(&pool).await.expect("queue storage install");

        let kind = "promotion_waiter_drain";
        let row = awa_model::insert_many(
            &pool,
            &[awa_model::InsertParams {
                kind: kind.to_string(),
                args: serde_json::json!({}),
                opts: awa_model::InsertOpts {
                    queue: "promotion_waiter_drain".to_string(),
                    ..Default::default()
                },
            }],
        )
        .await
        .expect("insert")
        .remove(0);
        let job_id = row.id;

        let (events_tx, mut events_rx) = tokio::sync::mpsc::unbounded_channel();
        let handler: crate::events::BoxedUntypedEventHandler = Arc::new(move |event| {
            let events_tx = events_tx.clone();
            Box::pin(async move {
                if let crate::events::UntypedJobEvent::Cancelled { job, .. } = event {
                    let _ = events_tx.send(job.id);
                }
            })
        });
        let service = MaintenanceService::new(
            pool.clone(),
            metrics_for_test(),
            Arc::new(AtomicBool::new(true)),
            Arc::new(AtomicBool::new(true)),
            CancellationToken::new(),
            Arc::new(Vec::new()),
            InFlightMap::default(),
            RuntimeStorage::Canonical,
            Arc::new(HashMap::new()),
            Arc::new(HashMap::from([(kind.to_string(), vec![handler])])),
        );
        let promoters = LeaderPromoters {
            primary: Some(QueueStoragePromoter::new(
                pool.clone(),
                store,
                metrics_for_test(),
            )),
            standby: None,
        };
        // What a lane waiter does once its lane commits a cancellation.
        record_cancelled(
            &promoters.primary.as_ref().expect("primary").cancelled,
            vec![row],
        );
        let due: bool = sqlx::query_scalar(audited_sql(promoters.due_probe_sql()))
            .fetch_one(&pool)
            .await
            .expect("due probe");
        assert!(!due, "nothing is due");

        service.promote_scheduled(&promoters).await;
        let delivered = tokio::time::timeout(Duration::from_secs(5), events_rx.recv())
            .await
            .expect("the buffered cancellation is delivered")
            .expect("event channel open");
        assert_eq!(delivered, job_id);
        assert!(promoters
            .primary
            .as_ref()
            .expect("primary")
            .take_cancelled()
            .is_empty());
    }

    /// Live reports decide, any `true` among them wins, and a queue without a
    /// live worker follows its latest report.
    #[tokio::test]
    async fn rescue_dlq_policy_prefers_live_reports() {
        let base_url = database_url();
        let url = format!("{}_rescue_dlq_policy", base_url.trim_end_matches('/'));
        ensure_database_exists(&url).await;
        let pool = PgPoolOptions::new()
            .max_connections(2)
            .connect(&url)
            .await
            .expect("connect");
        awa_model::migrations::run(&pool).await.expect("migrate");
        let mut tx = pool.begin().await.expect("begin");
        sqlx::query("DELETE FROM awa.runtime_instances")
            .execute(&mut *tx)
            .await
            .expect("clear reports");
        for (age_secs, reports) in [
            (0, r#"{"mixed": false, "turned_off": false, "unset": null}"#),
            (0, r#"{"mixed": true}"#),
            (600, r#"{"turned_off": true, "gone": true}"#),
            (900, r#"{"gone": false}"#),
        ] {
            sqlx::query(
                r#"
                INSERT INTO awa.runtime_instances (
                    instance_id, pid, version, started_at, last_seen_at,
                    snapshot_interval_ms, healthy, postgres_connected,
                    poll_loop_alive, heartbeat_alive, shutting_down, leader, queues
                )
                SELECT gen_random_uuid(), 1, 'test', now(),
                       now() - $1 * interval '1 second',
                       10000, TRUE, TRUE, TRUE, TRUE, FALSE, FALSE,
                       jsonb_agg(jsonb_build_object(
                           'queue', key,
                           'config', jsonb_build_object('dlq_enabled', value)))
                FROM jsonb_each($2::jsonb)
                "#,
            )
            .bind(age_secs)
            .bind(reports)
            .execute(&mut *tx)
            .await
            .expect("insert report");
        }
        let mut reported: Vec<(String, bool)> = sqlx::query_as(RESCUE_DLQ_POLICY_SQL)
            .fetch_all(&mut *tx)
            .await
            .expect("read reports");
        reported.sort();
        assert_eq!(
            reported,
            [
                ("gone".to_string(), true),
                ("mixed".to_string(), true),
                ("turned_off".to_string(), false),
            ]
        );
    }

    /// #456 mirror: a queue-storage-resolved maintenance leader must keep
    /// rescuing stuck canonical rows until finalize — the drain-only
    /// runtimes that execute them may no longer hold leadership, and
    /// unrescued rows pin `canonical_live_backlog` above zero.
    ///
    /// Runs on its own database: it holds the storage transition in
    /// `mixed_transition` with live canonical rows, which would trip the
    /// ADR-037 migrate gate for tests sharing the default database.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn queue_storage_leader_rescues_canonical_plane() {
        let base_url = database_url();
        let url = format!("{}_rescue_mirror", base_url.trim_end_matches('/'));
        ensure_database_exists(&url).await;
        let pool = PgPoolOptions::new()
            .max_connections(4)
            .acquire_timeout(Duration::from_secs(5))
            .connect(&url)
            .await
            .expect("Failed to connect to rescue-mirror test database");
        reset_schema(&pool).await;
        migrations::run(&pool)
            .await
            .expect("migrations should succeed");

        let store = QueueStorage::new(QueueStorageConfig::default()).expect("queue storage");
        store.install(&pool).await.expect("queue storage install");

        // A fresh install auto-finalizes straight to queue storage, but the
        // scenario under test is a *mixed transition*: canonical rows still
        // live while routing has flipped. Rewind to canonical, seed the
        // stuck rows, then drive prepare → mixed_transition the way the
        // staged-upgrade SQL does.
        sqlx::query(
            r#"
            UPDATE awa.storage_transition_state
            SET current_engine = 'canonical',
                prepared_engine = NULL,
                state = 'canonical',
                transition_epoch = transition_epoch + 1,
                details = '{}'::jsonb,
                updated_at = now(),
                finalized_at = NULL
            WHERE singleton
            "#,
        )
        .execute(&pool)
        .await
        .expect("rewind transition state to canonical");

        // A canonical job whose worker died mid-run…
        let stale_running: i64 = sqlx::query_scalar(
            r#"
            INSERT INTO awa.jobs_hot (kind, queue, state, attempt, heartbeat_at, attempted_at)
            VALUES ('rescue_mirror', 'rescue_mirror_q', 'running', 1, now() - interval '1 hour', now())
            RETURNING id
            "#,
        )
        .fetch_one(&pool)
        .await
        .expect("seed stale canonical running job");

        // …and one parked on a callback that has timed out. Callback-carrying
        // jobs never migrate off the canonical plane during a transition, so
        // this sweep has no other owner once drain-only runtimes lose
        // leadership.
        let expired_callback: i64 = sqlx::query_scalar(
            r#"
            INSERT INTO awa.jobs_hot (
                kind, queue, state, attempt, attempted_at,
                callback_id, callback_timeout_at
            )
            VALUES (
                'rescue_mirror', 'rescue_mirror_q', 'waiting_external', 1, now(),
                gen_random_uuid(), now() - interval '1 hour'
            )
            RETURNING id
            "#,
        )
        .fetch_one(&pool)
        .await
        .expect("seed expired-callback canonical job");

        sqlx::query(
            r#"
            INSERT INTO awa.runtime_instances (
                instance_id, hostname, pid, version, storage_capability,
                transition_role, started_at, last_seen_at, snapshot_interval_ms,
                healthy, postgres_connected, poll_loop_alive, heartbeat_alive,
                maintenance_alive, shutting_down, leader, global_max_workers,
                queues, queue_descriptor_hashes, job_kind_descriptor_hashes
            )
            VALUES (
                gen_random_uuid(), 'rescue-mirror-test', 0, '0.0.0-test',
                'queue_storage', 'queue_storage_target',
                now(), now(), 5000, TRUE, TRUE, TRUE, TRUE, TRUE,
                FALSE, FALSE, 1,
                '[]'::jsonb, '[]'::jsonb, '[]'::jsonb
            )
            "#,
        )
        .execute(&pool)
        .await
        .expect("stamp queue_storage_target runtime");
        sqlx::query("SELECT awa.storage_prepare('queue_storage', '{\"schema\": \"awa\"}'::jsonb)")
            .execute(&pool)
            .await
            .expect("storage_prepare");
        sqlx::query("SELECT awa.storage_enter_mixed_transition()")
            .execute(&pool)
            .await
            .expect("storage_enter_mixed_transition");

        let runtime = crate::storage::QueueStorageRuntime::new(
            QueueStorageConfig::default(),
            Duration::from_millis(1000),
            Duration::from_millis(250),
        )
        .expect("queue storage runtime");
        let service = MaintenanceService::new(
            pool.clone(),
            metrics_for_test(),
            Arc::new(AtomicBool::new(true)),
            Arc::new(AtomicBool::new(true)),
            CancellationToken::new(),
            Arc::new(Vec::new()),
            InFlightMap::default(),
            RuntimeStorage::QueueStorage(runtime),
            Arc::new(HashMap::new()),
            Arc::new(HashMap::new()),
        );

        service
            .rescue_stale_heartbeats(RescueTickOrigin::Backlog)
            .await;
        service
            .rescue_expired_callbacks(RescueTickOrigin::Backlog)
            .await;

        // Post-flip the `awa.jobs` view exposes only the queue-storage
        // plane, so assert against the physical canonical tables: both
        // rescues move `retryable` rows into `scheduled_jobs`.
        let state: String =
            sqlx::query_scalar("SELECT state::text FROM awa.scheduled_jobs WHERE id = $1")
                .bind(stale_running)
                .fetch_one(&pool)
                .await
                .expect("read rescued stale-heartbeat job");
        assert_eq!(state, "retryable");

        let (state, callback_id): (String, Option<uuid::Uuid>) =
            sqlx::query_as("SELECT state::text, callback_id FROM awa.scheduled_jobs WHERE id = $1")
                .bind(expired_callback)
                .fetch_one(&pool)
                .await
                .expect("read rescued callback job");
        assert_eq!(state, "retryable");
        assert_eq!(callback_id, None, "rescue must clear the callback park");

        let leftover: i64 =
            sqlx::query_scalar("SELECT count(*) FROM awa.jobs_hot WHERE kind = 'rescue_mirror'")
                .fetch_one(&pool)
                .await
                .expect("count leftover canonical hot rows");
        assert_eq!(leftover, 0, "no stuck canonical rows may remain");
    }

    /// A queue/state whose due work was recorded, and which then drops out
    /// of both the queue list and the due rows, is recorded once more at 0,
    /// so its gauges do not keep the last depth and lag.
    #[test]
    fn due_gauges_of_a_vanished_queue_fall_back_to_zero() {
        let mut recorded = HashSet::new();
        let mut due = DueWork::default();
        due.add("canonical_only".into(), "scheduled".into(), 3, 600.0);
        let mut first = due.points(std::iter::once("kept".to_string()), &mut recorded);
        first.sort_by(|a, b| (&a.0, &a.1).cmp(&(&b.0, &b.1)));
        assert_eq!(
            first,
            vec![
                ("canonical_only".into(), "scheduled".into(), 3, 600.0),
                ("kept".into(), "retryable".into(), 0, 0.0),
                ("kept".into(), "scheduled".into(), 0, 0.0),
            ]
        );

        let mut second =
            DueWork::default().points(std::iter::once("kept".to_string()), &mut recorded);
        second.sort_by(|a, b| (&a.0, &a.1).cmp(&(&b.0, &b.1)));
        assert_eq!(
            second,
            vec![
                ("canonical_only".into(), "scheduled".into(), 0, 0.0),
                ("kept".into(), "retryable".into(), 0, 0.0),
                ("kept".into(), "scheduled".into(), 0, 0.0),
            ],
            "the vanished queue is set back to 0"
        );

        let third = DueWork::default().points(std::iter::empty(), &mut recorded);
        assert_eq!(
            third.len(),
            2,
            "each key is zeroed once after it vanishes: {third:?}"
        );
        assert!(DueWork::default()
            .points(std::iter::empty(), &mut recorded)
            .is_empty());
    }

    #[test]
    fn branch_tracker_initial_state_has_no_history() {
        let tracker = MaintenanceBranchTracker::new();
        assert_eq!(tracker.snapshot("promote_scheduled"), None);
    }

    #[test]
    fn branch_tracker_finish_records_last_duration() {
        let tracker = MaintenanceBranchTracker::new();
        let metrics = metrics_for_test();
        let timer = tracker
            .try_begin("promote_scheduled", Duration::from_secs(1), &metrics)
            .expect("first tick should not be skipped");
        // Body would run here in production; for the test we just finish.
        timer.finish();
        let (last_duration, is_delayed) = tracker
            .snapshot("promote_scheduled")
            .expect("snapshot should exist after one finish");
        assert!(last_duration.is_some());
        assert!(
            !is_delayed,
            "first tick has no prior duration → not delayed"
        );
    }

    #[test]
    fn branch_tracker_ages_a_run_until_it_finishes() {
        let tracker = MaintenanceBranchTracker::new();
        let metrics = metrics_for_test();
        assert!(tracker.running_ages(Instant::now()).is_empty());

        let timer = tracker
            .try_begin("cleanup", Duration::from_secs(60), &metrics)
            .expect("first tick should not be skipped");
        let later = timer.started_at + Duration::from_secs(90);
        assert_eq!(
            tracker.running_ages(later),
            vec![("cleanup", Duration::from_secs(90))]
        );

        timer.finish();
        assert_eq!(
            tracker.running_ages(later),
            vec![("cleanup", Duration::ZERO)],
            "a finished run has to read zero, or the gauge would keep its last age"
        );
    }

    /// Drive `n` consecutive ticks on a virtual clock that advances by
    /// `tick_interval` before each one. When the body would have run
    /// (`try_begin_at` returns Some), call `record_finish` with
    /// `body_duration` to simulate the body completing in that time.
    /// When the body is skipped (cooldown returns None), `last_duration`
    /// is intentionally NOT updated — matching production where a
    /// skipped tick doesn't produce a new sample. Returns one bool per
    /// tick: true if the body ran, false if it was skipped.
    ///
    /// This helper does NOT seed `last_duration` itself. Tests that need
    /// an initial sample (e.g., to drive the very first overrun
    /// observation) must call `seed_last_duration` first.
    fn replay_ticks(
        tracker: &MaintenanceBranchTracker,
        clock: &mut Instant,
        branch: &'static str,
        body_duration: Duration,
        tick_interval: Duration,
        n: u32,
    ) -> Vec<bool> {
        let metrics = metrics_for_test();
        let mut ran = Vec::with_capacity(n as usize);
        for _ in 0..n {
            *clock += tick_interval;
            let did_run = tracker
                .try_begin_at(branch, tick_interval, &metrics, true, *clock)
                .is_some();
            ran.push(did_run);
            if did_run {
                tracker.record_finish(branch, body_duration);
            }
        }
        ran
    }

    /// Explicitly seed `last_duration` as if a prior body completed in
    /// `dur`. Use to set up the initial state for tests that need
    /// the first `try_begin` to see a sample.
    fn seed_last_duration(tracker: &MaintenanceBranchTracker, branch: &'static str, dur: Duration) {
        tracker
            .branches
            .lock()
            .unwrap()
            .entry(branch)
            .or_default()
            .last_duration = Some(dur);
    }

    const TICK_100MS: Duration = Duration::from_millis(100);

    /// Tracker for "cleanup" driven through the K-th overrun, so the next
    /// tick falls inside the armed cooldown. Returns the tracker, the
    /// virtual clock at the flip, and the cooldown deadline it armed.
    fn tracker_flipped_by_250ms_bodies() -> (MaintenanceBranchTracker, Instant, Instant) {
        let tracker = MaintenanceBranchTracker::new();
        let mut clock = Instant::now();
        seed_last_duration(&tracker, "cleanup", Duration::from_millis(250));
        replay_ticks(
            &tracker,
            &mut clock,
            "cleanup",
            Duration::from_millis(250),
            TICK_100MS,
            OVERRUN_HYSTERESIS_K,
        );
        let (deadline, _, _) = tracker.cooldown_snapshot("cleanup").expect("snapshot");
        let deadline = deadline.expect("flip arms a cooldown");
        (tracker, clock, deadline)
    }

    #[test]
    fn branch_tracker_single_overrun_does_not_flip() {
        // A single overrun sample (clearly above the upper threshold)
        // shouldn't flip is_delayed — K-consecutive is required.
        let tracker = MaintenanceBranchTracker::new();
        let mut clock = Instant::now();
        seed_last_duration(&tracker, "cleanup", Duration::from_millis(200));
        replay_ticks(
            &tracker,
            &mut clock,
            "cleanup",
            Duration::from_millis(200), // upper threshold for 100ms tick is 150
            TICK_100MS,
            1,
        );
        assert!(
            !tracker.snapshot("cleanup").unwrap().1,
            "single overrun must not flip is_delayed (K=3 required)"
        );
    }

    #[test]
    fn branch_tracker_deadband_sample_does_not_advance_counters() {
        // Samples between LOWER (70ms) and UPPER (150ms) of a 100ms
        // tick — e.g., 101ms — must NOT advance either counter. This
        // is the fix the bench post-mortem prescribed: 49ms-vs-51ms
        // flap at the boundary no longer accumulates toward a flip.
        let tracker = MaintenanceBranchTracker::new();
        let mut clock = Instant::now();
        seed_last_duration(&tracker, "cleanup", Duration::from_millis(101));
        replay_ticks(
            &tracker,
            &mut clock,
            "cleanup",
            Duration::from_millis(101),
            TICK_100MS,
            5,
        );
        let (cooldown_until, overrun, ontime) =
            tracker.cooldown_snapshot("cleanup").expect("snapshot");
        assert!(
            cooldown_until.is_none(),
            "deadband samples should not arm cooldown"
        );
        assert_eq!(overrun, 0, "deadband sample 101ms must not advance overrun");
        assert_eq!(ontime, 0, "deadband sample 101ms must not advance ontime");
    }

    #[test]
    fn branch_tracker_k_consecutive_overruns_flips_and_arms_cooldown() {
        // After K=3 consecutive samples clearly above UPPER, flip to
        // delayed AND arm cooldown. The third try_begin consumes the
        // K-th sample, crosses the threshold, and returns None (the
        // flip-tick skips the body so we don't immediately do more
        // expensive work).
        let tracker = MaintenanceBranchTracker::new();
        let mut clock = Instant::now();
        seed_last_duration(&tracker, "cleanup", Duration::from_millis(250));
        let ran = replay_ticks(
            &tracker,
            &mut clock,
            "cleanup",
            Duration::from_millis(250),
            TICK_100MS,
            OVERRUN_HYSTERESIS_K,
        );
        assert_eq!(ran, vec![true, true, false], "flip-tick skips body");
        let (cooldown_until, overrun, _) = tracker.cooldown_snapshot("cleanup").expect("snapshot");
        assert!(tracker.snapshot("cleanup").unwrap().1, "flipped to delayed");
        assert_eq!(overrun, OVERRUN_HYSTERESIS_K);
        // The cooldown is a wall-clock duration paced by the offending
        // body: 2 × 250ms from the flip tick.
        assert_eq!(
            cooldown_until,
            Some(clock + Duration::from_millis(500)),
            "cooldown is 2× the overrunning body, from the flip"
        );
    }

    /// A branch whose body always overruns keeps a bounded duty cycle:
    /// each post-cooldown run re-arms a duration-paced cooldown, so the
    /// body still executes roughly every `3×duration` of wall time —
    /// never once per many seconds. This is the regression shape behind
    /// the starved deadline-rescue sweep: a ~250ms sweep on a 100ms
    /// interval must keep rescuing.
    #[test]
    fn branch_tracker_persistent_overrun_keeps_bounded_duty_cycle() {
        let (tracker, mut clock, _) = tracker_flipped_by_250ms_bodies();

        // 40 further 100ms ticks (4s) with every executed body still
        // overrunning.
        let ran = replay_ticks(
            &tracker,
            &mut clock,
            "cleanup",
            Duration::from_millis(250),
            TICK_100MS,
            40,
        );
        let executed = ran.iter().filter(|&&r| r).count();
        assert!(
            executed >= 5,
            "an always-overrunning branch must keep a ~1-in-6 duty cycle, ran {executed}/40"
        );
    }

    /// Pathologically long bodies clamp at BRANCH_COOLDOWN_MAX.
    #[test]
    fn branch_tracker_cooldown_clamps_at_cap() {
        let tracker = MaintenanceBranchTracker::new();
        let mut clock = Instant::now();
        seed_last_duration(&tracker, "cleanup", Duration::from_secs(60));
        replay_ticks(
            &tracker,
            &mut clock,
            "cleanup",
            Duration::from_secs(60),
            TICK_100MS,
            OVERRUN_HYSTERESIS_K,
        );
        let (cooldown_until, _, _) = tracker.cooldown_snapshot("cleanup").expect("snapshot");
        assert_eq!(
            cooldown_until,
            Some(clock + BRANCH_COOLDOWN_MAX),
            "cap bounds the cooldown"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn ordinary_rescue_ticks_survive_jitter_and_revisit_finished_slots() {
        let interval = Duration::from_secs(30);
        let mut timer = RescueTimer::new(interval);
        timer.tick().await;
        let mut cadence = RescueHeartbeatCadence::default();
        let mut sweep = RescueSweep::default();
        tokio::time::advance(interval + Duration::from_millis(2)).await;
        let first_origin = timer.tick().await;
        assert_eq!(first_origin, RescueTickOrigin::Ordinary);
        let first_start = tokio::time::Instant::now().into_std();
        assert_eq!(
            cadence.select(first_start, interval, None, first_origin),
            Some(None)
        );
        sweep.revisit(first_start, interval, first_origin);
        let stamp = Utc::now();
        for (slot, saturated) in [(0, false), (1, true)] {
            sweep.observe(RescueScanProgress {
                slot,
                cursors: vec![awa_model::RescueScanCursor {
                    position: Some((stamp, 100, 1)),
                    saturated,
                }],
            });
        }
        assert_eq!(sweep.idle_slots, vec![0]);
        tokio::time::advance(interval - Duration::from_millis(2)).await;
        let next_origin = timer.tick().await;
        let next_start = tokio::time::Instant::now().into_std();
        assert_eq!(
            next_start.duration_since(first_start),
            interval - Duration::from_millis(2)
        );
        assert_eq!(next_origin, RescueTickOrigin::Ordinary);
        assert_eq!(
            cadence.select(next_start, interval, None, next_origin),
            Some(None),
            "an ordinary tick must not disappear because the prior tick started 2ms late"
        );
        sweep.revisit(next_start, interval, next_origin);
        assert!(
            sweep.idle_slots.is_empty(),
            "newly eligible finished slots must be revisited"
        );
        assert!(!sweep.cursors[&0][0].done);
        assert_eq!(
            sweep.cursors[&1][0].first,
            Some((stamp, 100, 1)),
            "ordinary revisits must retain unfinished sweep progress"
        );
    }

    #[test]
    fn ordinary_rescue_revisit_preserves_unfinished_cursor_under_jitter() {
        let interval = Duration::from_secs(30);
        let now = Instant::now();
        let first_start = now + interval + Duration::from_millis(2);
        let second_start = now + interval * 2;
        let stamp = Utc::now();
        let mut sweep = RescueSweep::default();
        sweep.revisit(first_start, interval, RescueTickOrigin::Ordinary);
        for (slot, saturated) in [(0, false), (1, true)] {
            sweep.observe(RescueScanProgress {
                slot,
                cursors: vec![awa_model::RescueScanCursor {
                    position: Some((stamp, 100, 1)),
                    saturated,
                }],
            });
        }
        assert_eq!(sweep.idle_slots, vec![0]);
        sweep.revisit(second_start, interval, RescueTickOrigin::Ordinary);
        assert!(
            sweep.idle_slots.is_empty(),
            "finished slot must be revisited on the ordinary tick"
        );
        assert!(!sweep.cursors[&0][0].done);
        assert_eq!(
            sweep.cursors[&1][0].first,
            Some((stamp, 100, 1)),
            "unfinished sweep progress must survive the same ordinary revisit"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn delayed_rescue_baseline_does_not_turn_early_rearm_into_baseline() {
        let interval = Duration::from_secs(30);
        let mut timer = RescueTimer::new(interval);
        timer.tick().await;
        tokio::time::advance(Duration::from_secs(52)).await;
        let first_origin = timer.tick().await;
        let first_start = tokio::time::Instant::now().into_std();
        let mut cadence = RescueHeartbeatCadence::default();
        assert_eq!(
            cadence.select(first_start, interval, None, first_origin),
            Some(None)
        );
        timer.reset_after(Duration::from_secs(8));
        let origin = timer.tick().await;
        let now = tokio::time::Instant::now().into_std();
        assert_eq!(now.duration_since(first_start), Duration::from_secs(8));
        assert_eq!(origin, RescueTickOrigin::Backlog);
        assert_eq!(cadence.select(now, interval, None, origin), None,
            "a tick scheduled 30s but serviced at52s must not make backlog60s an unguarded baseline");
        let cutoff = Utc::now();
        assert_eq!(
            cadence.select(now, interval, Some(cutoff), origin),
            Some(Some(cutoff)),
            "an early re-arm must retain the owner cutoff"
        );
        let origin = timer.tick().await;
        let now = tokio::time::Instant::now().into_std();
        assert_eq!(origin, RescueTickOrigin::Ordinary);
        assert_eq!(now.duration_since(first_start), Duration::from_secs(38));
        assert_eq!(cadence.select(now, interval, None, origin), Some(None));
    }

    #[tokio::test(start_paused = true)]
    async fn rescue_backlog_tick_is_consumed_even_when_branch_cooldown_skips_it() {
        let (tracker, clock, cooldown_until) = tracker_flipped_by_250ms_bodies();
        let metrics = metrics_for_test();
        let mut timer = RescueTimer::new(Duration::from_secs(30));
        timer.tick().await;
        timer.reset_after(TICK_100MS);
        let origin = timer.tick().await;
        assert_eq!(origin, RescueTickOrigin::Backlog);
        let skipped_at = clock + Duration::from_nanos(1);
        assert!(skipped_at < cooldown_until);
        assert!(tracker
            .try_begin_at("cleanup", TICK_100MS, &metrics, true, skipped_at)
            .is_none());
        // tick() consumed the marker before try_begin could skip the work.
        assert_eq!(timer.tick().await, RescueTickOrigin::Ordinary);
    }

    #[test]
    fn rescue_accelerated_first_batch_requires_owner_evidence() {
        let mut cadence = RescueHeartbeatCadence::default();
        let now = Instant::now();
        let interval = Duration::from_secs(30);
        let cutoff = Utc::now();
        assert_eq!(
            cadence.select(now, interval, None, RescueTickOrigin::Backlog),
            Some(None)
        );
        assert_eq!(
            cadence.select(
                now + Duration::from_secs(1),
                interval,
                Some(cutoff),
                RescueTickOrigin::Backlog
            ),
            Some(Some(cutoff))
        );
        // The preceding accelerated pass re-armed the timer, but owners
        // became unconfirmed before it fired: no ordinary batch may slip in.
        assert_eq!(
            cadence.select(
                now + Duration::from_secs(2),
                interval,
                None,
                RescueTickOrigin::Backlog
            ),
            None
        );
        assert_eq!(
            cadence.select(now + interval, interval, None, RescueTickOrigin::Backlog),
            Some(None)
        );
    }

    #[test]
    fn rescue_closed_history_sweep_stops_after_wrap() {
        let mut sweep = RescueSweep::default();
        let stamp = Utc::now();
        // First window ends midway around a slot. Sweep state survives
        // the pass's time budget and the next early timer fire.
        for id in [20, 40, 60, 10] {
            sweep.observe(RescueScanProgress {
                slot: 1,
                cursors: vec![awa_model::RescueScanCursor {
                    position: Some((stamp, id, 1)),
                    saturated: true,
                }],
            });
            assert!(sweep.idle_slots.is_empty());
        }
        sweep.observe(RescueScanProgress {
            slot: 1,
            cursors: vec![awa_model::RescueScanCursor {
                position: Some((stamp, 20, 1)),
                saturated: true,
            }],
        });
        assert_eq!(sweep.idle_slots, vec![1]);

        let mut one = RescueSweep::default();
        for _ in 0..2 {
            one.observe(RescueScanProgress {
                slot: 0,
                cursors: vec![awa_model::RescueScanCursor {
                    position: Some((stamp, 1, 1)),
                    saturated: true,
                }],
            });
        }
        assert_eq!(one.idle_slots, vec![0]);
    }

    #[test]
    fn rescue_sweep_revisits_newly_eligible_slots_at_the_ordinary_interval() {
        let mut sweep = RescueSweep::default();
        let now = Instant::now();
        let interval = Duration::from_secs(30);
        let stamp = Utc::now();
        sweep.revisit(now, interval, RescueTickOrigin::Backlog);
        // Slot A's deadlines are in the future; B keeps a large pass open.
        sweep.observe(RescueScanProgress {
            slot: 0,
            cursors: vec![awa_model::RescueScanCursor {
                position: None,
                saturated: false,
            }],
        });
        sweep.observe(RescueScanProgress {
            slot: 1,
            cursors: vec![awa_model::RescueScanCursor {
                position: Some((stamp, 100, 1)),
                saturated: true,
            }],
        });
        sweep.revisit(now + interval / 2, interval, RescueTickOrigin::Backlog);
        assert_eq!(sweep.idle_slots, vec![0]);
        // A can now be expired (or contain claims from a reused generation).
        sweep.revisit(now + interval, interval, RescueTickOrigin::Backlog);
        assert!(sweep.idle_slots.is_empty());
        assert!(!sweep.cursors[&0][0].done);
        assert_eq!(
            sweep.cursors[&1][0].first,
            Some((stamp, 100, 1)),
            "revisiting an idle slot must not restart an unfinished sweep"
        );
    }

    #[test]
    fn rescue_sweep_detects_a_window_crossing_its_origin() {
        let mut sweep = RescueSweep::default();
        let stamp = Utc::now();
        // A window can cross the origin and wrap again before its last key.
        // Its end alone need never equal or exceed the original last key.
        for id in [10_000, 1_999, 3_999, 5_999, 7_999, 9_999, 1_998] {
            sweep.observe(RescueScanProgress {
                slot: 0,
                cursors: vec![awa_model::RescueScanCursor {
                    position: Some((stamp, id, 1)),
                    saturated: true,
                }],
            });
        }
        assert_eq!(sweep.idle_slots, vec![0]);
    }

    /// A slot with two cursors is idle only while both are finished. One
    /// that drained and then filled its window again is not finished when
    /// the other drains.
    #[test]
    fn rescue_sweep_keeps_a_slot_whose_drained_cursor_fills_again() {
        let stamp = Utc::now();
        let observe = |sweep: &mut RescueSweep, first: (i64, bool), second: (i64, bool)| {
            sweep.observe(RescueScanProgress {
                slot: 0,
                cursors: [first, second]
                    .into_iter()
                    .map(|(id, saturated)| awa_model::RescueScanCursor {
                        position: Some((stamp, id, 0)),
                        saturated,
                    })
                    .collect(),
            });
        };
        let mut sweep = RescueSweep::default();
        observe(&mut sweep, (10, false), (100, true));
        assert!(sweep.cursors[&0][0].done);
        assert!(sweep.idle_slots.is_empty());
        observe(&mut sweep, (20, true), (200, true));
        assert!(
            !sweep.cursors[&0][0].done,
            "a cursor whose window fills again has work left"
        );
        observe(&mut sweep, (30, true), (300, false));
        assert!(
            sweep.idle_slots.is_empty(),
            "the slot stays active while its first cursor is saturated"
        );
        observe(&mut sweep, (40, false), (300, false));
        assert_eq!(sweep.idle_slots, vec![0]);
    }

    struct SparseHeartbeatFixture {
        pool: PgPool,
        runtime: QueueStorageRuntime,
        service: MaintenanceService,
        stale_job: i64,
        fresh_job: i64,
        fresh_runtime: Uuid,
    }

    impl SparseHeartbeatFixture {
        async fn new(budget: Duration, max_rows: usize, confirmed: bool) -> Self {
            let pool = setup_pool(4).await;
            reset_schema(&pool).await;
            migrations::run(&pool).await.expect("migrations");
            let config = QueueStorageConfig::default();
            let store = QueueStorage::new(config.clone()).expect("queue storage");
            store.install(&pool).await.expect("install");
            let jobs: Vec<_> = (0..2)
                .map(|id| awa_model::InsertParams {
                    kind: "sparse_heartbeat".into(),
                    args: serde_json::json!({ "id": id }),
                    opts: awa_model::InsertOpts {
                        queue: "sparse_heartbeat".into(),
                        max_attempts: 3,
                        ..Default::default()
                    },
                })
                .collect();
            store
                .enqueue_params_batch(&pool, &jobs)
                .await
                .expect("enqueue");
            let claims = store
                .claim_runtime_batch(&pool, "sparse_heartbeat", 2, Duration::from_secs(3600))
                .await
                .expect("claim real jobs");
            assert_eq!(claims.len(), 2);
            let slot = claims[0].claim.claim_slot;
            assert_eq!(claims[1].claim.claim_slot, slot);
            let stamp = Utc::now() - chrono::Duration::hours(2);

            // Keep the old row-local representation valid on both versions.
            // Closed history needs no payload; the two open claims retain their
            // real ready rows so rescue exercises the actual disposition path.
            sqlx::query("DELETE FROM awa.lease_claim_batches WHERE queue = 'sparse_heartbeat'")
                .execute(&pool)
                .await
                .expect("replace compact claims with legacy rows");
            for (index, claim) in claims.iter().enumerate() {
                sqlx::query(
                    "INSERT INTO awa.lease_claims
                     (claim_slot, receipt_id, job_id, run_lease, ready_slot, ready_generation,
                      queue, priority, attempt, max_attempts, lane_seq, enqueue_shard, claimed_at, deadline_at)
                     VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,clock_timestamp()+interval '1 hour')
                     ON CONFLICT (claim_slot,job_id,run_lease) DO UPDATE
                     SET claimed_at=EXCLUDED.claimed_at, deadline_at=EXCLUDED.deadline_at",
                )
                .bind(slot).bind(claim.claim.receipt_id).bind(claim.job.id).bind(claim.job.run_lease)
                .bind(claim.claim.ready_slot).bind(claim.claim.ready_generation).bind(&claim.claim.queue)
                .bind(claim.claim.priority).bind(claim.job.attempt).bind(claim.job.max_attempts)
                .bind(claim.claim.lane_seq).bind(claim.claim.enqueue_shard)
                .bind(stamp + chrono::Duration::microseconds(if index == 0 { 3500 } else { 4500 }))
                .execute(&pool).await.expect("legacy open receipt");
            }
            sqlx::query(
                "INSERT INTO awa.lease_claims
                 (claim_slot,job_id,run_lease,ready_slot,ready_generation,queue,priority,
                  attempt,max_attempts,lane_seq,claimed_at,closed_at)
                 SELECT $1,1000000+id,1,0,0,'sparse_history',0,1,3,id,
                        $2::timestamptz+id*interval '1 microsecond',clock_timestamp()
                 FROM generate_series(1,6000) AS id",
            )
            .bind(slot)
            .bind(stamp)
            .execute(&pool)
            .await
            .expect("sparse closed prefix");
            let stale_job = claims[0].job.id;
            let fresh_job = claims[1].job.id;
            sqlx::query(
                "INSERT INTO awa.attempt_state(job_id,run_lease,heartbeat_at,updated_at)
                 VALUES($1,$2,clock_timestamp(),clock_timestamp())",
            )
            .bind(fresh_job)
            .bind(claims[1].job.run_lease)
            .execute(&pool)
            .await
            .expect("protect fresh claim");
            let fresh_runtime = Uuid::new_v4();
            for (id, seen, heartbeat_alive) in [
                (Uuid::new_v4(), stamp + chrono::Duration::hours(1), false),
                (fresh_runtime, Utc::now(), true),
            ] {
                sqlx::query(
                    "INSERT INTO awa.runtime_instances
                     (instance_id,hostname,pid,version,started_at,last_seen_at,snapshot_interval_ms,
                      healthy,postgres_connected,poll_loop_alive,heartbeat_alive,shutting_down,leader)
                     VALUES($1,'sparse_test',1,'0.6.13',$2,$2,1000,true,true,true,$3,false,false)",
                )
                .bind(id).bind(seen).bind(heartbeat_alive)
                .execute(&pool).await.expect("runtime evidence");
            }
            let runtime =
                QueueStorageRuntime::new(config, Duration::from_secs(1), Duration::from_secs(1))
                    .expect("runtime");
            let service = MaintenanceService::new(
                pool.clone(),
                metrics_for_test(),
                Arc::new(AtomicBool::new(true)),
                Arc::new(AtomicBool::new(true)),
                CancellationToken::new(),
                Arc::new(Vec::new()),
                InFlightMap::default(),
                RuntimeStorage::QueueStorage(runtime.clone()),
                Arc::new(HashMap::new()),
                Arc::new(HashMap::new()),
            )
            .rescue_pass_budget(budget)
            .rescue_pass_max_rows(max_rows);
            if confirmed {
                let now = Instant::now();
                *service
                    .rescue_owner_evidence
                    .lock()
                    .expect("owner evidence") = RescueOwnerEvidence {
                    steady_since: Some(now - service.heartbeat_staleness * 2),
                    last_sample: Some(now),
                };
            }
            Self {
                pool,
                runtime,
                service,
                stale_job,
                fresh_job,
                fresh_runtime,
            }
        }

        async fn pass(&self) -> bool {
            sqlx::query("UPDATE awa.runtime_instances SET last_seen_at=clock_timestamp() WHERE instance_id=$1")
                .bind(self.fresh_runtime).execute(&self.pool).await.expect("fresh owner snapshot");
            self.service
                .rescue_queue_storage_pass(
                    RescueKind::Heartbeat,
                    &self.runtime,
                    false,
                    RescueTickOrigin::Backlog,
                )
                .await
        }

        async fn assert_dispositions(&self) {
            let stale = self
                .runtime
                .store
                .load_job(&self.pool, self.stale_job)
                .await
                .expect("stale job lookup")
                .expect("stale job");
            assert_eq!(stale.state, JobState::Retryable);
            let fresh = self
                .runtime
                .store
                .load_job(&self.pool, self.fresh_job)
                .await
                .expect("fresh job lookup")
                .expect("fresh job");
            assert_eq!(
                fresh.state,
                JobState::Running,
                "fresh heartbeat stays protected"
            );
            let closures: i64 =
                sqlx::query_scalar("SELECT count(*) FROM awa.lease_claim_closures WHERE job_id=$1")
                    .bind(self.stale_job)
                    .fetch_one(&self.pool)
                    .await
                    .expect("closure count");
            assert_eq!(closures, 1, "sparse stale attempt is rescued exactly once");
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn rescue_confirmed_heartbeat_sparse_sweep_progresses_and_stops() {
        let _guard = db_test_mutex().lock().await;
        // A positive budget below any database round trip makes each pass
        // finish its first batch and rearm; no elapsed-time assertion is used.
        let run = SparseHeartbeatFixture::new(Duration::from_nanos(1), 5000, true).await;
        assert!(run.pass().await, "closed prefix leaves a resumable sweep");
        let cursor: i64 = sqlx::query_scalar(
            "SELECT rescue_cursor_job_id FROM awa.claim_ring_slots WHERE slot=0",
        )
        .fetch_one(&run.pool)
        .await
        .expect("first persisted cursor");
        assert_eq!(
            cursor, 1002000,
            "confirmed bulk starts with one small window"
        );
        let stale = run
            .runtime
            .store
            .load_job(&run.pool, run.stale_job)
            .await
            .expect("unvisited job lookup")
            .expect("unvisited job");
        assert_eq!(
            stale.state,
            JobState::Running,
            "sparse job lies beyond the first window"
        );
        let mut drained = false;
        for _ in 0..12 {
            if !run.pass().await {
                drained = true;
                break;
            }
        }
        assert!(
            drained,
            "persisted sparse sweep converges instead of rearming forever"
        );
        assert!(run.service.rescue_sweeps.lock().expect("sweeps").is_empty());
        run.assert_dispositions().await;
        run.pool.close().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn rescue_disabled_acceleration_keeps_wide_first_heartbeat_window() {
        let _guard = db_test_mutex().lock().await;
        for (budget, max_rows) in [(Duration::ZERO, 5000), (Duration::from_secs(1), 0)] {
            let run = SparseHeartbeatFixture::new(budget, max_rows, true).await;
            assert!(!run.pass().await, "disabled acceleration never rearms");
            run.assert_dispositions().await;
            run.pool.close().await;
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn rescue_unconfirmed_heartbeat_keeps_wide_first_window() {
        let _guard = db_test_mutex().lock().await;
        let run = SparseHeartbeatFixture::new(Duration::from_nanos(1), 5000, false).await;
        assert!(
            !run.pass().await,
            "unconfirmed owners keep the ordinary one-batch cadence"
        );
        run.assert_dispositions().await;
        run.pool.close().await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn rescue_closed_history_stops_rearming() {
        let _guard = db_test_mutex().lock().await;
        let pool = setup_pool(4).await;
        reset_schema(&pool).await;
        migrations::run(&pool).await.expect("migrations");
        let config = QueueStorageConfig::default();
        let store = QueueStorage::new(config.clone()).expect("queue storage");
        store.install(&pool).await.expect("install");
        sqlx::query(
            "INSERT INTO awa.lease_claims
             (claim_slot, job_id, run_lease, ready_slot, ready_generation,
              queue, priority, attempt, max_attempts, lane_seq, claimed_at, closed_at, deadline_at)
             SELECT 0, id, 1, 0, 0, 'closed_history', 0, 1, 3, id,
                    now() - interval '1 hour', now(), now() - interval '1 minute'
             FROM generate_series(1, 10001) AS id",
        )
        .execute(&pool)
        .await
        .expect("seed more closed history than a scan window");
        let runtime =
            QueueStorageRuntime::new(config, Duration::from_secs(1), Duration::from_secs(1))
                .expect("runtime");
        let service = MaintenanceService::new(
            pool.clone(),
            metrics_for_test(),
            Arc::new(AtomicBool::new(true)),
            Arc::new(AtomicBool::new(true)),
            CancellationToken::new(),
            Arc::new(Vec::new()),
            InFlightMap::default(),
            RuntimeStorage::QueueStorage(runtime.clone()),
            Arc::new(HashMap::new()),
            Arc::new(HashMap::new()),
        )
        .rescue_pass_budget(Duration::from_millis(200));
        let mut drained = false;
        for _ in 0..20 {
            if !service
                .rescue_queue_storage_pass(
                    RescueKind::Deadline,
                    &runtime,
                    false,
                    RescueTickOrigin::Backlog,
                )
                .await
            {
                drained = true;
                break;
            }
        }
        assert!(
            drained,
            "closed history must finish a bounded sweep instead of rearming forever"
        );
        assert!(service.rescue_sweeps.lock().expect("sweeps").is_empty());
        // Zero is a documented way to retain the ordinary one-batch cadence.
        let service = service.rescue_pass_max_rows(0);
        assert!(
            !service
                .rescue_queue_storage_pass(
                    RescueKind::Deadline,
                    &runtime,
                    false,
                    RescueTickOrigin::Backlog
                )
                .await
        );
        assert!(service.rescue_sweeps.lock().expect("sweeps").is_empty());
        pool.close().await;
    }

    /// Passes that do not re-arm still share the slot-order rotation: every
    /// fourth batch of a kind visits the other claim slots first.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn rescue_slot_order_rotates_across_passes_that_do_not_rearm() {
        let _guard = db_test_mutex().lock().await;
        let pool = setup_pool(4).await;
        reset_schema(&pool).await;
        migrations::run(&pool).await.expect("migrations");
        let config = QueueStorageConfig::default();
        let store = QueueStorage::new(config.clone()).expect("queue storage");
        store.install(&pool).await.expect("install");
        let runtime =
            QueueStorageRuntime::new(config, Duration::from_secs(1), Duration::from_secs(1))
                .expect("runtime");
        let service = MaintenanceService::new(
            pool.clone(),
            metrics_for_test(),
            Arc::new(AtomicBool::new(true)),
            Arc::new(AtomicBool::new(true)),
            CancellationToken::new(),
            Arc::new(Vec::new()),
            InFlightMap::default(),
            RuntimeStorage::QueueStorage(runtime.clone()),
            Arc::new(HashMap::new()),
            Arc::new(HashMap::new()),
        )
        .rescue_pass_max_rows(0);
        for pass in 1..=2 * RESCUE_OTHERS_FIRST_EVERY {
            assert!(
                !service
                    .rescue_queue_storage_pass(
                        RescueKind::Deadline,
                        &runtime,
                        false,
                        RescueTickOrigin::Ordinary,
                    )
                    .await
            );
            assert_eq!(
                service.rescue_others_first_offset.load(Ordering::Relaxed),
                pass / RESCUE_OTHERS_FIRST_EVERY,
                "others-first batches after {pass} one-batch passes"
            );
        }
        assert!(service.rescue_sweeps.lock().expect("sweeps").is_empty());
        pool.close().await;
    }

    /// An upgraded database stays on the cursors it shares with 0.6 until an
    /// operator flips it, unless the runtime opts in to doing that itself.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn the_leader_flips_the_ring_authority_only_when_told_to() {
        let _guard = db_test_mutex().lock().await;
        let pool = setup_pool(4).await;
        reset_schema(&pool).await;
        migrations::run(&pool).await.expect("migrations");
        sqlx::query(
            "UPDATE awa.ring_cursor_authority SET authority = 'columns', flipped_at = NULL",
        )
        .execute(&pool)
        .await
        .expect("return to the columns");
        for ring in ["queue", "lease", "claim"] {
            sqlx::query(awa_model::audited_sql(format!(
                "UPDATE awa.{ring}_ring_state AS state \
                 SET current_slot = cursor.slot, generation = cursor.generation \
                 FROM (SELECT slot, generation FROM awa.{ring}_ring_rotations \
                       ORDER BY generation DESC LIMIT 1) AS cursor"
            )))
            .execute(&pool)
            .await
            .expect("restore the columns");
        }
        let authority = || async {
            sqlx::query_scalar::<_, String>("SELECT authority FROM awa.ring_cursor_authority")
                .fetch_one(&pool)
                .await
                .expect("authority")
        };
        let runtime = QueueStorageRuntime::new(
            QueueStorageConfig::default(),
            Duration::from_secs(1),
            Duration::from_secs(1),
        )
        .expect("runtime");
        let service = MaintenanceService::new(
            pool.clone(),
            metrics_for_test(),
            Arc::new(AtomicBool::new(true)),
            Arc::new(AtomicBool::new(true)),
            CancellationToken::new(),
            Arc::new(Vec::new()),
            InFlightMap::default(),
            RuntimeStorage::QueueStorage(runtime),
            Arc::new(HashMap::new()),
            Arc::new(HashMap::new()),
        )
        .ring_authority_auto_flip_stable_period(Duration::ZERO);
        let reported = |service: &MaintenanceService| {
            *service
                .ring_authority_ready_reported
                .lock()
                .expect("reported")
        };

        service.check_ring_authority("awa").await;
        assert_eq!(
            reported(&service),
            Some(false),
            "no live runtime is visible"
        );

        sqlx::query(
            "INSERT INTO awa.runtime_instances ( \
                instance_id, hostname, pid, version, binary_version, storage_capability, \
                transition_role, started_at, last_seen_at, snapshot_interval_ms, healthy, \
                postgres_connected, poll_loop_alive, heartbeat_alive, maintenance_alive, \
                shutting_down, leader, global_max_workers, queues \
             ) VALUES ( \
                gen_random_uuid(), 'flip-test', 1, '0.7.0', '0.7.0', 'queue_storage', \
                'queue_storage_target', now(), now(), 1000, TRUE, TRUE, TRUE, TRUE, TRUE, \
                FALSE, TRUE, NULL, '[]'::jsonb \
             )",
        )
        .execute(&pool)
        .await
        .expect("a live 0.7 runtime");
        service.check_ring_authority("awa").await;
        assert_eq!(reported(&service), Some(true));
        assert_eq!(authority().await, "columns", "off by default");

        let service = service.ring_authority_auto_flip(true);
        service.check_ring_authority("awa").await;
        assert_eq!(authority().await, "ledger");
        pool.close().await;
    }

    #[test]
    fn rescue_owner_evidence_needs_a_full_settled_staleness_window() {
        let staleness = Duration::from_secs(90);
        let sample_every = Duration::from_secs(30);
        let mut evidence = RescueOwnerEvidence::default();
        let mut clock = Instant::now();

        for _ in 0..3 {
            assert!(!evidence.observe(clock, true, staleness));
            clock += sample_every;
        }
        assert!(
            evidence.observe(clock, true, staleness),
            "settled at every sample across the staleness window"
        );

        clock += sample_every;
        assert!(
            !evidence.observe(clock, false, staleness),
            "an unsettled sample closes the gate at once"
        );
        for _ in 0..3 {
            clock += sample_every;
            assert!(
                !evidence.observe(clock, true, staleness),
                "the window restarts after an unsettled sample"
            );
        }
        clock += sample_every;
        assert!(evidence.observe(clock, true, staleness));
    }

    #[test]
    fn rescue_owner_evidence_restarts_after_an_unsampled_gap() {
        let staleness = Duration::from_secs(90);
        let mut evidence = RescueOwnerEvidence::default();
        let mut clock = Instant::now();
        for _ in 0..4 {
            evidence.observe(clock, true, staleness);
            clock += Duration::from_secs(30);
        }
        assert!(evidence.observe(clock, true, staleness));

        // The leader did not sample for longer than half the staleness: a
        // stall in that gap would have been invisible, so start over.
        clock += Duration::from_secs(46);
        assert!(!evidence.observe(clock, true, staleness));
        clock += Duration::from_secs(45);
        assert!(!evidence.observe(clock, true, staleness));
        clock += Duration::from_secs(45);
        assert!(evidence.observe(clock, true, staleness));
    }

    #[test]
    fn branch_tracker_without_cooldown_tracks_overrun_but_keeps_running() {
        let tracker = MaintenanceBranchTracker::new();
        let metrics = metrics_for_test();
        let mut clock = Instant::now();
        seed_last_duration(
            &tracker,
            "terminal_count_rollup",
            Duration::from_millis(250),
        );

        // Well past the point where a cooling-down branch would have been
        // skipped several times over.
        let ticks = OVERRUN_HYSTERESIS_K * 10;
        for _ in 0..ticks {
            clock += TICK_100MS;
            let timer =
                tracker.try_begin_at("terminal_count_rollup", TICK_100MS, &metrics, false, clock);
            assert!(
                timer.is_some(),
                "no-cooldown branches should keep running on overrun"
            );
            tracker.record_finish("terminal_count_rollup", Duration::from_millis(250));
        }

        let (cooldown_until, overrun, _) = tracker
            .cooldown_snapshot("terminal_count_rollup")
            .expect("snapshot");
        assert!(
            cooldown_until.is_none(),
            "no-cooldown branch must not arm cooldown"
        );
        assert!(overrun >= OVERRUN_HYSTERESIS_K);
        assert!(
            tracker.snapshot("terminal_count_rollup").unwrap().1,
            "overrun state should still be observable"
        );
    }

    #[test]
    fn branch_tracker_cooldown_skips_body_until_deadline() {
        // Drive past the flip, then assert every tick before the
        // deadline returns None. After the flip, `last_duration` was
        // consumed by `take()`, so the cooldown gate is the only thing
        // returning None here — exactly the production shape we want.
        let (tracker, mut clock, deadline) = tracker_flipped_by_250ms_bodies();
        let ran = replay_ticks(
            &tracker,
            &mut clock,
            "cleanup",
            Duration::from_millis(50),
            TICK_100MS,
            4,
        );
        assert!(clock < deadline, "test must stay inside the cooldown");
        assert!(
            ran.iter().all(|&r| !r),
            "every tick during cooldown must skip body"
        );
        let (cooldown_until, _, _) = tracker.cooldown_snapshot("cleanup").expect("snapshot");
        assert_eq!(
            cooldown_until,
            Some(deadline),
            "skips do not move the deadline"
        );
    }

    #[test]
    fn branch_tracker_cooldown_is_wall_clock_not_tick_count() {
        // A tick-count cooldown only drains as ticks are serviced, and
        // under CPU starvation a branch is serviced rarely. The cooldown
        // here must end on time no matter how few ticks arrive, and must
        // not end early no matter how many do.
        let (tracker, clock, deadline) = tracker_flipped_by_250ms_bodies();
        let metrics = metrics_for_test();

        // A burst of ticks all inside the cooldown does not shorten it.
        for _ in 0..1_000 {
            assert!(
                tracker
                    .try_begin_at("cleanup", TICK_100MS, &metrics, true, clock)
                    .is_none(),
                "ticks inside the cooldown are skipped however many arrive"
            );
        }
        assert!(
            tracker
                .try_begin_at(
                    "cleanup",
                    TICK_100MS,
                    &metrics,
                    true,
                    deadline - Duration::from_millis(1)
                )
                .is_none(),
            "still cooling down 1ms before the deadline"
        );

        // A single tick after the deadline runs, though only one tick
        // was serviced since the flip.
        assert!(
            tracker
                .try_begin_at("cleanup", TICK_100MS, &metrics, true, deadline)
                .is_some(),
            "first tick at the deadline runs the body"
        );
        let (cooldown_until, _, _) = tracker.cooldown_snapshot("cleanup").expect("snapshot");
        assert!(cooldown_until.is_none(), "expired cooldown is cleared");
    }

    #[test]
    fn branch_tracker_cooldown_expires_then_body_runs() {
        // After cooldown expires, the first post-cooldown try_begin
        // sees `last_duration = None` (consumed at the flip, no body
        // ran during cooldown), so no hysteresis check fires; the
        // body simply runs. The counters do NOT advance on this
        // first post-cooldown tick — the sample this body produces
        // is evaluated on the *next* try_begin.
        let (tracker, _, deadline) = tracker_flipped_by_250ms_bodies();
        let mut clock = deadline;
        let ran = replay_ticks(
            &tracker,
            &mut clock,
            "cleanup",
            Duration::from_millis(50),
            TICK_100MS,
            1,
        );
        assert_eq!(ran, vec![true], "post-cooldown body runs");
        let (cooldown_until, overrun, ontime) =
            tracker.cooldown_snapshot("cleanup").expect("snapshot");
        assert!(
            cooldown_until.is_none(),
            "cooldown stays cleared after a single fast body"
        );
        assert_eq!(
            overrun, OVERRUN_HYSTERESIS_K,
            "consecutive_overrun preserved across cooldown (no eval on this tick)"
        );
        assert_eq!(
            ontime, 0,
            "ontime advances on the next tick — this one had no sample to evaluate"
        );
    }

    #[test]
    fn branch_tracker_cooldown_rearms_on_continued_overrun() {
        // After cooldown expires, the first post-cooldown body runs
        // and is slow. That slow body's sample is evaluated on the
        // *second* post-cooldown try_begin, where it re-arms cooldown
        // because consecutive_overrun is already at K (preserved
        // across the cooldown).
        let (tracker, _, deadline) = tracker_flipped_by_250ms_bodies();
        let mut clock = deadline;

        // Tick 1 post-cooldown: take None, no eval, body runs slow.
        // Tick 2: take Some(250), consecutive_overrun saturates past
        // K, is_delayed && cross → re-arm cooldown.
        let ran = replay_ticks(
            &tracker,
            &mut clock,
            "cleanup",
            Duration::from_millis(250),
            TICK_100MS,
            2,
        );
        assert_eq!(
            ran,
            vec![true, false],
            "first tick runs body; second tick re-arms cooldown"
        );
        let (cooldown_until, _, _) = tracker.cooldown_snapshot("cleanup").expect("snapshot");
        assert_eq!(
            cooldown_until,
            Some(clock + Duration::from_millis(500)),
            "cooldown re-armed, paced by the slow body"
        );
        assert!(
            tracker.snapshot("cleanup").unwrap().1,
            "still delayed across re-arm"
        );
    }

    #[test]
    fn branch_tracker_intermittent_overrun_does_not_flip() {
        // Pattern: 3 clearly-overrun samples interleaved with
        // clearly-on-time samples. Non-consecutive overruns never
        // accumulate K=3 because each on-time tick resets the counter.
        let tracker = MaintenanceBranchTracker::new();
        let mut clock = Instant::now();
        seed_last_duration(&tracker, "cleanup", Duration::from_millis(200));
        for over in [true, false, true, false, true] {
            let dur = if over {
                Duration::from_millis(200)
            } else {
                Duration::from_millis(50)
            };
            replay_ticks(&tracker, &mut clock, "cleanup", dur, TICK_100MS, 1);
        }
        assert!(
            !tracker.snapshot("cleanup").unwrap().1,
            "intermittent overruns must not flip"
        );
    }

    #[test]
    fn branch_tracker_recovers_only_after_k_ontime_ticks_post_cooldown() {
        // After cooldown expires, K consecutive on-time samples must be
        // *evaluated* before is_delayed clears. The very first
        // post-cooldown body has no sample to evaluate (last_duration
        // was consumed at the flip), so K evaluable samples require
        // K+1 post-cooldown ticks: one to seed, K to advance ontime.
        let (tracker, _, deadline) = tracker_flipped_by_250ms_bodies();
        let mut clock = deadline;

        // K post-cooldown ticks: tick 1 seeds, ticks 2..K evaluate K-1
        // on-time samples. Still delayed.
        replay_ticks(
            &tracker,
            &mut clock,
            "cleanup",
            Duration::from_millis(50),
            TICK_100MS,
            OVERRUN_HYSTERESIS_K,
        );
        assert!(
            tracker.snapshot("cleanup").unwrap().1,
            "still delayed after only K-1 evaluations"
        );

        // (K+1)-th tick evaluates the K-th on-time sample → recovery.
        replay_ticks(
            &tracker,
            &mut clock,
            "cleanup",
            Duration::from_millis(50),
            TICK_100MS,
            1,
        );
        assert!(
            !tracker.snapshot("cleanup").unwrap().1,
            "recovered after K evaluable on-time samples"
        );
    }

    #[test]
    fn branch_tracker_per_branch_state_is_independent() {
        // Drive "cleanup" past the K=3 overrun threshold while
        // "promote_scheduled" stays on-time the whole time. Branches
        // must not share state.
        let tracker = MaintenanceBranchTracker::new();
        let mut clock = Instant::now();
        seed_last_duration(&tracker, "cleanup", Duration::from_millis(500));
        replay_ticks(
            &tracker,
            &mut clock,
            "cleanup",
            Duration::from_millis(500),
            TICK_100MS,
            OVERRUN_HYSTERESIS_K,
        );
        seed_last_duration(&tracker, "promote_scheduled", Duration::from_millis(10));
        replay_ticks(
            &tracker,
            &mut clock,
            "promote_scheduled",
            Duration::from_millis(10),
            Duration::from_millis(250),
            OVERRUN_HYSTERESIS_K,
        );
        assert!(tracker.snapshot("cleanup").unwrap().1);
        assert!(!tracker.snapshot("promote_scheduled").unwrap().1);
    }

    #[tokio::test(start_paused = true)]
    async fn leader_loop_interval_does_not_burst_after_a_stall() {
        let period = Duration::from_millis(100);
        let mut interval = leader_loop_interval(period);
        interval.tick().await;

        // The loop is stalled for ten periods; a `Burst` interval would
        // now hand back ten immediate catch-up ticks.
        tokio::time::sleep(period * 10).await;
        interval.tick().await;

        let before_next = tokio::time::Instant::now();
        interval.tick().await;
        assert!(
            before_next.elapsed() >= period,
            "the tick after a late one waits a full period instead of catching up"
        );
    }

    // ── PruneBackoffTracker (#169) ────────────────────────────────────

    fn skip_active(slot: i32) -> PruneOutcome {
        PruneOutcome::SkippedActive {
            slot,
            reason: SkipReason::LeaseActive,
            count: 1,
        }
    }

    #[test]
    fn queue_ring_pin_warns_on_a_new_lane_and_then_once_per_interval() {
        let metrics = AwaMetrics::from_global();
        let mut report = QueueRingPinReport::default();
        let low = (("emails".to_string(), 4, 0), Duration::from_secs(3600));
        let paused = (("reports".to_string(), 2, 1), Duration::from_secs(60));
        let start = Instant::now();

        assert!(report.observe(std::slice::from_ref(&low), &metrics, start));
        assert!(!report.observe(
            std::slice::from_ref(&low),
            &metrics,
            start + Duration::from_secs(1)
        ));
        assert!(
            report.observe(
                &[low.clone(), paused.clone()],
                &metrics,
                start + Duration::from_secs(2)
            ),
            "a lane that starts pinning the ring warns at once"
        );
        assert!(!report.observe(
            std::slice::from_ref(&paused),
            &metrics,
            start + Duration::from_secs(3)
        ));
        assert!(report.observe(
            std::slice::from_ref(&paused),
            &metrics,
            start + Duration::from_secs(2) + QUEUE_RING_PIN_WARN_INTERVAL
        ));

        let observed = start + Duration::from_secs(2) + QUEUE_RING_PIN_WARN_INTERVAL;
        assert!(!report.refresh_due(observed + Duration::from_secs(1)));
        assert!(report.refresh_due(observed + QUEUE_RING_PIN_REFRESH_INTERVAL));

        report.advance_pending = true;
        assert!(
            report.refresh_due(observed + Duration::from_secs(1)),
            "an advance that used its budget is followed by a read on the next tick"
        );
        report.advance_pending = false;

        assert!(report.clear(&metrics), "clearing a reported pin says so");
        assert!(!report.refresh_due(start + QUEUE_RING_PIN_WARN_INTERVAL));
        assert!(!report.clear(&metrics));
        assert!(
            report.observe(std::slice::from_ref(&paused), &metrics, start),
            "a pin after a clear warns again"
        );
    }

    #[test]
    fn queue_ring_pin_advance_budget_fits_the_rotation_tick() {
        let runtime = |rotate_ms| {
            QueueStorageRuntime::new(
                QueueStorageConfig::default(),
                Duration::from_millis(rotate_ms),
                Duration::from_secs(1),
            )
            .expect("queue storage runtime")
        };
        assert_eq!(
            queue_ring_pin_advance_budget(&runtime(1_000)),
            QUEUE_RING_PIN_ADVANCE_BUDGET
        );
        assert_eq!(
            queue_ring_pin_advance_budget(&runtime(800)),
            QUEUE_RING_PIN_ADVANCE_BUDGET
        );
        assert_eq!(
            queue_ring_pin_advance_budget(&runtime(300)),
            Duration::from_millis(150)
        );
    }

    fn ring_pin_leader(
        pool: &PgPool,
        config: QueueStorageConfig,
        budget: Option<Duration>,
    ) -> MaintenanceService {
        let mut runtime =
            QueueStorageRuntime::new(config, Duration::from_secs(1), Duration::from_secs(1))
                .expect("queue storage runtime");
        if let Some(budget) = budget {
            runtime = runtime.with_ring_pin_advance_budget(budget);
        }
        runtime.rotation_cadence = awa_model::RingRotationCadence::EAGER;
        ring_pin_leader_with(pool, runtime)
    }

    fn ring_pin_leader_with(pool: &PgPool, runtime: QueueStorageRuntime) -> MaintenanceService {
        MaintenanceService::new(
            pool.clone(),
            metrics_for_test(),
            Arc::new(AtomicBool::new(true)),
            Arc::new(AtomicBool::new(true)),
            CancellationToken::new(),
            Arc::new(Vec::new()),
            InFlightMap::default(),
            RuntimeStorage::QueueStorage(runtime),
            Arc::new(HashMap::new()),
            Arc::new(HashMap::new()),
        )
    }

    #[test]
    fn a_lane_is_stalled_only_while_its_cursor_stands_still() {
        let lane = || ("reports".to_string(), 2, 0);
        let start = Instant::now();
        let at = |secs| start + Duration::from_secs(secs);
        let mut stalls = LaneStalls::default();
        assert_eq!(stalls.observe(lane(), 7, at(0)), Duration::ZERO);
        assert_eq!(stalls.observe(lane(), 7, at(40)), Duration::from_secs(40));
        assert_eq!(stalls.observe(lane(), 8, at(50)), Duration::ZERO);
        assert_eq!(stalls.observe(lane(), 8, at(70)), Duration::from_secs(20));

        assert_eq!(stalls.observe_blocked((0, 0), false, at(70)), None);
        assert_eq!(
            stalls.observe_blocked((0, 0), true, at(80)),
            Some(Duration::ZERO)
        );
        assert_eq!(
            stalls.observe_blocked((0, 0), true, at(95)),
            Some(Duration::from_secs(15))
        );
        assert_eq!(
            stalls.observe_blocked((1, 1), true, at(96)),
            Some(Duration::ZERO),
            "another slot starts its own wait"
        );
        assert_eq!(
            stalls.observe(lane(), 8, at(100)),
            Duration::from_secs(50),
            "a lane keeps its place when the ring moves on"
        );
        stalls.observe_blocked((1, 1), true, at(100 + 3600));
        assert_eq!(stalls.observe(lane(), 8, at(3700)), Duration::ZERO);
    }

    /// A queue nobody serves holds the oldest slot. The leader parks it once
    /// the ring is full, the ring turns again, and the jobs are still there.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_leader_parks_a_stalled_lane_once_the_ring_is_full_and_prune_is_allowed() {
        const JOBS: usize = 2_500;
        let _guard = db_test_mutex().lock().await;
        let pool = setup_pool(6).await;
        reset_schema(&pool).await;
        let drop_schema = "DROP SCHEMA IF EXISTS leader_parking CASCADE";
        sqlx::raw_sql(drop_schema)
            .execute(&pool)
            .await
            .expect("drop the schema an earlier run left");
        migrations::run(&pool).await.expect("migrations");
        let config = QueueStorageConfig {
            schema: "leader_parking".into(),
            queue_slot_count: 4,
            ..Default::default()
        };
        let store = QueueStorage::new(config.clone()).expect("queue storage");
        store.install(&pool).await.expect("install");
        store
            .configure_ring_parking(&pool, true)
            .await
            .expect("enable parking");
        let jobs = |queue: &str, count: usize| -> Vec<_> {
            (0..count)
                .map(|id| awa_model::InsertParams {
                    kind: "leader_parking".into(),
                    args: serde_json::json!({ "id": id }),
                    opts: awa_model::InsertOpts {
                        queue: queue.into(),
                        ..Default::default()
                    },
                })
                .collect()
        };
        store
            .enqueue_params_batch(&pool, &jobs("unserved", JOBS))
            .await
            .expect("enqueue");

        let mut runtime =
            QueueStorageRuntime::new(config, Duration::from_secs(1), Duration::from_secs(1))
                .expect("queue storage runtime")
                .with_ring_park_after(Duration::ZERO);
        runtime.rotation_cadence = awa_model::RingRotationCadence::EAGER;
        let service = ring_pin_leader_with(&pool, runtime);
        let prune_tracker = PruneBackoffTracker::new();
        let parked = |pool: PgPool| async move {
            sqlx::query_scalar::<_, i64>(
                "SELECT count(*) FROM leader_parking.ready_entries WHERE queue = 'unserved' AND ready_slot >= 1000",
            )
            .fetch_one(&pool)
            .await
            .expect("count parked rows")
        };

        let halt = awa_model::runtime_control::halt(
            &pool,
            awa_model::runtime_control::PRUNE_SCOPE,
            "parking waits for this",
            "drain",
        )
        .await
        .expect("halt pruning");
        let mut generation: i64 = 0;
        for tick in 0..18 {
            if tick == 6 {
                awa_model::runtime_control::resume(
                    &pool,
                    awa_model::runtime_control::PRUNE_SCOPE,
                    halt.halt_id.expect("a halt id"),
                )
                .await
                .expect("resume pruning");
            }
            service
                .control
                .observe_pool(&pool)
                .await
                .expect("read prune control");
            store
                .enqueue_params_batch(&pool, &jobs("served", 1))
                .await
                .expect("enqueue");
            let claimed = store
                .claim_runtime_batch(&pool, "served", 10, Duration::from_secs(60))
                .await
                .expect("claim");
            store
                .complete_runtime_batch(&pool, &claimed)
                .await
                .expect("complete");
            service
                .rotate_queue_storage_queue(&service.pool, &prune_tracker)
                .await;
            service
                .maintain_parked_slots(&service.pool, &prune_tracker)
                .await;
            generation = sqlx::query_scalar("SELECT max(ready_generation) FROM leader_parking.ready_entries WHERE ready_slot < 1000")
            .fetch_one(&pool)
            .await
            .expect("read the newest generation");
            // The ring is full from the third tick, but pruning is halted.
            if tick < 6 {
                assert_eq!(parked(pool.clone()).await, 0, "parked early, tick {tick}");
            }
        }
        assert_eq!(parked(pool.clone()).await, JOBS as i64);
        assert!(generation > 4, "the ring did not wrap: {generation}");
        sqlx::raw_sql(drop_schema)
            .execute(&pool)
            .await
            .expect("drop the test schema");
    }

    /// An attempt that never ends holds the queue ring through its ready row
    /// and the claim ring through its claim. The leader parks it, and both
    /// turn again.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn the_leader_parks_a_long_attempt() {
        let _guard = db_test_mutex().lock().await;
        let pool = setup_pool(6).await;
        reset_schema(&pool).await;
        let drop_schema = "DROP SCHEMA IF EXISTS leader_attempts CASCADE";
        sqlx::raw_sql(drop_schema)
            .execute(&pool)
            .await
            .expect("drop the schema an earlier run left");
        migrations::run(&pool).await.expect("migrations");
        let config = QueueStorageConfig {
            schema: "leader_attempts".into(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            claim_slot_count: 3,
            ..Default::default()
        };
        let store = QueueStorage::new(config.clone()).expect("queue storage");
        store.install(&pool).await.expect("install");
        store
            .configure_ring_parking(&pool, true)
            .await
            .expect("enable parking");
        let job = |queue: &str| awa_model::InsertParams {
            kind: "leader_attempts".into(),
            args: serde_json::json!({}),
            opts: awa_model::InsertOpts {
                queue: queue.into(),
                ..Default::default()
            },
        };
        store
            .enqueue_params_batch(&pool, &[job("long")])
            .await
            .expect("enqueue");
        let long = store
            .claim_runtime_batch(&pool, "long", 1, Duration::from_secs(3600))
            .await
            .expect("claim");
        assert_eq!(long.len(), 1);

        let mut runtime =
            QueueStorageRuntime::new(config, Duration::from_secs(1), Duration::from_secs(1))
                .expect("queue storage runtime")
                .with_ring_park_after(Duration::ZERO);
        runtime.rotation_cadence = awa_model::RingRotationCadence::EAGER;
        let service = ring_pin_leader_with(&pool, runtime);
        let prune_tracker = PruneBackoffTracker::new();
        let (mut ready_generation, mut claims) = (0_i64, 0_i64);
        for _ in 0..14 {
            service
                .control
                .observe_pool(&pool)
                .await
                .expect("read prune control");
            store
                .enqueue_params_batch(&pool, &[job("short")])
                .await
                .expect("enqueue");
            let claimed = store
                .claim_runtime_batch(&pool, "short", 10, Duration::from_secs(60))
                .await
                .expect("claim");
            store
                .complete_runtime_batch(&pool, &claimed)
                .await
                .expect("complete");
            service
                .rotate_queue_storage_queue(&service.pool, &prune_tracker)
                .await;
            service
                .rotate_queue_storage_claims(&service.pool, &prune_tracker)
                .await;
            service
                .maintain_parked_slots(&service.pool, &prune_tracker)
                .await;
            (ready_generation, claims) = sqlx::query_as(
                "SELECT (SELECT max(ready_generation) FROM leader_attempts.ready_entries WHERE ready_slot < 1000),
                        (SELECT count(*) FROM leader_attempts.lease_claim_batches WHERE $1 = ANY(job_ids))",
            )
            .bind(long[0].job.id)
            .fetch_one(&pool)
            .await
            .expect("read the rings");
        }
        assert!(
            ready_generation > 4,
            "the queue ring did not wrap: {ready_generation}"
        );
        assert_eq!(claims, 0, "the claim ring still holds the attempt's claim");
        let completed = store
            .complete_runtime_batch(&pool, &long)
            .await
            .expect("complete the long attempt");
        assert_eq!(completed.len(), 1);
        sqlx::raw_sql(drop_schema)
            .execute(&pool)
            .await
            .expect("drop the test schema");
    }

    /// Lanes whose first row can still be claimed stay in the pin however long
    /// they wait, so a spent lane is released no matter how many of them have
    /// waited longer than it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn queue_ring_pin_advance_reaches_a_spent_lane_behind_many_live_ones() {
        const LIVE_LANES: usize = 40;
        let _guard = db_test_mutex().lock().await;
        let pool = setup_pool(6).await;
        reset_schema(&pool).await;
        migrations::run(&pool).await.expect("migrations");
        let config = QueueStorageConfig::default();
        let store = QueueStorage::new(config.clone()).expect("queue storage");
        store.install(&pool).await.expect("install");

        let spent = "ring_pin_spent";
        let queues = (0..LIVE_LANES)
            .map(|n| format!("ring_pin_live_{n}"))
            .chain([spent.to_string(), spent.to_string()]);
        for queue in queues {
            let job = awa_model::InsertParams {
                kind: "ring_pin_spent_lane".into(),
                args: serde_json::json!({}),
                opts: awa_model::InsertOpts {
                    queue,
                    ..Default::default()
                },
            };
            store
                .enqueue_params_batch(&pool, &[job])
                .await
                .expect("enqueue");
        }
        let spent_jobs: Vec<i64> = sqlx::query_scalar(
            "SELECT job_id FROM awa.ready_entries WHERE queue = $1 ORDER BY lane_seq DESC",
        )
        .bind(spent)
        .fetch_all(&pool)
        .await
        .expect("read the spent lane's jobs");
        let rotated = store.rotate(&pool).await.expect("rotate queue ring");
        assert!(
            matches!(rotated, RotateOutcome::Rotated { .. }),
            "{rotated:?}"
        );
        for job_id in spent_jobs {
            assert!(store
                .move_queue(&pool, job_id, "ring_pin_moved", None)
                .await
                .expect("move queue"));
        }
        let pin = store
            .queue_ring_pin(&pool)
            .await
            .expect("read queue ring pin")
            .expect("the ring is pinned");
        assert_eq!(pin.lanes.len(), LIVE_LANES + 1);
        assert_eq!(
            pin.lanes[LIVE_LANES].queue, spent,
            "the spent lane is the newest"
        );

        let service = ring_pin_leader(&pool, config, None);
        service
            .control
            .observe_pool(&pool)
            .await
            .expect("read prune control");
        service
            .rotate_queue_storage_queue(&service.pool, &PruneBackoffTracker::new())
            .await;

        let pin = store
            .queue_ring_pin(&pool)
            .await
            .expect("read queue ring pin")
            .expect("the live lanes still pin the ring");
        assert_eq!(pin.lanes.len(), LIVE_LANES);
        assert!(pin.lanes.iter().all(|lane| lane.queue != spent));
    }

    /// A lane that needs several budgets is released on consecutive rotation
    /// ticks: each read that uses its budget and moves a cursor makes the next
    /// read due on the next tick, instead of after
    /// [`QUEUE_RING_PIN_REFRESH_INTERVAL`].
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn queue_ring_pin_advance_releases_a_large_cancelled_lane_on_consecutive_ticks() {
        const JOBS: usize = 3_500;
        let _guard = db_test_mutex().lock().await;
        let pool = setup_pool(6).await;
        reset_schema(&pool).await;
        migrations::run(&pool).await.expect("migrations");
        let config = QueueStorageConfig::default();
        let store = QueueStorage::new(config.clone()).expect("queue storage");
        store.install(&pool).await.expect("install");

        let queue = "ring_pin_advance_pacing";
        for start in (0..JOBS).step_by(1_000) {
            let jobs: Vec<_> = (start..JOBS.min(start + 1_000))
                .map(|id| awa_model::InsertParams {
                    kind: "ring_pin_advance_pacing".into(),
                    args: serde_json::json!({ "id": id }),
                    opts: awa_model::InsertOpts {
                        queue: queue.into(),
                        ..Default::default()
                    },
                })
                .collect();
            store
                .enqueue_params_batch(&pool, &jobs)
                .await
                .expect("enqueue");
        }
        let job_ids: Vec<i64> = sqlx::query_scalar(
            "SELECT job_id FROM awa.ready_entries WHERE queue = $1 ORDER BY lane_seq",
        )
        .bind(queue)
        .fetch_all(&pool)
        .await
        .expect("read lane job ids");
        assert_eq!(job_ids.len(), JOBS);
        let rotated = store.rotate(&pool).await.expect("rotate queue ring");
        assert!(
            matches!(rotated, RotateOutcome::Rotated { .. }),
            "{rotated:?}"
        );

        // Newest first leaves every tombstone behind the claim cursor, which
        // only follows the call that cancels the lane's first job.
        for chunk in job_ids.rchunks(500) {
            awa_model::admin::bulk_cancel(&pool, chunk)
                .await
                .expect("bulk cancel");
        }
        assert!(
            store
                .queue_ring_pin(&pool)
                .await
                .expect("read queue ring pin")
                .is_some(),
            "the cancelled lane pins the sealed slot"
        );

        // A zero budget runs one 1,000-position window per read, so the lane
        // needs one read per window.
        let service = ring_pin_leader(&pool, config, Some(Duration::ZERO));
        let prune_tracker = PruneBackoffTracker::new();
        let started = Instant::now();
        let mut ticks = 0;
        while ticks < 8 {
            service
                .control
                .observe_pool(&pool)
                .await
                .expect("read prune control");
            service
                .rotate_queue_storage_queue(&service.pool, &prune_tracker)
                .await;
            ticks += 1;
            if store
                .queue_ring_pin(&pool)
                .await
                .expect("read queue ring pin")
                .is_none()
            {
                break;
            }
        }
        assert!(
            store
                .queue_ring_pin(&pool)
                .await
                .expect("read queue ring pin")
                .is_none(),
            "the lane still pins the ring after {ticks} ticks"
        );
        assert!(
            ticks >= 3,
            "the lane needed at least three budgets, took {ticks} ticks"
        );
        assert!(
            started.elapsed() < QUEUE_RING_PIN_REFRESH_INTERVAL,
            "released in {:?}, not on the refresh cadence",
            started.elapsed()
        );
    }

    /// Ring prunes that keep being blocked make the leader hold long reads back
    /// and prune, although the reads overlap without a pause.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn blocked_ring_prunes_are_followed_by_a_gated_pass() {
        // The key admin snapshot reads take, see `close_prune_gate` in awa-model.
        const GATE: &str = "hashtextextended('awa.queue_prune_read_gate:awa', 0)";
        let _guard = db_test_mutex().lock().await;
        let pool = setup_pool(12).await;
        reset_schema(&pool).await;
        migrations::run(&pool).await.expect("migrations");
        let config = QueueStorageConfig::default();
        let store = QueueStorage::new(config.clone()).expect("queue storage");
        store.install(&pool).await.expect("install");
        store
            .enqueue_batch(&pool, "gated_prune", 2, 4)
            .await
            .expect("enqueue");
        let claimed = store
            .claim_runtime_batch(&pool, "gated_prune", 4, Duration::from_secs(60))
            .await
            .expect("claim");
        store
            .complete_runtime_batch(&pool, &claimed)
            .await
            .expect("complete");
        assert!(matches!(
            store.rotate(&pool).await.expect("rotate"),
            RotateOutcome::Rotated { .. }
        ));
        assert!(matches!(
            store.rotate_claims(&pool).await.expect("rotate claims"),
            RotateOutcome::Rotated { .. }
        ));

        let stop = CancellationToken::new();
        let mut readers = Vec::new();
        for reader in 0..3u32 {
            let (pool, stop) = (pool.clone(), stop.clone());
            readers.push(tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(500) * reader).await;
                while !stop.is_cancelled() {
                    sqlx::query(audited_sql(format!(
                        "SELECT pg_advisory_xact_lock_shared({GATE})"
                    )))
                    .execute(&pool)
                    .await
                    .expect("wait at the gate");
                    let mut tx = pool.begin().await.expect("begin");
                    sqlx::query(audited_sql(format!(
                        "SELECT pg_try_advisory_xact_lock_shared({GATE})"
                    )))
                    .execute(&mut *tx)
                    .await
                    .expect("enter the gate");
                    sqlx::query(
                        "SELECT (SELECT count(*) FROM awa.ready_entries)
                              + (SELECT count(*) FROM awa.lease_claims)
                              + (SELECT count(*) FROM awa.lease_claim_batches)
                         FROM pg_sleep(1.5)",
                    )
                    .execute(&mut *tx)
                    .await
                    .expect("read");
                    tx.commit().await.expect("commit");
                }
            }));
        }
        tokio::time::sleep(Duration::from_millis(1_200)).await;

        let service = ring_pin_leader(&pool, config, None);
        service
            .control
            .observe_pool(&pool)
            .await
            .expect("observe the runtime control");
        let prune_tracker = PruneBackoffTracker::new();
        let sealed_rows = || async {
            sqlx::query_scalar::<_, i64>(
                "SELECT (SELECT count(*) FROM awa.ready_entries_0)
                      + (SELECT count(*) FROM awa.lease_claims_0)
                      + (SELECT count(*) FROM awa.lease_claim_batches_0)",
            )
            .fetch_one(&pool)
            .await
            .expect("count")
        };
        let before = sealed_rows().await;
        assert!(
            before > 4,
            "both rings hold rows in their sealed slot: {before}"
        );
        service
            .rotate_queue_storage_queue(&service.pool, &prune_tracker)
            .await;
        assert!(!prune_tracker.wants_gate(), "one blocked prune is routine");
        service
            .rotate_queue_storage_queue(&service.pool, &prune_tracker)
            .await;
        assert!(prune_tracker.wants_gate());
        assert_eq!(
            sealed_rows().await,
            before,
            "the ticks' prunes were blocked"
        );

        let gate = tokio::time::timeout(
            Duration::from_secs(10),
            service
                .hold_long_reads()
                .expect("queue storage is active")
                .1,
        )
        .await
        .expect("the reads in progress end")
        .expect("the reads in progress end within the wait");
        service
            .control
            .observe_pool(&pool)
            .await
            .expect("observe the runtime control");
        // The reads wait on connections of the leader's own pool, and can hold
        // all of them.
        let mut taken = Vec::new();
        while let Ok(Ok(conn)) =
            tokio::time::timeout(Duration::from_millis(500), pool.acquire()).await
        {
            taken.push(conn);
        }
        tokio::time::timeout(
            Duration::from_secs(20),
            service.run_gated_prune(gate, &prune_tracker),
        )
        .await
        .expect("the pass needs no connection of the exhausted pool");
        drop(taken);
        assert_eq!(sealed_rows().await, 0, "the gated pass pruned both slots");
        assert!(!prune_tracker.wants_gate());

        stop.cancel();
        for reader in readers {
            reader.await.expect("reader");
        }
    }

    #[test]
    fn prune_backoff_ends_by_the_clock_when_ticks_are_slow() {
        let tracker = PruneBackoffTracker::new();
        for _ in 0..=MAX_PRUNE_BACKOFF_LEVEL {
            tracker.record_outcome(
                PRUNE_BRANCH_QUEUE,
                &PruneOutcome::SkippedActive {
                    slot: 0,
                    reason: SkipReason::QueueActiveLeases,
                    count: 1,
                },
            );
        }
        assert!(tracker.should_skip(PRUNE_BRANCH_QUEUE));
        tracker
            .branches
            .lock()
            .unwrap()
            .get_mut(PRUNE_BRANCH_QUEUE)
            .unwrap()
            .retry_by = Some(Instant::now());
        assert!(!tracker.should_skip(PRUNE_BRANCH_QUEUE));
    }

    #[test]
    fn retry_within_shortens_a_backoff_and_never_extends_it() {
        let tracker = PruneBackoffTracker::new();
        let backoff = Duration::from_secs(3600);
        for _ in 0..=MAX_PRUNE_BACKOFF_LEVEL {
            tracker.record_outcome(PRUNE_BRANCH_CLAIM, &skip_active(0));
        }
        tracker.retry_within(PRUNE_BRANCH_CLAIM, backoff);
        let until = |tracker: &PruneBackoffTracker| {
            tracker.branches.lock().unwrap()[PRUNE_BRANCH_CLAIM].retry_by
        };
        assert!(until(&tracker).unwrap() <= Instant::now() + MAX_PRUNE_BACKOFF);
        assert!(tracker.should_skip(PRUNE_BRANCH_CLAIM));
        tracker.retry_within(PRUNE_BRANCH_CLAIM, Duration::ZERO);
        assert!(!tracker.should_skip(PRUNE_BRANCH_CLAIM));
    }

    #[test]
    fn only_repeated_lock_contention_asks_to_hold_reads_back() {
        let tracker = PruneBackoffTracker::new();
        let blocked = PruneOutcome::Blocked { slot: 0 };
        tracker.record_outcome(PRUNE_BRANCH_CLAIM, &blocked);
        assert!(!tracker.wants_gate());
        tracker.record_outcome(PRUNE_BRANCH_CLAIM, &PruneOutcome::Noop);
        tracker.record_outcome(PRUNE_BRANCH_CLAIM, &blocked);
        assert!(!tracker.wants_gate());
        tracker.record_outcome(PRUNE_BRANCH_CLAIM, &blocked);
        assert!(tracker.wants_gate());
        tracker.forget_blocked();
        assert!(!tracker.wants_gate());
    }

    #[test]
    fn prune_backoff_initial_state_does_not_skip() {
        let tracker = PruneBackoffTracker::new();
        assert!(!tracker.should_skip(PRUNE_BRANCH_LEASE));
        assert_eq!(
            tracker.snapshot(PRUNE_BRANCH_LEASE),
            Some((0, 0)),
            "polling once must not introduce backoff"
        );
    }

    #[test]
    fn prune_backoff_skipped_active_doubles_then_resets_on_pruned() {
        let tracker = PruneBackoffTracker::new();

        // First failure: backoff_level=1, skip the next 2 ticks.
        tracker.record_outcome(PRUNE_BRANCH_LEASE, &skip_active(0));
        assert_eq!(tracker.snapshot(PRUNE_BRANCH_LEASE), Some((2, 1)));
        assert!(tracker.should_skip(PRUNE_BRANCH_LEASE));
        assert!(tracker.should_skip(PRUNE_BRANCH_LEASE));
        assert!(!tracker.should_skip(PRUNE_BRANCH_LEASE));

        // Second failure: backoff_level=2, skip the next 4.
        tracker.record_outcome(PRUNE_BRANCH_LEASE, &skip_active(0));
        assert_eq!(tracker.snapshot(PRUNE_BRANCH_LEASE), Some((4, 2)));

        // Recovery: Pruned clears everything.
        tracker.record_outcome(
            PRUNE_BRANCH_LEASE,
            &PruneOutcome::Pruned {
                slot: 0,
                generation: 0,
                carried_failed_rows: 0,
                durations: Default::default(),
            },
        );
        assert_eq!(tracker.snapshot(PRUNE_BRANCH_LEASE), Some((0, 0)));
        assert!(!tracker.should_skip(PRUNE_BRANCH_LEASE));
    }

    #[test]
    fn prune_backoff_lock_contention_retries_next_tick() {
        let tracker = PruneBackoffTracker::new();
        tracker.record_outcome(PRUNE_BRANCH_QUEUE, &skip_active(0));
        tracker.record_outcome(PRUNE_BRANCH_QUEUE, &skip_active(0));
        assert!(tracker.should_skip(PRUNE_BRANCH_QUEUE));
        for _ in 0..64 {
            tracker.record_outcome(PRUNE_BRANCH_QUEUE, &PruneOutcome::Blocked { slot: 0 });
            assert_eq!(tracker.snapshot(PRUNE_BRANCH_QUEUE), Some((0, 0)));
            assert!(!tracker.should_skip(PRUNE_BRANCH_QUEUE));
        }
        tracker.record_outcome(PRUNE_BRANCH_QUEUE, &skip_active(0));
        assert_eq!(tracker.snapshot(PRUNE_BRANCH_QUEUE), Some((2, 1)));
    }

    #[test]
    fn prune_backoff_reset_clears_only_its_branch() {
        let tracker = PruneBackoffTracker::new();
        tracker.record_outcome(PRUNE_BRANCH_QUEUE, &skip_active(0));
        tracker.record_outcome(PRUNE_BRANCH_QUEUE, &skip_active(0));
        tracker.record_outcome(PRUNE_BRANCH_LEASE, &skip_active(0));
        tracker.reset(PRUNE_BRANCH_QUEUE);
        assert_eq!(tracker.snapshot(PRUNE_BRANCH_QUEUE), Some((0, 0)));
        assert!(!tracker.should_skip(PRUNE_BRANCH_QUEUE));
        assert_eq!(tracker.snapshot(PRUNE_BRANCH_LEASE), Some((2, 1)));
    }

    #[test]
    fn prune_backoff_noop_is_neutral() {
        let tracker = PruneBackoffTracker::new();
        // Build up some backoff first so we have observable state.
        tracker.record_outcome(PRUNE_BRANCH_LEASE, &skip_active(0));
        let before = tracker.snapshot(PRUNE_BRANCH_LEASE);
        tracker.record_outcome(PRUNE_BRANCH_LEASE, &PruneOutcome::Noop);
        let after = tracker.snapshot(PRUNE_BRANCH_LEASE);
        assert_eq!(
            before, after,
            "Noop must not change backoff state — there was nothing to do, not a failure"
        );
    }

    #[test]
    fn a_ring_rests_while_empty_or_filling() {
        let (slot, generation) = (3, 7);
        for resting in [
            RotateOutcome::SkippedIdle { slot, generation },
            RotateOutcome::SkippedFilling { slot, generation },
        ] {
            assert_eq!(resting_ring_cursor(&resting), Some((3, 7)), "{resting:?}");
        }
        for moving in [
            RotateOutcome::Rotated { slot, generation },
            RotateOutcome::SkippedBusy {
                slot,
                busy: Default::default(),
            },
        ] {
            assert_eq!(resting_ring_cursor(&moving), None, "{moving:?}");
        }
    }

    #[test]
    fn idle_prune_suppression_requires_exact_oldest_generation() {
        let tracker = PruneBackoffTracker::new();
        tracker.record_outcome(
            PRUNE_BRANCH_QUEUE,
            &PruneOutcome::Pruned {
                slot: 0,
                generation: 0,
                carried_failed_rows: 0,
                durations: Default::default(),
            },
        );

        assert_eq!(
            tracker.already_pruned_for_cursor(PRUNE_BRANCH_QUEUE, 3, 3, 4),
            Some((0, 0)),
            "a frozen fully initialized cursor must suppress the repeated prune"
        );
        assert_eq!(
            tracker.already_pruned_for_cursor(PRUNE_BRANCH_QUEUE, 0, 4, 4),
            None,
            "a cursor advance changes the oldest target and must re-enable prune"
        );
        assert_eq!(
            tracker.already_pruned_for_cursor(PRUNE_BRANCH_QUEUE, 1, 1, 4),
            Some((0, 0)),
            "partial-ring startup derives the same generation as storage prune"
        );
    }

    #[test]
    fn idle_rotate_backoff_doubles_to_the_gap_and_resets_on_work() {
        // 250 ms ticks: a 4 s gap allows at most 15 skipped ticks.
        let mut backoff = IdleRotateBackoff::new(Duration::from_millis(250));
        let mut skipped_runs = Vec::new();
        for _ in 0..6 {
            backoff.record(true);
            let mut skipped = 0;
            while backoff.should_skip() {
                skipped += 1;
            }
            skipped_runs.push(skipped);
        }
        assert_eq!(skipped_runs, vec![1, 3, 7, 15, 15, 15]);

        backoff.record(false);
        assert!(
            !backoff.should_skip(),
            "any non-idle outcome checks every tick"
        );
        backoff.record(true);
        assert!(backoff.should_skip());
        assert!(!backoff.should_skip(), "the streak restarts from one skip");

        // An interval at or above the gap never skips.
        let mut slow = IdleRotateBackoff::new(Duration::from_secs(5));
        slow.record(true);
        assert!(!slow.should_skip());
    }

    #[test]
    fn idle_rotate_backoff_cap_is_the_largest_whole_multiple_within_the_gap() {
        let cases = [
            (Duration::from_millis(250), 15),
            (Duration::from_secs(1), 3),
            (Duration::from_secs(2), 1),
            (Duration::from_micros(2_000_500), 0),
            (Duration::from_secs(5), 0),
        ];
        for (interval, expected) in cases {
            assert_eq!(
                IdleRotateBackoff::new(interval).max_skip,
                expected,
                "max skipped ticks for a {interval:?} rotate interval"
            );
        }
    }

    #[test]
    fn resting_ring_at_genesis_skips_only_a_ring_that_never_sealed() {
        assert!(resting_ring_at_genesis(Some((0, 0))));
        assert!(
            !resting_ring_at_genesis(Some((1, 1))),
            "one rotation seals slot 0, which prune may still need to reclaim"
        );
        assert!(
            !resting_ring_at_genesis(None),
            "a non-idle outcome keeps the prune path"
        );
    }

    #[test]
    fn prune_backoff_caps_at_max_level() {
        let tracker = PruneBackoffTracker::new();
        // Drive past the cap to make sure backoff_level saturates.
        for _ in 0..(MAX_PRUNE_BACKOFF_LEVEL as u32 + 5) {
            tracker.record_outcome(PRUNE_BRANCH_LEASE, &skip_active(0));
        }
        let (skip_remaining, backoff_level) =
            tracker.snapshot(PRUNE_BRANCH_LEASE).expect("snapshot");
        assert_eq!(backoff_level, MAX_PRUNE_BACKOFF_LEVEL);
        assert_eq!(skip_remaining, 1u32 << MAX_PRUNE_BACKOFF_LEVEL);
    }

    #[test]
    fn prune_backoff_per_branch_state_is_independent() {
        let tracker = PruneBackoffTracker::new();
        tracker.record_outcome(PRUNE_BRANCH_LEASE, &skip_active(0));
        tracker.record_outcome(PRUNE_BRANCH_LEASE, &skip_active(0));
        // Claim branch is untouched.
        assert_eq!(tracker.snapshot(PRUNE_BRANCH_LEASE), Some((4, 2)));
        assert_eq!(tracker.snapshot(PRUNE_BRANCH_CLAIM), None);
        assert!(!tracker.should_skip(PRUNE_BRANCH_CLAIM));
    }

    #[test]
    fn compute_fire_times_keeps_first_registration_latest_only() {
        let created_at = Utc.with_ymd_and_hms(2026, 5, 7, 12, 0, 30).unwrap();
        let now = Utc.with_ymd_and_hms(2026, 5, 7, 12, 0, 55).unwrap();
        let row = cron_row(
            "*/5 * * * * *",
            created_at,
            None,
            CronMissedFirePolicy::CatchUp,
        );

        let fires = compute_fire_times(&row, now, CRON_CATCH_UP_LIMIT);

        assert_eq!(
            fires,
            vec![Utc.with_ymd_and_hms(2026, 5, 7, 12, 0, 55).unwrap()]
        );
    }
}
