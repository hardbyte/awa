use crate::audited_sql;
use crate::begin_with_step;
use crate::dlq::DlqMetadata;
use crate::error::AwaError;
use crate::isolation::BeginReadCommitted;
use crate::job::{JobRow, JobState};
pub use crate::queue_storage::AVAILABLE_LANE_EXACT_COUNT_CAP;
use crate::queue_storage::{LaneWalk, LaneWalkDirection, QueueStorage, CAPTURED_LANE_HEADS_SQL};
use crate::read_transaction::{
    read_until_untruncated, GuardedSnapshot, PartitionFingerprint, PruneGate, TruncationGuard,
};
use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};
use sqlx::types::Json;
use sqlx::Acquire;
use sqlx::PgExecutor;
use sqlx::PgPool;
use sqlx::Postgres;
use std::cmp::max;
use std::collections::{BTreeSet, HashMap};
use std::fmt;
use std::str::FromStr;
use uuid::Uuid;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct JobTimelineEvent {
    pub timestamp: DateTime<Utc>,
    pub label: String,
    pub state: Option<JobState>,
    pub detail: Option<String>,
    pub is_error: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct JobDumpSummary {
    pub original_priority: i16,
    pub can_retry: bool,
    pub can_cancel: bool,
    pub error_count: usize,
    pub latest_error: Option<serde_json::Value>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JobDump {
    pub job: JobRow,
    pub summary: JobDumpSummary,
    pub timeline: Vec<JobTimelineEvent>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dlq: Option<DlqMetadata>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum RunDumpSource {
    CurrentJobRow,
    ErrorHistory,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct CallbackDump {
    pub callback_id: Option<Uuid>,
    pub callback_timeout_at: Option<DateTime<Utc>>,
    pub callback_filter: Option<String>,
    pub callback_on_complete: Option<String>,
    pub callback_on_fail: Option<String>,
    pub callback_transform: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct RunDump {
    pub job_id: i64,
    pub kind: String,
    pub queue: String,
    pub selected_attempt: i16,
    pub current_attempt: i16,
    pub current_run_lease: i64,
    pub selected_run_lease: Option<i64>,
    pub source: RunDumpSource,
    pub state: JobState,
    pub started_at: Option<DateTime<Utc>>,
    pub finished_at: Option<DateTime<Utc>>,
    pub error: Option<String>,
    pub terminal: Option<bool>,
    pub progress: Option<serde_json::Value>,
    pub metadata: Option<serde_json::Value>,
    pub callback: Option<CallbackDump>,
    pub raw_error_entry: Option<serde_json::Value>,
    pub notes: Vec<String>,
}

#[derive(Debug, Clone)]
struct ErrorEntry {
    attempt: Option<i16>,
    error: Option<String>,
    at: Option<DateTime<Utc>>,
    terminal: bool,
    raw: serde_json::Value,
}

fn parse_error_entry(value: &serde_json::Value) -> Option<ErrorEntry> {
    let obj = value.as_object()?;
    let attempt = obj
        .get("attempt")
        .and_then(|v| v.as_i64())
        .and_then(|v| i16::try_from(v).ok());
    let error = obj
        .get("error")
        .and_then(|v| v.as_str())
        .map(ToOwned::to_owned);
    let at = obj
        .get("at")
        .and_then(|v| v.as_str())
        .and_then(|v| chrono::DateTime::parse_from_rfc3339(v).ok())
        .map(|v| v.with_timezone(&Utc));
    let terminal = obj
        .get("terminal")
        .and_then(|v| v.as_bool())
        .unwrap_or(false);
    Some(ErrorEntry {
        attempt,
        error,
        at,
        terminal,
        raw: value.clone(),
    })
}

fn original_priority(job: &JobRow) -> i16 {
    job.metadata
        .get("_awa_original_priority")
        .and_then(|v| v.as_i64())
        .and_then(|v| i16::try_from(v).ok())
        .unwrap_or(job.priority)
}

fn build_job_timeline(job: &JobRow) -> Vec<JobTimelineEvent> {
    let mut events = Vec::new();
    events.push(JobTimelineEvent {
        timestamp: job.created_at,
        label: "Created".to_string(),
        state: None,
        detail: None,
        is_error: false,
    });

    if let Some(errors) = &job.errors {
        for entry in errors.iter().filter_map(parse_error_entry) {
            if let Some(timestamp) = entry.at {
                let label = match entry.attempt {
                    Some(attempt) => format!("Attempt {attempt} failed"),
                    None => "Error".to_string(),
                };
                events.push(JobTimelineEvent {
                    timestamp,
                    label,
                    state: Some(JobState::Failed),
                    detail: entry.error,
                    is_error: true,
                });
            }
        }
    }

    if let Some(attempted_at) = job.attempted_at {
        let label = if job.state == JobState::WaitingExternal {
            format!("Attempt {} — waiting for callback", job.attempt)
        } else if job.state.is_terminal() {
            format!("Attempt {} started", job.attempt)
        } else {
            format!("Attempt {} running", job.attempt)
        };
        let state = if job.state.is_terminal() {
            Some(JobState::Running)
        } else {
            Some(job.state)
        };
        events.push(JobTimelineEvent {
            timestamp: attempted_at,
            label,
            state,
            detail: None,
            is_error: false,
        });
    }

    if let Some(finalized_at) = job.finalized_at {
        let label = match job.state {
            JobState::Completed => format!("Completed (attempt {})", job.attempt),
            JobState::Failed => format!(
                "Failed after {} attempt{}",
                job.attempt,
                if job.attempt == 1 { "" } else { "s" }
            ),
            JobState::Cancelled => "Cancelled".to_string(),
            _ => "Finalized".to_string(),
        };
        events.push(JobTimelineEvent {
            timestamp: finalized_at,
            label,
            state: Some(job.state),
            detail: None,
            is_error: false,
        });
    }

    events.sort_by_key(|event| event.timestamp);
    events
}

fn build_job_dump(job: JobRow, dlq: Option<DlqMetadata>) -> JobDump {
    let latest_error = job
        .errors
        .as_ref()
        .and_then(|errors| errors.last())
        .cloned();
    let summary = JobDumpSummary {
        original_priority: original_priority(&job),
        can_retry: dlq.is_none()
            && matches!(
                job.state,
                JobState::Failed | JobState::Cancelled | JobState::WaitingExternal
            ),
        can_cancel: dlq.is_none() && !job.state.is_terminal(),
        error_count: job.errors.as_ref().map(|errors| errors.len()).unwrap_or(0),
        latest_error,
    };
    let timeline = build_job_timeline(&job);
    JobDump {
        job,
        summary,
        timeline,
        dlq,
    }
}

fn callback_dump(job: &JobRow) -> Option<CallbackDump> {
    let callback = CallbackDump {
        callback_id: job.callback_id,
        callback_timeout_at: job.callback_timeout_at,
        callback_filter: job.callback_filter.clone(),
        callback_on_complete: job.callback_on_complete.clone(),
        callback_on_fail: job.callback_on_fail.clone(),
        callback_transform: job.callback_transform.clone(),
    };
    if callback.callback_id.is_none()
        && callback.callback_timeout_at.is_none()
        && callback.callback_filter.is_none()
        && callback.callback_on_complete.is_none()
        && callback.callback_on_fail.is_none()
        && callback.callback_transform.is_none()
    {
        None
    } else {
        Some(callback)
    }
}

async fn active_queue_storage(pool: &PgPool) -> Result<Option<QueueStorage>, AwaError> {
    QueueStorage::active_schema(pool)
        .await?
        .map(QueueStorage::from_existing_schema)
        .transpose()
}

/// Transaction-aware variant of [`active_queue_storage`] — read the active
/// queue-storage schema inside the caller's transaction so the engine
/// selection and the resulting state UPDATE commit (or roll back)
/// together. Required by the ADR-029 atomic callback resolution path so a
/// race between this read and a routing flip can never split the chosen
/// engine and the transition that follows.
async fn active_queue_storage_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
) -> Result<Option<QueueStorage>, AwaError> {
    QueueStorage::active_schema_in_tx(tx)
        .await?
        .map(QueueStorage::from_existing_schema)
        .transpose()
}

/// Callback ownership can remain canonical while new jobs route to queue storage.
/// Lock transition state through the caller's transaction so finalize cannot
/// change the fallback boundary halfway through a callback operation (#462).
async fn callback_queue_storage_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    callback_id: Uuid,
) -> Result<Option<QueueStorage>, AwaError> {
    let state: Option<String> = sqlx::query_scalar(
        "SELECT state FROM awa.storage_transition_state WHERE singleton FOR SHARE",
    )
    .fetch_optional(tx.as_mut())
    .await?;
    let Some(store) = active_queue_storage_in_tx(tx).await? else {
        return Ok(None);
    };
    if state.as_deref() == Some("mixed_transition")
        && store
            .callback_job_in_tx(tx, callback_id, None, false)
            .await?
            .is_none()
    {
        return Ok(None);
    }
    Ok(Some(store))
}

/// A drain handler keeps its canonical job ID across the routing flip. Job
/// IDs are global; migrated successors get fresh IDs, so an existing canonical
/// row identifies this handler's store without searching the queue view.
async fn callback_job_queue_storage_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    job_id: i64,
) -> Result<Option<QueueStorage>, AwaError> {
    let state: Option<String> = sqlx::query_scalar(
        "SELECT state FROM awa.storage_transition_state WHERE singleton FOR SHARE",
    )
    .fetch_optional(tx.as_mut())
    .await?;
    let Some(store) = active_queue_storage_in_tx(tx).await? else {
        return Ok(None);
    };
    if state.as_deref() == Some("mixed_transition") {
        let canonical: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM awa.jobs_hot WHERE id=$1)")
                .bind(job_id)
                .fetch_one(tx.as_mut())
                .await?;
        if canonical {
            return Ok(None);
        }
    }
    Ok(Some(store))
}

/// Every job a queue-storage schema holds, in the state it is in, as a
/// `current_jobs` CTE. Admin reads that can't afford to expand it use bounded
/// forms of their own; this is the definition they must agree with.
#[doc(hidden)]
pub fn queue_storage_current_jobs_cte(schema: &str) -> String {
    let open_claims = queue_storage_current_open_claims_sql(schema);
    format!(
        r#"
        WITH current_available AS (
            SELECT
                ready.job_id,
                ready.kind,
                ready.queue,
                'available'::awa.job_state AS state,
                ready.created_at,
                ready.run_at,
                NULL::timestamptz AS finalized_at
            FROM {schema}.ready_entries AS ready
            JOIN {schema}.queue_claim_heads AS claims
              ON claims.queue = ready.queue
             AND claims.priority = ready.priority
             AND claims.enqueue_shard = ready.enqueue_shard
            WHERE ready.lane_seq >= {schema}.sequence_next_value(claims.seq_name)
              AND NOT EXISTS (
                  SELECT 1 FROM {schema}.ready_tombstones AS tomb
                  WHERE tomb.ready_slot = ready.ready_slot
                    AND tomb.ready_generation = ready.ready_generation
                    AND tomb.queue = ready.queue
                    AND tomb.priority = ready.priority
                    AND tomb.enqueue_shard = ready.enqueue_shard
                    AND tomb.lane_seq = ready.lane_seq
                    OFFSET 0
              )
        ),
        current_jobs AS (
            SELECT job_id, kind, queue, state, created_at, run_at, finalized_at
            FROM current_available
            UNION ALL
            SELECT job_id, kind, queue, state, created_at, run_at, finalized_at
            FROM {schema}.deferred_jobs
            UNION ALL
            SELECT
                leases.job_id,
                ready.kind,
                leases.queue,
                leases.state,
                ready.created_at,
                ready.run_at,
                NULL::timestamptz AS finalized_at
            FROM {schema}.leases AS leases
            JOIN {schema}.ready_entries AS ready
              ON ready.ready_slot = leases.ready_slot
             AND ready.ready_generation = leases.ready_generation
             AND ready.queue = leases.queue
             -- Leases keep the aged effective priority; match the ready attempt.
             AND ready.job_id = leases.job_id
             AND ready.run_lease + 1 = leases.run_lease
             AND ready.enqueue_shard = leases.enqueue_shard
             AND ready.lane_seq = leases.lane_seq
             -- Moving a ready row tombstones the old one and re-inserts the same
             -- attempt, which can reuse the old lane_seq on the new lane.
             AND NOT EXISTS (
                 SELECT 1 FROM {schema}.ready_tombstones AS tomb
                 WHERE tomb.ready_slot = ready.ready_slot
                   AND tomb.ready_generation = ready.ready_generation
                   AND tomb.queue = ready.queue
                   AND tomb.priority = ready.priority
                   AND tomb.enqueue_shard = ready.enqueue_shard
                   AND tomb.lane_seq = ready.lane_seq
                   OFFSET 0
             )
{open_claims}            UNION ALL
            SELECT job_id, kind, queue, state, created_at, run_at, finalized_at
            FROM {schema}.terminal_jobs
            UNION ALL
            SELECT
                job_id,
                kind,
                queue,
                'failed'::awa.job_state AS state,
                created_at,
                run_at,
                finalized_at
            FROM {schema}.dlq_entries
        )
        "#
    )
}

/// The receipt-claim legs of [`queue_storage_current_jobs_cte`], each starting
/// with `UNION ALL`. One statement over the claim-ring parents: see
/// [`queue_storage_open_claims`] for reads polled often enough to need them
/// slot by slot.
fn queue_storage_current_open_claims_sql(schema: &str) -> String {
    format!(
        r#"
            UNION ALL
            -- Receipt claims that have not materialised into `leases` are
            -- running too (#246 / #416). They live on legacy row-local
            -- `lease_claims` or, by default, compact `lease_claim_batches`.
            -- Report both as `running`, anti-joined against every durable
            -- closure/terminal/materialised-lease shape. This mirrors
            -- QueueStorage::load_job (the batch-aware single-job admin read)
            -- and the canonical open-receipt shape in
            -- queue_storage::open_receipt_running_claims_sql; it is spelled
            -- out here because this view projects the full job row
            -- (kind/created_at/run_at from `ready_entries`), not just claim
            -- identity.
            SELECT
                claims.job_id,
                ready.kind,
                claims.queue,
                'running'::awa.job_state AS state,
                ready.created_at,
                ready.run_at,
                NULL::timestamptz AS finalized_at
            FROM {schema}.lease_claims AS claims
            JOIN {schema}.ready_entries AS ready
              ON ready.ready_slot = claims.ready_slot
             AND ready.ready_generation = claims.ready_generation
             AND ready.queue = claims.queue
             -- Claims keep the aged effective priority; match the ready attempt.
             AND ready.job_id = claims.job_id
             AND ready.run_lease + 1 = claims.run_lease
             AND ready.enqueue_shard = claims.enqueue_shard
             AND ready.lane_seq = claims.lane_seq
             -- Moving a ready row tombstones the old one and re-inserts the same
             -- attempt, which can reuse the old lane_seq on the new lane.
             AND NOT EXISTS (
                 SELECT 1 FROM {schema}.ready_tombstones AS tomb
                 WHERE tomb.ready_slot = ready.ready_slot
                   AND tomb.ready_generation = ready.ready_generation
                   AND tomb.queue = ready.queue
                   AND tomb.priority = ready.priority
                   AND tomb.enqueue_shard = ready.enqueue_shard
                   AND tomb.lane_seq = ready.lane_seq
                   OFFSET 0
             )
            WHERE claims.closed_at IS NULL
              AND NOT EXISTS (
                  SELECT 1 FROM {schema}.lease_claim_closures AS cx
                  WHERE cx.claim_slot = claims.claim_slot
                    AND cx.job_id = claims.job_id
                    AND cx.run_lease = claims.run_lease
              )
              AND NOT EXISTS (
                  SELECT 1 FROM {schema}.lease_claim_closure_batches AS cb
                  WHERE cb.receipt_ranges @> claims.receipt_id
              )
              AND NOT EXISTS (
                  SELECT 1 FROM {schema}.leases AS lease
                  WHERE lease.job_id = claims.job_id
                    AND lease.run_lease = claims.run_lease
              )
              -- Terminal supersession counts as closed evidence even
              -- without an explicit closure row (mirrors the compact
              -- branch below and open_receipt_running_claims_sql);
              -- without these a legacy row-local claim would be listed
              -- as running AND terminal at once.
              AND NOT EXISTS (
                  SELECT 1 FROM {schema}.done_entries AS done
                  WHERE done.job_id = claims.job_id
                    AND done.run_lease = claims.run_lease
              )
              AND NOT EXISTS (
                  SELECT 1 FROM {schema}.deferred_jobs AS deferred
                  WHERE deferred.job_id = claims.job_id
                    AND deferred.run_lease = claims.run_lease
              )
              AND NOT EXISTS (
                  SELECT 1 FROM {schema}.dlq_entries AS dlq
                  WHERE dlq.job_id = claims.job_id
                    AND dlq.run_lease = claims.run_lease
              )
            UNION ALL
            SELECT
                items.job_id,
                ready.kind,
                batches.queue,
                'running'::awa.job_state AS state,
                ready.created_at,
                ready.run_at,
                NULL::timestamptz AS finalized_at
            FROM {schema}.lease_claim_batches AS batches
            CROSS JOIN LATERAL unnest(
                batches.job_ids,
                batches.run_leases,
                batches.receipt_ids,
                batches.lane_seqs
            ) AS items(job_id, run_lease, receipt_id, lane_seq)
            JOIN {schema}.ready_entries AS ready
              ON ready.ready_slot = batches.ready_slot
             AND ready.ready_generation = batches.ready_generation
             AND ready.queue = batches.queue
             AND ready.enqueue_shard = batches.enqueue_shard
             AND ready.lane_seq = items.lane_seq
             AND ready.job_id = items.job_id
             AND ready.run_lease + 1 = items.run_lease
             AND NOT EXISTS (
                 SELECT 1 FROM {schema}.ready_tombstones AS tomb
                 WHERE tomb.ready_slot = ready.ready_slot
                   AND tomb.ready_generation = ready.ready_generation
                   AND tomb.queue = ready.queue
                   AND tomb.priority = ready.priority
                   AND tomb.enqueue_shard = ready.enqueue_shard
                   AND tomb.lane_seq = ready.lane_seq
                   OFFSET 0
             )
            WHERE NOT EXISTS (
                  SELECT 1 FROM {schema}.lease_claim_closures AS cx
                  WHERE cx.claim_slot = batches.claim_slot
                    AND cx.job_id = items.job_id
                    AND cx.run_lease = items.run_lease
              )
              AND NOT EXISTS (
                  SELECT 1 FROM {schema}.lease_claim_closure_batches AS cb
                  WHERE cb.claim_slot = batches.claim_slot
                    AND cb.receipt_ranges @> items.receipt_id
              )
              AND NOT EXISTS (
                  SELECT 1 FROM {schema}.leases AS lease
                  WHERE lease.job_id = items.job_id
                    AND lease.run_lease = items.run_lease
              )
              AND NOT EXISTS (
                  SELECT 1 FROM {schema}.done_entries AS done
                  WHERE done.job_id = items.job_id
                    AND done.run_lease = items.run_lease
              )
              AND NOT EXISTS (
                  SELECT 1 FROM {schema}.deferred_jobs AS deferred
                  WHERE deferred.job_id = items.job_id
                    AND deferred.run_lease = items.run_lease
              )
              AND NOT EXISTS (
                  SELECT 1 FROM {schema}.dlq_entries AS dlq
                  WHERE dlq.job_id = items.job_id
                    AND dlq.run_lease = items.run_lease
              )
        "#
    )
}

/// Binds [`LaneHeads`] as `$1` to `$5` of a query with no other binds yet.
macro_rules! bind_lane_heads {
    ($query:expr, $heads:expr) => {{
        let heads: LaneHeads = $heads;
        $query
            .bind(heads.queues)
            .bind(heads.priorities)
            .bind(heads.enqueue_shards)
            .bind(heads.claim_seqs)
            .bind(heads.next_seqs)
    }};
}

/// Jobs created at or after `since` (a bind such as `$1`), each in its
/// current state, as a `recent_jobs` CTE of `created_at` and `state`.
///
/// It selects what `current_jobs` would with the same bound, but bounds each
/// source before any join: available rows are read per lane from its claim
/// cursor through its segments, and terminal rows only from done rows and completion batches
/// finalised since `since`, as a job finishes after it is created. `since`
/// must be a bind rather than an expression such as `clock_timestamp()`,
/// which Postgres can't push into a bound on `finalized_at`. `$1` to `$5` are
/// the lane heads (see [`CAPTURED_LANE_HEADS_SQL`]) and `$7` the `job_id` of
/// each open receipt claim, a `bigint[]` from [`queue_storage_open_claims`]:
/// the statement itself reads no claim-ring partition.
fn queue_storage_recent_jobs_cte(schema: &str, since: &str) -> String {
    let available = crate::queue_storage::available_lane_rows_sql(
        schema,
        None,
        "head_signal",
        "ready.created_at",
        &format!("ready.created_at >= {since}"),
        Some(LaneWalk {
            direction: LaneWalkDirection::FromTail,
            limit: AVAILABLE_LANE_EXACT_COUNT_CAP,
        }),
    );
    format!(
        r#"
        WITH head_signal AS ({CAPTURED_LANE_HEADS_SQL}),
        recent_jobs AS (
            SELECT ready.created_at, 'available'::awa.job_state AS state
            FROM head_signal
            CROSS JOIN LATERAL (
                {available}
            ) AS ready
            UNION ALL
            SELECT created_at, state
            FROM {schema}.deferred_jobs
            WHERE created_at >= {since}
            UNION ALL
            SELECT ready.created_at, leases.state
            FROM {schema}.leases AS leases
            JOIN {schema}.ready_entries AS ready
              ON ready.ready_slot = leases.ready_slot
             AND ready.ready_generation = leases.ready_generation
             AND ready.queue = leases.queue
             -- Leases keep the aged effective priority; match the ready attempt.
             AND ready.job_id = leases.job_id
             AND ready.run_lease + 1 = leases.run_lease
             AND ready.enqueue_shard = leases.enqueue_shard
             AND ready.lane_seq = leases.lane_seq
             -- Moving a ready row tombstones the old one and re-inserts the same
             -- attempt, which can reuse the old lane_seq on the new lane.
             AND NOT EXISTS (
                 SELECT 1 FROM {schema}.ready_tombstones AS tomb
                 WHERE tomb.ready_slot = ready.ready_slot
                   AND tomb.ready_generation = ready.ready_generation
                   AND tomb.queue = ready.queue
                   AND tomb.priority = ready.priority
                   AND tomb.enqueue_shard = ready.enqueue_shard
                   AND tomb.lane_seq = ready.lane_seq
                   OFFSET 0
             )
            WHERE ready.created_at >= {since}
            UNION ALL
            -- A queue or priority move copies the row with its times, so
            -- any one of a job's ready rows gives its creation time.
            SELECT created.created_at, 'running'::awa.job_state
            FROM unnest($7::bigint[]) AS open_claims(job_id)
            CROSS JOIN LATERAL (
                SELECT ready.created_at
                FROM {schema}.ready_entries AS ready
                WHERE ready.job_id = open_claims.job_id
                LIMIT 1
            ) AS created
            WHERE created.created_at >= {since}
            UNION ALL
            -- What `terminal_jobs` holds, bounded the same way, with each
            -- row's creation time probed along the ready key. Read through
            -- the view, Postgres joins the window's members to a scan of
            -- every retained ready row.
            SELECT COALESCE(done.created_at, ready.created_at, done.finalized_at), done.state
            FROM {schema}.done_entries AS done
            LEFT JOIN LATERAL (
                SELECT ready.created_at
                FROM {schema}.ready_entries AS ready
                WHERE ready.ready_slot = done.ready_slot
                  AND ready.ready_generation = done.ready_generation
                  AND ready.queue = done.queue
                  AND ready.priority = done.priority
                  AND ready.enqueue_shard = done.enqueue_shard
                  AND ready.lane_seq = done.lane_seq
                OFFSET 0
            ) AS ready ON TRUE
            WHERE done.finalized_at >= {since}
              AND COALESCE(done.created_at, ready.created_at, done.finalized_at) >= {since}
            UNION ALL
            SELECT ready.created_at, 'completed'::awa.job_state
            FROM {schema}.receipt_completion_batches AS batch
            CROSS JOIN LATERAL unnest(batch.job_ids, batch.run_leases, batch.lane_seqs)
                AS item(job_id, run_lease, lane_seq)
            CROSS JOIN LATERAL (
                SELECT ready.created_at
                FROM {schema}.ready_entries AS ready
                WHERE ready.ready_slot = batch.ready_slot
                  AND ready.ready_generation = batch.ready_generation
                  AND ready.queue = batch.queue
                  AND ready.priority = batch.priority
                  AND ready.enqueue_shard = batch.enqueue_shard
                  AND ready.lane_seq = item.lane_seq
                  AND ready.job_id = item.job_id
                OFFSET 0
            ) AS ready
            WHERE batch.finalized_at >= {since}
              AND ready.created_at >= {since}
              AND NOT EXISTS (
                  SELECT 1 FROM {schema}.receipt_completion_tombstones AS tomb
                  WHERE tomb.ready_slot = batch.ready_slot
                    AND tomb.ready_generation = batch.ready_generation
                    AND tomb.job_id = item.job_id
                    AND tomb.run_lease = item.run_lease
                    OFFSET 0
              )
            UNION ALL
            SELECT created_at, 'failed'::awa.job_state
            FROM {schema}.dlq_entries
            WHERE created_at >= {since}
        )
        "#
    )
}

// Per-source kind/queue counts keep the same joins and predicates as the
// combined projection, while allowing each source's relation locks to end
// before another source opens a different set of retained partitions.
#[derive(Clone, Copy, PartialEq, Eq)]
enum KindCountSource {
    /// The unclaimed rows of one queue slot.
    Available(usize),
    /// The leases whose ready row is in one queue slot.
    Leased(usize),
    Deferred,
    /// The done rows of one queue slot.
    Done(usize),
    /// The compact completions of one queue slot.
    Receipts(usize),
    Dlq,
}

// Generate only this source's relations: unused CTEs would still acquire
// relation locks during parse/plan before execution could discard them.
fn queue_storage_kind_count_source_sql(schema: &str, source: KindCountSource) -> String {
    match source {
        KindCountSource::Available(slot) => format!(
            r#"
        WITH heads AS MATERIALIZED (
            SELECT queue, priority, enqueue_shard, claim_seq, next_seq
            FROM unnest(
                $1::text[], $2::smallint[], $3::smallint[], $4::bigint[], $5::bigint[]
            ) AS captured(queue, priority, enqueue_shard, claim_seq, next_seq)
        )
            SELECT
                lane.kind, heads.queue, count(*)::bigint AS n, 0::bigint AS n_recent,
                count(*)::bigint AS available, 0::bigint AS retryable, 0::bigint AS running,
                0::bigint AS failed, 0::bigint AS dead_lettered
            FROM heads
            CROSS JOIN LATERAL (
                {available}
            ) AS lane
            GROUP BY lane.kind, heads.queue
            "#,
            available = crate::queue_storage::available_lane_rows_sql(
                schema,
                Some(slot),
                "heads",
                "ready.kind",
                "TRUE",
                None,
            ),
        ),
        KindCountSource::Leased(slot) => format!(
            r#"
            SELECT
                ready.kind, leases.queue, count(*)::bigint AS n, 0::bigint AS n_recent,
                0::bigint AS available, 0::bigint AS retryable,
                count(*) FILTER (WHERE leases.state = 'running')::bigint AS running,
                0::bigint AS failed, 0::bigint AS dead_lettered
            FROM {schema}.leases AS leases
            JOIN {ready} AS ready
              ON ready.ready_slot = leases.ready_slot
             AND ready.ready_generation = leases.ready_generation
             AND ready.queue = leases.queue
             -- Leases keep the aged effective priority; match the ready attempt.
             AND ready.job_id = leases.job_id
             AND ready.run_lease + 1 = leases.run_lease
             AND ready.enqueue_shard = leases.enqueue_shard
             AND ready.lane_seq = leases.lane_seq
             -- Moving a ready row tombstones the old one and re-inserts the same
             -- attempt, which can reuse the old lane_seq on the new lane.
             AND NOT EXISTS (
                 SELECT 1 FROM {tombstones} AS tomb
                 WHERE tomb.ready_slot = ready.ready_slot
                   AND tomb.ready_generation = ready.ready_generation
                   AND tomb.queue = ready.queue
                   AND tomb.priority = ready.priority
                   AND tomb.enqueue_shard = ready.enqueue_shard
                   AND tomb.lane_seq = ready.lane_seq
                   OFFSET 0
             )
            WHERE leases.ready_slot = {slot}
            GROUP BY ready.kind, leases.queue
            "#,
            ready = crate::queue_storage::ready_child_name(schema, slot),
            tombstones = crate::queue_storage::ready_tombstone_child_name(schema, slot),
        ),
        KindCountSource::Deferred => format!(
            r#"
            SELECT
                kind, queue, count(*)::bigint AS n, 0::bigint AS n_recent,
                0::bigint AS available,
                count(*) FILTER (WHERE state = 'retryable')::bigint AS retryable,
                0::bigint AS running, 0::bigint AS failed, 0::bigint AS dead_lettered
            FROM {schema}.deferred_jobs
            GROUP BY kind, queue
            "#
        ),
        KindCountSource::Done(slot) => format!(
            r#"
            SELECT
                kind,
                queue,
                count(*)::bigint AS n,
                count(*) FILTER (
                    WHERE state = 'completed'
                      AND finalized_at > clock_timestamp() - interval '1 hour'
                )::bigint AS n_recent,
                0::bigint AS available, 0::bigint AS retryable, 0::bigint AS running,
                count(*) FILTER (WHERE state = 'failed')::bigint AS failed,
                0::bigint AS dead_lettered
            FROM {done}
            GROUP BY kind, queue
            "#,
            done = crate::queue_storage::done_child_name(schema, slot),
        ),
        KindCountSource::Receipts(slot) => format!(
            r#"
            SELECT
                ready.kind,
                batch.queue,
                count(*)::bigint AS n,
                count(*) FILTER (
                    WHERE batch.finalized_at > clock_timestamp() - interval '1 hour'
                )::bigint AS n_recent,
                0::bigint AS available, 0::bigint AS retryable, 0::bigint AS running,
                0::bigint AS failed, 0::bigint AS dead_lettered
            FROM {batches} AS batch
            CROSS JOIN LATERAL unnest(
                batch.job_ids,
                batch.run_leases,
                batch.lane_seqs
            ) AS item(job_id, run_lease, lane_seq)
            CROSS JOIN LATERAL (
                SELECT ready.kind
                FROM {ready} AS ready
                WHERE ready.ready_slot = batch.ready_slot
                  AND ready.ready_generation = batch.ready_generation
                  AND ready.queue = batch.queue
                  AND ready.priority = batch.priority
                  AND ready.enqueue_shard = batch.enqueue_shard
                  AND ready.lane_seq = item.lane_seq
                  AND ready.job_id = item.job_id
                -- Keep the full member key in the parameterized lookup,
                -- rather than scanning its retained lane for every member.
                OFFSET 0
            ) AS ready
            WHERE NOT EXISTS (
                SELECT 1 FROM {tombstones} AS tomb
                WHERE tomb.ready_slot = batch.ready_slot
                  AND tomb.ready_generation = batch.ready_generation
                  AND tomb.job_id = item.job_id
                  AND tomb.run_lease = item.run_lease
                  OFFSET 0
            )
            GROUP BY ready.kind, batch.queue
            "#,
            batches = crate::queue_storage::receipt_completion_batch_child_name(schema, slot),
            ready = crate::queue_storage::ready_child_name(schema, slot),
            tombstones =
                crate::queue_storage::receipt_completion_tombstone_child_name(schema, slot),
        ),
        KindCountSource::Dlq => format!(
            r#"
            SELECT
                kind, queue, count(*)::bigint AS n, 0::bigint AS n_recent,
                0::bigint AS available, 0::bigint AS retryable, 0::bigint AS running,
                0::bigint AS failed, count(*)::bigint AS dead_lettered
            FROM {schema}.dlq_entries
            GROUP BY kind, queue
            "#
        ),
    }
}

/// One read source's counts for a (kind, queue) pair: `n` jobs of any state,
/// `n_recent` completions in the last hour, and the jobs in each state the
/// kinds page breaks out. `failed` excludes dead letters, which are
/// `dead_lettered`.
#[derive(Debug, sqlx::FromRow)]
struct KindQueueCounts {
    kind: String,
    queue: String,
    n: i64,
    n_recent: i64,
    available: i64,
    retryable: i64,
    running: i64,
    failed: i64,
    dead_lettered: i64,
}

// Merge small (kind, queue) aggregates from separately locked read sources.
fn queue_storage_kind_counts_cte() -> &'static str {
    r#"
        kind_queue AS (
            SELECT
                kind, queue, sum(n)::bigint AS n, sum(n_recent)::bigint AS n_recent,
                sum(available)::bigint AS available, sum(retryable)::bigint AS retryable,
                sum(running)::bigint AS running, sum(failed)::bigint AS failed,
                sum(dead_lettered)::bigint AS dead_lettered
            FROM unnest(
                $1::text[], $2::text[], $3::bigint[], $4::bigint[], $5::bigint[],
                $6::bigint[], $7::bigint[], $8::bigint[], $9::bigint[]
            ) AS sources(
                kind, queue, n, n_recent, available, retryable, running, failed, dead_lettered
            )
            GROUP BY kind, queue
        ),
        kind_counts AS (
            SELECT
                kind,
                sum(n)::bigint AS job_count,
                count(*)::bigint AS queue_count,
                array_agg(queue ORDER BY queue) AS queues,
                sum(n_recent)::bigint AS completed_last_hour,
                sum(available)::bigint AS available,
                sum(retryable)::bigint AS retryable,
                sum(running)::bigint AS running,
                sum(failed)::bigint AS failed,
                sum(dead_lettered)::bigint AS dead_lettered
            FROM kind_queue
            GROUP BY kind
        )
    "#
}

async fn notify_cancellation_tx<'a>(
    tx: &mut sqlx::Transaction<'a, sqlx::Postgres>,
    job_id: i64,
    run_lease: i64,
) -> Result<(), AwaError> {
    let payload = serde_json::json!({ "job_id": job_id, "run_lease": run_lease }).to_string();
    sqlx::query("SELECT pg_notify('awa:cancel', $1)")
        .bind(payload)
        .execute(tx.as_mut())
        .await?;
    Ok(())
}

/// Retry a single failed, cancelled, or waiting_external job.
pub async fn retry(pool: &PgPool, job_id: i64) -> Result<Option<JobRow>, AwaError> {
    if let Some(store) = active_queue_storage(pool).await? {
        return store
            .retry_job(pool, job_id)
            .await?
            .ok_or(AwaError::JobNotFound { id: job_id })
            .map(Some);
    }

    sqlx::query_as::<_, JobRow>(
        r#"
        UPDATE awa.jobs
        SET state = 'available', attempt = 0, run_at = now(),
            finalized_at = NULL, heartbeat_at = NULL, deadline_at = NULL,
            callback_id = NULL, callback_timeout_at = NULL,
            callback_filter = NULL, callback_on_complete = NULL,
            callback_on_fail = NULL, callback_transform = NULL,
            unique_states = CASE
                WHEN state = 'cancelled' THEN COALESCE(
                    (SELECT (entry->>'duplicate_unique_states')::bit(8)
                     FROM unnest(errors) WITH ORDINALITY AS e(entry, n)
                     WHERE entry->>'error' IN (
                           'snoozed as duplicate: unique claim held by a newer job',
                           'retried as duplicate: unique claim held by a newer job',
                           'promoted as duplicate: unique claim held by another job',
                           'rescued as duplicate: heartbeat stale and unique claim held by a newer job',
                           'rescued as duplicate: deadline expired and unique claim held by a newer job',
                           'rescued as duplicate: callback timed out and unique claim held by a newer job'
                       )
                       AND entry->>'duplicate_unique_states' IS NOT NULL
                     ORDER BY n DESC
                     LIMIT 1),
                    unique_states
                )
                ELSE unique_states
            END
        WHERE id = $1 AND state IN ('failed', 'cancelled', 'waiting_external')
        RETURNING *
        "#,
    )
    .bind(job_id)
    .fetch_optional(pool)
    .await?
    .ok_or(AwaError::JobNotFound { id: job_id })
    .map(Some)
}

/// Cancel a single non-terminal job.
pub async fn cancel(pool: &PgPool, job_id: i64) -> Result<Option<JobRow>, AwaError> {
    if let Some(store) = active_queue_storage(pool).await? {
        return store
            .cancel_job(pool, job_id)
            .await?
            .ok_or(AwaError::JobNotFound { id: job_id })
            .map(Some);
    }

    // Cancel the row and capture its prior state. If we moved it out
    // of `running` / `waiting_external`, NOTIFY listening workers so
    // the handler currently executing it can learn about the
    // cancellation and stop cleanly.
    let mut tx = pool.begin_read_committed().await?;

    let prior_state: Option<JobState> =
        sqlx::query_scalar::<_, JobState>("SELECT state FROM awa.jobs WHERE id = $1 FOR UPDATE")
            .bind(job_id)
            .fetch_optional(tx.as_mut())
            .await?;

    let Some(prior_state) = prior_state else {
        tx.rollback().await.ok();
        return Err(AwaError::JobNotFound { id: job_id });
    };

    let job: Option<JobRow> = sqlx::query_as::<_, JobRow>(
        r#"
        UPDATE awa.jobs
        SET state = 'cancelled', finalized_at = now(),
            callback_id = NULL, callback_timeout_at = NULL,
            callback_filter = NULL, callback_on_complete = NULL,
            callback_on_fail = NULL, callback_transform = NULL
        WHERE id = $1 AND state NOT IN ('completed', 'failed', 'cancelled')
        RETURNING *
        "#,
    )
    .bind(job_id)
    .fetch_optional(tx.as_mut())
    .await?;

    let Some(job) = job else {
        tx.rollback().await.ok();
        return Err(AwaError::JobNotFound { id: job_id });
    };

    if matches!(prior_state, JobState::Running | JobState::WaitingExternal) {
        notify_cancellation_tx(&mut tx, job.id, job.run_lease).await?;
    }

    tx.commit().await?;
    Ok(Some(job))
}

/// Transaction-participating variant of [`cancel`].
///
/// Runs the cancellation on the caller-provided connection `conn` rather than
/// acquiring its own from a pool. When `conn` is already inside a transaction —
/// the common case, and a `&mut Transaction` deref-coerces to `&mut PgConnection`
/// — the cancel commits or rolls back atomically with the caller's other work,
/// and the cooperative `awa:cancel` NOTIFY to a running worker fires only when the
/// caller commits. When `conn` is a standalone pooled connection the cancel runs
/// in its own transaction.
///
/// Internally the cancel runs in a nested transaction — a `SAVEPOINT` when `conn`
/// is already in a transaction — so a cancel error rolls back only the cancel
/// rather than poisoning the caller's transaction.
///
/// On the queue-storage engine this skips the best-effort claim-cursor advance
/// that [`cancel`] performs after its own commit (it cannot run inside the
/// caller's transaction); the derived queue depth may briefly over-count by one
/// until later committed rows on the lane are claimed. Counts are unaffected on
/// the canonical engine.
pub async fn cancel_tx(
    conn: &mut sqlx::PgConnection,
    job_id: i64,
) -> Result<Option<JobRow>, AwaError> {
    let mut tx = conn.begin().await?;
    match cancel_in_tx(&mut tx, job_id).await {
        Ok(row) => {
            tx.commit().await?;
            Ok(row)
        }
        Err(err) => {
            tx.rollback().await.ok();
            Err(err)
        }
    }
}

/// Inner cancellation logic, run on an existing transaction. Shared by
/// [`cancel_tx`] and [`cancel_by_unique_key_tx`].
async fn cancel_in_tx<'a>(
    tx: &mut sqlx::Transaction<'a, sqlx::Postgres>,
    job_id: i64,
) -> Result<Option<JobRow>, AwaError> {
    if let Some(store) = active_queue_storage_in_tx(tx).await? {
        return store
            .cancel_job_in_tx(tx, job_id)
            .await?
            .ok_or(AwaError::JobNotFound { id: job_id })
            .map(Some);
    }

    let prior_state: Option<JobState> =
        sqlx::query_scalar::<_, JobState>("SELECT state FROM awa.jobs WHERE id = $1 FOR UPDATE")
            .bind(job_id)
            .fetch_optional(tx.as_mut())
            .await?;

    let Some(prior_state) = prior_state else {
        return Err(AwaError::JobNotFound { id: job_id });
    };

    let job: Option<JobRow> = sqlx::query_as::<_, JobRow>(
        r#"
        UPDATE awa.jobs
        SET state = 'cancelled', finalized_at = now(),
            callback_id = NULL, callback_timeout_at = NULL,
            callback_filter = NULL, callback_on_complete = NULL,
            callback_on_fail = NULL, callback_transform = NULL
        WHERE id = $1 AND state NOT IN ('completed', 'failed', 'cancelled')
        RETURNING *
        "#,
    )
    .bind(job_id)
    .fetch_optional(tx.as_mut())
    .await?;

    let Some(job) = job else {
        return Err(AwaError::JobNotFound { id: job_id });
    };

    if matches!(prior_state, JobState::Running | JobState::WaitingExternal) {
        notify_cancellation_tx(tx, job.id, job.run_lease).await?;
    }

    Ok(Some(job))
}

/// Queue-storage candidate lookup for a unique key: the oldest nonterminal
/// job holding key `$1`. Shared by [`cancel_by_unique_key`] and
/// [`cancel_by_unique_key_tx`] so the two cannot drift.
///
/// Each source is filtered by the key where it is read, so a missing key
/// costs no more than reading the live work:
/// - available rows are walked lane by lane through `ready_segments` from the
///   claim cursor, the way a claim finds them, and probed along the ready key
///   within each segment's ring slot. The ready key leads with the ring slot,
///   so a lane range without it scans every retained ready row, completed
///   jobs included;
/// - scheduled and retryable rows use the `deferred_jobs` unique-key index;
/// - running and waiting jobs are read from `leases` and from open receipt
///   claims that have not been materialised into `leases`.
///
/// Without a queue, the open receipt claims are read in full before the key
/// filter, so this lookup costs what the claim ring retains. With `scoped`
/// see [`scoped_unique_key_candidate_sql`], which starts from the key.
fn unique_key_candidate_sql(schema: &str, scoped: bool) -> String {
    if scoped {
        return scoped_unique_key_candidate_sql(schema);
    }
    let open_running = crate::queue_storage::open_receipt_running_claims_sql(schema);
    format!(
        r#"
        WITH heads AS (
            SELECT
                claims.queue,
                claims.priority,
                claims.enqueue_shard,
                {schema}.sequence_next_value(claims.seq_name) AS claim_seq,
                {schema}.sequence_next_value(enqueues.seq_name) AS next_seq
            FROM {schema}.queue_claim_heads AS claims
            JOIN {schema}.queue_enqueue_heads AS enqueues
              ON enqueues.queue = claims.queue
             AND enqueues.priority = claims.priority
             AND enqueues.enqueue_shard = claims.enqueue_shard
        ),
        candidates AS (
            SELECT ready.job_id
            FROM heads
            CROSS JOIN LATERAL (
                SELECT
                    segment.ready_slot,
                    segment.ready_generation,
                    GREATEST(segment.first_lane_seq, heads.claim_seq) AS from_seq,
                    LEAST(segment.next_lane_seq, heads.next_seq) AS to_seq
                FROM {schema}.ready_segments AS segment
                WHERE segment.queue = heads.queue
                  AND segment.priority = heads.priority
                  AND segment.enqueue_shard = heads.enqueue_shard
                  AND segment.next_lane_seq > heads.claim_seq
                  AND segment.first_lane_seq < heads.next_seq
                ORDER BY segment.next_lane_seq
            ) AS segment
            -- OFFSET 0 keeps this a per-segment probe along the ready key;
            -- flattened, the key filter can lead the planner to scan every
            -- retained ready row instead.
            CROSS JOIN LATERAL (
                SELECT ready.*
                FROM {schema}.ready_entries AS ready
                WHERE ready.ready_slot = segment.ready_slot
                  AND ready.ready_generation = segment.ready_generation
                  AND ready.queue = heads.queue
                  AND ready.priority = heads.priority
                  AND ready.enqueue_shard = heads.enqueue_shard
                  AND ready.lane_seq >= segment.from_seq
                  AND ready.lane_seq < segment.to_seq
                  AND ready.unique_key = $1
                OFFSET 0
            ) AS ready
            WHERE NOT EXISTS (
                SELECT 1 FROM {schema}.ready_tombstones AS tomb
                WHERE tomb.ready_slot = ready.ready_slot
                  AND tomb.ready_generation = ready.ready_generation
                  AND tomb.queue = ready.queue
                  AND tomb.priority = ready.priority
                  AND tomb.enqueue_shard = ready.enqueue_shard
                  AND tomb.lane_seq = ready.lane_seq
                  OFFSET 0
            )
            UNION ALL
            SELECT job_id
            FROM {schema}.deferred_jobs
            WHERE unique_key = $1
            UNION ALL
            -- A running job's unique_key is stored on its ready_entries row;
            -- reach it through the lease's lane identity.
            SELECT leases.job_id
            FROM {schema}.leases AS leases
            JOIN LATERAL (
                SELECT 1
                FROM {schema}.ready_entries AS ready
                WHERE ready.ready_slot = leases.ready_slot
                  AND ready.ready_generation = leases.ready_generation
                  AND ready.queue = leases.queue
                  -- Leases keep the aged effective priority; match the ready attempt.
                  AND ready.job_id = leases.job_id
                  AND ready.run_lease + 1 = leases.run_lease
                  AND ready.enqueue_shard = leases.enqueue_shard
                  AND ready.lane_seq = leases.lane_seq
                  -- Moving a ready row tombstones the old one and re-inserts the same
                  -- attempt, which can reuse the old lane_seq on the new lane.
                  AND NOT EXISTS (
                      SELECT 1 FROM {schema}.ready_tombstones AS tomb
                      WHERE tomb.ready_slot = ready.ready_slot
                        AND tomb.ready_generation = ready.ready_generation
                        AND tomb.queue = ready.queue
                        AND tomb.priority = ready.priority
                        AND tomb.enqueue_shard = ready.enqueue_shard
                        AND tomb.lane_seq = ready.lane_seq
                        OFFSET 0
                  )
                  AND ready.unique_key = $1
                OFFSET 0
            ) AS ready ON TRUE
            UNION ALL
            -- Running receipt claims not yet materialised into `leases`.
            -- This leg reads every claim still in the claim ring before the
            -- key filter, so its cost follows claim-ring retention (bounded
            -- by claim rotation and pruning), not completed-job history.
            SELECT open_claims.job_id
            FROM ({open_running}) AS open_claims
            JOIN LATERAL (
                SELECT 1
                FROM {schema}.ready_entries AS ready
                WHERE ready.job_id = open_claims.job_id
                  AND ready.unique_key = $1
                LIMIT 1
            ) AS ready ON TRUE
        )
        SELECT job_id
        FROM candidates
        ORDER BY job_id ASC
        LIMIT 1
        "#
    )
}

/// The ready rows of the physical queues in `$2` that hold the key `$1`,
/// probed one ring slot at a time: the ready key leads with `ready_slot`, so
/// a filter on `queue` alone scans every retained ready row.
fn keyed_ready_rows_sql(schema: &str) -> String {
    let slots = crate::queue_storage::queue_slots_sql(schema);
    format!(
        r#"
            SELECT
                ready.job_id,
                ready.ready_slot,
                ready.ready_generation,
                ready.queue,
                ready.priority,
                ready.enqueue_shard,
                ready.lane_seq
            FROM {slots} AS slot(ready_slot)
            CROSS JOIN LATERAL (
                SELECT ready.*
                FROM {schema}.ready_entries AS ready
                WHERE ready.ready_slot = slot.ready_slot
                  AND ready.queue = ANY($2)
                  AND ready.unique_key = $1
                OFFSET 0
            ) AS ready
        "#
    )
}

/// The queue-scoped candidate lookup: starts from the queue's ready rows that
/// hold the key, read through the lane index, then keeps the ones still live.
/// Its cost follows that queue's retained rows, not other queues' backlogs or
/// the claim ring, which a large backlog elsewhere can keep from pruning.
///
/// - available: at or past the lane's claim cursor and not tombstoned;
/// - scheduled and retryable: the `deferred_jobs` unique-key index;
/// - running or waiting: in `leases` or on an open receipt claim, both
///   checked by `job_id` for just these jobs.
///
/// `$2` holds the physical queues of the logical queue.
fn scoped_unique_key_candidate_sql(schema: &str) -> String {
    let open_running = crate::queue_storage::open_receipt_running_claims_sql_for(
        schema,
        Some("ARRAY(SELECT keyed.job_id FROM keyed)"),
    );
    let keyed = keyed_ready_rows_sql(schema);
    format!(
        r#"
        WITH keyed AS MATERIALIZED (
            {keyed}
        ),
        candidates AS (
            SELECT keyed.job_id
            FROM keyed
            JOIN {schema}.queue_claim_heads AS claims
              ON claims.queue = keyed.queue
             AND claims.priority = keyed.priority
             AND claims.enqueue_shard = keyed.enqueue_shard
            WHERE keyed.lane_seq >= {schema}.sequence_next_value(claims.seq_name)
              AND NOT EXISTS (
                  SELECT 1 FROM {schema}.ready_tombstones AS tomb
                  WHERE tomb.ready_slot = keyed.ready_slot
                    AND tomb.ready_generation = keyed.ready_generation
                    AND tomb.queue = keyed.queue
                    AND tomb.priority = keyed.priority
                    AND tomb.enqueue_shard = keyed.enqueue_shard
                    AND tomb.lane_seq = keyed.lane_seq
                    OFFSET 0
              )
            UNION ALL
            SELECT job_id
            FROM {schema}.deferred_jobs
            WHERE unique_key = $1
            UNION ALL
            -- By job id rather than lane: a job moved to another queue
            -- while available is leased on its new lane.
            SELECT keyed.job_id
            FROM keyed
            WHERE EXISTS (
                SELECT 1 FROM {schema}.leases AS lease
                WHERE lease.job_id = keyed.job_id
            )
            UNION ALL
            SELECT open_claims.job_id
            FROM ({open_running}) AS open_claims
        )
        SELECT job_id
        FROM candidates
        ORDER BY job_id ASC
        LIMIT 1
        "#
    )
}

/// The physical queues that hold a logical queue's lanes, read from the
/// schema's `queue_lanes`: the queue itself and its `queue#N` stripes. The
/// admin store is rebuilt from the schema name alone, so its configured
/// stripe count is the default, not the one the runtime enqueues with.
async fn persisted_physical_queues(
    conn: &mut sqlx::PgConnection,
    schema: &str,
    queue: &str,
) -> Result<Vec<String>, AwaError> {
    let mut queues: Vec<String> = sqlx::query_scalar(audited_sql(format!(
        r#"
        SELECT DISTINCT lanes.queue
        FROM {schema}.queue_lanes AS lanes
        WHERE left(lanes.queue, char_length($1) + 1) = $1 || '#'
          AND substr(lanes.queue, char_length($1) + 2) ~ '^[0-9]+$'
        "#
    )))
    .bind(queue)
    .fetch_all(&mut *conn)
    .await?;
    queues.push(queue.to_string());
    Ok(queues)
}

/// The oldest nonterminal queue-storage job holding `unique_key`.
///
/// A queue is part of a key only when it was inserted with `by_queue`, so a
/// job holding a queue-scoped key was enqueued there: with a queue, its ready
/// rows are read from that queue alone. A job moved to another queue is
/// found through its original ready row while that row is retained, except
/// while it is available in the new queue; cancel it by id otherwise.
async fn queue_storage_unique_key_candidate(
    conn: &mut sqlx::PgConnection,
    store: &QueueStorage,
    unique_key: &[u8],
    queue: Option<&str>,
) -> Result<Option<i64>, AwaError> {
    let schema = store.schema();
    let Some(queue) = queue else {
        let sql = unique_key_candidate_sql(schema, false);
        return Ok(sqlx::query_scalar(audited_sql(sql))
            .bind(unique_key)
            .fetch_optional(&mut *conn)
            .await?);
    };
    let queues = persisted_physical_queues(&mut *conn, schema, queue).await?;
    // Available, running and waiting jobs all have a ready row in the queue.
    // Without one, only a scheduled or retryable job can hold the key, and
    // the deferred index answers that alone; the full lookup spans enough
    // partitioned tables that planning it costs several milliseconds.
    // One statement, so a job promoted from deferred_jobs to a ready row
    // between the two reads cannot be missed by both.
    let keyed = keyed_ready_rows_sql(schema);
    let (has_ready_rows, deferred): (bool, Option<i64>) = sqlx::query_as(audited_sql(format!(
        "SELECT EXISTS ({keyed}), \
                (SELECT job_id FROM {schema}.deferred_jobs WHERE unique_key = $1 \
                 ORDER BY job_id LIMIT 1)"
    )))
    .bind(unique_key)
    .bind(&queues)
    .fetch_one(&mut *conn)
    .await?;
    if !has_ready_rows {
        return Ok(deferred);
    }
    let sql = unique_key_candidate_sql(schema, true);
    Ok(sqlx::query_scalar(audited_sql(sql))
        .bind(unique_key)
        .bind(&queues)
        .fetch_optional(&mut *conn)
        .await?)
}

/// Canonical (non queue-storage) candidate lookup for a unique key.
const UNIQUE_KEY_CANDIDATE_SQL_CANONICAL: &str = r#"
    WITH candidates AS (
        SELECT id FROM awa.jobs_hot
        WHERE unique_key = $1 AND state NOT IN ('completed', 'failed', 'cancelled')
        UNION ALL
        SELECT id FROM awa.scheduled_jobs
        WHERE unique_key = $1 AND state NOT IN ('completed', 'failed', 'cancelled')
        ORDER BY id ASC
        LIMIT 1
    )
    SELECT id
    FROM candidates
    "#;

/// Cancel a job by its unique key components.
///
/// Reconstructs the BLAKE3 unique key from the same inputs used at insert time
/// (kind, optional queue, optional args, optional period bucket), then cancels
/// the single oldest matching non-terminal job. Returns `None` if no matching
/// job was found (already completed, already cancelled, or never existed).
///
/// The parameters must match what was used at insert time: pass `queue` only if
/// the original `UniqueOpts` had `by_queue: true`, `args` only if `by_args: true`,
/// and `period_bucket` only if `by_period` was set. Mismatched components produce
/// a different hash and the job won't be found.
///
/// Only one job is cancelled per call (the oldest by `id`). This is intentional:
/// unique key enforcement uses a state bitmask, so multiple rows with the same
/// key can legally coexist (e.g., one `waiting_external` + one `available`).
/// Cancelling all of them in one shot would be surprising.
///
/// This is useful when the caller knows the job kind and args but not the job ID —
/// e.g., cancelling a scheduled reminder when the triggering condition is resolved.
///
/// # Implementation notes
///
/// Queries `jobs_hot` and `scheduled_jobs` directly rather than the `awa.jobs`
/// UNION ALL view, because PostgreSQL does not support `FOR UPDATE` on UNION
/// views. The CTE selects the oldest candidate ID without row locks, then
/// delegates to `cancel(...)` so running jobs also emit the cooperative
/// in-flight cancellation notification. If the selected job completes before
/// `cancel(...)` locks it, the cancel becomes a no-op and returns `None`.
///
/// On the canonical engine the lookup scans `unique_key` on both physical
/// tables without a dedicated index. On queue storage, scheduled and
/// retryable rows are found by their unique-key index. With a `queue`, the
/// lookup reads that queue's ready rows in each ring slot, retained ones
/// included, and checks only the rows holding the key for being available,
/// leased or on an open receipt claim; its cost follows that queue's own
/// retained rows, not other queues' backlogs. Without a `queue`, available
/// rows are walked lane by lane from the claim cursor and open receipt claims
/// are read in full, so the cost follows what the claim ring retains. A job
/// moved to another queue while available is not found by a lookup that
/// names its original queue.
pub async fn cancel_by_unique_key(
    pool: &PgPool,
    kind: &str,
    queue: Option<&str>,
    args: Option<&serde_json::Value>,
    period_bucket: Option<i64>,
) -> Result<Option<JobRow>, AwaError> {
    let unique_key = crate::unique::compute_unique_key(kind, queue, args, period_bucket);

    if let Some(store) = active_queue_storage(pool).await? {
        let mut conn = pool.acquire().await?;
        let candidate =
            queue_storage_unique_key_candidate(&mut conn, &store, &unique_key, queue).await?;
        drop(conn);

        return match candidate {
            Some(job_id) => match cancel(pool, job_id).await {
                Err(AwaError::JobNotFound { .. }) => Ok(None),
                other => other,
            },
            None => Ok(None),
        };
    }

    // Find the oldest matching job across both physical tables, then route
    // through `cancel(...)` so running jobs emit the same cooperative
    // cancellation notification as ID-based admin cancels.
    let candidate: Option<i64> = sqlx::query_scalar(UNIQUE_KEY_CANDIDATE_SQL_CANONICAL)
        .bind(&unique_key)
        .fetch_optional(pool)
        .await?;

    match candidate {
        Some(job_id) => match cancel(pool, job_id).await {
            Ok(row) => Ok(row),
            Err(AwaError::JobNotFound { .. }) => Ok(None),
            Err(err) => Err(err),
        },
        None => Ok(None),
    }
}

/// Transaction-participating variant of [`cancel_by_unique_key`].
///
/// Resolves the candidate and cancels it on the caller-provided connection
/// `conn`, so the cancel is atomic with the caller's other work (and the
/// `awa:cancel` NOTIFY fires only on the caller's commit). A `&mut Transaction`
/// deref-coerces to `&mut PgConnection`. See [`cancel_tx`] for the
/// nested-transaction and queue-storage claim-cursor caveats.
pub async fn cancel_by_unique_key_tx(
    conn: &mut sqlx::PgConnection,
    kind: &str,
    queue: Option<&str>,
    args: Option<&serde_json::Value>,
    period_bucket: Option<i64>,
) -> Result<Option<JobRow>, AwaError> {
    let mut tx = conn.begin().await?;
    match cancel_by_unique_key_in_tx(&mut tx, kind, queue, args, period_bucket).await {
        Ok(row) => {
            tx.commit().await?;
            Ok(row)
        }
        Err(err) => {
            tx.rollback().await.ok();
            Err(err)
        }
    }
}

async fn cancel_by_unique_key_in_tx<'a>(
    tx: &mut sqlx::Transaction<'a, sqlx::Postgres>,
    kind: &str,
    queue: Option<&str>,
    args: Option<&serde_json::Value>,
    period_bucket: Option<i64>,
) -> Result<Option<JobRow>, AwaError> {
    let unique_key = crate::unique::compute_unique_key(kind, queue, args, period_bucket);

    if let Some(store) = active_queue_storage_in_tx(tx).await? {
        let candidate =
            queue_storage_unique_key_candidate(tx.as_mut(), &store, &unique_key, queue).await?;

        return match candidate {
            Some(job_id) => match cancel_in_tx(tx, job_id).await {
                Err(AwaError::JobNotFound { .. }) => Ok(None),
                other => other,
            },
            None => Ok(None),
        };
    }

    let candidate: Option<i64> = sqlx::query_scalar(UNIQUE_KEY_CANDIDATE_SQL_CANONICAL)
        .bind(&unique_key)
        .fetch_optional(tx.as_mut())
        .await?;

    match candidate {
        Some(job_id) => match cancel_in_tx(tx, job_id).await {
            Ok(row) => Ok(row),
            Err(AwaError::JobNotFound { .. }) => Ok(None),
            Err(err) => Err(err),
        },
        None => Ok(None),
    }
}

/// Result of a bulk failed-job retry ([`retry_failed_by_kind`] /
/// [`retry_failed_by_queue`]).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RetryFailedOutcome {
    /// Jobs actually transitioned back to runnable state.
    pub retried: Vec<JobRow>,
    /// Failed jobs matched by the scan that selected retry candidates.
    /// `matched - retried.len()` jobs raced to another state or were
    /// pruned between the scan and the retry.
    pub matched: u64,
    /// Cumulative count of failed rows pruned past the retention floor
    /// for the selected queue, summed over
    /// `queue_terminal_rollups` priorities. These rows can no longer be
    /// retried. `None` when the count cannot be scoped to the
    /// selection: kind-based retries (rollups carry no kind dimension)
    /// and the canonical (non queue-storage) backend.
    pub pruned_failed_count: Option<u64>,
}

/// Retry all failed jobs of a given kind.
pub async fn retry_failed_by_kind(
    pool: &PgPool,
    kind: &str,
) -> Result<RetryFailedOutcome, AwaError> {
    if let Some(store) = active_queue_storage(pool).await? {
        let sql = format!(
            r#"
            SELECT DISTINCT job_id
            FROM {schema}.done_entries
            WHERE kind = $1
              AND state = 'failed'
            ORDER BY job_id ASC
            "#,
            schema = store.schema()
        );
        let ids: Vec<i64> = sqlx::query_scalar(audited_sql(sql))
            .bind(kind)
            .fetch_all(pool)
            .await?;
        let (retried, matched) = store.retry_jobs_by_ids(pool, &ids).await?;
        return Ok(RetryFailedOutcome {
            retried,
            matched,
            pruned_failed_count: None,
        });
    }

    let rows = sqlx::query_as::<_, JobRow>(
        r#"
        UPDATE awa.jobs
        SET state = 'available', attempt = 0, run_at = now(),
            finalized_at = NULL, heartbeat_at = NULL, deadline_at = NULL
        WHERE kind = $1 AND state = 'failed'
        RETURNING *
        "#,
    )
    .bind(kind)
    .fetch_all(pool)
    .await?;

    Ok(RetryFailedOutcome {
        matched: rows.len() as u64,
        retried: rows,
        pruned_failed_count: None,
    })
}

/// Retry all failed jobs in a given queue.
pub async fn retry_failed_by_queue(
    pool: &PgPool,
    queue: &str,
) -> Result<RetryFailedOutcome, AwaError> {
    if let Some(store) = active_queue_storage(pool).await? {
        let sql = format!(
            r#"
            SELECT DISTINCT job_id
            FROM {schema}.done_entries
            WHERE queue = $1
              AND state = 'failed'
            ORDER BY job_id ASC
            "#,
            schema = store.schema()
        );
        let ids: Vec<i64> = sqlx::query_scalar(audited_sql(sql))
            .bind(queue)
            .fetch_all(pool)
            .await?;
        let (retried, matched) = store.retry_jobs_by_ids(pool, &ids).await?;
        let pruned_failed_count = store.pruned_failed_count_for_queue(pool, queue).await?;
        return Ok(RetryFailedOutcome {
            retried,
            matched,
            pruned_failed_count: Some(pruned_failed_count),
        });
    }

    let rows = sqlx::query_as::<_, JobRow>(
        r#"
        UPDATE awa.jobs
        SET state = 'available', attempt = 0, run_at = now(),
            finalized_at = NULL, heartbeat_at = NULL, deadline_at = NULL
        WHERE queue = $1 AND state = 'failed'
        RETURNING *
        "#,
    )
    .bind(queue)
    .fetch_all(pool)
    .await?;

    Ok(RetryFailedOutcome {
        matched: rows.len() as u64,
        retried: rows,
        pruned_failed_count: None,
    })
}

/// Discard (delete) all failed jobs of a given kind.
pub async fn discard_failed(pool: &PgPool, kind: &str) -> Result<u64, AwaError> {
    if let Some(store) = active_queue_storage(pool).await? {
        return store.discard_failed_by_kind(pool, kind).await;
    }

    let result = sqlx::query("DELETE FROM awa.jobs WHERE kind = $1 AND state = 'failed'")
        .bind(kind)
        .execute(pool)
        .await?;

    Ok(result.rows_affected())
}

/// Pause a queue. Affects all workers immediately.
pub async fn pause_queue<'e, E>(
    executor: E,
    queue: &str,
    paused_by: Option<&str>,
) -> Result<(), AwaError>
where
    E: PgExecutor<'e>,
{
    sqlx::query(
        r#"
        INSERT INTO awa.queue_meta (queue, paused, paused_at, paused_by)
        VALUES ($1, TRUE, now(), $2)
        ON CONFLICT (queue) DO UPDATE SET paused = TRUE, paused_at = now(), paused_by = $2
        "#,
    )
    .bind(queue)
    .bind(paused_by)
    .execute(executor)
    .await?;

    Ok(())
}

/// Per-queue runtime overrides (ADR-038, ADR-056). `None` fields mean "no
/// override" — dispatchers fall back to their builder-configured values.
#[derive(Debug, Clone, Default, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct QueueRuntimeOverrides {
    pub poll_interval_ms: Option<i32>,
    pub claim_batch_size: Option<i32>,
    /// Per-runtime rate limit, jobs started per second (ADR-010).
    pub rate_limit: Option<f64>,
    pub deadline_ms: Option<i64>,
    /// Burst for the per-runtime rate limit. Unset derives `ceil(rate)`.
    #[serde(default)]
    pub rate_burst: Option<i32>,
    /// Fleet-wide rate limit, jobs started per second across every live
    /// runtime serving the queue (ADR-056).
    #[serde(default)]
    pub fleet_rate_limit: Option<f64>,
    /// Burst for the fleet rate limit. Unset derives `ceil(fleet rate)`.
    #[serde(default)]
    pub fleet_rate_burst: Option<i32>,
}

impl QueueRuntimeOverrides {
    /// Whether any override needs migration v069's columns.
    fn uses_fleet_columns(&self) -> bool {
        self.rate_burst.is_some()
            || self.fleet_rate_limit.is_some()
            || self.fleet_rate_burst.is_some()
    }
}

/// Who changed a queue's overrides and why, recorded with the write.
#[derive(Debug, Clone, Default, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct QueueRuntimeOverrideAudit {
    pub updated_by: Option<String>,
    pub reason: Option<String>,
}

/// A queue's override row: the overrides, the revision every write advances,
/// and who last wrote them, when and why.
#[derive(Debug, Clone, Default, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct QueueRuntimeOverrideState {
    pub overrides: QueueRuntimeOverrides,
    /// Advanced by every write through this release's admin functions. 0
    /// before migration v069 or when nothing has been written.
    pub revision: i64,
    pub updated_at: Option<DateTime<Utc>>,
    pub updated_by: Option<String>,
    pub reason: Option<String>,
}

/// Replace the full override state for a queue (whole-row semantics: the
/// passed struct IS the new override set; `None` fields clear). Dispatchers
/// apply the change on their next refresh cadence without a restart.
pub async fn set_queue_runtime_overrides(
    pool: &PgPool,
    queue: &str,
    overrides: &QueueRuntimeOverrides,
) -> Result<(), AwaError> {
    set_queue_runtime_overrides_audited(
        pool,
        queue,
        overrides,
        &QueueRuntimeOverrideAudit::default(),
    )
    .await
    .map(|_| ())
}

/// [`set_queue_runtime_overrides`], recording who made the change and why.
/// Returns the new revision, or 0 on a schema before migration v069, which
/// keeps no revision and accepts only the ADR-038 overrides.
pub async fn set_queue_runtime_overrides_audited(
    pool: &PgPool,
    queue: &str,
    overrides: &QueueRuntimeOverrides,
    audit: &QueueRuntimeOverrideAudit,
) -> Result<i64, AwaError> {
    // The columns' CHECK constraints reject zero and negative rates but accept
    // NaN and infinity, which a token bucket cannot use.
    for rate in [overrides.rate_limit, overrides.fleet_rate_limit] {
        if rate.is_some_and(|rate| !rate.is_finite()) {
            return Err(AwaError::Validation(
                "a rate limit override must be a finite number".into(),
            ));
        }
    }
    let written: Result<i64, AwaError> = sqlx::query_scalar(
        r#"
        INSERT INTO awa.queue_meta (
            queue, paused,
            override_poll_interval_ms, override_claim_batch_size,
            override_rate_limit, override_deadline_ms,
            override_rate_burst, override_fleet_rate_limit, override_fleet_rate_burst,
            overrides_revision, overrides_updated_by, overrides_reason,
            overrides_updated_at
        )
        VALUES ($1, FALSE, $2, $3, $4, $5, $6, $7, $8, 1, $9, $10, now())
        ON CONFLICT (queue) DO UPDATE SET
            override_poll_interval_ms = EXCLUDED.override_poll_interval_ms,
            override_claim_batch_size = EXCLUDED.override_claim_batch_size,
            override_rate_limit = EXCLUDED.override_rate_limit,
            override_deadline_ms = EXCLUDED.override_deadline_ms,
            override_rate_burst = EXCLUDED.override_rate_burst,
            override_fleet_rate_limit = EXCLUDED.override_fleet_rate_limit,
            override_fleet_rate_burst = EXCLUDED.override_fleet_rate_burst,
            overrides_revision = awa.queue_meta.overrides_revision + 1,
            overrides_updated_by = EXCLUDED.overrides_updated_by,
            overrides_reason = EXCLUDED.overrides_reason,
            overrides_updated_at = now()
        RETURNING overrides_revision
        "#,
    )
    .bind(queue)
    .bind(overrides.poll_interval_ms)
    .bind(overrides.claim_batch_size)
    .bind(overrides.rate_limit)
    .bind(overrides.deadline_ms)
    .bind(overrides.rate_burst)
    .bind(overrides.fleet_rate_limit)
    .bind(overrides.fleet_rate_burst)
    .bind(audit.updated_by.as_deref())
    .bind(audit.reason.as_deref())
    .fetch_one(pool)
    .await
    .map_err(AwaError::from);
    match written {
        Err(err) if err.is_undefined_column() => {
            if overrides.uses_fleet_columns() {
                return Err(AwaError::Validation(
                    "fleet rate limits and rate bursts need migration v069: run `awa migrate`"
                        .into(),
                ));
            }
            set_legacy_queue_runtime_overrides(pool, queue, overrides).await?;
            Ok(0)
        }
        other => other,
    }
}

/// The ADR-038 override write, for a schema before migration v069.
async fn set_legacy_queue_runtime_overrides(
    pool: &PgPool,
    queue: &str,
    overrides: &QueueRuntimeOverrides,
) -> Result<(), AwaError> {
    sqlx::query(
        r#"
        INSERT INTO awa.queue_meta (
            queue, paused,
            override_poll_interval_ms, override_claim_batch_size,
            override_rate_limit, override_deadline_ms, overrides_updated_at
        )
        VALUES ($1, FALSE, $2, $3, $4, $5, now())
        ON CONFLICT (queue) DO UPDATE SET
            override_poll_interval_ms = EXCLUDED.override_poll_interval_ms,
            override_claim_batch_size = EXCLUDED.override_claim_batch_size,
            override_rate_limit = EXCLUDED.override_rate_limit,
            override_deadline_ms = EXCLUDED.override_deadline_ms,
            overrides_updated_at = now()
        "#,
    )
    .bind(queue)
    .bind(overrides.poll_interval_ms)
    .bind(overrides.claim_batch_size)
    .bind(overrides.rate_limit)
    .bind(overrides.deadline_ms)
    .execute(pool)
    .await?;
    Ok(())
}

/// Clear every override for a queue — dispatchers revert to their
/// builder-configured values on the next refresh.
pub async fn clear_queue_runtime_overrides(pool: &PgPool, queue: &str) -> Result<(), AwaError> {
    set_queue_runtime_overrides(pool, queue, &QueueRuntimeOverrides::default()).await
}

/// [`clear_queue_runtime_overrides`], recording who cleared them and why.
pub async fn clear_queue_runtime_overrides_audited(
    pool: &PgPool,
    queue: &str,
    audit: &QueueRuntimeOverrideAudit,
) -> Result<i64, AwaError> {
    set_queue_runtime_overrides_audited(pool, queue, &QueueRuntimeOverrides::default(), audit).await
}

/// The current override state for a queue (`None` when the queue has no
/// control-plane row).
pub async fn queue_runtime_overrides(
    pool: &PgPool,
    queue: &str,
) -> Result<Option<QueueRuntimeOverrides>, AwaError> {
    Ok(queue_runtime_override_state(pool, queue)
        .await?
        .map(|state| state.overrides))
}

/// A queue's override row with its revision and audit fields (`None` when
/// the queue has no control-plane row). On a schema before migration v069
/// it reads the ADR-038 overrides, with revision 0 and no audit.
pub async fn queue_runtime_override_state(
    pool: &PgPool,
    queue: &str,
) -> Result<Option<QueueRuntimeOverrideState>, AwaError> {
    Ok(queue_runtime_override_states_for(pool, &[queue.to_owned()])
        .await?
        .remove(queue))
}

/// [`queue_runtime_override_state`] for several queues in one query. A queue
/// without a control-plane row has no entry.
pub async fn queue_runtime_override_states_for(
    pool: &PgPool,
    queues: &[String],
) -> Result<HashMap<String, QueueRuntimeOverrideState>, AwaError> {
    #[derive(sqlx::FromRow)]
    struct OverrideRow {
        queue: String,
        override_poll_interval_ms: Option<i32>,
        override_claim_batch_size: Option<i32>,
        override_rate_limit: Option<f64>,
        override_deadline_ms: Option<i64>,
        override_rate_burst: Option<i32>,
        override_fleet_rate_limit: Option<f64>,
        override_fleet_rate_burst: Option<i32>,
        overrides_revision: i64,
        overrides_updated_at: Option<DateTime<Utc>>,
        overrides_updated_by: Option<String>,
        overrides_reason: Option<String>,
    }
    let read: Result<Vec<OverrideRow>, AwaError> = sqlx::query_as(
        r#"
        SELECT queue, override_poll_interval_ms, override_claim_batch_size,
               override_rate_limit, override_deadline_ms,
               override_rate_burst, override_fleet_rate_limit, override_fleet_rate_burst,
               overrides_revision, overrides_updated_at,
               overrides_updated_by, overrides_reason
        FROM awa.queue_meta
        WHERE queue = ANY($1)
        "#,
    )
    .bind(queues)
    .fetch_all(pool)
    .await
    .map_err(AwaError::from);
    let rows = match read {
        Err(err) if err.is_undefined_column() => {
            return legacy_queue_runtime_override_states(pool, queues).await;
        }
        other => other?,
    };
    Ok(rows
        .into_iter()
        .map(|row| {
            let state = QueueRuntimeOverrideState {
                overrides: QueueRuntimeOverrides {
                    poll_interval_ms: row.override_poll_interval_ms,
                    claim_batch_size: row.override_claim_batch_size,
                    rate_limit: row.override_rate_limit,
                    deadline_ms: row.override_deadline_ms,
                    rate_burst: row.override_rate_burst,
                    fleet_rate_limit: row.override_fleet_rate_limit,
                    fleet_rate_burst: row.override_fleet_rate_burst,
                },
                revision: row.overrides_revision,
                updated_at: row.overrides_updated_at,
                updated_by: row.overrides_updated_by,
                reason: row.overrides_reason,
            };
            (row.queue, state)
        })
        .collect())
}

async fn legacy_queue_runtime_override_states(
    pool: &PgPool,
    queues: &[String],
) -> Result<HashMap<String, QueueRuntimeOverrideState>, AwaError> {
    type OverrideRow = (
        String,
        Option<i32>,
        Option<i32>,
        Option<f64>,
        Option<i64>,
        Option<DateTime<Utc>>,
    );
    let rows: Vec<OverrideRow> = sqlx::query_as(
        r#"
        SELECT queue, override_poll_interval_ms, override_claim_batch_size,
               override_rate_limit, override_deadline_ms, overrides_updated_at
        FROM awa.queue_meta
        WHERE queue = ANY($1)
        "#,
    )
    .bind(queues)
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(
            |(queue, poll_interval_ms, claim_batch_size, rate_limit, deadline_ms, updated_at)| {
                let state = QueueRuntimeOverrideState {
                    overrides: QueueRuntimeOverrides {
                        poll_interval_ms,
                        claim_batch_size,
                        rate_limit,
                        deadline_ms,
                        ..Default::default()
                    },
                    updated_at,
                    ..Default::default()
                };
                (queue, state)
            },
        )
        .collect())
}

/// Resume a paused queue.
pub async fn resume_queue<'e, E>(executor: E, queue: &str) -> Result<(), AwaError>
where
    E: PgExecutor<'e>,
{
    sqlx::query("UPDATE awa.queue_meta SET paused = FALSE WHERE queue = $1")
        .bind(queue)
        .execute(executor)
        .await?;

    Ok(())
}

/// Drain a queue: cancel all non-running, non-terminal jobs.
///
/// On queue storage this also drains the queue's stripes: queues named
/// `<queue>#<digits>`. Jobs enqueued after the drain starts are left alone.
///
/// A scheduled, retryable or waiting job that another transaction has locked
/// is waited for, usually because it is being promoted or its callback has
/// come in. If it stays locked for 10
/// seconds, the drain fails.
///
/// Queue storage commits the drain in chunks. If it fails, the jobs of the
/// chunks before that stay cancelled, and the error does not say how many
/// they were. Draining again finishes the rest, along with any jobs enqueued
/// since. For exact totals, use a `cancel` batch operation filtered on the
/// queue.
pub async fn drain_queue(pool: &PgPool, queue: &str) -> Result<u64, AwaError> {
    if let Some(store) = active_queue_storage(pool).await? {
        return store.drain_queue(pool, queue).await;
    }

    let result = sqlx::query(
        r#"
        UPDATE awa.jobs
        SET state = 'cancelled', finalized_at = now(),
            callback_id = NULL, callback_timeout_at = NULL,
            callback_filter = NULL, callback_on_complete = NULL,
            callback_on_fail = NULL, callback_transform = NULL
        WHERE queue = $1 AND state IN ('available', 'scheduled', 'retryable', 'waiting_external')
        "#,
    )
    .bind(queue)
    .execute(pool)
    .await?;

    Ok(result.rows_affected())
}

/// Code-declared, operator-facing descriptor for a queue.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct QueueDescriptor {
    pub display_name: Option<String>,
    pub description: Option<String>,
    pub owner: Option<String>,
    pub docs_url: Option<String>,
    pub tags: Vec<String>,
    pub extra: serde_json::Value,
}

impl Default for QueueDescriptor {
    fn default() -> Self {
        Self {
            display_name: None,
            description: None,
            owner: None,
            docs_url: None,
            tags: Vec::new(),
            extra: serde_json::json!({}),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct NamedQueueDescriptor {
    pub queue: String,
    #[serde(flatten)]
    pub descriptor: QueueDescriptor,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct JobKindDescriptor {
    pub display_name: Option<String>,
    pub description: Option<String>,
    pub owner: Option<String>,
    pub docs_url: Option<String>,
    pub tags: Vec<String>,
    pub extra: serde_json::Value,
    /// The kind's declared output type (ADR-048). Registering a worker for a
    /// kind derived with `#[awa(output = T)]` fills this in.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output: Option<crate::OutputDescriptor>,
}

impl Default for JobKindDescriptor {
    fn default() -> Self {
        Self {
            display_name: None,
            description: None,
            owner: None,
            docs_url: None,
            tags: Vec::new(),
            extra: serde_json::json!({}),
            output: None,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct NamedJobKindDescriptor {
    pub kind: String,
    #[serde(flatten)]
    pub descriptor: JobKindDescriptor,
}

/// Columns bound per descriptor row. Must match the order used in
/// [`build_descriptor_upsert`] and the bind loop below.
const DESCRIPTOR_PARAMS_PER_ROW: u32 = 9;

/// Postgres caps bound parameters at 65535 per statement. A job-kind row with
/// an output descriptor binds 10, so 5000 rows stay at 50k.
const DESCRIPTOR_BATCH_SIZE: usize = 5000;

/// Build a batched INSERT ... VALUES (...), (...), ... ON CONFLICT upsert for
/// a descriptor catalog. `table` is `awa.queue_descriptors` or
/// `awa.job_kind_descriptors`; `pk` is `queue` or `kind`.
fn build_descriptor_upsert(table: &str, pk: &str, count: usize, with_output: bool) -> String {
    let output_column = if with_output { ", output" } else { "" };
    let mut query = format!(
        "INSERT INTO {table} (\
             {pk}, display_name, description, owner, docs_url, tags, extra, \
             descriptor_hash, sync_interval_ms{output_column}, created_at, updated_at, last_seen_at\
         ) VALUES "
    );
    let params_per_row = DESCRIPTOR_PARAMS_PER_ROW + u32::from(with_output);
    let mut param_index = 1u32;
    for i in 0..count {
        if i > 0 {
            query.push_str(", ");
        }
        query.push('(');
        for param in 0..params_per_row {
            query.push_str(&format!("${}, ", param_index + param));
        }
        query.push_str("now(), now(), now())");
        param_index += params_per_row;
    }
    // updated_at only advances when the hash changes — so an untouched
    // descriptor keeps its original `updated_at` timestamp across ticks
    // but still gets a fresh `last_seen_at` for liveness.
    let output_update = if with_output {
        "output = EXCLUDED.output, "
    } else {
        ""
    };
    query.push_str(&format!(
        " ON CONFLICT ({pk}) DO UPDATE SET \
             display_name = EXCLUDED.display_name, \
             description = EXCLUDED.description, \
             owner = EXCLUDED.owner, \
             docs_url = EXCLUDED.docs_url, \
             tags = EXCLUDED.tags, \
             extra = EXCLUDED.extra, \
             {output_update}\
             descriptor_hash = EXCLUDED.descriptor_hash, \
             sync_interval_ms = EXCLUDED.sync_interval_ms, \
             updated_at = CASE \
                 WHEN {table}.descriptor_hash IS DISTINCT FROM EXCLUDED.descriptor_hash \
                 THEN now() ELSE {table}.updated_at \
             END, \
             last_seen_at = now()"
    ));
    query
}

/// Upsert queue descriptors declared by the worker runtime.
///
/// Descriptor rows are part of the control-plane catalog and intentionally
/// separate from mutable queue runtime state in `awa.queue_meta`.
///
/// Descriptors are upserted in batched multi-row statements — one round-trip
/// per [`DESCRIPTOR_BATCH_SIZE`] descriptors rather than one per descriptor.
/// For typical fleets (≤100 queues / ≤500 kinds) that collapses to a single
/// round-trip per sync call.
pub async fn sync_queue_descriptors(
    pool: &PgPool,
    descriptors: &[NamedQueueDescriptor],
    sync_interval: std::time::Duration,
) -> Result<(), AwaError> {
    if descriptors.is_empty() {
        return Ok(());
    }
    let sync_interval_ms = sync_interval.as_millis() as i64;

    for chunk in descriptors.chunks(DESCRIPTOR_BATCH_SIZE) {
        let hashes: Vec<String> = chunk
            .iter()
            .map(|named| named.descriptor.descriptor_hash())
            .collect();
        let sql = build_descriptor_upsert("awa.queue_descriptors", "queue", chunk.len(), false);
        let mut query = sqlx::query(audited_sql(sql));
        for (named, hash) in chunk.iter().zip(hashes.iter()) {
            query = query
                .bind(&named.queue)
                .bind(named.descriptor.display_name.as_deref())
                .bind(named.descriptor.description.as_deref())
                .bind(named.descriptor.owner.as_deref())
                .bind(named.descriptor.docs_url.as_deref())
                .bind(&named.descriptor.tags)
                .bind(&named.descriptor.extra)
                .bind(hash.as_str())
                .bind(sync_interval_ms);
        }
        query.execute(pool).await?;
    }

    Ok(())
}

/// Upsert job-kind descriptors declared by the worker runtime. Batched the
/// same way as [`sync_queue_descriptors`].
pub async fn sync_job_kind_descriptors(
    pool: &PgPool,
    descriptors: &[NamedJobKindDescriptor],
    sync_interval: std::time::Duration,
) -> Result<(), AwaError> {
    if descriptors.is_empty() {
        return Ok(());
    }
    let sync_interval_ms = sync_interval.as_millis() as i64;
    // Migration v052 adds the output column; a binary ahead of it syncs the
    // rest of the descriptor.
    let with_output: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM pg_attribute \
         WHERE attrelid = 'awa.job_kind_descriptors'::regclass \
           AND attname = 'output' AND NOT attisdropped)",
    )
    .fetch_one(pool)
    .await?;

    for chunk in descriptors.chunks(DESCRIPTOR_BATCH_SIZE) {
        let hashes: Vec<String> = chunk
            .iter()
            .map(|named| named.descriptor.descriptor_hash())
            .collect();
        let sql =
            build_descriptor_upsert("awa.job_kind_descriptors", "kind", chunk.len(), with_output);
        let mut query = sqlx::query(audited_sql(sql));
        for (named, hash) in chunk.iter().zip(hashes.iter()) {
            query = query
                .bind(&named.kind)
                .bind(named.descriptor.display_name.as_deref())
                .bind(named.descriptor.description.as_deref())
                .bind(named.descriptor.owner.as_deref())
                .bind(named.descriptor.docs_url.as_deref())
                .bind(&named.descriptor.tags)
                .bind(&named.descriptor.extra)
                .bind(hash.as_str())
                .bind(sync_interval_ms);
            if with_output {
                query = query.bind(
                    named
                        .descriptor
                        .output
                        .as_ref()
                        .map(|output| sqlx::types::Json(output.clone())),
                );
            }
        }
        query.execute(pool).await?;
    }

    Ok(())
}

impl QueueDescriptor {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn display_name(mut self, display_name: impl Into<String>) -> Self {
        self.display_name = Some(display_name.into());
        self
    }

    pub fn description(mut self, description: impl Into<String>) -> Self {
        self.description = Some(description.into());
        self
    }

    pub fn owner(mut self, owner: impl Into<String>) -> Self {
        self.owner = Some(owner.into());
        self
    }

    pub fn docs_url(mut self, docs_url: impl Into<String>) -> Self {
        self.docs_url = Some(docs_url.into());
        self
    }

    pub fn tags<I, S>(mut self, tags: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.tags = tags.into_iter().map(Into::into).collect();
        self
    }

    pub fn tag(mut self, tag: impl Into<String>) -> Self {
        self.tags.push(tag.into());
        self
    }

    pub fn extra(mut self, extra: serde_json::Value) -> Self {
        self.extra = extra;
        self
    }

    pub fn descriptor_hash(&self) -> String {
        let payload = serde_json::json!({
            "display_name": self.display_name,
            "description": self.description,
            "owner": self.owner,
            "docs_url": self.docs_url,
            "tags": self.tags,
            "extra": canonicalize_json(&self.extra),
        });
        #[expect(
            clippy::expect_used,
            reason = "a serde_json::Value always serializes to JSON"
        )]
        let encoded = serde_json::to_vec(&payload)
            .expect("queue descriptor JSON serialization should not fail");
        hex::encode(blake3::hash(&encoded).as_bytes())
    }
}

impl JobKindDescriptor {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn display_name(mut self, display_name: impl Into<String>) -> Self {
        self.display_name = Some(display_name.into());
        self
    }

    pub fn description(mut self, description: impl Into<String>) -> Self {
        self.description = Some(description.into());
        self
    }

    pub fn owner(mut self, owner: impl Into<String>) -> Self {
        self.owner = Some(owner.into());
        self
    }

    pub fn docs_url(mut self, docs_url: impl Into<String>) -> Self {
        self.docs_url = Some(docs_url.into());
        self
    }

    pub fn tags<I, S>(mut self, tags: I) -> Self
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        self.tags = tags.into_iter().map(Into::into).collect();
        self
    }

    pub fn tag(mut self, tag: impl Into<String>) -> Self {
        self.tags.push(tag.into());
        self
    }

    pub fn extra(mut self, extra: serde_json::Value) -> Self {
        self.extra = extra;
        self
    }

    /// Describe the kind's output (ADR-048).
    pub fn output(mut self, output: crate::OutputDescriptor) -> Self {
        self.output = Some(output);
        self
    }

    pub fn descriptor_hash(&self) -> String {
        let mut payload = serde_json::json!({
            "display_name": self.display_name,
            "description": self.description,
            "owner": self.owner,
            "docs_url": self.docs_url,
            "tags": self.tags,
            "extra": canonicalize_json(&self.extra),
        });
        // Only a declared output joins the hash, so descriptors without one
        // keep the hash earlier binaries computed.
        if let Some(output) = &self.output {
            #[expect(
                clippy::expect_used,
                reason = "a derived Serialize descriptor always converts to a JSON value"
            )]
            let output_value = serde_json::to_value(output).expect("output descriptor serializes");
            payload["output"] = canonicalize_json(&output_value);
        }
        #[expect(
            clippy::expect_used,
            reason = "a serde_json::Value always serializes to JSON"
        )]
        let encoded = serde_json::to_vec(&payload)
            .expect("job kind descriptor JSON serialization should not fail");
        hex::encode(blake3::hash(&encoded).as_bytes())
    }
}

fn canonicalize_json(value: &serde_json::Value) -> serde_json::Value {
    match value {
        serde_json::Value::Object(map) => {
            let mut keys: Vec<_> = map.keys().cloned().collect();
            keys.sort();
            let mut out = serde_json::Map::with_capacity(map.len());
            for key in keys {
                if let Some(child) = map.get(&key) {
                    out.insert(key, canonicalize_json(child));
                }
            }
            serde_json::Value::Object(out)
        }
        serde_json::Value::Array(values) => {
            serde_json::Value::Array(values.iter().map(canonicalize_json).collect())
        }
        _ => value.clone(),
    }
}

#[derive(Debug, Clone, Serialize, sqlx::FromRow)]
pub struct QueueOverview {
    pub queue: String,
    pub display_name: Option<String>,
    pub description: Option<String>,
    pub owner: Option<String>,
    pub docs_url: Option<String>,
    pub tags: Vec<String>,
    pub extra: serde_json::Value,
    pub descriptor_last_seen_at: Option<DateTime<Utc>>,
    pub descriptor_stale: bool,
    pub descriptor_mismatch: bool,
    /// All non-terminal jobs for the queue, including running and waiting_external.
    /// Includes `available`, so it is an estimate while `available_is_estimate`
    /// is set.
    pub total_queued: i64,
    pub scheduled: i64,
    pub available: i64,
    /// `available` is a head-sequence estimate for at least one lane whose
    /// backlog exceeds [`AVAILABLE_LANE_EXACT_COUNT_CAP`]; otherwise it is exact.
    pub available_is_estimate: bool,
    pub retryable: i64,
    pub running: i64,
    pub failed: i64,
    pub waiting_external: i64,
    pub completed_last_hour: i64,
    /// Seconds since the earliest `run_at` among the available rows counted.
    /// While `available_is_estimate` is set this is a lower bound: a job
    /// moved or aged into a lane behind its first
    /// [`AVAILABLE_LANE_EXACT_COUNT_CAP`] rows is not seen.
    pub lag_seconds: Option<f64>,
    pub paused: bool,
    /// When the queue was paused; `None` while it is not paused.
    pub paused_at: Option<DateTime<Utc>>,
    /// Who paused the queue, as given to the pause; `None` while it is not
    /// paused or when the pause named no one.
    pub paused_by: Option<String>,
}

#[derive(Debug, Clone, Serialize, sqlx::FromRow)]
pub struct JobKindOverview {
    pub kind: String,
    pub display_name: Option<String>,
    pub description: Option<String>,
    pub owner: Option<String>,
    pub docs_url: Option<String>,
    pub tags: Vec<String>,
    pub extra: serde_json::Value,
    /// The kind's declared output type, from its descriptor (ADR-048).
    pub output: Option<serde_json::Value>,
    pub descriptor_last_seen_at: Option<DateTime<Utc>>,
    pub descriptor_stale: bool,
    pub descriptor_mismatch: bool,
    pub job_count: i64,
    pub queue_count: i64,
    /// The queues counted in `queue_count`, sorted by name.
    pub queues: Vec<String>,
    pub completed_last_hour: i64,
    /// Jobs of this kind ready to claim now.
    pub available: i64,
    /// Jobs of this kind waiting for their next attempt after a failure.
    pub retryable: i64,
    /// Jobs of this kind running, not counting those waiting for a callback.
    pub running: i64,
    /// Failed jobs of this kind, not counting dead letters (which
    /// `QueueOverview::failed` does count).
    pub failed: i64,
    /// Dead-lettered jobs of this kind; always 0 without queue storage,
    /// which the DLQ needs.
    pub dead_lettered: i64,
}

/// Snapshot of a per-queue rate limit configuration.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct RateLimitSnapshot {
    pub max_rate: f64,
    pub burst: u32,
}

/// Runtime concurrency mode for a queue.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum QueueRuntimeMode {
    HardReserved,
    Weighted,
}

/// Per-queue configuration published by a worker runtime instance.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct QueueRuntimeConfigSnapshot {
    pub mode: QueueRuntimeMode,
    pub max_workers: Option<u32>,
    pub min_workers: Option<u32>,
    pub weight: Option<u32>,
    pub global_max_workers: Option<u32>,
    pub poll_interval_ms: u64,
    pub deadline_duration_secs: u64,
    pub priority_aging_interval_secs: u64,
    #[serde(default)]
    pub claimers: Option<u16>,
    #[serde(default)]
    pub claim_batch_size: Option<usize>,
    #[serde(default)]
    pub dlq_enabled: Option<bool>,
    pub rate_limit: Option<RateLimitSnapshot>,
    /// How often the runtime heartbeats the attempts it runs, in
    /// milliseconds. A runtime-wide setting, repeated on each of its queues;
    /// `None` from a runtime that doesn't report it.
    #[serde(default)]
    pub heartbeat_interval_ms: Option<u64>,
    /// The builder's fleet rate limit (ADR-056), before overrides.
    #[serde(default)]
    pub fleet_rate_limit: Option<RateLimitSnapshot>,
}

/// Runtime state for one queue on one worker instance.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct QueueRuntimeSnapshot {
    pub queue: String,
    pub in_flight: u32,
    pub overflow_held: Option<u32>,
    pub config: QueueRuntimeConfigSnapshot,
    /// The rate limit this runtime applied (ADR-056). Absent from runtimes
    /// before ADR-056.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub rate_control: Option<QueueRateControlSnapshot>,
}

/// The rate limit one runtime applied to a queue: its weight in the fleet
/// share, the override revision it read, its share of the fleet limit, and
/// the rate and burst its bucket enforces.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct QueueRateControlSnapshot {
    /// This runtime's worker capacity for the queue, its weight in the share.
    pub weight: u32,
    /// The `overrides_revision` the runtime last applied.
    pub applied_overrides_revision: i64,
    /// This runtime's share of the fleet limit, when one is in effect.
    pub fleet_share: Option<f64>,
    /// The rate the runtime enforces: the lower of its runtime limit and its
    /// share of the fleet limit. `None` when the queue is unlimited.
    pub effective_rate_limit: Option<RateLimitSnapshot>,
}

/// This runtime's share of a fleet limit: its weight over the total weight of
/// the live runtimes serving the queue, itself included (ADR-056).
pub fn fleet_rate_share(own_weight: u32, other_weights: impl IntoIterator<Item = u32>) -> f64 {
    let own = f64::from(own_weight.max(1));
    let total = own
        + other_weights
            .into_iter()
            .map(|weight| f64::from(weight.max(1)))
            .sum::<f64>();
    own / total
}

/// The share weights, by queue, of every live runtime other than `exclude`,
/// from runtime snapshots. A runtime is live while its snapshot is within the
/// stale cutoff and it is not shutting down. A runtime from before ADR-056
/// publishes no weight; its worker capacity from its configuration stands in,
/// so the share stays conservative while it runs.
pub async fn live_queue_rate_weights<'a, A>(
    conn: A,
    exclude: Uuid,
) -> Result<HashMap<String, Vec<u32>>, AwaError>
where
    A: Acquire<'a, Database = Postgres>,
{
    let mut weights: HashMap<String, Vec<u32>> = HashMap::new();
    let (live, _) = runtime_instances(conn, Some(0)).await?;
    for instance in live {
        if instance.instance_id == exclude || instance.stale || instance.shutting_down {
            continue;
        }
        for snapshot in instance.queues {
            let weight = queue_rate_weight(&snapshot);
            weights.entry(snapshot.queue).or_default().push(weight);
        }
    }
    Ok(weights)
}

fn queue_rate_weight(snapshot: &QueueRuntimeSnapshot) -> u32 {
    snapshot
        .rate_control
        .as_ref()
        .map(|control| control.weight)
        .or(snapshot.config.max_workers)
        .or(snapshot.config.min_workers)
        .unwrap_or(1)
}

/// Which live runtimes applied a queue's current override revision.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct QueueOverrideApplication {
    /// Live runtimes serving the queue.
    pub live_runtimes: usize,
    /// Of those, the ones reporting the current revision applied.
    pub applied_current: usize,
    pub runtimes: Vec<RuntimeRateControl>,
}

/// One live runtime's applied rate limit for a queue.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RuntimeRateControl {
    pub instance_id: Uuid,
    pub hostname: Option<String>,
    /// `None` for a runtime from before ADR-056, which reports nothing.
    pub rate_control: Option<QueueRateControlSnapshot>,
}

/// Report which live runtimes serving `queue` applied override `revision`.
pub async fn queue_override_application<'a, A>(
    conn: A,
    queue: &str,
    revision: i64,
) -> Result<QueueOverrideApplication, AwaError>
where
    A: Acquire<'a, Database = Postgres>,
{
    let (live, _) = runtime_instances(conn, Some(0)).await?;
    let runtimes: Vec<RuntimeRateControl> = live
        .into_iter()
        .filter(|instance| !instance.stale && !instance.shutting_down)
        .filter_map(|instance| {
            let snapshot = instance
                .queues
                .into_iter()
                .find(|snapshot| snapshot.queue == queue)?;
            Some(RuntimeRateControl {
                instance_id: instance.instance_id,
                hostname: instance.hostname,
                rate_control: snapshot.rate_control,
            })
        })
        .collect();
    let applied_current = runtimes
        .iter()
        .filter(|runtime| {
            runtime
                .rate_control
                .as_ref()
                .is_some_and(|control| control.applied_overrides_revision >= revision)
        })
        .count();
    Ok(QueueOverrideApplication {
        live_runtimes: runtimes.len(),
        applied_current,
        runtimes,
    })
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum StorageCapability {
    Canonical,
    CanonicalDrainOnly,
    QueueStorage,
}

impl StorageCapability {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Canonical => "canonical",
            Self::CanonicalDrainOnly => "canonical_drain_only",
            Self::QueueStorage => "queue_storage",
        }
    }
}

impl fmt::Display for StorageCapability {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for StorageCapability {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "canonical" => Ok(Self::Canonical),
            "canonical_drain_only" => Ok(Self::CanonicalDrainOnly),
            "queue_storage" => Ok(Self::QueueStorage),
            _ => Err(value.to_string()),
        }
    }
}

/// Operator-selected execution role used during a `0.5.x → 0.6` storage
/// transition. Persisted on `awa.runtime_instances` so the SQL gate for
/// `enter_mixed_transition` can require a runtime that will actually
/// execute queue-storage work after routing flips, rather than only
/// inspecting the more permissive `storage_capability` snapshot
/// (auto-role runtimes report `queue_storage` while in
/// canonical/prepared but downgrade to `canonical_drain_only` post-flip).
#[derive(Debug, Clone, Copy, Default, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum TransitionRole {
    /// Default. Resolves storage at startup from `awa.storage_status()`
    /// and follows whatever the cluster is doing. Auto runtimes started
    /// before mixed_transition cannot satisfy the queue-storage executor
    /// gate; they're meant to drain canonical first and then have new
    /// auto runtimes spin up post-flip to take over queue_storage work.
    #[default]
    Auto,
    /// Stay on canonical execution regardless of transition state. Used
    /// for runtimes that should keep draining canonical even after
    /// routing flips.
    CanonicalDrain,
    /// Always execute queue-storage work, including pre-flip when state
    /// is `prepared`. At least one live runtime in this role is required
    /// before `awa.storage_enter_mixed_transition()` will succeed.
    QueueStorageTarget,
}

impl TransitionRole {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::CanonicalDrain => "canonical_drain",
            Self::QueueStorageTarget => "queue_storage_target",
        }
    }
}

impl fmt::Display for TransitionRole {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl FromStr for TransitionRole {
    type Err = String;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "auto" => Ok(Self::Auto),
            "canonical_drain" => Ok(Self::CanonicalDrain),
            "queue_storage_target" => Ok(Self::QueueStorageTarget),
            _ => Err(value.to_string()),
        }
    }
}

/// Data written by a worker runtime into the observability snapshot table.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RuntimeSnapshotInput {
    pub instance_id: Uuid,
    pub hostname: Option<String>,
    pub pid: i32,
    pub version: String,
    pub storage_capability: StorageCapability,
    #[serde(default)]
    pub transition_role: TransitionRole,
    pub started_at: DateTime<Utc>,
    pub snapshot_interval_ms: i64,
    pub healthy: bool,
    pub postgres_connected: bool,
    pub poll_loop_alive: bool,
    pub heartbeat_alive: bool,
    pub maintenance_alive: bool,
    pub shutting_down: bool,
    pub leader: bool,
    /// Whether this runtime contends for maintenance leadership. Recorded in
    /// `awa.runtime_maintenance_eligibility` only when false, and only once
    /// migration v067 is applied.
    #[serde(default = "maintenance_leader_default")]
    pub maintenance_leader: bool,
    pub global_max_workers: Option<u32>,
    pub queues: Vec<QueueRuntimeSnapshot>,
    pub queue_descriptor_hashes: HashMap<String, String>,
    pub job_kind_descriptor_hashes: HashMap<String, String>,
}

fn maintenance_leader_default() -> bool {
    true
}

/// A worker runtime instance as exposed through the admin API.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RuntimeInstance {
    pub instance_id: Uuid,
    pub hostname: Option<String>,
    pub pid: i32,
    pub version: String,
    pub storage_capability: StorageCapability,
    #[serde(default)]
    pub transition_role: TransitionRole,
    pub started_at: DateTime<Utc>,
    pub last_seen_at: DateTime<Utc>,
    pub snapshot_interval_ms: i64,
    pub stale: bool,
    pub healthy: bool,
    pub postgres_connected: bool,
    pub poll_loop_alive: bool,
    pub heartbeat_alive: bool,
    pub maintenance_alive: bool,
    pub shutting_down: bool,
    pub leader: bool,
    /// Whether this runtime may become maintenance leader. False only for a
    /// runtime started with `maintenance_leader(false)` on a database with
    /// migration v067; runtimes from before the option always contend, so they report true.
    #[serde(default = "maintenance_leader_default")]
    pub maintenance_leader: bool,
    pub global_max_workers: Option<u32>,
    pub queues: Vec<QueueRuntimeSnapshot>,
    /// When the instance first failed to write its long-running attempts
    /// since its last successful write ([ADR-055]); `None` while its list is
    /// current, and for runtimes that do not publish one.
    ///
    /// [ADR-055]: https://github.com/hardbyte/awa/blob/main/docs/adr/055-attempt-instance.md
    #[serde(default)]
    pub attempts_unpublished_since: Option<DateTime<Utc>>,
}

impl RuntimeInstance {
    /// Whether this runtime could take maintenance leadership now: it is
    /// live, not shutting down, and has not opted out.
    pub fn can_take_leadership(&self) -> bool {
        !self.stale && !self.shutting_down && self.maintenance_leader
    }

    /// How long after its last snapshot a runtime that publishes every
    /// `interval_ms` stops counting as live.
    #[doc(hidden)]
    pub fn stale_cutoff(interval_ms: i64) -> Duration {
        let interval_ms = max(interval_ms, 1_000);
        Duration::milliseconds(max(interval_ms.saturating_mul(3), 30_000))
    }

    fn from_db_row(row: RuntimeInstanceRow, now: DateTime<Utc>) -> Result<Self, AwaError> {
        let stale = row.last_seen_at + Self::stale_cutoff(row.snapshot_interval_ms) < now;
        let storage_capability =
            StorageCapability::from_str(&row.storage_capability).map_err(|value| {
                AwaError::Validation(format!(
                    "invalid storage capability in runtime_instances: {value}"
                ))
            })?;
        let transition_role = TransitionRole::from_str(&row.transition_role).map_err(|value| {
            AwaError::Validation(format!(
                "invalid transition_role in runtime_instances: {value}"
            ))
        })?;
        Ok(Self {
            instance_id: row.instance_id,
            hostname: row.hostname,
            pid: row.pid,
            version: row.version,
            storage_capability,
            transition_role,
            started_at: row.started_at,
            last_seen_at: row.last_seen_at,
            snapshot_interval_ms: row.snapshot_interval_ms,
            stale,
            healthy: row.healthy,
            postgres_connected: row.postgres_connected,
            poll_loop_alive: row.poll_loop_alive,
            heartbeat_alive: row.heartbeat_alive,
            maintenance_alive: row.maintenance_alive,
            shutting_down: row.shutting_down,
            leader: row.leader,
            maintenance_leader: row.maintenance_leader,
            global_max_workers: row.global_max_workers.map(|v| v as u32),
            queues: row.queues.0,
            attempts_unpublished_since: row.attempts_unpublished_since,
        })
    }
}

/// Cluster-wide runtime overview.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RuntimeOverview {
    pub total_instances: usize,
    pub live_instances: usize,
    pub stale_instances: usize,
    pub healthy_instances: usize,
    pub leader_instances: usize,
    /// Live runtimes, not shutting down, that may become maintenance leader.
    /// Zero while runtimes are live means none of them will take leadership.
    #[serde(default)]
    pub leader_eligible_instances: usize,
    /// Every live instance, and up to [`STALE_INSTANCES_LISTED`] stale ones.
    pub instances: Vec<RuntimeInstance>,
}

/// How many stale instances [`runtime_overview`] lists, those seen last.
pub const STALE_INSTANCES_LISTED: i64 = 100;

/// Queue-centric runtime/config summary aggregated across worker instances.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct QueueRuntimeSummary {
    pub queue: String,
    pub instance_count: usize,
    pub live_instances: usize,
    pub stale_instances: usize,
    pub healthy_instances: usize,
    pub total_in_flight: u64,
    pub overflow_held_total: Option<u64>,
    pub config_mismatch: bool,
    pub config: Option<QueueRuntimeConfigSnapshot>,
}

fn queue_runtime_configs_match(
    left: &QueueRuntimeConfigSnapshot,
    right: &QueueRuntimeConfigSnapshot,
) -> bool {
    left.mode == right.mode
        && left.max_workers == right.max_workers
        && left.min_workers == right.min_workers
        && left.weight == right.weight
        && left.global_max_workers == right.global_max_workers
        && left.poll_interval_ms == right.poll_interval_ms
        && left.deadline_duration_secs == right.deadline_duration_secs
        && left.priority_aging_interval_secs == right.priority_aging_interval_secs
        && left.rate_limit == right.rate_limit
        && left.fleet_rate_limit == right.fleet_rate_limit
        && (left.dlq_enabled.is_none()
            || right.dlq_enabled.is_none()
            || left.dlq_enabled == right.dlq_enabled)
}

fn representative_queue_runtime_config(
    configs: &[QueueRuntimeConfigSnapshot],
) -> Option<QueueRuntimeConfigSnapshot> {
    let first = configs.first()?;
    if first.dlq_enabled.is_some() {
        return Some(first.clone());
    }

    configs
        .iter()
        .find(|candidate| {
            candidate.dlq_enabled.is_some() && queue_runtime_configs_match(first, candidate)
        })
        .cloned()
        .or_else(|| Some(first.clone()))
}

#[derive(Debug, sqlx::FromRow)]
struct RuntimeInstanceRow {
    instance_id: Uuid,
    hostname: Option<String>,
    pid: i32,
    version: String,
    storage_capability: String,
    transition_role: String,
    started_at: DateTime<Utc>,
    last_seen_at: DateTime<Utc>,
    snapshot_interval_ms: i64,
    healthy: bool,
    postgres_connected: bool,
    poll_loop_alive: bool,
    heartbeat_alive: bool,
    maintenance_alive: bool,
    shutting_down: bool,
    leader: bool,
    maintenance_leader: bool,
    global_max_workers: Option<i32>,
    queues: Json<Vec<QueueRuntimeSnapshot>>,
    attempts_unpublished_since: Option<DateTime<Utc>>,
}

/// Upsert a runtime observability snapshot for one worker instance.
///
/// A snapshot with `maintenance_leader: false` also records the opt-out in
/// `awa.runtime_maintenance_eligibility` when that table exists and the role
/// may insert into it; see [`maintenance_eligibility_reportable`]. Recording
/// the opt-out is best-effort: a failure is logged and never stops the
/// snapshot, which the fleet relies on to tell live runtimes from dead ones.
pub async fn upsert_runtime_snapshot<'a, A>(
    conn: A,
    snapshot: &RuntimeSnapshotInput,
) -> Result<(), AwaError>
where
    A: Acquire<'a, Database = Postgres>,
{
    let mut conn = conn.acquire().await?;
    upsert_runtime_snapshot_on(&mut conn, snapshot).await
}

/// [`upsert_runtime_snapshot`] on a connection, or a transaction open on it.
pub async fn upsert_runtime_snapshot_on(
    conn: &mut sqlx::PgConnection,
    snapshot: &RuntimeSnapshotInput,
) -> Result<(), AwaError> {
    // Recorded before the snapshot row, so a reader never sees a new
    // opted-out runtime without its opt-out.
    if !snapshot.maintenance_leader {
        if let Err(err) = record_maintenance_opt_out(conn, snapshot.instance_id).await {
            tracing::warn!(
                error = %err,
                "Could not record this runtime's maintenance leadership opt-out"
            );
        }
    }
    sqlx::query(
        r#"
        INSERT INTO awa.runtime_instances (
            cron_protocol,
            instance_id,
            hostname,
            pid,
            version,
            binary_version,
            storage_capability,
            transition_role,
            started_at,
            last_seen_at,
            snapshot_interval_ms,
            healthy,
            postgres_connected,
            poll_loop_alive,
            heartbeat_alive,
            maintenance_alive,
            shutting_down,
            leader,
            global_max_workers,
            queues,
            queue_descriptor_hashes,
            job_kind_descriptor_hashes
        )
        VALUES (
            $20, $1, $2, $3, $4, $4, $5, $6, $7, now(), $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19
        )
        ON CONFLICT (instance_id) DO UPDATE SET
            cron_protocol = EXCLUDED.cron_protocol,
            hostname = EXCLUDED.hostname,
            pid = EXCLUDED.pid,
            version = EXCLUDED.version,
            -- #371 staged upgrade: a 0.7+ binary stamps binary_version (=
            -- its semver) so the flip gate can tell the fleet is flip-aware.
            -- A 0.6 binary's UPSERT does not name this column, so its rows
            -- stay NULL — the unambiguous "pre-flip binary" signal.
            binary_version = EXCLUDED.binary_version,
            storage_capability = EXCLUDED.storage_capability,
            transition_role = EXCLUDED.transition_role,
            started_at = EXCLUDED.started_at,
            last_seen_at = now(),
            snapshot_interval_ms = EXCLUDED.snapshot_interval_ms,
            healthy = EXCLUDED.healthy,
            postgres_connected = EXCLUDED.postgres_connected,
            poll_loop_alive = EXCLUDED.poll_loop_alive,
            heartbeat_alive = EXCLUDED.heartbeat_alive,
            maintenance_alive = EXCLUDED.maintenance_alive,
            shutting_down = EXCLUDED.shutting_down,
            leader = EXCLUDED.leader,
            global_max_workers = EXCLUDED.global_max_workers,
            queues = EXCLUDED.queues,
            queue_descriptor_hashes = EXCLUDED.queue_descriptor_hashes,
            job_kind_descriptor_hashes = EXCLUDED.job_kind_descriptor_hashes
        "#,
    )
    .bind(snapshot.instance_id)
    .bind(snapshot.hostname.as_deref())
    .bind(snapshot.pid)
    .bind(&snapshot.version)
    .bind(snapshot.storage_capability.as_str())
    .bind(snapshot.transition_role.as_str())
    .bind(snapshot.started_at)
    .bind(snapshot.snapshot_interval_ms)
    .bind(snapshot.healthy)
    .bind(snapshot.postgres_connected)
    .bind(snapshot.poll_loop_alive)
    .bind(snapshot.heartbeat_alive)
    .bind(snapshot.maintenance_alive)
    .bind(snapshot.shutting_down)
    .bind(snapshot.leader)
    .bind(snapshot.global_max_workers.map(|v| v as i32))
    .bind(Json(&snapshot.queues))
    .bind(Json(&snapshot.queue_descriptor_hashes))
    .bind(Json(&snapshot.job_kind_descriptor_hashes))
    .bind(crate::cron_reconciliation::CRON_PROTOCOL_VERSION)
    .execute(&mut *conn)
    .await?;

    Ok(())
}

/// Record that `instance_id` never contends for maintenance leadership, if
/// the table exists and this role may insert into it. Runs in a savepoint when
/// `conn` is already in a transaction, so a failure leaves that transaction
/// usable.
async fn record_maintenance_opt_out(
    conn: &mut sqlx::PgConnection,
    instance_id: Uuid,
) -> Result<(), AwaError> {
    let mut tx = crate::isolation::begin_read_committed_on(conn).await?;
    if !eligibility_table_usable(&mut tx, &["INSERT"]).await? {
        return Ok(());
    }
    // No conflict target: naming `instance_id` would also need SELECT on it.
    // The primary key is the table's only unique constraint.
    sqlx::query(
        "INSERT INTO awa.runtime_maintenance_eligibility (instance_id, maintenance_leader) \
         VALUES ($1, false) ON CONFLICT DO NOTHING",
    )
    .bind(instance_id)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(())
}

/// Whether `awa.runtime_maintenance_eligibility` exists and this role holds
/// every one of `privileges` on it. The table comes from migration v067, so a
/// binary may run against a database without it, or with a role that was
/// never granted it; both read as "every runtime is eligible".
pub(crate) async fn eligibility_table_usable(
    conn: &mut sqlx::PgConnection,
    privileges: &'static [&'static str],
) -> Result<bool, AwaError> {
    // has_table_privilege with a comma-separated list is true when *any* of
    // them is held, so each privilege is checked on its own.
    let usable: bool = sqlx::query_scalar(
        "SELECT to_regclass('awa.runtime_maintenance_eligibility') IS NOT NULL \
           AND (SELECT bool_and(has_table_privilege('awa.runtime_maintenance_eligibility', privilege)) \
                FROM unnest($1::text[]) AS privilege)",
    )
    .bind(privileges)
    .fetch_one(&mut *conn)
    .await?;
    Ok(usable)
}

/// SQL for whether the `awa.runtime_instances` row aliased `runtime` may lead,
/// for the tables this role can read.
pub(crate) async fn maintenance_leader_sql(
    conn: &mut sqlx::PgConnection,
) -> Result<&'static str, AwaError> {
    Ok(if eligibility_table_usable(conn, &["SELECT"]).await? {
        "NOT EXISTS (SELECT 1 FROM awa.runtime_maintenance_eligibility AS eligibility \
                     WHERE eligibility.instance_id = runtime.instance_id \
                       AND NOT eligibility.maintenance_leader)"
    } else {
        "true"
    })
}

/// Whether a runtime that opts out of maintenance leadership can have that
/// opt-out recorded and seen: migration v067 is applied and this role may insert into its table and read it.
/// Without `SELECT` the role's own reads, including its check for other
/// runtimes that may lead, treat every runtime as eligible. When false the
/// runtime still never leads, but it reads, and may be reported, as eligible.
pub async fn maintenance_eligibility_reportable<'a, A>(conn: A) -> Result<bool, AwaError>
where
    A: Acquire<'a, Database = Postgres>,
{
    let mut conn = conn.acquire().await?;
    eligibility_table_usable(&mut conn, &["INSERT", "SELECT"]).await
}

/// Delete eligibility rows whose runtime snapshot row has gone. Rows younger
/// than `min_age` are kept, so a runtime's opt-out recorded just before its
/// first snapshot is not swept. Returns the number of rows deleted, or zero
/// when the table is absent or this role may not delete from it.
pub async fn cleanup_runtime_maintenance_eligibility<'a, A>(
    conn: A,
    min_age: Duration,
) -> Result<u64, AwaError>
where
    A: Acquire<'a, Database = Postgres>,
{
    let mut conn = conn.acquire().await?;
    // The WHERE clause reads the table's columns, which needs SELECT too.
    if !eligibility_table_usable(&mut conn, &["DELETE", "SELECT"]).await? {
        return Ok(0);
    }
    let seconds = max(min_age.num_seconds(), 1);
    let result = sqlx::query(
        "DELETE FROM awa.runtime_maintenance_eligibility AS eligibility \
         WHERE eligibility.recorded_at < now() - make_interval(secs => $1) \
           AND NOT EXISTS (SELECT 1 FROM awa.runtime_instances AS runtime \
                           WHERE runtime.instance_id = eligibility.instance_id)",
    )
    .bind(seconds)
    .execute(&mut *conn)
    .await?;
    Ok(result.rows_affected())
}

/// Opportunistically delete long-stale runtime snapshot rows.
pub async fn cleanup_runtime_snapshots<'e, E>(
    executor: E,
    max_age: Duration,
) -> Result<u64, AwaError>
where
    E: PgExecutor<'e>,
{
    let seconds = max(max_age.num_seconds(), 1);
    let result = sqlx::query(
        "DELETE FROM awa.runtime_instances WHERE last_seen_at < now() - make_interval(secs => $1)",
    )
    .bind(seconds)
    .execute(executor)
    .await?;

    Ok(result.rows_affected())
}

/// Delete the long-running attempt lists ([ADR-055]) of instances whose
/// runtime snapshot is gone and whose list is older than `max_age`, the age
/// [`cleanup_runtime_snapshots`] deletes snapshots at, so a dead instance's
/// list lasts as long as its snapshot and a live instance's unchanged list is
/// kept. Returns 0 on a schema before v065.
///
/// [ADR-055]: https://github.com/hardbyte/awa/blob/main/docs/adr/055-attempt-instance.md
pub async fn cleanup_runtime_attempts(pool: &PgPool, max_age: Duration) -> Result<u64, AwaError> {
    if !runtime_attempts_installed(pool).await? {
        return Ok(0);
    }
    let seconds = max(max_age.num_seconds(), 1);
    let result = sqlx::query(
        r#"
        DELETE FROM awa.runtime_attempts AS attempts
        WHERE attempts.published_at < now() - make_interval(secs => $1)
          AND NOT EXISTS (
              SELECT 1 FROM awa.runtime_instances AS runtime
              WHERE runtime.instance_id = attempts.instance_id
          )
        "#,
    )
    .bind(seconds)
    .execute(pool)
    .await?;
    Ok(result.rows_affected())
}

/// Whether `awa.runtime_attempts` (migration v065) exists.
async fn runtime_attempts_installed(pool: &PgPool) -> Result<bool, AwaError> {
    let installed: bool =
        sqlx::query_scalar("SELECT to_regclass('awa.runtime_attempts') IS NOT NULL")
            .fetch_one(pool)
            .await?;
    Ok(installed)
}

/// The instance that lists an attempt as one of its long-running attempts,
/// and when it published that list ([ADR-055]).
///
/// [ADR-055]: https://github.com/hardbyte/awa/blob/main/docs/adr/055-attempt-instance.md
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct AttemptInstance {
    pub instance_id: Uuid,
    pub reported_at: DateTime<Utc>,
}

/// The instances that list each `(job_id, run_lease)` attempt, for the
/// storage the database runs on now as `awa.active_queue_storage_schema()`
/// resolves it ([ADR-055]).
///
/// Pass each job's current `run_lease`, read with its state, and only for
/// jobs that are `running` or `waiting_external`: a list names an attempt
/// until its runtime drops it, which can be after the attempt finished or was
/// rescued, and the `run_lease` keeps an old list from naming a newer attempt
/// of the same job. Attempts no instance lists are absent from the map, as is
/// everything on a schema before v065. The age of a list does not limit it:
/// while storage has the attempt open under that `run_lease`, the instance
/// that listed it holds it, or held it last if it has died.
///
/// [ADR-055]: https://github.com/hardbyte/awa/blob/main/docs/adr/055-attempt-instance.md
pub async fn attempt_instances(
    pool: &PgPool,
    attempts: &[(i64, i64)],
) -> Result<HashMap<(i64, i64), AttemptInstance>, AwaError> {
    if attempts.is_empty() || !runtime_attempts_installed(pool).await? {
        return Ok(HashMap::new());
    }
    let schema: Option<String> = sqlx::query_scalar("SELECT awa.active_queue_storage_schema()")
        .fetch_one(pool)
        .await?;
    let (job_ids, run_leases): (Vec<i64>, Vec<i64>) = attempts.iter().copied().unzip();
    let rows: Vec<(i64, i64, Uuid, DateTime<Utc>)> = sqlx::query_as(
        r#"
        SELECT listed.job_id, listed.run_lease, attempts.instance_id, attempts.published_at
        FROM awa.runtime_attempts AS attempts
        CROSS JOIN LATERAL unnest(attempts.job_ids, attempts.run_leases)
            AS listed(job_id, run_lease)
        WHERE attempts.storage_schema IS NOT DISTINCT FROM $1
          AND attempts.job_ids && $2
          AND (listed.job_id, listed.run_lease) IN (
              SELECT wanted.job_id, wanted.run_lease
              FROM unnest($2::bigint[], $3::bigint[]) AS wanted(job_id, run_lease)
          )
        ORDER BY attempts.published_at DESC
        "#,
    )
    .bind(schema)
    .bind(&job_ids)
    .bind(&run_leases)
    .fetch_all(pool)
    .await?;
    let mut found = HashMap::with_capacity(rows.len());
    for (job_id, run_lease, instance_id, reported_at) in rows {
        // Only one live runtime can hold an attempt; if two lists name it,
        // the newer one wins.
        found.entry((job_id, run_lease)).or_insert(AttemptInstance {
            instance_id,
            reported_at,
        });
    }
    Ok(found)
}

/// One instance's published list of long-running attempts ([ADR-055]).
///
/// [ADR-055]: https://github.com/hardbyte/awa/blob/main/docs/adr/055-attempt-instance.md
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuntimeAttempts {
    pub instance_id: Uuid,
    /// The queue-storage schema the instance claims from; `None` on
    /// canonical storage.
    pub storage_schema: Option<String>,
    pub published_at: DateTime<Utc>,
    /// How many long-running attempts the instance held when it published,
    /// listed or not.
    pub held_total: i32,
    /// The listed `(job_id, run_lease)` attempts, oldest first, at most
    /// 1,000.
    pub attempts: Vec<(i64, i64)>,
}

/// The long-running attempts `instance_id` last published ([ADR-055]);
/// `None` when it has no list, including on a schema before v065.
///
/// [ADR-055]: https://github.com/hardbyte/awa/blob/main/docs/adr/055-attempt-instance.md
pub async fn runtime_attempts(
    pool: &PgPool,
    instance_id: Uuid,
) -> Result<Option<RuntimeAttempts>, AwaError> {
    if !runtime_attempts_installed(pool).await? {
        return Ok(None);
    }
    type Row = (Option<String>, DateTime<Utc>, i32, Vec<i64>, Vec<i64>);
    let row: Option<Row> = sqlx::query_as(
        r#"
        SELECT storage_schema, published_at, held_total, job_ids, run_leases
        FROM awa.runtime_attempts
        WHERE instance_id = $1
        "#,
    )
    .bind(instance_id)
    .fetch_optional(pool)
    .await?;
    Ok(row.map(
        |(storage_schema, published_at, held_total, job_ids, run_leases)| RuntimeAttempts {
            instance_id,
            storage_schema,
            published_at,
            held_total,
            attempts: job_ids.into_iter().zip(run_leases).collect(),
        },
    ))
}

/// Delete descriptor rows whose `last_seen_at` is older than `max_age`.
///
/// Intended to run on the maintenance leader's cleanup cycle — a descriptor
/// whose declaring code has been retired would otherwise linger in the
/// catalog forever, showing as permanently stale. Descriptors are
/// best-effort (no FK from `awa.jobs*`), so deletion is safe: if a worker
/// later re-declares the same queue / kind, the next sync recreates the
/// row from the declaration.
///
/// `table` must be `awa.queue_descriptors` or `awa.job_kind_descriptors`;
/// the caller is expected to dispatch both in turn.
pub async fn cleanup_stale_descriptors<'e, E>(
    executor: E,
    table: &str,
    max_age: Duration,
) -> Result<u64, AwaError>
where
    E: PgExecutor<'e>,
{
    if !matches!(table, "awa.queue_descriptors" | "awa.job_kind_descriptors") {
        return Err(AwaError::Validation(format!(
            "cleanup_stale_descriptors: unknown table {table:?}"
        )));
    }
    let seconds = max(max_age.num_seconds(), 1);
    // Table name is an authenticated literal from the match above — safe
    // to interpolate into the statement.
    let sql = format!("DELETE FROM {table} WHERE last_seen_at < now() - make_interval(secs => $1)");
    let result = sqlx::query(audited_sql(sql))
        .bind(seconds)
        .execute(executor)
        .await?;
    Ok(result.rows_affected())
}

/// List all runtime instances ordered with leader/live instances first.
pub async fn list_runtime_instances<'a, A>(conn: A) -> Result<Vec<RuntimeInstance>, AwaError>
where
    A: Acquire<'a, Database = Postgres>,
{
    let (instances, _) = runtime_instances(conn, None).await?;
    Ok(instances)
}

/// `RuntimeInstance::stale_cutoff`, by the database's clock.
const STALE_SQL: &str = "(last_seen_at \
     + make_interval(secs => GREATEST(30.0, snapshot_interval_ms * 0.003)) < now())";

/// Runtime instances, live ones first with the leader ahead, and how many the
/// table holds. With `stale_limit`, only that many stale ones are read, those
/// seen last: a stale row is kept for a day, so a fleet that restarts often
/// can have thousands beside a few live ones.
pub(crate) async fn runtime_instances<'a, A>(
    conn: A,
    stale_limit: Option<i64>,
) -> Result<(Vec<RuntimeInstance>, usize), AwaError>
where
    A: Acquire<'a, Database = Postgres>,
{
    let mut conn = conn.acquire().await?;
    read_runtime_instances(&mut conn, stale_limit).await
}

/// Whether a live runtime other than `instance_id` may take maintenance
/// leadership. Takes one connection, because the leader asks on the session
/// that holds its lock while its pool has none to give. False when this role
/// can't read which runtimes opted out, since each would then count.
pub async fn another_runtime_can_lead(
    conn: &mut sqlx::PgConnection,
    instance_id: Uuid,
) -> Result<bool, AwaError> {
    if !eligibility_table_usable(conn, &["SELECT"]).await? {
        return Ok(false);
    }
    let (instances, _) = read_runtime_instances(conn, None).await?;
    Ok(instances
        .iter()
        .any(|instance| instance.instance_id != instance_id && instance.can_take_leadership()))
}

/// [`runtime_instances`] on one connection. Reborrowing a connection through
/// a generic `Acquire` makes the caller's future not `Send`.
async fn read_runtime_instances(
    conn: &mut sqlx::PgConnection,
    stale_limit: Option<i64>,
) -> Result<(Vec<RuntimeInstance>, usize), AwaError> {
    let maintenance_leader = maintenance_leader_sql(&mut *conn).await?;
    let total: i64 = match stale_limit {
        Some(_) => {
            sqlx::query_scalar("SELECT count(*) FROM awa.runtime_instances")
                .fetch_one(&mut *conn)
                .await?
        }
        None => 0,
    };
    let rows = sqlx::query_as::<_, RuntimeInstanceRow>(audited_sql(format!(
        r#"
        SELECT
            instance_id,
            hostname,
            pid,
            version,
            storage_capability,
            transition_role,
            started_at,
            last_seen_at,
            snapshot_interval_ms,
            healthy,
            postgres_connected,
            poll_loop_alive,
            heartbeat_alive,
            maintenance_alive,
            shutting_down,
            leader,
            {maintenance_leader} AS maintenance_leader,
            global_max_workers,
            queues,
            -- Read through the row so a schema before v065, which has no
            -- such column, reads it as null.
            (to_jsonb(runtime) ->> 'attempts_unpublished_since')::timestamptz
                AS attempts_unpublished_since
        FROM awa.runtime_instances AS runtime
        WHERE $1::bigint IS NULL
           OR NOT {STALE_SQL}
           OR instance_id IN (
               SELECT instance_id FROM awa.runtime_instances
               WHERE {STALE_SQL}
               ORDER BY last_seen_at DESC
               LIMIT $1
           )
        ORDER BY leader DESC, last_seen_at DESC, started_at DESC
        "#
    )))
    .bind(stale_limit)
    .fetch_all(&mut *conn)
    .await?;

    let now = Utc::now();
    let instances = rows
        .into_iter()
        .map(|row| RuntimeInstance::from_db_row(row, now))
        .collect::<Result<Vec<_>, _>>()?;
    // Without a limit the list is the count. With one, a runtime can register
    // between the two statements.
    let total = usize::try_from(total).unwrap_or(0).max(instances.len());
    Ok((instances, total))
}

/// Cluster runtime overview with instance list.
///
/// The counts cover every instance. The list has every live one and the
/// [`STALE_INSTANCES_LISTED`] stale ones seen last.
pub async fn runtime_overview<'a, A>(conn: A) -> Result<RuntimeOverview, AwaError>
where
    A: Acquire<'a, Database = Postgres>,
{
    let (instances, total_instances) =
        runtime_instances(conn, Some(STALE_INSTANCES_LISTED)).await?;
    let live_instances = instances.iter().filter(|i| !i.stale).count();
    let stale_instances = total_instances.saturating_sub(live_instances);
    let healthy_instances = instances.iter().filter(|i| !i.stale && i.healthy).count();
    let leader_instances = instances.iter().filter(|i| !i.stale && i.leader).count();
    let leader_eligible_instances = instances.iter().filter(|i| i.can_take_leadership()).count();

    Ok(RuntimeOverview {
        total_instances,
        live_instances,
        stale_instances,
        healthy_instances,
        leader_instances,
        leader_eligible_instances,
        instances,
    })
}

/// What the stale runtimes say of one queue.
#[derive(Debug, sqlx::FromRow)]
struct StaleQueueRow {
    queue: String,
    instances: i64,
    /// Their distinct configs, the one seen last first. Empty for a queue
    /// that a live runtime serves, whose config comes from that runtime.
    configs: sqlx::types::Json<Vec<QueueRuntimeConfigSnapshot>>,
}

/// Stale runtimes counted per queue by the database. Their snapshots can be
/// 16 KB each and there can be thousands, so they aren't sent to the caller.
async fn stale_queue_runtimes(
    conn: &mut sqlx::PgConnection,
    live: &[RuntimeInstance],
) -> Result<Vec<StaleQueueRow>, AwaError> {
    let listed: Vec<Uuid> = live.iter().map(|instance| instance.instance_id).collect();
    let live_queues: Vec<&str> = live
        .iter()
        .filter(|instance| !instance.stale)
        .flat_map(|instance| &instance.queues)
        .map(|queue| queue.queue.as_str())
        .collect::<std::collections::BTreeSet<_>>()
        .into_iter()
        .collect();
    Ok(sqlx::query_as(audited_sql(format!(
        r#"
        SELECT
            queue,
            sum(instances)::bigint AS instances,
            COALESCE(
                jsonb_agg(config ORDER BY seen DESC) FILTER (WHERE config IS NOT NULL),
                '[]'::jsonb
            ) AS configs
        FROM (
            SELECT
                entry ->> 'queue' AS queue,
                CASE WHEN entry ->> 'queue' <> ALL($2::text[]) THEN entry -> 'config' END
                    AS config,
                count(*) AS instances,
                max(last_seen_at) AS seen
            FROM awa.runtime_instances
            CROSS JOIN LATERAL jsonb_array_elements(queues) AS entry
            WHERE {STALE_SQL} AND instance_id <> ALL($1::uuid[])
            GROUP BY 1, 2
        ) AS by_config
        GROUP BY queue
        "#
    )))
    .bind(listed)
    .bind(live_queues)
    .fetch_all(conn)
    .await?)
}

/// Queue runtime/config summary aggregated across worker snapshots.
pub async fn queue_runtime_summary<'a, A>(conn: A) -> Result<Vec<QueueRuntimeSummary>, AwaError>
where
    A: Acquire<'a, Database = Postgres>,
{
    let mut conn = conn.acquire().await?;
    let (instances, _) = read_runtime_instances(&mut conn, Some(0)).await?;
    let mut stale_queues: HashMap<String, StaleQueueRow> =
        stale_queue_runtimes(&mut conn, &instances)
            .await?
            .into_iter()
            .map(|row| (row.queue.clone(), row))
            .collect();
    let mut by_queue: HashMap<String, Vec<(bool, bool, QueueRuntimeSnapshot)>> = HashMap::new();

    for instance in instances {
        let is_live = !instance.stale;
        let is_healthy = is_live && instance.healthy;
        for queue in instance.queues {
            by_queue
                .entry(queue.queue.clone())
                .or_default()
                .push((is_live, is_healthy, queue));
        }
    }
    for queue in stale_queues.keys() {
        by_queue.entry(queue.clone()).or_default();
    }

    let mut summaries: Vec<_> = by_queue
        .into_iter()
        .map(|(queue, entries)| {
            let stale = stale_queues.remove(&queue);
            let stale_count = stale
                .as_ref()
                .map_or(0, |row| usize::try_from(row.instances).unwrap_or(0));
            let instance_count = entries.len() + stale_count;
            let live_instances = entries.iter().filter(|(live, _, _)| *live).count();
            let stale_instances = instance_count.saturating_sub(live_instances);
            let healthy_instances = entries.iter().filter(|(_, healthy, _)| *healthy).count();
            let total_in_flight = entries
                .iter()
                .filter(|(live, _, _)| *live)
                .map(|(_, _, queue)| u64::from(queue.in_flight))
                .sum();

            let overflow_total: u64 = entries
                .iter()
                .filter(|(live, _, _)| *live)
                .filter_map(|(_, _, queue)| queue.overflow_held.map(u64::from))
                .sum();

            let live_configs: Vec<_> = entries
                .iter()
                .filter(|(live, _, _)| *live)
                .map(|(_, _, queue)| queue.config.clone())
                .collect();
            let config_candidates = if live_configs.is_empty() {
                entries
                    .iter()
                    .map(|(_, _, queue)| queue.config.clone())
                    .chain(stale.into_iter().flat_map(|row| row.configs.0))
                    .collect::<Vec<_>>()
            } else {
                live_configs
            };
            let config = representative_queue_runtime_config(&config_candidates);
            let config_mismatch = config_candidates.iter().skip(1).any(|candidate| {
                config
                    .as_ref()
                    .is_some_and(|cfg| !queue_runtime_configs_match(cfg, candidate))
            });

            QueueRuntimeSummary {
                queue,
                instance_count,
                live_instances,
                stale_instances,
                healthy_instances,
                total_in_flight,
                overflow_held_total: config
                    .as_ref()
                    .filter(|cfg| cfg.mode == QueueRuntimeMode::Weighted)
                    .map(|_| overflow_total),
                config_mismatch,
                config,
            }
        })
        .collect();

    summaries.sort_by(|a, b| a.queue.cmp(&b.queue));
    Ok(summaries)
}

/// Get queue overviews for all known queues.
///
/// On queue storage, counts come from the live-work tables through
/// [`crate::queue_storage::queue_signals_sql`].
///
/// On the canonical engine it is a hybrid read: per-state counts come from
/// the `queue_state_counts` cache table (eventually consistent, ~2s lag),
/// while `lag_seconds` and `completed_last_hour` are computed live from
/// `jobs_hot`.
///
/// The cache is kept fresh by the maintenance leader's dirty-key
/// recompute (~2s) and full reconciliation (~60s). Also warmed during
/// `migrate()`.
///
/// For exact cached counts in tests without a running maintenance
/// leader, call `flush_dirty_admin_metadata()` first.
pub async fn queue_overviews(pool: &PgPool) -> Result<Vec<QueueOverview>, AwaError> {
    queue_overviews_with(pool, PruneGate::Shared).await
}

/// [`queue_overviews`] for the maintenance leader, whose own prune may be the
/// one holding long reads back: it must not wait for itself.
#[doc(hidden)]
pub async fn queue_overviews_for_maintenance(
    pool: &PgPool,
) -> Result<Vec<QueueOverview>, AwaError> {
    queue_overviews_with(pool, PruneGate::Unused).await
}

async fn queue_overviews_with(
    pool: &PgPool,
    gate: PruneGate,
) -> Result<Vec<QueueOverview>, AwaError> {
    if let Some(store) = active_queue_storage(pool).await? {
        // `queue_state_counts` isn't maintained on queue storage, and the
        // `current_jobs` view expands every retained completion, so counts
        // come from the live-work tables instead.
        let sql = format!(
            r#"
            {signals_cte},
            all_queues AS (
                SELECT queue FROM signals
                UNION
                SELECT queue FROM awa.queue_descriptors
                UNION
                SELECT queue FROM awa.queue_meta
                UNION
                SELECT DISTINCT descriptor.key AS queue
                FROM awa.runtime_instances runtime
                CROSS JOIN LATERAL jsonb_each_text(runtime.queue_descriptor_hashes) AS descriptor(key, value)
            ),
            live_queue_descriptor_variants AS (
                SELECT
                    descriptor.key AS queue,
                    count(DISTINCT descriptor.value)::bigint AS descriptor_variant_count
                FROM awa.runtime_instances runtime
                CROSS JOIN LATERAL jsonb_each_text(runtime.queue_descriptor_hashes) AS descriptor(key, value)
                WHERE runtime.last_seen_at + make_interval(
                    secs => GREATEST(((GREATEST(runtime.snapshot_interval_ms, 1000) / 1000) * 3)::int, 30)
                ) >= now()
                GROUP BY descriptor.key
            )
            SELECT
                q.queue,
                qd.display_name,
                qd.description,
                qd.owner,
                qd.docs_url,
                COALESCE(qd.tags, ARRAY[]::text[]) AS tags,
                COALESCE(qd.extra, '{{}}'::jsonb) AS extra,
                qd.last_seen_at AS descriptor_last_seen_at,
                CASE
                    WHEN qd.last_seen_at IS NULL THEN FALSE
                    ELSE qd.last_seen_at + make_interval(
                        secs => GREATEST(((COALESCE(qd.sync_interval_ms, 10000) / 1000) * 3)::int, 30)
                    ) < now()
                END AS descriptor_stale,
                COALESCE(qdv.descriptor_variant_count, 0) > 1 AS descriptor_mismatch,
                COALESCE(sg.scheduled + sg.available + sg.running + sg.retryable + sg.waiting_external, 0)
                    AS total_queued,
                COALESCE(sg.scheduled, 0) AS scheduled,
                COALESCE(sg.available, 0) AS available,
                COALESCE(sg.available_is_estimate, FALSE) AS available_is_estimate,
                COALESCE(sg.retryable, 0) AS retryable,
                COALESCE(sg.running, 0) AS running,
                COALESCE(sg.failed_done + sg.failed_dlq, 0) AS failed,
                COALESCE(sg.waiting_external, 0) AS waiting_external,
                COALESCE(sg.completed_last_hour, 0) AS completed_last_hour,
                sg.lag_seconds,
                COALESCE(qm.paused, FALSE) AS paused,
                CASE WHEN qm.paused THEN qm.paused_at END AS paused_at,
                CASE WHEN qm.paused THEN qm.paused_by END AS paused_by
            FROM all_queues q
            LEFT JOIN signals sg ON sg.queue = q.queue
            LEFT JOIN awa.queue_descriptors qd ON qd.queue = q.queue
            LEFT JOIN live_queue_descriptor_variants qdv ON qdv.queue = q.queue
            LEFT JOIN awa.queue_meta qm ON qm.queue = q.queue
            ORDER BY q.queue
            "#,
            signals_cte = crate::queue_storage::queue_signals_sql(
                store.schema(),
                crate::queue_storage::QueueSignalReads::Admin,
            )
        );

        let schema = store.schema().to_string();
        let rows =
            queue_storage_gated_read_with_open_claims(&store, pool, gate, |conn, heads, open| {
                let sql = sql.clone();
                let schema = schema.clone();
                let heads = heads.clone();
                let queues = open.queues.clone();
                Box::pin(async move {
                    let ring =
                        queue_storage_ring_counts(conn, &schema, heads, Finished::Recent).await?;
                    Ok(sqlx::query_as::<_, QueueOverview>(audited_sql(sql))
                        .bind(ring.queues)
                        .bind(ring.available)
                        .bind(ring.available_is_estimate)
                        .bind(ring.oldest_run_at)
                        .bind(ring.failed)
                        .bind(ring.completed)
                        .bind(queues)
                        .fetch_all(conn)
                        .await?)
                })
            })
            .await?;
        return Ok(rows);
    }

    let rows = sqlx::query_as::<_, QueueOverview>(
        r#"
        WITH all_queues AS (
            -- Union every source of queue-name knowledge so /queues never
            -- hides a queue that exists *somewhere* in the system:
            --   - queue_state_counts: has observed jobs
            --   - queue_descriptors:   declared by worker code
            --   - queue_meta:          pause state recorded by an operator
            --   - runtime_instances:   registered by a currently-running worker
            SELECT queue FROM awa.queue_state_counts
            UNION
            SELECT queue FROM awa.queue_descriptors
            UNION
            SELECT queue FROM awa.queue_meta
            UNION
            SELECT DISTINCT descriptor.key AS queue
            FROM awa.runtime_instances runtime
            CROSS JOIN LATERAL jsonb_each_text(runtime.queue_descriptor_hashes) AS descriptor(key, value)
        ),
        live_queue_descriptor_variants AS (
            SELECT
                descriptor.key AS queue,
                count(DISTINCT descriptor.value)::bigint AS descriptor_variant_count
            FROM awa.runtime_instances runtime
            CROSS JOIN LATERAL jsonb_each_text(runtime.queue_descriptor_hashes) AS descriptor(key, value)
            WHERE runtime.last_seen_at + make_interval(
                secs => GREATEST(((GREATEST(runtime.snapshot_interval_ms, 1000) / 1000) * 3)::int, 30)
            ) >= now()
            GROUP BY descriptor.key
        ),
        available_lag AS (
            SELECT
                queue,
                EXTRACT(EPOCH FROM (now() - min(run_at)))::float8 AS lag_seconds
            FROM awa.jobs_hot
            WHERE state = 'available'
            GROUP BY queue
        ),
        completed_recent AS (
            SELECT
                queue,
                count(*)::bigint AS completed_last_hour
            FROM awa.jobs_hot
            WHERE state = 'completed'
              AND finalized_at > now() - interval '1 hour'
            GROUP BY queue
        )
        SELECT
            q.queue,
            qd.display_name,
            qd.description,
            qd.owner,
            qd.docs_url,
            COALESCE(qd.tags, ARRAY[]::text[]) AS tags,
            COALESCE(qd.extra, '{}'::jsonb) AS extra,
            qd.last_seen_at AS descriptor_last_seen_at,
            CASE
                WHEN qd.last_seen_at IS NULL THEN FALSE
                ELSE qd.last_seen_at + make_interval(
                    secs => GREATEST(((COALESCE(qd.sync_interval_ms, 10000) / 1000) * 3)::int, 30)
                ) < now()
            END AS descriptor_stale,
            COALESCE(qdv.descriptor_variant_count, 0) > 1 AS descriptor_mismatch,
            COALESCE(qs.scheduled + qs.available + qs.running + qs.retryable + qs.waiting_external, 0) AS total_queued,
            COALESCE(qs.scheduled, 0) AS scheduled,
            COALESCE(qs.available, 0) AS available,
            FALSE AS available_is_estimate,
            COALESCE(qs.retryable, 0) AS retryable,
            COALESCE(qs.running, 0) AS running,
            COALESCE(qs.failed, 0) AS failed,
            COALESCE(qs.waiting_external, 0) AS waiting_external,
            COALESCE(cr.completed_last_hour, 0) AS completed_last_hour,
            al.lag_seconds,
            COALESCE(qm.paused, FALSE) AS paused,
            CASE WHEN qm.paused THEN qm.paused_at END AS paused_at,
            CASE WHEN qm.paused THEN qm.paused_by END AS paused_by
        FROM all_queues q
        LEFT JOIN awa.queue_state_counts qs ON qs.queue = q.queue
        LEFT JOIN awa.queue_descriptors qd ON qd.queue = q.queue
        LEFT JOIN live_queue_descriptor_variants qdv ON qdv.queue = q.queue
        LEFT JOIN available_lag al ON al.queue = q.queue
        LEFT JOIN completed_recent cr ON cr.queue = q.queue
        LEFT JOIN awa.queue_meta qm ON qm.queue = q.queue
        ORDER BY q.queue
        "#,
    )
    .fetch_all(pool)
    .await?;

    Ok(rows)
}

/// Get one queue overview by name.
pub async fn queue_overview(pool: &PgPool, queue: &str) -> Result<Option<QueueOverview>, AwaError> {
    let rows = queue_overviews(pool).await?;
    Ok(rows.into_iter().find(|row| row.queue == queue))
}

pub async fn queue_descriptors_for_names<'e, E>(
    executor: E,
    queues: &[String],
) -> Result<HashMap<String, QueueDescriptor>, AwaError>
where
    E: PgExecutor<'e>,
{
    if queues.is_empty() {
        return Ok(HashMap::new());
    }

    let rows = sqlx::query_as::<
        _,
        (
            String,
            Option<String>,
            Option<String>,
            Option<String>,
            Option<String>,
            Vec<String>,
            serde_json::Value,
        ),
    >(
        r#"
        SELECT
            queue,
            display_name,
            description,
            owner,
            docs_url,
            tags,
            extra
        FROM awa.queue_descriptors
        WHERE queue = ANY($1)
        "#,
    )
    .bind(queues)
    .fetch_all(executor)
    .await?;

    Ok(rows
        .into_iter()
        .map(
            |(queue, display_name, description, owner, docs_url, tags, extra)| {
                (
                    queue,
                    QueueDescriptor {
                        display_name,
                        description,
                        owner,
                        docs_url,
                        tags,
                        extra,
                    },
                )
            },
        )
        .collect())
}

pub async fn job_kind_descriptors_for_names<'e, E>(
    executor: E,
    kinds: &[String],
) -> Result<HashMap<String, JobKindDescriptor>, AwaError>
where
    E: PgExecutor<'e>,
{
    if kinds.is_empty() {
        return Ok(HashMap::new());
    }

    let rows = sqlx::query_as::<
        _,
        (
            String,
            Option<String>,
            Option<String>,
            Option<String>,
            Option<String>,
            Vec<String>,
            serde_json::Value,
            Option<serde_json::Value>,
        ),
    >(
        // `to_jsonb(d) -> 'output'` reads NULL from a schema before
        // migration v052 instead of failing.
        r#"
        SELECT
            kind,
            display_name,
            description,
            owner,
            docs_url,
            tags,
            extra,
            to_jsonb(d) -> 'output' AS output
        FROM awa.job_kind_descriptors AS d
        WHERE kind = ANY($1)
        "#,
    )
    .bind(kinds)
    .fetch_all(executor)
    .await?;

    Ok(rows
        .into_iter()
        .map(
            |(kind, display_name, description, owner, docs_url, tags, extra, output)| {
                (
                    kind,
                    JobKindDescriptor {
                        display_name,
                        description,
                        owner,
                        docs_url,
                        tags,
                        extra,
                        output: output.and_then(|output| serde_json::from_value(output).ok()),
                    },
                )
            },
        )
        .collect())
}

/// List jobs with optional filters.
///
/// Superseded by [`JobFilter`](crate::filter::JobFilter) and [`find_jobs`]
/// (ADR-049), which add multiple tags and states, ids, created-at bounds and
/// dead-lettered jobs, and keep paging out of the filter.
#[derive(Debug, Clone, Default, Serialize)]
pub struct ListJobsFilter {
    pub state: Option<JobState>,
    pub kind: Option<String>,
    pub queue: Option<String>,
    pub tag: Option<String>,
    pub before_id: Option<i64>,
    pub limit: Option<i64>,
}

impl ListJobsFilter {
    /// The equivalent filter and page.
    pub fn split(&self) -> (crate::filter::JobFilter, crate::filter::JobPage) {
        let filter = crate::filter::JobFilter {
            kind: self.kind.clone(),
            queue: self.queue.clone(),
            states: self.state.into_iter().collect(),
            tags: self.tag.clone().into_iter().collect(),
            ..Default::default()
        };
        let page = crate::filter::JobPage {
            before_id: self.before_id,
            limit: self.limit.unwrap_or(crate::filter::DEFAULT_PAGE_LIMIT),
        };
        (filter, page)
    }
}

/// List jobs matching the given filter.
#[deprecated(
    since = "0.7.0",
    note = "use `find_jobs` with a `JobFilter` and `JobPage`"
)]
pub async fn list_jobs(pool: &PgPool, filter: &ListJobsFilter) -> Result<Vec<JobRow>, AwaError> {
    let (filter, page) = filter.split();
    find_jobs(pool, &filter, page).await
}

/// Jobs matching `filter`, newest first, one page at a time (ADR-049).
///
/// Each job appears once, in its current state. A job whose claim is in
/// flight may be missed or shown in its previous state; keyset paging on ids
/// never repeats a job across pages, though a job can change state between
/// them.
pub async fn find_jobs(
    pool: &PgPool,
    filter: &crate::filter::JobFilter,
    page: crate::filter::JobPage,
) -> Result<Vec<JobRow>, AwaError> {
    find_jobs_with_errors(pool, filter, page, crate::queue_storage::ErrorHistory::Full).await
}

async fn find_jobs_with_errors(
    pool: &PgPool,
    filter: &crate::filter::JobFilter,
    page: crate::filter::JobPage,
    errors: crate::queue_storage::ErrorHistory,
) -> Result<Vec<JobRow>, AwaError> {
    filter.validate()?;
    crate::job_query::find(
        pool,
        filter,
        &crate::job_query::ALL_STATES,
        crate::job_query::Window::NewestFirst {
            before_id: page.before_id,
            limit: page.clamped_limit(),
        },
        errors,
    )
    .await
}

/// [`find_jobs`], with DLQ metadata for each job that is dead-lettered, so
/// a caller can send actions on it through the DLQ rather than the job
/// endpoints.
pub async fn find_jobs_with_source(
    pool: &PgPool,
    filter: &crate::filter::JobFilter,
    page: crate::filter::JobPage,
) -> Result<Vec<(JobRow, Option<DlqMetadata>)>, AwaError> {
    let jobs = find_jobs(pool, filter, page).await?;
    with_dlq_metadata(pool, jobs).await
}

/// [`find_jobs_with_source`], where each job carries only its latest
/// [`LISTED_ERRORS`](crate::filter::LISTED_ERRORS) errors. An error history
/// has no limit, so a server that lists jobs on request should use this and
/// read the whole history with [`get_job`].
pub async fn find_jobs_with_latest_errors(
    pool: &PgPool,
    filter: &crate::filter::JobFilter,
    page: crate::filter::JobPage,
) -> Result<Vec<(JobRow, Option<DlqMetadata>)>, AwaError> {
    let latest = crate::queue_storage::ErrorHistory::Latest;
    let jobs = find_jobs_with_errors(pool, filter, page, latest).await?;
    with_dlq_metadata(pool, jobs).await
}

async fn with_dlq_metadata(
    pool: &PgPool,
    jobs: Vec<JobRow>,
) -> Result<Vec<(JobRow, Option<DlqMetadata>)>, AwaError> {
    let ids: Vec<i64> = jobs.iter().map(|job| job.id).collect();
    let mut dlq = crate::dlq::dlq_metadata_for(pool, &ids).await?;
    Ok(jobs
        .into_iter()
        .map(|job| {
            let metadata = dlq.remove(&job.id);
            (job, metadata)
        })
        .collect())
}

/// How many jobs `filter` selects: exact up to
/// [`COUNT_CAP`](crate::filter::COUNT_CAP), otherwise at least that many.
pub async fn count_jobs(
    pool: &PgPool,
    filter: &crate::filter::JobFilter,
) -> Result<crate::filter::JobCount, AwaError> {
    filter.validate()?;
    crate::job_query::count(
        pool,
        filter,
        &crate::job_query::ALL_STATES,
        Some(crate::filter::COUNT_CAP),
    )
    .await
}

/// Get a single job by ID.
pub async fn get_job(pool: &PgPool, job_id: i64) -> Result<JobRow, AwaError> {
    if let Some(store) = active_queue_storage(pool).await? {
        let row = store.load_job(pool, job_id).await?;
        return row.ok_or(AwaError::JobNotFound { id: job_id });
    }

    let row = sqlx::query_as::<_, JobRow>("SELECT * FROM awa.jobs WHERE id = $1")
        .bind(job_id)
        .fetch_optional(pool)
        .await?;

    row.ok_or(AwaError::JobNotFound { id: job_id })
}

/// Fetch a job plus optional DLQ metadata for admin surfaces that need to
/// distinguish a DLQ row from a normal live or terminal row.
pub async fn get_job_with_source(
    pool: &PgPool,
    job_id: i64,
) -> Result<(JobRow, Option<DlqMetadata>), AwaError> {
    let job = get_job(pool, job_id).await?;
    let dlq = if active_queue_storage(pool).await?.is_some() {
        crate::dlq::get_dlq_job(pool, job_id)
            .await?
            .map(|row| row.metadata())
    } else {
        None
    };
    Ok((job, dlq))
}

/// Build a read-only inspection snapshot for one job.
pub async fn dump_job(pool: &PgPool, job_id: i64) -> Result<JobDump, AwaError> {
    let (job, dlq) = get_job_with_source(pool, job_id).await?;
    Ok(build_job_dump(job, dlq))
}

/// Build a read-only inspection snapshot for one attempt.
///
/// Awa does not currently persist a standalone runs table. The current attempt
/// is inspected from the live job row. Historical attempts are reconstructed
/// from the structured `errors[]` history.
pub async fn dump_run(
    pool: &PgPool,
    job_id: i64,
    attempt: Option<i16>,
) -> Result<RunDump, AwaError> {
    let job = get_job(pool, job_id).await?;
    let selected_attempt = attempt.unwrap_or(job.attempt);

    if selected_attempt < 0 {
        return Err(AwaError::Validation("attempt must be >= 0".to_string()));
    }

    if job.attempt == 0 && selected_attempt == 0 {
        return Ok(RunDump {
            job_id: job.id,
            kind: job.kind.clone(),
            queue: job.queue.clone(),
            selected_attempt,
            current_attempt: job.attempt,
            current_run_lease: job.run_lease,
            selected_run_lease: Some(job.run_lease),
            source: RunDumpSource::CurrentJobRow,
            state: job.state,
            started_at: job.attempted_at,
            finished_at: job.finalized_at,
            error: None,
            terminal: None,
            progress: job.progress.clone(),
            metadata: Some(job.metadata.clone()),
            callback: callback_dump(&job),
            raw_error_entry: None,
            notes: vec!["Job has not been claimed yet; attempt 0 is the pre-run snapshot.".into()],
        });
    }

    if selected_attempt == job.attempt {
        let latest_error = job
            .errors
            .as_ref()
            .into_iter()
            .flatten()
            .filter_map(parse_error_entry)
            .find(|entry| entry.attempt == Some(selected_attempt));
        return Ok(RunDump {
            job_id: job.id,
            kind: job.kind.clone(),
            queue: job.queue.clone(),
            selected_attempt,
            current_attempt: job.attempt,
            current_run_lease: job.run_lease,
            selected_run_lease: Some(job.run_lease),
            source: RunDumpSource::CurrentJobRow,
            state: job.state,
            started_at: job.attempted_at,
            finished_at: if job.state.is_terminal() {
                job.finalized_at
            } else {
                None
            },
            error: latest_error.as_ref().and_then(|entry| entry.error.clone()),
            terminal: latest_error.as_ref().map(|entry| entry.terminal),
            progress: job.progress.clone(),
            metadata: Some(job.metadata.clone()),
            callback: callback_dump(&job),
            raw_error_entry: latest_error.map(|entry| entry.raw),
            notes: vec![],
        });
    }

    if selected_attempt == 0 {
        return Err(AwaError::Validation(format!(
            "attempt {selected_attempt} is not available for job {job_id}; current attempt is {}",
            job.attempt
        )));
    }

    if job.attempt > 0 && selected_attempt > job.attempt {
        return Err(AwaError::Validation(format!(
            "attempt {selected_attempt} is not available for job {job_id}; current attempt is {}",
            job.attempt
        )));
    }

    let historical = job
        .errors
        .as_ref()
        .into_iter()
        .flatten()
        .filter_map(parse_error_entry)
        .find(|entry| entry.attempt == Some(selected_attempt))
        .ok_or_else(|| {
            AwaError::Validation(format!(
                "attempt {selected_attempt} is not present in the recorded error history for job {job_id}"
            ))
        })?;

    Ok(RunDump {
        job_id: job.id,
        kind: job.kind.clone(),
        queue: job.queue.clone(),
        selected_attempt,
        current_attempt: job.attempt,
        current_run_lease: job.run_lease,
        selected_run_lease: None,
        source: RunDumpSource::ErrorHistory,
        state: if historical.terminal {
            JobState::Failed
        } else {
            JobState::Retryable
        },
        started_at: None,
        finished_at: historical.at,
        error: historical.error,
        terminal: Some(historical.terminal),
        progress: None,
        metadata: None,
        callback: None,
        raw_error_entry: Some(historical.raw),
        notes: vec![
            "Historical attempts are reconstructed from errors[] because Awa does not persist a standalone runs table.".into(),
            "Only the current attempt has live progress, callback, and metadata fields.".into(),
        ],
    })
}

/// Job counts by state, as [`state_counts`] returns them.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct StateCounts {
    pub counts: HashMap<JobState, i64>,
    /// `counts[Available]` is a head-sequence estimate for at least one lane
    /// holding more than [`AVAILABLE_LANE_EXACT_COUNT_CAP`] unclaimed rows;
    /// otherwise it is exact.
    pub available_is_estimate: bool,
}

impl StateCounts {
    /// The count for `state`, zero if the state has no row.
    pub fn count(&self, state: JobState) -> i64 {
        self.counts.get(&state).copied().unwrap_or(0)
    }
}

/// Count jobs grouped by state.
///
/// Reads from the `queue_state_counts` cache table. On queue storage,
/// `available` is exact up to [`AVAILABLE_LANE_EXACT_COUNT_CAP`] unclaimed
/// rows per lane, and `available_is_estimate` says when it is not.
pub async fn state_counts(pool: &PgPool) -> Result<StateCounts, AwaError> {
    if let Some(store) = active_queue_storage(pool).await? {
        let sql = format!(
            r#"
            SELECT
                (SELECT count(*) FROM {schema}.deferred_jobs WHERE state = 'scheduled') AS scheduled,
                (SELECT count(*) FROM {schema}.deferred_jobs WHERE state = 'retryable') AS retryable,
                (SELECT count(*) FROM {schema}.leases WHERE state = 'running') AS running,
                (SELECT count(*) FROM {schema}.dlq_entries) AS dead_lettered,
                -- INVARIANT: `waiting_external` is leases-only on purpose — it
                -- needs no `lease_claim_batches` branch like `running` above.
                -- A receipt claim cannot be `waiting_external` while it lives on
                -- a compact batch: `QueueStorage::register_callback` runs
                -- `ensure_mutable_running_attempt_tx` (which materialises the
                -- claim into `{schema}.leases`) BEFORE
                -- `enter_callback_wait_in_tx` flips `leases.state` to
                -- `waiting_external`. So every waiting_external row is on
                -- `leases` by construction. (Same reasoning at the worker
                -- health-metrics gauge, maintenance.rs
                -- publish_queue_storage_health_metrics.)
                (SELECT count(*) FROM {schema}.leases WHERE state = 'waiting_external')
                    AS waiting_external
            "#,
            schema = store.schema(),
        );

        let schema = store.schema().to_string();
        let (ring, open, (scheduled, retryable, leased, dead_lettered, waiting_external)): (
            RingCounts,
            i64,
            (i64, i64, i64, i64, i64),
        ) = queue_storage_read_with_open_claims(&store, pool, |conn, heads, open| {
            let sql = sql.clone();
            let schema = schema.clone();
            let heads = heads.clone();
            let open = open.job_ids.len() as i64;
            Box::pin(async move {
                let ring =
                    queue_storage_ring_counts(&mut *conn, &schema, heads, Finished::All).await?;
                let outside = sqlx::query_as(audited_sql(sql)).fetch_one(conn).await?;
                Ok((ring, open, outside))
            })
        })
        .await?;
        let available = ring.available.iter().sum();
        let available_is_estimate = ring.available_is_estimate.contains(&true);
        let running = leased + open;
        let completed = ring.completed.iter().sum();
        let failed = ring.failed.iter().sum::<i64>() + dead_lettered;
        let cancelled = ring.cancelled.iter().sum();

        return Ok(StateCounts {
            counts: HashMap::from([
                (JobState::Scheduled, scheduled),
                (JobState::Available, available),
                (JobState::Running, running),
                (JobState::Completed, completed),
                (JobState::Retryable, retryable),
                (JobState::Failed, failed),
                (JobState::Cancelled, cancelled),
                (JobState::WaitingExternal, waiting_external),
            ]),
            available_is_estimate,
        });
    }

    // Single scan of queue_state_counts — sums all columns in one pass
    // then unpivots via VALUES join.
    let rows = sqlx::query_as::<_, (JobState, i64)>(
        r#"
        SELECT v.state, v.total FROM (
            SELECT
                COALESCE(sum(scheduled), 0)::bigint      AS scheduled,
                COALESCE(sum(available), 0)::bigint      AS available,
                COALESCE(sum(running), 0)::bigint        AS running,
                COALESCE(sum(completed), 0)::bigint      AS completed,
                COALESCE(sum(retryable), 0)::bigint      AS retryable,
                COALESCE(sum(failed), 0)::bigint         AS failed,
                COALESCE(sum(cancelled), 0)::bigint      AS cancelled,
                COALESCE(sum(waiting_external), 0)::bigint AS waiting_external
            FROM awa.queue_state_counts
        ) s,
        LATERAL (VALUES
            ('scheduled'::awa.job_state,        s.scheduled),
            ('available'::awa.job_state,        s.available),
            ('running'::awa.job_state,          s.running),
            ('completed'::awa.job_state,        s.completed),
            ('retryable'::awa.job_state,        s.retryable),
            ('failed'::awa.job_state,           s.failed),
            ('cancelled'::awa.job_state,        s.cancelled),
            ('waiting_external'::awa.job_state, s.waiting_external)
        ) AS v(state, total)
        "#,
    )
    .fetch_all(pool)
    .await?;

    Ok(StateCounts {
        counts: rows.into_iter().collect(),
        available_is_estimate: false,
    })
}

#[derive(sqlx::FromRow)]
struct LaneHead {
    queue: String,
    priority: i16,
    enqueue_shard: i16,
    claim_seq: i64,
    next_seq: i64,
}

/// Each lane's claim and enqueue head sequences, read as the first statement
/// of a snapshot read; see [`CAPTURED_LANE_HEADS_SQL`].
async fn queue_storage_lane_heads(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    store: &QueueStorage,
) -> Result<Vec<LaneHead>, sqlx::Error> {
    let schema = store.schema();
    sqlx::query("SAVEPOINT awa_kind_heads")
        .execute(tx.as_mut())
        .await?;
    let heads = sqlx::query_as::<_, LaneHead>(audited_sql(format!(
        r#"
            SELECT
                claims.queue,
                claims.priority,
                claims.enqueue_shard,
                {schema}.sequence_next_value(claims.seq_name) AS claim_seq,
                {schema}.sequence_next_value(enqueues.seq_name) AS next_seq
            FROM {schema}.queue_claim_heads AS claims
            JOIN {schema}.queue_enqueue_heads AS enqueues
              ON enqueues.queue = claims.queue
             AND enqueues.priority = claims.priority
             AND enqueues.enqueue_shard = claims.enqueue_shard
    "#
    )))
    .fetch_all(tx.as_mut())
    .await?;
    sqlx::query("ROLLBACK TO SAVEPOINT awa_kind_heads")
        .execute(tx.as_mut())
        .await?;
    sqlx::query("RELEASE SAVEPOINT awa_kind_heads")
        .execute(tx.as_mut())
        .await?;
    Ok(heads)
}

/// [`LaneHead`]s as parallel columns, bound as `$1` to `$5` of
/// [`CAPTURED_LANE_HEADS_SQL`].
#[derive(Debug, Default, Clone)]
struct LaneHeads {
    queues: Vec<String>,
    priorities: Vec<i16>,
    enqueue_shards: Vec<i16>,
    claim_seqs: Vec<i64>,
    next_seqs: Vec<i64>,
}

impl From<Vec<LaneHead>> for LaneHeads {
    fn from(heads: Vec<LaneHead>) -> Self {
        let mut columns = Self::default();
        for head in heads {
            columns.queues.push(head.queue);
            columns.priorities.push(head.priority);
            columns.enqueue_shards.push(head.enqueue_shard);
            columns.claim_seqs.push(head.claim_seq);
            columns.next_seqs.push(head.next_seq);
        }
        columns
    }
}

impl LaneHeads {
    /// The lanes at `positions`.
    fn select(&self, positions: &[usize]) -> Self {
        let mut lanes = Self::default();
        for &lane in positions {
            lanes.queues.push(self.queues[lane].clone());
            lanes.priorities.push(self.priorities[lane]);
            lanes.enqueue_shards.push(self.enqueue_shards[lane]);
            lanes.claim_seqs.push(self.claim_seqs[lane]);
            lanes.next_seqs.push(self.next_seqs[lane]);
        }
        lanes
    }
}

/// Which finished jobs [`queue_storage_ring_counts`] counts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Finished {
    /// All that the ring retains.
    All,
    /// Jobs completed in the last hour and every failed one, as `completed`
    /// and `failed`; `cancelled` is 0.
    Recent,
}

/// What the queue ring holds of each queue, as parallel columns ready to bind
/// as arrays.
#[derive(Debug, Default)]
struct RingCounts {
    queues: Vec<String>,
    available: Vec<i64>,
    available_is_estimate: Vec<bool>,
    /// The earliest `run_at` among the unclaimed rows read.
    oldest_run_at: Vec<Option<DateTime<Utc>>>,
    completed: Vec<i64>,
    failed: Vec<i64>,
    cancelled: Vec<i64>,
}

impl RingCounts {
    /// The index of `queue`'s row, added if new.
    fn row(&mut self, index: &mut HashMap<String, usize>, queue: &str) -> usize {
        if let Some(&row) = index.get(queue) {
            return row;
        }
        index.insert(queue.to_string(), self.queues.len());
        self.queues.push(queue.to_string());
        self.available.push(0);
        self.available_is_estimate.push(false);
        self.oldest_run_at.push(None);
        self.completed.push(0);
        self.failed.push(0);
        self.cancelled.push(0);
        self.queues.len() - 1
    }
}

/// Counts each queue's jobs in the queue ring, one slot at a time in a
/// savepoint that is then rolled back, so a reader holds one slot's partitions
/// rather than all of them. `available` is exact up to
/// [`AVAILABLE_LANE_EXACT_COUNT_CAP`] unclaimed rows a lane, as in
/// [`crate::queue_storage::available_by_queue_sql`]. A lane found to hold more
/// is not walked in later slots, so its oldest job is looked for from the
/// oldest slot on.
async fn queue_storage_ring_counts(
    conn: &mut sqlx::PgConnection,
    schema: &str,
    heads: LaneHeads,
    finished: Finished,
) -> Result<RingCounts, AwaError> {
    // Parked slots, which `queue_ring_slots` does not list, hold jobs moved
    // out of the oldest slots.
    let slots: Vec<i32> = sqlx::query_scalar(audited_sql(format!(
        "SELECT slots.slot FROM {} AS slots \
         LEFT JOIN {schema}.queue_ring_slots AS ring ON ring.slot = slots.slot \
         ORDER BY ring.generation NULLS FIRST, slots.slot",
        crate::queue_storage::queue_slots_sql(schema)
    )))
    .fetch_all(&mut *conn)
    .await?;

    let mut counts = RingCounts::default();
    let mut index = HashMap::new();
    let lane_rows: Vec<usize> = heads
        .queues
        .iter()
        .map(|queue| counts.row(&mut index, queue))
        .collect();
    let mut walked = vec![0_i64; lane_rows.len()];
    sqlx::query("SAVEPOINT awa_ring_counts")
        .execute(&mut *conn)
        .await?;
    for slot in slots {
        let slot = crate::queue_storage::ring_slot_number(slot, "queue")?;
        let lanes: Vec<usize> = (0..walked.len())
            .filter(|&lane| {
                walked[lane] <= AVAILABLE_LANE_EXACT_COUNT_CAP
                    && heads.claim_seqs[lane] < heads.next_seqs[lane]
            })
            .collect();
        if !lanes.is_empty() {
            let rows: Vec<(i64, i64, Option<DateTime<Utc>>)> = bind_lane_heads!(
                sqlx::query_as(audited_sql(
                    crate::queue_storage::available_lanes_in_slot_sql(schema, slot)
                )),
                heads.select(&lanes)
            )
            .persistent(false)
            .fetch_all(&mut *conn)
            .await?;
            for (position, rows, oldest) in rows {
                let Some(&lane) = usize::try_from(position - 1)
                    .ok()
                    .and_then(|position| lanes.get(position))
                else {
                    continue;
                };
                walked[lane] += rows;
                let known = &mut counts.oldest_run_at[lane_rows[lane]];
                *known = match (*known, oldest) {
                    (Some(known), Some(oldest)) => Some(known.min(oldest)),
                    (known, oldest) => known.or(oldest),
                };
            }
        }
        let sql = match finished {
            Finished::All => crate::queue_storage::finished_in_slot_sql(schema, slot),
            Finished::Recent => crate::queue_storage::recently_finished_in_slot_sql(schema, slot),
        };
        let rows: Vec<(String, i64, i64, i64)> = sqlx::query_as(audited_sql(sql))
            .persistent(false)
            .fetch_all(&mut *conn)
            .await?;
        for (queue, completed, failed, cancelled) in rows {
            let row = counts.row(&mut index, &queue);
            counts.completed[row] += completed;
            counts.failed[row] += failed;
            counts.cancelled[row] += cancelled;
        }
        sqlx::query("ROLLBACK TO SAVEPOINT awa_ring_counts")
            .execute(&mut *conn)
            .await?;
    }
    sqlx::query("RELEASE SAVEPOINT awa_ring_counts")
        .execute(&mut *conn)
        .await?;
    for (lane, rows) in walked.into_iter().enumerate() {
        let row = lane_rows[lane];
        if rows > AVAILABLE_LANE_EXACT_COUNT_CAP {
            counts.available[row] += (heads.next_seqs[lane] - heads.claim_seqs[lane]).max(0);
            counts.available_is_estimate[row] = true;
        } else {
            counts.available[row] += rows;
        }
    }
    Ok(counts)
}

async fn queue_storage_base_kind_counts(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    store: &QueueStorage,
    heads: LaneHeads,
) -> Result<Vec<KindQueueCounts>, AwaError> {
    // Rows in the ring are counted one queue slot at a time: one statement
    // over all slots would hold back prune of every one of them until it ends.
    let in_ring = queue_storage_ready_slots(tx.as_mut(), store.schema())
        .await?
        .into_iter()
        .flat_map(|slot| {
            [
                KindCountSource::Available(slot),
                KindCountSource::Leased(slot),
                KindCountSource::Done(slot),
            ]
        });
    let sources = [KindCountSource::Deferred, KindCountSource::Dlq]
        .into_iter()
        .chain(in_ring);
    let mut counts = Vec::new();
    for source in sources {
        let sql = queue_storage_kind_count_source_sql(store.schema(), source);
        sqlx::query("SAVEPOINT awa_kind_source")
            .execute(tx.as_mut())
            .await?;
        let mut query = sqlx::query_as::<_, KindQueueCounts>(audited_sql(sql)).persistent(false);
        if matches!(source, KindCountSource::Available(_)) {
            query = bind_lane_heads!(query, heads.clone());
        }
        counts.extend(query.fetch_all(tx.as_mut()).await?);
        sqlx::query("ROLLBACK TO SAVEPOINT awa_kind_source")
            .execute(tx.as_mut())
            .await?;
        sqlx::query("RELEASE SAVEPOINT awa_kind_source")
            .execute(tx.as_mut())
            .await?;
    }
    Ok(counts)
}

/// The claim slots that may hold an open receipt claim: each installed slot
/// whose claims the closure ledgers do not all close.
///
/// Each slot is checked by counts, the proof claim prune makes before it
/// truncates a slot, rather than by the open-claim projection, whose
/// anti-joins over a sealed slot of a million closed claims run for seconds.
/// A slot with no claims is skipped before its closure partitions are read,
/// and a slot whose counts match is skipped after one count. Each check runs
/// in a savepoint that is rolled back, so it holds the slot's locks only for
/// its own statements, and the sealed slot prune waits for costs a reader a
/// count rather than a scan.
async fn queue_storage_claim_slots(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    store: &QueueStorage,
) -> Result<Vec<usize>, AwaError> {
    let schema = store.schema();
    let installed: Vec<i32> = sqlx::query_scalar(audited_sql(format!(
        "SELECT slot FROM {schema}.claim_ring_slots ORDER BY slot"
    )))
    .fetch_all(tx.as_mut())
    .await?;
    let mut slots = Vec::new();
    for slot in installed {
        // A schema-only admin store carries the default slot count, so take
        // the installed slot numbers as they are rather than bounding them
        // by it.
        let slot = crate::queue_storage::ring_slot_number(slot, "claim")?;
        sqlx::query("SAVEPOINT awa_claim_slots")
            .execute(tx.as_mut())
            .await?;
        // Each statement names one slot's partitions, so it runs unprepared
        // rather than staying in a pooled connection's statement cache.
        let claimed: i64 = sqlx::query_scalar(audited_sql(
            crate::queue_storage::claim_slot_claimed_count_sql(schema, slot),
        ))
        .persistent(false)
        .fetch_one(tx.as_mut())
        .await?;
        let may_be_open = claimed > 0
            && claimed
                != sqlx::query_scalar::<_, i64>(audited_sql(
                    crate::queue_storage::claim_slot_closed_count_sql(schema, slot),
                ))
                .persistent(false)
                .fetch_one(tx.as_mut())
                .await?;
        sqlx::query("ROLLBACK TO SAVEPOINT awa_claim_slots")
            .execute(tx.as_mut())
            .await?;
        sqlx::query("RELEASE SAVEPOINT awa_claim_slots")
            .execute(tx.as_mut())
            .await?;
        if may_be_open {
            slots.push(slot);
        }
    }
    Ok(slots)
}

/// Receipt claims that are running without a `leases` row, as parallel
/// columns ready to bind as arrays.
#[derive(Debug, Default)]
pub(crate) struct OpenClaims {
    pub(crate) job_ids: Vec<i64>,
    pub(crate) run_leases: Vec<i64>,
    pub(crate) ready_slots: Vec<i32>,
    queues: Vec<String>,
    deadlines: Vec<Option<DateTime<Utc>>>,
    claimed_at: Vec<DateTime<Utc>>,
    /// The job's kind, `None` in the rare case that no ready row gives it.
    kinds: Vec<Option<String>>,
}

/// A row of [`crate::queue_storage::unsettled_receipt_claims_sql_in_slot`].
#[derive(sqlx::FromRow)]
struct UnsettledClaim {
    job_id: i64,
    run_lease: i64,
    queue: String,
    deadline_at: Option<DateTime<Utc>>,
    claimed_at: DateTime<Utc>,
    ready_slot: i32,
}

/// The open receipt claims, read one claim slot and then one ready slot at a
/// time.
///
/// Each slot is read inside a savepoint that is then rolled back, which
/// releases the locks on that slot's partitions before the next slot is read.
/// One statement over a ring's parents would hold `ACCESS SHARE` on every one
/// of its partitions until the transaction ends; admin reads polled back to
/// back then leave prune no moment to lock the sealed slot, and once the ring
/// stalls the growing current slot makes each read slower still.
pub(crate) async fn queue_storage_open_claims(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    store: &QueueStorage,
) -> Result<OpenClaims, AwaError> {
    let schema = store.schema();
    let slots = queue_storage_claim_slots(tx, store).await?;
    sqlx::query("SAVEPOINT awa_open_claims")
        .execute(tx.as_mut())
        .await?;
    // Each statement names one slot's partitions, so it runs unprepared
    // rather than staying in a pooled connection's statement cache.
    let mut unsettled: std::collections::BTreeMap<i32, Vec<UnsettledClaim>> = Default::default();
    for slot in slots {
        let claims: Vec<UnsettledClaim> = sqlx::query_as(audited_sql(
            crate::queue_storage::unsettled_receipt_claims_sql_in_slot(schema, slot),
        ))
        .persistent(false)
        .fetch_all(tx.as_mut())
        .await?;
        sqlx::query("ROLLBACK TO SAVEPOINT awa_open_claims")
            .execute(tx.as_mut())
            .await?;
        for claim in claims {
            unsettled.entry(claim.ready_slot).or_default().push(claim);
        }
    }

    let mut open = OpenClaims::default();
    let mut moved = Vec::new();
    for (ready_slot, claims) in unsettled {
        let slot = crate::queue_storage::ring_slot_number(ready_slot, "queue")?;
        for (claim, done, kind) in settle_claims(tx, schema, Some(slot), claims).await? {
            match (done, kind) {
                (true, _) => {}
                (false, Some(kind)) => open.push(claim, Some(kind)),
                (false, None) => moved.push(claim),
            }
        }
    }
    if !moved.is_empty() {
        for (claim, done, kind) in settle_claims(tx, schema, None, moved).await? {
            if !done {
                open.push(claim, kind);
            }
        }
    }
    sqlx::query("RELEASE SAVEPOINT awa_open_claims")
        .execute(tx.as_mut())
        .await?;
    Ok(open)
}

/// Each of `claims` with whether its attempt is done and its job's kind, from
/// [`crate::queue_storage::claim_settlement_sql`]. Rolls back to the
/// `awa_open_claims` savepoint to release the partitions it read.
async fn settle_claims(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    schema: &str,
    slot: Option<usize>,
    claims: Vec<UnsettledClaim>,
) -> Result<Vec<(UnsettledClaim, bool, Option<String>)>, AwaError> {
    let job_ids: Vec<i64> = claims.iter().map(|claim| claim.job_id).collect();
    let run_leases: Vec<i64> = claims.iter().map(|claim| claim.run_lease).collect();
    let mut settled: HashMap<i64, (bool, Option<String>)> =
        sqlx::query_as::<_, (i64, bool, Option<String>)>(audited_sql(
            crate::queue_storage::claim_settlement_sql(schema, slot),
        ))
        .bind(job_ids)
        .bind(run_leases)
        .persistent(false)
        .fetch_all(tx.as_mut())
        .await?
        .into_iter()
        .map(|(ord, done, kind)| (ord, (done, kind)))
        .collect();
    sqlx::query("ROLLBACK TO SAVEPOINT awa_open_claims")
        .execute(tx.as_mut())
        .await?;
    Ok((1..)
        .zip(claims)
        .map(|(ord, claim)| {
            let (done, kind) = settled.remove(&ord).unwrap_or_default();
            (claim, done, kind)
        })
        .collect())
}

impl OpenClaims {
    fn push(&mut self, claim: UnsettledClaim, kind: Option<String>) {
        self.job_ids.push(claim.job_id);
        self.run_leases.push(claim.run_lease);
        self.ready_slots.push(claim.ready_slot);
        self.queues.push(claim.queue);
        self.deadlines.push(claim.deadline_at);
        self.claimed_at.push(claim.claimed_at);
        self.kinds.push(kind);
    }
}

/// The future one [`queue_storage_read_with_open_claims`] read returns.
type OpenClaimsRead<'t, T> =
    std::pin::Pin<Box<dyn std::future::Future<Output = Result<T, AwaError>> + Send + 't>>;

/// Runs `read` in a repeatable-read, read-only snapshot, after the lane heads
/// and the open receipt claims of the same snapshot have been read: the heads
/// first, which takes the snapshot (see [`CAPTURED_LANE_HEADS_SQL`]), then the
/// claims slot by slot (see [`queue_storage_open_claims`]). `read` gets both
/// to bind, so its own statement neither reads a head sequence live nor
/// touches the claim-ring partitions. If a ring partition is truncated while
/// the snapshot is in use, everything is read again in a new one.
/// The read waits for ring prune's gate and holds it.
async fn queue_storage_read_with_open_claims<T, F>(
    store: &QueueStorage,
    pool: &PgPool,
    read: F,
) -> Result<T, AwaError>
where
    F: for<'t> Fn(
        &'t mut sqlx::PgConnection,
        &'t LaneHeads,
        &'t OpenClaims,
    ) -> OpenClaimsRead<'t, T>,
{
    queue_storage_gated_read_with_open_claims(store, pool, PruneGate::Shared, read).await
}

/// [`queue_storage_read_with_open_claims`] with a choice of `gate`.
async fn queue_storage_gated_read_with_open_claims<T, F>(
    store: &QueueStorage,
    pool: &PgPool,
    gate: PruneGate,
    read: F,
) -> Result<T, AwaError>
where
    F: for<'t> Fn(
        &'t mut sqlx::PgConnection,
        &'t LaneHeads,
        &'t OpenClaims,
    ) -> OpenClaimsRead<'t, T>,
{
    read_until_untruncated(|guard| {
        queue_storage_read_with_open_claims_once(store, pool, &read, guard, gate)
    })
    .await
}

/// One run of [`queue_storage_read_with_open_claims`], and whether no ring
/// partition was truncated while its snapshot was in use.
async fn queue_storage_read_with_open_claims_once<T, F>(
    store: &QueueStorage,
    pool: &PgPool,
    read: &F,
    guard: TruncationGuard,
    gate: PruneGate,
) -> Result<(T, bool), AwaError>
where
    F: for<'t> Fn(
        &'t mut sqlx::PgConnection,
        &'t LaneHeads,
        &'t OpenClaims,
    ) -> OpenClaimsRead<'t, T>,
{
    let mut begin_guard = crate::read_transaction::BeginGuard::acquire(pool).await?;
    let snapshot =
        GuardedSnapshot::before_begin(&mut begin_guard.connection, store.schema(), guard, gate)
            .await?;
    let mut tx = sqlx::Connection::begin_with(
        &mut *begin_guard.connection,
        "BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY",
    )
    .await?;
    begin_guard.begin_pending = false;
    snapshot.after_begin(tx.as_mut(), store.schema()).await?;
    // JIT compiles these statements for longer than they run (about 1.2 s
    // against 0.35 s for `queue_overviews` with 100k retained completions).
    sqlx::query("SET LOCAL jit = off")
        .execute(tx.as_mut())
        .await?;
    let heads = LaneHeads::from(queue_storage_lane_heads(&mut tx, store).await?);
    snapshot.enter_gate(tx.as_mut(), store.schema()).await?;
    let open = queue_storage_open_claims(&mut tx, store).await?;
    let value = read(tx.as_mut(), &heads, &open).await?;
    tx.commit().await?;
    let untruncated = snapshot
        .untruncated(&mut begin_guard.connection, store.schema())
        .await?;
    drop(begin_guard);
    Ok((value, untruncated))
}

/// The open receipt claims counted by kind and queue.
async fn queue_storage_running_kind_counts(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    store: &QueueStorage,
) -> Result<Vec<(String, String, i64)>, AwaError> {
    let open = queue_storage_open_claims(tx, store).await?;
    let mut counts: HashMap<(String, String), i64> = HashMap::new();
    for (kind, queue) in open.kinds.into_iter().zip(open.queues) {
        if let Some(kind) = kind {
            *counts.entry((kind, queue)).or_default() += 1;
        }
    }
    Ok(counts
        .into_iter()
        .map(|((kind, queue), n)| (kind, queue, n))
        .collect())
}

/// Counts by kind and queue of the jobs in every state but completed, and of
/// the completed jobs with a done row, read from one snapshot, and whether no
/// ring partition was truncated while that snapshot was in use. The other
/// completed jobs are [`queue_storage_completed_kind_counts`].
async fn queue_storage_snapshot_kind_counts(
    store: &QueueStorage,
    pool: &PgPool,
    guard: TruncationGuard,
) -> Result<(Vec<KindQueueCounts>, bool), AwaError> {
    let mut begin_guard = crate::read_transaction::BeginGuard::acquire(pool).await?;
    let snapshot = GuardedSnapshot::before_begin(
        &mut begin_guard.connection,
        store.schema(),
        guard,
        PruneGate::Shared,
    )
    .await?;
    let mut tx = sqlx::Connection::begin_with(
        &mut *begin_guard.connection,
        "BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY",
    )
    .await?;
    begin_guard.begin_pending = false;
    snapshot.after_begin(tx.as_mut(), store.schema()).await?;
    // As in `queue_overviews`: compiling costs more than running.
    sqlx::query("SET LOCAL jit = off")
        .execute(tx.as_mut())
        .await?;
    let heads = queue_storage_lane_heads(&mut tx, store).await?;
    snapshot.enter_gate(tx.as_mut(), store.schema()).await?;
    let mut counts = queue_storage_base_kind_counts(&mut tx, store, heads.into()).await?;
    counts.extend(
        queue_storage_running_kind_counts(&mut tx, store)
            .await?
            .into_iter()
            .map(|(kind, queue, n)| KindQueueCounts {
                kind,
                queue,
                n,
                n_recent: 0,
                available: 0,
                retryable: 0,
                running: n,
                failed: 0,
                dead_lettered: 0,
            }),
    );
    tx.commit().await?;
    let untruncated = snapshot
        .untruncated(&mut begin_guard.connection, store.schema())
        .await?;
    drop(begin_guard);
    Ok((counts, untruncated))
}

/// Counts by kind and queue of the jobs the compact completions hold, which
/// are nearly all completed jobs.
///
/// A completion names no kind, so this looks up the ready row of every
/// retained completed job and is by far the longest part of a kind overview.
/// Each queue slot is therefore read in a transaction of its own, which holds
/// only that slot's partitions and prune's gate: a blocked prune waits for one
/// slot's read, not for all of them, and the next slot's read then waits for
/// the prune. A slot's completions and ready rows are truncated together, so
/// each statement counts a slot either before or after its prune.
async fn queue_storage_completed_kind_counts(
    store: &QueueStorage,
    pool: &PgPool,
) -> Result<Vec<KindQueueCounts>, AwaError> {
    let schema = store.schema();
    let slots = queue_storage_ready_slots(&mut *pool.acquire().await?, schema).await?;
    let mut counts = Vec::new();
    for slot in slots {
        let mut begin_guard = crate::read_transaction::BeginGuard::acquire(pool).await?;
        let mut tx = sqlx::Connection::begin_with(
            &mut *begin_guard.connection,
            "BEGIN ISOLATION LEVEL READ COMMITTED, READ ONLY",
        )
        .await?;
        begin_guard.begin_pending = false;
        sqlx::query("SET LOCAL jit = off")
            .execute(tx.as_mut())
            .await?;
        // At READ COMMITTED the count takes its snapshot after this wait, so a
        // prune that held the gate has committed by then.
        PruneGate::Shared.wait(tx.as_mut(), schema).await?;
        counts.extend(
            sqlx::query_as::<_, KindQueueCounts>(audited_sql(queue_storage_kind_count_source_sql(
                schema,
                KindCountSource::Receipts(slot),
            )))
            .persistent(false)
            .fetch_all(tx.as_mut())
            .await?,
        );
        tx.commit().await?;
    }
    Ok(counts)
}

/// Get job-kind overviews for all known kinds.
///
/// On queue storage the completed jobs are counted just after the others, one
/// queue slot at a time, so a job that completes meanwhile can count both in
/// its earlier state and as completed.
pub async fn job_kind_overviews(pool: &PgPool) -> Result<Vec<JobKindOverview>, AwaError> {
    if let Some(store) = active_queue_storage(pool).await? {
        let sql = format!(
            r#"
            WITH {kind_counts_cte},
            all_kinds AS (
                SELECT kind FROM kind_counts
                UNION
                SELECT kind FROM awa.job_kind_descriptors
                UNION
                SELECT DISTINCT descriptor.key AS kind
                FROM awa.runtime_instances runtime
                CROSS JOIN LATERAL jsonb_each_text(runtime.job_kind_descriptor_hashes) AS descriptor(key, value)
            ),
            live_kind_descriptor_variants AS (
                SELECT
                    descriptor.key AS kind,
                    count(DISTINCT descriptor.value)::bigint AS descriptor_variant_count
                FROM awa.runtime_instances runtime
                CROSS JOIN LATERAL jsonb_each_text(runtime.job_kind_descriptor_hashes) AS descriptor(key, value)
                WHERE runtime.last_seen_at + make_interval(
                    secs => GREATEST(((GREATEST(runtime.snapshot_interval_ms, 1000) / 1000) * 3)::int, 30)
                ) >= now()
                GROUP BY descriptor.key
            )
            SELECT
                k.kind,
                kd.display_name,
                kd.description,
                kd.owner,
                kd.docs_url,
                COALESCE(kd.tags, ARRAY[]::text[]) AS tags,
                COALESCE(kd.extra, '{{}}'::jsonb) AS extra,
                to_jsonb(kd) -> 'output' AS output,
                kd.last_seen_at AS descriptor_last_seen_at,
                CASE
                    WHEN kd.last_seen_at IS NULL THEN FALSE
                    ELSE kd.last_seen_at + make_interval(
                        secs => GREATEST(((COALESCE(kd.sync_interval_ms, 10000) / 1000) * 3)::int, 30)
                    ) < now()
                END AS descriptor_stale,
                COALESCE(kdv.descriptor_variant_count, 0) > 1 AS descriptor_mismatch,
                COALESCE(kc.job_count, 0) AS job_count,
                COALESCE(kc.queue_count, 0) AS queue_count,
                COALESCE(kc.queues, ARRAY[]::text[]) AS queues,
                COALESCE(kc.completed_last_hour, 0) AS completed_last_hour,
                COALESCE(kc.available, 0) AS available,
                COALESCE(kc.retryable, 0) AS retryable,
                COALESCE(kc.running, 0) AS running,
                COALESCE(kc.failed, 0) AS failed,
                COALESCE(kc.dead_lettered, 0) AS dead_lettered
            FROM all_kinds k
            LEFT JOIN kind_counts kc ON kc.kind = k.kind
            LEFT JOIN awa.job_kind_descriptors kd ON kd.kind = k.kind
            LEFT JOIN live_kind_descriptor_variants kdv ON kdv.kind = k.kind
            ORDER BY k.kind
            "#,
            kind_counts_cte = queue_storage_kind_counts_cte()
        );

        let mut sources =
            read_until_untruncated(|guard| queue_storage_snapshot_kind_counts(&store, pool, guard))
                .await?;
        sources.extend(queue_storage_completed_kind_counts(&store, pool).await?);
        let mut columns: [Vec<i64>; 7] = Default::default();
        let mut kinds = Vec::with_capacity(sources.len());
        let mut queues = Vec::with_capacity(sources.len());
        for source in sources {
            kinds.push(source.kind);
            queues.push(source.queue);
            for (column, value) in columns.iter_mut().zip([
                source.n,
                source.n_recent,
                source.available,
                source.retryable,
                source.running,
                source.failed,
                source.dead_lettered,
            ]) {
                column.push(value);
            }
        }
        let mut query = sqlx::query_as::<_, JobKindOverview>(audited_sql(sql))
            .bind(kinds)
            .bind(queues);
        for column in columns {
            query = query.bind(column);
        }
        return Ok(query.fetch_all(pool).await?);
    }

    let rows = sqlx::query_as::<_, JobKindOverview>(
        r#"
        WITH all_kinds AS (
            -- Union every source of kind-name knowledge so /kinds never
            -- hides a kind that exists *somewhere* in the system:
            --   - job_kind_catalog: has observed jobs
            --   - job_kind_descriptors: declared by worker code
            --   - runtime_instances: reported by a currently-running worker
            SELECT kind FROM awa.job_kind_catalog WHERE ref_count > 0
            UNION
            SELECT kind FROM awa.job_kind_descriptors
            UNION
            SELECT DISTINCT descriptor.key AS kind
            FROM awa.runtime_instances runtime
            CROSS JOIN LATERAL jsonb_each_text(runtime.job_kind_descriptor_hashes) AS descriptor(key, value)
        ),
        live_kind_descriptor_variants AS (
            SELECT
                descriptor.key AS kind,
                count(DISTINCT descriptor.value)::bigint AS descriptor_variant_count
            FROM awa.runtime_instances runtime
            CROSS JOIN LATERAL jsonb_each_text(runtime.job_kind_descriptor_hashes) AS descriptor(key, value)
            WHERE runtime.last_seen_at + make_interval(
                secs => GREATEST(((GREATEST(runtime.snapshot_interval_ms, 1000) / 1000) * 3)::int, 30)
            ) >= now()
            GROUP BY descriptor.key
        ),
        completed_recent AS (
            SELECT
                kind,
                count(*)::bigint AS completed_last_hour
            FROM awa.jobs_hot
            WHERE state = 'completed'
              AND finalized_at > now() - interval '1 hour'
            GROUP BY kind
        ),
        queue_counts AS (
            -- Restrict the per-kind queue fan-out to `jobs_hot` rather than
            -- the full `awa.jobs` view. jobs_hot is bounded by retention
            -- (default 24h completed / 72h failed) so the scan cost is
            -- tied to in-flight volume, not historical volume. The
            -- semantic this produces — "queues this kind is currently
            -- active on" — is the one admin surfaces actually care about;
            -- a kind that hasn't enqueued in 3 months shouldn't be
            -- counted as still spanning N queues. The per-state counts
            -- ride on the same pass.
            SELECT
                kind,
                count(DISTINCT queue)::bigint AS queue_count,
                array_agg(DISTINCT queue ORDER BY queue) AS queues,
                count(*) FILTER (WHERE state = 'available')::bigint AS available,
                count(*) FILTER (WHERE state = 'running')::bigint AS running,
                count(*) FILTER (WHERE state = 'failed')::bigint AS failed
            FROM awa.jobs_hot
            GROUP BY kind
        ),
        retryable_counts AS (
            -- `retryable` jobs live only in `scheduled_jobs`.
            SELECT kind, count(*)::bigint AS retryable
            FROM awa.scheduled_jobs
            WHERE state = 'retryable'
            GROUP BY kind
        )
        SELECT
            k.kind,
            kd.display_name,
            kd.description,
            kd.owner,
            kd.docs_url,
            COALESCE(kd.tags, ARRAY[]::text[]) AS tags,
            COALESCE(kd.extra, '{}'::jsonb) AS extra,
            to_jsonb(kd) -> 'output' AS output,
            kd.last_seen_at AS descriptor_last_seen_at,
            CASE
                WHEN kd.last_seen_at IS NULL THEN FALSE
                ELSE kd.last_seen_at + make_interval(
                    secs => GREATEST(((COALESCE(kd.sync_interval_ms, 10000) / 1000) * 3)::int, 30)
                ) < now()
            END AS descriptor_stale,
            COALESCE(kdv.descriptor_variant_count, 0) > 1 AS descriptor_mismatch,
            COALESCE(kc.ref_count, 0) AS job_count,
            COALESCE(qc.queue_count, 0) AS queue_count,
            COALESCE(qc.queues, ARRAY[]::text[]) AS queues,
            COALESCE(cr.completed_last_hour, 0) AS completed_last_hour,
            COALESCE(qc.available, 0) AS available,
            COALESCE(rc.retryable, 0) AS retryable,
            COALESCE(qc.running, 0) AS running,
            COALESCE(qc.failed, 0) AS failed,
            0::bigint AS dead_lettered
        FROM all_kinds k
        LEFT JOIN awa.job_kind_catalog kc ON kc.kind = k.kind
        LEFT JOIN awa.job_kind_descriptors kd ON kd.kind = k.kind
        LEFT JOIN live_kind_descriptor_variants kdv ON kdv.kind = k.kind
        LEFT JOIN queue_counts qc ON qc.kind = k.kind
        LEFT JOIN retryable_counts rc ON rc.kind = k.kind
        LEFT JOIN completed_recent cr ON cr.kind = k.kind
        ORDER BY k.kind
        "#,
    )
    .fetch_all(pool)
    .await?;

    Ok(rows)
}

pub async fn job_kind_overview(
    pool: &PgPool,
    kind: &str,
) -> Result<Option<JobKindOverview>, AwaError> {
    let rows = job_kind_overviews(pool).await?;
    Ok(rows.into_iter().find(|row| row.kind == kind))
}

/// Return all distinct job kinds.
///
/// Reads from the `job_kind_catalog` cache table. On queue storage, a kind
/// whose last job was deleted stays listed until prune empties the queue slot
/// the job ran from.
pub async fn distinct_kinds(pool: &PgPool) -> Result<Vec<String>, AwaError> {
    if let Some(store) = active_queue_storage(pool).await? {
        return queue_storage_distinct_names(pool, store.schema(), DistinctName::Kind).await;
    }

    let rows = sqlx::query_scalar::<_, String>(
        "SELECT kind FROM awa.job_kind_catalog WHERE ref_count > 0 ORDER BY kind",
    )
    .fetch_all(pool)
    .await?;

    Ok(rows)
}

/// Return all distinct queue names.
///
/// Reads from the `job_queue_catalog` cache table. On queue storage, a queue
/// whose last job was deleted stays listed until prune empties the queue slot
/// the job ran from.
pub async fn distinct_queues(pool: &PgPool) -> Result<Vec<String>, AwaError> {
    if let Some(store) = active_queue_storage(pool).await? {
        return queue_storage_distinct_names(pool, store.schema(), DistinctName::Queue).await;
    }

    let rows = sqlx::query_scalar::<_, String>(
        "SELECT queue FROM awa.job_queue_catalog WHERE ref_count > 0 ORDER BY queue",
    )
    .fetch_all(pool)
    .await?;

    Ok(rows)
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DistinctName {
    Kind,
    Queue,
}

/// The kinds or queues of the jobs in a queue-storage schema, sorted.
///
/// A ready row stays in its slot while its job is claimed, running and
/// finished, so ready and done rows name every job that is not deferred or
/// dead-lettered. One statement reads one slot, outside a transaction: it
/// locks that slot's partitions alone and only for as long as it runs, so
/// prune can take any other slot meanwhile. Deferred and dead-lettered jobs
/// are read first. A job that leaves those tables while this runs goes into a
/// ready slot, which is read after them, and one that enters them leaves its
/// ready row behind. A prune during the read can carry a failed job from a slot
/// not read yet into one already read; reading once more then finds it.
/// Compacting the parked slots deletes the rows it moves, from either one to
/// the other, so the first parked slot is read again after the second.
async fn queue_storage_distinct_names(
    pool: &PgPool,
    schema: &str,
    name: DistinctName,
) -> Result<Vec<String>, AwaError> {
    let mut connection = pool.acquire().await?;
    let column = match name {
        DistinctName::Kind => "kind",
        DistinctName::Queue => "queue",
    };
    let mut names = BTreeSet::new();
    for _ in 0..2 {
        let before = PartitionFingerprint::read(&mut connection, schema).await?;
        names.extend(
            sqlx::query_scalar::<_, String>(audited_sql(format!(
                "SELECT {column} FROM {schema}.deferred_jobs \
                 UNION \
                 SELECT {column} FROM {schema}.dlq_entries"
            )))
            .fetch_all(&mut *connection)
            .await?,
        );
        let mut slots = queue_storage_ready_slots(&mut connection, schema).await?;
        let first_parked = slots
            .iter()
            .copied()
            .find(|slot| *slot == crate::queue_storage::PARKED_QUEUE_SLOTS[0] as usize);
        slots.extend(first_parked);
        for slot in slots {
            let sql = match name {
                DistinctName::Kind => crate::queue_storage::ready_slot_kinds_sql(schema, slot),
                DistinctName::Queue => crate::queue_storage::ready_slot_queues_sql(schema, slot),
            };
            // Each statement names one slot's partitions, so it runs unprepared
            // rather than staying in a pooled connection's statement cache.
            names.extend(
                sqlx::query_scalar::<_, String>(audited_sql(sql))
                    .persistent(false)
                    .fetch_all(&mut *connection)
                    .await?,
            );
        }
        if before.unchanged(&mut connection, schema).await? {
            break;
        }
    }
    Ok(names.into_iter().collect())
}

/// Every slot that can hold ready rows, parked ones included.
pub(crate) async fn queue_storage_ready_slots(
    connection: &mut sqlx::PgConnection,
    schema: &str,
) -> Result<Vec<usize>, AwaError> {
    let slots: Vec<i32> = sqlx::query_scalar(audited_sql(format!(
        "SELECT slots.slot FROM {} AS slots ORDER BY slots.slot",
        crate::queue_storage::queue_slots_sql(schema)
    )))
    .fetch_all(connection)
    .await?;
    slots
        .into_iter()
        .map(|slot| crate::queue_storage::ring_slot_number(slot, "queue"))
        .collect()
}

/// Drain one batch of dirty keys and recompute exact cached rows.
/// Returns the number of dirty keys processed in this batch.
///
/// Called frequently by the maintenance leader (~2s). Uses per-queue
/// indexes for targeted recompute rather than full table scans.
pub async fn recompute_dirty_admin_metadata(pool: &PgPool) -> Result<i32, AwaError> {
    if active_queue_storage(pool).await?.is_some() {
        return Ok(0);
    }
    let count: i32 = sqlx::query_scalar("SELECT awa.recompute_dirty_admin_metadata(100)")
        .fetch_one(pool)
        .await?;
    Ok(count)
}

/// Drain ALL dirty keys until the backlog is empty.
///
/// Use in tests or admin tooling where you need the cache to be fully
/// consistent before reading. Each call to the underlying SQL function
/// acquires a blocking advisory lock, so concurrent callers serialize
/// rather than skip.
pub async fn flush_dirty_admin_metadata(pool: &PgPool) -> Result<i32, AwaError> {
    if active_queue_storage(pool).await?.is_some() {
        return Ok(0);
    }
    let mut total = 0i32;
    loop {
        let count: i32 = sqlx::query_scalar("SELECT awa.recompute_dirty_admin_metadata(100)")
            .fetch_one(pool)
            .await?;
        total += count;
        if count == 0 {
            break;
        }
    }
    Ok(total)
}

/// Full reconciliation of admin metadata counters from base tables.
///
/// Called infrequently by the maintenance leader (~60s) as a safety net
/// to correct any drift from skipped dirty keys. Also called during
/// migrate() to warm the cache.
pub async fn refresh_admin_metadata(pool: &PgPool) -> Result<(), AwaError> {
    if active_queue_storage(pool).await?.is_some() {
        return Ok(());
    }
    sqlx::query("SELECT awa.refresh_admin_metadata()")
        .execute(pool)
        .await?;
    Ok(())
}

/// Retry multiple jobs by ID. Only retries failed, cancelled, or waiting_external jobs.
pub async fn bulk_retry(pool: &PgPool, ids: &[i64]) -> Result<Vec<JobRow>, AwaError> {
    if let Some(store) = active_queue_storage(pool).await? {
        let (rows, _attempted) = store.retry_jobs_by_ids(pool, ids).await?;
        return Ok(rows);
    }

    let rows = sqlx::query_as::<_, JobRow>(
        r#"
        UPDATE awa.jobs
        SET state = 'available', attempt = 0, run_at = now(),
            finalized_at = NULL, heartbeat_at = NULL, deadline_at = NULL,
            callback_id = NULL, callback_timeout_at = NULL,
            callback_filter = NULL, callback_on_complete = NULL,
            callback_on_fail = NULL, callback_transform = NULL,
            unique_states = CASE
                WHEN state = 'cancelled' THEN COALESCE(
                    (SELECT (entry->>'duplicate_unique_states')::bit(8)
                     FROM unnest(errors) WITH ORDINALITY AS e(entry, n)
                     WHERE entry->>'error' IN (
                           'snoozed as duplicate: unique claim held by a newer job',
                           'retried as duplicate: unique claim held by a newer job',
                           'promoted as duplicate: unique claim held by another job',
                           'rescued as duplicate: heartbeat stale and unique claim held by a newer job',
                           'rescued as duplicate: deadline expired and unique claim held by a newer job',
                           'rescued as duplicate: callback timed out and unique claim held by a newer job'
                       )
                       AND entry->>'duplicate_unique_states' IS NOT NULL
                     ORDER BY n DESC
                     LIMIT 1),
                    unique_states
                )
                ELSE unique_states
            END
        WHERE id = ANY($1) AND state IN ('failed', 'cancelled', 'waiting_external')
        RETURNING *
        "#,
    )
    .bind(ids)
    .fetch_all(pool)
    .await?;

    Ok(rows)
}

/// Cancel multiple jobs by ID. Only cancels non-terminal jobs.
pub async fn bulk_cancel(pool: &PgPool, ids: &[i64]) -> Result<Vec<JobRow>, AwaError> {
    if let Some(store) = active_queue_storage(pool).await? {
        return store.cancel_jobs_by_ids(pool, ids).await;
    }

    let rows = sqlx::query_as::<_, JobRow>(
        r#"
        UPDATE awa.jobs
        SET state = 'cancelled', finalized_at = now(),
            callback_id = NULL, callback_timeout_at = NULL,
            callback_filter = NULL, callback_on_complete = NULL,
            callback_on_fail = NULL, callback_transform = NULL
        WHERE id = ANY($1) AND state NOT IN ('completed', 'failed', 'cancelled')
        RETURNING *
        "#,
    )
    .bind(ids)
    .fetch_all(pool)
    .await?;

    Ok(rows)
}

/// A bucketed count of jobs by state over time.
#[derive(Debug, Clone, Serialize)]
pub struct StateTimeseriesBucket {
    pub bucket: chrono::DateTime<chrono::Utc>,
    pub state: JobState,
    pub count: i64,
}

/// Return time-bucketed state counts over the last N minutes, by creation
/// time and each job's current state.
///
/// This backs `GET /api/stats/timeseries`, which is deprecated: the admin UI
/// no longer reads it. [`job_outcomes`] counts terminal outcomes over time.
///
/// On queue storage the available buckets read at most
/// [`AVAILABLE_LANE_EXACT_COUNT_CAP`] rows per lane, newest first. A lane
/// that gained more available jobs than that inside the window is
/// undercounted, with nothing in the result to mark it.
pub async fn state_timeseries(
    pool: &PgPool,
    minutes: i32,
) -> Result<Vec<StateTimeseriesBucket>, AwaError> {
    if let Some(store) = active_queue_storage(pool).await? {
        let sql = format!(
            "{} \
             SELECT \
                 date_trunc('minute', created_at) AS bucket, \
                 state, \
                 count(*) AS count \
             FROM recent_jobs \
             GROUP BY bucket, state \
             ORDER BY bucket",
            queue_storage_recent_jobs_cte(store.schema(), "$6")
        );
        let rows = queue_storage_read_with_open_claims(&store, pool, |conn, heads, open| {
            let sql = sql.clone();
            let heads = heads.clone();
            let job_ids = open.job_ids.clone();
            Box::pin(async move {
                // The window is measured on the database's clock, as on the
                // canonical engine, but bound as a value: Postgres won't push
                // an expression like `clock_timestamp()` into a bound on
                // `finalized_at`.
                let since: chrono::DateTime<chrono::Utc> =
                    sqlx::query_scalar("SELECT clock_timestamp() - make_interval(mins => $1)")
                        .bind(minutes)
                        .fetch_one(&mut *conn)
                        .await?;
                Ok(bind_lane_heads!(
                    sqlx::query_as::<_, (chrono::DateTime<chrono::Utc>, JobState, i64)>(
                        audited_sql(sql)
                    ),
                    heads
                )
                .bind(since)
                .bind(job_ids)
                .fetch_all(&mut *conn)
                .await?)
            })
        })
        .await?;

        return Ok(rows
            .into_iter()
            .map(|(bucket, state, count)| StateTimeseriesBucket {
                bucket,
                state,
                count,
            })
            .collect());
    }

    let rows = sqlx::query_as::<_, (chrono::DateTime<chrono::Utc>, JobState, i64)>(
        r#"
        SELECT
            date_trunc('minute', created_at) AS bucket,
            state,
            count(*) AS count
        FROM awa.jobs
        WHERE created_at >= now() - make_interval(mins => $1)
        GROUP BY bucket, state
        ORDER BY bucket
        "#,
    )
    .bind(minutes)
    .fetch_all(pool)
    .await?;

    Ok(rows
        .into_iter()
        .map(|(bucket, state, count)| StateTimeseriesBucket {
            bucket,
            state,
            count,
        })
        .collect())
}

/// The longest window [`job_outcomes`] reads, in minutes.
pub const MAX_OUTCOME_MINUTES: u32 = 24 * 60;

/// The bucket widths [`job_outcomes`] accepts, in seconds.
pub const OUTCOME_BUCKET_SECONDS: [u32; 4] = [60, 300, 900, 3600];

/// The window, bucket width and population of a [`job_outcomes`] read.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct OutcomeQuery {
    /// How far back the window reaches, in minutes: a whole number of
    /// buckets, at most [`MAX_OUTCOME_MINUTES`].
    pub minutes: u32,
    /// Bucket width in seconds, one of [`OUTCOME_BUCKET_SECONDS`].
    pub bucket_seconds: u32,
    /// Only jobs on this queue.
    pub queue: Option<String>,
    /// Only jobs of this kind.
    pub kind: Option<String>,
}

impl Default for OutcomeQuery {
    fn default() -> Self {
        Self {
            minutes: 60,
            bucket_seconds: 60,
            queue: None,
            kind: None,
        }
    }
}

impl OutcomeQuery {
    pub fn validate(&self) -> Result<(), AwaError> {
        if !OUTCOME_BUCKET_SECONDS.contains(&self.bucket_seconds) {
            return Err(AwaError::Validation(format!(
                "bucket must be one of {}",
                OUTCOME_BUCKET_SECONDS
                    .iter()
                    .map(|seconds| format!("{seconds}s"))
                    .collect::<Vec<_>>()
                    .join(", ")
            )));
        }
        if self.minutes == 0 || self.minutes > MAX_OUTCOME_MINUTES {
            return Err(AwaError::Validation(format!(
                "minutes must be between 1 and {MAX_OUTCOME_MINUTES}"
            )));
        }
        if !(self.minutes * 60).is_multiple_of(self.bucket_seconds) {
            return Err(AwaError::Validation(format!(
                "minutes must be a whole number of {}s buckets",
                self.bucket_seconds
            )));
        }
        for (name, value) in [("queue", &self.queue), ("kind", &self.kind)] {
            if value
                .as_deref()
                .is_some_and(|value| value.trim().is_empty())
            {
                return Err(AwaError::Validation(format!("`{name}` needs a value")));
            }
        }
        Ok(())
    }

    fn bucket_count(&self) -> i64 {
        i64::from(self.minutes * 60 / self.bucket_seconds)
    }
}

/// Jobs that reached each terminal outcome within one bucket, by the time
/// they reached it. A count is `None` where it is not known: unknown, not
/// zero.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct OutcomeBucket {
    /// The start of the bucket.
    pub bucket: DateTime<Utc>,
    /// Reserved; `None` until terminal coverage can be reported (see
    /// [`job_outcomes`]).
    pub completed: Option<i64>,
    /// Reserved, as `completed`.
    pub failed: Option<i64>,
    /// Reserved, as `completed`.
    pub cancelled: Option<i64>,
    /// Dead letters still in the DLQ whose `dlq_at` falls in the bucket.
    /// Retrying or purging a dead letter deletes its row, so a past bucket's
    /// count goes down; it is not how many arrived.
    pub dead_lettered: Option<i64>,
}

/// Terminal outcomes over time; see [`job_outcomes`].
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct JobOutcomes {
    /// The earliest time the completed, failed and cancelled counts are
    /// complete from. Reserved: `None` on both engines, which record no time
    /// at which terminal rows leave, so no retained count can be told
    /// complete.
    pub covered_since: Option<DateTime<Utc>>,
    /// The earliest time the dead-lettered counts cover, the window start:
    /// every dead letter still in the DLQ from then on is counted.
    pub dead_lettered_covered_since: DateTime<Utc>,
    /// Every bucket of the window, oldest first; the last holds the current
    /// time. A bucket with no dead letters has a zero count.
    pub buckets: Vec<OutcomeBucket>,
}

/// Dead letters still in the DLQ per bucket of `$2` seconds from `$1`,
/// optionally for the queue and kind bound after them.
fn queue_storage_dead_letter_sql(schema: &str, query: &OutcomeQuery) -> String {
    let bucket = "date_bin($2::bigint * interval '1 second', dlq.dlq_at, \
                  TIMESTAMPTZ '1970-01-01 00:00:00+00')";
    let kind = match (&query.queue, &query.kind) {
        (_, None) => "",
        (Some(_), Some(_)) => " AND dlq.kind = $4",
        (None, Some(_)) => " AND dlq.kind = $3",
    };
    if query.queue.is_some() {
        format!(
            r#"
            SELECT {bucket} AS bucket, count(*)::bigint
            FROM {schema}.dlq_entries AS dlq
            WHERE dlq.queue = $3 AND dlq.dlq_at >= $1{kind}
            GROUP BY 1
            "#
        )
    } else {
        // Dead letters are kept for weeks: read each queue's window along its
        // `(queue, dlq_at)` index, one probe per queue, rather than scanning
        // them all.
        let table = format!("{schema}.dlq_entries");
        format!(
            r#"
            WITH RECURSIVE queues AS (
                (SELECT queue FROM {table} ORDER BY queue LIMIT 1)
                UNION ALL
                SELECT (
                    SELECT next.queue FROM {table} AS next
                    WHERE next.queue > queues.queue
                    ORDER BY next.queue
                    LIMIT 1
                )
                FROM queues
                WHERE queues.queue IS NOT NULL
            )
            SELECT {bucket} AS bucket, count(*)::bigint
            FROM queues
            CROSS JOIN LATERAL (
                SELECT dlq.dlq_at
                FROM {table} AS dlq
                WHERE dlq.queue = queues.queue AND dlq.dlq_at >= $1{kind}
            ) AS dlq
            WHERE queues.queue IS NOT NULL
            GROUP BY 1
            "#
        )
    }
}

/// Dead letters still in the DLQ per bucket of their `dlq_at`, over the
/// last `query.minutes`, with the completed, failed and cancelled series
/// reserved.
///
/// Terminal counts are not reported on either engine: every count is
/// `None` and [`JobOutcomes::covered_since`] is `None`. Queue-ring prune
/// truncates a generation's terminal rows whenever their jobs finished, and
/// canonical cleanup removes them past `completed_retention` and
/// `failed_retention` (worker settings with per-queue overrides); neither
/// records when rows leave, so no retained count can be told complete, and a
/// missing completion would read as a higher failure rate. The fields stay
/// in the response for when prune or a rollup records that time.
///
/// Dead letters are counted on queue storage from the rows `dlq_entries`
/// holds now, which ring prune does not touch. Retrying or purging a dead
/// letter deletes its row, so a past bucket's count goes down: the series
/// counts what remains, not arrivals. DLQ cleanup removes them past a retention (30 days
/// by default, configurable per queue) that the database does not record;
/// it is taken to be longer than the window, at most 24 hours, so
/// [`JobOutcomes::dead_lettered_covered_since`] is the window start. A
/// shorter retention undercounts. No dead letter exists on the canonical
/// engine, so the series is zero there and nothing is read.
pub async fn job_outcomes(pool: &PgPool, query: &OutcomeQuery) -> Result<JobOutcomes, AwaError> {
    query.validate()?;
    let width = i64::from(query.bucket_seconds);
    let count = query.bucket_count();
    // The window ends with the bucket holding the database's current time.
    let last: DateTime<Utc> = sqlx::query_scalar(
        "SELECT date_bin($1::bigint * interval '1 second', clock_timestamp(), \
         TIMESTAMPTZ '1970-01-01 00:00:00+00')",
    )
    .bind(width)
    .fetch_one(pool)
    .await?;
    let since = last - Duration::seconds(width * (count - 1));

    let rows: Vec<(DateTime<Utc>, i64)> = match active_queue_storage(pool).await? {
        Some(store) => {
            let mut statement = sqlx::query_as::<_, (DateTime<Utc>, i64)>(audited_sql(
                queue_storage_dead_letter_sql(store.schema(), query),
            ))
            .bind(since)
            .bind(width);
            if let Some(queue) = &query.queue {
                statement = statement.bind(queue);
            }
            if let Some(kind) = &query.kind {
                statement = statement.bind(kind);
            }
            statement.fetch_all(pool).await?
        }
        None => Vec::new(),
    };

    let mut buckets: Vec<OutcomeBucket> = (0..count)
        .map(|n| OutcomeBucket {
            bucket: since + Duration::seconds(width * n),
            completed: None,
            failed: None,
            cancelled: None,
            dead_lettered: Some(0),
        })
        .collect();
    for (bucket, n) in rows {
        let offset = (bucket - since).num_seconds();
        if offset < 0 || offset % width != 0 || offset / width >= count {
            continue;
        }
        if let Some(total) = &mut buckets[(offset / width) as usize].dead_lettered {
            *total += n;
        }
    }
    Ok(JobOutcomes {
        covered_since: None,
        dead_lettered_covered_since: since,
        buckets,
    })
}

/// The most example job ids each count of [`attention_counts`] carries.
pub const ATTENTION_EXAMPLES: usize = 5;

/// Heartbeat intervals a running attempt may go without a heartbeat before
/// [`attention_counts`] reads it as stale. Three is the ratio of the
/// worker's defaults (a 30-second interval, 90-second rescue staleness) and
/// the ratio below which the worker warns that `heartbeat_staleness` is
/// unsafe, so one late heartbeat never counts.
pub const STALE_HEARTBEAT_INTERVALS: u32 = 3;

/// The worker's default heartbeat interval, in milliseconds: what
/// [`attention_counts`] assumes when no live runtime reports its own.
pub const DEFAULT_HEARTBEAT_INTERVAL_MS: u64 = 30_000;

/// The furthest ahead [`attention_counts`] looks for callback timeouts, in
/// minutes.
pub const MAX_CALLBACK_WINDOW_MINUTES: u32 = 24 * 60;

/// The parameters of an [`attention_counts`] read.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct AttentionQuery {
    /// A waiting job's callback timeout counts when it falls within this
    /// many minutes, or has passed: 1 to [`MAX_CALLBACK_WINDOW_MINUTES`].
    pub callback_minutes: u32,
}

impl Default for AttentionQuery {
    fn default() -> Self {
        Self {
            callback_minutes: 10,
        }
    }
}

impl AttentionQuery {
    pub fn validate(&self) -> Result<(), AwaError> {
        if self.callback_minutes == 0 || self.callback_minutes > MAX_CALLBACK_WINDOW_MINUTES {
            return Err(AwaError::Validation(format!(
                "callback_minutes must be between 1 and {MAX_CALLBACK_WINDOW_MINUTES}"
            )));
        }
        Ok(())
    }
}

/// How many jobs match one condition of [`attention_counts`], with a few of
/// them to link to.
#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq, Eq)]
pub struct AttentionCount {
    pub count: i64,
    /// Up to [`ATTENTION_EXAMPLES`] job ids, the one longest in the
    /// condition first.
    pub examples: Vec<i64>,
}

/// Where [`AttentionCounts::heartbeat_interval_ms`] came from.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum HeartbeatIntervalSource {
    /// The longest interval among live runtimes, at least one of which
    /// reports one; a live runtime that reports none counts as
    /// [`DEFAULT_HEARTBEAT_INTERVAL_MS`].
    Runtime,
    /// [`DEFAULT_HEARTBEAT_INTERVAL_MS`]: no live runtime reports one.
    Default,
}

/// Running and waiting jobs that need an operator; see [`attention_counts`].
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub struct AttentionCounts {
    /// The database time the conditions were checked against.
    pub observed_at: DateTime<Utc>,
    /// Running jobs past their deadline, with a stale heartbeat, or both:
    /// each job once.
    pub stuck: AttentionCount,
    /// Running jobs whose deadline has passed.
    pub past_deadline: AttentionCount,
    /// Running jobs whose last heartbeat, or claim before their first, is
    /// older than [`Self::stale_after_ms`].
    pub stale_heartbeat: AttentionCount,
    /// The heartbeat interval staleness is measured in.
    pub heartbeat_interval_ms: u64,
    pub heartbeat_interval_source: HeartbeatIntervalSource,
    /// [`STALE_HEARTBEAT_INTERVALS`] heartbeat intervals.
    pub stale_after_ms: u64,
    /// Jobs waiting for a callback whose timeout falls within
    /// [`Self::callback_minutes`] or has passed, the earliest timeout first.
    pub callback_timeouts: AttentionCount,
    /// Of [`Self::callback_timeouts`], those whose timeout has passed: rescue
    /// has not reached them yet.
    pub callbacks_overdue: i64,
    pub callback_minutes: u32,
}

/// Counts each condition of [`attention_counts`] over `live`, the body of a
/// CTE of running and waiting attempts with `job_id`, `state`,
/// `deadline_at`, `callback_timeout_at` and `beat` (the attempt's last
/// heartbeat, or its claim time before the first). `$1` is the read time,
/// `$2` the stale-heartbeat cutoff, `$3` the callback horizon and `$4` the
/// number of examples. Each row is a condition, its count, and its earliest
/// examples with the time each entered the condition.
fn attention_sql(live: &str) -> String {
    format!(
        r#"
        WITH live AS MATERIALIZED ({live}),
        flagged AS (
            SELECT 'past_deadline' AS category, job_id, deadline_at AS at
            FROM live
            WHERE state = 'running' AND deadline_at < $1
            UNION ALL
            SELECT 'stale_heartbeat', job_id, beat
            FROM live
            WHERE state = 'running' AND beat < $2
            UNION ALL
            -- When the job became stuck: its deadline, or the moment its
            -- heartbeat went stale, whichever came first.
            SELECT
                'stuck',
                job_id,
                LEAST(
                    CASE WHEN deadline_at < $1 THEN deadline_at END,
                    CASE WHEN beat < $2 THEN beat + ($1 - $2) END
                )
            FROM live
            WHERE state = 'running' AND (deadline_at < $1 OR beat < $2)
            UNION ALL
            SELECT 'callback_timeout', job_id, callback_timeout_at
            FROM live
            WHERE state = 'waiting_external' AND callback_timeout_at < $3
            UNION ALL
            SELECT 'callback_overdue', job_id, callback_timeout_at
            FROM live
            WHERE state = 'waiting_external' AND callback_timeout_at < $1
        )
        SELECT
            category,
            count(*)::bigint,
            (array_agg(job_id ORDER BY at, job_id))[1:$4],
            (array_agg(at ORDER BY at, job_id))[1:$4]
        FROM flagged
        GROUP BY category
        "#
    )
}

/// A condition, its count, and examples with the time each entered it.
type AttentionRow = (String, i64, Vec<i64>, Vec<DateTime<Utc>>);

/// The read time and the bounds [`attention_sql`] binds.
#[derive(Debug, Clone, Copy)]
struct AttentionBounds {
    at: DateTime<Utc>,
    stale_cutoff: DateTime<Utc>,
    callback_horizon: DateTime<Utc>,
    interval_ms: u64,
    source: HeartbeatIntervalSource,
}

/// The database time and the longest heartbeat interval among live
/// runtimes, counting one that reports none as
/// [`DEFAULT_HEARTBEAT_INTERVAL_MS`], the interval it runs at by default. A
/// runtime is live as `RuntimeInstance::stale` has it: seen within three
/// snapshot intervals, and at least 30 seconds.
async fn attention_bounds<'e, E: PgExecutor<'e>>(
    executor: E,
    query: &AttentionQuery,
) -> Result<AttentionBounds, AwaError> {
    let (at, longest, any_reported): (DateTime<Utc>, Option<i64>, Option<bool>) = sqlx::query_as(
        r#"
        WITH live AS (
            SELECT queue_config.value -> 'config' -> 'heartbeat_interval_ms' AS reported
            FROM awa.runtime_instances AS runtime
            CROSS JOIN LATERAL jsonb_array_elements(
                CASE WHEN jsonb_typeof(runtime.queues) = 'array'
                     THEN runtime.queues ELSE '[]'::jsonb END
            ) AS queue_config(value)
            WHERE runtime.last_seen_at >= clock_timestamp() - make_interval(
                secs => GREATEST(GREATEST(runtime.snapshot_interval_ms, 1000) * 3, 30000) / 1000.0
            )
        )
        SELECT
            clock_timestamp(),
            (SELECT max(CASE WHEN jsonb_typeof(reported) = 'number'
                             THEN (reported #>> '{}')::bigint ELSE $1 END)
             FROM live),
            (SELECT bool_or(jsonb_typeof(reported) = 'number') FROM live)
        "#,
    )
    .bind(DEFAULT_HEARTBEAT_INTERVAL_MS as i64)
    .fetch_one(executor)
    .await?;
    let reported = longest.filter(|_| any_reported == Some(true));
    let (interval_ms, source) = match reported.and_then(|ms| u64::try_from(ms).ok()) {
        Some(ms) if ms > 0 => (ms, HeartbeatIntervalSource::Runtime),
        _ => (
            DEFAULT_HEARTBEAT_INTERVAL_MS,
            HeartbeatIntervalSource::Default,
        ),
    };
    let stale_after = interval_ms.saturating_mul(u64::from(STALE_HEARTBEAT_INTERVALS));
    let stale_after = Duration::milliseconds(i64::try_from(stale_after).unwrap_or(i64::MAX / 2));
    Ok(AttentionBounds {
        at,
        stale_cutoff: at - stale_after,
        callback_horizon: at + Duration::minutes(i64::from(query.callback_minutes)),
        interval_ms,
        source,
    })
}

fn bind_attention<'q>(
    sql: String,
    bounds: &AttentionBounds,
) -> sqlx::query::QueryAs<'q, sqlx::Postgres, AttentionRow, sqlx::postgres::PgArguments> {
    sqlx::query_as::<_, AttentionRow>(audited_sql(sql))
        .bind(bounds.at)
        .bind(bounds.stale_cutoff)
        .bind(bounds.callback_horizon)
        .bind(ATTENTION_EXAMPLES as i32)
}

/// Running attempts on `awa.jobs_hot`, along its partial heartbeat index,
/// and waiting ones along its partial callback-timeout index.
const CANONICAL_ATTENTION_LIVE: &str = r#"
    SELECT id AS job_id, state, deadline_at, callback_timeout_at,
           COALESCE(heartbeat_at, attempted_at) AS beat
    FROM awa.jobs_hot
    WHERE state = 'running'
    UNION ALL
    SELECT id, state, deadline_at, callback_timeout_at, NULL::timestamptz
    FROM awa.jobs_hot
    WHERE state = 'waiting_external' AND callback_timeout_at < $3
"#;

/// Materialised attempts: every running or waiting row of `leases`, with the
/// heartbeat `attempt_state` holds for it.
fn queue_storage_lease_attention_live(schema: &str) -> String {
    format!(
        r#"
        SELECT
            lease.job_id,
            lease.state,
            lease.deadline_at,
            lease.callback_timeout_at,
            COALESCE(attempt.heartbeat_at, lease.heartbeat_at, lease.attempted_at) AS beat
        FROM {schema}.leases AS lease
        LEFT JOIN {schema}.attempt_state AS attempt
          ON attempt.job_id = lease.job_id
         AND attempt.run_lease = lease.run_lease
        WHERE lease.state IN ('running', 'waiting_external')
        "#
    )
}

/// The open receipt claims bound as `$5` to `$8`, parallel arrays of
/// `job_id`, `run_lease`, `deadline_at` and `claimed_at`. A claim never waits
/// for a callback: registering one materialises it into `leases` first.
fn queue_storage_claim_attention_live(schema: &str) -> String {
    format!(
        r#"
        SELECT
            open_claims.job_id,
            'running'::awa.job_state AS state,
            open_claims.deadline_at,
            NULL::timestamptz AS callback_timeout_at,
            COALESCE(attempt.heartbeat_at, open_claims.claimed_at) AS beat
        FROM unnest($5::bigint[], $6::bigint[], $7::timestamptz[], $8::timestamptz[])
             AS open_claims(job_id, run_lease, deadline_at, claimed_at)
        LEFT JOIN {schema}.attempt_state AS attempt
          ON attempt.job_id = open_claims.job_id
         AND attempt.run_lease = open_claims.run_lease
        "#
    )
}

/// [`attention_sql`] over `leases`, then over the open receipt claims, in one
/// repeatable-read snapshot so an attempt that materialises between the two is
/// read once. Also returns whether no ring partition was truncated while the
/// snapshot was in use.
async fn queue_storage_attention(
    store: &QueueStorage,
    pool: &PgPool,
    query: &AttentionQuery,
    guard: TruncationGuard,
) -> Result<((AttentionBounds, Vec<AttentionRow>), bool), AwaError> {
    let schema = store.schema();
    let mut begin_guard = crate::read_transaction::BeginGuard::acquire(pool).await?;
    let snapshot = GuardedSnapshot::before_begin(
        &mut begin_guard.connection,
        schema,
        guard,
        PruneGate::Shared,
    )
    .await?;
    let mut tx = sqlx::Connection::begin_with(
        &mut *begin_guard.connection,
        "BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY",
    )
    .await?;
    begin_guard.begin_pending = false;
    snapshot.after_begin(tx.as_mut(), schema).await?;
    snapshot.enter_gate(tx.as_mut(), schema).await?;
    sqlx::query("SET LOCAL jit = off")
        .execute(tx.as_mut())
        .await?;
    let bounds = attention_bounds(tx.as_mut(), query).await?;
    // The claims first: their reads release what they lock.
    let open = queue_storage_open_claims(&mut tx, store).await?;
    let mut rows = bind_attention(
        attention_sql(&queue_storage_lease_attention_live(schema)),
        &bounds,
    )
    .fetch_all(tx.as_mut())
    .await?;
    if !open.job_ids.is_empty() {
        rows.extend(
            bind_attention(
                attention_sql(&queue_storage_claim_attention_live(schema)),
                &bounds,
            )
            .bind(open.job_ids)
            .bind(open.run_leases)
            .bind(open.deadlines)
            .bind(open.claimed_at)
            .fetch_all(tx.as_mut())
            .await?,
        );
    }
    tx.commit().await?;
    let untruncated = snapshot
        .untruncated(&mut begin_guard.connection, schema)
        .await?;
    drop(begin_guard);
    Ok(((bounds, rows), untruncated))
}

/// Running and waiting jobs that need an operator, counted on whichever
/// engine is active, each count with up to [`ATTENTION_EXAMPLES`] job ids.
///
/// - **Past deadline**: a running attempt whose `deadline_at` has passed.
///   Deadline rescue fails or retries it on the maintenance leader's next
///   pass, so a lasting count means rescue is not running.
/// - **Stale heartbeat**: a running attempt whose last heartbeat is older
///   than [`STALE_HEARTBEAT_INTERVALS`] heartbeat intervals. An attempt with
///   no heartbeat yet (a receipt claim stores none until the runtime's first
///   heartbeat pass) is measured from its claim time instead, so it counts
///   only once it has gone that long since being claimed, as heartbeat
///   rescue treats it. The interval is the longest one a live runtime
///   reports in its snapshot, and [`DEFAULT_HEARTBEAT_INTERVAL_MS`] when
///   none does; attempts do not record which runtime holds them, so the
///   longest keeps a slower runtime's attempts from counting early.
/// - **Stuck**: either of the above, each job once.
/// - **Callback timeouts**: a job waiting for a callback whose
///   `callback_timeout_at` falls within `query.callback_minutes`, or has
///   passed; `callbacks_overdue` counts those that have passed.
///
/// On queue storage, running attempts are the `leases` rows and the open
/// receipt claims, read slot by slot; the reads cost what the live attempts
/// do, not what the retained history does. On the canonical engine they are
/// `awa.jobs_hot`'s running and waiting rows, read along its partial
/// heartbeat and callback-timeout indexes.
///
/// The last outcome of each cron schedule is not reported: it would need the
/// newest job carrying the schedule's `cron_name` metadata, which no index
/// leads to on either engine, and terminal rows leave through prune and
/// cleanup without a record, so a missing last fire could not be told from
/// one never made.
pub async fn attention_counts(
    pool: &PgPool,
    query: &AttentionQuery,
) -> Result<AttentionCounts, AwaError> {
    query.validate()?;
    let (bounds, rows) = match active_queue_storage(pool).await? {
        Some(store) => {
            read_until_untruncated(|guard| queue_storage_attention(&store, pool, query, guard))
                .await?
        }
        None => {
            let bounds = attention_bounds(pool, query).await?;
            let rows = bind_attention(attention_sql(CANONICAL_ATTENTION_LIVE), &bounds)
                .fetch_all(pool)
                .await?;
            (bounds, rows)
        }
    };

    // Each condition's count and its examples, keyed by when each entered it.
    type Merged = (i64, Vec<(DateTime<Utc>, i64)>);
    let mut merged: HashMap<String, Merged> = HashMap::new();
    for (category, count, ids, ats) in rows {
        let entry = merged.entry(category).or_default();
        entry.0 += count;
        entry.1.extend(ats.into_iter().zip(ids));
    }
    let mut take = |category: &str| {
        let (count, mut examples) = merged.remove(category).unwrap_or_default();
        examples.sort();
        examples.truncate(ATTENTION_EXAMPLES);
        AttentionCount {
            count,
            examples: examples.into_iter().map(|(_, id)| id).collect(),
        }
    };
    let stuck = take("stuck");
    let past_deadline = take("past_deadline");
    let stale_heartbeat = take("stale_heartbeat");
    let callback_timeouts = take("callback_timeout");
    let callbacks_overdue = take("callback_overdue").count;
    Ok(AttentionCounts {
        observed_at: bounds.at,
        stuck,
        past_deadline,
        stale_heartbeat,
        heartbeat_interval_ms: bounds.interval_ms,
        heartbeat_interval_source: bounds.source,
        stale_after_ms: bounds
            .interval_ms
            .saturating_mul(u64::from(STALE_HEARTBEAT_INTERVALS)),
        callback_timeouts,
        callbacks_overdue,
        callback_minutes: query.callback_minutes,
    })
}

/// Register a callback for a running job, writing the callback_id and timeout
/// to the database immediately.
///
/// Call this BEFORE sending the callback_id to the external system to avoid
/// the race condition where the external system fires before the DB knows
/// about the callback.
///
/// Returns the generated callback UUID on success.
pub async fn register_callback(
    pool: &PgPool,
    job_id: i64,
    run_lease: i64,
    timeout: std::time::Duration,
) -> Result<Uuid, AwaError> {
    let mut tx = pool.begin_read_committed().await?;
    if let Some(store) = callback_job_queue_storage_in_tx(&mut tx, job_id).await? {
        tx.commit().await?;
        return store
            .register_callback(pool, job_id, run_lease, timeout)
            .await;
    }

    let callback_id = Uuid::new_v4();
    let timeout_secs = crate::reschedule::delay_secs(timeout);
    let result = sqlx::query(
        r#"UPDATE awa.jobs_hot
           SET callback_id = $2,
               callback_timeout_at = now() + make_interval(secs => $3),
               callback_filter = NULL,
               callback_on_complete = NULL,
               callback_on_fail = NULL,
               callback_transform = NULL
           WHERE id = $1 AND state = 'running' AND run_lease = $4"#,
    )
    .bind(job_id)
    .bind(callback_id)
    .bind(timeout_secs)
    .bind(run_lease)
    .execute(tx.as_mut())
    .await?;
    if result.rows_affected() == 0 {
        return Err(AwaError::Validation("job is not in running state".into()));
    }
    tx.commit().await?;
    Ok(callback_id)
}

/// Complete a waiting job via external callback.
///
/// Accepts jobs in `waiting_external` or `running` state (race handling: the
/// external system may fire before the executor transitions to `waiting_external`).
///
/// When `resume` is `false` (default), the job transitions to `completed`.
/// When `resume` is `true`, the job transitions back to `running` with the
/// callback payload stored in metadata under `_awa_callback_result`. The
/// handler can then read the result and continue processing (sequential
/// callback pattern from ADR-021).
pub async fn complete_external(
    pool: &PgPool,
    callback_id: Uuid,
    payload: Option<serde_json::Value>,
    run_lease: Option<i64>,
) -> Result<JobRow, AwaError> {
    let (tx, row) = begin_with_step!(pool, |tx| {
        complete_external_in_tx(tx, callback_id, payload.clone(), run_lease).await
    });
    tx.commit().await?;
    Ok(row)
}

/// Transaction-aware variant of [`complete_external`] (ADR-029). Callers
/// that want to dispatch follow-up specs in the same transaction as the
/// callback completion should drive this directly and own the
/// `tx.commit()`. See [`crate::admin::resolve_callback_in_tx`] for the
/// policy-evaluating counterpart.
pub async fn complete_external_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    callback_id: Uuid,
    payload: Option<serde_json::Value>,
    run_lease: Option<i64>,
) -> Result<JobRow, AwaError> {
    complete_external_in_tx_inner(tx, callback_id, payload, run_lease, false).await
}

/// Options for [`complete_external_with`]: what to store with an external
/// completion. Build it with [`ExternalCompletion::new`] and its setters.
#[derive(Debug, Clone, Default)]
#[non_exhaustive]
pub struct ExternalCompletion {
    /// The job's output (ADR-048). Validated like a handler's: at most
    /// [`MAX_OUTPUT_BYTES`](crate::MAX_OUTPUT_BYTES) of JSON text, no NUL
    /// characters; JSON null stores none.
    pub output: Option<serde_json::Value>,
    /// Complete only the attempt with this run lease.
    pub run_lease: Option<i64>,
    /// The kind [`Self::output_for`] typed the output for; completing a job
    /// of another kind fails before anything is written.
    expected_kind: Option<&'static str>,
}

impl ExternalCompletion {
    pub fn new() -> Self {
        Self::default()
    }

    /// Store `output` as the job's output.
    pub fn output(mut self, output: serde_json::Value) -> Self {
        self.output = Some(output);
        self.expected_kind = None;
        self
    }

    /// Store `output`, typed by the output `T` declares with
    /// `#[awa(output = ...)]`, as the job's output. The completion fails
    /// without writing if the job is not of kind `T`.
    pub fn output_for<T: crate::JobOutput>(
        mut self,
        output: &T::Output,
    ) -> Result<Self, crate::OutputError> {
        let value = serde_json::to_value(output)
            .map_err(|err| crate::OutputError::Invalid(err.to_string()))?;
        self.output = Some(value);
        self.expected_kind = Some(T::kind());
        Ok(self)
    }

    /// Complete only the attempt with this run lease.
    pub fn run_lease(mut self, run_lease: i64) -> Self {
        self.run_lease = Some(run_lease);
        self
    }
}

/// Complete a job waiting on `callback_id`, storing the output in `opts`.
///
/// Like [`complete_external`], which discards its payload. An invalid output
/// fails the call before anything is written. A valid output that the engine
/// cannot store (canonical, or a queue-storage schema before migration v052)
/// is dropped and the completion goes ahead; the returned row's `output` is
/// then `None`.
pub async fn complete_external_with(
    pool: &PgPool,
    callback_id: Uuid,
    opts: ExternalCompletion,
) -> Result<JobRow, AwaError> {
    let (tx, row) = begin_with_step!(pool, |tx| {
        complete_external_with_in_tx(tx, callback_id, opts.clone()).await
    });
    tx.commit().await?;
    Ok(row)
}

/// Transaction-aware variant of [`complete_external_with`] (ADR-029).
pub async fn complete_external_with_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    callback_id: Uuid,
    opts: ExternalCompletion,
) -> Result<JobRow, AwaError> {
    let (row, dropped) = complete_external_reporting_output_in_tx(tx, callback_id, opts).await?;
    if let Some(reason) = dropped {
        warn_external_output_dropped(reason);
    }
    Ok(row)
}

/// [`complete_external_with`], also returning why a requested output was
/// not stored; see [`complete_external_reporting_output_in_tx`].
#[doc(hidden)]
pub async fn complete_external_reporting_output(
    pool: &PgPool,
    callback_id: Uuid,
    opts: ExternalCompletion,
) -> Result<(JobRow, Option<&'static str>), AwaError> {
    let (tx, reported) = begin_with_step!(pool, |tx| {
        complete_external_reporting_output_in_tx(tx, callback_id, opts.clone()).await
    });
    tx.commit().await?;
    Ok(reported)
}

/// [`complete_external_with_in_tx`], also returning why a requested output
/// was not stored (`"canonical"` or `"schema_missing"`), so callers that
/// own metrics can count it.
#[doc(hidden)]
pub async fn complete_external_reporting_output_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    callback_id: Uuid,
    opts: ExternalCompletion,
) -> Result<(JobRow, Option<&'static str>), AwaError> {
    let output = match opts.output {
        Some(output) => crate::output::validate_output(output)
            .map_err(|err| AwaError::Validation(err.to_string()))?,
        None => None,
    };
    let store = callback_queue_storage_in_tx(tx, callback_id).await?;
    if let Some(expected) = opts.expected_kind {
        let job = match &store {
            Some(store) => store
                .callback_job_in_tx(tx, callback_id, opts.run_lease, false)
                .await?
                .map(|job| (job.id, job.kind)),
            None => {
                sqlx::query_as::<_, (i64, String)>(
                    "SELECT id, kind FROM awa.jobs_hot \
                 WHERE callback_id = $1 AND state IN ('waiting_external', 'running') \
                   AND ($2::bigint IS NULL OR run_lease = $2)",
                )
                .bind(callback_id)
                .bind(opts.run_lease)
                .fetch_optional(tx.as_mut())
                .await?
            }
        };
        // A missing job falls through to the completion's own not-found error.
        if let Some((id, kind)) = job {
            if kind != expected {
                return Err(AwaError::Validation(format!(
                    "job {id} is of kind {kind}, not {expected}"
                )));
            }
        }
    }
    if let Some(store) = store {
        let row = store
            .complete_external_with_output_in_tx(tx, callback_id, opts.run_lease, output.clone())
            .await?;
        let dropped = (output.is_some() && row.output.is_none()).then_some("schema_missing");
        return Ok((row, dropped));
    }
    let row = complete_external_in_tx_inner(tx, callback_id, None, opts.run_lease, false).await?;
    Ok((row, output.is_some().then_some("canonical")))
}

/// Warn about a dropped external-completion output at most once a minute.
/// The value is never logged.
#[doc(hidden)]
pub fn warn_external_output_dropped(reason: &'static str) {
    static LAST_WARNED_SECS: std::sync::atomic::AtomicI64 = std::sync::atomic::AtomicI64::new(0);
    let now = Utc::now().timestamp();
    let last = LAST_WARNED_SECS.load(std::sync::atomic::Ordering::Relaxed);
    if now - last >= 60
        && LAST_WARNED_SECS
            .compare_exchange(
                last,
                now,
                std::sync::atomic::Ordering::Relaxed,
                std::sync::atomic::Ordering::Relaxed,
            )
            .is_ok()
    {
        tracing::warn!(
            reason,
            "External completion output dropped: {}",
            match reason {
                "canonical" => "canonical storage keeps no job outputs",
                _ => "the queue-storage schema has no output columns (migration v052)",
            }
        );
    }
}

/// Complete a waiting job and resume the handler with the callback payload.
///
/// Like `complete_external`, but the job transitions to `running` instead of
/// `completed`, allowing the handler to continue with sequential callbacks.
/// The payload is stored in `metadata._awa_callback_result`.
pub async fn resume_external(
    pool: &PgPool,
    callback_id: Uuid,
    payload: Option<serde_json::Value>,
    run_lease: Option<i64>,
) -> Result<JobRow, AwaError> {
    let (tx, row) = begin_with_step!(pool, |tx| {
        resume_external_in_tx(tx, callback_id, payload.clone(), run_lease).await
    });
    tx.commit().await?;
    Ok(row)
}

/// Transaction-aware variant of [`resume_external`] (ADR-029). Resume is
/// not currently an ADR-029 outcome — the handler keeps running and will
/// emit its own completion event later — so callers that just need
/// payload delivery generally use [`resume_external`]. This `_in_tx`
/// shape exists for symmetry with the other callback transitions and so
/// applications can compose the resume `UPDATE` with their own
/// transaction-local writes.
pub async fn resume_external_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    callback_id: Uuid,
    payload: Option<serde_json::Value>,
    run_lease: Option<i64>,
) -> Result<JobRow, AwaError> {
    complete_external_in_tx_inner(tx, callback_id, payload, run_lease, true).await
}

async fn complete_external_in_tx_inner(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    callback_id: Uuid,
    payload: Option<serde_json::Value>,
    run_lease: Option<i64>,
    resume: bool,
) -> Result<JobRow, AwaError> {
    if let Some(payload) = &payload {
        crate::insert::check_storable_json("callback payload", payload)?;
    }
    if let Some(store) = callback_queue_storage_in_tx(tx, callback_id).await? {
        return store
            .complete_external_in_tx(tx, callback_id, payload, run_lease, resume)
            .await;
    }

    let row = if resume {
        // Resume: transition to running, store payload, refresh heartbeat.
        // The handler is still alive and polling — it will detect the state change.
        let payload_json = payload.unwrap_or(serde_json::Value::Null);
        sqlx::query_as::<_, JobRow>(
            r#"
            UPDATE awa.jobs_hot
            SET state = 'running',
                callback_id = NULL,
                callback_timeout_at = NULL,
                callback_filter = NULL,
                callback_on_complete = NULL,
                callback_on_fail = NULL,
                callback_transform = NULL,
                heartbeat_at = now(),
                metadata = metadata || jsonb_build_object('_awa_callback_result', $3::jsonb)
            WHERE callback_id = $1 AND state IN ('waiting_external', 'running')
              AND ($2::bigint IS NULL OR run_lease = $2)
            RETURNING *
            "#,
        )
        .bind(callback_id)
        .bind(run_lease)
        .bind(&payload_json)
        .fetch_optional(tx.as_mut())
        .await?
    } else {
        // Complete: terminal state, clear everything.
        sqlx::query_as::<_, JobRow>(
            r#"
            UPDATE awa.jobs_hot
            SET state = 'completed',
                finalized_at = now(),
                callback_id = NULL,
                callback_timeout_at = NULL,
                callback_filter = NULL,
                callback_on_complete = NULL,
                callback_on_fail = NULL,
                callback_transform = NULL,
                heartbeat_at = NULL,
                deadline_at = NULL,
                progress = NULL
            WHERE callback_id = $1 AND state IN ('waiting_external', 'running')
              AND ($2::bigint IS NULL OR run_lease = $2)
            RETURNING *
            "#,
        )
        .bind(callback_id)
        .bind(run_lease)
        .fetch_optional(tx.as_mut())
        .await?
    };

    row.ok_or(AwaError::CallbackNotFound {
        callback_id: callback_id.to_string(),
    })
}

/// Fail a waiting job via external callback.
///
/// Records the error and transitions to `failed`.
pub async fn fail_external(
    pool: &PgPool,
    callback_id: Uuid,
    error: &str,
    run_lease: Option<i64>,
) -> Result<JobRow, AwaError> {
    let (tx, row) = begin_with_step!(pool, |tx| {
        fail_external_in_tx(tx, callback_id, error, run_lease).await
    });
    tx.commit().await?;
    Ok(row)
}

/// Transaction-aware variant of [`fail_external`] (ADR-029).
pub async fn fail_external_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    callback_id: Uuid,
    error: &str,
    run_lease: Option<i64>,
) -> Result<JobRow, AwaError> {
    if let Some(store) = callback_queue_storage_in_tx(tx, callback_id).await? {
        return store
            .fail_external_with_error_entry_in_tx(
                tx,
                callback_id,
                serde_json::json!({ "error": error }),
                run_lease,
            )
            .await;
    }
    let error = crate::output::without_nul(error);

    let row = sqlx::query_as::<_, JobRow>(
        r#"
        UPDATE awa.jobs_hot
        SET state = 'failed',
            finalized_at = now(),
            callback_id = NULL,
            callback_timeout_at = NULL,
            callback_filter = NULL,
            callback_on_complete = NULL,
            callback_on_fail = NULL,
            callback_transform = NULL,
            heartbeat_at = NULL,
            deadline_at = NULL,
            errors = errors || jsonb_build_object(
                'error', $2::text,
                'attempt', attempt,
                'at', now()
            )::jsonb
        WHERE callback_id = $1 AND state IN ('waiting_external', 'running')
          AND ($3::bigint IS NULL OR run_lease = $3)
        RETURNING *
        "#,
    )
    .bind(callback_id)
    .bind(error)
    .bind(run_lease)
    .fetch_optional(tx.as_mut())
    .await?;

    row.ok_or(AwaError::CallbackNotFound {
        callback_id: callback_id.to_string(),
    })
}

/// Retry a waiting job via external callback.
///
/// Resets to `available` with attempt = 0. The handler must be idempotent
/// with respect to the external call — a retry re-executes from scratch.
///
/// Only accepts `waiting_external` state — unlike complete/fail which are
/// terminal transitions, retry puts the job back to `available`. Allowing
/// retry from `running` would risk concurrent dispatch if the original
/// handler hasn't finished yet.
pub async fn retry_external(
    pool: &PgPool,
    callback_id: Uuid,
    run_lease: Option<i64>,
) -> Result<JobRow, AwaError> {
    let (tx, row) = begin_with_step!(pool, |tx| {
        retry_external_in_tx(tx, callback_id, run_lease).await
    });
    tx.commit().await?;
    Ok(row)
}

/// Transaction-aware variant of [`retry_external`] (ADR-029).
pub async fn retry_external_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    callback_id: Uuid,
    run_lease: Option<i64>,
) -> Result<JobRow, AwaError> {
    if let Some(store) = callback_queue_storage_in_tx(tx, callback_id).await? {
        return store.retry_external_in_tx(tx, callback_id, run_lease).await;
    }

    let row = sqlx::query_as::<_, JobRow>(
        r#"
        UPDATE awa.jobs_hot
        SET state = 'available',
            attempt = 0,
            run_at = now(),
            finalized_at = NULL,
            callback_id = NULL,
            callback_timeout_at = NULL,
            callback_filter = NULL,
            callback_on_complete = NULL,
            callback_on_fail = NULL,
            callback_transform = NULL,
            heartbeat_at = NULL,
            deadline_at = NULL
        WHERE callback_id = $1 AND state = 'waiting_external'
          AND ($2::bigint IS NULL OR run_lease = $2)
        RETURNING *
        "#,
    )
    .bind(callback_id)
    .bind(run_lease)
    .fetch_optional(tx.as_mut())
    .await?;

    let row = row.ok_or(AwaError::CallbackNotFound {
        callback_id: callback_id.to_string(),
    })?;
    // jobs_hot only notifies on INSERT. This direct UPDATE must wake the
    // canonical dispatcher itself; PostgreSQL delivers it only on commit.
    sqlx::query("SELECT pg_notify($1, '')")
        .bind(crate::wakeup::queue_channel(&row.queue))
        .execute(tx.as_mut())
        .await?;
    Ok(row)
}

/// Reset the callback timeout for a long-running external operation.
///
/// External systems call this periodically to signal "still working" without
/// completing the job. Resets `callback_timeout_at` to `now() + timeout`.
/// The job stays in `waiting_external`.
///
/// Returns the updated job row, or `CallbackNotFound` if the callback ID
/// doesn't match a waiting job.
pub async fn heartbeat_callback(
    pool: &PgPool,
    callback_id: Uuid,
    timeout: std::time::Duration,
) -> Result<JobRow, AwaError> {
    let mut tx = pool.begin_read_committed().await?;
    if let Some(store) = callback_queue_storage_in_tx(&mut tx, callback_id).await? {
        tx.commit().await?;
        return store.heartbeat_callback(pool, callback_id, timeout).await;
    }

    let timeout_secs = crate::reschedule::delay_secs(timeout);
    let row = sqlx::query_as::<_, JobRow>(
        r#"
        UPDATE awa.jobs_hot
        SET callback_timeout_at = now() + make_interval(secs => $2)
        WHERE callback_id = $1 AND state = 'waiting_external'
        RETURNING *
        "#,
    )
    .bind(callback_id)
    .bind(timeout_secs)
    .fetch_optional(tx.as_mut())
    .await?;

    tx.commit().await?;
    row.ok_or(AwaError::CallbackNotFound {
        callback_id: callback_id.to_string(),
    })
}

/// Cancel (clear) a registered callback for a running job.
///
/// Best-effort cleanup: returns `Ok(true)` if a row was updated,
/// `Ok(false)` if no match (already resolved, rescued, or wrong lease).
/// Callers should not treat `false` as an error.
pub async fn cancel_callback(pool: &PgPool, job_id: i64, run_lease: i64) -> Result<bool, AwaError> {
    let mut tx = pool.begin_read_committed().await?;
    if let Some(store) = callback_job_queue_storage_in_tx(&mut tx, job_id).await? {
        tx.commit().await?;
        return store.cancel_callback(pool, job_id, run_lease).await;
    }

    let result = sqlx::query(
        r#"
        UPDATE awa.jobs_hot
        SET callback_id = NULL,
            callback_timeout_at = NULL,
            callback_filter = NULL,
            callback_on_complete = NULL,
            callback_on_fail = NULL,
            callback_transform = NULL
        WHERE id = $1 AND callback_id IS NOT NULL AND state = 'running' AND run_lease = $2
        "#,
    )
    .bind(job_id)
    .bind(run_lease)
    .execute(tx.as_mut())
    .await?;

    tx.commit().await?;
    Ok(result.rows_affected() > 0)
}

// ── Sequential callback wait helpers ─────────────────────────────────
//
// These functions extract the DB-interaction logic for `wait_for_callback`
// so that both the Rust `JobContext` and the Python bridge call the same
// code paths.

/// Shortest wait between two `wait_for_callback` polls of a pending callback.
pub const CALLBACK_POLL_MIN_DELAY: std::time::Duration = std::time::Duration::from_millis(200);

/// Longest wait between two `wait_for_callback` polls of a pending callback.
pub const CALLBACK_POLL_MAX_DELAY: std::time::Duration = std::time::Duration::from_secs(5);

/// How long `wait_for_callback` waits after its `pending_polls`-th poll that
/// found the callback still pending (counting from 1): the minimum delay,
/// doubled per poll up to the maximum.
pub fn callback_poll_delay(pending_polls: u32) -> std::time::Duration {
    let doublings = pending_polls.saturating_sub(1).min(16);
    CALLBACK_POLL_MIN_DELAY
        .saturating_mul(1u32 << doublings)
        .min(CALLBACK_POLL_MAX_DELAY)
}

/// Result of a single poll iteration inside `wait_for_callback`.
#[derive(Debug)]
pub enum CallbackPollResult {
    /// The callback was resolved and the payload is ready.
    Resolved(serde_json::Value),
    /// Still waiting — caller should sleep and poll again.
    Pending,
    /// The callback token is stale (a different callback is current).
    Stale {
        token: Uuid,
        current: Uuid,
        state: JobState,
    },
    /// The job left the wait unexpectedly (rescued, cancelled, etc.).
    UnexpectedState { token: Uuid, state: JobState },
    /// The job was not found.
    NotFound,
}

/// Transition a running job to `waiting_external` for the given callback.
///
/// Returns `Ok(true)` if the transition succeeded, `Ok(false)` if the row
/// did not match (the caller should check for an early-resume race).
pub async fn enter_callback_wait(
    pool: &PgPool,
    job_id: i64,
    run_lease: i64,
    callback_id: Uuid,
) -> Result<bool, AwaError> {
    let mut tx = pool.begin_read_committed().await?;
    if let Some(store) = callback_job_queue_storage_in_tx(&mut tx, job_id).await? {
        tx.commit().await?;
        return store
            .enter_callback_wait(pool, job_id, run_lease, callback_id)
            .await;
    }

    let result = sqlx::query(
        r#"
        UPDATE awa.jobs_hot
        SET state = 'waiting_external',
            heartbeat_at = NULL,
            deadline_at = NULL
        WHERE id = $1 AND state = 'running' AND run_lease = $2 AND callback_id = $3
        "#,
    )
    .bind(job_id)
    .bind(run_lease)
    .bind(callback_id)
    .execute(tx.as_mut())
    .await?;

    tx.commit().await?;
    Ok(result.rows_affected() > 0)
}

/// Check the current state of a job during callback wait.
///
/// Handles the early-resume race: if `resume_external` won the race before
/// the handler transitioned to `waiting_external`, the callback result is
/// already in metadata and this returns `Resolved`.
pub async fn check_callback_state(
    pool: &PgPool,
    job_id: i64,
    callback_id: Uuid,
) -> Result<CallbackPollResult, AwaError> {
    let mut tx = pool.begin_read_committed().await?;
    if let Some(store) = callback_job_queue_storage_in_tx(&mut tx, job_id).await? {
        tx.commit().await?;
        return store.check_callback_state(pool, job_id, callback_id).await;
    }

    let row: Option<(JobState, Option<Uuid>, serde_json::Value)> = sqlx::query_as(
        "SELECT state, callback_id, metadata FROM awa.jobs_hot WHERE id = $1 FOR UPDATE",
    )
    .bind(job_id)
    .fetch_optional(tx.as_mut())
    .await?;

    let result = match row {
        Some((JobState::Running, None, metadata))
            if metadata.get("_awa_callback_result").is_some() =>
        {
            let payload = metadata
                .get("_awa_callback_result")
                .cloned()
                .unwrap_or(serde_json::Value::Null);
            sqlx::query(
                "UPDATE awa.jobs_hot SET metadata=metadata-'_awa_callback_result' WHERE id=$1",
            )
            .bind(job_id)
            .execute(tx.as_mut())
            .await?;
            Ok(CallbackPollResult::Resolved(payload))
        }
        Some((state, Some(current_callback_id), _)) if current_callback_id != callback_id => {
            Ok(CallbackPollResult::Stale {
                token: callback_id,
                current: current_callback_id,
                state,
            })
        }
        Some((JobState::WaitingExternal, Some(current), _)) if current == callback_id => {
            Ok(CallbackPollResult::Pending)
        }
        Some((state, _, _)) => Ok(CallbackPollResult::UnexpectedState {
            token: callback_id,
            state,
        }),
        None => Ok(CallbackPollResult::NotFound),
    };
    tx.commit().await?;
    result
}

/// Extract the `_awa_callback_result` key from metadata and clean it up.
pub async fn take_callback_payload(
    pool: &PgPool,
    job_id: i64,
    metadata: serde_json::Value,
) -> Result<serde_json::Value, AwaError> {
    let payload = metadata
        .get("_awa_callback_result")
        .cloned()
        .unwrap_or(serde_json::Value::Null);

    sqlx::query(
        "UPDATE awa.jobs_hot SET metadata = metadata - '_awa_callback_result' WHERE id = $1",
    )
    .bind(job_id)
    .execute(pool)
    .await?;

    Ok(payload)
}

// ── CEL callback expressions ──────────────────────────────────────────

/// Configuration for CEL callback expressions.
///
/// All fields are optional. When all are `None`, behaviour is identical to
/// the original `register_callback` (no expression evaluation).
#[derive(Debug, Clone, Default)]
pub struct CallbackConfig {
    /// Gate: should this payload be processed at all? Returns bool.
    pub filter: Option<String>,
    /// Does this payload indicate success? Returns bool.
    pub on_complete: Option<String>,
    /// Does this payload indicate failure? Returns bool. Evaluated before on_complete.
    pub on_fail: Option<String>,
    /// Reshape payload before returning to caller. Returns any Value.
    pub transform: Option<String>,
}

impl CallbackConfig {
    /// Returns true if no expressions are configured.
    pub fn is_empty(&self) -> bool {
        self.filter.is_none()
            && self.on_complete.is_none()
            && self.on_fail.is_none()
            && self.transform.is_none()
    }
}

/// What `resolve_callback` should do if no CEL conditions match or no
/// expressions are configured.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DefaultAction {
    Complete,
    Fail,
    Ignore,
}

/// Outcome of `resolve_callback`.
#[derive(Debug)]
pub enum ResolveOutcome {
    Completed {
        payload: Option<serde_json::Value>,
        job: JobRow,
    },
    Failed {
        job: JobRow,
    },
    Ignored {
        reason: String,
    },
}

impl ResolveOutcome {
    pub fn is_completed(&self) -> bool {
        matches!(self, ResolveOutcome::Completed { .. })
    }
    pub fn is_failed(&self) -> bool {
        matches!(self, ResolveOutcome::Failed { .. })
    }
    pub fn is_ignored(&self) -> bool {
        matches!(self, ResolveOutcome::Ignored { .. })
    }
}

/// Register a callback with optional CEL expressions.
///
/// When expressions are provided and the `cel` feature is enabled, each
/// expression is trial-compiled at registration time so syntax errors are
/// caught early.
///
/// When the `cel` feature is disabled and any expression is non-None,
/// returns `AwaError::Validation`.
pub async fn register_callback_with_config(
    pool: &PgPool,
    job_id: i64,
    run_lease: i64,
    timeout: std::time::Duration,
    config: &CallbackConfig,
) -> Result<Uuid, AwaError> {
    // Validate CEL expressions at registration time: compile + check references
    #[cfg(feature = "cel")]
    {
        for (name, expr) in [
            ("filter", &config.filter),
            ("on_complete", &config.on_complete),
            ("on_fail", &config.on_fail),
            ("transform", &config.transform),
        ] {
            if let Some(src) = expr {
                let program = cel::Program::compile(src).map_err(|e| {
                    AwaError::Validation(format!("invalid CEL expression for {name}: {e}"))
                })?;

                // Reject undeclared variables — CEL only reports these at execution
                // time, so an expression like `missing == 1` would parse fine but
                // silently fall into the fail-open path at resolve time.
                let refs = program.references();
                let bad_vars: Vec<&str> = refs
                    .variables()
                    .into_iter()
                    .filter(|v| *v != "payload")
                    .collect();
                if !bad_vars.is_empty() {
                    return Err(AwaError::Validation(format!(
                        "CEL expression for {name} references undeclared variable(s): {}; \
                         only 'payload' is available",
                        bad_vars.join(", ")
                    )));
                }
            }
        }
    }

    #[cfg(not(feature = "cel"))]
    {
        if !config.is_empty() {
            return Err(AwaError::Validation(
                "CEL expressions require the 'cel' feature".into(),
            ));
        }
    }

    let mut tx = pool.begin_read_committed().await?;
    if let Some(store) = callback_job_queue_storage_in_tx(&mut tx, job_id).await? {
        tx.commit().await?;
        return store
            .register_callback_with_config(pool, job_id, run_lease, timeout, config)
            .await;
    }

    let callback_id = Uuid::new_v4();
    let timeout_secs = crate::reschedule::delay_secs(timeout);

    let result = sqlx::query(
        r#"UPDATE awa.jobs_hot
           SET callback_id = $2,
               callback_timeout_at = now() + make_interval(secs => $3),
               callback_filter = $4,
               callback_on_complete = $5,
               callback_on_fail = $6,
               callback_transform = $7
           WHERE id = $1 AND state = 'running' AND run_lease = $8"#,
    )
    .bind(job_id)
    .bind(callback_id)
    .bind(timeout_secs)
    .bind(&config.filter)
    .bind(&config.on_complete)
    .bind(&config.on_fail)
    .bind(&config.transform)
    .bind(run_lease)
    .execute(tx.as_mut())
    .await?;

    if result.rows_affected() == 0 {
        return Err(AwaError::Validation("job is not in running state".into()));
    }
    tx.commit().await?;
    Ok(callback_id)
}

/// Internal action decided by CEL evaluation or default.
enum ResolveAction {
    Complete(Option<serde_json::Value>),
    Fail {
        error: String,
        expression: Option<String>,
    },
    Ignore(String),
}

/// Resolve a callback by evaluating CEL expressions against the payload.
///
/// Uses a transaction with `SELECT ... FOR UPDATE` for atomicity.
/// The `default_action` determines behaviour when no CEL conditions match
/// or no expressions are configured.
pub async fn resolve_callback(
    pool: &PgPool,
    callback_id: Uuid,
    payload: Option<serde_json::Value>,
    default_action: DefaultAction,
    run_lease: Option<i64>,
) -> Result<ResolveOutcome, AwaError> {
    let (tx, outcome) = begin_with_step!(pool, |tx| {
        resolve_callback_in_tx(tx, callback_id, payload.clone(), default_action, run_lease).await
    });
    tx.commit().await?;
    Ok(outcome)
}

/// Transaction-aware variant of [`resolve_callback`] (ADR-029).
///
/// Performs callback lookup, CEL evaluation, and the chosen state
/// transition (Complete / Fail / Ignore) inside the caller-owned
/// transaction. The lookup takes a row lock — `SELECT ... FOR UPDATE` on
/// `awa.jobs_hot` for canonical storage; `FOR UPDATE OF lease` against
/// the active queue-storage `leases` table — so concurrent resolves are
/// serialised on the same `callback_id`.
///
/// Callers that want to dispatch ADR-029 follow-up specs in the same
/// transaction (e.g. `Client::resolve_callback`) drive this directly,
/// then dispatch specs against the returned [`ResolveOutcome`] before
/// committing.
pub async fn resolve_callback_in_tx(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    callback_id: Uuid,
    payload: Option<serde_json::Value>,
    default_action: DefaultAction,
    run_lease: Option<i64>,
) -> Result<ResolveOutcome, AwaError> {
    if let Some(store) = callback_queue_storage_in_tx(tx, callback_id).await? {
        let job = store
            .callback_job_in_tx(tx, callback_id, run_lease, true)
            .await?
            .ok_or(AwaError::CallbackNotFound {
                callback_id: callback_id.to_string(),
            })?;

        let action = evaluate_or_default(&job, &payload, default_action)?;

        return match action {
            ResolveAction::Complete(transformed_payload) => {
                let completed_job = store
                    .complete_external_in_tx(tx, callback_id, None, run_lease, false)
                    .await?;
                Ok(ResolveOutcome::Completed {
                    payload: transformed_payload,
                    job: completed_job,
                })
            }
            ResolveAction::Fail { error, expression } => {
                let mut error_json = serde_json::json!({
                    "error": error,
                    "attempt": job.attempt,
                    "at": chrono::Utc::now().to_rfc3339(),
                });
                if let Some(expr) = expression {
                    error_json["expression"] = serde_json::Value::String(expr);
                }

                let failed_job = store
                    .fail_external_with_error_entry_in_tx(tx, callback_id, error_json, run_lease)
                    .await?;
                Ok(ResolveOutcome::Failed { job: failed_job })
            }
            ResolveAction::Ignore(reason) => Ok(ResolveOutcome::Ignored { reason }),
        };
    }

    // Query jobs_hot directly (not the awa.jobs UNION ALL view) because
    // FOR UPDATE is not reliably supported on UNION views. Waiting_external
    // and running jobs are always in jobs_hot (the check constraint on
    // scheduled_jobs only allows scheduled/retryable).
    //
    // Accepts both 'waiting_external' and 'running' to handle the race where
    // a fast callback arrives before the executor transitions running ->
    // waiting_external (matching complete_external/fail_external behavior).
    let job = sqlx::query_as::<_, JobRow>(
        "SELECT * FROM awa.jobs_hot WHERE callback_id = $1
         AND state IN ('waiting_external', 'running')
         AND ($2::bigint IS NULL OR run_lease = $2)
         FOR UPDATE",
    )
    .bind(callback_id)
    .bind(run_lease)
    .fetch_optional(tx.as_mut())
    .await?
    .ok_or(AwaError::CallbackNotFound {
        callback_id: callback_id.to_string(),
    })?;

    let action = evaluate_or_default(&job, &payload, default_action)?;

    match action {
        ResolveAction::Complete(transformed_payload) => {
            let completed_job = sqlx::query_as::<_, JobRow>(
                r#"
                UPDATE awa.jobs_hot
                SET state = 'completed',
                    finalized_at = now(),
                    callback_id = NULL,
                    callback_timeout_at = NULL,
                    callback_filter = NULL,
                    callback_on_complete = NULL,
                    callback_on_fail = NULL,
                    callback_transform = NULL,
                    heartbeat_at = NULL,
                    deadline_at = NULL,
                    progress = NULL
                WHERE id = $1
                RETURNING *
                "#,
            )
            .bind(job.id)
            .fetch_one(tx.as_mut())
            .await?;

            Ok(ResolveOutcome::Completed {
                payload: transformed_payload,
                job: completed_job,
            })
        }
        ResolveAction::Fail { error, expression } => {
            let mut error_json = serde_json::json!({
                "error": error,
                "attempt": job.attempt,
                "at": chrono::Utc::now().to_rfc3339(),
            });
            if let Some(expr) = expression {
                error_json["expression"] = serde_json::Value::String(expr);
            }

            let failed_job = sqlx::query_as::<_, JobRow>(
                r#"
                UPDATE awa.jobs_hot
                SET state = 'failed',
                    finalized_at = now(),
                    callback_id = NULL,
                    callback_timeout_at = NULL,
                    callback_filter = NULL,
                    callback_on_complete = NULL,
                    callback_on_fail = NULL,
                    callback_transform = NULL,
                    heartbeat_at = NULL,
                    deadline_at = NULL,
                    errors = errors || $2::jsonb
                WHERE id = $1
                RETURNING *
                "#,
            )
            .bind(job.id)
            .bind(error_json)
            .fetch_one(tx.as_mut())
            .await?;

            Ok(ResolveOutcome::Failed { job: failed_job })
        }
        ResolveAction::Ignore(reason) => {
            // No state change — caller's tx will commit cleanly without
            // changing the FOR UPDATE row, releasing the lock.
            Ok(ResolveOutcome::Ignored { reason })
        }
    }
}

/// Evaluate CEL expressions or fall through to default_action.
fn evaluate_or_default(
    job: &JobRow,
    payload: &Option<serde_json::Value>,
    default_action: DefaultAction,
) -> Result<ResolveAction, AwaError> {
    let has_expressions = job.callback_filter.is_some()
        || job.callback_on_complete.is_some()
        || job.callback_on_fail.is_some()
        || job.callback_transform.is_some();

    if !has_expressions {
        return Ok(apply_default(default_action, payload));
    }

    #[cfg(feature = "cel")]
    {
        Ok(evaluate_cel(job, payload, default_action))
    }

    #[cfg(not(feature = "cel"))]
    {
        // Expressions are present but CEL feature is not enabled.
        // Return an error without mutating the job — it stays in waiting_external.
        let _ = (payload, default_action);
        Err(AwaError::Validation(
            "CEL expressions present but 'cel' feature is not enabled".into(),
        ))
    }
}

fn apply_default(
    default_action: DefaultAction,
    payload: &Option<serde_json::Value>,
) -> ResolveAction {
    match default_action {
        DefaultAction::Complete => ResolveAction::Complete(payload.clone()),
        DefaultAction::Fail => ResolveAction::Fail {
            error: "callback failed: default action".to_string(),
            expression: None,
        },
        DefaultAction::Ignore => {
            ResolveAction::Ignore("no expressions configured, default is ignore".to_string())
        }
    }
}

#[cfg(feature = "cel")]
fn evaluate_cel(
    job: &JobRow,
    payload: &Option<serde_json::Value>,
    default_action: DefaultAction,
) -> ResolveAction {
    let payload_value = payload.as_ref().cloned().unwrap_or(serde_json::Value::Null);

    // 1. Evaluate filter
    if let Some(filter_expr) = &job.callback_filter {
        match eval_bool(filter_expr, &payload_value, job.id, "filter") {
            Ok(true) => {} // pass through
            Ok(false) => {
                return ResolveAction::Ignore("filter expression returned false".to_string());
            }
            Err(_) => {
                // Fail-open: treat filter error as true (pass through)
            }
        }
    }

    // 2. Evaluate on_fail (before on_complete — fail takes precedence)
    if let Some(on_fail_expr) = &job.callback_on_fail {
        match eval_bool(on_fail_expr, &payload_value, job.id, "on_fail") {
            Ok(true) => {
                return ResolveAction::Fail {
                    error: "callback failed: on_fail expression matched".to_string(),
                    expression: Some(on_fail_expr.clone()),
                };
            }
            Ok(false) => {} // don't fail
            Err(_) => {
                // Fail-open: treat on_fail error as false (don't fail)
            }
        }
    }

    // 3. Evaluate on_complete
    if let Some(on_complete_expr) = &job.callback_on_complete {
        match eval_bool(on_complete_expr, &payload_value, job.id, "on_complete") {
            Ok(true) => {
                // Complete with optional transform
                let transformed = apply_transform(job, &payload_value);
                return ResolveAction::Complete(Some(transformed));
            }
            Ok(false) => {} // don't complete
            Err(_) => {
                // Fail-open: treat on_complete error as false (don't complete)
            }
        }
    }

    // 4. Neither condition matched → apply default_action
    apply_default(default_action, payload)
}

#[cfg(feature = "cel")]
fn eval_bool(
    expression: &str,
    payload_value: &serde_json::Value,
    job_id: i64,
    expression_name: &str,
) -> Result<bool, ()> {
    let program = match cel::Program::compile(expression) {
        Ok(p) => p,
        Err(e) => {
            tracing::warn!(
                job_id,
                expression_name,
                expression,
                error = %e,
                "CEL compilation error during evaluation"
            );
            return Err(());
        }
    };

    let mut context = cel::Context::default();
    if let Err(e) = context.add_variable("payload", payload_value.clone()) {
        tracing::warn!(
            job_id,
            expression_name,
            error = %e,
            "Failed to add payload variable to CEL context"
        );
        return Err(());
    }

    match program.execute(&context) {
        Ok(cel::Value::Bool(b)) => Ok(b),
        Ok(other) => {
            tracing::warn!(
                job_id,
                expression_name,
                expression,
                result_type = ?other.type_of(),
                "CEL expression returned non-bool"
            );
            Err(())
        }
        Err(e) => {
            tracing::warn!(
                job_id,
                expression_name,
                expression,
                error = %e,
                "CEL execution error"
            );
            Err(())
        }
    }
}

#[cfg(feature = "cel")]
fn apply_transform(job: &JobRow, payload_value: &serde_json::Value) -> serde_json::Value {
    let transform_expr = match &job.callback_transform {
        Some(expr) => expr,
        None => return payload_value.clone(),
    };

    let program = match cel::Program::compile(transform_expr) {
        Ok(p) => p,
        Err(e) => {
            tracing::warn!(
                job_id = job.id,
                expression = transform_expr,
                error = %e,
                "CEL transform compilation error, using original payload"
            );
            return payload_value.clone();
        }
    };

    let mut context = cel::Context::default();
    if let Err(e) = context.add_variable("payload", payload_value.clone()) {
        tracing::warn!(
            job_id = job.id,
            error = %e,
            "Failed to add payload variable for transform"
        );
        return payload_value.clone();
    }

    match program.execute(&context) {
        Ok(value) => match value.json() {
            Ok(json) => json,
            Err(e) => {
                tracing::warn!(
                    job_id = job.id,
                    expression = transform_expr,
                    error = %e,
                    "CEL transform result could not be converted to JSON, using original payload"
                );
                payload_value.clone()
            }
        },
        Err(e) => {
            tracing::warn!(
                job_id = job.id,
                expression = transform_expr,
                error = %e,
                "CEL transform execution error, using original payload"
            );
            payload_value.clone()
        }
    }
}

#[cfg(test)]
mod fleet_rate_share_tests {
    use super::fleet_rate_share;

    #[test]
    fn a_share_is_this_runtimes_weight_over_the_live_total() {
        assert_eq!(fleet_rate_share(10, []), 1.0);
        assert_eq!(fleet_rate_share(10, [10, 20]), 0.25);
        // A zero weight counts as one, so every runtime gets some share.
        assert_eq!(fleet_rate_share(0, [3]), 0.25);
    }
}

#[cfg(test)]
mod callback_poll_delay_tests {
    use super::{callback_poll_delay, CALLBACK_POLL_MAX_DELAY, CALLBACK_POLL_MIN_DELAY};
    use std::time::Duration;

    #[test]
    fn doubles_from_the_minimum_to_the_maximum() {
        assert_eq!(callback_poll_delay(0), CALLBACK_POLL_MIN_DELAY);
        assert_eq!(callback_poll_delay(1), Duration::from_millis(200));
        assert_eq!(callback_poll_delay(2), Duration::from_millis(400));
        assert_eq!(callback_poll_delay(3), Duration::from_millis(800));
        assert_eq!(callback_poll_delay(4), Duration::from_millis(1600));
        assert_eq!(callback_poll_delay(5), Duration::from_millis(3200));
        assert_eq!(callback_poll_delay(6), CALLBACK_POLL_MAX_DELAY);
        assert_eq!(callback_poll_delay(u32::MAX), CALLBACK_POLL_MAX_DELAY);
    }
}

#[cfg(test)]
mod open_claim_read_tests {
    use super::{
        queue_storage_claim_slots, queue_storage_open_claims, queue_storage_read_with_open_claims,
        LaneHeads, CAPTURED_LANE_HEADS_SQL,
    };
    use crate::audited_sql;
    use crate::queue_storage::{QueueStorage, QueueStorageConfig};
    use sqlx::PgPool;

    /// Claim prune needs `ACCESS EXCLUSIVE` on the sealed claim slot's
    /// partitions. Once an admin read has read the open receipt claims, its
    /// transaction holds no lock on any claim partition, so reads polled back
    /// to back still leave prune a moment to take it. One statement over the
    /// claim-ring parents, as these reads used to run, holds every claim
    /// partition until its transaction ends.
    #[sqlx::test(migrations = false)]
    async fn open_claims_are_read_without_holding_claim_partition_locks(
        pool: PgPool,
    ) -> Result<(), Box<dyn std::error::Error>> {
        crate::migrations::run(&pool).await?;
        let schema = "open_claim_locks";
        let store = QueueStorage::new(QueueStorageConfig {
            schema: schema.into(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            claim_slot_count: 2,
            ..Default::default()
        })?;
        store.install(&pool).await?;
        store.enqueue_batch(&pool, "locks", 1, 5).await?;
        let claimed = store
            .claim_runtime_batch(&pool, "locks", 3, std::time::Duration::from_secs(60))
            .await?;
        assert_eq!(claimed.len(), 3);

        let partitions: Vec<String> = sqlx::query_scalar(
            "SELECT child.oid::regclass::text
             FROM pg_catalog.pg_inherits AS inheritance
             JOIN pg_catalog.pg_class AS child ON child.oid = inheritance.inhrelid
             WHERE inheritance.inhparent = ANY (
                 ARRAY(SELECT to_regclass($1 || '.' || parent)
                       FROM unnest(ARRAY['lease_claims', 'lease_claim_batches',
                                         'lease_claim_closures', 'lease_claim_closure_batches'])
                            AS parent)::oid[]
             )",
        )
        .bind(schema)
        .fetch_all(&pool)
        .await?;
        assert_eq!(partitions.len(), 8, "two claim slots of four tables");
        let lock_all = format!(
            "LOCK TABLE {} IN ACCESS EXCLUSIVE MODE NOWAIT",
            partitions.join(", ")
        );

        let mut reader = pool.acquire().await?;
        let mut tx = sqlx::Connection::begin_with(
            &mut *reader,
            "BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY",
        )
        .await?;
        let open = queue_storage_open_claims(&mut tx, &store).await?;
        assert_eq!(open.job_ids.len(), 3);
        assert_eq!(open.queues, vec!["locks".to_string(); 3]);

        let mut prune = pool.begin().await?;
        sqlx::query(audited_sql(lock_all.clone()))
            .execute(&mut *prune)
            .await?;
        prune.rollback().await?;

        sqlx::query(audited_sql(format!(
            "SELECT count(*) FROM ({}) AS open_claims",
            crate::queue_storage::open_receipt_running_claims_sql(schema)
        )))
        .fetch_one(&mut *tx)
        .await?;
        let mut prune = pool.begin().await?;
        let blocked = sqlx::query(audited_sql(lock_all))
            .execute(&mut *prune)
            .await;
        prune.rollback().await?;
        assert!(
            blocked.is_err(),
            "a statement over the claim-ring parents holds the claim partitions until commit"
        );
        tx.rollback().await?;
        Ok(())
    }

    /// The read of one claim slot collects the slot's closed receipts once,
    /// and the read over the ring looks each receipt up. Both must report the
    /// same claims open.
    #[sqlx::test(migrations = false)]
    async fn a_claim_slot_read_agrees_with_the_ring_read(
        pool: PgPool,
    ) -> Result<(), Box<dyn std::error::Error>> {
        crate::migrations::run(&pool).await?;
        let schema = "open_claim_reads";
        let store = QueueStorage::new(QueueStorageConfig {
            schema: schema.into(),
            claim_slot_count: 2,
            ..Default::default()
        })?;
        store.install(&pool).await?;
        // Batches of ten: 1-10 is open, 11-20 closed by two batches, 21-30
        // half closed. Of the row claims 31 to 33, a closure batch closes 33.
        sqlx::raw_sql(audited_sql(format!(
            "INSERT INTO {schema}.lease_claim_batches
                 (claim_slot, ready_slot, ready_generation, queue, priority, claimed_count,
                  job_ids, run_leases, receipt_ids, receipt_ranges, lane_seqs, attempts, max_attempts)
             SELECT 0, 0, 0, 'reads', 2, 10, array_agg(id), array_agg(1::bigint), array_agg(id),
                    range_agg(int8range(id, id, '[]')), array_agg(id),
                    array_agg(1::smallint), array_agg(5::smallint)
             FROM generate_series(1, 30) AS id GROUP BY (id - 1) / 10;
             INSERT INTO {schema}.lease_claims
                 (claim_slot, job_id, run_lease, ready_slot, ready_generation, queue, priority,
                  attempt, max_attempts, lane_seq, receipt_id)
             SELECT 0, id, 1, 0, 0, 'reads', 2, 1, 5, id, id
             FROM generate_series(31, 33) AS id;
             INSERT INTO {schema}.lease_claim_closure_batches
                 (claim_slot, outcome, closed_count, receipt_ids, receipt_ranges)
             SELECT 0, 'completed', count(*), array_agg(id), range_agg(int8range(id, id, '[]'))
             FROM (SELECT id FROM generate_series(11, 20) AS id
                   UNION ALL SELECT id FROM generate_series(21, 30, 2) AS id
                   UNION ALL SELECT 33) AS closed
             GROUP BY id % 3;"
        )))
        .execute(&pool)
        .await?;

        let ids = |sql: String| {
            let pool = pool.clone();
            async move {
                sqlx::query_scalar::<_, i64>(audited_sql(format!(
                    "SELECT job_id FROM ({sql}) AS o ORDER BY 1"
                )))
                .fetch_all(&pool)
                .await
            }
        };
        let slot_read =
            ids(crate::queue_storage::open_receipt_running_claims_sql_in_slot(schema, 0)).await?;
        let ring_read = ids(crate::queue_storage::open_receipt_running_claims_sql(
            schema,
        ))
        .await?;
        let open: Vec<i64> = (1..=10).chain([22, 24, 26, 28, 30, 31, 32]).collect();
        assert_eq!(slot_read, open);
        assert_eq!(ring_read, open);
        let other_slot =
            ids(crate::queue_storage::open_receipt_running_claims_sql_in_slot(schema, 1)).await?;
        assert!(
            other_slot.is_empty(),
            "slot 1 has no claims: {other_slot:?}"
        );
        Ok(())
    }

    /// Only claim slots whose claims the closure ledgers do not all close are
    /// projected for open claims. A sealed slot whose claims have all
    /// completed costs a reader one count, not the anti-joins over every
    /// claim in it, so a large sealed slot claim prune waits for is not held
    /// for the length of a scan.
    #[sqlx::test(migrations = false)]
    async fn only_claim_slots_with_unclosed_claims_are_projected(
        pool: PgPool,
    ) -> Result<(), Box<dyn std::error::Error>> {
        crate::migrations::run(&pool).await?;
        let schema = "closed_claim_slots";
        let store = QueueStorage::new(QueueStorageConfig {
            schema: schema.into(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            claim_slot_count: 4,
            ..Default::default()
        })?;
        store.install(&pool).await?;
        store.enqueue_batch(&pool, "closed", 1, 6).await?;
        let deadline = std::time::Duration::from_secs(60);
        let finished = store
            .claim_runtime_batch(&pool, "closed", 3, deadline)
            .await?;
        let first_slot = finished[0].claim.claim_slot;
        store.complete_runtime_batch(&pool, &finished).await?;
        store.rotate_claims(&pool).await?;
        let running = store
            .claim_runtime_batch(&pool, "closed", 2, deadline)
            .await?;
        let running_slot = running[0].claim.claim_slot;
        assert_ne!(first_slot, running_slot, "the ring rotated between claims");

        let mut reader = pool.acquire().await?;
        let mut tx = sqlx::Connection::begin_with(
            &mut *reader,
            "BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY",
        )
        .await?;
        let slots = queue_storage_claim_slots(&mut tx, &store).await?;
        assert_eq!(
            slots,
            vec![usize::try_from(running_slot)?],
            "the slot whose claims all completed is not projected"
        );
        let open = queue_storage_open_claims(&mut tx, &store).await?;
        assert_eq!(open.job_ids.len(), 2, "the running claims are still read");
        tx.rollback().await?;
        Ok(())
    }

    /// A job claimed after a snapshot read has captured its lane heads and
    /// open claims, but before its main statement runs, is still counted
    /// once: as available, from the heads its snapshot captured. Reading the
    /// head sequences live in that statement would see the claim advance
    /// them while the snapshot cannot see the claim, so the job would be
    /// neither available nor running.
    #[sqlx::test(migrations = false)]
    async fn a_claim_during_a_snapshot_read_is_counted_once(
        pool: PgPool,
    ) -> Result<(), Box<dyn std::error::Error>> {
        crate::migrations::run(&pool).await?;
        let schema = "snapshot_claim_race";
        let store = std::sync::Arc::new(QueueStorage::new(QueueStorageConfig {
            schema: schema.into(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            claim_slot_count: 2,
            ..Default::default()
        })?);
        store.install(&pool).await?;
        store.enqueue_batch(&pool, "race", 1, 5).await?;
        let claimed = store
            .claim_runtime_batch(&pool, "race", 1, std::time::Duration::from_secs(60))
            .await?;
        assert_eq!(claimed.len(), 1);

        let captured_sql = format!(
            "SELECT COALESCE(sum(available), 0)::bigint FROM ({}) AS by_queue",
            crate::queue_storage::available_by_queue_sql_from(schema, CAPTURED_LANE_HEADS_SQL)
        );
        let live_sql = format!(
            "SELECT COALESCE(sum(available), 0)::bigint FROM ({}) AS by_queue",
            crate::queue_storage::available_by_queue_sql(schema)
        );
        let leased_sql = format!("SELECT count(*)::bigint FROM {schema}.leases");
        let (captured, live, leased, open) =
            queue_storage_read_with_open_claims(&store, &pool, |conn, heads, open| {
                let (pool, store) = (pool.clone(), store.clone());
                let (captured_sql, live_sql, leased_sql) =
                    (captured_sql.clone(), live_sql.clone(), leased_sql.clone());
                let heads: LaneHeads = heads.clone();
                let open = open.job_ids.len() as i64;
                Box::pin(async move {
                    let claimed = store
                        .claim_runtime_batch(&pool, "race", 1, std::time::Duration::from_secs(60))
                        .await?;
                    assert_eq!(claimed.len(), 1, "claimed after the snapshot");
                    let captured: i64 =
                        bind_lane_heads!(sqlx::query_scalar(audited_sql(captured_sql)), heads)
                            .fetch_one(&mut *conn)
                            .await?;
                    let live: i64 = sqlx::query_scalar(audited_sql(live_sql))
                        .fetch_one(&mut *conn)
                        .await?;
                    let leased: i64 = sqlx::query_scalar(audited_sql(leased_sql))
                        .fetch_one(&mut *conn)
                        .await?;
                    Ok((captured, live, leased, open))
                })
            })
            .await?;
        assert_eq!(
            (open, leased),
            (1, 0),
            "the claim before the snapshot is open"
        );
        assert_eq!(captured + open + leased, 5, "every job counted once");
        assert_eq!(
            live,
            captured - 1,
            "live head sequences drop the job claimed after the snapshot"
        );
        Ok(())
    }
}

#[cfg(test)]
mod available_count_tests {
    use super::AVAILABLE_LANE_EXACT_COUNT_CAP;
    use crate::queue_storage::{
        available_lane_rows_sql, LaneWalk, LaneWalkDirection, QueueStorage, QueueStorageConfig,
    };
    use crate::{audited_sql, migrations, InsertOpts, InsertParams};
    use sqlx::PgPool;

    /// Tombstone rows read by sequential scans, per relation. A scan of a
    /// partition that was planned but never run, or is empty, reads none.
    fn tombstone_rows_seq_scanned(plan: &serde_json::Value, found: &mut Vec<(String, u64)>) {
        if plan["Node Type"] == "Seq Scan"
            && plan["Relation Name"]
                .as_str()
                .is_some_and(|name| name.starts_with("ready_tombstones"))
        {
            let read = plan["Actual Loops"].as_u64().unwrap_or(0)
                * (plan["Actual Rows"].as_u64().unwrap_or(0)
                    + plan["Rows Removed by Filter"].as_u64().unwrap_or(0));
            if read > 0 {
                found.push((plan["Relation Name"].to_string(), read));
            }
        }
        for child in plan["Plans"].as_array().into_iter().flatten() {
            tombstone_rows_seq_scanned(child, found);
        }
    }

    /// With many tombstones, an anti join over them sorts and merges the whole
    /// table against each lane's rows. The count must probe them per row.
    #[sqlx::test(migrations = false)]
    async fn available_count_probes_tombstones_per_row(
        pool: PgPool,
    ) -> Result<(), Box<dyn std::error::Error>> {
        migrations::run(&pool).await?;
        let schema = "tombstone_probe";
        let store = QueueStorage::new(QueueStorageConfig {
            schema: schema.into(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            claim_slot_count: 2,
            ..Default::default()
        })?;
        store.install(&pool).await?;
        store
            .enqueue_batch(&pool, "probe", 1, 4 * AVAILABLE_LANE_EXACT_COUNT_CAP)
            .await?;
        sqlx::raw_sql(audited_sql(format!(
            "INSERT INTO {schema}.ready_tombstones
                 (ready_slot, ready_generation, queue, priority, enqueue_shard, lane_seq, job_id)
             SELECT ready_slot, ready_generation, queue, priority, enqueue_shard, lane_seq, job_id
             FROM {schema}.ready_entries WHERE lane_seq % 2 = 0;
             ANALYZE {schema}.ready_entries;
             ANALYZE {schema}.ready_tombstones;"
        )))
        .execute(&pool)
        .await?;

        let mut tx = pool.begin().await?;
        sqlx::raw_sql("SET LOCAL work_mem = '125MB'; SET LOCAL random_page_cost = 1.2;")
            .execute(&mut *tx)
            .await?;
        let sql = crate::queue_storage::available_by_queue_sql(schema);
        let explained: serde_json::Value =
            sqlx::query_scalar(audited_sql(format!("EXPLAIN (ANALYZE, FORMAT JSON) {sql}")))
                .fetch_one(&mut *tx)
                .await?;
        tx.rollback().await?;

        let mut scanned = Vec::new();
        tombstone_rows_seq_scanned(&explained[0]["Plan"], &mut scanned);
        assert!(
            scanned.is_empty(),
            "tombstones are read by sequential scans: {scanned:?}\n{explained:#}"
        );
        Ok(())
    }

    /// Rows the plan reads from `ready_entries`, including those filtered out.
    fn ready_rows_read(plan: &serde_json::Value) -> u64 {
        let own = if plan["Relation Name"]
            .as_str()
            .is_some_and(|name| name.starts_with("ready_entries"))
        {
            let per_loop = plan["Actual Rows"].as_f64().unwrap_or(0.0)
                + plan["Rows Removed by Filter"].as_f64().unwrap_or(0.0);
            (plan["Actual Loops"].as_f64().unwrap_or(0.0) * per_loop).round() as u64
        } else {
            0
        };
        own + plan["Plans"]
            .as_array()
            .into_iter()
            .flatten()
            .map(ready_rows_read)
            .sum::<u64>()
    }

    /// A lane's whole backlog can sit in one segment. Ordering the walk across
    /// segments must not make Postgres read and sort all of it first.
    #[sqlx::test(migrations = false)]
    async fn bounded_walk_stops_inside_a_large_segment(
        pool: PgPool,
    ) -> Result<(), Box<dyn std::error::Error>> {
        migrations::run(&pool).await?;
        let schema = "large_segment";
        let store = QueueStorage::new(QueueStorageConfig {
            schema: schema.into(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            claim_slot_count: 2,
            ..Default::default()
        })?;
        store.install(&pool).await?;
        let backlog = 4 * AVAILABLE_LANE_EXACT_COUNT_CAP;
        // One bulk insert shares one `run_at`, so its jobs form one segment.
        let jobs: Vec<InsertParams> = (0..backlog)
            .map(|seq| InsertParams {
                kind: "deep_job".into(),
                args: serde_json::json!({ "seq": seq }),
                opts: InsertOpts {
                    queue: "deep".into(),
                    priority: 1,
                    ..Default::default()
                },
            })
            .collect();
        store.enqueue_params_batch(&pool, &jobs).await?;
        // Tombstones at both ends: a bound that ignored them would come up
        // short of the limit.
        sqlx::raw_sql(audited_sql(format!(
            "INSERT INTO {schema}.ready_tombstones
                 (ready_slot, ready_generation, queue, priority, enqueue_shard, lane_seq, job_id)
             SELECT ready_slot, ready_generation, queue, priority, enqueue_shard, lane_seq, job_id
             FROM (
                 SELECT *, row_number() OVER (ORDER BY lane_seq) AS position
                 FROM {schema}.ready_entries
             ) AS ready
             WHERE position <= 100 OR position > {backlog} - 100;
             ANALYZE {schema}.ready_entries;
             ANALYZE {schema}.ready_segments;
             ANALYZE {schema}.ready_tombstones;"
        )))
        .execute(&pool)
        .await?;
        let segments: i64 = sqlx::query_scalar(audited_sql(format!(
            "SELECT count(*) FROM {schema}.ready_segments"
        )))
        .fetch_one(&pool)
        .await?;
        assert_eq!(segments, 1, "the backlog is in one segment");

        let heads = format!(
            "SELECT claims.queue, claims.priority, claims.enqueue_shard,
                    {schema}.sequence_next_value(claims.seq_name) AS claim_seq,
                    {schema}.sequence_next_value(enqueues.seq_name) AS next_seq
             FROM {schema}.queue_claim_heads AS claims
             JOIN {schema}.queue_enqueue_heads AS enqueues
               USING (queue, priority, enqueue_shard)"
        );
        for direction in [
            LaneWalkDirection::FromClaimCursor,
            LaneWalkDirection::FromTail,
        ] {
            let limit = AVAILABLE_LANE_EXACT_COUNT_CAP;
            let walk = available_lane_rows_sql(
                schema,
                None,
                "heads",
                "count(*)::bigint AS walked, min(ready.lane_seq) AS first, \
                 max(ready.lane_seq) AS last",
                "TRUE",
                Some(LaneWalk { direction, limit }),
            );
            let sql = format!(
                "SELECT lane.* FROM ({heads}) AS heads CROSS JOIN LATERAL ({walk}) AS lane"
            );
            let (walked, first, last): (i64, i64, i64) = sqlx::query_as(audited_sql(sql.clone()))
                .fetch_one(&pool)
                .await?;
            assert_eq!(walked, limit);
            assert_eq!(last - first + 1, limit, "the walk skips no rows");

            let explained: serde_json::Value =
                sqlx::query_scalar(audited_sql(format!("EXPLAIN (ANALYZE, FORMAT JSON) {sql}")))
                    .fetch_one(&pool)
                    .await?;
            let read = ready_rows_read(&explained[0]["Plan"]);
            assert!(
                (limit as u64..=limit as u64 + 200).contains(&read),
                "{read} ready rows read for a walk of {limit}\n{explained:#}"
            );
        }
        Ok(())
    }
}

#[cfg(test)]
mod runtime_override_tests {
    use super::*;

    #[sqlx::test(migrations = false)]
    async fn override_states_for_several_queues_omit_missing_and_unrequested_ones(
        pool: PgPool,
    ) -> Result<(), Box<dyn std::error::Error>> {
        crate::migrations::run(&pool).await?;
        let overrides = QueueRuntimeOverrides {
            poll_interval_ms: Some(250),
            claim_batch_size: Some(3),
            rate_limit: Some(1.5),
            deadline_ms: Some(9_000),
            rate_burst: Some(2),
            fleet_rate_limit: Some(8.0),
            fleet_rate_burst: Some(4),
        };
        let deadline_only = QueueRuntimeOverrides {
            deadline_ms: Some(0),
            ..Default::default()
        };
        set_queue_runtime_overrides(&pool, "all", &overrides).await?;
        set_queue_runtime_overrides(&pool, "deadline", &deadline_only).await?;
        set_queue_runtime_overrides(&pool, "unrequested", &overrides).await?;
        set_queue_runtime_overrides(&pool, "cleared", &overrides).await?;
        clear_queue_runtime_overrides(&pool, "cleared").await?;

        let requested = ["all", "deadline", "cleared", "no_row"].map(str::to_owned);
        let states: HashMap<_, _> = queue_runtime_override_states_for(&pool, &requested)
            .await?
            .into_iter()
            .map(|(queue, state)| (queue, (state.overrides, state.revision)))
            .collect();
        assert_eq!(
            states,
            HashMap::from([
                ("all".to_owned(), (overrides, 1)),
                ("deadline".to_owned(), (deadline_only, 1)),
                ("cleared".to_owned(), (Default::default(), 2)),
            ])
        );
        Ok(())
    }
}
