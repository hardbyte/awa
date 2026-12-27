use crate::admin;
use crate::error::AwaError;
use crate::isolation::BeginReadCommitted;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::{Connection, FromRow, PgConnection, PgExecutor, PgPool};
use std::collections::BTreeMap;

#[derive(Debug, Clone, Serialize, Deserialize, FromRow, PartialEq)]
pub struct StorageStatus {
    pub current_engine: String,
    pub active_engine: String,
    pub prepared_engine: Option<String>,
    pub state: String,
    pub transition_epoch: i64,
    pub details: serde_json::Value,
    pub entered_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    pub finalized_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct StorageStatusReport {
    #[serde(flatten)]
    pub status: StorageStatus,
    pub canonical_live_backlog: i64,
    pub prepared_queue_storage_schema: Option<String>,
    pub prepared_schema_ready: bool,
    pub live_runtime_capability_counts: BTreeMap<String, usize>,
    pub can_enter_mixed_transition: bool,
    pub enter_mixed_transition_blockers: Vec<String>,
    pub can_finalize: bool,
    pub finalize_blockers: Vec<String>,
    /// Historical samples of `canonical_live_backlog` anchored to the
    /// current `transition_epoch`. Only populated when the caller passes
    /// `?history=true` on `/api/storage`. The 0.6 server returns an empty
    /// slice because samples are accumulated client-side (no audit table
    /// — see issue #180); this field is kept additive so future versions
    /// that introduce server-side accumulation stay wire-compatible.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub history: Option<Vec<BacklogSample>>,
}

/// One sample of `canonical_live_backlog`, timestamped server-side. The UI
/// uses these to render an epoch-anchored sparkline showing the full
/// timeline of the current cutover (rather than a sliding window).
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct BacklogSample {
    pub at: DateTime<Utc>,
    pub canonical_live_backlog: i64,
}

pub async fn status<'e, E>(executor: E) -> Result<StorageStatus, AwaError>
where
    E: PgExecutor<'e>,
{
    sqlx::query_as::<_, StorageStatus>("SELECT * FROM awa.storage_status()")
        .fetch_one(executor)
        .await
        .map_err(AwaError::from)
}

pub async fn prepare<'e, E>(
    executor: E,
    engine: &str,
    details: serde_json::Value,
) -> Result<StorageStatus, AwaError>
where
    E: PgExecutor<'e>,
{
    sqlx::query_as::<_, StorageStatus>("SELECT * FROM awa.storage_prepare($1, $2)")
        .bind(engine)
        .bind(details)
        .fetch_one(executor)
        .await
        .map_err(AwaError::from)
}

pub async fn abort<'e, E>(executor: E) -> Result<StorageStatus, AwaError>
where
    E: PgExecutor<'e>,
{
    sqlx::query_as::<_, StorageStatus>("SELECT * FROM awa.storage_abort()")
        .fetch_one(executor)
        .await
        .map_err(AwaError::from)
}

pub async fn enter_mixed_transition<'e, E>(executor: E) -> Result<StorageStatus, AwaError>
where
    E: PgExecutor<'e>,
{
    sqlx::query_as::<_, StorageStatus>("SELECT * FROM awa.storage_enter_mixed_transition()")
        .fetch_one(executor)
        .await
        .map_err(AwaError::from)
}

/// Enter mixed transition after the operator has stopped the entire fleet.
/// Unlike the live transition, this does not require a queue-storage target.
/// Fresh runtime snapshots refuse the operation, including unhealthy or
/// shutting-down runtimes. Stale snapshots are evidence of absence, not a
/// process fence: the operator must keep workers stopped until this returns.
/// Canonical backlog is preserved and still blocks finalization.
///
/// Implemented without DDL so this works on an unfinalized 0.6 schema (#457).
pub async fn enter_mixed_transition_quiesced(pool: &PgPool) -> Result<StorageStatus, AwaError> {
    let mut tx = pool.begin_read_committed().await?;
    // Serialize snapshot writes with the liveness check and routing flip. Do
    // not take the snapshot protocol advisory lock after this table lock: a
    // writer may already hold it while waiting to insert its snapshot.
    sqlx::query("LOCK TABLE awa.runtime_instances IN SHARE MODE")
        .execute(tx.as_mut())
        .await?;
    sqlx::query("SELECT singleton FROM awa.storage_transition_state WHERE singleton FOR UPDATE")
        .fetch_one(tx.as_mut())
        .await?;
    let before = status(tx.as_mut()).await?;
    if before.state != "prepared" || before.prepared_engine.as_deref() != Some("queue_storage") {
        return Err(AwaError::Validation(
            "quiesced transition requires prepared queue storage".into(),
        ));
    }
    let schema = before
        .details
        .get("schema")
        .and_then(serde_json::Value::as_str)
        .filter(|s| !s.is_empty())
        .unwrap_or("awa");
    let ready = queue_storage_schema_ready(tx.as_mut(), schema).await?;
    if !ready {
        return Err(AwaError::Validation(format!(
            "queue storage schema {schema:?} is not prepared"
        )));
    }
    let live: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM awa.runtime_instances
         WHERE last_seen_at + GREATEST(
             snapshot_interval_ms * INTERVAL '3 milliseconds', INTERVAL '30 seconds'
         ) >= clock_timestamp()",
    )
    .fetch_one(tx.as_mut())
    .await?;
    if live != 0 {
        return Err(AwaError::Validation(format!(
            "cannot enter quiesced transition while {live} fresh runtime snapshot(s) exist; stop all workers and wait for their heartbeats to expire",
        )));
    }
    sqlx::query(
        "INSERT INTO awa.runtime_storage_backends(backend,schema_name,updated_at)
         VALUES ('queue_storage',$1,now()) ON CONFLICT(backend)
         DO UPDATE SET schema_name=EXCLUDED.schema_name,updated_at=EXCLUDED.updated_at",
    )
    .bind(schema)
    .execute(tx.as_mut())
    .await?;
    sqlx::query(
        "UPDATE awa.storage_transition_state SET state='mixed_transition',
         transition_epoch=transition_epoch+1,entered_at=now(),updated_at=now(),finalized_at=NULL
         WHERE singleton",
    )
    .execute(tx.as_mut())
    .await?;
    let after = status(tx.as_mut()).await?;
    tx.commit().await?;
    Ok(after)
}

/// Whether nothing has used the default queue-storage schema: no lane, deferred
/// job or `awa.jobs` row exists, and no runtime was seen in the last 90 seconds.
pub async fn default_schema_unused<'e, E>(executor: E) -> Result<bool, AwaError>
where
    E: PgExecutor<'e>,
{
    sqlx::query_scalar(
        "SELECT NOT (
             EXISTS (SELECT 1 FROM awa.queue_lanes)
             OR EXISTS (SELECT 1 FROM awa.deferred_jobs)
             OR EXISTS (SELECT 1 FROM awa.jobs)
             OR EXISTS (
                 SELECT 1 FROM awa.runtime_instances
                 WHERE last_seen_at + make_interval(secs => 90) >= now()
             )
         )",
    )
    .fetch_one(executor)
    .await
    .map_err(AwaError::from)
}

/// Point a new database at the custom queue-storage schema `schema`, which
/// must already be prepared. `awa migrate` activates the default `awa` schema
/// on a new database (v075); a worker configured for another schema calls this
/// at start to take the database over.
///
/// Returns `false`, changing nothing, unless the database still has the
/// activation made for a new database and [`default_schema_unused`] holds.
///
/// An insert that chose the default schema but is still waiting for the lock
/// taken here lands there after the switch, where no worker reads it. Start the
/// first custom-schema worker before anything enqueues.
pub async fn adopt_custom_schema_if_unused(pool: &PgPool, schema: &str) -> Result<bool, AwaError> {
    let mut tx = pool.begin_read_committed().await?;
    let new_default: bool = sqlx::query_scalar(
        "SELECT EXISTS (
             SELECT 1 FROM awa.storage_transition_state
             WHERE singleton AND state = 'active' AND current_engine = 'queue_storage'
               AND details->>'auto_finalized' = 'true' AND details->>'schema' = 'awa'
             FOR UPDATE
         )",
    )
    .fetch_one(tx.as_mut())
    .await?;
    if !new_default {
        return Ok(false);
    }
    // The first enqueue into any queue inserts a lane or a deferred job, so
    // this waits for one in flight before looking for it.
    sqlx::query("LOCK TABLE awa.queue_lanes, awa.deferred_jobs IN SHARE ROW EXCLUSIVE MODE")
        .execute(tx.as_mut())
        .await?;
    if !default_schema_unused(tx.as_mut()).await? {
        return Ok(false);
    }
    sqlx::query(
        "UPDATE awa.storage_transition_state
         SET details = jsonb_set(details, '{schema}', to_jsonb($1::text)),
             transition_epoch = transition_epoch + 1, entered_at = now(),
             updated_at = now(), finalized_at = now()
         WHERE singleton",
    )
    .bind(schema)
    .execute(tx.as_mut())
    .await?;
    sqlx::query(
        "INSERT INTO awa.runtime_storage_backends(backend,schema_name,updated_at)
         VALUES ('queue_storage',$1,now()) ON CONFLICT(backend)
         DO UPDATE SET schema_name=EXCLUDED.schema_name,updated_at=EXCLUDED.updated_at",
    )
    .bind(schema)
    .execute(tx.as_mut())
    .await?;
    tx.commit().await?;
    Ok(true)
}

pub async fn finalize<'e, E>(executor: E) -> Result<StorageStatus, AwaError>
where
    E: PgExecutor<'e>,
{
    sqlx::query_as::<_, StorageStatus>("SELECT * FROM awa.storage_finalize()")
        .fetch_one(executor)
        .await
        .map_err(AwaError::from)
}

/// Ring-cursor authority + fleet flip-readiness for one queue-storage
/// schema (#371 staged rolling upgrade). Mirrors `awa.ring_authority_status`.
#[derive(Debug, Clone, Serialize, Deserialize, FromRow, PartialEq)]
pub struct RingAuthorityStatus {
    /// `"columns"` (compat; mixed 0.6.2/0.7 fleet safe) or `"ledger"`.
    pub authority: String,
    /// When the one-way flip to `ledger` happened (NULL until flipped, or
    /// set at install time for a fresh install that started in `ledger`).
    pub flipped_at: Option<DateTime<Utc>>,
    /// Fresh-heartbeat runtimes (within the freshness window).
    pub live_instances: i64,
    /// Fresh runtimes whose `binary_version` is >= the min flip version.
    pub flip_aware_instances: i64,
    /// Fresh runtimes NOT known to be flip-aware (NULL or old
    /// `binary_version`) — a manual flip refuses while this is > 0 unless
    /// forced.
    pub blocking_instances: i64,
}

/// Read the ring-cursor authority and flip-readiness for a schema.
pub async fn ring_authority_status<'e, E>(
    executor: E,
    schema: &str,
) -> Result<RingAuthorityStatus, AwaError>
where
    E: PgExecutor<'e>,
{
    sqlx::query_as::<_, RingAuthorityStatus>("SELECT * FROM awa.ring_authority_status($1)")
        .bind(schema)
        .fetch_one(executor)
        .await
        .map_err(AwaError::from)
}

/// How many times [`flip_ring_authority`] re-runs the flip after losing a
/// deadlock race. Matches the migration runner's bound for the same class of
/// transient loss at an atomic transaction boundary.
const FLIP_DEADLOCK_RETRIES: u32 = 5;

/// Flip a schema's ring-cursor authority `columns -> ledger` (one-way,
/// idempotent). Refuses unless `force` when a fresh-heartbeat runtime is not
/// known to be flip-aware. Returns the resulting authority (`"ledger"`).
///
/// The flip runs while the current fleet keeps claiming, so its
/// `claim_ring_slots` writes can lose a PostgreSQL deadlock race
/// (SQLSTATE `40P01`) against a concurrent `claim_ready_runtime` call. The
/// server-side function is a single atomic transaction, so a detected
/// deadlock rolls it back whole and re-running re-evaluates the refusal gate
/// from scratch. Retry that one error bounded with backoff — the same policy
/// `migrations::run` applies at its own atomic boundary — so the operator's
/// one-time cutover (and the maintenance auto-flip) doesn't surface a raw
/// deadlock for a designed, recoverable loss. Refusals and every other error
/// still return immediately.
pub async fn flip_ring_authority(
    pool: &PgPool,
    schema: &str,
    force: bool,
) -> Result<String, AwaError> {
    let mut retry = 0;
    loop {
        match sqlx::query_scalar::<_, String>("SELECT awa.flip_ring_authority($1, $2)")
            .bind(schema)
            .bind(force)
            .fetch_one(pool)
            .await
        {
            Ok(authority) => return Ok(authority),
            Err(sqlx::Error::Database(database))
                if database.code().as_deref() == Some("40P01") && retry < FLIP_DEADLOCK_RETRIES =>
            {
                retry += 1;
                let delay = std::time::Duration::from_millis(50 * (1 << (retry - 1)));
                tracing::warn!(
                    retry,
                    max_retries = FLIP_DEADLOCK_RETRIES,
                    delay_ms = delay.as_millis(),
                    schema,
                    "ring-authority flip lost a deadlock race to live traffic; retrying"
                );
                tokio::time::sleep(delay).await;
            }
            Err(error) => return Err(AwaError::from(error)),
        }
    }
}

fn queue_storage_schema_from_status(status: &StorageStatus) -> Option<String> {
    let queue_storage_involved = status.prepared_engine.as_deref() == Some("queue_storage")
        || status.active_engine == "queue_storage";
    if !queue_storage_involved {
        return None;
    }
    Some(
        status
            .details
            .get("schema")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("awa")
            .to_string(),
    )
}

/// Returns true only when every queue-storage substrate object the
/// runtime depends on is present. Workers and producers should treat
/// `false` as "schema not installed yet" and either wait or trigger
/// `QueueStorage::prepare_schema`.
///
/// The required objects (tables, the job-id sequence, the claim
/// function and its exact signature) originate from the v023 SQL helper,
/// called either by `awa migrate` for the default schema or by
/// [`QueueStorage::prepare_schema`](crate::QueueStorage::prepare_schema)
/// for custom schemas. If you change a required substrate object or the
/// `claim_ready_runtime` signature there, update this check at the same
/// time.
pub async fn queue_storage_schema_ready<'e, E>(executor: E, schema: &str) -> Result<bool, AwaError>
where
    E: PgExecutor<'e>,
{
    // Catalog rows, not name lookups: a name lookup can lag a commit the snapshot already sees.
    sqlx::query_scalar::<_, bool>(
        r#"
        SELECT
            (
                SELECT count(c.oid) = cardinality(required.names)
                FROM (SELECT ARRAY[
                'job_id_seq',
                'lease_claim_receipt_id_seq',
                'lease_claim_batch_id_seq',
                'queue_ring_state',
                'queue_ring_rotations',
                'lease_ring_rotations',
                'claim_ring_rotations',
                'queue_terminal_rollup_deltas',
                'ready_entries',
                'ready_claim_attempt_batches',
                'ready_tombstones',
                'ready_segments',
                'done_entries',
                'receipt_completion_batches',
                'receipt_completion_tombstones',
                'queue_terminal_count_deltas',
                'leases',
                'deferred_jobs',
                'lease_claims',
                'lease_claim_batches',
                'lease_claim_closures',
                'lease_claim_closure_batches'
                ]::name[] AS names) AS required
                LEFT JOIN pg_catalog.pg_namespace AS n
                  ON n.nspname = $1
                LEFT JOIN pg_catalog.pg_class AS c
                  ON c.relnamespace = n.oid
                 AND c.relname = ANY(required.names)
                GROUP BY required.names
            )
            AND EXISTS (
                SELECT 1
                FROM information_schema.columns
                WHERE table_schema = $1
                  AND table_name = 'lease_claim_closure_batches'
                  AND column_name = 'receipt_ranges'
            )
            AND (
                SELECT count(*) = 3
                FROM information_schema.columns
                WHERE table_schema = $1
                  AND table_name = 'queue_claim_heads'
                  AND column_name = ANY(ARRAY[
                      'ready_segment_slot',
                      'ready_segment_generation',
                      'ready_segment_next_lane_seq'
                  ])
            )
            AND EXISTS (
                SELECT 1
                FROM pg_catalog.pg_proc AS p
                JOIN pg_catalog.pg_namespace AS n
                  ON n.oid = p.pronamespace
                WHERE n.nspname = $1
                  AND p.proname = 'claim_ready_runtime'
                  AND p.pronargs = 4
                  AND p.proargtypes[0] = 'text'::regtype
                  AND p.proargtypes[1] = 'bigint'::regtype
                  AND p.proargtypes[2] = 'double precision'::regtype
                  AND p.proargtypes[3] = 'double precision'::regtype
                  AND (
                      SELECT count(*)
                      FROM unnest(p.proargnames, p.proargmodes) AS arg(name, mode)
                      WHERE arg.mode IN ('o', 'b', 't')
                        AND arg.name IN ('receipt_id', 'claim_batch_id', 'claim_batch_index')
                  ) = 3
            )
        "#,
    )
    .bind(schema)
    .fetch_one(executor)
    .await
    .map_err(AwaError::from)
}

async fn canonical_live_backlog(pool: &PgPool) -> Result<i64, AwaError> {
    sqlx::query_scalar::<_, i64>(
        r#"
        SELECT
            COALESCE((
                SELECT count(*)::bigint
                FROM awa.jobs_hot
                WHERE state NOT IN ('completed', 'failed', 'cancelled')
            ), 0)
            +
            COALESCE((
                SELECT count(*)::bigint
                FROM awa.scheduled_jobs
            ), 0)
        "#,
    )
    .fetch_one(pool)
    .await
    .map_err(AwaError::from)
}

pub async fn status_report(pool: &PgPool) -> Result<StorageStatusReport, AwaError> {
    let status = status(pool).await?;
    let canonical_live_backlog = canonical_live_backlog(pool).await?;
    let prepared_queue_storage_schema = queue_storage_schema_from_status(&status);
    let prepared_schema_ready = match prepared_queue_storage_schema.as_deref() {
        Some(schema) => queue_storage_schema_ready(pool, schema).await?,
        None => false,
    };

    let (instances, _) =
        admin::runtime_instances(pool, Some(admin::STALE_INSTANCES_LISTED)).await?;
    let mut live_runtime_capability_counts = BTreeMap::new();
    let mut live_queue_storage_targets = 0usize;
    for instance in instances.into_iter().filter(|instance| !instance.stale) {
        *live_runtime_capability_counts
            .entry(instance.storage_capability.as_str().to_string())
            .or_insert(0) += 1;
        if instance.transition_role == admin::TransitionRole::QueueStorageTarget
            && instance.storage_capability == admin::StorageCapability::QueueStorage
        {
            live_queue_storage_targets += 1;
        }
    }

    let live_canonical = *live_runtime_capability_counts
        .get("canonical")
        .unwrap_or(&0);
    let mut enter_mixed_transition_blockers = Vec::new();
    if status.state != "prepared" {
        enter_mixed_transition_blockers
            .push(format!("state is '{}' (expected 'prepared')", status.state));
    }
    if status.prepared_engine.as_deref() != Some("queue_storage") {
        enter_mixed_transition_blockers.push(format!(
            "prepared_engine is {:?} (expected Some(\"queue_storage\"))",
            status.prepared_engine
        ));
    }
    if prepared_queue_storage_schema.is_some() && !prepared_schema_ready {
        enter_mixed_transition_blockers
            .push("prepared queue-storage schema is missing required tables".to_string());
    }
    if live_canonical > 0 {
        enter_mixed_transition_blockers.push(format!(
            "{live_canonical} canonical-only runtime(s) are still live"
        ));
    }
    if live_queue_storage_targets == 0 {
        enter_mixed_transition_blockers.push(
            "no live runtimes with transition_role=queue_storage_target are reporting; \
             auto-role runtimes downgrade to drain-only after the routing flip"
                .to_string(),
        );
    }

    let mut finalize_blockers = Vec::new();
    if status.state != "mixed_transition" {
        finalize_blockers.push(format!(
            "state is '{}' (expected 'mixed_transition')",
            status.state
        ));
    }
    if status.prepared_engine.as_deref() != Some("queue_storage") {
        finalize_blockers.push(format!(
            "prepared_engine is {:?} (expected Some(\"queue_storage\"))",
            status.prepared_engine
        ));
    }
    if canonical_live_backlog > 0 {
        finalize_blockers.push(format!(
            "canonical live backlog is {canonical_live_backlog}"
        ));
    }
    if live_canonical > 0 {
        finalize_blockers.push(format!(
            "{live_canonical} canonical-only runtime(s) are still live"
        ));
    }

    Ok(StorageStatusReport {
        status,
        canonical_live_backlog,
        prepared_queue_storage_schema,
        prepared_schema_ready,
        live_runtime_capability_counts,
        can_enter_mixed_transition: enter_mixed_transition_blockers.is_empty(),
        enter_mixed_transition_blockers,
        can_finalize: finalize_blockers.is_empty(),
        finalize_blockers,
        history: None,
    })
}

/// A lane sequence that is not owned by its schema's owner or lacks a grant
/// that the head table it backs implies. Statements are returned ready to run:
/// `missing_grants` as the sequence owner, `reassign_sql` as a role that holds
/// the owner's privileges and can `SET ROLE` to `expected_owner`.
#[derive(Debug, Clone, Serialize, Deserialize, FromRow, PartialEq, Eq)]
pub struct LaneSequenceProblem {
    pub schema: String,
    pub sequence_name: String,
    pub owner: String,
    pub expected_owner: String,
    pub missing_grants: Vec<String>,
    pub reassign_sql: Option<String>,
    /// Login roles, superusers aside, that can run every statement above.
    /// Empty when no such role exists yet.
    pub repair_roles: Vec<String>,
}

/// What a repair did to one lane sequence.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq, Hash)]
#[serde(rename_all = "snake_case")]
pub enum LaneSequenceOutcome {
    /// Owned by the schema owner with every runtime grant.
    Repaired,
    /// Grants complete, but the role could not reassign the sequence.
    OwnerUnchanged,
    /// The role could neither reassign the sequence nor add its grants.
    Unrepaired,
    /// An open transaction held the sequence's lock past the repair's lock
    /// timeout, so nothing changed. Rerun the repair.
    Busy,
}

impl TryFrom<String> for LaneSequenceOutcome {
    type Error = String;

    fn try_from(outcome: String) -> Result<Self, Self::Error> {
        match outcome.as_str() {
            "repaired" => Ok(Self::Repaired),
            "owner_unchanged" => Ok(Self::OwnerUnchanged),
            "unrepaired" => Ok(Self::Unrepaired),
            "busy" => Ok(Self::Busy),
            _ => Err(format!("unknown lane sequence repair outcome {outcome:?}")),
        }
    }
}

/// What [`repair_lane_sequences`] did to one lane sequence that had a problem,
/// with what is still wrong afterwards.
#[derive(Debug, Clone, Serialize, Deserialize, FromRow, PartialEq, Eq)]
pub struct LaneSequenceRepair {
    pub schema: String,
    pub sequence_name: String,
    /// Owner after the repair.
    pub owner: String,
    pub expected_owner: String,
    #[sqlx(try_from = "String")]
    pub outcome: LaneSequenceOutcome,
    pub missing_grants: Vec<String>,
    pub reassign_sql: Option<String>,
    /// Login roles, superusers aside, that can finish the repair.
    pub repair_roles: Vec<String>,
}

/// Lane sequences in `schema` that need repair. Read-only; any role may run it.
pub async fn lane_sequence_problems<'e, E>(
    executor: E,
    schema: &str,
) -> Result<Vec<LaneSequenceProblem>, AwaError>
where
    E: PgExecutor<'e>,
{
    Ok(sqlx::query_as(
        "SELECT $1::text AS schema, sequence_name, owner, expected_owner, missing_grants, \
                reassign_sql, repair_roles \
         FROM awa.lane_sequence_problems($1)",
    )
    .bind(schema)
    .fetch_all(executor)
    .await?)
}

/// Give each lane sequence in `schema` to the schema owner and add its missing
/// grants, as far as the connection's roles are allowed to. A sequence that
/// cannot be repaired is returned with the statements still to run and the
/// roles that can run them, never an error.
///
/// Each sequence is repaired by its own statement, outside any transaction
/// the caller holds, so a reassignment's ACCESS EXCLUSIVE lock is released
/// before the next sequence and waits at most the repair function's lock
/// timeout. A sequence locked for longer by an open enqueue or claim comes
/// back [`LaneSequenceOutcome::Busy`].
///
/// Reassigning needs the current owner's privileges. A migration role that
/// connects as itself and sets its role to the schema owner (`role` in the
/// connection options) loses its own privileges while acting as the owner,
/// so a sequence the current role cannot repair is retried once as the login
/// role.
pub async fn repair_lane_sequences(
    conn: &mut PgConnection,
    schema: &str,
) -> Result<Vec<LaneSequenceRepair>, AwaError> {
    let (current_role, login_role): (String, String) =
        sqlx::query_as("SELECT current_user::text, session_user::text")
            .fetch_one(&mut *conn)
            .await?;
    let problems = lane_sequence_problems(&mut *conn, schema).await?;
    let mut repairs = Vec::with_capacity(problems.len());
    for problem in problems {
        let mut repair: Option<LaneSequenceRepair> = sqlx::query_as(REPAIR_LANE_SEQUENCE_SQL)
            .bind(schema)
            .bind(&problem.sequence_name)
            .fetch_optional(&mut *conn)
            .await?;
        let role_was_the_obstacle = matches!(
            repair.as_ref().map(|repair| repair.outcome),
            Some(LaneSequenceOutcome::OwnerUnchanged | LaneSequenceOutcome::Unrepaired)
        );
        if role_was_the_obstacle && login_role != current_role {
            if let Some(retried) =
                repair_lane_sequence_as_login_role(conn, schema, &problem.sequence_name).await?
            {
                repair = retried;
            }
        }
        repairs.extend(repair);
    }
    Ok(repairs)
}

const REPAIR_LANE_SEQUENCE_SQL: &str =
    "SELECT $1::text AS schema, sequence_name, owner, expected_owner, outcome, missing_grants, \
            reassign_sql, repair_roles \
     FROM awa.repair_lane_sequence($1, $2)";

/// Repair one sequence with the login role as the current role, for this
/// transaction only. `None` when the login role may not run the repair.
async fn repair_lane_sequence_as_login_role(
    conn: &mut PgConnection,
    schema: &str,
    sequence_name: &str,
) -> Result<Option<Option<LaneSequenceRepair>>, AwaError> {
    let mut transaction = conn.begin().await?;
    sqlx::query("SET LOCAL ROLE NONE")
        .execute(&mut *transaction)
        .await?;
    let repair = sqlx::query_as(REPAIR_LANE_SEQUENCE_SQL)
        .bind(schema)
        .bind(sequence_name)
        .fetch_optional(&mut *transaction)
        .await;
    match repair {
        Ok(repair) => {
            transaction.commit().await?;
            Ok(Some(repair))
        }
        Err(sqlx::Error::Database(error)) if error.code().as_deref() == Some("42501") => {
            transaction.rollback().await?;
            Ok(None)
        }
        Err(error) => Err(error.into()),
    }
}

/// [`repair_lane_sequences`] for every queue-storage schema with a lane
/// sequence that needs repair.
pub async fn repair_lane_sequences_in_every_schema(
    conn: &mut PgConnection,
) -> Result<Vec<LaneSequenceRepair>, AwaError> {
    let mut repairs = Vec::new();
    for (schema, _) in lane_sequence_problem_counts(&mut *conn).await? {
        repairs.extend(repair_lane_sequences(conn, &schema).await?);
    }
    Ok(repairs)
}

/// One line per group of lane sequences that still need repair, saying what
/// to do next. `busy` marks sequences a repair found locked.
pub fn lane_sequence_next_steps<'a>(
    leftovers: impl IntoIterator<Item = (&'a LaneSequenceProblem, bool)>,
) -> Vec<String> {
    let mut groups: BTreeMap<(String, bool, String, String, Vec<String>), usize> = BTreeMap::new();
    for (problem, busy) in leftovers {
        *groups
            .entry((
                problem.schema.clone(),
                busy,
                problem.owner.clone(),
                problem.expected_owner.clone(),
                problem.repair_roles.clone(),
            ))
            .or_default() += 1;
    }
    groups
        .into_iter()
        .map(
            |((schema, busy, owner, expected_owner, repair_roles), count)| {
                let rerun = format!("awa storage lane-sequences --schema {schema} --repair");
                if busy {
                    format!(
                    "{count} lane sequence(s) in schema {schema} owned by {owner} are busy: an \
                     open transaction held the lock, so nothing changed. Rerun `{rerun}`."
                )
                } else if repair_roles.is_empty() {
                    format!(
                        "{count} lane sequence(s) in schema {schema} owned by {owner} still need \
                     repair, and no login role can both act as {owner} and SET ROLE to \
                     {expected_owner}. Grant {owner} to the migration role, then rerun `{rerun}` \
                     connected as the migration role, or run the statements from \
                     `awa storage lane-sequences --schema {schema}` as {owner}."
                    )
                } else {
                    format!(
                        "{count} lane sequence(s) in schema {schema} owned by {owner} still need \
                     repair. Rerun `{rerun}` connected as one of: {}.",
                        repair_roles.join(", ")
                    )
                }
            },
        )
        .collect()
}

impl LaneSequenceRepair {
    /// The problem left after this repair, or `None` when it was repaired.
    pub fn remaining_problem(&self) -> Option<LaneSequenceProblem> {
        (self.outcome != LaneSequenceOutcome::Repaired).then(|| LaneSequenceProblem {
            schema: self.schema.clone(),
            sequence_name: self.sequence_name.clone(),
            owner: self.owner.clone(),
            expected_owner: self.expected_owner.clone(),
            missing_grants: self.missing_grants.clone(),
            reassign_sql: self.reassign_sql.clone(),
            repair_roles: self.repair_roles.clone(),
        })
    }
}

/// [`lane_sequence_next_steps`] for the sequences a repair left behind.
pub fn lane_sequence_repair_next_steps(repairs: &[LaneSequenceRepair]) -> Vec<String> {
    let leftovers: Vec<(LaneSequenceProblem, bool)> = repairs
        .iter()
        .filter_map(|repair| {
            repair
                .remaining_problem()
                .map(|problem| (problem, repair.outcome == LaneSequenceOutcome::Busy))
        })
        .collect();
    lane_sequence_next_steps(leftovers.iter().map(|(problem, busy)| (problem, *busy)))
}

/// How many lane sequences need repair in each queue-storage schema that has
/// any. Read-only.
pub async fn lane_sequence_problem_counts<'e, E>(
    executor: E,
) -> Result<Vec<(String, i64)>, AwaError>
where
    E: PgExecutor<'e>,
{
    Ok(sqlx::query_as(
        "SELECT discovered.schema_name, count(*) \
         FROM awa.queue_storage_schemas() AS discovered \
         CROSS JOIN LATERAL awa.lane_sequence_problems(discovered.schema_name) AS problem \
         GROUP BY discovered.schema_name \
         ORDER BY discovered.schema_name",
    )
    .fetch_all(executor)
    .await?)
}
