//! Parking of long-running attempts (ADR-058).
//!
//! An open attempt holds the ring slots of its ready row, its claim and its
//! lease until it ends. Parking gives it a lease outside the lease ring, moves
//! its ready row to the active parked slot and closes its claim, so that none
//! of the three rings waits for it.

use super::parking::PARKED_QUEUE_SLOTS;
use super::*;
use std::collections::BTreeSet;

/// The partition of `leases` that holds parked attempts. It is not part of the
/// lease ring and is never truncated.
pub const PARKED_LEASE_SLOT: i32 = 1000;

/// Attempts parked per transaction. Bounds how long completions and callbacks
/// of attempts that have a lease wait for the move.
pub const PARK_ATTEMPT_BATCH: usize = 200;

/// The outcome of the claim closure a parked attempt leaves behind.
const PARKED_CLAIM_OUTCOME: &str = "parked";

/// A ready lane's queue, priority and enqueue shard.
type LaneKey = (String, i16, i16);

/// What one [`QueueStorage::park_attempts`] call did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum AttemptParkOutcome {
    /// Parked this many attempts. With `more`, others may be waiting.
    Parked { attempts: usize, more: bool },
    /// No attempt is old enough and still in a ring.
    Nothing,
    /// Another transaction holds the ring, the leases or every attempt found,
    /// the claim cursors had not passed the attempts yet, or a live runtime
    /// could not find a moved attempt. Try again.
    Blocked,
}

/// An attempt that may move once the claim cursor of its lane has `passed` it.
struct MovableAttempt {
    attempt: (i64, i64),
    lane: LaneKey,
    passed: bool,
    /// It had no lease before the move began.
    unleased: bool,
}

/// A claim without a lease, as [`unsettled_receipt_claims_sql_in_slot`] finds
/// it.
#[derive(sqlx::FromRow)]
struct LongClaim {
    job_id: i64,
    run_lease: i64,
    claimed_at: DateTime<Utc>,
    ready_slot: i32,
}

/// Compiling the plans of these reads can take far longer than running them.
async fn begin_drain(pool: &PgPool) -> Result<sqlx::Transaction<'static, Postgres>, AwaError> {
    pool.begin_with(DRAIN_TRANSACTION_BEGIN)
        .await
        .map_err(map_sqlx_error)
}

impl QueueStorage {
    /// Move up to [`PARK_ATTEMPT_BATCH`] attempts that started at least
    /// `min_age` ago out of the queue, claim and lease rings.
    pub async fn park_attempts(
        &self,
        pool: &PgPool,
        min_age: Duration,
    ) -> Result<AttemptParkOutcome, AwaError> {
        let attempts = self
            .long_attempts_in_rings(pool, min_age, PARK_ATTEMPT_BATCH)
            .await?;
        self.park_attempts_found(pool, &attempts).await
    }

    /// The `job_id` and `run_lease` of attempts that started at least `min_age`
    /// ago and are still in a ring, oldest first and at most `limit` of them.
    /// Empty while parking is off.
    #[tracing::instrument(skip(self, pool), name = "queue_storage.long_attempts_in_rings")]
    pub async fn long_attempts_in_rings(
        &self,
        pool: &PgPool,
        min_age: Duration,
        limit: usize,
    ) -> Result<Vec<(i64, i64)>, AwaError> {
        match self.parked_slots(pool).await? {
            Some(parked) if parked.enabled && self.lease_claim_receipts() => {
                self.attempts_in_rings(pool, min_age, limit).await
            }
            _ => Ok(Vec::new()),
        }
    }

    /// Move the given attempts, at most [`PARK_ATTEMPT_BATCH`], out of the
    /// queue, claim and lease rings in one transaction.
    ///
    /// The attempts go on running: they keep their `run_lease`, heartbeat,
    /// deadline and callback, and end through the same calls. An attempt whose
    /// lock a completion, heartbeat or rescue holds is left for a later call.
    /// So is one its lane's claim cursor has not passed; the call moves the
    /// cursor. One that has ended since it was found is ignored.
    #[tracing::instrument(skip_all, name = "queue_storage.park_attempts")]
    pub async fn park_attempts_found(
        &self,
        pool: &PgPool,
        attempts: &[(i64, i64)],
    ) -> Result<AttemptParkOutcome, AwaError> {
        self.park_attempts_batch(pool, attempts, true).await
    }

    /// Move the attempts whose ready row is in the standby parked slot to the
    /// active one.
    pub(super) async fn park_standby_attempts(
        &self,
        pool: &PgPool,
        standby: i32,
    ) -> Result<AttemptParkOutcome, AwaError> {
        let schema = self.schema();
        let attempts: Vec<(i64, i64)> = sqlx::query_as(audited_sql(format!(
            "SELECT job_id, run_lease FROM {schema}.leases WHERE ready_slot = $1 \
             ORDER BY job_id LIMIT $2"
        )))
        .bind(standby)
        .bind(PARK_ATTEMPT_BATCH as i64)
        .fetch_all(pool)
        .await
        .map_err(map_sqlx_error)?;
        self.park_attempts_batch(pool, &attempts, false).await
    }

    /// Reads one claim slot or one queue slot at a time, each in its own
    /// transaction. The search runs while a ring is full, so locks held on the
    /// partitions of the other slots would keep prune from freeing them.
    async fn attempts_in_rings(
        &self,
        pool: &PgPool,
        min_age: Duration,
        limit: usize,
    ) -> Result<Vec<(i64, i64)>, AwaError> {
        let schema = self.schema();
        let mut attempts = BTreeMap::new();
        for slot in 0..self.claim_slot_count() {
            for claim in self.long_claims_in_slot(pool, slot, min_age, limit).await? {
                attempts.insert((claim.job_id, claim.run_lease), claim.claimed_at);
            }
        }
        // Leases come last, so an attempt that gets its lease meanwhile is
        // found twice rather than missed.
        let mut tx = begin_drain(pool).await?;
        let leased: Vec<(i64, i64, DateTime<Utc>)> = sqlx::query_as(audited_sql(format!(
            r#"
            SELECT job_id, run_lease, attempted_at FROM {schema}.leases
            WHERE lease_slot <> {PARKED_LEASE_SLOT}
              AND attempted_at < clock_timestamp() - make_interval(secs => $1)
            ORDER BY attempted_at, job_id
            LIMIT $2
            "#
        )))
        .persistent(false)
        .bind(min_age.as_secs_f64())
        .bind(limit as i64)
        .fetch_all(tx.as_mut())
        .await
        .map_err(map_sqlx_error)?;
        tx.commit().await.map_err(map_sqlx_error)?;
        for (job_id, run_lease, attempted_at) in leased {
            attempts.insert((job_id, run_lease), attempted_at);
        }
        let mut attempts: Vec<_> = attempts.into_iter().collect();
        attempts.sort_by_key(|&((job_id, _), started_at)| (started_at, job_id));
        attempts.truncate(limit);
        Ok(attempts.into_iter().map(|(attempt, _)| attempt).collect())
    }

    /// The oldest claims of one claim slot that are at least `min_age` old and
    /// still run without a lease, at most `limit` of them.
    async fn long_claims_in_slot(
        &self,
        pool: &PgPool,
        slot: usize,
        min_age: Duration,
        limit: usize,
    ) -> Result<Vec<LongClaim>, AwaError> {
        let search = unsettled_receipt_claims_sql_in_slot(self.schema(), slot);
        let mut open: Vec<LongClaim> = Vec::new();
        let mut after: Option<(DateTime<Utc>, i64)> = None;
        loop {
            let mut tx = begin_drain(pool).await?;
            let page: Vec<LongClaim> = sqlx::query_as(audited_sql(format!(
                r#"
                SELECT job_id, run_lease, claimed_at, ready_slot FROM ({search}) AS claims
                WHERE claimed_at < clock_timestamp() - make_interval(secs => $1)
                  AND ($3::timestamptz IS NULL OR (claimed_at, job_id) > ($3, $4))
                ORDER BY claimed_at, job_id
                LIMIT $2
                "#
            )))
            .persistent(false)
            .bind(min_age.as_secs_f64())
            .bind(limit as i64)
            .bind(after.map(|(claimed_at, _)| claimed_at))
            .bind(after.map(|(_, job_id)| job_id))
            .fetch_all(tx.as_mut())
            .await
            .map_err(map_sqlx_error)?;
            tx.commit().await.map_err(map_sqlx_error)?;
            after = page.last().map(|claim| (claim.claimed_at, claim.job_id));
            let last_page = page.len() < limit;
            open.extend(self.without_done_claims(pool, page).await?);
            // Claims that a terminal row settles must not hide newer ones.
            if last_page || open.len() >= limit {
                open.sort_by_key(|claim| (claim.claimed_at, claim.job_id));
                open.truncate(limit);
                return Ok(open);
            }
        }
    }

    /// `claims` without those whose attempt has a terminal row.
    async fn without_done_claims(
        &self,
        pool: &PgPool,
        claims: Vec<LongClaim>,
    ) -> Result<Vec<LongClaim>, AwaError> {
        let mut by_slot: BTreeMap<i32, Vec<LongClaim>> = BTreeMap::new();
        for claim in claims {
            by_slot.entry(claim.ready_slot).or_default().push(claim);
        }
        let mut open = Vec::new();
        let mut moved = Vec::new();
        for (ready_slot, claims) in by_slot {
            let slot = ring_slot_number(ready_slot, "queue")?;
            for (claim, done, ready) in self.settle_long_claims(pool, Some(slot), claims).await? {
                match (done, ready) {
                    (true, _) => {}
                    (false, true) => open.push(claim),
                    (false, false) => moved.push(claim),
                }
            }
        }
        if !moved.is_empty() {
            let settled = self.settle_long_claims(pool, None, moved).await?;
            open.extend(
                settled
                    .into_iter()
                    .filter(|(_, done, _)| !done)
                    .map(|(claim, ..)| claim),
            );
        }
        Ok(open)
    }

    /// Each claim with whether [`claim_settlement_sql`] finds a terminal row
    /// for it, and a ready row.
    async fn settle_long_claims(
        &self,
        pool: &PgPool,
        slot: Option<usize>,
        claims: Vec<LongClaim>,
    ) -> Result<Vec<(LongClaim, bool, bool)>, AwaError> {
        let job_ids: Vec<i64> = claims.iter().map(|claim| claim.job_id).collect();
        let run_leases: Vec<i64> = claims.iter().map(|claim| claim.run_lease).collect();
        let mut tx = begin_drain(pool).await?;
        let settled: HashMap<i64, (bool, bool)> = sqlx::query_as::<_, (i64, bool, Option<String>)>(
            audited_sql(claim_settlement_sql(self.schema(), slot)),
        )
        .persistent(false)
        .bind(&job_ids)
        .bind(&run_leases)
        .fetch_all(tx.as_mut())
        .await
        .map_err(map_sqlx_error)?
        .into_iter()
        .map(|(ord, done, kind)| (ord, (done, kind.is_some())))
        .collect();
        tx.commit().await.map_err(map_sqlx_error)?;
        Ok((1..)
            .zip(claims)
            .map(|(ord, claim)| {
                let (done, ready) = settled.get(&ord).copied().unwrap_or_default();
                (claim, done, ready)
            })
            .collect())
    }

    async fn park_attempts_batch(
        &self,
        pool: &PgPool,
        attempts: &[(i64, i64)],
        from_ring: bool,
    ) -> Result<AttemptParkOutcome, AwaError> {
        if attempts.is_empty() {
            return Ok(AttemptParkOutcome::Nothing);
        }
        let mut tx = pool
            .begin_with(DRAIN_TRANSACTION_BEGIN)
            .await
            .map_err(map_sqlx_error)?;
        let moved = self.park_attempts_tx(&mut tx, attempts, from_ring).await;
        let (outcome, lagging) =
            settle_prune_tx(tx, moved, (AttemptParkOutcome::Blocked, BTreeSet::new())).await?;
        // Nobody may claim from these lanes for long, and their cursors move
        // at the next claim otherwise.
        let lagging: Vec<LaneKey> = lagging.into_iter().collect();
        self.advance_spent_lane_heads(pool, &lagging, SpentClaimAdvanceLimit::WindowsPerLane(1))
            .await?;
        Ok(outcome)
    }

    /// Also returns the lanes whose claim cursor has not passed an attempt.
    async fn park_attempts_tx(
        &self,
        tx: &mut sqlx::Transaction<'_, Postgres>,
        attempts: &[(i64, i64)],
        from_ring: bool,
    ) -> Result<(AttemptParkOutcome, BTreeSet<LaneKey>), AwaError> {
        let mut lagging = BTreeSet::new();
        set_lock_timeout_tx(tx, CLAIM_CURSOR_ADVANCE_LOCK_TIMEOUT).await?;
        // Keeps prune out of the slots the ready rows leave and enter.
        let (_, acquired) = self
            .acquire_ring_serializer_tx(tx, RingFamily::Queue)
            .await?;
        if !acquired {
            return Ok((AttemptParkOutcome::Blocked, lagging));
        }
        let parked = match self.lock_parked_slots_tx(tx).await? {
            Some(parked) if parked.enabled || !from_ring => parked,
            _ => return Ok((AttemptParkOutcome::Nothing, lagging)),
        };
        // A binary that looks for an attempt in the slot it was claimed from
        // may have joined since parking was enabled.
        let unable: bool = sqlx::query_scalar("SELECT awa.live_runtime_lacks_ring_parking($1)")
            .bind(env!("CARGO_PKG_VERSION"))
            .fetch_one(tx.as_mut())
            .await
            .map_err(map_sqlx_error)?;
        if unable {
            tracing::debug!("Attempts stay in the rings while an older runtime is live");
            return Ok((AttemptParkOutcome::Blocked, lagging));
        }
        let locked = self.try_lock_receipt_attempt_keys_tx(tx, attempts).await?;
        let (leased, unleased) = self.lock_leases_to_move_tx(tx, locked).await?;
        if leased.is_empty() && unleased.is_empty() {
            return Ok((AttemptParkOutcome::Blocked, lagging));
        }
        // A lease made here must not outlive a refused move: the search looks
        // for neither parked leases nor the claim of an attempt with a lease.
        let mut savepoint = tx.begin().await.map_err(map_sqlx_error)?;
        self.ensure_running_leases_from_receipts_tx(&mut savepoint, &unleased, LeaseTarget::Parked)
            .await?;
        let mut candidates = self
            .movable_attempts_tx(&mut savepoint, &leased, &unleased, parked.active_slot)
            .await?;
        for candidate in &candidates {
            if !candidate.passed {
                lagging.insert(candidate.lane.clone());
            }
        }
        candidates.retain(|candidate| candidate.passed);
        let made: Vec<_> = candidates
            .iter()
            .filter(|candidate| candidate.unleased)
            .map(|candidate| candidate.attempt)
            .collect();
        if made.len() == unleased.len() {
            savepoint.commit().await.map_err(map_sqlx_error)?;
        } else {
            savepoint.rollback().await.map_err(map_sqlx_error)?;
            self.ensure_running_leases_from_receipts_tx(tx, &made, LeaseTarget::Parked)
                .await?;
        }
        if candidates.is_empty() {
            let outcome = if lagging.is_empty() {
                AttemptParkOutcome::Nothing
            } else {
                AttemptParkOutcome::Blocked
            };
            return Ok((outcome, lagging));
        }
        let (movable, priorities): (Vec<_>, Vec<_>) = candidates
            .iter()
            .map(|candidate| (candidate.attempt, candidate.lane.1))
            .unzip();
        self.move_attempts_tx(tx, &movable, &priorities, parked.active_slot)
            .await?;
        self.close_receipt_pairs_tx(tx, &movable, PARKED_CLAIM_OUTCOME)
            .await?;
        let outcome = AttemptParkOutcome::Parked {
            attempts: movable.len(),
            more: movable.len() < attempts.len() || attempts.len() == PARK_ATTEMPT_BATCH,
        };
        Ok((outcome, lagging))
    }

    /// The attempts that are not parked yet, given the ones that had a lease
    /// before this transaction and the ones it made a parked lease for. One
    /// claimed from the active parked slot has its ready row in place already,
    /// but its claim is still open.
    ///
    /// The attempt's own body is the one that is not tombstoned: a change of
    /// priority leaves a tombstoned one, which may be at the same position
    /// of its lane. A lease does not name its lane, because an aged claim
    /// records the priority it was claimed at.
    ///
    /// The evidence that a body was claimed stays behind, so a claim must
    /// not look at its position again. Cursors only move forward, and only
    /// under the claim head's lock, which a claim holds from before it reads
    /// the cursor. A claim that starts later reads one past the body.
    async fn movable_attempts_tx(
        &self,
        tx: &mut sqlx::Transaction<'_, Postgres>,
        leased: &[(i64, i64)],
        unleased: &[(i64, i64)],
        active_slot: i32,
    ) -> Result<Vec<MovableAttempt>, AwaError> {
        let schema = self.schema();
        let (job_ids, run_leases): (Vec<i64>, Vec<i64>) =
            leased.iter().chain(unleased).copied().unzip();
        let had_none: Vec<bool> = std::iter::repeat_n(false, leased.len())
            .chain(std::iter::repeat_n(true, unleased.len()))
            .collect();
        let rows: Vec<(i64, i64, String, i16, i16, bool, bool)> =
            sqlx::query_as(audited_sql(format!(
                r#"
            SELECT lease.job_id, lease.run_lease, ready.queue, ready.priority,
                   ready.enqueue_shard,
                   ready.lane_seq < {schema}.sequence_next_value(claims.seq_name),
                   input.unleased
            FROM unnest($1::bigint[], $2::bigint[], $4::boolean[])
                AS input(job_id, run_lease, unleased)
            JOIN {schema}.leases AS lease
              ON lease.job_id = input.job_id AND lease.run_lease = input.run_lease
            JOIN {schema}.ready_entries AS ready
              ON ready.ready_slot = lease.ready_slot
             AND ready.ready_generation = lease.ready_generation
             AND ready.queue = lease.queue
             AND ready.enqueue_shard = lease.enqueue_shard
             AND ready.lane_seq = lease.lane_seq
             AND ready.job_id = lease.job_id
             AND ready.run_lease + 1 = lease.run_lease
            JOIN {schema}.queue_claim_heads AS claims
              ON claims.queue = ready.queue
             AND claims.priority = ready.priority
             AND claims.enqueue_shard = ready.enqueue_shard
            WHERE (input.unleased
                   OR lease.lease_slot <> {PARKED_LEASE_SLOT}
                   OR lease.ready_slot <> $3)
              AND NOT EXISTS (
                  SELECT 1 FROM {schema}.ready_tombstones AS tomb
                  WHERE tomb.ready_slot = ready.ready_slot
                    AND tomb.ready_generation = ready.ready_generation
                    AND tomb.queue = ready.queue
                    AND tomb.priority = ready.priority
                    AND tomb.enqueue_shard = ready.enqueue_shard
                    AND tomb.lane_seq = ready.lane_seq
              )
            "#
            )))
            .persistent(false)
            .bind(&job_ids)
            .bind(&run_leases)
            .bind(active_slot)
            .bind(&had_none)
            .fetch_all(tx.as_mut())
            .await
            .map_err(map_sqlx_error)?;
        Ok(rows
            .into_iter()
            .map(
                |(job_id, run_lease, queue, priority, shard, passed, unleased)| MovableAttempt {
                    attempt: (job_id, run_lease),
                    lane: (queue, priority, shard),
                    passed,
                    unleased,
                },
            )
            .collect())
    }

    /// Keep every call that ends one of `attempts`, whose locks the caller
    /// holds, away from its lease until this transaction commits. Returns the
    /// attempts for which that worked, those with a lease apart from those
    /// without.
    ///
    /// Most have no lease yet, and none can get one without the attempt's
    /// lock. A call that ends such an attempt takes that lock before it looks
    /// for the claim, and looks for a lease afterwards, so it finds the one
    /// made here.
    ///
    /// Where there is a lease, a completion, callback or rescue may already
    /// wait for its row. It would find the row deleted and take the attempt
    /// for lost. Waiting for the table instead, it starts after the commit and
    /// finds the lease where it is now. Under load the table is rarely free,
    /// so these attempts are left behind when it is not.
    async fn lock_leases_to_move_tx(
        &self,
        tx: &mut sqlx::Transaction<'_, Postgres>,
        attempts: Vec<(i64, i64)>,
    ) -> Result<(Vec<(i64, i64)>, Vec<(i64, i64)>), AwaError> {
        let schema = self.schema();
        let (job_ids, run_leases): (Vec<i64>, Vec<i64>) = attempts.iter().copied().unzip();
        let leased: Vec<(i64, i64)> = sqlx::query_as(audited_sql(format!(
            "SELECT lease.job_id, lease.run_lease FROM {schema}.leases AS lease \
             JOIN unnest($1::bigint[], $2::bigint[]) AS input(job_id, run_lease) \
               ON lease.job_id = input.job_id AND lease.run_lease = input.run_lease"
        )))
        .persistent(false)
        .bind(&job_ids)
        .bind(&run_leases)
        .fetch_all(tx.as_mut())
        .await
        .map_err(map_sqlx_error)?;
        let with_lease: BTreeSet<_> = leased.iter().copied().collect();
        let mut unleased = attempts;
        unleased.retain(|attempt| !with_lease.contains(attempt));
        if leased.is_empty() {
            return Ok((leased, unleased));
        }
        let mut savepoint = tx.begin().await.map_err(map_sqlx_error)?;
        match sqlx::query(audited_sql(format!(
            "LOCK TABLE ONLY {schema}.leases IN EXCLUSIVE MODE"
        )))
        .execute(savepoint.as_mut())
        .await
        {
            Ok(_) => {
                savepoint.commit().await.map_err(map_sqlx_error)?;
                Ok((leased, unleased))
            }
            Err(err) if is_prune_contention(&err) => {
                savepoint.rollback().await.map_err(map_sqlx_error)?;
                Ok((Vec::new(), unleased))
            }
            Err(err) => Err(map_sqlx_error(err)),
        }
    }

    /// Move the leases of `attempts` to the parked lease partition and their
    /// ready rows, which are in the lanes of `priorities`, to `to_slot`. Each
    /// ready row gets a segment of its own, so
    /// that the slot's usage counts it.
    async fn move_attempts_tx(
        &self,
        tx: &mut sqlx::Transaction<'_, Postgres>,
        attempts: &[(i64, i64)],
        priorities: &[i16],
        to_slot: i32,
    ) -> Result<(), AwaError> {
        debug_assert!(PARKED_QUEUE_SLOTS.contains(&to_slot));
        let schema = self.schema();
        let ready_columns = self
            .table_columns_tx(tx, "ready_entries", &["ready_slot", "ready_generation"])
            .await?;
        let lease_columns = self
            .table_columns_tx(
                tx,
                "leases",
                &[
                    "lease_slot",
                    "lease_generation",
                    "ready_slot",
                    "ready_generation",
                    "heartbeat_at",
                ],
            )
            .await?;
        let to_ready = ready_child_name(schema, ring_slot_number(to_slot, "queue")?);
        let to_segments = ready_segment_child_name(schema, ring_slot_number(to_slot, "queue")?);
        let (job_ids, run_leases): (Vec<i64>, Vec<i64>) = attempts.iter().copied().unzip();
        let moved = sqlx::query(audited_sql(format!(
            r#"
            WITH target AS (
                SELECT slot, generation FROM {schema}.parked_slots WHERE slot = $3
            ),
            leases AS (
                DELETE FROM {schema}.leases AS lease
                USING unnest($1::bigint[], $2::bigint[]) AS input(job_id, run_lease)
                WHERE lease.job_id = input.job_id AND lease.run_lease = input.run_lease
                RETURNING lease.*
            ),
            bodies AS (
                DELETE FROM {schema}.ready_entries AS ready
                USING leases
                JOIN unnest($1::bigint[], $2::bigint[], $4::smallint[])
                    AS input(job_id, run_lease, lane_priority) USING (job_id, run_lease)
                WHERE ready.ready_slot = leases.ready_slot
                  AND ready.priority = input.lane_priority
                  AND ready.ready_slot <> $3
                  AND ready.ready_generation = leases.ready_generation
                  AND ready.queue = leases.queue
                  AND ready.enqueue_shard = leases.enqueue_shard
                  AND ready.lane_seq = leases.lane_seq
                  AND ready.job_id = leases.job_id
                  AND ready.run_lease + 1 = leases.run_lease
                RETURNING ready.*
            ),
            moved_bodies AS (
                INSERT INTO {to_ready} (ready_slot, ready_generation, {ready_columns})
                SELECT target.slot, target.generation, {ready_columns}
                FROM bodies CROSS JOIN target
            ),
            segments AS (
                INSERT INTO {to_segments} (
                    ready_slot, ready_generation, queue, priority, enqueue_shard,
                    first_lane_seq, next_lane_seq, first_run_at, created_at
                )
                SELECT target.slot, target.generation, queue, priority, enqueue_shard,
                       lane_seq, lane_seq + 1, run_at, clock_timestamp()
                FROM bodies CROSS JOIN target
                ON CONFLICT DO NOTHING
            )
            INSERT INTO {schema}.leases (
                lease_slot, lease_generation, ready_slot, ready_generation, heartbeat_at,
                {lease_columns}
            )
            SELECT {PARKED_LEASE_SLOT}, 0, target.slot, target.generation,
                   -- A lease made from the claim just now carries the time of
                   -- this transaction. The attempt was last heard of when it
                   -- was claimed, unless attempt_state says otherwise.
                   CASE WHEN heartbeat_at >= transaction_timestamp()
                        THEN attempted_at ELSE heartbeat_at END,
                   {lease_columns}
            FROM leases CROSS JOIN target
            "#
        )))
        .persistent(false)
        .bind(&job_ids)
        .bind(&run_leases)
        .bind(to_slot)
        .bind(priorities)
        .execute(tx.as_mut())
        .await
        .map_err(map_sqlx_error)?;
        if moved.rows_affected() as usize != attempts.len() {
            return Err(AwaError::Validation(format!(
                "parked {} of {} attempts",
                moved.rows_affected(),
                attempts.len()
            )));
        }
        Ok(())
    }

    /// Record a heartbeat, and progress where given, for those of `jobs` that
    /// are parked and running. Their claims are closed, so the receipt paths do
    /// not find them. The caller holds the attempts' locks. The lease rows are
    /// locked too, in a statement of their own: a rescue deletes the lease
    /// before it takes the attempt's lock, and its attempt state must not be
    /// written again afterwards.
    pub(super) async fn heartbeat_parked_attempts_tx(
        &self,
        tx: &mut sqlx::Transaction<'_, Postgres>,
        jobs: &[(i64, i64)],
        progress: Option<&HashMap<(i64, i64), serde_json::Value>>,
    ) -> Result<usize, AwaError> {
        let schema = self.schema();
        let job_ids: Vec<i64> = jobs.iter().map(|(job_id, _)| *job_id).collect();
        let attempts: Vec<String> = jobs
            .iter()
            .map(|(job_id, run_lease)| format!("{job_id}:{run_lease}"))
            .collect();
        // Moves fill the partition faster than statistics are gathered on it,
        // so the planner may take it for nearly empty and pick any index, or
        // none. As a condition on one scan, the attempts cost at most one pass
        // over the partition; joined to it, one pass each. The statement is not
        // kept prepared: only values known to the planner are matched by hash.
        // The pairs are matched here, not in the result, so that no attempt is
        // locked that the caller did not name.
        let live: Vec<(i64, i64)> = sqlx::query_as(audited_sql(format!(
            r#"
            SELECT job_id, run_lease
            FROM {schema}.leases
            WHERE lease_slot = {PARKED_LEASE_SLOT}
              AND job_id = ANY($1::bigint[])
              AND job_id::text || ':' || run_lease::text = ANY($2::text[])
              AND state = 'running'
            ORDER BY job_id, run_lease
            FOR UPDATE SKIP LOCKED
            "#
        )))
        .persistent(false)
        .bind(&job_ids)
        .bind(&attempts)
        .fetch_all(tx.as_mut())
        .await
        .map_err(map_sqlx_error)?;
        if live.is_empty() {
            return Ok(0);
        }
        let (job_ids, run_leases): (Vec<i64>, Vec<i64>) = live.iter().copied().unzip();
        let progress: Vec<Option<serde_json::Value>> = live
            .iter()
            .map(|pair| progress.and_then(|progress| progress.get(pair).cloned()))
            .collect();
        let updated = sqlx::query(audited_sql(format!(
            r#"
            INSERT INTO {schema}.attempt_state AS attempt
                (job_id, run_lease, heartbeat_at, progress, updated_at)
            SELECT job_id, run_lease, clock_timestamp(), progress, clock_timestamp()
            FROM unnest($1::bigint[], $2::bigint[], $3::jsonb[]) AS input(job_id, run_lease, progress)
            ON CONFLICT (job_id, run_lease) DO UPDATE SET
                heartbeat_at = EXCLUDED.heartbeat_at,
                progress = COALESCE(EXCLUDED.progress, attempt.progress),
                updated_at = EXCLUDED.updated_at
            "#
        )))
        .bind(&job_ids)
        .bind(&run_leases)
        .bind(&progress)
        .execute(tx.as_mut())
        .await
        .map_err(map_sqlx_error)?;
        Ok(updated.rows_affected() as usize)
    }
}
