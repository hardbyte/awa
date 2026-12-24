//! Parked slots (ADR-058): partitions of the queue-ring tables that are not
//! part of the ring.
//!
//! A lane nobody claims keeps the oldest sealed ring slot, and so the whole
//! ring, from being reclaimed. Its unclaimed rows are moved into the active
//! parked slot, where they are claimed like any others. The two parked slots
//! take turns: once most of the active one is spent the other becomes active,
//! what is still pending moves over, and the first is emptied.

use super::attempt_parking::AttemptParkOutcome;
use super::*;

/// The slot numbers of the parked slots. `awa.configure_ring_parking` creates
/// their partitions and refuses a ring large enough to reach them.
pub const PARKED_QUEUE_SLOTS: [i32; 2] = [1000, 1001];

/// Rows moved per transaction. Bounds how long a move holds the lane's claim
/// head and the source partitions.
const PARK_BATCH_ROWS: i64 = 2_000;
/// Positions one rewritten segment covers at most. A claim ages a lane by its
/// first segment's `first_run_at`, so a longer segment would keep the age of
/// rows that are long gone.
const PARKED_SEGMENT_POSITIONS: i64 = 256;
/// Positions the active slot must hold before it is worth emptying while it
/// still has pending rows.
const PARKED_COMPACTION_MIN_POSITIONS: i64 = 1_000;

pub(super) fn is_parked_slot(slot: i32) -> bool {
    PARKED_QUEUE_SLOTS.contains(&slot)
}

/// A row source `(slot)` of every slot that can hold ready rows, the parked
/// ones included, for a read that probes one partition at a time. Read from
/// the partitions, because a schema without parked slots has no table to name.
pub(crate) fn queue_slots_sql(schema: &str) -> String {
    format!(
        "(SELECT substring(partition.relname FROM '[0-9]+$')::int AS slot \
          FROM pg_catalog.pg_inherits AS link \
          JOIN pg_catalog.pg_class AS partition ON partition.oid = link.inhrelid \
          WHERE link.inhparent = '{schema}.ready_entries'::regclass)"
    )
}

/// Whether maintenance parks lanes in a schema, and which slot takes them.
#[derive(Debug, Clone, Copy, PartialEq, Eq, sqlx::FromRow)]
#[non_exhaustive]
pub struct ParkedSlots {
    /// New lanes are parked. When `false`, already parked rows are still
    /// claimed and their slots still emptied.
    pub enabled: bool,
    pub active_slot: i32,
}

impl ParkedSlots {
    /// The slot being emptied.
    pub fn standby_slot(&self) -> i32 {
        if self.active_slot == PARKED_QUEUE_SLOTS[0] {
            PARKED_QUEUE_SLOTS[1]
        } else {
            PARKED_QUEUE_SLOTS[0]
        }
    }
}

/// What one [`QueueStorage::park_lane`] call did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum LaneParkOutcome {
    /// Moved the lane's next rows out of the slot. `rows` leaves out cancelled
    /// rows, which are dropped rather than moved.
    Moved { rows: u64, more: bool },
    /// The lane has no unclaimed row in the slot, or the slot is no longer the
    /// oldest sealed one.
    Nothing,
    /// Another transaction holds the lane, the ring or a partition, or a
    /// claim's evidence has not been folded into the cursor yet. Try again.
    Blocked,
}

/// What one [`QueueStorage::compact_parked_slots`] call did.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct ParkedSlotsOutcome {
    /// Rows moved from the standby slot to the active one.
    pub moved_rows: u64,
    /// Running attempts moved from the standby slot to the active one.
    pub moved_attempts: u64,
    /// The active slot was swapped, so that the previous one can be emptied.
    pub switched: bool,
    /// What pruning a parked slot did, when one was tried.
    pub prune: Option<PruneOutcome>,
    /// The call's time budget ran out with rows left to move.
    pub more: bool,
}

/// How much a slot holds, in lane positions.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, sqlx::FromRow)]
#[non_exhaustive]
pub struct ParkedSlotsUsage {
    /// Positions its segments cover.
    pub positions: i64,
    /// Those at or past their lane's claim cursor.
    pub pending: i64,
    /// Attempts still running, or waiting on a callback, on a row of the slot.
    pub attempts: i64,
}

struct Lane<'a> {
    queue: &'a str,
    priority: i16,
    enqueue_shard: i16,
}

impl QueueStorage {
    /// The schema's parked slots, or `None` when it has none.
    pub async fn parked_slots(&self, pool: &PgPool) -> Result<Option<ParkedSlots>, AwaError> {
        let mut conn = pool.acquire().await.map_err(map_sqlx_error)?;
        self.parked_slots_on(&mut conn).await
    }

    pub(super) async fn parked_slots_on(
        &self,
        conn: &mut sqlx::PgConnection,
    ) -> Result<Option<ParkedSlots>, AwaError> {
        let schema = self.schema();
        let installed: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
            .bind(format!("{schema}.ring_parking_state"))
            .fetch_one(&mut *conn)
            .await
            .map_err(map_sqlx_error)?;
        if !installed {
            return Ok(None);
        }
        sqlx::query_as(audited_sql(format!(
            "SELECT enabled, active_slot FROM {schema}.ring_parking_state WHERE singleton"
        )))
        .fetch_optional(conn)
        .await
        .map_err(map_sqlx_error)
    }

    /// Read the parked slots and keep them as they are until the transaction
    /// ends. Turning parking off waits for that, so no move commits after it.
    pub(super) async fn lock_parked_slots_tx(
        &self,
        tx: &mut sqlx::Transaction<'_, Postgres>,
    ) -> Result<Option<ParkedSlots>, AwaError> {
        if self.parked_slots_on(tx.as_mut()).await?.is_none() {
            return Ok(None);
        }
        let schema = self.schema();
        sqlx::query_as(audited_sql(format!(
            "SELECT enabled, active_slot FROM {schema}.ring_parking_state WHERE singleton FOR SHARE"
        )))
        .fetch_optional(tx.as_mut())
        .await
        .map_err(map_sqlx_error)
    }

    /// Create the schema's parked slots and let maintenance use them, or stop
    /// it from parking more. An owner operation; see
    /// `awa.configure_ring_parking`.
    pub async fn configure_ring_parking(
        &self,
        pool: &PgPool,
        enabled: bool,
    ) -> Result<(), AwaError> {
        let mut tx = pool.begin_read_committed().await.map_err(map_sqlx_error)?;
        sqlx::query("SELECT awa.configure_ring_parking($1, $2)")
            .bind(self.schema())
            .bind(enabled)
            .execute(tx.as_mut())
            .await
            .map_err(map_sqlx_error)?;
        tx.commit().await.map_err(map_sqlx_error)
    }

    /// The claim cursor of each lane, in the order given. `None` for a lane
    /// with no claim head.
    pub async fn lane_claim_cursors(
        &self,
        pool: &PgPool,
        lanes: &[PendingReadyLane],
    ) -> Result<Vec<Option<i64>>, AwaError> {
        let schema = self.schema();
        sqlx::query_scalar(audited_sql(format!(
            r#"
            SELECT {schema}.sequence_next_value(claims.seq_name)
            FROM unnest($1::text[], $2::smallint[], $3::smallint[])
                WITH ORDINALITY AS lanes(queue, priority, enqueue_shard, position)
            LEFT JOIN {schema}.queue_claim_heads AS claims
              ON claims.queue = lanes.queue
             AND claims.priority = lanes.priority
             AND claims.enqueue_shard = lanes.enqueue_shard
            ORDER BY lanes.position
            "#
        )))
        .bind(lanes.iter().map(|l| l.queue.as_str()).collect::<Vec<_>>())
        .bind(lanes.iter().map(|l| l.priority).collect::<Vec<_>>())
        .bind(lanes.iter().map(|l| l.enqueue_shard).collect::<Vec<_>>())
        .fetch_all(pool)
        .await
        .map_err(map_sqlx_error)
    }

    /// How much queue-storage slot `slot` holds, counted from its segments.
    pub async fn queue_slot_usage(
        &self,
        pool: &PgPool,
        slot: i32,
    ) -> Result<ParkedSlotsUsage, AwaError> {
        let schema = self.schema();
        let segments = ready_segment_child_name(schema, ring_slot_number(slot, "queue")?);
        sqlx::query_as(audited_sql(format!(
            r#"
            WITH claim_cursors AS MATERIALIZED (
                SELECT queue, priority, enqueue_shard,
                       {schema}.sequence_next_value(seq_name) AS claim_seq
                FROM {schema}.queue_claim_heads
            )
            SELECT
                COALESCE(sum(segment.next_lane_seq - segment.first_lane_seq), 0)::bigint AS positions,
                COALESCE(sum(segment.next_lane_seq - GREATEST(segment.first_lane_seq, claims.claim_seq))
                    FILTER (WHERE segment.next_lane_seq > claims.claim_seq), 0)::bigint AS pending,
                (SELECT count(*) FROM {schema}.leases WHERE ready_slot = $1) AS attempts
            FROM {segments} AS segment
            JOIN claim_cursors AS claims USING (queue, priority, enqueue_shard)
            "#
        )))
        .persistent(false)
        .bind(slot)
        .fetch_one(pool)
        .await
        .map_err(map_sqlx_error)
    }

    /// Move up to `PARK_BATCH_ROWS` (2,000) of a lane's unclaimed rows out of
    /// the oldest sealed ring slot, or out of the standby parked slot, into
    /// the active parked slot, in one transaction with their segments.
    ///
    /// The rows keep their `lane_seq`, so they are claimed in the same order.
    /// Nothing waits behind the move for long: the lane's claim head is taken
    /// with `SKIP LOCKED` and the partitions with `NOWAIT`.
    #[tracing::instrument(skip(self, pool), name = "queue_storage.park_lane")]
    pub async fn park_lane(
        &self,
        pool: &PgPool,
        queue: &str,
        priority: i16,
        enqueue_shard: i16,
        from_slot: i32,
    ) -> Result<LaneParkOutcome, AwaError> {
        let mut tx = pool
            .begin_with(DRAIN_TRANSACTION_BEGIN)
            .await
            .map_err(map_sqlx_error)?;
        let lane = Lane {
            queue,
            priority,
            enqueue_shard,
        };
        let moved = self.park_lane_tx(&mut tx, &lane, from_slot).await;
        settle_prune_tx(tx, moved, LaneParkOutcome::Blocked).await
    }

    async fn park_lane_tx(
        &self,
        tx: &mut sqlx::Transaction<'_, Postgres>,
        lane: &Lane<'_>,
        from_slot: i32,
    ) -> Result<LaneParkOutcome, AwaError> {
        let schema = self.schema();
        set_lock_timeout_tx(tx, CLAIM_CURSOR_ADVANCE_LOCK_TIMEOUT).await?;

        // Prune's lock order: ring, slot row, partitions. The claim head
        // comes before the partitions, as in a claim.
        let (authority, acquired) = self
            .acquire_ring_serializer_tx(tx, RingFamily::Queue)
            .await?;
        if !acquired {
            return Ok(LaneParkOutcome::Blocked);
        }
        let Some(parked) = self.lock_parked_slots_tx(tx).await? else {
            return Ok(LaneParkOutcome::Nothing);
        };
        if is_parked_slot(from_slot) {
            if from_slot != parked.standby_slot() {
                return Ok(LaneParkOutcome::Nothing);
            }
        } else {
            let (current_slot, generation) = self
                .ring_cursor_tx(tx, RingFamily::Queue, authority)
                .await?;
            let slot_count = self.ring_slot_count_tx(tx, RingFamily::Queue).await?;
            let oldest = oldest_initialized_ring_slot(current_slot, generation, slot_count);
            if !parked.enabled || oldest.map(|(slot, _)| slot) != Some(from_slot) {
                return Ok(LaneParkOutcome::Nothing);
            }
            sqlx::query(audited_sql(format!(
                "SELECT 1 FROM {schema}.queue_ring_slots WHERE slot = $1 FOR UPDATE"
            )))
            .bind(from_slot)
            .execute(tx.as_mut())
            .await
            .map_err(map_sqlx_error)?;
        }
        let to_slot = parked.active_slot;
        let to_generation: i64 = sqlx::query_scalar(audited_sql(format!(
            "SELECT generation FROM {schema}.parked_slots WHERE slot = $1"
        )))
        .bind(to_slot)
        .fetch_one(tx.as_mut())
        .await
        .map_err(map_sqlx_error)?;

        let routed = self.lock_route_slots_tx(tx, [from_slot, to_slot]).await?;
        let head_locked: Option<i32> = sqlx::query_scalar(audited_sql(format!(
            r#"
            SELECT 1 FROM {schema}.queue_claim_heads
            WHERE queue = $1 AND priority = $2 AND enqueue_shard = $3
            FOR UPDATE SKIP LOCKED
            "#
        )))
        .bind(lane.queue)
        .bind(lane.priority)
        .bind(lane.enqueue_shard)
        .fetch_optional(tx.as_mut())
        .await
        .map_err(map_sqlx_error)?;
        if head_locked.is_none() {
            return Ok(LaneParkOutcome::Blocked);
        }

        let from = ring_slot_number(from_slot, "queue")?;
        let to = ring_slot_number(to_slot, "queue")?;
        let ready = ready_child_name(schema, from);
        let segments = ready_segment_child_name(schema, from);
        let tombstones = ready_tombstone_child_name(schema, from);
        let attempts = ready_claim_attempt_batch_child_name(schema, from);
        let done = done_child_name(schema, from);
        // No claim, enqueue, cancel or completion may be writing the slot, and
        // EXCLUSIVE also keeps out a transaction that has locked a ready row
        // and is about to tombstone it. Readers go on.
        for (tables, mode) in [
            (segments.clone(), "SHARE ROW EXCLUSIVE"),
            (ready.clone(), "EXCLUSIVE"),
            (
                format!("{tombstones}, {attempts}, {done}"),
                "SHARE ROW EXCLUSIVE",
            ),
        ] {
            sqlx::query(audited_sql(format!(
                "LOCK TABLE {tables} IN {mode} MODE NOWAIT"
            )))
            .persistent(false)
            .execute(tx.as_mut())
            .await
            .map_err(map_sqlx_error)?;
        }

        // Everything below runs in new statements, so it sees every claim
        // that committed before the head lock was granted.
        let cursor: i64 = sqlx::query_scalar(audited_sql(format!(
            r#"
            SELECT {schema}.sequence_next_value(seq_name) FROM {schema}.queue_claim_heads
            WHERE queue = $1 AND priority = $2 AND enqueue_shard = $3
            "#
        )))
        .bind(lane.queue)
        .bind(lane.priority)
        .bind(lane.enqueue_shard)
        .fetch_one(tx.as_mut())
        .await
        .map_err(map_sqlx_error)?;
        let (first_seq, last_seq, batch_rows): (Option<i64>, Option<i64>, i64) =
            sqlx::query_as(audited_sql(format!(
                r#"
            SELECT min(lane_seq), max(lane_seq), count(*) FROM (
                SELECT lane_seq FROM {ready}
                WHERE ready_slot = $1 AND queue = $2 AND priority = $3 AND enqueue_shard = $4
                  AND lane_seq >= $5
                ORDER BY lane_seq
                LIMIT $6
            ) AS batch
            "#
            )))
            .persistent(false)
            .bind(from_slot)
            .bind(lane.queue)
            .bind(lane.priority)
            .bind(lane.enqueue_shard)
            .bind(cursor)
            .bind(PARK_BATCH_ROWS)
            .fetch_one(tx.as_mut())
            .await
            .map_err(map_sqlx_error)?;
        // Rows below the first one here may be in another slot, this one's
        // target included, when an earlier batch moved them.
        let (Some(first_seq), Some(last_seq)) = (first_seq, last_seq) else {
            return Ok(LaneParkOutcome::Nothing);
        };
        let end = last_seq + 1;

        // The cursor follows a claim after it commits. Until it has, the
        // claimed rows read as unclaimed here, and their evidence names the
        // slot they would leave.
        let claimed: bool = sqlx::query_scalar(audited_sql(format!(
            r#"
            SELECT EXISTS (
                SELECT 1 FROM {attempts}
                WHERE queue = $1 AND priority = $2 AND enqueue_shard = $3
                  AND next_lane_seq > $4 AND first_lane_seq < $5
                  AND lane_ranges && int8range($4, $5, '[)')
            )
            "#
        )))
        .persistent(false)
        .bind(lane.queue)
        .bind(lane.priority)
        .bind(lane.enqueue_shard)
        .bind(cursor)
        .bind(end)
        .fetch_one(tx.as_mut())
        .await
        .map_err(map_sqlx_error)?;
        if claimed {
            return Ok(LaneParkOutcome::Blocked);
        }

        // A cancelled row is dropped with the slot it leaves. Its terminal row
        // stays there, and takes with it what it still reads from the body.
        sqlx::query(audited_sql(format!(
            r#"
            UPDATE {done} AS done
            SET args = COALESCE(done.args, body.args),
                max_attempts = COALESCE(done.max_attempts, body.max_attempts),
                run_at = COALESCE(done.run_at, body.run_at),
                attempted_at = COALESCE(done.attempted_at, body.attempted_at),
                created_at = COALESCE(done.created_at, body.created_at),
                unique_key = COALESCE(done.unique_key, body.unique_key),
                unique_states = COALESCE(done.unique_states, body.unique_states),
                payload = COALESCE(done.payload, body.payload)
            FROM {ready} AS body
            WHERE body.ready_slot = $1 AND body.queue = $2 AND body.priority = $3
              AND body.enqueue_shard = $4 AND body.lane_seq >= $5 AND body.lane_seq < $6
              AND done.ready_slot = $1 AND done.queue = $2 AND done.priority = $3
              AND done.enqueue_shard = $4 AND done.lane_seq = body.lane_seq
              AND done.job_id = body.job_id
            "#
        )))
        .persistent(false)
        .bind(from_slot)
        .bind(lane.queue)
        .bind(lane.priority)
        .bind(lane.enqueue_shard)
        .bind(cursor)
        .bind(end)
        .execute(tx.as_mut())
        .await
        .map_err(map_sqlx_error)?;

        let rows = self
            .move_ready_rows_tx(tx, lane, (from, to), to_generation, (first_seq, end))
            .await?;
        self.add_moved_segments_tx(tx, lane, (from, to), to_generation, (first_seq, end))
            .await?;
        self.cut_moved_segments_tx(tx, lane, from, (cursor, end))
            .await?;
        self.tighten_lane_routes_tx(tx, lane, routed).await?;
        Ok(LaneParkOutcome::Moved {
            rows,
            more: batch_rows == PARK_BATCH_ROWS,
        })
    }

    /// Move a lane's rows in `[range.0, range.1)` that are not tombstoned from
    /// slot `slots.0` to `slots.1`, and delete those that are.
    async fn move_ready_rows_tx(
        &self,
        tx: &mut sqlx::Transaction<'_, Postgres>,
        lane: &Lane<'_>,
        slots: (usize, usize),
        to_generation: i64,
        range: (i64, i64),
    ) -> Result<u64, AwaError> {
        let schema = self.schema();
        let columns = self
            .table_columns_tx(tx, "ready_entries", &["ready_slot", "ready_generation"])
            .await?;
        let from = ready_child_name(schema, slots.0);
        let to = ready_child_name(schema, slots.1);
        let tombstones = ready_tombstone_child_name(schema, slots.0);
        let moved = sqlx::query(audited_sql(format!(
            r#"
            WITH moved AS (
                DELETE FROM {from}
                WHERE ready_slot = $1 AND queue = $2 AND priority = $3 AND enqueue_shard = $4
                  AND lane_seq >= $5 AND lane_seq < $6
                RETURNING *
            )
            INSERT INTO {to} (ready_slot, ready_generation, {columns})
            SELECT $7, $8, {columns}
            FROM moved
            WHERE NOT EXISTS (
                SELECT 1 FROM {tombstones} AS tomb
                WHERE tomb.ready_slot = moved.ready_slot
                  AND tomb.ready_generation = moved.ready_generation
                  AND tomb.queue = moved.queue
                  AND tomb.priority = moved.priority
                  AND tomb.enqueue_shard = moved.enqueue_shard
                  AND tomb.lane_seq = moved.lane_seq
            )
            "#
        )))
        .persistent(false)
        .bind(slots.0 as i32)
        .bind(lane.queue)
        .bind(lane.priority)
        .bind(lane.enqueue_shard)
        .bind(range.0)
        .bind(range.1)
        .bind(slots.1 as i32)
        .bind(to_generation)
        .execute(tx.as_mut())
        .await
        .map_err(map_sqlx_error)?;
        Ok(moved.rows_affected())
    }

    /// The columns of `table` except `left_out`, read from the catalog so that
    /// a column added by a later migration is never dropped by a move.
    pub(super) async fn table_columns_tx(
        &self,
        tx: &mut sqlx::Transaction<'_, Postgres>,
        table: &str,
        left_out: &[&str],
    ) -> Result<String, AwaError> {
        sqlx::query_scalar(
            r#"
            SELECT string_agg(quote_ident(attname), ', ' ORDER BY attnum)
            FROM pg_attribute
            WHERE attrelid = $1::regclass
              AND attnum > 0
              AND NOT attisdropped
              AND attgenerated = ''
              AND attname <> ALL($2)
            "#,
        )
        .bind(format!("{}.{table}", self.schema()))
        .bind(left_out)
        .fetch_one(tx.as_mut())
        .await
        .map_err(map_sqlx_error)
    }

    /// Give a lane's rows moved from slot `slots.0` to `slots.1`, those in
    /// `[range.0, range.1)`, segments there.
    async fn add_moved_segments_tx(
        &self,
        tx: &mut sqlx::Transaction<'_, Postgres>,
        lane: &Lane<'_>,
        slots: (usize, usize),
        to_generation: i64,
        range: (i64, i64),
    ) -> Result<(), AwaError> {
        let schema = self.schema();
        let from = ready_segment_child_name(schema, slots.0);
        let to = ready_segment_child_name(schema, slots.1);
        let to_ready = ready_child_name(schema, slots.1);

        // A segment may not span a position another slot holds, so a new one
        // starts at each segment of another slot inside the range.
        let breaks: Vec<i64> = sqlx::query_scalar(audited_sql(format!(
            r#"
            SELECT first_lane_seq FROM {schema}.ready_segments
            WHERE queue = $1 AND priority = $2 AND enqueue_shard = $3
              AND next_lane_seq > $4 AND first_lane_seq < $5
              AND ready_slot <> $6
            ORDER BY first_lane_seq
            "#
        )))
        .bind(lane.queue)
        .bind(lane.priority)
        .bind(lane.enqueue_shard)
        .bind(range.0)
        .bind(range.1)
        .bind(slots.0 as i32)
        .fetch_all(tx.as_mut())
        .await
        .map_err(map_sqlx_error)?;
        sqlx::query(audited_sql(format!(
            r#"
            INSERT INTO {to} (
                ready_slot, ready_generation, queue, priority, enqueue_shard,
                first_lane_seq, next_lane_seq, first_run_at, created_at
            )
            SELECT $1, $2, $3, $4, $5,
                   min(lane_seq), max(lane_seq) + 1,
                   (array_agg(run_at ORDER BY lane_seq))[1],
                   (SELECT max(source.created_at) FROM {from} AS source
                    WHERE source.queue = $3 AND source.priority = $4 AND source.enqueue_shard = $5
                      AND source.next_lane_seq > $6 AND source.first_lane_seq < $7)
            FROM {to_ready}
            WHERE ready_slot = $1 AND queue = $3 AND priority = $4 AND enqueue_shard = $5
              AND lane_seq >= $6 AND lane_seq < $7
            GROUP BY (SELECT count(*) FROM unnest($8::bigint[]) AS brk WHERE brk <= lane_seq),
                     (lane_seq - $6) / {PARKED_SEGMENT_POSITIONS}
            "#
        )))
        .persistent(false)
        .bind(slots.1 as i32)
        .bind(to_generation)
        .bind(lane.queue)
        .bind(lane.priority)
        .bind(lane.enqueue_shard)
        .bind(range.0)
        .bind(range.1)
        .bind(&breaks)
        .execute(tx.as_mut())
        .await
        .map_err(map_sqlx_error)?;

        Ok(())
    }

    /// Cut `[range.0, range.1)`, which starts at the lane's claim cursor, out
    /// of its segments in `slot`. Positions past the range keep their rows and
    /// so a segment; positions below the cursor keep only their history.
    async fn cut_moved_segments_tx(
        &self,
        tx: &mut sqlx::Transaction<'_, Postgres>,
        lane: &Lane<'_>,
        slot: usize,
        range: (i64, i64),
    ) -> Result<(), AwaError> {
        let schema = self.schema();
        let from = ready_segment_child_name(schema, slot);
        let from_ready = ready_child_name(schema, slot);
        for statement in [
            format!(
                r#"
                INSERT INTO {from} (
                    ready_slot, ready_generation, queue, priority, enqueue_shard,
                    first_lane_seq, next_lane_seq, first_run_at, created_at
                )
                SELECT segment.ready_slot, segment.ready_generation, segment.queue,
                       segment.priority, segment.enqueue_shard, head.lane_seq,
                       segment.next_lane_seq, head.run_at, segment.created_at
                FROM {from} AS segment
                CROSS JOIN LATERAL (
                    SELECT rest.lane_seq, rest.run_at FROM {from_ready} AS rest
                    WHERE rest.ready_slot = $1 AND rest.queue = $2 AND rest.priority = $3
                      AND rest.enqueue_shard = $4 AND rest.lane_seq >= $6
                      AND rest.lane_seq < segment.next_lane_seq
                    ORDER BY rest.lane_seq
                    LIMIT 1
                ) AS head
                WHERE $1 = segment.ready_slot AND segment.queue = $2 AND segment.priority = $3
                  AND segment.enqueue_shard = $4
                  AND segment.next_lane_seq > $6 AND segment.first_lane_seq < $6
                  AND $5 <= $6
                "#
            ),
            format!(
                r#"
                UPDATE {from} SET next_lane_seq = $5
                WHERE ready_slot = $1 AND queue = $2 AND priority = $3 AND enqueue_shard = $4
                  AND first_lane_seq < $5 AND next_lane_seq > $5 AND $5 <= $6
                "#
            ),
            format!(
                r#"
                DELETE FROM {from}
                WHERE ready_slot = $1 AND queue = $2 AND priority = $3 AND enqueue_shard = $4
                  AND first_lane_seq >= $5 AND first_lane_seq < $6
                "#
            ),
        ] {
            sqlx::query(audited_sql(statement))
                .persistent(false)
                .bind(slot as i32)
                .bind(lane.queue)
                .bind(lane.priority)
                .bind(lane.enqueue_shard)
                .bind(range.0)
                .bind(range.1)
                .execute(tx.as_mut())
                .await
                .map_err(map_sqlx_error)?;
        }
        Ok(())
    }

    /// Lock the claim route state of the two slots of a move, and return those
    /// that have a summary.
    ///
    /// Fails without waiting while a slot is being summarised: that scan may
    /// not see the move, and would leave the lane's old bound in a slot no
    /// later refresh visits.
    async fn lock_route_slots_tx(
        &self,
        tx: &mut sqlx::Transaction<'_, Postgres>,
        slots: [i32; 2],
    ) -> Result<Vec<i32>, AwaError> {
        let schema = self.schema();
        let (_, has_routes) = self.queue_ring_layout_tx(tx).await?;
        if !has_routes {
            return Ok(Vec::new());
        }
        let states: Vec<(i32, bool)> = sqlx::query_as(audited_sql(format!(
            r#"
            SELECT slot, covered FROM {schema}.route_slots
            WHERE slot = ANY($1)
            ORDER BY slot
            FOR UPDATE NOWAIT
            "#
        )))
        .bind(slots.as_slice())
        .fetch_all(tx.as_mut())
        .await
        .map_err(map_sqlx_error)?;
        Ok(states
            .into_iter()
            .filter_map(|(slot, covered)| covered.then_some(slot))
            .collect())
    }

    /// Make a lane's claim route bounds in `slots` exact again after a move,
    /// so that its claims leave the slot it left alone and the slot it went to
    /// has one bound rather than one for each segment.
    ///
    /// `tx` holds the slots' route state and the ring's serializer, and keeps
    /// writers out of the source segments. Only a move writes the target's, so
    /// no bound of a writer in flight is dropped.
    async fn tighten_lane_routes_tx(
        &self,
        tx: &mut sqlx::Transaction<'_, Postgres>,
        lane: &Lane<'_>,
        slots: Vec<i32>,
    ) -> Result<(), AwaError> {
        let schema = self.schema();
        for slot in slots {
            let segments = ready_segment_child_name(schema, ring_slot_number(slot, "queue")?);
            // The scan runs in a later statement than the delete, as in
            // `summarize_routes`.
            for statement in [
                format!(
                    r#"
                    DELETE FROM {schema}.route_ends
                    WHERE queue = $1 AND priority = $2 AND enqueue_shard = $3 AND ready_slot = $4
                    "#
                ),
                format!(
                    r#"
                    INSERT INTO {schema}.route_ends
                        (queue, priority, enqueue_shard, next_lane_seq, ready_slot)
                    SELECT queue, priority, enqueue_shard, max(next_lane_seq), $4
                    FROM {segments}
                    WHERE queue = $1 AND priority = $2 AND enqueue_shard = $3
                    GROUP BY queue, priority, enqueue_shard
                    "#
                ),
            ] {
                sqlx::query(audited_sql(statement))
                    .persistent(false)
                    .bind(lane.queue)
                    .bind(lane.priority)
                    .bind(lane.enqueue_shard)
                    .bind(slot)
                    .execute(tx.as_mut())
                    .await
                    .map_err(map_sqlx_error)?;
            }
        }
        Ok(())
    }

    /// Reclaim parked storage. Empties the standby slot, by moving what is
    /// still live in it to the active one and truncating it. When it is
    /// empty, empties the active slot if nothing in it is live, or swaps
    /// the two once more than half of the active slot is spent.
    #[tracing::instrument(skip(self, pool), name = "queue_storage.compact_parked_slots")]
    pub async fn compact_parked_slots(
        &self,
        pool: &PgPool,
        failed_retention: Duration,
        budget: Duration,
    ) -> Result<ParkedSlotsOutcome, AwaError> {
        let mut outcome = ParkedSlotsOutcome::default();
        let started = Instant::now();
        let Some(parked) = self.parked_slots(pool).await? else {
            return Ok(outcome);
        };
        let schema = self.schema();
        let standby = parked.standby_slot();
        if !self.queue_slot_is_empty(pool, standby).await? {
            let mut tx = pool.begin_read_committed().await.map_err(map_sqlx_error)?;
            let lanes = self.pending_ready_lanes_tx(&mut tx, standby).await?;
            tx.commit().await.map_err(map_sqlx_error)?;
            for lane in &lanes {
                loop {
                    if started.elapsed() >= budget {
                        outcome.more = true;
                        return Ok(outcome);
                    }
                    match self
                        .park_lane(
                            pool,
                            &lane.queue,
                            lane.priority,
                            lane.enqueue_shard,
                            standby,
                        )
                        .await?
                    {
                        LaneParkOutcome::Moved { rows, more } => {
                            outcome.moved_rows += rows;
                            if !more {
                                break;
                            }
                        }
                        LaneParkOutcome::Nothing | LaneParkOutcome::Blocked => break,
                    }
                }
            }
            loop {
                if started.elapsed() >= budget {
                    outcome.more = true;
                    return Ok(outcome);
                }
                match self.park_standby_attempts(pool, standby).await? {
                    AttemptParkOutcome::Parked { attempts, more } => {
                        outcome.moved_attempts += attempts as u64;
                        if !more {
                            break;
                        }
                    }
                    AttemptParkOutcome::Nothing | AttemptParkOutcome::Blocked => break,
                }
            }
            outcome.prune = Some(
                self.prune_parked_slot(pool, standby, failed_retention)
                    .await?,
            );
            return Ok(outcome);
        }

        let active = parked.active_slot;
        if self.queue_slot_is_empty(pool, active).await? {
            return Ok(outcome);
        }
        let usage = self.queue_slot_usage(pool, active).await?;
        let live = usage.pending + usage.attempts;
        if live == 0 {
            outcome.prune = Some(
                self.prune_parked_slot(pool, active, failed_retention)
                    .await?,
            );
        } else if usage.positions >= PARKED_COMPACTION_MIN_POSITIONS && live <= usage.positions / 2
        {
            let mut tx = pool.begin_read_committed().await.map_err(map_sqlx_error)?;
            let (_, acquired) = self
                .acquire_ring_serializer_tx(&mut tx, RingFamily::Queue)
                .await?;
            if acquired {
                let switched = sqlx::query(audited_sql(format!(
                    "UPDATE {schema}.ring_parking_state SET active_slot = $1 WHERE active_slot = $2"
                )))
                .bind(standby)
                .bind(active)
                .execute(tx.as_mut())
                .await
                .map_err(map_sqlx_error)?;
                outcome.switched = switched.rows_affected() == 1;
            }
            tx.commit().await.map_err(map_sqlx_error)?;
        }
        Ok(outcome)
    }

    async fn queue_slot_is_empty(&self, pool: &PgPool, slot: i32) -> Result<bool, AwaError> {
        let schema = self.schema();
        let slot = ring_slot_number(slot, "queue")?;
        let children = [
            ready_child_name(schema, slot),
            ready_claim_attempt_batch_child_name(schema, slot),
            done_child_name(schema, slot),
            ready_tombstone_child_name(schema, slot),
            ready_segment_child_name(schema, slot),
            receipt_completion_batch_child_name(schema, slot),
            receipt_completion_tombstone_child_name(schema, slot),
            terminal_delta_child_name(schema, slot),
        ];
        let mut conn = pool.acquire().await.map_err(map_sqlx_error)?;
        Self::relations_all_empty(&mut conn, &children).await
    }

    async fn prune_parked_slot(
        &self,
        pool: &PgPool,
        slot: i32,
        failed_retention: Duration,
    ) -> Result<PruneOutcome, AwaError> {
        let schema = self.schema();
        let mut tx = pool
            .begin_with(PRUNE_TRANSACTION_BEGIN)
            .await
            .map_err(map_sqlx_error)?;
        // The serializer also keeps a move into this slot out.
        let (authority, acquired) = self
            .acquire_ring_serializer_tx(&mut tx, RingFamily::Queue)
            .await?;
        if !acquired {
            tx.commit().await.map_err(map_sqlx_error)?;
            return Ok(PruneOutcome::Blocked { slot });
        }
        let (_, has_routes) = self.queue_ring_layout_tx(&mut tx).await?;
        if has_routes && !self.claim_route_covers_tx(&mut tx, slot).await? {
            tx.commit().await.map_err(map_sqlx_error)?;
            self.refresh_claim_routes(pool).await?;
            return Ok(PruneOutcome::Blocked { slot });
        }
        let current = self
            .ring_cursor_tx(&mut tx, RingFamily::Queue, authority)
            .await?;
        let generation: i64 = sqlx::query_scalar(audited_sql(format!(
            "SELECT generation FROM {schema}.parked_slots WHERE slot = $1 FOR UPDATE"
        )))
        .bind(slot)
        .fetch_one(tx.as_mut())
        .await
        .map_err(map_sqlx_error)?;
        self.prune_queue_slot(tx, slot, generation, current, failed_retention)
            .await
    }

    pub(super) async fn advance_parked_generation_tx(
        &self,
        tx: &mut sqlx::Transaction<'_, Postgres>,
        slot: i32,
    ) -> Result<(), AwaError> {
        let schema = self.schema();
        sqlx::query(audited_sql(format!(
            "UPDATE {schema}.parked_slots SET generation = generation + 1 WHERE slot = $1"
        )))
        .bind(slot)
        .execute(tx.as_mut())
        .await
        .map_err(map_sqlx_error)?;
        // A ring slot's old bounds go when it is reopened. A parked slot never
        // is, so ask the next refresh to clear them.
        let (_, has_routes) = self.queue_ring_layout_tx(tx).await?;
        if has_routes {
            sqlx::query(audited_sql(format!(
                "UPDATE {schema}.route_slots SET covered = false WHERE slot = $1"
            )))
            .bind(slot)
            .execute(tx.as_mut())
            .await
            .map_err(map_sqlx_error)?;
        }
        Ok(())
    }
}
