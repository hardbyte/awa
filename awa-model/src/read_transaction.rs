//! Protect owned read connections while SQLx is still acknowledging BEGIN,
//! and detect ring partitions truncated while a read's snapshot is in use.
//!
//! SQLx records transaction depth after BEGIN completes. Dropping that future
//! earlier can leave a transaction that its normal rollback guard cannot see.

use std::future::Future;
use std::time::Duration;

use sqlx::pool::PoolConnection;
use sqlx::{PgConnection, PgPool, Postgres};

use crate::audited_sql;

pub(crate) struct BeginGuard {
    // Callers borrow this field directly so the separate flag can be cleared
    // while the resulting transaction retains its connection borrow.
    pub(crate) connection: PoolConnection<Postgres>,
    pub(crate) begin_pending: bool,
}

impl BeginGuard {
    pub(crate) async fn acquire(pool: &PgPool) -> Result<Self, sqlx::Error> {
        Ok(Self {
            connection: pool.acquire().await?,
            begin_pending: true,
        })
    }
}

impl Drop for BeginGuard {
    fn drop(&mut self) {
        if self.begin_pending {
            self.connection.close_on_drop();
        }
    }
}

/// The partitioned queue-storage tables whose partitions prune and rollup
/// reclaim with `TRUNCATE`.
const RING_PARENT_TABLES: [&str; 13] = [
    "ready_entries",
    "ready_tombstones",
    "ready_claim_attempt_batches",
    "ready_segments",
    "receipt_completion_batches",
    "receipt_completion_tombstones",
    "done_entries",
    "queue_terminal_count_deltas",
    "leases",
    "lease_claims",
    "lease_claim_batches",
    "lease_claim_closures",
    "lease_claim_closure_batches",
];

/// The relfilenode of every ring partition in a queue-storage schema.
///
/// `TRUNCATE` is not MVCC-safe. A snapshot taken before a truncating
/// transaction commits sees the partition empty once it reads it after that
/// commit, and cannot see rows the same transaction moved to another
/// partition, as prune does with retained failed rows. Every `TRUNCATE` gives
/// the partition a new relfilenode. Read on the snapshot's connection once
/// before its transaction begins and once after it ends, each statement with
/// its own snapshot, equal fingerprints mean no partition was truncated while
/// the read's snapshot was in use.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct PartitionFingerprint(Vec<i64>);

impl PartitionFingerprint {
    pub(crate) async fn read(
        connection: &mut PgConnection,
        schema: &str,
    ) -> Result<Self, sqlx::Error> {
        let parents: Vec<String> = RING_PARENT_TABLES
            .iter()
            .map(|table| format!("{schema}.{table}"))
            .collect();
        let relfilenodes: Vec<i64> = sqlx::query_scalar(
            r#"
            SELECT COALESCE(array_agg(child.relfilenode::bigint ORDER BY child.oid), ARRAY[]::bigint[])
            FROM pg_catalog.pg_inherits AS inheritance
            JOIN pg_catalog.pg_class AS child ON child.oid = inheritance.inhrelid
            WHERE inheritance.inhparent = ANY (
                ARRAY(SELECT to_regclass(parent) FROM unnest($1::text[]) AS parent)::oid[]
            )
            "#,
        )
        .bind(parents)
        .fetch_one(connection)
        .await?;
        Ok(Self(relfilenodes))
    }

    /// Whether no ring partition was truncated since `self` was read.
    pub(crate) async fn unchanged(
        &self,
        connection: &mut PgConnection,
        schema: &str,
    ) -> Result<bool, sqlx::Error> {
        Ok(Self::read(connection, schema).await? == *self)
    }
}

/// Advisory key of the gate between long snapshot reads and ring prune in the
/// schema bound as `$1`.
///
/// A statement over a ring parent locks every partition until it ends, so
/// overlapping dashboard reads can keep a sealed slot locked for as long as
/// anyone looks, and prune's own request cannot wait them out without stalling
/// claims. Reads therefore hold this gate shared, and a prune that was blocked
/// takes it exclusively: PostgreSQL queues new shared requests behind a waiting
/// exclusive one, so the reads in progress finish, later ones wait, and claims
/// never touch it.
macro_rules! prune_gate_key {
    () => {
        "pg_catalog.hashtextextended('awa.queue_prune_read_gate:' || $1::text, 0)"
    };
}

/// Holds back long reads, see [`close_prune_gate`]. Its connection never goes
/// back to the pool, so dropping it lets the reads through too, once the server
/// has seen the connection end.
#[derive(Debug)]
pub struct LongReadHold {
    conn: PoolConnection<Postgres>,
}

impl LongReadHold {
    /// Lets the reads through.
    pub async fn release(self) -> Result<(), sqlx::Error> {
        self.conn.close().await
    }
}

/// Takes the gate exclusively for ring prune, waiting up to `limit` for the
/// reads in progress to end. `None` when they outlast it.
pub(crate) async fn close_prune_gate(
    pool: &PgPool,
    schema: &str,
    limit: Duration,
) -> Result<Option<LongReadHold>, sqlx::Error> {
    let mut conn = pool.acquire().await?;
    // The transaction holds the lock and stays open until the hold ends, so a
    // future dropped at any point must close the connection, not pool it.
    conn.close_on_drop();
    // READ COMMITTED: once the lock is taken, no snapshot is held and the open
    // transaction holds back no vacuum.
    sqlx::query("BEGIN ISOLATION LEVEL READ COMMITTED")
        .execute(&mut *conn)
        .await?;
    sqlx::query("SELECT pg_catalog.set_config('lock_timeout', $1, true)")
        .bind(format!("{}ms", limit.as_millis().max(1)))
        .execute(&mut *conn)
        .await?;
    let locked = sqlx::query(concat!(
        "SELECT pg_catalog.pg_advisory_xact_lock(",
        prune_gate_key!(),
        ")"
    ))
    .bind(schema)
    .execute(&mut *conn)
    .await;
    match locked {
        Ok(_) => Ok(Some(LongReadHold { conn })),
        Err(err) if pg_session_lock::is_lock_not_available(&err) => {
            conn.close().await?;
            Ok(None)
        }
        Err(err) => Err(err),
    }
}

/// Whether a read waits for ring prune's gate (see [`close_prune_gate`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PruneGate {
    /// A read that can take long: it holds the gate shared.
    Shared,
    /// Like [`Self::Shared`] for a read with a deadline: it waits at most this
    /// long, and then reads although prune may find the partitions locked.
    SharedWithin(Duration),
    /// A read that must not wait: the maintenance leader's own.
    Unused,
}

impl PruneGate {
    /// The gate for a read that has `timeout` left, if any: most of it is
    /// kept for the read itself.
    pub(crate) fn for_timeout(timeout: Option<Duration>) -> Self {
        timeout.map_or(Self::Shared, |timeout| Self::SharedWithin(timeout / 3))
    }

    /// Waits while a prune holds or awaits the gate. Run it outside a
    /// transaction: waiting inside a snapshot read's own transaction would
    /// leave it with a snapshot from before the truncation.
    pub(crate) async fn wait(
        self,
        connection: &mut PgConnection,
        schema: &str,
    ) -> Result<(), sqlx::Error> {
        let limit = match self {
            Self::Unused => return Ok(()),
            // The connection's own `lock_timeout` applies.
            Self::Shared => {
                sqlx::query(concat!(
                    "SELECT pg_catalog.pg_advisory_xact_lock_shared(",
                    prune_gate_key!(),
                    ")"
                ))
                .bind(schema)
                .execute(connection)
                .await?;
                return Ok(());
            }
            Self::SharedWithin(limit) => limit,
        };
        // One statement, so the setting ends with its implicit transaction.
        // The lock is in an outer query: the subquery's row, and with it the
        // setting, comes first.
        let waited = sqlx::query(concat!(
            "SELECT pg_catalog.pg_advisory_xact_lock_shared(",
            prune_gate_key!(),
            ") FROM (SELECT pg_catalog.set_config('lock_timeout', $2, true) OFFSET 0) AS bounded \
             WHERE bounded.set_config IS NOT NULL"
        ))
        .bind(schema)
        .bind(format!("{}ms", limit.as_millis().max(1)))
        .execute(connection)
        .await;
        match waited {
            Ok(_) => Ok(()),
            Err(err) if pg_session_lock::is_lock_not_available(&err) => Ok(()),
            Err(err) => Err(err),
        }
    }

    /// Holds the gate for the rest of the read's transaction, without waiting.
    /// In the rare case that a prune took or queued for the gate since
    /// [`Self::wait`], the read goes on without it and that prune may find the
    /// partitions locked, as by any other reader.
    pub(crate) async fn enter(
        self,
        connection: &mut PgConnection,
        schema: &str,
    ) -> Result<(), sqlx::Error> {
        if self == Self::Unused {
            return Ok(());
        }
        sqlx::query(concat!(
            "SELECT pg_catalog.pg_try_advisory_xact_lock_shared(",
            prune_gate_key!(),
            ")"
        ))
        .bind(schema)
        .execute(connection)
        .await?;
        Ok(())
    }
}

/// How one run of a snapshot read keeps ring truncations out of its result.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TruncationGuard {
    /// Compare [`PartitionFingerprint`]s around the snapshot. Takes no
    /// partition locks beyond those of each query.
    Detect,
    /// Lock every ring partition in `ACCESS SHARE` mode before the snapshot
    /// is taken and hold the locks until commit, so no truncation can commit
    /// while the snapshot is in use. Prune waits for, or gives up on, the read.
    Lock,
}

/// One run of a repeatable-read snapshot read under a [`TruncationGuard`].
///
/// Call [`Self::before_begin`] on the read's connection before `BEGIN`,
/// [`Self::after_begin`] after `BEGIN` and before any statement that takes the
/// snapshot, [`Self::enter_gate`] before the long reads, and
/// [`Self::untruncated`] after `COMMIT`.
pub(crate) struct GuardedSnapshot {
    fingerprint: Option<PartitionFingerprint>,
    gate: PruneGate,
}

impl GuardedSnapshot {
    pub(crate) async fn before_begin(
        connection: &mut PgConnection,
        schema: &str,
        guard: TruncationGuard,
        gate: PruneGate,
    ) -> Result<Self, sqlx::Error> {
        gate.wait(connection, schema).await?;
        let fingerprint = match guard {
            TruncationGuard::Detect => Some(PartitionFingerprint::read(connection, schema).await?),
            TruncationGuard::Lock => None,
        };
        Ok(Self { fingerprint, gate })
    }

    pub(crate) async fn after_begin(
        &self,
        connection: &mut PgConnection,
        schema: &str,
    ) -> Result<(), sqlx::Error> {
        if self.fingerprint.is_none() {
            let parents = RING_PARENT_TABLES
                .iter()
                .map(|table| format!("{schema}.{table}"))
                .collect::<Vec<_>>()
                .join(", ");
            sqlx::query(audited_sql(format!(
                "LOCK TABLE {parents} IN ACCESS SHARE MODE"
            )))
            .execute(&mut *connection)
            .await?;
        }
        Ok(())
    }

    /// Holds prune's gate until the transaction ends. Taking it is a query, so
    /// it fixes the transaction's snapshot. A read that compares lanes with
    /// their head sequences, which are outside the snapshot, captures the heads
    /// first: a job claimed between the snapshot and the heads would be in
    /// neither the unclaimed rows nor the claims.
    pub(crate) async fn enter_gate(
        &self,
        connection: &mut PgConnection,
        schema: &str,
    ) -> Result<(), sqlx::Error> {
        self.gate.enter(connection, schema).await
    }

    /// Whether no ring partition was truncated while the snapshot was in use.
    pub(crate) async fn untruncated(
        self,
        connection: &mut PgConnection,
        schema: &str,
    ) -> Result<bool, sqlx::Error> {
        match self.fingerprint {
            Some(fingerprint) => fingerprint.unchanged(connection, schema).await,
            None => Ok(true),
        }
    }
}

/// Runs of a snapshot read that detect truncation before one locks it out.
const DETECTING_ATTEMPTS: usize = 3;

/// Runs `read` until a run's snapshot overlaps no ring partition truncation.
/// The first [`DETECTING_ATTEMPTS`] runs use [`TruncationGuard::Detect`]; if
/// every one overlapped a truncation, a last run uses
/// [`TruncationGuard::Lock`], whose result cannot overlap one. `read` returns
/// its value and [`GuardedSnapshot::untruncated`].
pub(crate) async fn read_until_untruncated<T, E, F, Fut>(mut read: F) -> Result<T, E>
where
    F: FnMut(TruncationGuard) -> Fut,
    Fut: Future<Output = Result<(T, bool), E>>,
{
    for attempt in 1..=DETECTING_ATTEMPTS {
        let (value, untruncated) = read(TruncationGuard::Detect).await?;
        if untruncated {
            return Ok(value);
        }
        tracing::debug!(
            attempt,
            "a ring partition was truncated under a snapshot read; reading again"
        );
    }
    tracing::debug!(
        attempts = DETECTING_ATTEMPTS,
        "ring partitions were truncated under every snapshot read; reading with them locked"
    );
    read(TruncationGuard::Lock).await.map(|(value, _)| value)
}

#[cfg(test)]
mod tests {
    use super::{
        read_until_untruncated, GuardedSnapshot, PartitionFingerprint, PruneGate, TruncationGuard,
        DETECTING_ATTEMPTS, RING_PARENT_TABLES,
    };
    use crate::audited_sql;
    use crate::queue_storage::{QueueStorage, QueueStorageConfig};
    use std::time::Duration;

    #[tokio::test]
    async fn reads_with_partitions_locked_after_every_detecting_run_overlaps_a_truncation() {
        let mut guards = Vec::new();
        let value = read_until_untruncated(|guard| {
            guards.push(guard);
            let untruncated = guard == TruncationGuard::Lock;
            async move { Ok::<_, ()>((value_for(guard), untruncated)) }
        })
        .await
        .unwrap();
        let mut expected = vec![TruncationGuard::Detect; DETECTING_ATTEMPTS];
        expected.push(TruncationGuard::Lock);
        assert_eq!(guards, expected);
        assert_eq!(value, "locked");
    }

    fn value_for(guard: TruncationGuard) -> &'static str {
        match guard {
            TruncationGuard::Detect => "detected",
            TruncationGuard::Lock => "locked",
        }
    }

    #[sqlx::test(migrations = false)]
    async fn fingerprint_covers_every_ring_partition_and_sees_truncation(pool: sqlx::PgPool) {
        crate::migrations::run(&pool).await.unwrap();
        let store = QueueStorage::new(QueueStorageConfig {
            schema: "awa_qs_partition_fingerprint".into(),
            ..Default::default()
        })
        .unwrap();
        store.install(&pool).await.unwrap();
        let schema = store.schema();

        let partitioned: Vec<String> = sqlx::query_scalar(
            "SELECT parent.relname::text
             FROM pg_catalog.pg_partitioned_table AS partitioned
             JOIN pg_catalog.pg_class AS parent ON parent.oid = partitioned.partrelid
             WHERE parent.relnamespace = $1::regnamespace
             ORDER BY 1",
        )
        .bind(schema)
        .fetch_all(&pool)
        .await
        .unwrap();
        let mut listed: Vec<String> = RING_PARENT_TABLES.map(str::to_string).to_vec();
        listed.sort();
        assert_eq!(listed, partitioned);

        let partitions: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM pg_catalog.pg_class
             WHERE relnamespace = $1::regnamespace AND relkind = 'r' AND relispartition",
        )
        .bind(schema)
        .fetch_one(&pool)
        .await
        .unwrap();
        let mut connection = pool.acquire().await.unwrap();
        let fingerprint = PartitionFingerprint::read(&mut connection, schema)
            .await
            .unwrap();
        assert_eq!(fingerprint.0.len() as i64, partitions);
        assert!(fingerprint
            .unchanged(&mut connection, schema)
            .await
            .unwrap());

        sqlx::query(audited_sql(format!(
            "TRUNCATE TABLE {schema}.done_entries_0"
        )))
        .execute(&pool)
        .await
        .unwrap();
        assert!(!fingerprint
            .unchanged(&mut connection, schema)
            .await
            .unwrap());
    }

    #[sqlx::test(migrations = false)]
    async fn locked_snapshot_keeps_truncation_out_until_commit(pool: sqlx::PgPool) {
        crate::migrations::run(&pool).await.unwrap();
        let store = QueueStorage::new(QueueStorageConfig {
            schema: "awa_qs_locked_snapshot".into(),
            ..Default::default()
        })
        .unwrap();
        store.install(&pool).await.unwrap();
        let schema = store.schema();

        let mut reader = pool.acquire().await.unwrap();
        let snapshot = GuardedSnapshot::before_begin(
            &mut reader,
            schema,
            TruncationGuard::Lock,
            PruneGate::Unused,
        )
        .await
        .unwrap();
        let mut tx = sqlx::Connection::begin_with(
            &mut *reader,
            "BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY",
        )
        .await
        .unwrap();
        snapshot.after_begin(tx.as_mut(), schema).await.unwrap();

        let mut pruner = pool.begin().await.unwrap();
        sqlx::query("SET LOCAL lock_timeout = '50ms'")
            .execute(pruner.as_mut())
            .await
            .unwrap();
        let error = sqlx::query(audited_sql(format!(
            "TRUNCATE TABLE {schema}.done_entries_0"
        )))
        .execute(pruner.as_mut())
        .await
        .expect_err("truncation must wait for the locked snapshot");
        assert_eq!(
            error
                .as_database_error()
                .and_then(|db| db.code())
                .as_deref(),
            Some("55P03")
        );
        pruner.rollback().await.unwrap();

        tx.commit().await.unwrap();
        assert!(snapshot.untruncated(&mut reader, schema).await.unwrap());
    }

    /// Snapshot reads that overlap without a pause keep a sealed slot locked,
    /// so a plain prune is always blocked. Holding them back lets the ones in
    /// progress end, and prune wins. A point read never waits for that.
    #[sqlx::test(migrations = false)]
    async fn prune_wins_against_overlapping_long_reads_once_they_are_held_back(
        _: sqlx::postgres::PgPoolOptions,
        options: sqlx::postgres::PgConnectOptions,
    ) {
        use crate::queue_storage::{PruneOutcome, RotateOutcome};
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        use std::sync::Arc;

        const READ_SECONDS: f64 = 1.5;
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(10)
            .connect_with(options)
            .await
            .unwrap();
        crate::migrations::run(&pool).await.unwrap();
        let schema = "awa_qs_prune_read_gate";
        let store = QueueStorage::new(QueueStorageConfig {
            schema: schema.into(),
            queue_slot_count: 4,
            ..Default::default()
        })
        .unwrap();
        store.install(&pool).await.unwrap();
        store.enqueue_batch(&pool, "gate", 2, 4).await.unwrap();
        let claimed = store
            .claim_runtime_batch(&pool, "gate", 4, Duration::from_secs(60))
            .await
            .unwrap();
        assert_eq!(claimed.len(), 4);
        store.complete_runtime_batch(&pool, &claimed).await.unwrap();
        assert!(matches!(
            store.rotate(&pool).await.unwrap(),
            RotateOutcome::Rotated { slot: 1, .. }
        ));

        let stop = Arc::new(AtomicBool::new(false));
        let reads = Arc::new(AtomicUsize::new(0));
        let mut readers = Vec::new();
        for reader in 0..3u32 {
            let (pool, stop, reads) = (pool.clone(), stop.clone(), reads.clone());
            readers.push(tokio::spawn(async move {
                tokio::time::sleep(Duration::from_millis(500) * reader).await;
                while !stop.load(Ordering::Relaxed) {
                    let mut connection = pool.acquire().await.unwrap();
                    let snapshot = GuardedSnapshot::before_begin(
                        &mut connection,
                        schema,
                        TruncationGuard::Detect,
                        PruneGate::Shared,
                    )
                    .await
                    .unwrap();
                    let mut tx = sqlx::Connection::begin_with(
                        &mut *connection,
                        "BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY",
                    )
                    .await
                    .unwrap();
                    snapshot.after_begin(tx.as_mut(), schema).await.unwrap();
                    snapshot.enter_gate(tx.as_mut(), schema).await.unwrap();
                    // Counted on passing the gate: prune can go ahead before a
                    // finished read's task gets to run again.
                    reads.fetch_add(1, Ordering::Relaxed);
                    sqlx::query(audited_sql(format!(
                        "SELECT (SELECT count(*) FROM {schema}.ready_entries)
                              + (SELECT count(*) FROM {schema}.done_entries)
                         FROM pg_sleep({READ_SECONDS})"
                    )))
                    .execute(tx.as_mut())
                    .await
                    .unwrap();
                    tx.commit().await.unwrap();
                }
            }));
        }
        tokio::time::sleep(Duration::from_millis(1_200)).await;

        let blocked = store.prune_oldest(&pool, Duration::ZERO).await.unwrap();
        assert!(
            matches!(blocked, PruneOutcome::Blocked { slot: 0 }),
            "{blocked:?}"
        );

        let gate = store
            .hold_long_reads(&pool, Duration::from_secs(10))
            .await
            .unwrap()
            .expect("the reads in progress end");
        let held_at = reads.load(Ordering::Relaxed);
        let point_read = tokio::time::timeout(
            Duration::from_secs(5),
            store.load_job(&pool, claimed[0].job.id),
        )
        .await
        .expect("a point read does not wait for the gate")
        .unwrap();
        assert!(point_read.is_some());
        let pruned = store.prune_oldest(&pool, Duration::ZERO).await.unwrap();
        assert!(
            matches!(pruned, PruneOutcome::Pruned { slot: 0, .. }),
            "{pruned:?}"
        );
        assert_eq!(
            reads.load(Ordering::Relaxed),
            held_at,
            "no long read ran while prune held them back"
        );

        gate.release().await.unwrap();
        let resumed = tokio::time::timeout(Duration::from_secs(10), async {
            while reads.load(Ordering::Relaxed) == held_at {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await;
        assert!(resumed.is_ok(), "reads resume after the gate is released");
        stop.store(true, Ordering::Relaxed);
        for reader in readers {
            reader.await.unwrap();
        }
    }

    /// Entering the read's transaction must not fix its snapshot: the lane
    /// heads, which no snapshot covers, are captured after it.
    #[sqlx::test(migrations = false)]
    async fn entering_a_guarded_transaction_takes_no_snapshot(pool: sqlx::PgPool) {
        crate::migrations::run(&pool).await.unwrap();
        sqlx::query("CREATE TABLE snapshot_probe (id int)")
            .execute(&pool)
            .await
            .unwrap();
        for guard in [TruncationGuard::Detect, TruncationGuard::Lock] {
            let mut connection = pool.acquire().await.unwrap();
            let snapshot =
                GuardedSnapshot::before_begin(&mut connection, "awa", guard, PruneGate::Shared)
                    .await
                    .unwrap();
            let mut tx = sqlx::Connection::begin_with(
                &mut *connection,
                "BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY",
            )
            .await
            .unwrap();
            snapshot.after_begin(tx.as_mut(), "awa").await.unwrap();
            let mut seen = Vec::new();
            for enter in [false, true] {
                if enter {
                    snapshot.enter_gate(tx.as_mut(), "awa").await.unwrap();
                }
                sqlx::query("INSERT INTO snapshot_probe VALUES (1)")
                    .execute(&pool)
                    .await
                    .unwrap();
                seen.push(
                    sqlx::query_scalar::<_, i64>("SELECT count(*) FROM snapshot_probe")
                        .fetch_one(tx.as_mut())
                        .await
                        .unwrap(),
                );
            }
            tx.rollback().await.unwrap();
            assert_eq!(seen, [1, 1], "{guard:?}");
            sqlx::query("TRUNCATE snapshot_probe")
                .execute(&pool)
                .await
                .unwrap();
        }
    }

    /// A read that outlasts the wait keeps its gate and prune gives up. Dropping
    /// a hold lets reads through, like releasing it.
    #[sqlx::test(migrations = false)]
    async fn holding_reads_back_gives_up_after_the_limit(pool: sqlx::PgPool) {
        let schema = "awa_qs_prune_read_gate_limit";
        let mut reader = pool.begin().await.unwrap();
        PruneGate::Shared.enter(&mut reader, schema).await.unwrap();
        let gate = super::close_prune_gate(&pool, schema, Duration::from_millis(100))
            .await
            .unwrap();
        assert!(gate.is_none());
        reader.rollback().await.unwrap();
        let gate = super::close_prune_gate(&pool, schema, Duration::from_secs(5))
            .await
            .unwrap()
            .expect("no read is left");
        drop(gate);
        let mut reader = pool.acquire().await.unwrap();
        tokio::time::timeout(
            Duration::from_secs(10),
            PruneGate::Shared.wait(&mut reader, schema),
        )
        .await
        .expect("a dropped hold ends with its connection")
        .unwrap();
    }

    /// A read with a deadline stops waiting for the gate in time to read, and
    /// leaves no lock timeout behind.
    #[sqlx::test(migrations = false)]
    async fn a_read_with_a_deadline_waits_only_so_long(pool: sqlx::PgPool) {
        let schema = "awa_qs_prune_read_gate_deadline";
        let gate = super::close_prune_gate(&pool, schema, Duration::from_secs(5))
            .await
            .unwrap()
            .expect("nothing holds the gate");
        let mut reader = pool.acquire().await.unwrap();
        let started = std::time::Instant::now();
        PruneGate::for_timeout(Some(Duration::from_millis(900)))
            .wait(&mut reader, schema)
            .await
            .unwrap();
        let waited = started.elapsed();
        assert!(
            waited >= Duration::from_millis(300) && waited < Duration::from_secs(5),
            "waited {waited:?}"
        );
        let timeout: String = sqlx::query_scalar("SHOW lock_timeout")
            .fetch_one(&mut *reader)
            .await
            .unwrap();
        assert_eq!(timeout, "0");
        gate.release().await.unwrap();
    }
}
