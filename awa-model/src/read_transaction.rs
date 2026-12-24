//! Protect owned read connections while SQLx is still acknowledging BEGIN,
//! and detect ring partitions truncated while a read's snapshot is in use.
//!
//! SQLx records transaction depth after BEGIN completes. Dropping that future
//! earlier can leave a transaction that its normal rollback guard cannot see.

use std::future::Future;

use sqlx::pool::PoolConnection;
use sqlx::{PgConnection, PgPool, Postgres};

use crate::advisory::SessionAdvisoryLock;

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
struct PartitionFingerprint(Vec<i64>);

impl PartitionFingerprint {
    async fn read(connection: &mut PgConnection, schema: &str) -> Result<Self, sqlx::Error> {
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
    async fn unchanged(
        &self,
        connection: &mut PgConnection,
        schema: &str,
    ) -> Result<bool, sqlx::Error> {
        Ok(Self::read(connection, schema).await? == *self)
    }
}

/// Advisory key of the gate between long snapshot reads and queue prune in the
/// schema bound as `$1`.
///
/// A statement over a ring parent locks every partition until it ends, so
/// overlapping dashboard reads can keep a sealed slot locked for as long as
/// anyone looks, and prune's own request cannot wait them out without stalling
/// claims. Reads therefore hold this gate shared, and a prune that was blocked
/// takes it exclusively: PostgreSQL queues new shared requests behind a waiting
/// exclusive one, so the reads in progress finish, later ones wait, and claims
/// never touch it.
const PRUNE_GATE_KEY: &str =
    "pg_catalog.hashtextextended('awa.queue_prune_read_gate:' || $1::text, 0)";

/// Takes the gate exclusively for queue prune, waiting up to `limit` for the
/// reads in progress to end. `None` when they outlast it.
pub(crate) async fn close_prune_gate(
    pool: &PgPool,
    schema: &str,
    limit: std::time::Duration,
) -> Result<Option<SessionAdvisoryLock>, sqlx::Error> {
    let key: i64 = sqlx::query_scalar(&format!("SELECT {PRUNE_GATE_KEY}"))
        .bind(schema)
        .fetch_one(pool)
        .await?;
    SessionAdvisoryLock::acquire_within(pool, key, limit).await
}

/// Whether a snapshot read waits for queue prune's gate (see [`PRUNE_GATE_KEY`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PruneGate {
    /// A read that can take long: it holds the gate shared.
    Shared,
    /// A point read, which must never wait for a dashboard to finish.
    Unused,
}

async fn wait_at_prune_gate(
    connection: &mut PgConnection,
    schema: &str,
) -> Result<(), sqlx::Error> {
    sqlx::query(&format!(
        "SELECT pg_catalog.pg_advisory_xact_lock_shared({PRUNE_GATE_KEY})"
    ))
    .bind(schema)
    .execute(connection)
    .await?;
    Ok(())
}

async fn enter_prune_gate(connection: &mut PgConnection, schema: &str) -> Result<(), sqlx::Error> {
    sqlx::query(&format!(
        "SELECT pg_catalog.pg_try_advisory_xact_lock_shared({PRUNE_GATE_KEY})"
    ))
    .bind(schema)
    .execute(connection)
    .await?;
    Ok(())
}

/// Begins a `READ COMMITTED`, read-only transaction that holds queue prune's
/// gate, for a read whose statements may each take a new snapshot. Waiting for
/// the gate inside the transaction is safe here, because no snapshot outlives
/// the statement that waits.
pub(crate) async fn begin_gated_read(
    pool: &PgPool,
    schema: &str,
) -> Result<sqlx::Transaction<'static, Postgres>, sqlx::Error> {
    let mut tx = pool
        .begin_with("BEGIN ISOLATION LEVEL READ COMMITTED, READ ONLY")
        .await?;
    wait_at_prune_gate(tx.as_mut(), schema).await?;
    Ok(tx)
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
/// snapshot, [`Self::enter_gate`] after the statement that takes it, and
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
        // Wait here for a prune that holds or awaits the gate, in a
        // transaction of its own: waiting inside the read's transaction would
        // leave it with a snapshot from before the truncation.
        if gate == PruneGate::Shared {
            wait_at_prune_gate(connection, schema).await?;
        }
        let fingerprint = match guard {
            TruncationGuard::Detect => Some(PartitionFingerprint::read(connection, schema).await?),
            TruncationGuard::Lock => None,
        };
        Ok(Self { fingerprint, gate })
    }

    /// Takes no snapshot, so the read's own first statement takes it.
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
            sqlx::query(&format!("LOCK TABLE {parents} IN ACCESS SHARE MODE"))
                .execute(connection)
                .await?;
        }
        Ok(())
    }

    /// Holds the gate from here to the end of the transaction, for a read that
    /// waits at it. Outside any savepoint, whose rollback would release it.
    ///
    /// This is a statement, so in a transaction without a snapshot it takes
    /// one. A read of live lane sequences has to do that itself: a job claimed
    /// between the snapshot and the sequence read would be neither available
    /// nor running.
    ///
    /// It does not wait. In the rare case that a prune took or queued for the
    /// gate since `before_begin`, the read goes on without it and that prune
    /// may find the partitions locked, as if by any other reader.
    pub(crate) async fn enter_gate(
        &self,
        connection: &mut PgConnection,
        schema: &str,
    ) -> Result<(), sqlx::Error> {
        if self.gate == PruneGate::Shared {
            enter_prune_gate(connection, schema).await?;
        }
        Ok(())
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
    use crate::queue_storage::{QueueStorage, QueueStorageConfig};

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

        sqlx::query(&format!("TRUNCATE TABLE {schema}.done_entries_0"))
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
        let error = sqlx::query(&format!("TRUNCATE TABLE {schema}.done_entries_0"))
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
        use std::time::Duration;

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
                    sqlx::query(&format!(
                        "SELECT (SELECT count(*) FROM {schema}.ready_entries)
                              + (SELECT count(*) FROM {schema}.done_entries)
                         FROM pg_sleep({READ_SECONDS})"
                    ))
                    .execute(tx.as_mut())
                    .await
                    .unwrap();
                    // Counted before the commit lets go of the gate, so a held
                    // gate means every finished read has been counted.
                    reads.fetch_add(1, Ordering::Relaxed);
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

    /// A read that outlasts the wait keeps its gate, and prune gives up
    /// without leaving a lock timeout behind on the pooled connection.
    #[sqlx::test(migrations = false)]
    async fn holding_reads_back_gives_up_after_the_limit(pool: sqlx::PgPool) {
        use std::time::Duration;

        let schema = "awa_qs_prune_read_gate_limit";
        let mut reader = pool.begin().await.unwrap();
        super::enter_prune_gate(&mut reader, schema).await.unwrap();
        let gate = super::close_prune_gate(&pool, schema, Duration::from_millis(100))
            .await
            .unwrap();
        assert!(gate.is_none());
        reader.rollback().await.unwrap();
        let mut gate = super::close_prune_gate(&pool, schema, Duration::from_millis(100))
            .await
            .unwrap()
            .expect("no read is left");
        let timeout: String = sqlx::query_scalar("SHOW lock_timeout")
            .fetch_one(gate.connection())
            .await
            .unwrap();
        assert_eq!(timeout, "0");
        gate.release().await.unwrap();
    }

    /// The read's first own statement must take the snapshot, because it reads
    /// lane sequences, which do not follow snapshots.
    #[sqlx::test(migrations = false)]
    async fn entering_a_guarded_transaction_takes_no_snapshot(pool: sqlx::PgPool) {
        crate::migrations::run(&pool).await.unwrap();
        let store = QueueStorage::new(QueueStorageConfig {
            schema: "awa_qs_guard_no_snapshot".into(),
            ..Default::default()
        })
        .unwrap();
        store.install(&pool).await.unwrap();
        let schema = store.schema();
        sqlx::query("CREATE TABLE public.committed_later (id int)")
            .execute(&pool)
            .await
            .unwrap();

        for (seen, guard) in [(1, TruncationGuard::Detect), (2, TruncationGuard::Lock)] {
            let mut reader = pool.acquire().await.unwrap();
            let snapshot =
                GuardedSnapshot::before_begin(&mut reader, schema, guard, PruneGate::Shared)
                    .await
                    .unwrap();
            let mut tx = sqlx::Connection::begin_with(
                &mut *reader,
                "BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY",
            )
            .await
            .unwrap();
            snapshot.after_begin(tx.as_mut(), schema).await.unwrap();
            sqlx::query("INSERT INTO public.committed_later VALUES (1)")
                .execute(&pool)
                .await
                .unwrap();
            let count: i64 = sqlx::query_scalar("SELECT count(*) FROM public.committed_later")
                .fetch_one(tx.as_mut())
                .await
                .unwrap();
            assert_eq!(count, seen, "{guard:?}");
            snapshot.enter_gate(tx.as_mut(), schema).await.unwrap();
            tx.commit().await.unwrap();
        }
    }
}
