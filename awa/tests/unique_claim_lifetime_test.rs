//! How long a unique key stays claimed (#577): as long as its job is
//! retained, or until the end of a period chosen at insert.
//!
//! Requires a running Postgres instance.
//! Run with: `cargo test --package awa --test unique_claim_lifetime_test`

mod ci_timing;

use awa::model::queue_storage::{PruneOutcome, RotateOutcome};
use awa::model::unique_claims::{release_stale_unique_claims, UNIQUE_UNTIL_METADATA_KEY};
use awa::model::{admin, dlq};
use awa::{
    insert_with, AwaError, InsertOpts, JobArgs, JobRow, JobState, QueueStorage, QueueStorageConfig,
    UniqueOpts,
};
use awa_testing::setup::{database_url, pool, pool_with_url};
use ci_timing::scaled_timeout;
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

const NO_RETENTION: Duration = Duration::ZERO;
const HOUR: Duration = Duration::from_secs(3600);
const QUEUE: &str = "unique_lifetime";
const SCHEMA: &str = "awa_unique";

#[derive(Debug, Clone, Serialize, Deserialize, JobArgs)]
struct Report {
    id: i64,
}

fn unique() -> InsertOpts {
    InsertOpts {
        queue: QUEUE.to_string(),
        unique: Some(UniqueOpts::default()),
        ..Default::default()
    }
}

fn unique_in(states: &[JobState]) -> InsertOpts {
    InsertOpts {
        unique: Some(UniqueOpts {
            states: states
                .iter()
                .fold(0, |mask, s| mask | 1 << s.bit_position()),
            ..Default::default()
        }),
        ..unique()
    }
}

/// A migrated database per test, because the tests compare every claim in it.
async fn fresh_database() -> PgPool {
    static NEXT: AtomicU32 = AtomicU32::new(0);
    let name = format!(
        "awa_unique_lifetime_{}",
        NEXT.fetch_add(1, Ordering::Relaxed)
    );
    let admin = pool(1).await;
    sqlx::query(&format!("DROP DATABASE IF EXISTS {name} WITH (FORCE)"))
        .execute(&admin)
        .await
        .expect("drop an earlier run's database");
    sqlx::query(&format!("CREATE DATABASE {name}"))
        .execute(&admin)
        .await
        .expect("create database");
    let url = database_url();
    let (base, params) = url.split_once('?').unwrap_or((&url, ""));
    let (server, _) = base.rsplit_once('/').expect("a database in the URL");
    let pool = pool_with_url(&format!("{server}/{name}?{params}"), 20).await;
    awa::model::migrations::run(&pool).await.expect("migrate");
    pool
}

struct Ring {
    pool: PgPool,
    store: QueueStorage,
}

impl Ring {
    async fn new(lease_claim_receipts: bool) -> Self {
        let pool = fresh_database().await;
        let store = QueueStorage::new(QueueStorageConfig {
            schema: SCHEMA.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            lease_claim_receipts,
            ..Default::default()
        })
        .expect("store");
        store.install(&pool).await.expect("install");
        Self { pool, store }
    }

    fn pool(&self) -> &PgPool {
        &self.pool
    }

    async fn insert(&self, id: i64, opts: InsertOpts) -> Result<JobRow, AwaError> {
        insert_with(self.pool(), &Report { id }, opts).await
    }

    async fn insert_ok(&self, id: i64, opts: InsertOpts) -> i64 {
        self.insert(id, opts).await.expect("insert").id
    }

    async fn assert_duplicate(&self, id: i64, opts: InsertOpts) {
        let result = self.insert(id, opts).await;
        assert!(
            matches!(result, Err(AwaError::UniqueConflict { .. })),
            "job {id} should be refused as a duplicate, got {result:?}"
        );
    }

    async fn complete_all(&self) {
        loop {
            let claimed = self.claim().await;
            if claimed.is_empty() {
                return;
            }
            self.store
                .complete_runtime_batch(self.pool(), &claimed)
                .await
                .expect("complete");
        }
    }

    async fn claim(&self) -> Vec<awa::model::queue_storage::ClaimedRuntimeJob> {
        self.store
            .claim_runtime_batch(self.pool(), QUEUE, 100, Duration::from_secs(30))
            .await
            .expect("claim")
    }

    /// Turn the ring once, pruning each slot as it becomes the oldest.
    /// Returns how many times failed jobs were carried forward.
    async fn turn(&self, failed_retention: Duration) -> u64 {
        let mut carried = 0;
        for _ in 0..4 {
            match self.store.rotate(self.pool()).await.expect("rotate") {
                RotateOutcome::Rotated { .. } => {}
                other => panic!("{other:?}"),
            }
            match self.prune(failed_retention).await {
                PruneOutcome::Pruned {
                    carried_failed_rows,
                    ..
                } => carried += carried_failed_rows,
                // The oldest slot is empty.
                PruneOutcome::Noop => {}
                other => panic!("{other:?}"),
            }
        }
        carried
    }

    async fn prune(&self, failed_retention: Duration) -> PruneOutcome {
        let deadline = Instant::now() + scaled_timeout(Duration::from_secs(5));
        loop {
            let outcome = self
                .store
                .prune_oldest(self.pool(), failed_retention)
                .await
                .expect("prune");
            if !matches!(outcome, PruneOutcome::Blocked { .. }) || Instant::now() > deadline {
                return outcome;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// The `job_id` of every claim, in ascending order.
    async fn owners(&self) -> Vec<i64> {
        sqlx::query_scalar("SELECT job_id FROM awa.job_unique_claims ORDER BY job_id")
            .fetch_all(self.pool())
            .await
            .expect("owners")
    }

    /// `(scanned, orphaned, expired)` of one whole pass.
    async fn sweep(&self, dry_run: bool) -> (i64, i64, i64) {
        let mut totals = (0, 0, 0);
        let mut after = None;
        loop {
            let batch = release_stale_unique_claims(self.pool(), after.as_deref(), 2, dry_run)
                .await
                .expect("sweep");
            totals.0 += batch.scanned;
            totals.1 += batch.orphaned;
            totals.2 += batch.expired;
            after = batch.next;
            if after.is_none() {
                return totals;
            }
        }
    }
}

fn assert_pruned(outcome: PruneOutcome) {
    assert!(
        matches!(outcome, PruneOutcome::Pruned { .. }),
        "{outcome:?}"
    );
}

#[tokio::test]
async fn pruning_a_completed_job_releases_its_key() {
    for receipts in [false, true] {
        let ring = Ring::new(receipts).await;
        ring.insert_ok(1, unique()).await;
        ring.complete_all().await;
        ring.assert_duplicate(1, unique()).await;

        ring.turn(HOUR).await;
        assert_eq!(ring.owners().await, [] as [i64; 0], "receipts: {receipts}");
        let second = ring.insert_ok(1, unique()).await;
        ring.assert_duplicate(1, unique()).await;
        assert_eq!(ring.owners().await, [second]);
    }
}

/// Releasing keys reads the slot's jobs together. A probe per finished job
/// would keep the slot's writers waiting for seconds on a large slot.
#[tokio::test]
async fn releasing_keys_does_not_probe_every_finished_job() {
    let ring = Ring::new(true).await;
    let plain = InsertOpts {
        unique: None,
        ..unique()
    };
    for id in 0..300 {
        ring.insert_ok(id, plain.clone()).await;
    }
    ring.insert_ok(300, unique()).await;
    ring.complete_all().await;
    assert!(matches!(
        ring.store.rotate(ring.pool()).await.expect("rotate"),
        RotateOutcome::Rotated { .. }
    ));

    // One connection, so that the statistics it flushes are the prune's.
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect_with(ring.pool().connect_options().as_ref().clone())
        .await
        .expect("connect");
    let scans = || async {
        sqlx::query("SELECT pg_stat_force_next_flush()")
            .execute(&pool)
            .await
            .expect("flush statistics");
        sqlx::query_scalar::<_, i64>(
            "SELECT sum(seq_scan + COALESCE(idx_scan, 0))::bigint \
             FROM pg_stat_all_tables \
             WHERE schemaname = $1 AND relname LIKE 'ready_entries_%'",
        )
        .bind(SCHEMA)
        .fetch_one(&pool)
        .await
        .expect("read statistics")
    };
    let before = scans().await;
    let outcome = ring
        .store
        .prune_oldest(&pool, NO_RETENTION)
        .await
        .expect("prune");
    assert!(
        matches!(outcome, PruneOutcome::Pruned { .. }),
        "{outcome:?}"
    );
    let used = scans().await - before;
    assert!(used < 100, "prune scanned the ready rows {used} times");
    assert!(ring.owners().await.is_empty());
}

#[tokio::test]
async fn a_period_outlives_the_pruned_job() {
    for receipts in [false, true] {
        let ring = Ring::new(receipts).await;
        let day = Duration::from_secs(365 * 86_400);
        let opts = || unique().unique_for_period(UniqueOpts::default(), day);
        ring.insert_ok(1, opts()).await;
        ring.complete_all().await;
        ring.turn(HOUR).await;

        let until = opts().metadata[UNIQUE_UNTIL_METADATA_KEY]
            .as_i64()
            .expect("until");
        assert_eq!(ring.owners().await, [-until], "receipts: {receipts}");
        ring.assert_duplicate(1, opts()).await;
        // The period is part of the key.
        ring.insert_ok(1, unique()).await;

        // Another turn of the ring and a sweep leave the hold alone.
        ring.complete_all().await;
        ring.turn(HOUR).await;
        assert_eq!(ring.sweep(false).await, (1, 0, 0));
        ring.assert_duplicate(1, opts()).await;

        // Once the period has ended, the sweep deletes the hold.
        sqlx::query("UPDATE awa.job_unique_claims SET job_id = -1")
            .execute(ring.pool())
            .await
            .expect("expire");
        assert_eq!(ring.sweep(true).await, (1, 0, 1));
        assert_eq!(ring.sweep(false).await, (1, 0, 1));
        ring.insert_ok(1, opts()).await;
    }
}

#[tokio::test]
async fn an_ended_or_malformed_period_does_not_hold_a_pruned_key() {
    let ring = Ring::new(true).await;
    for (id, until) in [
        serde_json::json!(1),
        serde_json::json!("tomorrow"),
        serde_json::json!(-1e300),
        serde_json::json!({}),
    ]
    .into_iter()
    .enumerate()
    {
        let metadata = serde_json::json!({ UNIQUE_UNTIL_METADATA_KEY: until });
        ring.insert_ok(
            id as i64,
            InsertOpts {
                metadata,
                ..unique()
            },
        )
        .await;
    }
    ring.complete_all().await;
    ring.turn(HOUR).await;
    assert_eq!(ring.owners().await, [] as [i64; 0]);
}

#[tokio::test]
async fn a_cancelled_job_releases_its_period() {
    let ring = Ring::new(true).await;
    let opts = || unique().unique_for_period(UniqueOpts::default(), Duration::from_secs(1 << 30));
    let id = ring.insert_ok(1, opts()).await;
    admin::cancel(ring.pool(), id).await.expect("cancel");
    ring.insert_ok(1, opts()).await;
}

#[tokio::test]
async fn a_failed_job_keeps_its_key_while_it_is_retained() {
    for receipts in [false, true] {
        let ring = Ring::new(receipts).await;
        let opts = || unique_in(&[JobState::Available, JobState::Running, JobState::Failed]);
        let id = ring.insert_ok(1, opts()).await;
        let claimed = ring.claim().await;
        ring.store
            .fail_terminal(ring.pool(), id, claimed[0].job.run_lease, "boom", None)
            .await
            .expect("fail")
            .expect("failed");

        // Carried from beside its ready row, then as a self-contained row.
        for _ in 0..2 {
            assert!(ring.turn(HOUR).await > 0, "receipts: {receipts}");
            assert_eq!(ring.sweep(false).await, (1, 0, 0));
            assert_eq!(ring.owners().await, [id]);
            ring.assert_duplicate(1, opts()).await;
        }
        ring.turn(NO_RETENTION).await;
        assert_eq!(ring.owners().await, [] as [i64; 0]);
        ring.insert_ok(1, opts()).await;
    }
}

#[tokio::test]
async fn a_job_that_moved_on_keeps_its_key_when_its_old_slot_is_pruned() {
    for receipts in [false, true] {
        let ring = Ring::new(receipts).await;
        let opts = || {
            unique_in(&[
                JobState::Available,
                JobState::Running,
                JobState::Retryable,
                JobState::Failed,
            ])
        };
        let retrying = ring.insert_ok(1, opts()).await;
        let revived = ring.insert_ok(2, opts()).await;
        for claimed in ring.claim().await {
            let lease = claimed.job.run_lease;
            if claimed.job.id == retrying {
                ring.store
                    .retry_after(ring.pool(), retrying, lease, HOUR, None)
                    .await
                    .expect("retry")
                    .expect("retryable");
            } else {
                ring.store
                    .fail_terminal(ring.pool(), revived, lease, "boom", None)
                    .await
                    .expect("fail")
                    .expect("failed");
            }
        }
        ring.store.rotate(ring.pool()).await.expect("rotate");
        ring.store
            .retry_job(ring.pool(), revived)
            .await
            .expect("revive")
            .expect("revived");
        assert_pruned(ring.prune(NO_RETENTION).await);

        assert_eq!(
            ring.owners().await,
            [retrying, revived],
            "receipts: {receipts}"
        );
        assert_eq!(ring.sweep(false).await, (2, 0, 0));
        ring.assert_duplicate(1, opts()).await;
        ring.assert_duplicate(2, opts()).await;
    }
}

#[tokio::test]
async fn a_key_another_job_has_taken_survives_the_first_jobs_prune() {
    for receipts in [false, true] {
        let ring = Ring::new(receipts).await;
        let opts = || unique_in(&[JobState::Available, JobState::Running]);
        ring.insert_ok(1, opts()).await;
        ring.complete_all().await;
        ring.store.rotate(ring.pool()).await.expect("rotate");
        let second = ring.insert_ok(1, opts()).await;

        assert_pruned(ring.prune(HOUR).await);
        assert_eq!(ring.owners().await, [second], "receipts: {receipts}");
        ring.assert_duplicate(1, opts()).await;
    }
}

#[tokio::test]
async fn a_locked_claim_blocks_the_prune_until_it_is_free() {
    let ring = Ring::new(true).await;
    let id = ring.insert_ok(1, unique()).await;
    ring.complete_all().await;
    ring.store.rotate(ring.pool()).await.expect("rotate");

    let mut holder = ring.pool().begin().await.expect("begin");
    sqlx::query("SELECT 1 FROM awa.job_unique_claims FOR UPDATE")
        .execute(&mut *holder)
        .await
        .expect("lock the claim");
    let blocked = ring
        .store
        .prune_oldest(ring.pool(), HOUR)
        .await
        .expect("prune");
    assert!(
        matches!(blocked, PruneOutcome::Blocked { .. }),
        "{blocked:?}"
    );
    assert!(
        admin::get_job(ring.pool(), id).await.is_ok(),
        "a blocked prune removes nothing"
    );
    holder.rollback().await.expect("rollback");

    assert_pruned(ring.prune(HOUR).await);
    assert_eq!(ring.owners().await, [] as [i64; 0]);
}

/// The claims older versions left behind, among jobs in every place a job can
/// live, in two schemas.
#[tokio::test]
async fn the_sweep_deletes_only_claims_without_a_job() {
    let ring = Ring::new(false).await;
    let everywhere = || InsertOpts {
        unique: Some(UniqueOpts {
            states: 0xff,
            ..Default::default()
        }),
        ..unique()
    };
    let completed = ring.insert_ok(1, everywhere()).await;
    ring.complete_all().await;
    let dead = ring.insert_ok(2, everywhere()).await;
    let claimed = ring.claim().await;
    ring.store
        .fail_terminal(ring.pool(), dead, claimed[0].job.run_lease, "boom", None)
        .await
        .expect("fail")
        .expect("failed");
    dlq::move_failed_to_dlq(ring.pool(), dead, "test")
        .await
        .expect("dlq")
        .expect("moved");
    let running = ring.insert_ok(3, everywhere()).await;
    assert_eq!(ring.claim().await.len(), 1);
    let scheduled = ring
        .insert_ok(
            4,
            InsertOpts {
                run_at: Some(chrono::Utc::now() + chrono::Duration::days(1)),
                ..everywhere()
            },
        )
        .await;
    let available = ring.insert_ok(5, everywhere()).await;

    let other = QueueStorage::new(QueueStorageConfig {
        schema: "awa_other".to_string(),
        queue_slot_count: 4,
        ..Default::default()
    })
    .expect("other store");
    other.prepare_schema(ring.pool()).await.expect("other");
    sqlx::query("SELECT setval('awa_other.job_id_seq', 900000)")
        .execute(ring.pool())
        .await
        .expect("setval");
    other
        .enqueue_params_batch(
            ring.pool(),
            &[awa::InsertParams {
                kind: "other".to_string(),
                args: serde_json::json!({}),
                opts: everywhere(),
            }],
        )
        .await
        .expect("enqueue in the other schema");

    let live = ring.owners().await;
    assert_eq!(live[..5], [completed, dead, running, scheduled, available]);
    assert_eq!(live.len(), 6);
    sqlx::query(
        "INSERT INTO awa.job_unique_claims (unique_key, job_id)
         SELECT decode(md5(n::text), 'hex'), 1000000 + n FROM generate_series(1, 7) AS n",
    )
    .execute(ring.pool())
    .await
    .expect("orphans");

    assert_eq!(ring.sweep(true).await, (13, 7, 0));
    assert_eq!(ring.owners().await.len(), 13, "a dry run deletes nothing");
    assert_eq!(ring.sweep(false).await, (13, 7, 0));
    assert_eq!(ring.owners().await, live);
}

/// A snapshot from before a prune's TRUNCATE sees neither the old copy of a
/// carried row nor the new one, so the sweep must not read around the prune.
#[tokio::test]
async fn the_sweep_gives_up_while_a_prune_holds_a_slot() {
    let ring = Ring::new(true).await;
    ring.insert_ok(1, unique()).await;
    let mut prune = ring.pool().begin().await.expect("begin");
    sqlx::query("LOCK TABLE awa_unique.done_entries_2 IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *prune)
        .await
        .expect("lock");
    let result = release_stale_unique_claims(ring.pool(), None, 10, false).await;
    let Err(AwaError::Database(err)) = result else {
        panic!("expected a lock timeout, got {result:?}");
    };
    assert_eq!(
        err.as_database_error().and_then(|e| e.code()).as_deref(),
        Some("55P03")
    );
}

#[tokio::test]
async fn the_sweep_refuses_a_schema_it_cannot_trust() {
    let ring = Ring::new(true).await;
    ring.insert_ok(1, unique()).await;
    sqlx::raw_sql(
        "CREATE SCHEMA hidden_ring;
         CREATE TABLE hidden_ring.queue_ring_state (x int);
         CREATE VIEW hidden_ring.ready_entries AS SELECT 1::bigint AS job_id;",
    )
    .execute(ring.pool())
    .await
    .expect("schema");
    let result = release_stale_unique_claims(ring.pool(), None, 10, false).await;
    assert!(
        matches!(&result, Err(AwaError::Validation(m)) if m.contains("hidden_ring")),
        "{result:?}"
    );
}

/// Producers fight over a few keys while jobs complete and fail, the ring
/// turns and the sweep runs. At every moment each retained job whose mask
/// names its state owns its key, and when all is pruned no claim is left.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn claims_match_retained_jobs_under_load() {
    let ring = Arc::new(Ring::new(true).await);
    let opts = || {
        unique_in(&[
            JobState::Available,
            JobState::Running,
            JobState::Completed,
            JobState::Failed,
        ])
    };
    let stop = Arc::new(AtomicBool::new(false));
    let mut tasks = Vec::new();
    for producer in 0..4_i64 {
        let (ring, stop) = (ring.clone(), stop.clone());
        tasks.push(tokio::spawn(async move {
            let (mut inserted, mut n) = (0_u64, producer);
            while !stop.load(Ordering::Relaxed) {
                n += 1;
                match ring.insert(n % 7, opts()).await {
                    Ok(_) => inserted += 1,
                    Err(AwaError::UniqueConflict { .. }) => {}
                    Err(err) => panic!("insert: {err}"),
                }
            }
            inserted
        }));
    }
    {
        let (ring, stop) = (ring.clone(), stop.clone());
        tasks.push(tokio::spawn(async move {
            while !stop.load(Ordering::Relaxed) {
                for claimed in ring.claim().await {
                    if claimed.job.id % 3 == 0 {
                        ring.store
                            .fail_terminal(
                                ring.pool(),
                                claimed.job.id,
                                claimed.job.run_lease,
                                "boom",
                                None,
                            )
                            .await
                            .expect("fail");
                    } else {
                        ring.store
                            .complete_runtime_batch(ring.pool(), std::slice::from_ref(&claimed))
                            .await
                            .expect("complete");
                    }
                }
            }
            0
        }));
    }
    {
        let (ring, stop) = (ring.clone(), stop.clone());
        tasks.push(tokio::spawn(async move {
            while !stop.load(Ordering::Relaxed) {
                let result = release_stale_unique_claims(ring.pool(), None, 100, false).await;
                match result {
                    Ok(batch) => assert_eq!(batch.orphaned, 0, "nothing should be orphaned"),
                    Err(AwaError::Database(err)) => assert_eq!(
                        err.as_database_error().and_then(|e| e.code()).as_deref(),
                        Some("55P03"),
                        "{err}"
                    ),
                    Err(err) => panic!("sweep: {err}"),
                }
            }
            0
        }));
    }

    // A slow machine may need longer than the load window to prune three times.
    let started = Instant::now();
    let give_up = scaled_timeout(Duration::from_secs(20));
    let mut pruned = 0;
    let mut turn = 0;
    while started.elapsed() < Duration::from_secs(8) || (pruned < 3 && started.elapsed() < give_up)
    {
        turn += 1;
        ring.store.rotate(ring.pool()).await.expect("rotate");
        // Every other prune carries the failed jobs forward.
        let retention = if turn % 2 == 0 { HOUR } else { NO_RETENTION };
        if let PruneOutcome::Pruned { .. } = ring
            .store
            .prune_oldest(ring.pool(), retention)
            .await
            .expect("prune")
        {
            pruned += 1;
        }
        let (unowned, doubled): (i64, i64) = sqlx::query_as(
            "SELECT
                count(*) FILTER (WHERE claims.job_id IS NULL),
                count(*) - count(DISTINCT jobs.unique_key)
             FROM awa.jobs AS jobs
             LEFT JOIN awa.job_unique_claims AS claims
               ON claims.unique_key = jobs.unique_key AND claims.job_id = jobs.id",
        )
        .fetch_one(ring.pool())
        .await
        .expect("compare");
        assert_eq!((unowned, doubled), (0, 0));
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    stop.store(true, Ordering::Relaxed);
    let mut inserted = 0;
    for task in tasks {
        inserted += task.await.expect("task");
    }
    assert!(pruned >= 3, "only {pruned} prunes");
    assert!(inserted > 7, "keys must be reused, inserted {inserted}");

    ring.complete_all().await;
    for _ in 0..8 {
        ring.store.rotate(ring.pool()).await.expect("rotate");
        ring.prune(NO_RETENTION).await;
    }
    assert_eq!(ring.owners().await, [] as [i64; 0]);
}
