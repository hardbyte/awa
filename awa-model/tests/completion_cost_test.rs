//! Completing a job must not cost more the more jobs its claim slot has closed,
//! and must not read other claim slots.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use awa_model::insert::params_with;
use awa_model::queue_storage::{ClaimHeartbeatRef, ClaimedRuntimeJob};
use awa_model::{migrations, InsertOpts, JobArgs, QueueStorage, QueueStorageConfig};
use serde::{Deserialize, Serialize};
use sqlx::postgres::PgPoolOptions;
use sqlx::PgPool;
use std::time::Duration;

const SCHEMA: &str = "completion_cost";
const QUEUE: &str = "work";

#[derive(Debug, Serialize, Deserialize)]
struct Work {
    n: i64,
}

impl JobArgs for Work {
    fn kind() -> &'static str {
        "work"
    }
}

type TestResult<T> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

/// Installs queue storage whose closure batches are never vacuumed or analyzed
/// in the background, so that the planner sees the same statistics in every run.
async fn install(pool: &PgPool) -> TestResult<QueueStorage> {
    migrations::run(pool).await?;
    let store = QueueStorage::new(QueueStorageConfig {
        schema: SCHEMA.into(),
        ..Default::default()
    })?;
    store.install(pool).await?;
    for slot in 0..store.claim_slot_count() {
        sqlx::raw_sql(&format!(
            "ALTER TABLE {SCHEMA}.lease_claim_closure_batches_{slot} SET (autovacuum_enabled = off)"
        ))
        .execute(pool)
        .await?;
    }
    Ok(store)
}

/// Enqueues and claims `count` jobs with a tag, which take the general
/// completion path.
async fn claim_tagged(
    store: &QueueStorage,
    pool: &PgPool,
    count: i64,
) -> TestResult<Vec<ClaimedRuntimeJob>> {
    let params = (0..count)
        .map(|n| {
            params_with(
                &Work { n },
                InsertOpts {
                    queue: QUEUE.into(),
                    tags: vec!["tag".into()],
                    ..Default::default()
                },
            )
        })
        .collect::<Result<Vec<_>, _>>()?;
    store.enqueue_params_batch(pool, &params).await?;
    let mut jobs = Vec::new();
    while jobs.len() < params.len() {
        let claimed = store
            .claim_runtime_batch(pool, QUEUE, 500, Duration::ZERO)
            .await?;
        assert!(!claimed.is_empty());
        jobs.extend(claimed);
    }
    Ok(jobs)
}

/// One connection, so that it keeps the plans it has made.
async fn worker_pool(pool: &PgPool) -> Result<PgPool, sqlx::Error> {
    PgPoolOptions::new()
        .max_connections(1)
        .connect_with(pool.connect_options().as_ref().clone())
        .await
}

/// How many rows the statements of closed connections have read from the
/// closure batches of the claim slots that match `slots`, a regular expression.
async fn closure_batches_read(pool: &PgPool, slots: &str) -> Result<i64, sqlx::Error> {
    sqlx::query_scalar(&format!(
        "SELECT COALESCE(sum(seq_tup_read + COALESCE(idx_tup_fetch, 0)), 0)::bigint
         FROM pg_stat_user_tables
         WHERE schemaname = '{SCHEMA}'
           AND relname ~ '^lease_claim_closure_batches_{slots}$'"
    ))
    .fetch_one(pool)
    .await
}

/// Closes `worker`, because a backend's counts are complete once it has gone.
async fn finish(worker: PgPool) {
    worker.close().await;
    tokio::time::sleep(Duration::from_millis(500)).await;
}

#[sqlx::test(migrations = false)]
async fn completions_do_not_reread_the_closures_of_their_claim_slot(
    pool: PgPool,
) -> TestResult<()> {
    const SINGLES: usize = 100;
    const BATCH: usize = 8;

    let store = install(&pool).await?;
    let jobs = claim_tagged(&store, &pool, 900).await?;

    // Plans made while the slot was nearly empty are still cached when it has
    // filled.
    let worker = worker_pool(&pool).await?;
    let before = closure_batches_read(&pool, "[0-9]+").await?;
    let (singles, batches) = jobs.split_at(SINGLES);
    for batch in singles.chunks(1).chain(batches.chunks(BATCH)) {
        let done = store.complete_runtime_batch(&worker, batch).await?;
        assert_eq!(done.len(), batch.len());
    }
    finish(worker).await;
    let read = closure_batches_read(&pool, "[0-9]+").await? - before;
    let jobs = jobs.len() as i64;
    assert!(
        read <= 4 * jobs,
        "completing {jobs} jobs read {read} closure batches"
    );
    Ok(())
}

/// A plan made while the slots were empty reads whole tables, so it must not
/// read those of the other slots.
#[sqlx::test(migrations = false)]
async fn completions_and_heartbeats_read_no_other_claim_slot(pool: PgPool) -> TestResult<()> {
    const BATCH: usize = 8;

    let store = install(&pool).await?;
    sqlx::raw_sql("ANALYZE").execute(&pool).await?;
    let worker = worker_pool(&pool).await?;
    let heartbeat = async |jobs: &[ClaimedRuntimeJob]| -> TestResult<()> {
        let refs: Vec<_> = jobs
            .iter()
            .map(|job| {
                ClaimHeartbeatRef::from_claim(job.job.id, job.job.run_lease, &job.claim)
                    .expect("compact claim")
            })
            .collect();
        assert_eq!(
            store.heartbeat_claims_batch(&worker, &refs).await?,
            refs.len()
        );
        Ok(())
    };
    // PostgreSQL settles on a generic plan after five executions.
    for jobs in claim_tagged(&store, &pool, 64).await?.chunks(BATCH) {
        heartbeat(jobs).await?;
        store.complete_runtime_batch(&worker, jobs).await?;
    }
    // The worker reports those reads of slot 0 late, so the check leaves it out.
    store.rotate_claims(&pool).await?;
    let filler = worker_pool(&pool).await?;
    for _ in 0..2 {
        for jobs in claim_tagged(&store, &filler, 400).await?.chunks(BATCH) {
            store.complete_runtime_batch(&filler, jobs).await?;
        }
        store.rotate_claims(&filler).await?;
    }
    finish(filler).await;

    let jobs = claim_tagged(&store, &pool, 64).await?;
    assert!(jobs.iter().all(|job| job.claim.claim_slot == 3));
    let before = closure_batches_read(&pool, "[12]").await?;
    for jobs in jobs.chunks(BATCH) {
        heartbeat(jobs).await?;
        let done = store.complete_runtime_batch(&worker, jobs).await?;
        assert_eq!(done.len(), jobs.len());
    }
    finish(worker).await;
    let read = closure_batches_read(&pool, "[12]").await? - before;
    assert_eq!(read, 0, "read {read} closure batches of other claim slots");
    Ok(())
}
