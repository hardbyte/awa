//! Completing a job must not cost more the more jobs its claim slot has closed.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use awa_model::insert::params_with;
use awa_model::{audited_sql, migrations, InsertOpts, JobArgs, QueueStorage, QueueStorageConfig};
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

/// How many closure batches the statements of closed connections have read.
async fn closure_batches_read(pool: &PgPool) -> Result<i64, sqlx::Error> {
    sqlx::query_scalar(audited_sql(format!(
        "SELECT COALESCE(sum(seq_tup_read + COALESCE(idx_tup_fetch, 0)), 0)::bigint
         FROM pg_stat_user_tables
         WHERE schemaname = '{SCHEMA}' AND relname LIKE 'lease_claim_closure_batches_%'"
    )))
    .fetch_one(pool)
    .await
}

#[sqlx::test(migrations = false)]
async fn completions_do_not_reread_the_closures_of_their_claim_slot(
    pool: PgPool,
) -> Result<(), Box<dyn std::error::Error + Send + Sync>> {
    const SINGLES: i64 = 100;
    const BATCHES: i64 = 100;
    const BATCH: i64 = 8;

    migrations::run(&pool).await?;
    let store = QueueStorage::new(QueueStorageConfig {
        schema: SCHEMA.into(),
        ..Default::default()
    })?;
    store.install(&pool).await?;
    // Tagged jobs take the general completion path.
    let params = (0..SINGLES + BATCHES * BATCH)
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
    store.enqueue_params_batch(&pool, &params).await?;
    let mut jobs = Vec::new();
    while jobs.len() < params.len() {
        let claimed = store
            .claim_runtime_batch(&pool, QUEUE, 500, Duration::ZERO)
            .await?;
        assert!(!claimed.is_empty());
        jobs.extend(claimed);
    }

    // One connection, so that plans made while the slot was nearly empty are
    // still in its cache when the slot has filled.
    let worker = PgPoolOptions::new()
        .max_connections(1)
        .connect_with(pool.connect_options().as_ref().clone())
        .await?;
    let before = closure_batches_read(&pool).await?;
    let (singles, batches) = jobs.split_at(SINGLES as usize);
    for batch in singles.chunks(1).chain(batches.chunks(BATCH as usize)) {
        let done = store.complete_runtime_batch(&worker, batch).await?;
        assert_eq!(done.len(), batch.len());
    }
    // A backend's counts are complete once it has gone.
    worker.close().await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    let read = closure_batches_read(&pool).await? - before;
    let jobs = jobs.len() as i64;
    assert!(
        read <= 4 * jobs,
        "completing {jobs} jobs read {read} closure batches"
    );
    Ok(())
}
