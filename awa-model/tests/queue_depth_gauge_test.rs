//! `awa.queue.depth{state="available"}` on queue storage counts jobs, not the
//! sequence positions a rolled-back insert or a server crash leaves unused.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use awa_model::queue_storage::{queue_signals_sql, QueueSignalReads};
use awa_model::{audited_sql, migrations, QueueStorage, QueueStorageConfig};
use sqlx::PgPool;

type TestResult = Result<(), Box<dyn std::error::Error>>;

const QUEUE: &str = "depth_gauge";

async fn setup(pool: &PgPool) -> Result<QueueStorage, Box<dyn std::error::Error>> {
    migrations::run(pool).await?;
    let store = QueueStorage::new(QueueStorageConfig::default())?;
    store.install(pool).await?;
    Ok(store)
}

/// The available depth and lag that the maintenance leader records.
async fn gauge(pool: &PgPool) -> Result<(i64, Option<f64>), sqlx::Error> {
    sqlx::query_as(audited_sql(format!(
        "{} SELECT available, lag_seconds FROM signals WHERE queue = $1",
        queue_signals_sql("awa", QueueSignalReads::Gauge)
    )))
    .bind(QUEUE)
    .fetch_one(pool)
    .await
}

/// Moves the enqueue sequences of `priority` on without inserting a job, as a
/// restart after a crash does.
async fn skip_positions(pool: &PgPool, priority: i16, count: i64) -> TestResult {
    let moved = sqlx::query(
        "SELECT setval(format('awa.%I', seq_name)::regclass,
                       awa.sequence_next_value(seq_name) + $3 - 1)
         FROM awa.queue_enqueue_heads WHERE queue = $1 AND priority = $2",
    )
    .bind(QUEUE)
    .bind(priority)
    .bind(count)
    .execute(pool)
    .await?;
    assert!(moved.rows_affected() > 0, "the lane exists");
    Ok(())
}

async fn claim_all(pool: &PgPool, store: &QueueStorage) -> TestResult {
    while !store.claim_batch(pool, QUEUE, 100).await?.is_empty() {}
    Ok(())
}

async fn tombstone_all(pool: &PgPool) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO awa.ready_tombstones
             (ready_slot, ready_generation, queue, priority, enqueue_shard, lane_seq, job_id)
         SELECT ready_slot, ready_generation, queue, priority, enqueue_shard, lane_seq, job_id
         FROM awa.ready_entries WHERE queue = $1
         ON CONFLICT DO NOTHING",
    )
    .bind(QUEUE)
    .execute(pool)
    .await?;
    Ok(())
}

#[sqlx::test(migrations = false)]
async fn a_sequence_gap_in_a_drained_lane_is_not_a_waiting_job(pool: PgPool) -> TestResult {
    let store = setup(&pool).await?;
    for priority in [1, 2] {
        store.enqueue_batch(&pool, QUEUE, priority, 3).await?;
    }
    claim_all(&pool, &store).await?;
    assert_eq!(gauge(&pool).await?, (0, None), "drained");

    skip_positions(&pool, 1, 32).await?;
    skip_positions(&pool, 2, 32).await?;
    // No claim passes the gap, because no later job is committed.
    claim_all(&pool, &store).await?;
    assert_eq!(gauge(&pool).await?, (0, None), "drained, after the gaps");

    store.enqueue_batch(&pool, QUEUE, 1, 1).await?;
    let (available, lag) = gauge(&pool).await?;
    assert_eq!(available, 1, "a job behind the gap");
    assert!(lag.is_some());

    claim_all(&pool, &store).await?;
    assert_eq!(gauge(&pool).await?, (0, None), "drained again");
    Ok(())
}

#[sqlx::test(migrations = false)]
async fn only_committed_jobs_count(pool: PgPool) -> TestResult {
    let store = setup(&pool).await?;
    store.enqueue_batch(&pool, QUEUE, 2, 2).await?;

    let mut tx = pool.begin().await?;
    sqlx::query("SELECT awa.insert_job('noop', $1) FROM generate_series(1, 50)")
        .bind(QUEUE)
        .execute(&mut *tx)
        .await?;
    assert_eq!(gauge(&pool).await?.0, 2, "while the insert is open");
    tx.rollback().await?;
    assert_eq!(gauge(&pool).await?.0, 2, "after it rolled back");

    // Positions between two waiting jobs still count, so the depth is an
    // upper bound.
    store.enqueue_batch(&pool, QUEUE, 2, 1).await?;
    assert_eq!(gauge(&pool).await?.0, 53);
    assert_eq!(store.queue_counts(&pool, QUEUE).await?.available, 3);
    Ok(())
}

/// A backlog that starts in an older ring slot, partly claimed, is counted
/// through to the newest one, and cancelled jobs are not once none waits.
#[sqlx::test(migrations = false)]
async fn a_backlog_over_several_ring_slots_is_counted_whole(pool: PgPool) -> TestResult {
    let store = setup(&pool).await?;
    for _ in 0..3 {
        store.enqueue_batch(&pool, QUEUE, 2, 10).await?;
        store.rotate(&pool).await?;
    }
    let slots: i64 = sqlx::query_scalar(
        "SELECT count(DISTINCT ready_slot) FROM awa.ready_segments WHERE queue = $1",
    )
    .bind(QUEUE)
    .fetch_one(&pool)
    .await?;
    assert_eq!(slots, 3);
    assert_eq!(gauge(&pool).await?.0, 30);

    let claimed = store.claim_batch(&pool, QUEUE, 4).await?.len() as i64;
    assert_eq!(claimed, 4);
    assert_eq!(gauge(&pool).await?.0, 26);
    assert_eq!(store.queue_counts(&pool, QUEUE).await?.available, 26);

    tombstone_all(&pool).await?;
    assert_eq!(
        gauge(&pool).await?,
        (0, None),
        "every waiting job cancelled"
    );
    Ok(())
}
