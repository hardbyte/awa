//! A drain cancels the jobs that were there when it started, including those
//! that change state while it runs, and leaves later ones alone.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use awa::model::bulk::BulkCursor;
use awa::{AwaError, JobArgs, JobState, QueueStorage, QueueStorageConfig, UniqueOpts};
use awa_model::{admin, insert_with, InsertOpts};
use awa_testing::setup;
use serde::{Deserialize, Serialize};
use sqlx::{PgConnection, PgPool};
use std::time::Duration;
use tokio::task::JoinHandle;
use uuid::Uuid;

const QUEUE: &str = "drained";

#[derive(Debug, Serialize, Deserialize, JobArgs)]
struct DrainedJob {
    n: i64,
}

async fn insert(pool: &PgPool, n: i64, opts: InsertOpts) -> i64 {
    let opts = InsertOpts {
        queue: QUEUE.into(),
        ..opts
    };
    insert_with(pool, &DrainedJob { n }, opts).await.unwrap().id
}

async fn state(pool: &PgPool, id: i64) -> JobState {
    admin::get_job(pool, id).await.unwrap().state
}

/// A scheduled job whose unique claim is locked by `holder`. A drain stops in
/// its pass over scheduled jobs until `holder` ends.
async fn insert_held_scheduled(pool: &PgPool, holder: &mut PgConnection) -> i64 {
    let id = insert(
        pool,
        0,
        InsertOpts {
            run_at: Some(chrono::Utc::now() + Duration::from_secs(3600)),
            unique: Some(UniqueOpts {
                by_args: true,
                ..Default::default()
            }),
            ..Default::default()
        },
    )
    .await;
    let held = sqlx::query("SELECT 1 FROM awa.job_unique_claims WHERE job_id = $1 FOR UPDATE")
        .bind(id)
        .execute(holder)
        .await
        .unwrap();
    assert_eq!(held.rows_affected(), 1);
    id
}

/// Wait until a session waits for a lock that `holder` has.
async fn wait_until_blocked(pool: &PgPool, holder: i32) {
    tokio::time::timeout(Duration::from_secs(30), async {
        while !sqlx::query_scalar::<_, bool>(
            "SELECT EXISTS (SELECT 1 FROM pg_stat_activity
                            WHERE $1 = ANY(pg_blocking_pids(pid)))",
        )
        .bind(holder)
        .fetch_one(pool)
        .await
        .unwrap()
        {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the drain reaches the held job");
}

async fn backend_pid(conn: &mut PgConnection) -> i32 {
    sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(conn)
        .await
        .unwrap()
}

/// The drain reads how far each lane goes after its pass over scheduled jobs,
/// so an available job enqueued during that pass is within the lane's range.
#[tokio::test]
async fn a_job_enqueued_during_a_drain_is_left_alone() {
    let pool = setup::fresh_queue_storage("awa_drain_queue_1").await;
    let pool = &pool;
    let mut holder = pool.begin().await.unwrap();
    let holder_pid = backend_pid(&mut holder).await;
    let scheduled = insert_held_scheduled(pool, &mut holder).await;
    let before = insert(pool, 1, InsertOpts::default()).await;

    let drain = tokio::spawn({
        let pool = pool.clone();
        async move { admin::drain_queue(&pool, QUEUE).await }
    });
    wait_until_blocked(pool, holder_pid).await;
    let during = insert(pool, 2, InsertOpts::default()).await;
    holder.rollback().await.unwrap();

    assert_eq!(drain.await.unwrap().unwrap(), 2);
    assert_eq!(state(pool, scheduled).await, JobState::Cancelled);
    assert_eq!(state(pool, before).await, JobState::Cancelled);
    assert_eq!(state(pool, during).await, JobState::Available);

    // The claim cursor stopped before the job that was left.
    let store = QueueStorage::new(QueueStorageConfig::default()).unwrap();
    let claimed = store
        .claim_runtime_batch(pool, QUEUE, 10, Duration::from_secs(60))
        .await
        .unwrap();
    let claimed: Vec<i64> = claimed.iter().map(|job| job.job.id).collect();
    assert_eq!(claimed, [during]);
}

/// A job that waits for the returned callback.
async fn insert_waiting(pool: &PgPool, n: i64, timeout: Duration) -> (i64, Uuid) {
    let store = QueueStorage::new(QueueStorageConfig::default()).unwrap();
    let id = insert(pool, n, InsertOpts::default()).await;
    let claimed = store
        .claim_runtime_batch(pool, QUEUE, 1, Duration::from_secs(60))
        .await
        .unwrap();
    assert_eq!(claimed[0].job.id, id);
    let run_lease = claimed[0].job.run_lease;
    let callback = store
        .register_callback(pool, id, run_lease, timeout)
        .await
        .unwrap();
    assert!(store
        .enter_callback_wait(pool, id, run_lease, callback)
        .await
        .unwrap());
    (id, callback)
}

/// The drain reads which jobs wait for a callback, then cancels them. A
/// callback can resume one in between, and its handler runs on.
#[tokio::test]
async fn a_job_whose_callback_resumes_it_during_a_drain_keeps_running() {
    let pool = setup::fresh_queue_storage("awa_drain_queue_2").await;
    let pool = &pool;
    let (resumed, callback) = insert_waiting(pool, 1, Duration::from_secs(3600)).await;
    let mut tx = pool.begin().await.unwrap();
    admin::resume_external_in_tx(&mut tx, callback, None, None)
        .await
        .unwrap();

    let drain = tokio::spawn({
        let pool = pool.clone();
        async move { admin::drain_queue(&pool, QUEUE).await }
    });
    // Until the callback commits, the drain sees the job waiting.
    tokio::time::sleep(Duration::from_secs(1)).await;
    tx.commit().await.unwrap();

    assert_eq!(drain.await.unwrap().unwrap(), 0);
    assert_eq!(state(pool, resumed).await, JobState::Running);
}

/// The same for the batched drain behind the CLI, `awa serve` and Python. It
/// is busy, and stays in its pass over waiting jobs, while the callback is
/// open.
#[tokio::test]
async fn a_job_whose_callback_resumes_it_during_a_batched_drain_keeps_running() {
    let pool = setup::fresh_queue_storage("awa_drain_queue_9").await;
    let pool = &pool;
    let (first, _) = insert_waiting(pool, 1, Duration::from_secs(3600)).await;
    let (resumed, callback) = insert_waiting(pool, 2, Duration::from_secs(3600)).await;
    let (last, _) = insert_waiting(pool, 3, Duration::from_secs(3600)).await;
    let mut tx = pool.begin().await.unwrap();
    admin::resume_external_in_tx(&mut tx, callback, None, None)
        .await
        .unwrap();

    let batch = admin::drain_queue_batch(pool, QUEUE, 10, BulkCursor::default())
        .await
        .unwrap();
    assert_eq!((batch.count, batch.busy, batch.cursor.stage), (2, false, 0));
    assert!(batch.cursor.after_job_id < resumed);
    let held = admin::drain_queue_batch(pool, QUEUE, 10, batch.cursor)
        .await
        .unwrap();
    assert_eq!((held.count, held.busy), (0, true));
    assert_eq!(held.cursor, batch.cursor);
    tx.commit().await.unwrap();

    let rest = admin::drain_queue_batch(pool, QUEUE, 10, held.cursor)
        .await
        .unwrap();
    assert_eq!((rest.count, rest.done), (0, true));
    assert_eq!(state(pool, first).await, JobState::Cancelled);
    assert_eq!(state(pool, last).await, JobState::Cancelled);
    assert_eq!(state(pool, resumed).await, JobState::Running);
}

/// A callback that is rolled back leaves its job waiting.
#[tokio::test]
async fn a_waiting_job_that_is_locked_during_a_drain_is_cancelled() {
    let pool = setup::fresh_queue_storage("awa_drain_queue_3").await;
    let pool = &pool;
    let (first, _) = insert_waiting(pool, 1, Duration::from_secs(3600)).await;
    let (locked, callback) = insert_waiting(pool, 2, Duration::from_secs(3600)).await;
    let mut tx = pool.begin().await.unwrap();
    admin::resume_external_in_tx(&mut tx, callback, None, None)
        .await
        .unwrap();

    let drain = tokio::spawn({
        let pool = pool.clone();
        async move { admin::drain_queue(&pool, QUEUE).await }
    });
    tokio::time::sleep(Duration::from_secs(1)).await;
    tx.rollback().await.unwrap();

    assert_eq!(drain.await.unwrap().unwrap(), 2);
    assert_eq!(state(pool, first).await, JobState::Cancelled);
    assert_eq!(state(pool, locked).await, JobState::Cancelled);
}

#[tokio::test]
async fn a_job_whose_callback_times_out_during_a_drain_is_cancelled() {
    let pool = setup::fresh_queue_storage("awa_drain_queue_4").await;
    let pool = &pool;
    let store = QueueStorage::new(QueueStorageConfig::default()).unwrap();
    let (waiting, _) = insert_waiting(pool, 1, Duration::from_millis(1)).await;
    let mut holder = pool.begin().await.unwrap();
    let holder_pid = backend_pid(&mut holder).await;
    let scheduled = insert_held_scheduled(pool, &mut holder).await;

    let drain = tokio::spawn({
        let pool = pool.clone();
        async move { admin::drain_queue(&pool, QUEUE).await }
    });
    wait_until_blocked(pool, holder_pid).await;
    store.rescue_expired_callbacks(pool).await.unwrap();
    holder.rollback().await.unwrap();

    assert_eq!(drain.await.unwrap().unwrap(), 2);
    assert_eq!(state(pool, scheduled).await, JobState::Cancelled);
    assert_eq!(state(pool, waiting).await, JobState::Cancelled);
}

/// A job whose promotion is open until `holder` ends. The key is claimed only
/// once the job is available, so the promotion waits for `holder`, which has
/// claimed the same key.
async fn insert_held_promotion(
    pool: &PgPool,
    holder: &mut PgConnection,
) -> (i64, JoinHandle<Result<usize, AwaError>>) {
    let unique = UniqueOpts {
        states: 1 << JobState::Available.bit_position(),
        ..Default::default()
    };
    let due = insert(
        pool,
        1,
        InsertOpts {
            run_at: Some(chrono::Utc::now() + Duration::from_millis(200)),
            unique: Some(unique.clone()),
            ..Default::default()
        },
    )
    .await;
    tokio::time::sleep(Duration::from_millis(400)).await;
    let holder_pid = backend_pid(holder).await;
    let opts = InsertOpts {
        queue: QUEUE.into(),
        unique: Some(unique),
        ..Default::default()
    };
    insert_with(&mut *holder, &DrainedJob { n: 1 }, opts)
        .await
        .unwrap();
    let promotion = tokio::spawn({
        let pool = pool.clone();
        let store = QueueStorage::new(QueueStorageConfig::default()).unwrap();
        async move { store.promote_due(&pool, JobState::Scheduled, 10).await }
    });
    wait_until_blocked(pool, holder_pid).await;
    (due, promotion)
}

/// Promotion takes a job's scheduled row and writes its ready row in one
/// transaction. While that is open, another transaction sees the scheduled
/// row locked and no ready row.
#[tokio::test]
async fn a_job_being_promoted_during_a_drain_is_cancelled() {
    let pool = setup::fresh_queue_storage("awa_drain_queue_5").await;
    let pool = &pool;
    let mut holder = pool.begin().await.unwrap();
    let (due, promotion) = insert_held_promotion(pool, &mut holder).await;

    let mut drain = tokio::spawn({
        let pool = pool.clone();
        async move { admin::drain_queue(&pool, QUEUE).await }
    });
    let early = tokio::time::timeout(Duration::from_secs(2), &mut drain).await;
    holder.rollback().await.unwrap();
    assert_eq!(promotion.await.unwrap().unwrap(), 1);
    let drained = match early {
        Ok(drained) => drained,
        Err(_) => drain.await,
    };
    assert_eq!(drained.unwrap().unwrap(), 1);
    assert_eq!(state(pool, due).await, JobState::Cancelled);
}

/// A worker can claim a job that the drain waited for before the drain gets
/// to it. The job is then running, and the drain leaves it alone.
#[tokio::test]
async fn a_job_claimed_after_its_promotion_during_a_drain_keeps_running() {
    let pool = setup::fresh_queue_storage("awa_drain_queue_6").await;
    let pool = &pool;
    let mut holder = pool.begin().await.unwrap();
    let (due, promotion) = insert_held_promotion(pool, &mut holder).await;
    let scheduled = insert(
        pool,
        2,
        InsertOpts {
            run_at: Some(chrono::Utc::now() + Duration::from_secs(3600)),
            ..Default::default()
        },
    )
    .await;
    // Keeps the drain waiting while the other job is promoted and claimed.
    let mut row_holder = pool.begin().await.unwrap();
    let row_holder_pid = backend_pid(&mut row_holder).await;
    sqlx::query("SELECT 1 FROM awa.deferred_jobs WHERE job_id = $1 FOR UPDATE")
        .bind(scheduled)
        .execute(&mut *row_holder)
        .await
        .unwrap();

    let drain = tokio::spawn({
        let pool = pool.clone();
        async move { admin::drain_queue(&pool, QUEUE).await }
    });
    // The drain waits for the promotion first, then for the other row.
    tokio::time::sleep(Duration::from_secs(1)).await;
    holder.rollback().await.unwrap();
    assert_eq!(promotion.await.unwrap().unwrap(), 1);
    wait_until_blocked(pool, row_holder_pid).await;
    let store = QueueStorage::new(QueueStorageConfig::default()).unwrap();
    let claimed = store
        .claim_runtime_batch(pool, QUEUE, 1, Duration::from_secs(60))
        .await
        .unwrap();
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].job.id, due);
    row_holder.rollback().await.unwrap();

    assert_eq!(drain.await.unwrap().unwrap(), 1);
    assert_eq!(state(pool, scheduled).await, JobState::Cancelled);
    assert_eq!(state(pool, due).await, JobState::Running);
}

/// A drain that can't get at a waiting job says so.
#[tokio::test]
async fn a_drain_fails_when_a_waiting_job_stays_locked() {
    let pool = setup::fresh_queue_storage("awa_drain_queue_7").await;
    let pool = &pool;
    let (waiting, callback) = insert_waiting(pool, 1, Duration::from_secs(3600)).await;
    let mut tx = pool.begin().await.unwrap();
    admin::resume_external_in_tx(&mut tx, callback, None, None)
        .await
        .unwrap();

    let drained = tokio::time::timeout(Duration::from_secs(30), admin::drain_queue(pool, QUEUE));
    assert!(drained.await.expect("the wait is bounded").is_err());

    tx.rollback().await.unwrap();
    assert_eq!(admin::drain_queue(pool, QUEUE).await.unwrap(), 1);
    assert_eq!(state(pool, waiting).await, JobState::Cancelled);
}

/// Storing a job's progress holds the attempt's key but not its lease row.
#[tokio::test]
async fn a_drain_fails_when_a_waiting_jobs_attempt_key_stays_locked() {
    let pool = setup::fresh_queue_storage("awa_drain_queue_10").await;
    let pool = &pool;
    let (waiting, _) = insert_waiting(pool, 1, Duration::from_secs(3600)).await;
    let mut holder = pool.begin().await.unwrap();
    sqlx::query(
        "SELECT pg_advisory_xact_lock(hashtextextended(
             format('awa.receipt.complete:%s:%s', job_id, run_lease), 0))
         FROM awa.leases WHERE job_id = $1",
    )
    .bind(waiting)
    .execute(&mut *holder)
    .await
    .unwrap();

    let drained = tokio::time::timeout(Duration::from_secs(30), admin::drain_queue(pool, QUEUE));
    assert!(drained.await.expect("the wait is bounded").is_err());

    holder.rollback().await.unwrap();
    assert_eq!(admin::drain_queue(pool, QUEUE).await.unwrap(), 1);
    assert_eq!(state(pool, waiting).await, JobState::Cancelled);
}

/// A drain that can't get at a scheduled job says so.
#[tokio::test]
async fn a_drain_fails_when_a_scheduled_job_stays_locked() {
    let pool = setup::fresh_queue_storage("awa_drain_queue_8").await;
    let pool = &pool;
    let scheduled = insert(
        pool,
        1,
        InsertOpts {
            run_at: Some(chrono::Utc::now() + Duration::from_secs(3600)),
            ..Default::default()
        },
    )
    .await;
    let mut holder = pool.begin().await.unwrap();
    sqlx::query("SELECT 1 FROM awa.deferred_jobs WHERE job_id = $1 FOR UPDATE")
        .bind(scheduled)
        .execute(&mut *holder)
        .await
        .unwrap();

    let drained = tokio::time::timeout(Duration::from_secs(30), admin::drain_queue(pool, QUEUE));
    assert!(drained.await.expect("the wait is bounded").is_err());

    holder.rollback().await.unwrap();
    assert_eq!(admin::drain_queue(pool, QUEUE).await.unwrap(), 1);
    assert_eq!(state(pool, scheduled).await, JobState::Cancelled);
}
