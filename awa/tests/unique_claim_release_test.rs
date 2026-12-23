//! #577 and #828: a unique job's key is released `completed_retention` after
//! the job finished, even though queue-ring prune truncates the job sooner.
//! Before the `unique_claim_releases` patch the claim outlived the job and refused its key forever.
//!
//! Set DATABASE_URL=postgres://postgres:test@localhost:15432/awa_test

mod ci_timing;

use awa::model::{insert_with, AwaError, PruneOutcome, QueueStorage, QueueStorageConfig};
use awa::{
    Client, InsertOpts, JobArgs, JobContext, JobError, JobResult, JobRow, QueueConfig, UniqueOpts,
    Worker,
};
use awa_testing::setup;
use awa_testing::TestClient;
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use std::time::{Duration, Instant};

const QUEUE: &str = "unique_release";
const RETENTION: Duration = Duration::from_secs(24 * 60 * 60);

#[derive(Debug, Serialize, Deserialize, JobArgs)]
struct UniqueReleaseJob {
    n: i64,
}

struct Complete;

#[async_trait::async_trait]
impl Worker for Complete {
    fn kind(&self) -> &'static str {
        "unique_release_job"
    }
    async fn perform(&self, _ctx: &JobContext) -> Result<JobResult, JobError> {
        Ok(JobResult::Completed)
    }
}

struct Fail;

#[async_trait::async_trait]
impl Worker for Fail {
    fn kind(&self) -> &'static str {
        "unique_release_job"
    }
    async fn perform(&self, _ctx: &JobContext) -> Result<JobResult, JobError> {
        Err(JobError::terminal("boom"))
    }
}

/// The database `sqlx::test` made for the test, migrated to queue storage.
async fn queue_storage(pool: PgPool) -> PgPool {
    awa::model::migrations::run(&pool).await.expect("migrate");
    setup::activate_queue_storage(&pool).await;
    pool
}

async fn insert(pool: &PgPool, n: i64) -> Result<JobRow, AwaError> {
    insert_with_states(pool, n, UniqueOpts::default().states).await
}

async fn insert_with_states(pool: &PgPool, n: i64, states: u8) -> Result<JobRow, AwaError> {
    insert_with(
        pool,
        &UniqueReleaseJob { n },
        InsertOpts {
            queue: QUEUE.into(),
            unique: Some(UniqueOpts {
                states,
                ..Default::default()
            }),
            ..Default::default()
        },
    )
    .await
}

fn default_store() -> QueueStorage {
    QueueStorage::new(QueueStorageConfig::default()).expect("default store")
}

/// Seal the current queue slot and prune the one before it.
async fn rotate_and_prune(store: &QueueStorage, pool: &PgPool, failed_retention: Duration) {
    for _ in 0..2 {
        store.rotate(pool).await.expect("rotate queue ring");
        store.rotate_leases(pool).await.expect("rotate lease ring");
        store.rotate_claims(pool).await.expect("rotate claim ring");
    }
    let deadline = Instant::now() + ci_timing::scaled_timeout(Duration::from_secs(5));
    loop {
        match store
            .prune_oldest(pool, failed_retention)
            .await
            .expect("prune")
        {
            PruneOutcome::Pruned { .. } => return,
            PruneOutcome::Blocked { .. } if Instant::now() < deadline => {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            other => panic!("the sealed slot should be pruned, got {other:?}"),
        }
    }
}

async fn claim_owners(pool: &PgPool) -> Vec<i64> {
    sqlx::query_scalar("SELECT job_id FROM awa.job_unique_claims ORDER BY job_id")
        .fetch_all(pool)
        .await
        .expect("read claims")
}

async fn recorded(pool: &PgPool) -> Vec<i64> {
    sqlx::query_scalar("SELECT job_id FROM awa.unique_claim_releases ORDER BY job_id")
        .fetch_all(pool)
        .await
        .expect("read releases")
}

/// Move every recorded release `by` into the past.
async fn age_releases(pool: &PgPool, by: Duration) {
    sqlx::query(
        "UPDATE awa.unique_claim_releases SET finalized_at = finalized_at - make_interval(secs => $1)",
    )
    .bind(by.as_secs_f64())
    .execute(pool)
    .await
    .expect("age releases");
}

/// Record every orphaned claim, `limit` claims at a time.
async fn scan_orphans(store: &QueueStorage, pool: &PgPool, limit: i64) {
    let mut after = Vec::new();
    while let Some(last) = store
        .record_orphaned_unique_claims(pool, &after, limit)
        .await
        .expect("scan claims")
    {
        after = last;
    }
}

#[sqlx::test(migrations = false)]
async fn a_pruned_jobs_key_is_released_after_the_retention(pool: PgPool) {
    let pool = &queue_storage(pool).await;
    let store = default_store();
    let client = TestClient::from_pool(pool.clone()).await;

    let first = insert(pool, 1).await.expect("insert");
    client
        .work_one_in_queue(&Complete, Some(QUEUE))
        .await
        .expect("complete");
    let finished: chrono::DateTime<chrono::Utc> =
        sqlx::query_scalar("SELECT finalized_at FROM awa.done_entries WHERE job_id = $1")
            .bind(first.id)
            .fetch_one(pool)
            .await
            .expect("terminal row");
    rotate_and_prune(&store, pool, Duration::ZERO).await;

    let (id, finalized): (i64, chrono::DateTime<chrono::Utc>) =
        sqlx::query_as("SELECT job_id, finalized_at FROM awa.unique_claim_releases")
            .fetch_one(pool)
            .await
            .expect("prune records the claim");
    assert_eq!((id, finalized), (first.id, finished));

    age_releases(pool, RETENTION - Duration::from_secs(600)).await;
    let released = store
        .release_due_unique_claims(pool, RETENTION, 100)
        .await
        .expect("release");
    assert_eq!(released, 0);
    assert!(matches!(
        insert(pool, 1).await,
        Err(AwaError::UniqueConflict { .. })
    ));

    age_releases(pool, Duration::from_secs(601)).await;
    let released = store
        .release_due_unique_claims(pool, RETENTION, 100)
        .await
        .expect("release");
    assert_eq!(released, 1);
    assert!(recorded(pool).await.is_empty());
    let second = insert(pool, 1).await.expect("the key is free again");
    assert_eq!(claim_owners(pool).await, vec![second.id]);
}

/// A failed job that prune carries into the current segment still exists, so
/// it keeps its key until the prune that drops it.
#[sqlx::test(migrations = false)]
async fn a_carried_failed_job_keeps_its_claim(pool: PgPool) {
    let pool = &queue_storage(pool).await;
    let store = default_store();
    let client = TestClient::from_pool(pool.clone()).await;

    let job = insert_with_states(pool, 1, 0b0011_1111)
        .await
        .expect("insert");
    client
        .work_one_in_queue(&Fail, Some(QUEUE))
        .await
        .expect("fail");
    rotate_and_prune(&store, pool, RETENTION).await;
    let carried: i64 =
        sqlx::query_scalar("SELECT count(*) FROM awa.done_entries WHERE job_id = $1")
            .bind(job.id)
            .fetch_one(pool)
            .await
            .expect("carried row");
    assert_eq!(carried, 1, "the retention floor carries the failed row");
    scan_orphans(&store, pool, 100).await;
    assert!(recorded(pool).await.is_empty());
    assert_eq!(claim_owners(pool).await, vec![job.id]);
}

/// The release names the job as well as the key, so it never frees a key that
/// another job has taken since.
#[sqlx::test(migrations = false)]
async fn a_key_another_job_holds_is_not_released(pool: PgPool) {
    let pool = &queue_storage(pool).await;
    let store = default_store();
    let client = TestClient::from_pool(pool.clone()).await;

    let first = insert(pool, 1).await.expect("insert");
    client
        .work_one_in_queue(&Complete, Some(QUEUE))
        .await
        .expect("complete");
    rotate_and_prune(&store, pool, Duration::ZERO).await;
    sqlx::query("DELETE FROM awa.job_unique_claims WHERE job_id = $1")
        .bind(first.id)
        .execute(pool)
        .await
        .expect("free the key by hand");
    let second = insert(pool, 1).await.expect("take the key");

    age_releases(pool, RETENTION + Duration::from_secs(1)).await;
    store
        .release_due_unique_claims(pool, RETENTION, 100)
        .await
        .expect("release");
    assert!(recorded(pool).await.is_empty());
    assert_eq!(claim_owners(pool).await, vec![second.id]);
}

/// Claims that an earlier binary left behind are recorded with a full
/// retention to run; claims of jobs that still exist, in any table, are not.
#[sqlx::test(migrations = false)]
async fn the_scan_records_only_claims_without_a_job(pool: PgPool) {
    let pool = &queue_storage(pool).await;
    let store = default_store();
    let client = TestClient::from_pool(pool.clone()).await;

    let mut orphans = Vec::new();
    for n in 0..3 {
        orphans.push(insert(pool, n).await.expect("insert").id);
        client
            .work_one_in_queue(&Complete, Some(QUEUE))
            .await
            .expect("complete");
    }
    rotate_and_prune(&store, pool, Duration::ZERO).await;
    sqlx::query("DELETE FROM awa.unique_claim_releases")
        .execute(pool)
        .await
        .expect("prune as an older binary would");

    // One job in each place a claim can live: done, dead-lettered, available
    // and scheduled.
    let done = insert(pool, 10).await.expect("insert");
    client
        .work_one_in_queue(&Complete, Some(QUEUE))
        .await
        .expect("complete");
    let dead = insert_with_states(pool, 11, 0b0011_1111)
        .await
        .expect("insert");
    client
        .work_one_in_queue(&Fail, Some(QUEUE))
        .await
        .expect("fail");
    awa::model::dlq::move_failed_to_dlq(pool, dead.id, "test")
        .await
        .expect("move to dlq")
        .expect("dead-lettered");
    let available = insert(pool, 12).await.expect("insert");
    let scheduled = insert_with(
        pool,
        &UniqueReleaseJob { n: 13 },
        InsertOpts {
            queue: QUEUE.into(),
            run_at: Some(chrono::Utc::now() + chrono::Duration::hours(1)),
            unique: Some(UniqueOpts::default()),
            ..Default::default()
        },
    )
    .await
    .expect("insert scheduled");
    let live = vec![done.id, dead.id, available.id, scheduled.id];
    assert_eq!(
        claim_owners(pool).await,
        [orphans.clone(), live.clone()].concat()
    );

    scan_orphans(&store, pool, 2).await;
    assert_eq!(recorded(pool).await, orphans);
    let released = store
        .release_due_unique_claims(pool, RETENTION, 100)
        .await
        .expect("release");
    assert_eq!(
        released, 0,
        "an orphan waits a full retention from the scan"
    );

    age_releases(pool, RETENTION + Duration::from_secs(1)).await;
    let released = store
        .release_due_unique_claims(pool, RETENTION, 100)
        .await
        .expect("release");
    assert_eq!(released, 3);
    assert_eq!(claim_owners(pool).await, live);
}

/// A claim whose job lives in another queue-storage schema is not orphaned,
/// and a schema with another owner stops it.
#[sqlx::test(migrations = false)]
async fn the_scan_covers_every_queue_storage_schema(pool: PgPool) {
    let pool = &queue_storage(pool).await;
    let store = default_store();
    let custom = QueueStorage::new(QueueStorageConfig {
        schema: "awa_unique_other".into(),
        ..Default::default()
    })
    .expect("custom store");
    custom.prepare_schema(pool).await.expect("prepare schema");
    let job = insert(pool, 1).await.expect("insert");
    sqlx::raw_sql(
        "INSERT INTO awa_unique_other.ready_entries SELECT * FROM awa.ready_entries;
         DELETE FROM awa.ready_entries",
    )
    .execute(pool)
    .await
    .expect("move the job to the other schema");

    scan_orphans(&store, pool, 100).await;
    assert!(recorded(pool).await.is_empty());

    sqlx::raw_sql("ALTER SCHEMA awa_unique_other OWNER TO pg_monitor")
        .execute(pool)
        .await
        .expect("change owner");
    store
        .record_orphaned_unique_claims(pool, &[], 100)
        .await
        .expect_err("a schema with another owner stops the scan");
    assert_eq!(claim_owners(pool).await, vec![job.id]);
}

/// While a prune holds a partition the scan gives up without advancing.
#[sqlx::test(migrations = false)]
async fn the_scan_waits_for_a_prune(pool: PgPool) {
    let pool = &queue_storage(pool).await;
    let store = default_store();
    insert(pool, 1).await.expect("insert");
    let mut prune = pool.begin().await.expect("begin");
    sqlx::query("LOCK TABLE awa.done_entries_0 IN ACCESS EXCLUSIVE MODE")
        .execute(prune.as_mut())
        .await
        .expect("lock");
    let last = store
        .record_orphaned_unique_claims(pool, &[], 100)
        .await
        .expect("scan");
    assert_eq!(last, Some(Vec::new()));
}

/// A binary with the release can run before the patch is applied.
#[sqlx::test(migrations = false)]
async fn an_unpatched_schema_prunes_without_recording(pool: PgPool) {
    let pool = &queue_storage(pool).await;
    let store = default_store();
    let client = TestClient::from_pool(pool.clone()).await;
    sqlx::raw_sql("DROP TABLE awa.unique_claim_releases")
        .execute(pool)
        .await
        .expect("drop table");
    insert(pool, 1).await.expect("insert");
    client
        .work_one_in_queue(&Complete, Some(QUEUE))
        .await
        .expect("complete");
    rotate_and_prune(&store, pool, Duration::ZERO).await;
    let released = store
        .release_due_unique_claims(pool, Duration::ZERO, 100)
        .await
        .expect("release");
    assert_eq!(released, 0);
    let last = store
        .record_orphaned_unique_claims(pool, &[], 100)
        .await
        .expect("scan");
    assert_eq!(last, None);
}

/// The maintenance leader releases recorded claims and finds orphaned ones.
#[sqlx::test(migrations = false)]
async fn the_leader_releases_keys(pool: PgPool) {
    let pool = &queue_storage(pool).await;
    // No job has ID 0, so this claim is an orphan.
    sqlx::query("INSERT INTO awa.job_unique_claims (unique_key, job_id) VALUES ('\\x01', 0)")
        .execute(pool)
        .await
        .expect("orphan");
    let client = Client::builder(pool.clone())
        .queue(QUEUE, QueueConfig::default())
        .register_worker(Complete)
        .leader_election_interval(Duration::from_millis(100))
        .cleanup_interval(Duration::from_millis(100))
        .completed_retention(Duration::from_millis(500))
        .build()
        .expect("client");
    client.start().await.expect("start");
    let deadline = Instant::now() + ci_timing::scaled_timeout(Duration::from_secs(20));
    while !claim_owners(pool).await.is_empty() {
        assert!(Instant::now() < deadline, "the orphan was never released");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    client.shutdown(Duration::from_secs(5)).await;
}
