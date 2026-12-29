//! Awa works whatever the session's `search_path` is.
//!
//! PostgreSQL's default path starts with the schema named after the role, so
//! a role called `awa` has the `awa` schema on it, and PostgreSQL then reports
//! the state type as `job_state` instead of `awa.job_state`. A client that
//! doesn't expect that fails to read the row an insert returns after the
//! insert has committed, and a caller that retries stores the job twice.
//!
//! Each insert here must return exactly the jobs it stored.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod ci_timing;

use awa::model::admin;
use awa::model::{insert_many_skip_unique_conflicts, insert_prepared, prepare_raw_job_insert};
use awa::{
    insert, insert_many, insert_many_copy_from_pool, insert_with, Client, InsertOpts, InsertParams,
    JobArgs, JobResult, JobState, QueueConfig, QueueStorage, QueueStorageConfig, UniqueOpts,
};
use awa_testing::setup::TestDatabase;
use serde::{Deserialize, Serialize};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::PgPool;
use std::time::Duration;
use tokio::sync::mpsc;

/// `decoy` has a `job_state`, a `jobs` and an `insert_job_compat` of its own.
const SEARCH_PATHS: [&str; 6] = [
    r#""$user", public"#,
    "awa",
    "public, awa",
    "decoy, awa",
    "decoy",
    r#""""#,
];

/// Staged with COPY rather than an array-backed INSERT.
const LARGE_BATCH: usize = 2_100;

#[derive(Debug, Serialize, Deserialize, JobArgs)]
struct SearchPathJob {
    n: usize,
}

async fn pool_with_search_path(db: &TestDatabase, search_path: &str) -> PgPool {
    let options: PgConnectOptions = db.url().parse().unwrap();
    let pool = PgPoolOptions::new()
        .max_connections(10)
        .connect_with(options.options([("search_path", search_path)]))
        .await
        .unwrap();
    let actual: String = sqlx::query_scalar("SHOW search_path")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(actual, search_path);
    pool
}

async fn create_decoy_schema(pool: &PgPool) {
    sqlx::raw_sql(
        "CREATE SCHEMA decoy;
         CREATE TYPE decoy.job_state AS ENUM ('decoy');
         CREATE TABLE decoy.jobs (state decoy.job_state);
         CREATE FUNCTION decoy.insert_job_compat() RETURNS decoy.job_state
             LANGUAGE sql AS $$ SELECT 'decoy'::decoy.job_state $$;",
    )
    .execute(pool)
    .await
    .unwrap();
}

fn batch(queue: &str, unique: bool, count: usize) -> Vec<InsertParams> {
    (0..count)
        .map(|n| InsertParams {
            kind: SearchPathJob::kind().into(),
            args: serde_json::json!({ "n": n }),
            opts: InsertOpts {
                queue: queue.into(),
                unique: unique.then(|| UniqueOpts {
                    by_queue: true,
                    ..Default::default()
                }),
                ..Default::default()
            },
        })
        .collect()
}

/// The insert reported as many jobs as `queue` now holds.
async fn assert_stored(
    db: &TestDatabase,
    queue: &str,
    returned: Result<usize, awa::AwaError>,
    expected: usize,
) {
    let stored: i64 = sqlx::query_scalar("SELECT count(*) FROM awa.jobs WHERE queue = $1")
        .bind(queue)
        .fetch_one(db.pool())
        .await
        .unwrap();
    match returned {
        Ok(returned) => assert_eq!((returned, stored), (expected, expected as i64), "{queue}"),
        Err(error) => panic!("{queue}: {stored} jobs stored, but the insert returned {error:?}"),
    }
}

async fn every_insert_returns_what_it_stored(db: &TestDatabase, pool: &PgPool, name: &str) {
    let queue = |path: &str| format!("{name}_{path}");
    let opts = |path: &str| InsertOpts {
        queue: queue(path),
        ..Default::default()
    };

    let job = insert_with(pool, &SearchPathJob { n: 0 }, opts("one")).await;
    assert_stored(db, &queue("one"), job.map(|_| 1), 1).await;

    let row = prepare_raw_job_insert(
        SearchPathJob::kind(),
        serde_json::json!({"n": 0}),
        opts("prepared"),
    )
    .unwrap();
    let job = insert_prepared(pool, &row).await;
    assert_stored(db, &queue("prepared"), job.map(|_| 1), 1).await;

    let many = insert_many(pool, &batch(&queue("many"), false, 3)).await;
    assert_stored(db, &queue("many"), many.map(|jobs| jobs.len()), 3).await;

    let skip = insert_many_skip_unique_conflicts(pool, &batch(&queue("skip"), true, 3)).await;
    assert_stored(db, &queue("skip"), skip.map(|jobs| jobs.len()), 3).await;

    let copy = insert_many_copy_from_pool(pool, &batch(&queue("copy"), true, 3)).await;
    assert_stored(db, &queue("copy"), copy.map(|jobs| jobs.len()), 3).await;

    let large = insert_many_copy_from_pool(pool, &batch(&queue("large"), true, LARGE_BATCH)).await;
    assert_stored(
        db,
        &queue("large"),
        large.map(|jobs| jobs.len()),
        LARGE_BATCH,
    )
    .await;
}

async fn admin_reads_and_changes_jobs(pool: &PgPool, name: &str) {
    let opts = InsertOpts {
        queue: format!("{name}_admin"),
        ..Default::default()
    };
    let id = insert_with(pool, &SearchPathJob { n: 0 }, opts)
        .await
        .unwrap()
        .id;
    assert_eq!(
        admin::get_job(pool, id).await.unwrap().state,
        JobState::Available
    );
    let cancelled = admin::cancel(pool, id).await.unwrap().unwrap();
    assert_eq!(cancelled.state, JobState::Cancelled);
    let retried = admin::retry(pool, id).await.unwrap().unwrap();
    assert_eq!(retried.state, JobState::Available);
}

/// A worker finishes a job that is due, one that is scheduled and one that
/// fails once.
async fn a_worker_finishes_jobs(pool: &PgPool, name: &str) {
    let queue = format!("{name}_worker");
    let (seen, mut runs) = mpsc::unbounded_channel();
    let client = Client::builder(pool.clone())
        .queue(queue.clone(), QueueConfig::default())
        .promote_interval(Duration::from_millis(100))
        .register::<SearchPathJob, _, _>(move |args: SearchPathJob, ctx| {
            let retry = args.n == 2 && ctx.job.attempt == 1;
            if !retry {
                let _ = seen.send(args.n);
            }
            async move {
                Ok(if retry {
                    JobResult::RetryAfter(Duration::from_millis(100))
                } else {
                    JobResult::Completed
                })
            }
        })
        .build()
        .unwrap();
    client.start().await.unwrap();
    for n in 0..3 {
        let opts = InsertOpts {
            queue: queue.clone(),
            run_at: (n == 1).then(|| chrono::Utc::now() + chrono::Duration::milliseconds(300)),
            ..Default::default()
        };
        insert_with(pool, &SearchPathJob { n }, opts).await.unwrap();
    }
    let mut finished = Vec::new();
    while finished.len() < 3 {
        let limit = ci_timing::scaled_timeout(Duration::from_secs(20));
        let run = tokio::time::timeout(limit, runs.recv()).await;
        finished.push(run.unwrap_or_else(|_| panic!("{name}: only {finished:?} ran")));
    }
    finished.sort_unstable();
    assert_eq!(finished, [Some(0), Some(1), Some(2)], "{name}");
    client.shutdown(Duration::from_secs(5)).await;
}

async fn check_every_search_path(db: TestDatabase) {
    create_decoy_schema(db.pool()).await;
    for (n, search_path) in SEARCH_PATHS.into_iter().enumerate() {
        let name = format!("path{n}");
        let pool = pool_with_search_path(&db, search_path).await;
        every_insert_returns_what_it_stored(&db, &pool, &name).await;
        admin_reads_and_changes_jobs(&pool, &name).await;
        a_worker_finishes_jobs(&pool, &name).await;
        pool.close().await;
    }
}

#[tokio::test]
async fn queue_storage_works_on_any_search_path() {
    let db = TestDatabase::queue_storage().await;
    check_every_search_path(db).await;
}

#[tokio::test]
async fn canonical_storage_works_on_any_search_path() {
    let db = TestDatabase::canonical().await;
    check_every_search_path(db).await;
}

/// The direct queue-storage producer writes the state itself.
#[tokio::test]
async fn direct_batches_work_on_any_search_path() {
    let db = TestDatabase::queue_storage().await;
    create_decoy_schema(db.pool()).await;
    for (n, search_path) in SEARCH_PATHS.into_iter().enumerate() {
        let pool = pool_with_search_path(&db, search_path).await;
        let store = QueueStorage::new(QueueStorageConfig::default()).unwrap();
        for (path, count) in [("small", 3), ("large", LARGE_BATCH)] {
            let queue = format!("direct{n}_{path}");
            let stored = store
                .enqueue_params_copy(&pool, &batch(&queue, true, count))
                .await;
            assert_stored(&db, &queue, stored, count).await;
        }
        pool.close().await;
    }
}

/// The plain `insert`, as a role named `awa` would call it from a pool.
#[tokio::test]
async fn an_insert_in_a_transaction_can_still_commit() {
    let db = TestDatabase::queue_storage().await;
    let pool = pool_with_search_path(&db, "awa").await;
    let mut tx = pool.begin().await.unwrap();
    let job = insert(&mut *tx, &SearchPathJob { n: 0 }).await.unwrap();
    tx.commit().await.unwrap();
    assert_eq!(admin::get_job(&pool, job.id).await.unwrap().id, job.id);
}
