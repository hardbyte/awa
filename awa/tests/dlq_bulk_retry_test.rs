//! `bulk_retry_from_dlq_matching` retries every matching job or none, though it
//! moves the jobs a chunk at a time, and their bodies stay in PostgreSQL.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use awa::{audited_sql, JobFilter, JobState, QueueStorage, QueueStorageConfig};
use awa_model::batch_operations::{self, BatchOperationSpec, SubmitBatchOperation};
use awa_model::{admin, dlq, AwaError};
use awa_testing::setup::TestDatabase;
use sqlx::PgPool;
use std::collections::BTreeSet;
use std::time::Duration;

const KIND: &str = "dead_letter";

/// Dead letters with two recorded errors and saved progress.
async fn seed(pool: &PgPool, queue: &str, priority: i16, count: i32) -> Vec<i64> {
    sqlx::query_scalar(
        "INSERT INTO awa.dlq_entries
             (job_id, kind, queue, args, priority, run_lease, dlq_reason, original_run_lease,
              payload)
         SELECT nextval('awa.job_id_seq'), $1, $2, jsonb_build_object('n', n), $3, 3, 'seeded', 3,
                jsonb_build_object(
                    'metadata', jsonb_build_object('n', n), 'tags', jsonb_build_array('kept'),
                    'errors', jsonb_build_array(
                        jsonb_build_object('error', 'first', 'attempt', 1),
                        jsonb_build_object('error', 'second', 'attempt', 2)),
                    'progress', jsonb_build_object('percent', 50))
         FROM generate_series(1, $4) AS n
         RETURNING job_id",
    )
    .bind(KIND)
    .bind(queue)
    .bind(priority)
    .bind(count)
    .fetch_all(pool)
    .await
    .unwrap()
}

async fn dead_letters(pool: &PgPool) -> i64 {
    dlq::dlq_depth(pool, None).await.unwrap()
}

#[tokio::test]
async fn a_bulk_retry_of_many_chunks_revives_every_job_whole() {
    let db = TestDatabase::queue_storage().await;
    let pool = db.pool();
    // Lanes end in the middle of a chunk, and chunks in the middle of a lane.
    let mut a = seed(pool, "a", 2, 130).await;
    a.extend(seed(pool, "a", 1, 45).await);
    let b = seed(pool, "b", 2, 160).await;
    let other = seed(pool, "c", 2, 1).await;

    let filter = JobFilter {
        ids: Some(a.iter().chain(&b).copied().collect()),
        ..Default::default()
    };
    let retried = dlq::bulk_retry_from_dlq_matching(pool, &filter, false)
        .await
        .unwrap();
    assert_eq!(retried, 335);
    assert_eq!(dead_letters(pool).await, 1, "only {other:?} is left");

    for id in [a[0], a[129], a[130], b[0], b[159]] {
        let job = admin::get_job(pool, id).await.unwrap();
        assert_eq!(job.state, JobState::Available);
        assert_eq!(job.attempt, 0);
        assert_eq!(job.metadata["n"], job.args["n"]);
        assert_eq!(job.tags, ["kept"]);
        assert_eq!(job.progress, None);
        let errors = job.errors.unwrap();
        assert_eq!(errors.len(), 2);
        assert_eq!(errors[1]["error"], "second");
    }

    // Every job is in reach of the claim path, once.
    let store = QueueStorage::new(QueueStorageConfig::default()).unwrap();
    for (queue, ids) in [("a", a), ("b", b)] {
        let mut claimed = Vec::new();
        loop {
            let batch = store
                .claim_runtime_batch(pool, queue, 100, Duration::from_secs(60))
                .await
                .unwrap();
            if batch.is_empty() {
                break;
            }
            claimed.extend(batch.iter().map(|job| job.job.id));
        }
        assert_eq!(claimed.len(), ids.len());
        assert_eq!(
            claimed.into_iter().collect::<BTreeSet<_>>(),
            ids.into_iter().collect::<BTreeSet<_>>()
        );
    }
}

/// Every row of `table` as text, which can hold numbers `serde_json` can't.
async fn bodies(pool: &PgPool, table: &str) -> Vec<(i64, String, Option<String>)> {
    sqlx::query_as(audited_sql(format!(
        "SELECT job_id, args::text, (payload - 'progress')::text FROM awa.{table} ORDER BY job_id"
    )))
    .fetch_all(pool)
    .await
    .unwrap()
}

/// An error history has no limit, so the bodies must not pass through the
/// client. `serde_json` can't read 1e400: a client that read a body holding it
/// would write a stand-in back.
#[tokio::test]
async fn a_bulk_retry_leaves_job_bodies_in_postgres() {
    let db = TestDatabase::queue_storage().await;
    let pool = db.pool();
    for by_batch_operation in [false, true] {
        seed(pool, "a", 2, 3).await;
        sqlx::query(
            "UPDATE awa.dlq_entries
             SET args = '{\"huge\": 1e400}',
                 payload = payload || '{\"metadata\": {\"huge\": 1e400}}'",
        )
        .execute(pool)
        .await
        .unwrap();
        let before = bodies(pool, "dlq_entries").await;
        assert_eq!(before.len(), 3);

        let filter = JobFilter::new().queue("a");
        if by_batch_operation {
            batch_operations::submit_batch_operation(
                pool,
                SubmitBatchOperation {
                    spec: BatchOperationSpec::RetryFromDlq,
                    filter,
                    submitted_by: None,
                    allow_all: false,
                },
            )
            .await
            .unwrap();
            for _ in 0..10 {
                batch_operations::run_one_batch_operation_chunk(pool, uuid::Uuid::new_v4(), 100)
                    .await
                    .unwrap();
            }
        } else {
            dlq::bulk_retry_from_dlq_matching(pool, &filter, false)
                .await
                .unwrap();
        }

        assert_eq!(bodies(pool, "ready_entries").await, before);
        let progress: i64 =
            sqlx::query_scalar("SELECT count(*) FROM awa.ready_entries WHERE payload ? 'progress'")
                .fetch_one(pool)
                .await
                .unwrap();
        assert_eq!(progress, 0);
        sqlx::query("TRUNCATE awa.ready_entries, awa.ready_segments")
            .execute(pool)
            .await
            .unwrap();
    }
}

#[tokio::test]
async fn one_taken_unique_key_leaves_every_chunk_in_the_dlq() {
    let db = TestDatabase::queue_storage().await;
    let pool = db.pool();
    let ids = seed(pool, "a", 2, 250).await;
    // available only
    sqlx::query(
        "UPDATE awa.dlq_entries SET unique_key = 'taken', unique_states = '01000000'
         WHERE job_id = $1",
    )
    .bind(ids[249])
    .execute(pool)
    .await
    .unwrap();
    sqlx::query("INSERT INTO awa.job_unique_claims (unique_key, job_id) VALUES ('taken', $1)")
        .bind(i64::MAX)
        .execute(pool)
        .await
        .unwrap();

    let result = dlq::bulk_retry_from_dlq_matching(pool, &JobFilter::new().queue("a"), false).await;
    assert!(
        matches!(result, Err(AwaError::UniqueConflict { .. })),
        "{result:?}"
    );
    assert_eq!(dead_letters(pool).await, 250);
    let ready: i64 = sqlx::query_scalar("SELECT count(*) FROM awa.ready_entries")
        .fetch_one(pool)
        .await
        .unwrap();
    assert_eq!(ready, 0);
}
