//! On the canonical engine, an attempt that finishes stays finished, and one
//! without a deadline is left to run.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use awa::*;
use awa_testing::setup::{fresh_queue_storage, reset_to_canonical};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Notify;

const QUEUE: &str = "canonical_attempt";

#[derive(Debug, Serialize, Deserialize, JobArgs)]
struct Attempted {}

async fn canonical_database(name: &str) -> PgPool {
    let pool = fresh_queue_storage(name).await;
    reset_to_canonical(&pool).await;
    pool
}

async fn insert_job(pool: &PgPool) -> i64 {
    let opts = InsertOpts {
        queue: QUEUE.into(),
        ..Default::default()
    };
    insert_with(pool, &Attempted {}, opts).await.unwrap().id
}

async fn wait_until_finished(pool: &PgPool, id: i64) -> JobRow {
    // Well inside the default heartbeat staleness, so rescue can't be what
    // finishes the job.
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let job = admin::get_job(pool, id).await.unwrap();
        if job.state.is_terminal() || Instant::now() > deadline {
            return job;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// A heartbeat writes a new version of the job's row while the completion
/// waits for its lock.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_completion_that_waits_for_a_heartbeat_is_kept() {
    let pool = canonical_database("awa_canonical_attempt_heartbeat").await;
    let (running, proceed) = (Arc::new(Notify::new()), Arc::new(Notify::new()));
    let client = Client::builder(pool.clone())
        .queue(QUEUE, QueueConfig::default())
        .register::<Attempted, _, _>({
            let (running, proceed) = (running.clone(), proceed.clone());
            move |_args: Attempted, _ctx| {
                let (running, proceed) = (running.clone(), proceed.clone());
                async move {
                    running.notify_one();
                    proceed.notified().await;
                    Ok(JobResult::Completed)
                }
            }
        })
        .build()
        .unwrap();
    let id = insert_job(&pool).await;
    client.start().await.unwrap();
    tokio::time::timeout(Duration::from_secs(15), running.notified())
        .await
        .expect("the job starts");

    // The client can hold every connection of its own pool while it waits.
    let observer = PgPool::connect_with((*pool.connect_options()).clone())
        .await
        .unwrap();
    let mut heartbeat = observer.begin().await.unwrap();
    sqlx::query("UPDATE awa.jobs_hot SET heartbeat_at = now() WHERE id = $1")
        .bind(id)
        .execute(&mut *heartbeat)
        .await
        .unwrap();
    proceed.notify_one();
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let waiting: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM pg_stat_activity \
             WHERE datname = current_database() AND wait_event_type = 'Lock')",
        )
        .fetch_one(&observer)
        .await
        .unwrap();
        if waiting {
            break;
        }
        assert!(Instant::now() < deadline, "the completion never waited");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    heartbeat.commit().await.unwrap();

    let job = wait_until_finished(&pool, id).await;
    assert_eq!(job.state, JobState::Completed);
    assert_eq!(job.attempt, 1);
    client.shutdown(Duration::from_secs(5)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_zero_deadline_means_no_deadline() {
    let pool = canonical_database("awa_canonical_attempt_deadline").await;
    let client = Client::builder(pool.clone())
        .queue(
            QUEUE,
            QueueConfig {
                deadline_duration: Duration::ZERO,
                ..Default::default()
            },
        )
        .deadline_rescue_interval(Duration::from_millis(100))
        .register::<Attempted, _, _>(|_args: Attempted, _ctx| async {
            tokio::time::sleep(Duration::from_secs(2)).await;
            Ok(JobResult::Completed)
        })
        .build()
        .unwrap();
    let id = insert_job(&pool).await;
    client.start().await.unwrap();

    let job = wait_until_finished(&pool, id).await;
    assert_eq!(job.state, JobState::Completed);
    assert_eq!(job.attempt, 1);
    client.shutdown(Duration::from_secs(5)).await;
}
