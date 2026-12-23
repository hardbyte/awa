//! Regression for #935: a runtime that is queue-storage capable but resolves
//! to the canonical engine must heartbeat its running canonical attempts.
//!
//! The default builder carries a queue-storage runtime; with the `Auto` role
//! on a database that already holds a canonical job, `start()` resolves to
//! canonical. The heartbeat service has to follow that resolution: writing to
//! the configured (queue-storage) plane updates nothing, `awa.jobs_hot.
//! heartbeat_at` stays at the claim time, and maintenance rescues every
//! attempt that outlives `heartbeat_staleness`.
//!
//! Set DATABASE_URL=postgres://postgres:test@localhost:15432/awa_test

use awa::{Client, JobArgs, JobResult, QueueConfig};
use awa_model::{insert_with, InsertOpts};
use awa_testing::setup;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use std::time::Duration;

const QUEUE: &str = "canonical_heartbeat";
const PIN_QUEUE: &str = "canonical_heartbeat_pin";
const HEARTBEAT_INTERVAL: Duration = Duration::from_millis(100);

#[derive(Debug, Serialize, Deserialize, JobArgs)]
struct ParkedJob {
    pub n: i64,
}

async fn running_heartbeat_at(pool: &PgPool, id: i64) -> Option<DateTime<Utc>> {
    sqlx::query_scalar("SELECT heartbeat_at FROM awa.jobs_hot WHERE id = $1 AND state = 'running'")
        .bind(id)
        .fetch_optional(pool)
        .await
        .expect("heartbeat probe")
        .flatten()
}

async fn wait_for_running(pool: &PgPool, id: i64) -> DateTime<Utc> {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
    loop {
        if let Some(heartbeat_at) = running_heartbeat_at(pool, id).await {
            return heartbeat_at;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "job {id} was never claimed on the canonical engine"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test]
async fn auto_role_resolved_to_canonical_heartbeats_running_jobs() {
    let pool = setup::setup(10).await;
    setup::reset_to_canonical(&pool).await;
    setup::clean_queue(&pool, PIN_QUEUE).await;
    setup::clean_queue(&pool, QUEUE).await;

    // A job enqueued before the first runtime starts closes the fresh-install
    // door (`awa.storage_auto_finalize_if_fresh`), so `start()` resolves the
    // default, queue-storage-capable builder to the canonical engine.
    insert_with(
        &pool,
        &ParkedJob { n: 0 },
        InsertOpts {
            queue: PIN_QUEUE.into(),
            ..Default::default()
        },
    )
    .await
    .expect("pin insert should succeed");

    let client = Client::builder(pool.clone())
        .queue(
            QUEUE,
            QueueConfig {
                max_workers: 1,
                poll_interval: Duration::from_millis(50),
                ..QueueConfig::default()
            },
        )
        .heartbeat_interval(HEARTBEAT_INTERVAL)
        .register::<ParkedJob, _, _>(|_args: ParkedJob, _ctx| async move {
            std::future::pending::<()>().await;
            Ok(JobResult::Completed)
        })
        .build()
        .expect("client should build");
    client.start().await.expect("client should start");

    let state: String =
        sqlx::query_scalar("SELECT state FROM awa.storage_transition_state WHERE singleton")
            .fetch_one(&pool)
            .await
            .expect("transition state probe");
    assert_eq!(
        state, "canonical",
        "a pre-existing canonical job must keep the runtime on the canonical engine"
    );

    let id = insert_with(
        &pool,
        &ParkedJob { n: 1 },
        InsertOpts {
            queue: QUEUE.into(),
            ..Default::default()
        },
    )
    .await
    .expect("insert should succeed")
    .id;

    let claimed_at = wait_for_running(&pool, id).await;
    tokio::time::sleep(HEARTBEAT_INTERVAL * 15).await;
    let heartbeat_at = running_heartbeat_at(&pool, id)
        .await
        .expect("job should still be running");
    assert!(
        heartbeat_at > claimed_at,
        "canonical attempt was not heartbeated: heartbeat_at stayed at {claimed_at}"
    );

    client.shutdown(Duration::from_secs(5)).await;
    setup::clean_queue(&pool, PIN_QUEUE).await;
    setup::clean_queue(&pool, QUEUE).await;
}
