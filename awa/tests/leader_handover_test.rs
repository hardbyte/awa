//! Maintenance shares the leader's pool with its jobs. A leader whose handlers
//! hold every connection must not keep the lock while another runtime could
//! promote, rescue and rotate for the whole database.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

#[path = "ci_timing.rs"]
mod ci_timing;

use awa::model::QueueStorageConfig;
use awa::{Client, InsertOpts, JobArgs, JobResult, QueueConfig};
use awa_testing::setup::TestDatabase;
use ci_timing::scaled_timeout;
use serde::{Deserialize, Serialize};
use sqlx::pool::PoolConnection;
use sqlx::{PgPool, Postgres};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

const POOL_SIZE: u32 = 6;
const LEADER_LOCK_KEY: i64 = 0x4157_415f_4d41_494e;

#[derive(Serialize, Deserialize, JobArgs)]
struct HandoverProbe {}

struct Runtime {
    client: Client,
    pool: PgPool,
    ran: Arc<AtomicBool>,
}

async fn runtime(db: &PgPool, queue: &str, may_lead: bool) -> Runtime {
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(POOL_SIZE)
        .connect_with((*db.connect_options()).clone().application_name(queue))
        .await
        .unwrap();
    let ran = Arc::new(AtomicBool::new(false));
    let handler_ran = ran.clone();
    let client = Client::builder(pool.clone())
        .queue_storage(
            QueueStorageConfig::default(),
            Duration::from_secs(1),
            Duration::from_secs(1),
        )
        .queue(queue, QueueConfig::default())
        .register::<HandoverProbe, _, _>(move |_: HandoverProbe, _: &awa::JobContext| {
            let ran = handler_ran.clone();
            async move {
                ran.store(true, Ordering::SeqCst);
                Ok(JobResult::Completed)
            }
        })
        .maintenance_leader(may_lead)
        .leader_election_interval(Duration::from_millis(200))
        .promote_interval(Duration::from_millis(50))
        .runtime_snapshot_interval(Duration::from_millis(200))
        .build()
        .unwrap();
    client.start().await.unwrap();
    Runtime { client, pool, ran }
}

/// The queue of the runtime whose session holds the maintenance lock. Read
/// from the server, because the runtime's own health check needs its pool.
async fn leader(db: &PgPool) -> Option<String> {
    sqlx::query_scalar(
        "SELECT activity.application_name
         FROM pg_locks AS lock JOIN pg_stat_activity AS activity USING (pid)
         WHERE lock.locktype = 'advisory' AND lock.granted
           AND activity.datname = current_database()
           AND (lock.classid::bigint << 32) | lock.objid::bigint = $1",
    )
    .bind(LEADER_LOCK_KEY)
    .fetch_optional(db)
    .await
    .unwrap()
}

async fn wait_for_leader(db: &PgPool, name: &str, wait: Duration) {
    tokio::time::timeout(scaled_timeout(wait), async {
        while leader(db).await.as_deref() != Some(name) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("{name} never became leader"));
}

async fn hold_whole_pool(pool: &PgPool) -> Vec<PoolConnection<Postgres>> {
    let mut held = Vec::new();
    // The leader's own sessions never come back to the pool, so the count
    // that can be taken is smaller than the pool.
    while let Ok(conn) = tokio::time::timeout(Duration::from_secs(3), pool.acquire()).await {
        held.push(conn.unwrap());
    }
    held
}

#[tokio::test]
async fn a_leader_without_connections_hands_over() {
    let db = TestDatabase::queue_storage().await;
    let starved = runtime(db.pool(), "handover_starved", true).await;
    wait_for_leader(db.pool(), "handover_starved", Duration::from_secs(10)).await;
    let healthy = runtime(db.pool(), "handover_healthy", true).await;

    let held = hold_whole_pool(&starved.pool).await;
    awa::insert_with(
        db.pool(),
        &HandoverProbe {},
        InsertOpts {
            queue: "handover_healthy".into(),
            run_at: Some(chrono::Utc::now() + chrono::Duration::milliseconds(200)),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    wait_for_leader(db.pool(), "handover_healthy", Duration::from_secs(20)).await;
    tokio::time::timeout(scaled_timeout(Duration::from_secs(5)), async {
        while !healthy.ran.load(Ordering::SeqCst) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the new leader promotes the due job while the old one's pool is still held");

    drop(held);
    starved.client.shutdown(Duration::from_secs(5)).await;
    healthy.client.shutdown(Duration::from_secs(5)).await;
}

/// With nobody to take over, a leader that gave up the lock would only start
/// its rescue timers again.
#[tokio::test]
async fn a_leader_without_connections_stays_when_no_other_runtime_may_lead() {
    let db = TestDatabase::queue_storage().await;
    let starved = runtime(db.pool(), "stays_starved", true).await;
    wait_for_leader(db.pool(), "stays_starved", Duration::from_secs(10)).await;
    let opted_out = runtime(db.pool(), "stays_opted_out", false).await;

    let held = hold_whole_pool(&starved.pool).await;
    let end = tokio::time::Instant::now() + Duration::from_secs(16);
    while tokio::time::Instant::now() < end {
        assert_eq!(leader(db.pool()).await.as_deref(), Some("stays_starved"));
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    drop(held);
    starved.client.shutdown(Duration::from_secs(5)).await;
    opted_out.client.shutdown(Duration::from_secs(5)).await;
}
