//! awa 0.7 moves the ring cursors to its own ledger once, and no 0.6 worker can
//! rotate or prune the rings after that. A 0.6 worker must refuse to start
//! then, and one that is already running must stop and give up maintenance.

#[path = "ci_timing.rs"]
mod ci_timing;

use awa::model::{migrations, QueueStorageConfig};
use awa::worker::TransitionWorkerRole;
use awa::{Client, JobArgs, JobContext, JobResult, QueueConfig};
use ci_timing::scaled_timeout;
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Notify;

const QUEUE: &str = "ring_ledger_guard";
const LEADER_LOCK_KEY: i64 = 0x4157_415f_4d41_494e;

#[derive(Serialize, Deserialize, JobArgs)]
struct RingLedgerProbe {}

#[derive(Default)]
struct Handler {
    started: AtomicUsize,
    finish: Notify,
}

fn client(pool: &PgPool, role: TransitionWorkerRole, handler: &Arc<Handler>) -> Client {
    let handler = handler.clone();
    Client::builder(pool.clone())
        .queue_storage(
            QueueStorageConfig::default(),
            Duration::from_secs(1),
            Duration::from_secs(1),
        )
        .queue(QUEUE, QueueConfig::default())
        .transition_role(role)
        .register::<RingLedgerProbe, _, _>(move |_: RingLedgerProbe, _: &JobContext| {
            let handler = handler.clone();
            async move {
                handler.started.fetch_add(1, Ordering::SeqCst);
                handler.finish.notified().await;
                Ok(JobResult::Completed)
            }
        })
        .leader_election_interval(Duration::from_millis(100))
        .runtime_snapshot_interval(Duration::from_millis(200))
        .build()
        .unwrap()
}

/// What `awa.flip_ring_authority` leaves in the tables that 0.6 knows.
async fn move_cursors_to_ledger(pool: &PgPool) {
    for ring in ["queue", "lease", "claim"] {
        sqlx::query(&format!(
            "UPDATE awa.{ring}_ring_state SET current_slot = -1, generation = -1"
        ))
        .execute(pool)
        .await
        .unwrap();
        sqlx::query(&format!("UPDATE awa.{ring}_ring_slots SET generation = -1"))
            .execute(pool)
            .await
            .unwrap();
    }
}

async fn enqueue(pool: &PgPool) -> i64 {
    awa::insert_with(
        pool,
        &RingLedgerProbe {},
        awa::InsertOpts {
            queue: QUEUE.into(),
            ..Default::default()
        },
    )
    .await
    .unwrap()
    .id
}

async fn wait_until<F: std::future::Future<Output = bool>>(what: &str, check: impl Fn() -> F) {
    tokio::time::timeout(scaled_timeout(Duration::from_secs(15)), async {
        while !check().await {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("timed out waiting until {what}"));
}

async fn maintenance_lock_is_free(pool: &PgPool) -> bool {
    sqlx::query_scalar(
        "SELECT NOT EXISTS (
             SELECT FROM pg_locks
             WHERE locktype = 'advisory' AND granted
               AND database = (SELECT oid FROM pg_database WHERE datname = current_database())
               AND (classid::bigint << 32) | objid::bigint = $1)",
    )
    .bind(LEADER_LOCK_KEY)
    .fetch_one(pool)
    .await
    .unwrap()
}

async fn assert_refused(pool: &PgPool, role: TransitionWorkerRole) {
    let client = client(pool, role, &Arc::default());
    let err = client
        .start()
        .await
        .expect_err("a 0.6 worker can't run on ledger rings")
        .to_string();
    assert!(
        err.contains("awa 0.7") && err.contains("'awa'"),
        "unexpected error: {err}"
    );
    let registered: i64 = sqlx::query_scalar("SELECT count(*) FROM awa.runtime_instances")
        .fetch_one(pool)
        .await
        .unwrap();
    assert_eq!(registered, 0, "a refused worker must not register itself");
}

#[sqlx::test(migrations = false)]
async fn a_worker_refuses_to_start_on_ledger_rings(pool: PgPool) {
    migrations::run(&pool).await.unwrap();
    move_cursors_to_ledger(&pool).await;
    for role in [
        TransitionWorkerRole::Auto,
        TransitionWorkerRole::CanonicalDrain,
        TransitionWorkerRole::QueueStorageTarget,
    ] {
        assert_refused(&pool, role).await;
    }
}

/// 0.8 is planned to drop the old cursor columns.
#[sqlx::test(migrations = false)]
async fn a_worker_refuses_to_start_without_the_cursor_columns(pool: PgPool) {
    migrations::run(&pool).await.unwrap();
    sqlx::query("ALTER TABLE awa.queue_ring_state DROP COLUMN current_slot CASCADE")
        .execute(&pool)
        .await
        .unwrap();
    assert_refused(&pool, TransitionWorkerRole::Auto).await;
}

#[sqlx::test(migrations = false)]
async fn a_running_worker_stops_when_the_cursors_move(pool: PgPool) {
    migrations::run(&pool).await.unwrap();
    let handler = Arc::new(Handler::default());
    let client = client(&pool, TransitionWorkerRole::Auto, &handler);
    client.start().await.unwrap();
    let stopped = client.stopped_by_ring_ledger();
    wait_until("the worker leads maintenance and is healthy", || async {
        let health = client.health_check().await;
        health.leader && health.healthy
    })
    .await;
    let running = enqueue(&pool).await;
    wait_until("the job runs", || async {
        handler.started.load(Ordering::SeqCst) == 1
    })
    .await;

    move_cursors_to_ledger(&pool).await;
    let reason = tokio::time::timeout(scaled_timeout(Duration::from_secs(15)), stopped)
        .await
        .expect("the worker notices the move")
        .expect("it gives the reason");
    assert!(reason.contains("awa 0.7"), "unexpected reason: {reason}");
    wait_until("another worker could lead maintenance", || {
        maintenance_lock_is_free(&pool)
    })
    .await;
    // The lock goes first; maintenance may still finish its current branch.
    wait_until("maintenance ends", || async {
        !client.health_check().await.maintenance_alive
    })
    .await;
    let health = client.health_check().await;
    assert!(!health.healthy && !health.leader);

    // The job that was running still completes, and nothing else starts. The
    // new job goes in by hand, because this schema has no ledger to route it.
    handler.finish.notify_one();
    wait_until("the running job completes", || async {
        awa::model::admin::get_job(&pool, running)
            .await
            .unwrap()
            .state
            == awa::JobState::Completed
    })
    .await;
    sqlx::query("UPDATE awa.queue_ring_state SET current_slot = 0, generation = 0")
        .execute(&pool)
        .await
        .unwrap();
    enqueue(&pool).await;
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(handler.started.load(Ordering::SeqCst), 1);

    client.shutdown(Duration::from_secs(5)).await;
}

#[sqlx::test(migrations = false)]
async fn an_ordinary_shutdown_gives_no_reason(pool: PgPool) {
    migrations::run(&pool).await.unwrap();
    let client = client(&pool, TransitionWorkerRole::Auto, &Arc::default());
    client.start().await.unwrap();
    let stopped = client.stopped_by_ring_ledger();
    client.shutdown(Duration::from_secs(5)).await;
    assert_eq!(stopped.await, None);
}
