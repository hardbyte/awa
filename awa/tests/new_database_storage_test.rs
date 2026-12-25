//! `awa migrate` puts a new database on queue storage (v075), whether or not
//! a worker has started, and leaves one with work on the old engine alone.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use awa::{Client, JobArgs, JobResult, QueueConfig, QueueStorageConfig};
use awa_model::{insert_with, migrations, storage, InsertOpts, QueueStorage};
use awa_testing::setup::{reset_to_canonical, TestDatabase};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use std::time::Duration;
use tokio::sync::mpsc;

const QUEUE: &str = "new_database";
const CUSTOM: &str = "new_database_custom";

#[derive(Debug, Serialize, Deserialize, JobArgs)]
struct NewDatabaseJob {
    n: i64,
}

fn client(pool: &PgPool, schema: &str) -> (Client, mpsc::UnboundedReceiver<i64>) {
    client_with(
        pool,
        QueueStorageConfig {
            schema: schema.into(),
            ..Default::default()
        },
    )
}

fn client_with(
    pool: &PgPool,
    storage: QueueStorageConfig,
) -> (Client, mpsc::UnboundedReceiver<i64>) {
    let (seen, runs) = mpsc::unbounded_channel();
    let client = Client::builder(pool.clone())
        .queue(
            QUEUE,
            QueueConfig {
                poll_interval: Duration::from_millis(50),
                ..QueueConfig::default()
            },
        )
        .queue_storage(storage, Duration::from_secs(1), Duration::from_secs(1))
        .register::<NewDatabaseJob, _, _>(move |args: NewDatabaseJob, _ctx| {
            let seen = seen.clone();
            async move {
                let _ = seen.send(args.n);
                Ok(JobResult::Completed)
            }
        })
        .build()
        .expect("client should build");
    (client, runs)
}

async fn insert(pool: &PgPool, n: i64) {
    insert_with(
        pool,
        &NewDatabaseJob { n },
        InsertOpts {
            queue: QUEUE.into(),
            ..Default::default()
        },
    )
    .await
    .expect("insert");
}

async fn active_schema(pool: &PgPool) -> Option<String> {
    sqlx::query_scalar("SELECT awa.active_queue_storage_schema()")
        .fetch_one(pool)
        .await
        .expect("active schema")
}

async fn replay_v075(pool: &PgPool) {
    for (_, _, sql) in migrations::migration_sql_range(74, 75) {
        sqlx::raw_sql(awa_model::audited_sql(sql))
            .execute(pool)
            .await
            .expect("replay v075");
    }
}

async fn expect_run(runs: &mut mpsc::UnboundedReceiver<i64>, n: i64) {
    let ran = tokio::time::timeout(Duration::from_secs(20), runs.recv())
        .await
        .expect("the job should run");
    assert_eq!(ran, Some(n));
}

/// Whether parked slots and compact claim routing are on.
async fn parking_and_routing(pool: &PgPool) -> (bool, bool) {
    let mut enabled = [false; 2];
    for (enabled, table) in enabled
        .iter_mut()
        .zip(["awa.ring_parking_state", "awa.claim_route_state"])
    {
        let installed: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
            .bind(table)
            .fetch_one(pool)
            .await
            .expect("installed");
        if installed {
            *enabled = sqlx::query_scalar(awa_model::audited_sql(format!(
                "SELECT enabled FROM {table}"
            )))
            .fetch_one(pool)
            .await
            .expect("state");
        }
    }
    enabled.into()
}

async fn migrate_to(pool: &PgPool, from: i32, to: i32) {
    for (_, _, sql) in migrations::migration_sql_range(from, to) {
        sqlx::raw_sql(awa_model::audited_sql(sql))
            .execute(pool)
            .await
            .expect("migrate");
    }
}

#[tokio::test]
async fn only_an_unused_database_starts_with_parking_and_routing() {
    let db = TestDatabase::empty().await;
    let pool = db.pool().clone();
    migrations::run(&pool).await.expect("migrate");
    assert_eq!(parking_and_routing(&pool).await, (true, true));

    // An owner's later choice stands, though the database is still unused.
    sqlx::query("SELECT awa.configure_ring_parking('awa', false)")
        .execute(&pool)
        .await
        .expect("turn parking off");
    migrate_to(&pool, 78, 79).await;
    assert_eq!(parking_and_routing(&pool).await, (false, true));
    sqlx::query("SELECT awa.configure_ring_parking('awa', true)")
        .execute(&pool)
        .await
        .expect("turn parking on");

    insert(&pool, 1).await;
    let (client, mut runs) = client(&pool, "awa");
    client.start().await.expect("start");
    expect_run(&mut runs, 1).await;
    client.shutdown(Duration::from_secs(5)).await;
}

/// A worker that lacks a feature may come back to a database that was used
/// before, even if it holds no job and no worker is live.
#[tokio::test]
async fn a_used_database_keeps_parking_and_routing_off() {
    let db = TestDatabase::empty().await;
    let pool = db.pool().clone();
    migrate_to(&pool, 0, 78).await;
    insert(&pool, 1).await;
    sqlx::query("TRUNCATE awa.ready_entries, awa.ready_segments")
        .execute(&pool)
        .await
        .expect("empty the database");
    migrations::run(&pool).await.expect("migrate");
    assert_eq!(parking_and_routing(&pool).await, (false, false));
}

/// The migration waits for a released worker's first report, then leaves both
/// features off instead of failing on a live worker that lacks them.
#[tokio::test]
async fn a_worker_reporting_during_the_migration_keeps_parking_and_routing_off() {
    let db = TestDatabase::empty().await;
    let pool = db.pool().clone();
    migrate_to(&pool, 0, 78).await;

    let mut report = pool.begin().await.expect("begin");
    let reporter: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *report)
        .await
        .expect("pid");
    sqlx::query(
        "INSERT INTO awa.runtime_instances (
             instance_id, hostname, pid, version, started_at, last_seen_at,
             snapshot_interval_ms, healthy, postgres_connected, poll_loop_alive,
             heartbeat_alive, maintenance_alive, shutting_down, leader, queues
         ) VALUES (
             gen_random_uuid(), 'released', 1, '0.6.21', now(), now(),
             10000, true, true, true, true, true, false, false, '[]'
         )",
    )
    .execute(&mut *report)
    .await
    .expect("report");

    let migrating = tokio::spawn({
        let pool = pool.clone();
        async move { migrations::run(&pool).await }
    });
    tokio::time::timeout(Duration::from_secs(30), async {
        while !migrating.is_finished()
            && !sqlx::query_scalar::<_, bool>(
                "SELECT EXISTS (SELECT 1 FROM pg_stat_activity
                                WHERE $1 = ANY(pg_blocking_pids(pid)))",
            )
            .bind(reporter)
            .fetch_one(&pool)
            .await
            .expect("blocked")
        {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the migration should reach the report's lock");
    report.commit().await.expect("commit the report");
    migrating.await.expect("join").expect("migrate");
    assert_eq!(parking_and_routing(&pool).await, (false, false));
}

/// The case of #935: jobs enqueued before the first worker starts.
#[tokio::test]
async fn jobs_enqueued_before_the_first_worker_use_queue_storage() {
    let db = TestDatabase::empty().await;
    let pool = db.pool().clone();
    migrations::run(&pool).await.expect("migrate");
    assert_eq!(active_schema(&pool).await.as_deref(), Some("awa"));

    insert(&pool, 1).await;
    let canonical: i64 = sqlx::query_scalar("SELECT count(*) FROM awa.jobs_hot")
        .fetch_one(&pool)
        .await
        .expect("canonical rows");
    assert_eq!(canonical, 0);

    let (client, mut runs) = client(&pool, "awa");
    client.start().await.expect("start");
    expect_run(&mut runs, 1).await;
    client.shutdown(Duration::from_secs(5)).await;

    let before = storage::status(&pool).await.expect("status");
    replay_v075(&pool).await;
    migrations::run(&pool).await.expect("migrate again");
    let after = storage::status(&pool).await.expect("status");
    assert_eq!(before.transition_epoch, after.transition_epoch);
}

#[tokio::test]
async fn a_database_with_canonical_jobs_or_a_staged_transition_is_left_alone() {
    let db = TestDatabase::empty().await;
    let pool = db.pool().clone();
    migrations::run(&pool).await.expect("migrate");
    reset_to_canonical(&pool).await;
    insert(&pool, 1).await;
    replay_v075(&pool).await;
    assert_eq!(
        storage::status(&pool).await.expect("status").state,
        "canonical"
    );
    assert_eq!(active_schema(&pool).await, None);

    sqlx::query("DELETE FROM awa.jobs_hot")
        .execute(&pool)
        .await
        .expect("drain");
    storage::prepare(&pool, "queue_storage", serde_json::json!({"schema": "awa"}))
        .await
        .expect("prepare");
    replay_v075(&pool).await;
    assert_eq!(
        storage::status(&pool).await.expect("status").state,
        "prepared"
    );
}

#[tokio::test]
async fn a_custom_schema_worker_takes_over_an_unused_new_database() {
    let db = TestDatabase::empty().await;
    let pool = db.pool().clone();
    migrations::run(&pool).await.expect("migrate");

    let (first, mut runs) = client(&pool, CUSTOM);
    first.start().await.expect("start on the custom schema");
    assert_eq!(active_schema(&pool).await.as_deref(), Some(CUSTOM));
    insert(&pool, 1).await;
    expect_run(&mut runs, 1).await;

    let (other, _runs) = client(&pool, "awa");
    let err = other.start().await.expect_err("the schemas differ");
    assert!(err.to_string().contains(CUSTOM), "{err}");
    first.shutdown(Duration::from_secs(5)).await;
}

#[tokio::test]
async fn a_custom_schema_worker_refuses_a_database_the_default_schema_has_used() {
    let db = TestDatabase::empty().await;
    let pool = db.pool().clone();
    migrations::run(&pool).await.expect("migrate");
    insert(&pool, 1).await;

    let (custom, _runs) = client(&pool, CUSTOM);
    let err = custom
        .start()
        .await
        .expect_err("the default schema holds a job");
    assert!(
        err.to_string().contains("transition state requires"),
        "{err}"
    );
    assert_eq!(active_schema(&pool).await.as_deref(), Some("awa"));
}

/// #689: rotation follows the installed slot counts, so a runtime configured
/// with others could not complete or rescue claims in the slots above its own.
#[tokio::test]
async fn slot_counts_that_differ_from_the_installed_ones_are_refused() {
    let db = TestDatabase::empty().await;
    let pool = db.pool().clone();
    migrations::run(&pool).await.expect("migrate");
    let config = |claim_slot_count| QueueStorageConfig {
        schema: CUSTOM.into(),
        claim_slot_count,
        ..Default::default()
    };
    let (worker, mut runs) = client_with(&pool, config(4));
    worker.start().await.expect("install with 4 claim slots");
    insert(&pool, 1).await;
    expect_run(&mut runs, 1).await;
    worker.shutdown(Duration::from_secs(5)).await;

    for other in [2, 8] {
        let err = QueueStorage::new(config(other))
            .unwrap()
            .prepare_schema(&pool)
            .await
            .expect_err("preparing keeps the installed counts");
        assert!(err.to_string().contains("claim_slot_count=4"), "{err}");

        let (worker, _runs) = client_with(&pool, config(other));
        let err = worker.start().await.expect_err("the counts differ");
        assert!(err.to_string().contains("claim_slot_count=4"), "{err}");
    }
}
