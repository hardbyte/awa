//! `awa queue await-drain` waits while a job is running and no longer.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use assert_cmd::Command;
use awa_testing::setup::TestDatabase;

fn awa(db: &TestDatabase) -> Command {
    let mut command = Command::cargo_bin("awa").expect("awa binary should build");
    command
        .env_remove("AWA_CONTEXT")
        .env("DATABASE_URL", db.url());
    command
}

async fn insert(db: &TestDatabase, queue: &str) -> i64 {
    sqlx::query_scalar(
        "SELECT id FROM awa.insert_job('await_drain_job', $1, '{}'::jsonb, '{}'::jsonb)",
    )
    .bind(queue)
    .fetch_one(db.pool())
    .await
    .expect("insert a job")
}

#[tokio::test(flavor = "multi_thread")]
async fn await_drain_waits_for_running_jobs_only_by_default() {
    let db = TestDatabase::queue_storage().await;
    let busy = insert(&db, "drain_busy").await;
    insert(&db, "drain_waiting").await;

    // Nothing runs yet. Jobs that only wait do not hold the default wait.
    awa(&db)
        .args([
            "queue",
            "await-drain",
            "--timeout",
            "10",
            "--poll-interval",
            "1",
        ])
        .assert()
        .success()
        .stdout("drained\n");
    // They hold it with --ready.
    awa(&db)
        .args([
            "queue",
            "await-drain",
            "--ready",
            "--timeout",
            "2",
            "--poll-interval",
            "1",
        ])
        .assert()
        .code(2);

    // A claimed job is running.
    let claimed: Vec<i64> =
        sqlx::query_scalar("SELECT job_id FROM awa.claim_ready_runtime('drain_busy', 1, 300, 600)")
            .fetch_all(db.pool())
            .await
            .expect("claim the job");
    assert_eq!(claimed, vec![busy]);
    let timed_out = awa(&db)
        .args([
            "queue",
            "await-drain",
            "--timeout",
            "2",
            "--poll-interval",
            "1",
        ])
        .assert()
        .code(2);
    let stderr = String::from_utf8_lossy(&timed_out.get_output().stderr).to_string();
    assert!(stderr.contains("1 running"), "{stderr}");
    // Another queue is not held by it.
    awa(&db)
        .args([
            "queue",
            "await-drain",
            "--queue",
            "drain_waiting",
            "--timeout",
            "10",
            "--poll-interval",
            "1",
        ])
        .assert()
        .success();

    // The wait ends once the job is over.
    awa(&db)
        .args(["job", "cancel", &busy.to_string()])
        .assert()
        .success();
    awa(&db)
        .args([
            "queue",
            "await-drain",
            "--queue",
            "drain_busy",
            "--timeout",
            "20",
            "--poll-interval",
            "1",
        ])
        .assert()
        .success()
        .stdout("drained\n");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_queue_name_covers_its_stripes_and_an_unknown_one_gets_a_warning() {
    let db = TestDatabase::queue_storage().await;
    insert(&db, "drain_striped#1").await;
    sqlx::query("SELECT awa.claim_ready_runtime('drain_striped#1', 1, 300, 600)")
        .execute(db.pool())
        .await
        .expect("claim the job");
    awa(&db)
        .args([
            "queue",
            "await-drain",
            "--queue",
            "drain_striped",
            "--timeout",
            "0",
        ])
        .assert()
        .code(2);

    let drained = awa(&db)
        .args(["queue", "await-drain", "--queue", "drain_stripped"])
        .args(["--timeout", "0", "--poll-interval", "1"])
        .assert()
        .success();
    let stderr = String::from_utf8_lossy(&drained.get_output().stderr).to_string();
    assert!(
        stderr.contains("no queue named 'drain_stripped' exists"),
        "{stderr}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_long_poll_interval_does_not_delay_the_timeout() {
    let db = TestDatabase::queue_storage().await;
    insert(&db, "drain_slow_poll").await;
    awa(&db)
        .args(["queue", "await-drain", "--ready", "--timeout", "1"])
        .args(["--poll-interval", "600"])
        .timeout(std::time::Duration::from_secs(60))
        .assert()
        .code(2);
}

/// A running job on canonical storage, with no maintenance leader to refresh
/// the cached counts.
async fn canonical_running_job(db: &TestDatabase) {
    sqlx::query(
        "INSERT INTO awa.jobs_hot (kind, queue, args, state, attempt, run_lease, attempted_at, heartbeat_at) \
         VALUES ('await_drain_job', 'drain_canonical', '{}'::jsonb, 'running', 1, 1, now(), now())",
    )
    .execute(db.pool())
    .await
    .expect("insert a running job");
}

fn assert_held_by_one_running_job(db: &TestDatabase) {
    let timed_out = awa(db)
        .args(["queue", "await-drain", "--timeout", "0"])
        .assert()
        .code(2);
    let stderr = String::from_utf8_lossy(&timed_out.get_output().stderr).to_string();
    assert!(stderr.contains("1 running"), "{stderr}");
}

#[tokio::test(flavor = "multi_thread")]
async fn running_jobs_on_canonical_storage_hold_the_wait() {
    let db = TestDatabase::canonical().await;
    canonical_running_job(&db).await;
    assert_held_by_one_running_job(&db);
}

#[tokio::test(flavor = "multi_thread")]
async fn canonical_jobs_hold_the_wait_during_the_storage_transition() {
    let db = TestDatabase::queue_storage().await;
    canonical_running_job(&db).await;
    sqlx::query(
        "UPDATE awa.storage_transition_state \
         SET state = 'mixed_transition', current_engine = 'canonical', \
             prepared_engine = 'queue_storage', finalized_at = NULL \
         WHERE singleton",
    )
    .execute(db.pool())
    .await
    .expect("enter the transition");
    assert_held_by_one_running_job(&db);
}
