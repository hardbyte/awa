//! A job claimed at an aged priority ends its attempt once, whatever its
//! handler did and however the attempt ended.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use async_trait::async_trait;
use awa::model::{insert, migrations, JobState, QueueStorage, QueueStorageConfig, UniqueOpts};
use awa::{Client, InsertOpts, JobArgs, JobContext, JobError, JobResult, QueueConfig, Worker};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[derive(Debug, Clone, Serialize, Deserialize, JobArgs)]
struct AgedJob {
    what: String,
}

struct AgedWorker(Arc<Mutex<BTreeMap<String, usize>>>);

#[async_trait]
impl Worker for AgedWorker {
    fn kind(&self) -> &'static str {
        "aged_job"
    }

    async fn perform(&self, ctx: &JobContext) -> Result<JobResult, JobError> {
        let job: AgedJob = serde_json::from_value(ctx.job.args.clone())
            .map_err(|err| JobError::terminal(err.to_string()))?;
        assert_eq!(ctx.job.priority, 1, "the job was not aged");
        match job.what.as_str() {
            "progress" => {
                ctx.set_progress(50, "half");
                ctx.flush_progress().await.map_err(JobError::retryable)?;
            }
            "callback" => {
                ctx.register_callback(Duration::from_secs(3600))
                    .await
                    .map_err(JobError::retryable)?;
            }
            _ => {}
        }
        *self
            .0
            .lock()
            .expect("runs lock")
            .entry(job.what)
            .or_default() += 1;
        Ok(JobResult::Completed)
    }
}

/// Receipts on: only an attempt that registers a callback has a lease.
#[sqlx::test(migrations = false)]
async fn aged_jobs_complete_once(pool: PgPool) {
    aged_jobs_run_once(pool, "awa", true).await;
}

/// Receipts off: every attempt has a lease.
#[sqlx::test(migrations = false)]
async fn aged_jobs_complete_once_without_receipts(pool: PgPool) {
    aged_jobs_run_once(pool, "aged_without_receipts", false).await;
}

/// The leader looks for attempts without a heartbeat for longer than the
/// staleness set here, so one that was not completed runs again.
async fn aged_jobs_run_once(pool: PgPool, schema: &str, lease_claim_receipts: bool) {
    migrations::run(&pool).await.expect("migrate");
    let config = QueueStorageConfig {
        schema: schema.into(),
        lease_claim_receipts,
        ..Default::default()
    };
    if schema != "awa" {
        QueueStorage::new(config.clone())
            .expect("store")
            .install(&pool)
            .await
            .expect("install the schema");
    }
    let runs = Arc::new(Mutex::new(BTreeMap::new()));
    let client = Client::builder(pool.clone())
        .queue("aged", QueueConfig::default())
        .queue_storage(config, Duration::from_secs(1), Duration::from_millis(250))
        .heartbeat_interval(Duration::from_millis(200))
        .heartbeat_staleness(Duration::from_secs(2))
        .heartbeat_rescue_interval(Duration::from_millis(200))
        .leader_election_interval(Duration::from_millis(100))
        .register_worker(AgedWorker(runs.clone()))
        .build()
        .expect("client");
    client.start().await.expect("start");

    let kinds = ["plain", "tagged", "unique", "progress", "callback"];
    let mut tx = pool.begin().await.expect("begin");
    for what in kinds {
        let opts = InsertOpts {
            queue: "aged".into(),
            tags: if what == "tagged" {
                vec!["t".into()]
            } else {
                vec![]
            },
            unique: (what == "unique").then(UniqueOpts::default),
            ..Default::default()
        };
        insert::insert_with(&mut *tx, &AgedJob { what: what.into() }, opts)
            .await
            .expect("insert");
    }
    // Longer than the default aging interval.
    let aged = sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE {schema}.ready_entries SET run_at = now() - interval '10 minutes'"
    )))
    .execute(&mut *tx)
    .await
    .expect("age the jobs");
    assert_eq!(aged.rows_affected(), 5);
    tx.commit().await.expect("commit");

    tokio::time::sleep(Duration::from_secs(8)).await;
    client.shutdown(Duration::from_secs(5)).await;
    let once: BTreeMap<String, usize> = kinds.iter().map(|what| (what.to_string(), 1)).collect();
    assert_eq!(*runs.lock().expect("runs lock"), once);
    let leases: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT count(*) FROM {schema}.leases"
    )))
    .fetch_one(&pool)
    .await
    .expect("count leases");
    assert_eq!(leases, 0, "a completed attempt kept its lease");
}

/// Ends its first, aged attempt the way the job names, and completes any
/// later attempt.
struct OutcomeWorker(Arc<Mutex<BTreeMap<String, usize>>>);

#[async_trait]
impl Worker for OutcomeWorker {
    fn kind(&self) -> &'static str {
        "aged_job"
    }

    async fn perform(&self, ctx: &JobContext) -> Result<JobResult, JobError> {
        let job: AgedJob = serde_json::from_value(ctx.job.args.clone())
            .map_err(|err| JobError::terminal(err.to_string()))?;
        let run = {
            let mut runs = self.0.lock().expect("runs lock");
            let run = runs.entry(job.what.clone()).or_default();
            *run += 1;
            *run
        };
        if run > 1 {
            return Ok(JobResult::Completed);
        }
        assert_eq!(ctx.job.priority, 1, "the job was not aged");
        match job.what.as_str() {
            "retry" => Ok(JobResult::RetryAfter(Duration::from_millis(100))),
            "snooze" => Ok(JobResult::Snooze(Duration::from_millis(100))),
            "cancel" => Ok(JobResult::Cancel("not wanted".into())),
            "terminal" => Err(JobError::terminal("cannot be done")),
            "exhausted" => Err(JobError::retryable_msg("last attempt")),
            other => Err(JobError::terminal(format!("unknown outcome {other}"))),
        }
    }
}

/// Receipts on: these attempts have no lease.
#[sqlx::test(migrations = false)]
async fn aged_attempts_end_once(pool: PgPool) {
    aged_attempts_end_once_in(pool, "awa", true).await;
}

/// Receipts off: every attempt has a lease.
#[sqlx::test(migrations = false)]
async fn aged_attempts_end_once_without_receipts(pool: PgPool) {
    aged_attempts_end_once_in(pool, "aged_outcomes_without_receipts", false).await;
}

/// As `aged_jobs_run_once`, for attempts that do not complete: an attempt
/// that was not ended is rescued and runs again, which the run counts show.
async fn aged_attempts_end_once_in(pool: PgPool, schema: &str, lease_claim_receipts: bool) {
    migrations::run(&pool).await.expect("migrate");
    let config = QueueStorageConfig {
        schema: schema.into(),
        lease_claim_receipts,
        ..Default::default()
    };
    let store = QueueStorage::new(config.clone()).expect("store");
    if schema != "awa" {
        store.install(&pool).await.expect("install the schema");
    }
    let runs = Arc::new(Mutex::new(BTreeMap::new()));
    let client = Client::builder(pool.clone())
        .queue("aged", QueueConfig::default())
        .queue_storage(config, Duration::from_secs(1), Duration::from_millis(250))
        .heartbeat_interval(Duration::from_millis(200))
        .heartbeat_staleness(Duration::from_secs(2))
        .heartbeat_rescue_interval(Duration::from_millis(200))
        .leader_election_interval(Duration::from_millis(100))
        .register_worker(OutcomeWorker(runs.clone()))
        .build()
        .expect("client");
    client.start().await.expect("start");

    // What the first attempt does, how often the job runs, and where it ends.
    let outcomes = [
        ("retry", 2, JobState::Completed),
        ("snooze", 2, JobState::Completed),
        ("cancel", 1, JobState::Cancelled),
        ("terminal", 1, JobState::Failed),
        ("exhausted", 1, JobState::Failed),
    ];
    let mut ids = Vec::new();
    let mut tx = pool.begin().await.expect("begin");
    for (what, _, _) in &outcomes {
        let opts = InsertOpts {
            queue: "aged".into(),
            max_attempts: if *what == "exhausted" { 1 } else { 5 },
            ..Default::default()
        };
        let job = insert::insert_with(
            &mut *tx,
            &AgedJob {
                what: (*what).into(),
            },
            opts,
        )
        .await
        .expect("insert");
        ids.push(job.id);
    }
    // Longer than the default aging interval.
    let aged = sqlx::query(sqlx::AssertSqlSafe(format!(
        "UPDATE {schema}.ready_entries SET run_at = now() - interval '10 minutes'"
    )))
    .execute(&mut *tx)
    .await
    .expect("age the jobs");
    assert_eq!(aged.rows_affected(), 5);
    tx.commit().await.expect("commit");

    tokio::time::sleep(Duration::from_secs(8)).await;
    client.shutdown(Duration::from_secs(5)).await;

    let expected: BTreeMap<String, usize> = outcomes
        .iter()
        .map(|(what, runs, _)| (what.to_string(), *runs))
        .collect();
    assert_eq!(*runs.lock().expect("runs lock"), expected);
    for ((what, _, state), id) in outcomes.iter().zip(ids) {
        let job = store
            .load_job(&pool, id)
            .await
            .expect("load the job")
            .unwrap_or_else(|| panic!("the {what} job is gone"));
        assert_eq!(job.state, *state, "{what}");
    }
    let leases: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "SELECT count(*) FROM {schema}.leases"
    )))
    .fetch_one(&pool)
    .await
    .expect("count leases");
    assert_eq!(leases, 0, "an ended attempt kept its lease");
}
