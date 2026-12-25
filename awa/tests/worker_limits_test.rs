//! What a handler returns or records always settles its job: text PostgreSQL
//! can't store, times it can't add, and JSON that can't be read back must not
//! leave a job running, unreadable, or in the way of others.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use awa::admin;
use awa::*;
use awa_testing::setup::TestDatabase;
use serde::{Deserialize, Serialize};
use serde_json::json;
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[derive(Debug, Serialize, Deserialize, JobArgs)]
struct Limit {
    case: String,
}

fn nested(levels: usize) -> serde_json::Value {
    (0..levels).fold(json!(1), |value, _| json!([value]))
}

struct LimitWorker {
    results: Arc<Mutex<BTreeMap<String, String>>>,
}

impl LimitWorker {
    fn note<T: std::fmt::Debug, E: std::fmt::Display>(&self, case: &str, result: Result<T, E>) {
        let text = match result {
            Ok(value) => format!("ok {value:?}"),
            Err(err) => err.to_string(),
        };
        self.results.lock().unwrap().insert(case.into(), text);
    }
}

#[async_trait::async_trait]
impl Worker for LimitWorker {
    fn kind(&self) -> &'static str {
        Limit::kind()
    }

    async fn perform(&self, ctx: &JobContext) -> Result<JobResult, JobError> {
        let args: Limit = serde_json::from_value(ctx.job.args.clone()).unwrap();
        let case = args.case.as_str();
        match case {
            "snooze forever" => Ok(JobResult::Snooze(Duration::MAX)),
            "retry after forever" => Ok(JobResult::RetryAfter(Duration::MAX)),
            "cancel with nul" => Ok(JobResult::Cancel("a\0b".into())),
            "terminal with nul" => Err(JobError::terminal("a\0b")),
            "retryable with nul" => Err(JobError::retryable_msg("a\0b")),
            "panic with nul" => panic!("a\0b"),
            "deep progress" => {
                self.note(case, ctx.update_metadata(json!({ "d": nested(101) })));
                Ok(JobResult::Completed)
            }
            "progress with nul" => {
                self.note(case, ctx.update_metadata(json!({ "d": "a\0b" })));
                Ok(JobResult::Completed)
            }
            "message with nul" => {
                ctx.set_progress(5, "a\0b");
                self.note(case, ctx.flush_progress().await);
                Err(JobError::terminal("done"))
            }
            "deep output" => {
                self.note(case, ctx.set_output(&nested(101)));
                Ok(JobResult::Completed)
            }
            "callback forever" => {
                let guard = ctx.register_callback(Duration::MAX).await.unwrap();
                Ok(JobResult::WaitForCallback(guard))
            }
            "deep callback payload" => {
                let guard = ctx
                    .register_callback(Duration::from_secs(60))
                    .await
                    .unwrap();
                let resumed =
                    admin::resume_external(ctx.pool(), guard.id(), Some(nested(101)), None).await;
                self.note(case, resumed.map(|_| ()));
                Ok(JobResult::Completed)
            }
            "deepest allowed" => {
                ctx.update_metadata(json!({ "d": nested(100) }))
                    .map_err(JobError::retryable)?;
                ctx.flush_progress().await.map_err(JobError::retryable)?;
                ctx.set_output(&nested(100)).map_err(JobError::retryable)?;
                let guard = ctx
                    .register_callback(Duration::from_secs(60))
                    .await
                    .unwrap();
                let (pool, id) = (ctx.pool().clone(), guard.id());
                let resume = tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_millis(200)).await;
                    admin::resume_external(&pool, id, Some(nested(100)), None).await
                });
                let payload = ctx.wait_for_callback(guard).await;
                resume.await.unwrap().unwrap();
                self.note(case, payload.map(|payload| payload == nested(100)));
                Ok(JobResult::Completed)
            }
            other => panic!("unknown case {other}"),
        }
    }
}

fn limits_client(
    pool: &sqlx::PgPool,
    results: &Arc<Mutex<BTreeMap<String, String>>>,
) -> ClientBuilder {
    Client::builder(pool.clone()).register_worker(LimitWorker {
        results: results.clone(),
    })
}

async fn insert_case(pool: &sqlx::PgPool, case: &str) -> i64 {
    let job = insert_with(
        pool,
        &Limit { case: case.into() },
        InsertOpts {
            queue: "limits".into(),
            max_attempts: 2,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    job.id
}

async fn wait_for_state(pool: &sqlx::PgPool, case: &str, job_id: i64, state: JobState) -> JobRow {
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        let job = admin::get_job(pool, job_id)
            .await
            .unwrap_or_else(|err| panic!("{case}: {err}"));
        if job.state == state {
            return job;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "{case}: still {:?}, expected {state:?}",
            job.state
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn every_handler_outcome_settles_its_job() {
    let db = TestDatabase::queue_storage().await;
    let pool = db.pool();
    let results = Arc::default();
    let client = limits_client(pool, &results)
        .queue(
            "limits",
            QueueConfig {
                poll_interval: Duration::from_millis(50),
                ..Default::default()
            },
        )
        .heartbeat_interval(Duration::from_millis(100))
        .build()
        .unwrap();
    client.start().await.unwrap();

    let cases = [
        ("snooze forever", JobState::Scheduled, None),
        ("retry after forever", JobState::Retryable, None),
        ("cancel with nul", JobState::Cancelled, Some("a\u{FFFD}b")),
        ("terminal with nul", JobState::Failed, Some("a\u{FFFD}b")),
        ("retryable with nul", JobState::Failed, Some("a\u{FFFD}b")),
        ("panic with nul", JobState::Failed, Some("a\u{FFFD}b")),
        ("deep progress", JobState::Completed, None),
        ("progress with nul", JobState::Completed, None),
        ("message with nul", JobState::Failed, Some("done")),
        ("deep output", JobState::Completed, None),
        ("callback forever", JobState::WaitingExternal, None),
        ("deep callback payload", JobState::Completed, None),
        ("deepest allowed", JobState::Completed, None),
    ];
    let mut jobs = Vec::new();
    for (case, state, error) in cases {
        jobs.push((case, state, error, insert_case(pool, case).await));
    }
    for (case, state, error, job_id) in jobs {
        let job = wait_for_state(pool, case, job_id, state).await;
        if let Some(expected) = error {
            let errors = job.errors.unwrap_or_default();
            let message = errors.last().unwrap()["error"].as_str().unwrap();
            assert!(message.contains(expected), "{case}: {message:?}");
        }
        if case.ends_with("forever") && state != JobState::WaitingExternal {
            assert!(
                job.run_at > chrono::Utc::now() + chrono::TimeDelta::days(300_000),
                "{case}: {}",
                job.run_at
            );
        }
        if case == "message with nul" {
            assert_eq!(job.progress.unwrap()["message"], "a\u{FFFD}b");
        }
    }

    let results = results.lock().unwrap().clone();
    let result = |case: &str| results[case].as_str();
    for case in ["deep progress", "deep output", "deep callback payload"] {
        assert!(
            result(case).contains("100 levels"),
            "{case}: {}",
            result(case)
        );
    }
    assert!(result("progress with nul").contains("null byte"));
    assert_eq!(result("message with nul"), "ok ()");
    assert_eq!(result("deepest allowed"), "ok true");

    let listed = admin::find_jobs(pool, &Default::default(), Default::default())
        .await
        .unwrap();
    assert_eq!(listed.len(), cases.len());
    client.shutdown(Duration::from_secs(5)).await;
}

/// `Duration::MAX` is how "never" is usually written.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_client_whose_times_are_all_forever_still_works() {
    let db = TestDatabase::queue_storage().await;
    let pool = db.pool();
    let results = Arc::default();
    let forever = Duration::MAX;
    let client = limits_client(pool, &results)
        .queue(
            "limits",
            QueueConfig {
                poll_interval: Duration::from_millis(50),
                deadline_duration: forever,
                priority_aging_interval: forever,
                ..Default::default()
            },
        )
        .queue_retention(
            "limits",
            RetentionPolicy {
                completed: forever,
                failed: forever,
                dlq: Some(forever),
            },
        )
        .heartbeat_interval(Duration::from_millis(100))
        .heartbeat_staleness(forever)
        .heartbeat_rescue_interval(Duration::from_millis(100))
        .deadline_rescue_interval(Duration::from_millis(100))
        .callback_rescue_interval(Duration::from_millis(100))
        .priority_aging_interval(forever)
        .completed_retention(forever)
        .failed_retention(forever)
        .descriptor_retention(forever)
        .dlq_retention(forever)
        .cleanup_interval(Duration::from_millis(100))
        .runtime_snapshot_interval(forever)
        .queue_stats_interval(forever)
        .terminal_count_rollup_interval(forever)
        .build()
        .unwrap();
    client.start().await.unwrap();

    let completed = insert_case(pool, "deep output").await;
    let failed = insert_case(pool, "terminal with nul").await;
    wait_for_state(pool, "completed", completed, JobState::Completed).await;
    wait_for_state(pool, "failed", failed, JobState::Failed).await;
    // Several rescue and cleanup passes. Queue storage keeps a failed job for
    // its retention; a completed one goes with its ring slot.
    tokio::time::sleep(Duration::from_secs(2)).await;
    wait_for_state(pool, "failed", failed, JobState::Failed).await;
    tokio::time::timeout(Duration::from_secs(30), client.shutdown(forever))
        .await
        .expect("an idle client stops at once, however long it may take");
}
