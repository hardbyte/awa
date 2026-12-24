//! A job that awa can't read back, which SQL producers can insert, fails on
//! its own. It doesn't stop the queue, the promotion of scheduled jobs, or
//! the job list.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use awa::*;
use awa_testing::setup::TestDatabase;
use serde::{Deserialize, Serialize};
use sqlx::AssertSqlSafe;
use std::time::Duration;

#[derive(Debug, Serialize, Deserialize, JobArgs)]
struct Plain {}

struct PlainWorker;

#[async_trait::async_trait]
impl Worker for PlainWorker {
    fn kind(&self) -> &'static str {
        Plain::kind()
    }

    async fn perform(&self, _ctx: &JobContext) -> Result<JobResult, JobError> {
        Ok(JobResult::Completed)
    }
}

const DEEP: &str = "(repeat('[', 200) || repeat(']', 200))";

/// Each case is a job as SQL would insert it: args, state, `run_at`,
/// metadata and tags. The last item is the part named in the job's error, or
/// `None` for a job that still runs.
fn cases() -> Vec<([String; 5], Option<&'static str>)> {
    let case = |args: &str, state: &str, run_at: &str, metadata: &str, tags: &str| {
        [args, state, run_at, metadata, tags].map(String::from)
    };
    let (obj, avail, now, none) = ("'{}'", "available", "NULL", "'{}'");
    vec![
        (case(DEEP, avail, now, obj, none), Some("args")),
        (case(DEEP, "scheduled", "now()", obj, none), Some("args")),
        (
            case("'{\"n\": 1e400}'", avail, now, obj, none),
            Some("args"),
        ),
        (
            case(
                obj,
                avail,
                now,
                &format!("('{{\"a\":' || {DEEP} || '}}')"),
                none,
            ),
            Some("metadata"),
        ),
        (case(obj, avail, now, "'[1]'", none), Some("metadata")),
        (case(obj, avail, now, obj, "ARRAY[NULL, 'a']"), None),
        (case(obj, avail, "'-infinity'", obj, none), None),
        (case(obj, avail, "'infinity'", obj, none), None),
        (case(obj, "scheduled", "'-infinity'", obj, none), None),
        // Older than 32,767 of the default priority aging intervals.
        (
            case(obj, avail, "(now() - interval '24 days')", obj, none),
            None,
        ),
    ]
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unreadable_job_fails_alone() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter("warn")
        .with_ansi(false)
        .with_test_writer()
        .try_init();
    let db = TestDatabase::queue_storage().await;
    let pool = db.pool();
    let mut jobs = Vec::new();
    for ([args, state, run_at, metadata, tags], unreadable) in cases() {
        let insert = format!(
            "SELECT (awa.insert_job_compat('plain', 'q', {args}::jsonb, '{state}', 2::smallint, \
             25::smallint, {run_at}::timestamptz, {metadata}::jsonb, {tags}::text[])).id"
        );
        let id: i64 = sqlx::query_scalar(AssertSqlSafe(insert.clone()))
            .fetch_one(pool)
            .await
            .unwrap_or_else(|err| panic!("{insert}: {err}"));
        jobs.push((insert, id, unreadable));
    }
    let never: i64 = sqlx::query_scalar(
        "SELECT (awa.insert_job_compat('plain', 'q', '{}', 'scheduled', 2::smallint, \
         25::smallint, 'infinity')).id",
    )
    .fetch_one(pool)
    .await
    .unwrap();

    let listed = admin::find_jobs(pool, &Default::default(), Default::default())
        .await
        .unwrap();
    assert_eq!(listed.len(), jobs.len() + 1);

    let client = Client::builder(pool.clone())
        .queue(
            "q",
            QueueConfig {
                poll_interval: Duration::from_millis(50),
                ..Default::default()
            },
        )
        .register_worker(PlainWorker)
        .build()
        .unwrap();
    client.start().await.unwrap();

    for (insert, id, unreadable) in jobs {
        let deadline = std::time::Instant::now() + Duration::from_secs(20);
        let job = loop {
            let job = admin::get_job(pool, id)
                .await
                .unwrap_or_else(|err| panic!("{insert}: {err}"));
            if job.state.is_terminal() {
                break job;
            }
            assert!(
                std::time::Instant::now() < deadline,
                "{insert}: still {:?}",
                job.state
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        match unreadable {
            None => assert_eq!(job.state, JobState::Completed, "{insert}"),
            Some(field) => {
                assert_eq!(job.state, JobState::Failed, "{insert}");
                assert_eq!(job.attempt, 1, "{insert}");
                let errors = job.errors.unwrap();
                let message = errors[0]["error"].as_str().unwrap();
                assert!(
                    message.starts_with(&format!("the job's {field} can't be read")),
                    "{insert}: {message}"
                );
            }
        }
    }
    let never = admin::get_job(pool, never).await.unwrap();
    assert_eq!(never.state, JobState::Scheduled);
    client.shutdown(Duration::from_secs(5)).await;
}

/// All schedules are read by one statement, so one that can't be read would
/// stop every other.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_unreadable_schedule_leaves_the_others_running() {
    let db = TestDatabase::queue_storage().await;
    let pool = db.pool();
    for (name, args, metadata, tags) in [
        ("deep-args", DEEP, "'{}'", "'{}'"),
        ("large-number", "'{}'", "'{\"n\": 1e400}'", "'{}'"),
        ("null-tag", "'{}'", "'{}'", "ARRAY[NULL, 'a']"),
        ("plain", "'{}'", "'{}'", "'{}'"),
    ] {
        sqlx::query(AssertSqlSafe(format!(
            "INSERT INTO awa.cron_jobs (name, cron_expr, kind, queue, args, metadata, tags) \
             VALUES ('{name}', '* * * * * *', 'plain', '{name}', {args}::jsonb, \
                     {metadata}::jsonb, {tags}::text[])"
        )))
        .execute(pool)
        .await
        .unwrap();
    }
    let schedules = awa_model::cron::list_cron_jobs(pool).await.unwrap();
    assert_eq!(schedules.len(), 4);
    assert_eq!(schedules[2].tags, vec!["a".to_string()]);

    let client = Client::builder(pool.clone())
        .queue("plain", QueueConfig::default())
        .register_worker(PlainWorker)
        .build()
        .unwrap();
    client.start().await.unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    loop {
        let fired: bool = sqlx::query_scalar(
            "SELECT last_enqueued_at IS NOT NULL FROM awa.cron_jobs WHERE name = 'plain'",
        )
        .fetch_one(pool)
        .await
        .unwrap();
        if fired {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the readable schedule never fired"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    client.shutdown(Duration::from_secs(5)).await;
}
