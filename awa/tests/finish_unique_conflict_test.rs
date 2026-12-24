//! A unique job whose `states` mask leaves out `running` holds no claim while
//! it runs, so a duplicate can take its key. The job must still finish with
//! its own outcome, and the duplicate keeps the key (#809).

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use awa::{
    Client, JobArgs, JobError, JobResult, JobRow, JobState, QueueConfig, QueueStorage,
    QueueStorageConfig, UniqueOpts,
};
use awa_model::{admin, dlq, insert_with, AwaError, InsertOpts};
use awa_testing::setup::TestDatabase;
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Notify;

const WORKED: &str = "finish_worked";
const PARKED: &str = "finish_parked";

#[derive(Debug, Serialize, Deserialize, JobArgs)]
struct FinishUniqueJob {
    n: i64,
}

#[derive(Debug, Clone, Copy, PartialEq)]
enum Outcome {
    Completed,
    TerminalError,
    LastAttemptError,
    HandlerCancel,
    /// The operator cancels the job while its handler runs.
    OperatorCancel,
}

/// Every state but `without`.
fn states_without(without: &[JobState]) -> u8 {
    without
        .iter()
        .fold(u8::MAX, |mask, state| mask & !(1 << state.bit_position()))
}

async fn insert_unique(pool: &PgPool, queue: &str, states: u8, run_in: Option<Duration>) -> i64 {
    insert_with(
        pool,
        &FinishUniqueJob { n: 1 },
        InsertOpts {
            queue: queue.into(),
            max_attempts: 1,
            run_at: run_in.map(|delay| chrono::Utc::now() + delay),
            unique: Some(UniqueOpts {
                by_queue: false,
                by_args: true,
                by_period: None,
                states,
            }),
            ..Default::default()
        },
    )
    .await
    .expect("insert unique job")
    .id
}

async fn claim_holders(pool: &PgPool) -> Vec<i64> {
    sqlx::query_scalar("SELECT job_id FROM awa.job_unique_claims")
        .fetch_all(pool)
        .await
        .expect("claim holders")
}

async fn wait_until_finished(pool: &PgPool, id: i64) -> JobRow {
    // Well inside the default heartbeat staleness, so rescue can't be what
    // finishes the job.
    let deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let job = admin::get_job(pool, id).await.expect("read job");
        if job.state.is_terminal() || Instant::now() > deadline {
            return job;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Finish a job with `outcome` after a duplicate has taken its key. Returns
/// the finished job and the duplicate's id.
async fn finish_after_duplicate(pool: &PgPool, outcome: Outcome, dlq: bool) -> (JobRow, i64) {
    let states = states_without(&[JobState::Running, JobState::WaitingExternal]);
    let running = Arc::new(Notify::new());
    let proceed = Arc::new(Notify::new());
    let client = Client::builder(pool.clone())
        .queue(WORKED, QueueConfig::default())
        .dlq_enabled_by_default(dlq)
        .register::<FinishUniqueJob, _, _>({
            let (running, proceed) = (running.clone(), proceed.clone());
            move |_args: FinishUniqueJob, _ctx| {
                let (running, proceed) = (running.clone(), proceed.clone());
                async move {
                    running.notify_one();
                    proceed.notified().await;
                    match outcome {
                        Outcome::Completed | Outcome::OperatorCancel => Ok(JobResult::Completed),
                        Outcome::TerminalError => Err(JobError::terminal("handler failed")),
                        Outcome::LastAttemptError => Err(JobError::retryable_msg("handler failed")),
                        Outcome::HandlerCancel => Ok(JobResult::Cancel("handler cancelled".into())),
                    }
                }
            }
        })
        .build()
        .expect("build client");

    let job = insert_unique(pool, WORKED, states, None).await;
    client.start().await.expect("start client");
    tokio::time::timeout(Duration::from_secs(15), running.notified())
        .await
        .expect("the job starts");
    let duplicate = insert_unique(pool, PARKED, states, None).await;
    assert_eq!(claim_holders(pool).await, [duplicate]);

    if outcome == Outcome::OperatorCancel {
        admin::cancel(pool, job)
            .await
            .expect("cancel the running job")
            .expect("cancelled job");
    }
    proceed.notify_one();
    let finished = wait_until_finished(pool, job).await;
    client.shutdown(Duration::from_secs(5)).await;

    assert_eq!(
        claim_holders(pool).await,
        [duplicate],
        "the duplicate keeps the key"
    );
    let duplicate_state = admin::get_job(pool, duplicate).await.unwrap().state;
    assert_eq!(duplicate_state, JobState::Available);
    (finished, duplicate)
}

fn last_error(job: &JobRow) -> String {
    job.errors
        .as_ref()
        .and_then(|errors| errors.last())
        .and_then(|entry| entry.get("error"))
        .and_then(|error| error.as_str())
        .unwrap_or_default()
        .to_string()
}

#[tokio::test]
async fn a_completed_job_stays_completed() {
    let db = TestDatabase::queue_storage().await;
    let (job, _) = finish_after_duplicate(db.pool(), Outcome::Completed, false).await;
    assert_eq!(job.state, JobState::Completed);
    assert_eq!(last_error(&job), "");
}

#[tokio::test]
async fn a_failed_job_stays_failed_and_a_retry_checks_the_key() {
    for outcome in [Outcome::TerminalError, Outcome::LastAttemptError] {
        let db = TestDatabase::queue_storage().await;
        let pool = db.pool();
        let (job, duplicate) = finish_after_duplicate(pool, outcome, false).await;
        assert_eq!(job.state, JobState::Failed, "{outcome:?}");
        assert!(last_error(&job).contains("handler failed"), "{outcome:?}");

        let refused = admin::retry(pool, job.id).await;
        assert!(
            matches!(refused, Err(AwaError::UniqueConflict { .. })),
            "{refused:?}"
        );
        assert_eq!(claim_holders(pool).await, [duplicate]);

        // Once the key is free, the retry takes it again.
        sqlx::query("DELETE FROM awa.jobs WHERE id = $1")
            .bind(duplicate)
            .execute(pool)
            .await
            .expect("delete the duplicate");
        let retried = admin::retry(pool, job.id).await.unwrap().unwrap();
        assert_eq!(retried.state, JobState::Available);
        assert_eq!(claim_holders(pool).await, [job.id]);
    }
}

#[tokio::test]
async fn a_failed_job_reaches_the_dlq_and_a_retry_checks_the_key() {
    let db = TestDatabase::queue_storage().await;
    let pool = db.pool();
    let (job, duplicate) = finish_after_duplicate(pool, Outcome::TerminalError, true).await;
    assert_eq!(job.state, JobState::Failed);
    let dead_letter = dlq::get_dlq_job(pool, job.id).await.unwrap();
    assert!(dead_letter.is_some(), "the job is in the DLQ");

    let refused = dlq::retry_from_dlq(pool, job.id, &Default::default()).await;
    assert!(
        matches!(refused, Err(AwaError::UniqueConflict { .. })),
        "{refused:?}"
    );
    assert_eq!(claim_holders(pool).await, [duplicate]);
}

#[tokio::test]
async fn a_cancelled_job_keeps_its_reason() {
    let db = TestDatabase::queue_storage().await;
    let (job, _) = finish_after_duplicate(db.pool(), Outcome::HandlerCancel, false).await;
    assert_eq!(job.state, JobState::Cancelled);
    assert!(last_error(&job).contains("handler cancelled"));
}

#[tokio::test]
async fn an_operator_can_cancel_a_running_job() {
    let db = TestDatabase::queue_storage().await;
    let (job, _) = finish_after_duplicate(db.pool(), Outcome::OperatorCancel, false).await;
    assert_eq!(job.state, JobState::Cancelled);
}

/// Waiting jobs meet the same conflict when the mask leaves out the state
/// they wait in.
#[tokio::test]
async fn an_operator_can_cancel_waiting_jobs() {
    let db = TestDatabase::queue_storage().await;
    let pool = db.pool();
    let hour = Some(Duration::from_secs(3600));

    let states = states_without(&[JobState::Scheduled]);
    let scheduled = insert_unique(pool, WORKED, states, hour).await;
    let drained = insert_unique(pool, "finish_drained", states, hour).await;
    let holder = insert_unique(pool, PARKED, states, None).await;

    let cancelled = admin::cancel(pool, scheduled).await.unwrap().unwrap();
    assert_eq!(cancelled.state, JobState::Cancelled);
    assert_eq!(admin::drain_queue(pool, "finish_drained").await.unwrap(), 1);
    let state = admin::get_job(pool, drained).await.unwrap().state;
    assert_eq!(state, JobState::Cancelled);
    assert_eq!(claim_holders(pool).await, [holder]);
}

/// Rescue ends an attempt that has no retry left as it would be ended by its
/// worker.
#[tokio::test]
async fn a_rescued_last_attempt_fails_and_keeps_its_reason() {
    for dead_letters in [false, true] {
        let db = TestDatabase::queue_storage().await;
        let pool = db.pool();
        let store = QueueStorage::new(QueueStorageConfig::default()).unwrap();
        let states = states_without(&[JobState::Running]);
        let job = insert_unique(pool, WORKED, states, None).await;
        let claimed = store
            .claim_runtime_batch(pool, WORKED, 10, Duration::from_millis(1))
            .await
            .unwrap();
        assert_eq!(claimed.len(), 1);
        let duplicate = insert_unique(pool, PARKED, states, None).await;
        tokio::time::sleep(Duration::from_millis(50)).await;

        let rescued = store
            .rescue_expired_deadlines_with_dlq(pool, &|_| dead_letters)
            .await
            .unwrap();
        assert_eq!(rescued.len(), 1);
        let job = admin::get_job(pool, job).await.unwrap();
        assert_eq!(job.state, JobState::Failed);
        assert!(!last_error(&job).contains("duplicate"), "{:?}", job.errors);
        assert_eq!(
            dlq::get_dlq_job(pool, job.id).await.unwrap().is_some(),
            dead_letters
        );
        assert_eq!(claim_holders(pool).await, [duplicate]);
        let refused = if dead_letters {
            dlq::retry_from_dlq(pool, job.id, &Default::default()).await
        } else {
            admin::retry(pool, job.id).await
        };
        assert!(
            matches!(refused, Err(AwaError::UniqueConflict { .. })),
            "{refused:?}"
        );
    }
}
