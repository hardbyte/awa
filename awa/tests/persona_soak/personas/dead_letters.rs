//! Dead letters: an outage sends a whole batch of jobs to the DLQ, and once it is over an
//! operator retries all of them, or gives up and purges them, in one batch operation. The
//! maintenance leader runs that operation next to promotion, rescue and ring rotation, so
//! the other personas' checks judge what a large one costs them.

use super::super::config::Persona;
use super::super::db::{connect_pool, ClientFactory};
use super::super::fleet::Fleet;
use super::super::ledger::{expect, flag};
use super::super::registry::QueueInfo;
use super::super::shared::Shared;
use super::{attach_events, backoff, queue, register_rows, tune};
use awa::model::batch_operations::{
    get_batch_operation, request_batch_operation_cancellation, submit_batch_operation,
    BatchOperation, BatchOperationSpec, BatchOperationState, SubmitBatchOperation,
};
use awa::model::{dlq, insert_many, JobFilter};
use awa::{Client, InsertOpts, JobArgs, JobContext, JobError, JobResult, Worker};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use std::collections::HashSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

pub const QUEUE: &str = "awa_soak_dead_letters";
const WORKERS: u32 = 32;
const INSERT_CHUNK: usize = 1_000;
const POLL: Duration = Duration::from_millis(500);
/// Longest wait for a round's jobs to reach the DLQ, for its operation to end, and for
/// the retried jobs to complete.
const STEP_LIMIT: Duration = Duration::from_secs(1_200);

#[derive(Debug, Clone, Serialize, Deserialize, JobArgs)]
pub struct DeadLetterJob {
    pub round: u64,
}

#[derive(Default)]
struct Outage {
    /// The newest round whose jobs succeed; later ones fail for good.
    over_for: AtomicU64,
    /// Jobs of the current round that completed.
    completed: Mutex<HashSet<i64>>,
}

struct DeadLetterWorker {
    shared: Arc<Shared>,
    outage: Arc<Outage>,
}

#[async_trait::async_trait]
impl Worker for DeadLetterWorker {
    fn kind(&self) -> &'static str {
        "dead_letter_job"
    }

    async fn perform(&self, ctx: &JobContext) -> Result<JobResult, JobError> {
        let _guard = self
            .shared
            .begin_execution(Persona::DeadLetters, &ctx.job, false);
        let args: DeadLetterJob = serde_json::from_value(ctx.job.args.clone())
            .map_err(|error| JobError::terminal(format!("bad args: {error}")))?;
        if args.round > self.outage.over_for.load(Ordering::Acquire) {
            return Err(JobError::terminal("downstream is gone"));
        }
        self.shared
            .record_completed_return(Persona::DeadLetters, &ctx.job)
            .await;
        self.outage
            .completed
            .lock()
            .expect("completed jobs")
            .insert(ctx.job.id);
        Ok(JobResult::Completed)
    }
}

fn client_factory(shared: Arc<Shared>, outage: Arc<Outage>) -> ClientFactory {
    Arc::new(move |pool| {
        let builder = Client::builder(pool)
            .queue(QUEUE, queue(WORKERS))
            .register_worker(DeadLetterWorker {
                shared: shared.clone(),
                outage: outage.clone(),
            });
        attach_events(tune(builder, &shared), &shared, &["dead_letter_job"])
            .build()
            .expect("build dead letter client")
    })
}

/// Enqueues one round's jobs; returns the ids of those that were stored.
async fn enqueue(
    shared: &Shared,
    pool: &PgPool,
    queue: &QueueInfo,
    round: u64,
) -> Result<Vec<i64>, String> {
    let persona = Persona::DeadLetters;
    let total = shared.config.dead_letters;
    let params = (0..total.min(INSERT_CHUNK))
        .map(|_| {
            awa::insert::params_with(
                &DeadLetterJob { round },
                InsertOpts {
                    queue: QUEUE.to_string(),
                    ..Default::default()
                },
            )
        })
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| error.to_string())?;
    let mut ids = Vec::with_capacity(total);
    while ids.len() < total && !shared.load_stop.is_stopped() {
        let count = params.len().min(total - ids.len());
        match insert_many(pool, &params[..count]).await {
            Ok(rows) => {
                queue
                    .enqueued
                    .fetch_add(rows.len() as i64, Ordering::Relaxed);
                shared.stats(persona).add("enqueued", rows.len() as i64);
                let outcomes = expect::COMPLETED | expect::FAILED;
                register_rows(shared, persona, &rows, |_| outcomes, 0);
                ids.extend(rows.iter().map(|row| row.id));
            }
            Err(error) => backoff(shared, error, persona).await,
        }
    }
    Ok(ids)
}

/// Polls until `done` holds. `Ok(false)` means that the load ended first.
async fn wait_for<F>(shared: &Shared, what: &str, mut done: impl FnMut() -> F) -> Result<bool, ()>
where
    F: std::future::Future<Output = bool>,
{
    let started = Instant::now();
    loop {
        if done().await {
            return Ok(true);
        }
        if shared.load_stop.sleep(POLL).await {
            return Ok(false);
        }
        if started.elapsed() > STEP_LIMIT {
            shared.violation(
                "dead_letters_stuck",
                format!("{what} took longer than {} s", STEP_LIMIT.as_secs()),
                vec![],
            );
            return Err(());
        }
    }
}

/// Runs one operation over the whole queue's dead letters. `None` if it was not accepted,
/// did not end, or the load ended first.
async fn run_operation(
    shared: &Shared,
    pool: &PgPool,
    spec: BatchOperationSpec,
    label: &str,
) -> Option<BatchOperation> {
    let request = SubmitBatchOperation {
        spec,
        filter: JobFilter::new().queue(QUEUE),
        submitted_by: Some("soak".into()),
        allow_all: false,
    };
    let operation = match submit_batch_operation(pool, request).await {
        Ok(operation) => operation,
        Err(error) => {
            if !shared.load_stop.is_stopped() {
                shared.violation(
                    "dead_letters_operation",
                    format!("the {label} operation was not accepted: {error}"),
                    vec![],
                );
            }
            return None;
        }
    };
    let ended = Mutex::new(None);
    let waited = wait_for(shared, &format!("the {label} operation"), || async {
        match get_batch_operation(pool, operation.id).await {
            Ok(current)
                if matches!(
                    current.state,
                    BatchOperationState::Completed
                        | BatchOperationState::Cancelled
                        | BatchOperationState::Failed
                ) =>
            {
                *ended.lock().expect("ended operation") = Some(current);
                true
            }
            _ => false,
        }
    })
    .await;
    if waited != Ok(true) {
        // Jobs it would still retry must not keep the run from going quiet.
        let _ = request_batch_operation_cancellation(pool, operation.id).await;
    }
    ended.into_inner().expect("ended operation")
}

/// One outage and what the operator does about it. `Err` leaves the persona's state
/// unknown, so no further round would mean anything.
async fn round(
    shared: &Shared,
    pool: &PgPool,
    queue: &QueueInfo,
    outage: &Outage,
    number: u64,
) -> Result<(), ()> {
    let stats = shared.stats(Persona::DeadLetters);
    outage.completed.lock().expect("completed jobs").clear();
    let ids = match enqueue(shared, pool, queue, number).await {
        Ok(ids) => ids,
        Err(error) => {
            shared.note("dead", format!("round {number} enqueued nothing: {error}"));
            return Err(());
        }
    };
    let expected = ids.len() as i64;
    let dead = wait_for(shared, "dead-lettering a round", || async {
        matches!(dlq::dlq_depth(pool, Some(QUEUE)).await, Ok(depth) if depth >= expected)
    })
    .await?;
    if !dead {
        return Ok(());
    }

    let purge = number.is_multiple_of(3);
    let (spec, label, mark) = if purge {
        (BatchOperationSpec::PurgeDlq, "purge", flag::DLQ_PURGED)
    } else {
        (BatchOperationSpec::RetryFromDlq, "retry", flag::DLQ_RETRIED)
    };
    shared.ledger.mark_many(&ids, mark);
    if !purge {
        outage.over_for.store(number, Ordering::Release);
    }
    let started = Instant::now();
    let Some(operation) = run_operation(shared, pool, spec, label).await else {
        return if shared.load_stop.is_stopped() {
            Ok(())
        } else {
            Err(())
        };
    };
    let took = started.elapsed();
    let rate = operation.processed as f64 / took.as_secs_f64().max(0.001);
    stats.add(&format!("{label}_rows"), operation.processed);
    stats.observe(&format!("{label}_ms"), took.as_millis() as i64);
    stats.observe(&format!("{label}_rows_per_second"), rate as i64);
    shared.note(
        "dead",
        format!(
            "round {number}: {label} of {} rows took {:.1} s ({rate:.0} a second)",
            operation.processed,
            took.as_secs_f64()
        ),
    );
    if operation.state != BatchOperationState::Completed || operation.processed != expected {
        shared.violation(
            "dead_letters_operation",
            format!(
                "{label} of {expected} dead letters ended {:?} after {} rows, {} skipped and {} errored",
                operation.state, operation.processed, operation.skipped, operation.errored
            ),
            operation.last_error.into_iter().collect(),
        );
    }
    if !purge {
        wait_for(shared, "completing the retried jobs", || async {
            outage.completed.lock().expect("completed jobs").len() >= ids.len()
        })
        .await?;
    }
    Ok(())
}

pub async fn run(shared: Arc<Shared>) -> Result<(), String> {
    let persona = Persona::DeadLetters;
    let queue_info = shared.queues.register(QUEUE, persona, false);
    let outage = Arc::new(Outage::default());
    let fleet = Fleet::start(
        &shared,
        "dead-letters",
        persona,
        1,
        10,
        2,
        vec![(queue_info.clone(), WORKERS as i64)],
        client_factory(shared.clone(), outage.clone()),
    )
    .await?;
    let pool = connect_pool(
        &shared.config.database_url,
        "soak_dead-letters_operator",
        shared.budget.reserve("dead-letters-operator", 2, 1),
    )
    .await
    .map_err(|error| error.to_string())?;
    let every = shared.config.dead_letters_every;
    shared.note(
        "dead",
        format!(
            "{} dead letters in one operation every {} s",
            shared.config.dead_letters,
            every.as_secs()
        ),
    );

    let mut number = 0u64;
    // The first round waits until the others are under load.
    let mut stopped = shared.load_stop.sleep(Duration::from_secs(60)).await;
    while !stopped {
        number += 1;
        let started = Instant::now();
        if round(&shared, &pool, &queue_info, &outage, number)
            .await
            .is_err()
        {
            break;
        }
        shared.stats(persona).add("rounds", 1);
        stopped = shared
            .load_stop
            .sleep(every.saturating_sub(started.elapsed()))
            .await;
    }

    shared.note("dead", format!("stopped after {number} rounds; draining"));
    shared.drain_stop.wait().await;
    fleet.shutdown_all(Duration::from_secs(20), &shared).await;
    pool.close().await;
    Ok(())
}
