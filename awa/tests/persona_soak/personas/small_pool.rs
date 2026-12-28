//! Small pool: one runtime with 6 connections and a short wait for one, so that a
//! heartbeat can fail for want of a connection. Each round starts a few jobs, lets them
//! heartbeat, then takes every free connection for longer than the wait. The jobs must
//! keep running where they are: a job started again while its handler still holds it was
//! rescued from a live runtime.
//!
//! A hold must disturb nothing but this runtime, because other personas' checks go on being
//! judged through it. So the runtime never leads maintenance, which would stop promotion,
//! rescue and rotation for every queue while it waits, and a second runtime with a pool of
//! the usual size can lead when no other persona has one.

use super::super::config::Persona;
use super::super::db::{connect_pool, ClientFactory, RuntimePool};
use super::super::fleet::Fleet;
use super::super::ledger::expect;
use super::super::rng::Rng;
use super::super::shared::Shared;
use super::{attach_events, backoff, queue, register_rows, tune};
use awa::model::insert_many;
use awa::{Client, InsertOpts, JobArgs, JobContext, JobError, JobResult, Worker};
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use std::collections::HashSet;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const QUEUE: &str = "awa_soak_small_pool";
/// A runtime must serve a queue. Nothing is enqueued here.
const LEADER_QUEUE: &str = "awa_soak_small_pool_leader";
const LEADER_POOL_SIZE: u32 = 8;
const POOL_SIZE: u32 = 6;
const JOBS_PER_ROUND: usize = 8;
/// Twice a round's jobs, so that a rescued job finds a worker while its first handler
/// still runs.
const WORKERS: u32 = 16;
const SLICE: Duration = Duration::from_millis(500);

#[derive(Debug, Clone, Serialize, Deserialize, JobArgs)]
pub struct SmallPoolJob {
    pub round: u64,
    pub hold_ms: u64,
    /// Progress travels in a heartbeat batch of its own, after the one for the other jobs.
    pub progress: bool,
}

/// The lengths of one round, from the run's heartbeat timings.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct Round {
    /// How long the runtime waits for a connection.
    acquire_timeout: Duration,
    /// How long its connections are held: past the wait, but short enough that a
    /// heartbeat tried again soon after the failure arrives before the staleness.
    hold: Duration,
    /// From a round's inserts to its hold: most of an interval, so that the last
    /// heartbeat, or the claim, is usually well before the hold.
    lead: Duration,
    /// How long each job runs. Long enough to be rescued if the pass after the failed
    /// heartbeat comes a full interval later, and no longer, because until the jobs are
    /// parked they keep the rings from turning.
    job: Duration,
}

impl Round {
    fn new(heartbeat: Duration, staleness: Duration) -> Self {
        let acquire_timeout = heartbeat.max(Duration::from_secs(5));
        let lead = heartbeat * 2 / 3 + Duration::from_secs(2);
        Self {
            acquire_timeout,
            hold: acquire_timeout * 3 / 2,
            lead,
            job: lead + staleness,
        }
    }
}

struct SmallPoolWorker {
    shared: Arc<Shared>,
    held: Arc<Mutex<HashSet<i64>>>,
}

#[async_trait::async_trait]
impl Worker for SmallPoolWorker {
    fn kind(&self) -> &'static str {
        "small_pool_job"
    }

    async fn perform(&self, ctx: &JobContext) -> Result<JobResult, JobError> {
        let _guard = self
            .shared
            .begin_execution(Persona::SmallPool, &ctx.job, false);
        let args: SmallPoolJob = serde_json::from_value(ctx.job.args.clone())
            .map_err(|error| JobError::terminal(format!("bad args: {error}")))?;
        let id = ctx.job.id;
        // An aborted handler leaves its entry, so its rerun is found too.
        if !self.held.lock().expect("held jobs").insert(id) {
            self.shared.violation(
                "live_job_rescued",
                format!("job {id} was started again while a live runtime still held it"),
                vec![format!(
                    "{{\"job_id\":{id},\"round\":{},\"attempt\":{},\"progress\":{}}}",
                    args.round, ctx.job.attempt, args.progress
                )],
            );
        }
        let ends = Instant::now() + Duration::from_millis(args.hold_ms);
        while Instant::now() < ends && !self.shared.load_stop.is_stopped() {
            tokio::time::sleep(SLICE).await;
            if args.progress {
                let left = ends.saturating_duration_since(Instant::now()).as_millis() as u64;
                let done = 100 - (left * 100 / args.hold_ms.max(1)).min(100);
                ctx.set_progress(done as u8, "holding");
            }
        }
        self.held.lock().expect("held jobs").remove(&id);
        self.shared
            .record_completed_return(Persona::SmallPool, &ctx.job)
            .await;
        Ok(JobResult::Completed)
    }
}

fn client_factory(
    shared: Arc<Shared>,
    queue_name: &'static str,
    workers: u32,
    may_lead: bool,
) -> ClientFactory {
    let held = Arc::new(Mutex::new(HashSet::new()));
    Arc::new(move |pool| {
        let builder = Client::builder(pool)
            .queue(queue_name, queue(workers))
            .register_worker(SmallPoolWorker {
                shared: shared.clone(),
                held: held.clone(),
            });
        attach_events(tune(builder, &shared), &shared, &["small_pool_job"])
            .maintenance_leader(may_lead)
            .build()
            .expect("build small pool client")
    })
}

/// Takes each connection as it comes free and keeps them all until `hold` is over.
async fn hold_connections(shared: &Shared, pool: &PgPool, hold: Duration) -> usize {
    let ends = Instant::now() + hold;
    let mut held = Vec::new();
    while Instant::now() < ends && !shared.load_stop.is_stopped() {
        match tokio::time::timeout(SLICE, pool.acquire()).await {
            Ok(Ok(connection)) => held.push(connection),
            Ok(Err(_)) => tokio::time::sleep(SLICE).await,
            Err(_) => {}
        }
    }
    held.len()
}

pub async fn run(shared: Arc<Shared>) -> Result<(), String> {
    let persona = Persona::SmallPool;
    let heartbeat = shared.config.heartbeat_interval;
    let round = Round::new(heartbeat, shared.config.heartbeat_staleness);
    let queue_info = shared.queues.register(QUEUE, persona, false);
    let leader_queue = shared.queues.register(LEADER_QUEUE, persona, false);
    let leader = Fleet::start(
        &shared,
        "small-pool-leader",
        persona,
        1,
        LEADER_POOL_SIZE,
        2,
        vec![(leader_queue, 1)],
        client_factory(shared.clone(), LEADER_QUEUE, 1, true),
    )
    .await?;
    let fleet = Fleet::start(
        &shared,
        "small-pool",
        persona,
        1,
        RuntimePool {
            size: POOL_SIZE,
            acquire_timeout: Some(round.acquire_timeout),
        },
        2,
        vec![(queue_info.clone(), WORKERS as i64)],
        client_factory(shared.clone(), QUEUE, WORKERS, false),
    )
    .await?;
    let producer_pool = connect_pool(
        &shared.config.database_url,
        "soak_small-pool_producer",
        shared.budget.reserve("small-pool-producer", 1, 1),
    )
    .await
    .map_err(|error| error.to_string())?;
    shared.note(
        "smallpool",
        format!(
            "{JOBS_PER_ROUND} jobs of {} s a round on {} connections, all held for {} s against a wait of {} s",
            round.job.as_secs(),
            fleet.pool_size(),
            round.hold.as_secs(),
            round.acquire_timeout.as_secs()
        ),
    );

    let mut rng = Rng::for_task(shared.config.seed, "small-pool");
    let mut number = 0u64;
    while !shared.load_stop.is_stopped() {
        number += 1;
        let params = (0..JOBS_PER_ROUND)
            .map(|index| {
                awa::insert::params_with(
                    &SmallPoolJob {
                        round: number,
                        hold_ms: round.job.as_millis() as u64,
                        progress: index % 2 == 1,
                    },
                    InsertOpts {
                        queue: QUEUE.to_string(),
                        ..Default::default()
                    },
                )
            })
            .collect::<Result<Vec<_>, _>>()
            .map_err(|error| error.to_string())?;
        let started = Instant::now();
        match insert_many(&producer_pool, &params).await {
            Ok(rows) => {
                queue_info
                    .enqueued
                    .fetch_add(rows.len() as i64, Ordering::Relaxed);
                shared.stats(persona).add("enqueued", rows.len() as i64);
                register_rows(&shared, persona, &rows, |_| expect::COMPLETED, 0);
            }
            Err(error) => {
                backoff(&shared, error, persona).await;
                continue;
            }
        }
        if shared.load_stop.sleep(round.lead).await {
            break;
        }
        if let Some(pool) = fleet.pool_of(0).await {
            // The runtime cannot claim during the hold, so its own queue is not stalled.
            queue_info.hold();
            let held = hold_connections(&shared, &pool, round.hold).await;
            queue_info.release();
            shared.stats(persona).add("holds", 1);
            shared.stats(persona).add("connections_held", held as i64);
        }
        // Rounds begin at different points between two heartbeats.
        let gap = heartbeat.mul_f64(0.5 + rng.below(1_000) as f64 / 1_000.0);
        let rest = (round.job + gap).saturating_sub(started.elapsed());
        shared.load_stop.sleep(rest).await;
    }

    shared.note(
        "smallpool",
        format!("load stopped after {number} rounds; draining"),
    );
    shared.drain_stop.wait().await;
    fleet.shutdown_all(Duration::from_secs(20), &shared).await;
    leader.shutdown_all(Duration::from_secs(20), &shared).await;
    producer_pool.close().await;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::Round;
    use std::time::Duration;

    #[test]
    fn a_retry_soon_after_a_failed_heartbeat_arrives_in_time_at_the_default_timings() {
        let second = Duration::from_secs(1);
        let (heartbeat, staleness) = (30 * second, 90 * second);
        let round = Round::new(heartbeat, staleness);
        assert!(round.hold > round.acquire_timeout, "a heartbeat must fail");
        // The last heartbeat is at most an interval before the hold.
        assert!(heartbeat + round.hold < staleness);
        // A pass that ends with the hold and then rests for an interval comes too late for
        // attempts whose last heartbeat was at the start of the round, and finds them running.
        assert!(round.lead + round.hold + heartbeat > staleness);
        assert!(round.lead + round.hold + heartbeat < round.job);
        // Shorter than the soak's limit for a pin on the queue ring.
        assert!(round.job < 120 * second);
    }
}
