//! Every step of the model of a unique key's lifetime, repeated on Awa itself.
//!
//! `AWA_MODEL_WALKS` names a file of walks that `correctness/blood` prints. After each step Awa must hold
//! the key for the job the model says, with each job in the state and place the model says. The Blood
//! models' workflow runs this:
//!
//! ```sh
//! (cd correctness/blood && blood run awa_models.unique_claim_lifetime.main > /tmp/walks.jsonl)
//! AWA_MODEL_WALKS=/tmp/walks.jsonl cargo test -p awa --test unique_claim_replay_test -- --ignored
//! ```
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use awa::model::dlq::{self, RetryFromDlqOpts};
use awa::model::queue_storage::{PruneOutcome, RotateOutcome};
use awa::model::unique_claims::{release_stale_unique_claims, UNIQUE_UNTIL_METADATA_KEY};
use awa::{
    insert_with, AwaError, InsertOpts, JobArgs, JobState, QueueStorage, QueueStorageConfig,
    UniqueOpts,
};
use awa_testing::setup::TestDatabase;
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use std::sync::Arc;
use std::time::Duration;

const NO_RETENTION: Duration = Duration::ZERO;
const HOUR: Duration = Duration::from_secs(3600);
const QUEUE: &str = "unique_replay";
/// Holds the jobs that only fill slots, so that the ring can turn.
const FILLER_QUEUE: &str = "unique_replay_filler";
/// The fewest slots a ring may have.
const SLOTS: usize = 4;
const SCHEMA: &str = "awa_replay";
/// Databases used at once, for each kind of receipts.
const GROUPS: usize = 4;
/// A job that no table holds.
const PRUNED_JOB: i64 = 1 << 40;

#[derive(Debug, Clone, Serialize, Deserialize, JobArgs)]
struct Report {
    walk: usize,
}

/// The key's owner, and each job's state and place.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
struct Seen {
    claim: String,
    jobs: Vec<String>,
}

#[derive(Debug, Deserialize)]
struct Step {
    act: String,
    refused: bool,
    then: Seen,
}

#[derive(Debug, Deserialize)]
struct Walk {
    keeps_done: bool,
    keeps_failed: bool,
    period: bool,
    start: Seen,
    steps: Vec<Step>,
}

struct Replay<'a> {
    pool: &'a PgPool,
    store: &'a QueueStorage,
    report: Report,
    opts: InsertOpts,
    key: Vec<u8>,
    /// The ids of the model's jobs, once enqueued.
    ids: Vec<Option<i64>>,
}

fn accepted<T>(result: Result<Option<T>, AwaError>) -> bool {
    match result {
        Ok(done) => done.is_some(),
        Err(AwaError::UniqueConflict { .. }) => false,
        Err(err) => panic!("{err}"),
    }
}

/// Leaves a finished job without a key in the open slot, because Awa does not rotate past an empty one.
async fn fill(pool: &PgPool, store: &QueueStorage) {
    let opts = InsertOpts {
        queue: FILLER_QUEUE.to_string(),
        ..Default::default()
    };
    insert_with(pool, &Report { walk: 0 }, opts)
        .await
        .expect("insert filler");
    let claimed = store
        .claim_runtime_batch(pool, FILLER_QUEUE, 1, HOUR)
        .await
        .expect("claim filler");
    let done = store
        .complete_runtime_batch(pool, &claimed)
        .await
        .expect("complete filler");
    assert_eq!(done.len(), 1);
}

async fn rotate(pool: &PgPool, store: &QueueStorage) {
    let outcome = store.rotate(pool).await.expect("rotate");
    assert!(
        matches!(outcome, RotateOutcome::Rotated { .. }),
        "{outcome:?}"
    );
}

/// Seals the open slot and makes it the oldest, the only one Awa prunes. The model's ring has two slots,
/// so one rotation does that there.
async fn seal(pool: &PgPool, store: &QueueStorage) {
    rotate(pool, store).await;
    for _ in 2..SLOTS {
        assert!(prune(pool, store, NO_RETENTION).await);
        fill(pool, store).await;
        rotate(pool, store).await;
    }
}

/// Prunes the oldest slot. False when a live job keeps it.
async fn prune(pool: &PgPool, store: &QueueStorage, failed_retention: Duration) -> bool {
    for _ in 0..250 {
        match store
            .prune_oldest(pool, failed_retention)
            .await
            .expect("prune")
        {
            PruneOutcome::Pruned { .. } => return true,
            PruneOutcome::SkippedActive { .. } => return false,
            PruneOutcome::Blocked { .. } => tokio::time::sleep(Duration::from_millis(20)).await,
            PruneOutcome::Noop => panic!("the ring has not turned yet"),
        }
    }
    panic!("another transaction keeps the oldest slot locked");
}

impl<'a> Replay<'a> {
    async fn start(pool: &'a PgPool, store: &'a QueueStorage, number: usize, walk: &Walk) -> Self {
        let mut states = vec![
            JobState::Scheduled,
            JobState::Available,
            JobState::Running,
            JobState::Retryable,
        ];
        if walk.keeps_done {
            states.push(JobState::Completed);
        }
        if walk.keeps_failed {
            states.push(JobState::Failed);
        }
        let unique = UniqueOpts {
            states: states
                .iter()
                .fold(0, |mask, s| mask | 1 << s.bit_position()),
            ..Default::default()
        };
        let opts = InsertOpts {
            queue: QUEUE.to_string(),
            ..Default::default()
        };
        let opts = if walk.period {
            opts.unique_for_period(unique, Duration::from_secs(1 << 30))
        } else {
            InsertOpts {
                unique: Some(unique),
                ..opts
            }
        };
        let report = Report { walk: number };
        let key = awa::prepare_job_insert(&report, opts.clone())
            .expect("prepare")
            .unique_key()
            .expect("key")
            .to_vec();
        if walk.start.claim == "leaked" {
            sqlx::query("INSERT INTO awa.job_unique_claims (unique_key, job_id) VALUES ($1, $2)")
                .bind(&key)
                .bind(PRUNED_JOB)
                .execute(pool)
                .await
                .expect("leak a claim");
        }
        Self {
            pool,
            store,
            report,
            opts,
            key,
            ids: vec![None; walk.start.jobs.len()],
        }
    }

    /// Runs `act` and says whether Awa did it.
    async fn run(&mut self, act: &str, place: &str) -> bool {
        let (name, job) = match act.split_once(' ') {
            Some((name, job)) => (name, job.parse::<usize>().expect("job")),
            None => (act, 0),
        };
        let id = self.ids[job].unwrap_or_default();
        match name {
            "enqueue" => match insert_with(self.pool, &self.report, self.opts.clone()).await {
                Ok(row) => {
                    self.ids[job] = Some(row.id);
                    true
                }
                Err(AwaError::UniqueConflict { .. }) => false,
                Err(err) => panic!("{err}"),
            },
            "complete" | "fail" => {
                let claimed = self
                    .store
                    .claim_runtime_batch(self.pool, QUEUE, 100, HOUR)
                    .await
                    .expect("claim");
                assert_eq!(claimed.iter().map(|c| c.job.id).collect::<Vec<_>>(), [id]);
                if name == "complete" {
                    self.store
                        .complete_runtime_batch(self.pool, &claimed)
                        .await
                        .expect("complete")
                        .len()
                        == 1
                } else {
                    let lease = claimed[0].job.run_lease;
                    accepted(
                        self.store
                            .fail_terminal(self.pool, id, lease, "boom", None)
                            .await,
                    )
                }
            }
            "move_to_dlq" => accepted(dlq::move_failed_to_dlq(self.pool, id, "replay").await),
            "purge_dlq" => dlq::purge_dlq_job(self.pool, id).await.expect("purge"),
            "retry" if place == "failed in dlq" => {
                accepted(dlq::retry_from_dlq(self.pool, id, &RetryFromDlqOpts::default()).await)
            }
            "retry" => accepted(self.store.retry_job(self.pool, id).await),
            "rotate" => {
                // The model's sealed slot is empty here. Awa's may still have rows of jobs that moved on.
                assert!(prune(self.pool, self.store, NO_RETENTION).await);
                seal(self.pool, self.store).await;
                true
            }
            "prune" => prune(self.pool, self.store, NO_RETENTION).await,
            "prune_and_carry" => prune(self.pool, self.store, HOUR).await,
            "sweep" => {
                let swept = release_stale_unique_claims(self.pool, None, 100, false)
                    .await
                    .expect("sweep");
                assert_eq!(swept.next, None);
                true
            }
            "period_ends" => {
                self.end_period().await;
                true
            }
            other => panic!("unknown step {other}"),
        }
    }

    /// Moves the end of the period into the past, wherever Awa keeps it. Awa only ever compares it with
    /// the time.
    async fn end_period(&self) {
        for table in ["ready_entries", "done_entries", "dlq_entries"] {
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "UPDATE {SCHEMA}.{table}
                 SET payload = jsonb_set(payload, ARRAY['metadata', $1], '1')
                 WHERE payload -> 'metadata' ? $1"
            )))
            .bind(UNIQUE_UNTIL_METADATA_KEY)
            .execute(self.pool)
            .await
            .expect("end the period of the jobs");
        }
        sqlx::query("UPDATE awa.job_unique_claims SET job_id = -1 WHERE job_id < 0")
            .execute(self.pool)
            .await
            .expect("end the period of the claim");
    }

    async fn seen(&self) -> Seen {
        let owner: Option<i64> =
            sqlx::query_scalar("SELECT job_id FROM awa.job_unique_claims WHERE unique_key = $1")
                .bind(&self.key)
                .fetch_optional(self.pool)
                .await
                .expect("claim");
        let claim = match owner {
            None => "free".to_string(),
            Some(PRUNED_JOB) => "leaked".to_string(),
            Some(id) if id < 0 => "held".to_string(),
            Some(id) => match self.ids.iter().position(|known| *known == Some(id)) {
                Some(job) => format!("job {job}"),
                None => format!("unknown job {id}"),
            },
        };
        let mut jobs = Vec::new();
        for id in &self.ids {
            jobs.push(self.job_seen(id.unwrap_or_default()).await);
        }
        Seen { claim, jobs }
    }

    async fn job_seen(&self, id: i64) -> String {
        let row: Option<(String, Option<i32>)> = sqlx::query_as(sqlx::AssertSqlSafe(format!(
            "SELECT jobs.state::text,
                    COALESCE(
                        (SELECT max(ready_slot) FROM {SCHEMA}.done_entries WHERE job_id = $1),
                        (SELECT ready_slot FROM {SCHEMA}.ready_entries WHERE job_id = $1
                         ORDER BY ready_generation DESC, lane_seq DESC LIMIT 1)
                    )
             FROM awa.jobs AS jobs WHERE jobs.id = $1"
        )))
        .bind(id)
        .fetch_optional(self.pool)
        .await
        .expect("job");
        let in_dlq: bool = dlq::get_dlq_job(self.pool, id)
            .await
            .expect("dlq")
            .is_some();
        let Some((state, slot)) = row else {
            return if in_dlq { "failed in dlq" } else { "none" }.to_string();
        };
        if in_dlq {
            return format!("{state} in dlq");
        }
        let open: i32 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
            "SELECT slot FROM {SCHEMA}.ring_cursor('queue')"
        )))
        .fetch_one(self.pool)
        .await
        .expect("cursor");
        let state = match state.as_str() {
            "available" | "running" => "live",
            "completed" => "done",
            other => other,
        };
        let place = if slot == Some(open) { "open" } else { "sealed" };
        format!("{state} in {place}")
    }

    /// Leaves nothing for the next walk to find.
    async fn clear(&mut self) {
        for claimed in self
            .store
            .claim_runtime_batch(self.pool, QUEUE, 100, HOUR)
            .await
            .expect("claim")
        {
            self.store
                .complete_runtime_batch(self.pool, &[claimed])
                .await
                .expect("complete");
        }
        for id in self.ids.iter().flatten() {
            dlq::purge_dlq_job(self.pool, *id).await.expect("purge");
        }
        assert!(prune(self.pool, self.store, NO_RETENTION).await);
        fill(self.pool, self.store).await;
        seal(self.pool, self.store).await;
        assert!(prune(self.pool, self.store, NO_RETENTION).await);
        self.end_period().await;
        sqlx::query("DELETE FROM awa.job_unique_claims")
            .execute(self.pool)
            .await
            .expect("clear the claims");
        self.ids.fill(None);
    }
}

/// Repeats every `GROUPS`th walk from `first` in a database of its own.
async fn replay_group(walks: &[Walk], first: usize, lease_claim_receipts: bool) -> usize {
    let mut taken_steps = 0;
    let db = TestDatabase::with_max_connections(4).await;
    let store = QueueStorage::new(QueueStorageConfig {
        schema: SCHEMA.to_string(),
        queue_slot_count: SLOTS,
        lease_slot_count: 2,
        lease_claim_receipts,
        ..Default::default()
    })
    .expect("store");
    store.install(db.pool()).await.expect("install");
    for _ in 1..SLOTS {
        fill(db.pool(), &store).await;
        rotate(db.pool(), &store).await;
    }
    for (number, walk) in walks.iter().enumerate().skip(first).step_by(GROUPS) {
        let mut replay = Replay::start(db.pool(), &store, number, walk).await;
        assert_eq!(replay.seen().await, walk.start, "walk {number} starts");
        let mut before = &walk.start;
        for (at, step) in walk.steps.iter().enumerate() {
            let job = step
                .act
                .split_once(' ')
                .and_then(|(_, job)| job.parse().ok());
            let place = &before.jobs[job.unwrap_or(0)];
            let done = replay.run(&step.act, place).await;
            let seen = replay.seen().await;
            if done == step.refused || seen != step.then {
                let taken: Vec<&str> = walk.steps[..=at].iter().map(|s| s.act.as_str()).collect();
                panic!(
                    "Awa and the model disagree (receipts: {lease_claim_receipts})\n\
                     keeps completed: {}, keeps failed: {}, period: {}, claim at first: {}\n\
                     steps: {taken:?}\n\
                     model: refused: {}, {:?}\n\
                     Awa:   refused: {}, {seen:?}",
                    walk.keeps_done,
                    walk.keeps_failed,
                    walk.period,
                    walk.start.claim,
                    step.refused,
                    step.then,
                    !done
                );
            }
            before = &step.then;
            taken_steps += 1;
        }
        replay.clear().await;
    }
    taken_steps
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "needs AWA_MODEL_WALKS, the walks correctness/blood prints"]
async fn awa_takes_every_step_the_model_does() {
    let path = std::env::var("AWA_MODEL_WALKS").expect("AWA_MODEL_WALKS");
    let walks: Vec<Walk> = std::fs::read_to_string(path)
        .expect("read the walks")
        .lines()
        .map(|line| serde_json::from_str(line).expect("walk"))
        .collect();
    assert!(walks.len() > GROUPS);
    let walks = Arc::new(walks);
    let mut groups = tokio::task::JoinSet::new();
    for lease_claim_receipts in [true, false] {
        for first in 0..GROUPS {
            let walks = walks.clone();
            groups.spawn(async move { replay_group(&walks, first, lease_claim_receipts).await });
        }
    }
    let mut taken = 0;
    while let Some(group) = groups.join_next().await {
        taken += group.expect("every walk agrees");
    }
    let steps: usize = walks.iter().map(|walk| walk.steps.len()).sum();
    assert_eq!(taken, 2 * steps);
    println!("Awa took {taken} steps as the model does");
}
