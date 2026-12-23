//! The external-resource recipe in `docs/external-resources.md`, as
//! executable cases (#920).
//!
//! A job owns an external resource (a sandbox, a VM, a volume) across a parked
//! wait. The `ledger` module is the application side of the recipe: one row
//! per job recording which attempt (`run_lease`) holds the resource, its
//! lifecycle state, and an `epoch` that every transition bumps. Every write is
//! a compare-and-set on those columns, so awa's attempt fencing extends to the
//! application's own bookkeeping without holding a lock across an external
//! call. `resource_teardowns` records which instances were destroyed, standing
//! in for calls to the provider.
//!
//! Each test is one of the five failure modes listed in the issue.
//!
//! Set DATABASE_URL=postgres://postgres:test@localhost:15432/awa_test

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use awa::audited_sql;
use awa::model::admin;
use awa::{
    AwaError, Client, JobArgs, JobContext, JobError, JobEvent, JobResult, JobRow, JobState,
    QueueConfig, Worker,
};
use awa_testing::setup::TestDatabase;
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{mpsc, Barrier, Notify};

mod ledger {
    use awa::model::admin;
    use awa::{AwaError, JobState};
    use sqlx::{PgPool, Postgres, Transaction};

    pub async fn install(pool: &PgPool) {
        sqlx::raw_sql(
            "CREATE TABLE resource_ledger (
                 job_id bigint PRIMARY KEY,
                 holder_lease bigint NOT NULL,
                 state text NOT NULL CHECK (state IN
                     ('provisioning', 'active', 'suspending', 'suspended', 'released')),
                 epoch bigint NOT NULL DEFAULT 0,
                 instance integer NOT NULL DEFAULT 0,
                 lost boolean NOT NULL DEFAULT false
             );
             CREATE TABLE resource_pending_teardowns (
                 job_id bigint NOT NULL,
                 instance integer NOT NULL,
                 PRIMARY KEY (job_id, instance)
             );
             CREATE TABLE resource_teardowns (
                 job_id bigint NOT NULL,
                 instance integer NOT NULL
             );",
        )
        .execute(pool)
        .await
        .expect("install resource ledger");
    }

    #[derive(Debug, Clone, PartialEq, Eq, sqlx::FromRow)]
    pub struct Entry {
        pub holder_lease: i64,
        pub state: String,
        pub epoch: i64,
        pub instance: i32,
    }

    pub async fn entry(pool: &PgPool, job_id: i64) -> Option<Entry> {
        sqlx::query_as(
            "SELECT holder_lease, state, epoch, instance FROM resource_ledger WHERE job_id = $1",
        )
        .bind(job_id)
        .fetch_optional(pool)
        .await
        .expect("read ledger entry")
    }

    /// Record, in the transaction that gives up an instance, that its
    /// teardown is owed. The row stays until the provider confirms, so a
    /// crash before the provider call leaves work the reaper can find.
    async fn owe_teardown(tx: &mut Transaction<'_, Postgres>, job_id: i64, instance: i32) {
        sqlx::query(
            "INSERT INTO resource_pending_teardowns (job_id, instance) VALUES ($1, $2) \
             ON CONFLICT DO NOTHING",
        )
        .bind(job_id)
        .bind(instance)
        .execute(&mut **tx)
        .await
        .expect("record owed teardown");
    }

    /// Record that attempt `run_lease` intends to hold the resource, before
    /// anything is created at the provider. A newer attempt takes the entry
    /// over and gets back the instance an older attempt left live, whose
    /// teardown is now owed; an older attempt gets `None`.
    pub async fn claim(pool: &PgPool, job_id: i64, run_lease: i64) -> Option<Option<i32>> {
        let mut tx = pool.begin().await.expect("begin claim");
        let inserted = sqlx::query(
            "INSERT INTO resource_ledger (job_id, holder_lease, state) \
             VALUES ($1, $2, 'provisioning') \
             ON CONFLICT (job_id) DO NOTHING",
        )
        .bind(job_id)
        .bind(run_lease)
        .execute(&mut *tx)
        .await
        .expect("insert ledger entry")
        .rows_affected()
            == 1;
        if inserted {
            tx.commit().await.expect("commit claim");
            return Some(None);
        }
        let prior: Option<(String, i32)> = sqlx::query_as(
            "UPDATE resource_ledger AS next \
             SET holder_lease = $2, state = 'provisioning', epoch = prior.epoch + 1, lost = false \
             FROM (SELECT job_id, state, instance, epoch FROM resource_ledger \
                   WHERE job_id = $1 AND holder_lease < $2 FOR UPDATE) AS prior \
             WHERE next.job_id = prior.job_id \
             RETURNING prior.state, prior.instance",
        )
        .bind(job_id)
        .bind(run_lease)
        .fetch_optional(&mut *tx)
        .await
        .expect("take over ledger entry");
        let Some((state, instance)) = prior else {
            tx.commit().await.expect("commit claim");
            return None;
        };
        let orphaned = (state == "active").then_some(instance);
        if let Some(instance) = orphaned {
            owe_teardown(&mut tx, job_id, instance).await;
        }
        tx.commit().await.expect("commit claim");
        Some(orphaned)
    }

    /// Return the live instance for attempt `run_lease`, provisioning a new
    /// one if the entry is not active. Reacquiring an active instance bumps
    /// the epoch too, so a suspender that observed the entry earlier fails
    /// its compare-and-set. `None` means the attempt no longer holds the
    /// resource and must not touch it.
    pub async fn ensure_active(pool: &PgPool, job_id: i64, run_lease: i64) -> Option<i32> {
        sqlx::query_scalar(
            "UPDATE resource_ledger \
             SET instance = CASE WHEN state = 'active' THEN instance ELSE instance + 1 END, \
                 lost = CASE WHEN state = 'active' THEN lost ELSE false END, \
                 state = 'active', \
                 epoch = epoch + 1 \
             WHERE job_id = $1 AND holder_lease = $2 AND state <> 'released' \
             RETURNING instance",
        )
        .bind(job_id)
        .bind(run_lease)
        .fetch_optional(pool)
        .await
        .expect("ensure active instance")
    }

    /// Commit the intent to suspend, and the teardown it owes, before the
    /// irreversible provider call, as a compare-and-set on the epoch the
    /// caller observed. Returns the instance to tear down and the epoch that
    /// `finish_suspend` must match.
    pub async fn begin_suspend(
        pool: &PgPool,
        job_id: i64,
        run_lease: i64,
        observed_epoch: i64,
    ) -> Option<(i32, i64)> {
        let mut tx = pool.begin().await.expect("begin suspend");
        let won: Option<(i32, i64)> = sqlx::query_as(
            "UPDATE resource_ledger SET state = 'suspending', epoch = epoch + 1 \
             WHERE job_id = $1 AND holder_lease = $2 AND epoch = $3 AND state = 'active' \
             RETURNING instance, epoch",
        )
        .bind(job_id)
        .bind(run_lease)
        .bind(observed_epoch)
        .fetch_optional(&mut *tx)
        .await
        .expect("begin suspend");
        if let Some((instance, _)) = won {
            owe_teardown(&mut tx, job_id, instance).await;
        }
        tx.commit().await.expect("commit suspend");
        won
    }

    pub async fn finish_suspend(pool: &PgPool, job_id: i64, epoch: i64) -> bool {
        sqlx::query(
            "UPDATE resource_ledger SET state = 'suspended' \
             WHERE job_id = $1 AND epoch = $2 AND state = 'suspending'",
        )
        .bind(job_id)
        .bind(epoch)
        .execute(pool)
        .await
        .expect("finish suspend")
        .rows_affected()
            == 1
    }

    /// Release the resource held by attempt `run_lease`. The outer `None`
    /// means this lease no longer held it. The inner value is the instance
    /// to tear down, owed in the same transaction: only an `active` entry
    /// has one, since a `suspending` entry already owes its teardown and a
    /// `provisioning` or `suspended` entry has no live instance.
    pub async fn release(pool: &PgPool, job_id: i64, run_lease: i64) -> Option<Option<i32>> {
        let mut tx = pool.begin().await.expect("begin release");
        let prior: Option<(String, i32)> = sqlx::query_as(
            "UPDATE resource_ledger AS next \
             SET state = 'released', epoch = prior.epoch + 1 \
             FROM (SELECT job_id, state, instance, epoch FROM resource_ledger \
                   WHERE job_id = $1 AND holder_lease = $2 AND state <> 'released' \
                   FOR UPDATE) AS prior \
             WHERE next.job_id = prior.job_id \
             RETURNING prior.state, prior.instance",
        )
        .bind(job_id)
        .bind(run_lease)
        .fetch_optional(&mut *tx)
        .await
        .expect("release ledger entry");
        let owed = prior
            .as_ref()
            .and_then(|(state, instance)| (state == "active").then_some(*instance));
        if let Some(instance) = owed {
            owe_teardown(&mut tx, job_id, instance).await;
        }
        tx.commit().await.expect("commit release");
        prior.map(|_| owed)
    }

    /// The provider call: destroy `instance`, then clear the owed record.
    /// The provider delete must be idempotent, because a crash after it and
    /// before the clear makes the reaper repeat it.
    pub async fn teardown(pool: &PgPool, job_id: i64, instance: i32) {
        sqlx::query("INSERT INTO resource_teardowns (job_id, instance) VALUES ($1, $2)")
            .bind(job_id)
            .bind(instance)
            .execute(pool)
            .await
            .expect("record teardown");
        sqlx::query("DELETE FROM resource_pending_teardowns WHERE job_id = $1 AND instance = $2")
            .bind(job_id)
            .bind(instance)
            .execute(pool)
            .await
            .expect("clear owed teardown");
    }

    pub async fn teardowns(pool: &PgPool, job_id: i64) -> Vec<i32> {
        sqlx::query_scalar(
            "SELECT instance FROM resource_teardowns WHERE job_id = $1 ORDER BY instance",
        )
        .bind(job_id)
        .fetch_all(pool)
        .await
        .expect("read teardowns")
    }

    pub async fn owed_teardowns(pool: &PgPool, job_id: i64) -> Vec<i32> {
        sqlx::query_scalar(
            "SELECT instance FROM resource_pending_teardowns WHERE job_id = $1 ORDER BY instance",
        )
        .bind(job_id)
        .fetch_all(pool)
        .await
        .expect("read owed teardowns")
    }

    /// Record a provider report that `instance`, provisioned under
    /// `holder_lease`, is gone. A late report for an instance that has
    /// since been replaced matches no row.
    pub async fn mark_lost(pool: &PgPool, job_id: i64, holder_lease: i64, instance: i32) {
        sqlx::query(
            "UPDATE resource_ledger SET lost = true \
             WHERE job_id = $1 AND holder_lease = $2 AND instance = $3 AND state = 'active'",
        )
        .bind(job_id)
        .bind(holder_lease)
        .bind(instance)
        .execute(pool)
        .await
        .expect("mark resource lost");
    }

    /// One pass of the reaper, which the application runs as a periodic job.
    /// An entry whose holder is not the job's current attempt is released.
    /// An entry held by a parked attempt is expected to be idle; if its
    /// resource is lost, the wait is ended with `retry_external` so a fresh
    /// attempt provisions a new one, and the entry is released only if that
    /// call ended the wait. If a resume won the race, the next pass looks
    /// at the entry again. Last, it finishes every teardown that
    /// is still owed, including ones whose caller crashed before the
    /// provider call. Returns the job ids it released.
    pub async fn reap(pool: &PgPool) -> Vec<i64> {
        let entries: Vec<(i64, i64, bool)> = sqlx::query_as(
            "SELECT job_id, holder_lease, lost FROM resource_ledger WHERE state <> 'released'",
        )
        .fetch_all(pool)
        .await
        .expect("scan ledger");

        let mut released = Vec::new();
        for (job_id, holder_lease, lost) in entries {
            let job = match admin::get_job(pool, job_id).await {
                Ok(job) => Some(job),
                Err(AwaError::JobNotFound { .. }) => None,
                Err(err) => panic!("reaper could not read job {job_id}: {err}"),
            };
            let current = job.as_ref().filter(|job| {
                job.run_lease == holder_lease
                    && matches!(job.state, JobState::Running | JobState::WaitingExternal)
            });
            match current {
                Some(job) if lost && job.state == JobState::WaitingExternal => {
                    let callback_id = job.callback_id.expect("parked job has a callback");
                    match admin::retry_external(pool, callback_id, Some(holder_lease)).await {
                        Ok(_) => {}
                        Err(AwaError::CallbackNotFound { .. }) => continue,
                        Err(err) => panic!("retry_external failed: {err}"),
                    }
                }
                Some(_) => continue,
                None => {}
            }
            if release(pool, job_id, holder_lease).await.is_some() {
                released.push(job_id);
            }
        }

        let owed: Vec<(i64, i32)> =
            sqlx::query_as("SELECT job_id, instance FROM resource_pending_teardowns")
                .fetch_all(pool)
                .await
                .expect("scan owed teardowns");
        for (job_id, instance) in owed {
            teardown(pool, job_id, instance).await;
        }
        released
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, JobArgs)]
struct Sandbox {
    name: String,
}

#[derive(Debug)]
enum Step {
    Claimed {
        run_lease: i64,
    },
    Parked {
        run_lease: i64,
        callback_id: uuid::Uuid,
        instance: i32,
    },
    Resumed {
        instance: Option<i32>,
    },
    ZombieWrite {
        instance: Option<i32>,
    },
}

async fn next<T>(rx: &mut mpsc::UnboundedReceiver<T>) -> T {
    tokio::time::timeout(Duration::from_secs(10), rx.recv())
        .await
        .expect("timed out waiting for the worker")
        .expect("worker channel closed")
}

async fn backdate_running_heartbeat(pool: &PgPool, job_id: i64) {
    let schema: String = sqlx::query_scalar("SELECT awa.active_queue_storage_schema()")
        .fetch_one(pool)
        .await
        .expect("active queue storage schema");
    let backdated = sqlx::query(audited_sql(format!(
        "UPDATE {schema}.leases SET heartbeat_at = now() - interval '5 minutes' \
         WHERE job_id = $1 AND state = 'running'"
    )))
    .bind(job_id)
    .execute(pool)
    .await
    .expect("backdate heartbeat")
    .rows_affected();
    assert_eq!(backdated, 1, "the attempt should be running");
}

async fn wait_for_state(pool: &PgPool, job_id: i64, state: JobState) -> JobRow {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    loop {
        let job = admin::get_job(pool, job_id).await.expect("read job");
        if job.state == state {
            return job;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "job {job_id} stayed {:?}, expected {state:?}",
            job.state
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

fn client_builder(pool: &PgPool, queue: &str) -> awa::ClientBuilder {
    Client::builder(pool.clone())
        .queue_storage(
            Default::default(),
            Duration::from_secs(60),
            Duration::from_secs(1),
        )
        .queue(
            queue,
            QueueConfig {
                poll_interval: Duration::from_millis(25),
                ..Default::default()
            },
        )
        .heartbeat_interval(Duration::from_secs(60))
        .leader_election_interval(Duration::from_millis(100))
        .heartbeat_rescue_interval(Duration::from_millis(200))
}

async fn insert(pool: &PgPool, queue: &str, max_attempts: i16) -> JobRow {
    awa::insert_with(
        pool,
        &Sandbox {
            name: "sandbox".into(),
        },
        awa::InsertOpts {
            queue: queue.to_string(),
            max_attempts,
            ..Default::default()
        },
    )
    .await
    .expect("insert job")
}

/// Provisions the resource, parks on a callback and releases its worker
/// slot. A resume or retry re-runs the handler as a new attempt.
struct ParkingWorker {
    steps: mpsc::UnboundedSender<Step>,
}

#[async_trait::async_trait]
impl Worker for ParkingWorker {
    fn kind(&self) -> &'static str {
        Sandbox::kind()
    }

    async fn perform(&self, ctx: &JobContext) -> Result<JobResult, JobError> {
        let pool = ctx.pool();
        let (job_id, run_lease) = (ctx.job.id, ctx.job.run_lease);
        let orphaned = ledger::claim(pool, job_id, run_lease)
            .await
            .ok_or_else(|| JobError::terminal("a newer attempt holds the resource"))?;
        if let Some(instance) = orphaned {
            ledger::teardown(pool, job_id, instance).await;
        }
        let instance = ledger::ensure_active(pool, job_id, run_lease)
            .await
            .ok_or_else(|| JobError::terminal("resource taken over"))?;
        let callback = ctx
            .register_callback(Duration::from_secs(3600))
            .await
            .map_err(JobError::retryable)?;
        let _ = self.steps.send(Step::Parked {
            run_lease,
            callback_id: callback.id(),
            instance,
        });
        Ok(JobResult::WaitForCallback(callback))
    }
}

/// Provisions the resource and waits on a callback inside the handler, then
/// re-acquires the resource under the same attempt once resumed. With
/// `hang_after_resume`, only the first attempt runs, so a retry after the
/// rescue cannot change the ledger or the steps case 1 observes.
struct ResumingWorker {
    steps: mpsc::UnboundedSender<Step>,
    hang_after_resume: Option<Arc<Notify>>,
}

#[async_trait::async_trait]
impl Worker for ResumingWorker {
    fn kind(&self) -> &'static str {
        Sandbox::kind()
    }

    async fn perform(&self, ctx: &JobContext) -> Result<JobResult, JobError> {
        if self.hang_after_resume.is_some() && ctx.job.attempt > 1 {
            return Err(JobError::terminal("case 1 observes only the first attempt"));
        }
        let pool = ctx.pool();
        let (job_id, run_lease) = (ctx.job.id, ctx.job.run_lease);
        let orphaned = ledger::claim(pool, job_id, run_lease)
            .await
            .ok_or_else(|| JobError::terminal("a newer attempt holds the resource"))?;
        if let Some(instance) = orphaned {
            ledger::teardown(pool, job_id, instance).await;
        }
        let instance = ledger::ensure_active(pool, job_id, run_lease)
            .await
            .ok_or_else(|| JobError::terminal("resource taken over"))?;
        let callback = ctx
            .register_callback(Duration::from_secs(3600))
            .await
            .map_err(JobError::retryable)?;
        let _ = self.steps.send(Step::Parked {
            run_lease,
            callback_id: callback.id(),
            instance,
        });
        ctx.wait_for_callback(callback)
            .await
            .map_err(JobError::retryable)?;

        if let Some(gate) = &self.hang_after_resume {
            let _ = self.steps.send(Step::Resumed { instance: None });
            gate.notified().await;
            let instance = ledger::ensure_active(pool, job_id, run_lease).await;
            let _ = self.steps.send(Step::ZombieWrite { instance });
            return Ok(JobResult::Completed);
        }

        let instance = ledger::ensure_active(pool, job_id, run_lease).await;
        let _ = self.steps.send(Step::Resumed { instance });
        instance.ok_or_else(|| JobError::terminal("resource taken over"))?;
        Ok(JobResult::Completed)
    }
}

/// Case 1: the worker crashes after a resume. Rescue moves the attempt to a
/// new lease, the `Rescued` hook releases the resource under the rescued
/// attempt's lease, and the crashed handler, still running, can no longer
/// touch it.
#[tokio::test]
async fn crash_after_resume_releases_the_resource_and_fences_the_old_handler() {
    let db = TestDatabase::queue_storage().await;
    let pool = db.pool().clone();
    ledger::install(&pool).await;
    let queue = "recipe_crash_after_resume";

    let (steps_tx, mut steps) = mpsc::unbounded_channel();
    let (rescued_tx, mut rescued) = mpsc::unbounded_channel::<JobRow>();
    let gate = Arc::new(Notify::new());
    let hook_pool = pool.clone();
    let client = client_builder(&pool, queue)
        .register_worker(ResumingWorker {
            steps: steps_tx,
            hang_after_resume: Some(gate.clone()),
        })
        .on_event::<Sandbox, _, _>(move |event| {
            let pool = hook_pool.clone();
            let rescued_tx = rescued_tx.clone();
            async move {
                if let JobEvent::Rescued { job, .. } = event {
                    if let Some(Some(instance)) =
                        ledger::release(&pool, job.id, job.run_lease).await
                    {
                        ledger::teardown(&pool, job.id, instance).await;
                    }
                    let _ = rescued_tx.send(job);
                }
            }
        })
        .build()
        .unwrap();

    let job = insert(&pool, queue, 3).await;
    client.start().await.unwrap();

    let Step::Parked {
        run_lease,
        callback_id,
        instance,
        ..
    } = next(&mut steps).await
    else {
        panic!("expected the worker to park");
    };
    admin::resume_external(&pool, callback_id, None, Some(run_lease))
        .await
        .unwrap();
    assert!(matches!(next(&mut steps).await, Step::Resumed { .. }));

    backdate_running_heartbeat(&pool, job.id).await;
    let rescued_job = next(&mut rescued).await;
    assert_eq!(rescued_job.id, job.id);
    assert_eq!(
        rescued_job.run_lease, run_lease,
        "the Rescued hook sees the rescued attempt's lease"
    );
    assert_eq!(ledger::teardowns(&pool, job.id).await, vec![instance]);

    gate.notify_one();
    let Step::ZombieWrite { instance: zombie } = next(&mut steps).await else {
        panic!("expected the crashed handler's write");
    };
    client.shutdown(Duration::from_secs(2)).await;

    assert_eq!(zombie, None, "the rescued attempt must not reacquire");
    let entry = ledger::entry(&pool, job.id).await.unwrap();
    assert_eq!(entry.state, "released");
    assert_eq!(entry.instance, instance);
}

/// Case 2: a resume lands while an idle-suspend is tearing the resource
/// down. The suspender commits its intent before the teardown, so the
/// resumed handler sees `suspending`, provisions a new instance, and the
/// suspender's finishing compare-and-set fails instead of marking the new
/// instance suspended.
#[tokio::test]
async fn resume_during_teardown_provisions_a_new_instance() {
    let db = TestDatabase::queue_storage().await;
    let pool = db.pool().clone();
    ledger::install(&pool).await;
    let queue = "recipe_resume_during_teardown";

    let (steps_tx, mut steps) = mpsc::unbounded_channel();
    let client = client_builder(&pool, queue)
        .register_worker(ResumingWorker {
            steps: steps_tx,
            hang_after_resume: None,
        })
        .build()
        .unwrap();

    let job = insert(&pool, queue, 3).await;
    client.start().await.unwrap();

    let Step::Parked {
        run_lease,
        callback_id,
        instance: first,
        ..
    } = next(&mut steps).await
    else {
        panic!("expected the worker to park");
    };

    let observed = ledger::entry(&pool, job.id).await.unwrap();
    let (doomed, suspend_epoch) = ledger::begin_suspend(&pool, job.id, run_lease, observed.epoch)
        .await
        .expect("the idle resource can be suspended");
    assert_eq!(doomed, first);

    admin::resume_external(&pool, callback_id, None, Some(run_lease))
        .await
        .unwrap();
    let Step::Resumed {
        instance: Some(resumed_on),
    } = next(&mut steps).await
    else {
        panic!("the resumed handler should reacquire the resource");
    };

    ledger::teardown(&pool, job.id, doomed).await;
    let finished = ledger::finish_suspend(&pool, job.id, suspend_epoch).await;
    wait_for_state(&pool, job.id, JobState::Completed).await;
    client.shutdown(Duration::from_secs(2)).await;

    assert_ne!(
        resumed_on, doomed,
        "the handler must not use the torn-down instance"
    );
    assert!(
        !finished,
        "the suspender must not mark the new instance suspended"
    );
    let entry = ledger::entry(&pool, job.id).await.unwrap();
    assert_eq!(entry.state, "active");
    assert_eq!(entry.instance, resumed_on);
}

/// Case 3: two replicas decide to suspend the same idle resource from the
/// same observation. One compare-and-set wins; the resource is torn down
/// once.
#[tokio::test]
async fn concurrent_suspends_tear_down_once() {
    let db = TestDatabase::queue_storage().await;
    let pool = db.pool().clone();
    ledger::install(&pool).await;
    let queue = "recipe_concurrent_suspend";

    let (steps_tx, mut steps) = mpsc::unbounded_channel();
    let client = client_builder(&pool, queue)
        .register_worker(ParkingWorker { steps: steps_tx })
        .build()
        .unwrap();

    let job = insert(&pool, queue, 3).await;
    client.start().await.unwrap();
    let Step::Parked { run_lease, .. } = next(&mut steps).await else {
        panic!("expected the worker to park");
    };
    wait_for_state(&pool, job.id, JobState::WaitingExternal).await;

    let barrier = Arc::new(Barrier::new(2));
    let replica = |pool: PgPool, barrier: Arc<Barrier>| async move {
        let observed = ledger::entry(&pool, job.id).await.unwrap();
        barrier.wait().await;
        let won = ledger::begin_suspend(&pool, job.id, run_lease, observed.epoch).await;
        if let Some((instance, epoch)) = won {
            ledger::teardown(&pool, job.id, instance).await;
            assert!(ledger::finish_suspend(&pool, job.id, epoch).await);
        }
        won.is_some()
    };
    let (a, b) = tokio::join!(
        replica(pool.clone(), barrier.clone()),
        replica(pool.clone(), barrier.clone())
    );
    client.shutdown(Duration::from_secs(2)).await;

    assert!(a ^ b, "exactly one replica should win the suspend");
    assert_eq!(ledger::teardowns(&pool, job.id).await.len(), 1);
    assert_eq!(
        ledger::entry(&pool, job.id).await.unwrap().state,
        "suspended"
    );
}

/// Case 2, the other order: the resumed handler reacquires the active
/// instance before an idle suspender that observed it earlier commits. The
/// reacquisition bumps the epoch, so the stale suspend fails and owes no
/// teardown.
#[tokio::test]
async fn reacquire_before_suspend_fences_the_stale_suspender() {
    let db = TestDatabase::queue_storage().await;
    let pool = db.pool().clone();
    ledger::install(&pool).await;
    let (job_id, run_lease) = (1, 1);

    assert_eq!(ledger::claim(&pool, job_id, run_lease).await, Some(None));
    let first = ledger::ensure_active(&pool, job_id, run_lease)
        .await
        .expect("the attempt provisions an instance");
    let observed = ledger::entry(&pool, job_id).await.unwrap();

    let reacquired = ledger::ensure_active(&pool, job_id, run_lease).await;
    assert_eq!(
        reacquired,
        Some(first),
        "reacquiring keeps the live instance"
    );
    assert_eq!(
        ledger::begin_suspend(&pool, job_id, run_lease, observed.epoch).await,
        None,
        "a suspender that observed the entry before the reacquisition must lose"
    );
    assert!(ledger::owed_teardowns(&pool, job_id).await.is_empty());
    let entry = ledger::entry(&pool, job_id).await.unwrap();
    assert_eq!(entry.state, "active");
    assert_eq!(entry.instance, first);
}

/// A newer attempt claims while an older one is creating the entry and has
/// not committed. The newer claim waits for that commit, then takes over
/// the active instance and owes its teardown.
#[tokio::test]
async fn takeover_of_a_concurrently_created_entry_owes_its_teardown() {
    let db = TestDatabase::queue_storage().await;
    let pool = db.pool().clone();
    ledger::install(&pool).await;
    let job_id = 1;

    let mut older = pool.begin().await.unwrap();
    sqlx::query(
        "INSERT INTO resource_ledger (job_id, holder_lease, state, epoch, instance) \
         VALUES ($1, 1, 'active', 1, 1)",
    )
    .bind(job_id)
    .execute(&mut *older)
    .await
    .unwrap();

    let claim_pool = pool.clone();
    let newer = tokio::spawn(async move { ledger::claim(&claim_pool, job_id, 2).await });
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !newer.is_finished(),
        "the newer claim must wait for the entry being created"
    );
    older.commit().await.unwrap();

    assert_eq!(newer.await.unwrap(), Some(Some(1)));
    assert_eq!(ledger::owed_teardowns(&pool, job_id).await, vec![1]);
    assert_eq!(ledger::claim(&pool, job_id, 1).await, None);
    assert_eq!(ledger::ensure_active(&pool, job_id, 1).await, None);
}

/// Case 4: the resource dies while the job is parked. The reaper treats a
/// parked attempt as expected-idle, so it does not reap it for idleness;
/// when the resource is lost it ends the wait with `retry_external` under
/// the attempt's lease. Either the reaper or the next attempt's takeover
/// tears the lost instance down, never both; the next attempt provisions a
/// new instance, which later reaper passes leave alone, and a late callback
/// for the old wait is rejected.
#[tokio::test]
async fn resource_lost_while_parked_retries_on_a_new_attempt() {
    let db = TestDatabase::queue_storage().await;
    let pool = db.pool().clone();
    ledger::install(&pool).await;
    let queue = "recipe_lost_while_parked";

    let (steps_tx, mut steps) = mpsc::unbounded_channel();
    let client = client_builder(&pool, queue)
        .register_worker(ParkingWorker { steps: steps_tx })
        .build()
        .unwrap();

    let job = insert(&pool, queue, 3).await;
    client.start().await.unwrap();
    let Step::Parked {
        run_lease: first_lease,
        callback_id: first_callback,
        instance: first_instance,
        ..
    } = next(&mut steps).await
    else {
        panic!("expected the worker to park");
    };
    wait_for_state(&pool, job.id, JobState::WaitingExternal).await;

    assert!(
        ledger::reap(&pool).await.is_empty(),
        "a parked attempt's resource is expected to be idle"
    );

    ledger::mark_lost(&pool, job.id, first_lease, first_instance).await;
    ledger::reap(&pool).await;

    let Step::Parked {
        run_lease: second_lease,
        callback_id: second_callback,
        instance: second_instance,
        ..
    } = next(&mut steps).await
    else {
        panic!("expected the retried attempt to park");
    };
    let late = admin::complete_external(&pool, first_callback, None, None).await;
    wait_for_state(&pool, job.id, JobState::WaitingExternal).await;
    ledger::mark_lost(&pool, job.id, first_lease, first_instance).await;
    assert!(
        ledger::reap(&pool).await.is_empty(),
        "the replacement is healthy and must survive later passes and late loss reports"
    );
    client.shutdown(Duration::from_secs(2)).await;

    assert!(second_lease > first_lease);
    assert_ne!(second_callback, first_callback);
    assert!(second_instance > first_instance);
    assert_eq!(ledger::teardowns(&pool, job.id).await, vec![first_instance]);
    assert!(ledger::owed_teardowns(&pool, job.id).await.is_empty());
    let entry = ledger::entry(&pool, job.id).await.unwrap();
    assert_eq!(entry.state, "active");
    assert_eq!(entry.instance, second_instance);
    assert!(
        matches!(late, Err(AwaError::CallbackNotFound { .. })),
        "a callback for the retried wait must be rejected, got {late:?}"
    );
}

/// Case 5: the reaper runs while an attempt has claimed the resource but has
/// not provisioned it yet. The attempt records its claim before calling the
/// provider, and the reaper only releases entries whose holder is not the
/// job's current attempt, so the in-flight claim survives and an orphaned
/// entry is still reaped.
#[tokio::test]
async fn reaper_skips_an_attempt_that_has_not_saved_its_resource_yet() {
    let db = TestDatabase::queue_storage().await;
    let pool = db.pool().clone();
    ledger::install(&pool).await;
    let queue = "recipe_reap_unsaved_claim";

    struct SlowProvisioner {
        steps: mpsc::UnboundedSender<Step>,
        gate: Arc<Notify>,
    }

    #[async_trait::async_trait]
    impl Worker for SlowProvisioner {
        fn kind(&self) -> &'static str {
            Sandbox::kind()
        }

        async fn perform(&self, ctx: &JobContext) -> Result<JobResult, JobError> {
            let pool = ctx.pool();
            let (job_id, run_lease) = (ctx.job.id, ctx.job.run_lease);
            assert_eq!(ledger::claim(pool, job_id, run_lease).await, Some(None));
            let _ = self.steps.send(Step::Claimed { run_lease });
            self.gate.notified().await;
            let instance = ledger::ensure_active(pool, job_id, run_lease).await;
            let _ = self.steps.send(Step::Resumed { instance });
            Ok(JobResult::Completed)
        }
    }

    let orphan_job_id = i64::MAX;
    assert_eq!(ledger::claim(&pool, orphan_job_id, 1).await, Some(None));
    let orphan_instance = ledger::ensure_active(&pool, orphan_job_id, 1)
        .await
        .expect("the orphan provisions an instance");

    let (steps_tx, mut steps) = mpsc::unbounded_channel();
    let gate = Arc::new(Notify::new());
    let client = client_builder(&pool, queue)
        .register_worker(SlowProvisioner {
            steps: steps_tx,
            gate: gate.clone(),
        })
        .build()
        .unwrap();

    let job = insert(&pool, queue, 3).await;
    client.start().await.unwrap();
    let Step::Claimed { run_lease } = next(&mut steps).await else {
        panic!("expected the worker to claim the resource");
    };

    assert_eq!(ledger::reap(&pool).await, vec![orphan_job_id]);
    assert_eq!(
        ledger::teardowns(&pool, orphan_job_id).await,
        vec![orphan_instance]
    );
    assert!(ledger::owed_teardowns(&pool, orphan_job_id)
        .await
        .is_empty());
    let entry = ledger::entry(&pool, job.id).await.unwrap();
    assert_eq!(entry.state, "provisioning");
    assert_eq!(entry.holder_lease, run_lease);

    gate.notify_one();
    let Step::Resumed {
        instance: Some(instance),
    } = next(&mut steps).await
    else {
        panic!("the in-flight attempt should provision its resource");
    };
    wait_for_state(&pool, job.id, JobState::Completed).await;
    client.shutdown(Duration::from_secs(2)).await;

    assert_eq!(
        ledger::reap(&pool).await,
        vec![job.id],
        "a finished attempt's resource is reaped"
    );
    assert_eq!(ledger::teardowns(&pool, job.id).await, vec![instance]);
}

/// A releaser crashes after committing the release and before the provider
/// call. The release recorded the teardown as owed in the same transaction,
/// so the next reaper pass finishes it, and a repeated pass does nothing.
#[tokio::test]
async fn teardown_lost_to_a_crash_is_finished_by_the_reaper() {
    let db = TestDatabase::queue_storage().await;
    let pool = db.pool().clone();
    ledger::install(&pool).await;
    let queue = "recipe_crash_before_teardown";

    let (steps_tx, mut steps) = mpsc::unbounded_channel();
    let client = client_builder(&pool, queue)
        .register_worker(ParkingWorker { steps: steps_tx })
        .build()
        .unwrap();

    let job = insert(&pool, queue, 3).await;
    client.start().await.unwrap();
    let Step::Parked {
        run_lease,
        callback_id,
        instance,
    } = next(&mut steps).await
    else {
        panic!("expected the worker to park");
    };
    admin::complete_external(&pool, callback_id, None, Some(run_lease))
        .await
        .unwrap();
    wait_for_state(&pool, job.id, JobState::Completed).await;
    client.shutdown(Duration::from_secs(2)).await;

    assert_eq!(
        ledger::release(&pool, job.id, run_lease).await,
        Some(Some(instance))
    );
    assert!(ledger::teardowns(&pool, job.id).await.is_empty());
    assert_eq!(ledger::owed_teardowns(&pool, job.id).await, vec![instance]);

    assert!(ledger::reap(&pool).await.is_empty());
    assert_eq!(ledger::teardowns(&pool, job.id).await, vec![instance]);
    assert!(ledger::owed_teardowns(&pool, job.id).await.is_empty());

    ledger::reap(&pool).await;
    assert_eq!(ledger::teardowns(&pool, job.id).await, vec![instance]);
}
