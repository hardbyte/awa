//! A job that reaches another lane while a cancel or a move of it is under way.
//!
//! A claim holds its lane's claim head until it commits, so a transaction that
//! takes an available job out of its lane needs that head: without it, neither
//! side sees the other and the job is both cancelled and run. These tests stop
//! a cancel or a move after it has picked the lanes to lock, bring the job to
//! a lane it didn't pick, and claim it there or try to.
//!
//! Requires a running Postgres instance.
//! Run with: `cargo test --package awa --test cancel_unlocked_lane_test -- --nocapture`
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use awa::audited_sql;
use awa::model::queue_storage::PromotionLane;
use awa::model::{admin, AwaError, QueueStorage, QueueStorageConfig};
use awa::{InsertOpts, JobRow, JobState, UniqueOpts};
use awa_testing::setup;
use sqlx::{PgPool, Postgres, Transaction};
use std::future::Future;
use std::sync::LazyLock;
use std::time::{Duration, Instant};
use tokio::sync::Mutex;
use tokio::task::JoinHandle;

static GUARD: LazyLock<Mutex<()>> = LazyLock::new(|| Mutex::new(()));

const WAIT_DEADLINE: Duration = Duration::from_secs(20);

/// The lane that keeps the ready row of the job's first attempt.
const OLD_PRIORITY: i16 = 2;
/// The lane the job reaches next. It sorts before the old one, so a
/// transaction that holds the old lane can't wait for this one in lock order.
const NEW_PRIORITY: i16 = 1;

#[derive(Debug, serde::Serialize, serde::Deserialize, awa::JobArgs)]
struct LaneJob {
    tag: String,
}

struct Scene {
    pool: PgPool,
    store: QueueStorage,
    queue: String,
}

impl Scene {
    async fn new() -> Self {
        let pool = setup::setup(12).await;
        setup::activate_queue_storage(&pool).await;
        Self {
            pool,
            store: QueueStorage::new(QueueStorageConfig::default()).unwrap(),
            queue: format!("unlocked_{}", uuid::Uuid::new_v4().simple()),
        }
    }

    fn args(&self) -> LaneJob {
        LaneJob {
            tag: self.queue.clone(),
        }
    }

    async fn insert(&self, priority: i16) -> JobRow {
        awa::insert_with(
            &self.pool,
            &self.args(),
            InsertOpts {
                queue: self.queue.clone(),
                priority,
                unique: Some(UniqueOpts {
                    by_queue: true,
                    by_args: true,
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
        .await
        .unwrap()
    }

    /// A due scheduled job at [`NEW_PRIORITY`] whose first attempt ran on the
    /// lane at [`OLD_PRIORITY`], where its ready row is retained.
    async fn snoozed_job(&self) -> i64 {
        let job = self.insert(OLD_PRIORITY).await;
        let claimed = self
            .store
            .claim_runtime_batch(&self.pool, &self.queue, 1, Duration::ZERO)
            .await
            .unwrap();
        assert_eq!(claimed.len(), 1);
        self.store
            .snooze(
                &self.pool,
                job.id,
                claimed[0].job.run_lease,
                Duration::from_millis(1),
                None,
            )
            .await
            .unwrap()
            .expect("the attempt is snoozed");
        assert!(self
            .store
            .set_priority(&self.pool, job.id, NEW_PRIORITY)
            .await
            .unwrap());
        tokio::time::sleep(Duration::from_millis(20)).await;
        job.id
    }

    async fn promote(&self) {
        let lane = PromotionLane {
            queue: self.queue.clone(),
            priority: NEW_PRIORITY,
        };
        let outcome = self
            .store
            .promote_due_lane(&self.pool, JobState::Scheduled, &lane, 10, None)
            .await
            .unwrap();
        assert_eq!(outcome.promoted, 1, "the job is promoted");
    }

    /// Hold the claim head of the lane at `priority`, as a claim there does.
    async fn hold_lane(&self, priority: i16) -> Transaction<'static, Postgres> {
        let mut holder = self.pool.begin().await.unwrap();
        let held = sqlx::query(
            "SELECT 1 FROM awa.queue_claim_heads WHERE queue = $1 AND priority = $2 FOR UPDATE",
        )
        .bind(&self.queue)
        .bind(priority)
        .execute(&mut *holder)
        .await
        .unwrap();
        assert_eq!(held.rows_affected(), 1);
        holder
    }

    /// Claim the queue's next job in a transaction that stays open.
    async fn open_claim(&self) -> (Transaction<'static, Postgres>, Vec<(i64, i64)>) {
        let mut claim = self.pool.begin().await.unwrap();
        let claimed = sqlx::query_as(audited_sql(
            "SELECT job_id, run_lease FROM awa.claim_ready_runtime($1, 1, 0::float8, 0::float8)"
                .to_string(),
        ))
        .bind(&self.queue)
        .fetch_all(&mut *claim)
        .await
        .unwrap();
        (claim, claimed)
    }

    /// The job's terminal rows, as `(state, run_lease)`.
    async fn terminal_rows(&self, job_id: i64) -> Vec<(String, i64)> {
        sqlx::query_as(
            "SELECT state::text, run_lease FROM awa.done_entries WHERE job_id = $1 ORDER BY run_lease",
        )
        .bind(job_id)
        .fetch_all(&self.pool)
        .await
        .unwrap()
    }
}

async fn backend_pid(tx: &mut Transaction<'_, Postgres>) -> i32 {
    sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut **tx)
        .await
        .unwrap()
}

/// Wait until some backend waits for a lock that `pid` holds.
async fn wait_until_blocked_by(pool: &PgPool, pid: i32) {
    let started = Instant::now();
    loop {
        let waiting: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid)))",
        )
        .bind(pid)
        .fetch_one(pool)
        .await
        .unwrap();
        if waiting {
            return;
        }
        assert!(started.elapsed() < WAIT_DEADLINE, "nothing waits for {pid}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

/// Wait until `task` finishes or some backend waits for a lock that `pid`
/// holds.
async fn wait_until_done_or_blocked_by<T>(pool: &PgPool, pid: i32, task: &JoinHandle<T>) {
    let done = async {
        while !task.is_finished() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    };
    tokio::select! {
        () = done => {}
        () = wait_until_blocked_by(pool, pid) => {}
    }
}

async fn finish<T>(task: JoinHandle<T>) -> T {
    tokio::time::timeout(WAIT_DEADLINE, task)
        .await
        .expect("the task finishes")
        .unwrap()
}

/// Run `cancel` while the job is promoted to a lane the cancel hasn't locked
/// and a claim of it is open there. The cancel must wait for that claim and
/// then cancel the attempt it started, as it does for any running job.
async fn assert_cancel_sees_the_open_claim<F, Fut>(cancel: F)
where
    F: FnOnce(PgPool, i64, LaneJob) -> Fut,
    Fut: Future<Output = Result<Option<JobRow>, AwaError>> + Send + 'static,
{
    let _guard = GUARD.lock().await;
    let scene = Scene::new().await;
    let job_id = scene.snoozed_job().await;

    let mut holder = scene.hold_lane(OLD_PRIORITY).await;
    let holder_pid = backend_pid(&mut holder).await;
    let cancel = tokio::spawn(cancel(scene.pool.clone(), job_id, scene.args()));
    wait_until_blocked_by(&scene.pool, holder_pid).await;

    scene.promote().await;
    let (mut claim, claimed) = scene.open_claim().await;
    let claim_pid = backend_pid(&mut claim).await;
    assert_eq!(claimed, vec![(job_id, 2)], "the claim takes the job");

    holder.commit().await.unwrap();
    wait_until_done_or_blocked_by(&scene.pool, claim_pid, &cancel).await;
    claim.commit().await.unwrap();

    let cancelled = finish(cancel).await.unwrap();
    assert_eq!(
        scene.terminal_rows(job_id).await,
        vec![("cancelled".to_string(), 2)],
        "the running attempt is cancelled, and nothing else; cancel returned {:?}",
        cancelled.as_ref().map(|job| (job.state, job.run_lease)),
    );
    assert_eq!(cancelled.map(|job| job.run_lease), Some(2));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancel_sees_a_claim_on_a_lane_reached_meanwhile() {
    assert_cancel_sees_the_open_claim(|pool, id, _| async move { admin::cancel(&pool, id).await })
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancel_tx_sees_a_claim_on_a_lane_reached_meanwhile() {
    assert_cancel_sees_the_open_claim(|pool, id, _| async move {
        let mut tx = pool.begin().await?;
        let cancelled = admin::cancel_tx(&mut tx, id).await?;
        tx.commit().await?;
        Ok(cancelled)
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancel_by_unique_key_sees_a_claim_on_a_lane_reached_meanwhile() {
    assert_cancel_sees_the_open_claim(|pool, _, args| async move {
        let queue = args.tag.clone();
        let args = serde_json::to_value(&args).unwrap();
        admin::cancel_by_unique_key(&pool, "lane_job", Some(&queue), Some(&args), None).await
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancel_by_unique_key_tx_sees_a_claim_on_a_lane_reached_meanwhile() {
    assert_cancel_sees_the_open_claim(|pool, _, args| async move {
        let queue = args.tag.clone();
        let args = serde_json::to_value(&args).unwrap();
        let mut tx = pool.begin().await?;
        let cancelled =
            admin::cancel_by_unique_key_tx(&mut tx, "lane_job", Some(&queue), Some(&args), None)
                .await?;
        tx.commit().await?;
        Ok(cancelled)
    })
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn bulk_cancel_sees_a_claim_on_a_lane_reached_meanwhile() {
    // The other job is cancelled once although the cancel starts over.
    assert_cancel_sees_the_open_claim(|pool, id, _| async move {
        let other = awa::insert_with(
            &pool,
            &LaneJob {
                tag: "other".into(),
            },
            InsertOpts {
                queue: format!("other_{}", uuid::Uuid::new_v4().simple()),
                ..Default::default()
            },
        )
        .await?;
        let mut cancelled = admin::bulk_cancel(&pool, &[other.id, id]).await?;
        assert_eq!(
            cancelled.iter().map(|job| job.id).collect::<Vec<_>>(),
            vec![other.id, id]
        );
        Ok(cancelled.pop())
    })
    .await;
}

/// Move a job whose promotion commits after the move has looked for a
/// scheduled job and picked the lanes to lock, with a claim of it open on the
/// lane it reaches. The attempt is running, so there is nothing to move.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_move_does_not_requeue_a_job_claimed_on_a_lane_reached_meanwhile() {
    let _guard = GUARD.lock().await;
    let scene = Scene::new().await;
    // Another job provisions the new lane, and its uncommitted successor
    // keeps the promotion waiting there with the scheduled row locked.
    let sibling = awa::insert_with(
        &scene.pool,
        &LaneJob {
            tag: "sibling".into(),
        },
        InsertOpts {
            queue: scene.queue.clone(),
            priority: NEW_PRIORITY,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    admin::cancel(&scene.pool, sibling.id).await.unwrap();
    let job_id = scene.snoozed_job().await;

    let mut producer = scene.pool.begin().await.unwrap();
    let producer_pid = backend_pid(&mut producer).await;
    awa::insert_with(
        &mut *producer,
        &LaneJob {
            tag: "blocker".into(),
        },
        InsertOpts {
            queue: scene.queue.clone(),
            priority: NEW_PRIORITY,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let mut holder = scene.hold_lane(OLD_PRIORITY).await;
    let holder_pid = backend_pid(&mut holder).await;

    let promotion = tokio::spawn({
        let (pool, queue) = (scene.pool.clone(), scene.queue.clone());
        async move {
            let store = QueueStorage::new(QueueStorageConfig::default()).unwrap();
            let lane = PromotionLane {
                queue,
                priority: NEW_PRIORITY,
            };
            store
                .promote_due_lane(&pool, JobState::Scheduled, &lane, 10, None)
                .await
        }
    });
    wait_until_blocked_by(&scene.pool, producer_pid).await;
    let moved = tokio::spawn({
        let pool = scene.pool.clone();
        async move {
            let store = QueueStorage::new(QueueStorageConfig::default()).unwrap();
            store.set_priority(&pool, job_id, 4).await
        }
    });
    wait_until_blocked_by(&scene.pool, holder_pid).await;

    producer.rollback().await.unwrap();
    assert_eq!(finish(promotion).await.unwrap().promoted, 1);
    let (mut claim, claimed) = scene.open_claim().await;
    let claim_pid = backend_pid(&mut claim).await;
    assert_eq!(claimed, vec![(job_id, 2)], "the claim takes the job");
    holder.commit().await.unwrap();
    wait_until_done_or_blocked_by(&scene.pool, claim_pid, &moved).await;
    claim.commit().await.unwrap();

    let moved = finish(moved).await.unwrap();
    // A claim takes one lane, and may only move past the job on the first.
    let mut claimed_again = Vec::new();
    for _ in 0..4 {
        let (claim, claimed) = scene.open_claim().await;
        claim.commit().await.unwrap();
        claimed_again.extend(claimed);
    }
    assert_eq!(
        claimed_again,
        vec![],
        "the job is claimed once; the move returned {moved}"
    );
    assert!(!moved, "a running job is not moved");
}

/// A cancel that waited for a move of the job holds the lane the job went to
/// until the cancel's transaction ends.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancel_tx_holds_the_lane_a_job_was_moved_to() {
    let _guard = GUARD.lock().await;
    let scene = Scene::new().await;
    let job = scene.insert(OLD_PRIORITY).await;

    let mut mover = scene.pool.begin().await.unwrap();
    let mover_pid = backend_pid(&mut mover).await;
    assert!(scene
        .store
        .set_priority_tx(&mut mover, job.id, NEW_PRIORITY)
        .await
        .unwrap());
    let cancel = tokio::spawn({
        let pool = scene.pool.clone();
        async move {
            let mut tx = pool.begin().await.unwrap();
            let cancelled = admin::cancel_tx(&mut tx, job.id).await.unwrap();
            (tx, cancelled)
        }
    });
    wait_until_blocked_by(&scene.pool, mover_pid).await;
    mover.commit().await.unwrap();
    let (cancel_tx, cancelled) = finish(cancel).await;
    assert!(cancelled.is_some());

    let (claim, claimed) = scene.open_claim().await;
    assert_eq!(
        claimed,
        vec![],
        "no claim takes a job that is being cancelled"
    );
    claim.commit().await.unwrap();
    cancel_tx.commit().await.unwrap();
    assert_eq!(
        scene.terminal_rows(job.id).await,
        vec![("cancelled".to_string(), 0)]
    );
}

/// A cancel that waits for the row of a scheduled job while it is promoted
/// finds the job on its ready lane instead of reporting it missing.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cancel_finds_a_job_promoted_while_it_waited_for_the_scheduled_row() {
    let _guard = GUARD.lock().await;
    let scene = Scene::new().await;
    let job_id = scene.snoozed_job().await;

    let mut producer = scene.pool.begin().await.unwrap();
    let producer_pid = backend_pid(&mut producer).await;
    awa::insert_with(
        &mut *producer,
        &LaneJob {
            tag: "blocker".into(),
        },
        InsertOpts {
            queue: scene.queue.clone(),
            priority: NEW_PRIORITY,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let promotion = tokio::spawn({
        let (pool, queue) = (scene.pool.clone(), scene.queue.clone());
        async move {
            let store = QueueStorage::new(QueueStorageConfig::default()).unwrap();
            let lane = PromotionLane {
                queue,
                priority: NEW_PRIORITY,
            };
            store
                .promote_due_lane(&pool, JobState::Scheduled, &lane, 10, None)
                .await
        }
    });
    wait_until_blocked_by(&scene.pool, producer_pid).await;
    let promoter_pid: i32 = sqlx::query_scalar(
        "SELECT pid FROM pg_stat_activity WHERE $1 = ANY(pg_blocking_pids(pid))",
    )
    .bind(producer_pid)
    .fetch_one(&scene.pool)
    .await
    .unwrap();
    let cancel = tokio::spawn({
        let pool = scene.pool.clone();
        async move { admin::cancel(&pool, job_id).await }
    });
    wait_until_blocked_by(&scene.pool, promoter_pid).await;
    producer.commit().await.unwrap();
    assert_eq!(finish(promotion).await.unwrap().promoted, 1);

    let cancelled = finish(cancel).await;
    assert!(
        matches!(&cancelled, Ok(Some(job)) if job.id == job_id),
        "an available job is cancelled, got {cancelled:?}"
    );
    assert_eq!(
        scene.terminal_rows(job_id).await,
        vec![("cancelled".to_string(), 1)]
    );
}
