//! #303: one maintenance branch waiting on a lock must not stop the leader's
//! user-visible branches (promotion and rescue).
//!
//! The leader syncs its declared periodic jobs into `awa.cron_jobs` as soon
//! as it takes leadership. An upsert on a cron row that another session has
//! locked waits on that lock. These tests hold such a lock and measure how
//! long a due scheduled job then waits to be promoted, whether an attempt
//! past its deadline is still rescued, whether stored schedules keep firing,
//! and whether losing the leader lock still stops promotion.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

#[path = "ci_timing.rs"]
mod ci_timing;

use awa::model::QueueStorageConfig;
use awa::{Client, InsertOpts, JobArgs, JobResult, PeriodicJob, QueueConfig};
use awa_testing::setup::TestDatabase;
use ci_timing::scaled_timeout;
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use std::cell::Cell;
use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tracing_subscriber::layer::SubscriberExt;

const QUEUE: &str = "branch_isolation";
const CRON: &str = "branch_isolation_nightly";
/// Declared after `CRON`, so a leader's startup sync reaches it only after
/// the locked `CRON` row, while its row already exists from an earlier run.
const EVERY_SECOND: &str = "branch_isolation_every_second";
const LEADER_LOCK_KEY: i64 = 0x4157_415f_4d41_494e;

/// Completes at once, unless `overrun` is set: then its first attempt
/// outlives its deadline, so only deadline rescue lets a second attempt run.
#[derive(Serialize, Deserialize, JobArgs)]
struct IsolationProbe {
    #[serde(default)]
    overrun: bool,
}

/// The jobs whose handler returned `Completed`, with that attempt. Prune can
/// delete a completed job's rows within seconds, so the tests can't rely on
/// reading them back.
type Completions = Arc<Mutex<HashMap<i64, i16>>>;

/// A runtime on its own pool, so the test's own reads and the lock holder
/// never compete with it for connections.
async fn client(pool: &PgPool, completions: Completions) -> Client {
    let runtime_pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(10)
        .connect_with((*pool.connect_options()).clone())
        .await
        .unwrap();
    Client::builder(runtime_pool)
        .queue_storage(
            QueueStorageConfig::default(),
            Duration::from_secs(1),
            Duration::from_secs(1),
        )
        .queue(
            QUEUE,
            QueueConfig {
                max_workers: 2,
                poll_interval: Duration::from_millis(20),
                // Queue storage takes each attempt's deadline from the queue.
                deadline_duration: Duration::from_millis(500),
                ..Default::default()
            },
        )
        .register::<IsolationProbe, _, _>(move |args: IsolationProbe, ctx: &awa::JobContext| {
            let (id, attempt) = (ctx.job.id, ctx.job.attempt);
            let completions = completions.clone();
            async move {
                if args.overrun && attempt <= 1 {
                    tokio::time::sleep(Duration::from_secs(30)).await;
                }
                completions.lock().unwrap().insert(id, attempt);
                Ok(JobResult::Completed)
            }
        })
        .periodic(
            PeriodicJob::builder(CRON, "0 3 * * *")
                .queue(QUEUE)
                .build(&IsolationProbe { overrun: false })
                .unwrap(),
        )
        .periodic(
            PeriodicJob::builder(EVERY_SECOND, "* * * * * *")
                .queue(QUEUE)
                .build(&IsolationProbe { overrun: false })
                .unwrap(),
        )
        .leader_election_interval(Duration::from_millis(50))
        .leader_check_interval(Duration::from_millis(100))
        .promote_interval(Duration::from_millis(50))
        .deadline_rescue_interval(Duration::from_millis(200))
        .runtime_snapshot_interval(Duration::from_millis(100))
        .build()
        .unwrap()
}

/// A leader whose startup cron sync is waiting on a `CRON` row that the
/// returned transaction holds `FOR UPDATE`.
async fn leader_with_blocked_cron_sync(
    pool: &PgPool,
    completions: Completions,
) -> (Client, sqlx::Transaction<'static, sqlx::Postgres>) {
    // Register both schedules once, then lock `CRON`'s row so the next
    // leader's startup sync waits on it.
    let first = client(pool, completions.clone()).await;
    first.start().await.unwrap();
    let deadline = tokio::time::Instant::now() + scaled_timeout(Duration::from_secs(10));
    loop {
        let synced: i64 =
            sqlx::query_scalar("SELECT count(*) FROM awa.cron_jobs WHERE name IN ($1, $2)")
                .bind(CRON)
                .bind(EVERY_SECOND)
                .fetch_one(pool)
                .await
                .unwrap();
        if synced == 2 {
            break;
        }
        assert!(tokio::time::Instant::now() < deadline, "cron never synced");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    first.shutdown(Duration::from_secs(5)).await;

    let mut holder = pool.begin().await.unwrap();
    sqlx::query("SELECT 1 FROM awa.cron_jobs WHERE name = $1 FOR UPDATE")
        .bind(CRON)
        .execute(&mut *holder)
        .await
        .unwrap();

    let leader = client(pool, completions).await;
    leader.start().await.unwrap();
    let deadline = tokio::time::Instant::now() + scaled_timeout(Duration::from_secs(10));
    while !leader.health_check().await.leader {
        assert!(
            tokio::time::Instant::now() < deadline,
            "never became leader"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // The startup sync is waiting on the locked row.
    let deadline = tokio::time::Instant::now() + scaled_timeout(Duration::from_secs(10));
    loop {
        let waiting: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM pg_stat_activity
                            WHERE datname = current_database()
                              AND wait_event_type = 'Lock'
                              AND query LIKE '%cron_jobs%')",
        )
        .fetch_one(pool)
        .await
        .unwrap();
        if waiting {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the startup cron sync never waited on the locked row"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    (leader, holder)
}

#[tokio::test]
async fn a_blocked_cron_sync_does_not_delay_promotion_or_rescue() {
    let db = TestDatabase::queue_storage().await;
    let pool = db.pool().clone();
    let completions = Completions::default();
    let (leader, holder) = leader_with_blocked_cron_sync(&pool, completions.clone()).await;
    let scheduled = awa::insert_with(
        &pool,
        &IsolationProbe { overrun: false },
        InsertOpts {
            queue: QUEUE.into(),
            run_at: Some(chrono::Utc::now() + chrono::Duration::milliseconds(200)),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let overrun = awa::insert_with(
        &pool,
        &IsolationProbe { overrun: true },
        InsertOpts {
            queue: QUEUE.into(),
            ..Default::default()
        },
    )
    .await
    .unwrap();

    // Promotion runs every 50 ms and deadline rescue every 200 ms; a rescued
    // attempt is retried after about 2 s. Generous, but far less than the
    // time the lock is held.
    let started = Instant::now();
    let finished = tokio::time::timeout(scaled_timeout(Duration::from_secs(15)), async {
        for id in [scheduled.id, overrun.id] {
            while !completions.lock().unwrap().contains_key(&id) {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        }
    })
    .await;
    let waited = started.elapsed();
    let completed = completions.lock().unwrap().clone();

    // Shutdown waits for the branch in flight, so release the lock first.
    holder.rollback().await.unwrap();
    leader.shutdown(Duration::from_secs(5)).await;

    assert!(
        finished.is_ok(),
        "with the cron sync blocked, promotion and deadline rescue made no progress for {waited:?}: \
         jobs {} and {}, completed (by attempt) {completed:?}",
        scheduled.id,
        overrun.id
    );
    assert!(
        completed[&overrun.id] > 1,
        "the overrunning first attempt completed, so nothing was rescued"
    );
}

/// Rotation and prune run in a loop of their own, so a stuck hygiene branch
/// does not stop the rings: a ring that stops turning puts every new row in
/// one ever larger partition.
#[tokio::test]
async fn a_blocked_cron_sync_does_not_stop_the_rings() {
    let db = TestDatabase::queue_storage().await;
    let pool = db.pool().clone();
    let (leader, holder) = leader_with_blocked_cron_sync(&pool, Completions::default()).await;
    let generations = "SELECT ARRAY[
             (SELECT coalesce(max(generation), 0) FROM awa.queue_ring_rotations),
             (SELECT coalesce(max(generation), 0) FROM awa.claim_ring_rotations)]";
    let before: Vec<i64> = sqlx::query_scalar(generations)
        .fetch_one(&pool)
        .await
        .unwrap();
    // An idle ring does not rotate, so keep jobs flowing while watching. The
    // schedule that fires every second is not enough to rely on.
    let deadline = tokio::time::Instant::now() + scaled_timeout(Duration::from_secs(20));
    let mut after = before.clone();
    let both_turned = |after: &[i64]| after.iter().zip(&before).all(|(now, then)| now > then);
    while !both_turned(&after) && tokio::time::Instant::now() < deadline {
        awa::insert_with(
            &pool,
            &IsolationProbe { overrun: false },
            InsertOpts {
                queue: QUEUE.into(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        after = sqlx::query_scalar(generations)
            .fetch_one(&pool)
            .await
            .unwrap();
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    drop(holder);
    leader.shutdown(Duration::from_secs(5)).await;
    assert!(
        both_turned(&after),
        "the queue and claim rings did not both rotate while the cron sync was blocked: {before:?} to {after:?}"
    );
}

/// The cron evaluator runs on its own task and starts before the startup
/// sync, so schedules already stored keep firing while the sync waits.
#[tokio::test]
async fn stored_schedules_fire_while_the_startup_sync_waits() {
    let db = TestDatabase::queue_storage().await;
    let pool = db.pool().clone();
    let (leader, holder) = leader_with_blocked_cron_sync(&pool, Completions::default()).await;
    let since = chrono::Utc::now();
    let deadline = tokio::time::Instant::now() + scaled_timeout(Duration::from_secs(10));
    let fired = loop {
        let fired: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM awa.cron_jobs
                            WHERE name = $1 AND last_enqueued_at > $2)",
        )
        .bind(EVERY_SECOND)
        .bind(since)
        .fetch_one(&pool)
        .await
        .unwrap();
        if fired || tokio::time::Instant::now() >= deadline {
            break fired;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    drop(holder);
    leader.shutdown(Duration::from_secs(5)).await;
    assert!(
        fired,
        "an every-second schedule did not fire while the startup sync waited"
    );
}

thread_local! {
    /// Promotion passes started on this thread. A `#[tokio::test]` runtime
    /// polls its spawned tasks on the test's own thread, so each test counts
    /// only its own runtimes.
    static PROMOTION_STARTS: Cell<usize> = const { Cell::new(0) };
}

struct CountPromotionStarts;

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for CountPromotionStarts {
    fn on_new_span(
        &self,
        attrs: &tracing::span::Attributes<'_>,
        _id: &tracing::span::Id,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        if attrs.metadata().name() == "maintenance.promote" {
            PROMOTION_STARTS.set(PROMOTION_STARTS.get() + 1);
        }
    }
}

/// Installs the counter for the whole binary. With a subscriber on one thread
/// only, a parallel test that reaches the span first caches it as disabled for
/// every thread. The rebuild clears any such entry cached before the install.
fn count_promotion_starts() {
    tracing::subscriber::set_global_default(
        tracing_subscriber::registry().with(CountPromotionStarts),
    )
    .unwrap();
    tracing::callsite::rebuild_interest_cache();
}

/// Losing the leader lock while the hygiene loop is stuck must still be
/// noticed and must fence recovery: no promotion pass starts once the runtime
/// has seen the loss. A pass already in flight then finishes (ADR-051), so the
/// test counts starts rather than promoted jobs.
#[tokio::test]
async fn losing_leadership_while_hygiene_is_stuck_stops_promotion() {
    count_promotion_starts();
    let db = TestDatabase::queue_storage().await;
    let pool = db.pool().clone();
    let (leader, holder) = leader_with_blocked_cron_sync(&pool, Completions::default()).await;

    // The count is only evidence if this leader's passes reach it.
    let before = PROMOTION_STARTS.get();
    let deadline = tokio::time::Instant::now() + scaled_timeout(Duration::from_secs(10));
    while PROMOTION_STARTS.get() == before {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the leader never started a promotion pass"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let holder_pid: i32 = sqlx::query_scalar(
        "SELECT l.pid FROM pg_locks l
         WHERE l.locktype = 'advisory' AND l.granted
           AND l.database = (SELECT oid FROM pg_database WHERE datname = current_database())
           AND ((l.classid::bigint << 32) | l.objid::bigint) = $1",
    )
    .bind(LEADER_LOCK_KEY)
    .fetch_one(&pool)
    .await
    .unwrap();
    sqlx::query("SELECT pg_terminate_backend($1)")
        .bind(holder_pid)
        .execute(&pool)
        .await
        .unwrap();
    let deadline = tokio::time::Instant::now() + scaled_timeout(Duration::from_secs(10));
    while leader.health_check().await.leader {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the runtime kept reporting leadership after its lock session ended"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // Promotion runs every 50 ms while leading, so 2 s covers many passes. The
    // cron row stays locked, so this runtime cannot start another term.
    let at_loss = PROMOTION_STARTS.get();
    tokio::time::sleep(Duration::from_secs(2)).await;
    let after_loss = PROMOTION_STARTS.get() - at_loss;

    drop(holder);
    leader.shutdown(Duration::from_secs(5)).await;
    assert_eq!(
        after_loss, 0,
        "promotion passes started after the runtime lost the leader lock"
    );
}
