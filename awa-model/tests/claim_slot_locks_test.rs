//! #721: a worker's heartbeats, completions and closes lock only the claim
//! slot of the attempts they name, so they do not hold up the prune of others.
//! Neither does a rescue of attempts found in the slots it walks.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use awa_model::insert::params_with;
use awa_model::queue_storage::ClaimHeartbeatRef;
use awa_model::{
    audited_sql, migrations, AwaError, ClaimedRuntimeJob, InsertOpts, JobArgs, JobState,
    PruneOutcome, QueueStorage, QueueStorageConfig, RescueBatchOptions, RotateOutcome,
};
use serde::{Deserialize, Serialize};
use sqlx::postgres::PgPoolOptions;
use sqlx::PgPool;
use std::collections::HashMap;
use std::time::Duration;

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

const SCHEMA: &str = "claim_slot_locks";
const QUEUE: &str = "work";
const SLOTS: i32 = 4;
const NO_DEADLINE: Duration = Duration::ZERO;

#[derive(Debug, Serialize, Deserialize)]
struct Work {
    n: i64,
}

impl JobArgs for Work {
    fn kind() -> &'static str {
        "work"
    }
}

/// Enqueue and claim `count` jobs. Tagged jobs leave the compact completion
/// path for the general one.
async fn claim(
    pool: &PgPool,
    store: &QueueStorage,
    count: i64,
    tagged: bool,
) -> TestResult<Vec<ClaimedRuntimeJob>> {
    let tags = if tagged { vec!["tag".into()] } else { vec![] };
    let params = (0..count)
        .map(|n| {
            params_with(
                &Work { n },
                InsertOpts {
                    queue: QUEUE.into(),
                    tags: tags.clone(),
                    ..Default::default()
                },
            )
        })
        .collect::<Result<Vec<_>, _>>()?;
    store.enqueue_params_batch(pool, &params).await?;
    let claimed = store
        .claim_runtime_batch(pool, QUEUE, count, NO_DEADLINE)
        .await?;
    assert_eq!(claimed.len() as i64, count);
    Ok(claimed)
}

fn key(job: &ClaimedRuntimeJob) -> (i64, i64) {
    (job.job.id, job.job.run_lease)
}

#[sqlx::test(migrations = false)]
async fn workers_lock_only_the_slots_of_their_attempts(pool: PgPool) -> TestResult {
    migrations::run(&pool).await?;
    let store = QueueStorage::new(QueueStorageConfig {
        schema: SCHEMA.into(),
        claim_slot_count: SLOTS as usize,
        ..Default::default()
    })?;
    store.install(&pool).await?;

    // The same attempts in two slots, so that a batch spans both.
    let mut compact = claim(&pool, &store, 3, false).await?;
    let mut tagged = claim(&pool, &store, 9, true).await?;
    assert!(matches!(
        store.rotate_claims(&pool).await?,
        RotateOutcome::Rotated { .. }
    ));
    compact.extend(claim(&pool, &store, 3, false).await?);
    tagged.extend(claim(&pool, &store, 9, true).await?);
    let slot_of = |job: &ClaimedRuntimeJob| job.claim.receipt_claim_slot().expect("a receipt");
    let (first, second) = (slot_of(&tagged[0]), slot_of(&tagged[17]));
    assert_ne!(first, second);

    // One job of each slot for every way to use or end an attempt.
    let pair = |n: usize| [tagged[n].clone(), tagged[n + 9].clone()];
    let [completes, retries, snoozes, fails, dead, cancels, retried_by_worker, leased, retried_lease] =
        std::array::from_fn(pair);
    for job in leased.iter().chain(&retried_lease) {
        // Registering a callback gives the attempt a lease.
        store
            .register_callback(
                &pool,
                job.job.id,
                job.job.run_lease,
                Duration::from_secs(600),
            )
            .await?;
    }

    // Stand in for claim prunes of every other slot. A cached generic plan is
    // the harder case: it cannot prune a partition by a parameter in time.
    let mut prune = pool.begin().await?;
    for slot in (0..SLOTS).filter(|slot| ![first, second].contains(slot)) {
        sqlx::query(audited_sql(format!(
            "LOCK TABLE {SCHEMA}.lease_claims_{slot}, {SCHEMA}.lease_claim_batches_{slot},
                 {SCHEMA}.lease_claim_closures_{slot}, {SCHEMA}.lease_claim_closure_batches_{slot}
             IN ACCESS EXCLUSIVE MODE"
        )))
        .execute(prune.as_mut())
        .await?;
    }
    let worker = PgPoolOptions::new()
        .max_connections(1)
        .connect_with(pool.connect_options().as_ref().clone().options([
            ("lock_timeout", "300ms"),
            ("plan_cache_mode", "force_generic_plan"),
        ]))
        .await?;

    let mut blocked: Vec<&str> = Vec::new();
    let mut check = |step: &'static str, done: Result<usize, AwaError>, expected: usize| match done
    {
        Ok(count) => assert_eq!(count, expected, "{step}"),
        Err(err) if err.to_string().contains("lock timeout") => blocked.push(step),
        Err(err) => panic!("{step}: {err}"),
    };

    let refs: Vec<_> = compact
        .iter()
        .chain(&tagged[..2])
        .map(|job| {
            ClaimHeartbeatRef::from_claim(job.job.id, job.job.run_lease, &job.claim)
                .expect("a compact claim")
        })
        .collect();
    let beaten = store.heartbeat_claims_batch(&worker, &refs).await;
    check("heartbeat", beaten, refs.len());

    let progress = serde_json::json!({ "percent": 40 });
    let snapshots: Vec<_> = compact
        .iter()
        .map(|job| (job.job.id, job.job.run_lease, progress.clone()))
        .collect();
    let slots: HashMap<_, _> = compact.iter().map(|job| (key(job), slot_of(job))).collect();
    let beaten = store
        .heartbeat_progress_batch_in_slots(&worker, &snapshots, &slots)
        .await;
    check("progress heartbeat", beaten, snapshots.len());

    for job in &fails {
        let flushed = store
            .flush_progress_in_slot(
                &worker,
                job.job.id,
                job.job.run_lease,
                progress.clone(),
                job.claim.receipt_claim_slot(),
            )
            .await;
        check("progress flush", flushed.map(|()| 1), 1);
    }

    let done = store.complete_runtime_batch(&worker, &compact).await;
    check("compact completion", done.map(|done| done.len()), 6);
    let done = store.complete_runtime_batch(&worker, &completes).await;
    check("general completion", done.map(|done| done.len()), 2);
    let done = store.complete_runtime_batch(&worker, &leased).await;
    check("completion of a lease", done.map(|done| done.len()), 2);

    let hour = Duration::from_secs(3600);
    let ended = |job: Option<awa_model::JobRow>| usize::from(job.is_some());
    for job in retries.iter().chain(&retried_lease) {
        let (id, lease) = key(job);
        let retried = store
            .retry_after_with_claim(&worker, id, lease, hour, None, Some(&job.claim))
            .await;
        check("retry", retried.map(ended), 1);
    }
    for job in &snoozes {
        let (id, lease) = key(job);
        let snoozed = store
            .snooze_with_claim(&worker, id, lease, hour, None, Some(&job.claim))
            .await;
        check("snooze", snoozed.map(ended), 1);
    }
    for job in &retried_by_worker {
        let (id, lease) = key(job);
        let failed = store
            .fail_retryable_with_claim(&worker, id, lease, "again", None, Some(&job.claim))
            .await;
        check("retryable failure", failed.map(ended), 1);
    }
    for job in &fails {
        let (id, lease) = key(job);
        let failed = store
            .fail_terminal_with_claim(&worker, id, lease, "no", None, Some(&job.claim))
            .await;
        check("terminal failure", failed.map(ended), 1);
    }
    for job in &dead {
        let (id, lease) = key(job);
        let failed = store
            .fail_to_dlq_with_claim(&worker, id, lease, "dead", "no", None, Some(&job.claim))
            .await;
        check("dead letter", failed.map(ended), 1);
    }
    for job in &cancels {
        let (id, lease) = key(job);
        let mut tx = worker.begin().await?;
        let cancelled = store
            .cancel_running_in_tx_with_claim(&mut tx, id, lease, "stop", None, Some(&job.claim))
            .await;
        let committed = cancelled.is_ok();
        check("cancel by the worker", cancelled.map(ended), 1);
        if committed {
            tx.commit().await?;
        } else {
            tx.rollback().await?;
        }
    }
    assert!(blocked.is_empty(), "blocked by other slots: {blocked:?}");
    prune.rollback().await?;

    // Every attempt ended once, and each closed its receipt.
    assert_eq!(store.heartbeat_claims_batch(&pool, &refs).await?, 0);
    for (jobs, state) in [
        (&completes, JobState::Completed),
        (&leased, JobState::Completed),
        (&retries, JobState::Retryable),
        (&retried_lease, JobState::Retryable),
        (&retried_by_worker, JobState::Retryable),
        (&snoozes, JobState::Scheduled),
        (&fails, JobState::Failed),
        (&dead, JobState::Failed),
        (&cancels, JobState::Cancelled),
    ] {
        for job in jobs {
            let row = store.load_job(&pool, job.job.id).await?.ok_or("no job")?;
            assert_eq!(row.state, state);
        }
    }
    let mut pruned = Vec::new();
    for _ in 0..2 * SLOTS {
        // An idle ring does not turn.
        let turned = claim(&pool, &store, 1, false).await?;
        store.complete_runtime_batch(&pool, &turned).await?;
        store.rotate_claims(&pool).await?;
        if let PruneOutcome::Pruned { slot, .. } = store.prune_oldest_claims(&pool).await? {
            pruned.push(slot);
        }
    }
    assert!(
        pruned.contains(&first) && pruned.contains(&second),
        "an unclosed receipt keeps its slot: {pruned:?}"
    );
    Ok(())
}

#[sqlx::test(migrations = false)]
async fn receipt_rescue_locks_only_the_slots_it_walks(pool: PgPool) -> TestResult {
    migrations::run(&pool).await?;
    let store = QueueStorage::new(QueueStorageConfig {
        schema: SCHEMA.into(),
        claim_slot_count: SLOTS as usize,
        ..Default::default()
    })?;
    store.install(&pool).await?;

    let stale = claim(&pool, &store, 3, false).await?;
    let slot = stale[0].claim.receipt_claim_slot().ok_or("a receipt")?;
    let others: Vec<i32> = (0..SLOTS).filter(|other| *other != slot).collect();
    let options = RescueBatchOptions {
        skip_slots: others.clone(),
        ..Default::default()
    };

    let mut prune = pool.begin().await?;
    for other in &others {
        sqlx::query(audited_sql(format!(
            "LOCK TABLE {SCHEMA}.lease_claims_{other}, {SCHEMA}.lease_claim_batches_{other},
                 {SCHEMA}.lease_claim_closures_{other}, {SCHEMA}.lease_claim_closure_batches_{other}
             IN ACCESS EXCLUSIVE MODE"
        )))
        .execute(prune.as_mut())
        .await?;
    }
    let rescuer = PgPoolOptions::new()
        .max_connections(1)
        .connect_with(
            pool.connect_options()
                .as_ref()
                .clone()
                .options([("lock_timeout", "300ms")]),
        )
        .await?;

    tokio::time::sleep(Duration::from_millis(20)).await;
    let rescued = store
        .rescue_stale_heartbeats_batch(&rescuer, Duration::from_millis(1), &|_| false, &options)
        .await?
        .rescued;
    assert_eq!(rescued.len(), stale.len());

    let mut expired = Vec::new();
    for n in 0..3 {
        let params = params_with(
            &Work { n },
            InsertOpts {
                queue: "deadlines".into(),
                ..Default::default()
            },
        )?;
        store.enqueue_params_batch(&pool, &[params]).await?;
        expired.extend(
            store
                .claim_runtime_batch(&pool, "deadlines", 1, Duration::from_millis(1))
                .await?,
        );
    }
    assert_eq!(expired.len(), 3);
    tokio::time::sleep(Duration::from_millis(20)).await;
    let rescued = store
        .rescue_expired_deadlines_batch(&rescuer, &|_| false, &options)
        .await?
        .rescued;
    assert_eq!(rescued.len(), expired.len());
    prune.rollback().await?;

    // Every receipt is closed exactly once: claim prune counts claims
    // against closures, and a second closure would hide an open claim.
    let closed: i64 = sqlx::query_scalar(audited_sql(format!(
        "SELECT (SELECT count(*) FROM {SCHEMA}.lease_claim_closures)
              + (SELECT COALESCE(sum(closed_count), 0) FROM {SCHEMA}.lease_claim_closure_batches)::bigint"
    )))
    .fetch_one(&pool)
    .await?;
    assert_eq!(closed, 6);
    for job in stale.iter().chain(&expired) {
        let row = store.load_job(&pool, job.job.id).await?.ok_or("no job")?;
        assert_eq!(row.state, JobState::Retryable);
    }
    Ok(())
}

/// Most walks find every claim closed. Those must not touch the queue ring:
/// each partition they lock stays locked until the rescue transaction ends.
#[sqlx::test(migrations = false)]
async fn receipt_rescue_of_closed_claims_leaves_the_queue_ring_alone(pool: PgPool) -> TestResult {
    migrations::run(&pool).await?;
    let store = QueueStorage::new(QueueStorageConfig {
        schema: SCHEMA.into(),
        claim_slot_count: SLOTS as usize,
        ..Default::default()
    })?;
    store.install(&pool).await?;

    let mut jobs = claim(&pool, &store, 3, false).await?;
    jobs.extend(claim(&pool, &store, 3, true).await?);
    for n in 0..3 {
        let params = params_with(&Work { n }, InsertOpts::default())?;
        store.enqueue_params_batch(&pool, &[params]).await?;
    }
    let with_deadline = store
        .claim_runtime_batch(&pool, "default", 3, Duration::from_millis(1))
        .await?;
    assert_eq!(with_deadline.len(), 3);
    jobs.extend(with_deadline);
    let done = store.complete_runtime_batch(&pool, &jobs).await?;
    assert_eq!(done.len(), jobs.len());
    let slot = jobs[0].claim.receipt_claim_slot().ok_or("a receipt")?;
    // A claim of the older row-per-claim shape, closed too.
    sqlx::query(audited_sql(format!(
        "INSERT INTO {SCHEMA}.lease_claims
             (claim_slot, ready_slot, ready_generation, job_id, run_lease, queue, priority,
              attempt, max_attempts, lane_seq, deadline_at, claimed_at, closed_at)
         VALUES ($1, 0, 0, 1000000, 1, $2, 2, 1, 5, 1000000,
                 clock_timestamp(), clock_timestamp(), clock_timestamp())"
    )))
    .bind(slot)
    .bind(QUEUE)
    .execute(&pool)
    .await?;
    tokio::time::sleep(Duration::from_millis(20)).await;

    // Stand in for queue prune.
    let mut prune = pool.begin().await?;
    sqlx::query(audited_sql(format!(
        "LOCK TABLE {SCHEMA}.done_entries, {SCHEMA}.ready_entries, {SCHEMA}.ready_segments,
             {SCHEMA}.receipt_completion_batches IN ACCESS EXCLUSIVE MODE"
    )))
    .execute(prune.as_mut())
    .await?;
    let rescuer = PgPoolOptions::new()
        .max_connections(1)
        .connect_with(
            pool.connect_options()
                .as_ref()
                .clone()
                .options([("lock_timeout", "300ms")]),
        )
        .await?;
    let options = RescueBatchOptions::default();
    let stale = store
        .rescue_stale_heartbeats_batch(&rescuer, Duration::from_millis(1), &|_| false, &options)
        .await?;
    let expired = store
        .rescue_expired_deadlines_batch(&rescuer, &|_| false, &options)
        .await?;
    prune.rollback().await?;

    for (what, batch, cursors) in [("stale", stale, 1), ("expired", expired, 2)] {
        assert_eq!(batch.rescued.len(), 0, "{what}");
        assert!(!batch.saturated, "{what}");
        assert!(batch.idle_slots.contains(&slot), "{what}");
        let walked = batch
            .scan_progress
            .iter()
            .find(|progress| progress.slot == slot)
            .ok_or("the slot was not walked")?;
        assert_eq!(walked.cursors.len(), cursors, "{what}");
        // The walk over claims with a row of their own is the last one. The
        // others are in batches with nothing open, which no walk stops at.
        assert!(
            walked
                .cursors
                .last()
                .is_some_and(|cursor| cursor.position.is_some()),
            "{what}: the cursor stayed behind: {walked:?}"
        );
    }
    Ok(())
}

/// Rescue looks in the whole queue ring before it closes claims, so it must
/// finish looking through every claim slot before it does.
#[sqlx::test(migrations = false)]
async fn receipt_rescue_looks_at_every_slot_before_it_locks_the_queue_ring(
    pool: PgPool,
) -> TestResult {
    migrations::run(&pool).await?;
    let store = QueueStorage::new(QueueStorageConfig {
        schema: SCHEMA.into(),
        claim_slot_count: SLOTS as usize,
        ..Default::default()
    })?;
    store.install(&pool).await?;

    let mut stale = claim(&pool, &store, 3, false).await?;
    assert!(matches!(
        store.rotate_claims(&pool).await?,
        RotateOutcome::Rotated { .. }
    ));
    stale.extend(claim(&pool, &store, 3, false).await?);
    let last = stale[5].claim.receipt_claim_slot().ok_or("a receipt")?;
    assert_ne!(stale[0].claim.receipt_claim_slot(), Some(last));
    tokio::time::sleep(Duration::from_millis(20)).await;

    // Hold rescue up at the second slot, after it found the first one's claims.
    let mut blocker = pool.begin().await?;
    sqlx::query(audited_sql(format!(
        "LOCK TABLE {SCHEMA}.lease_claims_{last} IN ACCESS EXCLUSIVE MODE"
    )))
    .execute(blocker.as_mut())
    .await?;
    let rescue = tokio::spawn({
        let pool = pool.clone();
        async move {
            store
                .rescue_stale_heartbeats_batch(
                    &pool,
                    Duration::from_millis(1),
                    &|_| false,
                    &RescueBatchOptions::default(),
                )
                .await
        }
    });
    let deadline = tokio::time::Instant::now() + Duration::from_secs(20);
    loop {
        let waiting: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE relation = $1::regclass AND NOT granted)",
        )
        .bind(format!("{SCHEMA}.lease_claims_{last}"))
        .fetch_one(&pool)
        .await?;
        if waiting {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline && !rescue.is_finished(),
            "rescue never reached the second slot"
        );
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let mut prune = pool.begin().await?;
    let queue_ring = sqlx::query(audited_sql(format!(
        "LOCK TABLE {SCHEMA}.done_entries IN ACCESS EXCLUSIVE MODE NOWAIT"
    )))
    .execute(prune.as_mut())
    .await;
    prune.rollback().await?;
    blocker.rollback().await?;

    let batch = rescue.await??;
    assert_eq!(batch.rescued.len(), stale.len());
    assert!(!batch.saturated);
    queue_ring?;
    Ok(())
}

/// Heartbeats and completions read terminal rows only in the queue slots their
/// claims came from. Those cannot be pruned while the claims are open; the
/// others can.
#[sqlx::test(migrations = false)]
async fn workers_lock_only_the_queue_slots_of_their_claims(pool: PgPool) -> TestResult {
    migrations::run(&pool).await?;
    let store = QueueStorage::new(QueueStorageConfig {
        schema: SCHEMA.into(),
        ..Default::default()
    })?;
    store.install(&pool).await?;

    let mut jobs = claim(&pool, &store, 2, false).await?;
    let mut tagged = claim(&pool, &store, 2, true).await?;
    assert!(matches!(
        store.rotate(&pool).await?,
        RotateOutcome::Rotated { .. }
    ));
    jobs.extend(claim(&pool, &store, 2, false).await?);
    tagged.extend(claim(&pool, &store, 2, true).await?);
    let mut own: Vec<i32> = jobs.iter().map(|job| job.claim.ready_slot).collect();
    own.dedup();
    assert_eq!(own.len(), 2, "claims from two queue slots");
    let refs: Vec<_> = jobs
        .iter()
        .map(|job| {
            ClaimHeartbeatRef::from_claim(job.job.id, job.job.run_lease, &job.claim)
                .expect("a compact claim")
        })
        .collect();

    let others: Vec<String> = sqlx::query_scalar(audited_sql(format!(
        "SELECT inhrelid::regclass::text FROM pg_inherits
         WHERE inhparent = '{SCHEMA}.done_entries'::regclass"
    )))
    .fetch_all(&pool)
    .await?;
    let others: Vec<String> = others
        .into_iter()
        .filter(|child| !own.iter().any(|slot| child.ends_with(&format!("_{slot}"))))
        .collect();
    assert!(others.len() > 2);
    let mut prune = pool.begin().await?;
    sqlx::query(audited_sql(format!(
        "LOCK TABLE {} IN ACCESS EXCLUSIVE MODE",
        others.join(", ")
    )))
    .execute(prune.as_mut())
    .await?;
    let worker = PgPoolOptions::new()
        .max_connections(1)
        .connect_with(
            pool.connect_options()
                .as_ref()
                .clone()
                .options([("lock_timeout", "300ms")]),
        )
        .await?;
    assert_eq!(store.heartbeat_claims_batch(&worker, &refs).await?, 4);
    let done = store.complete_runtime_batch(&worker, &tagged).await?;
    assert_eq!(done.len(), 4, "completions");
    prune.rollback().await?;

    // A terminal row still ends its attempt when the closure is not there.
    for job in [&jobs[0], &jobs[2]] {
        let (id, lease) = key(job);
        store
            .fail_terminal_with_claim(&pool, id, lease, "no", None, Some(&job.claim))
            .await?
            .ok_or("a failed job")?;
    }
    forget_closures(&pool).await?;
    assert_eq!(done_rows(&pool).await?, 6);
    assert_eq!(store.heartbeat_claims_batch(&worker, &refs).await?, 2);
    Ok(())
}

async fn forget_closures(pool: &PgPool) -> TestResult {
    for ledger in ["lease_claim_closures", "lease_claim_closure_batches"] {
        sqlx::query(audited_sql(format!("DELETE FROM {SCHEMA}.{ledger}")))
            .execute(pool)
            .await?;
    }
    Ok(())
}

async fn done_rows(pool: &PgPool) -> TestResult<i64> {
    Ok(sqlx::query_scalar(audited_sql(format!(
        "SELECT count(*) FROM {SCHEMA}.done_entries"
    )))
    .fetch_one(pool)
    .await?)
}

/// Rescue must read `done_entries` before it closes a claim, but the walk that
/// closes it can take seconds. By then no queue partition may be locked. Claims
/// that only a terminal row settles are left alone.
#[sqlx::test(migrations = false)]
async fn receipt_rescue_frees_the_queue_ring_before_it_closes_claims(pool: PgPool) -> TestResult {
    migrations::run(&pool).await?;
    let store = QueueStorage::new(QueueStorageConfig {
        schema: SCHEMA.into(),
        ..Default::default()
    })?;
    store.install(&pool).await?;
    // Record which terminal partitions a rescue holds as it writes a closure.
    sqlx::raw_sql(audited_sql(format!(
        "CREATE TABLE held_at_close (outcome text, held bigint);
         CREATE FUNCTION note_held() RETURNS trigger LANGUAGE plpgsql AS $$
         BEGIN
             INSERT INTO held_at_close
             SELECT NEW.outcome, count(*) FROM pg_locks
             WHERE pid = pg_backend_pid() AND locktype = 'relation'
               AND relation IN (SELECT inhrelid FROM pg_inherits
                                WHERE inhparent = '{SCHEMA}.done_entries'::regclass);
             RETURN NEW;
         END $$;
         CREATE TRIGGER note_held BEFORE INSERT ON {SCHEMA}.lease_claim_closure_batches
             FOR EACH ROW EXECUTE FUNCTION note_held();"
    )))
    .execute(&pool)
    .await?;

    let mut jobs = claim(&pool, &store, 6, true).await?;
    let params = (0..6)
        .map(|n| params_with(&Work { n }, InsertOpts::default()))
        .collect::<Result<Vec<_>, _>>()?;
    store.enqueue_params_batch(&pool, &params).await?;
    jobs.extend(
        store
            .claim_runtime_batch(&pool, "default", 6, Duration::from_millis(1))
            .await?,
    );
    assert_eq!(jobs.len(), 12);
    let settled: Vec<_> = jobs.iter().step_by(2).cloned().collect();
    for job in &settled {
        let (id, lease) = key(job);
        store
            .fail_terminal_with_claim(&pool, id, lease, "no", None, Some(&job.claim))
            .await?
            .ok_or("a failed job")?;
    }
    forget_closures(&pool).await?;
    assert_eq!(done_rows(&pool).await?, 6);
    sqlx::query("DELETE FROM held_at_close")
        .execute(&pool)
        .await?;
    tokio::time::sleep(Duration::from_millis(20)).await;

    let options = RescueBatchOptions::default();
    let expired = store
        .rescue_expired_deadlines_batch(&pool, &|_| false, &options)
        .await?;
    let stale = store
        .rescue_stale_heartbeats_batch(&pool, Duration::from_millis(1), &|_| false, &options)
        .await?;
    let ids = |rows: &[awa_model::JobRow]| {
        let mut ids: Vec<i64> = rows.iter().map(|row| row.id).collect();
        ids.sort_unstable();
        ids
    };
    let open = |queue: &str| {
        let mut ids: Vec<i64> = jobs
            .iter()
            .skip(1)
            .step_by(2)
            .filter(|job| job.job.queue == queue)
            .map(|job| job.job.id)
            .collect();
        ids.sort_unstable();
        ids
    };
    assert_eq!(ids(&expired.rescued), open("default"));
    assert_eq!(ids(&stale.rescued), open(QUEUE));

    let held: Vec<(String, i64)> =
        sqlx::query_as("SELECT outcome, held FROM held_at_close ORDER BY outcome")
            .fetch_all(&pool)
            .await?;
    assert_eq!(
        held,
        [
            ("deadline_expired".to_string(), 0),
            ("rescued".to_string(), 0)
        ]
    );
    for job in &settled {
        let row = store.load_job(&pool, job.job.id).await?.ok_or("no job")?;
        assert_eq!(row.state, JobState::Failed);
    }
    Ok(())
}
