//! #779: a lane nobody claims is moved to a parked slot, so that the queue
//! ring keeps reclaiming storage, and its jobs still run once each, in order.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use awa_model::insert::params_with;
use awa_model::queue_storage::{ClaimHeartbeatRef, PARK_ATTEMPT_BATCH};
use awa_model::unique_claims::release_stale_unique_claims;
use awa_model::{
    admin::{self, ListJobsFilter},
    audited_sql, migrations, AttemptParkOutcome, ClaimedRuntimeJob, InsertOpts, JobArgs, JobState,
    LaneParkOutcome, PruneOutcome, QueueStorage, QueueStorageConfig, RotateOutcome, UniqueOpts,
};
use serde::{Deserialize, Serialize};
use sqlx::{postgres::PgPoolOptions, PgPool};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

type TestResult<T = ()> = Result<T, Box<dyn std::error::Error + Send + Sync>>;

const PRIORITY: i16 = 2;
const SLOTS: i32 = 4;
const LANE: &str = "stalled";
const OTHER: &str = "busy";

#[derive(Debug, Serialize, Deserialize)]
struct Parked {
    n: i64,
}

impl JobArgs for Parked {
    fn kind() -> &'static str {
        "parked"
    }
}

async fn prepare(pool: &PgPool, schema: &str, receipts: bool) -> TestResult<QueueStorage> {
    migrations::run(pool).await?;
    let store = QueueStorage::new(QueueStorageConfig {
        schema: schema.into(),
        queue_slot_count: SLOTS as usize,
        lease_slot_count: 2,
        claim_slot_count: 2,
        lease_claim_receipts: receipts,
        ..Default::default()
    })?;
    store.install(pool).await?;
    // Parking and prune give up at once on a table that something else has
    // locked, and autovacuum locks tables as it likes.
    let tables: Vec<String> = sqlx::query_scalar(
        "SELECT oid::regclass::text FROM pg_class
         WHERE relkind = 'r' AND relnamespace = to_regnamespace($1)",
    )
    .bind(schema)
    .fetch_all(pool)
    .await?;
    for table in tables {
        sqlx::query(audited_sql(format!(
            "ALTER TABLE {table} SET (autovacuum_enabled = off)"
        )))
        .execute(pool)
        .await?;
    }
    Ok(store)
}

async fn install(pool: &PgPool, schema: &str) -> TestResult<QueueStorage> {
    let store = prepare(pool, schema, true).await?;
    store.configure_ring_parking(pool, true).await?;
    Ok(store)
}

async fn configure_routes(pool: &PgPool, store: &QueueStorage, enabled: bool) -> TestResult {
    sqlx::query("SELECT awa.configure_claim_routes($1, $2)")
        .bind(store.schema())
        .bind(enabled)
        .execute(pool)
        .await?;
    Ok(())
}

/// Slots whose summary is complete, so that a claim probes one only when a
/// bound names its lane.
async fn covered_slots(pool: &PgPool, store: &QueueStorage) -> TestResult<Vec<i32>> {
    Ok(sqlx::query_scalar(audited_sql(format!(
        "SELECT slot FROM {}.route_slots WHERE covered ORDER BY slot",
        store.schema()
    )))
    .fetch_all(pool)
    .await?)
}

/// No covered slot holds a segment past every bound of its lane, which a
/// claim would never find.
async fn assert_routes_find_every_segment(pool: &PgPool, store: &QueueStorage) -> TestResult {
    let schema = store.schema();
    let hidden: i64 = sqlx::query_scalar(audited_sql(format!(
        "SELECT count(*) FROM {schema}.ready_segments s
         JOIN {schema}.route_slots r ON r.slot = s.ready_slot AND r.covered
         WHERE NOT EXISTS (
             SELECT FROM {schema}.route_ends e
             WHERE (e.queue, e.priority, e.enqueue_shard, e.ready_slot)
                 = (s.queue, s.priority, s.enqueue_shard, s.ready_slot)
               AND e.next_lane_seq >= s.next_lane_seq)"
    )))
    .fetch_one(pool)
    .await?;
    assert_eq!(hidden, 0, "segments that no route names");
    Ok(())
}

/// Enqueue `count` jobs in one batch, and so in one segment.
async fn enqueue(
    pool: &PgPool,
    store: &QueueStorage,
    queue: &str,
    range: std::ops::Range<i64>,
) -> TestResult {
    let params = range
        .map(|n| {
            params_with(
                &Parked { n },
                InsertOpts {
                    queue: queue.into(),
                    priority: PRIORITY,
                    tags: vec![format!("n{n}")],
                    ..Default::default()
                },
            )
        })
        .collect::<Result<Vec<_>, _>>()?;
    store.enqueue_params_batch(pool, &params).await?;
    Ok(())
}

async fn job_ids(pool: &PgPool, store: &QueueStorage, queue: &str) -> TestResult<Vec<i64>> {
    Ok(sqlx::query_scalar(audited_sql(format!(
        "SELECT job_id FROM {}.ready_entries WHERE queue = $1 ORDER BY lane_seq",
        store.schema()
    )))
    .bind(queue)
    .fetch_all(pool)
    .await?)
}

async fn slots_holding(pool: &PgPool, store: &QueueStorage, queue: &str) -> TestResult<Vec<i32>> {
    Ok(sqlx::query_scalar(audited_sql(format!(
        "SELECT DISTINCT ready_slot FROM {}.ready_entries WHERE queue = $1 ORDER BY 1",
        store.schema()
    )))
    .bind(queue)
    .fetch_all(pool)
    .await?)
}

/// Claim and complete until the queue is empty. Returns the `n` of each job
/// in the order claimed.
async fn work_off(pool: &PgPool, store: &QueueStorage, queue: &str) -> TestResult<Vec<i64>> {
    let mut seen = Vec::new();
    let mut idle = 0;
    while idle < 3 {
        let claimed = store
            .claim_runtime_batch(pool, queue, 100, Duration::from_secs(60))
            .await?;
        if claimed.is_empty() {
            idle += 1;
            continue;
        }
        idle = 0;
        for job in &claimed {
            let n = job.job.args["n"].as_i64().ok_or("job without its args")?;
            assert_eq!(job.job.tags, [format!("n{n}")]);
            seen.push(n);
        }
        let completed = store.complete_runtime_batch(pool, &claimed).await?;
        assert_eq!(completed.len(), claimed.len());
    }
    Ok(seen)
}

/// Rotate until the slot after the current one is the lane's.
async fn wrap_ring(pool: &PgPool, store: &QueueStorage) -> TestResult {
    for expected in 1..SLOTS {
        let outcome = store.rotate(pool).await?;
        assert!(
            matches!(outcome, RotateOutcome::Rotated { slot, .. } if slot == expected),
            "{outcome:?}"
        );
        enqueue(pool, store, OTHER, 0..1).await?;
        work_off(pool, store, OTHER).await?;
    }
    let outcome = store.rotate(pool).await?;
    assert!(
        matches!(outcome, RotateOutcome::SkippedBusy { slot: 0, .. }),
        "the lane must pin slot 0 before it is parked: {outcome:?}"
    );
    Ok(())
}

async fn park(
    pool: &PgPool,
    store: &QueueStorage,
    queue: &str,
    slot: i32,
) -> TestResult<LaneParkOutcome> {
    Ok(store.park_lane(pool, queue, PRIORITY, 0, slot).await?)
}

async fn park_all(pool: &PgPool, store: &QueueStorage, queue: &str, slot: i32) -> TestResult<u64> {
    let mut total = 0;
    loop {
        match park(pool, store, queue, slot).await? {
            LaneParkOutcome::Moved { rows, more } => {
                total += rows;
                if !more {
                    return Ok(total);
                }
            }
            other => panic!("the lane was not parked: {other:?}"),
        }
    }
}

async fn assert_pruned(pool: &PgPool, store: &QueueStorage, expected: i32) -> TestResult {
    let outcome = store.prune_oldest(pool, Duration::ZERO).await?;
    assert!(
        matches!(outcome, PruneOutcome::Pruned { slot, .. } if slot == expected),
        "slot {expected} was not reclaimed: {outcome:?}"
    );
    Ok(())
}

/// Every unclaimed row of the lane is inside exactly one segment of its own
/// slot, and segments do not overlap: what the claim relies on.
async fn assert_segments_cover_rows(pool: &PgPool, store: &QueueStorage) -> TestResult {
    let schema = store.schema();
    let bad: i64 = sqlx::query_scalar(audited_sql(format!(
        "WITH cursors AS (
             SELECT queue, priority, enqueue_shard,
                    {schema}.sequence_next_value(seq_name) AS seq
             FROM {schema}.queue_claim_heads)
         SELECT (SELECT count(*) FROM {schema}.ready_entries r JOIN cursors c USING (queue, priority, enqueue_shard)
                 WHERE r.lane_seq >= c.seq AND 1 <> (
                     SELECT count(*) FROM {schema}.ready_segments s
                     WHERE (s.queue, s.priority, s.enqueue_shard) = (r.queue, r.priority, r.enqueue_shard)
                       AND s.first_lane_seq <= r.lane_seq AND s.next_lane_seq > r.lane_seq
                       AND s.ready_slot = r.ready_slot AND s.ready_generation = r.ready_generation))
              + (SELECT count(*) FROM {schema}.ready_segments a JOIN {schema}.ready_segments b
                 USING (queue, priority, enqueue_shard)
                 WHERE a.first_lane_seq < b.first_lane_seq AND a.next_lane_seq > b.first_lane_seq)"
    )))
    .fetch_one(pool)
    .await?;
    assert_eq!(
        bad, 0,
        "rows outside their segment, or overlapping segments"
    );
    Ok(())
}

#[sqlx::test(migrations = false)]
async fn a_stalled_lane_is_parked_and_the_ring_wraps(pool: PgPool) -> TestResult {
    let store = install(&pool, "parking_basic").await?;
    // More than one batch in a single segment, so the move splits it.
    enqueue(&pool, &store, LANE, 0..2_500).await?;
    let ids = job_ids(&pool, &store, LANE).await?;
    // The cursor stands inside the segment, and two waiting jobs are cancelled.
    let first = store
        .claim_runtime_batch(&pool, LANE, 7, Duration::from_secs(60))
        .await?;
    assert_eq!(first.len(), 7);
    store.complete_runtime_batch(&pool, &first).await?;
    for index in [10, 2_100] {
        assert!(store.cancel_job(&pool, ids[index]).await?.is_some());
    }
    wrap_ring(&pool, &store).await?;

    assert!(matches!(
        park(&pool, &store, LANE, 0).await?,
        LaneParkOutcome::Moved {
            rows: 1_999,
            more: true
        }
    ));
    assert_eq!(slots_holding(&pool, &store, LANE).await?, [0, 1000]);
    assert_segments_cover_rows(&pool, &store).await?;
    let moved = park_all(&pool, &store, LANE, 0).await?;
    assert_eq!(moved, 492);
    assert_segments_cover_rows(&pool, &store).await?;
    assert_eq!(
        park(&pool, &store, LANE, 0).await?,
        LaneParkOutcome::Nothing
    );

    // The cancelled jobs keep their bodies without the rows they came from.
    let cancelled = store
        .load_job(&pool, ids[10])
        .await?
        .ok_or("cancelled job lost")?;
    assert_eq!(cancelled.state, JobState::Cancelled);
    assert_eq!(cancelled.args["n"], 10);
    assert_eq!(cancelled.tags, ["n10"]);

    assert_pruned(&pool, &store, 0).await?;
    let outcome = store.rotate(&pool).await?;
    assert!(
        matches!(outcome, RotateOutcome::Rotated { slot: 0, .. }),
        "{outcome:?}"
    );

    // New jobs for the lane go to the ring and run after the parked ones.
    enqueue(&pool, &store, LANE, 2_500..2_510).await?;
    let counts = store.queue_counts(&pool, LANE).await?;
    assert_eq!((counts.available, counts.terminal), (2_501, 9));
    let expected: Vec<i64> = (7..2_510).filter(|n| *n != 10 && *n != 2_100).collect();
    assert_eq!(work_off(&pool, &store, LANE).await?, expected);
    let counts = store.queue_counts(&pool, LANE).await?;
    assert_eq!((counts.available, counts.terminal), (0, 2_510));

    let outcome = store
        .compact_parked_slots(&pool, Duration::ZERO, Duration::from_secs(5))
        .await?;
    assert!(
        matches!(outcome.prune, Some(PruneOutcome::Pruned { slot: 1000, .. })),
        "{outcome:?}"
    );
    let counts = store.queue_counts(&pool, LANE).await?;
    assert_eq!(
        counts.terminal, 2_510,
        "emptying a parked slot keeps its counts"
    );
    Ok(())
}

#[sqlx::test(migrations = false)]
async fn a_mostly_spent_parked_slot_is_emptied_into_the_other(pool: PgPool) -> TestResult {
    let store = install(&pool, "parking_compaction").await?;
    enqueue(&pool, &store, LANE, 0..1_200).await?;
    wrap_ring(&pool, &store).await?;
    park_all(&pool, &store, LANE, 0).await?;

    let compact = || store.compact_parked_slots(&pool, Duration::ZERO, Duration::from_secs(5));
    assert_eq!(compact().await?, Default::default(), "all of it is pending");

    let mut seen = Vec::new();
    for _ in 0..7 {
        let claimed = store
            .claim_runtime_batch(&pool, LANE, 100, Duration::from_secs(60))
            .await?;
        seen.extend(
            claimed
                .iter()
                .map(|job| job.job.args["n"].as_i64().unwrap_or(-1)),
        );
        store.complete_runtime_batch(&pool, &claimed).await?;
    }
    assert!(compact().await?.switched);
    // An attempt still running from the slot keeps it, but not the lane.
    let running = store
        .claim_runtime_batch(&pool, LANE, 1, Duration::from_secs(60))
        .await?;
    let outcome = compact().await?;
    assert_eq!(outcome.moved_rows, 499);
    assert!(matches!(
        outcome.prune,
        Some(PruneOutcome::SkippedActive { slot: 1000, .. })
    ));
    assert_eq!(slots_holding(&pool, &store, LANE).await?, [1000, 1001]);
    assert_segments_cover_rows(&pool, &store).await?;
    seen.push(700);
    store.complete_runtime_batch(&pool, &running).await?;
    assert!(matches!(
        compact().await?.prune,
        Some(PruneOutcome::Pruned { slot: 1000, .. })
    ));
    assert_eq!(slots_holding(&pool, &store, LANE).await?, [1001]);
    seen.extend(work_off(&pool, &store, LANE).await?);
    assert_eq!(seen, (0..1_200).collect::<Vec<_>>());
    Ok(())
}

/// A claim that has committed but whose cursor has not followed yet leaves
/// evidence in the slot. Moving its row would let it be claimed again.
#[sqlx::test(migrations = false)]
async fn a_claim_ahead_of_its_cursor_is_not_moved(pool: PgPool) -> TestResult {
    let store = install(&pool, "parking_evidence").await?;
    enqueue(&pool, &store, LANE, 0..5).await?;
    wrap_ring(&pool, &store).await?;
    let claimed: Vec<i64> = sqlx::query_scalar(audited_sql(format!(
        "SELECT job_id FROM {}.claim_ready_runtime($1, 2, 0::float8, 0::float8)",
        store.schema()
    )))
    .bind(LANE)
    .fetch_all(&pool)
    .await?;
    assert_eq!(claimed.len(), 2);
    assert_eq!(
        park(&pool, &store, LANE, 0).await?,
        LaneParkOutcome::Blocked
    );
    Ok(())
}

#[sqlx::test(migrations = false)]
async fn parking_is_opt_in_and_needs_receipts(pool: PgPool) -> TestResult {
    let store = prepare(&pool, "parking_modes", true).await?;
    assert_eq!(store.parked_slots(&pool).await?, None);
    enqueue(&pool, &store, LANE, 0..3).await?;
    wrap_ring(&pool, &store).await?;
    assert_eq!(
        park(&pool, &store, LANE, 0).await?,
        LaneParkOutcome::Nothing
    );

    store.configure_ring_parking(&pool, true).await?;
    store.configure_ring_parking(&pool, true).await?;
    // Reinstalling keeps the parked slots claimable.
    store.prepare_schema(&pool).await?;
    assert_eq!(park_all(&pool, &store, LANE, 0).await?, 3);
    store.configure_ring_parking(&pool, false).await?;
    assert_eq!(work_off(&pool, &store, LANE).await?, [0, 1, 2]);
    assert_eq!(
        store
            .parked_slots(&pool)
            .await?
            .map(|parked| parked.enabled),
        Some(false)
    );
    let leases = prepare(&pool, "parking_leases", false).await?;
    assert!(leases.configure_ring_parking(&pool, true).await.is_err());
    Ok(())
}

/// Either feature can be enabled first, and turning either off leaves the
/// other working.
#[sqlx::test(migrations = false)]
async fn compact_routing_finds_parked_rows(pool: PgPool) -> TestResult {
    for (schema, routes_first) in [("routes_first", true), ("parking_first", false)] {
        let store = prepare(&pool, schema, true).await?;
        if routes_first {
            configure_routes(&pool, &store, true).await?;
            // What v066 created before the directory covered parked slots.
            sqlx::query(
                "ALTER TABLE routes_first.route_ends DROP CONSTRAINT route_ends_ready_slot_check,
                 ADD CONSTRAINT route_ends_ready_slot_check CHECK (ready_slot >= 0 AND ready_slot < 4)",
            )
            .execute(&pool)
            .await?;
        }
        enqueue(&pool, &store, LANE, 0..300).await?;
        wrap_ring(&pool, &store).await?;
        store.configure_ring_parking(&pool, true).await?;
        if !routes_first {
            // Parked before there is a directory, so its first summary has
            // to find the rows.
            assert_eq!(park_all(&pool, &store, LANE, 0).await?, 300);
            configure_routes(&pool, &store, true).await?;
        }
        store.prepare_schema(&pool).await?;
        if routes_first {
            assert_eq!(park_all(&pool, &store, LANE, 0).await?, 300);
        }
        // The enabling statement covers no slot. A prune asks for it first.
        let mut pruned = store.prune_oldest(&pool, Duration::ZERO).await?;
        if matches!(pruned, PruneOutcome::Blocked { .. }) {
            pruned = store.prune_oldest(&pool, Duration::ZERO).await?;
        }
        assert!(
            matches!(pruned, PruneOutcome::Pruned { slot: 0, .. }),
            "{pruned:?}"
        );
        store.rotate(&pool).await?;
        assert_eq!(
            covered_slots(&pool, &store).await?,
            [1, 2, 3, 1000, 1001],
            "{schema}"
        );
        assert_routes_find_every_segment(&pool, &store).await?;

        // Rows past the parked ones wait their turn in the ring.
        enqueue(&pool, &store, LANE, 300..310).await?;
        let first = store
            .claim_runtime_batch(&pool, LANE, 100, Duration::from_secs(60))
            .await?;
        assert_eq!(first.len(), 100);
        assert_eq!(first[0].job.args["n"], 0);
        store.complete_runtime_batch(&pool, &first).await?;

        // Routing off, then on again after more rows were parked without it.
        configure_routes(&pool, &store, false).await?;
        let second = store
            .claim_runtime_batch(&pool, LANE, 100, Duration::from_secs(60))
            .await?;
        assert_eq!(second[0].job.args["n"], 100);
        store.complete_runtime_batch(&pool, &second).await?;
        configure_routes(&pool, &store, true).await?;
        store.configure_ring_parking(&pool, false).await?;
        assert_eq!(
            work_off(&pool, &store, LANE).await?,
            (200..310).collect::<Vec<_>>(),
            "{schema}"
        );
    }
    Ok(())
}

/// Routing that was turned off before its directory covered parked slots does
/// not stop maintenance from emptying one.
#[sqlx::test(migrations = false)]
async fn an_older_routing_directory_does_not_stop_reclaim(pool: PgPool) -> TestResult {
    let store = install(&pool, "parking_older").await?;
    configure_routes(&pool, &store, true).await?;
    configure_routes(&pool, &store, false).await?;
    sqlx::query("DELETE FROM parking_older.route_slots WHERE slot >= 1000")
        .execute(&pool)
        .await?;
    enqueue(&pool, &store, LANE, 0..5).await?;
    wrap_ring(&pool, &store).await?;
    assert_eq!(park_all(&pool, &store, LANE, 0).await?, 5);
    assert_eq!(work_off(&pool, &store, LANE).await?, [0, 1, 2, 3, 4]);
    let outcome = store
        .compact_parked_slots(&pool, Duration::ZERO, Duration::from_secs(5))
        .await?
        .prune;
    assert!(
        matches!(outcome, Some(PruneOutcome::Pruned { slot: 1000, .. })),
        "{outcome:?}"
    );
    configure_routes(&pool, &store, true).await?;
    store.rotate(&pool).await?;
    assert_eq!(covered_slots(&pool, &store).await?, [1, 2, 3, 1000, 1001]);
    Ok(())
}

/// A summary that scanned the source slot before a move would publish the old
/// bound after it, so the move waits its turn.
#[sqlx::test(migrations = false)]
async fn a_move_gives_way_to_a_summary_of_its_slots(pool: PgPool) -> TestResult {
    let store = install(&pool, "parking_summary").await?;
    configure_routes(&pool, &store, true).await?;
    enqueue(&pool, &store, LANE, 0..5).await?;
    wrap_ring(&pool, &store).await?;
    for slot in [0, 1000] {
        sqlx::query("UPDATE parking_summary.route_slots SET covered = false WHERE slot = $1")
            .bind(slot)
            .execute(&pool)
            .await?;
        let mut summary = pool.begin().await?;
        sqlx::query("SELECT parking_summary.summarize_routes()")
            .execute(summary.as_mut())
            .await?;
        assert_eq!(
            park(&pool, &store, LANE, 0).await?,
            LaneParkOutcome::Blocked
        );
        summary.commit().await?;
    }
    assert_eq!(park_all(&pool, &store, LANE, 0).await?, 5);
    let ahead: Vec<i32> = sqlx::query_scalar(
        "SELECT DISTINCT ready_slot FROM parking_summary.route_ends
         WHERE queue = $1 AND next_lane_seq > (
             SELECT parking_summary.sequence_next_value(seq_name)
             FROM parking_summary.queue_claim_heads WHERE queue = $1)",
    )
    .bind(LANE)
    .fetch_all(&pool)
    .await?;
    assert_eq!(ahead, [1000], "only the parked slot is on the lane's route");
    assert_eq!(work_off(&pool, &store, LANE).await?, [0, 1, 2, 3, 4]);
    Ok(())
}

/// With both features on, a claim holds up neither the reclaim of a ring slot
/// (#721) nor that of a parked slot, even on a lane whose rows were parked.
#[sqlx::test(migrations = false)]
async fn an_open_claim_does_not_block_reclaim(pool: PgPool) -> TestResult {
    let store = install(&pool, "parking_locks").await?;
    configure_routes(&pool, &store, true).await?;
    enqueue(&pool, &store, LANE, 0..3_000).await?;
    wrap_ring(&pool, &store).await?;
    assert_eq!(park_all(&pool, &store, LANE, 0).await?, 3_000);
    // Cover every sealed slot, the parked ones included.
    let _ = store.prune_oldest(&pool, Duration::ZERO).await?;

    let segments_locked = |queue: &'static str| {
        let pool = pool.clone();
        async move {
            let mut tx = pool.begin().await?;
            let claimed: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM parking_locks.claim_ready_runtime($1, 10, 0, 0)",
            )
            .bind(queue)
            .fetch_one(tx.as_mut())
            .await?;
            let locked: Vec<String> = sqlx::query_scalar(
                "SELECT DISTINCT relation::regclass::text FROM pg_locks
                 WHERE pid = pg_backend_pid() AND locktype = 'relation'
                   AND relation::regclass::text ~ 'ready_segments_[0-9]+$' ORDER BY 1",
            )
            .fetch_all(tx.as_mut())
            .await?;
            TestResult::Ok((tx, claimed, locked))
        }
    };
    enqueue(&pool, &store, OTHER, 1..5).await?;
    let (busy, claimed, locked) = segments_locked(OTHER).await?;
    assert_eq!(claimed, 4);
    assert_eq!(locked, ["parking_locks.ready_segments_3"], "a busy lane");
    let (parked, claimed, locked) = segments_locked(LANE).await?;
    assert_eq!(claimed, 10);
    assert_eq!(
        locked,
        [
            "parking_locks.ready_segments_1000",
            "parking_locks.ready_segments_3"
        ],
        "a parked lane"
    );
    // Both claims are still open.
    assert_pruned(&pool, &store, 0).await?;
    parked.rollback().await?;

    // Swap the parked slots and empty the first one under a claim of the lane
    // that is still in the second.
    let mut left = 3_000;
    while left > 1_000 {
        let claimed = store
            .claim_runtime_batch(&pool, LANE, 200, Duration::from_secs(60))
            .await?;
        left -= claimed.len();
        store.complete_runtime_batch(&pool, &claimed).await?;
    }
    let compact = || store.compact_parked_slots(&pool, Duration::ZERO, Duration::from_secs(5));
    assert!(compact().await?.switched);
    assert_eq!(park_all(&pool, &store, LANE, 1000).await?, 1_000);
    let bounds: Vec<(i32, i64)> = sqlx::query_as(
        "SELECT ready_slot, count(*) FROM parking_locks.route_ends
         WHERE queue = $1 AND ready_slot >= 1000 GROUP BY 1 ORDER BY 1",
    )
    .bind(LANE)
    .fetch_all(&pool)
    .await?;
    assert_eq!(
        bounds,
        [(1000, 1), (1001, 1)],
        "one bound for each slot, not one for each segment"
    );
    let (parked, claimed, locked) = segments_locked(LANE).await?;
    assert_eq!(claimed, 10);
    assert_eq!(
        locked,
        [
            "parking_locks.ready_segments_1001",
            "parking_locks.ready_segments_3"
        ],
        "a parked lane after compaction"
    );
    let outcome = compact().await?.prune;
    assert!(
        matches!(outcome, Some(PruneOutcome::Pruned { slot: 1000, .. })),
        "{outcome:?}"
    );
    parked.rollback().await?;
    busy.rollback().await?;

    // The emptied slot's bounds go with the next refresh.
    enqueue(&pool, &store, OTHER, 5..6).await?;
    store.rotate(&pool).await?;
    assert_routes_find_every_segment(&pool, &store).await?;
    let stale: i64 =
        sqlx::query_scalar("SELECT count(*) FROM parking_locks.route_ends WHERE ready_slot = 1000")
            .fetch_one(&pool)
            .await?;
    assert_eq!(stale, 0);
    assert_eq!(
        work_off(&pool, &store, LANE).await?,
        (2_000..3_000).collect::<Vec<_>>()
    );
    Ok(())
}

/// A parked partition has the indexes, storage options and replica identity
/// of a ring partition.
#[sqlx::test(migrations = false)]
async fn a_parked_partition_matches_a_ring_partition(pool: PgPool) -> TestResult {
    let store = install(&pool, "parking_shape").await?;
    let shapes: Vec<(String, i32, String)> = sqlx::query_as(
        "SELECT parent.relname::text, substring(child.relname FROM '[0-9]+$')::int,
                concat_ws(' ', child.reloptions::text, child.relreplident::text,
                    (SELECT string_agg(regexp_replace(pg_get_indexdef(i.indexrelid),
                                '^.* USING ', i.indisprimary::text || ' '), '; '
                             ORDER BY regexp_replace(pg_get_indexdef(i.indexrelid),
                                '^.* USING ', i.indisprimary::text || ' '))
                     FROM pg_index i WHERE i.indrelid = child.oid),
                    (SELECT string_agg(a.attname || ' ' || a.atttypid::regtype || ' ' || a.attnotnull
                                || ' ' || COALESCE(pg_get_expr(d.adbin, d.adrelid), ''), ', ' ORDER BY a.attname)
                     FROM pg_attribute a LEFT JOIN pg_attrdef d ON (d.adrelid, d.adnum) = (a.attrelid, a.attnum)
                     WHERE a.attrelid = child.oid AND a.attnum > 0 AND NOT a.attisdropped))
         FROM pg_inherits JOIN pg_class child ON child.oid = inhrelid
         JOIN pg_class parent ON parent.oid = inhparent
         WHERE parent.relnamespace = $1::regnamespace AND parent.relkind = 'p'",
    )
    .bind(store.schema())
    .fetch_all(&pool)
    .await?;
    let mut parked = 0;
    for (table, slot, shape) in &shapes {
        if *slot < 1000 {
            continue;
        }
        parked += 1;
        let ring = shapes
            .iter()
            .find(|(other, slot, _)| other == table && *slot == 0)
            .ok_or("no ring partition")?;
        assert_eq!(shape, &ring.2, "{table}_{slot}");
    }
    // Two slots of each queue-ring table, and one of `leases`.
    assert_eq!(parked, 17);
    Ok(())
}

/// Claims, cancels, enqueues, rotation, prune, parking and compaction all run
/// at once. Every job either completes once or is cancelled, and nothing is
/// left behind.
#[sqlx::test(migrations = false)]
async fn parking_under_load_runs_every_job_once(pool: PgPool) -> TestResult {
    run_every_job_once_under_load(pool, false).await
}

/// The same with claims routed through the compact directory.
#[sqlx::test(migrations = false)]
async fn routed_parking_under_load_runs_every_job_once(pool: PgPool) -> TestResult {
    run_every_job_once_under_load(pool, true).await
}

async fn run_every_job_once_under_load(pool: PgPool, routed: bool) -> TestResult {
    let store = Arc::new(install(&pool, "parking_stress").await?);
    if routed {
        configure_routes(&pool, &store, true).await?;
    }
    let stop = Arc::new(AtomicBool::new(false));
    let lanes = ["s0", "s1", "s2"];
    let mut tasks = tokio::task::JoinSet::new();
    let mut producers = tokio::task::JoinSet::new();
    for (lane, queue) in lanes.into_iter().enumerate() {
        let (store, pool) = (store.clone(), pool.clone());
        producers.spawn(async move {
            let started = Instant::now();
            let mut next = 0;
            while started.elapsed() < Duration::from_secs(12) {
                let size = 1 + (next * 7 + lane as i64) % 60;
                enqueue(&pool, &store, queue, next..next + size).await?;
                next += size;
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            TestResult::Ok((queue, next))
        });
    }
    let completed = Arc::new(tokio::sync::Mutex::new(BTreeMap::<i64, usize>::new()));
    let delivered = Arc::new(tokio::sync::Mutex::new(BTreeSet::<(i64, i64)>::new()));
    for worker in 0..4_usize {
        let (store, pool, stop, completed, delivered) = (
            store.clone(),
            pool.clone(),
            stop.clone(),
            completed.clone(),
            delivered.clone(),
        );
        tasks.spawn(async move {
            let mut round = worker;
            let started = Instant::now();
            let mut held: Vec<(Instant, Vec<ClaimedRuntimeJob>)> = Vec::new();
            while !stop.load(Ordering::Relaxed) || !held.is_empty() {
                round += 1;
                let batch = 1 + (round * 13 % 40) as i64;
                // Each lane in turn is left alone for a second.
                if round % 3 == started.elapsed().as_secs() as usize % 4 {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                    continue;
                }
                let claimed = store
                    .claim_runtime_batch(&pool, lanes[round % 3], batch, Duration::from_secs(600))
                    .await?;
                {
                    let mut delivered = delivered.lock().await;
                    for job in &claimed {
                        let attempt = (job.job.id, job.job.run_lease);
                        assert!(delivered.insert(attempt), "{attempt:?} was claimed twice");
                    }
                }
                if claimed.is_empty() && held.is_empty() {
                    tokio::time::sleep(Duration::from_millis(3)).await;
                    continue;
                }
                // One batch in eight outlives several turns of the rings.
                if round % 8 == 0 && !claimed.is_empty() {
                    held.push((Instant::now(), claimed));
                    continue;
                }
                let mut claimed = claimed;
                while held
                    .first()
                    .is_some_and(|(since, _)| since.elapsed() > Duration::from_secs(2))
                {
                    claimed.extend(held.remove(0).1);
                }
                let done = store.complete_runtime_batch(&pool, &claimed).await?;
                let mut completed = completed.lock().await;
                for (job_id, _) in done {
                    *completed.entry(job_id).or_default() += 1;
                }
            }
            TestResult::Ok(0)
        });
    }
    let cancelled = Arc::new(tokio::sync::Mutex::new(BTreeSet::new()));
    {
        let (store, pool, stop, cancelled) =
            (store.clone(), pool.clone(), stop.clone(), cancelled.clone());
        tasks.spawn(async move {
            while !stop.load(Ordering::Relaxed) {
                let candidate: Option<i64> = sqlx::query_scalar(
                    "SELECT job_id FROM parking_stress.ready_entries
                     ORDER BY job_id DESC OFFSET floor(random() * 200)::int LIMIT 1",
                )
                .fetch_optional(&pool)
                .await?;
                if let Some(job_id) = candidate {
                    if store.cancel_job(&pool, job_id).await?.is_some() {
                        cancelled.lock().await.insert(job_id);
                    }
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            TestResult::Ok(0)
        });
    }
    {
        let (store, pool, stop) = (store.clone(), pool.clone(), stop.clone());
        tasks.spawn(async move {
            while !stop.load(Ordering::Relaxed) {
                store.rotate(&pool).await?;
                store.rotate_claims(&pool).await?;
                store.rotate_leases(&pool).await?;
                store.prune_oldest(&pool, Duration::ZERO).await?;
                store.prune_oldest_claims(&pool).await?;
                store.prune_oldest_leases(&pool).await?;
                tokio::time::sleep(Duration::from_millis(15)).await;
            }
            TestResult::Ok(0)
        });
    }
    if routed {
        let (store, pool, stop) = (store.clone(), pool.clone(), stop.clone());
        tasks.spawn(async move {
            while !stop.load(Ordering::Relaxed) {
                assert_routes_find_every_segment(&pool, &store).await?;
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            TestResult::Ok(0)
        });
    }
    let attempts_parked = Arc::new(AtomicUsize::new(0));
    {
        let (store, pool, stop) = (store.clone(), pool.clone(), stop.clone());
        let attempts_parked = attempts_parked.clone();
        tasks.spawn(async move {
            while !stop.load(Ordering::Relaxed) {
                if let AttemptParkOutcome::Parked { attempts, .. } = store
                    .park_attempts(&pool, Duration::from_millis(200))
                    .await?
                {
                    attempts_parked.fetch_add(attempts, Ordering::Relaxed);
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            TestResult::Ok(0)
        });
    }
    {
        let (store, pool, stop) = (store.clone(), pool.clone(), stop.clone());
        tasks.spawn(async move {
            let mut moved = 0;
            while !stop.load(Ordering::Relaxed) {
                // The read gives up behind a prune's locks; the next one retries.
                if let Ok(Some(pin)) = store.queue_ring_pin(&pool).await {
                    for lane in &pin.lanes {
                        if let LaneParkOutcome::Moved { rows, .. } = store
                            .park_lane(
                                &pool,
                                &lane.queue,
                                lane.priority,
                                lane.enqueue_shard,
                                pin.slot,
                            )
                            .await?
                        {
                            moved += rows;
                        }
                    }
                }
                moved += store
                    .compact_parked_slots(&pool, Duration::ZERO, Duration::from_millis(100))
                    .await?
                    .moved_rows;
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
            TestResult::Ok(moved)
        });
    }

    let mut enqueued = 0;
    while let Some(produced) = producers.join_next().await {
        enqueued += produced??.1;
    }
    let deadline = Instant::now() + Duration::from_secs(60);
    loop {
        let finished = completed.lock().await.len() + cancelled.lock().await.len();
        if finished as i64 >= enqueued || Instant::now() > deadline || tasks.is_empty() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    stop.store(true, Ordering::Relaxed);
    let mut moved = 0;
    while let Some(result) = tasks.join_next().await {
        moved += result??;
    }
    let completed = completed.lock().await;
    let cancelled = cancelled.lock().await;
    let attempts_parked = attempts_parked.load(Ordering::Relaxed);
    assert!(
        attempts_parked > 200,
        "the stress run must park attempts, parked {attempts_parked}"
    );
    assert!(
        moved > 1_000,
        "the stress run must park rows, moved {moved}"
    );
    assert!(
        completed.values().all(|times| *times == 1),
        "a job ran twice"
    );
    assert!(completed.keys().all(|id| !cancelled.contains(id)));
    assert_eq!(
        completed.len() + cancelled.len(),
        enqueued as usize,
        "jobs lost (moved {moved})"
    );
    let mut terminal = 0;
    for queue in lanes {
        let counts = store.queue_counts(&pool, queue).await?;
        assert_eq!((counts.available, counts.running), (0, 0), "{queue}");
        terminal += counts.terminal;
    }
    assert_eq!(terminal, enqueued, "terminal counts drifted");
    println!(
        "enqueued {enqueued}, moved {moved}, parked {attempts_parked} attempts, cancelled {}",
        cancelled.len()
    );
    Ok(())
}

/// Reads that probe one slot at a time find parked jobs too.
#[sqlx::test(migrations = false)]
async fn parked_jobs_are_listed_and_cancelled_by_key(pool: PgPool) -> TestResult {
    let store = install(&pool, "parking_reads").await?;
    let params = params_with(
        &Parked { n: 1 },
        InsertOpts {
            queue: LANE.into(),
            priority: PRIORITY,
            unique: Some(UniqueOpts {
                by_queue: true,
                ..Default::default()
            }),
            ..Default::default()
        },
    )?;
    store.enqueue_params_batch(&pool, &[params]).await?;
    wrap_ring(&pool, &store).await?;
    park_all(&pool, &store, LANE, 0).await?;

    let filter = ListJobsFilter {
        queue: Some(LANE.into()),
        state: Some(JobState::Available),
        ..Default::default()
    };
    let (filter, page) = filter.split();
    let jobs = admin::find_jobs(&pool, &filter, page).await?;
    assert_eq!(jobs.len(), 1);
    let cancelled = admin::cancel_by_unique_key(
        &pool,
        Parked::kind(),
        Some(LANE),
        Some(&serde_json::json!({ "n": 1 })),
        None,
    )
    .await?;
    assert_eq!(cancelled.map(|job| job.id), Some(jobs[0].id));
    Ok(())
}

/// Each way an attempt can end after it was parked: its rings turned while it
/// ran, so the slots its claim names hold other rows by then.
#[sqlx::test(migrations = false)]
async fn a_parked_attempt_ends_like_any_other(pool: PgPool) -> TestResult {
    let store = install(&pool, "parking_attempts").await?;
    enqueue(&pool, &store, LANE, 0..7).await?;
    let claimed = store
        .claim_runtime_batch(&pool, LANE, 7, Duration::from_secs(600))
        .await?;
    let [completes, retries, cancels, fails, waits, dies, spare] = &claimed[..] else {
        panic!("claimed {}", claimed.len());
    };
    // One attempt already waits on a callback, and so has a lease.
    let callback = store
        .register_callback(
            &pool,
            waits.job.id,
            waits.job.run_lease,
            Duration::from_secs(600),
        )
        .await?;
    assert!(
        store
            .enter_callback_wait(&pool, waits.job.id, waits.job.run_lease, callback)
            .await?
    );
    assert_eq!(
        store.park_attempts(&pool, Duration::from_secs(60)).await?,
        AttemptParkOutcome::Nothing,
        "a young attempt stays in the ring"
    );
    wrap_ring(&pool, &store).await?;
    for _ in 0..2 {
        store.rotate_claims(&pool).await?;
        store.rotate_leases(&pool).await?;
    }
    assert!(matches!(
        store.prune_oldest(&pool, Duration::ZERO).await?,
        PruneOutcome::SkippedActive { .. }
    ));
    assert!(matches!(
        store.prune_oldest_claims(&pool).await?,
        PruneOutcome::SkippedActive { .. }
    ));

    assert_eq!(
        store.park_attempts(&pool, Duration::ZERO).await?,
        AttemptParkOutcome::Parked {
            attempts: 7,
            more: false
        }
    );
    assert_eq!(
        store.park_attempts(&pool, Duration::ZERO).await?,
        AttemptParkOutcome::Nothing
    );
    assert_pruned(&pool, &store, 0).await?;
    assert!(matches!(
        store.prune_oldest_claims(&pool).await?,
        PruneOutcome::Pruned { .. }
    ));
    assert!(matches!(
        store.prune_oldest_leases(&pool).await?,
        PruneOutcome::Pruned { .. } | PruneOutcome::Noop
    ));
    // The parked slot is not emptied under a running attempt.
    let outcome = store
        .compact_parked_slots(&pool, Duration::ZERO, Duration::from_secs(5))
        .await?;
    assert_eq!(outcome.prune, None);
    let counts = store.queue_counts(&pool, LANE).await?;
    assert_eq!((counts.available, counts.running), (0, 6));
    let by_state: Vec<(String, i64)> = sqlx::query_as(
        "SELECT state::text, count(*) FROM awa.jobs WHERE queue = $1 GROUP BY 1 ORDER BY 1",
    )
    .bind(LANE)
    .fetch_all(&pool)
    .await?;
    assert_eq!(
        by_state,
        [("running".into(), 6), ("waiting_external".into(), 1)]
    );
    let waiting = store.load_job(&pool, waits.job.id).await?.ok_or("no job")?;
    assert_eq!(waiting.state, JobState::WaitingExternal);
    let running = store
        .load_job(&pool, retries.job.id)
        .await?
        .ok_or("no job")?;
    assert_eq!(running.state, JobState::Running);
    assert_eq!(running.args, retries.job.args);
    store.rotate(&pool).await?;
    enqueue(&pool, &store, OTHER, 10..12).await?;

    // Every heartbeat path keeps the attempts it names alive.
    sqlx::raw_sql(
        "UPDATE parking_attempts.leases SET heartbeat_at = now() - interval '1 hour';
         UPDATE parking_attempts.attempt_state SET heartbeat_at = now() - interval '1 hour'",
    )
    .execute(&pool)
    .await?;
    let refs: Vec<_> = [completes, retries]
        .iter()
        .map(|job| {
            ClaimHeartbeatRef::from_claim(job.job.id, job.job.run_lease, &job.claim)
                .expect("a compact claim")
        })
        .collect();
    assert_eq!(store.heartbeat_claims_batch(&pool, &refs).await?, 2);
    assert_eq!(
        store
            .heartbeat_batch(
                &pool,
                &[
                    (cancels.job.id, cancels.job.run_lease),
                    (spare.job.id, spare.job.run_lease)
                ]
            )
            .await?,
        2
    );
    let progress = serde_json::json!({ "percent": 40 });
    assert_eq!(
        store
            .heartbeat_progress_batch(
                &pool,
                &[(fails.job.id, fails.job.run_lease, progress.clone())]
            )
            .await?,
        1
    );
    let rescued = store
        .rescue_stale_heartbeats(&pool, Duration::from_secs(60))
        .await?;
    assert_eq!(
        rescued.iter().map(|job| job.id).collect::<Vec<_>>(),
        [dies.job.id]
    );
    assert_eq!(rescued[0].args, dies.job.args);
    assert_eq!(rescued[0].state, JobState::Retryable);

    assert_eq!(
        store
            .complete_runtime_batch(&pool, std::slice::from_ref(completes))
            .await?,
        [(completes.job.id, completes.job.run_lease)]
    );
    let retried = store
        .retry_after_with_claim(
            &pool,
            retries.job.id,
            retries.job.run_lease,
            Duration::from_secs(3600),
            None,
            Some(&retries.claim),
        )
        .await?
        .ok_or("the parked attempt was not found")?;
    assert_eq!(retried.state, JobState::Retryable);
    assert_eq!(retried.args, retries.job.args);
    let cancelled = store
        .cancel_job(&pool, cancels.job.id)
        .await?
        .ok_or("the parked attempt was not found")?;
    assert_eq!(cancelled.state, JobState::Cancelled);
    let mut tx = pool.begin().await?;
    let failed = store
        .fail_terminal_in_tx_with_claim(
            &mut tx,
            fails.job.id,
            fails.job.run_lease,
            "gave up",
            Some(progress.clone()),
            Some(&fails.claim),
        )
        .await?
        .ok_or("the parked attempt was not found")?;
    tx.commit().await?;
    assert_eq!(failed.state, JobState::Failed);
    let resumed = store
        .complete_external(&pool, callback, None, None, false)
        .await?;
    assert_eq!(resumed.state, JobState::Completed);
    assert_eq!(resumed.args, waits.job.args);

    // A second heartbeat for an attempt that has ended writes nothing.
    assert_eq!(store.heartbeat_claims_batch(&pool, &refs).await?, 0);
    let counts = store.queue_counts(&pool, LANE).await?;
    assert_eq!((counts.available, counts.running), (0, 1));
    for (job, state) in [
        (completes, JobState::Completed),
        (cancels, JobState::Cancelled),
        (fails, JobState::Failed),
        (waits, JobState::Completed),
    ] {
        let row = store.load_job(&pool, job.job.id).await?.ok_or("no job")?;
        assert_eq!(row.state, state);
        assert_eq!(row.args, job.job.args);
    }

    // The last attempt follows its slot when the parked slots swap.
    sqlx::query("UPDATE parking_attempts.ring_parking_state SET active_slot = 1001")
        .execute(&pool)
        .await?;
    let outcome = store
        .compact_parked_slots(&pool, Duration::ZERO, Duration::from_secs(5))
        .await?;
    assert_eq!(outcome.moved_attempts, 1);
    assert!(
        matches!(outcome.prune, Some(PruneOutcome::Pruned { slot: 1000, .. })),
        "{outcome:?}"
    );
    assert_eq!(
        store
            .complete_runtime_batch(&pool, std::slice::from_ref(spare))
            .await?
            .len(),
        1
    );
    let outcome = store
        .compact_parked_slots(&pool, Duration::ZERO, Duration::from_secs(5))
        .await?;
    assert!(
        matches!(outcome.prune, Some(PruneOutcome::Pruned { slot: 1001, .. })),
        "{outcome:?}"
    );
    let leftovers: i64 = sqlx::query_scalar(
        "SELECT (SELECT count(*) FROM parking_attempts.leases)
              + (SELECT count(*) FROM parking_attempts.attempt_state)",
    )
    .fetch_one(&pool)
    .await?;
    assert_eq!(leftovers, 0);
    Ok(())
}

/// A claim commits before the lane's cursor follows it, and a worker that dies
/// in between leaves the cursor behind. The evidence that the row was claimed
/// stays in the slot the attempt leaves. Moved ahead of the cursor, the
/// attempt would stop its lane, or run again once that slot is emptied.
#[sqlx::test(migrations = false)]
async fn an_attempt_waits_for_the_cursor_to_pass_it(pool: PgPool) -> TestResult {
    for (schema, jobs) in [("parking_lag_rest", 5), ("parking_lag_empty", 2)] {
        let store = install(&pool, schema).await?;
        enqueue(&pool, &store, LANE, 0..jobs).await?;
        let claim = || async {
            TestResult::Ok(
                sqlx::query_scalar::<_, i64>(audited_sql(format!(
                    "SELECT job_id FROM {schema}.claim_ready_runtime($1, 2, 0::float8, 0::float8)"
                )))
                .bind(LANE)
                .fetch_all(&pool)
                .await?,
            )
        };
        let first = claim().await?;
        assert_eq!(first.len(), 2);
        let refused = store.park_attempts(&pool, Duration::ZERO).await?;
        // The refused call moved the cursor, so the next one parks them.
        let parked = store.park_attempts(&pool, Duration::ZERO).await?;
        // A lease that was only ever parked leaves the lease ring nothing to
        // reclaim.
        assert!(matches!(
            store.rotate_leases(&pool).await?,
            RotateOutcome::SkippedIdle { .. }
        ));
        for _ in 1..SLOTS {
            store.rotate(&pool).await?;
        }
        store.prune_oldest(&pool, Duration::ZERO).await?;
        let second = claim().await?;
        assert!(
            second.iter().all(|job| !first.contains(job)),
            "{schema}: claimed {first:?}, then {second:?}"
        );
        assert_eq!(second.len() as i64, (jobs - 2).min(2), "{schema}");
        assert_eq!(refused, AttemptParkOutcome::Blocked);
        assert_eq!(
            parked,
            AttemptParkOutcome::Parked {
                attempts: 2,
                more: false
            }
        );
    }
    Ok(())
}

/// The body a priority change leaves behind can sit at the same position of
/// its lane as the attempt's own, and an aged claim records another priority
/// than its lane's. Neither keeps the attempt in the ring.
#[sqlx::test(migrations = false)]
async fn a_reprioritised_and_an_aged_attempt_are_parked(pool: PgPool) -> TestResult {
    let store = install(&pool, "parking_priority").await?;
    enqueue(&pool, &store, LANE, 0..1).await?;
    enqueue(&pool, &store, OTHER, 0..1).await?;
    let job = job_ids(&pool, &store, LANE).await?[0];
    assert!(store.set_priority(&pool, job, 1).await?);
    let positions: Vec<(i16, i64)> = sqlx::query_as(
        "SELECT priority, lane_seq FROM parking_priority.ready_entries
         WHERE job_id = $1 ORDER BY priority",
    )
    .bind(job)
    .fetch_all(&pool)
    .await?;
    assert_eq!(positions, [(1, positions[0].1), (2, positions[0].1)]);
    let moved = store
        .claim_runtime_batch(&pool, LANE, 1, Duration::from_secs(600))
        .await?;
    sqlx::query(
        "UPDATE parking_priority.ready_entries SET run_at = now() - interval '1 hour'
         WHERE queue = $1",
    )
    .bind(OTHER)
    .execute(&pool)
    .await?;
    let aged = store
        .claim_runtime_batch_with_aging(
            &pool,
            OTHER,
            1,
            Duration::from_secs(600),
            Duration::from_secs(1),
        )
        .await?;
    assert_eq!((moved.len(), aged.len()), (1, 1));
    assert_eq!((moved[0].job.priority, aged[0].job.priority), (1, 1));
    assert_eq!(
        store.park_attempts(&pool, Duration::ZERO).await?,
        AttemptParkOutcome::Parked {
            attempts: 2,
            more: false
        }
    );
    let bodies: Vec<(i16, bool)> = sqlx::query_as(
        "SELECT priority, ready_slot >= 1000 FROM parking_priority.ready_entries
         ORDER BY queue DESC, priority",
    )
    .fetch_all(&pool)
    .await?;
    assert_eq!(bodies, [(1, true), (2, false), (2, true)]);
    for claimed in [&moved, &aged] {
        assert_eq!(store.complete_runtime_batch(&pool, claimed).await?.len(), 1);
    }
    Ok(())
}

/// An aged claim's lease holds the priority it was claimed at, not its lane's.
/// It completes all the same, with parking on or off.
#[sqlx::test(migrations = false)]
async fn an_aged_attempt_with_a_lease_completes(pool: PgPool) -> TestResult {
    for (schema, receipts) in [("aged_leases", false), ("aged_receipts", true)] {
        let store = prepare(&pool, schema, receipts).await?;
        enqueue(&pool, &store, LANE, 0..1).await?;
        sqlx::query(audited_sql(format!(
            "UPDATE {schema}.ready_entries SET run_at = now() - interval '1 hour'"
        )))
        .execute(&pool)
        .await?;
        let aged = store
            .claim_runtime_batch_with_aging(
                &pool,
                LANE,
                1,
                Duration::from_secs(600),
                Duration::from_secs(1),
            )
            .await?;
        store
            .register_callback(
                &pool,
                aged[0].job.id,
                aged[0].job.run_lease,
                Duration::from_secs(600),
            )
            .await?;
        assert_eq!(
            store.complete_runtime_batch(&pool, &aged).await?.len(),
            1,
            "{schema}"
        );
    }
    Ok(())
}

/// A job claimed from the parked slots has its ready row where parking would
/// put it. Its claim must still be closed, or the claim ring waits for it.
#[sqlx::test(migrations = false)]
async fn a_long_attempt_claimed_from_a_parked_slot_is_parked(pool: PgPool) -> TestResult {
    let store = install(&pool, "parking_again").await?;
    enqueue(&pool, &store, LANE, 0..3).await?;
    wrap_ring(&pool, &store).await?;
    assert_eq!(park_all(&pool, &store, LANE, 0).await?, 3);
    let claimed = store
        .claim_runtime_batch(&pool, LANE, 3, Duration::from_secs(600))
        .await?;
    assert_eq!(claimed.len(), 3);
    assert_eq!(
        store.park_attempts(&pool, Duration::ZERO).await?,
        AttemptParkOutcome::Parked {
            attempts: 3,
            more: false
        }
    );
    assert_eq!(
        store.park_attempts(&pool, Duration::ZERO).await?,
        AttemptParkOutcome::Nothing
    );
    store.rotate_claims(&pool).await?;
    let pruned = store.prune_oldest_claims(&pool).await?;
    assert!(
        matches!(pruned, PruneOutcome::Pruned { slot: 0, .. }),
        "{pruned:?}"
    );
    assert_eq!(
        store.complete_runtime_batch(&pool, &claimed).await?.len(),
        claimed.len()
    );
    Ok(())
}

/// Each claim slot is searched by itself, and the leases after them.
#[sqlx::test(migrations = false)]
async fn the_oldest_attempts_are_found_first_across_claim_slots(pool: PgPool) -> TestResult {
    let store = install(&pool, "parking_oldest").await?;
    enqueue(&pool, &store, LANE, 0..6).await?;
    let mut started = Vec::new();
    for round in 0..3 {
        let claimed = store
            .claim_runtime_batch(&pool, LANE, 2, Duration::from_secs(600))
            .await?;
        assert_eq!(claimed.len(), 2);
        started.extend(claimed.iter().map(|job| (job.job.id, job.job.run_lease)));
        if round < 2 {
            store.rotate_claims(&pool).await?;
        }
    }
    for (job_id, run_lease) in [started[0], started[3]] {
        store
            .register_callback(&pool, job_id, run_lease, Duration::from_secs(600))
            .await?;
    }
    for limit in [1, 3, 5, 6, 100] {
        let found = store
            .long_attempts_in_rings(&pool, Duration::ZERO, limit)
            .await?;
        assert_eq!(found, started[..limit.min(6)]);
    }
    Ok(())
}

/// The search runs while a ring is full, so it must not wait for, or hold, a
/// queue slot that none of its attempts came from.
#[sqlx::test(migrations = false)]
async fn looking_for_long_attempts_leaves_other_queue_slots_alone(pool: PgPool) -> TestResult {
    let store = install(&pool, "parking_search_locks").await?;
    enqueue(&pool, &store, LANE, 0..4).await?;
    let claimed = store
        .claim_runtime_batch(&pool, LANE, 4, Duration::from_secs(600))
        .await?;
    assert_eq!(claimed.len(), 4);
    let home = slots_holding(&pool, &store, LANE).await?;
    assert_eq!(home.len(), 1);

    let mut truncating = pool.begin().await?;
    for slot in 0..store.queue_slot_count() as i32 {
        if slot != home[0] {
            for table in ["ready_entries", "done_entries"] {
                sqlx::query(audited_sql(format!(
                    "LOCK TABLE parking_search_locks.{table}_{slot} IN ACCESS EXCLUSIVE MODE"
                )))
                .execute(&mut *truncating)
                .await?;
            }
        }
    }
    let found = tokio::time::timeout(
        Duration::from_secs(20),
        store.long_attempts_in_rings(&pool, Duration::ZERO, 100),
    )
    .await
    .expect("the search reads only the slot its attempts came from")?;
    assert_eq!(found.len(), 4);
    truncating.rollback().await?;
    Ok(())
}

/// A terminal row can precede its claim's closure. Such claims are the oldest
/// ones, and however many there are, the search goes on to the running ones.
#[sqlx::test(migrations = false)]
async fn finished_claims_do_not_hide_running_ones_from_the_search(pool: PgPool) -> TestResult {
    let store = install(&pool, "parking_search_done").await?;
    enqueue(&pool, &store, LANE, 0..6).await?;
    let mut claimed = Vec::new();
    for _ in 0..3 {
        claimed.extend(
            store
                .claim_runtime_batch(&pool, LANE, 2, Duration::from_secs(600))
                .await?,
        );
    }
    assert_eq!(claimed.len(), 6);
    store.complete_runtime_batch(&pool, &claimed[..4]).await?;
    for table in ["lease_claim_closures", "lease_claim_closure_batches"] {
        sqlx::query(audited_sql(format!(
            "DELETE FROM parking_search_done.{table}"
        )))
        .execute(&pool)
        .await?;
    }
    let running: Vec<_> = claimed[4..]
        .iter()
        .map(|job| (job.job.id, job.job.run_lease))
        .collect();
    for limit in [1, 2, 3, 100] {
        let found = store
            .long_attempts_in_rings(&pool, Duration::ZERO, limit)
            .await?;
        assert_eq!(found, running[..limit.min(2)], "limit {limit}");
    }
    Ok(())
}

/// The database of `pool` over one connection. It keeps the plans of its
/// prepared statements, and [`parked_leases_read`] sees all that it read.
async fn single_connection(pool: &PgPool) -> TestResult<PgPool> {
    Ok(PgPoolOptions::new()
        .max_connections(1)
        .connect_with(pool.connect_options().as_ref().clone())
        .await?)
}

/// Rows that the one connection of `pool` has read from the parked lease
/// partition.
async fn parked_leases_read(pool: &PgPool, schema: &str) -> TestResult<i64> {
    assert_eq!(pool.options().get_max_connections(), 1);
    // The flush happens when the statement ends.
    sqlx::query("SELECT pg_stat_force_next_flush()")
        .execute(pool)
        .await?;
    Ok(sqlx::query_scalar(
        "SELECT seq_tup_read + idx_tup_fetch FROM pg_stat_all_tables \
         WHERE schemaname = $1 AND relname = 'leases_1000'",
    )
    .bind(schema)
    .fetch_one(pool)
    .await?)
}

/// Moves fill the parked partition faster than statistics are gathered on it,
/// and the last ones may date from when it was nearly empty. Whatever plan that
/// gives a heartbeat, it must read the partition no more than once: comparing
/// every attempt it names with every parked lease takes seconds once there are
/// thousands. Nor may it keep the plan of its first heartbeats, made while few
/// leases were parked.
#[sqlx::test(migrations = false)]
async fn a_heartbeat_reads_the_parked_leases_at_most_once(pool: PgPool) -> TestResult {
    const PARKED: usize = 1_000;
    const NAMED: usize = 20;
    let store = install(&pool, "parking_heartbeat").await?;
    let pool = single_connection(&pool).await?;
    enqueue(&pool, &store, LANE, 0..PARKED as i64).await?;
    let mut claimed = Vec::new();
    while claimed.len() < PARKED {
        let batch = store
            .claim_runtime_batch(&pool, LANE, 200, Duration::from_secs(600))
            .await?;
        assert!(!batch.is_empty());
        claimed.extend(batch);
    }
    let found = store
        .long_attempts_in_rings(&pool, Duration::ZERO, PARKED)
        .await?;
    let refs: Vec<_> = claimed[..NAMED]
        .iter()
        .map(|job| {
            ClaimHeartbeatRef::from_claim(job.job.id, job.job.run_lease, &job.claim)
                .expect("a compact claim")
        })
        .collect();
    let named: Vec<_> = refs.iter().map(|claim| claim.job_id).collect();
    let first = found.iter().position(|found| named.contains(&found.0));
    let mut rest = found;
    let first = rest.remove(first.expect("a named attempt"));
    store.park_attempts_found(&pool, &[first]).await?;
    // PostgreSQL settles on one plan for a prepared statement after five uses.
    for _ in 0..10 {
        assert_eq!(store.heartbeat_claims_batch(&pool, &refs).await?, NAMED);
    }
    // Statistics from when nearly every parked attempt had ended.
    sqlx::raw_sql(
        "INSERT INTO parking_heartbeat.leases \
             (lease_slot, lease_generation, ready_slot, ready_generation, job_id, queue, \
              priority, lane_seq) \
         SELECT 1000, 0, 1000, 0, -ended, 'ended', 2, ended \
         FROM generate_series(1, 4000) AS ended; \
         DELETE FROM parking_heartbeat.leases WHERE queue = 'ended';",
    )
    .execute(&pool)
    .await?;
    sqlx::query("VACUUM (ANALYZE, TRUNCATE off) parking_heartbeat.leases_1000")
        .execute(&pool)
        .await?;
    for batch in rest.chunks(PARK_ATTEMPT_BATCH) {
        store.park_attempts_found(&pool, batch).await?;
    }

    let parked: i64 = sqlx::query_scalar("SELECT count(*) FROM parking_heartbeat.leases_1000")
        .fetch_one(&pool)
        .await?;
    assert_eq!(parked as usize, PARKED);
    let before = parked_leases_read(&pool, "parking_heartbeat").await?;
    assert_eq!(store.heartbeat_claims_batch(&pool, &refs).await?, NAMED);
    let read = parked_leases_read(&pool, "parking_heartbeat").await? - before;
    assert!(
        (1..=PARKED as i64).contains(&read),
        "{NAMED} heartbeats read {read} of {PARKED} parked leases"
    );

    // A batch that names an attempt which has been replaced leaves the lease of
    // the job's running attempt alone, even if another job is named with the
    // same run lease. A lock taken on a row shows in its xmax.
    let [running, other] = [&claimed[NAMED].job, &claimed[NAMED + 1].job];
    assert_eq!(running.run_lease, other.run_lease);
    let batch = [
        (running.id, running.run_lease - 1),
        (other.id, other.run_lease),
    ];
    assert_eq!(store.heartbeat_batch(&pool, &batch).await?, 1);
    let locked: Vec<i64> = sqlx::query_scalar(
        "SELECT job_id FROM parking_heartbeat.leases_1000 \
         WHERE job_id = ANY($1) AND xmax <> 0",
    )
    .bind([running.id, other.id])
    .fetch_all(&pool)
    .await?;
    assert_eq!(locked, [other.id]);
    Ok(())
}

/// Under load some transaction nearly always has a lock on `leases`. Only an
/// attempt that has a lease needs the table to itself, and the ones that wait
/// for it do not hold up the ones behind them.
#[sqlx::test(migrations = false)]
async fn attempts_without_a_lease_are_parked_while_leases_is_in_use(pool: PgPool) -> TestResult {
    const LEASED: usize = 250;
    let store = install(&pool, "parking_busy").await?;
    enqueue(&pool, &store, LANE, 0..LEASED as i64 + 50).await?;
    let mut claimed = Vec::new();
    while claimed.len() < LEASED + 50 {
        let batch = store
            .claim_runtime_batch(&pool, LANE, 100, Duration::from_secs(600))
            .await?;
        assert!(!batch.is_empty());
        claimed.extend(batch);
    }
    claimed.sort_by_key(|entry| (entry.job.attempted_at, entry.job.id));
    for entry in &claimed[..LEASED] {
        store
            .register_callback(
                &pool,
                entry.job.id,
                entry.job.run_lease,
                Duration::from_secs(600),
            )
            .await?;
    }
    let park = || async {
        let found = store
            .long_attempts_in_rings(&pool, Duration::ZERO, 1_000)
            .await?;
        let mut outcomes = Vec::new();
        for batch in found.chunks(PARK_ATTEMPT_BATCH) {
            outcomes.push(store.park_attempts_found(&pool, batch).await?);
        }
        TestResult::Ok(outcomes)
    };
    let parked = |attempts, more| AttemptParkOutcome::Parked { attempts, more };

    let mut writer = pool.begin().await?;
    sqlx::query("LOCK TABLE parking_busy.leases IN ROW EXCLUSIVE MODE")
        .execute(&mut *writer)
        .await?;
    assert_eq!(
        park().await?,
        [AttemptParkOutcome::Blocked, parked(50, true)]
    );
    assert_eq!(park().await?, [AttemptParkOutcome::Blocked; 2]);
    writer.commit().await?;
    assert_eq!(park().await?, [parked(200, true), parked(50, false)]);
    assert_eq!(park().await?, []);
    assert_eq!(
        store.complete_runtime_batch(&pool, &claimed).await?.len(),
        claimed.len()
    );
    Ok(())
}

/// A binary that cannot find a moved attempt may join after parking was
/// enabled. While one is live, attempts stay where it can find them.
#[sqlx::test(migrations = false)]
async fn attempts_stay_put_while_an_older_runtime_is_live(pool: PgPool) -> TestResult {
    let store = install(&pool, "parking_fleet").await?;
    enqueue(&pool, &store, LANE, 0..1).await?;
    store
        .claim_runtime_batch(&pool, LANE, 1, Duration::from_secs(600))
        .await?;
    let register = |version: &'static str| {
        sqlx::query(
            "INSERT INTO awa.runtime_instances (
                 instance_id, pid, version, binary_version, started_at, last_seen_at,
                 snapshot_interval_ms, healthy, postgres_connected, poll_loop_alive,
                 heartbeat_alive, maintenance_alive, shutting_down, leader)
             VALUES (gen_random_uuid(), 1, $1, $1, now(), now(), 10000,
                     true, true, true, true, true, false, false)",
        )
        .bind(version)
        .execute(&pool)
    };
    register(env!("CARGO_PKG_VERSION")).await?;
    register("0.6.20").await?;
    assert_eq!(
        store.park_attempts(&pool, Duration::ZERO).await?,
        AttemptParkOutcome::Blocked
    );
    sqlx::query("DELETE FROM awa.runtime_instances WHERE binary_version = '0.6.20'")
        .execute(&pool)
        .await?;
    assert!(matches!(
        store.park_attempts(&pool, Duration::ZERO).await?,
        AttemptParkOutcome::Parked { attempts: 1, .. }
    ));
    Ok(())
}

/// A move that starts while parking is being turned off gives up, so that none
/// commits after the change has.
#[sqlx::test(migrations = false)]
async fn no_move_overlaps_turning_parking_off(pool: PgPool) -> TestResult {
    let store = install(&pool, "parking_off").await?;
    enqueue(&pool, &store, LANE, 0..2).await?;
    store
        .claim_runtime_batch(&pool, LANE, 1, Duration::from_secs(600))
        .await?;
    wrap_ring(&pool, &store).await?;
    let mut off = pool.begin().await?;
    sqlx::query("SELECT awa.configure_ring_parking('parking_off', false)")
        .execute(&mut *off)
        .await?;
    assert_eq!(
        store.park_attempts(&pool, Duration::ZERO).await?,
        AttemptParkOutcome::Blocked
    );
    assert_eq!(
        park(&pool, &store, LANE, 0).await?,
        LaneParkOutcome::Blocked
    );
    off.commit().await?;
    assert_eq!(
        store.park_attempts(&pool, Duration::ZERO).await?,
        AttemptParkOutcome::Nothing
    );
    assert_eq!(
        park(&pool, &store, LANE, 0).await?,
        LaneParkOutcome::Nothing
    );
    Ok(())
}

/// The partitions a schema gets later are readable by those who can read the
/// ones it had, whatever the owner's default privileges say.
#[sqlx::test(migrations = false)]
async fn parked_partitions_do_not_widen_access(pool: PgPool) -> TestResult {
    let store = prepare(&pool, "parking_grants", true).await?;
    let role = format!("parking_reader_{}", std::process::id());
    sqlx::raw_sql(audited_sql(format!(
        "CREATE ROLE {role};
         ALTER DEFAULT PRIVILEGES IN SCHEMA parking_grants GRANT SELECT ON TABLES TO {role}"
    )))
    .execute(&pool)
    .await?;
    let enabled = store.configure_ring_parking(&pool, true).await;
    let readable: Result<Vec<String>, _> = sqlx::query_scalar(
        "SELECT oid::regclass::text FROM pg_class
         WHERE relnamespace = 'parking_grants'::regnamespace AND relkind IN ('r', 'p')
           AND has_table_privilege($1, oid, 'SELECT')",
    )
    .bind(&role)
    .fetch_all(&pool)
    .await;
    sqlx::raw_sql(audited_sql(format!(
        "DROP OWNED BY {role}; DROP ROLE {role}"
    )))
    .execute(&pool)
    .await?;
    enabled?;
    assert_eq!(readable?, Vec::<String>::new());
    Ok(())
}

/// A moved job keeps its unique key, whichever slot prune removes, and gives
/// it up when the slot it finished in is emptied.
#[sqlx::test(migrations = false)]
async fn a_unique_key_follows_its_job_through_the_parked_slots(pool: PgPool) -> TestResult {
    let store = install(&pool, "parking_unique").await?;
    let unique = |n: i64| {
        params_with(
            &Parked { n },
            InsertOpts {
                queue: LANE.into(),
                priority: PRIORITY,
                tags: vec![format!("n{n}")],
                unique: Some(UniqueOpts {
                    by_queue: true,
                    states: 0xFF,
                    ..Default::default()
                }),
                ..Default::default()
            },
        )
    };
    let params = (0..4).map(unique).collect::<Result<Vec<_>, _>>()?;
    store.enqueue_params_batch(&pool, &params).await?;
    let claims = || async {
        // The sweep must not take a moved job for a missing one.
        let swept = release_stale_unique_claims(&pool, None, 100, false).await?;
        assert_eq!(swept.orphaned, 0);
        let held: i64 = sqlx::query_scalar("SELECT count(*) FROM awa.job_unique_claims")
            .fetch_one(&pool)
            .await?;
        TestResult::Ok(held)
    };

    // One attempt runs, one job is cancelled where it was enqueued, and the
    // other two wait.
    let running = store
        .claim_runtime_batch(&pool, LANE, 1, Duration::from_secs(600))
        .await?;
    let ids = job_ids(&pool, &store, LANE).await?;
    store.cancel_job(&pool, ids[3]).await?.ok_or("no job")?;
    wrap_ring(&pool, &store).await?;
    park_all(&pool, &store, LANE, 0).await?;
    assert!(matches!(
        store.park_attempts(&pool, Duration::ZERO).await?,
        AttemptParkOutcome::Parked { attempts: 1, .. }
    ));
    assert_eq!(claims().await?, 4);
    assert_pruned(&pool, &store, 0).await?;
    assert_eq!(claims().await?, 3, "only the cancelled job is gone");
    for n in 0..3 {
        assert!(
            store
                .enqueue_params_batch(&pool, &[unique(n)?])
                .await
                .is_err(),
            "job {n} still holds its key"
        );
    }

    store.complete_runtime_batch(&pool, &running).await?;
    assert_eq!(work_off(&pool, &store, LANE).await?, [1, 2]);
    assert_eq!(claims().await?, 3, "finished jobs hold their keys");
    let outcome = store
        .compact_parked_slots(&pool, Duration::ZERO, Duration::from_secs(5))
        .await?;
    assert!(
        matches!(outcome.prune, Some(PruneOutcome::Pruned { .. })),
        "{outcome:?}"
    );
    assert_eq!(claims().await?, 0);
    Ok(())
}

/// Nearly every completion checks that its job has no lease, and nearly none
/// has one. The check must not read the parked leases, even with a plan kept
/// from when there were none and reading them cost nothing. Completing parked
/// attempts must read them no more than once.
#[sqlx::test(migrations = false)]
async fn a_completion_does_not_read_every_parked_lease_for_each_job(pool: PgPool) -> TestResult {
    const PARKED: usize = 1_000;
    const BATCH: usize = 100;
    let store = install(&pool, "parking_completion").await?;
    let pool = single_connection(&pool).await?;
    // Tagged jobs are completed by another statement than untagged ones.
    let mut lanes = Vec::new();
    for (queue, tags) in [("untagged", vec![]), ("tagged", vec!["tag".to_owned()])] {
        let params = (0..3 * BATCH as i64)
            .map(|n| {
                params_with(
                    &Parked { n },
                    InsertOpts {
                        queue: queue.into(),
                        priority: PRIORITY,
                        tags: tags.clone(),
                        ..Default::default()
                    },
                )
            })
            .collect::<Result<Vec<_>, _>>()?;
        store.enqueue_params_batch(&pool, &params).await?;
        let mut claimed = Vec::new();
        while claimed.len() < params.len() {
            let batch = store
                .claim_runtime_batch(&pool, queue, 200, Duration::ZERO)
                .await?;
            assert!(!batch.is_empty());
            claimed.extend(batch);
        }
        lanes.push(claimed);
    }
    let other_leases = |slots: &str, count: usize| {
        audited_sql(format!(
            "INSERT INTO parking_completion.leases \
                 (lease_slot, lease_generation, ready_slot, ready_generation, job_id, queue, \
                  priority, lane_seq) \
             SELECT slot, 0, 1000, 0, -n, 'other', 2, n \
             FROM unnest('{slots}'::int[]) AS slot, generate_series(1, {count}) AS n"
        ))
    };
    // Statistics that make an index worth using in the ring, and reading the
    // empty parked partition free.
    sqlx::query(other_leases("{0,1}", 2_000))
        .execute(&pool)
        .await?;
    sqlx::query("VACUUM (ANALYZE) parking_completion.leases")
        .execute(&pool)
        .await?;
    // PostgreSQL settles on one plan for a prepared statement after five uses.
    // A batch that is done is looked for among the claims, and then among the
    // leases.
    for claimed in &lanes {
        let done = store
            .complete_runtime_batch(&pool, &claimed[2 * BATCH..])
            .await?;
        assert_eq!(done.len(), BATCH);
        for _ in 0..10 {
            let done = store
                .complete_runtime_batch(&pool, &claimed[2 * BATCH..])
                .await?;
            assert!(done.is_empty());
        }
    }
    sqlx::query(other_leases("{1000}", PARKED))
        .execute(&pool)
        .await?;

    for claimed in &lanes {
        let (running, parked) = claimed[..2 * BATCH].split_at(BATCH);
        let before = parked_leases_read(&pool, "parking_completion").await?;
        let done = store.complete_runtime_batch(&pool, running).await?;
        assert_eq!(done.len(), BATCH);
        let read = parked_leases_read(&pool, "parking_completion").await? - before;
        assert_eq!(read, 0, "{BATCH} completions read {read} parked leases");

        let attempts: Vec<_> = parked
            .iter()
            .map(|job| (job.job.id, job.job.run_lease))
            .collect();
        assert_eq!(
            store.park_attempts_found(&pool, &attempts).await?,
            AttemptParkOutcome::Parked {
                attempts: BATCH,
                more: false
            }
        );
        let before = parked_leases_read(&pool, "parking_completion").await?;
        let done = store.complete_runtime_batch(&pool, parked).await?;
        assert_eq!(done.len(), BATCH);
        let read = parked_leases_read(&pool, "parking_completion").await? - before;
        assert!(
            (1..=(PARKED + BATCH) as i64).contains(&read),
            "completing {BATCH} parked attempts read {read} leases"
        );
        assert!(store
            .complete_runtime_batch(&pool, parked)
            .await?
            .is_empty());
    }
    Ok(())
}
