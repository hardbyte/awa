use super::{enable_routes, install, TestResult, SLOTS};
use awa_model::{PruneOutcome, QueueStorage, RotateOutcome};
use sqlx::{postgres::PgPoolOptions, PgPool};
use std::{sync::Arc, time::Duration};
use tokio::time::{sleep, sleep_until, Instant};

const BATCH: i64 = 8;
const ROTATION: Duration = Duration::from_secs(3);

fn report(label: &str, mut timings: Vec<Duration>) {
    timings.sort_unstable();
    let n = timings.len();
    if n > 0 {
        eprintln!(
            "{label} n={n} p50={:?} p95={:?} p99={:?} max={:?}",
            timings[n / 2],
            timings[n * 95 / 100],
            timings[n * 99 / 100],
            timings[n - 1]
        );
    }
}

async fn maintain(store: Arc<QueueStorage>, pool: PgPool, start: Instant, end: Instant) {
    let mut ticks = tokio::time::interval(ROTATION);
    ticks.tick().await;
    let mut rotations = 0;
    let mut prunes = 0;
    let mut blocked = 0;
    let mut last_pruned = None;
    let mut rotation_times = Vec::new();
    let mut prune_times = Vec::new();
    while ticks.tick().await < end {
        let before = Instant::now();
        if let RotateOutcome::Rotated { .. } = store.rotate(&pool).await.unwrap() {
            rotations += 1;
            rotation_times.push(before.elapsed());
        }
        if rotations < SLOTS - 1 {
            continue;
        }
        let before = Instant::now();
        match store.prune_oldest(&pool, Duration::ZERO).await.unwrap() {
            PruneOutcome::Pruned { generation, .. } => {
                assert_ne!(last_pruned, Some(generation));
                last_pruned = Some(generation);
                prunes += 1;
                prune_times.push(before.elapsed());
            }
            PruneOutcome::Blocked { .. } => blocked += 1,
            PruneOutcome::SkippedActive { reason, .. } => eprintln!("prune skipped {reason:?}"),
            PruneOutcome::Noop => (),
        }
        if rotations % 5 == 0 {
            eprintln!("rotations={rotations} prunes={prunes} blocked={blocked}");
        }
    }
    report("rotate", rotation_times);
    report("prune", prune_times);
    eprintln!("end rotations={rotations} prunes={prunes} blocked={blocked}");
    if end.duration_since(start) >= ROTATION * (SLOTS as u32 + 1) {
        assert!(rotations >= SLOTS && prunes > 0, "ring failed to wrap");
    }
}

// A single worker per lane makes the exact expected claim sequence observable.
#[sqlx::test(migrations = false)]
#[ignore = "timed routing comparison on a dedicated cluster"]
async fn rotation_soak(pool: PgPool) -> TestResult {
    let seconds = std::env::var("AWA_ROUTE_SECONDS")
        .unwrap_or_else(|_| "300".into())
        .parse::<u64>()?;
    let lanes = std::env::var("AWA_ROUTE_LANES")
        .unwrap_or_else(|_| "4".into())
        .parse::<u32>()?;
    let writers = std::env::var("AWA_ROUTE_WRITERS")
        .unwrap_or_else(|_| "1".into())
        .parse::<u32>()?;
    let period_ms = std::env::var("AWA_ROUTE_PERIOD_MS")
        .unwrap_or_else(|_| "50".into())
        .parse::<u64>()?;
    assert!(lanes > 0 && writers > 0 && seconds > 0 && period_ms > 0);
    let batches = seconds * 1000 / period_ms;
    assert!(
        batches > 0,
        "AWA_ROUTE_PERIOD_MS cannot exceed AWA_ROUTE_SECONDS in milliseconds"
    );
    let period = Duration::from_millis(period_ms);
    let prewarm = std::env::var("AWA_ROUTE_PREWARM").is_ok();
    let connections = (lanes * (writers + 1) + 4).max(20);
    let compact = std::env::var("AWA_ROUTE_STOCK").is_err();
    let pool = PgPoolOptions::new()
        .max_connections(connections)
        .connect_with((*pool.connect_options()).clone())
        .await?;
    let store = Arc::new(install(&pool).await?);
    if compact {
        enable_routes(&pool).await?;
    }
    let mut pin = pool.begin().await?;
    sqlx::raw_sql(
        "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY; SELECT pg_current_snapshot()",
    )
    .execute(&mut *pin)
    .await?;
    if prewarm {
        let mut clients = Vec::new();
        for _ in 1..connections {
            clients.push(pool.acquire().await?);
        }
    }
    let initial_lsn: String = sqlx::query_scalar("SELECT pg_current_wal_insert_lsn()::text")
        .fetch_one(&pool)
        .await?;
    let start = Instant::now();
    let end = start + Duration::from_secs(seconds);
    let per_lane = batches as i64 * BATCH * i64::from(writers);
    eprintln!("compact={compact} prewarm={prewarm} period={period_ms}ms duration={seconds}s lanes={lanes} writers={writers} jobs_per_lane={per_lane}");
    let maintenance = tokio::spawn(maintain(store.clone(), pool.clone(), start, end));
    let mut producers = Vec::new();
    let mut workers = Vec::new();
    for lane in 0..lanes {
        let name = format!("soak{lane}");
        for _ in 0..writers {
            let (client, db, queue) = (store.clone(), pool.clone(), name.clone());
            producers.push(tokio::spawn(async move {
                let mut writes = Vec::new();
                for index in 0..batches {
                    sleep_until(start + period * index as u32).await;
                    let before = Instant::now();
                    assert_eq!(
                        client.enqueue_batch(&db, &queue, 2, BATCH).await.unwrap(),
                        BATCH
                    );
                    writes.push(before.elapsed());
                }
                writes
            }));
        }
        let (client, db) = (store.clone(), pool.clone());
        workers.push(tokio::spawn(async move {
            let mut hits = Vec::new();
            let mut misses = Vec::new();
            let mut next = 1;
            while next <= per_lane {
                assert!(
                    Instant::now() < end + Duration::from_secs(30),
                    "{name} stalled at {next}"
                );
                let before = Instant::now();
                let rows = client
                    .claim_runtime_batch(&db, &name, BATCH, Duration::ZERO)
                    .await
                    .unwrap();
                if rows.is_empty() {
                    misses.push(before.elapsed());
                    sleep(Duration::from_millis(15)).await;
                    continue;
                }
                hits.push(before.elapsed());
                for row in &rows {
                    assert_eq!(row.claim.queue, name);
                    assert_eq!(row.claim.lane_seq, next);
                    next += 1;
                }
                assert_eq!(
                    client
                        .complete_runtime_batch(&db, &rows)
                        .await
                        .unwrap()
                        .len(),
                    rows.len()
                );
            }
            assert_eq!(next, per_lane + 1);
            (hits, misses)
        }));
    }
    let (mut writes, mut hits, mut misses) = (vec![], vec![], vec![]);
    for producer in producers {
        writes.extend(producer.await?);
    }
    for worker in workers {
        let (busy, idle) = worker.await?;
        hits.extend(busy);
        misses.extend(idle);
    }
    maintenance.await?;
    for lane in 0..lanes {
        let remaining = store
            .claim_runtime_batch(&pool, &format!("soak{lane}"), BATCH, Duration::ZERO)
            .await?;
        assert!(
            remaining.is_empty(),
            "extra claims after draining lane {lane}"
        );
    }
    let wal: i64 =
        sqlx::query_scalar("SELECT (pg_current_wal_insert_lsn()-$1::text::pg_lsn)::bigint")
            .bind(&initial_lsn)
            .fetch_one(&pool)
            .await?;
    eprintln!("WAL bytes/job={}", wal / (per_lane * i64::from(lanes)));
    if compact {
        let (visible, bytes): (i64, i64) = sqlx::query_as(
            "SELECT count(*),pg_total_relation_size('routing.route_ends') FROM routing.route_ends",
        )
        .fetch_one(&pool)
        .await?;
        eprintln!("route ends visible={visible} bytes={bytes}");
    }
    pin.rollback().await?;
    report("enqueue", writes);
    report("claim", hits);
    report("empty", misses);
    eprintln!(
        "completed={} elapsed={:?}",
        per_lane * i64::from(lanes),
        start.elapsed()
    );
    pool.close().await;
    Ok(())
}

#[sqlx::test(migrations = false)]
#[ignore = "large segment-only fleet, dedicated cluster"]
async fn fleet_cleanup(pool: PgPool) -> TestResult {
    let lanes = std::env::var("AWA_ROUTE_FLEET")
        .unwrap_or_else(|_| "8192".into())
        .parse::<i64>()?;
    let cycles = std::env::var("AWA_ROUTE_CYCLES")
        .unwrap_or_else(|_| "4".into())
        .parse::<i64>()?;
    assert!(cycles >= 2 && lanes > 0);
    let store = install(&pool).await?;
    enable_routes(&pool).await?;
    let mut pin = pool.begin().await?;
    sqlx::raw_sql(
        "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY; SELECT pg_current_snapshot()",
    )
    .execute(&mut *pin)
    .await?;
    let mut rotate = vec![];
    let mut prune = vec![];
    let mut insert = vec![];
    let slots = SLOTS as i64;
    let lsn: String = sqlx::query_scalar("SELECT pg_current_wal_insert_lsn()::text")
        .fetch_one(&pool)
        .await?;
    sqlx::query("CREATE EXTENSION IF NOT EXISTS pgstattuple")
        .execute(&pool)
        .await?;
    let mut pinned = Some(pin);
    for generation in 0..slots * (cycles + 1) {
        if generation == slots * cycles {
            pinned.take().unwrap().rollback().await?;
            sqlx::query("VACUUM (ANALYZE) routing.route_ends")
                .execute(&pool)
                .await?;
            let (live, dead, free): (i64, i64, i64) = sqlx::query_as(
                "SELECT tuple_count,dead_tuple_count,free_space FROM pgstattuple('routing.route_ends')"
            ).fetch_one(&pool).await?;
            assert_eq!((live, dead), (slots * lanes, 0));
            eprintln!("post-vacuum live={live} dead={dead} free_heap={free}");
        }
        let slot = (generation % slots) as i32;
        let begin = Instant::now();
        let inserted = sqlx::query(
            "INSERT INTO routing.ready_segments
             (ready_slot,ready_generation,queue,priority,first_lane_seq,next_lane_seq,first_run_at)
             SELECT $1,$2,'fleet_'||lane,2,$2+1,$2+2,now() FROM generate_series(1::bigint,$3) lane",
        )
        .bind(slot)
        .bind(generation)
        .bind(lanes)
        .execute(&pool)
        .await?;
        assert_eq!(inserted.rows_affected(), lanes as u64);
        insert.push(begin.elapsed());
        let before = Instant::now();
        assert!(
            matches!(store.rotate(&pool).await?, RotateOutcome::Rotated { generation: actual, .. } if actual == generation + 1)
        );
        rotate.push(before.elapsed());
        let published: (i64, i64, i64) = sqlx::query_as(
            "SELECT count(*),min(next_lane_seq),max(next_lane_seq) FROM routing.route_ends WHERE ready_slot=$1"
        ).bind(slot).fetch_one(&pool).await?;
        assert_eq!(published, (lanes, generation + 2, generation + 2));
        let guarded: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM routing.route_slots s
             WHERE (s.guarded, s.covered) = (s.slot <> $1, s.slot <> $1)
             AND s.guarded = EXISTS(SELECT FROM pg_trigger t WHERE t.tgname='record_late_segment'
             AND t.tgenabled='O' AND t.tgrelid=format('routing.ready_segments_%s',s.slot)::regclass)"
        ).bind(((generation+1)%slots) as i32).fetch_one(&pool).await?;
        assert_eq!(guarded, slots);
        if generation + 2 >= slots {
            let before = Instant::now();
            assert!(
                matches!(store.prune_oldest(&pool, Duration::ZERO).await?, PruneOutcome::Pruned { generation: actual, .. } if actual == generation + 2 - slots)
            );
            prune.push(before.elapsed());
        }
        if (generation + 1) % slots == 0 {
            let (visible, bytes, wal): (i64, i64, i64) = sqlx::query_as(
                "SELECT count(*),pg_total_relation_size('routing.route_ends'),
                 (pg_current_wal_insert_lsn()-$1::text::pg_lsn)::bigint FROM routing.route_ends",
            )
            .bind(&lsn)
            .fetch_one(&pool)
            .await?;
            assert_eq!(visible, slots * lanes);
            eprintln!(
                "generation={generation} visible={visible} bytes={bytes} deleted={} wal={wal}",
                (generation + 1 - slots) * lanes
            );
        }
    }
    report("insert", insert);
    report("rotate", rotate);
    report("prune", prune);
    Ok(())
}
