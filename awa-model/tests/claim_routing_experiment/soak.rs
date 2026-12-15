use super::{install, route, seal_runs, specialize, Routes, TestResult, SLOTS};
use awa_model::{PruneOutcome, QueueStorage, RotateOutcome};
use sqlx::{postgres::PgPoolOptions, PgPool};
use std::{sync::Arc, time::Duration};
use tokio::time::{sleep, sleep_until, Instant};

const BATCH: i64 = 8;
const PERIOD: Duration = Duration::from_millis(50);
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

async fn maintain(
    store: Arc<QueueStorage>,
    pool: PgPool,
    compact: bool,
    start: Instant,
    end: Instant,
) {
    let mut ticks = tokio::time::interval(ROTATION);
    ticks.tick().await;
    let mut rotations = 0;
    let mut prunes = 0;
    let mut blocked = 0;
    let mut deferred = 0;
    let mut last_pruned = None;
    let mut seals = Vec::new();
    let mut prune_times = Vec::new();
    while ticks.tick().await < end {
        if let RotateOutcome::Rotated { generation, .. } = store.rotate(&pool).await.unwrap() {
            rotations += 1;
            if compact {
                let before = Instant::now();
                if !seal_runs(&pool, generation - 1).await.unwrap() {
                    deferred += 1;
                }
                seals.push(before.elapsed());
            }
        }
        if rotations < SLOTS - 1 {
            continue;
        }
        if compact {
            // Recheck the oldest generation independently of the rotation
            // callback. A restart or a deferred seal can leave it open.
            let generation = rotations as i64 + 1 - SLOTS as i64;
            if !seal_runs(&pool, generation).await.unwrap() {
                deferred += 1;
                continue;
            }
        }
        let before = Instant::now();
        match store.prune_oldest(&pool, Duration::ZERO).await.unwrap() {
            PruneOutcome::Pruned {
                slot, generation, ..
            } => {
                assert_ne!(last_pruned, Some(generation));
                last_pruned = Some(generation);
                prunes += 1;
                prune_times.push(before.elapsed());
                if compact {
                    sqlx::query("SELECT routing.sweep_runs($1,256)")
                        .bind(slot)
                        .execute(&pool)
                        .await
                        .unwrap();
                }
            }
            PruneOutcome::Blocked { .. } => blocked += 1,
            PruneOutcome::SkippedActive { reason, .. } => eprintln!("prune skipped {reason:?}"),
            PruneOutcome::Noop => (),
        }
        if rotations % 5 == 0 {
            eprintln!(
                "rotations={rotations} prunes={prunes} blocked={blocked} deferred={deferred}"
            );
        }
    }
    report("seal", seals);
    report("prune", prune_times);
    eprintln!("end rotations={rotations} prunes={prunes} blocked={blocked} deferred={deferred}");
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
    assert!(lanes > 0 && writers > 0 && seconds > 0);
    let compact = std::env::var("AWA_ROUTE_STOCK").is_err();
    let pool = PgPoolOptions::new()
        .max_connections((lanes * (writers + 1) + 4).max(20))
        .connect_with((*pool.connect_options()).clone())
        .await?;
    let store = Arc::new(install(&pool).await?);
    if compact {
        route(&pool, Routes::Runs).await?;
        specialize(&pool).await?;
    }
    let mut pin = pool.begin().await?;
    sqlx::raw_sql(
        "SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY; SELECT pg_current_snapshot()",
    )
    .execute(&mut *pin)
    .await?;
    let start = Instant::now();
    let end = start + Duration::from_secs(seconds);
    let batches = seconds * 1000 / PERIOD.as_millis() as u64;
    let per_lane = batches as i64 * BATCH * i64::from(writers);
    eprintln!("compact={compact} duration={seconds}s lanes={lanes} writers={writers} jobs_per_lane={per_lane}");
    let maintenance = tokio::spawn(maintain(store.clone(), pool.clone(), compact, start, end));
    let mut producers = Vec::new();
    let mut workers = Vec::new();
    for lane in 0..lanes {
        let name = format!("soak{lane}");
        for _ in 0..writers {
            let (client, db, queue) = (store.clone(), pool.clone(), name.clone());
            producers.push(tokio::spawn(async move {
                let mut writes = Vec::new();
                for index in 0..batches {
                    sleep_until(start + PERIOD * index as u32).await;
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
