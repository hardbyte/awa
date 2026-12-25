//! Ignored soak for parked slots (ADR-058): a busy queue beside a backlog that
//! nobody serves, handlers that run for minutes and callbacks that wait for
//! minutes, on the default `awa` schema and its default rings.
//!
//! `AWA_PARKING_SOAK_ENABLED` turns parked slots on (default 1) and
//! `AWA_PARKING_SOAK_ROUTES` compact claim routing (default 1). Run each
//! combination to compare. `AWA_PARKING_SOAK_RUNTIMES` (default 1) serves the
//! queues from several runtimes: claims that overlap are what holds up prune
//! without routing (#721).
//!
//! It prints one CSV row per sample, then the longest time each ring stood
//! still while the busy queue ran, and fails if a job is lost, runs twice, or,
//! with parking on, if any ring stops turning. It needs a database of its own,
//! which it drops and creates.
//!
//! ```bash
//! DATABASE_URL=postgres://... AWA_PARKING_SOAK_ENABLED=1 \
//!   cargo test --release -p awa --test ring_parking_soak_test -- --ignored --nocapture
//! ```

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use async_trait::async_trait;
use awa::audited_sql;
use awa::model::{admin, insert, migrations};
use awa::{Client, InsertOpts, JobArgs, JobContext, JobError, JobResult, QueueConfig, Worker};
use serde::{Deserialize, Serialize};
use sqlx::postgres::PgPoolOptions;
use sqlx::PgPool;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

const DATABASE: &str = "awa_ring_parking_soak";
const BUSY: &str = "parking_soak_busy";
const LONG: &str = "parking_soak_long";
const STALLED: &str = "parking_soak_stalled";
const SAMPLE_EVERY: Duration = Duration::from_secs(10);

/// What a job does: finish at once, run for a while, or wait on a callback.
#[derive(Debug, Clone, Serialize, Deserialize, JobArgs)]
struct ParkingSoakJob {
    seq: usize,
    run_ms: u64,
    callback: bool,
}

#[derive(Default)]
struct Ledger {
    runs: Mutex<Vec<u8>>,
    callbacks: Mutex<Vec<(Instant, uuid::Uuid)>>,
    latencies_ms: Mutex<Vec<f64>>,
    finished: AtomicU64,
}

impl Ledger {
    fn ran(&self, seq: usize) {
        let mut runs = self.runs.lock().expect("runs lock");
        if runs.len() <= seq {
            runs.resize(seq + 1, 0);
        }
        runs[seq] += 1;
        self.finished.fetch_add(1, Ordering::Relaxed);
    }
}

struct ParkingSoakWorker(Arc<Ledger>);

#[async_trait]
impl Worker for ParkingSoakWorker {
    fn kind(&self) -> &'static str {
        "parking_soak_job"
    }

    async fn perform(&self, ctx: &JobContext) -> Result<JobResult, JobError> {
        let job: ParkingSoakJob = serde_json::from_value(ctx.job.args.clone())
            .map_err(|err| JobError::terminal(err.to_string()))?;
        if job.callback {
            let callback = ctx
                .register_callback(Duration::from_secs(3600))
                .await
                .map_err(JobError::retryable)?;
            let due = Instant::now() + Duration::from_millis(job.run_ms);
            self.0
                .callbacks
                .lock()
                .expect("callbacks lock")
                .push((due, callback.id()));
            self.0.ran(job.seq);
            return Ok(JobResult::WaitForCallback(callback));
        }
        if job.run_ms > 0 {
            tokio::time::sleep(Duration::from_millis(job.run_ms)).await;
        } else if ctx.job.queue == BUSY {
            let waited = chrono::Utc::now() - ctx.job.run_at;
            self.0
                .latencies_ms
                .lock()
                .expect("latency lock")
                .push(waited.num_microseconds().unwrap_or(i64::MAX) as f64 / 1000.0);
        }
        self.0.ran(job.seq);
        Ok(JobResult::Completed)
    }
}

fn env(name: &str, default: u64) -> u64 {
    std::env::var(name)
        .ok()
        .map(|value| value.parse().expect("a whole number"))
        .unwrap_or(default)
}

async fn fresh_database() -> PgPool {
    let url = std::env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgres://postgres:test@localhost:15432/awa_test".to_string());
    let (server, _) = url.rsplit_once('/').expect("a database name in the URL");
    let admin_pool = PgPoolOptions::new()
        .max_connections(1)
        .connect(&format!("{server}/postgres"))
        .await
        .expect("connect to the postgres database");
    for sql in [
        format!("DROP DATABASE IF EXISTS {DATABASE} WITH (FORCE)"),
        format!("CREATE DATABASE {DATABASE}"),
    ] {
        sqlx::query(audited_sql(sql))
            .execute(&admin_pool)
            .await
            .expect("recreate the soak database");
    }
    let pool = PgPoolOptions::new()
        .max_connections(60)
        .connect(&format!("{server}/{DATABASE}"))
        .await
        .expect("connect to the soak database");
    migrations::run(&pool).await.expect("migrate");
    pool
}

async fn enqueue(pool: &PgPool, queue: &str, jobs: &[ParkingSoakJob]) {
    let params: Vec<_> = jobs
        .iter()
        .map(|job| {
            insert::params_with(
                job,
                InsertOpts {
                    queue: queue.to_string(),
                    ..Default::default()
                },
            )
            .expect("job params")
        })
        .collect();
    insert::insert_many_copy_from_pool(pool, &params)
        .await
        .expect("enqueue");
}

/// Generation of the queue, claim and lease ring.
async fn generations(pool: &PgPool) -> [i64; 3] {
    let (queue, claim, lease) = sqlx::query_as(
        "SELECT (SELECT max(generation) FROM awa.queue_ring_rotations), \
                (SELECT max(generation) FROM awa.claim_ring_rotations), \
                (SELECT max(generation) FROM awa.lease_ring_rotations)",
    )
    .fetch_one(pool)
    .await
    .expect("ring generations");
    [queue, claim, lease]
}

/// Megabytes in the partitions of the three rings and in the parked slots.
async fn megabytes(pool: &PgPool) -> (f64, f64) {
    sqlx::query_as(
        r#"
        SELECT (coalesce(sum(size) FILTER (WHERE NOT parked), 0) / 1048576.0)::float8,
               (coalesce(sum(size) FILTER (WHERE parked), 0) / 1048576.0)::float8
        FROM (
            SELECT pg_total_relation_size(child.oid) AS size,
                   child.relname ~ '_100[01]$' AS parked
            FROM pg_inherits AS i
            JOIN pg_class AS child ON child.oid = i.inhrelid
            WHERE child.relnamespace = 'awa'::regnamespace AND child.relkind = 'r'
        ) AS partitions
        "#,
    )
    .fetch_one(pool)
    .await
    .expect("partition sizes")
}

/// Attempts with a lease and jobs waiting for a later run. Ready jobs and
/// attempts without a lease are counted from the ledger instead: reading
/// `awa.jobs` for them takes minutes once a ring that stands still has grown.
async fn open_jobs(pool: &PgPool) -> i64 {
    sqlx::query_scalar(
        "SELECT (SELECT count(*) FROM awa.leases) + (SELECT count(*) FROM awa.deferred_jobs)",
    )
    .fetch_one(pool)
    .await
    .expect("open jobs")
}

fn percentile(sorted: &[f64], q: f64) -> f64 {
    match sorted.len() {
        0 => 0.0,
        len => sorted[((len - 1) as f64 * q) as usize],
    }
}

#[tokio::test(flavor = "multi_thread")]
#[ignore = "soak: minutes long, needs its own database"]
async fn parked_slots_soak() {
    let enabled = env("AWA_PARKING_SOAK_ENABLED", 1) == 1;
    let routes = env("AWA_PARKING_SOAK_ROUTES", 1) == 1;
    let runtimes = env("AWA_PARKING_SOAK_RUNTIMES", 1).max(1);
    let duration = Duration::from_secs(env("AWA_PARKING_SOAK_SECS", 1200));
    let rate = env("AWA_PARKING_SOAK_RATE", 1000) as usize;
    let long_ms = 1000 * env("AWA_PARKING_SOAK_LONG_SECS", 400);
    let long_per_10s = env("AWA_PARKING_SOAK_LONG_PER_10S", 4) as usize;
    let backlog = env("AWA_PARKING_SOAK_BACKLOG", 20_000) as usize;

    let pool = fresh_database().await;
    // A new database starts with both on.
    sqlx::query("SELECT awa.configure_ring_parking('awa', $1)")
        .bind(enabled)
        .execute(&pool)
        .await
        .expect("configure parked slots");
    sqlx::query("SELECT awa.configure_claim_routes('awa', $1)")
        .bind(routes)
        .execute(&pool)
        .await
        .expect("configure compact claim routing");
    let ledger = Arc::new(Ledger::default());
    let queue_config = |max_workers| QueueConfig {
        max_workers,
        deadline_duration: Duration::ZERO,
        ..Default::default()
    };
    let mut clients = Vec::new();
    for _ in 0..runtimes {
        let client = Client::builder(pool.clone())
            .queue(BUSY, queue_config(64))
            .queue(LONG, queue_config(400))
            .register_worker(ParkingSoakWorker(ledger.clone()))
            .build()
            .expect("client");
        client.start().await.expect("start the client");
        clients.push(client);
    }

    let mut next_seq = 0..;
    let mut jobs = |count: usize, run_ms: u64, callback: bool| -> Vec<ParkingSoakJob> {
        next_seq
            .by_ref()
            .take(count)
            .map(|seq| ParkingSoakJob {
                seq,
                run_ms,
                callback,
            })
            .collect()
    };
    let stop = Arc::new(AtomicBool::new(false));
    let callbacks = tokio::spawn({
        let (pool, ledger, stop) = (pool.clone(), ledger.clone(), stop.clone());
        async move {
            loop {
                let due: Vec<uuid::Uuid> = {
                    let mut waiting = ledger.callbacks.lock().expect("callbacks lock");
                    let now = Instant::now();
                    let (due, later) = waiting.drain(..).partition(|(at, _)| *at <= now);
                    *waiting = later;
                    let due: Vec<(Instant, uuid::Uuid)> = due;
                    due.into_iter().map(|(_, id)| id).collect()
                };
                let idle = due.is_empty();
                for id in due {
                    admin::complete_external(&pool, id, None, None)
                        .await
                        .expect("a waiting attempt completes when its callback arrives");
                }
                if idle && stop.load(Ordering::Relaxed) {
                    return;
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        }
    });

    let stalled = jobs(backlog, 0, false);
    for chunk in stalled.chunks(1000) {
        enqueue(&pool, STALLED, chunk).await;
    }

    println!(
        "secs,queue_gen,claim_gen,lease_gen,ring_mb,parked_mb,finished_per_s,p50_ms,p95_ms,p99_ms"
    );
    let started = Instant::now();
    let mut tick = tokio::time::interval(Duration::from_millis(100));
    let mut sampled = started;
    let mut finished_before = 0;
    let mut halfway = None;
    let mut enqueued_busy = 0;
    // Each ring's last generation, since when, and its longest stand.
    let mut turns = [(-1, started, Duration::ZERO); 3];
    while started.elapsed() < duration {
        tick.tick().await;
        let owed = (started.elapsed().as_secs_f64() * rate as f64) as usize;
        if owed > enqueued_busy {
            let batch = jobs((owed - enqueued_busy).min(2000), 0, false);
            enqueued_busy += batch.len();
            enqueue(&pool, BUSY, &batch).await;
        }
        if sampled.elapsed() < SAMPLE_EVERY {
            continue;
        }
        let interval = sampled.elapsed().as_secs_f64();
        sampled = Instant::now();
        let mut long = jobs(long_per_10s, long_ms, false);
        long.extend(jobs(long_per_10s, long_ms, true));
        enqueue(&pool, LONG, &long).await;

        let rings = generations(&pool).await;
        for ((last, since, longest), now) in turns.iter_mut().zip(rings) {
            *longest = (*longest).max(since.elapsed());
            if now != *last {
                (*last, *since) = (now, Instant::now());
            }
        }
        if halfway.is_none() && started.elapsed() >= duration / 2 {
            halfway = Some(rings);
        }
        let (ring_mb, parked_mb) = megabytes(&pool).await;
        let mut latencies = std::mem::take(&mut *ledger.latencies_ms.lock().expect("latency lock"));
        latencies.sort_by(f64::total_cmp);
        let finished = ledger.finished.load(Ordering::Relaxed);
        println!(
            "{:.0},{},{},{},{ring_mb:.1},{parked_mb:.1},{:.0},{:.1},{:.1},{:.1}",
            started.elapsed().as_secs_f64(),
            rings[0],
            rings[1],
            rings[2],
            (finished - finished_before) as f64 / interval,
            percentile(&latencies, 0.5),
            percentile(&latencies, 0.95),
            percentile(&latencies, 0.99),
        );
        finished_before = finished;
    }
    let end = generations(&pool).await;

    // Serve the stalled queue, let the long attempts end, and count.
    let total = jobs(1, 0, false)[0].seq;
    let drain = Client::builder(pool.clone())
        .queue(STALLED, queue_config(64))
        .register_worker(ParkingSoakWorker(ledger.clone()))
        .build()
        .expect("client for the stalled queue");
    drain.start().await.expect("serve the stalled queue");
    let deadline = Instant::now() + Duration::from_millis(long_ms) + Duration::from_secs(300);
    loop {
        let finished = ledger.finished.load(Ordering::Relaxed) as usize;
        let open = open_jobs(&pool).await + total.saturating_sub(finished) as i64;
        if open == 0 {
            break;
        }
        assert!(Instant::now() < deadline, "{open} jobs never finished");
        tokio::time::sleep(Duration::from_secs(1)).await;
    }
    stop.store(true, Ordering::Relaxed);
    callbacks.await.expect("callback task");
    drain.shutdown(Duration::from_secs(10)).await;
    for client in &clients {
        client.shutdown(Duration::from_secs(10)).await;
    }

    let runs = ledger.runs.lock().expect("runs lock").clone();
    let missing = total - runs.iter().filter(|runs| **runs > 0).count();
    let repeated = runs.iter().filter(|runs| **runs > 1).count();
    let [queue, claim, lease] = turns.map(|(_, _, longest)| longest.as_secs());
    println!("LONGEST_STAND_SECS queue={queue} claim={claim} lease={lease}");
    println!(
        "ACCOUNTING enqueued={total} missing={missing} repeated={repeated} \
         parking={enabled} routes={routes} runtimes={runtimes}"
    );
    assert_eq!((missing, repeated), (0, 0), "every job runs once");
    let not_completed: i64 = sqlx::query_scalar(
        "SELECT (SELECT count(*) FROM awa.done_entries WHERE state <> 'completed')
              + (SELECT count(*) FROM awa.dlq_entries)",
    )
    .fetch_one(&pool)
    .await
    .expect("jobs that did not complete");
    assert_eq!(not_completed, 0, "every job completes");
    if enabled {
        let halfway = halfway.expect("a sample in the second half");
        for (ring, (before, after)) in ["queue", "claim", "lease"]
            .iter()
            .zip(halfway.into_iter().zip(end))
        {
            assert!(
                after > before,
                "the {ring} ring stood still at generation {after}"
            );
        }
    }
}
