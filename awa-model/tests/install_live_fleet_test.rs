//! Installing over a schema that is already current must not get in the way of
//! the fleet using it: `prepare_schema` used to take strong locks on every
//! table it had nothing to change on, and deadlocked with producers.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use awa_model::{audited_sql, migrations, InsertOpts, InsertParams};
use awa_model::{QueueStorage, QueueStorageConfig};
use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::PgPool;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

type TestResult = Result<(), Box<dyn std::error::Error>>;

const SCHEMA: &str = "live_install";
const SHAPES: [bool; 2] = [true, false];

fn store(receipts: bool) -> QueueStorage {
    QueueStorage::new(QueueStorageConfig {
        schema: SCHEMA.into(),
        queue_slot_count: 4,
        lease_slot_count: 2,
        claim_slot_count: 2,
        lease_claim_receipts: receipts,
        ..Default::default()
    })
    .expect("valid config")
}

async fn installed(
    pool: &PgPool,
    receipts: bool,
) -> Result<QueueStorage, Box<dyn std::error::Error>> {
    migrations::run(pool).await?;
    sqlx::query(audited_sql(format!(
        "DROP SCHEMA IF EXISTS {SCHEMA} CASCADE"
    )))
    .execute(pool)
    .await?;
    let store = store(receipts);
    store.install(pool).await?;
    // Leave jobs in every stage, so the backfills have rows to look at.
    store.enqueue_params_batch(pool, &batch()).await?;
    let claimed = store
        .claim_runtime_batch(pool, "live_0", 2, Duration::from_secs(60))
        .await?;
    assert_eq!(claimed.len(), 2);
    store.complete_runtime_batch(pool, &claimed[..1]).await?;
    Ok(store)
}

fn batch() -> Vec<InsertParams> {
    (0..12)
        .map(|i| InsertParams {
            kind: "live_install_job".into(),
            args: serde_json::json!({ "i": i }),
            opts: InsertOpts {
                queue: format!("live_{}", i % 4),
                ..Default::default()
            },
        })
        .collect()
}

/// A pool whose sessions fail with `55P03` instead of waiting for a lock.
async fn impatient(pool: &PgPool, connections: u32) -> Result<PgPool, sqlx::Error> {
    let options: PgConnectOptions = (*pool.connect_options()).clone();
    PgPoolOptions::new()
        .max_connections(connections)
        .connect_with(options.options([("lock_timeout", "1s")]))
        .await
}

#[sqlx::test(migrations = false)]
async fn an_open_install_does_not_hold_up_the_fleet(pool: PgPool) -> TestResult {
    let fleet = impatient(&pool, 2).await?;
    for receipts in SHAPES {
        let store = installed(&pool, receipts).await?;
        let mut install = pool.begin().await?;
        sqlx::query("SELECT awa.install_queue_storage_substrate($1, 4, 2, 2, $2)")
            .bind(SCHEMA)
            .bind(receipts)
            .execute(install.as_mut())
            .await?;
        sqlx::query("SELECT awa.apply_receipt_plane_fillfactor($1)")
            .bind(SCHEMA)
            .execute(install.as_mut())
            .await?;

        store.enqueue_params_batch(&fleet, &batch()).await?;
        for queue in ["live_0", "live_1"] {
            let claimed = store
                .claim_runtime_batch(&fleet, queue, 10, Duration::from_secs(60))
                .await?;
            assert!(!claimed.is_empty(), "{queue} has claimable jobs");
            let done = store.complete_runtime_batch(&fleet, &claimed).await?;
            assert_eq!(done.len(), claimed.len());
        }
        install.commit().await?;
    }
    Ok(())
}

#[sqlx::test(migrations = false)]
async fn an_install_does_not_wait_for_open_writes(pool: PgPool) -> TestResult {
    let installer = impatient(&pool, 2).await?;
    for receipts in SHAPES {
        let store = installed(&pool, receipts).await?;
        let mut writer = pool.begin().await?;
        // The lock every INSERT, UPDATE and DELETE takes, on every table.
        let locks: Vec<String> = sqlx::query_scalar(
            "SELECT format('LOCK TABLE %s IN ROW EXCLUSIVE MODE', oid::regclass)
             FROM pg_class WHERE relnamespace = $1::regnamespace AND relkind IN ('r', 'p')",
        )
        .bind(SCHEMA)
        .fetch_all(writer.as_mut())
        .await?;
        assert!(locks.len() > 60, "only {} tables", locks.len());
        for lock in locks {
            sqlx::query(audited_sql(lock))
                .execute(writer.as_mut())
                .await?;
        }
        store.prepare_schema(&installer).await?;
        writer.rollback().await?;
    }
    Ok(())
}

#[sqlx::test(migrations = false)]
async fn repeated_installs_never_deadlock_with_a_live_fleet(pool: PgPool) -> TestResult {
    let store = installed(&pool, true).await?;
    let fleet = PgPoolOptions::new()
        .max_connections(8)
        .connect_with((*pool.connect_options()).clone())
        .await?;

    let stop = Arc::new(AtomicBool::new(false));
    let enqueued = Arc::new(AtomicU64::new(12));
    let completed = Arc::new(AtomicU64::new(1));
    let mut tasks = Vec::new();
    for _ in 0..4 {
        let (store, pool) = (self::store(true), fleet.clone());
        let (stop, enqueued) = (stop.clone(), enqueued.clone());
        tasks.push(tokio::spawn(async move {
            while !stop.load(Ordering::Relaxed) {
                let count = store.enqueue_params_batch(&pool, &batch()).await?;
                enqueued.fetch_add(count as u64, Ordering::Relaxed);
            }
            Ok::<_, awa_model::AwaError>(())
        }));
    }
    for queue in ["live_0", "live_1"] {
        let (store, pool) = (self::store(true), fleet.clone());
        let (stop, completed) = (stop.clone(), completed.clone());
        tasks.push(tokio::spawn(async move {
            while !stop.load(Ordering::Relaxed) {
                let claimed = store
                    .claim_runtime_batch(&pool, queue, 20, Duration::from_secs(60))
                    .await?;
                let done = store.complete_runtime_batch(&pool, &claimed).await?;
                completed.fetch_add(done.len() as u64, Ordering::Relaxed);
            }
            Ok(())
        }));
    }

    let started = Instant::now();
    let mut installs = 0;
    let mut result = Ok(());
    while result.is_ok() && started.elapsed() < Duration::from_secs(6) {
        result = store.prepare_schema(&pool).await;
        installs += 1;
    }
    stop.store(true, Ordering::Relaxed);
    for task in tasks {
        task.await?
            .expect("no enqueue, claim or completion may fail");
    }
    result.expect("no install may fail");
    assert!(installs >= 3, "only {installs} installs ran");

    let (jobs, positions): (i64, i64) = sqlx::query_as(audited_sql(format!(
        "SELECT count(*), count(DISTINCT (queue, priority, enqueue_shard, lane_seq))
         FROM {SCHEMA}.ready_entries"
    )))
    .fetch_one(&pool)
    .await?;
    assert_eq!(jobs as u64, enqueued.load(Ordering::Relaxed));
    assert_eq!(positions, jobs, "no lane position was given out twice");

    // Nothing the installs did may strand a job or hand one out twice.
    for queue in ["live_0", "live_1", "live_2", "live_3"] {
        let mut empty = 0;
        while empty < 3 {
            let claimed = store
                .claim_runtime_batch(&pool, queue, 500, Duration::from_secs(60))
                .await?;
            empty = if claimed.is_empty() { empty + 1 } else { 0 };
            let done = store.complete_runtime_batch(&pool, &claimed).await?;
            completed.fetch_add(done.len() as u64, Ordering::Relaxed);
        }
    }
    // One job was claimed and left running by `installed`.
    assert_eq!(completed.load(Ordering::Relaxed) + 1, jobs as u64);
    println!("{installs} installs beside {jobs} jobs");
    Ok(())
}

/// The checks must not hide a real difference.
#[sqlx::test(migrations = false)]
async fn an_install_restores_what_is_missing_or_changed(pool: PgPool) -> TestResult {
    let store = installed(&pool, true).await?;
    let describe = format!(
        "SELECT string_agg(line, E'\\n' ORDER BY line COLLATE \"C\") FROM (
            SELECT format('%s %s', c.relname, c.reloptions) AS line
            FROM pg_class AS c WHERE c.relnamespace = '{SCHEMA}'::regnamespace
            UNION ALL
            SELECT format('%s.%s %s %s', attrelid::regclass, attname, attnotnull, atthasdef)
            FROM pg_attribute JOIN pg_class AS c ON c.oid = attrelid
            WHERE c.relnamespace = '{SCHEMA}'::regnamespace AND attnum > 0 AND NOT attisdropped
            UNION ALL
            SELECT format('%s %s', pg_get_triggerdef(t.oid), t.tgenabled)
            FROM pg_trigger AS t JOIN pg_class AS c ON c.oid = t.tgrelid
            WHERE c.relnamespace = '{SCHEMA}'::regnamespace AND NOT t.tgisinternal
        ) AS lines"
    );
    let before: String = sqlx::query_scalar(audited_sql(describe.clone()))
        .fetch_one(&pool)
        .await?;
    sqlx::raw_sql(audited_sql(format!(
        "DROP INDEX {SCHEMA}.idx_{SCHEMA}_ready_segments_slot;
         ALTER TABLE {SCHEMA}.queue_claim_heads DROP COLUMN ready_segment_slot;
         ALTER TABLE {SCHEMA}.queue_enqueue_heads RESET (fillfactor);
         ALTER TABLE {SCHEMA}.leases_1 SET (fillfactor = 90);
         ALTER TABLE {SCHEMA}.done_entries ALTER COLUMN args SET DEFAULT '{{}}';
         ALTER TABLE {SCHEMA}.lease_claims ALTER COLUMN receipt_id DROP NOT NULL;
         ALTER TABLE {SCHEMA}.queue_enqueue_heads DISABLE TRIGGER queue_enqueue_heads_sequence_sync;
         DROP TRIGGER queue_claim_heads_sequence_sync ON {SCHEMA}.queue_claim_heads;"
    )))
    .execute(&pool)
    .await?;
    store.prepare_schema(&pool).await?;
    let after: String = sqlx::query_scalar(audited_sql(describe))
        .fetch_one(&pool)
        .await?;
    assert_eq!(after, before);
    Ok(())
}
