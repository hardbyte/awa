//! `<schema>.assert_attempt`, the attempt guard of ADR-042 (#920).
//!
//! Set DATABASE_URL=postgres://postgres:test@localhost:15432/awa_test

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use awa::audited_sql;
use awa::model::queue_storage::{
    ClaimedRuntimeJob, QueueStorage, QueueStorageConfig, RescueBatchOptions,
};
use awa::model::{insert, AttemptParkOutcome};
use awa::{InsertOpts, JobArgs};
use awa_testing::setup::TestDatabase;
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use std::time::Duration;

#[derive(Debug, Clone, Serialize, Deserialize, JobArgs)]
struct GuardedJob {
    n: i64,
}

const QUEUE: &str = "attempt_guard";

fn store_config(schema: &str) -> QueueStorageConfig {
    QueueStorageConfig {
        schema: schema.to_string(),
        queue_slot_count: 4,
        lease_slot_count: 2,
        lease_claim_receipts: true,
        ..Default::default()
    }
}

async fn store(pool: &PgPool, schema: &str, receipts: bool) -> QueueStorage {
    sqlx::query(audited_sql(format!(
        "DROP SCHEMA IF EXISTS {schema} CASCADE"
    )))
    .execute(pool)
    .await
    .unwrap();
    let store = QueueStorage::new(QueueStorageConfig {
        lease_claim_receipts: receipts,
        ..store_config(schema)
    })
    .unwrap();
    store.prepare_schema(pool).await.unwrap();
    store.reset(pool).await.unwrap();
    store
}

async fn claim_one(pool: &PgPool, store: &QueueStorage) -> ClaimedRuntimeJob {
    let params = [insert::params_with(
        &GuardedJob { n: 1 },
        InsertOpts {
            queue: QUEUE.to_string(),
            ..Default::default()
        },
    )
    .unwrap()];
    store.enqueue_params_batch(pool, &params).await.unwrap();
    let mut claimed = store
        .claim_runtime_batch(pool, QUEUE, 1, Duration::from_secs(300))
        .await
        .unwrap();
    assert_eq!(claimed.len(), 1);
    claimed.pop().unwrap()
}

/// Run the guard for `claimed` in `tx`, returning the attempt state or the
/// SQLSTATE it raised.
async fn guard(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    store: &QueueStorage,
    claimed: &ClaimedRuntimeJob,
    callback_id: Option<uuid::Uuid>,
) -> Result<String, String> {
    let claim = &claimed.claim;
    sqlx::query_scalar::<_, String>(audited_sql(format!(
        "SELECT {}.assert_attempt($1, $2, $3, $4, $5, $6, $7)::text",
        store.schema()
    )))
    .bind(claimed.job.id)
    .bind(claimed.job.run_lease)
    .bind(claim.claim_slot)
    .bind(claim.receipt_id)
    .bind(claim.claim_batch_id)
    .bind(claim.claim_batch_index)
    .bind(callback_id)
    .fetch_one(tx.as_mut())
    .await
    .map_err(|err| {
        err.as_database_error()
            .and_then(|err| err.code())
            .map(|code| code.into_owned())
            .unwrap_or_else(|| err.to_string())
    })
}

async fn guard_once(
    pool: &PgPool,
    store: &QueueStorage,
    claimed: &ClaimedRuntimeJob,
    callback_id: Option<uuid::Uuid>,
) -> Result<String, String> {
    let mut tx = pool.begin().await.unwrap();
    let result = guard(&mut tx, store, claimed, callback_id).await;
    tx.rollback().await.unwrap();
    result
}

#[tokio::test]
async fn receipt_attempt_is_current_until_completed() {
    let db = TestDatabase::queue_storage().await;
    let pool = db.pool();
    let store = store(pool, "guard_receipts", true).await;
    let claimed = claim_one(pool, &store).await;
    assert!(claimed.claim.receipt_id.is_some());

    assert_eq!(
        guard_once(pool, &store, &claimed, None).await,
        Ok("running".into())
    );

    let mut other_receipt = claimed.clone();
    other_receipt.claim.receipt_id = claimed.claim.receipt_id.map(|id| id + 1_000_000);
    assert_eq!(
        guard_once(pool, &store, &other_receipt, None).await,
        Err("WA001".into())
    );
    let mut older = claimed.clone();
    older.job.run_lease -= 1;
    assert_eq!(
        guard_once(pool, &store, &older, None).await,
        Err("WA001".into())
    );

    store
        .complete_runtime_batch(pool, std::slice::from_ref(&claimed))
        .await
        .unwrap();
    assert_eq!(
        guard_once(pool, &store, &claimed, None).await,
        Err("WA001".into())
    );
}

#[tokio::test]
async fn held_guard_defers_a_batch_completion_for_both_representations() {
    let db = TestDatabase::queue_storage().await;
    let pool = db.pool();
    for (schema, receipts) in [
        ("guard_defer_receipts", true),
        ("guard_defer_leases", false),
    ] {
        let store = store(pool, schema, receipts).await;
        let claimed = claim_one(pool, &store).await;

        let mut held = pool.begin().await.unwrap();
        assert_eq!(
            guard(&mut held, &store, &claimed, None).await,
            Ok("running".into()),
            "{schema}"
        );
        let deferred = tokio::time::timeout(
            Duration::from_secs(10),
            store.complete_runtime_batch_isolating(pool, std::slice::from_ref(&claimed)),
        )
        .await
        .expect("a guarded attempt must not hold up the batch")
        .unwrap();
        assert!(deferred.updated.is_empty(), "{schema}");
        assert_eq!(
            deferred.contended,
            vec![(claimed.job.id, claimed.job.run_lease)],
            "{schema}"
        );
        held.commit().await.unwrap();

        let completed = store
            .complete_runtime_batch_isolating(pool, std::slice::from_ref(&claimed))
            .await
            .unwrap();
        assert_eq!(completed.updated.len(), 1, "{schema}");
        assert!(completed.contended.is_empty(), "{schema}");
    }
}

#[tokio::test]
async fn held_guard_holds_off_heartbeat_rescue_of_a_materialized_attempt() {
    let db = TestDatabase::queue_storage().await;
    let pool = db.pool();
    let store = store(pool, "guard_rescue", false).await;
    let claimed = claim_one(pool, &store).await;
    let no_dlq = |_: &str| false;
    let options = RescueBatchOptions {
        heartbeated_before: Some(chrono::Utc::now() + chrono::TimeDelta::hours(1)),
        ..Default::default()
    };

    let mut held = pool.begin().await.unwrap();
    assert_eq!(
        guard(&mut held, &store, &claimed, None).await,
        Ok("running".into())
    );
    let skipped = tokio::time::timeout(
        Duration::from_secs(10),
        store.rescue_stale_heartbeats_batch(pool, Duration::ZERO, &no_dlq, &options),
    )
    .await
    .expect("rescue must not wait on a guard")
    .unwrap();
    assert!(skipped.rescued.is_empty());
    held.commit().await.unwrap();

    let rescued = store
        .rescue_stale_heartbeats_batch(pool, Duration::ZERO, &no_dlq, &options)
        .await
        .unwrap();
    assert_eq!(rescued.rescued.len(), 1);
    assert_eq!(
        guard_once(pool, &store, &claimed, None).await,
        Err("WA001".into())
    );
}

#[tokio::test]
async fn guard_fails_rather_than_waiting_on_a_locked_leases_row() {
    let db = TestDatabase::queue_storage().await;
    let pool = db.pool();
    let store = store(pool, "guard_nowait", false).await;
    let claimed = claim_one(pool, &store).await;

    let mut closer = pool.begin().await.unwrap();
    sqlx::query(audited_sql(format!(
        "SELECT 1 FROM {}.leases WHERE job_id = $1 AND run_lease = $2 FOR UPDATE",
        store.schema()
    )))
    .bind(claimed.job.id)
    .bind(claimed.job.run_lease)
    .execute(closer.as_mut())
    .await
    .unwrap();
    let result = tokio::time::timeout(
        Duration::from_secs(10),
        guard_once(pool, &store, &claimed, None),
    )
    .await
    .expect("the guard must not wait on the row");
    assert_eq!(result, Err("55P03".into()));
    closer.rollback().await.unwrap();

    assert_eq!(
        guard_once(pool, &store, &claimed, None).await,
        Ok("running".into())
    );
}

#[tokio::test]
async fn guard_checks_the_callback_and_the_isolation_level() {
    let db = TestDatabase::queue_storage().await;
    let pool = db.pool();
    let store = store(pool, "guard_callback", false).await;
    let claimed = claim_one(pool, &store).await;
    let callback_id = store
        .register_callback(
            pool,
            claimed.job.id,
            claimed.job.run_lease,
            Duration::from_secs(300),
        )
        .await
        .unwrap();

    let mut tx = pool.begin().await.unwrap();
    assert!(store
        .enter_callback_wait_in_tx(&mut tx, claimed.job.id, claimed.job.run_lease, callback_id)
        .await
        .unwrap());
    tx.commit().await.unwrap();

    assert_eq!(
        guard_once(pool, &store, &claimed, Some(callback_id)).await,
        Ok("waiting_external".into())
    );
    assert_eq!(
        guard_once(pool, &store, &claimed, None).await,
        Ok("waiting_external".into())
    );
    assert_eq!(
        guard_once(pool, &store, &claimed, Some(uuid::Uuid::new_v4())).await,
        Err("WA001".into())
    );

    let mut repeatable = pool.begin().await.unwrap();
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .execute(repeatable.as_mut())
        .await
        .unwrap();
    assert_eq!(
        guard(&mut repeatable, &store, &claimed, None).await,
        Err("0A000".into())
    );
    repeatable.rollback().await.unwrap();
}

#[tokio::test]
async fn a_callback_guard_and_resume_exclude_each_other() {
    let db = TestDatabase::queue_storage().await;
    let pool = db.pool();
    let store = std::sync::Arc::new(store(pool, "guard_resume", false).await);
    let claimed = claim_one(pool, &store).await;
    let callback_id = store
        .register_callback(
            pool,
            claimed.job.id,
            claimed.job.run_lease,
            Duration::from_secs(300),
        )
        .await
        .unwrap();
    let mut tx = pool.begin().await.unwrap();
    assert!(store
        .enter_callback_wait_in_tx(&mut tx, claimed.job.id, claimed.job.run_lease, callback_id)
        .await
        .unwrap());
    tx.commit().await.unwrap();

    // An open callback guard holds off resume until it commits.
    let mut guarded = pool.begin().await.unwrap();
    assert_eq!(
        guard(&mut guarded, &store, &claimed, Some(callback_id)).await,
        Ok("waiting_external".into())
    );
    let resume = tokio::spawn({
        let pool = pool.clone();
        let store = store.clone();
        async move {
            let mut tx = pool.begin().await.unwrap();
            let row = store
                .complete_external_in_tx(&mut tx, callback_id, None, None, true)
                .await;
            tx.commit().await.unwrap();
            row
        }
    });
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert!(!resume.is_finished(), "resume must wait for the guard");
    guarded.commit().await.unwrap();
    tokio::time::timeout(Duration::from_secs(10), resume)
        .await
        .expect("resume proceeds once the guard commits")
        .unwrap()
        .unwrap();

    // A resume in flight makes the guard fail rather than wait, and once
    // it commits the callback no longer matches.
    let second = store
        .register_callback(
            pool,
            claimed.job.id,
            claimed.job.run_lease,
            Duration::from_secs(300),
        )
        .await
        .unwrap();
    let mut resuming = pool.begin().await.unwrap();
    store
        .complete_external_in_tx(&mut resuming, second, None, None, true)
        .await
        .unwrap();
    let result = tokio::time::timeout(
        Duration::from_secs(10),
        guard_once(pool, &store, &claimed, Some(second)),
    )
    .await
    .expect("the guard must not wait on the row");
    assert_eq!(result, Err("55P03".into()));
    resuming.commit().await.unwrap();
    assert_eq!(
        guard_once(pool, &store, &claimed, Some(second)).await,
        Err("WA001".into())
    );
}

struct GuardedWriteWorker;

#[async_trait::async_trait]
impl awa::Worker for GuardedWriteWorker {
    fn kind(&self) -> &'static str {
        "guarded_job"
    }

    async fn perform(&self, ctx: &awa::JobContext) -> Result<awa::JobResult, awa::JobError> {
        let token = ctx.attempt_token();
        assert!(token.receipt_id.is_some() || token.batch_id.is_some());
        let mut tx = ctx.pool().begin().await.map_err(awa::JobError::retryable)?;
        let state = ctx
            .assert_attempt_in_tx(&mut tx)
            .await
            .map_err(awa::JobError::retryable)?;
        sqlx::query(
            "INSERT INTO public.guarded_effects (job_id, run_lease, state) VALUES ($1, $2, $3)",
        )
        .bind(token.job_id)
        .bind(token.run_lease)
        .bind(format!("{state:?}"))
        .execute(tx.as_mut())
        .await
        .map_err(awa::JobError::retryable)?;
        tx.commit().await.map_err(awa::JobError::retryable)?;
        Ok(awa::JobResult::Completed)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_handler_guards_its_own_attempt() {
    let db = TestDatabase::queue_storage().await;
    let pool = db.pool();
    let store = QueueStorage::new(QueueStorageConfig::default()).unwrap();
    sqlx::query(
        "CREATE TABLE public.guarded_effects (job_id BIGINT, run_lease BIGINT, state TEXT)",
    )
    .execute(pool)
    .await
    .unwrap();

    let client = awa::Client::builder(pool.clone())
        .queue(
            QUEUE,
            awa::QueueConfig {
                max_workers: 1,
                poll_interval: Duration::from_millis(25),
                deadline_duration: Duration::ZERO,
                ..Default::default()
            },
        )
        .queue_storage(
            QueueStorageConfig::default(),
            Duration::from_secs(60),
            Duration::from_millis(50),
        )
        .claim_rotate_interval(Duration::from_secs(60))
        .register_worker(GuardedWriteWorker)
        .build()
        .unwrap();
    client.start().await.unwrap();

    let params = [insert::params_with(
        &GuardedJob { n: 1 },
        InsertOpts {
            queue: QUEUE.to_string(),
            ..Default::default()
        },
    )
    .unwrap()];
    store.enqueue_params_batch(pool, &params).await.unwrap();

    let deadline = std::time::Instant::now() + Duration::from_secs(20);
    let effect = loop {
        let row: Option<(i64, String)> =
            sqlx::query_as("SELECT run_lease, state FROM public.guarded_effects")
                .fetch_optional(pool)
                .await
                .unwrap();
        if let Some(row) = row {
            break row;
        }
        assert!(std::time::Instant::now() < deadline, "handler never wrote");
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    client.shutdown(Duration::from_secs(5)).await;
    assert_eq!(effect.0, 1);
    assert_eq!(effect.1, "Running");
}

/// Run the guard with `budget` in a transaction that already set `setting` to
/// `earlier`, then run `after` and end the transaction.
async fn guarded_transaction(
    pool: &PgPool,
    store: &QueueStorage,
    claimed: &ClaimedRuntimeJob,
    (setting, earlier): (&str, &str),
    budget: Duration,
    after: After,
) -> Result<(), sqlx::Error> {
    let mut tx = pool.begin().await?;
    sqlx::query(audited_sql(format!("SET LOCAL {setting} = '{earlier}'")))
        .execute(tx.as_mut())
        .await?;
    let token =
        awa::AttemptToken::from_claim(claimed.job.id, claimed.job.run_lease, &claimed.claim);
    store
        .assert_attempt_in_tx(&mut tx, &token, None, Some(budget))
        .await
        .expect("the attempt is current");
    match after {
        After::Statement => {
            sqlx::query("SELECT pg_sleep(2)")
                .execute(tx.as_mut())
                .await?;
        }
        After::Idle => {
            tokio::time::sleep(Duration::from_secs(2)).await;
            sqlx::query("SELECT 1").execute(tx.as_mut()).await?;
        }
    }
    tx.commit().await
}

/// What a guarded transaction does for the two seconds after the guard.
#[derive(Clone, Copy, Debug)]
enum After {
    Statement,
    Idle,
}

#[tokio::test]
async fn the_budget_bounds_a_transaction_that_already_has_a_timeout() {
    let db = TestDatabase::queue_storage().await;
    let pool = db.pool();
    let store = store(pool, "guard_budget", true).await;
    let claimed = claim_one(pool, &store).await;
    let version: i32 = sqlx::query_scalar("SELECT current_setting('server_version_num')::int")
        .fetch_one(pool)
        .await
        .unwrap();

    for after in [After::Statement, After::Idle] {
        // PostgreSQL 15 and 16 have no limit on the whole transaction, so the
        // guard limits each statement and each idle gap there.
        let setting = match after {
            _ if version >= 170_000 => "transaction_timeout",
            After::Statement => "statement_timeout",
            After::Idle => "idle_in_transaction_session_timeout",
        };
        let run = |earlier, budget| {
            guarded_transaction(pool, &store, &claimed, (setting, earlier), budget, after)
        };
        assert!(
            run("10min", Duration::from_millis(500)).await.is_err(),
            "{after:?}: an earlier 10min {setting} must not outlast a 500ms guard budget"
        );
        assert!(
            run("500ms", Duration::from_secs(60)).await.is_err(),
            "{after:?}: a 60s guard budget must not extend an earlier 500ms {setting}"
        );
        assert!(
            run("0", Duration::from_millis(500)).await.is_err(),
            "{after:?}: the budget applies with no earlier {setting}"
        );
        run("0", Duration::from_secs(60))
            .await
            .expect("a guard within its budget commits");
    }
}

/// The tables and partitions of `schema` that `tx` holds a lock on.
async fn locked_tables(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    schema: &str,
) -> Vec<String> {
    sqlx::query_scalar(
        "SELECT DISTINCT class.relname::text
         FROM pg_locks AS locks
         JOIN pg_class AS class ON class.oid = locks.relation
         WHERE locks.pid = pg_backend_pid()
           AND locks.locktype = 'relation'
           AND class.relkind IN ('r', 'p')
           AND class.relnamespace = to_regnamespace($1)
         ORDER BY 1",
    )
    .bind(schema)
    .fetch_all(tx.as_mut())
    .await
    .unwrap()
}

/// Prune truncates ring partitions, and the application decides how long the
/// guard's transaction stays open. So it may keep only the lease partition
/// that its own attempt already holds in the ring.
#[tokio::test]
async fn an_open_guard_locks_no_partition_but_its_own_lease() {
    let db = TestDatabase::queue_storage().await;
    let pool = db.pool();
    for (schema, receipts) in [
        ("guard_locks_receipts", true),
        ("guard_locks_leases", false),
    ] {
        let store = store(pool, schema, receipts).await;
        let claimed = claim_one(pool, &store).await;
        let mut held = pool.begin().await.unwrap();
        assert_eq!(
            guard(&mut held, &store, &claimed, None).await,
            Ok("running".into()),
            "{schema}"
        );
        let expected = if receipts {
            vec![]
        } else {
            let partition: String = sqlx::query_scalar(audited_sql(format!(
                "SELECT class.relname::text FROM {schema}.leases AS lease
                 JOIN pg_class AS class ON class.oid = lease.tableoid WHERE lease.job_id = $1"
            )))
            .bind(claimed.job.id)
            .fetch_one(pool)
            .await
            .unwrap();
            vec![partition]
        };
        assert_eq!(locked_tables(&mut held, schema).await, expected, "{schema}");
        held.rollback().await.unwrap();
    }
}

#[tokio::test]
async fn a_guard_holds_up_parking_of_its_own_attempt_only() {
    let db = TestDatabase::queue_storage().await;
    let pool = db.pool();
    let store = store(pool, "guard_parking", true).await;
    store.configure_ring_parking(pool, true).await.unwrap();
    let guarded = claim_one(pool, &store).await;
    let other = claim_one(pool, &store).await;
    let park = || async {
        // The first call may only move the lane's claim cursor.
        let mut outcome = store.park_attempts(pool, Duration::ZERO).await.unwrap();
        if outcome == AttemptParkOutcome::Blocked {
            outcome = store.park_attempts(pool, Duration::ZERO).await.unwrap();
        }
        outcome
    };

    let mut held = pool.begin().await.unwrap();
    assert_eq!(
        guard(&mut held, &store, &guarded, None).await,
        Ok("running".into())
    );
    assert_eq!(
        park().await,
        AttemptParkOutcome::Parked {
            attempts: 1,
            more: true
        },
        "the other attempt parks and the guarded one is left behind"
    );
    held.commit().await.unwrap();
    assert_eq!(
        park().await,
        AttemptParkOutcome::Parked {
            attempts: 1,
            more: false
        },
        "the guarded attempt parks afterwards"
    );

    // A parked attempt's claim is closed, and the token still names the claim.
    for claimed in [&guarded, &other] {
        let mut held = pool.begin().await.unwrap();
        assert_eq!(
            guard(&mut held, &store, claimed, None).await,
            Ok("running".into())
        );
        assert_eq!(
            locked_tables(&mut held, "guard_parking").await,
            ["leases_1000"]
        );
        let completion = store
            .complete_runtime_batch_isolating(pool, std::slice::from_ref(claimed))
            .await
            .unwrap();
        assert_eq!(completion.contended.len(), 1);
        held.commit().await.unwrap();
        store
            .complete_runtime_batch(pool, std::slice::from_ref(claimed))
            .await
            .unwrap();
        assert_eq!(
            guard_once(pool, &store, claimed, None).await,
            Err("WA001".into())
        );
    }
}
