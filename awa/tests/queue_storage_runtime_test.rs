//! Integration tests for queue_storage runtime flows.
//!
//! These tests exercise the full dispatcher/worker/maintenance wiring with the
//! queue_storage backend enabled.

mod ci_timing;
#[path = "../../awa-model/src/storage_footprint_sql.rs"]
mod storage_footprint_sql;

use awa::model::{
    admin, batch_operations, insert, migrations, storage, AwaError, BatchOperationFilter,
    BatchOperationSpec, GatedRotateOutcome, PromotionLane, PruneOutcome, QueueStorage,
    QueueStorageConfig, RotateOutcome, SkipReason, SpentClaimHeadAdvance, SubmitBatchOperation,
};
use awa::{
    Client, InsertOpts, JobArgs, JobContext, JobError, JobResult, JobRow, JobState, QueueConfig,
    UniqueOpts, Worker,
};
use chrono::{DateTime, Utc};
use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData};
use opentelemetry_sdk::metrics::{InMemoryMetricExporter, SdkMeterProvider};
use serde::{Deserialize, Serialize};
use sqlx::postgres::PgPoolOptions;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::{Mutex, Notify};
use uuid::Uuid;

#[derive(Debug, PartialEq, sqlx::FromRow)]
struct RawReceiptClaimRow {
    ready_slot: i32,
    ready_generation: i64,
    job_id: i64,
    priority: i16,
    attempt: i16,
    run_lease: i64,
    lane_seq: i64,
    claim_slot: i32,
}

/// `AwaMetrics::from_global` reads the process-wide meter provider when a
/// client starts, so tests that install their own provider must not overlap.
static GLOBAL_METRICS_TEST_LOCK: Mutex<()> = Mutex::const_new(());

fn install_in_memory_metrics() -> (InMemoryMetricExporter, SdkMeterProvider) {
    let exporter = InMemoryMetricExporter::default();
    let meter_provider = SdkMeterProvider::builder()
        .with_periodic_exporter(exporter.clone())
        .build();
    opentelemetry::global::set_meter_provider(meter_provider.clone());
    (exporter, meter_provider)
}

fn sum_counter_metric_with_attribute(
    resource_metrics: &[opentelemetry_sdk::metrics::data::ResourceMetrics],
    name: &str,
    attr_name: &str,
    attr_value: &str,
) -> u64 {
    let mut total = 0;
    for rm in resource_metrics {
        for scope_metrics in rm.scope_metrics() {
            for metric in scope_metrics.metrics() {
                if metric.name() != name {
                    continue;
                }
                if let AggregatedMetrics::U64(MetricData::Sum(sum)) = metric.data() {
                    total += sum
                        .data_points()
                        .filter(|dp| {
                            dp.attributes().any(|kv| {
                                kv.key.as_str() == attr_name && kv.value.as_str() == attr_value
                            })
                        })
                        .map(|dp| dp.value())
                        .sum::<u64>();
                }
            }
        }
    }
    total
}

fn base_database_url() -> String {
    std::env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgres://postgres:test@localhost:15432/awa_test".to_string())
}

fn replace_database_name(url: &str, database_name: &str) -> String {
    let (without_query, query_suffix) = match url.split_once('?') {
        Some((prefix, query)) => (prefix, Some(query)),
        None => (url, None),
    };
    let (base, _) = without_query
        .rsplit_once('/')
        .expect("database URL should include a database name");
    let mut out = format!("{base}/{database_name}");
    if let Some(query) = query_suffix {
        out.push('?');
        out.push_str(query);
    }
    out
}

fn validate_database_name(database_name: &str) {
    assert!(
        !database_name.is_empty()
            && database_name
                .chars()
                .all(|ch| ch.is_ascii_alphanumeric() || ch == '_'),
        "queue_storage test database names must use only [A-Za-z0-9_]"
    );
}

/// Every test gets its own database cloned from a once-per-process template,
/// so tests run concurrently without sharing state and without re-running the
/// full migration chain 89 times (which dominated this binary's runtime).
const TEST_DB_PREFIX: &str = "awa_qsrt_";

static TEMPLATE_DB: tokio::sync::OnceCell<String> = tokio::sync::OnceCell::const_new();
static TEST_DB_COUNTER: AtomicU32 = AtomicU32::new(0);

/// Budget of concurrently-open test pool connections. Each test acquires
/// permits equal to its pool's `max_connections`, so the aggregate worst case
/// stays below the Postgres server's default `max_connections = 100`
/// (with headroom for the transient admin/template connections). Uncapped,
/// ~90 parallel tests exhaust the server and fail with `PoolTimedOut`.
const TEST_CONNECTION_BUDGET: u32 = 80;
static TEST_CONNECTION_PERMITS: tokio::sync::Semaphore =
    tokio::sync::Semaphore::const_new(TEST_CONNECTION_BUDGET as usize);

/// Per-test permit floor. Each test runs a full client (dispatcher, workers,
/// maintenance leader); without a floor, small-pool tests admit ~20 runtimes
/// at once and CPU starvation makes wait-for-state assertions time out.
/// Flooring the weight at BUDGET/8 keeps test concurrency near 8 regardless
/// of pool size while still charging big-pool tests their real weight.
const TEST_PERMIT_FLOOR: u32 = TEST_CONNECTION_BUDGET / 8;

/// Held for the duration of a test; dropping it returns the test's connection
/// budget to the pool of permits.
struct TestDbGuard {
    _permit: tokio::sync::SemaphorePermit<'static>,
}

async fn connect_admin_pool() -> sqlx::PgPool {
    let admin_url = replace_database_name(&base_database_url(), "postgres");
    PgPoolOptions::new()
        .max_connections(1)
        .connect(&admin_url)
        .await
        .expect("Failed to connect to admin database for queue_storage tests")
}

async fn ensure_template_database() -> &'static str {
    TEMPLATE_DB
        .get_or_init(|| async {
            let template_name = format!("{TEST_DB_PREFIX}template");
            let admin_pool = connect_admin_pool().await;

            // Drop leftovers from previous runs (including a stale template,
            // so migration changes always take effect). Cargo runs test
            // binaries sequentially and only this binary uses the prefix, so
            // nothing live can match. A previous local run leaves ~90 small
            // databases; dropping them serially costs ~15-20s of the first
            // run on a reused cluster (CI clusters start clean and skip
            // this). Concurrent drops are not worth it: DROP DATABASE
            // serializes server-side and the queued tasks just time out.
            let leftovers: Vec<String> =
                sqlx::query_scalar("SELECT datname FROM pg_database WHERE datname LIKE $1")
                    .bind(format!("{TEST_DB_PREFIX}%"))
                    .fetch_all(&admin_pool)
                    .await
                    .expect("Failed to list leftover queue_storage test databases");
            for leftover in leftovers {
                validate_database_name(&leftover);
                sqlx::raw_sql(&format!("DROP DATABASE IF EXISTS {leftover} WITH (FORCE)"))
                    .execute(&admin_pool)
                    .await
                    .expect("Failed to drop leftover queue_storage test database");
            }

            sqlx::raw_sql(&format!("CREATE DATABASE {template_name}"))
                .execute(&admin_pool)
                .await
                .expect("Failed to create queue_storage template database");
            admin_pool.close().await;

            let template_url = replace_database_name(&base_database_url(), &template_name);
            let template_pool = PgPoolOptions::new()
                .max_connections(4)
                .connect(&template_url)
                .await
                .expect("Failed to connect to queue_storage template database");
            migrations::run(&template_pool)
                .await
                .expect("Failed to run migrations on queue_storage template database");
            // CREATE DATABASE ... TEMPLATE requires the template to have no
            // active connections.
            template_pool.close().await;

            template_name
        })
        .await
}

async fn setup_pool(max_connections: u32) -> (TestDbGuard, sqlx::PgPool) {
    assert!(
        max_connections <= TEST_CONNECTION_BUDGET,
        "test requested a {max_connections}-connection pool, above the \
         {TEST_CONNECTION_BUDGET}-connection test budget — it would deadlock waiting for permits"
    );
    let permit = TEST_CONNECTION_PERMITS
        .acquire_many(max_connections.max(TEST_PERMIT_FLOOR))
        .await
        .expect("test connection semaphore is never closed");
    let template_name = ensure_template_database().await;
    let db_name = format!(
        "{TEST_DB_PREFIX}{}_{}",
        std::process::id(),
        TEST_DB_COUNTER.fetch_add(1, Ordering::SeqCst)
    );
    validate_database_name(&db_name);

    let admin_pool = connect_admin_pool().await;
    let create_sql = format!("CREATE DATABASE {db_name} TEMPLATE {template_name}");
    let mut attempts = 0;
    loop {
        match sqlx::raw_sql(&create_sql).execute(&admin_pool).await {
            Ok(_) => break,
            // 55006: "source database is being accessed by other users" —
            // another test is mid-copy from the same template. Retry.
            Err(sqlx::Error::Database(db_err)) if db_err.code().as_deref() == Some("55006") => {
                attempts += 1;
                assert!(
                    attempts < 600,
                    "gave up cloning queue_storage template database after {attempts} attempts"
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Err(err) => panic!("Failed to create queue_storage test database {db_name}: {err}"),
        }
    }
    admin_pool.close().await;

    let url = replace_database_name(&base_database_url(), &db_name);
    let pool = PgPoolOptions::new()
        .max_connections(max_connections)
        .connect(&url)
        .await
        .expect("Failed to connect to database");
    // Guard first: call sites bind `let (_db_guard, pool) = ...`, and locals
    // drop in reverse declaration order, so the pool handle drops before the
    // permit is released.
    (TestDbGuard { _permit: permit }, pool)
}

#[tokio::test]
async fn test_queue_storage_prepare_schema_completes_with_single_connection_pool() {
    let (_db_guard, pool) = setup_pool(1).await;
    let store =
        QueueStorage::new(QueueStorageConfig::default()).expect("queue storage config is valid");

    tokio::time::timeout(Duration::from_secs(30), store.prepare_schema(&pool))
        .await
        .expect("prepare_schema should not self-starve on a one-connection pool")
        .expect("prepare_schema should succeed");

    assert!(
        storage::queue_storage_schema_ready(&pool, store.schema())
            .await
            .expect("schema readiness query should succeed"),
        "prepared queue-storage schema should be reported as ready"
    );
}

#[tokio::test]
async fn test_queue_storage_prepare_schema_concurrent_startups_serialize() {
    let (_db_guard, pool) = setup_pool(4).await;

    let mut handles = Vec::new();
    for _ in 0..4 {
        let pool = pool.clone();
        handles.push(tokio::spawn(async move {
            let store = QueueStorage::new(QueueStorageConfig::default())
                .expect("queue storage config is valid");
            store.prepare_schema(&pool).await
        }));
    }

    tokio::time::timeout(Duration::from_secs(30), async {
        for handle in handles {
            handle
                .await
                .expect("prepare_schema task should not panic")
                .expect("prepare_schema should succeed");
        }
    })
    .await
    .expect("concurrent prepare_schema calls should not deadlock");

    assert!(
        storage::queue_storage_schema_ready(&pool, "awa")
            .await
            .expect("schema readiness query should succeed"),
        "prepared queue-storage schema should be reported as ready"
    );
}

async fn recreate_store_schema(pool: &sqlx::PgPool, store: &QueueStorage) {
    let drop_sql = format!("DROP SCHEMA IF EXISTS {} CASCADE", store.schema());
    sqlx::query(&drop_sql)
        .execute(pool)
        .await
        .expect("Failed to drop queue_storage schema");
}

async fn reset_shared_awa_state(pool: &sqlx::PgPool) {
    sqlx::query(
        r#"
        TRUNCATE
            awa.jobs_hot,
            awa.scheduled_jobs,
            awa.queue_meta,
            awa.job_unique_claims,
            awa.queue_state_counts,
            awa.job_kind_catalog,
            awa.job_queue_catalog,
            awa.runtime_instances,
            awa.queue_descriptors,
            awa.job_kind_descriptors,
            awa.cron_jobs,
            awa.runtime_storage_backends
        RESTART IDENTITY CASCADE
        "#,
    )
    .execute(pool)
    .await
    .expect("Failed to reset shared awa state for queue_storage tests");
}

async fn insert_runtime_instance(pool: &sqlx::PgPool, capability: &str) -> uuid::Uuid {
    // Default `transition_role` so the inserted runtime satisfies the
    // tightened `enter_mixed_transition` gate (which requires a live
    // queue_storage_target). Tests that assert on canonical-only
    // pre-flight should pass `capability=canonical` here; the gate's
    // canonical-blocker check fires first.
    let role = match capability {
        "canonical" => "auto",
        "canonical_drain_only" => "canonical_drain",
        "queue_storage" => "queue_storage_target",
        _ => "auto",
    };
    let instance_id = uuid::Uuid::new_v4();
    sqlx::query(
        r#"
        INSERT INTO awa.runtime_instances (
            instance_id,
            hostname,
            pid,
            version,
            storage_capability,
            transition_role,
            started_at,
            last_seen_at,
            snapshot_interval_ms,
            healthy,
            postgres_connected,
            poll_loop_alive,
            heartbeat_alive,
            maintenance_alive,
            shutting_down,
            leader,
            global_max_workers,
            queues,
            queue_descriptor_hashes,
            job_kind_descriptor_hashes
        )
        VALUES (
            $1,
            'queue-storage-test',
            1,
            'test',
            $2,
            $3,
            now(),
            now(),
            10000,
            TRUE,
            TRUE,
            TRUE,
            TRUE,
            TRUE,
            FALSE,
            TRUE,
            NULL,
            '[]'::jsonb,
            '{}'::jsonb,
            '{}'::jsonb
        )
        "#,
    )
    .bind(instance_id)
    .bind(capability)
    .bind(role)
    .execute(pool)
    .await
    .expect("Failed to insert runtime instance");
    instance_id
}

async fn activate_queue_storage_transition(pool: &sqlx::PgPool, schema: &str) {
    storage::prepare(
        pool,
        "queue_storage",
        serde_json::json!({ "schema": schema }),
    )
    .await
    .expect("Failed to prepare queue storage transition");
    let gate_runtime = insert_runtime_instance(pool, "queue_storage").await;
    storage::enter_mixed_transition(pool)
        .await
        .expect("Failed to enter mixed transition for queue_storage tests");
    storage::finalize(pool)
        .await
        .expect("Failed to finalize queue storage transition for queue_storage tests");
    sqlx::query("DELETE FROM awa.runtime_instances WHERE instance_id = $1")
        .bind(gate_runtime)
        .execute(pool)
        .await
        .expect("Failed to remove queue storage gate runtime");
}

async fn create_store_with_config(pool: &sqlx::PgPool, config: QueueStorageConfig) -> QueueStorage {
    let store = QueueStorage::new(config).expect("Failed to create queue_storage store");
    recreate_store_schema(pool, &store).await;
    reset_shared_awa_state(pool).await;
    storage::abort(pool)
        .await
        .expect("Failed to reset storage transition state for queue_storage tests");
    store
        .prepare_schema(pool)
        .await
        .expect("Failed to prepare store schema");
    store.reset(pool).await.expect("Failed to reset store");
    activate_queue_storage_transition(pool, store.schema()).await;
    store
}

/// Prune `slot`, retrying while it reports `Blocked` for that slot. Prune takes
/// its locks NOWAIT, so a background session on the slot (autovacuum, or a
/// hosted Postgres's own workers) blocks it; the maintenance loop retries the
/// same way. Any other outcome, or `Blocked` past the deadline, is returned for
/// the caller to assert on.
async fn prune_retrying_blocked(
    store: &QueueStorage,
    pool: &sqlx::PgPool,
    retention: Duration,
    slot: i32,
) -> PruneOutcome {
    let deadline = Instant::now() + ci_timing::scaled_timeout(Duration::from_secs(5));
    loop {
        let outcome = store
            .prune_oldest(pool, retention)
            .await
            .expect("prune_oldest");
        match outcome {
            PruneOutcome::Blocked { slot: blocked }
                if blocked == slot && Instant::now() < deadline =>
            {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            other => return other,
        }
    }
}

async fn create_store(pool: &sqlx::PgPool, schema: &str) -> QueueStorage {
    // Tests that go through this helper exercise the legacy
    // (non-receipts) lease-materialization path. The receipts mode
    // tests construct their own config with `lease_claim_receipts:
    // true`; this helper pins the legacy mode explicitly so it stays
    // pinned across default flips (see ADR-023 Phase 6).
    create_store_with_config(
        pool,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            lease_claim_receipts: false,
            ..Default::default()
        },
    )
    .await
}

async fn run_queue_storage_batch_to_completion(pool: &sqlx::PgPool, operation_id: Uuid) {
    let runner = Uuid::new_v4();
    for _ in 0..100 {
        let outcome = batch_operations::run_one_batch_operation_chunk(pool, runner, 10)
            .await
            .expect("run batch operation chunk");
        if outcome.finalized || !outcome.claimed {
            break;
        }
    }
    let operation = batch_operations::get_batch_operation(pool, operation_id)
        .await
        .expect("get batch operation");
    assert_eq!(
        operation.state,
        batch_operations::BatchOperationState::Completed
    );
}

/// Scan candidate keys until every shard in `[0, shards)` has a
/// representative ordering key that hashes to it. Used by shard
/// fairness / shard-lowering tests so the test setup doesn't depend
/// on which strings happen to route to which shard.
fn build_keys_per_shard(shards: i16) -> std::collections::HashMap<i16, Vec<u8>> {
    let mut keys: std::collections::HashMap<i16, Vec<u8>> = std::collections::HashMap::new();
    for n in 0..1_000_000u64 {
        if keys.len() as i16 == shards {
            break;
        }
        let key = format!("shard-fixture-{n}");
        let shard = awa_model::queue_storage::shard_for_ordering_key(key.as_bytes(), shards);
        keys.entry(shard).or_insert_with(|| key.into_bytes());
    }
    assert_eq!(
        keys.len() as i16,
        shards,
        "test setup should find one key per shard",
    );
    keys
}

async fn attempt_state_count(pool: &sqlx::PgPool, store: &QueueStorage) -> i64 {
    let sql = format!(
        "SELECT count(*)::bigint FROM {}.attempt_state",
        store.schema()
    );
    sqlx::query_scalar::<_, i64>(&sql)
        .fetch_one(pool)
        .await
        .expect("Failed to count attempt_state rows")
}

async fn lease_count(pool: &sqlx::PgPool, store: &QueueStorage) -> i64 {
    let sql = format!("SELECT count(*)::bigint FROM {}.leases", store.schema());
    sqlx::query_scalar::<_, i64>(&sql)
        .fetch_one(pool)
        .await
        .expect("Failed to count leases")
}

async fn lease_claim_count(pool: &sqlx::PgPool, store: &QueueStorage) -> i64 {
    let sql = format!(
        "SELECT count(*)::bigint FROM {}.lease_claims",
        store.schema()
    );
    sqlx::query_scalar::<_, i64>(&sql)
        .fetch_one(pool)
        .await
        .expect("Failed to count lease_claims")
}

async fn lease_claim_batch_count(pool: &sqlx::PgPool, store: &QueueStorage) -> i64 {
    let sql = format!(
        "SELECT count(*)::bigint FROM {}.lease_claim_batches",
        store.schema()
    );
    sqlx::query_scalar::<_, i64>(&sql)
        .fetch_one(pool)
        .await
        .expect("Failed to count lease_claim_batches")
}

/// Count of receipt-backed attempts that are currently "open" — claimed
/// but not yet closed, materialized into a live lease row, or moved to
/// another state table. The runtime derives this set from the partitioned
/// claim ledgers with anti-joins; this helper mirrors that query so
/// test assertions read the same definition the runtime does.
async fn open_receipt_claim_count(pool: &sqlx::PgPool, store: &QueueStorage) -> i64 {
    let schema = store.schema();
    let sql = format!(
        r#"
        WITH claim_items AS (
            SELECT
                claims.claim_slot,
                claims.job_id,
                claims.run_lease,
                claims.receipt_id,
                claims.closed_at
            FROM {schema}.lease_claims AS claims
            UNION ALL
            SELECT
                claim_batches.claim_slot,
                items.job_id,
                items.run_lease,
                items.receipt_id,
                NULL::timestamptz AS closed_at
            FROM {schema}.lease_claim_batches AS claim_batches
            CROSS JOIN LATERAL unnest(
                claim_batches.job_ids,
                claim_batches.run_leases,
                claim_batches.receipt_ids
            ) AS items(job_id, run_lease, receipt_id)
        )
        SELECT count(*)::bigint
        FROM claim_items AS claims
        WHERE claims.closed_at IS NULL
          AND NOT EXISTS (
              SELECT 1 FROM {schema}.lease_claim_closures AS closures
              WHERE closures.claim_slot = claims.claim_slot
                AND closures.job_id = claims.job_id
                AND closures.run_lease = claims.run_lease
          )
          AND NOT EXISTS (
              SELECT 1
              FROM {schema}.lease_claim_closure_batches AS closure_batches
              WHERE closure_batches.claim_slot = claims.claim_slot
                AND closure_batches.receipt_ranges @> claims.receipt_id
          )
          AND NOT EXISTS (
              SELECT 1 FROM {schema}.leases AS lease
              WHERE lease.job_id = claims.job_id
                AND lease.run_lease = claims.run_lease
          )
          AND NOT EXISTS (
              SELECT 1 FROM {schema}.deferred_jobs AS deferred
              WHERE deferred.job_id = claims.job_id
                AND deferred.run_lease = claims.run_lease
          )
          AND NOT EXISTS (
              SELECT 1 FROM {schema}.terminal_jobs AS terminal
              WHERE terminal.job_id = claims.job_id
                AND terminal.run_lease = claims.run_lease
          )
          AND NOT EXISTS (
              SELECT 1 FROM {schema}.dlq_entries AS dlq
              WHERE dlq.job_id = claims.job_id
                AND dlq.run_lease = claims.run_lease
        )
        "#,
    );
    sqlx::query_scalar::<_, i64>(&sql)
        .fetch_one(pool)
        .await
        .expect("Failed to count open receipt claims (derived)")
}

async fn receipt_claim_slot_for_job(pool: &sqlx::PgPool, store: &QueueStorage, job_id: i64) -> i32 {
    let schema = store.schema();
    sqlx::query_scalar(&format!(
        r#"
        SELECT claim_slot
        FROM (
            SELECT claims.claim_slot, claims.job_id, claims.run_lease
            FROM {schema}.lease_claims AS claims
            UNION ALL
            SELECT claim_batches.claim_slot, items.job_id, items.run_lease
            FROM {schema}.lease_claim_batches AS claim_batches
            CROSS JOIN LATERAL unnest(
                claim_batches.job_ids,
                claim_batches.run_leases
            ) AS items(job_id, run_lease)
        ) AS claim_items
        WHERE job_id = $1
        ORDER BY run_lease DESC
        LIMIT 1
        "#
    ))
    .bind(job_id)
    .fetch_one(pool)
    .await
    .expect("read claim_slot from receipt claim evidence")
}

async fn receipt_claim_count_in_child(
    pool: &sqlx::PgPool,
    schema: &str,
    claim_slot: i32,
    job_id: i64,
) -> i64 {
    let claim_child = format!("{schema}.lease_claims_{claim_slot}");
    let claim_batch_child = format!("{schema}.lease_claim_batches_{claim_slot}");
    sqlx::query_scalar(&format!(
        r#"
        SELECT
            (SELECT count(*)::bigint FROM {claim_child} WHERE job_id = $1)
            +
            COALESCE((
                SELECT count(*)::bigint
                FROM {claim_batch_child} AS claim_batches
                CROSS JOIN LATERAL unnest(claim_batches.job_ids) AS items(job_id)
                WHERE items.job_id = $1
            ), 0)
        "#
    ))
    .bind(job_id)
    .fetch_one(pool)
    .await
    .expect("count receipt claim evidence in child")
}

async fn lease_claim_closure_count(pool: &sqlx::PgPool, store: &QueueStorage) -> i64 {
    let sql = format!(
        "SELECT count(*)::bigint FROM {}.lease_claim_closures",
        store.schema()
    );
    sqlx::query_scalar::<_, i64>(&sql)
        .fetch_one(pool)
        .await
        .expect("Failed to count lease_claim_closures")
}

async fn lease_claim_closure_batch_count(pool: &sqlx::PgPool, store: &QueueStorage) -> i64 {
    let sql = format!(
        "SELECT count(*)::bigint FROM {}.lease_claim_closure_batches",
        store.schema()
    );
    sqlx::query_scalar::<_, i64>(&sql)
        .fetch_one(pool)
        .await
        .expect("Failed to count lease_claim_closure_batches")
}

async fn ready_tombstone_count(pool: &sqlx::PgPool, store: &QueueStorage) -> i64 {
    let sql = format!(
        "SELECT count(*)::bigint FROM {}.ready_tombstones",
        store.schema()
    );
    sqlx::query_scalar::<_, i64>(&sql)
        .fetch_one(pool)
        .await
        .expect("Failed to count ready_tombstones")
}

async fn ready_segment_count(pool: &sqlx::PgPool, store: &QueueStorage) -> i64 {
    let sql = format!(
        "SELECT count(*)::bigint FROM {}.ready_segments",
        store.schema()
    );
    sqlx::query_scalar::<_, i64>(&sql)
        .fetch_one(pool)
        .await
        .expect("Failed to count ready_segments")
}

async fn tombstone_ready_job(pool: &sqlx::PgPool, store: &QueueStorage, job_id: i64) {
    let schema = store.schema();
    sqlx::query(&format!(
        r#"
        INSERT INTO {schema}.ready_tombstones (
            ready_slot, ready_generation, queue, priority, enqueue_shard, lane_seq, job_id
        )
        SELECT ready_slot, ready_generation, queue, priority, enqueue_shard, lane_seq, job_id
        FROM {schema}.ready_entries
        WHERE job_id = $1
        ON CONFLICT DO NOTHING
        "#
    ))
    .bind(job_id)
    .execute(pool)
    .await
    .expect("Failed to tombstone ready job");
}

async fn claim_cursor_for(
    pool: &sqlx::PgPool,
    store: &QueueStorage,
    queue: &str,
    priority: i16,
    enqueue_shard: i16,
) -> i64 {
    let schema = store.schema();
    sqlx::query_scalar::<_, i64>(&format!(
        "SELECT {schema}.sequence_next_value(seq_name)
         FROM {schema}.queue_claim_heads
         WHERE queue = $1 AND priority = $2 AND enqueue_shard = $3"
    ))
    .bind(queue)
    .bind(priority)
    .bind(enqueue_shard)
    .fetch_one(pool)
    .await
    .expect("Failed to read claim cursor")
}

fn queue_storage_client<W: Worker + 'static>(
    pool: &sqlx::PgPool,
    queue: &str,
    store_config: QueueStorageConfig,
    worker: W,
) -> Client {
    let deadline_duration = if store_config.lease_claim_receipts {
        Duration::ZERO
    } else {
        QueueConfig::default().deadline_duration
    };
    Client::builder(pool.clone())
        .queue(
            queue,
            QueueConfig {
                max_workers: 4,
                poll_interval: Duration::from_millis(25),
                deadline_duration,
                ..QueueConfig::default()
            },
        )
        .queue_storage(
            store_config,
            Duration::from_secs(60),
            Duration::from_millis(50),
        )
        // Queue-ring and claim-ring prune actually TRUNCATE idle child
        // partitions and fold terminal rows into rollups. Tests assert on
        // retained rows — post-shutdown admin retry / DLQ moves read
        // `done_entries`, and hard-coded lease_claim/closure counts assume
        // those rows survive — so push both rotations past the test's
        // wall-clock window. A 1s queue rotation with 4 slots lets prune
        // reclaim a failed job's terminal row ~4s after it lands, which made
        // every "observe Failed, then act on it" test a race. Tests that
        // exercise rotation/prune directly use an inline builder with a fast
        // cadence or drive `rotate_queues` / `rotate_claims` explicitly.
        .claim_rotate_interval(Duration::from_secs(60))
        .register_worker(worker)
        .promote_interval(Duration::from_millis(25))
        .leader_election_interval(Duration::from_millis(100))
        .leader_check_interval(Duration::from_millis(50))
        .heartbeat_rescue_interval(Duration::from_millis(100))
        .deadline_rescue_interval(Duration::from_millis(100))
        .callback_rescue_interval(Duration::from_millis(25))
        .build()
        .expect("Failed to build queue_storage client")
}

async fn enqueue_job<T: JobArgs>(
    pool: &sqlx::PgPool,
    store: &QueueStorage,
    args: &T,
    opts: InsertOpts,
) -> i64 {
    let queue_names: Vec<String> = if store.queue_stripe_count() > 1 && !opts.queue.contains('#') {
        (0..store.queue_stripe_count())
            .map(|stripe| format!("{}#{stripe}", opts.queue))
            .collect()
    } else {
        vec![opts.queue.clone()]
    };
    let params = [insert::params_with(args, opts.clone()).expect("Failed to build insert params")];
    store
        .enqueue_params_batch(pool, &params)
        .await
        .expect("Failed to enqueue queue_storage job");

    let query = if opts.run_at.is_some() {
        format!(
            "SELECT job_id FROM {}.deferred_jobs WHERE queue = ANY($1) ORDER BY job_id DESC LIMIT 1",
            store.schema()
        )
    } else {
        format!(
            "SELECT job_id FROM {}.ready_entries WHERE queue = ANY($1) ORDER BY job_id DESC LIMIT 1",
            store.schema()
        )
    };

    sqlx::query_scalar::<_, i64>(&query)
        .bind(&queue_names)
        .fetch_one(pool)
        .await
        .expect("Failed to fetch queue_storage job id")
}

async fn wait_for_job_state(
    store: &QueueStorage,
    pool: &sqlx::PgPool,
    job_id: i64,
    target_states: &[JobState],
    timeout: Duration,
) -> JobRow {
    let start = Instant::now();
    let mut last_state = None;

    loop {
        match store.load_job(pool, job_id).await {
            Ok(Some(job)) => {
                last_state = Some(job.state);
                if target_states.contains(&job.state) {
                    return job;
                }
            }
            Ok(None) => {}
            Err(AwaError::Database(sqlx::Error::PoolTimedOut)) => {
                // The runtime tests intentionally run many clients in parallel
                // against small per-test pools. A transient local pool timeout
                // is not a state-machine failure; keep polling until the
                // caller's explicit timeout expires.
            }
            Err(err) => panic!("Failed to load queue_storage job: {err:?}"),
        }

        if start.elapsed() > timeout {
            panic!(
                "Timed out waiting for job {job_id} to reach {:?}; last_state={last_state:?}",
                target_states
            );
        }

        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

async fn wait_for_bool_flag(flag: &AtomicBool, wake: &Notify, timeout: Duration, message: &str) {
    let deadline = Instant::now() + timeout;
    loop {
        if flag.load(Ordering::SeqCst) {
            return;
        }

        let now = Instant::now();
        assert!(now < deadline, "{message}");
        let remaining = deadline.saturating_duration_since(now);
        let _ = tokio::time::timeout(remaining, wake.notified()).await;
    }
}

async fn age_receipt_claim(
    pool: &sqlx::PgPool,
    store: &QueueStorage,
    job_id: i64,
    run_lease: i64,
    age: Duration,
) {
    let age_millis = i64::try_from(age.as_millis()).expect("test receipt age fits in i64 millis");
    sqlx::query(&format!(
        r#"
        WITH aged_rows AS (
            UPDATE {schema}.lease_claims
            SET claimed_at = clock_timestamp() - ($1 * interval '1 millisecond')
            WHERE job_id = $2 AND run_lease = $3
            RETURNING job_id
        ),
        aged_batches AS (
            UPDATE {schema}.lease_claim_batches AS claim_batches
            SET claimed_at = clock_timestamp() - ($1 * interval '1 millisecond')
            WHERE EXISTS (
                SELECT 1
                FROM unnest(claim_batches.job_ids, claim_batches.run_leases) AS items(job_id, run_lease)
                WHERE items.job_id = $2 AND items.run_lease = $3
            )
            RETURNING batch_id
        )
        SELECT (SELECT count(*) FROM aged_rows) + (SELECT count(*) FROM aged_batches)
        "#,
        schema = store.schema()
    ))
    .bind(age_millis)
    .bind(job_id)
    .bind(run_lease)
    .fetch_one(pool)
    .await
    .expect("Failed to age receipt claim for rescue test");
}

async fn age_attempt_heartbeat(
    pool: &sqlx::PgPool,
    store: &QueueStorage,
    job_id: i64,
    run_lease: i64,
    age: Duration,
) {
    let age_millis = i64::try_from(age.as_millis()).expect("test heartbeat age fits in i64 millis");
    sqlx::query(&format!(
        "UPDATE {}.attempt_state
         SET heartbeat_at = clock_timestamp() - ($1 * interval '1 millisecond'),
             updated_at = clock_timestamp()
         WHERE job_id = $2 AND run_lease = $3",
        store.schema()
    ))
    .bind(age_millis)
    .bind(job_id)
    .bind(run_lease)
    .execute(pool)
    .await
    .expect("Failed to age attempt heartbeat for rescue test");
}

async fn wait_for_callback_job(
    store: &QueueStorage,
    pool: &sqlx::PgPool,
    job_id: i64,
    timeout: Duration,
) -> JobRow {
    let start = Instant::now();

    loop {
        if let Some(job) = store
            .load_job(pool, job_id)
            .await
            .expect("Failed to load callback job")
        {
            if job.state == JobState::WaitingExternal && job.callback_id.is_some() {
                return job;
            }
        }

        if start.elapsed() > timeout {
            panic!("Timed out waiting for callback job {job_id} to enter waiting_external");
        }

        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

async fn dlq_count(pool: &sqlx::PgPool, store: &QueueStorage, queue: &str) -> i64 {
    sqlx::query_scalar::<_, i64>(&format!(
        "SELECT count(*)::bigint FROM {}.dlq_entries WHERE queue = $1",
        store.schema()
    ))
    .bind(queue)
    .fetch_one(pool)
    .await
    .expect("Failed to count dlq rows")
}

async fn failed_done_count(pool: &sqlx::PgPool, store: &QueueStorage, queue: &str) -> i64 {
    sqlx::query_scalar::<_, i64>(&format!(
        "SELECT count(*)::bigint FROM {}.done_entries WHERE queue = $1 AND state = 'failed'",
        store.schema()
    ))
    .bind(queue)
    .fetch_one(pool)
    .await
    .expect("Failed to count failed done rows")
}

async fn wait_for_dlq_count(
    pool: &sqlx::PgPool,
    store: &QueueStorage,
    queue: &str,
    expected: i64,
    timeout: Duration,
) {
    let start = Instant::now();

    loop {
        let count = dlq_count(pool, store, queue).await;
        if count == expected {
            return;
        }

        if start.elapsed() > timeout {
            panic!(
                "Timed out waiting for {expected} dlq rows in queue {queue}; last_count={count}",
            );
        }

        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

async fn wait_for_failed_done_count(
    pool: &sqlx::PgPool,
    store: &QueueStorage,
    queue: &str,
    expected: i64,
    timeout: Duration,
) {
    let start = Instant::now();

    loop {
        let count = failed_done_count(pool, store, queue).await;
        if count == expected {
            return;
        }

        if start.elapsed() > timeout {
            panic!(
                "Timed out waiting for {expected} failed done rows in queue {queue}; last_count={count}",
            );
        }

        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

async fn completed_done_count(pool: &sqlx::PgPool, store: &QueueStorage, queue: &str) -> i64 {
    sqlx::query_scalar::<_, i64>(&format!(
        "SELECT count(*)::bigint FROM {}.done_entries WHERE queue = $1 AND state = 'completed'",
        store.schema()
    ))
    .bind(queue)
    .fetch_one(pool)
    .await
    .expect("Failed to count completed done rows")
}

async fn completed_terminal_count(pool: &sqlx::PgPool, store: &QueueStorage, queue: &str) -> i64 {
    sqlx::query_scalar::<_, i64>(&format!(
        "SELECT count(*)::bigint FROM {}.terminal_jobs WHERE queue = $1 AND state = 'completed'",
        store.schema()
    ))
    .bind(queue)
    .fetch_one(pool)
    .await
    .expect("Failed to count completed terminal rows")
}

async fn receipt_completion_batch_count(
    pool: &sqlx::PgPool,
    store: &QueueStorage,
    queue: &str,
) -> i64 {
    sqlx::query_scalar::<_, i64>(&format!(
        "SELECT count(*)::bigint FROM {}.receipt_completion_batches WHERE queue = $1",
        store.schema()
    ))
    .bind(queue)
    .fetch_one(pool)
    .await
    .expect("Failed to count receipt completion batches")
}

async fn receipt_completion_tombstone_count(pool: &sqlx::PgPool, store: &QueueStorage) -> i64 {
    sqlx::query_scalar::<_, i64>(&format!(
        "SELECT count(*)::bigint FROM {}.receipt_completion_tombstones",
        store.schema()
    ))
    .fetch_one(pool)
    .await
    .expect("Failed to count receipt completion tombstones")
}

async fn done_body_columns(
    pool: &sqlx::PgPool,
    store: &QueueStorage,
    job_id: i64,
) -> (
    Option<serde_json::Value>,
    Option<i16>,
    Option<DateTime<Utc>>,
    Option<DateTime<Utc>>,
    Option<serde_json::Value>,
) {
    sqlx::query_as(&format!(
        r#"
        SELECT args, max_attempts, run_at, created_at, payload
        FROM {}.done_entries
        WHERE job_id = $1
        ORDER BY finalized_at DESC
        LIMIT 1
        "#,
        store.schema()
    ))
    .bind(job_id)
    .fetch_one(pool)
    .await
    .expect("Failed to fetch done row body columns")
}

async fn terminal_view_body_columns(
    pool: &sqlx::PgPool,
    store: &QueueStorage,
    job_id: i64,
) -> (
    serde_json::Value,
    i16,
    DateTime<Utc>,
    DateTime<Utc>,
    serde_json::Value,
) {
    sqlx::query_as(&format!(
        r#"
        SELECT args, max_attempts, run_at, created_at, payload
        FROM {}.terminal_jobs
        WHERE job_id = $1
        ORDER BY finalized_at DESC
        LIMIT 1
        "#,
        store.schema()
    ))
    .bind(job_id)
    .fetch_one(pool)
    .await
    .expect("Failed to fetch terminal_jobs view body columns")
}

async fn dlq_reason(pool: &sqlx::PgPool, store: &QueueStorage, job_id: i64) -> String {
    sqlx::query_scalar::<_, String>(&format!(
        "SELECT dlq_reason FROM {}.dlq_entries WHERE job_id = $1 ORDER BY dlq_at DESC LIMIT 1",
        store.schema()
    ))
    .bind(job_id)
    .fetch_one(pool)
    .await
    .expect("Failed to fetch dlq reason")
}

fn failed_unique_insert_opts(queue: &str) -> InsertOpts {
    InsertOpts {
        queue: queue.to_string(),
        unique: Some(awa::UniqueOpts {
            states: 1 << JobState::Failed.bit_position(),
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn available_unique_insert_opts(queue: &str) -> InsertOpts {
    InsertOpts {
        queue: queue.to_string(),
        unique: Some(awa::UniqueOpts {
            states: 1 << JobState::Available.bit_position(),
            ..Default::default()
        }),
        ..Default::default()
    }
}

#[derive(Debug, Serialize, Deserialize, JobArgs)]
struct RetryJob {
    id: i64,
}

struct RetryOnceWorker;

#[async_trait::async_trait]
impl Worker for RetryOnceWorker {
    fn kind(&self) -> &'static str {
        "retry_job"
    }

    async fn perform(&self, ctx: &JobContext) -> Result<JobResult, JobError> {
        if ctx.job.attempt == 1 {
            Ok(JobResult::RetryAfter(Duration::from_millis(50)))
        } else {
            Ok(JobResult::Completed)
        }
    }
}

#[derive(Debug, Serialize, Deserialize, JobArgs)]
struct SnoozeJob {
    id: i64,
}

struct SnoozeOnceWorker {
    seen: Arc<AtomicBool>,
}

#[async_trait::async_trait]
impl Worker for SnoozeOnceWorker {
    fn kind(&self) -> &'static str {
        "snooze_job"
    }

    async fn perform(&self, _ctx: &JobContext) -> Result<JobResult, JobError> {
        if !self.seen.swap(true, Ordering::SeqCst) {
            Ok(JobResult::Snooze(Duration::from_millis(50)))
        } else {
            Ok(JobResult::Completed)
        }
    }
}

#[derive(Debug, Serialize, Deserialize, JobArgs)]
struct CallbackJob {
    id: i64,
}

struct CallbackWorker {
    timeout: Duration,
}

#[async_trait::async_trait]
impl Worker for CallbackWorker {
    fn kind(&self) -> &'static str {
        "callback_job"
    }

    async fn perform(&self, ctx: &JobContext) -> Result<JobResult, JobError> {
        let callback = ctx
            .register_callback(self.timeout)
            .await
            .map_err(JobError::retryable)?;
        Ok(JobResult::WaitForCallback(callback))
    }
}

#[derive(Debug, Serialize, Deserialize, JobArgs)]
struct DlqJob {
    id: i64,
}

struct TerminalFailureWorker;

#[async_trait::async_trait]
impl Worker for TerminalFailureWorker {
    fn kind(&self) -> &'static str {
        "dlq_job"
    }

    async fn perform(&self, _ctx: &JobContext) -> Result<JobResult, JobError> {
        Err(JobError::terminal("boom"))
    }
}

#[derive(Debug, Serialize, Deserialize, JobArgs)]
struct CompleteJob {
    id: i64,
}

#[derive(Clone)]
struct BlockingCompleteWorkerGate {
    release: Arc<Notify>,
    released: Arc<AtomicBool>,
    entered: Arc<AtomicBool>,
    entered_wake: Arc<Notify>,
}

impl BlockingCompleteWorkerGate {
    fn new() -> Self {
        Self {
            release: Arc::new(Notify::new()),
            released: Arc::new(AtomicBool::new(false)),
            entered: Arc::new(AtomicBool::new(false)),
            entered_wake: Arc::new(Notify::new()),
        }
    }

    fn worker(&self) -> BlockingCompleteWorker {
        BlockingCompleteWorker { gate: self.clone() }
    }

    async fn wait_until_entered(&self, timeout: Duration) {
        let deadline = Instant::now() + timeout;
        loop {
            if self.entered.load(Ordering::SeqCst) {
                return;
            }

            let now = Instant::now();
            if now >= deadline {
                panic!("timed out waiting for blocking worker to await release");
            }

            let remaining = deadline.saturating_duration_since(now);
            let _ = tokio::time::timeout(remaining, self.entered_wake.notified()).await;
        }
    }

    fn release(&self) {
        self.released.store(true, Ordering::SeqCst);
        self.release.notify_waiters();
    }
}

struct BlockingCompleteWorker {
    gate: BlockingCompleteWorkerGate,
}

#[async_trait::async_trait]
impl Worker for BlockingCompleteWorker {
    fn kind(&self) -> &'static str {
        "complete_job"
    }

    async fn perform(&self, _ctx: &JobContext) -> Result<JobResult, JobError> {
        self.gate.entered.store(true, Ordering::SeqCst);
        self.gate.entered_wake.notify_waiters();
        loop {
            let notified = self.gate.release.notified();
            if self.gate.released.load(Ordering::SeqCst) {
                break;
            }
            notified.await;
        }
        Ok(JobResult::Completed)
    }
}

struct CompleteWorker;

#[async_trait::async_trait]
impl Worker for CompleteWorker {
    fn kind(&self) -> &'static str {
        "complete_job"
    }

    async fn perform(&self, _ctx: &JobContext) -> Result<JobResult, JobError> {
        Ok(JobResult::Completed)
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_queue_storage_completed_done_row_is_narrow_and_hydrates_from_ready() {
    let (_db_guard, pool) = setup_pool(6).await;
    let queue = "qs_narrow_done_complete";
    let schema = "awa_qs_narrow_done_complete";
    let store = create_store(&pool, schema).await;
    let job_id = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 42 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;

    let claimed = store
        .claim_runtime_batch(&pool, queue, 1, Duration::from_secs(30))
        .await
        .expect("Failed to claim narrow done job");
    let claimed = claimed.into_iter().next().expect("missing claimed job");
    store
        .complete_runtime_batch(&pool, std::slice::from_ref(&claimed))
        .await
        .expect("Failed to complete narrow done job");

    let (args, max_attempts, run_at, created_at, payload) =
        done_body_columns(&pool, &store, job_id).await;
    assert!(
        args.is_none(),
        "ready-backed completed rows should not duplicate args"
    );
    assert!(
        max_attempts.is_none(),
        "ready-backed completed rows should not duplicate max_attempts"
    );
    assert!(
        run_at.is_none(),
        "ready-backed completed rows should not duplicate run_at"
    );
    assert!(
        created_at.is_none(),
        "ready-backed completed rows should not duplicate created_at"
    );
    assert!(
        payload.is_none(),
        "unchanged terminal payload should be elided and hydrated from ready_entries"
    );
    let (view_args, view_max_attempts, view_run_at, view_created_at, view_payload) =
        terminal_view_body_columns(&pool, &store, job_id).await;
    assert_eq!(view_args["id"], serde_json::json!(42));
    assert_eq!(view_max_attempts, claimed.job.max_attempts);
    assert_eq!(view_run_at, claimed.job.run_at);
    assert_eq!(view_created_at, claimed.job.created_at);
    assert_eq!(view_payload, serde_json::json!({}));

    let loaded = store
        .load_job(&pool, job_id)
        .await
        .expect("Failed to load completed narrow done job")
        .expect("completed job should be loadable");
    assert_eq!(loaded.state, JobState::Completed);
    assert_eq!(loaded.args["id"], serde_json::json!(42));
    assert_eq!(loaded.max_attempts, claimed.job.max_attempts);
    assert_eq!(loaded.created_at, claimed.job.created_at);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_queue_storage_claim_runtime_does_not_write_ready_segment_cache() {
    let (_db_guard, pool) = setup_pool(6).await;
    let queue = "qs_claim_segment_cache_cold";
    let schema = "awa_qs_claim_segment_cache_cold";
    let store = create_store(&pool, schema).await;
    enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 42 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;

    sqlx::query(&format!(
        r#"
        UPDATE {schema}.queue_claim_heads
        SET ready_segment_slot = -17,
            ready_segment_generation = -18,
            ready_segment_next_lane_seq = -19
        WHERE queue = $1
        "#
    ))
    .bind(queue)
    .execute(&pool)
    .await
    .expect("seed legacy ready-segment cache sentinels");

    let claimed = store
        .claim_runtime_batch(&pool, queue, 1, Duration::from_secs(30))
        .await
        .expect("Failed to claim cache-free segment job");
    let claimed = claimed.into_iter().next().expect("missing claimed job");

    let (cached_slot, cached_generation, cached_next): (Option<i32>, Option<i64>, Option<i64>) =
        sqlx::query_as(&format!(
            r#"
            SELECT ready_segment_slot, ready_segment_generation, ready_segment_next_lane_seq
            FROM {schema}.queue_claim_heads
            WHERE queue = $1
              AND priority = $2
              AND enqueue_shard = $3
            "#
        ))
        .bind(queue)
        .bind(claimed.claim.priority)
        .bind(claimed.claim.enqueue_shard)
        .fetch_one(&pool)
        .await
        .expect("fetch retained ready segment cache columns");

    assert_eq!(
        (cached_slot, cached_generation, cached_next),
        (Some(-17), Some(-18), Some(-19)),
        "claim routing must not write the retained legacy ready-segment cache columns"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_queue_storage_failed_narrow_done_row_can_retry_from_ready_hydration() {
    let (_db_guard, pool) = setup_pool(6).await;
    let queue = "qs_narrow_done_retry";
    let schema = "awa_qs_narrow_done_retry";
    let store = create_store(&pool, schema).await;
    let job_id = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 77 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;

    let claimed = store
        .claim_runtime_batch(&pool, queue, 1, Duration::from_secs(30))
        .await
        .expect("Failed to claim narrow failed job");
    let claimed = claimed.into_iter().next().expect("missing claimed job");
    store
        .fail_terminal(&pool, job_id, claimed.job.run_lease, "boom", None)
        .await
        .expect("Failed to fail narrow done job")
        .expect("running job should fail");

    let (args, max_attempts, run_at, created_at, payload) =
        done_body_columns(&pool, &store, job_id).await;
    assert!(
        args.is_none(),
        "ready-backed failed rows should not duplicate args"
    );
    assert!(
        max_attempts.is_none(),
        "ready-backed failed rows should not duplicate max_attempts"
    );
    assert!(
        run_at.is_none(),
        "ready-backed failed rows should not duplicate run_at"
    );
    assert!(
        created_at.is_none(),
        "ready-backed failed rows should not duplicate created_at"
    );
    assert!(
        payload.is_some(),
        "failed rows still store terminal payload delta with error history"
    );

    let retried = store
        .retry_job(&pool, job_id)
        .await
        .expect("Failed to retry failed narrow done row")
        .expect("failed narrow done row should retry");
    assert_eq!(retried.state, JobState::Available);
    assert_eq!(retried.args["id"], serde_json::json!(77));
    assert_eq!(retried.max_attempts, claimed.job.max_attempts);
    assert_eq!(retried.created_at, claimed.job.created_at);

    let counts = store
        .queue_counts(&pool, queue)
        .await
        .expect("Failed to count retried queue");
    assert_eq!(
        counts.available, 1,
        "retry must delete the retained terminal backing row before re-enqueue"
    );
    let retried_claims = store
        .claim_runtime_batch(&pool, queue, 10, Duration::from_secs(30))
        .await
        .expect("Failed to claim retried narrow done job");
    assert_eq!(retried_claims.len(), 1);
    assert_eq!(retried_claims[0].job.id, job_id);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_queue_storage_cancel_available_tombstones_and_retains_ready_backing() {
    let (_db_guard, pool) = setup_pool(6).await;
    let queue = "qs_wide_available_cancel";
    let schema = "awa_qs_wide_available_cancel";
    let store = create_store(&pool, schema).await;
    let job_id = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 88 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;

    let cancelled = store
        .cancel_job(&pool, job_id)
        .await
        .expect("Failed to cancel available job")
        .expect("available job should cancel");
    assert_eq!(cancelled.state, JobState::Cancelled);
    assert_eq!(
        ready_tombstone_count(&pool, &store).await,
        1,
        "available cancel should tombstone the ready lane"
    );
    let retained_ready_rows: i64 = sqlx::query_scalar(&format!(
        "SELECT count(*)::bigint FROM {schema}.ready_entries WHERE job_id = $1"
    ))
    .bind(job_id)
    .fetch_one(&pool)
    .await
    .expect("count retained ready row");
    assert_eq!(
        retained_ready_rows, 1,
        "available cancel should retain the ready backing row until queue prune"
    );

    let (args, max_attempts, run_at, created_at, _payload) =
        done_body_columns(&pool, &store, job_id).await;
    assert_eq!(
        args.expect("available-cancel terminal row should retain args")["id"],
        serde_json::json!(88)
    );
    assert!(
        max_attempts.is_some(),
        "available-cancel terminal row should remain wide for direct done_entries readers"
    );
    assert!(
        run_at.is_some(),
        "available-cancel terminal row should remain wide for direct done_entries readers"
    );
    assert!(
        created_at.is_some(),
        "available-cancel terminal row should remain wide for direct done_entries readers"
    );

    let loaded = store
        .load_job(&pool, job_id)
        .await
        .expect("Failed to load cancelled available job")
        .expect("cancelled available job should be loadable");
    assert_eq!(loaded.state, JobState::Cancelled);
    assert_eq!(loaded.args["id"], serde_json::json!(88));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_queue_storage_batch_set_priority_and_move_queue() {
    let (_db_guard, pool) = setup_pool(6).await;
    let source_queue = "qs_batch_source";
    let dest_queue = "qs_batch_dest";
    let schema = "awa_qs_batch_ops";
    let store = create_store(&pool, schema).await;
    sqlx::query("DELETE FROM awa.batch_operations")
        .execute(&pool)
        .await
        .expect("clean batch operations");

    let job_id = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 912 },
        InsertOpts {
            queue: source_queue.to_string(),
            priority: 4,
            ..Default::default()
        },
    )
    .await;

    let set_priority = batch_operations::submit_batch_operation(
        &pool,
        SubmitBatchOperation {
            spec: BatchOperationSpec::SetPriority { priority: 1 },
            filter: BatchOperationFilter {
                queue: Some(source_queue.to_string()),
                ..Default::default()
            },
            submitted_by: Some("test".to_string()),
            allow_all: false,
        },
    )
    .await
    .expect("submit set_priority batch op");
    run_queue_storage_batch_to_completion(&pool, set_priority.id).await;

    let reprioritized = store
        .load_job(&pool, job_id)
        .await
        .expect("load reprioritized job")
        .expect("reprioritized job should exist");
    assert_eq!(reprioritized.priority, 1);
    assert_eq!(
        reprioritized.metadata.get("_awa_original_priority"),
        Some(&serde_json::json!(4))
    );

    let move_queue = batch_operations::submit_batch_operation(
        &pool,
        SubmitBatchOperation {
            spec: BatchOperationSpec::MoveQueue {
                queue: dest_queue.to_string(),
                priority: Some(2),
            },
            filter: BatchOperationFilter {
                ids: Some(vec![job_id]),
                ..Default::default()
            },
            submitted_by: Some("test".to_string()),
            allow_all: false,
        },
    )
    .await
    .expect("submit move_queue batch op");
    run_queue_storage_batch_to_completion(&pool, move_queue.id).await;

    let moved = store
        .load_job(&pool, job_id)
        .await
        .expect("load moved job")
        .expect("moved job should exist");
    assert_eq!(moved.queue, dest_queue);
    assert_eq!(moved.priority, 2);
    assert_eq!(
        moved.metadata.get("_awa_original_queue"),
        Some(&serde_json::json!(source_queue))
    );

    let claimed = store
        .claim_runtime_batch(&pool, dest_queue, 1, Duration::from_secs(30))
        .await
        .expect("claim moved job");
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].job.id, job_id);
    assert_eq!(claimed[0].job.queue, dest_queue);
    assert_eq!(claimed[0].job.priority, 2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_queue_storage_batch_ready_noop_does_not_tombstone() {
    let (_db_guard, pool) = setup_pool(6).await;
    let queue = "qs_batch_noop";
    let schema = "awa_qs_batch_noop";
    let store = create_store(&pool, schema).await;

    let job_id = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 913 },
        InsertOpts {
            queue: queue.to_string(),
            priority: 2,
            ..Default::default()
        },
    )
    .await;

    let moved = store
        .set_priority(&pool, job_id, 2)
        .await
        .expect("set_priority no-op should not fail");
    assert!(!moved, "set_priority to the existing priority is a no-op");

    let tombstones: i64 = sqlx::query_scalar(&format!(
        "SELECT count(*)::bigint FROM {schema}.ready_tombstones WHERE job_id = $1"
    ))
    .bind(job_id)
    .fetch_one(&pool)
    .await
    .expect("count tombstones");
    assert_eq!(tombstones, 0, "no-op must not tombstone the ready row");

    let claimed = store
        .claim_runtime_batch(&pool, queue, 1, Duration::from_secs(30))
        .await
        .expect("claim after no-op");
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].job.id, job_id);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_queue_storage_ready_tombstone_head_advances_claim_cursor() {
    let (_db_guard, pool) = setup_pool(6).await;
    let queue = "qs_tombstone_head";
    let schema = "awa_qs_tombstone_head";
    let store = create_store(&pool, schema).await;
    let job_id = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 901 },
        InsertOpts {
            queue: queue.to_string(),
            priority: 2,
            ..Default::default()
        },
    )
    .await;

    tombstone_ready_job(&pool, &store, job_id).await;
    assert_eq!(ready_tombstone_count(&pool, &store).await, 1);
    assert_eq!(
        store
            .queue_counts(&pool, queue)
            .await
            .expect("queue counts")
            .available,
        0,
        "exact counts must not report tombstoned ready rows as available"
    );

    let claimed: Vec<RawReceiptClaimRow> = sqlx::query_as(&format!(
        "SELECT ready_slot, ready_generation, job_id, priority, attempt, run_lease, lane_seq, claim_slot
         FROM {schema}.claim_ready_runtime($1, $2, $3, $4)"
    ))
    .bind(queue)
    .bind(1_i64)
    .bind(0.0_f64)
    .bind(0.0_f64)
    .fetch_all(&pool)
    .await
    .expect("raw claim over tombstoned head");

    assert!(
        claimed.is_empty(),
        "claim allocator must not emit a tombstoned ready row"
    );
    assert_eq!(
        claim_cursor_for(&pool, &store, queue, 2, 0).await,
        2,
        "a tombstoned head lane is committed spent evidence and should advance the cursor"
    );
    assert_eq!(lease_count(&pool, &store).await, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_queue_storage_ready_tombstone_non_head_does_not_skip_live_prefix() {
    let (_db_guard, pool) = setup_pool(6).await;
    let queue = "qs_tombstone_non_head";
    let schema = "awa_qs_tombstone_non_head";
    let store = create_store(&pool, schema).await;
    let first_id = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 911 },
        InsertOpts {
            queue: queue.to_string(),
            priority: 2,
            ..Default::default()
        },
    )
    .await;
    let second_id = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 912 },
        InsertOpts {
            queue: queue.to_string(),
            priority: 2,
            ..Default::default()
        },
    )
    .await;

    tombstone_ready_job(&pool, &store, second_id).await;
    assert_eq!(ready_tombstone_count(&pool, &store).await, 1);
    assert_eq!(
        store
            .queue_counts(&pool, queue)
            .await
            .expect("queue counts")
            .available,
        1,
        "only the non-tombstoned prefix row should be available"
    );

    let claimed: Vec<RawReceiptClaimRow> = sqlx::query_as(&format!(
        "SELECT ready_slot, ready_generation, job_id, priority, attempt, run_lease, lane_seq, claim_slot
         FROM {schema}.claim_ready_runtime($1, $2, $3, $4)"
    ))
    .bind(queue)
    .bind(2_i64)
    .bind(0.0_f64)
    .bind(0.0_f64)
    .fetch_all(&pool)
    .await
    .expect("raw claim with non-head tombstone");

    assert_eq!(
        claimed.iter().map(|row| row.job_id).collect::<Vec<_>>(),
        vec![first_id],
        "later tombstones must not be claimed and must not suppress an earlier live row"
    );
    assert_eq!(
        claim_cursor_for(&pool, &store, queue, 2, 0).await,
        1,
        "a later tombstone must not move the non-transactional cursor past an earlier live row"
    );
    assert_eq!(lease_count(&pool, &store).await, 1);
}

/// A lane whose claim cursor sits on a rolled-back reservation followed by
/// cancelled, deleted or moved jobs, with further rolled-back reservations
/// between them, still hands out its next live job, and the queue's other
/// lanes keep being claimed.
async fn assert_claim_crosses_rolled_back_reservations_before_spent_rows(receipts: bool) {
    let (_db_guard, pool) = setup_pool(6).await;
    let queue = "qs_gap_spent_head";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: format!("awa_qs_gap_spent_head_{receipts}"),
            queue_slot_count: 4,
            lease_slot_count: 2,
            lease_claim_receipts: receipts,
            ..Default::default()
        },
    )
    .await;
    let first = enqueue_lane(&pool, &store, queue, 2, 1).await;
    let claimed = claim_and_complete(&store, &pool, queue, 1, Duration::ZERO).await;
    assert_eq!(claimed[0].job.id, first[0]);

    for spend in ["cancel", "delete", "move"] {
        let mut spent = Vec::new();
        for _ in 0..2 {
            reserve_and_roll_back(&pool, &store, queue, 2, 1).await;
            let job = enqueue_lane(&pool, &store, queue, 2, 1).await[0];
            match spend {
                "cancel" => {
                    admin::cancel(&pool, job)
                        .await
                        .expect("cancel available job");
                }
                "delete" => {
                    let deleted = sqlx::query("DELETE FROM awa.jobs WHERE id = $1")
                        .bind(job)
                        .execute(&pool)
                        .await
                        .expect("delete available job")
                        .rows_affected();
                    assert_eq!(deleted, 1);
                }
                _ => assert!(store
                    .move_queue(&pool, job, "qs_gap_spent_head_dest", None)
                    .await
                    .expect("move available job")),
            }
            spent.push(job);
        }
        let live = enqueue_lane(&pool, &store, queue, 2, 1).await[0];
        let other_lane = enqueue_lane(&pool, &store, queue, 3, 1).await[0];
        let live_seq = first_lane_seqs(&pool, &store, &[live]).await[0];

        let mut claimed = Vec::new();
        for _ in 0..4 {
            claimed.extend(
                claim_and_complete(&store, &pool, queue, 10, Duration::ZERO)
                    .await
                    .into_iter()
                    .map(|job| job.job.id),
            );
        }
        claimed.sort_unstable();
        assert_eq!(
            claimed,
            vec![live, other_lane],
            "{spend}: the lane's live job and the other lane's job are claimed past {spent:?}"
        );
        assert_eq!(
            claim_cursor(&pool, &store, queue, 2).await,
            live_seq + 1,
            "{spend}: the cursor crosses the gaps and spent rows to the live job"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_claim_crosses_rolled_back_reservations_before_spent_rows_with_receipts() {
    assert_claim_crosses_rolled_back_reservations_before_spent_rows(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_claim_crosses_rolled_back_reservations_before_spent_rows_without_receipts() {
    assert_claim_crosses_rolled_back_reservations_before_spent_rows(false).await;
}

/// Lane positions from a provisioned, empty lane: `R` an insert whose
/// transaction rolls back, `C` a cancelled job, `M` a moved job, `L` a live
/// job. Each case is its own lane; the claims must hand out its live job.
async fn assert_fresh_lane_claims_past_rollbacks_and_spent_rows(receipts: bool) {
    let (_db_guard, pool) = setup_pool(6).await;
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: format!("awa_qs_fresh_gap_{receipts}"),
            queue_slot_count: 4,
            lease_slot_count: 2,
            lease_claim_receipts: receipts,
            ..Default::default()
        },
    )
    .await;
    let cases = [
        ("qs_fresh_gap_rcl", "RCL"),
        ("qs_fresh_gap_rml", "RML"),
        ("qs_fresh_gap_crcl", "CRCL"),
        ("qs_fresh_gap_rcrcl", "RCRCL"),
        ("qs_fresh_gap_crl", "CRL"),
    ];
    for (queue, shape) in cases {
        sqlx::query(&format!(
            "SELECT {}.provision_lane($1, 2::smallint, 0::smallint)",
            store.schema()
        ))
        .bind(queue)
        .execute(&pool)
        .await
        .expect("provision lane");
        let mut live = None;
        for (position, step) in (1_i64..).zip(shape.chars()) {
            match step {
                'R' => {
                    let mut tx = pool.begin().await.expect("begin");
                    insert::insert_with(
                        &mut *tx,
                        &CompleteJob { id: position },
                        InsertOpts {
                            queue: queue.to_string(),
                            priority: 2,
                            ..Default::default()
                        },
                    )
                    .await
                    .expect("insert inside the rolled-back transaction");
                    tx.rollback().await.expect("roll back the insert");
                }
                'C' | 'M' | 'L' => {
                    let job = enqueue_lane(&pool, &store, queue, 2, 1).await[0];
                    assert_eq!(
                        first_lane_seqs(&pool, &store, &[job]).await[0],
                        position,
                        "{shape}: lane position of step {position}"
                    );
                    match step {
                        'C' => {
                            admin::cancel(&pool, job).await.expect("cancel");
                        }
                        'M' => assert!(store
                            .move_queue(&pool, job, "qs_fresh_gap_dest", None)
                            .await
                            .expect("move")),
                        _ => live = Some(job),
                    }
                }
                other => unreachable!("{other}"),
            }
        }
        let live = live.expect("each shape ends with a live job");
        let start = claim_cursor(&pool, &store, queue, 2).await;
        let mut claimed = Vec::new();
        for _ in 0..3 {
            claimed.extend(
                claim_and_complete(&store, &pool, queue, 10, Duration::ZERO)
                    .await
                    .into_iter()
                    .map(|job| job.job.id),
            );
        }
        assert_eq!(
            claimed,
            vec![live],
            "{shape}: three claims from cursor {start} hand out the live job"
        );
        assert_eq!(
            claim_cursor(&pool, &store, queue, 2).await,
            shape.len() as i64 + 1,
            "{shape}: the cursor ends one past the live job"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_fresh_lane_claims_past_rollbacks_and_spent_rows_with_receipts() {
    assert_fresh_lane_claims_past_rollbacks_and_spent_rows(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_fresh_lane_claims_past_rollbacks_and_spent_rows_without_receipts() {
    assert_fresh_lane_claims_past_rollbacks_and_spent_rows(false).await;
}

struct ReceiptRescueWorker {
    release: Arc<tokio::sync::Notify>,
    first_attempt_started: Arc<AtomicBool>,
    first_attempt_start_wake: Arc<tokio::sync::Notify>,
    first_attempt_finished: Arc<AtomicBool>,
    first_attempt_wake: Arc<tokio::sync::Notify>,
}

#[async_trait::async_trait]
impl Worker for ReceiptRescueWorker {
    fn kind(&self) -> &'static str {
        "complete_job"
    }

    async fn perform(&self, ctx: &JobContext) -> Result<JobResult, JobError> {
        if ctx.job.attempt > 1 {
            return Ok(JobResult::Completed);
        }
        self.first_attempt_started.store(true, Ordering::SeqCst);
        self.first_attempt_start_wake.notify_waiters();
        self.release.notified().await;
        self.first_attempt_finished.store(true, Ordering::SeqCst);
        self.first_attempt_wake.notify_one();
        Ok(JobResult::Completed)
    }
}

struct ProgressRescueWorker;

#[async_trait::async_trait]
impl Worker for ProgressRescueWorker {
    fn kind(&self) -> &'static str {
        "heartbeat_rescue_job"
    }

    async fn perform(&self, ctx: &JobContext) -> Result<JobResult, JobError> {
        if ctx.job.attempt == 1 {
            ctx.set_progress(10, "started");
            ctx.flush_progress().await.map_err(JobError::retryable)?;
            let started = Instant::now();
            loop {
                if ctx.is_cancelled() {
                    break;
                }
                if started.elapsed() > Duration::from_secs(30) {
                    return Err(JobError::terminal(
                        "progress rescue did not cancel stale attempt",
                    ));
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            Ok(JobResult::Completed)
        } else {
            Ok(JobResult::Completed)
        }
    }
}

#[derive(Debug, Serialize, Deserialize, JobArgs)]
struct HeartbeatRescueJob {
    id: i64,
}

struct StaleHeartbeatWorker;

#[async_trait::async_trait]
impl Worker for StaleHeartbeatWorker {
    fn kind(&self) -> &'static str {
        "heartbeat_rescue_job"
    }

    async fn perform(&self, ctx: &JobContext) -> Result<JobResult, JobError> {
        if ctx.job.attempt == 1 {
            let started = Instant::now();
            loop {
                if ctx.is_cancelled() {
                    break;
                }
                if started.elapsed() > Duration::from_secs(5) {
                    return Err(JobError::terminal(
                        "heartbeat rescue did not cancel stale attempt",
                    ));
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
            Ok(JobResult::RetryAfter(Duration::from_millis(50)))
        } else {
            Ok(JobResult::Completed)
        }
    }
}

#[derive(Debug, Serialize, Deserialize, JobArgs)]
struct MultiClientJob {
    id: i64,
}

struct MultiClientTrackingWorker {
    seen: Arc<Mutex<HashSet<i64>>>,
    saw_duplicate: Arc<AtomicBool>,
}

#[async_trait::async_trait]
impl Worker for MultiClientTrackingWorker {
    fn kind(&self) -> &'static str {
        "multi_client_job"
    }

    async fn perform(&self, ctx: &JobContext) -> Result<JobResult, JobError> {
        let mut seen = self.seen.lock().await;
        if !seen.insert(ctx.job.id) {
            self.saw_duplicate.store(true, Ordering::SeqCst);
        }
        drop(seen);

        tokio::time::sleep(Duration::from_millis(10)).await;
        Ok(JobResult::Completed)
    }
}

#[derive(Debug, Serialize, Deserialize, JobArgs)]
struct GracefulRestartJob {
    id: i64,
}

#[derive(Debug, Serialize, Deserialize, JobArgs)]
struct GracefulRestartFollowUp {
    id: i64,
}

/// The first execution reports its attempt and returns `Completed` once
/// shutdown signals cancellation; later executions complete at once.
#[derive(Clone, Default)]
struct GracefulRestartWorker {
    executions: Arc<AtomicU32>,
    first_attempt: Arc<std::sync::Mutex<Option<(i64, i64)>>>,
    entered: Arc<Notify>,
}

#[async_trait::async_trait]
impl Worker for GracefulRestartWorker {
    fn kind(&self) -> &'static str {
        "graceful_restart_job"
    }

    async fn perform(&self, ctx: &JobContext) -> Result<JobResult, JobError> {
        if self.executions.fetch_add(1, Ordering::SeqCst) > 0 {
            return Ok(JobResult::Completed);
        }
        *self.first_attempt.lock().expect("first attempt") = Some((ctx.job.id, ctx.job.run_lease));
        self.entered.notify_one();
        while !ctx.is_cancelled() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        Ok(JobResult::Completed)
    }
}

/// A runtime on its own tokio runtime and pool, so stopping it after a
/// graceful shutdown drops whatever the client left running, as a process
/// exit does.
struct ProcessHost {
    runtime: tokio::runtime::Runtime,
    client: Arc<Client>,
}

impl ProcessHost {
    async fn start(
        options: sqlx::postgres::PgConnectOptions,
        build: impl FnOnce(sqlx::PgPool) -> Client + Send + 'static,
    ) -> Self {
        tokio::task::spawn_blocking(move || {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()
                .expect("build process runtime");
            let client = runtime.block_on(async move {
                let pool = PgPoolOptions::new()
                    .max_connections(6)
                    .connect_with(options)
                    .await
                    .expect("connect process pool");
                let client = build(pool);
                client.start().await.expect("start process client");
                client
            });
            Self {
                runtime,
                client: Arc::new(client),
            }
        })
        .await
        .expect("start process host")
    }

    async fn exit_gracefully(self, timeout: Duration) {
        let client = self.client.clone();
        self.runtime
            .spawn(async move { client.shutdown(timeout).await })
            .await
            .expect("graceful shutdown");
        tokio::task::spawn_blocking(move || self.runtime.shutdown_background())
            .await
            .expect("stop process runtime");
    }
}

/// A graceful shutdown must finalize every attempt whose handler returned
/// during the drain. Finalization used to run detached from the drain, so a
/// process that exited after `shutdown` returned could drop it: the attempt
/// stayed open with no heartbeat and stale-heartbeat rescue ran the completed
/// job again. A held receipt-attempt lock keeps this attempt's finalize in
/// flight while shutdown drains, which the detached version did not wait for.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_graceful_shutdown_finalizes_returned_attempts() {
    // Each host below opens its own pool of 6, and only one runs at a time.
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_graceful_restart";
    let store_config = QueueStorageConfig {
        schema: "awa_qs_graceful_restart".to_string(),
        ..Default::default()
    };
    let store = create_store_with_config(&pool, store_config.clone()).await;
    let job_id = enqueue_job(
        &pool,
        &store,
        &GracefulRestartJob { id: 1 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;

    let worker = GracefulRestartWorker::default();
    let options = (*pool.connect_options()).clone();
    let build = |worker: GracefulRestartWorker, store_config: QueueStorageConfig| {
        move |pool: sqlx::PgPool| {
            Client::builder(pool)
                .queue(
                    queue,
                    QueueConfig {
                        max_workers: 2,
                        poll_interval: Duration::from_millis(25),
                        deadline_duration: Duration::ZERO,
                        ..QueueConfig::default()
                    },
                )
                .queue_storage(
                    store_config,
                    Duration::from_secs(60),
                    Duration::from_millis(50),
                )
                .claim_rotate_interval(Duration::from_secs(60))
                .register_worker(worker)
                // The follow-up's queue is not served; it only routes the
                // completion through a transaction of its own.
                .on_completed_enqueue::<GracefulRestartJob, GracefulRestartFollowUp, _>(
                    |args, _job| GracefulRestartFollowUp { id: args.id },
                )
                .heartbeat_interval(Duration::from_millis(100))
                .heartbeat_staleness(ci_timing::scaled_staleness(Duration::from_secs(1)))
                .heartbeat_rescue_interval(Duration::from_millis(100))
                .promote_interval(Duration::from_millis(25))
                .leader_election_interval(Duration::from_millis(100))
                .leader_check_interval(Duration::from_millis(50))
                .build()
                .expect("build graceful restart client")
        }
    };

    let host =
        ProcessHost::start(options.clone(), build(worker.clone(), store_config.clone())).await;
    tokio::time::timeout(
        ci_timing::scaled_timeout(Duration::from_secs(10)),
        worker.entered.notified(),
    )
    .await
    .expect("the job should start");
    let (attempt_job_id, run_lease) = worker
        .first_attempt
        .lock()
        .expect("first attempt")
        .expect("first attempt recorded");
    assert_eq!(attempt_job_id, job_id);

    let mut lock_holder = pool.acquire().await.expect("lock connection");
    sqlx::query(
        "SELECT pg_catalog.pg_advisory_lock(pg_catalog.hashtextextended(
             format('awa.receipt.complete:%s:%s', $1::bigint, $2::bigint), 0))",
    )
    .bind(job_id)
    .bind(run_lease)
    .execute(&mut *lock_holder)
    .await
    .expect("hold the attempt's finalize lock");

    let exit =
        tokio::spawn(host.exit_gracefully(ci_timing::scaled_timeout(Duration::from_secs(10))));
    tokio::time::sleep(Duration::from_millis(500)).await;
    sqlx::query(
        "SELECT pg_catalog.pg_advisory_unlock(pg_catalog.hashtextextended(
             format('awa.receipt.complete:%s:%s', $1::bigint, $2::bigint), 0))",
    )
    .bind(job_id)
    .bind(run_lease)
    .execute(&mut *lock_holder)
    .await
    .expect("release the attempt's finalize lock");
    drop(lock_holder);
    exit.await.expect("graceful exit");

    let after_exit = store
        .load_job(&pool, job_id)
        .await
        .expect("load job")
        .expect("job row");

    // A later runtime rescues anything the exit left open.
    let rescuer = ProcessHost::start(options, build(worker.clone(), store_config)).await;
    let finished = wait_for_job_state(
        &store,
        &pool,
        job_id,
        &[JobState::Completed],
        ci_timing::scaled_timeout(Duration::from_secs(15)),
    )
    .await;
    rescuer
        .exit_gracefully(ci_timing::scaled_timeout(Duration::from_secs(10)))
        .await;

    assert_eq!(
        (after_exit.state, after_exit.run_lease),
        (JobState::Completed, run_lease),
        "graceful shutdown returned before the completed attempt was finalized"
    );
    assert_eq!(
        (worker.executions.load(Ordering::SeqCst), finished.run_lease),
        (1, run_lease),
        "the job ran again after a graceful shutdown"
    );
}

#[derive(Debug, Serialize, Deserialize, JobArgs)]
struct FinalizeBacklogJob {
    n: i64,
}

/// Stalling durable completion must backpressure claiming rather than grow
/// detached tasks holding job payloads. Release the locks and verify that
/// every job completes once.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_runtime_stops_claiming_while_finalization_is_stalled() {
    assert_claiming_stops_while_finalization_is_stalled(
        "qs_finalize_backlog",
        "awa_qs_finalize_backlog",
        true,
    )
    .await;
}

/// The same bound holds when completion deletes materialized leases and
/// writes terminal rows instead of closing receipt claims.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_lease_runtime_stops_claiming_while_finalization_is_stalled() {
    assert_claiming_stops_while_finalization_is_stalled(
        "qs_finalize_backlog_leases",
        "awa_qs_finalize_backlog_leases",
        false,
    )
    .await;
}

/// Lifecycle hooks run under the finalizer bound: while a hook does not
/// return, claiming stops at that bound instead of accumulating hook tasks,
/// and every job completes once the hooks return.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_slow_lifecycle_hook_holds_back_claiming() {
    const FINALIZER_CAPACITY: usize = 1_024;
    const WORKERS: u32 = 64;
    const JOBS: i64 = 1_600;
    let queue = "qs_slow_lifecycle_hook";
    let (_db_guard, pool) = setup_pool(10).await;
    let store_config = QueueStorageConfig {
        schema: "awa_qs_slow_lifecycle_hook".to_string(),
        ..Default::default()
    };
    let store = create_store_with_config(&pool, store_config.clone()).await;
    for first in (0..JOBS).step_by(500) {
        let params: Vec<_> = (first..(first + 500).min(JOBS))
            .map(|n| {
                insert::params_with(
                    &FinalizeBacklogJob { n },
                    InsertOpts {
                        queue: queue.to_string(),
                        ..Default::default()
                    },
                )
                .expect("params")
            })
            .collect();
        store
            .enqueue_params_batch(&pool, &params)
            .await
            .expect("enqueue backlog");
    }

    let (open_hooks, hooks_open) = tokio::sync::watch::channel(false);
    let runs = Arc::new(AtomicUsize::new(0));
    let recorded = runs.clone();
    let client = Client::builder(pool.clone())
        .queue(
            queue,
            QueueConfig {
                max_workers: WORKERS,
                poll_interval: Duration::from_millis(10),
                deadline_duration: Duration::ZERO,
                claim_batch_size: WORKERS as usize,
                ..QueueConfig::default()
            },
        )
        .queue_storage(
            store_config,
            Duration::from_secs(60),
            Duration::from_millis(50),
        )
        .claim_rotate_interval(Duration::from_secs(60))
        .register::<FinalizeBacklogJob, _, _>(move |_, _| {
            recorded.fetch_add(1, Ordering::SeqCst);
            async { Ok(JobResult::Completed) }
        })
        .on_event::<FinalizeBacklogJob, _, _>(move |_| {
            let mut hooks_open = hooks_open.clone();
            async move {
                let _ = hooks_open.wait_for(|open| *open).await;
            }
        })
        .heartbeat_staleness(Duration::from_secs(300))
        .leader_election_interval(Duration::from_millis(100))
        .leader_check_interval(Duration::from_millis(50))
        .build()
        .expect("build slow hook client");
    client.start().await.expect("start slow hook client");

    let limit = FINALIZER_CAPACITY + WORKERS as usize;
    let deadline = Instant::now() + ci_timing::scaled_timeout(Duration::from_secs(30));
    let mut last = (0, Instant::now());
    let started_while_blocked = loop {
        let started = runs.load(Ordering::SeqCst);
        if started > limit {
            break started;
        }
        if started != last.0 {
            last = (started, Instant::now());
        } else if started > 0 && last.1.elapsed() >= Duration::from_secs(5) {
            break started;
        }
        assert!(
            Instant::now() < deadline,
            "claiming neither stopped nor passed {limit}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    };

    open_hooks.send(true).expect("open the hooks");
    let deadline = Instant::now() + ci_timing::scaled_timeout(Duration::from_secs(60));
    while completed_terminal_count(&pool, &store, queue).await < JOBS {
        assert!(Instant::now() < deadline, "the backlog did not drain");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    client.shutdown(Duration::from_secs(10)).await;

    assert!(
        started_while_blocked <= limit,
        "{started_while_blocked} jobs started while lifecycle hooks were blocked; \
         at most {limit} may occupy finalizer slots or hold a worker"
    );
    assert_eq!(runs.load(Ordering::SeqCst) as i64, JOBS);
}

async fn assert_claiming_stops_while_finalization_is_stalled(
    queue: &str,
    schema: &str,
    lease_claim_receipts: bool,
) {
    // The default completion pipeline: one shard of 512-job batches, one
    // batch in flight and one queued.
    const FINALIZER_CAPACITY: usize = 1_024;
    const WORKERS: u32 = 64;
    const JOBS: i64 = 1_600;
    let (_db_guard, pool) = setup_pool(10).await;
    let store_config = QueueStorageConfig {
        schema: schema.to_string(),
        lease_claim_receipts,
        ..Default::default()
    };
    let store = create_store_with_config(&pool, store_config.clone()).await;
    for first in (0..JOBS).step_by(500) {
        let params: Vec<_> = (first..(first + 500).min(JOBS))
            .map(|n| {
                insert::params_with(
                    &FinalizeBacklogJob { n },
                    InsertOpts {
                        queue: queue.to_string(),
                        ..Default::default()
                    },
                )
                .expect("params")
            })
            .collect();
        store
            .enqueue_params_batch(&pool, &params)
            .await
            .expect("enqueue backlog");
    }

    let mut stall = pool.begin().await.expect("begin stall transaction");
    if lease_claim_receipts {
        // Every job's completion lock: a batch leaves out an attempt whose
        // lock another transaction holds, so holding only some of them would
        // stall only those attempts.
        let first_jobs: Vec<i64> = sqlx::query_scalar(&format!(
            "SELECT job_id FROM {}.ready_entries WHERE queue = $1 ORDER BY lane_seq LIMIT $2",
            store.schema()
        ))
        .bind(queue)
        .bind(JOBS)
        .fetch_all(&pool)
        .await
        .expect("first jobs");
        sqlx::query(
            "SELECT pg_catalog.pg_advisory_xact_lock(pg_catalog.hashtextextended(
                 format('awa.receipt.complete:%s:%s', job_id, 1), 0))
             FROM unnest($1::bigint[]) AS job_id",
        )
        .bind(&first_jobs)
        .execute(stall.as_mut())
        .await
        .expect("stall the first jobs' finalization");
    } else {
        sqlx::query(&format!(
            "LOCK TABLE {}.done_entries IN SHARE MODE",
            store.schema()
        ))
        .execute(stall.as_mut())
        .await
        .expect("stall terminal writes");
    }

    let runs: Arc<std::sync::Mutex<HashMap<i64, u32>>> = Arc::default();
    let recorded = runs.clone();
    let client = Client::builder(pool.clone())
        .queue(
            queue,
            QueueConfig {
                max_workers: WORKERS,
                poll_interval: Duration::from_millis(10),
                deadline_duration: Duration::ZERO,
                claim_batch_size: WORKERS as usize,
                ..QueueConfig::default()
            },
        )
        .queue_storage(
            store_config,
            Duration::from_secs(60),
            Duration::from_millis(50),
        )
        .claim_rotate_interval(Duration::from_secs(60))
        .register::<FinalizeBacklogJob, _, _>(move |_, ctx| {
            *recorded
                .lock()
                .expect("runs")
                .entry(ctx.job.id)
                .or_insert(0) += 1;
            async { Ok(JobResult::Completed) }
        })
        .heartbeat_staleness(Duration::from_secs(300))
        .leader_election_interval(Duration::from_millis(100))
        .leader_check_interval(Duration::from_millis(50))
        .build()
        .expect("build finalize backlog client");
    client.start().await.expect("start finalize backlog client");

    // Wait for claiming to stop, or to run past the bound. A fixed runtime
    // can never pass it, so a pause in claiming only weakens the check.
    let limit = FINALIZER_CAPACITY + WORKERS as usize;
    let deadline = Instant::now() + ci_timing::scaled_timeout(Duration::from_secs(30));
    let mut last = (0, Instant::now());
    let started_while_stalled = loop {
        let started = runs.lock().expect("runs").len();
        if started > limit {
            break started;
        }
        if started != last.0 {
            last = (started, Instant::now());
        } else if started > 0 && last.1.elapsed() >= Duration::from_secs(5) {
            break started;
        }
        assert!(
            Instant::now() < deadline,
            "claiming neither stopped nor passed {limit}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    };

    stall
        .rollback()
        .await
        .expect("release the stalled finalization");
    let deadline = Instant::now() + ci_timing::scaled_timeout(Duration::from_secs(60));
    while completed_terminal_count(&pool, &store, queue).await < JOBS {
        assert!(Instant::now() < deadline, "the backlog did not drain");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    client.shutdown(Duration::from_secs(10)).await;

    assert!(
        started_while_stalled <= limit,
        "{started_while_stalled} jobs started while finalization was stalled; \
         at most {limit} may occupy finalizer slots or hold a worker"
    );
    let runs = runs.lock().expect("runs");
    assert_eq!(runs.len() as i64, JOBS);
    assert!(
        runs.values().all(|count| *count == 1),
        "a job ran more than once"
    );
}

/// A finished attempt keeps heartbeating until its finalize is over, so a
/// finalize that waits behind a stalled completion batcher for several
/// staleness windows is not mistaken for a dead worker and run again.
/// An independent trigger gate stalls a completion after it has acquired all
/// of its attempts' locks. That batch remains protected from rescue while
/// every other finished attempt must still be heartbeated.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_finalizing_attempts_keep_heartbeating_through_a_stalled_finalize() {
    const WORKERS: u32 = 64;
    const JOBS: i64 = 1_600;
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_finalize_heartbeat";
    let store_config = QueueStorageConfig {
        schema: "awa_qs_finalize_heartbeat".to_string(),
        ..Default::default()
    };
    let store = create_store_with_config(&pool, store_config.clone()).await;
    for first in (0..JOBS).step_by(500) {
        let params: Vec<_> = (first..(first + 500).min(JOBS))
            .map(|n| {
                insert::params_with(
                    &FinalizeBacklogJob { n },
                    InsertOpts {
                        queue: queue.to_string(),
                        ..Default::default()
                    },
                )
                .expect("params")
            })
            .collect();
        store
            .enqueue_params_batch(&pool, &params)
            .await
            .expect("enqueue backlog");
    }

    // The trigger runs after the completer owns every attempt lock in its
    // flush. Holding an attempt lock directly would suppress its heartbeat
    // before completion owns it, racing rescue when the test unlocks it.
    sqlx::raw_sql(&format!(
        r#"
        CREATE FUNCTION {schema}.hold_completion_for_heartbeat_test() RETURNS trigger
        LANGUAGE plpgsql AS $$
        BEGIN
            IF NEW.outcome = 'completed' THEN
                PERFORM pg_catalog.pg_advisory_xact_lock(
                    pg_catalog.hashtextextended('awa.test.finalize-heartbeat-gate', 0)
                );
            END IF;
            RETURN NEW;
        END
        $$;
        CREATE TRIGGER hold_completion_for_heartbeat_test
        BEFORE INSERT ON {schema}.lease_claim_closure_batches
        FOR EACH ROW EXECUTE FUNCTION {schema}.hold_completion_for_heartbeat_test();
        "#,
        schema = store.schema(),
    ))
    .execute(&pool)
    .await
    .expect("install the completion gate");
    let mut lock_holder = pool.acquire().await.expect("lock connection");
    let lock_holder_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&mut *lock_holder)
        .await
        .expect("gate holder PID");
    sqlx::query(
        "SELECT pg_catalog.pg_advisory_lock(
             pg_catalog.hashtextextended('awa.test.finalize-heartbeat-gate', 0))",
    )
    .execute(&mut *lock_holder)
    .await
    .expect("hold the independent completion gate");

    // Sequential heartbeat chunks can need several WAL-sync round trips
    // under contention. Allow margin for those writes while blocking the
    // completion for four full staleness windows below.
    let staleness = ci_timing::scaled_staleness(Duration::from_secs(5));
    let runs: Arc<std::sync::Mutex<HashMap<i64, u32>>> = Arc::default();
    let recorded = runs.clone();
    let client = Client::builder(pool.clone())
        .queue(
            queue,
            QueueConfig {
                max_workers: WORKERS,
                poll_interval: Duration::from_millis(10),
                deadline_duration: Duration::ZERO,
                claim_batch_size: WORKERS as usize,
                ..QueueConfig::default()
            },
        )
        .queue_storage(
            store_config,
            Duration::from_secs(60),
            Duration::from_millis(50),
        )
        .claim_rotate_interval(Duration::from_secs(60))
        .register::<FinalizeBacklogJob, _, _>(move |_, ctx| {
            *recorded
                .lock()
                .expect("runs")
                .entry(ctx.job.id)
                .or_insert(0) += 1;
            async { Ok(JobResult::Completed) }
        })
        .heartbeat_interval(staleness / 5)
        .heartbeat_staleness(staleness)
        .heartbeat_rescue_interval(Duration::from_millis(100))
        .leader_election_interval(Duration::from_millis(100))
        .leader_check_interval(Duration::from_millis(50))
        .build()
        .expect("build finalize heartbeat client");
    client
        .start()
        .await
        .expect("start finalize heartbeat client");

    // Hold the stall for several staleness windows once claiming has stopped.
    let deadline = Instant::now() + ci_timing::scaled_timeout(Duration::from_secs(30));
    loop {
        let completion_at_gate: bool = sqlx::query_scalar(
            "SELECT EXISTS (
                 SELECT 1 FROM pg_stat_activity
                 WHERE datname = current_database()
                   AND wait_event = 'advisory'
                   AND $1 = ANY(pg_catalog.pg_blocking_pids(pid))
             )",
        )
        .bind(lock_holder_pid)
        .fetch_one(&pool)
        .await
        .expect("observe the completion gate");
        if completion_at_gate && runs.lock().expect("runs").len() >= WORKERS as usize * 2 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the runtime did not queue attempts behind the completion gate"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    tokio::time::sleep(staleness * 4).await;

    sqlx::query("SELECT pg_catalog.pg_advisory_unlock_all()")
        .execute(&mut *lock_holder)
        .await
        .expect("release the stalled finalization");
    drop(lock_holder);
    let deadline = Instant::now() + ci_timing::scaled_timeout(Duration::from_secs(60));
    while completed_terminal_count(&pool, &store, queue).await < JOBS {
        assert!(Instant::now() < deadline, "the backlog did not drain");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    client.shutdown(Duration::from_secs(10)).await;

    let runs = runs.lock().expect("runs");
    assert_eq!(runs.len() as i64, JOBS);
    let rerun: Vec<_> = runs
        .iter()
        .filter(|(_, count)| **count > 1)
        .take(5)
        .collect();
    assert!(rerun.is_empty(), "jobs ran more than once: {rerun:?}");
}

/// ADR-023 claim-ring control-plane smoke test. Exercises
/// `rotate_claims`, the busy-check, and `prune_oldest_claims` on an
/// empty schema: rotate cycles through every slot, prune is a noop
/// when nothing's been written, install + reset leaves the ring
/// seeded correctly. The end-to-end test
/// `test_claim_ring_rotate_and_prune_under_load` covers the busy-path.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_claim_ring_rotates_and_prunes_empty() {
    let (_db_guard, pool) = setup_pool(4).await;
    let schema = "awa_qs_claim_ring";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            claim_slot_count: 4,
            ..Default::default()
        },
    )
    .await;

    // Seeded state: current_slot = 0, generation = 0, slot_count = 4.
    let (initial_slot, initial_gen, initial_count): (i32, i64, i32) = sqlx::query_as(&format!(
        "SELECT current_slot, generation, slot_count FROM {schema}.claim_ring_state WHERE singleton"
    ))
    .fetch_one(&pool)
    .await
    .expect("read initial claim ring state");
    assert_eq!(initial_slot, 0);
    assert_eq!(initial_gen, 0);
    assert_eq!(initial_count, 4);

    let slot_rows: Vec<(i32, i64)> = sqlx::query_as(&format!(
        "SELECT slot, generation FROM {schema}.claim_ring_slots ORDER BY slot"
    ))
    .fetch_all(&pool)
    .await
    .expect("read initial claim ring slot rows");
    assert_eq!(
        slot_rows,
        vec![(0, 0), (1, -1), (2, -1), (3, -1)],
        "seeded slot table should have one open slot and the rest uninitialized"
    );

    // Rotate four times — should advance cursor 0 -> 1 -> 2 -> 3 -> 0,
    // generation 0 -> 1 -> 2 -> 3 -> 4. Empty partitions make the
    // busy-check trivially pass.
    for step in 1..=4_i64 {
        let outcome = store
            .rotate_claims(&pool)
            .await
            .expect("rotate_claims should succeed");
        let expected_slot = (step % 4) as i32;
        match outcome {
            RotateOutcome::Rotated { slot, generation } => {
                assert_eq!(slot, expected_slot, "slot at step {step}");
                assert_eq!(generation, step, "generation at step {step}");
            }
            other => panic!("rotate_claims step {step} unexpected outcome: {other:?}"),
        }
    }

    // On a schema with no claims written yet, prune either noops
    // (oldest_initialized_ring_slot returns None) or TRUNCATEs an
    // already-empty partition (Pruned) — both are legitimate. What we
    // must NOT see is SkippedActive (would mean the safety check
    // reported an open claim where none exists) or Blocked.
    let prune = prune_ring_retrying_blocked(&store, &pool, PruneRing::Claim, 1).await;
    assert!(
        matches!(prune, PruneOutcome::Noop | PruneOutcome::Pruned { .. }),
        "prune_oldest_claims on untouched ring must be Noop or Pruned, got {prune:?}"
    );

    // reset() re-seeds the ring to the initial shape — claim_ring_state
    // back to (0, 0, N), claim_ring_slots back to one-open-rest-uninit.
    store.reset(&pool).await.expect("reset should succeed");
    let (reset_slot, reset_gen, reset_count): (i32, i64, i32) = sqlx::query_as(&format!(
        "SELECT current_slot, generation, slot_count FROM {schema}.claim_ring_state WHERE singleton"
    ))
    .fetch_one(&pool)
    .await
    .expect("read claim ring state after reset");
    assert_eq!(reset_slot, 0);
    assert_eq!(reset_gen, 0);
    assert_eq!(reset_count, 4);

    let post_reset_rows: Vec<(i32, i64)> = sqlx::query_as(&format!(
        "SELECT slot, generation FROM {schema}.claim_ring_slots ORDER BY slot"
    ))
    .fetch_all(&pool)
    .await
    .expect("read claim ring slot rows after reset");
    assert_eq!(
        post_reset_rows,
        vec![(0, 0), (1, -1), (2, -1), (3, -1)],
        "reset should restore the seeded claim-ring slot table"
    );

    // prepare_schema() is idempotent: re-running after reset must not
    // duplicate rows or fail.
    store
        .prepare_schema(&pool)
        .await
        .expect("prepare_schema should be idempotent");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_reset_truncates_compact_receipt_evidence() {
    let (_db_guard, pool) = setup_pool(8).await;
    let queue = "qs_reset_compact_receipts";
    let schema = "awa_qs_reset_compact_receipts";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            claim_slot_count: 2,
            lease_claim_receipts: true,
            ..Default::default()
        },
    )
    .await;

    let original_job_id = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 44 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;
    assert_eq!(
        original_job_id, 1,
        "fresh schema should allocate the first job id"
    );

    let claimed = store
        .claim_runtime_batch(&pool, queue, 1, Duration::ZERO)
        .await
        .expect("claim compact completion candidate");
    assert_eq!(claimed.len(), 1);
    assert!(
        claimed[0].claim.lease_claim_receipt,
        "test must exercise receipt-backed compact completion"
    );
    assert!(
        claimed[0].claim.claim_batch_id.is_some(),
        "compact receipt claims should carry direct claim-batch identity"
    );
    assert_eq!(
        claimed[0].claim.claim_batch_index,
        Some(1),
        "single-item compact claim batch should return a one-based item index"
    );
    store
        .complete_runtime_batch(&pool, &claimed)
        .await
        .expect("complete compact receipt job");

    assert_eq!(
        completed_done_count(&pool, &store, queue).await,
        0,
        "compact receipt success should not write a completed done_entries row"
    );
    assert_eq!(
        receipt_completion_batch_count(&pool, &store, queue).await,
        1,
        "compact terminal history must exist before reset"
    );
    assert_eq!(
        lease_claim_closure_batch_count(&pool, &store).await,
        1,
        "compact claim closure evidence must exist before reset"
    );
    assert_eq!(
        completed_terminal_count(&pool, &store, queue).await,
        1,
        "terminal view should see the compact completion before reset"
    );

    store
        .reset(&pool)
        .await
        .expect("standalone reset should succeed");

    assert_eq!(
        receipt_completion_batch_count(&pool, &store, queue).await,
        0
    );
    assert_eq!(receipt_completion_tombstone_count(&pool, &store).await, 0);
    assert_eq!(lease_claim_closure_batch_count(&pool, &store).await, 0);

    let reset_job_id = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 45 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;
    assert_eq!(
        reset_job_id, 1,
        "reset restarts job ids, so stale compact evidence would collide"
    );

    let claimed_after_reset = store
        .claim_runtime_batch(&pool, queue, 1, Duration::ZERO)
        .await
        .expect("claim reused job id after reset");
    assert_eq!(
        claimed_after_reset.len(),
        1,
        "stale compact evidence must not skip a reused job id after reset"
    );
    assert_eq!(claimed_after_reset[0].job.id, reset_job_id);
}

/// Wave-1 regression test for the claim-ring rotate+prune pair.
///
/// Exercises the full cycle: claim a job (populates
/// `lease_claims_<current>`), complete it (populates compact terminal
/// history), rotate the ring (must NOT flip onto a slot that still has
/// rows), prune the oldest slot (must `TRUNCATE` both children because
/// every claim has closure evidence), rotate
/// again (now succeeds because the target slot is empty).
///
/// This locks in two ADR-023 invariants that were broken before this
/// fix:
///
/// - `rotate_claims` refuses to advance onto a partition that still
///   has live rows (busy-check), so the ring doesn't lap silently
///   while prune is behind.
/// - `prune_oldest_claims` actually TRUNCATEs when the partition has
///   no open claims — without this `lease_claims` would grow
///   unboundedly under closure-only completion.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_claim_ring_rotate_and_prune_under_load() {
    let (_db_guard, pool) = setup_pool(6).await;
    let schema = "awa_qs_claim_ring_reclaim";
    let queue = "qs_claim_ring_reclaim";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            claim_slot_count: 4,
            lease_claim_receipts: true,
            ..Default::default()
        },
    )
    .await;

    // Claim + complete a receipt-backed job. Without prune, this leaves
    // compact claim evidence in lease_claim_batches_0 and one compact receipt
    // completion batch.
    let job_id = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 1 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;

    let client = queue_storage_client(
        &pool,
        queue,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            claim_slot_count: 4,
            queue_stripe_count: 1,
            lease_claim_receipts: true,
        },
        CompleteWorker,
    );
    client.start().await.expect("client start");

    let _ = wait_for_job_state(
        &store,
        &pool,
        job_id,
        &[JobState::Completed],
        Duration::from_secs(10),
    )
    .await;
    client.shutdown(Duration::from_secs(5)).await;

    // Sanity: the claim landed in slot 0 and compact claim-local batch
    // evidence closes it without an explicit per-job closure row.
    let slot0_claims = receipt_claim_count_in_child(&pool, schema, 0, job_id).await;
    let slot0_closures: i64 = sqlx::query_scalar(&format!(
        "SELECT count(*) FROM {schema}.lease_claim_closures_0"
    ))
    .fetch_one(&pool)
    .await
    .expect("count lease_claim_closures_0");
    assert_eq!(
        slot0_claims, 1,
        "completed claim evidence must live in slot 0"
    );
    assert_eq!(
        slot0_closures, 0,
        "compact successful completion must not write explicit closure rows"
    );
    assert_eq!(
        receipt_completion_batch_count(&pool, &store, queue).await,
        1,
        "compact receipt completion batch is terminal history"
    );
    assert_eq!(
        lease_claim_closure_batch_count(&pool, &store).await,
        1,
        "compact claim-closure batch is the closure evidence"
    );

    // Rotate from slot 0 → slot 1. Slot 1 is empty, so busy-check
    // passes and the cursor advances.
    match store
        .rotate_claims(&pool)
        .await
        .expect("rotate_claims -> slot 1")
    {
        RotateOutcome::Rotated { slot, generation } => {
            assert_eq!(slot, 1);
            assert_eq!(generation, 1);
        }
        other => panic!("expected Rotated {{ slot: 1, generation: 1 }}, got {other:?}"),
    }

    // Now try to rotate once more. Next target is slot 2, still empty,
    // so this also succeeds.
    match store
        .rotate_claims(&pool)
        .await
        .expect("rotate_claims -> slot 2")
    {
        RotateOutcome::Rotated { slot, generation } => {
            assert_eq!(slot, 2);
            assert_eq!(generation, 2);
        }
        other => panic!("expected Rotated {{ slot: 2, generation: 2 }}, got {other:?}"),
    }

    // Keep rotating until the next target wraps to slot 0, which still
    // holds the completed claim. The busy-check must refuse.
    match store
        .rotate_claims(&pool)
        .await
        .expect("rotate_claims -> slot 3")
    {
        RotateOutcome::Rotated { slot, .. } => assert_eq!(slot, 3),
        other => panic!("expected Rotated to slot 3, got {other:?}"),
    }
    let busy_outcome = store
        .rotate_claims(&pool)
        .await
        .expect("rotate_claims attempt -> slot 0 (busy)");
    assert!(
        matches!(busy_outcome, RotateOutcome::SkippedBusy { slot: 0, .. }),
        "rotate onto slot 0 with live rows must SkippedBusy, got {busy_outcome:?}"
    );

    // Prune the oldest initialized slot. The completed claim has a
    // compact receipt batch, so PartitionTruncateSafety holds even
    // without a completed-closure row, and prune TRUNCATEs both children.
    sqlx::query(&format!(
        r#"
        UPDATE {schema}.claim_ring_slots
        SET rescue_cursor_claimed_at = clock_timestamp(),
            rescue_cursor_job_id = $1,
            rescue_cursor_run_lease = 1
        WHERE slot = 0
        "#
    ))
    .bind(job_id)
    .execute(&pool)
    .await
    .expect("seed non-default rescue cursor before claim prune");

    let prune_outcome = prune_ring_retrying_blocked(&store, &pool, PruneRing::Claim, 0).await;
    match prune_outcome {
        PruneOutcome::Pruned { slot, .. } => assert_eq!(slot, 0),
        other => panic!("expected Pruned {{ slot: 0 }}, got {other:?}"),
    }

    // Claim-ring children for slot 0 are now empty.
    let post_prune_claims: i64 =
        sqlx::query_scalar(&format!("SELECT count(*) FROM {schema}.lease_claims_0"))
            .fetch_one(&pool)
            .await
            .expect("count lease_claims_0 after prune");
    let post_prune_claim_batches: i64 = sqlx::query_scalar(&format!(
        "SELECT count(*) FROM {schema}.lease_claim_batches_0"
    ))
    .fetch_one(&pool)
    .await
    .expect("count lease_claim_batches_0 after prune");
    let post_prune_closures: i64 = sqlx::query_scalar(&format!(
        "SELECT count(*) FROM {schema}.lease_claim_closures_0"
    ))
    .fetch_one(&pool)
    .await
    .expect("count lease_claim_closures_0 after prune");
    assert_eq!(
        post_prune_claims, 0,
        "lease_claims_0 must be empty post-prune"
    );
    assert_eq!(
        post_prune_claim_batches, 0,
        "lease_claim_batches_0 must be empty post-prune"
    );
    assert_eq!(
        post_prune_closures, 0,
        "lease_claim_closures_0 must be empty post-prune"
    );
    let cursor_reset: (bool, i64, i64) = sqlx::query_as(&format!(
        r#"
        SELECT
            rescue_cursor_claimed_at = '-infinity'::timestamptz,
            rescue_cursor_job_id,
            rescue_cursor_run_lease
        FROM {schema}.claim_ring_slots
        WHERE slot = 0
        "#
    ))
    .fetch_one(&pool)
    .await
    .expect("read claim rescue cursor after claim prune");
    assert_eq!(
        cursor_reset,
        (true, 0, 0),
        "claim prune should reset only the matching claim-slot rescue cursor"
    );

    // And now rotate onto slot 0 succeeds.
    match store
        .rotate_claims(&pool)
        .await
        .expect("rotate_claims -> slot 0 after prune")
    {
        RotateOutcome::Rotated { slot, .. } => assert_eq!(slot, 0),
        other => panic!("expected Rotated to slot 0 after prune, got {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_prune_oldest_leases_does_not_reset_claim_rescue_cursor() {
    let (_db_guard, pool) = setup_pool(4).await;
    let schema = "awa_qs_lease_prune_keeps_claim_cursor";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            claim_slot_count: 4,
            lease_claim_receipts: true,
            ..Default::default()
        },
    )
    .await;

    match store
        .rotate_leases(&pool)
        .await
        .expect("rotate_leases -> slot 1")
    {
        RotateOutcome::Rotated { slot, generation } => {
            assert_eq!(slot, 1);
            assert_eq!(generation, 1);
        }
        other => panic!("expected Rotated {{ slot: 1, generation: 1 }}, got {other:?}"),
    }

    sqlx::query(&format!(
        r#"
        UPDATE {schema}.claim_ring_slots
        SET rescue_cursor_claimed_at = clock_timestamp(),
            rescue_cursor_job_id = 42,
            rescue_cursor_run_lease = 7
        WHERE slot = 0
        "#
    ))
    .execute(&pool)
    .await
    .expect("seed claim rescue cursor before lease prune");

    let prune = store
        .prune_oldest_leases(&pool)
        .await
        .expect("prune_oldest_leases");
    // Lease slot 0 is empty, so the idle-prune guard reports Noop instead of
    // truncating. Either way the independent claim ring's rescue cursor must
    // remain untouched.
    assert!(
        matches!(prune, PruneOutcome::Noop),
        "empty lease slot 0 should skip the TRUNCATE and report Noop, got {prune:?}"
    );

    let cursor: (bool, i64, i64) = sqlx::query_as(&format!(
        r#"
        SELECT
            rescue_cursor_claimed_at = '-infinity'::timestamptz,
            rescue_cursor_job_id,
            rescue_cursor_run_lease
        FROM {schema}.claim_ring_slots
        WHERE slot = 0
        "#
    ))
    .fetch_one(&pool)
    .await
    .expect("read claim rescue cursor after lease prune");
    assert_eq!(
        cursor,
        (false, 42, 7),
        "lease pruning must not mutate claim rescue cursors; lease and claim slots are independent rings"
    );
}

/// Wave-1 regression test for the prune safety predicate. If a claim
/// is still open (no matching closure), prune must return
/// `SkippedActive` before taking child-table `ACCESS EXCLUSIVE` locks
/// instead of blocking behind readers or truncating the partition and
/// losing the claim.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_prune_oldest_claims_refuses_to_truncate_open_claim() {
    let (_db_guard, pool) = setup_pool(4).await;
    let schema = "awa_qs_claim_ring_open";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            claim_slot_count: 4,
            lease_claim_receipts: true,
            ..Default::default()
        },
    )
    .await;

    // Synthesize an open claim in slot 0 without a matching closure.
    sqlx::query(&format!(
        r#"
        INSERT INTO {schema}.lease_claims (
            claim_slot, job_id, run_lease, ready_slot, ready_generation,
            queue, priority, attempt, max_attempts, lane_seq
        ) VALUES (0, 999, 1, 0, 0, 'synthetic', 2, 1, 25, 999)
        "#
    ))
    .execute(&pool)
    .await
    .expect("seed open claim");

    // Rotate past slot 0 so it's no longer current.
    for _ in 0..1 {
        store
            .rotate_claims(&pool)
            .await
            .expect("rotate away from slot 0");
    }

    let mut reader_tx = pool.begin().await.expect("begin claim reader tx");
    sqlx::query(&format!(
        "LOCK TABLE {schema}.lease_claims_0, {schema}.lease_claim_closures_0, {schema}.lease_claim_closure_batches_0 IN ACCESS SHARE MODE"
    ))
    .execute(reader_tx.as_mut())
    .await
    .expect("lock claim children in access share mode");

    let outcome = store
        .prune_oldest_claims(&pool)
        .await
        .expect("prune_oldest_claims with open claim");
    assert!(
        matches!(
            outcome,
            PruneOutcome::SkippedActive {
                slot: 0,
                reason: SkipReason::ClaimOpen,
                count: 1
            }
        ),
        "prune must prove the open claim before trying exclusive child locks, got {outcome:?}"
    );

    reader_tx.rollback().await.expect("release reader lock");

    // The claim is still there — not lost.
    let survived: i64 = sqlx::query_scalar(&format!(
        "SELECT count(*) FROM {schema}.lease_claims_0 WHERE job_id = 999"
    ))
    .fetch_one(&pool)
    .await
    .expect("count survivor");
    assert_eq!(survived, 1, "open claim must survive SkippedActive prune");
}

/// The idle-prune emptiness guard must not over-skip: a sealed claim slot
/// holding a committed open claim (no matching closure) is non-empty, so
/// prune falls through the guard to the open-claim liveness gate, returns
/// `SkippedActive`, and does not truncate — the claim survives.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_prune_oldest_claims_does_not_skip_committed_open_claim() {
    let (_db_guard, pool) = setup_pool(8).await;
    let schema = "awa_qs_claim_ring_post_lock";
    let store = Arc::new(
        create_store_with_config(
            &pool,
            QueueStorageConfig {
                schema: schema.to_string(),
                queue_slot_count: 4,
                lease_slot_count: 2,
                claim_slot_count: 4,
                lease_claim_receipts: true,
                ..Default::default()
            },
        )
        .await
        .with_prune_lock_timeout(Duration::from_secs(2))
        .expect("test prune lock timeout"),
    );

    store
        .rotate_claims(&pool)
        .await
        .expect("rotate away from claim slot 0");

    // Seed a committed open claim (no matching closure) into the sealed slot;
    // the empty-slot skip direction is covered by
    // `test_queue_storage_idle_prune_is_noop_and_does_not_churn_relfilenodes`.
    // The post-lock re-check is unreachable from an empty slot now that the
    // emptiness guard precedes lock acquisition; a committed live claim is
    // caught by the pre-lock liveness gate instead.
    sqlx::query(&format!(
        r#"
        INSERT INTO {schema}.lease_claims (
            claim_slot, job_id, run_lease, ready_slot, ready_generation,
            queue, priority, attempt, max_attempts, lane_seq
        ) VALUES (0, 1001, 1, 0, 0, 'synthetic', 2, 1, 25, 1001)
        "#
    ))
    .execute(&pool)
    .await
    .expect("seed committed open claim");

    let outcome = store
        .prune_oldest_claims(&pool)
        .await
        .expect("prune_oldest_claims");
    assert!(
        matches!(
            outcome,
            PruneOutcome::SkippedActive {
                slot: 0,
                reason: SkipReason::ClaimOpen,
                count: 1
            }
        ),
        "open claim must force SkippedActive past the emptiness guard, got {outcome:?}"
    );

    let survived: i64 = sqlx::query_scalar(&format!(
        "SELECT count(*) FROM {schema}.lease_claims_0 WHERE job_id = 1001"
    ))
    .fetch_one(&pool)
    .await
    .expect("count open-claim survivor");
    assert_eq!(survived, 1, "committed open claim must survive the prune");
}

/// The idle-prune emptiness guard must not over-skip: a sealed queue slot
/// holding a committed pending ready row is non-empty, so prune falls
/// through the guard to the pending-ready liveness gate, returns
/// `SkippedActive`, and does not truncate — the row survives.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_prune_oldest_does_not_skip_committed_pending_ready() {
    let (_db_guard, pool) = setup_pool(8).await;
    let queue = "qs_ready_ring_post_lock";
    let schema = "awa_qs_ready_ring_post_lock";
    let store = Arc::new(
        create_store(&pool, schema)
            .await
            .with_prune_lock_timeout(Duration::from_secs(2))
            .expect("test prune lock timeout"),
    );

    let seed_job_id = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 91 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;

    sqlx::query(&format!(
        "DELETE FROM {schema}.ready_segments WHERE ready_slot = 0 AND queue = $1"
    ))
    .bind(queue)
    .execute(&pool)
    .await
    .expect("remove seed ready segment");
    sqlx::query(&format!(
        "DELETE FROM {schema}.ready_entries WHERE job_id = $1"
    ))
    .bind(seed_job_id)
    .execute(&pool)
    .await
    .expect("remove seed ready row");

    let rotated = store
        .rotate(&pool)
        .await
        .expect("rotate away from ready slot 0");
    assert!(
        matches!(rotated, RotateOutcome::Rotated { slot: 1, .. }),
        "unexpected rotate outcome: {rotated:?}"
    );

    // Seed a committed pending ready row + segment into the sealed slot; the
    // empty-slot skip direction is covered by
    // `test_queue_storage_idle_prune_is_noop_and_does_not_churn_relfilenodes`.
    // The post-lock re-check is unreachable from an empty slot now that the
    // emptiness guard precedes lock acquisition; a committed pending row is
    // caught by the pre-lock liveness gate instead.
    let pending_job_id = 1_000_091_i64;
    sqlx::query(&format!(
        r#"
        INSERT INTO {schema}.ready_entries (
            ready_slot, ready_generation, job_id, kind, queue, args, priority,
            attempt, run_lease, max_attempts, lane_seq, enqueue_shard, run_at,
            attempted_at, created_at, unique_key, unique_states, payload
        ) VALUES (
            0, 0, $1, 'complete_job', $2, '{{}}'::jsonb, 2,
            0, 0, 25, 1, 0, clock_timestamp(),
            NULL, clock_timestamp(), NULL, NULL, '{{}}'::jsonb
        )
        "#
    ))
    .bind(pending_job_id)
    .bind(queue)
    .execute(&pool)
    .await
    .expect("seed committed pending ready row");
    sqlx::query(&format!(
        r#"
        INSERT INTO {schema}.ready_segments (
            ready_slot, ready_generation, queue, priority, enqueue_shard,
            first_lane_seq, next_lane_seq, first_run_at
        ) VALUES (0, 0, $1, 2, 0, 1, 2, clock_timestamp())
        ON CONFLICT (ready_slot, ready_generation, queue, priority, enqueue_shard, first_lane_seq)
        DO NOTHING
        "#
    ))
    .bind(queue)
    .execute(&pool)
    .await
    .expect("seed committed ready segment");

    let outcome = store
        .prune_oldest(&pool, Duration::ZERO)
        .await
        .expect("prune_oldest");
    assert!(
        matches!(
            outcome,
            PruneOutcome::SkippedActive {
                slot: 0,
                reason: SkipReason::QueuePendingReady,
                count: 1
            }
        ),
        "pending ready row must force SkippedActive past the emptiness guard, got {outcome:?}"
    );

    let survived: i64 = sqlx::query_scalar(&format!(
        "SELECT count(*)::bigint FROM {schema}.ready_entries_0 WHERE job_id = $1"
    ))
    .bind(pending_job_id)
    .fetch_one(&pool)
    .await
    .expect("count pending ready survivor");
    assert_eq!(
        survived, 1,
        "committed pending ready row must survive the prune"
    );
}

/// Enqueue `count` jobs on one `(queue, priority)` lane, returning their ids in
/// lane order.
async fn enqueue_lane(
    pool: &sqlx::PgPool,
    store: &QueueStorage,
    queue: &str,
    priority: i16,
    count: usize,
) -> Vec<i64> {
    let mut ids = Vec::with_capacity(count);
    for n in 0..count {
        ids.push(
            enqueue_job(
                pool,
                store,
                &CompleteJob { id: n as i64 },
                InsertOpts {
                    queue: queue.to_string(),
                    priority,
                    ..Default::default()
                },
            )
            .await,
        );
    }
    ids
}

/// Move a lane's ready rows and segments `by` into the past, as if they had
/// waited that long.
async fn backdate_ready_lane(
    pool: &sqlx::PgPool,
    store: &QueueStorage,
    queue: &str,
    priority: i16,
    by: Duration,
) {
    let schema = store.schema();
    let by = by.as_secs_f64();
    for statement in [
        format!(
            "UPDATE {schema}.ready_entries
             SET run_at = run_at - make_interval(secs => $3)
             WHERE queue = $1 AND priority = $2"
        ),
        format!(
            "UPDATE {schema}.ready_segments
             SET first_run_at = first_run_at - make_interval(secs => $3)
             WHERE queue = $1 AND priority = $2"
        ),
    ] {
        sqlx::query(&statement)
            .bind(queue)
            .bind(priority)
            .bind(by)
            .execute(pool)
            .await
            .expect("backdate ready lane");
    }
}

/// A 4-slot queue ring with the default receipt claims.
async fn create_ring_pin_store(pool: &sqlx::PgPool, schema: &str) -> QueueStorage {
    create_store_with_config(
        pool,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            ..Default::default()
        },
    )
    .await
}

/// Claim up to `max` jobs from `queue` and complete them.
async fn claim_and_complete(
    store: &QueueStorage,
    pool: &sqlx::PgPool,
    queue: &str,
    max: i64,
    aging_interval: Duration,
) -> Vec<awa::model::ClaimedRuntimeJob> {
    let claimed = store
        .claim_runtime_batch_with_aging(pool, queue, max, Duration::from_secs(60), aging_interval)
        .await
        .expect("claim runtime batch");
    if !claimed.is_empty() {
        let completed = store
            .complete_runtime_batch(pool, &claimed)
            .await
            .expect("complete runtime batch");
        assert_eq!(completed.len(), claimed.len(), "every claim completes");
    }
    claimed
}

/// The per-lane form of queue prune's pending-ready gate: whether `slot` holds
/// a ready row of the lane at or past its claim cursor.
async fn lane_pins_slot(
    pool: &sqlx::PgPool,
    store: &QueueStorage,
    slot: i32,
    queue: &str,
    priority: i16,
) -> bool {
    let schema = store.schema();
    sqlx::query_scalar(&format!(
        "SELECT EXISTS (
             SELECT 1
             FROM {schema}.queue_claim_heads AS heads
             JOIN {schema}.ready_entries AS ready
               ON ready.queue = heads.queue
              AND ready.priority = heads.priority
              AND ready.enqueue_shard = heads.enqueue_shard
             WHERE ready.ready_slot = $1
               AND heads.queue = $2
               AND heads.priority = $3
               AND ready.lane_seq >= {schema}.sequence_next_value(heads.seq_name)
         )"
    ))
    .bind(slot)
    .bind(queue)
    .bind(priority)
    .fetch_one(pool)
    .await
    .expect("read lane pending-ready state")
}

async fn assert_rotated_to(store: &QueueStorage, pool: &sqlx::PgPool, expected_slot: i32) {
    let outcome = store.rotate(pool).await.expect("rotate queue ring");
    assert!(
        matches!(outcome, RotateOutcome::Rotated { slot, .. } if slot == expected_slot),
        "expected rotation to slot {expected_slot}, got {outcome:?}"
    );
}

/// Rotate the 4-slot ring from slot 1 back round to slot 0, which must refuse.
async fn assert_ring_cannot_wrap_to_slot_0(store: &QueueStorage, pool: &sqlx::PgPool) {
    assert_rotated_to(store, pool, 2).await;
    assert_rotated_to(store, pool, 3).await;
    let outcome = store.rotate(pool).await.expect("rotate queue ring");
    assert!(
        matches!(outcome, RotateOutcome::SkippedBusy { slot: 0, busy } if busy.queue_ready > 0),
        "rotation into the pinned slot must skip it as busy, got {outcome:?}"
    );
}

async fn assert_queue_prune_pinned(store: &QueueStorage, pool: &sqlx::PgPool, slot: i32) {
    let outcome = store
        .prune_oldest(pool, Duration::ZERO)
        .await
        .expect("prune_oldest");
    assert!(
        matches!(
            outcome,
            PruneOutcome::SkippedActive {
                slot: skipped,
                reason: SkipReason::QueuePendingReady,
                ..
            } if skipped == slot
        ),
        "slot {slot} must be pinned by pending ready rows, got {outcome:?}"
    );
}

/// `queue_ring_pin` names exactly `lane` as pinning `slot`, with a head
/// ready between `min_age` and a minute longer ago.
async fn assert_ring_pinned_by(
    store: &QueueStorage,
    pool: &sqlx::PgPool,
    slot: i32,
    lane: (&str, i16, i16),
    min_age: Duration,
) {
    let pin = store
        .queue_ring_pin(pool)
        .await
        .expect("read queue ring pin")
        .expect("the ring is pinned");
    assert_eq!(pin.slot, slot);
    let lanes: Vec<(&str, i16, i16)> = pin
        .lanes
        .iter()
        .map(|pinning| {
            (
                pinning.queue.as_str(),
                pinning.priority,
                pinning.enqueue_shard,
            )
        })
        .collect();
    assert_eq!(lanes, vec![lane]);
    let age = pin.lanes[0].head_age;
    assert!(
        age >= min_age && age < min_age + Duration::from_secs(60),
        "head age {age:?} should be just over {min_age:?}"
    );
}

async fn assert_queue_prune_reclaims(store: &QueueStorage, pool: &sqlx::PgPool, slot: i32) {
    let outcome = prune_retrying_blocked(store, pool, Duration::ZERO, slot).await;
    assert!(
        matches!(outcome, PruneOutcome::Pruned { slot: pruned, .. } if pruned == slot),
        "slot {slot} must be reclaimed once nothing pins it, got {outcome:?}"
    );
}

/// #779: with priority aging off, a lower-priority lane is not claimed while a
/// higher-priority lane stays backlogged, so its old rows pin the oldest
/// sealed slot and the ring cannot wrap. Claiming the lane with aging on
/// unpins it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_queue_ring_pinned_by_strictly_starved_lane_until_aging_claims_it() {
    let (_db_guard, pool) = setup_pool(6).await;
    let queue = "qs_ring_pin_starved";
    let store = create_ring_pin_store(&pool, "awa_qs_ring_pin_starved").await;

    let starved = enqueue_lane(&pool, &store, queue, 4, 3).await;
    assert_rotated_to(&store, &pool, 1).await;
    enqueue_lane(&pool, &store, queue, 1, 2).await;
    assert!(
        store
            .queue_ring_pin(&pool)
            .await
            .expect("read queue ring pin")
            .is_some_and(|pin| pin.slot == 0),
        "unclaimed rows in the sealed slot pin it"
    );

    for _ in 0..3 {
        let claimed = claim_and_complete(&store, &pool, queue, 1, Duration::ZERO).await;
        assert_eq!(claimed.len(), 1);
        assert_eq!(
            claimed[0].claim.priority, 1,
            "strict priority serves the backlogged higher lane"
        );
        enqueue_lane(&pool, &store, queue, 1, 1).await;
        assert_queue_prune_pinned(&store, &pool, 0).await;
    }
    assert!(lane_pins_slot(&pool, &store, 0, queue, 4).await);
    assert!(!lane_pins_slot(&pool, &store, 0, queue, 1).await);

    assert_ring_cannot_wrap_to_slot_0(&store, &pool).await;
    assert_queue_prune_pinned(&store, &pool, 0).await;

    backdate_ready_lane(&pool, &store, queue, 4, Duration::from_secs(3600)).await;
    assert_ring_pinned_by(&store, &pool, 0, (queue, 4, 0), Duration::from_secs(3600)).await;
    let claimed = claim_and_complete(&store, &pool, queue, 3, Duration::from_secs(60)).await;
    let claimed_ids: Vec<i64> = claimed.iter().map(|job| job.job.id).collect();
    assert_eq!(
        claimed_ids, starved,
        "aging lifts the hour-old priority-4 head above the fresh priority-1 backlog"
    );

    assert_queue_prune_reclaims(&store, &pool, 0).await;
    assert_rotated_to(&store, &pool, 0).await;
    let pin = store
        .queue_ring_pin(&pool)
        .await
        .expect("read queue ring pin");
    assert!(
        pin.as_ref()
            .is_none_or(|pin| pin.lanes.iter().all(|lane| lane.priority != 4)),
        "the claimed lane no longer pins the ring, got {pin:?}"
    );
}

/// #779: with aging off, the starved lane is claimed, and the ring unpinned,
/// only once the higher-priority lane drains.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_queue_ring_starved_lane_unpins_once_higher_lane_drains() {
    let (_db_guard, pool) = setup_pool(6).await;
    let queue = "qs_ring_pin_drain";
    let store = create_ring_pin_store(&pool, "awa_qs_ring_pin_drain").await;

    let starved = enqueue_lane(&pool, &store, queue, 4, 2).await;
    assert_rotated_to(&store, &pool, 1).await;
    let backlog = enqueue_lane(&pool, &store, queue, 1, 3).await;

    let mut claim_order = Vec::new();
    for _ in 0..backlog.len() {
        assert_queue_prune_pinned(&store, &pool, 0).await;
        let claimed = claim_and_complete(&store, &pool, queue, 1, Duration::ZERO).await;
        claim_order.extend(claimed.iter().map(|job| job.job.id));
    }
    assert_eq!(claim_order, backlog);
    assert_queue_prune_pinned(&store, &pool, 0).await;

    let claimed = claim_and_complete(&store, &pool, queue, 10, Duration::ZERO).await;
    let claimed_ids: Vec<i64> = claimed.iter().map(|job| job.job.id).collect();
    assert_eq!(claimed_ids, starved);

    assert_queue_prune_reclaims(&store, &pool, 0).await;
}

/// #779: a paused queue's ready rows pin the slot that holds them until the
/// queue is resumed and claimed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_queue_ring_pinned_by_paused_queue_until_resumed() {
    let (_db_guard, pool) = setup_pool(6).await;
    let queue = "qs_ring_pin_paused";
    let store = create_ring_pin_store(&pool, "awa_qs_ring_pin_paused").await;

    let paused = enqueue_lane(&pool, &store, queue, 2, 2).await;
    backdate_ready_lane(&pool, &store, queue, 2, Duration::from_secs(600)).await;
    admin::pause_queue(&pool, queue, Some("test"))
        .await
        .expect("pause queue");
    assert_rotated_to(&store, &pool, 1).await;

    assert!(
        claim_and_complete(&store, &pool, queue, 10, Duration::from_secs(60))
            .await
            .is_empty(),
        "a paused queue is not claimed, with or without aging"
    );
    assert_queue_prune_pinned(&store, &pool, 0).await;
    assert_ring_cannot_wrap_to_slot_0(&store, &pool).await;
    assert_queue_prune_pinned(&store, &pool, 0).await;
    assert_ring_pinned_by(&store, &pool, 0, (queue, 2, 0), Duration::from_secs(600)).await;

    admin::resume_queue(&pool, queue)
        .await
        .expect("resume queue");
    let claimed = claim_and_complete(&store, &pool, queue, 10, Duration::ZERO).await;
    let claimed_ids: Vec<i64> = claimed.iter().map(|job| job.job.id).collect();
    assert_eq!(claimed_ids, paused);

    assert_queue_prune_reclaims(&store, &pool, 0).await;
    assert_rotated_to(&store, &pool, 0).await;
    assert_eq!(
        store
            .queue_ring_pin(&pool)
            .await
            .expect("read queue ring pin"),
        None
    );
}

/// #779: making an unclaimed lane's rows unavailable unpins the ring. Cancel,
/// move and reprioritise tombstone the ready row, and the pending gate counts
/// tombstoned rows. A cancel advances the lane's claim cursor only when the
/// cancelled row is exactly at it, so cancelling a lane in lane order, in one
/// bulk cancel or by draining the queue releases it at once. Cancelling it
/// out of order, cancelling inside the caller's transaction, moving it or
/// reprioritising it leaves the rows pinning the slot until one maintenance
/// pass moves those lanes' cursors over their tombstones; prune then reclaims
/// the slot, the ring wraps, and every job is counted and claimed once where
/// it now lives.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_queue_ring_pin_after_cancelling_or_moving_unclaimed_rows() {
    let (_db_guard, pool) = setup_pool(6).await;
    let store = create_ring_pin_store(&pool, "awa_qs_ring_pin_cancelled").await;

    let in_order = "qs_ring_pin_cancel_in_order";
    let bulk = "qs_ring_pin_bulk_cancel";
    let reverse = "qs_ring_pin_cancel_reverse";
    let in_tx = "qs_ring_pin_cancel_in_tx";
    let drained = "qs_ring_pin_drain_queue";
    let reprioritised = "qs_ring_pin_set_priority";
    let moved = "qs_ring_pin_move_queue";
    let moved_to = "qs_ring_pin_move_dest";

    let mut lanes = HashMap::new();
    for queue in [
        in_order,
        bulk,
        reverse,
        in_tx,
        drained,
        reprioritised,
        moved,
    ] {
        lanes.insert(queue, enqueue_lane(&pool, &store, queue, 4, 3).await);
    }
    let mut last_seqs = HashMap::new();
    for (queue, job_ids) in &lanes {
        let seqs = first_lane_seqs(&pool, &store, job_ids).await;
        last_seqs.insert(*queue, *seqs.iter().max().unwrap());
    }
    assert_rotated_to(&store, &pool, 1).await;

    for job_id in &lanes[in_order] {
        admin::cancel(&pool, *job_id)
            .await
            .expect("cancel")
            .expect("available job cancels");
    }
    assert_eq!(
        admin::bulk_cancel(&pool, &lanes[bulk])
            .await
            .expect("bulk cancel")
            .len(),
        3
    );
    for job_id in lanes[reverse].iter().rev() {
        admin::cancel(&pool, *job_id)
            .await
            .expect("cancel")
            .expect("available job cancels");
    }
    let mut conn = pool.acquire().await.expect("acquire connection");
    for job_id in &lanes[in_tx] {
        admin::cancel_tx(&mut conn, *job_id)
            .await
            .expect("cancel_tx")
            .expect("available job cancels");
    }
    drop(conn);
    assert_eq!(
        admin::drain_queue(&pool, drained)
            .await
            .expect("drain queue"),
        3
    );
    for job_id in &lanes[reprioritised] {
        assert!(store
            .set_priority(&pool, *job_id, 2)
            .await
            .expect("set priority"));
    }
    for job_id in &lanes[moved] {
        assert!(store
            .move_queue(&pool, *job_id, moved_to, None)
            .await
            .expect("move queue"));
    }

    let tombstoned: i64 = sqlx::query_scalar(&format!(
        "SELECT count(*)::bigint FROM {}.ready_tombstones WHERE ready_slot = 0",
        store.schema()
    ))
    .fetch_one(&pool)
    .await
    .expect("count tombstones");
    assert_eq!(tombstoned, 21, "every source row is tombstoned in slot 0");

    assert!(!lane_pins_slot(&pool, &store, 0, in_order, 4).await);
    assert!(!lane_pins_slot(&pool, &store, 0, bulk, 4).await);
    assert!(!lane_pins_slot(&pool, &store, 0, drained, 4).await);
    for queue in [reverse, in_tx, reprioritised, moved] {
        assert!(
            lane_pins_slot(&pool, &store, 0, queue, 4).await,
            "{queue}: tombstoned rows past the claim cursor still pin the slot"
        );
    }
    assert_queue_prune_pinned(&store, &pool, 0).await;

    let advanced = advance_pinning_lanes(&store, &pool).await;
    let mut advanced_queues: Vec<&str> = advanced.iter().map(|lane| lane.queue.as_str()).collect();
    advanced_queues.sort_unstable();
    let mut expected_queues = vec![reverse, in_tx, reprioritised, moved];
    expected_queues.sort_unstable();
    assert_eq!(
        advanced_queues, expected_queues,
        "one maintenance pass advances exactly the lanes held by tombstones: {advanced:?}"
    );
    for lane in &advanced {
        assert_eq!(
            lane.to_seq,
            last_seqs[lane.queue.as_str()] + 1,
            "{}: the cursor passes every tombstone of the lane",
            lane.queue
        );
    }
    for queue in [reverse, in_tx, reprioritised, moved] {
        assert!(
            !lane_pins_slot(&pool, &store, 0, queue, 4).await,
            "{queue}: the advance moves the cursor over the tombstones"
        );
    }
    assert!(
        advance_pinning_lanes(&store, &pool).await.is_empty(),
        "nothing is left to advance"
    );

    assert_queue_prune_reclaims(&store, &pool, 0).await;
    assert_rotated_to(&store, &pool, 2).await;
    assert_rotated_to(&store, &pool, 3).await;
    assert_rotated_to(&store, &pool, 0).await;

    for queue in [in_order, bulk, reverse, in_tx, drained] {
        let counts = store
            .queue_counts(&pool, queue)
            .await
            .expect("queue counts");
        assert_eq!(
            (counts.available, counts.running, counts.terminal),
            (0, 0, 3),
            "{queue}: the cancelled jobs stay counted once their slot is pruned"
        );
    }
    for (queue, expected) in [
        (in_order, Vec::new()),
        (bulk, Vec::new()),
        (reverse, Vec::new()),
        (in_tx, Vec::new()),
        (drained, Vec::new()),
        (moved, Vec::new()),
        (reprioritised, lanes[reprioritised].clone()),
        (moved_to, lanes[moved].clone()),
    ] {
        let mut claimed = Vec::new();
        for _ in 0..4 {
            claimed.extend(
                claim_and_complete(&store, &pool, queue, 10, Duration::ZERO)
                    .await
                    .into_iter()
                    .map(|job| job.job.id),
            );
        }
        assert_eq!(claimed, expected, "{queue}: each live job is claimed once");
    }
    for (queue, terminal) in [(reprioritised, 3), (moved, 0), (moved_to, 3)] {
        let counts = store
            .queue_counts(&pool, queue)
            .await
            .expect("queue counts");
        assert_eq!(
            (counts.available, counts.running, counts.terminal),
            (0, 0, terminal),
            "{queue}: exact counts after the moved and reprioritised jobs complete"
        );
    }
}

/// One maintenance pass over the lanes pinning the queue ring, as the
/// leader runs it: advance the claim cursors of those whose head rows are
/// spent.
async fn advance_pinning_lanes(
    store: &QueueStorage,
    pool: &sqlx::PgPool,
) -> Vec<SpentClaimHeadAdvance> {
    let Some(pin) = store
        .queue_ring_pin(pool)
        .await
        .expect("read queue ring pin")
    else {
        return Vec::new();
    };
    let outcome = store
        .advance_spent_claim_heads(pool, &pin.lanes, 4)
        .await
        .expect("advance spent claim heads");
    assert!(outcome.failed.is_empty(), "no lane fails: {outcome:?}");
    outcome.advanced
}

/// The lane's claim cursor: the next lane position a claim reads.
async fn claim_cursor(
    pool: &sqlx::PgPool,
    store: &QueueStorage,
    queue: &str,
    priority: i16,
) -> i64 {
    let schema = store.schema();
    sqlx::query_scalar(&format!(
        "SELECT {schema}.sequence_next_value(seq_name)
         FROM {schema}.queue_claim_heads
         WHERE queue = $1 AND priority = $2 AND enqueue_shard = 0"
    ))
    .bind(queue)
    .bind(priority)
    .fetch_one(pool)
    .await
    .expect("read claim cursor")
}

/// Put the lane's claim cursor back to `next`, as a crash or failover that
/// lost committed cursor movement would.
async fn rewind_claim_cursor(
    pool: &sqlx::PgPool,
    store: &QueueStorage,
    queue: &str,
    priority: i16,
    next: i64,
) {
    let schema = store.schema();
    sqlx::query(&format!(
        "SELECT setval(format('%I.%I', '{schema}', seq_name)::regclass, $3, false)
         FROM {schema}.queue_claim_heads
         WHERE queue = $1 AND priority = $2 AND enqueue_shard = 0"
    ))
    .bind(queue)
    .bind(priority)
    .bind(next)
    .execute(pool)
    .await
    .expect("rewind claim cursor");
    assert_eq!(claim_cursor(pool, store, queue, priority).await, next);
}

/// The lane position of each job's first ready row.
async fn first_lane_seqs(pool: &sqlx::PgPool, store: &QueueStorage, job_ids: &[i64]) -> Vec<i64> {
    let schema = store.schema();
    let mut seqs = Vec::with_capacity(job_ids.len());
    for job_id in job_ids {
        seqs.push(
            sqlx::query_scalar(&format!(
                "SELECT lane_seq FROM {schema}.ready_entries
                 WHERE job_id = $1 ORDER BY run_lease LIMIT 1"
            ))
            .bind(job_id)
            .fetch_one(pool)
            .await
            .expect("read lane position"),
        );
    }
    seqs
}

/// #779: the maintenance advance moves a lane's claim cursor over its
/// tombstoned head rows and stops exactly at the first live row, which is
/// then claimed normally. A lane whose head row is live is not advanced and
/// keeps pinning the slot until it is claimed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_spent_claim_head_advance_stops_at_the_first_live_row() {
    let (_db_guard, pool) = setup_pool(6).await;
    let store = create_ring_pin_store(&pool, "awa_qs_advance_live_row").await;
    let queue = "qs_advance_live_row";
    let moved_to = "qs_advance_live_row_dest";
    let live_head = "qs_advance_live_head";

    let jobs = enqueue_lane(&pool, &store, queue, 4, 6).await;
    let live_jobs = enqueue_lane(&pool, &store, live_head, 4, 2).await;
    let seqs = first_lane_seqs(&pool, &store, &jobs).await;
    assert_rotated_to(&store, &pool, 1).await;
    let live_head_cursor = claim_cursor(&pool, &store, live_head, 4).await;

    // Positions 0 and 1 moved, 2 live, 3 cancelled, 4 live, 5 cancelled.
    for job_id in [jobs[1], jobs[0]] {
        assert!(store
            .move_queue(&pool, job_id, moved_to, None)
            .await
            .expect("move queue"));
    }
    let mut tx = pool.begin().await.expect("begin");
    for job_id in [jobs[5], jobs[3]] {
        admin::cancel_tx(&mut tx, job_id)
            .await
            .expect("cancel_tx")
            .expect("available job cancels");
    }
    tx.commit().await.expect("commit cancels");
    assert_eq!(claim_cursor(&pool, &store, queue, 4).await, seqs[0]);

    let advanced = advance_pinning_lanes(&store, &pool).await;
    assert_eq!(
        advanced.len(),
        1,
        "only the tombstoned head moves: {advanced:?}"
    );
    assert_eq!(
        (
            advanced[0].queue.as_str(),
            advanced[0].from_seq,
            advanced[0].to_seq
        ),
        (queue, seqs[0], seqs[2]),
        "the cursor stops exactly at the first live row"
    );
    assert_eq!(claim_cursor(&pool, &store, queue, 4).await, seqs[2]);
    assert_eq!(
        claim_cursor(&pool, &store, live_head, 4).await,
        live_head_cursor,
        "a lane with a live head row is left alone"
    );
    assert!(lane_pins_slot(&pool, &store, 0, queue, 4).await);
    assert!(lane_pins_slot(&pool, &store, 0, live_head, 4).await);
    assert_queue_prune_pinned(&store, &pool, 0).await;
    assert!(
        advance_pinning_lanes(&store, &pool).await.is_empty(),
        "a live head row is never passed"
    );

    let mut claimed = Vec::new();
    for _ in 0..3 {
        claimed.extend(
            claim_and_complete(&store, &pool, queue, 10, Duration::ZERO)
                .await
                .into_iter()
                .map(|job| job.job.id),
        );
    }
    assert_eq!(claimed, vec![jobs[2], jobs[4]]);
    let live: Vec<i64> = claim_and_complete(&store, &pool, live_head, 10, Duration::ZERO)
        .await
        .into_iter()
        .map(|job| job.job.id)
        .collect();
    assert_eq!(live, live_jobs);
    advance_pinning_lanes(&store, &pool).await;
    assert_queue_prune_reclaims(&store, &pool, 0).await;

    let counts = store
        .queue_counts(&pool, queue)
        .await
        .expect("queue counts");
    assert_eq!(
        (counts.available, counts.running, counts.terminal),
        (0, 0, 4)
    );
    let moved: Vec<i64> = claim_and_complete(&store, &pool, moved_to, 10, Duration::ZERO)
        .await
        .into_iter()
        .map(|job| job.job.id)
        .collect();
    assert_eq!(moved, vec![jobs[1], jobs[0]], "moved in that order");
}

/// #779: rows already claimed sit behind a claim cursor that a lost
/// post-commit advance, or a failover, left behind them. The advance passes
/// them on the claim evidence the claim path trusts in the store's mode, a
/// cursor that then falls back again is tolerated, and no row is claimed
/// twice.
async fn assert_advance_passes_claimed_rows(schema: &str, lease_claim_receipts: bool) {
    let (_db_guard, pool) = setup_pool(6).await;
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            lease_claim_receipts,
            ..Default::default()
        },
    )
    .await;
    let queue = "qs_advance_claimed_prefix";
    let moved_to = "qs_advance_claimed_prefix_dest";

    let jobs = enqueue_lane(&pool, &store, queue, 3, 4).await;
    let seqs = first_lane_seqs(&pool, &store, &jobs).await;
    assert_rotated_to(&store, &pool, 1).await;
    let start = claim_cursor(&pool, &store, queue, 3).await;

    let claimed: Vec<i64> = claim_and_complete(&store, &pool, queue, 2, Duration::ZERO)
        .await
        .into_iter()
        .map(|job| job.job.id)
        .collect();
    assert_eq!(claimed, jobs[..2]);
    assert!(store
        .move_queue(&pool, jobs[3], moved_to, None)
        .await
        .expect("move queue"));
    rewind_claim_cursor(&pool, &store, queue, 3, start).await;
    assert!(lane_pins_slot(&pool, &store, 0, queue, 3).await);

    let advanced = advance_pinning_lanes(&store, &pool).await;
    assert_eq!(advanced.len(), 1, "{advanced:?}");
    assert_eq!(
        (advanced[0].from_seq, advanced[0].to_seq),
        (start, seqs[2]),
        "the cursor passes the claimed rows and stops at the live one"
    );

    rewind_claim_cursor(&pool, &store, queue, 3, start).await;
    let mut claimed = Vec::new();
    for _ in 0..4 {
        claimed.extend(
            claim_and_complete(&store, &pool, queue, 10, Duration::ZERO)
                .await
                .into_iter()
                .map(|job| job.job.id),
        );
    }
    assert_eq!(
        claimed,
        vec![jobs[2]],
        "a fallen-back cursor never claims a row twice"
    );
    advance_pinning_lanes(&store, &pool).await;
    assert!(!lane_pins_slot(&pool, &store, 0, queue, 3).await);
    assert_queue_prune_reclaims(&store, &pool, 0).await;
    let counts = store
        .queue_counts(&pool, queue)
        .await
        .expect("queue counts");
    assert_eq!(
        (counts.available, counts.running, counts.terminal),
        (0, 0, 3)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_spent_claim_head_advance_passes_claimed_rows_with_receipts() {
    assert_advance_passes_claimed_rows("awa_qs_advance_claimed_receipts", true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_spent_claim_head_advance_passes_claimed_rows_without_receipts() {
    assert_advance_passes_claimed_rows("awa_qs_advance_claimed_legacy", false).await;
}

/// #779: a job whose claimed row the advance passes after the job was retried,
/// rescued or moved runs exactly once more, from where it now lives; the
/// passed row is never claimed again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_spent_claim_head_advance_does_not_resurrect_retried_rescued_or_moved_rows() {
    let (_db_guard, pool) = setup_pool(6).await;
    let store = create_ring_pin_store(&pool, "awa_qs_advance_retry").await;
    let schema = store.schema().to_string();
    let queue = "qs_advance_retry";
    let moved_to = "qs_advance_retry_dest";

    let jobs = enqueue_lane(&pool, &store, queue, 2, 4).await;
    let seqs = first_lane_seqs(&pool, &store, &jobs).await;
    assert_rotated_to(&store, &pool, 1).await;
    let start = claim_cursor(&pool, &store, queue, 2).await;

    // jobs[0]: claimed, then retried.
    let first = store
        .claim_runtime_batch(&pool, queue, 1, Duration::from_secs(60))
        .await
        .expect("claim");
    assert_eq!(first[0].job.id, jobs[0]);
    store
        .retry_after(&pool, jobs[0], first[0].job.run_lease, Duration::ZERO, None)
        .await
        .expect("retry after")
        .expect("running job retries");
    // jobs[1]: claimed, then rescued past its deadline.
    let second = store
        .claim_runtime_batch(&pool, queue, 1, Duration::from_secs(60))
        .await
        .expect("claim");
    assert_eq!(second[0].job.id, jobs[1]);
    sqlx::query(&format!(
        "UPDATE {schema}.lease_claims
         SET deadline_at = clock_timestamp() - interval '1 millisecond'
         WHERE job_id = $1 AND run_lease = $2"
    ))
    .bind(jobs[1])
    .bind(second[0].job.run_lease)
    .execute(&pool)
    .await
    .expect("expire deadline");
    let rescued = store
        .rescue_expired_deadlines(&pool)
        .await
        .expect("rescue expired deadlines");
    assert_eq!(
        rescued.iter().map(|job| job.id).collect::<Vec<_>>(),
        vec![jobs[1]]
    );
    // jobs[2]: moved.
    assert!(store
        .move_queue(&pool, jobs[2], moved_to, None)
        .await
        .expect("move queue"));
    sqlx::query(&format!(
        "UPDATE {schema}.deferred_jobs SET run_at = clock_timestamp() WHERE job_id = ANY($1)"
    ))
    .bind(&jobs[..2])
    .execute(&pool)
    .await
    .expect("make the retries due");
    store
        .promote_due(&pool, JobState::Retryable, 10)
        .await
        .expect("promote retryable");

    rewind_claim_cursor(&pool, &store, queue, 2, start).await;
    let advanced = advance_pinning_lanes(&store, &pool).await;
    assert_eq!(advanced.len(), 1, "{advanced:?}");
    assert_eq!(
        (advanced[0].from_seq, advanced[0].to_seq),
        (start, seqs[3]),
        "the claimed and moved rows are passed, the live one is not"
    );

    let mut claimed = Vec::new();
    for _ in 0..4 {
        claimed.extend(
            claim_and_complete(&store, &pool, queue, 10, Duration::ZERO)
                .await
                .into_iter()
                .map(|job| (job.job.id, job.job.attempt)),
        );
    }
    claimed.sort_unstable();
    let mut expected = vec![(jobs[0], 2), (jobs[1], 2), (jobs[3], 1)];
    expected.sort_unstable();
    assert_eq!(
        claimed, expected,
        "each job runs once more, at its next attempt"
    );
    let moved: Vec<(i64, i16)> = claim_and_complete(&store, &pool, moved_to, 10, Duration::ZERO)
        .await
        .into_iter()
        .map(|job| (job.job.id, job.job.attempt))
        .collect();
    assert_eq!(moved, vec![(jobs[2], 1)]);
    assert!(claim_and_complete(&store, &pool, queue, 10, Duration::ZERO)
        .await
        .is_empty());
}

/// Leave `count` rolled-back reservations on the lane: positions an enqueue
/// reserved and never committed.
async fn reserve_and_roll_back(
    pool: &sqlx::PgPool,
    store: &QueueStorage,
    queue: &str,
    priority: i16,
    count: i64,
) {
    let schema = store.schema();
    let mut tx = pool.begin().await.expect("begin");
    sqlx::query(&format!(
        "SELECT {schema}.reserve_enqueue_seq($1, $2, 0::smallint, $3)"
    ))
    .bind(queue)
    .bind(priority)
    .bind(count)
    .execute(&mut *tx)
    .await
    .expect("reserve lane positions");
    tx.rollback().await.expect("roll back the reservation");
}

/// #779: a run of rolled-back reservations longer than one window, between
/// the claim cursor and the lane's next committed rows, is crossed: the
/// committed row behind it proves no earlier position can still commit. The
/// maintenance advance then passes the moved row behind the gap and stops at
/// the live one, and a drain moves its lane's cursor past the same shape.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_spent_claim_advance_crosses_rolled_back_reservations() {
    let (_db_guard, pool) = setup_pool(6).await;
    let store = create_ring_pin_store(&pool, "awa_qs_advance_gap").await;
    let queue = "qs_advance_gap";
    let drained = "qs_advance_gap_drained";

    for lane in [queue, drained] {
        let first = enqueue_lane(&pool, &store, lane, 2, 1).await;
        let claimed = claim_and_complete(&store, &pool, lane, 1, Duration::ZERO).await;
        assert_eq!(claimed[0].job.id, first[0]);
        reserve_and_roll_back(&pool, &store, lane, 2, 2_500).await;
    }
    let jobs = enqueue_lane(&pool, &store, queue, 2, 2).await;
    let drained_jobs = enqueue_lane(&pool, &store, drained, 2, 3).await;
    let seqs = first_lane_seqs(&pool, &store, &jobs).await;
    let drained_seqs = first_lane_seqs(&pool, &store, &drained_jobs).await;
    let start = claim_cursor(&pool, &store, queue, 2).await;
    assert!(seqs[0] - start >= 2_500, "the gap is wider than one window");
    assert_rotated_to(&store, &pool, 1).await;

    assert!(store
        .move_queue(&pool, jobs[0], "qs_advance_gap_dest", None)
        .await
        .expect("move queue"));
    let advanced = advance_pinning_lanes(&store, &pool).await;
    assert_eq!(advanced.len(), 1, "{advanced:?}");
    assert_eq!(
        (advanced[0].from_seq, advanced[0].to_seq),
        (start, seqs[1]),
        "the advance crosses the gap and the moved row, and stops at the live row"
    );

    assert_eq!(
        admin::drain_queue(&pool, drained)
            .await
            .expect("drain queue"),
        3
    );
    assert_eq!(
        claim_cursor(&pool, &store, drained, 2).await,
        drained_seqs[2] + 1,
        "a drain moves its lane's cursor across the gap and its cancelled rows"
    );

    let claimed: Vec<i64> = claim_and_complete(&store, &pool, queue, 10, Duration::ZERO)
        .await
        .into_iter()
        .map(|job| job.job.id)
        .collect();
    assert_eq!(claimed, vec![jobs[1]]);
    assert_queue_prune_reclaims(&store, &pool, 0).await;
}

/// Enqueue `count` jobs on one lane in batches of 1,000; returns their ids in
/// lane order.
async fn enqueue_lane_in_batches(
    pool: &sqlx::PgPool,
    store: &QueueStorage,
    queue: &str,
    priority: i16,
    count: usize,
) -> Vec<i64> {
    for start in (0..count).step_by(1_000) {
        let params: Vec<_> = (start..count.min(start + 1_000))
            .map(|n| {
                insert::params_with(
                    &CompleteJob { id: n as i64 },
                    InsertOpts {
                        queue: queue.to_string(),
                        priority,
                        ..Default::default()
                    },
                )
                .expect("build insert params")
            })
            .collect();
        store
            .enqueue_params_batch(pool, &params)
            .await
            .expect("enqueue batch");
    }
    sqlx::query_scalar(&format!(
        "SELECT job_id FROM {}.ready_entries
         WHERE queue = $1 AND priority = $2 ORDER BY lane_seq",
        store.schema()
    ))
    .bind(queue)
    .bind(priority)
    .fetch_all(pool)
    .await
    .expect("read lane job ids")
}

/// Cancel `job_ids` newest first, `chunk_size` per call. The tombstones land
/// behind the lane's claim cursor, which only follows the call that cancels
/// the lane's first job.
async fn cancel_newest_first(pool: &sqlx::PgPool, job_ids: &[i64], chunk_size: usize) {
    for chunk in job_ids.rchunks(chunk_size) {
        let cancelled = admin::bulk_cancel(pool, chunk).await.expect("bulk cancel");
        assert_eq!(cancelled.len(), chunk.len());
    }
}

/// #800: one time-budgeted read steps over a cancelled lane that the
/// four-window read needs many calls for, so the lane stops pinning the
/// ring after one maintenance read, not one per 4,000 positions.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_queue_ring_pin_budgeted_advance_releases_a_large_cancelled_lane() {
    const JOBS: usize = 20_000;
    let (_db_guard, pool) = setup_pool(6).await;
    let store = create_ring_pin_store(&pool, "awa_qs_advance_budget_large").await;
    let queue = "qs_advance_budget_large";

    let jobs = enqueue_lane_in_batches(&pool, &store, queue, 2, JOBS).await;
    assert_rotated_to(&store, &pool, 1).await;
    cancel_newest_first(&pool, &jobs, 1_000).await;
    let end = first_lane_seqs(&pool, &store, &jobs[JOBS - 1..]).await[0] + 1;
    let pin = store
        .queue_ring_pin(&pool)
        .await
        .expect("read queue ring pin")
        .expect("the cancelled lane pins slot 0");

    let outcome = store
        .advance_spent_claim_heads_within(&pool, &pin.lanes, Duration::from_secs(60))
        .await
        .expect("advance spent claim heads");
    assert!(outcome.failed.is_empty(), "no lane fails: {outcome:?}");
    assert!(!outcome.budget_exhausted);
    assert_eq!(outcome.advanced.len(), 1);
    assert!(
        outcome.windows > 4 * 4,
        "{} windows ran in one read; a read of four windows would have needed {} reads",
        outcome.windows,
        outcome.windows.div_ceil(4)
    );
    assert_eq!(claim_cursor(&pool, &store, queue, 2).await, end);
    assert!(store
        .queue_ring_pin(&pool)
        .await
        .expect("read queue ring pin")
        .is_none());
    assert_queue_prune_reclaims(&store, &pool, 0).await;
}

/// #800: a read that runs out of budget reports it, always runs one window,
/// and the following reads finish the lane.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_queue_ring_pin_advance_budget_bounds_a_read() {
    let (_db_guard, pool) = setup_pool(6).await;
    let store = create_ring_pin_store(&pool, "awa_qs_advance_budget_bound").await;
    let queue = "qs_advance_budget_bound";

    let jobs = enqueue_lane_in_batches(&pool, &store, queue, 2, 3_000).await;
    assert_rotated_to(&store, &pool, 1).await;
    cancel_newest_first(&pool, &jobs, 1_000).await;
    let start = claim_cursor(&pool, &store, queue, 2).await;
    let end = first_lane_seqs(&pool, &store, &jobs[2_999..]).await[0] + 1;
    let expected_reads = ((end - start) as usize).div_ceil(1_000);
    assert!(expected_reads >= 2);

    let mut reads = 0;
    while let Some(pin) = store
        .queue_ring_pin(&pool)
        .await
        .expect("read queue ring pin")
    {
        let outcome = store
            .advance_spent_claim_heads_within(&pool, &pin.lanes, Duration::ZERO)
            .await
            .expect("advance spent claim heads");
        reads += 1;
        assert_eq!(outcome.windows, 1, "a zero budget still runs one window");
        assert_eq!(
            outcome.budget_exhausted,
            claim_cursor(&pool, &store, queue, 2).await < end,
            "the read reports spent rows left behind"
        );
        assert!(reads <= expected_reads, "each read moves a full window");
    }
    assert_eq!(reads, expected_reads);
}

/// #800: lanes take windows in turn and each gets one whatever the budget,
/// so a long spent prefix on the first lane does not hold back the lanes
/// after it, read after read.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_queue_ring_pin_advance_budget_is_shared_between_lanes() {
    let (_db_guard, pool) = setup_pool(6).await;
    let store = create_ring_pin_store(&pool, "awa_qs_advance_budget_shared").await;
    let queue = "qs_advance_budget_shared";

    let lanes = [
        (
            1_i16,
            enqueue_lane_in_batches(&pool, &store, queue, 1, 4_000).await,
        ),
        (
            2_i16,
            enqueue_lane_in_batches(&pool, &store, queue, 2, 4_000).await,
        ),
    ];
    assert_rotated_to(&store, &pool, 1).await;
    let mut spans = Vec::new();
    for (priority, jobs) in &lanes {
        cancel_newest_first(&pool, jobs, 1_000).await;
        let start = claim_cursor(&pool, &store, queue, *priority).await;
        let end = first_lane_seqs(&pool, &store, &jobs[jobs.len() - 1..]).await[0] + 1;
        assert!(end - start > 1_000, "lane {priority} needs several windows");
        spans.push((*priority, start, end));
    }

    let mut reads = 0;
    while let Some(pin) = store
        .queue_ring_pin(&pool)
        .await
        .expect("read queue ring pin")
    {
        let mut before = Vec::new();
        for (priority, _, _) in &spans {
            before.push(claim_cursor(&pool, &store, queue, *priority).await);
        }
        let outcome = store
            .advance_spent_claim_heads_within(&pool, &pin.lanes, Duration::ZERO)
            .await
            .expect("advance spent claim heads");
        reads += 1;
        assert!(outcome.failed.is_empty(), "no lane fails: {outcome:?}");
        for ((priority, _, end), before) in spans.iter().zip(before) {
            let after = claim_cursor(&pool, &store, queue, *priority).await;
            if before < *end {
                assert_eq!(
                    after,
                    (before + 1_000).min(*end),
                    "read {reads} gave lane {priority} one window"
                );
            }
        }
        assert!(reads <= 4, "both lanes are released within four reads");
    }
    for (priority, _, end) in &spans {
        assert_eq!(claim_cursor(&pool, &store, queue, *priority).await, *end);
    }
}

/// #800: the advance stops at the first window that reaches a row that can
/// still be claimed, and a lane whose head is live costs no window.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_queue_ring_pin_advance_stops_at_a_live_row() {
    let (_db_guard, pool) = setup_pool(6).await;
    let store = create_ring_pin_store(&pool, "awa_qs_advance_stops_early").await;
    let queue = "qs_advance_stops_early";

    let jobs = enqueue_lane_in_batches(&pool, &store, queue, 2, 3_000).await;
    assert_rotated_to(&store, &pool, 1).await;
    cancel_newest_first(&pool, &jobs[..1_800], 500).await;
    let start = claim_cursor(&pool, &store, queue, 2).await;
    let live = first_lane_seqs(&pool, &store, &jobs[1_800..1_801]).await[0];
    assert_eq!(live - start, 1_500);
    let pin = store
        .queue_ring_pin(&pool)
        .await
        .expect("read queue ring pin")
        .expect("the lane pins slot 0");

    let outcome = store
        .advance_spent_claim_heads_within(&pool, &pin.lanes, Duration::from_secs(60))
        .await
        .expect("advance spent claim heads");
    assert_eq!(
        outcome.windows, 2,
        "a full window, then one that meets a live row"
    );
    assert!(!outcome.budget_exhausted);
    assert_eq!(claim_cursor(&pool, &store, queue, 2).await, live);

    let pin = store
        .queue_ring_pin(&pool)
        .await
        .expect("read queue ring pin")
        .expect("the live rows still pin slot 0");
    let outcome = store
        .advance_spent_claim_heads_within(&pool, &pin.lanes, Duration::from_secs(60))
        .await
        .expect("advance spent claim heads");
    assert_eq!(outcome.windows, 0);
    assert!(outcome.advanced.is_empty());
    assert_eq!(claim_cursor(&pool, &store, queue, 2).await, live);
}

/// #800, run by hand: how long a leader takes to release the queue ring after
/// a large lane is cancelled newest first, and how long a claim on a second,
/// released lane takes while the advance runs. `AWA_MEASURE_LANE_JOBS` sets
/// the lane size (default 200,000) and `AWA_MEASURE_ROTATE_MS` the queue
/// rotation interval (default 1,000).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "measurement: run by hand with --ignored --nocapture"]
async fn measure_queue_ring_release_after_cancelling_a_large_lane() {
    let jobs_wanted: usize = std::env::var("AWA_MEASURE_LANE_JOBS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(200_000);
    let rotate = Duration::from_millis(
        std::env::var("AWA_MEASURE_ROTATE_MS")
            .ok()
            .and_then(|value| value.parse().ok())
            .unwrap_or(1_000),
    );
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_ring_release_measure";
    let claim_queue = "qs_ring_release_measure_claims";
    let store_config = ring_pin_store_config("awa_qs_ring_release_measure");
    let store = create_store_with_config(&pool, store_config.clone()).await;

    let jobs = enqueue_lane_in_batches(&pool, &store, queue, 2, jobs_wanted).await;
    backdate_ready_lane(&pool, &store, queue, 2, Duration::from_secs(600)).await;
    admin::pause_queue(&pool, queue, Some("measure"))
        .await
        .expect("pause queue");
    assert_rotated_to(&store, &pool, 1).await;
    let client = ring_pin_client_rotating_every(
        &pool,
        queue,
        QueueConfig {
            max_workers: 1,
            poll_interval: Duration::from_millis(25),
            ..QueueConfig::default()
        },
        store_config,
        CompleteWorker,
        rotate,
    );
    client.start().await.expect("start client");

    let cancel_started = Instant::now();
    cancel_newest_first(&pool, &jobs, 1_000).await;
    eprintln!(
        "[release-measure] jobs={jobs_wanted} cancelled_in={:?}",
        cancel_started.elapsed()
    );
    let release_timeout = Duration::from_secs(1_800);
    // Outlives the run, so no abandoned probe is rescued and claimed in place
    // of a later one.
    let claim_deadline = release_timeout * 2;
    let cancelled_at = Instant::now();
    let mut claim_latencies = Vec::new();
    let released_after = loop {
        let pin = store.queue_ring_pin(&pool).await.expect("read pin");
        if pin.is_none() {
            break cancelled_at.elapsed();
        }
        // Claim latency on a lane that is not pinned. The insert is outside
        // the timed window, and so is any lookup of the new job.
        let params = [insert::params_with(
            &CompleteJob { id: -1 },
            InsertOpts {
                queue: claim_queue.to_string(),
                priority: 2,
                ..Default::default()
            },
        )
        .expect("build probe insert params")];
        store
            .enqueue_params_batch(&pool, &params)
            .await
            .expect("enqueue probe job");
        let enqueued = Instant::now();
        loop {
            let claimed = store
                .claim_runtime_batch(&pool, claim_queue, 1, claim_deadline)
                .await
                .expect("claim");
            if !claimed.is_empty() {
                break;
            }
            assert!(
                enqueued.elapsed() < Duration::from_secs(30),
                "the unpinned lane's job is claimed"
            );
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        claim_latencies.push(enqueued.elapsed());
        assert!(
            cancelled_at.elapsed() < release_timeout,
            "the ring is released"
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    };
    claim_latencies.sort();
    let percentile = |fraction: f64| {
        claim_latencies
            .get(
                ((claim_latencies.len() as f64 * fraction) as usize)
                    .min(claim_latencies.len().saturating_sub(1)),
            )
            .copied()
    };
    eprintln!(
        "[release-measure] jobs={jobs_wanted} rotate={rotate:?} released_after={released_after:?} \
         claim_probes={} claim_p50={:?} claim_p95={:?} claim_max={:?}",
        claim_latencies.len(),
        percentile(0.5),
        percentile(0.95),
        claim_latencies.last()
    );
    client.shutdown(Duration::from_secs(5)).await;
}

/// #779 cost check, run by hand: the advance's probe and window statements on
/// a lane whose backlog is spread over many ready segments, and a claim on a
/// lane whose claim head another transaction holds. Prints timings.
/// `AWA_MEASURE_SEGMENTS` sets the backlog's segment count (default 5,000).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "measurement: run by hand with --ignored --nocapture"]
async fn measure_spent_claim_head_advance_with_a_segment_backlog() {
    let segments_wanted: usize = std::env::var("AWA_MEASURE_SEGMENTS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(5_000);
    let (_db_guard, pool) = setup_pool(6).await;
    let store = create_ring_pin_store(&pool, "awa_qs_advance_measure").await;
    let schema = store.schema().to_string();
    let queue = "qs_advance_measure";

    // One enqueue per job: each is its own ready segment.
    let jobs = enqueue_lane(&pool, &store, queue, 2, segments_wanted).await;
    let segments: i64 = sqlx::query_scalar(&format!(
        "SELECT count(*) FROM {schema}.ready_segments WHERE queue = $1"
    ))
    .bind(queue)
    .fetch_one(&pool)
    .await
    .expect("count segments");
    assert_eq!(segments, segments_wanted as i64);
    assert_rotated_to(&store, &pool, 1).await;
    let pin = store
        .queue_ring_pin(&pool)
        .await
        .expect("read pin")
        .expect("the backlog pins slot 0");

    let mut probe_only = Vec::new();
    for _ in 0..7 {
        let started = Instant::now();
        let advanced = store
            .advance_spent_claim_heads(&pool, &pin.lanes, 4)
            .await
            .expect("advance")
            .advanced;
        probe_only.push(started.elapsed());
        assert!(advanced.is_empty(), "a live head is not advanced");
    }
    let mut advance = Vec::new();
    for job_id in &jobs[..7] {
        assert!(store
            .move_queue(&pool, *job_id, "qs_advance_measure_dest", None)
            .await
            .expect("move queue"));
        let started = Instant::now();
        let advanced = store
            .advance_spent_claim_heads(&pool, &pin.lanes, 4)
            .await
            .expect("advance")
            .advanced;
        advance.push(started.elapsed());
        assert_eq!(advanced.len(), 1);
        assert_eq!(advanced[0].to_seq - advanced[0].from_seq, 1);
    }
    probe_only.sort();
    advance.sort();
    eprintln!(
        "[advance-measure] segments={segments_wanted} probe_only_median={:?} probe_only_max={:?} advance_median={:?} advance_max={:?}",
        probe_only[3], probe_only[6], advance[3], advance[6]
    );

    let mut holder = pool.begin().await.expect("begin");
    sqlx::query(&format!(
        "SELECT 1 FROM {schema}.queue_claim_heads WHERE queue = $1 FOR UPDATE"
    ))
    .bind(queue)
    .execute(&mut *holder)
    .await
    .expect("hold the claim head");
    let started = Instant::now();
    let claimed = store
        .claim_runtime_batch(&pool, queue, 1, Duration::from_secs(60))
        .await
        .expect("claim");
    let held_claim = started.elapsed();
    holder.rollback().await.expect("release");
    assert!(
        claimed.is_empty(),
        "a claim skips a lane whose head is held"
    );
    eprintln!(
        "[advance-measure] claim_with_head_held={held_claim:?} claimed={}",
        claimed.len()
    );
}

/// #779: a lane whose advance fails with an error other than lock
/// contention is reported as failed, and the lanes after it are still
/// advanced.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_spent_claim_head_advance_continues_past_a_failing_lane() {
    let (_db_guard, pool) = setup_pool(6).await;
    let store = create_ring_pin_store(&pool, "awa_qs_advance_failing_lane").await;
    let schema = store.schema().to_string();
    let failing = "qs_advance_a_failing";
    let healthy = "qs_advance_b_healthy";

    let mut lanes = HashMap::new();
    for queue in [failing, healthy] {
        lanes.insert(queue, enqueue_lane(&pool, &store, queue, 2, 2).await);
    }
    assert_rotated_to(&store, &pool, 1).await;
    for queue in [failing, healthy] {
        assert!(store
            .move_queue(&pool, lanes[queue][0], "qs_advance_failing_dest", None)
            .await
            .expect("move queue"));
    }
    // A lane with no enqueue head fails its window read; the probe does not
    // read enqueue heads, so the lane is still a candidate.
    sqlx::query(&format!(
        "DELETE FROM {schema}.queue_enqueue_heads WHERE queue = $1"
    ))
    .bind(failing)
    .execute(&pool)
    .await
    .expect("drop the failing lane's enqueue head");

    let pin = store
        .queue_ring_pin(&pool)
        .await
        .expect("read pin")
        .expect("both lanes pin slot 0");
    let outcome = store
        .advance_spent_claim_heads(&pool, &pin.lanes, 4)
        .await
        .expect("a failing lane does not fail the call");
    assert_eq!(
        outcome
            .failed
            .iter()
            .map(|lane| lane.queue.as_str())
            .collect::<Vec<_>>(),
        vec![failing]
    );
    assert_eq!(
        outcome
            .advanced
            .iter()
            .map(|lane| lane.queue.as_str())
            .collect::<Vec<_>>(),
        vec![healthy],
        "the lane after the failing one is still advanced"
    );
    let seqs = first_lane_seqs(&pool, &store, &lanes[healthy]).await;
    assert_eq!(claim_cursor(&pool, &store, healthy, 2).await, seqs[1]);
}

/// #779: the advance reads which claim evidence to trust from the schema's
/// installed claim function, not from the store's configuration: a store
/// configured without receipts, on a schema installed with them, reads only
/// the receipt evidence and so does not touch `leases`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_spent_claim_head_advance_uses_the_schema_claim_mode() {
    let (_db_guard, pool) = setup_pool(6).await;
    let schema = "awa_qs_advance_schema_mode";
    let installed = create_ring_pin_store(&pool, schema).await;
    let queue = "qs_advance_schema_mode";
    let jobs = enqueue_lane(&pool, &installed, queue, 2, 2).await;
    assert_rotated_to(&installed, &pool, 1).await;
    assert!(installed
        .move_queue(&pool, jobs[0], "qs_advance_schema_mode_dest", None)
        .await
        .expect("move queue"));
    let pin = installed
        .queue_ring_pin(&pool)
        .await
        .expect("read pin")
        .expect("the moved row pins slot 0");

    let misconfigured = QueueStorage::new(QueueStorageConfig {
        schema: schema.to_string(),
        queue_slot_count: 4,
        lease_slot_count: 2,
        lease_claim_receipts: false,
        ..Default::default()
    })
    .expect("store");
    let mut holder = pool.begin().await.expect("begin");
    sqlx::query(&format!(
        "LOCK TABLE {schema}.leases IN ACCESS EXCLUSIVE MODE"
    ))
    .execute(&mut *holder)
    .await
    .expect("hold leases");
    let outcome = tokio::time::timeout(
        ci_timing::scaled_timeout(Duration::from_secs(5)),
        misconfigured.advance_spent_claim_heads(&pool, &pin.lanes, 4),
    )
    .await
    .expect("the advance does not wait")
    .expect("advance");
    holder.rollback().await.expect("release");
    assert!(outcome.failed.is_empty(), "{outcome:?}");
    assert_eq!(
        outcome.advanced.len(),
        1,
        "the receipt-mode advance does not read leases, so it is not held back"
    );
    let seqs = first_lane_seqs(&pool, &installed, &jobs).await;
    assert_eq!(claim_cursor(&pool, &installed, queue, 2).await, seqs[1]);
}

/// #779: `drain_queue` and the maintenance advance running at once on the
/// same lane leave every drained job cancelled exactly once, never claimed,
/// and the lane's cursor past them, so the next job enqueued is the next
/// claimed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_spent_claim_head_advance_racing_drain_queue() {
    const JOBS: usize = 2_500;
    let (_db_guard, pool) = setup_pool(10).await;
    let store = Arc::new(create_ring_pin_store(&pool, "awa_qs_advance_drain_race").await);
    let queue = "qs_advance_drain_race";

    let params: Vec<_> = (0..JOBS)
        .map(|n| {
            insert::params_with(
                &CompleteJob { id: n as i64 },
                InsertOpts {
                    queue: queue.to_string(),
                    priority: 2,
                    ..Default::default()
                },
            )
            .expect("insert params")
        })
        .collect();
    store
        .enqueue_params_batch(&pool, &params)
        .await
        .expect("enqueue");
    assert_rotated_to(&store, &pool, 1).await;
    let mut tx = pool.begin().await.expect("begin");
    let head: i64 = sqlx::query_scalar(&format!(
        "SELECT job_id FROM {}.ready_entries WHERE queue = $1 ORDER BY lane_seq LIMIT 1",
        store.schema()
    ))
    .bind(queue)
    .fetch_one(&mut *tx)
    .await
    .expect("read head");
    admin::cancel_tx(&mut tx, head)
        .await
        .expect("cancel_tx")
        .expect("available job cancels");
    tx.commit().await.expect("commit");

    let stop = Arc::new(AtomicBool::new(false));
    let passes = Arc::new(AtomicUsize::new(0));
    let advancer = {
        let (store, pool, stop, passes) =
            (store.clone(), pool.clone(), stop.clone(), passes.clone());
        tokio::spawn(async move {
            while !stop.load(Ordering::SeqCst) {
                advance_pinning_lanes(&store, &pool).await;
                passes.fetch_add(1, Ordering::SeqCst);
                tokio::task::yield_now().await;
            }
        })
    };
    let deadline = Instant::now() + ci_timing::scaled_timeout(Duration::from_secs(10));
    while passes.load(Ordering::SeqCst) == 0 {
        assert!(Instant::now() < deadline, "the advance loop runs");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let passes_before = passes.load(Ordering::SeqCst);
    let drained = admin::drain_queue(&pool, queue).await.expect("drain queue");
    let passes_during = passes.load(Ordering::SeqCst) - passes_before;
    stop.store(true, Ordering::SeqCst);
    advancer.await.expect("advancer");
    assert_eq!(
        drained as usize,
        JOBS - 1,
        "every available job is drained once"
    );
    assert!(passes_during >= 1, "the advance ran while the drain did");

    let next = enqueue_lane(&pool, &store, queue, 2, 1).await;
    let mut claimed = Vec::new();
    for _ in 0..3 {
        claimed.extend(
            claim_and_complete(&store, &pool, queue, 10, Duration::ZERO)
                .await
                .into_iter()
                .map(|job| job.job.id),
        );
    }
    assert_eq!(claimed, next, "no drained job is claimed");
    assert!(!lane_pins_slot(&pool, &store, 0, queue, 2).await);
    assert_queue_prune_reclaims(&store, &pool, 0).await;
    let counts = store
        .queue_counts(&pool, queue)
        .await
        .expect("queue counts");
    assert_eq!(
        (counts.available, counts.running, counts.terminal),
        (0, 0, JOBS as i64 + 1)
    );
}

/// #779: `awa.delete_job_compat`, which tombstones a ready row without
/// taking the lane's claim head, racing the advance on the same lane: the
/// deleted jobs are never claimed, the live job behind them is claimed once,
/// and the lane stops pinning the slot.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_spent_claim_head_advance_racing_compat_delete() {
    const JOBS: usize = 200;
    let (_db_guard, pool) = setup_pool(10).await;
    let store = Arc::new(create_ring_pin_store(&pool, "awa_qs_advance_compat_delete").await);
    let queue = "qs_advance_compat_delete";

    let jobs = enqueue_lane(&pool, &store, queue, 2, JOBS + 1).await;
    assert_rotated_to(&store, &pool, 1).await;
    let first: bool = sqlx::query_scalar("SELECT awa.delete_job_compat($1)")
        .bind(jobs[0])
        .fetch_one(&pool)
        .await
        .expect("delete_job_compat");
    assert!(first);

    let stop = Arc::new(AtomicBool::new(false));
    let advancer = {
        let (store, pool, stop) = (store.clone(), pool.clone(), stop.clone());
        tokio::spawn(async move {
            let mut advances = 0;
            while !stop.load(Ordering::SeqCst) {
                advances += advance_pinning_lanes(&store, &pool).await.len();
                tokio::task::yield_now().await;
            }
            advances
        })
    };
    for job_id in jobs[1..JOBS].iter().rev() {
        let deleted: bool = sqlx::query_scalar("SELECT awa.delete_job_compat($1)")
            .bind(job_id)
            .fetch_one(&pool)
            .await
            .expect("delete_job_compat");
        assert!(deleted);
    }
    // Let the advance catch up with the last deletes.
    let deadline = Instant::now() + ci_timing::scaled_timeout(Duration::from_secs(10));
    let live_seq = first_lane_seqs(&pool, &store, &jobs[JOBS..]).await[0];
    while claim_cursor(&pool, &store, queue, 2).await != live_seq {
        assert!(
            Instant::now() < deadline,
            "the advance reaches the live job"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    stop.store(true, Ordering::SeqCst);
    let advances = advancer.await.expect("advancer");
    assert!(advances >= 1);

    let mut claimed = Vec::new();
    for _ in 0..3 {
        claimed.extend(
            claim_and_complete(&store, &pool, queue, 10, Duration::ZERO)
                .await
                .into_iter()
                .map(|job| job.job.id),
        );
    }
    assert_eq!(claimed, vec![jobs[JOBS]], "only the live job is claimed");
    assert!(!lane_pins_slot(&pool, &store, 0, queue, 2).await);
}

/// #779: the advance races live claims and moves on the same lane. Every job
/// is claimed exactly once, from the queue it is in when claimed, and the
/// lane stops pinning the slot.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_spent_claim_head_advance_racing_claims_and_moves_claims_each_job_once() {
    const JOBS: usize = 300;
    let (_db_guard, pool) = setup_pool(12).await;
    let store = Arc::new(create_ring_pin_store(&pool, "awa_qs_advance_race").await);
    let queue = "qs_advance_race";
    let moved_to = "qs_advance_race_dest";

    let jobs = enqueue_lane(&pool, &store, queue, 2, JOBS).await;
    assert_rotated_to(&store, &pool, 1).await;

    // Tombstone a head prefix, so the advance has work before claims start.
    let mut moved = Vec::new();
    for job_id in jobs[..20].iter().rev() {
        assert!(store
            .move_queue(&pool, *job_id, moved_to, None)
            .await
            .expect("move queue"));
        moved.push(*job_id);
    }

    let stop = Arc::new(AtomicBool::new(false));
    let advances = Arc::new(AtomicUsize::new(0));
    let advancer = {
        let (store, pool, stop, advances) =
            (store.clone(), pool.clone(), stop.clone(), advances.clone());
        tokio::spawn(async move {
            while !stop.load(Ordering::SeqCst) {
                advances.fetch_add(
                    advance_pinning_lanes(&store, &pool).await.len(),
                    Ordering::SeqCst,
                );
                tokio::task::yield_now().await;
            }
        })
    };
    let deadline = Instant::now() + ci_timing::scaled_timeout(Duration::from_secs(10));
    while advances.load(Ordering::SeqCst) == 0 {
        assert!(
            Instant::now() < deadline,
            "the advance passes the moved prefix"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }

    let mover = {
        let (store, pool) = (store.clone(), pool.clone());
        let candidates: Vec<i64> = jobs[20..].iter().rev().step_by(3).copied().collect();
        tokio::spawn(async move {
            let mut moved = Vec::new();
            for job_id in candidates {
                if store
                    .move_queue(&pool, job_id, moved_to, None)
                    .await
                    .expect("move queue")
                {
                    moved.push(job_id);
                }
            }
            moved
        })
    };
    let mut claimers = Vec::new();
    for _ in 0..2 {
        let (store, pool, stop) = (store.clone(), pool.clone(), stop.clone());
        claimers.push(tokio::spawn(async move {
            let mut claimed = Vec::new();
            let mut idle = 0;
            while idle < 20 || !stop.load(Ordering::SeqCst) {
                let batch = claim_and_complete(&store, &pool, queue, 5, Duration::ZERO).await;
                if batch.is_empty() {
                    idle += 1;
                    tokio::time::sleep(Duration::from_millis(5)).await;
                } else {
                    idle = 0;
                    claimed.extend(batch.into_iter().map(|job| job.job.id));
                }
            }
            claimed
        }));
    }
    moved.extend(mover.await.expect("mover"));
    stop.store(true, Ordering::SeqCst);
    let mut claimed = Vec::new();
    for claimer in claimers {
        claimed.extend(claimer.await.expect("claimer"));
    }
    advancer.await.expect("advancer");

    let claimed_set: HashSet<i64> = claimed.iter().copied().collect();
    assert_eq!(claimed_set.len(), claimed.len(), "no job is claimed twice");
    let moved_set: HashSet<i64> = moved.iter().copied().collect();
    assert!(
        claimed_set.is_disjoint(&moved_set),
        "no moved job is claimed from its old queue"
    );
    let all: HashSet<i64> = jobs.iter().copied().collect();
    assert_eq!(
        claimed_set
            .union(&moved_set)
            .copied()
            .collect::<HashSet<_>>(),
        all,
        "no live job is skipped"
    );
    let mut from_dest = Vec::new();
    for _ in 0..(moved.len() / 50 + 2) {
        from_dest.extend(
            claim_and_complete(&store, &pool, moved_to, 100, Duration::ZERO)
                .await
                .into_iter()
                .map(|job| job.job.id),
        );
    }
    from_dest.sort_unstable();
    moved.sort_unstable();
    assert_eq!(
        from_dest, moved,
        "each moved job is claimed once where it now lives"
    );

    advance_pinning_lanes(&store, &pool).await;
    assert!(!lane_pins_slot(&pool, &store, 0, queue, 2).await);
    assert_queue_prune_reclaims(&store, &pool, 0).await;
    let counts = store
        .queue_counts(&pool, queue)
        .await
        .expect("queue counts");
    assert_eq!(
        (counts.available, counts.running, counts.terminal),
        (0, 0, claimed.len() as i64)
    );
}

/// #779: a tombstoned prefix longer than one call's window budget converges
/// over several calls, two of them racing as two leaders would, and the
/// cursor stops at the live row behind it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_spent_claim_head_advance_converges_over_a_long_prefix_with_two_leaders() {
    const TOMBSTONED: usize = 4_100;
    let (_db_guard, pool) = setup_pool(8).await;
    let store = create_ring_pin_store(&pool, "awa_qs_advance_long").await;
    let schema = store.schema().to_string();
    let queue = "qs_advance_long";

    let params: Vec<_> = (0..TOMBSTONED + 3)
        .map(|n| {
            insert::params_with(
                &CompleteJob { id: n as i64 },
                InsertOpts {
                    queue: queue.to_string(),
                    priority: 3,
                    ..Default::default()
                },
            )
            .expect("insert params")
        })
        .collect();
    store
        .enqueue_params_batch(&pool, &params)
        .await
        .expect("enqueue");
    let jobs: Vec<(i64, i64)> = sqlx::query_as(&format!(
        "SELECT job_id, lane_seq FROM {schema}.ready_entries WHERE queue = $1 ORDER BY lane_seq"
    ))
    .bind(queue)
    .fetch_all(&pool)
    .await
    .expect("read lane");
    assert_eq!(jobs.len(), TOMBSTONED + 3);
    assert_rotated_to(&store, &pool, 1).await;
    let start = claim_cursor(&pool, &store, queue, 3).await;
    assert_eq!(start, jobs[0].1);

    let mut tx = pool.begin().await.expect("begin");
    for (job_id, _) in jobs[..TOMBSTONED].iter().rev() {
        admin::cancel_tx(&mut tx, *job_id)
            .await
            .expect("cancel_tx")
            .expect("available job cancels");
    }
    tx.commit().await.expect("commit cancels");
    assert_eq!(claim_cursor(&pool, &store, queue, 3).await, start);

    let advanced = advance_pinning_lanes(&store, &pool).await;
    assert_eq!(advanced.len(), 1);
    assert_eq!(
        (advanced[0].from_seq, advanced[0].to_seq),
        (start, start + 4_000),
        "one call passes at most four windows of 1,000 positions"
    );
    assert!(lane_pins_slot(&pool, &store, 0, queue, 3).await);

    let (a, b) = tokio::join!(
        advance_pinning_lanes(&store, &pool),
        advance_pinning_lanes(&store, &pool)
    );
    assert!(
        a.len() + b.len() >= 1,
        "one of two racing leaders finishes the prefix: {a:?} {b:?}"
    );
    for _ in 0..2 {
        advance_pinning_lanes(&store, &pool).await;
    }
    assert_eq!(
        claim_cursor(&pool, &store, queue, 3).await,
        jobs[TOMBSTONED].1,
        "the cursor stops exactly at the first live row"
    );

    let mut claimed = Vec::new();
    for _ in 0..3 {
        claimed.extend(
            claim_and_complete(&store, &pool, queue, 10, Duration::ZERO)
                .await
                .into_iter()
                .map(|job| job.job.id),
        );
    }
    let expected: Vec<i64> = jobs[TOMBSTONED..]
        .iter()
        .map(|(job_id, _)| *job_id)
        .collect();
    assert_eq!(claimed, expected);
    assert_queue_prune_reclaims(&store, &pool, 0).await;
    let counts = store
        .queue_counts(&pool, queue)
        .await
        .expect("queue counts");
    assert_eq!(
        (counts.available, counts.running, counts.terminal),
        (0, 0, (TOMBSTONED + 3) as i64)
    );
}

/// #779: the advance gives up quietly, leaving the cursor where it is, when a
/// queue-slot table it reads is held ACCESS EXCLUSIVE or the lane's claim
/// head is held by another transaction, and advances once they are released.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_spent_claim_head_advance_skips_locked_tables_and_heads() {
    let (_db_guard, pool) = setup_pool(6).await;
    let store = create_ring_pin_store(&pool, "awa_qs_advance_locked").await;
    let schema = store.schema().to_string();
    let queue = "qs_advance_locked";

    let jobs = enqueue_lane(&pool, &store, queue, 2, 3).await;
    assert_rotated_to(&store, &pool, 1).await;
    for job_id in jobs.iter().rev() {
        assert!(store
            .move_queue(&pool, *job_id, "qs_advance_locked_dest", None)
            .await
            .expect("move queue"));
    }
    let start = claim_cursor(&pool, &store, queue, 2).await;
    let pin = store
        .queue_ring_pin(&pool)
        .await
        .expect("read pin")
        .expect("the moved rows pin slot 0");

    let mut holder = pool.begin().await.expect("begin");
    sqlx::query(&format!(
        "LOCK TABLE {schema}.ready_tombstones_0 IN ACCESS EXCLUSIVE MODE"
    ))
    .execute(&mut *holder)
    .await
    .expect("hold the tombstone child");
    let started = Instant::now();
    let advanced = tokio::time::timeout(
        ci_timing::scaled_timeout(Duration::from_secs(5)),
        store.advance_spent_claim_heads(&pool, &pin.lanes, 4),
    )
    .await
    .expect("the advance does not wait behind a locked table")
    .expect("a locked table is not an error");
    assert!(
        advanced.failed.is_empty(),
        "contention on a locked table is not a lane failure: {advanced:?}"
    );
    assert!(advanced.advanced.is_empty());
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "the advance does not wait behind the lock"
    );
    holder.rollback().await.expect("release");
    assert_eq!(claim_cursor(&pool, &store, queue, 2).await, start);

    let mut holder = pool.begin().await.expect("begin");
    sqlx::query(&format!(
        "SELECT 1 FROM {schema}.queue_claim_heads WHERE queue = $1 FOR UPDATE"
    ))
    .bind(queue)
    .execute(&mut *holder)
    .await
    .expect("hold the claim head");
    let advanced = tokio::time::timeout(
        ci_timing::scaled_timeout(Duration::from_secs(5)),
        store.advance_spent_claim_heads(&pool, &pin.lanes, 4),
    )
    .await
    .expect("the advance does not wait behind a held claim head")
    .expect("a held head is not an error");
    assert!(
        advanced.failed.is_empty(),
        "contention on a held head is not a lane failure: {advanced:?}"
    );
    assert!(advanced.advanced.is_empty());
    holder.rollback().await.expect("release");
    assert_eq!(claim_cursor(&pool, &store, queue, 2).await, start);

    let advanced = store
        .advance_spent_claim_heads(&pool, &pin.lanes, 4)
        .await
        .expect("advance")
        .advanced;
    assert_eq!(advanced.len(), 1);
    assert_eq!(advanced[0].to_seq - advanced[0].from_seq, 3);
    assert_queue_prune_reclaims(&store, &pool, 0).await;
}

/// The latest value of each `awa.maintenance.prune.pinned_ready_age` series,
/// keyed by `(queue, priority, enqueue_shard)`.
fn pinned_ready_ages(
    exporter: &InMemoryMetricExporter,
    meter_provider: &SdkMeterProvider,
) -> HashMap<(String, i64, i64), f64> {
    meter_provider.force_flush().expect("flush metrics");
    let mut ages = HashMap::new();
    for resource in exporter.get_finished_metrics().expect("read metrics") {
        for scope in resource.scope_metrics() {
            for metric in scope.metrics() {
                if metric.name() != "awa.maintenance.prune.pinned_ready_age" {
                    continue;
                }
                let AggregatedMetrics::F64(MetricData::Gauge(gauge)) = metric.data() else {
                    panic!("pinned_ready_age must be an f64 gauge");
                };
                for point in gauge.data_points() {
                    let mut queue = String::new();
                    let (mut priority, mut shard) = (-1, -1);
                    for kv in point.attributes() {
                        match (kv.key.as_str(), &kv.value) {
                            ("awa.job.queue", value) => queue = value.as_str().to_string(),
                            ("awa.job.priority", opentelemetry::Value::I64(value)) => {
                                priority = *value
                            }
                            ("awa.queue.enqueue_shard", opentelemetry::Value::I64(value)) => {
                                shard = *value
                            }
                            _ => {}
                        }
                    }
                    ages.insert((queue, priority, shard), point.value());
                }
            }
        }
    }
    ages
}

async fn wait_for_pinned_ready_age(
    exporter: &InMemoryMetricExporter,
    meter_provider: &SdkMeterProvider,
    lane: (&str, i64, i64),
    accept: impl Fn(f64) -> bool,
    message: &str,
) -> f64 {
    let key = (lane.0.to_string(), lane.1, lane.2);
    let deadline = Instant::now() + ci_timing::scaled_timeout(Duration::from_secs(20));
    loop {
        let ages = pinned_ready_ages(exporter, meter_provider);
        if let Some(age) = ages.get(&key).copied().filter(|age| accept(*age)) {
            return age;
        }
        assert!(Instant::now() < deadline, "{message}; gauges: {ages:?}");
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// The warning the maintenance leader logged for `queue`.
async fn wait_for_ring_pin_warning(queue: &str) -> RingPinEvent {
    let deadline = Instant::now() + ci_timing::scaled_timeout(Duration::from_secs(10));
    loop {
        let warning = ring_pin_events()
            .lock()
            .unwrap()
            .iter()
            .find(|event| {
                event.message.starts_with("Queue ring prune is pinned")
                    && event.fields.get("queue").map(String::as_str) == Some(queue)
            })
            .cloned();
        if let Some(warning) = warning {
            return warning;
        }
        assert!(
            Instant::now() < deadline,
            "the leader warns about the pin on {queue}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn wait_for_queue_drained(store: &QueueStorage, pool: &sqlx::PgPool, queue: &str) {
    let deadline = Instant::now() + ci_timing::scaled_timeout(Duration::from_secs(10));
    loop {
        let counts = store.queue_counts(pool, queue).await.expect("queue counts");
        if (counts.available, counts.running) == (0, 0) {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "{queue} should drain, got available {} running {}",
            counts.available,
            counts.running
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

fn ring_pin_client<W: Worker + 'static>(
    pool: &sqlx::PgPool,
    queue: &str,
    queue_config: QueueConfig,
    store_config: QueueStorageConfig,
    worker: W,
) -> Client {
    ring_pin_client_rotating_every(
        pool,
        queue,
        queue_config,
        store_config,
        worker,
        Duration::from_millis(100),
    )
}

fn ring_pin_client_rotating_every<W: Worker + 'static>(
    pool: &sqlx::PgPool,
    queue: &str,
    queue_config: QueueConfig,
    store_config: QueueStorageConfig,
    worker: W,
    queue_rotate_interval: Duration,
) -> Client {
    Client::builder(pool.clone())
        .queue(queue, queue_config)
        .queue_storage(
            store_config,
            queue_rotate_interval,
            Duration::from_millis(100),
        )
        .register_worker(worker)
        .promote_interval(Duration::from_millis(25))
        .leader_election_interval(Duration::from_millis(100))
        .leader_check_interval(Duration::from_millis(50))
        .build()
        .expect("build ring pin client")
}

fn ring_pin_store_config(schema: &str) -> QueueStorageConfig {
    QueueStorageConfig {
        schema: schema.to_string(),
        queue_slot_count: 4,
        lease_slot_count: 2,
        ..Default::default()
    }
}

/// #779: the maintenance leader names a strictly starved lane pinning the
/// queue ring, with the age of its oldest pending row, as a gauge and a
/// warning, and zeroes the gauge once the lane is claimed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_ring_pin_metric_and_warning_name_a_starved_lane() {
    let _metrics_guard = GLOBAL_METRICS_TEST_LOCK.lock().await;
    let (exporter, meter_provider) = install_in_memory_metrics();
    ring_pin_events();
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_ring_pin_metric_starved";
    let store_config = ring_pin_store_config("awa_qs_ring_pin_metric_starved");
    let store = create_store_with_config(&pool, store_config.clone()).await;

    enqueue_lane(&pool, &store, queue, 4, 2).await;
    backdate_ready_lane(&pool, &store, queue, 4, Duration::from_secs(3600)).await;
    assert_rotated_to(&store, &pool, 1).await;
    enqueue_lane(&pool, &store, queue, 1, 3).await;

    let gate = BlockingCompleteWorkerGate::new();
    let client = ring_pin_client(
        &pool,
        queue,
        QueueConfig {
            max_workers: 1,
            poll_interval: Duration::from_millis(25),
            priority_aging_interval: Duration::ZERO,
            ..QueueConfig::default()
        },
        store_config,
        gate.worker(),
    );
    client.start().await.expect("start client");
    gate.wait_until_entered(Duration::from_secs(10)).await;

    let age = wait_for_pinned_ready_age(
        &exporter,
        &meter_provider,
        (queue, 4, 0),
        |age| age > 0.0,
        "the starved lane is reported as pinning the ring",
    )
    .await;
    assert!(
        (3600.0..3660.0).contains(&age),
        "pinned age {age} should be just over the hour the lane has waited"
    );
    let ages = pinned_ready_ages(&exporter, &meter_provider);
    assert!(
        ages.iter()
            .all(|((_, priority, _), age)| *priority == 4 || *age == 0.0),
        "only the starved lane pins the ring: {ages:?}"
    );
    let warning = wait_for_ring_pin_warning(queue).await;
    assert_eq!(warning.fields["priority"], "4");
    assert_eq!(warning.fields["enqueue_shard"], "0");
    assert_eq!(warning.fields["slot"], "0");
    let warned_age: u64 = warning.fields["oldest_ready_age_secs"]
        .parse()
        .expect("age is a number");
    assert!(
        (3600..3660).contains(&warned_age),
        "warned age {warned_age}"
    );

    gate.release();
    wait_for_pinned_ready_age(
        &exporter,
        &meter_provider,
        (queue, 4, 0),
        |age| age == 0.0,
        "the gauge drops to zero once the lane is claimed",
    )
    .await;
    wait_for_queue_drained(&store, &pool, queue).await;

    client.shutdown(Duration::from_secs(5)).await;
}

/// #779: a paused queue's lane pinning the queue ring is reported until the
/// queue is resumed.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_ring_pin_metric_and_warning_name_a_paused_queue() {
    let _metrics_guard = GLOBAL_METRICS_TEST_LOCK.lock().await;
    let (exporter, meter_provider) = install_in_memory_metrics();
    ring_pin_events();
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_ring_pin_metric_paused";
    let store_config = ring_pin_store_config("awa_qs_ring_pin_metric_paused");
    let store = create_store_with_config(&pool, store_config.clone()).await;

    enqueue_lane(&pool, &store, queue, 2, 2).await;
    backdate_ready_lane(&pool, &store, queue, 2, Duration::from_secs(600)).await;
    admin::pause_queue(&pool, queue, Some("test"))
        .await
        .expect("pause queue");
    assert_rotated_to(&store, &pool, 1).await;

    let client = ring_pin_client(
        &pool,
        queue,
        QueueConfig {
            max_workers: 4,
            poll_interval: Duration::from_millis(25),
            ..QueueConfig::default()
        },
        store_config,
        CompleteWorker,
    );
    client.start().await.expect("start client");

    let age = wait_for_pinned_ready_age(
        &exporter,
        &meter_provider,
        (queue, 2, 0),
        |age| age > 0.0,
        "the paused lane is reported as pinning the ring",
    )
    .await;
    assert!(
        (600.0..660.0).contains(&age),
        "pinned age {age} should be just over the ten minutes the lane has waited"
    );
    let warning = wait_for_ring_pin_warning(queue).await;
    assert_eq!(warning.fields["priority"], "2");
    assert_eq!(warning.fields["enqueue_shard"], "0");
    let warned_age: u64 = warning.fields["oldest_ready_age_secs"]
        .parse()
        .expect("age is a number");
    assert!((600..660).contains(&warned_age), "warned age {warned_age}");

    admin::resume_queue(&pool, queue)
        .await
        .expect("resume queue");
    wait_for_pinned_ready_age(
        &exporter,
        &meter_provider,
        (queue, 2, 0),
        |age| age == 0.0,
        "the gauge drops to zero once the queue is resumed and claimed",
    )
    .await;
    wait_for_queue_drained(&store, &pool, queue).await;

    client.shutdown(Duration::from_secs(5)).await;
}

fn pending_ready_prune_attempts(
    exporter: &InMemoryMetricExporter,
    meter_provider: &SdkMeterProvider,
) -> u64 {
    meter_provider.force_flush().expect("flush metrics");
    let metrics = exporter.get_finished_metrics().expect("read metrics");
    let Some(latest) = metrics.last() else {
        return 0;
    };
    sum_counter_metric_with_attribute(
        std::slice::from_ref(latest),
        "awa.maintenance.prune.attempts",
        "awa.ring.reason",
        "queue.pending_ready",
    )
}

fn claim_cursor_advances_for(
    exporter: &InMemoryMetricExporter,
    meter_provider: &SdkMeterProvider,
    queue: &str,
) -> u64 {
    meter_provider.force_flush().expect("flush metrics");
    let metrics = exporter.get_finished_metrics().expect("read metrics");
    let Some(latest) = metrics.last() else {
        return 0;
    };
    sum_counter_metric_with_attribute(
        std::slice::from_ref(latest),
        "awa.maintenance.prune.claim_cursor_advances",
        "awa.job.queue",
        queue,
    )
}

fn ring_pin_release_logged(queue: &str) -> bool {
    ring_pin_events().lock().unwrap().iter().any(|event| {
        event
            .message
            .starts_with("Queue ring prune is no longer pinned by this lane")
            && event.fields.get("queue").map(String::as_str) == Some(queue)
    })
}

/// #779: moving a paused queue's jobs releases the queue ring through the
/// running maintenance leader alone: it advances the lane's claim cursor over
/// the tombstones, counts and logs the release, zeroes the lane's gauge, and
/// prune reclaims the slot so the ring wraps.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_ring_pin_released_by_maintenance_after_moving_the_jobs() {
    let _metrics_guard = GLOBAL_METRICS_TEST_LOCK.lock().await;
    let (exporter, meter_provider) = install_in_memory_metrics();
    ring_pin_events();
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_ring_pin_release_moved";
    let moved_to = "qs_ring_pin_release_moved_dest";
    let store_config = ring_pin_store_config("awa_qs_ring_pin_release_moved");
    let store = create_store_with_config(&pool, store_config.clone()).await;
    let schema = store.schema().to_string();

    let jobs = enqueue_lane(&pool, &store, queue, 2, 3).await;
    backdate_ready_lane(&pool, &store, queue, 2, Duration::from_secs(600)).await;
    admin::pause_queue(&pool, queue, Some("test"))
        .await
        .expect("pause queue");
    assert_rotated_to(&store, &pool, 1).await;
    let slot_0_generation: i64 = sqlx::query_scalar(&format!(
        "SELECT generation FROM {schema}.queue_ring_slots WHERE slot = 0"
    ))
    .fetch_one(&pool)
    .await
    .expect("read slot generation");

    let client = ring_pin_client(
        &pool,
        queue,
        QueueConfig {
            max_workers: 2,
            poll_interval: Duration::from_millis(25),
            ..QueueConfig::default()
        },
        store_config,
        CompleteWorker,
    );
    client.start().await.expect("start client");
    wait_for_pinned_ready_age(
        &exporter,
        &meter_provider,
        (queue, 2, 0),
        |age| age > 0.0,
        "the paused lane is reported as pinning the ring",
    )
    .await;
    assert!(!ring_pin_release_logged(queue));

    for job_id in jobs.iter().rev() {
        assert!(store
            .move_queue(&pool, *job_id, moved_to, None)
            .await
            .expect("move queue"));
    }

    let deadline = Instant::now() + ci_timing::scaled_timeout(Duration::from_secs(30));
    loop {
        let generation: i64 = sqlx::query_scalar(&format!(
            "SELECT generation FROM {schema}.queue_ring_slots WHERE slot = 0"
        ))
        .fetch_one(&pool)
        .await
        .expect("read slot generation");
        if generation > slot_0_generation {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the leader releases the lane and the ring wraps onto slot 0"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(ring_pin_release_logged(queue), "the release is logged");
    assert!(claim_cursor_advances_for(&exporter, &meter_provider, queue) >= 1);
    wait_for_pinned_ready_age(
        &exporter,
        &meter_provider,
        (queue, 2, 0),
        |age| age == 0.0,
        "the gauge drops to zero once the lane is released",
    )
    .await;
    let counts = store
        .queue_counts(&pool, moved_to)
        .await
        .expect("queue counts");
    assert_eq!((counts.available, counts.terminal), (3, 0));
    let counts = store
        .queue_counts(&pool, queue)
        .await
        .expect("queue counts");
    assert_eq!(
        (counts.available, counts.running, counts.terminal),
        (0, 0, 0)
    );

    client.shutdown(Duration::from_secs(5)).await;
}

#[derive(Clone)]
struct SlowRecordingWorker {
    seen: Arc<std::sync::Mutex<Vec<i64>>>,
}

#[async_trait::async_trait]
impl Worker for SlowRecordingWorker {
    fn kind(&self) -> &'static str {
        "complete_job"
    }

    async fn perform(&self, ctx: &JobContext) -> Result<JobResult, JobError> {
        tokio::time::sleep(Duration::from_millis(40)).await;
        self.seen.lock().unwrap().push(ctx.job.id);
        Ok(JobResult::Completed)
    }
}

/// #779: while queue-storage pruning is halted the leader does not advance a
/// pinning lane's cursor, even after its jobs are moved; once the halt is
/// lifted it releases the lane.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_ring_pin_not_released_while_prune_is_halted() {
    let _metrics_guard = GLOBAL_METRICS_TEST_LOCK.lock().await;
    let (exporter, meter_provider) = install_in_memory_metrics();
    ring_pin_events();
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_ring_pin_halted";
    let store_config = ring_pin_store_config("awa_qs_ring_pin_halted");
    let store = create_store_with_config(&pool, store_config.clone()).await;

    let jobs = enqueue_lane(&pool, &store, queue, 2, 3).await;
    backdate_ready_lane(&pool, &store, queue, 2, Duration::from_secs(600)).await;
    admin::pause_queue(&pool, queue, Some("test"))
        .await
        .expect("pause queue");
    assert_rotated_to(&store, &pool, 1).await;
    let start = claim_cursor(&pool, &store, queue, 2).await;

    let client = Client::builder(pool.clone())
        .queue(
            queue,
            QueueConfig {
                max_workers: 1,
                poll_interval: Duration::from_millis(25),
                ..QueueConfig::default()
            },
        )
        .queue_storage(
            store_config,
            Duration::from_millis(100),
            Duration::from_millis(100),
        )
        .register_worker(CompleteWorker)
        .promote_interval(Duration::from_millis(25))
        .leader_election_interval(Duration::from_millis(100))
        .leader_check_interval(Duration::from_millis(50))
        .runtime_snapshot_interval(Duration::from_millis(100))
        .build()
        .expect("build client");
    client.start().await.expect("start client");
    wait_for_pinned_ready_age(
        &exporter,
        &meter_provider,
        (queue, 2, 0),
        |age| age > 0.0,
        "the paused lane is reported as pinning the ring",
    )
    .await;

    let halt = awa::model::runtime_control::halt(
        &pool,
        awa::model::runtime_control::PRUNE_SCOPE,
        "test",
        "drain",
    )
    .await
    .expect("halt prune");
    let deadline = Instant::now() + ci_timing::scaled_timeout(Duration::from_secs(30));
    loop {
        let status = awa::model::runtime_control::status(&pool)
            .await
            .expect("read runtime control status");
        if status.state == awa::model::runtime_control::RuntimeControlState::Halted {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the runtime confirms the halt, last state {:?}",
            status.state
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    for job_id in jobs.iter().rev() {
        assert!(store
            .move_queue(&pool, *job_id, "qs_ring_pin_halted_dest", None)
            .await
            .expect("move queue"));
    }
    // Long enough for many queue rotation ticks and a pin refresh.
    tokio::time::sleep(ci_timing::scaled_timeout(Duration::from_secs(3))).await;
    assert_eq!(
        claim_cursor(&pool, &store, queue, 2).await,
        start,
        "no advance runs while prune is halted"
    );
    assert!(!ring_pin_release_logged(queue));

    awa::model::runtime_control::resume(
        &pool,
        awa::model::runtime_control::PRUNE_SCOPE,
        halt.halt_id.expect("halt id"),
    )
    .await
    .expect("resume prune");
    let deadline = Instant::now() + ci_timing::scaled_timeout(Duration::from_secs(30));
    while !ring_pin_release_logged(queue) {
        assert!(
            Instant::now() < deadline,
            "the lane is released once the halt is lifted"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(claim_cursor(&pool, &store, queue, 2).await > start);

    client.shutdown(Duration::from_secs(5)).await;
}

/// #779: a lane that pins the oldest slot only because it is still draining
/// is left to its claimers: maintenance does not release or log it, queue
/// prune keeps backing off, and every job runs exactly once in lane order.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_ring_pin_busy_lane_is_left_to_its_claimers() {
    const JOBS: usize = 60;
    let _metrics_guard = GLOBAL_METRICS_TEST_LOCK.lock().await;
    let (exporter, meter_provider) = install_in_memory_metrics();
    ring_pin_events();
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_ring_pin_busy_lane";
    let store_config = ring_pin_store_config("awa_qs_ring_pin_busy_lane");
    let store = create_store_with_config(&pool, store_config.clone()).await;

    let jobs = enqueue_lane(&pool, &store, queue, 2, JOBS).await;
    assert_rotated_to(&store, &pool, 1).await;

    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let client = ring_pin_client(
        &pool,
        queue,
        QueueConfig {
            max_workers: 1,
            poll_interval: Duration::from_millis(25),
            ..QueueConfig::default()
        },
        store_config,
        SlowRecordingWorker { seen: seen.clone() },
    );
    client.start().await.expect("start client");
    let started = Instant::now();
    wait_for_queue_drained(&store, &pool, queue).await;
    let drained_in = started.elapsed();

    assert_eq!(
        *seen.lock().unwrap(),
        jobs,
        "each job runs once, in lane order"
    );
    assert!(
        !ring_pin_release_logged(queue),
        "a draining lane is never reported as released"
    );
    let attempts = pending_ready_prune_attempts(&exporter, &meter_provider);
    // Prune runs on ticks 1, 4, 9, 18, 35 and 68 while the slot stays pinned;
    // a backoff reset on every tick would make one attempt per tick.
    let ticks = drained_in.as_millis() / 100 + 1;
    assert!(
        (attempts as u128) * 3 < ticks.max(30),
        "{attempts} pending-ready prune attempts over about {ticks} ticks: prune kept backing off"
    );

    client.shutdown(Duration::from_secs(5)).await;
}

/// #779: once prune backs off a pinned slot for up to 32 rotation ticks, the
/// leader still re-reads the pinning lanes, so the gauge keeps ageing between
/// prune attempts.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_ring_pin_gauge_refreshes_while_prune_backs_off() {
    let _metrics_guard = GLOBAL_METRICS_TEST_LOCK.lock().await;
    let (exporter, meter_provider) = install_in_memory_metrics();
    ring_pin_events();
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_ring_pin_metric_backoff";
    let store_config = ring_pin_store_config("awa_qs_ring_pin_metric_backoff");
    let store = create_store_with_config(&pool, store_config.clone()).await;

    enqueue_lane(&pool, &store, queue, 2, 1).await;
    backdate_ready_lane(&pool, &store, queue, 2, Duration::from_secs(600)).await;
    admin::pause_queue(&pool, queue, Some("test"))
        .await
        .expect("pause queue");
    assert_rotated_to(&store, &pool, 1).await;

    let client = ring_pin_client_rotating_every(
        &pool,
        queue,
        QueueConfig {
            max_workers: 1,
            poll_interval: Duration::from_millis(25),
            ..QueueConfig::default()
        },
        store_config,
        CompleteWorker,
        Duration::from_secs(1),
    );
    client.start().await.expect("start client");

    // Prune runs on ticks 1, 4, 9, 18 and 35, then not again for 32 ticks.
    let deadline = Instant::now() + ci_timing::scaled_timeout(Duration::from_secs(90));
    while pending_ready_prune_attempts(&exporter, &meter_provider) < 5 {
        assert!(
            Instant::now() < deadline,
            "prune should reach its longest backoff"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    let attempts = pending_ready_prune_attempts(&exporter, &meter_provider);
    let age = pinned_ready_ages(&exporter, &meter_provider)[&(queue.to_string(), 2, 0)];
    let refreshed = wait_for_pinned_ready_age(
        &exporter,
        &meter_provider,
        (queue, 2, 0),
        |later| later > age + 10.0,
        "the gauge keeps ageing while prune is backed off",
    )
    .await;
    assert_eq!(
        pending_ready_prune_attempts(&exporter, &meter_provider),
        attempts,
        "the gauge moved from {age} to {refreshed} without another prune attempt"
    );

    client.shutdown(Duration::from_secs(5)).await;
}

/// Admin-cancel wakes an in-flight handler via the `awa:cancel`
/// NOTIFY channel. A slow handler checks `ctx.is_cancelled()` and exits
/// with a cancel result as soon as the flag flips. The test enqueues a
/// slow job, waits for it to reach Running, issues
/// `admin::cancel(job_id)` on a separate connection, and asserts the
/// handler observed the cancellation (via a shared atomic) within a
/// tight timeout — proving the NOTIFY → listener → in-flight-flag
/// plumbing is live.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_admin_cancel_wakes_in_flight_handler() {
    let (_db_guard, pool) = setup_pool(10).await;
    let schema = "awa_qs_admin_cancel_wake";
    let queue = "qs_admin_cancel_wake";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            claim_slot_count: 2,
            ..Default::default()
        },
    )
    .await;

    // Shared across the handler and the test: the handler sets
    // `observed_cancel` to true the moment `ctx.is_cancelled()` flips.
    let running = Arc::new(tokio::sync::Notify::new());
    let observed_cancel = Arc::new(AtomicBool::new(false));

    struct CancelObservingWorker {
        running: Arc<tokio::sync::Notify>,
        observed_cancel: Arc<AtomicBool>,
    }

    #[async_trait::async_trait]
    impl Worker for CancelObservingWorker {
        fn kind(&self) -> &'static str {
            "complete_job"
        }

        async fn perform(&self, ctx: &JobContext) -> Result<JobResult, JobError> {
            // Tell the test harness we're alive.
            self.running.notify_waiters();
            // Poll the cancel flag every 50ms for up to 10s. As soon as
            // it flips, record and return Cancel.
            let deadline = Instant::now() + Duration::from_secs(10);
            while Instant::now() < deadline {
                if ctx.is_cancelled() {
                    self.observed_cancel.store(true, Ordering::SeqCst);
                    return Ok(JobResult::Cancel("admin cancelled".to_string()));
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            Ok(JobResult::Completed)
        }
    }

    let job_id = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 7 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;

    let client = queue_storage_client(
        &pool,
        queue,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            claim_slot_count: 2,
            queue_stripe_count: 1,
            lease_claim_receipts: false,
        },
        CancelObservingWorker {
            running: running.clone(),
            observed_cancel: observed_cancel.clone(),
        },
    );
    // Construct the `Notified` future BEFORE starting the client, so
    // a `notify_waiters()` call from the worker can't fire-and-forget
    // before we register interest. `Notify::notified()` only catches
    // notifications received after the future is constructed; if the
    // dispatcher is fast enough to claim and start the handler before
    // we await below, the notification is otherwise lost and the
    // timeout fires.
    let running_notified = running.notified();
    tokio::pin!(running_notified);
    client.start().await.expect("client start");

    // Wait for the handler to actually start executing.
    tokio::time::timeout(Duration::from_secs(5), running_notified)
        .await
        .expect("handler should start running");

    // Issue an admin cancel on a fresh connection — this is what an
    // operator running `awa_model::admin::cancel` in another process
    // would do.
    awa::model::admin::cancel(&pool, job_id)
        .await
        .expect("admin::cancel should succeed on running job");

    // Within a reasonable window the handler should have observed
    // `ctx.is_cancelled() == true` via the NOTIFY-driven listener.
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if observed_cancel.load(Ordering::SeqCst) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(
        observed_cancel.load(Ordering::SeqCst),
        "handler must observe admin cancellation via NOTIFY → in-flight flag"
    );

    client.shutdown(Duration::from_secs(5)).await;
}

/// `prepare_schema` drops `open_receipt_claims` on every install,
/// refusing to drop a non-empty table (see ADR-023). This test
/// asserts the table is absent on a fresh schema and stays absent
/// across a full claim + complete cycle, while `lease_claims` and
/// `lease_claim_closures` reflect the lifecycle.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_open_receipt_claims_is_absent_after_install() {
    let (_db_guard, pool) = setup_pool(10).await;
    let schema = "awa_qs_open_receipt_claims_absent";
    let queue = "qs_open_receipt_claims_absent";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            claim_slot_count: 4,
            lease_claim_receipts: true,
            ..Default::default()
        },
    )
    .await;

    async fn open_receipt_claims_present(pool: &sqlx::PgPool, schema: &str) -> bool {
        sqlx::query_scalar::<_, bool>(
            r#"
            SELECT EXISTS (
                SELECT 1 FROM pg_class c
                JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = $1 AND c.relname = 'open_receipt_claims'
            )
            "#,
        )
        .bind(schema)
        .fetch_one(pool)
        .await
        .expect("probe open_receipt_claims existence")
    }

    assert!(
        !open_receipt_claims_present(&pool, schema).await,
        "open_receipt_claims must not exist after a fresh prepare_schema"
    );

    let job_id = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 42 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;

    let client = queue_storage_client(
        &pool,
        queue,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            claim_slot_count: 4,
            queue_stripe_count: 1,
            lease_claim_receipts: true,
        },
        CompleteWorker,
    );
    client.start().await.expect("start client");

    let completed = wait_for_job_state(
        &store,
        &pool,
        job_id,
        &[JobState::Completed],
        Duration::from_secs(10),
    )
    .await;
    assert_eq!(completed.state, JobState::Completed);

    assert_eq!(
        lease_claim_count(&pool, &store).await,
        0,
        "zero-deadline receipts should not write per-job lease_claim rows"
    );
    assert_eq!(
        lease_claim_batch_count(&pool, &store).await,
        1,
        "the single receipt should live in a compact claim batch"
    );
    assert_eq!(
        lease_claim_closure_count(&pool, &store).await,
        0,
        "compact successful completion must not write per-job closure rows"
    );
    assert_eq!(
        lease_claim_closure_batch_count(&pool, &store).await,
        1,
        "compact successful completion uses claim-local batch closure evidence"
    );
    assert_eq!(
        receipt_completion_batch_count(&pool, &store, queue).await,
        1,
        "successful receipt completion should write compact terminal history"
    );
    assert!(
        !open_receipt_claims_present(&pool, schema).await,
        "open_receipt_claims must remain absent across the full lifecycle"
    );

    client.shutdown(Duration::from_secs(5)).await;
}

/// Partition-routing smoke test for the ADR-023 receipt plane: a
/// receipt-backed claim + completion cycle lands the claim in the
/// expected claim child and records the claim slot on compact terminal
/// history.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_lease_claim_partition_routing() {
    let (_db_guard, pool) = setup_pool(4).await;
    let schema = "awa_qs_claim_partition_routing";
    let queue = "qs_claim_partition_routing";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            claim_slot_count: 4,
            lease_claim_receipts: true,
            ..Default::default()
        },
    )
    .await;

    // Rotate the claim ring forward so the current slot is not zero —
    // this proves the claim CTE actually reads claim_ring_state rather
    // than defaulting.
    for _ in 0..2 {
        store
            .rotate_claims(&pool)
            .await
            .expect("rotate_claims should succeed");
    }
    let current_slot: i32 = sqlx::query_scalar(&format!(
        "SELECT current_slot FROM {schema}.claim_ring_state WHERE singleton"
    ))
    .fetch_one(&pool)
    .await
    .expect("read current claim slot");
    assert_eq!(
        current_slot, 2,
        "ring should be at slot 2 after two rotations"
    );

    let job_id = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 777 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;

    let claimed = store
        .claim_runtime_batch(&pool, queue, 1, Duration::ZERO)
        .await
        .expect("claim partition-routed job");
    assert_eq!(claimed.len(), 1, "job should be claimed");
    assert_eq!(claimed[0].job.id, job_id, "claimed job id");
    assert!(
        claimed[0].claim.lease_claim_receipt,
        "test setup must exercise the receipt claim path"
    );
    assert_eq!(
        claimed[0].claim.claim_slot, current_slot,
        "claim should use the rotated current slot"
    );
    store
        .complete_runtime_batch(&pool, &claimed)
        .await
        .expect("complete partition-routed claim");

    let completed = store
        .load_job(&pool, job_id)
        .await
        .expect("load completed job")
        .expect("completed job row");
    assert_eq!(completed.state, JobState::Completed);

    // Assert the claim evidence lives in the current claim slot and matching
    // physical child partition.
    let claim_slot = receipt_claim_slot_for_job(&pool, &store, job_id).await;
    assert_eq!(
        claim_slot, current_slot,
        "claim evidence should land in current slot"
    );

    // Physically: the claim evidence must be addressable via its child partition.
    let claim_in_child = receipt_claim_count_in_child(&pool, schema, current_slot, job_id).await;
    assert!(
        claim_in_child >= 1,
        "claim evidence must be in claim slot child"
    );

    let closure_in_child: i64 = sqlx::query_scalar(&format!(
        "SELECT count(*) FROM {schema}.lease_claim_closures_2 WHERE job_id = $1"
    ))
    .bind(job_id)
    .fetch_one(&pool)
    .await
    .expect("count in lease_claim_closures_2");
    assert_eq!(
        closure_in_child, 0,
        "compact successful completion should not write an explicit closure row"
    );

    let compact_batch_claim_slot: i32 = sqlx::query_scalar(&format!(
        "SELECT claim_slot
         FROM {schema}.receipt_completion_batches
         WHERE job_ids @> ARRAY[$1]::bigint[]
         ORDER BY batch_id DESC
         LIMIT 1"
    ))
    .bind(job_id)
    .fetch_one(&pool)
    .await
    .expect("read compact batch claim_slot");
    assert_eq!(
        compact_batch_claim_slot, current_slot,
        "compact receipt batch must retain the originating claim slot"
    );

    let receipt_id = claimed[0]
        .claim
        .receipt_id
        .expect("receipt claim should carry receipt_id");
    let compact_batch_closes_receipt: bool = sqlx::query_scalar(&format!(
        "SELECT EXISTS (
             SELECT 1
             FROM {schema}.lease_claim_closure_batches AS batches
             WHERE batches.claim_slot = $1
               AND batches.receipt_ranges @> $2
         )"
    ))
    .bind(current_slot)
    .bind(receipt_id)
    .fetch_one(&pool)
    .await
    .expect("read compact closure batch receipt range");
    assert!(
        compact_batch_closes_receipt,
        "compact closure batch must close the exact receipt through receipt_ranges"
    );
}

/// Rotation-isolation check for the ADR-023 claim ring. A claim landed
/// in slot A before rotation stays in slot A. After rotation, a fresh
/// claim lands in slot B. Neither disturbs the other — partitioning
/// and ring state are consistent.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_lease_claim_rotation_isolation() {
    let (_db_guard, pool) = setup_pool(4).await;
    let schema = "awa_qs_claim_rotation_isolation";
    let queue = "qs_claim_rotation_isolation";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            claim_slot_count: 4,
            lease_claim_receipts: true,
            ..Default::default()
        },
    )
    .await;

    let job_a = enqueue_job(
        &pool,
        &store,
        &RetryJob { id: 1 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;

    let claimed_a = store
        .claim_runtime_batch(&pool, queue, 1, Duration::ZERO)
        .await
        .expect("claim job A");
    assert_eq!(claimed_a.len(), 1, "job A should be claimed");
    assert_eq!(claimed_a[0].job.id, job_a, "claimed job A id");
    let slot_a = claimed_a[0].claim.claim_slot;
    store
        .complete_runtime_batch(&pool, &claimed_a)
        .await
        .expect("complete job A claim");

    // Rotate the ring so subsequent claims land in a different partition.
    let rotated_slot = match store
        .rotate_claims(&pool)
        .await
        .expect("rotate_claims between jobs")
    {
        RotateOutcome::Rotated { slot, .. } => slot,
        other => panic!("rotate_claims between jobs unexpected outcome: {other:?}"),
    };
    assert_ne!(
        slot_a, rotated_slot,
        "rotation should advance to a different claim slot"
    );

    let job_b = enqueue_job(
        &pool,
        &store,
        &RetryJob { id: 2 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;
    let claimed_b = store
        .claim_runtime_batch(&pool, queue, 1, Duration::ZERO)
        .await
        .expect("claim job B");
    assert_eq!(claimed_b.len(), 1, "job B should be claimed");
    assert_eq!(claimed_b[0].job.id, job_b, "claimed job B id");
    let slot_b = claimed_b[0].claim.claim_slot;
    store
        .complete_runtime_batch(&pool, &claimed_b)
        .await
        .expect("complete job B claim");
    assert_eq!(
        rotated_slot, slot_b,
        "job B (post-rotation) must land in the newly-opened claim_slot"
    );
    assert_ne!(
        slot_a, slot_b,
        "job B (post-rotation) must land in a different claim_slot than job A"
    );

    // Job A is still exactly where it was written — rotation didn't
    // mutate existing rows.
    let job_a_slot_still = receipt_claim_slot_for_job(&pool, &store, job_a).await;
    assert_eq!(
        slot_a, job_a_slot_still,
        "rotation must not move existing claim rows across partitions"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_legacy_zero_deadline_claim_conversion_error_rolls_back() {
    let (_db_guard, pool) = setup_pool(4).await;
    let schema = "awa_qs_legacy_zero_deadline_claim_rollback";
    let queue = "qs_legacy_zero_deadline_claim_rollback";
    let store = create_store(&pool, schema).await;

    let job_id = enqueue_job(
        &pool,
        &store,
        &RetryJob { id: 1 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;

    sqlx::query(&format!(
        "UPDATE {schema}.ready_entries SET payload = '{{\"metadata\":\"bad\"}}'::jsonb WHERE job_id = $1"
    ))
    .bind(job_id)
    .execute(&pool)
    .await
    .expect("corrupt ready payload");

    store
        .claim_runtime_batch(&pool, queue, 1, Duration::ZERO)
        .await
        .expect_err("corrupt payload should fail runtime conversion");
    assert_eq!(
        lease_count(&pool, &store).await,
        0,
        "failed conversion must not leave an unrescueable legacy zero-deadline lease"
    );

    sqlx::query(&format!(
        "UPDATE {schema}.ready_entries SET payload = '{{}}'::jsonb WHERE job_id = $1"
    ))
    .bind(job_id)
    .execute(&pool)
    .await
    .expect("repair ready payload");

    let claimed = store
        .claim_runtime_batch(&pool, queue, 1, Duration::ZERO)
        .await
        .expect("claim should remain available after conversion rollback");
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].job.id, job_id);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_legacy_zero_deadline_claim_without_receipts_succeeds() {
    let (_db_guard, pool) = setup_pool(4).await;
    let schema = "awa_qs_legacy_zero_deadline_claim";
    let queue = "qs_legacy_zero_deadline_claim";
    let store = create_store(&pool, schema).await;

    let job_id = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 311 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;

    let claimed = store
        .claim_runtime_batch(&pool, queue, 1, Duration::ZERO)
        .await
        .expect("zero-deadline legacy claim should not reference a missing parameter");
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].job.id, job_id);
    assert!(
        !claimed[0].claim.lease_claim_receipt,
        "legacy non-receipts claim should materialize into leases"
    );
    assert_eq!(
        claimed[0].claim.receipt_id, None,
        "legacy non-receipts claims must not carry receipt identities"
    );

    let deadline_at: Option<DateTime<Utc>> = sqlx::query_scalar(&format!(
        "SELECT deadline_at FROM {schema}.leases WHERE job_id = $1"
    ))
    .bind(job_id)
    .fetch_one(&pool)
    .await
    .expect("claimed lease should exist");
    assert!(
        deadline_at.is_none(),
        "zero-deadline legacy claim should leave leases.deadline_at NULL"
    );
    assert_eq!(
        lease_claim_count(&pool, &store).await,
        0,
        "legacy non-receipts claim must not write receipt rows"
    );
}

/// Receipt-plane partition-migration test (see ADR-023). Start from
/// a schema that still has the legacy regular (non-partitioned)
/// `lease_claims` + `lease_claim_closures`, seed some rows in them,
/// run `prepare_schema`, and assert:
/// - receipt claim/closure parents are now partitioned (`relkind = 'p'`)
/// - all pre-existing rows landed in the current `claim_ring_state` slot
/// - the legacy tables are dropped
/// Validates the rename → create partitioned → copy → drop path.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_lease_claim_migration_preserves_rows() {
    let (_db_guard, pool) = setup_pool(4).await;
    let schema = "awa_qs_claim_migration";
    sqlx::query(&format!("DROP SCHEMA IF EXISTS {schema} CASCADE"))
        .execute(&pool)
        .await
        .expect("drop schema");
    sqlx::query(&format!("CREATE SCHEMA {schema}"))
        .execute(&pool)
        .await
        .expect("create schema");

    // Stand up the legacy regular-table shape so the migration path
    // runs on `prepare_schema`.
    sqlx::query(&format!(
        r#"
        CREATE TABLE {schema}.lease_claims (
            job_id BIGINT NOT NULL,
            run_lease BIGINT NOT NULL,
            ready_slot INT NOT NULL,
            ready_generation BIGINT NOT NULL,
            queue TEXT NOT NULL,
            priority SMALLINT NOT NULL,
            attempt SMALLINT NOT NULL,
            max_attempts SMALLINT NOT NULL,
            lane_seq BIGINT NOT NULL,
            enqueue_shard SMALLINT NOT NULL DEFAULT 0,
            claimed_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
            materialized_at TIMESTAMPTZ,
            deadline_at TIMESTAMPTZ,
            PRIMARY KEY (job_id, run_lease)
        )
        "#
    ))
    .execute(&pool)
    .await
    .expect("legacy lease_claims");

    sqlx::query(&format!(
        r#"
        CREATE TABLE {schema}.lease_claim_closures (
            job_id BIGINT NOT NULL,
            run_lease BIGINT NOT NULL,
            outcome TEXT NOT NULL,
            closed_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
            PRIMARY KEY (job_id, run_lease)
        )
        "#
    ))
    .execute(&pool)
    .await
    .expect("legacy lease_claim_closures");

    for job_id in 1..=5_i64 {
        sqlx::query(&format!(
            r#"
            INSERT INTO {schema}.lease_claims
                (job_id, run_lease, ready_slot, ready_generation, queue,
                 priority, attempt, max_attempts, lane_seq, enqueue_shard,
                 claimed_at, materialized_at, deadline_at)
            VALUES ($1, 1, 0, 0, 'legacy', 2, 1, 25, $1, ($1 % 2)::smallint,
                    now(), NULL, TIMESTAMPTZ '2030-01-01 00:00:00+00')
            "#
        ))
        .bind(job_id)
        .execute(&pool)
        .await
        .expect("seed lease_claims row");
    }
    for job_id in [1_i64, 2] {
        sqlx::query(&format!(
            r#"
            INSERT INTO {schema}.lease_claim_closures
                (job_id, run_lease, outcome, closed_at)
            VALUES ($1, 1, 'completed', now())
            "#
        ))
        .bind(job_id)
        .execute(&pool)
        .await
        .expect("seed closure row");
    }

    let store = QueueStorage::new(QueueStorageConfig {
        schema: schema.to_string(),
        queue_slot_count: 4,
        lease_slot_count: 2,
        claim_slot_count: 4,
        ..Default::default()
    })
    .expect("construct store");

    reset_shared_awa_state(&pool).await;
    storage::abort(&pool)
        .await
        .expect("reset storage transition state");
    store
        .prepare_schema(&pool)
        .await
        .expect("prepare_schema with legacy data");

    // Receipt claim/closure parents are partitioned now.
    for name in [
        "lease_claims",
        "lease_claim_closures",
        "lease_claim_closure_batches",
    ] {
        let relkind: String = sqlx::query_scalar(
            r#"
            SELECT c.relkind::text FROM pg_class c
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE n.nspname = $1 AND c.relname = $2
            "#,
        )
        .bind(schema)
        .bind(name)
        .fetch_one(&pool)
        .await
        .expect("relkind lookup");
        assert_eq!(
            relkind, "p",
            "{name} must be partitioned after prepare_schema"
        );
    }

    // Legacy tables are dropped.
    for name in ["lease_claims_legacy", "lease_claim_closures_legacy"] {
        let exists: bool = sqlx::query_scalar(
            r#"
            SELECT EXISTS (
                SELECT 1 FROM pg_class c
                JOIN pg_namespace n ON n.oid = c.relnamespace
                WHERE n.nspname = $1 AND c.relname = $2
            )
            "#,
        )
        .bind(schema)
        .bind(name)
        .fetch_one(&pool)
        .await
        .expect("legacy table existence");
        assert!(!exists, "{name} must be dropped after migration");
    }

    // All pre-existing rows landed in current claim_slot.
    let current_slot: i32 = sqlx::query_scalar(&format!(
        "SELECT current_slot FROM {schema}.claim_ring_state WHERE singleton"
    ))
    .fetch_one(&pool)
    .await
    .expect("read current slot");

    let claims_count: i64 = sqlx::query_scalar(&format!(
        "SELECT count(*) FROM {schema}.lease_claims WHERE claim_slot = $1"
    ))
    .bind(current_slot)
    .fetch_one(&pool)
    .await
    .expect("count migrated claims");
    assert_eq!(
        claims_count, 5,
        "all 5 legacy claim rows must migrate into current_slot"
    );

    let preserved_claim_shape: (i16, bool) = sqlx::query_as(&format!(
        r#"
        SELECT enqueue_shard,
               deadline_at = TIMESTAMPTZ '2030-01-01 00:00:00+00'
        FROM {schema}.lease_claims
        WHERE job_id = 3
          AND run_lease = 1
        "#
    ))
    .fetch_one(&pool)
    .await
    .expect("read migrated claim metadata");
    assert_eq!(preserved_claim_shape, (1, true));

    let closures_count: i64 = sqlx::query_scalar(&format!(
        "SELECT count(*) FROM {schema}.lease_claim_closures WHERE claim_slot = $1"
    ))
    .bind(current_slot)
    .fetch_one(&pool)
    .await
    .expect("count migrated closures");
    assert_eq!(
        closures_count, 2,
        "both legacy closure rows must migrate into current_slot"
    );

    // prepare_schema is idempotent: second call on the already-partitioned
    // tables is a no-op and doesn't duplicate or drop rows.
    store
        .prepare_schema(&pool)
        .await
        .expect("prepare_schema idempotent after migration");

    let claims_count_after: i64 =
        sqlx::query_scalar(&format!("SELECT count(*) FROM {schema}.lease_claims"))
            .fetch_one(&pool)
            .await
            .expect("count claims after idempotent call");
    assert_eq!(
        claims_count_after, 5,
        "idempotent prepare must not duplicate"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_runtime_retry_after() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_retry_runtime";
    let schema = "awa_qs_runtime_retry";
    let store = create_store(&pool, schema).await;
    let job_id = enqueue_job(
        &pool,
        &store,
        &RetryJob { id: 1 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;

    let client = queue_storage_client(
        &pool,
        queue,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            lease_claim_receipts: false,
            ..Default::default()
        },
        RetryOnceWorker,
    );
    client.start().await.expect("Failed to start retry client");

    let completed = wait_for_job_state(
        &store,
        &pool,
        job_id,
        &[JobState::Completed],
        Duration::from_secs(10),
    )
    .await;
    assert_eq!(completed.state, JobState::Completed);
    assert_eq!(completed.attempt, 2);

    client.shutdown(Duration::from_secs(5)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_two_clients_drain_without_duplicate_execution() {
    let (_db_guard, pool) = setup_pool(20).await;
    let queue = "qs_two_clients";
    let schema = "awa_qs_two_clients";
    let store = create_store(&pool, schema).await;
    let store_config = QueueStorageConfig {
        schema: schema.to_string(),
        queue_slot_count: 4,
        lease_slot_count: 2,
        lease_claim_receipts: false,
        ..Default::default()
    };

    let seen = Arc::new(Mutex::new(HashSet::new()));
    let saw_duplicate = Arc::new(AtomicBool::new(false));

    let client_a = Client::builder(pool.clone())
        .queue(
            queue,
            QueueConfig {
                max_workers: 2,
                poll_interval: Duration::from_millis(25),
                ..QueueConfig::default()
            },
        )
        .queue_storage(
            store_config.clone(),
            Duration::from_secs(60),
            Duration::from_millis(50),
        )
        .register_worker(MultiClientTrackingWorker {
            seen: seen.clone(),
            saw_duplicate: saw_duplicate.clone(),
        })
        .promote_interval(Duration::from_millis(25))
        .leader_election_interval(Duration::from_millis(100))
        .leader_check_interval(Duration::from_millis(50))
        .heartbeat_rescue_interval(Duration::from_millis(100))
        .deadline_rescue_interval(Duration::from_millis(100))
        .callback_rescue_interval(Duration::from_millis(25))
        .build()
        .expect("Failed to build first queue_storage client");

    let client_b = Client::builder(pool.clone())
        .queue(
            queue,
            QueueConfig {
                max_workers: 2,
                poll_interval: Duration::from_millis(25),
                ..QueueConfig::default()
            },
        )
        .queue_storage(
            store_config.clone(),
            Duration::from_secs(60),
            Duration::from_millis(50),
        )
        .register_worker(MultiClientTrackingWorker {
            seen: seen.clone(),
            saw_duplicate: saw_duplicate.clone(),
        })
        .promote_interval(Duration::from_millis(25))
        .leader_election_interval(Duration::from_millis(100))
        .leader_check_interval(Duration::from_millis(50))
        .heartbeat_rescue_interval(Duration::from_millis(100))
        .deadline_rescue_interval(Duration::from_millis(100))
        .callback_rescue_interval(Duration::from_millis(25))
        .build()
        .expect("Failed to build second queue_storage client");

    client_a
        .start()
        .await
        .expect("Failed to start first queue_storage client");
    client_b
        .start()
        .await
        .expect("Failed to start second queue_storage client");

    let job_count = 64_i64;
    for id in 0..job_count {
        enqueue_job(
            &pool,
            &store,
            &MultiClientJob { id },
            InsertOpts {
                queue: queue.to_string(),
                ..Default::default()
            },
        )
        .await;
    }

    let start = Instant::now();
    loop {
        let completed = completed_terminal_count(&pool, &store, queue).await;
        let unique_seen = seen.lock().await.len();

        if completed == job_count && unique_seen == job_count as usize {
            break;
        }

        if start.elapsed() > Duration::from_secs(20) {
            panic!(
                "Timed out draining two-client queue storage test; completed={completed}, unique_seen={unique_seen}, saw_duplicate={}",
                saw_duplicate.load(Ordering::SeqCst)
            );
        }

        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    assert!(
        !saw_duplicate.load(Ordering::SeqCst),
        "two queue-storage clients should not execute the same job twice"
    );
    assert_eq!(seen.lock().await.len(), job_count as usize);

    client_a.shutdown(Duration::from_secs(5)).await;
    client_b.shutdown(Duration::from_secs(5)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_late_completion_after_retry_after_is_noop() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_guard_late_complete_retry";
    let schema = "awa_qs_guard_late_complete_retry";
    let store = create_store(&pool, schema).await;
    let job_id = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 101 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;

    let claimed = store
        .claim_runtime_batch(&pool, queue, 1, Duration::from_secs(30))
        .await
        .expect("Failed to claim guard retry job");
    assert_eq!(claimed.len(), 1);
    let claimed = claimed.into_iter().next().expect("missing claimed job");

    let retried = store
        .retry_after(
            &pool,
            job_id,
            claimed.job.run_lease,
            Duration::from_secs(5),
            None,
        )
        .await
        .expect("Failed to move running job to retryable")
        .expect("Expected running job to move to retryable");
    assert_eq!(retried.state, JobState::Retryable);

    let completed = store
        .complete_runtime_batch(&pool, std::slice::from_ref(&claimed))
        .await
        .expect("Failed to attempt stale completion after retry");
    assert!(
        completed.is_empty(),
        "late completion should be ignored once the lease has been retried"
    );

    let current = store
        .load_job(&pool, job_id)
        .await
        .expect("Failed to load retried guard job")
        .expect("Expected retried job to exist");
    assert_eq!(current.state, JobState::Retryable);
    assert_eq!(current.attempt, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_late_completion_cannot_finalize_reclaimed_running_attempt() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_guard_reclaimed_running";
    let schema = "awa_qs_guard_reclaimed_running";
    let store = create_store(&pool, schema).await;
    let job_id = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 102 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;

    let first_claim = store
        .claim_runtime_batch(&pool, queue, 1, Duration::from_secs(30))
        .await
        .expect("Failed to claim first running attempt");
    let first_claim = first_claim
        .into_iter()
        .next()
        .expect("missing first claimed job");

    store
        .retry_after(
            &pool,
            job_id,
            first_claim.job.run_lease,
            Duration::ZERO,
            None,
        )
        .await
        .expect("Failed to move first lease to retryable")
        .expect("Expected running job to move to retryable");

    let promoted = store
        .promote_due(&pool, JobState::Retryable, 1)
        .await
        .expect("Failed to promote retryable job");
    assert_eq!(promoted, 1);

    let second_claim = store
        .claim_runtime_batch(&pool, queue, 1, Duration::from_secs(30))
        .await
        .expect("Failed to claim reclaimed running attempt");
    let second_claim = second_claim
        .into_iter()
        .next()
        .expect("missing reclaimed running attempt");
    assert!(
        second_claim.job.run_lease > first_claim.job.run_lease,
        "reclaimed attempt should use a new run_lease"
    );

    let completed = store
        .complete_runtime_batch(&pool, std::slice::from_ref(&first_claim))
        .await
        .expect("Failed to attempt stale completion against reclaimed attempt");
    assert!(
        completed.is_empty(),
        "stale completion must not finalize a newer running attempt"
    );

    let current = store
        .load_job(&pool, job_id)
        .await
        .expect("Failed to load reclaimed running job")
        .expect("Expected reclaimed running job to exist");
    assert_eq!(current.state, JobState::Running);
    assert_eq!(current.attempt, 2);
    assert_eq!(current.run_lease, second_claim.job.run_lease);
}

const BIND_LIMIT_BATCH_ROWS: usize = 5_000;

fn bind_limit_params(
    queue: &str,
    count: usize,
    run_at: Option<DateTime<Utc>>,
) -> Vec<awa::InsertParams> {
    (0..count)
        .map(|id| {
            insert::params_with(
                &CompleteJob { id: id as i64 },
                InsertOpts {
                    queue: queue.to_string(),
                    run_at,
                    ..Default::default()
                },
            )
            .expect("Failed to build insert params")
        })
        .collect()
}

async fn table_row_count(pool: &sqlx::PgPool, schema: &str, table: &str) -> i64 {
    sqlx::query_scalar(&format!("SELECT count(*) FROM {schema}.{table}"))
        .fetch_one(pool)
        .await
        .expect("Failed to count rows")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_enqueue_ready_batch_exceeding_bind_parameter_limit() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_bind_limit_enqueue_ready";
    let schema = "awa_qs_bind_limit_enqueue_ready";
    let store = create_store(&pool, schema).await;

    let ready = bind_limit_params(queue, BIND_LIMIT_BATCH_ROWS, None);
    let inserted = store
        .enqueue_params_batch(&pool, &ready)
        .await
        .expect("ready batch above the 65,535 bind-parameter limit should insert");
    assert_eq!(inserted, BIND_LIMIT_BATCH_ROWS);
    assert_eq!(
        table_row_count(&pool, schema, "ready_entries").await,
        BIND_LIMIT_BATCH_ROWS as i64
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_enqueue_scheduled_batch_exceeding_bind_parameter_limit() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_bind_limit_enqueue_scheduled";
    let schema = "awa_qs_bind_limit_enqueue_scheduled";
    let store = create_store(&pool, schema).await;

    let scheduled = bind_limit_params(
        queue,
        BIND_LIMIT_BATCH_ROWS,
        Some(Utc::now() + chrono::Duration::hours(1)),
    );
    let inserted = store
        .enqueue_params_batch(&pool, &scheduled)
        .await
        .expect("scheduled batch above the 65,535 bind-parameter limit should insert");
    assert_eq!(inserted, BIND_LIMIT_BATCH_ROWS);
    assert_eq!(
        table_row_count(&pool, schema, "deferred_jobs").await,
        BIND_LIMIT_BATCH_ROWS as i64
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_promote_due_batch_exceeding_bind_parameter_limit() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_bind_limit_promote";
    let schema = "awa_qs_bind_limit_promote";
    let store = create_store(&pool, schema).await;

    for _ in 0..(BIND_LIMIT_BATCH_ROWS / 1_000) {
        let chunk = bind_limit_params(queue, 1_000, Some(Utc::now() + chrono::Duration::hours(1)));
        store
            .enqueue_params_batch(&pool, &chunk)
            .await
            .expect("Failed to enqueue scheduled chunk");
    }
    sqlx::query(&format!(
        "UPDATE {schema}.deferred_jobs SET run_at = clock_timestamp() - interval '1 minute'"
    ))
    .execute(&pool)
    .await
    .expect("Failed to make scheduled jobs due");
    assert_eq!(
        table_row_count(&pool, schema, "deferred_jobs").await,
        BIND_LIMIT_BATCH_ROWS as i64
    );

    // Same batch size the maintenance loop uses for promotion.
    let batch_size = 4_096;
    let first = store
        .promote_due(&pool, JobState::Scheduled, batch_size)
        .await
        .expect("promoting a full batch must not exceed the bind-parameter limit");
    assert_eq!(first, batch_size as usize);
    let second = store
        .promote_due(&pool, JobState::Scheduled, batch_size)
        .await
        .expect("Failed to promote remaining due jobs");
    assert_eq!(second, BIND_LIMIT_BATCH_ROWS - batch_size as usize);
    let third = store
        .promote_due(&pool, JobState::Scheduled, batch_size)
        .await
        .expect("Failed to run empty promotion");
    assert_eq!(third, 0);

    assert_eq!(table_row_count(&pool, schema, "deferred_jobs").await, 0);
    assert_eq!(
        table_row_count(&pool, schema, "ready_entries").await,
        BIND_LIMIT_BATCH_ROWS as i64
    );

    let claimed = store
        .claim_runtime_batch(&pool, queue, 100, Duration::from_secs(30))
        .await
        .expect("Failed to claim promoted jobs");
    assert_eq!(claimed.len(), 100);
}

/// Wall-clock allowance for work the runtime finishes in seconds when it has
/// a core to itself; loosened on shared CI runners.
fn scaled_timeout(base: Duration) -> Duration {
    if std::env::var_os("CI").is_some() {
        base * 3
    } else {
        base
    }
}

fn bind_limit_store_config(schema: &str) -> QueueStorageConfig {
    QueueStorageConfig {
        schema: schema.to_string(),
        queue_slot_count: 4,
        lease_slot_count: 2,
        lease_claim_receipts: false,
        ..Default::default()
    }
}

fn bind_limit_client<W: Worker + 'static>(
    pool: &sqlx::PgPool,
    queue: &str,
    schema: &str,
    worker: W,
) -> Client {
    Client::builder(pool.clone())
        .queue(
            queue,
            QueueConfig {
                max_workers: 64,
                poll_interval: Duration::from_millis(25),
                ..QueueConfig::default()
            },
        )
        .queue_storage(
            bind_limit_store_config(schema),
            Duration::from_secs(60),
            Duration::from_millis(50),
        )
        .claim_rotate_interval(Duration::from_secs(60))
        .register_worker(worker)
        .promote_interval(Duration::from_millis(25))
        .leader_election_interval(Duration::from_millis(100))
        .leader_check_interval(Duration::from_millis(50))
        .build()
        .expect("Failed to build queue_storage client")
}

async fn enqueue_in_chunks(
    pool: &sqlx::PgPool,
    store: &QueueStorage,
    params: &[awa::InsertParams],
) {
    // Chunks stay under the bind-parameter limit on every writer so setup
    // does not depend on the behaviour under test.
    for chunk in params.chunks(1_000) {
        store
            .enqueue_params_batch(pool, chunk)
            .await
            .expect("Failed to enqueue chunk");
    }
}

async fn make_deferred_jobs_due(pool: &sqlx::PgPool, schema: &str) {
    sqlx::query(&format!(
        "UPDATE {schema}.deferred_jobs SET run_at = clock_timestamp() - interval '1 minute'"
    ))
    .execute(pool)
    .await
    .expect("Failed to make deferred jobs due");
}

async fn wait_for_completed_terminal_count(
    pool: &sqlx::PgPool,
    store: &QueueStorage,
    queue: &str,
    expected: i64,
    timeout: Duration,
) {
    let start = Instant::now();
    loop {
        let completed = completed_terminal_count(pool, store, queue).await;
        if completed == expected {
            return;
        }
        if start.elapsed() > timeout {
            let deferred = table_row_count(pool, store.schema(), "deferred_jobs").await;
            panic!(
                "timed out after {timeout:?}: {completed}/{expected} jobs completed, \
                 {deferred} still in deferred_jobs"
            );
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_runtime_drains_scheduled_backlog_due_at_once() {
    const JOBS: usize = 10_000;
    let (_db_guard, pool) = setup_pool(20).await;
    let queue = "qs_bind_limit_scheduled_drain";
    let schema = "awa_qs_bind_limit_scheduled_drain";
    let store = create_store(&pool, schema).await;

    let params = bind_limit_params(queue, JOBS, Some(Utc::now() + chrono::Duration::hours(1)));
    enqueue_in_chunks(&pool, &store, &params).await;
    assert_eq!(
        table_row_count(&pool, schema, "deferred_jobs").await,
        JOBS as i64
    );

    let client = bind_limit_client(&pool, queue, schema, CompleteWorker);
    client.start().await.expect("Failed to start client");
    make_deferred_jobs_due(&pool, schema).await;

    wait_for_completed_terminal_count(
        &pool,
        &store,
        queue,
        JOBS as i64,
        scaled_timeout(Duration::from_secs(60)),
    )
    .await;
    assert_eq!(table_row_count(&pool, schema, "deferred_jobs").await, 0);

    client.shutdown(Duration::from_secs(10)).await;
}

#[derive(Debug, Serialize, Deserialize, JobArgs)]
struct RetryAllJob {
    id: i64,
}

struct RetryLaterWorker;

#[async_trait::async_trait]
impl Worker for RetryLaterWorker {
    fn kind(&self) -> &'static str {
        "retry_all_job"
    }

    async fn perform(&self, ctx: &JobContext) -> Result<JobResult, JobError> {
        if ctx.job.attempt == 1 {
            Ok(JobResult::RetryAfter(Duration::from_secs(3600)))
        } else {
            Ok(JobResult::Completed)
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_runtime_drains_retryable_backlog_due_at_once() {
    const JOBS: usize = 4_000;
    let (_db_guard, pool) = setup_pool(20).await;
    let queue = "qs_bind_limit_retry_drain";
    let schema = "awa_qs_bind_limit_retry_drain";
    let store = create_store(&pool, schema).await;

    let params: Vec<_> = (0..JOBS)
        .map(|id| {
            insert::params_with(
                &RetryAllJob { id: id as i64 },
                InsertOpts {
                    queue: queue.to_string(),
                    ..Default::default()
                },
            )
            .expect("Failed to build insert params")
        })
        .collect();
    enqueue_in_chunks(&pool, &store, &params).await;

    let client = bind_limit_client(&pool, queue, schema, RetryLaterWorker);
    client.start().await.expect("Failed to start client");

    let start = Instant::now();
    let timeout = scaled_timeout(Duration::from_secs(60));
    while table_row_count(&pool, schema, "deferred_jobs").await != JOBS as i64 {
        assert!(
            start.elapsed() < timeout,
            "jobs did not all reach retryable within {timeout:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let retryable: i64 = sqlx::query_scalar(&format!(
        "SELECT count(*) FROM {schema}.deferred_jobs WHERE state = 'retryable' AND attempted_at IS NOT NULL"
    ))
    .fetch_one(&pool)
    .await
    .expect("Failed to count retryable rows");
    assert_eq!(retryable, JOBS as i64);

    make_deferred_jobs_due(&pool, schema).await;
    wait_for_completed_terminal_count(
        &pool,
        &store,
        queue,
        JOBS as i64,
        scaled_timeout(Duration::from_secs(60)),
    )
    .await;
    assert_eq!(table_row_count(&pool, schema, "deferred_jobs").await, 0);

    client.shutdown(Duration::from_secs(10)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_promote_due_preserves_row_fields_across_lanes() {
    const JOBS: usize = 4_500;
    const QUEUES: [&str; 3] = ["qs_fidelity_a", "qs_fidelity_b", "qs_fidelity_c"];
    let (_db_guard, pool) = setup_pool(10).await;
    let schema = "awa_qs_promote_fidelity";
    let store = create_store(&pool, schema).await;

    let run_at = Utc::now() + chrono::Duration::hours(1);
    let params: Vec<awa::InsertParams> = (0..JOBS)
        .map(|index| {
            let args = match index % 4 {
                0 => serde_json::json!({ "index": index, "text": "plain" }),
                1 => serde_json::json!({
                    "index": index,
                    "text": "quote\" back\\slash \n newline ünïcode \u{1F980}",
                    "nested": { "list": [1, 2.5, null, "x"], "empty": {} },
                }),
                2 => serde_json::json!({ "index": index, "flag": true, "none": null, "big": i64::MAX }),
                _ => serde_json::json!({ "index": index, "items": (0..(index % 17)).collect::<Vec<_>>() }),
            };
            awa::InsertParams {
                kind: "fidelity_job".to_string(),
                args,
                opts: InsertOpts {
                    queue: QUEUES[index % QUEUES.len()].to_string(),
                    priority: 1 + (index % 4) as i16,
                    max_attempts: 3 + (index % 5) as i16,
                    run_at: Some(run_at),
                    metadata: serde_json::json!({ "origin": "fidelity", "index": index }),
                    tags: vec![format!("tag-{}", index % 7), "fidelity".to_string()],
                    unique: Some(awa::UniqueOpts::default()),
                    ..Default::default()
                },
            }
        })
        .collect();
    enqueue_in_chunks(&pool, &store, &params).await;

    let with_unique_key: i64 = sqlx::query_scalar(&format!(
        "SELECT count(*) FROM {schema}.deferred_jobs WHERE unique_key IS NOT NULL AND unique_states IS NOT NULL AND payload IS NOT NULL AND payload <> '{{}}'::jsonb"
    ))
    .fetch_one(&pool)
    .await
    .expect("Failed to count unique deferred rows");
    assert_eq!(with_unique_key, JOBS as i64);

    sqlx::query(&format!(
        "CREATE TABLE {schema}.deferred_snapshot AS SELECT * FROM {schema}.deferred_jobs"
    ))
    .execute(&pool)
    .await
    .expect("Failed to snapshot deferred rows");
    make_deferred_jobs_due(&pool, schema).await;

    let mut promoted = 0;
    loop {
        let moved = store
            .promote_due(&pool, JobState::Scheduled, 4_096)
            .await
            .expect("Failed to promote");
        if moved == 0 {
            break;
        }
        promoted += moved;
    }
    assert_eq!(promoted, JOBS);
    assert_eq!(table_row_count(&pool, schema, "deferred_jobs").await, 0);
    assert_eq!(
        table_row_count(&pool, schema, "ready_entries").await,
        JOBS as i64
    );

    let mismatched: i64 = sqlx::query_scalar(&format!(
        r#"
        SELECT count(*)
        FROM {schema}.deferred_snapshot d
        LEFT JOIN {schema}.ready_entries r ON r.job_id = d.job_id
        WHERE r.job_id IS NULL
           OR r.kind IS DISTINCT FROM d.kind
           OR r.queue IS DISTINCT FROM d.queue
           OR r.args IS DISTINCT FROM d.args
           OR r.priority IS DISTINCT FROM d.priority
           OR r.attempt IS DISTINCT FROM d.attempt
           OR r.run_lease IS DISTINCT FROM d.run_lease
           OR r.max_attempts IS DISTINCT FROM d.max_attempts
           OR r.attempted_at IS DISTINCT FROM d.attempted_at
           OR r.created_at IS DISTINCT FROM d.created_at
           OR r.unique_key IS DISTINCT FROM d.unique_key
           OR r.unique_states IS DISTINCT FROM d.unique_states
           OR COALESCE(r.payload, '{{}}'::jsonb) IS DISTINCT FROM COALESCE(d.payload, '{{}}'::jsonb)
        "#
    ))
    .fetch_one(&pool)
    .await
    .expect("Failed to compare rows");
    assert_eq!(
        mismatched, 0,
        "ready rows differ from the deferred rows they came from"
    );

    let lanes: i64 = sqlx::query_scalar(&format!(
        "SELECT count(DISTINCT (queue, priority)) FROM {schema}.ready_entries"
    ))
    .fetch_one(&pool)
    .await
    .expect("Failed to count lanes");
    assert_eq!(lanes, 12, "expected 3 queues x 4 priorities");
    assert!(table_row_count(&pool, schema, "ready_segments").await >= lanes);

    // The unique claim moved with the job: re-enqueueing any of these keys is
    // rejected while the original is available.
    for index in [0usize, 1, JOBS / 2, JOBS - 1] {
        let duplicate = store
            .enqueue_params_batch(&pool, std::slice::from_ref(&params[index]))
            .await;
        assert!(
            matches!(duplicate, Err(AwaError::UniqueConflict { .. })),
            "duplicate of job {index} should conflict, got {duplicate:?}"
        );
    }
    let fresh = awa::InsertParams {
        args: serde_json::json!({ "index": "never-enqueued" }),
        ..params[0].clone()
    };
    store
        .enqueue_params_batch(&pool, &[fresh])
        .await
        .expect("a different key must still enqueue");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_late_completion_after_cancel_is_noop() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_guard_late_cancel";
    let schema = "awa_qs_guard_late_cancel";
    let store = create_store(&pool, schema).await;
    let job_id = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 103 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;

    let claimed = store
        .claim_runtime_batch(&pool, queue, 1, Duration::from_secs(30))
        .await
        .expect("Failed to claim guard cancel job");
    let claimed = claimed.into_iter().next().expect("missing claimed job");

    let cancelled = store
        .cancel_running(&pool, job_id, claimed.job.run_lease, "test cancel", None)
        .await
        .expect("Failed to cancel running job")
        .expect("Expected running job to be cancelled");
    assert_eq!(cancelled.state, JobState::Cancelled);

    let completed = store
        .complete_runtime_batch(&pool, std::slice::from_ref(&claimed))
        .await
        .expect("Failed to attempt stale completion after cancel");
    assert!(
        completed.is_empty(),
        "late completion should be ignored after cancel"
    );

    let current = store
        .load_job(&pool, job_id)
        .await
        .expect("Failed to load cancelled guard job")
        .expect("Expected cancelled job to exist");
    assert_eq!(current.state, JobState::Cancelled);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_receipt_cancel_writes_batch_closure() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_receipt_cancel_closure";
    let schema = "awa_qs_receipt_cancel_closure";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: schema.to_string(),
            lease_claim_receipts: true,
            ..Default::default()
        },
    )
    .await;
    let job_id = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 104 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;

    let claimed = store
        .claim_runtime_batch(&pool, queue, 1, Duration::ZERO)
        .await
        .expect("Failed to claim receipt cancel job");
    let claimed = claimed.into_iter().next().expect("missing claimed job");
    assert!(
        claimed.claim.lease_claim_receipt,
        "zero-deadline claim should use receipt plane"
    );

    let cancelled = store
        .cancel_running(&pool, job_id, claimed.job.run_lease, "test cancel", None)
        .await
        .expect("Failed to cancel receipt-backed running job")
        .expect("Expected receipt-backed running job to be cancelled");
    assert_eq!(cancelled.state, JobState::Cancelled);
    assert_eq!(
        lease_claim_closure_count(&pool, &store).await,
        0,
        "a compact (batch-sourced) claim has no lease_claims row, so cancel closes it through the batch ledger rather than an explicit closure"
    );
    assert_eq!(
        lease_claim_closure_batch_count(&pool, &store).await,
        1,
        "cancelled compact attempts keep batch closure evidence"
    );

    let completed = store
        .complete_runtime_batch(&pool, std::slice::from_ref(&claimed))
        .await
        .expect("Failed to attempt stale completion after receipt cancel");
    assert!(
        completed.is_empty(),
        "late completion should be ignored after receipt cancel"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_dlq_and_retry_race_has_single_winner() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_guard_dlq_race";
    let schema = "awa_qs_guard_dlq_race";
    let store = create_store(&pool, schema).await;
    let job_id = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 104 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;

    let claimed = store
        .claim_runtime_batch(&pool, queue, 1, Duration::from_secs(30))
        .await
        .expect("Failed to claim DLQ race job");
    let claimed = claimed.into_iter().next().expect("missing claimed job");

    let (retry_result, dlq_result) = tokio::join!(
        store.retry_after(&pool, job_id, claimed.job.run_lease, Duration::ZERO, None),
        store.fail_to_dlq(
            &pool,
            job_id,
            claimed.job.run_lease,
            "raced to dlq",
            "boom",
            None,
        )
    );

    let retry_result = retry_result.expect("retry_after should not error");
    let dlq_result = dlq_result.expect("fail_to_dlq should not error");
    assert_ne!(
        retry_result.is_some(),
        dlq_result.is_some(),
        "retry and DLQ finalization must not both win the same lease"
    );

    if retry_result.is_some() {
        let current = store
            .load_job(&pool, job_id)
            .await
            .expect("Failed to load retried job")
            .expect("Expected retried job to exist");
        assert_eq!(current.state, JobState::Retryable);
        wait_for_dlq_count(&pool, &store, queue, 0, Duration::from_secs(5)).await;
    } else {
        wait_for_dlq_count(&pool, &store, queue, 1, Duration::from_secs(5)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_register_callback_rejects_stale_lease() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_guard_callback_lease";
    let schema = "awa_qs_guard_callback_lease";
    let store = create_store(&pool, schema).await;
    let job_id = enqueue_job(
        &pool,
        &store,
        &CallbackJob { id: 104 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;

    let first_claim = store
        .claim_runtime_batch(&pool, queue, 1, Duration::from_secs(30))
        .await
        .expect("Failed to claim callback guard job");
    let first_claim = first_claim
        .into_iter()
        .next()
        .expect("missing callback guard claim");

    store
        .retry_after(
            &pool,
            job_id,
            first_claim.job.run_lease,
            Duration::ZERO,
            None,
        )
        .await
        .expect("Failed to retry callback guard job")
        .expect("Expected running callback guard job to move to retryable");
    let promoted = store
        .promote_due(&pool, JobState::Retryable, 1)
        .await
        .expect("Failed to promote callback guard retryable");
    assert_eq!(promoted, 1);

    let second_claim = store
        .claim_runtime_batch(&pool, queue, 1, Duration::from_secs(30))
        .await
        .expect("Failed to reclaim callback guard job");
    let second_claim = second_claim
        .into_iter()
        .next()
        .expect("missing reclaimed callback guard job");

    let err = store
        .register_callback(
            &pool,
            job_id,
            first_claim.job.run_lease,
            Duration::from_secs(3600),
        )
        .await
        .unwrap_err();
    match err {
        AwaError::Validation(msg) => {
            assert!(msg.contains("job is not in running state"));
        }
        other => panic!("Expected Validation error, got: {other:?}"),
    }

    let callback_id = store
        .register_callback(
            &pool,
            job_id,
            second_claim.job.run_lease,
            Duration::from_secs(3600),
        )
        .await
        .expect("Failed to register callback for current lease");
    assert!(!callback_id.is_nil());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_short_jobs_do_not_create_attempt_state() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_attempt_state_short_job";
    let schema = "awa_qs_runtime_attempt_state_short";
    let store = create_store(&pool, schema).await;
    let gate = BlockingCompleteWorkerGate::new();
    let client = queue_storage_client(
        &pool,
        queue,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            lease_claim_receipts: false,
            ..Default::default()
        },
        gate.worker(),
    );

    let job_id = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 1 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;

    client
        .start()
        .await
        .expect("Failed to start short-job client");

    let running = wait_for_job_state(
        &store,
        &pool,
        job_id,
        &[JobState::Running],
        Duration::from_secs(5),
    )
    .await;
    assert_eq!(running.state, JobState::Running);
    assert_eq!(attempt_state_count(&pool, &store).await, 0);

    gate.wait_until_entered(Duration::from_secs(5)).await;
    gate.release();

    let completed = wait_for_job_state(
        &store,
        &pool,
        job_id,
        &[JobState::Completed],
        Duration::from_secs(10),
    )
    .await;
    assert_eq!(completed.state, JobState::Completed);
    assert_eq!(attempt_state_count(&pool, &store).await, 0);

    client.shutdown(Duration::from_secs(5)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_short_jobs_complete_via_lease_claim_receipts() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_lease_claim_short_job";
    let schema = "awa_qs_runtime_lease_claim_short";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            queue_stripe_count: 1,
            lease_claim_receipts: true,
            claim_slot_count: 2,
        },
    )
    .await;
    let gate = BlockingCompleteWorkerGate::new();
    let client = queue_storage_client(
        &pool,
        queue,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            queue_stripe_count: 1,
            lease_claim_receipts: true,
            claim_slot_count: 2,
        },
        gate.worker(),
    );

    let job_id = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 2 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;

    client
        .start()
        .await
        .expect("Failed to start lease-claim client");

    let running = wait_for_job_state(
        &store,
        &pool,
        job_id,
        &[JobState::Running],
        Duration::from_secs(5),
    )
    .await;
    assert_eq!(running.state, JobState::Running);
    assert_eq!(attempt_state_count(&pool, &store).await, 0);
    assert_eq!(lease_count(&pool, &store).await, 0);
    assert_eq!(lease_claim_count(&pool, &store).await, 0);
    assert_eq!(lease_claim_batch_count(&pool, &store).await, 1);
    assert_eq!(open_receipt_claim_count(&pool, &store).await, 1);
    assert_eq!(lease_claim_closure_count(&pool, &store).await, 0);
    let running_counts = store
        .queue_counts(&pool, queue)
        .await
        .expect("Failed to load queue counts while receipt-backed job is running");
    assert_eq!(running_counts.running, 1);

    gate.wait_until_entered(Duration::from_secs(5)).await;
    gate.release();

    let completed = wait_for_job_state(
        &store,
        &pool,
        job_id,
        &[JobState::Completed],
        Duration::from_secs(10),
    )
    .await;
    assert_eq!(completed.state, JobState::Completed);
    assert_eq!(attempt_state_count(&pool, &store).await, 0);
    assert_eq!(lease_count(&pool, &store).await, 0);
    assert_eq!(lease_claim_count(&pool, &store).await, 0);
    assert_eq!(lease_claim_batch_count(&pool, &store).await, 1);
    assert_eq!(open_receipt_claim_count(&pool, &store).await, 0);
    assert_eq!(
        lease_claim_closure_count(&pool, &store).await,
        0,
        "compact successful completion must not write per-job closure rows"
    );
    assert_eq!(
        lease_claim_closure_batch_count(&pool, &store).await,
        1,
        "compact successful completion closes the receipt through claim-local batch evidence"
    );
    assert_eq!(completed_done_count(&pool, &store, queue).await, 0);
    assert_eq!(completed_terminal_count(&pool, &store, queue).await, 1);
    assert_eq!(
        receipt_completion_batch_count(&pool, &store, queue).await,
        1
    );
    let completed_counts = store
        .queue_counts(&pool, queue)
        .await
        .expect("Failed to load queue counts after receipt-backed completion");
    assert_eq!(completed_counts.running, 0);

    client.shutdown(Duration::from_secs(5)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_custom_metadata_completion_uses_wide_terminal_row() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_receipt_custom_metadata_wide";
    let schema = "awa_qs_receipt_custom_metadata_wide";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            queue_stripe_count: 1,
            lease_claim_receipts: true,
            claim_slot_count: 2,
        },
    )
    .await;

    let job_id = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 22 },
        InsertOpts {
            queue: queue.to_string(),
            metadata: serde_json::json!({ "tenant": "acme" }),
            ..Default::default()
        },
    )
    .await;
    let claimed = store
        .claim_runtime_batch(&pool, queue, 1, Duration::from_secs(30))
        .await
        .expect("claim custom-metadata job");
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].job.id, job_id);

    store
        .complete_runtime_batch(&pool, &claimed)
        .await
        .expect("complete custom-metadata job");

    assert_eq!(
        done_entries_count(&pool, schema, queue).await,
        1,
        "custom metadata needs a wide terminal row"
    );
    assert_eq!(
        receipt_completion_batch_count(&pool, &store, queue).await,
        0,
        "custom metadata must not use compact receipt batches"
    );
    assert_eq!(completed_terminal_count(&pool, &store, queue).await, 1);

    let metadata: serde_json::Value = sqlx::query_scalar(&format!(
        "SELECT payload->'metadata' FROM {schema}.terminal_jobs WHERE job_id = $1"
    ))
    .bind(job_id)
    .fetch_one(&pool)
    .await
    .expect("read completed custom metadata");
    assert_eq!(metadata, serde_json::json!({ "tenant": "acme" }));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_sql_compat_delete_tombstones_compact_receipt_completion() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_receipt_delete_compat_closure";
    let schema = "awa_qs_receipt_delete_compat_closure";
    let store_config = QueueStorageConfig {
        schema: schema.to_string(),
        queue_slot_count: 4,
        lease_slot_count: 2,
        queue_stripe_count: 1,
        lease_claim_receipts: true,
        claim_slot_count: 2,
    };
    let store = create_store_with_config(&pool, store_config.clone()).await;
    let client = queue_storage_client(&pool, queue, store_config, CompleteWorker);

    let job_id = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 12 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;

    client
        .start()
        .await
        .expect("Failed to start receipt delete-compat client");
    let completed = wait_for_job_state(
        &store,
        &pool,
        job_id,
        &[JobState::Completed],
        Duration::from_secs(10),
    )
    .await;
    assert_eq!(completed.state, JobState::Completed);
    client.shutdown(Duration::from_secs(5)).await;

    assert_eq!(completed_done_count(&pool, &store, queue).await, 0);
    assert_eq!(completed_terminal_count(&pool, &store, queue).await, 1);
    assert_eq!(
        receipt_completion_batch_count(&pool, &store, queue).await,
        1
    );
    assert_eq!(lease_claim_count(&pool, &store).await, 0);
    assert_eq!(lease_claim_batch_count(&pool, &store).await, 1);
    assert_eq!(
        lease_claim_closure_count(&pool, &store).await,
        0,
        "compact successful completion should not write explicit closure evidence"
    );

    let deleted: bool = sqlx::query_scalar("SELECT awa.delete_job_compat($1)")
        .bind(job_id)
        .fetch_one(&pool)
        .await
        .expect("delete_job_compat should delete completed job");
    assert!(deleted, "completed job should be deleted through compat");

    assert_eq!(completed_done_count(&pool, &store, queue).await, 0);
    assert_eq!(completed_terminal_count(&pool, &store, queue).await, 0);
    assert_eq!(
        receipt_completion_batch_count(&pool, &store, queue).await,
        1,
        "compat delete should tombstone compact completions without removing the batch row"
    );
    assert_eq!(receipt_completion_tombstone_count(&pool, &store).await, 1);
    assert_eq!(
        lease_claim_closure_count(&pool, &store).await,
        0,
        "compat delete must not add explicit closure rows for compact batches"
    );
    assert_eq!(open_receipt_claim_count(&pool, &store).await, 0);

    match store
        .rotate_claims(&pool)
        .await
        .expect("rotate claim ring after compat delete")
    {
        RotateOutcome::Rotated { slot, .. } => assert_eq!(slot, 1),
        other => panic!("expected claim ring rotation after compat delete, got {other:?}"),
    }

    match prune_ring_retrying_blocked(&store, &pool, PruneRing::Claim, 0).await
    {
        PruneOutcome::Pruned { slot, .. } => assert_eq!(slot, 0),
        other => panic!(
            "compat-deleted terminal should leave enough closure evidence to prune claim slot, got {other:?}"
        ),
    }
}

/// A compact (zero-deadline, receipts-mode) claim that is rescued while
/// still open must close into `lease_claim_closure_batches`, NOT an
/// explicit `lease_claim_closures` row. The compact claim has only a
/// `lease_claim_batches` row (no `lease_claims` row), so the queue prune
/// gate `queue_prune_has_unclosed_claim_refs_tx` can only see the closure
/// through the batch ledger's `compact_count`. An explicit closure for it
/// is invisible to the gate (its `explicit_count` JOINs `lease_claims`),
/// which permanently wedged the queue slot on
/// `SkippedActive { QueueUnclosedClaimRefs }` until the claim ring pruned.
/// This drives the rescue path directly and proves the queue slot prunes
/// without first pruning the claim ring.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_rescued_compact_claim_closes_via_batch_and_queue_prunes() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_rescue_compact_batch_closure";
    let schema = "awa_qs_rescue_compact_batch_closure";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            queue_stripe_count: 1,
            lease_claim_receipts: true,
            claim_slot_count: 2,
        },
    )
    .await;

    let job_id = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 31 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;

    // Compact claim: zero deadline routes into lease_claim_batches with no
    // lease_claims row.
    let claimed = store
        .claim_runtime_batch(&pool, queue, 1, Duration::ZERO)
        .await
        .expect("compact claim of zero-deadline job");
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].job.id, job_id);
    assert!(
        claimed[0].claim.lease_claim_receipt,
        "zero-deadline receipt claim must be compact"
    );
    let run_lease = claimed[0].job.run_lease;
    assert_eq!(
        lease_claim_batch_count(&pool, &store).await,
        1,
        "compact claim must land in lease_claim_batches"
    );
    assert_eq!(
        lease_claim_count(&pool, &store).await,
        0,
        "compact claim must not write a lease_claims row"
    );
    assert_eq!(open_receipt_claim_count(&pool, &store).await, 1);

    // Make the open claim stale so heartbeat rescue force-closes it. The
    // compact claim has no attempt_state row, so the rescue staleness
    // predicate falls back to claimed_at.
    age_receipt_claim(&pool, &store, job_id, run_lease, Duration::from_secs(600)).await;

    let rescued = store
        .rescue_stale_heartbeats(&pool, Duration::from_secs(60))
        .await
        .expect("rescue stale compact claim");
    assert_eq!(rescued.len(), 1, "stale compact claim must be rescued");
    assert_eq!(rescued[0].id, job_id);

    // Core fix assertion: the rescue closed the compact claim into the
    // batch ledger, not the explicit closure table.
    assert_eq!(
        lease_claim_closure_count(&pool, &store).await,
        0,
        "rescue of a compact claim must not write an explicit closure row"
    );
    assert_eq!(
        lease_claim_closure_batch_count(&pool, &store).await,
        1,
        "rescue of a compact claim must close it via lease_claim_closure_batches"
    );
    assert_eq!(
        open_receipt_claim_count(&pool, &store).await,
        0,
        "the rescued compact claim must read as closed"
    );

    // Rotate the QUEUE ring off slot 0 so prune_oldest targets it.
    match store.rotate(&pool).await.expect("rotate queue ring") {
        RotateOutcome::Rotated { slot, .. } => assert_eq!(slot, 1),
        other => panic!("expected queue ring rotation to slot 1, got {other:?}"),
    }

    // The queue slot must prune WITHOUT first pruning the claim ring: the
    // batch closure is visible to the queue prune gate via compact_count.
    match prune_retrying_blocked(&store, &pool, Duration::ZERO, 0).await {
        PruneOutcome::Pruned { slot, .. } => {
            assert_eq!(slot, 0);
        }
        PruneOutcome::SkippedActive {
            slot: 0,
            reason: SkipReason::QueueUnclosedClaimRefs,
            ..
        } => panic!(
            "compact claim closed via batch ledger must not wedge queue prune on unclosed claim refs"
        ),
        other => panic!("unexpected prune outcome after compact rescue: {other:?}"),
    }
}

/// Terminal close (admin cancel) of an OPEN compact claim must also close
/// it into `lease_claim_closure_batches` rather than an explicit closure
/// row, for the same queue-prune-visibility reason as the rescue path.
/// Admin cancel of a never-materialized compact claim routes through the
/// receipt-only cancel branch in `cancel_job_tx`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_cancelled_compact_claim_closes_via_batch_and_queue_prunes() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_cancel_compact_batch_closure";
    let schema = "awa_qs_cancel_compact_batch_closure";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            queue_stripe_count: 1,
            lease_claim_receipts: true,
            claim_slot_count: 2,
        },
    )
    .await;

    let job_id = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 32 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;

    let claimed = store
        .claim_runtime_batch(&pool, queue, 1, Duration::ZERO)
        .await
        .expect("compact claim of zero-deadline job");
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].job.id, job_id);
    assert!(claimed[0].claim.lease_claim_receipt);
    assert_eq!(lease_claim_batch_count(&pool, &store).await, 1);
    assert_eq!(lease_claim_count(&pool, &store).await, 0);
    assert_eq!(lease_count(&pool, &store).await, 0);
    assert_eq!(open_receipt_claim_count(&pool, &store).await, 1);

    let cancelled = store
        .cancel_job(&pool, job_id)
        .await
        .expect("cancel open compact claim")
        .expect("cancel must move the compact claim to a terminal row");
    assert_eq!(cancelled.id, job_id);
    assert_eq!(cancelled.state, JobState::Cancelled);

    // Core fix assertion: cancel of a compact claim closes it via the
    // batch ledger, not an explicit closure row.
    assert_eq!(
        lease_claim_closure_count(&pool, &store).await,
        0,
        "cancel of a compact claim must not write an explicit closure row"
    );
    assert_eq!(
        lease_claim_closure_batch_count(&pool, &store).await,
        1,
        "cancel of a compact claim must close it via lease_claim_closure_batches"
    );
    assert_eq!(open_receipt_claim_count(&pool, &store).await, 0);

    match store.rotate(&pool).await.expect("rotate queue ring") {
        RotateOutcome::Rotated { slot, .. } => assert_eq!(slot, 1),
        other => panic!("expected queue ring rotation to slot 1, got {other:?}"),
    }

    match prune_retrying_blocked(&store, &pool, Duration::ZERO, 0).await {
        PruneOutcome::Pruned { slot, .. } => {
            assert_eq!(slot, 0);
        }
        PruneOutcome::SkippedActive {
            slot: 0,
            reason: SkipReason::QueueUnclosedClaimRefs,
            ..
        } => panic!(
            "compact claim closed via batch ledger must not wedge queue prune on unclosed claim refs"
        ),
        other => panic!("unexpected prune outcome after compact cancel: {other:?}"),
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_capacity_wake_drains_after_partial_drain() {
    let _metrics_guard = GLOBAL_METRICS_TEST_LOCK.lock().await;
    let (exporter, meter_provider) = install_in_memory_metrics();
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_capacity_wake_partial_drain";
    let schema = "awa_qs_capacity_wake_partial_drain";
    let store_config = QueueStorageConfig {
        schema: schema.to_string(),
        queue_slot_count: 4,
        lease_slot_count: 2,
        lease_claim_receipts: true,
        claim_slot_count: 2,
        ..Default::default()
    };
    let store = create_store_with_config(&pool, store_config.clone()).await;
    let client = Client::builder(pool.clone())
        .queue(
            queue,
            QueueConfig {
                max_workers: 8,
                poll_interval: Duration::from_secs(5),
                deadline_duration: Duration::ZERO,
                ..QueueConfig::default()
            },
        )
        .queue_storage(
            store_config,
            Duration::from_millis(1_000),
            Duration::from_millis(50),
        )
        .claim_rotate_interval(Duration::from_secs(60))
        .register_worker(CompleteWorker)
        .promote_interval(Duration::from_millis(25))
        .leader_election_interval(Duration::from_millis(100))
        .leader_check_interval(Duration::from_millis(50))
        .heartbeat_rescue_interval(Duration::from_millis(100))
        .deadline_rescue_interval(Duration::from_millis(100))
        .callback_rescue_interval(Duration::from_millis(25))
        .build()
        .expect("Failed to build capacity wake client");

    client
        .start()
        .await
        .expect("Failed to start capacity wake client");

    let job_id = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 2003 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;

    let completed = wait_for_job_state(
        &store,
        &pool,
        job_id,
        &[JobState::Completed],
        // Keep the dispatcher fallback poll interval long so any post-completion
        // empty claim within the 250ms observation window must come from the
        // capacity wake path. The first enqueue can still race dispatcher
        // LISTEN setup in CI, so allow one missed-NOTIFY fallback poll before
        // declaring the job stuck.
        Duration::from_secs(15),
    )
    .await;
    assert_eq!(completed.state, JobState::Completed);

    tokio::time::sleep(Duration::from_millis(250)).await;
    client.shutdown(Duration::from_secs(5)).await;
    meter_provider
        .force_flush()
        .expect("Failed to flush metrics");
    let resource_metrics = exporter
        .get_finished_metrics()
        .expect("Failed to get metrics");

    let capacity_empty_claims = sum_counter_metric_with_attribute(
        &resource_metrics,
        "awa.dispatch.empty_claims",
        "awa.dispatch.reason",
        "capacity",
    );
    assert!(
        capacity_empty_claims > 0,
        "partial-drain completion wake should immediately drain capacity again"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_striped_short_jobs_complete_via_lease_claim_receipts() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_lease_claim_short_job_striped";
    let schema = "awa_qs_runtime_lease_claim_short_striped";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            queue_stripe_count: 4,
            lease_claim_receipts: true,
            claim_slot_count: 2,
        },
    )
    .await;
    let gate = BlockingCompleteWorkerGate::new();
    let client = queue_storage_client(
        &pool,
        queue,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            queue_stripe_count: 4,
            lease_claim_receipts: true,
            claim_slot_count: 2,
        },
        gate.worker(),
    );

    let job_id = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 2002 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;

    client
        .start()
        .await
        .expect("Failed to start striped lease-claim client");

    let running = wait_for_job_state(
        &store,
        &pool,
        job_id,
        &[JobState::Running],
        Duration::from_secs(5),
    )
    .await;
    assert_eq!(running.state, JobState::Running);

    gate.wait_until_entered(Duration::from_secs(5)).await;
    gate.release();

    let completed = wait_for_job_state(
        &store,
        &pool,
        job_id,
        &[JobState::Completed],
        Duration::from_secs(10),
    )
    .await;
    assert_eq!(completed.state, JobState::Completed);

    client.shutdown(Duration::from_secs(5)).await;
}

/// Receipts mode + non-zero deadline_duration: the claim path writes
/// the deadline onto `lease_claims.deadline_at`, and the deadline-rescue
/// maintenance path force-closes claims whose deadline has passed
/// without a closure or materialized lease. This exercises the
/// receipts-side counterpart that `rescue_expired_receipt_deadlines_tx`
/// adds alongside the lease-side `rescue_expired_deadlines` scan.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_receipt_deadline_rescue_force_closes_expired_claim() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_lease_claim_deadline_rescue";
    let schema = "awa_qs_runtime_lease_claim_deadline_rescue";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            queue_stripe_count: 1,
            lease_claim_receipts: true,
            claim_slot_count: 2,
        },
    )
    .await;

    let job_id = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 3 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;

    // Sub-second deadline: rescue should sweep this claim on the next
    // maintenance tick. The claim write path stores deadline_at on
    // lease_claims directly; receipts mode no longer rejects
    // deadline > 0.
    let claimed = store
        .claim_runtime_batch(&pool, queue, 1, Duration::from_millis(100))
        .await
        .expect("receipts-mode claim with deadline_duration > 0 should succeed");
    assert_eq!(claimed.len(), 1, "expected one claimed job");
    assert!(
        claimed[0].claim.lease_claim_receipt,
        "claim should be on the receipts path"
    );

    // Verify deadline_at landed on lease_claims.
    let deadline_at: Option<chrono::DateTime<chrono::Utc>> = sqlx::query_scalar(&format!(
        "SELECT deadline_at FROM {schema}.lease_claims WHERE job_id = $1 AND run_lease = $2"
    ))
    .bind(job_id)
    .bind(claimed[0].job.run_lease)
    .fetch_one(&pool)
    .await
    .expect("lease_claims row should exist");
    assert!(
        deadline_at.is_some(),
        "deadline_at must be set on the claim when deadline_duration > 0"
    );

    sqlx::query(&format!(
        "UPDATE {schema}.lease_claims \
         SET deadline_at = clock_timestamp() - interval '1 millisecond' \
         WHERE job_id = $1 AND run_lease = $2"
    ))
    .bind(job_id)
    .bind(claimed[0].job.run_lease)
    .execute(&pool)
    .await
    .expect("Failed to expire lease claim deadline");

    let rescued = store
        .rescue_expired_deadlines(&pool)
        .await
        .expect("rescue_expired_deadlines should succeed");
    assert_eq!(rescued.len(), 1, "exactly one claim should be rescued");
    assert_eq!(rescued[0].id, job_id);

    // Closure is recorded with outcome='deadline_expired'.
    let outcome: String = sqlx::query_scalar(&format!(
        "SELECT outcome FROM {schema}.lease_claim_closures \
         WHERE job_id = $1 AND run_lease = $2"
    ))
    .bind(job_id)
    .bind(claimed[0].job.run_lease)
    .fetch_one(&pool)
    .await
    .expect("closure row should exist after rescue");
    assert_eq!(outcome, "deadline_expired");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_receipt_deadline_rescue_cursor_advances_over_terminal_evidence() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_receipt_deadline_cursor";
    let schema = "awa_qs_receipt_deadline_cursor";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            queue_stripe_count: 1,
            lease_claim_receipts: true,
            claim_slot_count: 2,
        },
    )
    .await;

    let first = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 21 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;
    let second = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 22 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;

    let claimed = store
        .claim_runtime_batch(&pool, queue, 2, Duration::from_secs(30))
        .await
        .expect("claim deadline cursor jobs");
    assert_eq!(claimed.len(), 2);
    assert!(claimed.iter().all(|entry| entry.claim.lease_claim_receipt));

    store
        .complete_runtime_batch(&pool, &claimed[0..1])
        .await
        .expect("complete first receipt job");

    sqlx::query(&format!(
        r#"
        UPDATE {schema}.lease_claims
        SET deadline_at = CASE
            WHEN job_id = $1 THEN clock_timestamp() - interval '10 seconds'
            WHEN job_id = $2 THEN clock_timestamp() + interval '10 minutes'
        END
        WHERE job_id IN ($1, $2)
        "#
    ))
    .bind(first)
    .bind(second)
    .execute(&pool)
    .await
    .expect("set receipt deadlines");

    let rescued = store
        .rescue_expired_deadlines(&pool)
        .await
        .expect("deadline rescue should advance over terminal evidence");
    assert!(
        rescued.is_empty(),
        "terminal evidence should close the expired first claim and the future second claim must not be rescued"
    );

    let cursor_job: i64 = sqlx::query_scalar(&format!(
        "SELECT deadline_cursor_job_id FROM {schema}.claim_ring_slots WHERE slot = $1"
    ))
    .bind(claimed[0].claim.claim_slot)
    .fetch_one(&pool)
    .await
    .expect("read deadline cursor");
    assert_eq!(
        cursor_job, first,
        "deadline cursor should advance past the completed claim instead of rechecking it forever"
    );

    sqlx::query(&format!(
        "UPDATE {schema}.lease_claims \
         SET deadline_at = clock_timestamp() - interval '1 second' \
         WHERE job_id = $1"
    ))
    .bind(second)
    .execute(&pool)
    .await
    .expect("expire second receipt deadline");

    let rescued = store
        .rescue_expired_deadlines(&pool)
        .await
        .expect("deadline rescue should continue after cursor");
    assert_eq!(rescued.len(), 1);
    assert_eq!(rescued[0].id, second);

    let closures: i64 = sqlx::query_scalar(&format!(
        "SELECT count(*)::bigint FROM {schema}.lease_claim_closures"
    ))
    .fetch_one(&pool)
    .await
    .expect("count receipt closures");
    assert_eq!(
        closures, 1,
        "rescued open claim writes explicit closure; compact success does not"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_rescue_batch_keeps_a_partially_rescued_scan_active() {
    let (_db_guard, pool) = setup_pool(10).await;
    let schema = "awa_rescue_partial_window";
    let queue = "rescue_partial_window";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: schema.into(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            queue_stripe_count: 1,
            lease_claim_receipts: true,
            claim_slot_count: 2,
        },
    )
    .await;
    for id in 0..501 {
        enqueue_job(
            &pool,
            &store,
            &CompleteJob { id },
            InsertOpts {
                queue: queue.into(),
                ..Default::default()
            },
        )
        .await;
    }
    let claims = store
        .claim_runtime_batch(&pool, queue, 501, Duration::from_secs(30))
        .await
        .expect("claim a backlog larger than one rescue batch");
    assert_eq!(claims.len(), 501);
    for table in ["lease_claims", "lease_claim_batches"] {
        sqlx::query(&format!("UPDATE {schema}.{table} SET claimed_at = now() - interval '1 hour', deadline_at = now() - interval '1 minute'"))
            .execute(&pool).await.expect("expire attempts");
    }
    let batch = store
        .rescue_expired_deadlines_batch(&pool, &|_| false, &Default::default())
        .await
        .expect("first rescue batch");
    assert_eq!(batch.rescued.len(), 500);
    assert!(batch.saturated);
    let slot = claims[0].claim.claim_slot;
    assert!(!batch.idle_slots.contains(&slot));
    assert!(
        batch
            .scan_progress
            .iter()
            .filter(|scan| scan.slot == slot)
            .flat_map(|scan| &scan.cursors)
            .any(|cursor| cursor.saturated),
        "a partially rescued candidate window must not complete that slot's sweep"
    );
    let tail = store
        .rescue_expired_deadlines_batch(&pool, &|_| false, &Default::default())
        .await
        .expect("rescue the remaining attempt");
    assert_eq!(tail.rescued.len(), 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_rescue_batch_continues_past_closed_scan_windows() {
    for (deadline, fresh_history) in [(false, false), (true, false), (false, true)] {
        let (_db_guard, pool) = setup_pool(10).await;
        let suffix = if deadline {
            "deadline"
        } else if fresh_history {
            "fresh"
        } else {
            "heartbeat"
        };
        let schema = format!("awa_rescue_sparse_{suffix}");
        let queue = format!("rescue_sparse_{suffix}");
        let store = create_store_with_config(
            &pool,
            QueueStorageConfig {
                schema: schema.clone(),
                queue_slot_count: 4,
                lease_slot_count: 2,
                queue_stripe_count: 1,
                lease_claim_receipts: true,
                claim_slot_count: 2,
            },
        )
        .await;
        for id in 0..3 {
            enqueue_job(
                &pool,
                &store,
                &CompleteJob { id },
                InsertOpts {
                    queue: queue.clone(),
                    ..Default::default()
                },
            )
            .await;
        }
        let claims = store
            .claim_runtime_batch(&pool, &queue, 3, Duration::from_secs(30))
            .await
            .expect("claim sparse backlog");
        assert_eq!(claims.len(), 3);
        for claim in &claims {
            age_receipt_claim(
                &pool,
                &store,
                claim.job.id,
                claim.job.run_lease,
                Duration::from_secs(300),
            )
            .await;
        }
        if deadline {
            sqlx::query(&format!(
                "UPDATE {schema}.lease_claims SET deadline_at = now() - interval '1 second'"
            ))
            .execute(&pool)
            .await
            .expect("expire deadlines");
        }
        if fresh_history {
            for claim in &claims[..2] {
                sqlx::query(&format!("INSERT INTO {schema}.attempt_state (job_id, run_lease, heartbeat_at, updated_at) VALUES ($1, $2, now(), now())"))
                    .bind(claim.job.id).bind(claim.job.run_lease).execute(&pool).await.expect("fresh heartbeat history");
            }
        } else {
            store
                .complete_runtime_batch(&pool, &claims[..2])
                .await
                .expect("complete history");
        }
        let options = awa::model::RescueBatchOptions {
            cursor_scan_limit: Some(1),
            ..Default::default()
        };
        let batch = if deadline {
            store
                .rescue_expired_deadlines_batch(&pool, &|_| false, &options)
                .await
        } else {
            store
                .rescue_stale_heartbeats_batch(&pool, Duration::from_secs(90), &|_| false, &options)
                .await
        }
        .expect("walk first closed window");
        assert!(batch.rescued.is_empty());
        assert!(
            batch.saturated,
            "a full closed scan window must continue toward unseen abandoned claims ({suffix})"
        );
        assert!(
            !batch.idle_slots.contains(&claims[0].claim.claim_slot),
            "cursor progress is not an idle slot"
        );
        let mut rescued = Vec::new();
        for _ in 0..3 {
            let batch = if deadline {
                store
                    .rescue_expired_deadlines_batch(&pool, &|_| false, &options)
                    .await
            } else {
                store
                    .rescue_stale_heartbeats_batch(
                        &pool,
                        Duration::from_secs(90),
                        &|_| false,
                        &options,
                    )
                    .await
            }
            .expect("continue sparse scan");
            rescued.extend(batch.rescued);
        }
        assert_eq!(
            rescued.iter().map(|job| job.id).collect::<Vec<_>>(),
            vec![claims[2].job.id]
        );
    }
}

/// Rescue does not walk a sealed claim slot whose claims are all closed. Each
/// rotation leaves such a slot behind until prune reclaims it, and walking
/// their closed claims every batch made rescue reach a dead worker's claims
/// minutes late. A sealed slot that still holds an open claim, and the current
/// slot, are walked.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_rescue_skips_sealed_claim_slots_proven_closed() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_rescue_closed_slots";
    let schema = "awa_qs_runtime_rescue_closed_slots";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            queue_stripe_count: 1,
            lease_claim_receipts: true,
            claim_slot_count: 4,
        },
    )
    .await;
    for id in 0..5 {
        enqueue_job(
            &pool,
            &store,
            &CompleteJob { id },
            InsertOpts {
                queue: queue.to_string(),
                ..Default::default()
            },
        )
        .await;
    }
    let deadline = Duration::from_secs(30);
    let claim = |count| store.claim_runtime_batch(&pool, queue, count, deadline);

    // The oldest slot: every claim completed.
    let closed = claim(2).await.expect("claim into the oldest slot");
    let closed_slot = closed[0].claim.claim_slot;
    store
        .complete_runtime_batch(&pool, &closed)
        .await
        .expect("complete the oldest slot's claims");
    store
        .rotate_claims(&pool)
        .await
        .expect("seal the oldest slot");

    // The next slot: one claim completed, one left open by a dead worker.
    let partly = claim(2).await.expect("claim into the next slot");
    let partly_slot = partly[0].claim.claim_slot;
    store
        .complete_runtime_batch(&pool, &partly[..1])
        .await
        .expect("complete one claim");
    store
        .rotate_claims(&pool)
        .await
        .expect("seal the next slot");

    // The current slot: one claim left open by a dead worker.
    let current = claim(1).await.expect("claim into the current slot");
    let current_slot = current[0].claim.claim_slot;
    assert_eq!(
        [closed_slot, partly_slot, current_slot]
            .into_iter()
            .collect::<std::collections::BTreeSet<_>>()
            .len(),
        3,
        "three distinct claim slots"
    );
    for dead in [&partly[1], &current[0]] {
        age_receipt_claim(
            &pool,
            &store,
            dead.job.id,
            dead.job.run_lease,
            Duration::from_secs(300),
        )
        .await;
    }

    let batch = store
        .rescue_stale_heartbeats_batch(
            &pool,
            Duration::from_secs(90),
            &|_| false,
            &awa::model::RescueBatchOptions::default(),
        )
        .await
        .expect("rescue stale claims");
    let mut rescued: Vec<i64> = batch.rescued.iter().map(|job| job.id).collect();
    rescued.sort_unstable();
    let mut dead: Vec<i64> = vec![partly[1].job.id, current[0].job.id];
    dead.sort_unstable();
    assert_eq!(rescued, dead, "both dead claims are rescued in one batch");
    let walked: std::collections::BTreeSet<i32> = batch
        .scan_progress
        .iter()
        .map(|progress| progress.slot)
        .collect();
    assert_eq!(
        walked,
        [partly_slot, current_slot].into_iter().collect(),
        "the sealed slot whose claims all closed is not walked"
    );
}

/// A proof that a claim slot is closed holds only for the generation the ring
/// cursor gave the slot when it was proven. Rotation advances only the claim
/// ring's cursor, not `claim_ring_slots.generation`, so a proof keyed on that
/// column outlived the ring rotating into the slot and out again, and rescue
/// skipped a dead claim taken in the slot meanwhile.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_rescue_reproves_a_slot_the_ring_has_rotated_through() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_rescue_reproves_rotated_slot";
    let schema = "awa_qs_runtime_rescue_reproves_rotated_slot";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            queue_stripe_count: 1,
            lease_claim_receipts: true,
            claim_slot_count: 4,
        },
    )
    .await;
    let options = awa::model::RescueBatchOptions::default();
    let rescue = || {
        store.rescue_stale_heartbeats_batch(&pool, Duration::from_secs(90), &|_| false, &options)
    };

    // Every slot but the current one is empty, so rescue proves each closed.
    let first = rescue().await.expect("rescue an empty ring");
    assert!(first.rescued.is_empty());

    // The ring rotates into the next slot, a worker claims a job there and
    // dies, and the ring rotates on, sealing the slot with an open claim.
    let rotated = store
        .rotate_claims(&pool)
        .await
        .expect("rotate into slot 1");
    assert!(
        matches!(rotated, RotateOutcome::Rotated { slot: 1, .. }),
        "{rotated:?}"
    );
    let job_id = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 0 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;
    let claimed = store
        .claim_runtime_batch(&pool, queue, 1, Duration::from_secs(30))
        .await
        .expect("claim into slot 1");
    assert_eq!(claimed[0].claim.claim_slot, 1);
    let rotated = store
        .rotate_claims(&pool)
        .await
        .expect("rotate past slot 1");
    assert!(
        matches!(rotated, RotateOutcome::Rotated { slot: 2, .. }),
        "{rotated:?}"
    );
    age_receipt_claim(
        &pool,
        &store,
        claimed[0].job.id,
        claimed[0].job.run_lease,
        Duration::from_secs(300),
    )
    .await;

    let batch = rescue().await.expect("rescue the dead claim");
    assert_eq!(
        batch.rescued.iter().map(|job| job.id).collect::<Vec<_>>(),
        vec![job_id],
        "the dead claim in the slot the ring rotated through is rescued"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_receipt_rescue_cursor_sweeps_past_fresh_claims_and_wraps() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_receipt_rescue_cursor";
    let schema = "awa_qs_runtime_receipt_rescue_cursor";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            queue_stripe_count: 1,
            lease_claim_receipts: true,
            claim_slot_count: 2,
        },
    )
    .await;

    let job_a = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 11 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;
    let job_b = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 12 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;
    let job_c = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 13 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;

    let claimed = store
        .claim_runtime_batch(&pool, queue, 3, Duration::ZERO)
        .await
        .expect("claim three receipt-backed jobs");
    assert_eq!(claimed.len(), 3);
    assert!(
        claimed.iter().all(|entry| entry.claim.lease_claim_receipt),
        "all claims should stay on the receipt plane"
    );

    let claim_a = claimed
        .iter()
        .find(|entry| entry.job.id == job_a)
        .expect("claim for job A")
        .clone();
    let claim_b = claimed
        .iter()
        .find(|entry| entry.job.id == job_b)
        .expect("claim for job B");
    let claim_c = claimed
        .iter()
        .find(|entry| entry.job.id == job_c)
        .expect("claim for job C")
        .clone();
    let claim_b = claim_b.clone();

    age_receipt_claim(
        &pool,
        &store,
        job_a,
        claim_a.job.run_lease,
        Duration::from_secs(300),
    )
    .await;
    age_receipt_claim(
        &pool,
        &store,
        job_b,
        claim_b.job.run_lease,
        Duration::from_secs(200),
    )
    .await;
    age_receipt_claim(
        &pool,
        &store,
        job_c,
        claim_c.job.run_lease,
        Duration::from_secs(100),
    )
    .await;

    sqlx::query(&format!(
        r#"
        INSERT INTO {schema}.attempt_state (job_id, run_lease, heartbeat_at, updated_at)
        VALUES ($1, $2, clock_timestamp(), clock_timestamp())
        "#
    ))
    .bind(job_b)
    .bind(claim_b.job.run_lease)
    .execute(&pool)
    .await
    .expect("seed fresh heartbeat blocker");

    let completed = store
        .complete_runtime_batch(&pool, std::slice::from_ref(&claim_a))
        .await
        .expect("complete first claim");
    assert_eq!(completed, vec![(job_a, claim_a.job.run_lease)]);

    let rescued = store
        .rescue_stale_heartbeats(&pool, Duration::from_secs(90))
        .await
        .expect("receipt rescue should rescue stale claims");
    assert_eq!(
        rescued.iter().map(|job| job.id).collect::<Vec<_>>(),
        vec![job_c],
        "fresh heartbeat on job B must not prevent rescuing stale job C"
    );

    let cursor: (DateTime<Utc>, i64, i64) = sqlx::query_as(&format!(
        r#"
        SELECT rescue_cursor_claimed_at, rescue_cursor_job_id, rescue_cursor_run_lease
        FROM {schema}.claim_ring_slots
        WHERE slot = $1
        "#
    ))
    .bind(claim_a.claim.claim_slot)
    .fetch_one(&pool)
    .await
    .expect("read rescue cursor after first rescue");
    assert_eq!(
        (cursor.1, cursor.2),
        (job_c, claim_c.job.run_lease),
        "fresh job B must not pin the sweep cursor ahead of stale job C"
    );

    sqlx::query(&format!(
        r#"
        UPDATE {schema}.attempt_state
        SET heartbeat_at = clock_timestamp() - interval '300 seconds',
            updated_at = clock_timestamp()
        WHERE job_id = $1 AND run_lease = $2
        "#
    ))
    .bind(job_b)
    .bind(claim_b.job.run_lease)
    .execute(&pool)
    .await
    .expect("make heartbeat blocker stale");

    let rescued = store
        .rescue_stale_heartbeats(&pool, Duration::from_secs(90))
        .await
        .expect("receipt rescue should resume after blocker turns stale");
    assert_eq!(
        rescued.iter().map(|job| job.id).collect::<Vec<_>>(),
        vec![job_b],
        "second rescue should wrap and close the formerly fresh claim"
    );

    let cursor: (DateTime<Utc>, i64, i64) = sqlx::query_as(&format!(
        r#"
        SELECT rescue_cursor_claimed_at, rescue_cursor_job_id, rescue_cursor_run_lease
        FROM {schema}.claim_ring_slots
        WHERE slot = $1
        "#
    ))
    .bind(claim_a.claim.claim_slot)
    .fetch_one(&pool)
    .await
    .expect("read rescue cursor after second rescue");
    assert_eq!(
        (cursor.1, cursor.2),
        (job_c, claim_c.job.run_lease),
        "cursor should advance through the rescued blocker and already-closed tail"
    );
    assert_eq!(open_receipt_claim_count(&pool, &store).await, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_flush_progress_waits_for_a_locked_receipt_attempt() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_flush_progress_locked";
    let schema = "awa_qs_flush_progress_locked";
    let store = Arc::new(
        create_store_with_config(
            &pool,
            QueueStorageConfig {
                schema: schema.to_string(),
                queue_slot_count: 4,
                lease_slot_count: 2,
                queue_stripe_count: 1,
                lease_claim_receipts: true,
                claim_slot_count: 2,
            },
        )
        .await,
    );

    let job_id = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 78 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;
    let claim = store
        .claim_runtime_batch(&pool, queue, 1, Duration::ZERO)
        .await
        .expect("claim receipt-backed job")
        .into_iter()
        .next()
        .expect("claimed job");
    assert!(claim.claim.lease_claim_receipt);
    let run_lease = claim.job.run_lease;

    let mut attempt_lock = pool.begin().await.expect("begin attempt lock tx");
    sqlx::query(
        r#"
        SELECT pg_catalog.pg_advisory_xact_lock(
            pg_catalog.hashtextextended(
                format('awa.receipt.complete:%s:%s', $1::bigint, $2::bigint),
                0
            )
        )
        "#,
    )
    .bind(job_id)
    .bind(run_lease)
    .execute(attempt_lock.as_mut())
    .await
    .expect("hold the attempt lock");

    let flush = {
        let store = store.clone();
        let pool = pool.clone();
        tokio::spawn(async move {
            store
                .flush_progress(&pool, job_id, run_lease, serde_json::json!({"step": 3}))
                .await
        })
    };
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(
        !flush.is_finished(),
        "an explicit flush must wait for the attempt lock rather than skip the attempt"
    );
    attempt_lock
        .commit()
        .await
        .expect("release the attempt lock");
    flush
        .await
        .expect("flush task")
        .expect("flush progress after the lock is released");

    let progress: Option<serde_json::Value> = sqlx::query_scalar(&format!(
        "SELECT progress FROM {schema}.attempt_state WHERE job_id = $1 AND run_lease = $2"
    ))
    .bind(job_id)
    .bind(run_lease)
    .fetch_optional(&pool)
    .await
    .expect("read attempt state");
    assert_eq!(progress, Some(serde_json::json!({"step": 3})));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_receipt_rescue_skips_attempt_locked_for_completion() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_receipt_rescue_advisory";
    let schema = "awa_qs_receipt_rescue_advisory";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            queue_stripe_count: 1,
            lease_claim_receipts: true,
            claim_slot_count: 2,
        },
    )
    .await;

    let job_id = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 77 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;
    let claimed = store
        .claim_runtime_batch(&pool, queue, 1, Duration::ZERO)
        .await
        .expect("claim receipt-backed job");
    assert_eq!(claimed.len(), 1);
    let claim = claimed.into_iter().next().expect("claimed job");
    assert!(claim.claim.lease_claim_receipt);
    assert!(
        claim.claim.receipt_id.is_some(),
        "receipt rescue interlock depends on exact receipt identity being available"
    );

    age_receipt_claim(
        &pool,
        &store,
        job_id,
        claim.job.run_lease,
        Duration::from_secs(300),
    )
    .await;

    let mut completion_lock = pool.begin().await.expect("begin completion lock tx");
    sqlx::query(
        r#"
        SELECT pg_catalog.pg_advisory_xact_lock(
            pg_catalog.hashtextextended(
                format('awa.receipt.complete:%s:%s', $1::bigint, $2::bigint),
                0
            )
        )
        "#,
    )
    .bind(job_id)
    .bind(claim.job.run_lease)
    .execute(completion_lock.as_mut())
    .await
    .expect("hold receipt completion advisory lock");

    let rescued_while_locked = store
        .rescue_stale_heartbeats(&pool, Duration::from_secs(90))
        .await
        .expect("receipt rescue while completion lock is held");
    assert!(
        rescued_while_locked.is_empty(),
        "receipt rescue must skip attempts currently held by worker completion"
    );
    assert_eq!(
        open_receipt_claim_count(&pool, &store).await,
        1,
        "skipped receipt claim must stay open for a later rescue or completion"
    );

    completion_lock
        .rollback()
        .await
        .expect("release completion advisory lock");

    let rescued_after_release = store
        .rescue_stale_heartbeats(&pool, Duration::from_secs(90))
        .await
        .expect("receipt rescue after completion lock release");
    assert_eq!(
        rescued_after_release
            .iter()
            .map(|job| job.id)
            .collect::<Vec<_>>(),
        vec![job_id],
        "receipt rescue should close the stale claim once the completion lock is free"
    );
    assert_eq!(open_receipt_claim_count(&pool, &store).await, 0);
}

/// Holds the claim slot's cursor row so the rescue waits after taking its
/// snapshot while the attempt completes and commits. Once released, rescue
/// must see that completion instead of reopening the attempt from its
/// pre-completion snapshot.
async fn assert_receipt_rescue_sees_completion_committed_mid_statement(
    schema: &str,
    deadline_rescue: bool,
) {
    let (_db_guard, pool) = setup_pool(6).await;
    let queue = "qs_rescue_snapshot_race";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            queue_stripe_count: 1,
            lease_claim_receipts: true,
            claim_slot_count: 2,
        },
    )
    .await;
    store
        .enqueue_batch(&pool, queue, 1, 1)
        .await
        .expect("enqueue one job");
    let deadline = if deadline_rescue {
        Duration::from_secs(300)
    } else {
        Duration::ZERO
    };
    let claimed = store
        .claim_runtime_batch(&pool, queue, 1, deadline)
        .await
        .expect("claim receipt-backed job");
    assert_eq!(claimed.len(), 1);
    let job = &claimed[0];
    assert!(job.claim.lease_claim_receipt);
    let job_id = job.job.id;
    let run_lease = job.job.run_lease;
    let receipt_id = job.claim.receipt_id.expect("receipt identity");

    // Deadline claims are row-local in `lease_claims`; zero-deadline claims
    // are compact batches.
    if deadline_rescue {
        assert!(job.claim.claim_batch_id.is_none());
        sqlx::query(&format!(
            "UPDATE {schema}.lease_claims \
             SET deadline_at = clock_timestamp() - interval '1 second' \
             WHERE job_id = $1 AND run_lease = $2"
        ))
        .bind(job_id)
        .bind(run_lease)
        .execute(&pool)
        .await
        .expect("expire the claim deadline");
    } else {
        assert!(job.claim.claim_batch_id.is_some());
        age_receipt_claim(&pool, &store, job_id, run_lease, Duration::from_secs(600)).await;
    }

    let mut blocker = pool.begin().await.expect("begin cursor row holder");
    sqlx::query(&format!(
        "SELECT slot FROM {schema}.claim_ring_slots WHERE slot = $1 FOR NO KEY UPDATE"
    ))
    .bind(job.claim.claim_slot)
    .execute(blocker.as_mut())
    .await
    .expect("lock cursor row");

    let cursor_column = if deadline_rescue {
        "deadline_cursor_job_id"
    } else {
        "rescue_cursor_claimed_at"
    };
    let rescue = async {
        if deadline_rescue {
            store.rescue_expired_deadlines(&pool).await
        } else {
            store
                .rescue_stale_heartbeats(&pool, Duration::from_secs(90))
                .await
        }
    };
    let complete_while_rescue_waits = async {
        let wait_started = Instant::now();
        loop {
            let waiting: bool = sqlx::query_scalar(
                "SELECT EXISTS (
                     SELECT 1 FROM pg_stat_activity
                     WHERE datname = current_database()
                       AND pid <> pg_backend_pid()
                       AND wait_event_type = 'Lock'
                       AND query LIKE '%' || $1 || '%'
                 )",
            )
            .bind(cursor_column)
            .fetch_one(&pool)
            .await
            .expect("poll for the waiting rescue");
            if waiting {
                break;
            }
            assert!(
                wait_started.elapsed() < Duration::from_secs(10),
                "rescue never waited on the claim slot cursor row"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        let completed = store
            .complete_runtime_batch(&pool, std::slice::from_ref(job))
            .await
            .expect("complete while rescue waits");
        blocker.rollback().await.expect("release cursor row");
        completed
    };
    let (rescued, completed) = tokio::join!(rescue, complete_while_rescue_waits);
    assert_eq!(completed.len(), 1, "completion commits while rescue waits");
    let rescued = rescued.expect("rescue after completion");
    assert!(
        rescued.iter().all(|rescued_job| rescued_job.id != job_id),
        "rescue must not reopen an attempt that completed after its snapshot"
    );

    let closures: i64 = sqlx::query_scalar(&format!(
        "SELECT (SELECT count(*) FROM {schema}.lease_claim_closures \
                 WHERE job_id = $1 AND run_lease = $2) \
              + (SELECT count(*) FROM {schema}.lease_claim_closure_batches \
                 WHERE receipt_ranges @> $3::bigint)"
    ))
    .bind(job_id)
    .bind(run_lease)
    .bind(receipt_id)
    .fetch_one(&pool)
    .await
    .expect("count closures");
    assert_eq!(closures, 1, "one durable closure per receipt");
    let deferred: i64 = sqlx::query_scalar(&format!(
        "SELECT count(*) FROM {schema}.deferred_jobs WHERE job_id = $1"
    ))
    .bind(job_id)
    .fetch_one(&pool)
    .await
    .expect("count deferred rows");
    assert_eq!(deferred, 0, "a completed attempt is not queued for retry");
    pool.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_stale_receipt_rescue_sees_completion_committed_mid_statement() {
    assert_receipt_rescue_sees_completion_committed_mid_statement(
        "awa_qs_stale_rescue_snapshot",
        false,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_deadline_receipt_rescue_sees_completion_committed_mid_statement() {
    assert_receipt_rescue_sees_completion_committed_mid_statement(
        "awa_qs_deadline_rescue_snapshot",
        true,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_receipt_claims_materialize_on_heartbeat() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_lease_claim_materialize_heartbeat";
    let schema = "awa_qs_runtime_lease_claim_materialize_heartbeat";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            queue_stripe_count: 1,
            lease_claim_receipts: true,
            claim_slot_count: 2,
        },
    )
    .await;
    let gate = BlockingCompleteWorkerGate::new();
    let client = Client::builder(pool.clone())
        .queue(
            queue,
            QueueConfig {
                max_workers: 4,
                poll_interval: Duration::from_millis(25),
                deadline_duration: Duration::ZERO,
                ..QueueConfig::default()
            },
        )
        .queue_storage(
            QueueStorageConfig {
                schema: schema.to_string(),
                queue_slot_count: 4,
                lease_slot_count: 2,
                queue_stripe_count: 1,
                lease_claim_receipts: true,
                claim_slot_count: 2,
            },
            Duration::from_secs(60),
            Duration::from_millis(50),
        )
        .register_worker(gate.worker())
        .claim_rotate_interval(Duration::from_secs(60))
        .promote_interval(Duration::from_millis(25))
        .leader_election_interval(Duration::from_millis(100))
        .leader_check_interval(Duration::from_millis(50))
        .heartbeat_interval(Duration::from_millis(50))
        .heartbeat_rescue_interval(Duration::from_millis(250))
        .deadline_rescue_interval(Duration::from_millis(250))
        .callback_rescue_interval(Duration::from_millis(25))
        .build()
        .expect("Failed to build heartbeat materialization client");

    let job_id = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 4 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;
    assert_eq!(
        ready_segment_count(&pool, &store).await,
        1,
        "enqueue should append a compact ready segment for claim routing"
    );

    client
        .start()
        .await
        .expect("Failed to start heartbeat materialization client");

    let running = wait_for_job_state(
        &store,
        &pool,
        job_id,
        &[JobState::Running],
        Duration::from_secs(5),
    )
    .await;
    assert_eq!(running.state, JobState::Running);
    assert_eq!(lease_count(&pool, &store).await, 0);
    assert_eq!(lease_claim_count(&pool, &store).await, 0);
    assert_eq!(lease_claim_batch_count(&pool, &store).await, 1);
    assert_eq!(open_receipt_claim_count(&pool, &store).await, 1);

    let materialization_deadline = Instant::now() + Duration::from_secs(2);
    loop {
        if attempt_state_count(&pool, &store).await == 1 {
            break;
        }
        if Instant::now() > materialization_deadline {
            panic!("timed out waiting for heartbeat to materialize receipt-backed attempt state");
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let running = store
        .load_job(&pool, job_id)
        .await
        .expect("Failed to load receipt-backed running job after heartbeat")
        .expect("Expected receipt-backed running job after heartbeat");
    assert_eq!(running.state, JobState::Running);
    assert!(running.heartbeat_at.is_some());
    assert_eq!(lease_claim_count(&pool, &store).await, 0);
    assert_eq!(lease_claim_batch_count(&pool, &store).await, 1);
    assert_eq!(open_receipt_claim_count(&pool, &store).await, 1);
    assert_eq!(lease_claim_closure_count(&pool, &store).await, 0);
    assert_eq!(lease_count(&pool, &store).await, 0);

    gate.wait_until_entered(Duration::from_secs(5)).await;
    gate.release();

    let completed = wait_for_job_state(
        &store,
        &pool,
        job_id,
        &[JobState::Completed],
        Duration::from_secs(10),
    )
    .await;
    assert_eq!(completed.state, JobState::Completed);
    client.shutdown(Duration::from_secs(5)).await;

    assert_eq!(lease_count(&pool, &store).await, 0);
    assert_eq!(open_receipt_claim_count(&pool, &store).await, 0);
    assert_eq!(attempt_state_count(&pool, &store).await, 0);
    assert_eq!(
        lease_claim_closure_count(&pool, &store).await,
        0,
        "compact success should not write per-job completed closure rows"
    );
    assert_eq!(
        receipt_completion_batch_count(&pool, &store, queue).await,
        1,
        "attempt-state-only compact success should keep terminal history in receipt_completion_batches"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_queue_counts_do_not_double_count_materialized_receipt_claims() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_receipt_materialized_counts";
    let schema = "awa_qs_receipt_materialized_counts";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            queue_stripe_count: 1,
            lease_claim_receipts: true,
            claim_slot_count: 2,
        },
    )
    .await;

    store
        .enqueue_batch(&pool, queue, 1, 1)
        .await
        .expect("enqueue receipt-count job");
    let claimed = store
        .claim_runtime_batch(&pool, queue, 1, Duration::ZERO)
        .await
        .expect("claim receipt-count job");
    assert_eq!(claimed.len(), 1);
    assert_eq!(lease_count(&pool, &store).await, 0);
    assert_eq!(open_receipt_claim_count(&pool, &store).await, 1);

    let receipt_only_counts = store
        .queue_counts(&pool, queue)
        .await
        .expect("queue_counts with receipt-only claim");
    assert_eq!(receipt_only_counts.running, 1);

    let callback_id = store
        .register_callback(
            &pool,
            claimed[0].job.id,
            claimed[0].job.run_lease,
            Duration::from_secs(30),
        )
        .await
        .expect("register callback and materialize receipt claim");
    assert_eq!(lease_count(&pool, &store).await, 1);
    assert_eq!(lease_claim_count(&pool, &store).await, 0);
    assert_eq!(lease_claim_batch_count(&pool, &store).await, 1);
    assert_eq!(
        lease_claim_closure_count(&pool, &store).await,
        0,
        "materializing a receipt-backed attempt must not close the receipt"
    );
    assert_eq!(open_receipt_claim_count(&pool, &store).await, 0);

    let materialized_counts = store
        .queue_counts(&pool, queue)
        .await
        .expect("queue_counts with materialized receipt claim");
    assert_eq!(
        materialized_counts.running, 1,
        "materialized receipt-backed attempts have both a lease row and an \
         open receipt row, but queue_counts must count the attempt once"
    );

    let completed = store
        .complete_external(
            &pool,
            callback_id,
            Some(serde_json::json!({"ok": true})),
            Some(claimed[0].job.run_lease),
            false,
        )
        .await
        .expect("complete materialized receipt callback");
    assert_eq!(completed.state, JobState::Completed);
    assert_eq!(lease_count(&pool, &store).await, 0);
    assert_eq!(open_receipt_claim_count(&pool, &store).await, 0);
    assert_eq!(
        lease_claim_closure_count(&pool, &store).await,
        0,
        "the materialized attempt's claim is compact (batch-sourced), so completion closes it through the batch ledger, not an explicit closure"
    );
    assert_eq!(
        lease_claim_closure_batch_count(&pool, &store).await,
        1,
        "successful materialized receipt completion must close the compact claim via the batch ledger"
    );
    assert_eq!(completed_terminal_count(&pool, &store, queue).await, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_completes_materialized_receipt_after_lease_ring_rotation() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_receipt_materialized_rotated";
    let schema = "awa_qs_receipt_materialized_rotated";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            queue_stripe_count: 1,
            lease_claim_receipts: true,
            claim_slot_count: 2,
        },
    )
    .await;

    store
        .enqueue_batch(&pool, queue, 1, 1)
        .await
        .expect("enqueue receipt-materialized job");
    let claimed = store
        .claim_runtime_batch(&pool, queue, 1, Duration::ZERO)
        .await
        .expect("claim receipt-materialized job");
    assert_eq!(claimed.len(), 1);
    assert!(claimed[0].claim.lease_claim_receipt);
    assert_eq!(lease_count(&pool, &store).await, 0);

    let claim_lease_slot = claimed[0].claim.lease_slot;
    match store.rotate_leases(&pool).await.expect("rotate lease ring") {
        RotateOutcome::Rotated { slot, .. } => assert_ne!(
            slot, claim_lease_slot,
            "test must materialize into a different lease slot than the original claim carried"
        ),
        other => panic!("expected lease ring rotation before materialization, got {other:?}"),
    }

    let callback_id = store
        .register_callback(
            &pool,
            claimed[0].job.id,
            claimed[0].job.run_lease,
            Duration::from_secs(30),
        )
        .await
        .expect("register callback and materialize receipt claim");
    let materialized_lease_slot: i32 = sqlx::query_scalar(&format!(
        "SELECT lease_slot FROM {schema}.leases WHERE job_id = $1 AND run_lease = $2"
    ))
    .bind(claimed[0].job.id)
    .bind(claimed[0].job.run_lease)
    .fetch_one(&pool)
    .await
    .expect("read materialized lease slot");
    assert_ne!(
        materialized_lease_slot, claim_lease_slot,
        "regression setup must prove the materialized lease slot differs"
    );

    let resumed = store
        .complete_external(
            &pool,
            callback_id,
            Some(serde_json::json!({"answer": 42})),
            Some(claimed[0].job.run_lease),
            true,
        )
        .await
        .expect("resume materialized callback");
    assert_eq!(resumed.state, JobState::Running);

    let updated = store
        .complete_runtime_batch(&pool, &claimed)
        .await
        .expect("complete original receipt claim after materialization");
    assert_eq!(
        updated,
        vec![(claimed[0].job.id, claimed[0].job.run_lease)],
        "completion must find the materialized lease by stable attempt identity"
    );
    assert_eq!(lease_count(&pool, &store).await, 0);
    assert_eq!(open_receipt_claim_count(&pool, &store).await, 0);
    assert_eq!(
        lease_claim_closure_count(&pool, &store).await,
        0,
        "the materialized attempt's claim is compact (batch-sourced), so completion closes it through the batch ledger, not an explicit closure"
    );
    assert_eq!(
        lease_claim_closure_batch_count(&pool, &store).await,
        1,
        "materialized receipt completion should close through the compact batch ledger"
    );
    assert_eq!(completed_terminal_count(&pool, &store, queue).await, 1);

    let loaded = store
        .load_job(&pool, claimed[0].job.id)
        .await
        .expect("load completed materialized receipt")
        .expect("completed materialized receipt row");
    assert_eq!(loaded.state, JobState::Completed);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_receipt_claims_retry_successfully() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_lease_claim_retry";
    let schema = "awa_qs_runtime_lease_claim_retry";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            queue_stripe_count: 1,
            lease_claim_receipts: true,
            claim_slot_count: 2,
        },
    )
    .await;
    let client = queue_storage_client(
        &pool,
        queue,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            queue_stripe_count: 1,
            lease_claim_receipts: true,
            claim_slot_count: 2,
        },
        RetryOnceWorker,
    );

    let job_id = enqueue_job(
        &pool,
        &store,
        &RetryJob { id: 7 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;

    client
        .start()
        .await
        .expect("Failed to start receipt retry client");

    let completed = wait_for_job_state(
        &store,
        &pool,
        job_id,
        &[JobState::Completed],
        Duration::from_secs(10),
    )
    .await;
    assert_eq!(completed.state, JobState::Completed);
    assert_eq!(completed.attempt, 2);
    assert_eq!(lease_count(&pool, &store).await, 0);
    assert_eq!(attempt_state_count(&pool, &store).await, 0);
    assert_eq!(open_receipt_claim_count(&pool, &store).await, 0);
    assert_eq!(lease_claim_count(&pool, &store).await, 0);
    assert_eq!(lease_claim_batch_count(&pool, &store).await, 2);
    assert_eq!(
        lease_claim_closure_count(&pool, &store).await,
        0,
        "both compact attempts are batch-sourced, so neither writes an explicit closure row"
    );
    assert_eq!(
        lease_claim_closure_batch_count(&pool, &store).await,
        2,
        "the retryable failure and the final compact success each close their compact claim through the batch ledger"
    );

    client.shutdown(Duration::from_secs(5)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_receipt_claims_fail_retryable_without_materializing_leases() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_lease_claim_fail_retryable";
    let schema = "awa_qs_runtime_lease_claim_fail_retryable";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            queue_stripe_count: 1,
            lease_claim_receipts: true,
            claim_slot_count: 2,
        },
    )
    .await;

    let job_id = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 71 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;

    let claimed = store
        .claim_runtime_batch(&pool, queue, 1, Duration::ZERO)
        .await
        .expect("Failed to claim receipt-backed job");
    let claimed = claimed.into_iter().next().expect("missing claimed job");

    let retried = store
        .fail_retryable(
            &pool,
            job_id,
            claimed.job.run_lease,
            "synthetic error",
            None,
        )
        .await
        .expect("Failed to fail retryable receipt-backed job")
        .expect("Expected receipt-backed job to move to retryable");
    assert_eq!(retried.state, JobState::Retryable);
    assert_eq!(retried.attempt, 1);
    assert_eq!(lease_count(&pool, &store).await, 0);
    assert_eq!(attempt_state_count(&pool, &store).await, 0);
    assert_eq!(open_receipt_claim_count(&pool, &store).await, 0);
    assert_eq!(
        lease_claim_closure_count(&pool, &store).await,
        0,
        "a compact (batch-sourced) claim has no lease_claims row, so a retryable failure closes it through lease_claim_closure_batches, not an explicit closure"
    );
    assert_eq!(
        lease_claim_closure_batch_count(&pool, &store).await,
        1,
        "retryable receipt failure closes the compact claim via the batch ledger"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_attempt_state_only_receipts_rescue_after_stale_heartbeat() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_lease_claim_attempt_rescue";
    let schema = "awa_qs_runtime_lease_claim_attempt_rescue";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            queue_stripe_count: 1,
            lease_claim_receipts: true,
            claim_slot_count: 2,
        },
    )
    .await;

    let job_id = enqueue_job(
        &pool,
        &store,
        &HeartbeatRescueJob { id: 6 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;

    let client = Client::builder(pool.clone())
        .queue(
            queue,
            QueueConfig {
                max_workers: 4,
                poll_interval: Duration::from_millis(25),
                deadline_duration: Duration::ZERO,
                ..QueueConfig::default()
            },
        )
        .queue_storage(
            QueueStorageConfig {
                schema: schema.to_string(),
                queue_slot_count: 4,
                lease_slot_count: 2,
                queue_stripe_count: 1,
                lease_claim_receipts: true,
                claim_slot_count: 2,
            },
            Duration::from_millis(1_000),
            Duration::from_millis(50),
        )
        .claim_rotate_interval(Duration::from_secs(60))
        .register_worker(ProgressRescueWorker)
        .heartbeat_interval(Duration::from_secs(60))
        .promote_interval(Duration::from_millis(25))
        .leader_election_interval(Duration::from_millis(100))
        .leader_check_interval(Duration::from_millis(50))
        .heartbeat_rescue_interval(Duration::from_millis(100))
        .heartbeat_staleness(Duration::from_secs(2))
        .deadline_rescue_interval(Duration::from_secs(10))
        .callback_rescue_interval(Duration::from_secs(10))
        .build()
        .expect("Failed to build attempt-state receipt rescue client");

    client
        .start()
        .await
        .expect("Failed to start attempt-state receipt rescue client");

    let running = wait_for_job_state(
        &store,
        &pool,
        job_id,
        &[JobState::Running],
        Duration::from_secs(5),
    )
    .await;
    assert_eq!(running.state, JobState::Running);

    let materialization_deadline = Instant::now() + Duration::from_secs(2);
    loop {
        if attempt_state_count(&pool, &store).await == 1 {
            break;
        }
        if Instant::now() > materialization_deadline {
            panic!("timed out waiting for receipt-backed progress flush to create attempt_state");
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    assert_eq!(lease_count(&pool, &store).await, 0);
    assert_eq!(open_receipt_claim_count(&pool, &store).await, 1);
    let running = store
        .load_job(&pool, job_id)
        .await
        .expect("Failed to load running attempt-state receipt job")
        .expect("Expected running attempt-state receipt job");
    assert_eq!(running.state, JobState::Running);
    assert!(running.heartbeat_at.is_some());

    age_attempt_heartbeat(
        &pool,
        &store,
        job_id,
        running.run_lease,
        Duration::from_secs(120),
    )
    .await;

    let completed = wait_for_job_state(
        &store,
        &pool,
        job_id,
        &[JobState::Completed],
        Duration::from_secs(30),
    )
    .await;
    assert_eq!(completed.state, JobState::Completed);
    assert_eq!(completed.attempt, 2);
    assert_eq!(attempt_state_count(&pool, &store).await, 0);
    assert_eq!(lease_count(&pool, &store).await, 0);
    assert_eq!(lease_claim_count(&pool, &store).await, 0);
    assert_eq!(lease_claim_batch_count(&pool, &store).await, 2);
    assert_eq!(open_receipt_claim_count(&pool, &store).await, 0);
    assert_eq!(
        lease_claim_closure_count(&pool, &store).await,
        0,
        "both attempts are compact (batch-sourced), so neither the rescue nor the retry success writes an explicit closure row"
    );
    assert_eq!(
        lease_claim_closure_batch_count(&pool, &store).await,
        2,
        "rescue of the stale compact attempt and the retry success each close their compact claim through the batch ledger"
    );

    client.shutdown(Duration::from_secs(5)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_claim_gap_does_not_skip_uncommitted_enqueue_sequence() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_sequence_gap_uncommitted_enqueue";
    let schema = "awa_qs_sequence_gap_uncommitted_enqueue";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            queue_stripe_count: 1,
            lease_claim_receipts: true,
            claim_slot_count: 2,
        },
    )
    .await;

    let _job_id = enqueue_job(
        &pool,
        &store,
        &HeartbeatRescueJob { id: 7 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;

    let claimed = store
        .claim_runtime_batch(&pool, queue, 1, Duration::ZERO)
        .await
        .expect("initial claim should succeed");
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].claim.lane_seq, 1);

    let claim_cursor = || async {
        sqlx::query_scalar::<_, i64>(&format!(
            "SELECT {schema}.sequence_next_value(seq_name)
             FROM {schema}.queue_claim_heads
             WHERE queue = $1 AND priority = $2 AND enqueue_shard = $3"
        ))
        .bind(queue)
        .bind(2_i16)
        .bind(0_i16)
        .fetch_one(&pool)
        .await
        .expect("claim cursor")
    };
    assert_eq!(claim_cursor().await, 2);

    let mut tx = pool.begin().await.expect("begin enqueue reservation");
    let reserved: i64 = sqlx::query_scalar(&format!(
        "SELECT {schema}.reserve_enqueue_seq($1, $2, $3, $4)"
    ))
    .bind(queue)
    .bind(2_i16)
    .bind(0_i16)
    .bind(1_i64)
    .fetch_one(tx.as_mut())
    .await
    .expect("reserve enqueue sequence");
    assert_eq!(reserved, 2);

    let missed = store
        .claim_runtime_batch(&pool, queue, 1, Duration::ZERO)
        .await
        .expect("claim against uncommitted enqueue reservation should not fail");
    assert!(
        missed.is_empty(),
        "uncommitted enqueue reservation must not be claimable"
    );
    assert_eq!(
        claim_cursor().await,
        2,
        "claim cursor must not advance to an enqueue sequence reservation whose ready row is not committed"
    );

    tx.rollback().await.expect("rollback reservation holder");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_enqueue_reservation_orders_ready_visibility() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_enqueue_reservation_orders_visibility";
    let schema = "awa_qs_enqueue_reservation_orders_visibility";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            queue_stripe_count: 1,
            lease_claim_receipts: true,
            claim_slot_count: 2,
        },
    )
    .await;

    let _job_id = enqueue_job(
        &pool,
        &store,
        &HeartbeatRescueJob { id: 70 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;

    let claimed = store
        .claim_runtime_batch(&pool, queue, 1, Duration::ZERO)
        .await
        .expect("initial claim should succeed");
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].claim.lane_seq, 1);

    let claim_cursor = || async {
        sqlx::query_scalar::<_, i64>(&format!(
            "SELECT {schema}.sequence_next_value(seq_name)
             FROM {schema}.queue_claim_heads
             WHERE queue = $1 AND priority = $2 AND enqueue_shard = $3"
        ))
        .bind(queue)
        .bind(2_i16)
        .bind(0_i16)
        .fetch_one(&pool)
        .await
        .expect("claim cursor")
    };
    assert_eq!(claim_cursor().await, 2);

    let mut reservation_tx = pool.begin().await.expect("begin enqueue reservation");
    let reserved: i64 = sqlx::query_scalar(&format!(
        "SELECT {schema}.reserve_enqueue_seq($1, $2, $3, $4)"
    ))
    .bind(queue)
    .bind(2_i16)
    .bind(0_i16)
    .bind(1_i64)
    .fetch_one(reservation_tx.as_mut())
    .await
    .expect("reserve enqueue sequence");
    assert_eq!(reserved, 2);

    let later_started = Arc::new(Notify::new());
    let later_started_task = Arc::clone(&later_started);
    let later_pool = pool.clone();
    let later_schema = schema.to_string();
    let later_queue = queue.to_string();
    let later = tokio::spawn(async move {
        let mut tx = later_pool.begin().await.expect("begin later enqueue");
        later_started_task.notify_one();
        let lane_seq: i64 = sqlx::query_scalar(&format!(
            "SELECT {later_schema}.reserve_enqueue_seq($1, $2, $3, $4)"
        ))
        .bind(&later_queue)
        .bind(2_i16)
        .bind(0_i16)
        .bind(1_i64)
        .fetch_one(tx.as_mut())
        .await
        .expect("reserve later enqueue sequence");

        let job_id: i64 = sqlx::query_scalar(&format!(
            "SELECT nextval('{later_schema}.job_id_seq'::regclass)::bigint"
        ))
        .fetch_one(tx.as_mut())
        .await
        .expect("allocate later job id");
        let (ready_slot, ready_generation): (i32, i64) = sqlx::query_as(&format!(
            "SELECT current_slot, generation
             FROM {later_schema}.queue_ring_state
             WHERE singleton = TRUE"
        ))
        .fetch_one(tx.as_mut())
        .await
        .expect("current queue ring");

        sqlx::query(&format!(
            r#"
            INSERT INTO {later_schema}.ready_entries (
                ready_slot, ready_generation, job_id, kind, queue, args,
                priority, attempt, run_lease, max_attempts, lane_seq,
                enqueue_shard, run_at, attempted_at, created_at,
                unique_key, unique_states, payload
            )
            VALUES (
                $1, $2, $3, 'heartbeat_rescue_job', $4, '{{"id": 71}}'::jsonb,
                2, 0, 0, 3, $5,
                0, clock_timestamp(), NULL, clock_timestamp(),
                NULL, NULL, '{{}}'::jsonb
            )
            "#
        ))
        .bind(ready_slot)
        .bind(ready_generation)
        .bind(job_id)
        .bind(&later_queue)
        .bind(lane_seq)
        .execute(tx.as_mut())
        .await
        .expect("insert later ready row");

        sqlx::query(&format!(
            r#"
            INSERT INTO {later_schema}.ready_segments (
                ready_slot, ready_generation, queue, priority, enqueue_shard,
                first_lane_seq, next_lane_seq, first_run_at
            )
            VALUES ($1, $2, $3, 2, 0, $4, $4 + 1, clock_timestamp())
            "#
        ))
        .bind(ready_slot)
        .bind(ready_generation)
        .bind(&later_queue)
        .bind(lane_seq)
        .execute(tx.as_mut())
        .await
        .expect("insert later ready segment");

        tx.commit().await.expect("commit later enqueue");
        lane_seq
    });

    later_started.notified().await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        !later.is_finished(),
        "a later enqueue on the same lane must wait while an earlier reservation can still commit"
    );

    let missed = store
        .claim_runtime_batch(&pool, queue, 1, Duration::ZERO)
        .await
        .expect("claim against open earlier reservation should not fail");
    assert!(
        missed.is_empty(),
        "claim must not emit a later committed row while an earlier reservation can still commit"
    );
    assert_eq!(
        claim_cursor().await,
        2,
        "claim cursor must not advance past an open earlier reservation"
    );

    reservation_tx
        .rollback()
        .await
        .expect("rollback earlier reservation");
    let later_lane = tokio::time::timeout(Duration::from_secs(5), later)
        .await
        .expect("later enqueue should unblock after rollback")
        .expect("later enqueue task should succeed");
    assert_eq!(
        later_lane, 3,
        "rolled-back sequence reservations remain gaps, so the next committed lane advances"
    );

    let claimed_after_rollback = store
        .claim_runtime_batch(&pool, queue, 1, Duration::ZERO)
        .await
        .expect("claim after earlier reservation rollback should succeed");
    assert_eq!(claimed_after_rollback.len(), 1);
    assert_eq!(claimed_after_rollback[0].claim.lane_seq, 3);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_receipt_claim_dedupes_when_post_commit_cursor_advance_is_lost() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_receipt_claim_lost_cursor_advance";
    let schema = "awa_qs_receipt_claim_lost_cursor_advance";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            queue_stripe_count: 1,
            lease_claim_receipts: true,
            claim_slot_count: 2,
        },
    )
    .await;

    let job_id = enqueue_job(
        &pool,
        &store,
        &HeartbeatRescueJob { id: 8 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;

    let claim_cursor = || async {
        sqlx::query_scalar::<_, i64>(&format!(
            "SELECT {schema}.sequence_next_value(seq_name)
             FROM {schema}.queue_claim_heads
             WHERE queue = $1 AND priority = $2 AND enqueue_shard = $3"
        ))
        .bind(queue)
        .bind(2_i16)
        .bind(0_i16)
        .fetch_one(&pool)
        .await
        .expect("claim cursor")
    };
    let claim_seq_name: String = sqlx::query_scalar(&format!(
        "SELECT seq_name
         FROM {schema}.queue_claim_heads
         WHERE queue = $1 AND priority = $2 AND enqueue_shard = $3"
    ))
    .bind(queue)
    .bind(2_i16)
    .bind(0_i16)
    .fetch_one(&pool)
    .await
    .expect("claim sequence name");

    let first: Vec<RawReceiptClaimRow> = sqlx::query_as(&format!(
        "SELECT ready_slot, ready_generation, job_id, priority, attempt, run_lease, lane_seq, claim_slot
         FROM {schema}.claim_ready_runtime($1, $2, $3, $4)"
    ))
    .bind(queue)
    .bind(1_i64)
    .bind(0.0_f64)
    .bind(0.0_f64)
    .fetch_all(&pool)
    .await
    .expect("first raw receipt claim");

    assert_eq!(
        first,
        vec![RawReceiptClaimRow {
            ready_slot: 0,
            ready_generation: 0,
            job_id,
            priority: 2,
            attempt: 1,
            run_lease: 1,
            lane_seq: 1,
            claim_slot: 0,
        }]
    );
    assert_eq!(
        claim_cursor().await,
        1,
        "raw claim intentionally leaves the post-commit claim cursor advance unsent"
    );

    let claim_attempt_batches: i64 = sqlx::query_scalar(&format!(
        "SELECT COALESCE(sum(claimed_count), 0)::bigint
         FROM {schema}.ready_claim_attempt_batches
         WHERE ready_slot = $1
           AND ready_generation = $2
           AND queue = $3
           AND priority = $4
           AND enqueue_shard = $5
           AND claim_slot = $6
           AND first_lane_seq <= $7
           AND next_lane_seq > $7
           AND lane_ranges @> int8range($7, $7 + 1, '[)')"
    ))
    .bind(first[0].ready_slot)
    .bind(first[0].ready_generation)
    .bind(queue)
    .bind(2_i16)
    .bind(0_i16)
    .bind(first[0].claim_slot)
    .bind(first[0].lane_seq)
    .fetch_one(&pool)
    .await
    .expect("count ready claim-attempt batch evidence");
    assert_eq!(
        claim_attempt_batches, 1,
        "claim must durably write queue-slot-local attempt batch evidence"
    );

    let mut locked_claim_child = pool.begin().await.expect("begin claim child lock");
    let claim_child = format!("{schema}.lease_claims_{}", first[0].claim_slot);
    let claim_batch_child = format!("{schema}.lease_claim_batches_{}", first[0].claim_slot);
    sqlx::query(&format!(
        "LOCK TABLE {claim_child}, {claim_batch_child} IN ACCESS EXCLUSIVE MODE"
    ))
    .execute(locked_claim_child.as_mut())
    .await
    .expect("lock old claim child");

    let recovered_while_claim_child_locked = tokio::time::timeout(Duration::from_secs(2), async {
        sqlx::query_as::<_, (i64, i64, i64, i32)>(&format!(
            "SELECT job_id, run_lease, lane_seq, claim_slot
                 FROM {schema}.claim_ready_runtime($1, $2, $3, $4)"
        ))
        .bind(queue)
        .bind(1_i64)
        .bind(0.0_f64)
        .bind(0.0_f64)
        .fetch_all(&pool)
        .await
    })
    .await
    .expect("stale cursor recovery must not block on old claim child")
    .expect("stale cursor recovery while old claim child is locked");
    assert!(
        recovered_while_claim_child_locked.is_empty(),
        "queue-slot-local attempt evidence must prevent duplicate claim without reading the claim child"
    );
    assert_eq!(
        claim_cursor().await,
        2,
        "queue-slot-local attempt evidence should advance the stale claim cursor"
    );
    locked_claim_child
        .rollback()
        .await
        .expect("release claim child lock");
    sqlx::query("SELECT setval(format('%I.%I', $1, $2)::regclass, $3, $4)")
        .bind(schema)
        .bind(&claim_seq_name)
        .bind(1_i64)
        .bind(false)
        .execute(&pool)
        .await
        .expect("reset claim cursor after locked-child recovery phase");

    match store.rotate_claims(&pool).await.expect("rotate claims") {
        RotateOutcome::Rotated { slot, .. } => assert_eq!(slot, 1),
        other => panic!("expected claim ring to rotate to slot 1, got {other:?}"),
    }

    let second: Vec<(i64, i64, i64, i32)> = sqlx::query_as(&format!(
        "SELECT job_id, run_lease, lane_seq, claim_slot
         FROM {schema}.claim_ready_runtime($1, $2, $3, $4)"
    ))
    .bind(queue)
    .bind(1_i64)
    .bind(0.0_f64)
    .bind(0.0_f64)
    .fetch_all(&pool)
    .await
    .expect("second raw receipt claim with stale cursor");

    assert!(
        second.is_empty(),
        "stale claim cursor plus claim-ring rotation must not emit a second open receipt"
    );
    assert_eq!(
        claim_cursor().await,
        2,
        "spent receipt evidence should advance the stale claim cursor over the emitted attempt"
    );

    let receipt_rows: i64 = sqlx::query_scalar(&format!(
        r#"
        WITH claim_items AS (
            SELECT job_id, run_lease
            FROM {schema}.lease_claims
            WHERE job_id = $1 AND run_lease = $2
            UNION ALL
            SELECT items.job_id, items.run_lease
            FROM {schema}.lease_claim_batches AS claim_batches
            CROSS JOIN LATERAL unnest(
                claim_batches.job_ids,
                claim_batches.run_leases
            ) AS items(job_id, run_lease)
            WHERE items.job_id = $1 AND items.run_lease = $2
        )
        SELECT count(*)::bigint FROM claim_items
        "#
    ))
    .bind(job_id)
    .bind(1_i64)
    .fetch_one(&pool)
    .await
    .expect("count receipt rows");
    assert_eq!(
        receipt_rows, 1,
        "there must be only one logical receipt claim for the attempt across claim partitions"
    );

    assert_eq!(
        open_receipt_claim_count(&pool, &store).await,
        1,
        "the original receipt remains open for completion or rescue"
    );

    sqlx::query("SELECT setval(format('%I.%I', $1, $2)::regclass, $3, $4)")
        .bind(schema)
        .bind(&claim_seq_name)
        .bind(1_i64)
        .bind(false)
        .execute(&pool)
        .await
        .expect("reset claim cursor for closed-receipt phase");

    sqlx::query(&format!(
        "INSERT INTO {schema}.lease_claim_closures (claim_slot, job_id, run_lease, outcome)
         VALUES ($1, $2, $3, 'completed')"
    ))
    .bind(0_i32)
    .bind(job_id)
    .bind(1_i64)
    .execute(&pool)
    .await
    .expect("close first receipt");

    let after_closure: Vec<(i64, i64, i64, i32)> = sqlx::query_as(&format!(
        "SELECT job_id, run_lease, lane_seq, claim_slot
         FROM {schema}.claim_ready_runtime($1, $2, $3, $4)"
    ))
    .bind(queue)
    .bind(1_i64)
    .bind(0.0_f64)
    .bind(0.0_f64)
    .fetch_all(&pool)
    .await
    .expect("raw receipt claim after closure with stale cursor");

    assert!(
        after_closure.is_empty(),
        "a closed receipt still marks the attempt as spent while the claim cursor is stale"
    );
    assert_eq!(
        claim_cursor().await,
        2,
        "closed receipt evidence should also advance the stale claim cursor"
    );

    let compact_job_id = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 9 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;
    let compact_claimed = store
        .claim_runtime_batch(&pool, queue, 1, Duration::ZERO)
        .await
        .expect("claim compact completion candidate");
    assert_eq!(compact_claimed.len(), 1);
    assert_eq!(compact_claimed[0].job.id, compact_job_id);
    assert!(
        compact_claimed[0].claim.lease_claim_receipt,
        "test setup must use receipt claim fast path"
    );
    let compact_claim_slot = compact_claimed[0].claim.claim_slot;
    let compact_lane_seq = compact_claimed[0].claim.lane_seq;
    let compact_run_lease = compact_claimed[0].job.run_lease;
    store
        .complete_runtime_batch(&pool, &compact_claimed)
        .await
        .expect("complete through compact receipt batch");

    let compact_terminal_batches: i64 = sqlx::query_scalar(&format!(
        "SELECT count(*)::bigint
         FROM {schema}.receipt_completion_batches
         WHERE job_ids @> ARRAY[$1]::bigint[]"
    ))
    .bind(compact_job_id)
    .fetch_one(&pool)
    .await
    .expect("count compact terminal batches");
    assert_eq!(
        compact_terminal_batches, 1,
        "regression must exercise compact receipt terminal history"
    );

    sqlx::query("SELECT setval(format('%I.%I', $1, $2)::regclass, $3, $4)")
        .bind(schema)
        .bind(&claim_seq_name)
        .bind(compact_lane_seq)
        .bind(false)
        .execute(&pool)
        .await
        .expect("reset claim cursor for compact terminal-evidence phase");

    sqlx::query(&format!(
        "DELETE FROM {schema}.lease_claim_closure_batches
         WHERE claim_slot = $1"
    ))
    .bind(compact_claim_slot)
    .execute(&pool)
    .await
    .expect("remove compact claim-ring closure evidence");
    sqlx::query(&format!(
        "DELETE FROM {schema}.lease_claim_closures WHERE job_id = $1 AND run_lease = $2"
    ))
    .bind(compact_job_id)
    .bind(compact_run_lease)
    .execute(&pool)
    .await
    .expect("remove explicit closure evidence");
    sqlx::query(&format!(
        "DELETE FROM {schema}.lease_claims WHERE job_id = $1 AND run_lease = $2"
    ))
    .bind(compact_job_id)
    .bind(compact_run_lease)
    .execute(&pool)
    .await
    .expect("remove claim evidence");
    sqlx::query(&format!(
        r#"
        DELETE FROM {schema}.lease_claim_batches AS claim_batches
        WHERE EXISTS (
            SELECT 1
            FROM unnest(claim_batches.job_ids, claim_batches.run_leases) AS items(job_id, run_lease)
            WHERE items.job_id = $1 AND items.run_lease = $2
        )
        "#
    ))
    .bind(compact_job_id)
    .bind(compact_run_lease)
    .execute(&pool)
    .await
    .expect("remove compact claim evidence");

    let remaining_attempt_batches: i64 = sqlx::query_scalar(&format!(
        r#"
        SELECT count(*)::bigint
        FROM {schema}.ready_claim_attempt_batches
        WHERE ready_slot = $1
          AND ready_generation = $2
          AND queue = $3
          AND priority = $4
          AND enqueue_shard = $5
          AND claim_slot = $6
          AND first_lane_seq <= $7
          AND next_lane_seq > $7
          AND lane_ranges @> int8range($7, $7 + 1, '[)')
        "#
    ))
    .bind(compact_claimed[0].claim.ready_slot)
    .bind(compact_claimed[0].claim.ready_generation)
    .bind(queue)
    .bind(compact_claimed[0].claim.priority)
    .bind(compact_claimed[0].claim.enqueue_shard)
    .bind(compact_claim_slot)
    .bind(compact_lane_seq)
    .fetch_one(&pool)
    .await
    .expect("count queue-slot-local attempt evidence");
    assert_eq!(
        remaining_attempt_batches, 1,
        "ready-claim-attempt evidence must remain until the ready slot is pruned with ready_entries"
    );

    let after_receipt_prune: Vec<(i64, i64, i64, i32)> = sqlx::query_as(&format!(
        "SELECT job_id, run_lease, lane_seq, claim_slot
         FROM {schema}.claim_ready_runtime($1, $2, $3, $4)"
    ))
    .bind(queue)
    .bind(1_i64)
    .bind(0.0_f64)
    .bind(0.0_f64)
    .fetch_all(&pool)
    .await
    .expect("raw receipt claim after claim-ring evidence is gone");

    assert!(
        after_receipt_prune.is_empty(),
        "queue-slot-local attempt evidence must prevent re-emitting a spent attempt after claim partitions are pruned"
    );
    assert_eq!(
        claim_cursor().await,
        compact_lane_seq + 1,
        "queue-slot-local attempt evidence should advance the stale claim cursor after claim evidence is gone"
    );
}

/// The live-head claim fast path drops the per-row `ready_claim_attempt_batches`
/// probe and relies on the head-row probe plus the durable attempt-ledger range
/// to dedup. This pins that a MULTI-row claim batch is fully deduped after a lost
/// post-commit cursor advance: the head probe catches the head and the recovery
/// path advances the stale cursor across the whole contiguous claimed range, so
/// no lane in the batch is re-emitted.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_receipt_multi_row_claim_dedupes_when_cursor_advance_is_lost() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_receipt_multi_row_lost_cursor_advance";
    let schema = "awa_qs_receipt_multi_row_lost_cursor_advance";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            queue_stripe_count: 1,
            lease_claim_receipts: true,
            claim_slot_count: 2,
        },
    )
    .await;

    let batch_len = 3_i64;
    for id in 0..batch_len {
        enqueue_job(
            &pool,
            &store,
            &HeartbeatRescueJob { id: 20 + id },
            InsertOpts {
                queue: queue.to_string(),
                ..Default::default()
            },
        )
        .await;
    }

    let claim_cursor = || async {
        sqlx::query_scalar::<_, i64>(&format!(
            "SELECT {schema}.sequence_next_value(seq_name)
             FROM {schema}.queue_claim_heads
             WHERE queue = $1 AND priority = $2 AND enqueue_shard = $3"
        ))
        .bind(queue)
        .bind(2_i16)
        .bind(0_i16)
        .fetch_one(&pool)
        .await
        .expect("claim cursor")
    };

    // Raw claim of the whole lane in one batch; calling the SQL function
    // directly leaves the post-commit claim cursor advance unsent, exactly
    // as a worker crash between commit and advance would.
    let first: Vec<RawReceiptClaimRow> = sqlx::query_as(&format!(
        "SELECT ready_slot, ready_generation, job_id, priority, attempt, run_lease, lane_seq, claim_slot
         FROM {schema}.claim_ready_runtime($1, $2, $3, $4)"
    ))
    .bind(queue)
    .bind(batch_len)
    .bind(0.0_f64)
    .bind(0.0_f64)
    .fetch_all(&pool)
    .await
    .expect("first multi-row receipt claim");

    let mut claimed_lanes: Vec<i64> = first.iter().map(|row| row.lane_seq).collect();
    claimed_lanes.sort_unstable();
    assert_eq!(
        claimed_lanes,
        vec![1, 2, 3],
        "the whole contiguous lane must be claimed in one batch"
    );
    assert!(
        first.iter().all(|row| row.run_lease == 1),
        "every lane in the batch is a first attempt"
    );
    assert_eq!(
        claim_cursor().await,
        1,
        "raw claim intentionally leaves the post-commit claim cursor advance unsent"
    );

    // The whole claimed range is durably recorded as attempt-ledger evidence,
    // so recovery can dedup every lane without the per-row probe.
    let attempt_batch_total: i64 = sqlx::query_scalar(&format!(
        "SELECT COALESCE(sum(claimed_count), 0)::bigint
         FROM {schema}.ready_claim_attempt_batches
         WHERE ready_slot = $1
           AND ready_generation = $2
           AND queue = $3
           AND priority = $4
           AND enqueue_shard = $5
           AND lane_ranges @> int8range(1, $6 + 1, '[)')"
    ))
    .bind(first[0].ready_slot)
    .bind(first[0].ready_generation)
    .bind(queue)
    .bind(2_i16)
    .bind(0_i16)
    .bind(batch_len)
    .fetch_one(&pool)
    .await
    .expect("count attempt-ledger evidence over the claimed range");
    assert_eq!(
        attempt_batch_total, batch_len,
        "the claim must durably record attempt evidence spanning the whole claimed range"
    );

    // Re-claim with the stale cursor: every lane in the batch must be deduped,
    // and the cursor must advance past the whole spent range.
    let second: Vec<RawReceiptClaimRow> = sqlx::query_as(&format!(
        "SELECT ready_slot, ready_generation, job_id, priority, attempt, run_lease, lane_seq, claim_slot
         FROM {schema}.claim_ready_runtime($1, $2, $3, $4)"
    ))
    .bind(queue)
    .bind(batch_len)
    .bind(0.0_f64)
    .bind(0.0_f64)
    .fetch_all(&pool)
    .await
    .expect("second multi-row receipt claim with stale cursor");
    assert!(
        second.is_empty(),
        "the head probe plus attempt-ledger range must dedup every lane in a multi-row batch"
    );
    assert_eq!(
        claim_cursor().await,
        batch_len + 1,
        "recovery must advance the stale claim cursor past the whole spent range"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_receipt_claims_rescue_after_grace_window() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_lease_claim_rescue";
    let schema = "awa_qs_runtime_lease_claim_rescue";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            queue_stripe_count: 1,
            lease_claim_receipts: true,
            claim_slot_count: 2,
        },
    )
    .await;
    let release = Arc::new(Notify::new());
    let first_attempt_started = Arc::new(AtomicBool::new(false));
    let first_attempt_start_wake = Arc::new(Notify::new());
    let first_attempt_finished = Arc::new(AtomicBool::new(false));
    let first_attempt_wake = Arc::new(Notify::new());
    let client = Client::builder(pool.clone())
        .queue(
            queue,
            QueueConfig {
                max_workers: 4,
                poll_interval: Duration::from_millis(25),
                deadline_duration: Duration::ZERO,
                ..QueueConfig::default()
            },
        )
        .queue_storage(
            QueueStorageConfig {
                schema: schema.to_string(),
                queue_slot_count: 4,
                lease_slot_count: 2,
                queue_stripe_count: 1,
                lease_claim_receipts: true,
                claim_slot_count: 2,
            },
            Duration::from_millis(1_000),
            Duration::from_millis(50),
        )
        .claim_rotate_interval(Duration::from_secs(60))
        .register_worker(ReceiptRescueWorker {
            release: release.clone(),
            first_attempt_started: first_attempt_started.clone(),
            first_attempt_start_wake: first_attempt_start_wake.clone(),
            first_attempt_finished: first_attempt_finished.clone(),
            first_attempt_wake: first_attempt_wake.clone(),
        })
        .promote_interval(Duration::from_millis(25))
        .leader_election_interval(Duration::from_millis(100))
        .leader_check_interval(Duration::from_millis(50))
        .heartbeat_interval(Duration::from_secs(60))
        .heartbeat_rescue_interval(Duration::from_millis(100))
        .heartbeat_staleness(Duration::from_secs(60))
        .deadline_rescue_interval(Duration::from_secs(10))
        .callback_rescue_interval(Duration::from_secs(10))
        .build()
        .expect("Failed to build receipt rescue client");

    let job_id = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 5 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;

    client
        .start()
        .await
        .expect("Failed to start receipt rescue client");

    wait_for_bool_flag(
        &first_attempt_started,
        &first_attempt_start_wake,
        Duration::from_secs(5),
        "timed out waiting for first receipt-backed attempt to start",
    )
    .await;

    let running = wait_for_job_state(
        &store,
        &pool,
        job_id,
        &[JobState::Running],
        Duration::from_secs(5),
    )
    .await;
    assert_eq!(running.state, JobState::Running);
    assert_eq!(running.attempt, 1);
    assert_eq!(attempt_state_count(&pool, &store).await, 0);
    assert_eq!(lease_count(&pool, &store).await, 0);
    assert_eq!(lease_claim_count(&pool, &store).await, 0);
    assert_eq!(lease_claim_batch_count(&pool, &store).await, 1);
    assert_eq!(open_receipt_claim_count(&pool, &store).await, 1);
    assert_eq!(lease_claim_closure_count(&pool, &store).await, 0);

    age_receipt_claim(&pool, &store, job_id, 1, Duration::from_secs(120)).await;

    let completed = wait_for_job_state(
        &store,
        &pool,
        job_id,
        &[JobState::Completed],
        Duration::from_secs(15),
    )
    .await;
    assert_eq!(completed.state, JobState::Completed);
    assert_eq!(completed.attempt, 2);
    assert_eq!(attempt_state_count(&pool, &store).await, 0);
    assert_eq!(lease_count(&pool, &store).await, 0);
    assert_eq!(lease_claim_count(&pool, &store).await, 0);
    assert_eq!(lease_claim_batch_count(&pool, &store).await, 2);
    assert_eq!(open_receipt_claim_count(&pool, &store).await, 0);
    assert_eq!(
        lease_claim_closure_count(&pool, &store).await,
        0,
        "both attempts are compact (batch-sourced), so neither the rescue nor the retry success writes an explicit closure row"
    );
    assert_eq!(
        lease_claim_closure_batch_count(&pool, &store).await,
        2,
        "rescue of the stale compact attempt and the retry success each close their compact claim through the batch ledger"
    );

    release.notify_waiters();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if first_attempt_finished.load(Ordering::SeqCst) {
            break;
        }

        let now = Instant::now();
        assert!(
            now < deadline,
            "timed out waiting for rescued first attempt to return"
        );
        let remaining = deadline.saturating_duration_since(now);
        let _ = tokio::time::timeout(remaining, first_attempt_wake.notified()).await;
    }

    let current = store
        .load_job(&pool, job_id)
        .await
        .expect("Failed to load receipt rescue job after late completion")
        .expect("Expected receipt rescue job to exist");
    assert_eq!(current.state, JobState::Completed);
    assert_eq!(current.attempt, 2);
    assert_eq!(
        lease_claim_closure_count(&pool, &store).await,
        0,
        "late stale completion must not add an explicit closure for either compact attempt"
    );
    assert_eq!(
        lease_claim_closure_batch_count(&pool, &store).await,
        2,
        "late stale completion must not change the closed receipt set held in the batch ledger"
    );

    client.shutdown(Duration::from_secs(5)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_runtime_snooze() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_snooze_runtime";
    let schema = "awa_qs_runtime_snooze";
    let store = create_store(&pool, schema).await;
    let job_id = enqueue_job(
        &pool,
        &store,
        &SnoozeJob { id: 2 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;

    let client = queue_storage_client(
        &pool,
        queue,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            lease_claim_receipts: false,
            ..Default::default()
        },
        SnoozeOnceWorker {
            seen: Arc::new(AtomicBool::new(false)),
        },
    );
    client.start().await.expect("Failed to start snooze client");

    let completed = wait_for_job_state(
        &store,
        &pool,
        job_id,
        &[JobState::Completed],
        Duration::from_secs(10),
    )
    .await;
    assert_eq!(completed.state, JobState::Completed);
    assert_eq!(completed.attempt, 1, "snooze should not consume an attempt");

    client.shutdown(Duration::from_secs(5)).await;
}

#[derive(Debug, Serialize, Deserialize, JobArgs)]
struct PromoteAfterOverrunJob {
    retry_once: bool,
}

/// Completes immediately, except that a `retry_once` job hands itself back
/// with a short retry delay on its first attempt.
struct PromoteAfterOverrunWorker;

#[async_trait::async_trait]
impl Worker for PromoteAfterOverrunWorker {
    fn kind(&self) -> &'static str {
        "promote_after_overrun_job"
    }

    async fn perform(&self, ctx: &JobContext) -> Result<JobResult, JobError> {
        let args: PromoteAfterOverrunJob = serde_json::from_value(ctx.job.args.clone()).unwrap();
        if args.retry_once && ctx.job.attempt == 1 {
            return Ok(JobResult::RetryAfter(Duration::from_millis(50)));
        }
        Ok(JobResult::Completed)
    }
}

/// One maintenance-branch overrun warning: the branch and every numeric
/// field describing a cooldown the warning reports as armed.
#[derive(Clone, Debug)]
struct BranchOverrun {
    branch: String,
    cooldowns: Vec<u64>,
}

#[derive(Default)]
struct BranchOverrunVisitor {
    message: String,
    branch: String,
    cooldowns: Vec<u64>,
}

impl tracing::field::Visit for BranchOverrunVisitor {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        if field.name() == "message" {
            self.message = format!("{value:?}");
        }
    }

    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        if field.name() == "branch" {
            self.branch = value.to_string();
        }
    }

    fn record_u64(&mut self, field: &tracing::field::Field, value: u64) {
        if field.name().starts_with("cooldown") {
            self.cooldowns.push(value);
        }
    }
}

struct BranchOverrunLayer(Arc<std::sync::Mutex<Vec<BranchOverrun>>>);

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for BranchOverrunLayer {
    fn on_event(
        &self,
        event: &tracing::Event<'_>,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        let mut visitor = BranchOverrunVisitor::default();
        event.record(&mut visitor);
        if visitor.message == "maintenance branch overran tick interval" {
            self.0.lock().unwrap().push(BranchOverrun {
                branch: visitor.branch,
                cooldowns: visitor.cooldowns,
            });
        }
    }
}

/// A queue ring pin report from the maintenance leader, with its fields
/// rendered as strings.
#[derive(Debug, Clone)]
struct RingPinEvent {
    message: String,
    fields: HashMap<String, String>,
}

#[derive(Default)]
struct RingPinVisitor(HashMap<String, String>);

impl tracing::field::Visit for RingPinVisitor {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        self.0
            .insert(field.name().to_string(), format!("{value:?}"));
    }
}

struct RingPinLayer(Arc<std::sync::Mutex<Vec<RingPinEvent>>>);

impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for RingPinLayer {
    fn on_event(
        &self,
        event: &tracing::Event<'_>,
        _ctx: tracing_subscriber::layer::Context<'_, S>,
    ) {
        let mut visitor = RingPinVisitor::default();
        event.record(&mut visitor);
        let message = visitor.0.remove("message").unwrap_or_default();
        if message.starts_with("Queue ring prune is") {
            self.0.lock().unwrap().push(RingPinEvent {
                message,
                fields: visitor.0,
            });
        }
    }
}

struct CapturedEvents {
    overruns: Arc<std::sync::Mutex<Vec<BranchOverrun>>>,
    ring_pins: Arc<std::sync::Mutex<Vec<RingPinEvent>>>,
}

/// Process-wide record of the maintenance events these tests assert on.
/// Installed once as the global subscriber; this binary installs no other.
fn captured_events() -> &'static CapturedEvents {
    use tracing_subscriber::layer::SubscriberExt;
    use tracing_subscriber::util::SubscriberInitExt;

    static EVENTS: std::sync::OnceLock<CapturedEvents> = std::sync::OnceLock::new();
    EVENTS.get_or_init(|| {
        let events = CapturedEvents {
            overruns: Arc::new(std::sync::Mutex::new(Vec::new())),
            ring_pins: Arc::new(std::sync::Mutex::new(Vec::new())),
        };
        tracing_subscriber::registry()
            .with(BranchOverrunLayer(events.overruns.clone()))
            .with(RingPinLayer(events.ring_pins.clone()))
            .try_init()
            .expect("no other tracing subscriber in this test binary");
        events
    })
}

/// Process-wide record of maintenance-branch overrun warnings.
fn branch_overruns() -> Arc<std::sync::Mutex<Vec<BranchOverrun>>> {
    captured_events().overruns.clone()
}

/// Process-wide record of queue ring pin reports.
fn ring_pin_events() -> Arc<std::sync::Mutex<Vec<RingPinEvent>>> {
    captured_events().ring_pins.clone()
}

/// Promotion is cheap, idempotent and the only thing that makes scheduled,
/// snoozed and retry-after jobs runnable, so overrunning promotion bodies must
/// never arm a cooldown on it.
///
/// Every promotion body runs the canonical-plane promotion `DELETE` once per
/// state, even with nothing due. A statement trigger slows the first six, so
/// the first three bodies take 1.2s against a 25ms promote interval and the
/// maintenance branch tracker flags promotion as overrunning. The test asserts on that overrun warning rather than on job
/// latency: the promotion warning must report no cooldown, while another
/// branch in the same run (cleanup, whose bodies exceed its 1ms interval)
/// does report one, so the check cannot pass vacuously. Jobs that fall due
/// afterwards must still complete.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_runtime_promotion_not_suppressed_after_overrunning_bodies() {
    const SLOW_STATEMENTS: i64 = 6;

    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_promote_after_overrun";
    let schema = "awa_qs_promote_after_overrun";
    let store = create_store(&pool, schema).await;
    for statement in [
        format!("CREATE TABLE {schema}.promote_delete_log (at timestamptz NOT NULL)"),
        format!(
            "CREATE FUNCTION {schema}.slow_first_promote_deletes() RETURNS trigger \
             LANGUAGE plpgsql AS $$ \
             BEGIN \
                 IF (SELECT count(*) FROM {schema}.promote_delete_log) < {SLOW_STATEMENTS} THEN \
                     PERFORM pg_sleep(0.6); \
                 END IF; \
                 INSERT INTO {schema}.promote_delete_log VALUES (clock_timestamp()); \
                 RETURN NULL; \
             END $$"
        ),
        format!(
            "CREATE TRIGGER slow_first_promote_deletes BEFORE DELETE ON awa.scheduled_jobs \
             FOR EACH STATEMENT EXECUTE FUNCTION {schema}.slow_first_promote_deletes()"
        ),
    ] {
        sqlx::query(&statement)
            .execute(&pool)
            .await
            .expect("install slow promotion trigger");
    }

    // The slow trigger fires only inside the full promotion pass, which a
    // tick runs only when something is due. A due row in a paused queue stays
    // deferred and keeps every tick's due probe true.
    let paused_queue = "qs_promote_after_overrun_paused";
    awa_model::admin::pause_queue(&pool, paused_queue, None)
        .await
        .expect("pause the queue holding the due row");
    enqueue_job(
        &pool,
        &store,
        &PromoteAfterOverrunJob { retry_once: false },
        InsertOpts {
            queue: paused_queue.to_string(),
            run_at: Some(Utc::now() + chrono::Duration::milliseconds(200)),
            ..Default::default()
        },
    )
    .await;
    tokio::time::sleep(Duration::from_millis(300)).await;

    let overruns = branch_overruns();
    let saturating_interval = Duration::from_millis(1);
    let client = Client::builder(pool.clone())
        .queue(
            queue,
            QueueConfig {
                max_workers: 4,
                poll_interval: Duration::from_millis(25),
                ..QueueConfig::default()
            },
        )
        .queue_storage(
            QueueStorageConfig {
                schema: schema.to_string(),
                queue_slot_count: 4,
                lease_slot_count: 2,
                lease_claim_receipts: false,
                ..Default::default()
            },
            Duration::from_secs(60),
            Duration::from_secs(60),
        )
        .claim_rotate_interval(Duration::from_secs(60))
        .register_worker(PromoteAfterOverrunWorker)
        .promote_interval(Duration::from_millis(25))
        .leader_election_interval(Duration::from_millis(100))
        .leader_check_interval(saturating_interval)
        .heartbeat_rescue_interval(saturating_interval)
        .deadline_rescue_interval(saturating_interval)
        .callback_rescue_interval(saturating_interval)
        .cleanup_interval(saturating_interval)
        .priority_aging_interval(saturating_interval)
        .terminal_count_rollup_interval(saturating_interval)
        .queue_stats_interval(saturating_interval)
        .build()
        .expect("Failed to build client");
    client.start().await.expect("Failed to start client");

    let slow_phase_started = Instant::now();
    loop {
        let logged: i64 =
            sqlx::query_scalar(&format!("SELECT count(*) FROM {schema}.promote_delete_log"))
                .fetch_one(&pool)
                .await
                .expect("count promotion statements");
        if logged >= SLOW_STATEMENTS {
            break;
        }
        assert!(
            slow_phase_started.elapsed() < Duration::from_secs(30),
            "the leader never ran the slow promotion bodies"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let scheduled_job_id = enqueue_job(
        &pool,
        &store,
        &PromoteAfterOverrunJob { retry_once: false },
        InsertOpts {
            queue: queue.to_string(),
            run_at: Some(Utc::now()),
            ..Default::default()
        },
    )
    .await;
    let retried_job_id = enqueue_job(
        &pool,
        &store,
        &PromoteAfterOverrunJob { retry_once: true },
        InsertOpts {
            queue: queue.to_string(),
            max_attempts: 3,
            ..Default::default()
        },
    )
    .await;

    for job_id in [scheduled_job_id, retried_job_id] {
        wait_for_job_state(
            &store,
            &pool,
            job_id,
            &[JobState::Completed],
            Duration::from_secs(10),
        )
        .await;
    }

    let promote_overruns_seen = |overruns: &[BranchOverrun]| {
        overruns
            .iter()
            .any(|overrun| overrun.branch == "promote_scheduled")
    };
    let overrun_wait_started = Instant::now();
    while !promote_overruns_seen(&overruns.lock().unwrap()) {
        assert!(
            overrun_wait_started.elapsed() < Duration::from_secs(30),
            "promotion bodies overran but the tracker never flagged the branch"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let overruns = overruns.lock().unwrap().clone();
    for overrun in overruns
        .iter()
        .filter(|overrun| overrun.branch == "promote_scheduled")
    {
        assert!(
            overrun.cooldowns.iter().all(|&cooldown| cooldown == 0),
            "promotion must not be backed off when it overruns: {overrun:?}"
        );
    }
    assert!(
        overruns.iter().any(|overrun| {
            overrun.branch != "promote_scheduled"
                && overrun.cooldowns.iter().any(|&cooldown| cooldown > 0)
        }),
        "a cooldown-bearing branch should have armed a cooldown in this run: {overruns:?}"
    );

    client.shutdown(Duration::from_secs(5)).await;
}

/// Advisory lock key of a lane's enqueue reservation, as
/// `reserve_enqueue_seq` takes it. The lane must already exist.
async fn enqueue_lane_lock_key(
    pool: &sqlx::PgPool,
    store: &QueueStorage,
    queue: &str,
    priority: i16,
) -> i64 {
    sqlx::query_scalar(&format!(
        "SELECT hashtextextended(format('%I.%I', $1::text, seq_name), 0) \
         FROM {}.queue_enqueue_heads \
         WHERE queue = $2 AND priority = $3 AND enqueue_shard = 0",
        store.schema()
    ))
    .bind(store.schema())
    .bind(queue)
    .bind(priority)
    .fetch_one(pool)
    .await
    .expect("derive enqueue lane lock key")
}

/// A promotion batch that meets a lane whose enqueue lock is held promotes
/// the other lanes, reports the held lane as contended after its lock timeout
/// and leaves its rows deferred. Promoted later, the lane's rows take lane
/// sequence numbers in due order and are all claimable.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_promotion_leaves_a_contended_lane_deferred_and_in_order() {
    const PRIORITY: i16 = 2;
    let (_db_guard, pool) = setup_pool(6).await;
    let hot = "qs_promote_contended_hot";
    let other = "qs_promote_contended_other";
    let store = create_store(&pool, "awa_qs_promote_contended_lane").await;
    let opts = |queue: &str, run_at: Option<DateTime<Utc>>| InsertOpts {
        queue: queue.to_string(),
        priority: PRIORITY,
        run_at,
        ..Default::default()
    };

    let warm_job_id = enqueue_job(&pool, &store, &CompleteJob { id: 0 }, opts(hot, None)).await;
    // Later job ids fall due earlier, so due order differs from id order.
    let due_base = Utc::now() - chrono::Duration::seconds(60);
    let mut hot_due = Vec::new();
    for n in 0..6 {
        let run_at = due_base - chrono::Duration::seconds(n);
        let job_id = enqueue_job(
            &pool,
            &store,
            &CompleteJob { id: n },
            opts(hot, Some(run_at)),
        )
        .await;
        hot_due.push((run_at, job_id));
    }
    hot_due.sort();
    let hot_in_due_order: Vec<i64> = hot_due.iter().map(|(_, job_id)| *job_id).collect();
    let other_job_id = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 100 },
        opts(other, Some(due_base)),
    )
    .await;

    let hot_lane = PromotionLane {
        queue: hot.to_string(),
        priority: PRIORITY,
    };
    let lock_key = enqueue_lane_lock_key(&pool, &store, hot, PRIORITY).await;
    let mut holder = pool.begin().await.expect("begin lane holder");
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(lock_key)
        .execute(holder.as_mut())
        .await
        .expect("hold the hot lane's enqueue lock");

    let lock_timeout = Duration::from_millis(100);
    let started = Instant::now();
    let outcome = store
        .promote_due_lanes(&pool, JobState::Scheduled, 100, Some(lock_timeout), &[])
        .await
        .expect("promote with the hot lane held");
    let elapsed = started.elapsed();
    assert_eq!(outcome.promoted, 1, "{outcome:?}");
    assert_eq!(outcome.selected, 7, "{outcome:?}");
    assert_eq!(outcome.contended, vec![hot_lane.clone()]);
    assert!(
        elapsed >= lock_timeout && elapsed < scaled_timeout(Duration::from_secs(1)),
        "the held lane should cost one lock timeout, took {elapsed:?}"
    );
    let other_job = store
        .load_job(&pool, other_job_id)
        .await
        .expect("load other job")
        .expect("other job exists");
    assert_eq!(other_job.state, JobState::Available);
    for job_id in &hot_in_due_order {
        let job = store
            .load_job(&pool, *job_id)
            .await
            .expect("load hot job")
            .expect("hot job exists");
        assert_eq!(job.state, JobState::Scheduled, "job {job_id}");
    }

    let skipped = store
        .promote_due_lanes(
            &pool,
            JobState::Scheduled,
            100,
            Some(lock_timeout),
            std::slice::from_ref(&hot_lane),
        )
        .await
        .expect("promote with the hot lane skipped");
    assert_eq!(skipped, Default::default());

    holder.commit().await.expect("release the hot lane");
    let mut batches = 0;
    loop {
        let outcome = store
            .promote_due_lane(&pool, JobState::Scheduled, &hot_lane, 4, None)
            .await
            .expect("promote the hot lane");
        assert!(outcome.contended.is_empty(), "{outcome:?}");
        if outcome.promoted == 0 {
            break;
        }
        batches += 1;
    }
    assert_eq!(batches, 2);

    let in_lane_order: Vec<i64> = sqlx::query_scalar(&format!(
        "SELECT job_id FROM {}.ready_entries WHERE job_id = ANY($1) ORDER BY lane_seq",
        store.schema()
    ))
    .bind(&hot_in_due_order)
    .fetch_all(&pool)
    .await
    .expect("read hot lane order");
    assert_eq!(in_lane_order, hot_in_due_order);

    let mut claimed: Vec<i64> = store
        .claim_runtime_batch(&pool, hot, 100, Duration::from_secs(60))
        .await
        .expect("claim the hot lane")
        .into_iter()
        .map(|claimed| claimed.job.id)
        .collect();
    claimed.sort_unstable();
    let mut expected = hot_in_due_order.clone();
    expected.push(warm_job_id);
    expected.sort_unstable();
    assert_eq!(claimed, expected);
}

async fn unique_claim_holders(pool: &sqlx::PgPool, job_id: i64, store: &QueueStorage) -> Vec<i64> {
    sqlx::query_scalar(&format!(
        r#"
        SELECT claims.job_id
        FROM awa.job_unique_claims AS claims
        WHERE claims.unique_key = (
            SELECT unique_key FROM {schema}.ready_entries WHERE job_id = $1
        )
        ORDER BY claims.job_id
        "#,
        schema = store.schema()
    ))
    .bind(job_id)
    .fetch_all(pool)
    .await
    .expect("read unique claim holders")
}

async fn promote_unique_conflict_case(unique_states: u8, schema: &str) {
    let (_db_guard, pool) = setup_pool(4).await;
    let queue = "qs_promote_unique_conflict";
    let store = create_store(&pool, schema).await;
    let due = Utc::now() - chrono::Duration::seconds(60);
    let unique_opts = |run_at: Option<DateTime<Utc>>| InsertOpts {
        queue: queue.to_string(),
        run_at,
        unique: Some(UniqueOpts {
            states: unique_states,
            ..Default::default()
        }),
        ..Default::default()
    };

    let duplicate_id = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 1 },
        unique_opts(Some(due - chrono::Duration::seconds(1))),
    )
    .await;
    let holder_id = enqueue_job(&pool, &store, &CompleteJob { id: 1 }, unique_opts(None)).await;
    let other_id = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 2 },
        InsertOpts {
            queue: queue.to_string(),
            run_at: Some(due),
            ..Default::default()
        },
    )
    .await;

    let outcome = store
        .promote_due_lanes(&pool, JobState::Scheduled, 100, None, &[])
        .await
        .expect("a unique conflict must not fail promotion");
    assert_eq!(outcome.promoted, 1, "{outcome:?}");
    assert_eq!(outcome.selected, 2, "{outcome:?}");
    assert!(outcome.contended.is_empty(), "{outcome:?}");

    let duplicate = store
        .load_job(&pool, duplicate_id)
        .await
        .expect("load duplicate")
        .expect("duplicate exists");
    assert_eq!(duplicate.state, JobState::Cancelled);
    let errors = serde_json::to_string(&duplicate.errors).expect("render errors");
    assert!(
        errors.contains("promoted as duplicate: unique claim held by another job"),
        "{errors}"
    );
    let other = store
        .load_job(&pool, other_id)
        .await
        .expect("load other")
        .expect("other exists");
    assert_eq!(other.state, JobState::Available);
    let holder = store
        .load_job(&pool, holder_id)
        .await
        .expect("load holder")
        .expect("holder exists");
    assert_eq!(holder.state, JobState::Available);
    assert_eq!(
        unique_claim_holders(&pool, holder_id, &store).await,
        vec![holder_id]
    );

    // The cancelled row keeps its key, with `cancelled` cleared from its
    // mask, so it holds no claim and a retry still checks the key.
    let (duplicate_key, duplicate_states): (Option<Vec<u8>>, Option<String>) =
        sqlx::query_as(&format!(
            "SELECT unique_key, unique_states::text FROM {}.done_entries WHERE job_id = $1",
            store.schema()
        ))
        .bind(duplicate_id)
        .fetch_one(&pool)
        .await
        .expect("read cancelled row");
    assert!(duplicate_key.is_some());
    let expected_states = unique_states & !(1 << JobState::Cancelled.bit_position());
    let expected_states: String = (0..8)
        .map(|bit| {
            if expected_states & (1 << bit) != 0 {
                '1'
            } else {
                '0'
            }
        })
        .collect();
    assert_eq!(duplicate_states.as_deref(), Some(expected_states.as_str()));

    let again = store
        .promote_due_lanes(&pool, JobState::Scheduled, 100, None, &[])
        .await
        .expect("promote again");
    assert_eq!(again, Default::default());

    // Retrying the duplicate while the holder owns the key conflicts.
    let err = admin::retry(&pool, duplicate_id)
        .await
        .expect_err("retry while the holder owns the key must conflict");
    assert!(matches!(err, AwaError::UniqueConflict { .. }), "{err:?}");
    assert_eq!(
        unique_claim_holders(&pool, holder_id, &store).await,
        vec![holder_id]
    );

    // Once the holder completes and releases the key, the retry succeeds
    // and takes the claim.
    let completed: Vec<i64> = claim_and_complete(&store, &pool, queue, 10, Duration::ZERO)
        .await
        .iter()
        .map(|job| job.job.id)
        .collect();
    assert!(completed.contains(&holder_id), "{completed:?}");
    let retried = admin::retry(&pool, duplicate_id)
        .await
        .expect("retry after the holder leaves")
        .expect("retried row");
    assert_eq!(retried.state, JobState::Available);
    assert_eq!(
        unique_claim_holders(&pool, duplicate_id, &store).await,
        vec![duplicate_id]
    );

    // The retry restored the original mask: cancelling the job again keeps
    // its key exactly when that mask claims `cancelled`.
    let key = sqlx::query_scalar::<_, Vec<u8>>(&format!(
        "SELECT unique_key FROM {}.ready_entries WHERE job_id = $1",
        store.schema()
    ))
    .bind(duplicate_id)
    .fetch_one(&pool)
    .await
    .expect("retried key");
    admin::cancel(&pool, duplicate_id)
        .await
        .expect("cancel the retried job")
        .expect("cancelled row");
    let holders: Vec<i64> =
        sqlx::query_scalar("SELECT job_id FROM awa.job_unique_claims WHERE unique_key = $1")
            .bind(&key)
            .fetch_all(&pool)
            .await
            .expect("claim holders");
    let claims_cancelled = unique_states & (1 << JobState::Cancelled.bit_position()) != 0;
    assert_eq!(
        holders,
        if claims_cancelled {
            vec![duplicate_id]
        } else {
            Vec::new()
        }
    );
}

/// A due row whose unique key another live job holds is cancelled as a
/// duplicate in the same pass that promotes the other due rows of its lane.
/// The job holding the key keeps it.
#[tokio::test]
async fn test_queue_storage_promotion_cancels_a_unique_duplicate_and_promotes_its_lane() {
    promote_unique_conflict_case(
        1 << JobState::Available.bit_position(),
        "awa_qs_promote_unique_conflict",
    )
    .await;
}

/// A duplicate whose mask also claims `cancelled` is cancelled with its key
/// and `cancelled` cleared from its mask, so the cancelled row holds no claim
/// and a retry of it still conflicts while the holder owns the key.
#[tokio::test]
async fn test_queue_storage_promotion_cancels_a_duplicate_whose_mask_claims_cancelled() {
    promote_unique_conflict_case(
        (1 << JobState::Available.bit_position()) | (1 << JobState::Cancelled.bit_position()),
        "awa_qs_promote_unique_conflict_cancelled",
    )
    .await;
}

/// Holds PostgreSQL's cluster-wide notify-queue lock for about `commits` ×
/// 100 ms. A transaction that issued NOTIFY takes that lock at COMMIT and
/// keeps it until its commit record is flushed, which `commit_delay` stretches.
/// Returns once the holder's own backend holds the lock.
async fn hold_notify_commit_lock(
    pool: &sqlx::PgPool,
    commits: usize,
) -> tokio::task::JoinHandle<()> {
    sqlx::query("CREATE TABLE IF NOT EXISTS notify_lock_holder (id bigint)")
        .execute(pool)
        .await
        .expect("create notify holder table");
    let holder = PgPoolOptions::new()
        .max_connections(1)
        .connect_with(
            pool.connect_options()
                .as_ref()
                .clone()
                .options([("commit_delay", "100000"), ("commit_siblings", "0")]),
        )
        .await
        .expect("connect the notify holder");
    let holder_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(&holder)
        .await
        .expect("read the notify holder's backend");
    let holder_task = tokio::spawn(async move {
        for _ in 0..commits {
            sqlx::raw_sql(
                "BEGIN; INSERT INTO notify_lock_holder VALUES (1); \
                 SELECT pg_notify('awa_test_notify_holder', ''); COMMIT;",
            )
            .execute(&holder)
            .await
            .expect("notify holder commit");
        }
        holder.close().await;
    });
    let deadline = Instant::now() + scaled_timeout(Duration::from_secs(5));
    loop {
        let held: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE locktype = 'object' \
             AND classid = 'pg_database'::regclass AND objid = 0 AND granted AND pid = $1)",
        )
        .bind(holder_pid)
        .fetch_one(pool)
        .await
        .expect("read notify lock");
        if held {
            return holder_task;
        }
        assert!(
            Instant::now() < deadline,
            "notify holder never took the lock"
        );
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
}

/// Promotion's lane transactions do not wait for the notify-queue lock: a lane
/// promotes under its short lock timeout while another notifying transaction
/// holds that lock, and a wakeup that cannot get it, under the connection's own
/// `lock_timeout`, does not undo or fail the promotion.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_promotion_does_not_wait_for_the_notify_lock_in_its_lanes() {
    const PRIORITY: i16 = 2;
    let (_db_guard, pool) = setup_pool(6).await;
    let queue = "qs_promote_notify_commit";
    let store = create_store(&pool, "awa_qs_promote_notify_commit").await;
    let lane = PromotionLane {
        queue: queue.to_string(),
        priority: PRIORITY,
    };
    let enqueue_due = |id: i64| {
        let pool = pool.clone();
        let store = &store;
        async move {
            enqueue_job(
                &pool,
                store,
                &CompleteJob { id },
                InsertOpts {
                    queue: queue.to_string(),
                    priority: PRIORITY,
                    run_at: Some(Utc::now() - chrono::Duration::seconds(60)),
                    ..Default::default()
                },
            )
            .await
        }
    };
    for id in 0..3 {
        enqueue_due(id).await;
    }

    let holder = hold_notify_commit_lock(&pool, 10).await;
    let outcome = store
        .promote_due_lanes(
            &pool,
            JobState::Scheduled,
            100,
            Some(Duration::from_millis(50)),
            &[],
        )
        .await
        .expect("promote while the notify lock is held");
    assert!(
        !holder.is_finished(),
        "the notify holder outlasts the promotion"
    );
    holder.await.expect("notify holder");
    assert_eq!(outcome.promoted, 3, "{outcome:?}");
    assert!(outcome.contended.is_empty(), "{outcome:?}");

    let caller_lock_timeout_pool = PgPoolOptions::new()
        .max_connections(1)
        .connect_with(
            pool.connect_options()
                .as_ref()
                .clone()
                .options([("lock_timeout", "20ms")]),
        )
        .await
        .expect("connect with a session lock_timeout");
    enqueue_due(3).await;
    let holder = hold_notify_commit_lock(&pool, 10).await;
    let result = store
        .promote_due_lanes(
            &caller_lock_timeout_pool,
            JobState::Scheduled,
            100,
            Some(Duration::from_millis(50)),
            &[],
        )
        .await;
    assert!(
        !holder.is_finished(),
        "the notify holder outlasts the promotion"
    );
    holder.await.expect("notify holder");
    caller_lock_timeout_pool.close().await;
    let outcome = result.expect("a failed wakeup does not fail the promotion");
    assert_eq!(outcome.promoted, 1, "{outcome:?}");
    assert!(outcome.contended.is_empty(), "{outcome:?}");
    let deferred: i64 = sqlx::query_scalar(&format!(
        "SELECT count(*) FROM {}.deferred_jobs WHERE queue = $1",
        store.schema()
    ))
    .bind(queue)
    .fetch_one(&pool)
    .await
    .expect("count deferred rows");
    assert_eq!(deferred, 0);

    let claimed = store
        .claim_runtime_batch(&pool, queue, 10, Duration::from_secs(60))
        .await
        .expect("claim promoted rows");
    assert_eq!(claimed.len(), 4);
    assert!(store
        .promote_due_lane(&pool, JobState::Scheduled, &lane, 100, None)
        .await
        .expect("nothing left to promote")
        .contended
        .is_empty());
}

/// The maintenance leader must not wait on a lane whose enqueue lock never
/// comes free. Two sessions take turns holding the hot lane's lock for
/// `HOLD` each, so a lock request queued behind them waits up to two holds.
/// A due job on another queue must still run, and an abandoned attempt must
/// still be rescued, well within one hold; the hot queue's due jobs must
/// still be promoted while the lane stays busy.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_runtime_busy_lane_holds_back_neither_promotion_nor_rescue() {
    const HOLD: Duration = Duration::from_secs(5);
    const PRIORITY: i16 = 2;
    let (_db_guard, pool) = setup_pool(12).await;
    let hot = "qs_busy_lane_hot";
    let other = "qs_busy_lane_other";
    let abandoned = "qs_busy_lane_abandoned";
    let schema = "awa_qs_busy_lane_leader";
    let store = create_store(&pool, schema).await;
    let opts = |queue: &str, run_at: Option<DateTime<Utc>>| InsertOpts {
        queue: queue.to_string(),
        priority: PRIORITY,
        run_at,
        ..Default::default()
    };

    enqueue_job(&pool, &store, &CompleteJob { id: 0 }, opts(hot, None)).await;
    let lock_key = enqueue_lane_lock_key(&pool, &store, hot, PRIORITY).await;

    let stop = Arc::new(AtomicBool::new(false));
    let mut holders = Vec::new();
    for _ in 0..2 {
        let (held_tx, held_rx) = tokio::sync::oneshot::channel::<()>();
        let pool = pool.clone();
        let stop = Arc::clone(&stop);
        holders.push(tokio::spawn(async move {
            let mut held_tx = Some(held_tx);
            let mut holds = 0u32;
            while !stop.load(Ordering::SeqCst) {
                let mut tx = pool.begin().await.expect("begin lane holder");
                sqlx::query("SELECT pg_advisory_xact_lock($1)")
                    .bind(lock_key)
                    .execute(tx.as_mut())
                    .await
                    .expect("hold the hot lane's enqueue lock");
                holds += 1;
                if let Some(held_tx) = held_tx.take() {
                    let _ = held_tx.send(());
                }
                tokio::time::sleep(HOLD).await;
                tx.commit().await.expect("release the hot lane");
            }
            holds
        }));
        // The first holder takes the lock; wait for it so the second queues
        // behind it rather than racing it.
        if holders.len() == 1 {
            held_rx.await.expect("first holder took the lane");
        }
    }

    let due = Utc::now() - chrono::Duration::seconds(1);
    let mut hot_jobs = Vec::new();
    for n in 1..=3 {
        hot_jobs
            .push(enqueue_job(&pool, &store, &CompleteJob { id: n }, opts(hot, Some(due))).await);
    }
    let other_job = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 10 },
        opts(other, Some(due)),
    )
    .await;
    let abandoned_job = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 20 },
        opts(abandoned, None),
    )
    .await;
    let claimed = store
        .claim_runtime_batch(&pool, abandoned, 1, Duration::from_secs(3_600))
        .await
        .expect("claim the abandoned attempt");
    assert_eq!(claimed.len(), 1);

    let heartbeat_staleness = Duration::from_millis(500);
    let worker_queue = || QueueConfig {
        max_workers: 4,
        poll_interval: Duration::from_millis(25),
        ..QueueConfig::default()
    };
    let client = Client::builder(pool.clone())
        .queue(hot, worker_queue())
        .queue(other, worker_queue())
        .queue_storage(
            QueueStorageConfig {
                schema: schema.to_string(),
                queue_slot_count: 4,
                lease_slot_count: 2,
                lease_claim_receipts: false,
                ..Default::default()
            },
            Duration::from_secs(60),
            Duration::from_secs(60),
        )
        .claim_rotate_interval(Duration::from_secs(60))
        .register_worker(CompleteWorker)
        .promote_interval(Duration::from_millis(50))
        .leader_election_interval(Duration::from_millis(100))
        .leader_check_interval(Duration::from_millis(50))
        .heartbeat_rescue_interval(Duration::from_millis(100))
        .heartbeat_staleness(heartbeat_staleness)
        .deadline_rescue_interval(Duration::from_secs(10))
        .callback_rescue_interval(Duration::from_secs(10))
        .build()
        .expect("Failed to build busy-lane client");
    client
        .start()
        .await
        .expect("Failed to start busy-lane client");

    let bound = scaled_timeout(Duration::from_secs(2));
    wait_for_job_state(&store, &pool, other_job, &[JobState::Completed], bound).await;
    wait_for_job_state(
        &store,
        &pool,
        abandoned_job,
        &[JobState::Retryable, JobState::Available],
        bound + heartbeat_staleness,
    )
    .await;

    for job_id in &hot_jobs {
        wait_for_job_state(
            &store,
            &pool,
            *job_id,
            &[JobState::Completed],
            scaled_timeout(HOLD * 3),
        )
        .await;
    }
    assert!(
        holders.iter().all(|holder| !holder.is_finished()),
        "the hot lane must stay busy until its jobs are promoted"
    );

    stop.store(true, Ordering::SeqCst);
    for holder in holders {
        assert!(holder.await.expect("lane holder") >= 1);
    }
    client.shutdown(Duration::from_secs(5)).await;
}

/// Rows another transaction holds locked, as a lane promotion still waiting
/// under a former leader does, must not fill every batch of a promotion tick.
/// With more of the oldest due rows locked than one batch selects, a due job
/// on another queue must still be promoted and run promptly, and the locked
/// rows must be promoted once released.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_runtime_locked_due_rows_do_not_starve_promotion() {
    const LOCKED: usize = 4_096 + 64;
    let (_db_guard, pool) = setup_pool(10).await;
    let locked_queue = "qs_locked_due_rows";
    let other = "qs_locked_due_other";
    let schema = "awa_qs_locked_due_rows";
    let store = create_store(&pool, schema).await;

    let oldest = Utc::now() - chrono::Duration::seconds(120);
    let params: Vec<_> = (0..LOCKED)
        .map(|n| {
            insert::params_with(
                &CompleteJob { id: n as i64 },
                InsertOpts {
                    queue: locked_queue.to_string(),
                    run_at: Some(oldest),
                    ..Default::default()
                },
            )
            .expect("build locked-row params")
        })
        .collect();
    for chunk in params.chunks(2_000) {
        store
            .enqueue_params_batch(&pool, chunk)
            .await
            .expect("enqueue rows to lock");
    }
    let mut holder = pool.begin().await.expect("begin row holder");
    let locked: Vec<i64> = sqlx::query_scalar(&format!(
        "SELECT job_id FROM {schema}.deferred_jobs WHERE queue = $1 FOR UPDATE"
    ))
    .bind(locked_queue)
    .fetch_all(holder.as_mut())
    .await
    .expect("lock the oldest due rows");
    assert_eq!(locked.len(), LOCKED);

    let other_job = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: -1 },
        InsertOpts {
            queue: other.to_string(),
            run_at: Some(Utc::now() - chrono::Duration::seconds(1)),
            ..Default::default()
        },
    )
    .await;

    let client = Client::builder(pool.clone())
        .queue(
            other,
            QueueConfig {
                max_workers: 4,
                poll_interval: Duration::from_millis(25),
                ..QueueConfig::default()
            },
        )
        .queue_storage(
            QueueStorageConfig {
                schema: schema.to_string(),
                queue_slot_count: 4,
                lease_slot_count: 2,
                lease_claim_receipts: false,
                ..Default::default()
            },
            Duration::from_secs(60),
            Duration::from_secs(60),
        )
        .claim_rotate_interval(Duration::from_secs(60))
        .register_worker(CompleteWorker)
        .promote_interval(Duration::from_millis(50))
        .leader_election_interval(Duration::from_millis(100))
        .leader_check_interval(Duration::from_millis(50))
        .build()
        .expect("Failed to build locked-rows client");
    client
        .start()
        .await
        .expect("Failed to start locked-rows client");

    wait_for_job_state(
        &store,
        &pool,
        other_job,
        &[JobState::Completed],
        scaled_timeout(Duration::from_secs(2)),
    )
    .await;

    holder.rollback().await.expect("release the locked rows");
    let deadline = Instant::now() + scaled_timeout(Duration::from_secs(10));
    loop {
        let remaining: i64 = sqlx::query_scalar(&format!(
            "SELECT count(*) FROM {schema}.deferred_jobs WHERE queue = $1"
        ))
        .bind(locked_queue)
        .fetch_one(&pool)
        .await
        .expect("count deferred rows");
        if remaining == 0 {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "{remaining} released rows were never promoted"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    client.shutdown(Duration::from_secs(5)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_runtime_stale_heartbeat_rescue() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_heartbeat_rescue";
    let schema = "awa_qs_runtime_heartbeat_rescue";
    let store = create_store(&pool, schema).await;
    let job_id = enqueue_job(
        &pool,
        &store,
        &HeartbeatRescueJob { id: 3 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;

    let client = Client::builder(pool.clone())
        .queue(
            queue,
            QueueConfig {
                max_workers: 4,
                poll_interval: Duration::from_millis(25),
                deadline_duration: Duration::from_secs(30),
                ..QueueConfig::default()
            },
        )
        .queue_storage(
            QueueStorageConfig {
                schema: schema.to_string(),
                queue_slot_count: 4,
                lease_slot_count: 2,
                lease_claim_receipts: false,
                ..Default::default()
            },
            Duration::from_millis(1_000),
            Duration::from_millis(50),
        )
        .register_worker(StaleHeartbeatWorker)
        .heartbeat_interval(Duration::from_secs(5))
        .promote_interval(Duration::from_millis(25))
        .leader_election_interval(Duration::from_millis(100))
        .leader_check_interval(Duration::from_millis(50))
        .heartbeat_rescue_interval(Duration::from_millis(100))
        .heartbeat_staleness(Duration::from_secs(2))
        .deadline_rescue_interval(Duration::from_secs(10))
        .callback_rescue_interval(Duration::from_secs(10))
        .build()
        .expect("Failed to build heartbeat rescue client");
    client
        .start()
        .await
        .expect("Failed to start heartbeat rescue client");

    let completed = wait_for_job_state(
        &store,
        &pool,
        job_id,
        &[JobState::Completed],
        Duration::from_secs(15),
    )
    .await;
    assert_eq!(completed.state, JobState::Completed);
    assert_eq!(completed.attempt, 2);
    assert_eq!(attempt_state_count(&pool, &store).await, 0);

    client.shutdown(Duration::from_secs(5)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_admin_queries_cover_running_and_failed_rows() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_admin_runtime";
    let schema = "awa_qs_admin_runtime";
    let store = create_store(&pool, schema).await;
    let gate = BlockingCompleteWorkerGate::new();

    let running_job_id = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 91 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;
    let failed_job_id = enqueue_job(
        &pool,
        &store,
        &DlqJob { id: 92 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;

    let client = Client::builder(pool.clone())
        .queue(
            queue,
            QueueConfig {
                max_workers: 4,
                poll_interval: Duration::from_millis(25),
                ..QueueConfig::default()
            },
        )
        .queue_storage(
            QueueStorageConfig {
                schema: schema.to_string(),
                queue_slot_count: 4,
                lease_slot_count: 2,
                lease_claim_receipts: false,
                ..Default::default()
            },
            Duration::from_millis(1_000),
            Duration::from_millis(50),
        )
        .register_worker(gate.worker())
        .register_worker(TerminalFailureWorker)
        .dlq_enabled_by_default(true)
        .promote_interval(Duration::from_millis(25))
        .leader_election_interval(Duration::from_millis(100))
        .leader_check_interval(Duration::from_millis(50))
        .heartbeat_rescue_interval(Duration::from_millis(100))
        .deadline_rescue_interval(Duration::from_millis(100))
        .callback_rescue_interval(Duration::from_millis(25))
        .build()
        .expect("Failed to build queue_storage admin client");
    client
        .start()
        .await
        .expect("Failed to start queue_storage admin client");

    let running = wait_for_job_state(
        &store,
        &pool,
        running_job_id,
        &[JobState::Running],
        Duration::from_secs(10),
    )
    .await;
    assert_eq!(running.state, JobState::Running);

    let failed = wait_for_job_state(
        &store,
        &pool,
        failed_job_id,
        &[JobState::Failed],
        Duration::from_secs(10),
    )
    .await;
    assert_eq!(failed.state, JobState::Failed);

    let queues = admin::queue_overviews(&pool)
        .await
        .expect("Failed to load queue overviews");
    let queue_overview = queues
        .iter()
        .find(|overview| overview.queue == queue)
        .expect("Missing queue overview for queue_storage queue");
    assert_eq!(queue_overview.running, 1);
    assert_eq!(queue_overview.failed, 1);
    assert_eq!(queue_overview.total_queued, 1);

    let job_kinds = admin::job_kind_overviews(&pool)
        .await
        .expect("Failed to load job kind overviews");
    let complete_kind = job_kinds
        .iter()
        .find(|overview| overview.kind == "complete_job")
        .expect("Missing complete_job kind overview");
    assert_eq!(complete_kind.job_count, 1);
    assert_eq!(complete_kind.queue_count, 1);
    let failed_kind = job_kinds
        .iter()
        .find(|overview| overview.kind == "dlq_job")
        .expect("Missing dlq_job kind overview");
    assert_eq!(failed_kind.job_count, 1);
    assert_eq!(failed_kind.queue_count, 1);

    let running_jobs = admin::list_jobs(
        &pool,
        &admin::ListJobsFilter {
            state: Some(JobState::Running),
            queue: Some(queue.to_string()),
            ..Default::default()
        },
    )
    .await
    .expect("Failed to list running queue_storage jobs");
    assert_eq!(running_jobs.len(), 1);
    assert_eq!(running_jobs[0].id, running_job_id);

    let failed_jobs = admin::list_jobs(
        &pool,
        &admin::ListJobsFilter {
            state: Some(JobState::Failed),
            queue: Some(queue.to_string()),
            ..Default::default()
        },
    )
    .await
    .expect("Failed to list failed queue_storage jobs");
    assert_eq!(failed_jobs.len(), 1);
    assert_eq!(failed_jobs[0].id, failed_job_id);

    gate.wait_until_entered(Duration::from_secs(5)).await;
    gate.release();
    client.shutdown(Duration::from_secs(5)).await;
}

#[tokio::test]
async fn test_row_local_receipt_admin_counts_follow_durable_dispositions() {
    let (_db_guard, pool) = setup_pool(6).await;
    let queue = "qs_row_receipt_dispositions";
    let schema = "awa_qs_row_receipt_dispositions";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: schema.to_string(),
            lease_claim_receipts: true,
            ..Default::default()
        },
    )
    .await;

    async fn counts(pool: &sqlx::PgPool, queue: &str) -> (i64, i64, i64) {
        let overview = admin::queue_overview(pool, queue)
            .await
            .expect("read receipt disposition counts")
            .expect("receipt queue exists");
        (
            overview.running,
            overview.retryable,
            overview.completed_last_hour,
        )
    }

    store.enqueue_batch(&pool, queue, 2, 3).await.unwrap();
    let claimed = store
        .claim_runtime_batch(&pool, queue, 3, Duration::from_secs(300))
        .await
        .expect("claim three deadline-backed receipts");
    assert_eq!(claimed.len(), 3);
    assert_eq!(lease_claim_count(&pool, &store).await, 3);
    assert_eq!(lease_count(&pool, &store).await, 0);
    assert_eq!(counts(&pool, queue).await, (3, 0, 0));

    let completed = store
        .complete_runtime_batch(&pool, &claimed[..1])
        .await
        .unwrap();
    assert_eq!(
        completed,
        vec![(claimed[0].job.id, claimed[0].job.run_lease)]
    );
    let null_fences: i64 = sqlx::query_scalar(&format!("SELECT count(*) FROM {schema}.lease_claims WHERE job_id = $1 AND run_lease = $2 AND closed_at IS NULL"))
        .bind(claimed[0].job.id)
        .bind(claimed[0].job.run_lease)
        .fetch_one(&pool)
        .await
        .expect("completed row-local claim remains behind compact closure evidence");
    assert_eq!(null_fences, 1);
    assert_eq!(lease_claim_closure_batch_count(&pool, &store).await, 1);
    assert_eq!(counts(&pool, queue).await, (2, 0, 1));

    let retried = store
        .fail_retryable(
            &pool,
            claimed[1].job.id,
            claimed[1].job.run_lease,
            "retry",
            None,
        )
        .await
        .unwrap()
        .expect("second attempt moves to retryable");
    assert_eq!(retried.state, JobState::Retryable);
    assert_eq!(counts(&pool, queue).await, (1, 1, 1));

    let callback = store
        .register_callback(
            &pool,
            claimed[2].job.id,
            claimed[2].job.run_lease,
            Duration::from_secs(300),
        )
        .await
        .unwrap();
    assert_eq!(lease_count(&pool, &store).await, 1);
    assert_eq!(
        counts(&pool, queue).await,
        (1, 1, 1),
        "materialization counts the attempt once"
    );
    let finished = store
        .complete_external(&pool, callback, None, Some(claimed[2].job.run_lease), false)
        .await
        .unwrap();
    assert_eq!(finished.state, JobState::Completed);
    assert_eq!(counts(&pool, queue).await, (0, 1, 2));
    for (claim, expected) in claimed.iter().zip([
        JobState::Completed,
        JobState::Retryable,
        JobState::Completed,
    ]) {
        let job = store.load_job(&pool, claim.job.id).await.unwrap().unwrap();
        assert_eq!(
            job.state, expected,
            "point reads and aggregate counts agree"
        );
    }
}

/// With lease-claim receipts on, a running job is an open receipt claim and
/// `leases` stays empty, so every running count must read the claims too.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_admin_counts_include_receipt_held_running_jobs() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_admin_receipt_running";
    let schema = "awa_qs_admin_receipt_running";
    let store_config = QueueStorageConfig {
        schema: schema.to_string(),
        queue_slot_count: 4,
        lease_slot_count: 2,
        lease_claim_receipts: true,
        ..Default::default()
    };
    let store = create_store_with_config(&pool, store_config.clone()).await;
    let gate = BlockingCompleteWorkerGate::new();
    let client = queue_storage_client(&pool, queue, store_config, gate.worker());

    let job_id = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 93 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;
    client
        .start()
        .await
        .expect("Failed to start receipt-mode admin client");
    wait_for_job_state(
        &store,
        &pool,
        job_id,
        &[JobState::Running],
        Duration::from_secs(10),
    )
    .await;
    gate.wait_until_entered(Duration::from_secs(5)).await;

    let leases_rows: i64 =
        sqlx::query_scalar(&format!("SELECT count(*)::bigint FROM {schema}.leases"))
            .fetch_one(&pool)
            .await
            .expect("count leases");
    assert_eq!(
        leases_rows, 0,
        "the job must be held by a receipt claim, not a materialised lease"
    );

    let overview = admin::queue_overview(&pool, queue)
        .await
        .expect("read queue overview")
        .expect("queue overview should include the queue");
    assert_eq!(overview.running, 1, "queue_overview running");
    assert_eq!(overview.total_queued, 1);

    let counts = admin::state_counts(&pool).await.expect("read state counts");
    assert_eq!(counts.count(JobState::Running), 1);

    let running_in_timeseries: i64 = admin::state_timeseries(&pool, 60)
        .await
        .expect("read state timeseries")
        .into_iter()
        .filter(|bucket| bucket.state == JobState::Running)
        .map(|bucket| bucket.count)
        .sum();
    assert_eq!(running_in_timeseries, 1, "state_timeseries running");

    gate.release();
    client.shutdown(Duration::from_secs(5)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_prune_skips_live_ready_slot_until_completion() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_prune_live_slot";
    let schema = "awa_qs_runtime_prune_live_slot";
    let store = create_store(&pool, schema).await;

    let gate = BlockingCompleteWorkerGate::new();
    let client = queue_storage_client(
        &pool,
        queue,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            lease_claim_receipts: false,
            ..Default::default()
        },
        gate.worker(),
    );

    let job_id = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 4 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;

    client
        .start()
        .await
        .expect("Failed to start prune-live-slot client");

    let running = wait_for_job_state(
        &store,
        &pool,
        job_id,
        &[JobState::Running],
        Duration::from_secs(5),
    )
    .await;
    assert_eq!(running.state, JobState::Running);

    let rotated = store
        .rotate(&pool)
        .await
        .expect("Failed to rotate queue ring");
    assert!(
        matches!(rotated, RotateOutcome::Rotated { slot: 1, .. }),
        "unexpected rotate outcome: {rotated:?}"
    );

    let prune_while_running = store
        .prune_oldest(&pool, Duration::ZERO)
        .await
        .expect("Failed to prune oldest live slot");
    assert!(
        matches!(
            prune_while_running,
            PruneOutcome::SkippedActive { slot: 0, .. } | PruneOutcome::Blocked { slot: 0 }
        ),
        "prune must not truncate while lease is live: {prune_while_running:?}"
    );

    gate.wait_until_entered(Duration::from_secs(5)).await;
    gate.release();

    let completed = wait_for_job_state(
        &store,
        &pool,
        job_id,
        &[JobState::Completed],
        Duration::from_secs(10),
    )
    .await;
    assert_eq!(completed.state, JobState::Completed);

    match prune_retrying_blocked(&store, &pool, Duration::ZERO, 0).await {
        PruneOutcome::Pruned { slot: 0, .. } => {}
        other => panic!("unexpected prune outcome after completion: {other:?}"),
    }

    let counts_after_prune = store
        .queue_counts(&pool, queue)
        .await
        .expect("Failed to sample queue counts after pruning completed slot");
    assert_eq!(counts_after_prune.available, 0);
    assert_eq!(counts_after_prune.running, 0);
    assert_eq!(counts_after_prune.terminal, 1);
    assert_eq!(
        ready_segment_count(&pool, &store).await,
        0,
        "queue prune should reclaim ready segment metadata with the ready slot"
    );

    client.shutdown(Duration::from_secs(5)).await;
}

/// Idle-prune churn regression.
///
/// On an idle queue the rotation cursor keeps advancing over empty slots, so
/// every maintenance tick `prune_oldest`/`_leases`/`_claims` selects an
/// already-empty sealed slot. Before the fix each such prune took
/// `ACCESS EXCLUSIVE` and issued a `TRUNCATE` that swapped the child
/// relfilenodes — continuous destructive DDL and WAL-flushing commits with zero
/// jobs in the system, which saturated regional-storage IO on AlloyDB. The fix
/// short-circuits an all-empty target slot to `PruneOutcome::Noop` and leaves
/// the relations untouched. This test asserts both: the outcome is `Noop` and
/// the ring child relfilenodes do not change across repeated idle prunes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_idle_prune_is_noop_and_does_not_churn_relfilenodes() {
    let (_db_guard, pool) = setup_pool(6).await;
    let schema = "awa_qs_runtime_idle_prune_noop";
    let store = create_store(&pool, schema).await;

    // Snapshot of every ring child relfilenode; a TRUNCATE would change these.
    let filenode_sql = format!(
        r#"
        SELECT coalesce(
            string_agg(c.relname || '=' || pg_relation_filenode(c.oid)::text, ',' ORDER BY c.relname),
            ''
        )
        FROM pg_class c
        JOIN pg_namespace n ON n.oid = c.relnamespace
        WHERE n.nspname = '{schema}'
          AND c.relkind = 'r'
          AND (
            c.relname LIKE 'ready_entries_%'
            OR c.relname LIKE 'done_entries_%'
            OR c.relname LIKE 'lease_claims_%'
            OR c.relname LIKE 'leases_%'
          )
        "#
    );
    let snapshot = |pool: sqlx::PgPool, sql: String| async move {
        sqlx::query_scalar::<_, String>(&sql)
            .fetch_one(&pool)
            .await
            .expect("read ring child relfilenodes")
    };

    // Advance every ring's cursor across empty slots so each has an oldest
    // *sealed* slot to prune — all empty, since nothing was enqueued.
    for _ in 0..3 {
        let queue = store.rotate(&pool).await.expect("rotate idle queue ring");
        assert!(
            matches!(queue, RotateOutcome::Rotated { .. }),
            "idle queue rotate should advance over the empty next slot: {queue:?}"
        );
        let lease = store
            .rotate_leases(&pool)
            .await
            .expect("rotate idle lease ring");
        assert!(
            matches!(lease, RotateOutcome::Rotated { .. }),
            "idle lease rotate should advance: {lease:?}"
        );
        let claim = store
            .rotate_claims(&pool)
            .await
            .expect("rotate idle claim ring");
        assert!(
            matches!(claim, RotateOutcome::Rotated { .. }),
            "idle claim rotate should advance: {claim:?}"
        );
    }

    let before = snapshot(pool.clone(), filenode_sql.clone()).await;
    assert!(
        !before.is_empty(),
        "expected ring child partitions to exist for schema {schema}"
    );

    // Repeated idle prunes must all be Noop and must not truncate anything.
    for round in 0..4 {
        let queue = store
            .prune_oldest(&pool, Duration::ZERO)
            .await
            .expect("idle queue prune");
        assert!(
            matches!(queue, PruneOutcome::Noop),
            "round {round}: idle queue prune must be Noop (empty sealed slot), got {queue:?}"
        );
        let lease = store
            .prune_oldest_leases(&pool)
            .await
            .expect("idle lease prune");
        assert!(
            matches!(lease, PruneOutcome::Noop),
            "round {round}: idle lease prune must be Noop, got {lease:?}"
        );
        let claim = store
            .prune_oldest_claims(&pool)
            .await
            .expect("idle claim prune");
        assert!(
            matches!(claim, PruneOutcome::Noop),
            "round {round}: idle claim prune must be Noop, got {claim:?}"
        );
    }

    let after = snapshot(pool.clone(), filenode_sql).await;
    assert_eq!(
        before, after,
        "idle prune must not TRUNCATE ring children (relfilenodes changed)"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_queue_storage_prune_waits_until_ready_tombstone_cursor_spent() {
    let (_db_guard, pool) = setup_pool(6).await;
    let queue = "qs_prune_tombstone";
    let schema = "awa_qs_prune_tombstone";
    let store = create_store(&pool, schema).await;

    let job_id = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 77 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;

    tombstone_ready_job(&pool, &store, job_id).await;
    assert_eq!(ready_tombstone_count(&pool, &store).await, 1);

    let rotated = store
        .rotate(&pool)
        .await
        .expect("Failed to rotate queue ring");
    assert!(
        matches!(rotated, RotateOutcome::Rotated { slot: 1, .. }),
        "unexpected rotate outcome: {rotated:?}"
    );

    let mut reader_tx = pool.begin().await.expect("begin ready reader tx");
    sqlx::query(&format!(
        "LOCK TABLE {schema}.ready_entries_0, {schema}.done_entries_0, {schema}.ready_tombstones_0, {schema}.receipt_completion_batches_0, {schema}.receipt_completion_tombstones_0, {schema}.queue_terminal_count_deltas_0 IN ACCESS SHARE MODE"
    ))
    .execute(reader_tx.as_mut())
    .await
    .expect("lock queue prune children in access share mode");

    let prune_before_cursor_advance = store
        .prune_oldest(&pool, Duration::ZERO)
        .await
        .expect("Failed to prune tombstoned ready slot");
    assert!(
        matches!(
            prune_before_cursor_advance,
            PruneOutcome::SkippedActive {
                slot: 0,
                reason: SkipReason::QueuePendingReady,
                count: 1
            }
        ),
        "tombstoned ready rows remain cursor evidence until the lane cursor passes them: {prune_before_cursor_advance:?}"
    );

    reader_tx
        .rollback()
        .await
        .expect("release ready reader lock");

    let claimed: Vec<RawReceiptClaimRow> = sqlx::query_as(&format!(
        "SELECT ready_slot, ready_generation, job_id, priority, attempt, run_lease, lane_seq, claim_slot
         FROM {schema}.claim_ready_runtime($1, $2, $3, $4)"
    ))
    .bind(queue)
    .bind(1_i64)
    .bind(0.0_f64)
    .bind(0.0_f64)
    .fetch_all(&pool)
    .await
    .expect("raw claim over tombstoned head");
    assert!(
        claimed.is_empty(),
        "claim allocator must not emit a tombstoned ready row"
    );

    let prune_after_cursor_advance = prune_retrying_blocked(&store, &pool, Duration::ZERO, 0).await;
    assert!(
        matches!(
            prune_after_cursor_advance,
            PruneOutcome::Pruned { slot: 0, .. }
        ),
        "once the cursor has passed the tombstone, queue prune should reclaim the slot: {prune_after_cursor_advance:?}"
    );

    assert_eq!(
        ready_tombstone_count(&pool, &store).await,
        0,
        "queue prune should truncate tombstones with the matching ready slot"
    );
    let ready_rows: i64 = sqlx::query_scalar(&format!(
        "SELECT count(*)::bigint FROM {schema}.ready_entries WHERE queue = $1"
    ))
    .bind(queue)
    .fetch_one(&pool)
    .await
    .expect("Failed to count retained ready rows after prune");
    assert_eq!(ready_rows, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_prune_pending_ready_match_is_scoped_by_enqueue_shard() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_prune_pending_shard_scope";
    let schema = "awa_qs_prune_pending_shard_scope";
    let store = create_store(&pool, schema).await;

    sqlx::query(
        r#"
        INSERT INTO awa.queue_meta (queue, enqueue_shards)
        VALUES ($1, 2)
        ON CONFLICT (queue) DO UPDATE SET enqueue_shards = EXCLUDED.enqueue_shards
        "#,
    )
    .bind(queue)
    .execute(&pool)
    .await
    .expect("Failed to seed enqueue_shards = 2");

    let _first = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 1 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;
    let _second = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 2 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;

    let ready_heads: Vec<(i16, i64)> = sqlx::query_as(&format!(
        "SELECT enqueue_shard, lane_seq FROM {schema}.ready_entries WHERE queue = $1 ORDER BY enqueue_shard"
    ))
    .bind(queue)
    .fetch_all(&pool)
    .await
    .expect("Failed to inspect seeded ready rows");
    assert_eq!(ready_heads.len(), 2);
    assert_ne!(
        ready_heads[0].0, ready_heads[1].0,
        "test setup needs two ready rows routed to different shards"
    );
    assert_eq!(
        ready_heads[0].1, ready_heads[1].1,
        "test setup needs duplicate lane_seq values across shards"
    );

    let claimed = store
        .claim_runtime_batch(&pool, queue, 1, Duration::from_secs(300))
        .await
        .expect("Failed to claim one row");
    assert_eq!(claimed.len(), 1);
    let completed = store
        .complete_runtime_batch(&pool, &claimed)
        .await
        .expect("Failed to complete one row");
    assert_eq!(completed.len(), 1);

    let rotated = store
        .rotate(&pool)
        .await
        .expect("Failed to rotate queue ring");
    assert!(
        matches!(rotated, RotateOutcome::Rotated { slot: 1, .. }),
        "unexpected rotate outcome: {rotated:?}"
    );

    let prune = store
        .prune_oldest(&pool, Duration::ZERO)
        .await
        .expect("Failed to prune oldest queue slot");
    assert!(
        matches!(
            prune,
            PruneOutcome::SkippedActive {
                slot: 0,
                reason: SkipReason::QueuePendingReady,
                count: 1
            }
        ),
        "prune must not let a done row from one shard satisfy a pending ready row from another shard: {prune:?}"
    );

    let counts = store
        .queue_counts(&pool, queue)
        .await
        .expect("Failed to sample queue counts");
    assert_eq!(counts.available, 1);
    assert_eq!(counts.running, 0);
    assert_eq!(counts.terminal, 1);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_queue_counts_reads_legacy_lane_rollups_and_backfills_them() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_legacy_pruned_rollup";
    let schema = "awa_qs_legacy_pruned_rollup";
    let store = create_store(&pool, schema).await;

    sqlx::query(&format!(
        r#"
        INSERT INTO {schema}.queue_lanes (
            queue,
            priority,
            next_seq,
            claim_seq,
            pruned_completed_count
        )
        VALUES ($1, 1, 1, 1, 7)
        ON CONFLICT (queue, priority) DO UPDATE
        SET pruned_completed_count = EXCLUDED.pruned_completed_count
        "#
    ))
    .bind(queue)
    .execute(&pool)
    .await
    .expect("Failed to seed legacy lane rollup");

    let counts_before_backfill = store
        .queue_counts(&pool, queue)
        .await
        .expect("Failed to read queue counts before backfill");
    assert_eq!(counts_before_backfill.terminal, 7);

    store
        .prepare_schema(&pool)
        .await
        .expect("Failed to rerun queue storage schema preparation");

    let legacy_lane_rollup: i64 = sqlx::query_scalar(&format!(
        "SELECT pruned_completed_count FROM {schema}.queue_lanes WHERE queue = $1 AND priority = 1"
    ))
    .bind(queue)
    .fetch_one(&pool)
    .await
    .expect("Failed to read legacy lane rollup after backfill");
    assert_eq!(legacy_lane_rollup, 0);

    let cold_rollup: i64 = sqlx::query_scalar(&format!(
        "SELECT pruned_completed_count FROM {schema}.queue_terminal_rollups WHERE queue = $1 AND priority = 1"
    ))
    .bind(queue)
    .fetch_one(&pool)
    .await
    .expect("Failed to read cold terminal rollup after backfill");
    assert_eq!(cold_rollup, 7);

    let counts_after_backfill = store
        .queue_counts(&pool, queue)
        .await
        .expect("Failed to read queue counts after backfill");
    assert_eq!(counts_after_backfill.terminal, 7);
}

/// Pin that prepare_schema removes the legacy queue_count_snapshots
/// table. Older runtimes carried this snapshot table to cache an exact
/// queue_counts result; the dispatcher now derives the available count
/// directly from the head tables, so the snapshot is no longer
/// populated. prepare_schema drops it to reclaim the storage and to
/// remove the misleading shape from psql inspections.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_prepare_schema_drops_legacy_count_snapshots_table() {
    let (_db_guard, pool) = setup_pool(10).await;
    let schema = "awa_qs_legacy_snapshot_drop";
    let _store = create_store(&pool, schema).await;

    let table_exists: bool = sqlx::query_scalar(
        "SELECT EXISTS (
             SELECT 1 FROM pg_class c
             JOIN pg_namespace n ON n.oid = c.relnamespace
             WHERE n.nspname = $1 AND c.relname = 'queue_count_snapshots'
         )",
    )
    .bind(schema)
    .fetch_one(&pool)
    .await
    .expect("Failed to probe queue_count_snapshots existence");

    assert!(
        !table_exists,
        "prepare_schema should drop the legacy queue_count_snapshots table — \
         the dispatcher derives the available count from the head tables now"
    );
}

/// Drift-detection guard for the head-table-derived available count.
///
/// `queue_counts_exact` (admin API) scans `ready_entries` with
/// `lane_seq >= claim_cursor` and no matching ready tombstone; the dispatcher
/// hot path reads the cheaper `sum(enqueue_cursor - claim_cursor)` from the
/// two head tables. The two are only equivalent when every lifecycle path
/// that adds or removes a live ready row keeps the head tables honest:
///
///   * enqueue → bumps the lane's enqueue sequence
///   * claim   → bumps the lane's claim sequence past the lane_seq
///   * Rust cancel of an unclaimed head-lane → bumps the claim sequence after
///     commit
///   * SQL-compat deletes and non-head deletes → may leave a hot-path
///     over-count until later committed rows on that lane are claimed
///
/// A missed bump would persistently over-count and burn dispatcher
/// claim attempts on phantom availability. This test pins the
/// invariants at every steady state across the lifecycle paths the
/// production runtime exercises: enqueue, claim (with priority aging),
/// cancel of an available row, and the canonical-side
/// `awa.insert_job_compat` / `awa.delete_job_compat` paths.
///
/// At every checkpoint:
///   - `store.queue_counts(...).available` (public API) ==
///     `count(*) FROM ready_entries WHERE lane_seq >= claim_cursor`
///     anti-joined with `ready_tombstones`
///   - `sum(enqueue_cursor - claim_cursor)` (hot-path approximation)
///     `>= scan` (never under-counts)
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_available_count_matches_ready_entries_scan() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_avail_count_drift";
    let schema = "awa_qs_avail_count_drift";
    let store = create_store(&pool, schema).await;

    async fn assert_all_three_agree(
        pool: &sqlx::PgPool,
        store: &QueueStorage,
        queue: &str,
        checkpoint: &str,
    ) {
        let schema = store.schema();
        // Ground-truth scan — same available-row predicate as the exact API.
        let scan: i64 = sqlx::query_scalar(&format!(
            "SELECT count(*)::bigint
             FROM {schema}.ready_entries AS ready
             JOIN {schema}.queue_claim_heads AS claims
               ON claims.queue = ready.queue
              AND claims.priority = ready.priority
              AND claims.enqueue_shard = ready.enqueue_shard
             WHERE ready.queue = $1
               AND ready.lane_seq >= {schema}.sequence_next_value(claims.seq_name)
               AND NOT EXISTS (
                   SELECT 1
                   FROM {schema}.ready_tombstones AS tomb
                   WHERE tomb.ready_slot = ready.ready_slot
                     AND tomb.ready_generation = ready.ready_generation
                     AND tomb.queue = ready.queue
                     AND tomb.priority = ready.priority
                     AND tomb.enqueue_shard = ready.enqueue_shard
                     AND tomb.lane_seq = ready.lane_seq
               )"
        ))
        .bind(queue)
        .fetch_one(pool)
        .await
        .expect("Failed to run legacy ready_entries scan");

        // There are two available-count formulations and they only
        // agree when no admin DELETE has punched a gap between
        // claim_cursor and enqueue_cursor:
        //
        // - Hot-path signal (queue_claimer_signal): cheap derived
        //   `sum(enqueue_cursor - claim_cursor)`. Two PK reads per lane.
        //   Tolerates transient over-counts after admin DELETEs of
        //   non-head lanes and in-flight sequence reservations.
        // - Admin API (queue_counts): exact, via a scan over
        //   ready_entries with `lane_seq >= claim_cursor`. Same
        //   predicate as the ground-truth scan below.
        //
        // The test pins API == scan (the admin contract) and only
        // asserts a never-undercount invariant on the hot-path
        // approximation, which is allowed to drift up by the number
        // of mid-ring deletes since the last claim on that lane.
        let derived_approx: i64 = sqlx::query_scalar(&format!(
            "SELECT COALESCE(
                sum(GREATEST(
                    {schema}.sequence_next_value(qe.seq_name)
                        - {schema}.sequence_next_value(qc.seq_name),
                    0
                )),
                0
            )::bigint
             FROM {schema}.queue_enqueue_heads AS qe
             JOIN {schema}.queue_claim_heads AS qc
               ON qc.queue = qe.queue
              AND qc.priority = qe.priority
              AND qc.enqueue_shard = qe.enqueue_shard
             WHERE qe.queue = $1"
        ))
        .bind(queue)
        .fetch_one(pool)
        .await
        .expect("Failed to read derived available count");
        assert!(
            derived_approx >= scan,
            "[{checkpoint}] derived hot-path count must never under-count vs scan: scan={scan} derived={derived_approx}"
        );

        let api = store
            .queue_counts(pool, queue)
            .await
            .expect("Failed to call queue_counts")
            .available;

        assert_eq!(
            scan, api,
            "[{checkpoint}] queue_counts API diverged from the legacy scan: scan={scan} api={api}"
        );
    }

    // ── checkpoint 1: empty ──────────────────────────────────────────
    assert_all_three_agree(&pool, &store, queue, "empty").await;

    // ── checkpoint 2: enqueue 20 ─────────────────────────────────────
    store
        .enqueue_batch(&pool, queue, 2, 20)
        .await
        .expect("Failed to enqueue priority=2 jobs");
    assert_all_three_agree(&pool, &store, queue, "after enqueue 20 @ p2").await;

    // ── checkpoint 3: claim 5 (no aging) ─────────────────────────────
    let claimed = store
        .claim_runtime_batch_with_aging_for_instance(
            &pool,
            queue,
            5,
            Duration::ZERO,
            Duration::ZERO,
            Uuid::new_v4(),
            4,
            Duration::from_secs(3),
            Duration::from_millis(500),
        )
        .await
        .expect("Failed to claim 5 jobs without aging");
    assert_eq!(claimed.len(), 5);
    assert_all_three_agree(&pool, &store, queue, "after claim 5 @ p2 no-aging").await;

    // ── checkpoint 4: enqueue another 10 at a different priority ─────
    store
        .enqueue_batch(&pool, queue, 5, 10)
        .await
        .expect("Failed to enqueue priority=5 jobs");
    assert_all_three_agree(&pool, &store, queue, "after enqueue 10 @ p5").await;

    // ── checkpoint 5: cancel an available row ────────────────────────
    // Pick a still-available job at priority 2 and cancel it.
    let candidate: i64 = sqlx::query_scalar(&format!(
        "SELECT job_id
         FROM {schema}.ready_entries AS ready
         JOIN {schema}.queue_claim_heads AS claims
           ON claims.queue = ready.queue
          AND claims.priority = ready.priority
          AND claims.enqueue_shard = ready.enqueue_shard
         WHERE ready.queue = $1
           AND ready.priority = 2
           AND ready.lane_seq >= {schema}.sequence_next_value(claims.seq_name)
         ORDER BY ready.lane_seq ASC
         LIMIT 1"
    ))
    .bind(queue)
    .fetch_one(&pool)
    .await
    .expect("Failed to pick a candidate job for cancellation");
    let cancelled = store
        .cancel_job(&pool, candidate)
        .await
        .expect("Failed to cancel ready job");
    assert!(cancelled.is_some());
    assert_all_three_agree(&pool, &store, queue, "after cancel 1 @ p2").await;

    // ── checkpoint 6: claim 3 with priority aging on ─────────────────
    // The interval is large (10s) so aging won't actually bump anything
    // within the test's wall-clock window — the point is to take the
    // aging branch in claim_ready_runtime where v_lane_priority is set
    // from claims.priority (the row's stored lane), not the
    // effective_priority computed from elapsed run_at. The counter
    // decrement must target the original lane priority regardless of
    // aging promotion.
    let aged = store
        .claim_runtime_batch_with_aging_for_instance(
            &pool,
            queue,
            3,
            Duration::ZERO,
            Duration::from_secs(10),
            Uuid::new_v4(),
            4,
            Duration::from_secs(3),
            Duration::from_millis(500),
        )
        .await
        .expect("Failed to claim with aging on");
    assert!(!aged.is_empty(), "expected at least one aged claim");
    assert_all_three_agree(&pool, &store, queue, "after claim 3 with aging").await;

    // ── checkpoint 7: canonical-side insert_job_compat ───────────────
    // Routes through awa.insert_job_compat → queue_storage runtime
    // insert. Verifies the canonical compat insert path also
    // increments the counter (v012 SQL maintains it there).
    sqlx::query(
        "SELECT * FROM awa.insert_job_compat(
            'compat_kind', $1, '{}'::jsonb, 'available'::awa.job_state,
            2::smallint, 25::smallint, NULL::timestamptz,
            '{}'::jsonb, ARRAY[]::text[],
            NULL::bytea, NULL::text::bit(8)
        )",
    )
    .bind(queue)
    .execute(&pool)
    .await
    .expect("Failed to insert via canonical compat path");
    assert_all_three_agree(&pool, &store, queue, "after canonical insert_job_compat").await;

    // ── checkpoint 8: canonical-side delete_job_compat ───────────────
    // Same compat route in reverse. The SQL function cannot safely move the
    // non-transactional claim sequence before its caller's transaction commits,
    // so this pins the exact API count and never-undercount hot-path contract.
    let compat_id: i64 = sqlx::query_scalar(&format!(
        "SELECT job_id
         FROM {schema}.ready_entries
         WHERE queue = $1 AND kind = 'compat_kind'
         ORDER BY lane_seq DESC
         LIMIT 1"
    ))
    .bind(queue)
    .fetch_one(&pool)
    .await
    .expect("Failed to find compat job");
    sqlx::query("SELECT awa.delete_job_compat($1)")
        .bind(compat_id)
        .execute(&pool)
        .await
        .expect("Failed to call delete_job_compat");
    assert_all_three_agree(&pool, &store, queue, "after canonical delete_job_compat").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_queue_counts_and_claims_aggregate_across_stripes() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_striped_counts";
    let schema = "awa_qs_striped_counts";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            queue_stripe_count: 4,
            ..Default::default()
        },
    )
    .await;
    assert_eq!(store.queue_stripe_count(), 4);

    store
        .enqueue_batch(&pool, queue, 1, 8)
        .await
        .expect("Failed to enqueue striped jobs");

    let physical_queues: Vec<String> = sqlx::query_scalar(&format!(
        r#"
        SELECT DISTINCT queue
        FROM {schema}.ready_entries
        ORDER BY queue
        "#
    ))
    .fetch_all(&pool)
    .await
    .expect("Failed to read physical stripe queues");
    assert!(
        physical_queues.len() > 1,
        "expected jobs to span multiple physical queues, got {physical_queues:?}"
    );
    assert!(
        physical_queues
            .iter()
            .all(|physical_queue| physical_queue.starts_with(&format!("{queue}#"))),
        "expected physical striped queue names, got {physical_queues:?}"
    );

    let counts = store
        .queue_counts(&pool, queue)
        .await
        .expect("Failed to aggregate queue counts across stripes");
    assert_eq!(counts.available, 8);
    assert_eq!(counts.running, 0);
    assert_eq!(counts.terminal, 0);

    let claimed = store
        .claim_batch(&pool, queue, 8)
        .await
        .expect("Failed to claim striped logical queue");
    assert_eq!(claimed.len(), 8);
    assert!(
        claimed
            .iter()
            .all(|entry| entry.queue.starts_with(&format!("{queue}#"))),
        "expected physical striped queue names on claimed entries: {claimed:?}"
    );

    let counts_after = store
        .queue_counts(&pool, queue)
        .await
        .expect("Failed to read queue counts after striped claim");
    assert_eq!(counts_after.available, 0);
}

/// `queue_counts_fast` is an index-only depth probe intended for
/// high-cadence pollers (admin dashboards, depth-target producers,
/// soak observability). It returns the same shape as `queue_counts`
/// but skips two expensive scans:
///
/// - `count(*) FROM done_entries WHERE queue=$1` — replaced by a sum
///   over `queue_terminal_rollups.pruned_completed_count`, which only
///   reflects rows that have already been rolled up.
/// - `count(*) FROM lease_claims WHERE queue=$1 AND NOT EXISTS (...)`
///   — replaced by `count(*) FROM leases WHERE queue=$1 AND state =
///   'running'`, which omits receipt-plane claims that have not
///   materialised a lease row.
///
/// Under steady state (empty leases table + nothing live in
/// done_entries) the fast variant agrees with the exact variant on
/// `available` and `running`. The exact variant's `completed` is the
/// authority; the fast variant under-counts by the live (un-rolled-up)
/// done_entries segment, which is documented and acceptable for the
/// observability use case.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_queue_counts_fast_matches_exact_on_steady_state() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_counts_fast_steady";
    let schema = "awa_qs_counts_fast_steady";
    let store = create_store(&pool, schema).await;

    // Empty queue: both variants must agree on every field.
    let empty_fast = store
        .queue_counts_fast(&pool, queue)
        .await
        .expect("queue_counts_fast on empty queue");
    let empty_exact = store
        .queue_counts(&pool, queue)
        .await
        .expect("queue_counts on empty queue");
    assert_eq!(empty_fast.available, 0);
    assert_eq!(empty_fast.running, 0);
    assert_eq!(empty_fast.terminal, 0);
    assert_eq!(empty_fast.available, empty_exact.available);
    assert_eq!(empty_fast.running, empty_exact.running);
    assert_eq!(empty_fast.terminal, empty_exact.terminal);

    // Available rows present: both variants agree.
    store
        .enqueue_batch(&pool, queue, 1, 5)
        .await
        .expect("Failed to enqueue jobs");
    let with_available_fast = store
        .queue_counts_fast(&pool, queue)
        .await
        .expect("queue_counts_fast with rows available");
    let with_available_exact = store
        .queue_counts(&pool, queue)
        .await
        .expect("queue_counts with rows available");
    assert_eq!(with_available_fast.available, 5);
    assert_eq!(
        with_available_fast.available,
        with_available_exact.available
    );
    assert_eq!(with_available_fast.running, with_available_exact.running);

    // Claim the rows (lease-materialisation path; no receipt-plane
    // divergence with `lease_claim_receipts: false` from create_store).
    let claimed = store
        .claim_batch(&pool, queue, 5)
        .await
        .expect("Failed to claim");
    assert_eq!(claimed.len(), 5);
    let running_fast = store
        .queue_counts_fast(&pool, queue)
        .await
        .expect("queue_counts_fast with rows running");
    let running_exact = store
        .queue_counts(&pool, queue)
        .await
        .expect("queue_counts with rows running");
    assert_eq!(running_fast.running, 5);
    assert_eq!(running_fast.running, running_exact.running);
    assert_eq!(running_fast.available, running_exact.available);

    // Complete the rows so they land in done_entries. At this point
    // queue_counts (exact) sees them via the live_terminal CTE; the
    // fast variant under-counts because rollups haven't absorbed the
    // segment yet. That divergence is documented and intentional.
    let completed_count = store
        .complete_batch(&pool, &claimed)
        .await
        .expect("Failed to complete");
    assert_eq!(completed_count, 5);
    let pre_prune_fast = store
        .queue_counts_fast(&pool, queue)
        .await
        .expect("queue_counts_fast pre-prune");
    let pre_prune_exact = store
        .queue_counts(&pool, queue)
        .await
        .expect("queue_counts pre-prune");
    assert_eq!(pre_prune_exact.terminal, 5);
    assert_eq!(
        pre_prune_fast.terminal, 0,
        "fast under-counts pre-prune because live done_entries aren't \
         in the rollup yet (documented behaviour)"
    );

    // Rotate + prune the now-completed slot. After prune,
    // queue_terminal_rollups.pruned_completed_count absorbs the
    // live segment and the fast and exact variants should agree.
    match store.rotate(&pool).await.expect("rotate") {
        awa_model::queue_storage::RotateOutcome::Rotated { .. } => {}
        other => panic!("expected Rotated, got {other:?}"),
    }
    match prune_retrying_blocked(&store, &pool, Duration::ZERO, 0).await {
        awa_model::queue_storage::PruneOutcome::Pruned { .. } => {}
        other => panic!("expected Pruned, got {other:?}"),
    }
    let post_prune_fast = store
        .queue_counts_fast(&pool, queue)
        .await
        .expect("queue_counts_fast post-prune");
    let post_prune_exact = store
        .queue_counts(&pool, queue)
        .await
        .expect("queue_counts post-prune");
    assert_eq!(post_prune_exact.terminal, 5);
    assert_eq!(
        post_prune_fast.terminal, 5,
        "fast must match exact once the segment has rolled up"
    );
    assert_eq!(post_prune_fast.terminal, post_prune_exact.terminal);
}

/// ADR-026 invariant: wide terminal insert paths append positive
/// `queue_terminal_count_deltas` rows so that folded live counts plus pending
/// deltas equals the `done_entries` cardinality. Compact receipt completions
/// are counted directly from retained `receipt_completion_batches` instead.
///
/// The test exercises both insert paths:
/// - `insert_done_rows_tx` via `complete_batch` on the lease-materialisation
///   path (default `create_store` builds the store without the receipt
///   fast-complete candidate set).
/// - the fused receipt fast path's compact batch counting is exercised in
///   `test_queue_terminal_live_counts_matches_terminal_jobs_via_receipt_fast_path`
///   below.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_terminal_live_counts_matches_done_entries_via_insert_helper() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_terminal_live_counts_helper";
    let schema = "awa_qs_terminal_live_counts_helper";
    let store = create_store(&pool, schema).await;

    assert_eq!(
        terminal_counter_sum(&pool, schema, queue).await,
        done_entries_count(&pool, schema, queue).await,
        "invariant holds on empty queue"
    );

    store
        .enqueue_batch(&pool, queue, 1, 7)
        .await
        .expect("enqueue");
    let claimed = store.claim_batch(&pool, queue, 7).await.expect("claim");
    assert_eq!(claimed.len(), 7);
    let completed = store
        .complete_batch(&pool, &claimed)
        .await
        .expect("complete");
    assert_eq!(completed, 7);

    let live_sum = live_count_sum(&pool, schema, queue).await;
    let delta_sum = terminal_delta_sum(&pool, schema, queue).await;
    let terminal_sum = terminal_counter_sum(&pool, schema, queue).await;
    let done_count = done_entries_count(&pool, schema, queue).await;
    assert_eq!(done_count, 7);
    assert_eq!(
        live_sum, 0,
        "hot completion path must not update folded counters"
    );
    assert_eq!(delta_sum, 7, "hot completion path appends pending deltas");
    assert_eq!(
        terminal_sum, done_count,
        "folded counters plus deltas must equal done_entries cardinality"
    );

    // A second completion batch on the same queue must accumulate, not
    // replace.
    store
        .enqueue_batch(&pool, queue, 1, 3)
        .await
        .expect("enqueue 2");
    let claimed2 = store.claim_batch(&pool, queue, 3).await.expect("claim 2");
    store
        .complete_batch(&pool, &claimed2)
        .await
        .expect("complete 2");
    let live_sum = live_count_sum(&pool, schema, queue).await;
    let delta_sum = terminal_delta_sum(&pool, schema, queue).await;
    let terminal_sum = terminal_counter_sum(&pool, schema, queue).await;
    let done_count = done_entries_count(&pool, schema, queue).await;
    assert_eq!(done_count, 10);
    assert_eq!(
        live_sum, 0,
        "folded counter remains untouched before rollup"
    );
    assert_eq!(delta_sum, 10, "delta ledger accumulates across batches");
    assert_eq!(
        terminal_sum, done_count,
        "exact counter accumulates across batches"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_terminal_live_counts_matches_terminal_jobs_via_receipt_fast_path() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_terminal_live_counts_fast";
    let schema = "awa_qs_terminal_live_counts_fast";
    // lease_claim_receipts: true makes the receipt fast-complete path
    // available (assuming the claimed jobs are otherwise eligible —
    // see Self::receipt_fast_complete_candidate).
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: schema.to_string(),
            lease_claim_receipts: true,
            ..Default::default()
        },
    )
    .await;

    store
        .enqueue_batch(&pool, queue, 1, 5)
        .await
        .expect("enqueue");
    let claimed = store
        .claim_runtime_batch(&pool, queue, 5, std::time::Duration::from_secs(30))
        .await
        .expect("claim");

    // Guard the test against silent fast-path elision: if anything in
    // `receipt_fast_complete_candidate`'s eligibility ever changes (or
    // if `enqueue_batch` starts producing jobs with metadata/tags/
    // unique_keys that disqualify the fast path), this assertion fails
    // loudly so the counter wiring stays under test. Without it, a
    // future regression could silently fall through to
    // `complete_claimed_batch` (which routes via `insert_done_rows_tx`)
    // and the fused-CTE counter_upsert stage would go untested.
    for entry in &claimed {
        assert!(
            entry.claim.lease_claim_receipt,
            "test setup must drive the receipt fast path: \
             entry has lease_claim_receipt={}",
            entry.claim.lease_claim_receipt
        );
        assert!(
            entry.job.unique_key.is_none()
                && entry.job.tags.is_empty()
                && entry.job.errors.as_ref().is_none_or(Vec::is_empty),
            "test setup must satisfy receipt_fast_complete_candidate: \
             unique_key.is_none={}, tags.empty={}, errors.empty={}",
            entry.job.unique_key.is_none(),
            entry.job.tags.is_empty(),
            entry.job.errors.as_ref().is_none_or(Vec::is_empty),
        );
    }

    let completed = store
        .complete_runtime_batch(&pool, &claimed)
        .await
        .expect("complete");
    assert_eq!(completed.len(), 5);
    let live_sum = live_count_sum(&pool, schema, queue).await;
    let delta_sum = terminal_delta_sum(&pool, schema, queue).await;
    let terminal_sum = terminal_counter_sum(&pool, schema, queue).await;
    let done_count = done_entries_count(&pool, schema, queue).await;
    let terminal_count = completed_terminal_count(&pool, &store, queue).await;
    assert_eq!(
        done_count, 0,
        "receipt fast path must avoid wide completed done_entries rows"
    );
    assert_eq!(terminal_count, 5);
    assert_eq!(
        receipt_completion_batch_count(&pool, &store, queue).await,
        1
    );
    assert_eq!(
        lease_claim_closure_count(&pool, &store).await,
        0,
        "compact successful completions must not write per-job closure rows"
    );
    assert_eq!(
        lease_claim_closure_batch_count(&pool, &store).await,
        1,
        "compact successful completions must write one claim-closure batch"
    );
    assert_eq!(
        open_receipt_claim_count(&pool, &store).await,
        0,
        "compact receipt batch must close the claim logically"
    );
    assert_eq!(
        live_sum, 0,
        "fused receipt fast path must not update folded counters"
    );
    assert_eq!(
        delta_sum, 0,
        "fused receipt fast path must not append derived terminal-count deltas"
    );
    assert_eq!(
        terminal_delta_row_count(&pool, schema, queue).await,
        0,
        "compact receipt completion should not write count-delta rows"
    );
    assert_eq!(
        terminal_sum, 0,
        "folded counters plus deltas track done_entries only for compact receipt completions"
    );
    assert_eq!(
        store
            .queue_counts(&pool, queue)
            .await
            .expect("exact counts")
            .terminal,
        terminal_count,
        "exact public terminal count must include retained compact receipt batches"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_compact_receipt_completion_is_idempotent_without_closure_rows() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_compact_receipt_idempotent";
    let schema = "awa_qs_compact_receipt_idempotent";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: schema.to_string(),
            lease_claim_receipts: true,
            ..Default::default()
        },
    )
    .await;

    store
        .enqueue_batch(&pool, queue, 1, 1)
        .await
        .expect("enqueue");
    let claimed = store
        .claim_runtime_batch(&pool, queue, 1, Duration::ZERO)
        .await
        .expect("claim");
    assert_eq!(claimed.len(), 1);
    assert!(claimed[0].claim.lease_claim_receipt);
    let receipt_id = claimed[0]
        .claim
        .receipt_id
        .expect("receipt-backed claims must carry receipt_id");

    let claimed_a = claimed.clone();
    let claimed_b = claimed.clone();
    let (first, second) = tokio::join!(
        store.complete_runtime_batch(&pool, &claimed_a),
        store.complete_runtime_batch(&pool, &claimed_b)
    );
    let first = first.expect("first complete");
    let second = second.expect("second complete");
    assert_eq!(
        first.len() + second.len(),
        1,
        "duplicate compact completions must have a single winner"
    );
    assert_eq!(
        lease_claim_closure_count(&pool, &store).await,
        0,
        "idempotent compact success must not rely on explicit closure rows"
    );
    assert_eq!(
        lease_claim_closure_batch_count(&pool, &store).await,
        1,
        "idempotent compact success should keep one claim-closure batch"
    );
    let closure_batch_segment: (i32, i64, i32) = sqlx::query_as(&format!(
        "SELECT ready_slot, ready_generation, closed_count
         FROM {schema}.lease_claim_closure_batches
         WHERE claim_slot = $1"
    ))
    .bind(claimed[0].claim.claim_slot)
    .fetch_one(&pool)
    .await
    .expect("read compact closure batch segment metadata");
    assert_eq!(
        closure_batch_segment,
        (
            claimed[0].claim.ready_slot,
            claimed[0].claim.ready_generation,
            1
        ),
        "compact closure batches must carry ready segment metadata for prune count proofs"
    );
    let closure_receipt_ids: Vec<i64> = sqlx::query_scalar(&format!(
        "SELECT receipt_ids
         FROM {schema}.lease_claim_closure_batches
         WHERE claim_slot = $1"
    ))
    .bind(claimed[0].claim.claim_slot)
    .fetch_one(&pool)
    .await
    .expect("read compact closure receipt ids");
    assert_eq!(
        closure_receipt_ids,
        vec![receipt_id],
        "compact completion should close the exact receipt identity returned by claim"
    );
    assert_eq!(
        receipt_completion_batch_count(&pool, &store, queue).await,
        1,
        "duplicate completion must not create duplicate compact batches"
    );
    assert_eq!(completed_terminal_count(&pool, &store, queue).await, 1);
    assert_eq!(terminal_delta_sum(&pool, schema, queue).await, 0);
    assert_eq!(
        terminal_delta_row_count(&pool, schema, queue).await,
        0,
        "duplicate compact completion must not write terminal-count deltas"
    );
    assert_eq!(open_receipt_claim_count(&pool, &store).await, 0);
}

/// ADR-026: every terminal-delete path keeps the exact counter invariant tight
/// by appending negative terminal-count deltas.
/// Exercises retry-from-terminal (`retry_job_tx`), single DLQ move
/// (`move_failed_to_dlq`), bulk DLQ move (`bulk_move_failed_to_dlq`),
/// and discard (`discard_failed_by_kind`). The invariant
/// `SUM(live_terminal_count) + SUM(terminal_delta) == count(*) FROM done_entries`
/// must hold after each operation.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_terminal_live_counts_decrement_on_terminal_delete_paths() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_terminal_live_counts_delete";
    let schema = "awa_qs_terminal_live_counts_delete";
    let store = create_store(&pool, schema).await;

    // Seed a known terminal population: 3 completed, 3 failed, 3 cancelled,
    // direct SQL into done_entries with matching counter rows. Going through
    // claim/complete would also work but adds noise; the writer paths are
    // already tested above. Here we want to focus the test on delete-path
    // decrements.
    seed_terminal_rows(&pool, schema, queue, "completed", 3).await;
    seed_terminal_rows(&pool, schema, queue, "failed", 3).await;
    seed_terminal_rows(&pool, schema, queue, "cancelled", 3).await;

    let live_sum = live_count_sum(&pool, schema, queue).await;
    let done_count = done_entries_count(&pool, schema, queue).await;
    assert_eq!(done_count, 9);
    assert_eq!(live_sum, done_count, "invariant after seeding terminals");

    // 1. Single DLQ move: pick one failed job and move it.
    let failed_job_id = first_failed_job_id(&pool, schema, queue).await;
    store
        .move_failed_to_dlq(&pool, failed_job_id, "manual-test")
        .await
        .expect("move_failed_to_dlq");
    assert_invariant_holds(&pool, schema, queue, "after move_failed_to_dlq").await;

    // 2. Bulk DLQ move: drain all remaining failed rows. Seeded 3
    //    `failed` rows; the single move in step 1 removed one, so 2
    //    remain. Exact assertion catches a silent no-op on the
    //    single-move path (which would make bulk pick up all 3 and
    //    still leave the invariant balanced).
    let moved = store
        .bulk_move_failed_to_dlq(&pool, None, Some(queue), "bulk-test")
        .await
        .expect("bulk_move_failed_to_dlq");
    assert_eq!(
        moved, 2,
        "expected exactly 2 failed rows to remain after step 1"
    );
    assert_invariant_holds(&pool, schema, queue, "after bulk_move_failed_to_dlq").await;

    // 3. Discard: seed fresh failed rows of a unique kind, then
    //    `discard_failed_by_kind`. We use a unique kind for this seeding
    //    to scope the discard precisely.
    seed_terminal_rows_with_kind(&pool, schema, queue, "failed", "discard_kind", 4).await;
    assert_invariant_holds(&pool, schema, queue, "after reseed before discard").await;
    let discarded = store
        .discard_failed_by_kind(&pool, "discard_kind")
        .await
        .expect("discard_failed_by_kind");
    assert_eq!(discarded, 4, "discard should remove the 4 seeded rows");
    assert_invariant_holds(&pool, schema, queue, "after discard_failed_by_kind").await;

    // 4. Retry-from-terminal: pick a seeded cancelled row and retry it.
    //    retry_job_tx deletes the terminal row and inserts a fresh ready
    //    row.
    let cancelled_job_id = first_cancelled_job_id(&pool, schema, queue).await;
    let retried = store
        .retry_job(&pool, cancelled_job_id)
        .await
        .expect("retry_job");
    assert!(retried.is_some(), "retry_job should succeed for cancelled");
    assert_invariant_holds(&pool, schema, queue, "after retry_job from terminal").await;
}

const DONE_BIND_LIMIT_READY_ROWS: i64 = 5_000;
const DONE_BIND_LIMIT_SYNTHETIC_ROWS: i64 = 4_000;
const DLQ_BIND_LIMIT_ROWS: i64 = 4_000;

async fn claim_leased_jobs(
    pool: &sqlx::PgPool,
    store: &QueueStorage,
    queue: &str,
    count: i64,
) -> Vec<(i64, i64)> {
    store
        .enqueue_batch(pool, queue, 1, count)
        .await
        .expect("enqueue");
    let claimed = store
        .claim_runtime_batch(pool, queue, count, Duration::from_secs(30))
        .await
        .expect("claim");
    assert_eq!(claimed.len(), count as usize, "claim must return every job");
    claimed
        .iter()
        .map(|entry| (entry.job.id, entry.job.run_lease))
        .collect()
}

async fn assert_completed_done_rows(
    pool: &sqlx::PgPool,
    schema: &str,
    queue: &str,
    completions: &[(i64, i64)],
) {
    assert_eq!(
        done_entries_count(pool, schema, queue).await,
        completions.len() as i64
    );
    let completed: i64 = sqlx::query_scalar(&format!(
        "SELECT count(*)::bigint FROM {schema}.done_entries WHERE queue = $1 AND state = 'completed'"
    ))
    .bind(queue)
    .fetch_one(pool)
    .await
    .expect("count completed done_entries");
    assert_eq!(completed, completions.len() as i64);
    let mut persisted: Vec<(i64, i64)> = sqlx::query_as(&format!(
        "SELECT job_id, run_lease FROM {schema}.done_entries WHERE queue = $1"
    ))
    .bind(queue)
    .fetch_all(pool)
    .await
    .expect("load completed done_entries");
    persisted.sort_unstable();
    let mut expected = completions.to_vec();
    expected.sort_unstable();
    assert_eq!(persisted, expected);
    let leases: i64 = sqlx::query_scalar(&format!(
        "SELECT count(*)::bigint FROM {schema}.leases WHERE queue = $1"
    ))
    .bind(queue)
    .fetch_one(pool)
    .await
    .expect("count leases");
    assert_eq!(leases, 0, "completion must delete every lease");
    assert_invariant_holds(pool, schema, queue, "after batch completion").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_complete_batch_exceeding_bind_parameter_limit() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_bind_limit_complete_ready";
    let schema = "awa_qs_bind_limit_complete_ready";
    let store = create_store(&pool, schema).await;

    let completions = claim_leased_jobs(&pool, &store, queue, DONE_BIND_LIMIT_READY_ROWS).await;
    let mut tx = pool.begin().await.expect("begin");
    let completed = store
        .complete_job_batch_by_id_in_tx(&mut tx, &completions)
        .await
        .expect("ready-backed completion above the 65,535 bind-parameter limit should succeed");
    tx.commit().await.expect("commit");

    assert_eq!(completed.len(), completions.len());
    assert_completed_done_rows(&pool, schema, queue, &completions).await;
}

/// A running lease with a negative `lane_seq` is written as a self-contained
/// (synthetic) done row. No public path produces one for a multi-row batch, so
/// the lane sequence of the claimed rows is negated in place.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_complete_synthetic_batch_exceeding_bind_parameter_limit() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_bind_limit_complete_synthetic";
    let schema = "awa_qs_bind_limit_complete_synthetic";
    let store = create_store(&pool, schema).await;

    let completions = claim_leased_jobs(&pool, &store, queue, DONE_BIND_LIMIT_SYNTHETIC_ROWS).await;
    for table in ["ready_entries", "leases"] {
        sqlx::query(&format!(
            "UPDATE {schema}.{table} SET lane_seq = -lane_seq - 1 WHERE queue = $1"
        ))
        .bind(queue)
        .execute(&pool)
        .await
        .expect("negate lane_seq");
    }

    let mut tx = pool.begin().await.expect("begin");
    let completed = store
        .complete_job_batch_by_id_in_tx(&mut tx, &completions)
        .await
        .expect("synthetic completion above the 65,535 bind-parameter limit should succeed");
    tx.commit().await.expect("commit");

    assert_eq!(completed.len(), completions.len());
    assert_completed_done_rows(&pool, schema, queue, &completions).await;
    let self_contained: i64 = sqlx::query_scalar(&format!(
        "SELECT count(*)::bigint FROM {schema}.done_entries \
         WHERE queue = $1 AND lane_seq < 0 AND args IS NOT NULL AND max_attempts IS NOT NULL"
    ))
    .bind(queue)
    .fetch_one(&pool)
    .await
    .expect("count synthetic done rows");
    assert_eq!(self_contained, completions.len() as i64);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_bulk_move_failed_to_dlq_exceeding_bind_parameter_limit() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_bind_limit_bulk_dlq";
    let schema = "awa_qs_bind_limit_bulk_dlq";
    let store = create_store(&pool, schema).await;

    seed_terminal_rows(&pool, schema, queue, "failed", DLQ_BIND_LIMIT_ROWS).await;
    seed_terminal_rows(&pool, schema, queue, "completed", 3).await;
    sqlx::query(&format!(
        "UPDATE {schema}.done_entries SET run_lease = job_id WHERE queue = $1 AND state = 'failed'"
    ))
    .bind(queue)
    .execute(&pool)
    .await
    .expect("give each failed row its own run_lease");

    let moved = store
        .bulk_move_failed_to_dlq(&pool, None, Some(queue), "bind-limit")
        .await
        .expect("bulk DLQ move above the 65,535 bind-parameter limit should succeed");
    assert_eq!(moved, DLQ_BIND_LIMIT_ROWS as u64);

    let dlq_count: i64 = sqlx::query_scalar(&format!(
        "SELECT count(*)::bigint FROM {schema}.dlq_entries WHERE queue = $1 AND dlq_reason = 'bind-limit'"
    ))
    .bind(queue)
    .fetch_one(&pool)
    .await
    .expect("count dlq_entries");
    assert_eq!(dlq_count, DLQ_BIND_LIMIT_ROWS);
    let kept_run_lease: i64 = sqlx::query_scalar(&format!(
        "SELECT count(*)::bigint FROM {schema}.dlq_entries WHERE queue = $1 AND dlq_reason = 'bind-limit' AND original_run_lease = job_id"
    ))
    .bind(queue)
    .fetch_one(&pool)
    .await
    .expect("count dlq_entries keeping their run_lease");
    assert_eq!(kept_run_lease, DLQ_BIND_LIMIT_ROWS);
    let failed_left: i64 = sqlx::query_scalar(&format!(
        "SELECT count(*)::bigint FROM {schema}.done_entries WHERE queue = $1 AND state = 'failed'"
    ))
    .bind(queue)
    .fetch_one(&pool)
    .await
    .expect("count failed done_entries");
    assert_eq!(failed_left, 0);
    assert_eq!(done_entries_count(&pool, schema, queue).await, 3);
    assert_invariant_holds(&pool, schema, queue, "after bulk DLQ move").await;
}

/// ADR-026: prune folds terminal rows into queue_terminal_rollups and clears
/// the slot's folded counter and pending delta rows, keeping exact counts
/// intact across rotate + prune even if the async rollup has not run.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_terminal_live_counts_prune_folds_into_rollups() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_terminal_live_counts_prune";
    let schema = "awa_qs_terminal_live_counts_prune";
    let store = create_store(&pool, schema).await;

    store
        .enqueue_batch(&pool, queue, 1, 5)
        .await
        .expect("enqueue");
    let claimed = store.claim_batch(&pool, queue, 5).await.expect("claim");
    store
        .complete_batch(&pool, &claimed)
        .await
        .expect("complete");

    assert_eq!(done_entries_count(&pool, schema, queue).await, 5);
    assert_eq!(
        live_count_sum(&pool, schema, queue).await,
        0,
        "folded counter is untouched before async rollup"
    );
    assert_eq!(
        terminal_delta_sum(&pool, schema, queue).await,
        5,
        "pending deltas hold exact terminal count before rollup"
    );

    match store.rotate(&pool).await.expect("rotate") {
        awa_model::queue_storage::RotateOutcome::Rotated { .. } => {}
        other => panic!("expected Rotated, got {other:?}"),
    }
    match prune_retrying_blocked(&store, &pool, Duration::ZERO, 0).await {
        awa_model::queue_storage::PruneOutcome::Pruned { .. } => {}
        other => panic!("expected Pruned, got {other:?}"),
    }

    // After prune:
    // - done_entries for this queue is empty (partition truncated)
    // - queue_terminal_live_counts has no rows for this slot
    // - queue_terminal_count_deltas has no rows for this slot
    // - queue_terminal_rollups.pruned_completed_count absorbed the 5
    assert_eq!(done_entries_count(&pool, schema, queue).await, 0);
    assert_eq!(
        live_count_sum(&pool, schema, queue).await,
        0,
        "live counter for the pruned slot must be cleared"
    );
    assert_eq!(
        terminal_delta_sum(&pool, schema, queue).await,
        0,
        "pending deltas for the pruned slot must be truncated"
    );
    let rollup: i64 = sqlx::query_scalar::<_, i64>(&format!(
        "SELECT COALESCE(SUM(pruned_completed_count), 0)::bigint \
         FROM {schema}.queue_terminal_rollups WHERE queue = $1"
    ))
    .bind(queue)
    .fetch_one(&pool)
    .await
    .expect("rollup sum");
    assert_eq!(rollup, 5, "rollup absorbed the pruned slot's counter");
}

/// #337: prune re-homes failed terminal rows inside the retention floor
/// into the live `done_entries` segment as self-contained wide rows
/// (still retryable, exact counts intact), while failed rows past the
/// floor fold into `queue_terminal_rollups.pruned_failed_count` and
/// non-failed terminals fold into `pruned_completed_count`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_prune_carries_failed_rows_inside_retention_floor() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_prune_failed_retention";
    let schema = "awa_qs_prune_failed_retention";
    let store = create_store(&pool, schema).await;

    // Slot 0: one completed row, one fresh failed row (inside the
    // floor), one failed row backdated past the floor.
    let mut job_ids = Vec::new();
    for id in [1, 2, 3] {
        let job_id = enqueue_job(
            &pool,
            &store,
            &CompleteJob { id },
            InsertOpts {
                queue: queue.to_string(),
                ..Default::default()
            },
        )
        .await;
        let claimed = store
            .claim_runtime_batch(&pool, queue, 1, Duration::from_secs(30))
            .await
            .expect("claim retention-floor job");
        let claimed = claimed.into_iter().next().expect("missing claimed job");
        if id == 1 {
            store
                .complete_runtime_batch(&pool, std::slice::from_ref(&claimed))
                .await
                .expect("complete retention-floor job");
        } else {
            store
                .fail_terminal(&pool, job_id, claimed.job.run_lease, "boom", None)
                .await
                .expect("fail retention-floor job")
                .expect("running job should fail");
        }
        job_ids.push(job_id);
    }
    let carried_job_id = job_ids[1];
    let expired_job_id = job_ids[2];
    sqlx::query(&format!(
        "UPDATE {schema}.done_entries SET finalized_at = now() - interval '2 hours' \
         WHERE job_id = $1"
    ))
    .bind(expired_job_id)
    .execute(&pool)
    .await
    .expect("backdate expired failed row");

    // The soon-to-be-carried row starts narrow (ready-backed).
    let (args, max_attempts, _run_at, created_at, _payload) =
        done_body_columns(&pool, &store, carried_job_id).await;
    assert!(args.is_none(), "failed row should start ready-backed");
    assert!(max_attempts.is_none());
    assert!(created_at.is_none());

    match store.rotate(&pool).await.expect("rotate") {
        RotateOutcome::Rotated { slot: 1, .. } => {}
        other => panic!("expected Rotated {{ slot: 1 }}, got {other:?}"),
    }
    match prune_retrying_blocked(&store, &pool, Duration::from_secs(3600), 0).await {
        PruneOutcome::Pruned {
            slot: 0,
            carried_failed_rows: 1,
        } => {}
        other => panic!("expected Pruned {{ slot: 0, carried_failed_rows: 1 }}, got {other:?}"),
    }

    // The fresh failed row was carried to the live slot as a wide,
    // self-contained row; the completed and expired rows are gone.
    assert_eq!(done_entries_count(&pool, schema, queue).await, 1);
    let (carried_slot, carried_state): (i32, String) = sqlx::query_as(&format!(
        "SELECT ready_slot, state::text FROM {schema}.done_entries WHERE job_id = $1"
    ))
    .bind(carried_job_id)
    .fetch_one(&pool)
    .await
    .expect("carried row");
    assert_eq!(carried_slot, 1, "carried row must live in the current slot");
    assert_eq!(carried_state, "failed");
    let (args, max_attempts, run_at, created_at, _payload) =
        done_body_columns(&pool, &store, carried_job_id).await;
    assert!(
        args.is_some() && max_attempts.is_some() && run_at.is_some() && created_at.is_some(),
        "carried row must be widened — its ready backing row was truncated"
    );

    // Exact counts moved with the carried row (ADR-026 invariant), and
    // the rollup split the truncated rows by state.
    assert_invariant_holds(&pool, schema, queue, "after retention-floor prune").await;
    let (pruned_completed, pruned_failed): (i64, i64) = sqlx::query_as(&format!(
        "SELECT COALESCE(SUM(pruned_completed_count), 0)::bigint, \
                COALESCE(SUM(pruned_failed_count), 0)::bigint \
         FROM {schema}.queue_terminal_rollups WHERE queue = $1"
    ))
    .bind(queue)
    .fetch_one(&pool)
    .await
    .expect("rollup sums");
    assert_eq!(
        pruned_completed, 1,
        "completed row folds into the completed column"
    );
    assert_eq!(
        pruned_failed, 1,
        "expired failed row folds into the failed column"
    );

    let counts = store.queue_counts(&pool, queue).await.expect("counts");
    assert_eq!(counts.available, 0);
    assert_eq!(counts.terminal, 3, "rollups (2) + carried live row (1)");
    assert_eq!(counts.pruned_failed, 1);

    // The carried row stays retryable.
    let retried = store
        .retry_job(&pool, carried_job_id)
        .await
        .expect("retry carried job");
    assert!(
        retried.is_some(),
        "carried failed row must remain retryable"
    );
    assert_invariant_holds(&pool, schema, queue, "after retrying carried row").await;
    let counts = store.queue_counts(&pool, queue).await.expect("counts");
    assert_eq!(counts.available, 1);
    assert_eq!(counts.terminal, 2, "retry removed the carried live row");
}

/// #337: `retry_failed_by_queue` reports matched-vs-retried counts and
/// surfaces the cumulative number of failed rows pruned past the
/// retention floor; `retry_failed_by_kind` reports `None` for the
/// pruned count because rollups carry no kind dimension.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_retry_failed_outcome_surfaces_pruned_rows() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_retry_failed_outcome";
    let schema = "awa_qs_retry_failed_outcome";
    let store = create_store(&pool, schema).await;

    // Two failed rows: one fresh (inside the floor, carried by prune)
    // and one backdated past the floor (pruned for good).
    let mut job_ids = Vec::new();
    for id in [1, 2] {
        let job_id = enqueue_job(
            &pool,
            &store,
            &CompleteJob { id },
            InsertOpts {
                queue: queue.to_string(),
                ..Default::default()
            },
        )
        .await;
        let claimed = store
            .claim_runtime_batch(&pool, queue, 1, Duration::from_secs(30))
            .await
            .expect("claim retry-outcome job")
            .into_iter()
            .next()
            .expect("missing claimed job");
        store
            .fail_terminal(&pool, job_id, claimed.job.run_lease, "boom", None)
            .await
            .expect("fail retry-outcome job")
            .expect("running job should fail");
        job_ids.push(job_id);
    }
    let carried_job_id = job_ids[0];
    let expired_job_id = job_ids[1];
    sqlx::query(&format!(
        "UPDATE {schema}.done_entries SET finalized_at = now() - interval '2 hours' \
         WHERE job_id = $1"
    ))
    .bind(expired_job_id)
    .execute(&pool)
    .await
    .expect("backdate expired failed row");

    match store.rotate(&pool).await.expect("rotate") {
        RotateOutcome::Rotated { .. } => {}
        other => panic!("expected Rotated, got {other:?}"),
    }
    match prune_retrying_blocked(&store, &pool, Duration::from_secs(3600), 0).await {
        PruneOutcome::Pruned {
            carried_failed_rows: 1,
            ..
        } => {}
        other => panic!("expected Pruned with one carried row, got {other:?}"),
    }

    let outcome = admin::retry_failed_by_queue(&pool, queue)
        .await
        .expect("retry_failed_by_queue");
    assert_eq!(
        outcome.retried.len(),
        1,
        "only the carried failed row is still retryable"
    );
    assert_eq!(outcome.retried[0].id, carried_job_id);
    assert_eq!(
        outcome.matched, 1,
        "the expired row must not match the retry scan"
    );
    assert_eq!(
        outcome.pruned_failed_count,
        Some(1),
        "queue-scoped retries surface failed rows pruned past retention"
    );

    // Kind-scoped retries cannot scope the pruned count to the kind.
    let outcome = admin::retry_failed_by_kind(&pool, CompleteJob::kind())
        .await
        .expect("retry_failed_by_kind");
    assert!(
        outcome.retried.is_empty(),
        "the carried row was already retried above"
    );
    assert_eq!(outcome.matched, 0);
    assert_eq!(outcome.pruned_failed_count, None);
}

/// Bulk retry callers can pass duplicate ids (or receive duplicate ids
/// from defensive scans). Queue storage must attempt each job once so
/// `matched` reports unique jobs, not input cardinality.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_retry_jobs_by_ids_dedupes_duplicate_ids() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_retry_jobs_dedupe";
    let schema = "awa_qs_retry_jobs_dedupe";
    let store = create_store(&pool, schema).await;

    let job_id = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 1 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;
    let claimed = store
        .claim_runtime_batch(&pool, queue, 1, Duration::from_secs(30))
        .await
        .expect("claim dedupe job")
        .into_iter()
        .next()
        .expect("missing claimed job");
    store
        .fail_terminal(&pool, job_id, claimed.job.run_lease, "boom", None)
        .await
        .expect("fail dedupe job")
        .expect("running job should fail");

    let (retried, matched) = store
        .retry_jobs_by_ids(&pool, &[job_id, job_id, job_id])
        .await
        .expect("retry duplicate ids");

    assert_eq!(matched, 1, "duplicate ids count as one matched job");
    assert_eq!(retried.len(), 1, "duplicate ids retry once");
    assert_eq!(retried[0].id, job_id);
    assert_eq!(done_entries_count(&pool, schema, queue).await, 0);
    let counts = store.queue_counts(&pool, queue).await.expect("counts");
    assert_eq!(counts.available, 1);
    assert_eq!(counts.terminal, 0);
}

/// Waits until another backend in this database is blocked on a lock while
/// running a statement that contains `fragment`.
async fn wait_for_lock_waiter(pool: &sqlx::PgPool, fragment: &str) {
    let started = Instant::now();
    loop {
        let waiting: bool = sqlx::query_scalar(
            "SELECT EXISTS (
                 SELECT 1 FROM pg_stat_activity
                 WHERE datname = current_database()
                   AND pid <> pg_backend_pid()
                   AND wait_event_type = 'Lock'
                   AND query LIKE '%' || $1 || '%'
             )",
        )
        .bind(fragment)
        .fetch_one(pool)
        .await
        .expect("poll pg_stat_activity for a lock waiter");
        if waiting {
            return;
        }
        assert!(
            started.elapsed() < ci_timing::scaled_timeout(Duration::from_secs(10)),
            "no backend waited on a lock while running {fragment:?}"
        );
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Enqueues, claims and fails one job per id in `ids` on `queue`, then rotates
/// the queue ring so slot 0, which holds the failed rows, is sealed.
async fn fail_jobs_in_sealed_slot(
    pool: &sqlx::PgPool,
    store: &QueueStorage,
    queue: &str,
    ids: std::ops::Range<i64>,
) -> Vec<i64> {
    let mut job_ids = Vec::new();
    for id in ids {
        let job_id = enqueue_job(
            pool,
            store,
            &CompleteJob { id },
            InsertOpts {
                queue: queue.to_string(),
                ..Default::default()
            },
        )
        .await;
        let claimed = store
            .claim_runtime_batch(pool, queue, 1, Duration::from_secs(30))
            .await
            .expect("claim job")
            .into_iter()
            .next()
            .expect("missing claimed job");
        store
            .fail_terminal(pool, job_id, claimed.job.run_lease, "boom", None)
            .await
            .expect("fail job")
            .expect("running job should fail");
        job_ids.push(job_id);
    }
    assert!(matches!(
        store.rotate(pool).await.expect("rotate"),
        RotateOutcome::Rotated { slot: 1, .. }
    ));
    job_ids
}

/// `TRUNCATE` is not MVCC-safe: a read whose snapshot predates a prune and
/// reaches the pruned slot after the prune commits sees the slot empty, and
/// cannot see the failed row prune re-homed into the live slot either.
///
/// Holds prune after it has carried the failed row into slot 1 and truncated
/// slot 0, at the counter cleanup that follows, starts `read` so it takes its
/// snapshot and queues behind prune's slot 0 lock in the statement containing
/// `read_fragment`, then lets prune commit.
async fn read_across_failed_row_carry<T>(
    pool: &sqlx::PgPool,
    store: &QueueStorage,
    read_fragment: &str,
    read: impl std::future::Future<Output = T>,
) -> T {
    let mut holder = pool.begin().await.expect("begin prune holder");
    sqlx::query(&format!(
        "LOCK TABLE {}.queue_terminal_live_counts IN SHARE MODE",
        store.schema()
    ))
    .execute(holder.as_mut())
    .await
    .expect("hold the live terminal counters");

    let prune = store.prune_oldest(pool, Duration::from_secs(3600));
    let read = async {
        wait_for_lock_waiter(pool, "queue_terminal_live_counts WHERE ready_slot").await;
        let release = async {
            wait_for_lock_waiter(pool, read_fragment).await;
            holder.rollback().await.expect("release prune holder");
        };
        let (value, ()) = tokio::join!(read, release);
        value
    };
    let (pruned, value) = tokio::join!(prune, read);

    assert!(
        matches!(
            pruned.expect("prune_oldest"),
            PruneOutcome::Pruned {
                slot: 0,
                carried_failed_rows: 1,
            }
        ),
        "prune should carry the failed row out of slot 0"
    );
    value
}

async fn create_prune_carry_store(pool: &sqlx::PgPool, schema: &str) -> QueueStorage {
    create_store(pool, schema)
        .await
        .with_prune_lock_timeout(Duration::from_secs(30))
        .expect("prune lock timeout")
}

/// A point read that lands in a prune's carry must still find the failed job.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_load_job_finds_failed_row_carried_by_concurrent_prune() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_load_job_prune_carry";
    let store = create_prune_carry_store(&pool, "awa_qs_load_job_prune_carry").await;
    let job_id = fail_jobs_in_sealed_slot(&pool, &store, queue, 1..2).await[0];

    let job = read_across_failed_row_carry(
        &pool,
        &store,
        "SELECT DISTINCT ready_slot",
        store.load_job(&pool, job_id),
    )
    .await
    .expect("load_job")
    .expect("a failed job carried by a concurrent prune must stay visible");
    assert_eq!(job.id, job_id);
    assert_eq!(job.state, JobState::Failed);
}

/// A job listing that lands in a prune's carry must still list the failed job.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_list_jobs_lists_failed_row_carried_by_concurrent_prune() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_list_jobs_prune_carry";
    let store = create_prune_carry_store(&pool, "awa_qs_list_jobs_prune_carry").await;
    let job_id = fail_jobs_in_sealed_slot(&pool, &store, queue, 1..2).await[0];

    let filter = admin::ListJobsFilter {
        queue: Some(queue.to_string()),
        ..Default::default()
    };
    let jobs = read_across_failed_row_carry(
        &pool,
        &store,
        "SELECT DISTINCT lane.job_id",
        admin::list_jobs(&pool, &filter),
    )
    .await
    .expect("list_jobs");
    let listed: Vec<(i64, JobState)> = jobs.iter().map(|job| (job.id, job.state)).collect();
    assert_eq!(listed, vec![(job_id, JobState::Failed)]);
}

/// Kind counts that land in a prune's carry must still count the failed job.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_kind_counts_count_failed_row_carried_by_concurrent_prune() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_kind_counts_prune_carry";
    let store = create_prune_carry_store(&pool, "awa_qs_kind_counts_prune_carry").await;
    fail_jobs_in_sealed_slot(&pool, &store, queue, 1..2).await;

    let overviews = read_across_failed_row_carry(
        &pool,
        &store,
        "AS captured(queue, priority, enqueue_shard, claim_seq, next_seq)",
        admin::job_kind_overviews(&pool),
    )
    .await
    .expect("job_kind_overviews");
    let counts: Vec<(&str, i64, i64)> = overviews
        .iter()
        .map(|kind| (kind.kind.as_str(), kind.job_count, kind.queue_count))
        .collect();
    assert_eq!(counts, vec![(CompleteJob::kind(), 1, 1)]);
}

/// Admin reads racing prunes that carry failed rows from slot to slot never
/// omit or undercount them.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_queue_storage_admin_reads_stay_exact_across_concurrent_prunes() {
    const FAILED_JOBS: i64 = 6;
    const READERS: usize = 4;
    const TRUNCATING_PRUNES: usize = 20;

    let (_db_guard, pool) = setup_pool(12).await;
    let queue = "qs_admin_reads_prune_stress";
    let store = create_store(&pool, "awa_qs_admin_reads_prune_stress")
        .await
        .with_prune_lock_timeout(Duration::from_millis(200))
        .expect("prune lock timeout");
    let mut expected = fail_jobs_in_sealed_slot(&pool, &store, queue, 0..FAILED_JOBS).await;
    expected.sort_unstable_by(|left, right| right.cmp(left));

    let stop = Arc::new(AtomicBool::new(false));
    let mut readers = Vec::new();
    for reader in 0..READERS {
        let pool = pool.clone();
        let stop = stop.clone();
        let expected = expected.clone();
        readers.push(tokio::spawn(async move {
            let mut misreads = Vec::new();
            let mut reads = 0_usize;
            while !stop.load(Ordering::Relaxed) {
                reads += 1;
                let job_id = expected[reads % expected.len()];
                let observed = match (reader + reads) % 4 {
                    0 => {
                        let filter = admin::ListJobsFilter {
                            queue: Some(queue.to_string()),
                            ..Default::default()
                        };
                        let jobs = admin::list_jobs(&pool, &filter).await.expect("list_jobs");
                        let listed: Vec<i64> = jobs
                            .iter()
                            .filter(|job| job.state == JobState::Failed)
                            .map(|job| job.id)
                            .collect();
                        (listed != expected).then(|| format!("list_jobs listed {listed:?}"))
                    }
                    1 => {
                        let overviews = admin::job_kind_overviews(&pool)
                            .await
                            .expect("job_kind_overviews");
                        let counts: Vec<(String, i64)> = overviews
                            .into_iter()
                            .map(|kind| (kind.kind, kind.job_count))
                            .collect();
                        (counts != vec![(CompleteJob::kind().to_string(), FAILED_JOBS)])
                            .then(|| format!("job_kind_overviews counted {counts:?}"))
                    }
                    2 => {
                        let state = admin::get_job(&pool, job_id).await.map(|job| job.state);
                        (!matches!(state, Ok(JobState::Failed)))
                            .then(|| format!("get_job({job_id}) returned {state:?}"))
                    }
                    _ => {
                        let failed = admin::state_counts(&pool)
                            .await
                            .expect("state_counts")
                            .count(JobState::Failed);
                        (failed != FAILED_JOBS)
                            .then(|| format!("state_counts counted {failed:?} failed"))
                    }
                };
                misreads.extend(observed);
            }
            (reads, misreads)
        }));
    }

    let mut truncating_prunes = 0;
    let started = Instant::now();
    while truncating_prunes < TRUNCATING_PRUNES {
        assert!(
            started.elapsed() < ci_timing::scaled_timeout(Duration::from_secs(60)),
            "only {truncating_prunes} prunes carried the failed rows"
        );
        match store
            .prune_oldest(&pool, Duration::from_secs(3600))
            .await
            .expect("prune_oldest")
        {
            PruneOutcome::Pruned {
                carried_failed_rows,
                ..
            } => {
                assert_eq!(carried_failed_rows, FAILED_JOBS as u64);
                truncating_prunes += 1;
            }
            PruneOutcome::Noop => {
                store.rotate(&pool).await.expect("rotate");
            }
            PruneOutcome::Blocked { .. } => {}
            outcome => panic!("unexpected prune outcome {outcome:?}"),
        }
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    stop.store(true, Ordering::Relaxed);

    let mut total_reads = 0;
    let mut misreads = Vec::new();
    for reader in readers {
        let (reads, reader_misreads) = reader.await.expect("reader task");
        total_reads += reads;
        misreads.extend(reader_misreads);
    }
    assert!(total_reads > TRUNCATING_PRUNES, "readers barely ran");
    assert!(
        misreads.is_empty(),
        "{} of {total_reads} reads missed carried failed rows: {misreads:?}",
        misreads.len()
    );
}

/// #337: a mix of completed and failed terminal rows under a generous
/// retention floor. The completed rows fold into `pruned_completed_count`;
/// the failed rows (including a NARROW ready-backed one) are carried into
/// the live segment as self-contained wide rows, so `pruned_failed_count`
/// stays untouched. `admin::retry_failed_by_queue` then revives the
/// carried jobs end-to-end, proving the carried bodies survived the
/// widening; `rebuild_terminal_counters` re-aggregates from `done_entries`
/// and the ADR-026 invariant still holds against the carried rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_prune_carry_forward_survives_retry_and_rebuild() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_prune_carry_forward_rebuild";
    let schema = "awa_qs_prune_carry_forward_rebuild";
    let store = create_store(&pool, schema).await;

    // Slot 0: two completed rows and two failed rows, all inside the
    // floor. Every row enters narrow (ready-backed); the two failed rows
    // are the carry candidates.
    let mut completed_ids = Vec::new();
    let mut failed_ids = Vec::new();
    for id in [1, 2, 3, 4] {
        let job_id = enqueue_job(
            &pool,
            &store,
            &CompleteJob { id },
            InsertOpts {
                queue: queue.to_string(),
                ..Default::default()
            },
        )
        .await;
        let claimed = store
            .claim_runtime_batch(&pool, queue, 1, Duration::from_secs(30))
            .await
            .expect("claim carry-forward job")
            .into_iter()
            .next()
            .expect("missing claimed job");
        if id <= 2 {
            store
                .complete_runtime_batch(&pool, std::slice::from_ref(&claimed))
                .await
                .expect("complete carry-forward job");
            completed_ids.push(job_id);
        } else {
            store
                .fail_terminal(&pool, job_id, claimed.job.run_lease, "boom", None)
                .await
                .expect("fail carry-forward job")
                .expect("running job should fail");
            failed_ids.push(job_id);
        }
    }

    // Both failed rows start NARROW (ready-backed): their wide body
    // columns are elided and only hydrate from the ready child.
    for &failed_id in &failed_ids {
        let (args, max_attempts, _run_at, created_at, _payload) =
            done_body_columns(&pool, &store, failed_id).await;
        assert!(
            args.is_none() && max_attempts.is_none() && created_at.is_none(),
            "failed row {failed_id} should start ready-backed (narrow)"
        );
    }

    match store.rotate(&pool).await.expect("rotate") {
        RotateOutcome::Rotated { slot: 1, .. } => {}
        other => panic!("expected Rotated {{ slot: 1 }}, got {other:?}"),
    }
    match prune_retrying_blocked(&store, &pool, Duration::from_secs(3600), 0).await {
        PruneOutcome::Pruned {
            slot: 0,
            carried_failed_rows: 2,
        } => {}
        other => panic!("expected Pruned {{ slot: 0, carried_failed_rows: 2 }}, got {other:?}"),
    }

    // Only the two failed rows survive in done_entries, both widened to
    // self-contained wide rows in the live slot with intact bodies.
    assert_eq!(done_entries_count(&pool, schema, queue).await, 2);
    for &failed_id in &failed_ids {
        let (carried_slot, carried_state): (i32, String) = sqlx::query_as(&format!(
            "SELECT ready_slot, state::text FROM {schema}.done_entries WHERE job_id = $1"
        ))
        .bind(failed_id)
        .fetch_one(&pool)
        .await
        .expect("carried row");
        assert_eq!(
            carried_slot, 1,
            "carried row {failed_id} must live in the live slot"
        );
        assert_eq!(carried_state, "failed");
        let (args, max_attempts, run_at, created_at, payload) =
            done_body_columns(&pool, &store, failed_id).await;
        assert!(
            args.is_some()
                && max_attempts.is_some()
                && run_at.is_some()
                && created_at.is_some()
                && payload.is_some(),
            "carried row {failed_id} must be widened — its ready backing row was truncated"
        );
    }

    // Completed rows folded into the completed column; pruned_failed_count
    // is untouched because no failed row was past the floor.
    let (pruned_completed, pruned_failed): (i64, i64) = sqlx::query_as(&format!(
        "SELECT COALESCE(SUM(pruned_completed_count), 0)::bigint, \
                COALESCE(SUM(pruned_failed_count), 0)::bigint \
         FROM {schema}.queue_terminal_rollups WHERE queue = $1"
    ))
    .bind(queue)
    .fetch_one(&pool)
    .await
    .expect("rollup sums");
    assert_eq!(
        pruned_completed, 2,
        "both completed rows fold into the completed column"
    );
    assert_eq!(
        pruned_failed, 0,
        "no failed row was past the floor, so the failed column stays at zero"
    );

    let counts = store.queue_counts(&pool, queue).await.expect("counts");
    assert_eq!(
        counts.terminal, 4,
        "rollup completed (2) + carried live rows (2)"
    );
    assert_eq!(counts.pruned_failed, 0);

    // The carried rows' exact-count evidence moved with them: rebuilding
    // the counters from done_entries ground truth keeps the ADR-026
    // invariant intact against the carried rows (mirror of the #290
    // rebuild test, but exercised on carried terminal facts).
    let rebuilt = store
        .rebuild_terminal_counters(&pool)
        .await
        .expect("rebuild terminal counters after carry");
    assert!(
        rebuilt >= 1,
        "rebuild should re-populate counter rows for the carried slot"
    );
    assert_invariant_holds(&pool, schema, queue, "after rebuild over carried rows").await;
    assert_eq!(
        terminal_counter_sum(&pool, schema, queue).await,
        2,
        "rebuilt counter equals the two carried failed rows"
    );

    // End-to-end revival through the admin path: both carried jobs are
    // still failed-and-retryable, proving the widened bodies are
    // self-contained.
    let outcome = admin::retry_failed_by_queue(&pool, queue)
        .await
        .expect("retry_failed_by_queue");
    assert_eq!(
        outcome.matched, 2,
        "both carried failed rows match the retry scan"
    );
    assert_eq!(
        outcome.retried.len(),
        2,
        "both carried failed rows are revived"
    );
    let revived: HashSet<i64> = outcome.retried.iter().map(|job| job.id).collect();
    let expected: HashSet<i64> = failed_ids.iter().copied().collect();
    assert_eq!(
        revived, expected,
        "the revived jobs are exactly the carried ones"
    );
    for job in &outcome.retried {
        assert_eq!(
            job.state,
            JobState::Available,
            "revived job is runnable again"
        );
    }
    assert_eq!(
        outcome.pruned_failed_count,
        Some(0),
        "no rows were pruned past the floor for this queue"
    );

    // Retrying the carried rows removed them from done_entries; the
    // invariant continues to hold.
    assert_invariant_holds(&pool, schema, queue, "after reviving carried rows").await;
    let counts = store.queue_counts(&pool, queue).await.expect("counts");
    assert_eq!(counts.available, 2, "both carried jobs are runnable again");
    assert_eq!(
        counts.terminal, 2,
        "retry removed the two carried live rows"
    );
}

/// #337: failed rows past the floor are pruned for good. With
/// `Duration::ZERO` the floor is disabled, so a fresh failed row folds
/// into `pruned_failed_count` exactly like an expired one. The pruned
/// rows are no longer retryable: `retry_failed_by_queue` returns an empty
/// `retried` set with `matched == 0`, surfaces the cumulative pruned
/// count, and `queue_counts_exact` still includes the pruned rows in its
/// terminal total while `QueueCounts.pruned_failed` reports them
/// standing. `retry_failed_by_kind` cannot scope the pruned count to a
/// kind, so it reports `None`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_prune_past_floor_folds_failed_into_rollup() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_prune_past_floor_fold";
    let schema = "awa_qs_prune_past_floor_fold";
    let store = create_store(&pool, schema).await;

    // Slot 0: three failed rows, all fresh and inside any real floor.
    for id in [1, 2, 3] {
        let job_id = enqueue_job(
            &pool,
            &store,
            &CompleteJob { id },
            InsertOpts {
                queue: queue.to_string(),
                ..Default::default()
            },
        )
        .await;
        let claimed = store
            .claim_runtime_batch(&pool, queue, 1, Duration::from_secs(30))
            .await
            .expect("claim past-floor job")
            .into_iter()
            .next()
            .expect("missing claimed job");
        store
            .fail_terminal(&pool, job_id, claimed.job.run_lease, "boom", None)
            .await
            .expect("fail past-floor job")
            .expect("running job should fail");
    }
    assert_eq!(done_entries_count(&pool, schema, queue).await, 3);

    match store.rotate(&pool).await.expect("rotate") {
        RotateOutcome::Rotated { slot: 1, .. } => {}
        other => panic!("expected Rotated {{ slot: 1 }}, got {other:?}"),
    }
    // Duration::ZERO disables the floor: every failed row is treated as
    // past-floor and pruned for good — no carry.
    match prune_retrying_blocked(&store, &pool, Duration::ZERO, 0).await {
        PruneOutcome::Pruned {
            slot: 0,
            carried_failed_rows: 0,
        } => {}
        other => panic!("expected Pruned {{ slot: 0, carried_failed_rows: 0 }}, got {other:?}"),
    }

    // No live done rows remain; all three failed rows folded into the
    // failed rollup column.
    assert_eq!(done_entries_count(&pool, schema, queue).await, 0);
    let (pruned_completed, pruned_failed): (i64, i64) = sqlx::query_as(&format!(
        "SELECT COALESCE(SUM(pruned_completed_count), 0)::bigint, \
                COALESCE(SUM(pruned_failed_count), 0)::bigint \
         FROM {schema}.queue_terminal_rollups WHERE queue = $1"
    ))
    .bind(queue)
    .fetch_one(&pool)
    .await
    .expect("rollup sums");
    assert_eq!(pruned_completed, 0, "no completed rows in this scenario");
    assert_eq!(
        pruned_failed, 3,
        "all three failed rows fold into the failed column"
    );

    // The pruned failed rows are no longer retryable.
    let outcome = admin::retry_failed_by_queue(&pool, queue)
        .await
        .expect("retry_failed_by_queue");
    assert!(
        outcome.retried.is_empty(),
        "pruned failed rows cannot be revived"
    );
    assert_eq!(
        outcome.matched, 0,
        "no done_entries failed rows remain to match"
    );
    assert_eq!(
        outcome.pruned_failed_count,
        Some(3),
        "queue-scoped retries surface all three failed rows pruned past retention"
    );

    // The exact terminal total still counts the pruned rows, and the
    // standing pruned_failed surface matches the rollup sum.
    let counts = store.queue_counts(&pool, queue).await.expect("counts");
    assert_eq!(
        counts.terminal, 3,
        "exact terminal total includes the pruned failed rows"
    );
    assert_eq!(
        counts.pruned_failed, 3,
        "QueueCounts.pruned_failed == N pruned failed rows"
    );

    // Kind-scoped retries cannot scope the pruned count to a kind.
    let outcome = admin::retry_failed_by_kind(&pool, CompleteJob::kind())
        .await
        .expect("retry_failed_by_kind");
    assert!(outcome.retried.is_empty());
    assert_eq!(outcome.matched, 0);
    assert_eq!(
        outcome.pruned_failed_count, None,
        "rollups carry no kind dimension, so the pruned count is unscopable"
    );
}

/// #337: a carried failed row must be carried again — exactly once — when
/// its new slot becomes prunable. Rotating the ring all the way around so
/// the slot holding the carried row is the oldest sealed slot, then
/// pruning with the floor again, re-homes the same row into the new live
/// slot without duplicating it in `done_entries` and without drifting the
/// exact counters.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_prune_re_carries_failed_row_exactly_once() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_prune_re_carry_stable";
    let schema = "awa_qs_prune_re_carry_stable";
    // Default 4-slot queue ring: slot 0 holds the failed row, it is
    // carried to slot 1 by the first prune, and a full lap (1→2→3→0)
    // makes slot 1 the oldest sealed slot for the second prune.
    let store = create_store(&pool, schema).await;

    let job_id = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 1 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;
    let claimed = store
        .claim_runtime_batch(&pool, queue, 1, Duration::from_secs(30))
        .await
        .expect("claim re-carry job")
        .into_iter()
        .next()
        .expect("missing claimed job");
    store
        .fail_terminal(&pool, job_id, claimed.job.run_lease, "boom", None)
        .await
        .expect("fail re-carry job")
        .expect("running job should fail");

    // First carry: rotate 0→1, prune slot 0 → row carried into slot 1.
    match store.rotate(&pool).await.expect("rotate") {
        RotateOutcome::Rotated { slot: 1, .. } => {}
        other => panic!("expected Rotated {{ slot: 1 }}, got {other:?}"),
    }
    match prune_retrying_blocked(&store, &pool, Duration::from_secs(3600), 0).await {
        PruneOutcome::Pruned {
            slot: 0,
            carried_failed_rows: 1,
        } => {}
        other => panic!("expected Pruned {{ slot: 0, carried_failed_rows: 1 }}, got {other:?}"),
    }
    assert_eq!(
        done_entries_count(&pool, schema, queue).await,
        1,
        "exactly one done row after first carry"
    );
    let first_slot: i32 = sqlx::query_scalar(&format!(
        "SELECT ready_slot FROM {schema}.done_entries WHERE job_id = $1"
    ))
    .bind(job_id)
    .fetch_one(&pool)
    .await
    .expect("first carried slot");
    assert_eq!(first_slot, 1, "row carried into the live slot");
    assert_invariant_holds(&pool, schema, queue, "after first carry").await;

    // Lap the ring so the carried row's slot (1) becomes the oldest
    // sealed slot again: 1→2→3→0. The carried row keeps slot 2/3/0
    // empty, so each rotate succeeds.
    for expected_slot in [2_i32, 3, 0] {
        match store.rotate(&pool).await.expect("rotate around ring") {
            RotateOutcome::Rotated { slot, .. } if slot == expected_slot => {}
            other => panic!("expected Rotated {{ slot: {expected_slot} }}, got {other:?}"),
        }
    }

    // Second prune: current slot is 0, so the oldest sealed non-current
    // slot is slot 1 (the carried row). It is carried again into slot 0.
    match prune_retrying_blocked(&store, &pool, Duration::from_secs(3600), 1).await {
        PruneOutcome::Pruned {
            slot: 1,
            carried_failed_rows: 1,
        } => {}
        other => panic!("expected Pruned {{ slot: 1, carried_failed_rows: 1 }}, got {other:?}"),
    }

    // Carried exactly once: still a single done row, now in slot 0, with
    // an intact wide body and consistent counters (no duplication).
    assert_eq!(
        done_entries_count(&pool, schema, queue).await,
        1,
        "re-carry must not duplicate the done row"
    );
    let second_slot: i32 = sqlx::query_scalar(&format!(
        "SELECT ready_slot FROM {schema}.done_entries WHERE job_id = $1"
    ))
    .bind(job_id)
    .fetch_one(&pool)
    .await
    .expect("re-carried slot");
    assert_eq!(second_slot, 0, "row re-carried into the new live slot");
    let (args, max_attempts, run_at, created_at, payload) =
        done_body_columns(&pool, &store, job_id).await;
    assert!(
        args.is_some()
            && max_attempts.is_some()
            && run_at.is_some()
            && created_at.is_some()
            && payload.is_some(),
        "re-carried row stays a self-contained wide row"
    );
    assert_invariant_holds(&pool, schema, queue, "after re-carry").await;
    assert_eq!(
        terminal_counter_sum(&pool, schema, queue).await,
        1,
        "counters track exactly one terminal row across the re-carry"
    );

    // No failed row was ever past the floor, so nothing folded into the
    // rollup despite two prunes.
    let pruned_failed: i64 = sqlx::query_scalar(&format!(
        "SELECT COALESCE(SUM(pruned_failed_count), 0)::bigint \
         FROM {schema}.queue_terminal_rollups WHERE queue = $1"
    ))
    .bind(queue)
    .fetch_one(&pool)
    .await
    .expect("rollup failed sum");
    assert_eq!(
        pruned_failed, 0,
        "the row was always carried, never pruned past the floor"
    );

    // Still retryable after two carries.
    let retried = store
        .retry_job(&pool, job_id)
        .await
        .expect("retry re-carried job");
    assert!(retried.is_some(), "re-carried row must remain retryable");
    assert_invariant_holds(&pool, schema, queue, "after retrying re-carried row").await;
}

/// ADR-026: maintenance can fold pending terminal-count deltas for a sealed
/// queue slot into `queue_terminal_live_counts` without changing the exact
/// terminal count.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_terminal_count_delta_rollup_folds_sealed_slots() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_terminal_count_delta_rollup";
    let schema = "awa_qs_terminal_count_delta_rollup";
    let store = create_store(&pool, schema).await;

    store
        .enqueue_batch(&pool, queue, 1, 6)
        .await
        .expect("enqueue");
    let claimed = store.claim_batch(&pool, queue, 6).await.expect("claim");
    store
        .complete_batch(&pool, &claimed)
        .await
        .expect("complete");

    assert_eq!(done_entries_count(&pool, schema, queue).await, 6);
    assert_eq!(live_count_sum(&pool, schema, queue).await, 0);
    assert_eq!(terminal_delta_sum(&pool, schema, queue).await, 6);
    assert_eq!(terminal_counter_sum(&pool, schema, queue).await, 6);

    match store.rotate(&pool).await.expect("rotate") {
        awa_model::queue_storage::RotateOutcome::Rotated { .. } => {}
        other => panic!("expected Rotated, got {other:?}"),
    }

    let outcome = store
        .rollup_terminal_count_deltas(&pool, 4)
        .await
        .expect("rollup terminal deltas");
    assert_eq!(outcome.rolled_slots, 1);
    assert_eq!(outcome.delta_rows, 6);
    assert_eq!(outcome.grouped_keys, 6);
    assert_eq!(outcome.skipped_active_slots, 0);
    assert_eq!(outcome.blocked_slots, 0);
    assert_eq!(live_count_sum(&pool, schema, queue).await, 6);
    assert_eq!(terminal_delta_sum(&pool, schema, queue).await, 0);
    assert_eq!(terminal_counter_sum(&pool, schema, queue).await, 6);
    assert_eq!(done_entries_count(&pool, schema, queue).await, 6);

    let counts = store
        .queue_counts(&pool, queue)
        .await
        .expect("queue counts");
    assert_eq!(counts.terminal, 6);
}

/// Terminal-count rollup mutates `queue_terminal_live_counts`, so it should
/// stand down while another backend is pinning the MVCC horizon. Exact reads
/// remain correct because they include pending delta rows.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_terminal_count_delta_rollup_skips_pinned_mvcc_horizon() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_terminal_delta_rollup_mvcc_pin";
    let schema = "awa_qs_terminal_delta_rollup_mvcc_pin";
    let store = create_store(&pool, schema).await;

    store
        .enqueue_batch(&pool, queue, 1, 6)
        .await
        .expect("enqueue");
    let claimed = store.claim_batch(&pool, queue, 6).await.expect("claim");
    store
        .complete_batch(&pool, &claimed)
        .await
        .expect("complete");
    match store.rotate(&pool).await.expect("rotate") {
        awa_model::queue_storage::RotateOutcome::Rotated { .. } => {}
        other => panic!("expected Rotated, got {other:?}"),
    }

    let mut pinned = pool.acquire().await.expect("acquire pinned connection");
    sqlx::query("BEGIN")
        .execute(&mut *pinned)
        .await
        .expect("begin pinned transaction");
    sqlx::query("SELECT txid_current()")
        .fetch_one(&mut *pinned)
        .await
        .expect("establish pinned transaction xid");

    let outcome = store
        .rollup_terminal_count_deltas(&pool, 4)
        .await
        .expect("rollup terminal deltas under pin");
    assert_eq!(outcome.rolled_slots, 0);
    assert_eq!(outcome.delta_rows, 0);
    assert_eq!(outcome.grouped_keys, 0);
    assert_eq!(outcome.skipped_active_slots, 0);
    assert_eq!(outcome.blocked_slots, 0);
    assert!(outcome.skipped_mvcc_pinned);
    assert_eq!(live_count_sum(&pool, schema, queue).await, 0);
    assert_eq!(terminal_delta_sum(&pool, schema, queue).await, 6);
    assert_eq!(terminal_counter_sum(&pool, schema, queue).await, 6);

    let counts = store
        .queue_counts(&pool, queue)
        .await
        .expect("queue counts remain exact under pin");
    assert_eq!(counts.terminal, 6);

    sqlx::query("ROLLBACK")
        .execute(&mut *pinned)
        .await
        .expect("release pinned transaction");
    drop(pinned);

    let outcome = store
        .rollup_terminal_count_deltas(&pool, 4)
        .await
        .expect("rollup terminal deltas after pin release");
    assert_eq!(outcome.rolled_slots, 1);
    assert_eq!(outcome.delta_rows, 6);
    assert_eq!(outcome.grouped_keys, 6);
    assert!(!outcome.skipped_mvcc_pinned);
    assert_eq!(live_count_sum(&pool, schema, queue).await, 6);
    assert_eq!(terminal_delta_sum(&pool, schema, queue).await, 0);
    assert_eq!(terminal_counter_sum(&pool, schema, queue).await, 6);
}

/// ADR-026: rollup candidate selection must not let old empty sealed slots
/// hide a later sealed slot that has pending deltas. This matters when
/// operators choose more queue slots than a single maintenance tick can fold.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_terminal_count_delta_rollup_skips_empty_old_slots() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_terminal_delta_rollup_late_slot";
    let schema = "awa_qs_terminal_delta_rollup_late_slot";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 32,
            lease_slot_count: 2,
            claim_slot_count: 2,
            lease_claim_receipts: false,
            ..Default::default()
        },
    )
    .await;

    for _ in 0..21 {
        match store.rotate(&pool).await.expect("rotate queue ring") {
            awa_model::queue_storage::RotateOutcome::Rotated { .. } => {}
            other => panic!("expected Rotated, got {other:?}"),
        }
    }

    let target_slot = 20_i32;
    let target_generation: i64 = sqlx::query_scalar(&format!(
        "SELECT generation FROM {schema}.queue_ring_slots WHERE slot = $1"
    ))
    .bind(target_slot)
    .fetch_one(&pool)
    .await
    .expect("target slot generation");
    assert!(target_generation >= 0);

    sqlx::query(&format!(
        r#"
        INSERT INTO {schema}.queue_terminal_count_deltas (
            ready_slot, ready_generation, queue, priority, enqueue_shard,
            counter_bucket, terminal_delta
        )
        VALUES ($1, $2, $3, 1, 0, 0, 7)
        "#
    ))
    .bind(target_slot)
    .bind(target_generation)
    .bind(queue)
    .execute(&pool)
    .await
    .expect("seed terminal delta in later sealed slot");

    assert_eq!(live_count_sum(&pool, schema, queue).await, 0);
    assert_eq!(terminal_delta_sum(&pool, schema, queue).await, 7);

    let outcome = store
        .rollup_terminal_count_deltas(&pool, 1)
        .await
        .expect("rollup late pending slot");
    assert_eq!(outcome.rolled_slots, 1);
    assert_eq!(outcome.delta_rows, 1);
    assert_eq!(outcome.grouped_keys, 1);
    assert_eq!(outcome.skipped_active_slots, 0);
    assert_eq!(outcome.blocked_slots, 0);
    assert_eq!(live_count_sum(&pool, schema, queue).await, 7);
    assert_eq!(terminal_delta_sum(&pool, schema, queue).await, 0);
}

/// Direct-SQL seed for terminal-state test rows. Inserts into
/// `done_entries` AND folded `queue_terminal_live_counts` so the invariant
/// holds at seed time; the test then exercises delete paths to verify they
/// append negative deltas correctly.
async fn seed_terminal_rows(pool: &sqlx::PgPool, schema: &str, queue: &str, state: &str, n: i64) {
    seed_terminal_rows_with_kind(pool, schema, queue, state, "chaos_job", n).await;
}

async fn seed_terminal_rows_with_kind(
    pool: &sqlx::PgPool,
    schema: &str,
    queue: &str,
    state: &str,
    kind: &str,
    n: i64,
) {
    // Insert N done_entries rows at (ready_slot=0, priority=2,
    // enqueue_shard=0). lane_seq stays unique per call by reading the
    // current max and adding rownums.
    let next_lane_seq: i64 = sqlx::query_scalar::<_, i64>(&format!(
        "SELECT COALESCE(max(lane_seq), 0)::bigint + 1 \
         FROM {schema}.done_entries WHERE queue = $1"
    ))
    .bind(queue)
    .fetch_one(pool)
    .await
    .expect("max lane_seq");
    let next_job_id: i64 = sqlx::query_scalar::<_, i64>(
        "SELECT COALESCE(max(id), 1000000)::bigint + 1 FROM awa.jobs_hot",
    )
    .fetch_one(pool)
    .await
    .unwrap_or(1_000_000);
    sqlx::query(&format!(
        r#"
        INSERT INTO {schema}.done_entries (
            ready_slot, ready_generation, job_id, kind, queue, state,
            priority, attempt, run_lease, lane_seq, enqueue_shard,
            attempted_at, finalized_at, payload
        )
        SELECT
            0,
            1,
            $1::bigint + g - 1,
            $2,
            $3,
            $4::awa.job_state,
            2::smallint,
            1::smallint,
            1::bigint,
            $5::bigint + g - 1,
            0::smallint,
            now(),
            now(),
            '{{}}'::jsonb
        FROM generate_series(1, $6::int) AS g
        "#
    ))
    .bind(next_job_id)
    .bind(kind)
    .bind(queue)
    .bind(state)
    .bind(next_lane_seq)
    .bind(n as i32)
    .execute(pool)
    .await
    .expect("seed done_entries");

    sqlx::query(&format!(
        r#"
        INSERT INTO {schema}.queue_terminal_live_counts AS counts (
            ready_slot, queue, priority, enqueue_shard, counter_bucket, live_terminal_count
        )
        SELECT
            0,
            $1,
            2::smallint,
            0::smallint,
            bucket.counter_bucket,
            count(*)::bigint
        FROM (
            SELECT mod(mod($2::bigint + g - 1, 256::bigint) + 256::bigint, 256::bigint)::smallint AS counter_bucket
            FROM generate_series(1, $3::int) AS g
        ) AS bucket
        GROUP BY bucket.counter_bucket
        ON CONFLICT (ready_slot, queue, priority, enqueue_shard, counter_bucket) DO UPDATE
        SET live_terminal_count = counts.live_terminal_count + EXCLUDED.live_terminal_count
        "#
    ))
    .bind(queue)
    .bind(next_job_id)
    .bind(n as i32)
    .execute(pool)
    .await
    .expect("seed live counter");
}

async fn first_failed_job_id(pool: &sqlx::PgPool, schema: &str, queue: &str) -> i64 {
    sqlx::query_scalar::<_, i64>(&format!(
        "SELECT job_id FROM {schema}.done_entries \
         WHERE queue = $1 AND state = 'failed' LIMIT 1"
    ))
    .bind(queue)
    .fetch_one(pool)
    .await
    .expect("first failed job id")
}

async fn first_cancelled_job_id(pool: &sqlx::PgPool, schema: &str, queue: &str) -> i64 {
    sqlx::query_scalar::<_, i64>(&format!(
        "SELECT job_id FROM {schema}.done_entries \
         WHERE queue = $1 AND state = 'cancelled' LIMIT 1"
    ))
    .bind(queue)
    .fetch_one(pool)
    .await
    .expect("first cancelled job id")
}

async fn assert_invariant_holds(pool: &sqlx::PgPool, schema: &str, queue: &str, label: &str) {
    let terminal = terminal_counter_sum(pool, schema, queue).await;
    let done = done_entries_count(pool, schema, queue).await;
    assert_eq!(
        terminal, done,
        "ADR-026 invariant ({label}): folded live counts plus pending deltas ({terminal}) \
         must equal count(*) FROM done_entries ({done})"
    );
}

/// ADR-026 — SQL compat `DELETE FROM awa.jobs WHERE id = $1` routes to
/// `awa.delete_job_compat()`. The done_entries branch appends a negative
/// terminal-count delta, so deleting a terminal row via the SQL compat path
/// keeps exact counts aligned with the underlying table.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_terminal_live_counts_decrement_on_sql_compat_delete() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_terminal_live_counts_sql_compat";
    let schema = "awa_qs_terminal_live_counts_sql_compat";
    // create_store activates this schema via the storage transition
    // dance (prepare → enter_mixed_transition → finalize), so
    // `awa.active_queue_storage_schema()` returns `schema` and
    // `awa.delete_job_compat()` routes to it.
    let _store = create_store(&pool, schema).await;

    seed_terminal_rows(&pool, schema, queue, "completed", 5).await;
    assert_eq!(done_entries_count(&pool, schema, queue).await, 5);
    assert_eq!(live_count_sum(&pool, schema, queue).await, 5);

    let target_id: i64 = sqlx::query_scalar::<_, i64>(&format!(
        "SELECT job_id FROM {schema}.done_entries WHERE queue = $1 LIMIT 1"
    ))
    .bind(queue)
    .fetch_one(&pool)
    .await
    .expect("first done job id");

    let deleted: bool = sqlx::query_scalar("SELECT awa.delete_job_compat($1)")
        .bind(target_id)
        .fetch_one(&pool)
        .await
        .expect("delete_job_compat call");
    assert!(
        deleted,
        "delete_job_compat should return true for an existing terminal row"
    );

    assert_eq!(done_entries_count(&pool, schema, queue).await, 4);
    assert_invariant_holds(&pool, schema, queue, "after SQL compat delete").await;
}

/// #290 — `rebuild_terminal_counters` truncates and re-aggregates from
/// `done_entries`, restoring the invariant after any drift.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_terminal_live_counts_rebuild_restores_invariant() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_terminal_live_counts_rebuild";
    let schema = "awa_qs_terminal_live_counts_rebuild";
    let store = create_store(&pool, schema).await;

    // Seed 7 terminal rows with matching counter entries, then manually
    // poison the counter to simulate rollover drift.
    seed_terminal_rows(&pool, schema, queue, "completed", 7).await;
    sqlx::query(&format!(
        "UPDATE {schema}.queue_terminal_live_counts SET live_terminal_count = 999 WHERE queue = $1"
    ))
    .bind(queue)
    .execute(&pool)
    .await
    .expect("poison counter");

    // Sanity-check the drift is present. With bucketed counters this
    // poisons every bucket row for the queue, so the exact poisoned sum
    // depends on how many buckets the seeded job_ids touched.
    assert_ne!(live_count_sum(&pool, schema, queue).await, 7);
    assert_eq!(done_entries_count(&pool, schema, queue).await, 7);

    let rebuilt = store
        .rebuild_terminal_counters(&pool)
        .await
        .expect("rebuild");
    assert!(rebuilt >= 1, "rebuild should re-populate counter rows");
    assert_invariant_holds(&pool, schema, queue, "after rebuild").await;
}

/// #290 — `queue_counts_exact` honours the
/// `queue_ring_state.terminal_counter_trusted_at` marker. When the marker
/// is NULL (e.g. a rolling-upgrade window where a pre-#290 binary may
/// have written terminal rows without maintaining the counter), the
/// read path falls back to scanning `terminal_jobs`; otherwise it uses
/// the counter directly. This keeps the "exact" naming honest.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_terminal_counter_trust_marker_gates_read_path() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_terminal_counter_trust";
    let schema = "awa_qs_terminal_counter_trust";
    let store = create_store(&pool, schema).await;

    // Fresh installs auto-mark trusted (empty done_entries at
    // prepare_schema time).
    assert!(
        store
            .terminal_counter_trusted(&pool)
            .await
            .expect("trust check"),
        "fresh install should auto-mark the trust marker"
    );

    // Seed 5 terminal rows. The counter and done_entries agree.
    seed_terminal_rows(&pool, schema, queue, "completed", 5).await;
    assert_eq!(
        store
            .queue_counts(&pool, queue)
            .await
            .expect("counts")
            .terminal,
        5,
        "trusted path returns counter sum"
    );

    // Simulate a pre-#290 binary's drift by:
    //  1. Inserting an "orphan" done_entries row without a matching
    //     counter increment.
    //  2. Manually clearing the trust marker (operator hasn't yet run
    //     `awa storage rebuild-terminal-counters`).
    sqlx::query(&format!(
        "INSERT INTO {schema}.done_entries (
            ready_slot, ready_generation, job_id, kind, queue, state,
            priority, attempt, run_lease, lane_seq, enqueue_shard,
            attempted_at, finalized_at, payload
        ) VALUES (0, 1, 7000000, 'chaos_job', $1, 'completed'::awa.job_state,
                  2::smallint, 1::smallint, 1::bigint, 9999::bigint,
                  0::smallint, now(), now(), '{{}}'::jsonb)"
    ))
    .bind(queue)
    .execute(&pool)
    .await
    .expect("seed orphan done row");
    sqlx::query(&format!(
        "UPDATE {schema}.queue_ring_state \
         SET terminal_counter_trusted_at = NULL WHERE singleton = TRUE"
    ))
    .execute(&pool)
    .await
    .expect("clear trust marker");

    assert!(
        !store
            .terminal_counter_trusted(&pool)
            .await
            .expect("trust check"),
        "trust marker cleared"
    );

    // Untrusted path scans terminal_jobs → reports 6 (the seeded 5 +
    // the orphan row). If the read still trusted the counter, it
    // would return 5 and silently mask the drift.
    assert_eq!(
        store
            .queue_counts(&pool, queue)
            .await
            .expect("counts")
            .terminal,
        6,
        "untrusted path scans terminal_jobs instead of the counter"
    );

    // Rebuild restores the invariant AND flips the trust marker back.
    store
        .rebuild_terminal_counters(&pool)
        .await
        .expect("rebuild");
    assert!(
        store
            .terminal_counter_trusted(&pool)
            .await
            .expect("trust check"),
        "rebuild should set the trust marker"
    );
    assert_eq!(
        store
            .queue_counts(&pool, queue)
            .await
            .expect("counts")
            .terminal,
        6,
        "trusted path post-rebuild returns the rebuilt counter sum"
    );
    assert_invariant_holds(&pool, schema, queue, "after rebuild trust flip").await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_terminal_counts_include_compact_receipt_batches() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_terminal_counter_compact_receipt";
    let schema = "awa_qs_terminal_counter_compact_receipt";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            claim_slot_count: 2,
            lease_claim_receipts: true,
            ..Default::default()
        },
    )
    .await;

    store
        .enqueue_batch(&pool, queue, 1, 3)
        .await
        .expect("enqueue compact receipt jobs");
    let claimed = store
        .claim_runtime_batch(&pool, queue, 3, Duration::ZERO)
        .await
        .expect("claim compact receipt jobs");
    assert_eq!(claimed.len(), 3);
    store
        .complete_runtime_batch(&pool, &claimed)
        .await
        .expect("complete compact receipt jobs");

    assert_eq!(done_entries_count(&pool, schema, queue).await, 0);
    assert_eq!(completed_terminal_count(&pool, &store, queue).await, 3);
    assert_eq!(
        terminal_counter_sum(&pool, schema, queue).await,
        0,
        "compact receipt completions do not write done-entry terminal counters"
    );
    assert_eq!(
        store
            .queue_counts(&pool, queue)
            .await
            .expect("trusted compact counts")
            .terminal,
        3,
        "trusted exact counts include retained compact receipt batches directly"
    );

    sqlx::query(&format!(
        "UPDATE {schema}.queue_ring_state \
         SET terminal_counter_trusted_at = NULL WHERE singleton = TRUE"
    ))
    .execute(&pool)
    .await
    .expect("clear trust marker");

    assert_eq!(
        store
            .queue_counts(&pool, queue)
            .await
            .expect("untrusted compact counts")
            .terminal,
        3,
        "untrusted path must count compact receipt completions via terminal_jobs"
    );

    sqlx::query(&format!(
        "TRUNCATE TABLE {schema}.queue_terminal_live_counts, {schema}.queue_terminal_count_deltas"
    ))
    .execute(&pool)
    .await
    .expect("clear counters before rebuild");
    assert_eq!(terminal_counter_sum(&pool, schema, queue).await, 0);

    store
        .rebuild_terminal_counters(&pool)
        .await
        .expect("rebuild compact terminal counters");
    assert_eq!(
        terminal_counter_sum(&pool, schema, queue).await,
        0,
        "rebuild aggregates done_entries only; compact batches stay direct-counted"
    );
    assert_eq!(
        store
            .queue_counts(&pool, queue)
            .await
            .expect("trusted compact counts after rebuild")
            .terminal,
        3,
        "trusted path after rebuild still counts compact receipt completions directly"
    );
}

async fn live_count_sum(pool: &sqlx::PgPool, schema: &str, queue: &str) -> i64 {
    sqlx::query_scalar::<_, i64>(&format!(
        "SELECT COALESCE(SUM(live_terminal_count), 0)::bigint \
         FROM {schema}.queue_terminal_live_counts WHERE queue = $1"
    ))
    .bind(queue)
    .fetch_one(pool)
    .await
    .expect("sum live_terminal_count")
}

async fn terminal_delta_sum(pool: &sqlx::PgPool, schema: &str, queue: &str) -> i64 {
    sqlx::query_scalar::<_, i64>(&format!(
        "SELECT COALESCE(SUM(terminal_delta), 0)::bigint \
         FROM {schema}.queue_terminal_count_deltas WHERE queue = $1"
    ))
    .bind(queue)
    .fetch_one(pool)
    .await
    .expect("sum terminal_delta")
}

async fn terminal_delta_row_count(pool: &sqlx::PgPool, schema: &str, queue: &str) -> i64 {
    sqlx::query_scalar::<_, i64>(&format!(
        "SELECT count(*)::bigint \
         FROM {schema}.queue_terminal_count_deltas WHERE queue = $1"
    ))
    .bind(queue)
    .fetch_one(pool)
    .await
    .expect("count terminal deltas")
}

async fn terminal_counter_sum(pool: &sqlx::PgPool, schema: &str, queue: &str) -> i64 {
    live_count_sum(pool, schema, queue).await + terminal_delta_sum(pool, schema, queue).await
}

async fn done_entries_count(pool: &sqlx::PgPool, schema: &str, queue: &str) -> i64 {
    sqlx::query_scalar::<_, i64>(&format!(
        "SELECT count(*)::bigint FROM {schema}.done_entries WHERE queue = $1"
    ))
    .bind(queue)
    .fetch_one(pool)
    .await
    .expect("count done_entries")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_striped_claims_probe_stripes_round_robin() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_striped_round_robin";
    let schema = "awa_qs_striped_round_robin";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            queue_stripe_count: 2,
            ..Default::default()
        },
    )
    .await;

    store
        .enqueue_batch(&pool, queue, 1, 4)
        .await
        .expect("Failed to enqueue striped jobs");

    let mut claimed_queues = Vec::new();
    for _ in 0..4 {
        let claimed = store
            .claim_batch(&pool, queue, 1)
            .await
            .expect("Failed to claim striped logical queue");
        assert_eq!(claimed.len(), 1);
        claimed_queues.push(claimed[0].queue.clone());
    }

    assert_eq!(
        claimed_queues,
        vec![
            format!("{queue}#0"),
            format!("{queue}#1"),
            format!("{queue}#0"),
            format!("{queue}#1"),
        ]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_striped_runtime_claims_do_not_deadlock_with_enqueues() {
    let (_db_guard, pool) = setup_pool(20).await;
    let queue = "qs_striped_claim_enqueue";
    let schema = "awa_qs_striped_claim_enqueue";
    let config = QueueStorageConfig {
        schema: schema.to_string(),
        queue_slot_count: 4,
        lease_slot_count: 2,
        queue_stripe_count: 2,
        ..Default::default()
    };
    let store = Arc::new(create_store_with_config(&pool, config).await);

    let (first_enqueue_tx, first_enqueue_rx) = tokio::sync::oneshot::channel();
    let producer_pool = pool.clone();
    let producer_store = Arc::clone(&store);
    let producer = tokio::spawn(async move {
        let mut first_enqueue_tx = Some(first_enqueue_tx);
        for _ in 0..64 {
            producer_store
                .enqueue_batch(&producer_pool, queue, 1, 16)
                .await
                .expect("striped enqueue should not deadlock");
            if let Some(start) = first_enqueue_tx.take() {
                start.send(()).expect("claimer start receiver dropped");
            }
            tokio::task::yield_now().await;
        }
    });

    let claimer_pool = pool.clone();
    let claimer_store = Arc::clone(&store);
    let claimer = tokio::spawn(async move {
        // Otherwise fast empty claims can finish before the first producer
        // commit, making the progress assertion a scheduler race.
        first_enqueue_rx.await.expect("producer did not enqueue");
        let mut claimed_total = 0usize;
        for _ in 0..128 {
            let claimed = claimer_store
                .claim_runtime_batch(&claimer_pool, queue, 8, Duration::ZERO)
                .await
                .expect("striped runtime claim should not deadlock");
            claimed_total += claimed.len();
            tokio::task::yield_now().await;
        }
        claimed_total
    });

    let (_producer_done, claimed_total) = tokio::time::timeout(Duration::from_secs(60), async {
        tokio::try_join!(producer, claimer)
    })
    .await
    .expect("striped enqueue/claim workload timed out")
    .expect("striped enqueue/claim task panicked");

    assert!(
        claimed_total > 0,
        "expected concurrent striped runtime claims to claim at least one job"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_claim_runtime_does_not_wait_for_lease_rotation_lock() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_claim_lease_lock";
    let schema = "awa_qs_runtime_claim_lease_lock";
    let store = create_store(&pool, schema).await;

    store
        .enqueue_batch(&pool, queue, 1, 1)
        .await
        .expect("Failed to enqueue lease-lock job");

    let mut lock_tx = pool.begin().await.expect("Failed to begin lease lock tx");
    sqlx::query(&format!(
        r#"
        SELECT current_slot
        FROM {schema}.lease_ring_state
        WHERE singleton = TRUE
        FOR UPDATE
        "#
    ))
    .execute(lock_tx.as_mut())
    .await
    .expect("Failed to lock lease ring state");

    // `lock_tx` stays open until after the claim returns; a real dependency on
    // the held row lock still times out, while loaded CI gets scheduler headroom.
    let claimed_while_locked = tokio::time::timeout(
        Duration::from_secs(3),
        store.claim_runtime_batch(&pool, queue, 1, Duration::from_secs(30)),
    )
    .await;
    let claimed_while_locked = claimed_while_locked
        .expect("claim should not block on lease ring state lock")
        .expect("claim should succeed while lease ring state is locked");
    assert_eq!(claimed_while_locked.len(), 1);

    lock_tx
        .rollback()
        .await
        .expect("Failed to release lease ring lock");
}

async fn backdate_one_lane_ready_job_run_at(
    pool: &sqlx::PgPool,
    schema: &str,
    job_id: i64,
    run_at: DateTime<Utc>,
) {
    let updated_ready = sqlx::query(&format!(
        "UPDATE {schema}.ready_entries SET run_at = $1 WHERE job_id = $2"
    ))
    .bind(run_at)
    .bind(job_id)
    .execute(pool)
    .await
    .expect("Failed to backdate queue-storage ready row");
    assert_eq!(
        updated_ready.rows_affected(),
        1,
        "expected exactly one ready row for manual aging backdate"
    );

    let updated_segment = sqlx::query(&format!(
        r#"
        WITH target AS (
            SELECT
                ready_slot,
                ready_generation,
                queue,
                priority,
                enqueue_shard,
                lane_seq
            FROM {schema}.ready_entries
            WHERE job_id = $2
        )
        UPDATE {schema}.ready_segments AS segment
        SET first_run_at = $1
        FROM target
        WHERE segment.ready_slot = target.ready_slot
          AND segment.ready_generation = target.ready_generation
          AND segment.queue = target.queue
          AND segment.priority = target.priority
          AND segment.enqueue_shard = target.enqueue_shard
          AND segment.first_lane_seq = target.lane_seq
          AND segment.next_lane_seq = target.lane_seq + 1
        "#
    ))
    .bind(run_at)
    .bind(job_id)
    .execute(pool)
    .await
    .expect("Failed to backdate queue-storage ready segment");
    assert_eq!(
        updated_segment.rows_affected(),
        1,
        "manual aging backdate expects a single-lane ready segment"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_claim_runtime_applies_priority_aging_dynamically() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_dynamic_priority_aging";
    let schema = "awa_qs_dynamic_priority_aging";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            queue_stripe_count: 1,
            lease_claim_receipts: true,
            claim_slot_count: 2,
        },
    )
    .await;

    let aging_interval = Duration::from_secs(60);
    let aged_job_id = enqueue_job(
        &pool,
        &store,
        &RetryJob { id: 1 },
        InsertOpts {
            queue: queue.into(),
            priority: 4,
            ..Default::default()
        },
    )
    .await;

    backdate_one_lane_ready_job_run_at(
        &pool,
        schema,
        aged_job_id,
        Utc::now() - chrono::Duration::seconds(aging_interval.as_secs() as i64 * 4),
    )
    .await;

    let fresh_high_priority_job_id = enqueue_job(
        &pool,
        &store,
        &RetryJob { id: 2 },
        InsertOpts {
            queue: queue.into(),
            priority: 1,
            ..Default::default()
        },
    )
    .await;

    let claimed = store
        .claim_runtime_batch_with_aging(&pool, queue, 1, Duration::ZERO, aging_interval)
        .await
        .expect("Failed to claim aged queue storage job");

    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].job.id, aged_job_id);
    assert_ne!(claimed[0].job.id, fresh_high_priority_job_id);
    assert_eq!(claimed[0].claim.priority, 4);
    assert_eq!(claimed[0].job.priority, 1);
    assert_eq!(
        claimed[0]
            .job
            .metadata
            .get("_awa_original_priority")
            .and_then(|value| value.as_i64()),
        Some(4)
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_aged_completion_stays_compact_and_keeps_lane_priority() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_aged_completion_lane_priority";
    let schema = "awa_qs_aged_completion_lane_priority";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            queue_stripe_count: 1,
            lease_claim_receipts: true,
            claim_slot_count: 2,
        },
    )
    .await;

    let low_id = enqueue_job(
        &pool,
        &store,
        &RetryJob { id: 1 },
        InsertOpts {
            queue: queue.into(),
            priority: 4,
            ..Default::default()
        },
    )
    .await;
    let high_id = enqueue_job(
        &pool,
        &store,
        &RetryJob { id: 2 },
        InsertOpts {
            queue: queue.into(),
            priority: 1,
            ..Default::default()
        },
    )
    .await;

    let aging_interval = Duration::from_secs(60);
    let high_claimed = store
        .claim_runtime_batch_with_aging(&pool, queue, 1, Duration::ZERO, aging_interval)
        .await
        .expect("Failed to claim high-priority job");
    assert_eq!(high_claimed.len(), 1);
    assert_eq!(high_claimed[0].job.id, high_id);
    store
        .complete_runtime_batch(&pool, &high_claimed)
        .await
        .expect("Failed to complete high-priority job");

    backdate_one_lane_ready_job_run_at(
        &pool,
        schema,
        low_id,
        Utc::now() - chrono::Duration::seconds(aging_interval.as_secs() as i64 * 4),
    )
    .await;

    let aged_claimed = store
        .claim_runtime_batch_with_aging(&pool, queue, 1, Duration::ZERO, aging_interval)
        .await
        .expect("Failed to claim aged low-priority job");
    assert_eq!(aged_claimed.len(), 1);
    assert_eq!(aged_claimed[0].job.id, low_id);
    assert_eq!(aged_claimed[0].claim.priority, 4);
    assert_eq!(aged_claimed[0].job.priority, 1);
    store
        .complete_runtime_batch(&pool, &aged_claimed)
        .await
        .expect("Failed to complete aged low-priority job");

    assert_eq!(
        done_entries_count(&pool, schema, queue).await,
        0,
        "aged successful receipt completions should stay on the compact path"
    );
    assert_eq!(
        receipt_completion_batch_count(&pool, &store, queue).await,
        2,
        "both successful completions should use compact receipt batches"
    );

    let stored_priority: i16 = sqlx::query_scalar(&format!(
        "SELECT priority FROM {schema}.terminal_jobs WHERE job_id = $1"
    ))
    .bind(low_id)
    .fetch_one(&pool)
    .await
    .expect("Failed to read aged terminal entry");
    assert_eq!(stored_priority, 4);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_queue_storage_reset_forgets_cached_claimer_lease() {
    let (_db_guard, pool) = setup_pool(10).await;
    let schema = "awa_qs_reset_claimer_cache";
    let store = create_store(&pool, schema).await;
    let queue = "qs_reset_claimer_cache";
    let instance = Uuid::new_v4();
    let ttl = Duration::from_secs(300);
    let idle_threshold = Duration::from_secs(120);

    store
        .enqueue_batch(&pool, queue, 1, 1)
        .await
        .expect("failed to enqueue job");
    let claimed = store
        .claim_runtime_batch_with_aging_for_instance(
            &pool,
            queue,
            1,
            Duration::from_secs(300),
            Duration::from_secs(60),
            instance,
            1,
            ttl,
            idle_threshold,
        )
        .await
        .expect("claim should succeed");
    assert_eq!(claimed.len(), 1);
    assert_eq!(store.cached_claimer_lease_count(), 1);

    store.reset(&pool).await.expect("failed to reset store");
    assert_eq!(
        store.cached_claimer_lease_count(),
        0,
        "reset truncates queue_claimer_leases, so cached leases must go too"
    );
    store
        .enqueue_batch(&pool, queue, 1, 1)
        .await
        .expect("failed to enqueue job after reset");
    let claimed = store
        .claim_runtime_batch_with_aging_for_instance(
            &pool,
            queue,
            1,
            Duration::from_secs(300),
            Duration::from_secs(60),
            instance,
            1,
            ttl,
            idle_threshold,
        )
        .await
        .expect("claim after reset should succeed");
    assert_eq!(claimed.len(), 1);

    let owned: i64 = sqlx::query_scalar(&format!(
        "SELECT count(*)::bigint FROM {schema}.queue_claimer_leases WHERE queue = $1 AND owner_instance_id = $2"
    ))
    .bind(queue)
    .bind(instance)
    .fetch_one(&pool)
    .await
    .expect("failed to count claimer leases");
    assert_eq!(
        owned, 1,
        "a claim right after reset must take a real claimer lease, not a cached one"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_queue_storage_claimer_cache_rechecks_reduced_target_after_lease_loss() {
    let (_db_guard, pool) = setup_pool(10).await;
    let schema = "awa_qs_claimer_cache_target";
    let store = create_store(&pool, schema).await;
    let queue = "qs_claimer_cache_target";
    let instance = Uuid::new_v4();
    let other = Uuid::new_v4();
    let ttl = Duration::from_secs(300);
    let idle = Duration::from_secs(120);
    store.enqueue_batch(&pool, queue, 1, 3).await.unwrap();
    // Own slot 1 while another active instance occupies slot 0.
    sqlx::query(&format!(
        "INSERT INTO {schema}.queue_claimer_state (queue, target_claimers, updated_at)
         VALUES ($1, 2, now() + interval '1 hour');
         "
    ))
    .bind(queue)
    .execute(&pool)
    .await
    .unwrap();
    for (slot, owner) in [(0_i16, other), (1_i16, instance)] {
        sqlx::query(&format!(
            "INSERT INTO {schema}.queue_claimer_leases
             (queue, claimer_slot, owner_instance_id, lease_epoch, leased_at, last_claimed_at, expires_at)
             VALUES ($1, $2, $3, 0, now(), now(), now() + interval '1 hour')"
        ))
        .bind(queue).bind(slot).bind(owner).execute(&pool).await.unwrap();
    }
    let claimed = store
        .claim_runtime_batch_with_aging_for_instance(
            &pool,
            queue,
            1,
            ttl,
            Duration::ZERO,
            instance,
            2,
            ttl,
            idle,
        )
        .await
        .unwrap();
    assert_eq!(claimed.len(), 1);
    assert_eq!(store.cached_claimer_lease_count(), 1);
    // An external coordination change is allowed to lag until the cache TTL.
    // After it expires, the old owner must not acquire the now-disallowed
    // second slot or bypass the active owner in slot 0.
    sqlx::query(&format!(
        "UPDATE {schema}.queue_claimer_state SET target_claimers = 1 WHERE queue = $1"
    ))
    .bind(queue)
    .execute(&pool)
    .await
    .unwrap();
    sqlx::query(&format!(
        "DELETE FROM {schema}.queue_claimer_leases WHERE queue = $1 AND claimer_slot = 1"
    ))
    .bind(queue)
    .execute(&pool)
    .await
    .unwrap();
    tokio::time::sleep(Duration::from_millis(300)).await;
    let denied = store
        .claim_runtime_batch_with_aging_for_instance(
            &pool,
            queue,
            1,
            ttl,
            Duration::ZERO,
            instance,
            2,
            ttl,
            idle,
        )
        .await
        .unwrap();
    assert!(
        denied.is_empty(),
        "expired cache must recheck target and ownership"
    );
    assert_eq!(store.cached_claimer_lease_count(), 0);
    assert_eq!(
        store
            .claim_runtime_batch(&pool, queue, 2, ttl)
            .await
            .unwrap()
            .len(),
        2,
        "coordination denial must leave the remaining work claimable"
    );
}

/// Claim once on a fresh gate, so the claimer target is recomputed.
async fn claim_once_for_target(store: &QueueStorage, pool: &sqlx::PgPool, queue: &str) {
    let ttl = Duration::from_secs(300);
    store
        .claim_runtime_batch_with_aging_for_instance(
            pool,
            queue,
            1,
            ttl,
            Duration::ZERO,
            Uuid::new_v4(),
            4,
            ttl,
            Duration::from_secs(120),
        )
        .await
        .expect("claim should succeed");
}

async fn claimer_state_row(
    pool: &sqlx::PgPool,
    schema: &str,
    queue: &str,
) -> (i16, String, DateTime<Utc>) {
    sqlx::query_as(&format!(
        "SELECT target_claimers, xmin::text, updated_at
         FROM {schema}.queue_claimer_state WHERE queue = $1"
    ))
    .bind(queue)
    .fetch_one(pool)
    .await
    .expect("claimer state row")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_queue_storage_claimer_target_refresh_writes_only_a_change() {
    let (_db_guard, pool) = setup_pool(10).await;
    let schema = "awa_qs_claimer_target_writes";
    let store = create_store(&pool, schema).await;
    let queue = "qs_claimer_target_writes";
    // A stale row whose target an empty queue keeps at 1.
    sqlx::query(&format!(
        "INSERT INTO {schema}.queue_claimer_state (queue, target_claimers, updated_at)
         VALUES ($1, 1, now() - interval '1 hour')"
    ))
    .bind(queue)
    .execute(&pool)
    .await
    .unwrap();
    let before = claimer_state_row(&pool, schema, queue).await;
    claim_once_for_target(&store, &pool, queue).await;
    assert_eq!(
        claimer_state_row(&pool, schema, queue).await,
        before,
        "an unchanged target leaves the row as it was"
    );

    // A backlog raises the target, and that change is written.
    store.enqueue_batch(&pool, queue, 1, 100).await.unwrap();
    claim_once_for_target(&store, &pool, queue).await;
    let (target, xmin, updated_at) = claimer_state_row(&pool, schema, queue).await;
    assert_eq!(target, 4);
    assert_ne!(xmin, before.1);
    assert!(updated_at > before.2);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_queue_storage_claimer_target_refresh_does_not_wait_on_a_locked_row() {
    let (_db_guard, pool) = setup_pool(10).await;
    let schema = "awa_qs_claimer_target_lock";
    let store = create_store(&pool, schema).await;
    let queue = "qs_claimer_target_lock";
    sqlx::query(&format!(
        "INSERT INTO {schema}.queue_claimer_state (queue, target_claimers, updated_at)
         VALUES ($1, 1, now() - interval '1 hour')"
    ))
    .bind(queue)
    .execute(&pool)
    .await
    .unwrap();
    // Another instance holds the row, as one mid-refresh would.
    let mut holder = pool.begin().await.unwrap();
    sqlx::query(&format!(
        "SELECT 1 FROM {schema}.queue_claimer_state WHERE queue = $1 FOR UPDATE"
    ))
    .bind(queue)
    .execute(&mut *holder)
    .await
    .unwrap();
    tokio::time::timeout(
        Duration::from_secs(5),
        claim_once_for_target(&store, &pool, queue),
    )
    .await
    .expect("a refresh that leaves the target unchanged must not wait on the row lock");
    holder.rollback().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_bounded_claimers_limit_active_claimers_per_queue() {
    let (_db_guard, pool) = setup_pool(10).await;
    let schema = "awa_qs_bounded_claimers_limit";
    let store = create_store(&pool, schema).await;
    let queue = "qs_bounded_claimers_limit";
    let instance_a = Uuid::new_v4();
    let instance_b = Uuid::new_v4();
    let ttl = Duration::from_secs(30);
    let idle_threshold = Duration::from_secs(10);

    let lease_a = store
        .acquire_queue_claimer(&pool, queue, instance_a, 1, ttl, idle_threshold)
        .await
        .expect("instance A should acquire claimer")
        .expect("instance A should get a claimer slot");
    assert_eq!(lease_a.claimer_slot, 0);

    let lease_b = store
        .acquire_queue_claimer(&pool, queue, instance_b, 1, ttl, idle_threshold)
        .await
        .expect("instance B acquire should succeed");
    assert!(
        lease_b.is_none(),
        "bounded claimers should block extra owners"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_bounded_claimers_can_steal_idle_slot() {
    let (_db_guard, pool) = setup_pool(10).await;
    let schema = "awa_qs_bounded_claimers_idle";
    let store = create_store(&pool, schema).await;
    let queue = "qs_bounded_claimers_idle";
    let instance_a = Uuid::new_v4();
    let instance_b = Uuid::new_v4();
    let ttl = Duration::from_secs(3);
    let idle_threshold = Duration::from_millis(500);

    let lease_a = store
        .acquire_queue_claimer(&pool, queue, instance_a, 1, ttl, idle_threshold)
        .await
        .expect("instance A should acquire claimer")
        .expect("instance A should get a claimer slot");

    sqlx::query(&format!(
        "UPDATE {schema}.queue_claimer_leases SET last_claimed_at = $1 WHERE queue = $2 AND claimer_slot = $3"
    ))
    .bind(Utc::now() - chrono::Duration::milliseconds(1_000))
    .bind(queue)
    .bind(lease_a.claimer_slot)
    .execute(&pool)
    .await
    .expect("failed to age claimer lease idle");

    let lease_b = store
        .acquire_queue_claimer(&pool, queue, instance_b, 1, ttl, idle_threshold)
        .await
        .expect("instance B should acquire idle claimer")
        .expect("instance B should steal idle claimer slot");

    assert_eq!(lease_b.claimer_slot, lease_a.claimer_slot);
    assert!(
        lease_b.lease_epoch > lease_a.lease_epoch,
        "stealing should bump the lease epoch"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_claimer_heartbeat_skips_fresh_lease() {
    let (_db_guard, pool) = setup_pool(10).await;
    let schema = "awa_qs_bounded_claimers_heartbeat";
    let store = create_store(&pool, schema).await;
    let queue = "qs_bounded_claimers_heartbeat";
    let instance = Uuid::new_v4();
    let ttl = Duration::from_secs(300);
    let idle_threshold = Duration::from_secs(120);

    let lease = store
        .acquire_queue_claimer(&pool, queue, instance, 1, ttl, idle_threshold)
        .await
        .expect("instance should acquire claimer")
        .expect("instance should get a claimer slot");

    let before: DateTime<Utc> = sqlx::query_scalar(&format!(
        "SELECT last_claimed_at FROM {schema}.queue_claimer_leases WHERE queue = $1 AND claimer_slot = $2"
    ))
    .bind(queue)
    .bind(lease.claimer_slot)
    .fetch_one(&pool)
    .await
    .expect("failed to read initial heartbeat");

    store
        .enqueue_batch(&pool, queue, 1, 1)
        .await
        .expect("failed to enqueue fresh-lease claim job");
    let claimed = store
        .claim_runtime_batch_with_aging_for_instance(
            &pool,
            queue,
            1,
            Duration::from_secs(300),
            Duration::from_secs(60),
            instance,
            1,
            ttl,
            idle_threshold,
        )
        .await
        .expect("fresh lease claim should succeed");
    assert_eq!(claimed.len(), 1);

    let after_fresh: DateTime<Utc> = sqlx::query_scalar(&format!(
        "SELECT last_claimed_at FROM {schema}.queue_claimer_leases WHERE queue = $1 AND claimer_slot = $2"
    ))
    .bind(queue)
    .bind(lease.claimer_slot)
    .fetch_one(&pool)
    .await
    .expect("failed to read skipped heartbeat");
    assert_eq!(
        after_fresh, before,
        "fresh heartbeat should not rewrite queue_claimer_leases"
    );

    sqlx::query(&format!(
        "UPDATE {schema}.queue_claimer_leases SET last_claimed_at = $1 WHERE queue = $2 AND claimer_slot = $3"
    ))
    .bind(
        Utc::now()
            - chrono::Duration::from_std(idle_threshold + Duration::from_secs(1))
                .expect("idle threshold should fit chrono duration"),
    )
    .bind(queue)
    .bind(lease.claimer_slot)
    .execute(&pool)
    .await
    .expect("failed to age claimer lease heartbeat");
    // Claims reuse this instance's cached claimer lease for a short TTL.
    tokio::time::sleep(Duration::from_millis(300)).await;

    store
        .enqueue_batch(&pool, queue, 1, 1)
        .await
        .expect("failed to enqueue stale-lease claim job");
    let claimed = store
        .claim_runtime_batch_with_aging_for_instance(
            &pool,
            queue,
            1,
            Duration::from_secs(300),
            Duration::from_secs(60),
            instance,
            1,
            ttl,
            idle_threshold,
        )
        .await
        .expect("stale lease claim should succeed");
    assert_eq!(claimed.len(), 1);

    let after_stale: DateTime<Utc> = sqlx::query_scalar(&format!(
        "SELECT last_claimed_at FROM {schema}.queue_claimer_leases WHERE queue = $1 AND claimer_slot = $2"
    ))
    .bind(queue)
    .bind(lease.claimer_slot)
    .fetch_one(&pool)
    .await
    .expect("failed to read refreshed heartbeat");
    assert!(
        after_stale > after_fresh,
        "stale heartbeat should refresh queue_claimer_leases"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_runtime_counts_blocked_then_pruned_queue_prune_attempts() {
    let (_db_guard, pool) = setup_pool(20).await;
    let queue = "qs_prune_attempt_metric";
    let schema = "awa_qs_prune_attempt_metric";
    let store_config = QueueStorageConfig {
        schema: schema.to_string(),
        queue_slot_count: 4,
        lease_slot_count: 2,
        lease_claim_receipts: false,
        ..Default::default()
    };
    let store = create_store_with_config(&pool, store_config.clone()).await;

    // Enqueue before the client starts so the job's rows are in slot 0, the
    // slot the ring prunes first, whatever the maintenance timing.
    let job_id = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 4001 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;
    let mut reader_tx = pool.begin().await.expect("begin reader tx");
    sqlx::query(&format!(
        "LOCK TABLE {schema}.ready_segments_0 IN ACCESS SHARE MODE"
    ))
    .execute(reader_tx.as_mut())
    .await
    .expect("reader lock");

    let _metrics_guard = GLOBAL_METRICS_TEST_LOCK.lock().await;
    let (exporter, meter_provider) = install_in_memory_metrics();
    let client = Client::builder(pool.clone())
        .queue(
            queue,
            QueueConfig {
                max_workers: 4,
                poll_interval: Duration::from_millis(25),
                ..QueueConfig::default()
            },
        )
        .queue_storage(
            store_config,
            Duration::from_millis(100),
            Duration::from_millis(50),
        )
        .claim_rotate_interval(Duration::from_secs(60))
        .prune_lock_timeout(Duration::from_millis(20))
        .register_worker(CompleteWorker)
        .promote_interval(Duration::from_millis(25))
        .leader_election_interval(Duration::from_millis(100))
        .leader_check_interval(Duration::from_millis(50))
        .heartbeat_rescue_interval(Duration::from_millis(100))
        .deadline_rescue_interval(Duration::from_millis(100))
        .callback_rescue_interval(Duration::from_millis(25))
        .build()
        .expect("build prune metric client");
    client.start().await.expect("start prune metric client");

    wait_for_job_state(
        &store,
        &pool,
        job_id,
        &[JobState::Completed],
        Duration::from_secs(15),
    )
    .await;

    let attempts_by_outcome = || {
        meter_provider.force_flush().expect("flush metrics");
        let resource_metrics = exporter.get_finished_metrics().expect("read metrics");
        let mut totals: std::collections::BTreeMap<String, u64> = Default::default();
        for resource in &resource_metrics {
            for scope in resource.scope_metrics() {
                for metric in scope.metrics() {
                    if metric.name() != "awa.maintenance.prune.attempts" {
                        continue;
                    }
                    let AggregatedMetrics::U64(MetricData::Sum(sum)) = metric.data() else {
                        continue;
                    };
                    for point in sum.data_points() {
                        let attribute = |key: &str| {
                            point
                                .attributes()
                                .find(|kv| kv.key.as_str() == key)
                                .map(|kv| kv.value.as_str().into_owned())
                                .unwrap_or_default()
                        };
                        *totals
                            .entry(format!(
                                "{}/{}",
                                attribute("awa.ring"),
                                attribute("awa.ring.outcome")
                            ))
                            .or_default() += point.value();
                    }
                }
            }
        }
        totals
    };
    let queue_attempts = |outcome: &str| {
        attempts_by_outcome()
            .get(&format!("queue/{outcome}"))
            .copied()
            .unwrap_or(0)
    };

    let deadline = Instant::now() + Duration::from_secs(30);
    while queue_attempts("blocked") == 0 {
        assert!(
            Instant::now() < deadline,
            "queue prune never reported blocked while a reader held the queue segment; \
             attempts so far: {:?}",
            attempts_by_outcome()
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(queue_attempts("pruned"), 0);

    reader_tx.rollback().await.expect("release reader lock");
    let deadline = Instant::now() + Duration::from_secs(30);
    while queue_attempts("pruned") == 0 {
        assert!(
            Instant::now() < deadline,
            "queue prune never completed after the reader released; attempts so far: {:?}",
            attempts_by_outcome()
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    client.shutdown(Duration::from_secs(5)).await;
}

#[derive(Clone, Copy, Debug)]
enum PruneRing {
    Queue,
    Lease,
    Claim,
}

async fn prune_ring(
    store: &QueueStorage,
    pool: &sqlx::PgPool,
    ring: PruneRing,
) -> Result<PruneOutcome, AwaError> {
    match ring {
        PruneRing::Queue => store.prune_oldest(pool, Duration::ZERO).await,
        PruneRing::Lease => store.prune_oldest_leases(pool).await,
        PruneRing::Claim => store.prune_oldest_claims(pool).await,
    }
}

async fn prune_ring_retrying_blocked(
    store: &QueueStorage,
    pool: &sqlx::PgPool,
    ring: PruneRing,
    slot: i32,
) -> PruneOutcome {
    let deadline = Instant::now() + ci_timing::scaled_timeout(Duration::from_secs(5));
    loop {
        let outcome = prune_ring(store, pool, ring)
            .await
            .unwrap_or_else(|err| panic!("prune {ring:?} ring: {err}"));
        match outcome {
            PruneOutcome::Blocked { slot: blocked }
                if blocked == slot && Instant::now() < deadline =>
            {
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            other => return other,
        }
    }
}

/// A reader holds `locked_relation` so prune must wait for its exclusive lock.
/// With a short timeout prune gives up as `Blocked` only after that timeout;
/// with a long timeout it waits out a reader that releases part-way and then
/// completes.
async fn assert_prune_waits_for_configured_lock_timeout(
    pool: &sqlx::PgPool,
    config: &QueueStorageConfig,
    ring: PruneRing,
    locked_relation: &str,
    expected_after_release: fn(&PruneOutcome) -> bool,
) {
    let short_timeout = Duration::from_millis(300);
    let short_store = QueueStorage::new(config.clone())
        .expect("short-timeout store")
        .with_prune_lock_timeout(short_timeout)
        .expect("short prune lock timeout");
    assert_eq!(short_store.prune_lock_timeout(), short_timeout);

    let mut reader_tx = pool.begin().await.expect("begin reader tx");
    sqlx::query(&format!(
        "LOCK TABLE {locked_relation} IN ACCESS SHARE MODE"
    ))
    .execute(reader_tx.as_mut())
    .await
    .expect("reader lock");

    let started = Instant::now();
    let blocked = prune_ring(&short_store, pool, ring)
        .await
        .expect("prune under reader lock");
    let elapsed = started.elapsed();
    assert!(
        matches!(blocked, PruneOutcome::Blocked { .. }),
        "{ring:?} prune must report Blocked while the reader holds its lock, got {blocked:?}"
    );
    assert!(
        elapsed >= short_timeout,
        "{ring:?} prune gave up after {elapsed:?}, before the {short_timeout:?} lock timeout"
    );
    assert!(
        elapsed < Duration::from_secs(10),
        "{ring:?} prune waited {elapsed:?} for a {short_timeout:?} lock timeout"
    );

    let long_store = QueueStorage::new(config.clone())
        .expect("long-timeout store")
        .with_prune_lock_timeout(Duration::from_secs(60))
        .expect("long prune lock timeout");
    let reader_hold = Duration::from_millis(600);
    let release = tokio::spawn(async move {
        tokio::time::sleep(reader_hold).await;
        reader_tx.rollback().await.expect("release reader lock");
    });
    let started = Instant::now();
    let outcome = prune_ring(&long_store, pool, ring)
        .await
        .expect("prune after reader release");
    let elapsed = started.elapsed();
    release.await.expect("release task");
    assert!(
        expected_after_release(&outcome),
        "{ring:?} prune with a long lock timeout must outwait the reader and finish, got {outcome:?}"
    );
    assert!(
        elapsed >= short_timeout,
        "{ring:?} prune returned after {elapsed:?} instead of waiting for the reader"
    );
}

async fn sealed_prune_store(pool: &sqlx::PgPool, schema: &str) -> QueueStorage {
    let store = create_store_with_config(
        pool,
        QueueStorageConfig {
            schema: schema.to_owned(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            claim_slot_count: 4,
            lease_claim_receipts: true,
            ..Default::default()
        },
    )
    .await;
    store.enqueue_batch(pool, "sealed", 2, 2).await.unwrap();
    let sealed = store
        .claim_runtime_batch(pool, "sealed", 2, Duration::ZERO)
        .await
        .unwrap();
    assert_eq!(
        store
            .complete_runtime_batch(pool, &sealed)
            .await
            .unwrap()
            .len(),
        2
    );
    assert!(matches!(
        store.rotate(pool).await.unwrap(),
        RotateOutcome::Rotated { slot: 1, .. }
    ));
    assert!(matches!(
        store.rotate_claims(pool).await.unwrap(),
        RotateOutcome::Rotated { slot: 1, .. }
    ));
    store
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_prune_wins_against_overlapping_claim_transactions() {
    for millis in [400, 500, 550] {
        prune_with_overlapping_claims(Duration::from_millis(millis)).await;
    }
}

async fn prune_with_overlapping_claims(hold: Duration) {
    let (_guard, pool) = setup_pool(12).await;
    let schema = "awa_qs_prune_overlap";
    let store = Arc::new(sealed_prune_store(&pool, schema).await);
    let held_queues = ["held_a", "held_b", "held_c", "held_d"];
    for queue in held_queues {
        store.enqueue_batch(&pool, queue, 2, 1).await.unwrap();
    }
    store.enqueue_batch(&pool, "live", 2, 2_000).await.unwrap();

    // Independent lanes ensure every holder really claims a row. Each
    // transaction outlasts the longest single upgrade request.
    let mut traffic = tokio::task::JoinSet::new();
    let (started, mut ready) = tokio::sync::mpsc::channel(held_queues.len());
    for (index, queue) in held_queues.into_iter().enumerate() {
        let pool = pool.clone();
        let started = started.clone();
        traffic.spawn(async move {
            tokio::time::sleep(hold / 4 * index as u32).await;
            let mut first = true;
            loop {
                let mut tx = pool.begin().await.unwrap();
                let count: i64 = sqlx::query_scalar(
                    "SELECT count(*) FROM awa_qs_prune_overlap.claim_ready_runtime($1, 1, 0, 0)",
                )
                .bind(queue)
                .fetch_one(tx.as_mut())
                .await
                .unwrap();
                assert_eq!(count, 1);
                if first {
                    started.send(()).await.unwrap();
                    first = false;
                }
                tokio::time::sleep(hold).await;
                tx.rollback().await.unwrap();
            }
        });
    }
    drop(started);
    let progress = Arc::new(AtomicUsize::new(0));
    for deadline in [Duration::ZERO, Duration::from_secs(30)] {
        let store = store.clone();
        let pool = pool.clone();
        let progress = progress.clone();
        traffic.spawn(async move {
            loop {
                let claimed = store
                    .claim_runtime_batch(&pool, "live", 2, deadline)
                    .await
                    .unwrap();
                let jobs: Vec<_> = claimed
                    .iter()
                    .map(|entry| (entry.job.id, entry.job.run_lease))
                    .collect();
                if !jobs.is_empty() {
                    assert_eq!(
                        store.heartbeat_batch(&pool, &jobs).await.unwrap(),
                        jobs.len()
                    );
                    let completed = store.complete_runtime_batch(&pool, &claimed).await.unwrap();
                    assert_eq!(completed.len(), jobs.len());
                    progress.fetch_add(completed.len(), Ordering::Relaxed);
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        });
    }

    let outcomes =
        tokio::time::timeout(ci_timing::scaled_timeout(Duration::from_secs(15)), async {
            for _ in held_queues {
                ready.recv().await.expect("every holder claimed a job");
            }
            let before = progress.load(Ordering::Relaxed);
            let mut outcomes = Vec::new();
            for _ in 0..2 {
                let outcome = store.prune_oldest(&pool, Duration::ZERO).await.unwrap();
                outcomes.push(outcome);
                if matches!(outcome, PruneOutcome::Pruned { slot: 0, .. }) {
                    break;
                }
            }
            assert!(
                progress.load(Ordering::Relaxed) > before,
                "live queue stalled during {outcomes:?}"
            );
            outcomes
        })
        .await
        .expect("bounded queue prune");
    traffic.abort_all();
    while let Some(result) = traffic.join_next().await {
        let error = result.expect_err("traffic runs until cancelled");
        assert!(error.is_cancelled(), "traffic failed: {error}");
    }
    assert!(
        matches!(outcomes.last(), Some(PruneOutcome::Pruned { slot: 0, .. })),
        "hold={hold:?}: {outcomes:?}"
    );
    let remaining: i64 =
        sqlx::query_scalar("SELECT count(*) FROM awa_qs_prune_overlap.ready_entries_0")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(remaining, 0);
    assert!(matches!(
        store.rotate(&pool).await.unwrap(),
        RotateOutcome::Rotated { slot: 2, .. }
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_claim_prune_rescue_locks_row_local_before_compact() {
    let (_guard, pool) = setup_pool(6).await;
    let store = sealed_prune_store(&pool, "awa_qs_deadline_order").await;
    let cursor = "rescue_cursor_claimed_at";
    let mut blocker = pool.begin().await.unwrap();
    sqlx::query("LOCK TABLE awa_qs_deadline_order.lease_claim_batches_1 IN ACCESS EXCLUSIVE MODE")
        .execute(blocker.as_mut())
        .await
        .unwrap();
    let release = async {
        wait_for_lock_waiter(&pool, cursor).await;
        let locked: bool = sqlx::query_scalar(
            "SELECT EXISTS (
                 SELECT 1 FROM pg_locks AS waiting JOIN pg_locks AS held USING (pid, database)
                 WHERE waiting.database = (SELECT oid FROM pg_database WHERE datname = current_database())
                   AND waiting.relation = 'awa_qs_deadline_order.lease_claim_batches_1'::regclass
                   AND NOT waiting.granted
                   AND held.relation = 'awa_qs_deadline_order.lease_claims_1'::regclass
                   AND held.granted
             )",
        )
        .fetch_one(&pool)
        .await
        .unwrap();
        blocker.commit().await.unwrap();
        assert!(
            locked,
            "rescue of {cursor} must follow claim prune's partition order"
        );
    };
    let (result, ()) = tokio::join!(
        store.rescue_stale_heartbeats(&pool, Duration::from_secs(60)),
        release
    );
    result.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_prune_lock_timeout_is_configurable() {
    let (_db_guard, pool) = setup_pool(8).await;
    let schema = "awa_qs_prune_lt_queue";
    let store = create_store(&pool, schema).await;
    store.enqueue_batch(&pool, "q", 1, 1).await.unwrap();
    let claims = store.claim_batch(&pool, "q", 1).await.unwrap();
    assert_eq!(store.complete_batch(&pool, &claims).await.unwrap(), 1);
    assert!(matches!(
        store.rotate(&pool).await.unwrap(),
        RotateOutcome::Rotated { .. }
    ));

    let config = QueueStorageConfig {
        schema: schema.to_string(),
        queue_slot_count: 4,
        lease_slot_count: 2,
        lease_claim_receipts: false,
        ..Default::default()
    };
    assert_prune_waits_for_configured_lock_timeout(
        &pool,
        &config,
        PruneRing::Queue,
        &format!("{schema}.ready_segments_0"),
        |outcome| matches!(outcome, PruneOutcome::Pruned { .. }),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_lease_prune_lock_timeout_is_configurable() {
    let (_db_guard, pool) = setup_pool(8).await;
    let schema = "awa_qs_prune_lt_lease";
    let store = create_store(&pool, schema).await;
    store.enqueue_batch(&pool, "q", 1, 2).await.unwrap();
    let claimed = store
        .claim_runtime_batch(&pool, "q", 2, Duration::from_secs(60))
        .await
        .unwrap();
    assert_eq!(claimed.len(), 2);
    assert!(matches!(
        store.rotate_leases(&pool).await.unwrap(),
        RotateOutcome::Rotated { slot: 1, .. }
    ));

    let config = QueueStorageConfig {
        schema: schema.to_string(),
        queue_slot_count: 4,
        lease_slot_count: 2,
        lease_claim_receipts: false,
        ..Default::default()
    };
    assert_prune_waits_for_configured_lock_timeout(
        &pool,
        &config,
        PruneRing::Lease,
        &format!("{schema}.leases_0"),
        |outcome| {
            matches!(
                outcome,
                PruneOutcome::SkippedActive {
                    reason: SkipReason::LeaseActive,
                    ..
                }
            )
        },
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_claim_prune_lock_timeout_is_configurable() {
    let (_db_guard, pool) = setup_pool(8).await;
    let schema = "awa_qs_prune_lt_claim";
    let config = QueueStorageConfig {
        schema: schema.to_string(),
        queue_slot_count: 4,
        lease_slot_count: 2,
        claim_slot_count: 4,
        lease_claim_receipts: true,
        ..Default::default()
    };
    let store = create_store_with_config(&pool, config.clone()).await;
    sqlx::query(&format!(
        r#"
        INSERT INTO {schema}.lease_claims (
            claim_slot, job_id, run_lease, ready_slot, ready_generation,
            queue, priority, attempt, max_attempts, lane_seq
        ) VALUES (0, 1001, 1, 0, 0, 'synthetic', 2, 1, 25, 1001)
        "#
    ))
    .execute(&pool)
    .await
    .expect("seed claim");
    sqlx::query(&format!(
        "INSERT INTO {schema}.lease_claim_closures (claim_slot, job_id, run_lease, outcome) \
         VALUES (0, 1001, 1, 'completed')"
    ))
    .execute(&pool)
    .await
    .expect("seed closure");
    assert!(matches!(
        store.rotate_claims(&pool).await.unwrap(),
        RotateOutcome::Rotated { slot: 1, .. }
    ));

    assert_prune_waits_for_configured_lock_timeout(
        &pool,
        &config,
        PruneRing::Claim,
        &format!("{schema}.lease_claims_0"),
        |outcome| matches!(outcome, PruneOutcome::Pruned { .. }),
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_prune_oldest_blocks_on_reader_lock() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_prune_reader_lock";
    let schema = "awa_qs_runtime_prune_reader_lock";
    let store = create_store(&pool, schema).await;

    store
        .enqueue_batch(&pool, queue, 1, 1)
        .await
        .expect("Failed to enqueue prune-reader job");
    let claimed = store
        .claim_batch(&pool, queue, 1)
        .await
        .expect("Failed to claim prune-reader job");
    assert_eq!(claimed.len(), 1);
    let completed = store
        .complete_batch(&pool, &claimed)
        .await
        .expect("Failed to complete prune-reader job");
    assert_eq!(completed, 1);

    let rotated = store
        .rotate(&pool)
        .await
        .expect("Failed to rotate queue ring for prune-reader test");
    assert!(
        matches!(rotated, RotateOutcome::Rotated { slot: 1, .. }),
        "unexpected rotate outcome: {rotated:?}"
    );

    let mut reader_tx = pool.begin().await.expect("Failed to begin reader lock tx");
    sqlx::query(&format!(
        "LOCK TABLE {schema}.ready_entries_0, {schema}.done_entries_0 IN ACCESS SHARE MODE"
    ))
    .execute(reader_tx.as_mut())
    .await
    .expect("Failed to lock ready/done reader tables");

    let blocked = store
        .prune_oldest(&pool, Duration::ZERO)
        .await
        .expect("Failed to prune while reader lock held");
    assert!(
        matches!(blocked, PruneOutcome::Blocked { slot: 0 }),
        "unexpected prune outcome while reader lock held: {blocked:?}"
    );

    reader_tx
        .rollback()
        .await
        .expect("Failed to release reader lock");

    let pruned = prune_retrying_blocked(&store, &pool, Duration::ZERO, 0).await;
    assert!(
        matches!(pruned, PruneOutcome::Pruned { slot: 0, .. }),
        "unexpected prune outcome after reader lock release: {pruned:?}"
    );
}

/// The prune `lock_timeout` covers every statement after it is set, not
/// only the `LOCK TABLE` on the slot's children. A statement that waits on
/// another table's lock — here the failed-row carry, its count deltas, the
/// rollup fold and the live-counter cleanup — must roll the whole prune back
/// and report `Blocked`, leaving the slot to the next attempt.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_prune_lock_timeout_after_child_locks_reports_blocked() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_prune_late_lock_timeout";
    let schema = "awa_qs_prune_late_lock_timeout";
    let store = create_store(&pool, schema).await;

    store
        .enqueue_batch(&pool, queue, 1, 1)
        .await
        .expect("enqueue completed job");
    let claimed = store
        .claim_batch(&pool, queue, 1)
        .await
        .expect("claim completed job");
    store
        .complete_batch(&pool, &claimed)
        .await
        .expect("complete job");

    let failed_job_id = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 1 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;
    let claimed = store
        .claim_runtime_batch(&pool, queue, 1, Duration::from_secs(30))
        .await
        .expect("claim failing job")
        .into_iter()
        .next()
        .expect("missing claimed job");
    store
        .fail_terminal(&pool, failed_job_id, claimed.job.run_lease, "boom", None)
        .await
        .expect("fail job")
        .expect("running job should fail");

    let rotated = store.rotate(&pool).await.expect("rotate");
    assert!(
        matches!(rotated, RotateOutcome::Rotated { slot: 1, .. }),
        "unexpected rotate outcome: {rotated:?}"
    );

    let retention = Duration::from_secs(3600);
    for held in [
        format!("{schema}.done_entries_1"),
        format!("{schema}.queue_terminal_count_deltas_1"),
        format!("{schema}.queue_terminal_rollups"),
        format!("{schema}.queue_terminal_live_counts"),
    ] {
        let mut holder = pool.begin().await.expect("begin lock holder");
        sqlx::query(&format!("LOCK TABLE {held} IN SHARE MODE"))
            .execute(holder.as_mut())
            .await
            .expect("hold share lock");

        let outcome = store.prune_oldest(&pool, retention).await;
        assert!(
            matches!(outcome, Ok(PruneOutcome::Blocked { slot: 0 })),
            "prune waiting on {held} should report Blocked, got {outcome:?}"
        );

        holder.rollback().await.expect("release share lock");

        assert_eq!(
            done_entries_count(&pool, schema, queue).await,
            2,
            "blocked prune on {held} must not truncate or carry rows"
        );
        let rollup_rows: i64 = sqlx::query_scalar(&format!(
            "SELECT count(*)::bigint FROM {schema}.queue_terminal_rollups"
        ))
        .fetch_one(&pool)
        .await
        .expect("count rollups");
        assert_eq!(
            rollup_rows, 0,
            "blocked prune on {held} must not fold rollups"
        );
        assert_invariant_holds(
            &pool,
            schema,
            queue,
            &format!("after prune blocked on {held}"),
        )
        .await;
    }

    let pruned = prune_retrying_blocked(&store, &pool, retention, 0).await;
    assert!(
        matches!(
            pruned,
            PruneOutcome::Pruned {
                slot: 0,
                carried_failed_rows: 1
            }
        ),
        "unexpected prune outcome after locks released: {pruned:?}"
    );
    assert_invariant_holds(&pool, schema, queue, "after prune").await;
    let counts = store.queue_counts(&pool, queue).await.expect("counts");
    assert_eq!(counts.terminal, 2, "rollup (1) + carried live row (1)");
}

/// Terminal-delta rollup shares prune's lock timeout. A timeout on the
/// live-counter fold, after the delta child is locked, must report a blocked
/// slot rather than fail the rollup pass, and the pass stops there instead of
/// waiting out the same timeout on every remaining slot.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_terminal_count_delta_rollup_lock_timeout_after_child_lock_reports_blocked() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_terminal_delta_rollup_late_lock";
    let schema = "awa_qs_terminal_delta_rollup_late_lock";
    let store = create_store(&pool, schema).await;

    for _ in 0..2 {
        store
            .enqueue_batch(&pool, queue, 1, 3)
            .await
            .expect("enqueue");
        let claimed = store.claim_batch(&pool, queue, 3).await.expect("claim");
        store
            .complete_batch(&pool, &claimed)
            .await
            .expect("complete");
        match store.rotate(&pool).await.expect("rotate") {
            RotateOutcome::Rotated { .. } => {}
            other => panic!("expected Rotated, got {other:?}"),
        }
    }

    let mut holder = pool.begin().await.expect("begin lock holder");
    sqlx::query(&format!(
        "LOCK TABLE {schema}.queue_terminal_live_counts IN SHARE MODE"
    ))
    .execute(holder.as_mut())
    .await
    .expect("hold share lock");

    let outcome = store.rollup_terminal_count_deltas(&pool, 4).await;
    holder.rollback().await.expect("release share lock");
    let outcome = outcome.expect("rollup waiting on live counts should not error");
    assert_eq!(outcome.rolled_slots, 0);
    assert_eq!(
        outcome.blocked_slots, 1,
        "the pass stops at the first blocked slot"
    );
    assert_eq!(live_count_sum(&pool, schema, queue).await, 0);
    assert_eq!(terminal_delta_sum(&pool, schema, queue).await, 6);

    let outcome = store
        .rollup_terminal_count_deltas(&pool, 4)
        .await
        .expect("rollup after lock released");
    assert_eq!(outcome.rolled_slots, 2);
    assert_eq!(outcome.blocked_slots, 0);
    assert_eq!(live_count_sum(&pool, schema, queue).await, 6);
    assert_eq!(terminal_delta_sum(&pool, schema, queue).await, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_runtime_complete_external() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_callback_complete";
    let schema = "awa_qs_runtime_callback";
    let store = create_store(&pool, schema).await;
    let job_id = enqueue_job(
        &pool,
        &store,
        &CallbackJob { id: 3 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;

    let client = queue_storage_client(
        &pool,
        queue,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            lease_claim_receipts: false,
            ..Default::default()
        },
        CallbackWorker {
            timeout: Duration::from_secs(30),
        },
    );
    client
        .start()
        .await
        .expect("Failed to start callback client");

    let waiting = wait_for_callback_job(&store, &pool, job_id, Duration::from_secs(10)).await;
    let callback_id = waiting
        .callback_id
        .expect("waiting job should have callback id");

    let completed = admin::complete_external(
        &pool,
        callback_id,
        Some(serde_json::json!({"ok": true})),
        None,
    )
    .await
    .expect("Failed to complete external callback");
    assert_eq!(completed.state, JobState::Completed);

    let stored = wait_for_job_state(
        &store,
        &pool,
        job_id,
        &[JobState::Completed],
        Duration::from_secs(10),
    )
    .await;
    assert_eq!(stored.state, JobState::Completed);
    assert!(stored.callback_id.is_none());

    client.shutdown(Duration::from_secs(5)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_runtime_terminal_failure_moves_to_dlq() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_terminal_dlq";
    let schema = "awa_qs_runtime_dlq_terminal";
    let store = create_store(&pool, schema).await;
    let job_id = enqueue_job(
        &pool,
        &store,
        &DlqJob { id: 4 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;

    let client = Client::builder(pool.clone())
        .queue(
            queue,
            QueueConfig {
                max_workers: 4,
                poll_interval: Duration::from_millis(25),
                ..QueueConfig::default()
            },
        )
        .queue_storage(
            QueueStorageConfig {
                schema: schema.to_string(),
                queue_slot_count: 4,
                lease_slot_count: 2,
                lease_claim_receipts: false,
                ..Default::default()
            },
            Duration::from_millis(1_000),
            Duration::from_millis(50),
        )
        .register_worker(TerminalFailureWorker)
        .dlq_enabled_by_default(true)
        .promote_interval(Duration::from_millis(25))
        .leader_election_interval(Duration::from_millis(100))
        .leader_check_interval(Duration::from_millis(50))
        .heartbeat_rescue_interval(Duration::from_millis(100))
        .deadline_rescue_interval(Duration::from_millis(100))
        .callback_rescue_interval(Duration::from_millis(25))
        .build()
        .expect("Failed to build terminal dlq client");
    client
        .start()
        .await
        .expect("Failed to start terminal dlq client");

    let failed = wait_for_job_state(
        &store,
        &pool,
        job_id,
        &[JobState::Failed],
        Duration::from_secs(10),
    )
    .await;
    assert_eq!(failed.state, JobState::Failed);
    wait_for_dlq_count(&pool, &store, queue, 1, Duration::from_secs(5)).await;
    wait_for_failed_done_count(&pool, &store, queue, 0, Duration::from_secs(5)).await;
    assert_eq!(dlq_reason(&pool, &store, job_id).await, "terminal_error");

    client.shutdown(Duration::from_secs(5)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_runtime_callback_timeout_moves_to_dlq() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_callback_dlq";
    let schema = "awa_qs_runtime_dlq_callback";
    let store = create_store(&pool, schema).await;
    let job_id = enqueue_job(
        &pool,
        &store,
        &CallbackJob { id: 5 },
        InsertOpts {
            queue: queue.to_string(),
            max_attempts: 1,
            ..Default::default()
        },
    )
    .await;

    let client = Client::builder(pool.clone())
        .queue(
            queue,
            QueueConfig {
                max_workers: 4,
                poll_interval: Duration::from_millis(25),
                ..QueueConfig::default()
            },
        )
        .queue_storage(
            QueueStorageConfig {
                schema: schema.to_string(),
                queue_slot_count: 4,
                lease_slot_count: 2,
                lease_claim_receipts: false,
                ..Default::default()
            },
            Duration::from_millis(1_000),
            Duration::from_millis(50),
        )
        .register_worker(CallbackWorker {
            timeout: Duration::from_millis(100),
        })
        .dlq_enabled_by_default(true)
        .promote_interval(Duration::from_millis(25))
        .leader_election_interval(Duration::from_millis(100))
        .leader_check_interval(Duration::from_millis(50))
        .heartbeat_rescue_interval(Duration::from_millis(100))
        .deadline_rescue_interval(Duration::from_millis(100))
        .callback_rescue_interval(Duration::from_millis(25))
        .build()
        .expect("Failed to build callback dlq client");
    client
        .start()
        .await
        .expect("Failed to start callback dlq client");

    // NOTE: this test deliberately does not poll for the transient
    // `WaitingExternal` state. With a 100ms callback timeout and a 25ms
    // callback-rescue interval, that surface is only observable for ~100ms,
    // which can lie entirely inside a single load_job round under CI runner
    // load (load_job issues 6 sequential queries) — leading to the test
    // missing the window even though the callback path fired correctly.
    // The terminal `dlq_reason == "callback_timeout"` assertion below is
    // sufficient evidence that the worker registered the callback and that
    // the rescue path expired it: that reason is set exclusively by the
    // callback-rescue maintenance pass in awa-worker, which only fires for
    // jobs that reached `state = 'waiting_external'` with a non-null
    // `callback_timeout_at`.

    let failed = wait_for_job_state(
        &store,
        &pool,
        job_id,
        &[JobState::Failed],
        Duration::from_secs(10),
    )
    .await;
    assert_eq!(failed.state, JobState::Failed);
    wait_for_dlq_count(&pool, &store, queue, 1, Duration::from_secs(5)).await;
    wait_for_failed_done_count(&pool, &store, queue, 0, Duration::from_secs(5)).await;
    assert_eq!(dlq_reason(&pool, &store, job_id).await, "callback_timeout");

    client.shutdown(Duration::from_secs(5)).await;
}

/// An exhausted rescue on a DLQ-enabled queue dead-letters the job inside
/// the rescue transaction itself, so the job is never `failed` outside the
/// DLQ waiting on a second step. The predicate is per queue: the same sweep
/// fails an exhausted job on a queue without a DLQ into `done_entries`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_exhausted_rescue_dead_letters_atomically() {
    let (_db_guard, pool) = setup_pool(10).await;
    let dlq_queue = "qs_rescue_atomic_dlq";
    let plain_queue = "qs_rescue_atomic_plain";
    let schema = "awa_qs_rescue_atomic_dlq";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            claim_slot_count: 2,
            lease_claim_receipts: true,
            ..Default::default()
        },
    )
    .await;

    let mut stale = Vec::new();
    for (id, queue) in [(41, dlq_queue), (42, plain_queue)] {
        let job_id = enqueue_job(
            &pool,
            &store,
            &CompleteJob { id },
            InsertOpts {
                queue: queue.to_string(),
                max_attempts: 1,
                ..Default::default()
            },
        )
        .await;
        let claimed = store
            .claim_runtime_batch(&pool, queue, 1, Duration::ZERO)
            .await
            .expect("claim the job's only attempt");
        assert_eq!(claimed.len(), 1);
        age_receipt_claim(
            &pool,
            &store,
            job_id,
            claimed[0].job.run_lease,
            Duration::from_secs(600),
        )
        .await;
        stale.push(job_id);
    }

    let rescued = store
        .rescue_stale_heartbeats_with_dlq(&pool, Duration::from_secs(60), &|queue| {
            queue == dlq_queue
        })
        .await
        .expect("rescue the stale claims");
    let mut rescued_ids: Vec<i64> = rescued.iter().map(|job| job.id).collect();
    rescued_ids.sort_unstable();
    assert_eq!(rescued_ids, stale);
    assert!(
        rescued.iter().all(|job| job.state == JobState::Failed),
        "both attempts were the job's last, so rescue must fail them: {rescued:?}"
    );

    // No maintenance pass has run: the DLQ row exists as soon as the
    // rescue commits.
    assert_eq!(dlq_count(&pool, &store, dlq_queue).await, 1);
    assert_eq!(failed_done_count(&pool, &store, dlq_queue).await, 0);
    assert_eq!(dlq_reason(&pool, &store, stale[0]).await, "heartbeat_stale");

    assert_eq!(dlq_count(&pool, &store, plain_queue).await, 0);
    assert_eq!(failed_done_count(&pool, &store, plain_queue).await, 1);

    assert_eq!(open_receipt_claim_count(&pool, &store).await, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_dlq_api_round_trip() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_dlq_api";
    let schema = "awa_qs_runtime_dlq_api";
    let store = create_store(&pool, schema).await;
    let job_id = enqueue_job(
        &pool,
        &store,
        &DlqJob { id: 6 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;

    let client = Client::builder(pool.clone())
        .queue(
            queue,
            QueueConfig {
                max_workers: 4,
                poll_interval: Duration::from_millis(25),
                ..QueueConfig::default()
            },
        )
        .queue_storage(
            QueueStorageConfig {
                schema: schema.to_string(),
                queue_slot_count: 4,
                lease_slot_count: 2,
                lease_claim_receipts: false,
                ..Default::default()
            },
            Duration::from_millis(1_000),
            Duration::from_millis(50),
        )
        .register_worker(TerminalFailureWorker)
        .dlq_enabled_by_default(true)
        .promote_interval(Duration::from_millis(25))
        .leader_election_interval(Duration::from_millis(100))
        .leader_check_interval(Duration::from_millis(50))
        .heartbeat_rescue_interval(Duration::from_millis(100))
        .deadline_rescue_interval(Duration::from_millis(100))
        .callback_rescue_interval(Duration::from_millis(25))
        .build()
        .expect("Failed to build dlq api client");
    client
        .start()
        .await
        .expect("Failed to start dlq api client");

    let failed = wait_for_job_state(
        &store,
        &pool,
        job_id,
        &[JobState::Failed],
        Duration::from_secs(10),
    )
    .await;
    assert_eq!(failed.state, JobState::Failed);

    client.shutdown(Duration::from_secs(5)).await;

    let dlq_entry = awa::model::dlq::get_dlq_job(&pool, job_id)
        .await
        .expect("Failed to fetch dlq job")
        .expect("dlq job should exist");
    assert_eq!(dlq_entry.reason, "terminal_error");

    let dump = admin::dump_job(&pool, job_id)
        .await
        .expect("Failed to dump dlq job");
    let dlq_meta = dump.dlq.expect("dump should include dlq metadata");
    assert_eq!(dlq_meta.reason, "terminal_error");
    assert!(
        !dump.summary.can_retry,
        "dlq rows should not advertise the live-job retry action"
    );

    let dlq_list = awa::model::dlq::list_dlq(
        &pool,
        &awa::model::ListDlqFilter {
            queue: Some(queue.to_string()),
            ..Default::default()
        },
    )
    .await
    .expect("Failed to list dlq rows");
    assert_eq!(dlq_list.len(), 1);
    assert_eq!(
        awa::model::dlq::dlq_depth(&pool, Some(queue))
            .await
            .expect("Failed to sample dlq depth"),
        1
    );

    let revived =
        awa::model::dlq::retry_from_dlq(&pool, job_id, &awa::model::RetryFromDlqOpts::default())
            .await
            .expect("Failed to retry dlq job")
            .expect("retry should return a revived job");
    assert_eq!(revived.state, JobState::Available);
    assert_eq!(revived.attempt, 0);
    assert_eq!(
        awa::model::dlq::dlq_depth(&pool, Some(queue))
            .await
            .expect("Failed to resample dlq depth"),
        0
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_dlq_bulk_move_and_bulk_retry() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_dlq_bulk_ops";
    let schema = "awa_qs_runtime_dlq_bulk_ops";
    let store = create_store(&pool, schema).await;
    let job_id = enqueue_job(
        &pool,
        &store,
        &DlqJob { id: 7 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;

    let client = queue_storage_client(
        &pool,
        queue,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            lease_claim_receipts: false,
            ..Default::default()
        },
        TerminalFailureWorker,
    );
    client
        .start()
        .await
        .expect("Failed to start bulk move client");

    let failed = wait_for_job_state(
        &store,
        &pool,
        job_id,
        &[JobState::Failed],
        Duration::from_secs(10),
    )
    .await;
    assert_eq!(failed.state, JobState::Failed);
    wait_for_failed_done_count(&pool, &store, queue, 1, Duration::from_secs(5)).await;
    wait_for_dlq_count(&pool, &store, queue, 0, Duration::from_secs(5)).await;

    client.shutdown(Duration::from_secs(5)).await;

    let move_err = awa::model::dlq::bulk_move_failed_to_dlq(&pool, None, None, "ops_move", false)
        .await
        .expect_err("bulk move without scope should be rejected");
    assert!(matches!(move_err, AwaError::Validation(_)));

    let moved = awa::model::dlq::bulk_move_failed_to_dlq(&pool, None, None, "ops_move", true)
        .await
        .expect("Failed to bulk-move failed rows into the DLQ");
    assert_eq!(moved, 1);
    wait_for_failed_done_count(&pool, &store, queue, 0, Duration::from_secs(5)).await;
    wait_for_dlq_count(&pool, &store, queue, 1, Duration::from_secs(5)).await;

    let empty_filter = awa::model::ListDlqFilter::default();
    let retry_err = awa::model::dlq::bulk_retry_from_dlq(&pool, &empty_filter, false)
        .await
        .expect_err("bulk retry without scope should be rejected");
    assert!(matches!(retry_err, AwaError::Validation(_)));

    let retried = awa::model::dlq::bulk_retry_from_dlq(&pool, &empty_filter, true)
        .await
        .expect("Failed to bulk-retry DLQ rows");
    assert_eq!(retried, 1);
    wait_for_dlq_count(&pool, &store, queue, 0, Duration::from_secs(5)).await;

    let revived = admin::get_job(&pool, job_id)
        .await
        .expect("Failed to load revived job");
    assert_eq!(revived.state, JobState::Available);
    assert_eq!(revived.attempt, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_dlq_purge_guard_and_filtered_purge() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_dlq_purge_guard";
    let schema = "awa_qs_runtime_dlq_purge_guard";
    let store = create_store(&pool, schema).await;
    let job_id = enqueue_job(
        &pool,
        &store,
        &DlqJob { id: 8 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;

    let client = Client::builder(pool.clone())
        .queue(
            queue,
            QueueConfig {
                max_workers: 4,
                poll_interval: Duration::from_millis(25),
                ..QueueConfig::default()
            },
        )
        .queue_storage(
            QueueStorageConfig {
                schema: schema.to_string(),
                queue_slot_count: 4,
                lease_slot_count: 2,
                lease_claim_receipts: false,
                ..Default::default()
            },
            Duration::from_millis(1_000),
            Duration::from_millis(50),
        )
        .register_worker(TerminalFailureWorker)
        .dlq_enabled_by_default(true)
        .promote_interval(Duration::from_millis(25))
        .leader_election_interval(Duration::from_millis(100))
        .leader_check_interval(Duration::from_millis(50))
        .heartbeat_rescue_interval(Duration::from_millis(100))
        .deadline_rescue_interval(Duration::from_millis(100))
        .callback_rescue_interval(Duration::from_millis(25))
        .build()
        .expect("Failed to build purge-guard client");
    client
        .start()
        .await
        .expect("Failed to start purge-guard client");

    let failed = wait_for_job_state(
        &store,
        &pool,
        job_id,
        &[JobState::Failed],
        Duration::from_secs(10),
    )
    .await;
    assert_eq!(failed.state, JobState::Failed);
    wait_for_dlq_count(&pool, &store, queue, 1, Duration::from_secs(5)).await;

    client.shutdown(Duration::from_secs(5)).await;

    let empty_filter = awa::model::ListDlqFilter::default();
    let purge_err = awa::model::dlq::purge_dlq(&pool, &empty_filter, false)
        .await
        .expect_err("purge without scope should be rejected");
    assert!(matches!(purge_err, AwaError::Validation(_)));

    let purged = awa::model::dlq::purge_dlq(&pool, &empty_filter, true)
        .await
        .expect("Failed to purge filtered DLQ rows");
    assert_eq!(purged, 1);
    wait_for_dlq_count(&pool, &store, queue, 0, Duration::from_secs(5)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_retry_from_dlq_surfaces_unique_conflict() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_dlq_unique_conflict";
    let schema = "awa_qs_runtime_dlq_unique_conflict";
    let store = create_store(&pool, schema).await;
    let opts = InsertOpts {
        queue: queue.to_string(),
        unique: Some(UniqueOpts {
            by_queue: true,
            by_args: true,
            ..Default::default()
        }),
        ..Default::default()
    };
    let original_id = enqueue_job(&pool, &store, &DlqJob { id: 9 }, opts.clone()).await;

    let client = queue_storage_client(
        &pool,
        queue,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            lease_claim_receipts: false,
            ..Default::default()
        },
        TerminalFailureWorker,
    );
    client
        .start()
        .await
        .expect("Failed to start unique-conflict client");

    let failed = wait_for_job_state(
        &store,
        &pool,
        original_id,
        &[JobState::Failed],
        Duration::from_secs(10),
    )
    .await;
    assert_eq!(failed.state, JobState::Failed);
    client.shutdown(Duration::from_secs(5)).await;

    let moved = awa::model::dlq::move_failed_to_dlq(&pool, original_id, "unique_conflict")
        .await
        .expect("Failed to move failed row into the DLQ");
    assert!(moved.is_some(), "original row should land in the DLQ");

    let replacement_id = enqueue_job(&pool, &store, &DlqJob { id: 9 }, opts).await;
    assert_ne!(replacement_id, original_id);

    let retry_err = awa::model::dlq::retry_from_dlq(
        &pool,
        original_id,
        &awa::model::RetryFromDlqOpts::default(),
    )
    .await
    .expect_err("retry must fail while replacement holds the unique claim");
    assert!(matches!(retry_err, AwaError::UniqueConflict { .. }));

    let dlq_entry = awa::model::dlq::get_dlq_job(&pool, original_id)
        .await
        .expect("Failed to fetch DLQ row after unique conflict");
    assert!(
        dlq_entry.is_some(),
        "DLQ row should survive the failed retry"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_admin_bulk_retry_rolls_back_on_unique_conflict() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_admin_bulk_retry_atomic";
    let schema = "awa_qs_admin_bulk_retry_atomic";
    let store = create_store(&pool, schema).await;
    let opts = available_unique_insert_opts(queue);

    let client = queue_storage_client(
        &pool,
        queue,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            lease_claim_receipts: false,
            ..Default::default()
        },
        TerminalFailureWorker,
    );
    client
        .start()
        .await
        .expect("Failed to start bulk-retry atomicity client");

    let first_id = enqueue_job(&pool, &store, &DlqJob { id: 91 }, opts.clone()).await;
    let first_failed = wait_for_job_state(
        &store,
        &pool,
        first_id,
        &[JobState::Failed],
        Duration::from_secs(10),
    )
    .await;
    assert_eq!(first_failed.state, JobState::Failed);

    let second_id = enqueue_job(&pool, &store, &DlqJob { id: 91 }, opts).await;
    let second_failed = wait_for_job_state(
        &store,
        &pool,
        second_id,
        &[JobState::Failed],
        Duration::from_secs(10),
    )
    .await;
    assert_eq!(second_failed.state, JobState::Failed);
    client.shutdown(Duration::from_secs(5)).await;

    let retry_err = admin::bulk_retry(&pool, &[first_id, second_id])
        .await
        .expect_err("bulk_retry must fail atomically on unique conflict");
    assert!(matches!(retry_err, AwaError::UniqueConflict { .. }));

    let first_after = store
        .load_job(&pool, first_id)
        .await
        .expect("Failed to reload first failed job")
        .expect("First failed job missing after retry rollback");
    let second_after = store
        .load_job(&pool, second_id)
        .await
        .expect("Failed to reload second failed job")
        .expect("Second failed job missing after retry rollback");
    assert_eq!(first_after.state, JobState::Failed);
    assert_eq!(second_after.state, JobState::Failed);
    wait_for_failed_done_count(&pool, &store, queue, 2, Duration::from_secs(5)).await;
    assert_eq!(
        store
            .queue_counts(&pool, queue)
            .await
            .expect("Failed to sample queue counts after retry rollback")
            .available,
        0
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_admin_retry_failed_by_kind_rolls_back_on_unique_conflict() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_admin_retry_kind_atomic";
    let schema = "awa_qs_admin_retry_kind_atomic";
    let store = create_store(&pool, schema).await;
    let opts = available_unique_insert_opts(queue);

    let client = queue_storage_client(
        &pool,
        queue,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            lease_claim_receipts: false,
            ..Default::default()
        },
        TerminalFailureWorker,
    );
    client
        .start()
        .await
        .expect("Failed to start retry-by-kind atomicity client");

    let first_id = enqueue_job(&pool, &store, &DlqJob { id: 92 }, opts.clone()).await;
    let first_failed = wait_for_job_state(
        &store,
        &pool,
        first_id,
        &[JobState::Failed],
        Duration::from_secs(10),
    )
    .await;
    assert_eq!(first_failed.state, JobState::Failed);

    let second_id = enqueue_job(&pool, &store, &DlqJob { id: 92 }, opts).await;
    let second_failed = wait_for_job_state(
        &store,
        &pool,
        second_id,
        &[JobState::Failed],
        Duration::from_secs(10),
    )
    .await;
    assert_eq!(second_failed.state, JobState::Failed);
    client.shutdown(Duration::from_secs(5)).await;

    let retry_err = admin::retry_failed_by_kind(&pool, TerminalFailureWorker.kind())
        .await
        .expect_err("retry_failed_by_kind must fail atomically on unique conflict");
    assert!(matches!(retry_err, AwaError::UniqueConflict { .. }));

    let first_after = store
        .load_job(&pool, first_id)
        .await
        .expect("Failed to reload first failed job")
        .expect("First failed job missing after retry rollback");
    let second_after = store
        .load_job(&pool, second_id)
        .await
        .expect("Failed to reload second failed job")
        .expect("Second failed job missing after retry rollback");
    assert_eq!(first_after.state, JobState::Failed);
    assert_eq!(second_after.state, JobState::Failed);
    wait_for_failed_done_count(&pool, &store, queue, 2, Duration::from_secs(5)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_admin_discard_failed_releases_unique_claims_from_done() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_discard_failed_done";
    let schema = "awa_qs_discard_failed_done";
    let store = create_store(&pool, schema).await;
    let opts = failed_unique_insert_opts(queue);
    let job_id = enqueue_job(&pool, &store, &DlqJob { id: 7 }, opts.clone()).await;

    let client = queue_storage_client(
        &pool,
        queue,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            lease_claim_receipts: false,
            ..Default::default()
        },
        TerminalFailureWorker,
    );
    client
        .start()
        .await
        .expect("Failed to start discard-failed client");

    let failed = wait_for_job_state(
        &store,
        &pool,
        job_id,
        &[JobState::Failed],
        Duration::from_secs(10),
    )
    .await;
    assert_eq!(failed.state, JobState::Failed);
    client.shutdown(Duration::from_secs(5)).await;

    wait_for_failed_done_count(&pool, &store, queue, 1, Duration::from_secs(5)).await;
    assert_eq!(
        store
            .queue_counts(&pool, queue)
            .await
            .expect("Failed to sample queue counts")
            .terminal,
        1
    );

    let discarded = admin::discard_failed(&pool, TerminalFailureWorker.kind())
        .await
        .expect("Failed to discard failed jobs");
    assert_eq!(discarded, 1);
    wait_for_failed_done_count(&pool, &store, queue, 0, Duration::from_secs(5)).await;
    assert_eq!(
        store
            .queue_counts(&pool, queue)
            .await
            .expect("Failed to resample queue counts")
            .terminal,
        0
    );

    let reinserted = insert::insert_with(&pool, &DlqJob { id: 7 }, opts)
        .await
        .expect("discard_failed should release failed-state unique claims");
    assert_eq!(reinserted.state, JobState::Available);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_admin_discard_failed_releases_unique_claims_from_dlq() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_discard_failed_dlq";
    let schema = "awa_qs_discard_failed_dlq";
    let store = create_store(&pool, schema).await;
    let opts = failed_unique_insert_opts(queue);
    let job_id = enqueue_job(&pool, &store, &DlqJob { id: 8 }, opts.clone()).await;

    let client = Client::builder(pool.clone())
        .queue(
            queue,
            QueueConfig {
                max_workers: 4,
                poll_interval: Duration::from_millis(25),
                ..QueueConfig::default()
            },
        )
        .queue_storage(
            QueueStorageConfig {
                schema: schema.to_string(),
                queue_slot_count: 4,
                lease_slot_count: 2,
                lease_claim_receipts: false,
                ..Default::default()
            },
            Duration::from_millis(1_000),
            Duration::from_millis(50),
        )
        .register_worker(TerminalFailureWorker)
        .dlq_enabled_by_default(true)
        .promote_interval(Duration::from_millis(25))
        .leader_election_interval(Duration::from_millis(100))
        .leader_check_interval(Duration::from_millis(50))
        .heartbeat_rescue_interval(Duration::from_millis(100))
        .deadline_rescue_interval(Duration::from_millis(100))
        .callback_rescue_interval(Duration::from_millis(25))
        .build()
        .expect("Failed to build discard-failed dlq client");
    client
        .start()
        .await
        .expect("Failed to start discard-failed dlq client");

    let failed = wait_for_job_state(
        &store,
        &pool,
        job_id,
        &[JobState::Failed],
        Duration::from_secs(10),
    )
    .await;
    assert_eq!(failed.state, JobState::Failed);
    client.shutdown(Duration::from_secs(5)).await;

    wait_for_dlq_count(&pool, &store, queue, 1, Duration::from_secs(5)).await;

    let discarded = admin::discard_failed(&pool, TerminalFailureWorker.kind())
        .await
        .expect("Failed to discard dlq jobs");
    assert_eq!(discarded, 1);
    wait_for_dlq_count(&pool, &store, queue, 0, Duration::from_secs(5)).await;

    let reinserted = insert::insert_with(&pool, &DlqJob { id: 8 }, opts)
        .await
        .expect("discard_failed should release dlq unique claims");
    assert_eq!(reinserted.state, JobState::Available);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_jobs_view_insert_select_delete_compat() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_jobs_view_compat";
    let schema = "awa_qs_jobs_view_compat";
    let store = create_store(&pool, schema).await;

    let available_id: i64 = sqlx::query_scalar(
        r#"
        INSERT INTO awa.jobs (kind, queue, args, state, metadata, tags)
        VALUES ($1, $2, $3, 'available', $4, $5)
        RETURNING id
        "#,
    )
    .bind("raw_view_available")
    .bind(queue)
    .bind(serde_json::json!({"id": 9}))
    .bind(serde_json::json!({"source": "raw_view"}))
    .bind(vec!["raw".to_string()])
    .fetch_one(&pool)
    .await
    .expect("Failed to insert available row through awa.jobs");

    let scheduled_id: i64 = sqlx::query_scalar(
        r#"
        INSERT INTO awa.jobs (kind, queue, args, state, run_at)
        VALUES ($1, $2, $3, 'scheduled', now() + interval '5 minutes')
        RETURNING id
        "#,
    )
    .bind("raw_view_scheduled")
    .bind(queue)
    .bind(serde_json::json!({"id": 10}))
    .fetch_one(&pool)
    .await
    .expect("Failed to insert scheduled row through awa.jobs");

    let jobs: Vec<JobRow> = sqlx::query_as("SELECT * FROM awa.jobs WHERE queue = $1 ORDER BY id")
        .bind(queue)
        .fetch_all(&pool)
        .await
        .expect("Failed to read queue_storage rows through awa.jobs");
    assert_eq!(jobs.len(), 2);
    assert_eq!(jobs[0].id, available_id);
    assert_eq!(jobs[0].state, JobState::Available);
    assert_eq!(jobs[0].metadata["source"], serde_json::json!("raw_view"));
    assert_eq!(jobs[0].tags, vec!["raw".to_string()]);
    assert_eq!(jobs[1].id, scheduled_id);
    assert_eq!(jobs[1].state, JobState::Scheduled);

    let ready_count: i64 = sqlx::query_scalar(&format!(
        "SELECT count(*)::bigint FROM {}.ready_entries WHERE queue = $1",
        store.schema()
    ))
    .bind(queue)
    .fetch_one(&pool)
    .await
    .expect("Failed to count ready entries");
    assert_eq!(ready_count, 1);

    let deferred_count: i64 = sqlx::query_scalar(&format!(
        "SELECT count(*)::bigint FROM {}.deferred_jobs WHERE queue = $1",
        store.schema()
    ))
    .bind(queue)
    .fetch_one(&pool)
    .await
    .expect("Failed to count deferred rows");
    assert_eq!(deferred_count, 1);

    let deleted = sqlx::query("DELETE FROM awa.jobs WHERE queue = $1")
        .bind(queue)
        .execute(&pool)
        .await
        .expect("Failed to delete queue_storage rows through awa.jobs")
        .rows_affected();

    let remaining: i64 =
        sqlx::query_scalar("SELECT count(*)::bigint FROM awa.jobs WHERE queue = $1")
            .bind(queue)
            .fetch_one(&pool)
            .await
            .expect("Failed to count remaining awa.jobs rows");
    let retained_ready_after_delete: i64 = sqlx::query_scalar(&format!(
        "SELECT count(*)::bigint FROM {}.ready_entries WHERE queue = $1",
        store.schema()
    ))
    .bind(queue)
    .fetch_one(&pool)
    .await
    .expect("Failed to recount ready entries");
    let tombstones_after_delete: i64 = sqlx::query_scalar(&format!(
        "SELECT count(*)::bigint FROM {}.ready_tombstones WHERE queue = $1",
        store.schema()
    ))
    .bind(queue)
    .fetch_one(&pool)
    .await
    .expect("Failed to count ready tombstones");
    let deferred_after_delete: i64 = sqlx::query_scalar(&format!(
        "SELECT count(*)::bigint FROM {}.deferred_jobs WHERE queue = $1",
        store.schema()
    ))
    .bind(queue)
    .fetch_one(&pool)
    .await
    .expect("Failed to recount deferred rows");
    assert_eq!(remaining, 0);
    assert_eq!(
        retained_ready_after_delete, 1,
        "compat DELETE should retain the ready backing row until queue prune"
    );
    assert_eq!(
        tombstones_after_delete, 1,
        "compat DELETE should tombstone the retained ready row"
    );
    assert_eq!(deferred_after_delete, 0);
    assert_eq!(
        deleted, 2,
        "INSTEAD OF DELETE trigger should report both deleted rows (one ready + one deferred) once delete_job_compat correctly returns TRUE"
    );
}

/// Priority-aging end-to-end check: a low-priority job that has been
/// waiting longer than the configured aging interval is claimed at a
/// raised effective priority, and its `_awa_original_priority` metadata
/// records the lane it came from.
///
/// Motivated by the 2026-05-09 sweep's `starvation_awa_60min` cell
/// reporting `aged_completion_rate=0` across a 60-minute soak. This test
/// confirms the *mechanism* works at a known interval; if it ever stops,
/// the bench will surface the regression as a zero counter again — but
/// without this test, a future change to the SQL aging clause could
/// silently break aging without breaking any other test.
///
/// We use a 100 ms aging interval and backdate the ready row by 250 ms so
/// that a priority-4 job's effective priority drops by at least one step
/// (`floor(elapsed / interval) = 2`, capped at min priority 1).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_priority_aging_lifts_effective_priority_and_records_original() {
    let (_db_guard, pool) = setup_pool(4).await;
    let queue = "qs_priority_aging_lift";
    let schema = "awa_qs_priority_aging_lift";
    let store = create_store(&pool, schema).await;

    // Enqueue a single priority-4 job. Single row keeps the test
    // deterministic — the claim path either ages it or it doesn't.
    store
        .enqueue_batch(&pool, queue, 4, 1)
        .await
        .expect("Failed to enqueue priority-4 job");

    // Backdate past two aging windows so floor(elapsed / interval) = 2,
    // i.e. a priority-4 row's effective priority becomes 2.
    let aging_interval = Duration::from_millis(100);
    let job_id = sqlx::query_scalar::<_, i64>(&format!(
        "SELECT job_id FROM {schema}.ready_entries WHERE queue = $1"
    ))
    .bind(queue)
    .fetch_one(&pool)
    .await
    .expect("Failed to load ready row for priority aging test");
    backdate_one_lane_ready_job_run_at(
        &pool,
        schema,
        job_id,
        Utc::now() - chrono::Duration::milliseconds(250),
    )
    .await;

    let claimed = store
        .claim_runtime_batch_with_aging_for_instance(
            &pool,
            queue,
            1,
            Duration::ZERO,
            aging_interval,
            Uuid::new_v4(),
            4,
            Duration::from_secs(3),
            Duration::from_millis(500),
        )
        .await
        .expect("Failed to claim with aging on");

    assert_eq!(
        claimed.len(),
        1,
        "expected the priority-4 job to be claimed"
    );
    let job = &claimed[0].job;

    assert!(
        job.priority < 4,
        "expected effective priority < 4 after aging; got {}",
        job.priority
    );

    let original = job
        .metadata
        .get("_awa_original_priority")
        .and_then(|v| v.as_i64())
        .unwrap_or_else(|| {
            panic!(
                "claimed aged job missing _awa_original_priority metadata; got metadata={}",
                job.metadata
            )
        });
    assert_eq!(
        original, 4,
        "_awa_original_priority should record the lane priority"
    );
}

/// Counterpart to the aging test: when the aging interval is so large
/// that no aging fires within the test's wall-clock window, the claimed
/// job's priority equals the lane priority and `_awa_original_priority`
/// is *absent* from metadata. Pins the no-aging-on-no-elapsed-time
/// branch of `into_job_row`'s `priority < lane_priority` guard so a
/// future refactor can't accidentally always-stamp the metadata.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_priority_aging_off_does_not_stamp_original() {
    let (_db_guard, pool) = setup_pool(4).await;
    let queue = "qs_priority_aging_off";
    let schema = "awa_qs_priority_aging_off";
    let store = create_store(&pool, schema).await;

    store
        .enqueue_batch(&pool, queue, 4, 1)
        .await
        .expect("Failed to enqueue priority-4 job");

    let claimed = store
        .claim_runtime_batch_with_aging_for_instance(
            &pool,
            queue,
            1,
            Duration::ZERO,
            // Aging interval much larger than the test's wall clock.
            Duration::from_secs(3_600),
            Uuid::new_v4(),
            4,
            Duration::from_secs(3),
            Duration::from_millis(500),
        )
        .await
        .expect("Failed to claim with aging off (effectively)");

    assert_eq!(claimed.len(), 1);
    let job = &claimed[0].job;
    assert_eq!(job.priority, 4, "no aging should leave priority unchanged");
    assert!(
        job.metadata.get("_awa_original_priority").is_none(),
        "_awa_original_priority must not be stamped when no aging fired; got metadata={}",
        job.metadata
    );
}

/// The in-process lane cache must self-heal when an earlier
/// `ensure_lane` call ran inside a transaction that ultimately rolled
/// back. After the rollback the cache still holds an entry claiming
/// the lane rows exist, but the next enqueue's `UPDATE
/// queue_enqueue_heads` will find no row — `advance_enqueue_head`
/// invalidates the cached entry, re-runs the lane inserts (bypassing
/// the cache fast path), and retries the UPDATE so the enqueue still
/// succeeds.
///
/// This test exercises the single-threaded shape of the recovery.
/// The concurrent shape — another transaction re-marks the cache
/// between the invalidate and the retry — is handled by
/// `advance_enqueue_head` calling `ensure_lane_inserts` directly
/// rather than `ensure_lane` (which would re-take the fast path).
/// That race is hard to reproduce deterministically from a single
/// test without exposing the cache, so the invariant lives in the
/// helper's comment.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_queue_storage_ensure_lane_cache_recovers_after_rollback() {
    let (_db_guard, pool) = setup_pool(4).await;
    let queue = "qs_ensure_lane_rollback";
    let schema = "awa_qs_ensure_lane_rollback";
    let store = create_store(&pool, schema).await;

    // Simulate the rolled-back ensure_lane: run the three lane
    // inserts in a transaction that we explicitly roll back. After
    // rollback the cache still thinks the lane exists because
    // `enqueue_batch` ran an earlier successful insert against a
    // different lane on this same store. We force-poison by running
    // an enqueue that succeeds for one priority, then truncating the
    // head row out from under the cache to mimic the rolled-back
    // state for that priority.
    store
        .enqueue_batch(&pool, queue, 4, 1)
        .await
        .expect("seed enqueue should succeed");

    // The cache now believes (queue, priority=4) is ensured. Wipe the
    // physical head row out from under the cache to mimic the
    // observable state after a rolled-back ensure_lane. Also clear
    // the seeded ready_entries / queue_lanes rows so the lane is
    // genuinely empty when the recovery path re-creates the head;
    // this avoids a PK collision on the freshly-reset lane_seq.
    for stmt in [
        format!("DELETE FROM {schema}.queue_enqueue_heads WHERE queue = $1 AND priority = $2"),
        format!("DELETE FROM {schema}.queue_claim_heads WHERE queue = $1 AND priority = $2"),
        format!("DELETE FROM {schema}.queue_lanes WHERE queue = $1 AND priority = $2"),
        format!("DELETE FROM {schema}.ready_entries WHERE queue = $1 AND priority = $2"),
    ] {
        sqlx::query(&stmt)
            .bind(queue)
            .bind(4_i16)
            .execute(&pool)
            .await
            .expect("wipe lane rows out from under the cache");
    }

    // A subsequent enqueue must still succeed: `advance_enqueue_head`
    // detects the empty UPDATE, invalidates the cached lane, and
    // re-runs ensure_lane before retrying.
    store
        .enqueue_batch(&pool, queue, 4, 3)
        .await
        .expect("post-rollback enqueue should self-heal via cache invalidation");

    let (next_seq, ready_count, max_lane_seq): (i64, i64, Option<i64>) = sqlx::query_as(&format!(
        "SELECT
             {schema}.sequence_next_value(heads.seq_name),
             count(ready.*)::bigint,
             max(ready.lane_seq)
         FROM {schema}.queue_enqueue_heads AS heads
         LEFT JOIN {schema}.ready_entries AS ready
           ON ready.queue = heads.queue
          AND ready.priority = heads.priority
          AND ready.enqueue_shard = heads.enqueue_shard
         WHERE heads.queue = $1 AND heads.priority = $2
         GROUP BY heads.seq_name"
    ))
    .bind(queue)
    .bind(4_i16)
    .fetch_one(&pool)
    .await
    .expect("queue_enqueue_heads row should exist after recovery");

    assert_eq!(
        ready_count, 3,
        "recovery enqueue should write all three replacement ready rows"
    );
    assert_eq!(
        Some(next_seq - 1),
        max_lane_seq,
        "enqueue sequence should sit immediately after the recovered ready rows"
    );
}

/// At `enqueue_shards > 1` every plane carries a shard column:
/// `queue_enqueue_heads`, `queue_claim_heads`, and `ready_entries`
/// extend their primary keys to include it; `leases`, `done_entries`,
/// and compact receipt completion batches carry the same terminal
/// identity. `lease_claims` carries the shard as a regular column.
/// This test seeds `queue_meta.enqueue_shards = 4`, enqueues enough
/// jobs to land on every shard, drains them through a worker, and
/// asserts:
///
/// 1. Every job completes.
/// 2. public terminal rows are spread across all 4 shards (the
///    producer rotor actually rotated, and the claim path returned the
///    shard so terminal history picked up the right `enqueue_shard`).
/// 3. terminal identity carries multiple rows that share
///    `(ready_slot, queue, priority, lane_seq)` across different shards
///    — i.e. the shard column is load-bearing in the key.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_multi_shard_round_trip_through_completion() {
    let (_db_guard, pool) = setup_pool(8).await;
    let queue = "qs_multi_shard_round_trip";
    let schema = "awa_qs_multi_shard_round_trip";
    let store_config = QueueStorageConfig {
        schema: schema.to_string(),
        queue_slot_count: 4,
        lease_slot_count: 2,
        queue_stripe_count: 1,
        lease_claim_receipts: true,
        claim_slot_count: 2,
    };
    let store = create_store_with_config(&pool, store_config.clone()).await;

    // Opt the queue into 4 shards. Without this row the queue defaults
    // to a single shard and the test wouldn't exercise the multi-shard
    // path at all.
    sqlx::query(
        r#"
        INSERT INTO awa.queue_meta (queue, enqueue_shards)
        VALUES ($1, 4)
        ON CONFLICT (queue) DO UPDATE SET enqueue_shards = EXCLUDED.enqueue_shards
        "#,
    )
    .bind(queue)
    .execute(&pool)
    .await
    .expect("seed queue_meta.enqueue_shards = 4");

    // Enqueue enough jobs that the producer-side rotor visits every
    // shard. 16 batches × 1 job = 16 producer-side calls; with the
    // rotor at modulo 4 each shard sees 4 batches.
    let mut job_ids = Vec::with_capacity(16);
    for i in 0..16 {
        let job_id = enqueue_job(
            &pool,
            &store,
            &CompleteJob { id: i },
            InsertOpts {
                queue: queue.into(),
                ..Default::default()
            },
        )
        .await;
        job_ids.push(job_id);
    }

    let client = queue_storage_client(&pool, queue, store_config, CompleteWorker);
    client.start().await.expect("client start");

    for job_id in &job_ids {
        wait_for_job_state(
            &store,
            &pool,
            *job_id,
            &[JobState::Completed],
            Duration::from_secs(15),
        )
        .await;
    }

    // Every shard should surface at least one public terminal row.
    let shard_counts: Vec<(i16, i64)> = sqlx::query_as(&format!(
        "SELECT enqueue_shard, count(*)::bigint
         FROM {schema}.terminal_jobs
         WHERE queue = $1
           AND state = 'completed'
         GROUP BY enqueue_shard
         ORDER BY enqueue_shard"
    ))
    .bind(queue)
    .fetch_all(&pool)
    .await
    .expect("count terminal rows per shard");

    let shards_observed: Vec<i16> = shard_counts.iter().map(|(s, _)| *s).collect();
    assert_eq!(
        shards_observed,
        vec![0, 1, 2, 3],
        "all four shards should hold terminal rows; got {shard_counts:?}",
    );
    let total: i64 = shard_counts.iter().map(|(_, c)| c).sum();
    assert_eq!(
        total, 16,
        "exactly the enqueued jobs landed in terminal history"
    );

    // The shard column is load-bearing terminal identity because two
    // distinct shards can share a `(ready_slot, queue, priority,
    // lane_seq)` tuple. Each shard's `lane_seq` starts independently at
    // 1, so at S=4 with 4 jobs per shard there must be at least one
    // tuple that repeats.
    let max_dupes: i64 = sqlx::query_scalar(&format!(
        "SELECT COALESCE(max(c), 0)::bigint FROM (
             SELECT count(*) AS c
             FROM {schema}.terminal_jobs
             WHERE queue = $1
               AND state = 'completed'
             GROUP BY ready_slot, queue, priority, lane_seq
         ) AS grouped"
    ))
    .bind(queue)
    .fetch_one(&pool)
    .await
    .expect("count overlapping (slot, queue, priority, lane_seq) groups");
    assert!(
        max_dupes >= 2,
        "at S=4 the shard column carries the PK — at least one (ready_slot, queue, priority, lane_seq) \
         tuple should be reused across shards; got max group size {max_dupes}",
    );

    client.shutdown(Duration::from_secs(5)).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_queue_storage_multi_shard_public_available_counts_are_exact() {
    let (_db_guard, pool) = setup_pool(8).await;
    let queue = "qs_multi_shard_public_counts";
    let schema = "awa_qs_multi_shard_public_counts";
    let store_config = QueueStorageConfig {
        schema: schema.to_string(),
        queue_slot_count: 4,
        lease_slot_count: 2,
        queue_stripe_count: 1,
        lease_claim_receipts: true,
        claim_slot_count: 2,
    };
    let store = create_store_with_config(&pool, store_config.clone()).await;

    sqlx::query(
        r#"
        INSERT INTO awa.queue_meta (queue, enqueue_shards)
        VALUES ($1, 4)
        ON CONFLICT (queue) DO UPDATE SET enqueue_shards = EXCLUDED.enqueue_shards
        "#,
    )
    .bind(queue)
    .execute(&pool)
    .await
    .expect("seed queue_meta.enqueue_shards = 4");

    for i in 0..16 {
        enqueue_job(
            &pool,
            &store,
            &CompleteJob { id: i },
            InsertOpts {
                queue: queue.into(),
                ..Default::default()
            },
        )
        .await;
    }

    let direct_ready_count: i64 = sqlx::query_scalar(&format!(
        "SELECT count(*)::bigint FROM {schema}.ready_entries WHERE queue = $1"
    ))
    .bind(queue)
    .fetch_one(&pool)
    .await
    .expect("read ready_entries count");
    assert_eq!(direct_ready_count, 16);

    let state_counts = admin::state_counts(&pool)
        .await
        .expect("read queue-storage state counts");
    assert_eq!(
        state_counts.count(JobState::Available),
        16,
        "admin state_counts must not multiply ready rows by other shard cursors",
    );

    let overview = admin::queue_overview(&pool, queue)
        .await
        .expect("read queue overview")
        .expect("queue overview should include enqueued queue");
    assert_eq!(overview.available, 16);
    assert_eq!(overview.total_queued, 16);

    let client = queue_storage_client(&pool, queue, store_config, CompleteWorker);
    let health = client.health_check().await;
    assert_eq!(
        health
            .queues
            .get(queue)
            .expect("queue health should include configured queue")
            .available,
        16,
        "client health should report exact ready rows across enqueue shards",
    );

    client.shutdown(Duration::from_secs(1)).await;
}

/// The dashboard's reads must not read `queue_state_counts`, which queue
/// storage never maintains, nor expand every retained completion: completions
/// are counted from batch sizes, the timeseries reads only batches finalised
/// within its window, and `available` stays exact past a tombstoned ready
/// row, which the sequence-head signal would still count.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_queue_storage_queue_overview_counts_without_terminal_history() {
    let (_db_guard, pool) = setup_pool(8).await;
    let queue = "qs_overview_counts";
    let schema = "awa_qs_overview_counts";
    let store_config = QueueStorageConfig {
        schema: schema.to_string(),
        queue_slot_count: 4,
        lease_slot_count: 2,
        queue_stripe_count: 1,
        lease_claim_receipts: true,
        claim_slot_count: 2,
    };
    let store = create_store_with_config(&pool, store_config.clone()).await;
    // A row left behind by the canonical engine before the cutover.
    sqlx::query(
        "INSERT INTO awa.queue_state_counts (queue, available, completed) VALUES ($1, 999, 999) \
         ON CONFLICT (queue) DO UPDATE SET available = 999, completed = 999",
    )
    .bind(queue)
    .execute(&pool)
    .await
    .expect("seed a stale queue_state_counts row");

    let mut completed = Vec::new();
    for i in 0..5 {
        completed.push(
            enqueue_job(
                &pool,
                &store,
                &CompleteJob { id: i },
                InsertOpts {
                    queue: queue.into(),
                    ..Default::default()
                },
            )
            .await,
        );
    }
    let client = queue_storage_client(&pool, queue, store_config, CompleteWorker);
    client.start().await.expect("client start");
    for job_id in &completed {
        wait_for_job_state(
            &store,
            &pool,
            *job_id,
            &[JobState::Completed],
            Duration::from_secs(10),
        )
        .await;
    }
    client.shutdown(Duration::from_secs(5)).await;
    let batched: i64 = sqlx::query_scalar(&format!(
        "SELECT COALESCE(sum(completed_count), 0)::bigint \
         FROM {schema}.receipt_completion_batches WHERE queue = $1"
    ))
    .bind(queue)
    .fetch_one(&pool)
    .await
    .expect("read completion batches");
    assert!(
        batched > 0,
        "completions should take the compact batch path"
    );

    let mut waiting = Vec::new();
    for i in 5..8 {
        waiting.push(
            enqueue_job(
                &pool,
                &store,
                &CompleteJob { id: i },
                InsertOpts {
                    queue: queue.into(),
                    ..Default::default()
                },
            )
            .await,
        );
    }
    awa::model::admin::cancel(&pool, waiting[0])
        .await
        .expect("cancel an available job");

    // A deleted completion leaves its batch as it was, with a tombstone.
    sqlx::query("DELETE FROM awa.jobs WHERE id = $1")
        .bind(completed[0])
        .execute(&pool)
        .await
        .expect("delete a completed job");

    let overview = admin::queue_overview(&pool, queue)
        .await
        .expect("read queue overview")
        .expect("queue overview should include the queue");
    assert_eq!(overview.completed_last_hour, 4);
    assert_eq!(overview.available, 2, "the cancelled job is not available");
    assert_eq!(overview.total_queued, 2);
    assert_eq!(overview.running, 0);

    let kind = admin::job_kind_overview(&pool, "complete_job")
        .await
        .expect("read kind overview after reusing the retained lane")
        .expect("the completed and newly enqueued jobs have a kind");
    assert_eq!(
        kind.job_count,
        (completed.len() + waiting.len() - 1) as i64,
        "retained completions and later jobs in the same lane count once"
    );
    assert_eq!(kind.completed_last_hour, (completed.len() - 1) as i64);

    // The dashboard's other two reads, over the same jobs.
    let counts = admin::state_counts(&pool)
        .await
        .expect("read queue-storage state counts");
    assert_eq!(counts.count(JobState::Completed), 4);
    assert_eq!(counts.count(JobState::Available), 2);
    assert_eq!(counts.count(JobState::Cancelled), 1);

    let mut by_state: HashMap<JobState, i64> = HashMap::new();
    for bucket in admin::state_timeseries(&pool, 60)
        .await
        .expect("read queue-storage state timeseries")
    {
        *by_state.entry(bucket.state).or_default() += bucket.count;
    }
    assert_eq!(
        by_state,
        HashMap::from([
            (JobState::Completed, 4),
            (JobState::Available, 2),
            (JobState::Cancelled, 1),
        ])
    );
    // A window that ends before these jobs were created holds none of them.
    sqlx::query(&format!(
        "UPDATE {schema}.receipt_completion_batches SET finalized_at = now() - interval '2 hours'"
    ))
    .execute(&pool)
    .await
    .expect("age the completion batches");
    let recent_completed: i64 = admin::state_timeseries(&pool, 60)
        .await
        .expect("read queue-storage state timeseries")
        .into_iter()
        .filter(|bucket| bucket.state == JobState::Completed)
        .map(|bucket| bucket.count)
        .sum();
    assert_eq!(
        recent_completed, 0,
        "a job finalised before the window began cannot have been created in it"
    );

    // Deleting a completion from before the last hour leaves the last hour's
    // count alone, though the tombstone is recent.
    sqlx::query("DELETE FROM awa.jobs WHERE id = $1")
        .bind(completed[1])
        .execute(&pool)
        .await
        .expect("delete an old completed job");
    let overview = admin::queue_overview(&pool, queue)
        .await
        .expect("read queue overview")
        .expect("queue overview should include the queue");
    assert_eq!(overview.completed_last_hour, 0);
    let counts = admin::state_counts(&pool)
        .await
        .expect("read queue-storage state counts");
    assert_eq!(counts.count(JobState::Completed), 3);
}

/// Queue lag is the age of the oldest available job, wherever it sits in its
/// lane. A queue move appends the job with its original `run_at` behind newer
/// jobs, as priority aging does, so the lane's first row need not be the
/// oldest.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_queue_storage_queue_overview_lag_is_the_oldest_available_job() {
    let (_db_guard, pool) = setup_pool(4).await;
    let queue = "qs_overview_lag";
    let source = "qs_overview_lag_source";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: "awa_qs_overview_lag".to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            queue_stripe_count: 1,
            lease_claim_receipts: true,
            claim_slot_count: 2,
        },
    )
    .await;

    enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 1 },
        InsertOpts {
            queue: queue.into(),
            ..Default::default()
        },
    )
    .await;
    let older = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 2 },
        InsertOpts {
            queue: source.into(),
            ..Default::default()
        },
    )
    .await;
    // An available job that has waited an hour.
    sqlx::query(
        "UPDATE awa_qs_overview_lag.ready_entries SET run_at = run_at - interval '1 hour' \
         WHERE job_id = $1",
    )
    .bind(older)
    .execute(&pool)
    .await
    .expect("age the source job");
    assert!(store
        .move_queue(&pool, older, queue, None)
        .await
        .expect("move the older job"));
    let overview = admin::queue_overview(&pool, queue)
        .await
        .expect("read queue overview")
        .expect("queue overview should include the queue");
    assert_eq!(overview.available, 2);
    let lag = overview.lag_seconds.expect("an available job has a lag");
    assert!(
        lag > 3_500.0,
        "lag should be the moved job's hour, not the newer job's age: {lag}"
    );
}

/// `ordering_key` pins a job to a deterministic shard based on a
/// portable hash of the key bytes. Producers can use it to keep jobs
/// for the same logical partition (customer, order, account) on the
/// same shard, which preserves partitioned FIFO across batches even
/// when the per-store rotor would otherwise spread them.
///
/// This test enqueues batches with distinct ordering keys into a
/// 4-shard queue and asserts:
/// 1. All rows for the same key share one shard.
/// 2. That shard matches `shard_for_ordering_key(key, 4)`.
/// 3. Across enough distinct keys every shard is visited.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_queue_storage_ordering_key_routes_to_stable_shard() {
    let (_db_guard, pool) = setup_pool(4).await;
    let queue = "qs_ordering_key_routes";
    let schema = "awa_qs_ordering_key_routes";
    let store_config = QueueStorageConfig {
        schema: schema.to_string(),
        queue_slot_count: 4,
        lease_slot_count: 2,
        queue_stripe_count: 1,
        lease_claim_receipts: true,
        claim_slot_count: 2,
    };
    let store = create_store_with_config(&pool, store_config).await;

    sqlx::query(
        r#"
        INSERT INTO awa.queue_meta (queue, enqueue_shards)
        VALUES ($1, 4)
        ON CONFLICT (queue) DO UPDATE SET enqueue_shards = EXCLUDED.enqueue_shards
        "#,
    )
    .bind(queue)
    .execute(&pool)
    .await
    .expect("seed queue_meta.enqueue_shards = 4");

    let keys: [&[u8]; 16] = [
        b"customer-1",
        b"customer-2",
        b"customer-3",
        b"customer-4",
        b"customer-5",
        b"customer-6",
        b"customer-7",
        b"customer-8",
        b"order-100",
        b"order-101",
        b"order-200",
        b"order-201",
        b"account-a",
        b"account-b",
        b"account-c",
        b"account-d",
    ];

    let mut expected_per_job: Vec<(i64, i16)> = Vec::new();
    for (idx, key) in keys.iter().enumerate() {
        let expected_shard = awa_model::queue_storage::shard_for_ordering_key(key, 4);
        for rep in 0..3 {
            let opts = InsertOpts {
                queue: queue.into(),
                ordering_key: Some(key.to_vec()),
                ..Default::default()
            };
            let job_id = enqueue_job(
                &pool,
                &store,
                &CompleteJob {
                    id: (idx * 100 + rep) as i64,
                },
                opts,
            )
            .await;
            expected_per_job.push((job_id, expected_shard));
        }
    }

    let rows: Vec<(i64, i16)> = sqlx::query_as(&format!(
        "SELECT job_id, enqueue_shard FROM {schema}.ready_entries WHERE queue = $1"
    ))
    .bind(queue)
    .fetch_all(&pool)
    .await
    .expect("read ready_entries rows");

    let observed: std::collections::HashMap<i64, i16> = rows.into_iter().collect();
    for (job_id, expected_shard) in &expected_per_job {
        let got = observed
            .get(job_id)
            .copied()
            .unwrap_or_else(|| panic!("job {job_id} should be in ready_entries"));
        assert_eq!(
            got, *expected_shard,
            "job {job_id} should land on shard {expected_shard} (ordering-key derived), got {got}",
        );
    }

    let shards_hit: HashSet<i16> = expected_per_job.iter().map(|(_, s)| *s).collect();
    assert_eq!(
        shards_hit.len(),
        4,
        "16 distinct keys should reach all 4 shards via shard-key routing; got {shards_hit:?}",
    );
}

/// At `enqueue_shards > 1` the claim ordering is
/// `(effective_priority, run_at, priority)` across every shard's
/// candidate head. Older rows beat younger rows regardless of which
/// shard they sit on, so the natural fairness mechanism is run_at —
/// the shard whose oldest waiting row has the earliest run_at wins
/// the next claim, the other shards' rows age and win their turn
/// next. This test drives a steady producer load that touches every
/// shard, drains it through a worker, and asserts every shard's
/// `claim_seq` ended at its `next_seq` — i.e. no shard was starved.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_multi_shard_claim_path_does_not_starve_shards() {
    let (_db_guard, pool) = setup_pool(8).await;
    let queue = "qs_shard_fairness";
    let schema = "awa_qs_shard_fairness";
    let store_config = QueueStorageConfig {
        schema: schema.to_string(),
        queue_slot_count: 4,
        lease_slot_count: 2,
        queue_stripe_count: 1,
        lease_claim_receipts: true,
        claim_slot_count: 2,
    };
    let store = create_store_with_config(&pool, store_config.clone()).await;

    sqlx::query(
        r#"
        INSERT INTO awa.queue_meta (queue, enqueue_shards)
        VALUES ($1, 4)
        ON CONFLICT (queue) DO UPDATE SET enqueue_shards = EXCLUDED.enqueue_shards
        "#,
    )
    .bind(queue)
    .execute(&pool)
    .await
    .expect("seed queue_meta.enqueue_shards = 4");

    // Build one ordering key per target shard by scanning candidate
    // strings until each shard has a key.
    let keys_per_shard = build_keys_per_shard(4);

    let mut job_ids = Vec::with_capacity(64);
    for shard in 0..4i16 {
        let key = keys_per_shard.get(&shard).expect("key for shard").clone();
        for rep in 0..16u64 {
            let job_id = enqueue_job(
                &pool,
                &store,
                &CompleteJob {
                    id: (shard as i64) * 100 + rep as i64,
                },
                InsertOpts {
                    queue: queue.into(),
                    ordering_key: Some(key.clone()),
                    ..Default::default()
                },
            )
            .await;
            job_ids.push(job_id);
        }
    }

    let pre_counts: Vec<(i16, i64)> = sqlx::query_as(&format!(
        "SELECT enqueue_shard, count(*)::bigint
         FROM {schema}.ready_entries
         WHERE queue = $1
         GROUP BY enqueue_shard
         ORDER BY enqueue_shard"
    ))
    .bind(queue)
    .fetch_all(&pool)
    .await
    .expect("read pre-drain shard counts");
    assert_eq!(
        pre_counts.iter().map(|(s, _)| *s).collect::<Vec<_>>(),
        vec![0, 1, 2, 3],
        "every shard should hold rows pre-drain",
    );

    let client = queue_storage_client(&pool, queue, store_config, CompleteWorker);
    client.start().await.expect("client start");

    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let done_count: i64 = sqlx::query_scalar(&format!(
            "SELECT count(*)::bigint
             FROM {schema}.terminal_jobs
             WHERE queue = $1
               AND state = 'completed'"
        ))
        .bind(queue)
        .fetch_one(&pool)
        .await
        .expect("read done count while waiting for fairness drain");
        if done_count == job_ids.len() as i64 {
            break;
        }
        assert!(
            Instant::now() <= deadline,
            "Timed out waiting for fairness drain: terminal_count {done_count} != expected {}",
            job_ids.len(),
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let heads: Vec<(i16, i64, i64)> = sqlx::query_as(&format!(
        "SELECT claims.enqueue_shard,
                {schema}.sequence_next_value(claims.seq_name) AS claim_seq,
                {schema}.sequence_next_value(enqueues.seq_name) AS next_seq
         FROM {schema}.queue_claim_heads AS claims
         JOIN {schema}.queue_enqueue_heads AS enqueues
           ON enqueues.queue = claims.queue
          AND enqueues.priority = claims.priority
          AND enqueues.enqueue_shard = claims.enqueue_shard
         WHERE claims.queue = $1
         ORDER BY claims.enqueue_shard"
    ))
    .bind(queue)
    .fetch_all(&pool)
    .await
    .expect("read post-drain claim heads");

    assert_eq!(heads.len(), 4, "all four shard heads should exist");
    for (shard, claim_seq, next_seq) in &heads {
        assert!(
            *claim_seq > 0,
            "shard {shard} was starved — claim_seq still at 0 after drain",
        );
        assert_eq!(
            *claim_seq, *next_seq,
            "shard {shard} did not fully drain — claim_seq {claim_seq} != next_seq {next_seq}",
        );
    }

    client.shutdown(Duration::from_secs(5)).await;
}

/// Lowering `awa.queue_meta.enqueue_shards` is safe as long as every
/// row in flight on a now-out-of-range shard still gets claimed and
/// finalised. The claim path joins `queue_claim_heads` to
/// `queue_enqueue_heads` without filtering on the current shard
/// count, so this should be automatic. This test:
///
/// 1. Seeds `enqueue_shards = 4` and enqueues with keys routed to
///    every shard.
/// 2. Confirms all 4 shards hold ready rows.
/// 3. Drops `enqueue_shards` to 2 and constructs a fresh store
///    (the in-process cache holds the old value on the original
///    handle — a fresh handle observes the new value and exercises
///    the same code path a restarted worker would take).
/// 4. Starts a worker on the fresh handle and asserts every job
///    completes — including the ones on shards 2 and 3 that the
///    fresh runtime would never enqueue to.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_lowering_enqueue_shards_drains_existing_rows() {
    let (_db_guard, pool) = setup_pool(8).await;
    let queue = "qs_shard_lowering";
    let schema = "awa_qs_shard_lowering";
    let store_config = QueueStorageConfig {
        schema: schema.to_string(),
        queue_slot_count: 4,
        lease_slot_count: 2,
        queue_stripe_count: 1,
        lease_claim_receipts: true,
        claim_slot_count: 2,
    };
    let producer_store = create_store_with_config(&pool, store_config.clone()).await;

    sqlx::query(
        r#"
        INSERT INTO awa.queue_meta (queue, enqueue_shards)
        VALUES ($1, 4)
        ON CONFLICT (queue) DO UPDATE SET enqueue_shards = EXCLUDED.enqueue_shards
        "#,
    )
    .bind(queue)
    .execute(&pool)
    .await
    .expect("seed queue_meta.enqueue_shards = 4");

    let keys_per_shard = build_keys_per_shard(4);

    let mut job_ids = Vec::with_capacity(16);
    for shard in 0..4i16 {
        let key = keys_per_shard.get(&shard).expect("key for shard").clone();
        for rep in 0..4u64 {
            let job_id = enqueue_job(
                &pool,
                &producer_store,
                &CompleteJob {
                    id: (shard as i64) * 100 + rep as i64,
                },
                InsertOpts {
                    queue: queue.into(),
                    ordering_key: Some(key.clone()),
                    ..Default::default()
                },
            )
            .await;
            job_ids.push(job_id);
        }
    }

    let pre_shards: Vec<i16> = sqlx::query_scalar(&format!(
        "SELECT DISTINCT enqueue_shard
         FROM {schema}.ready_entries
         WHERE queue = $1
         ORDER BY enqueue_shard"
    ))
    .bind(queue)
    .fetch_all(&pool)
    .await
    .expect("read pre-lower shard set");
    assert_eq!(
        pre_shards,
        vec![0, 1, 2, 3],
        "all four shards should hold rows before the lowering",
    );

    sqlx::query("UPDATE awa.queue_meta SET enqueue_shards = 2 WHERE queue = $1")
        .bind(queue)
        .execute(&pool)
        .await
        .expect("lower queue_meta.enqueue_shards to 2");

    // A fresh handle stands in for a restarted worker: the existing
    // `producer_store` has cached `enqueue_shards = 4`, so to exercise
    // the post-lowering code path we construct a new handle that reads
    // the new value. The schema already exists; we just need a fresh
    // QueueStorage value bound to the same schema.
    let drain_store =
        QueueStorage::new(store_config.clone()).expect("Failed to create drain QueueStorage");

    let client = queue_storage_client(&pool, queue, store_config, CompleteWorker);
    client.start().await.expect("client start");

    for job_id in &job_ids {
        wait_for_job_state(
            &drain_store,
            &pool,
            *job_id,
            &[JobState::Completed],
            Duration::from_secs(30),
        )
        .await;
    }

    let done_shards: Vec<i16> = sqlx::query_scalar(&format!(
        "SELECT DISTINCT enqueue_shard
         FROM {schema}.terminal_jobs
         WHERE queue = $1
           AND state = 'completed'
         ORDER BY enqueue_shard"
    ))
    .bind(queue)
    .fetch_all(&pool)
    .await
    .expect("read post-drain shard set");
    assert_eq!(
        done_shards,
        vec![0, 1, 2, 3],
        "every shard's rows including the out-of-range ones should drain to terminal_jobs",
    );

    client.shutdown(Duration::from_secs(5)).await;
}
#[derive(Debug, Serialize, Deserialize, JobArgs)]
struct UniqueCancelJob {
    key: String,
}

fn unique_cancel_job(key: &str) -> UniqueCancelJob {
    UniqueCancelJob { key: key.into() }
}

fn unique_cancel_opts(queue: &str, run_at: Option<DateTime<Utc>>) -> InsertOpts {
    InsertOpts {
        queue: queue.into(),
        run_at,
        unique: Some(UniqueOpts {
            by_queue: true,
            by_args: true,
            ..Default::default()
        }),
        ..Default::default()
    }
}

fn unique_cancel_store_config(schema: &str) -> QueueStorageConfig {
    QueueStorageConfig {
        schema: schema.to_string(),
        queue_slot_count: 4,
        lease_slot_count: 2,
        queue_stripe_count: 1,
        lease_claim_receipts: true,
        claim_slot_count: 2,
    }
}

async fn cancel_unique(pool: &sqlx::PgPool, queue: Option<&str>, key: &str) -> Option<JobRow> {
    admin::cancel_by_unique_key(
        pool,
        UniqueCancelJob::kind(),
        queue,
        Some(&serde_json::to_value(unique_cancel_job(key)).unwrap()),
        None,
    )
    .await
    .expect("cancel by unique key")
}

/// `cancel_by_unique_key` finds a job in every live state on queue storage:
/// scheduled, available, running on a receipt claim, and waiting on a
/// callback. When two live jobs share a key, the oldest is cancelled first.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_queue_storage_cancel_by_unique_key_finds_each_live_state() {
    let (_db_guard, pool) = setup_pool(8).await;
    let queue = "qs_cancel_by_key";
    let store =
        create_store_with_config(&pool, unique_cancel_store_config("awa_qs_cancel_by_key")).await;

    let running = enqueue_job(
        &pool,
        &store,
        &unique_cancel_job("running"),
        unique_cancel_opts(queue, None),
    )
    .await;
    let claimed = store
        .claim_runtime_batch(&pool, queue, 1, Duration::ZERO)
        .await
        .expect("claim the running job");
    assert_eq!(claimed[0].job.id, running);

    let waiting = enqueue_job(
        &pool,
        &store,
        &unique_cancel_job("waiting"),
        unique_cancel_opts(queue, None),
    )
    .await;
    let claimed = store
        .claim_runtime_batch(&pool, queue, 1, Duration::ZERO)
        .await
        .expect("claim the waiting job");
    assert_eq!(claimed[0].job.id, waiting);
    let callback_id = store
        .register_callback(
            &pool,
            waiting,
            claimed[0].job.run_lease,
            Duration::from_secs(3600),
        )
        .await
        .expect("register the callback");
    assert!(store
        .enter_callback_wait(&pool, waiting, claimed[0].job.run_lease, callback_id)
        .await
        .expect("enter the callback wait"));
    assert_eq!(
        admin::get_job(&pool, waiting).await.unwrap().state,
        JobState::WaitingExternal
    );
    // Two live jobs sharing a key: uniqueness enforced only among failed jobs.
    let shared_opts = || InsertOpts {
        unique: Some(UniqueOpts {
            by_queue: true,
            by_args: true,
            states: 1 << JobState::Failed.bit_position(),
            ..Default::default()
        }),
        ..unique_cancel_opts(queue, None)
    };
    let shared_older =
        enqueue_job(&pool, &store, &unique_cancel_job("shared"), shared_opts()).await;
    let shared_newer =
        enqueue_job(&pool, &store, &unique_cancel_job("shared"), shared_opts()).await;

    let available = enqueue_job(
        &pool,
        &store,
        &unique_cancel_job("available"),
        unique_cancel_opts(queue, None),
    )
    .await;
    let scheduled = enqueue_job(
        &pool,
        &store,
        &unique_cancel_job("scheduled"),
        unique_cancel_opts(queue, Some(Utc::now() + chrono::Duration::hours(1))),
    )
    .await;

    assert!(cancel_unique(&pool, Some(queue), "absent").await.is_none());
    for (key, job_id) in [
        ("scheduled", scheduled),
        ("available", available),
        ("running", running),
        ("waiting", waiting),
        ("shared", shared_older),
    ] {
        let cancelled = cancel_unique(&pool, Some(queue), key)
            .await
            .unwrap_or_else(|| panic!("a {key} job should be found"));
        assert_eq!(cancelled.id, job_id, "{key}");
        assert_eq!(
            admin::get_job(&pool, job_id).await.unwrap().state,
            JobState::Cancelled,
            "{key}"
        );
    }
    assert_eq!(
        admin::get_job(&pool, shared_newer).await.unwrap().state,
        JobState::Available,
        "only the oldest job holding the key is cancelled"
    );
    assert!(
        cancel_unique(&pool, None, "shared").await.is_none(),
        "the key includes the queue, so a lookup without it matches nothing"
    );
    assert_eq!(
        cancel_unique(&pool, Some(queue), "shared")
            .await
            .map(|job| job.id),
        Some(shared_newer),
        "the next lookup finds the newer job"
    );
}

/// A striped queue's jobs live in `queue#N` lanes. The admin store's default
/// stripe count is 1, so a lookup by the logical queue name must find the
/// stripes from the lanes the schema holds.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_queue_storage_cancel_by_unique_key_finds_striped_lanes() {
    let (_db_guard, pool) = setup_pool(8).await;
    let queue = "qs_cancel_by_key_striped";
    let schema = "awa_qs_cancel_by_key_striped";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            queue_stripe_count: 2,
            ..unique_cancel_store_config(schema)
        },
    )
    .await;

    let running = enqueue_job(
        &pool,
        &store,
        &unique_cancel_job("running"),
        unique_cancel_opts(queue, None),
    )
    .await;
    let claimed = store
        .claim_runtime_batch(&pool, queue, 1, Duration::ZERO)
        .await
        .expect("claim the running job");
    assert_eq!(claimed[0].job.id, running);
    let available = enqueue_job(
        &pool,
        &store,
        &unique_cancel_job("available"),
        unique_cancel_opts(queue, None),
    )
    .await;
    let scheduled = enqueue_job(
        &pool,
        &store,
        &unique_cancel_job("scheduled"),
        unique_cancel_opts(queue, Some(Utc::now() + chrono::Duration::hours(1))),
    )
    .await;
    let unstriped: i64 = sqlx::query_scalar(&format!(
        "SELECT count(*) FROM {schema}.ready_entries WHERE queue NOT LIKE $1"
    ))
    .bind(format!("{queue}#%"))
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(unstriped, 0, "every ready row is in a stripe lane");

    for (key, job_id) in [
        ("scheduled", scheduled),
        ("available", available),
        ("running", running),
    ] {
        let cancelled = cancel_unique(&pool, Some(queue), key)
            .await
            .unwrap_or_else(|| panic!("a striped {key} job should be found"));
        assert_eq!(cancelled.id, job_id, "{key}");
    }
}

/// A job moved to another queue while available keeps the key its original
/// queue gave it. Once it runs or waits in the new queue, a lookup naming
/// the original queue still finds it, through its retained ready row there.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_queue_storage_cancel_by_unique_key_finds_a_moved_running_job() {
    let (_db_guard, pool) = setup_pool(8).await;
    let origin = "qs_cancel_by_key_origin";
    let target = "qs_cancel_by_key_target";
    let store = create_store_with_config(
        &pool,
        unique_cancel_store_config("awa_qs_cancel_by_key_moved"),
    )
    .await;

    let running = enqueue_job(
        &pool,
        &store,
        &unique_cancel_job("moved-running"),
        unique_cancel_opts(origin, None),
    )
    .await;
    let waiting = enqueue_job(
        &pool,
        &store,
        &unique_cancel_job("moved-waiting"),
        unique_cancel_opts(origin, None),
    )
    .await;
    for job_id in [running, waiting] {
        assert!(store.move_queue(&pool, job_id, target, None).await.unwrap());
    }
    let claimed = store
        .claim_runtime_batch(&pool, target, 2, Duration::from_secs(300))
        .await
        .expect("claim the moved jobs");
    assert_eq!(claimed.len(), 2);
    let waiting_claim = claimed
        .iter()
        .find(|claim| claim.job.id == waiting)
        .expect("waiting job claimed");
    let callback_id = store
        .register_callback(
            &pool,
            waiting,
            waiting_claim.job.run_lease,
            Duration::from_secs(3600),
        )
        .await
        .expect("register the callback");
    assert!(store
        .enter_callback_wait(&pool, waiting, waiting_claim.job.run_lease, callback_id)
        .await
        .expect("enter the callback wait"));

    for (key, job_id) in [("moved-running", running), ("moved-waiting", waiting)] {
        let cancelled = cancel_unique(&pool, Some(origin), key)
            .await
            .unwrap_or_else(|| panic!("the {key} job should be found by its original queue"));
        assert_eq!(cancelled.id, job_id, "{key}");
    }
}

/// The transaction variant cancels only when the caller commits, and a
/// running job's cancellation notice is sent on commit.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_queue_storage_cancel_by_unique_key_tx_follows_the_callers_transaction() {
    let (_db_guard, pool) = setup_pool(8).await;
    let queue = "qs_cancel_by_key_tx";
    let store =
        create_store_with_config(&pool, unique_cancel_store_config("awa_qs_cancel_by_key_tx"))
            .await;
    let job_id = enqueue_job(
        &pool,
        &store,
        &unique_cancel_job("tx"),
        unique_cancel_opts(queue, None),
    )
    .await;
    store
        .claim_runtime_batch(&pool, queue, 1, Duration::ZERO)
        .await
        .expect("claim the job");
    let args = serde_json::to_value(unique_cancel_job("tx")).unwrap();

    let mut listener = sqlx::postgres::PgListener::connect_with(&pool)
        .await
        .expect("connect listener");
    listener.listen("awa:cancel").await.expect("listen");

    let mut tx = pool.begin().await.unwrap();
    let cancelled = admin::cancel_by_unique_key_tx(
        &mut tx,
        UniqueCancelJob::kind(),
        Some(queue),
        Some(&args),
        None,
    )
    .await
    .unwrap();
    assert_eq!(cancelled.map(|job| job.id), Some(job_id));
    tx.rollback().await.unwrap();
    assert_eq!(
        admin::get_job(&pool, job_id).await.unwrap().state,
        JobState::Running,
        "a rolled-back cancel leaves the job running"
    );

    let mut tx = pool.begin().await.unwrap();
    admin::cancel_by_unique_key_tx(
        &mut tx,
        UniqueCancelJob::kind(),
        Some(queue),
        Some(&args),
        None,
    )
    .await
    .unwrap()
    .expect("the job is still found");
    tx.commit().await.unwrap();
    let notice = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            let notice = listener.recv().await.expect("receive notification");
            let payload: serde_json::Value = serde_json::from_str(notice.payload()).unwrap();
            if payload["job_id"] == job_id {
                return payload;
            }
        }
    })
    .await
    .expect("the cancellation notice arrives after commit");
    assert_eq!(notice["job_id"], job_id);
    assert_eq!(
        admin::get_job(&pool, job_id).await.unwrap().state,
        JobState::Cancelled
    );
}

/// Rows the lookup reads on one connection, from that backend's statistics.
async fn unique_key_lookup_rows(
    conn: &mut sqlx::PgConnection,
    schema: &str,
    queue: Option<&str>,
    key: &str,
) -> i64 {
    async fn rows_read(conn: &mut sqlx::PgConnection, schema: &str) -> i64 {
        sqlx::query_scalar(
            "SELECT COALESCE(sum(COALESCE(seq_tup_read, 0) + COALESCE(idx_tup_fetch, 0)), 0)::bigint \
             FROM pg_stat_user_tables WHERE schemaname = $1",
        )
        .bind(schema)
        .fetch_one(&mut *conn)
        .await
        .unwrap()
    }
    let before = rows_read(conn, schema).await;
    let found = admin::cancel_by_unique_key_tx(
        &mut *conn,
        UniqueCancelJob::kind(),
        queue,
        Some(&serde_json::to_value(unique_cancel_job(key)).unwrap()),
        None,
    )
    .await
    .unwrap();
    assert!(found.is_none());
    sqlx::query("SELECT pg_stat_force_next_flush()")
        .execute(&mut *conn)
        .await
        .unwrap();
    sqlx::query("SELECT 1").execute(&mut *conn).await.unwrap();
    rows_read(conn, schema).await - before
}

/// A unique-key lookup reads the live work, not retained history: rows
/// read stay flat as completed jobs accumulate, and with a queue they stay
/// flat as other queues' backlogs grow and as the claim ring retains more
/// claims, which a long-running job elsewhere can keep from pruning.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_queue_storage_cancel_by_unique_key_reads_live_work_only() {
    let (_db_guard, pool) = setup_pool(8).await;
    let schema = "awa_qs_cancel_by_key_cost";
    let queue = "qs_cancel_by_key_cost";
    let other = "qs_cancel_by_key_cost_other";
    let store = create_store_with_config(&pool, unique_cancel_store_config(schema)).await;
    // A finished job still holding a key: its retained ready row sends a
    // lookup for that key through the full scoped query.
    let finished = enqueue_job(
        &pool,
        &store,
        &unique_cancel_job("finished"),
        unique_cancel_opts(queue, None),
    )
    .await;
    let claimed = store
        .claim_runtime_batch(&pool, queue, 1, Duration::ZERO)
        .await
        .unwrap();
    assert_eq!(claimed[0].job.id, finished);
    store.complete_runtime_batch(&pool, &claimed).await.unwrap();
    store.enqueue_batch(&pool, queue, 2, 200).await.unwrap();

    let complete = |count: i64| {
        let (pool, store) = (pool.clone(), &store);
        async move {
            let mut remaining = count;
            while remaining > 0 {
                let n = remaining.min(500);
                store.enqueue_batch(&pool, other, 2, n).await.unwrap();
                let claims = store
                    .claim_runtime_batch(&pool, other, n, Duration::ZERO)
                    .await
                    .unwrap();
                store.complete_runtime_batch(&pool, &claims).await.unwrap();
                remaining -= n;
            }
            for _ in 0..=store.claim_slot_count() {
                store.rotate_claims(&pool).await.unwrap();
                store.prune_oldest_claims(&pool).await.unwrap();
            }
        }
    };
    complete(500).await;

    let mut conn = pool.acquire().await.unwrap();
    sqlx::raw_sql("SET max_parallel_workers_per_gather = 0; SET stats_fetch_consistency = 'none'")
        .execute(&mut *conn)
        .await
        .unwrap();
    sqlx::query("ANALYZE").execute(&mut *conn).await.unwrap();
    let scoped = unique_key_lookup_rows(&mut conn, schema, Some(queue), "absent").await;
    let unscoped = unique_key_lookup_rows(&mut conn, schema, None, "absent").await;

    // Ten times the retained history.
    complete(4_500).await;
    sqlx::query("ANALYZE").execute(&mut *conn).await.unwrap();
    let flat = |before: i64| before + before / 2 + 64;
    let scoped_history = unique_key_lookup_rows(&mut conn, schema, Some(queue), "absent").await;
    let unscoped_history = unique_key_lookup_rows(&mut conn, schema, None, "absent").await;
    assert!(
        scoped_history <= flat(scoped),
        "scoped lookup read {scoped} rows, then {scoped_history} with more history"
    );
    assert!(
        unscoped_history <= flat(unscoped),
        "unscoped lookup read {unscoped} rows, then {unscoped_history} with more history"
    );

    // Another queue's backlog: a lookup given its queue doesn't read it.
    for _ in 0..10 {
        store.enqueue_batch(&pool, other, 2, 500).await.unwrap();
    }
    sqlx::query("ANALYZE").execute(&mut *conn).await.unwrap();
    let scoped_backlog = unique_key_lookup_rows(&mut conn, schema, Some(queue), "absent").await;
    assert!(
        scoped_backlog <= flat(scoped),
        "scoped lookup read {scoped} rows, then {scoped_backlog} beside another queue's backlog"
    );

    // Claims retained without pruning: a scoped lookup reads none of them.
    // A deadline makes them row-local claims, as jobs with a deadline get.
    let scoped_finished = unique_key_lookup_rows(&mut conn, schema, Some(queue), "finished").await;
    let mut retained = 0;
    while retained < 5_000 {
        let claims = store
            .claim_runtime_batch(&pool, other, 500, Duration::from_secs(300))
            .await
            .unwrap();
        store.complete_runtime_batch(&pool, &claims).await.unwrap();
        retained += 500;
    }
    sqlx::query("ANALYZE").execute(&mut *conn).await.unwrap();
    let scoped_claims = unique_key_lookup_rows(&mut conn, schema, Some(queue), "absent").await;
    let scoped_finished_claims =
        unique_key_lookup_rows(&mut conn, schema, Some(queue), "finished").await;
    assert!(
        scoped_claims <= flat(scoped),
        "scoped lookup read {scoped} rows, then {scoped_claims} with retained claims"
    );
    assert!(
        scoped_finished_claims <= flat(scoped_finished),
        "scoped lookup of a finished job's key read {scoped_finished} rows, then \
         {scoped_finished_claims} with retained claims"
    );
}

async fn queue_deferred_count(pool: &sqlx::PgPool, store: &QueueStorage, queue: &str) -> i64 {
    sqlx::query_scalar(&format!(
        "SELECT count(*)::bigint FROM {}.deferred_jobs WHERE queue = $1",
        store.schema()
    ))
    .bind(queue)
    .fetch_one(pool)
    .await
    .expect("count deferred jobs")
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_queue_storage_drain_queue_cancels_a_backlog_larger_than_one_chunk() {
    let (_db_guard, pool) = setup_pool(6).await;
    let queue = "qs_drain_backlog";
    let other_queue = "qs_drain_other";
    let store = create_store(&pool, "awa_qs_drain_backlog").await;

    store
        .enqueue_batch(&pool, queue, 2, 3_000)
        .await
        .expect("enqueue history");
    loop {
        let claimed = store
            .claim_batch(&pool, queue, 1_000)
            .await
            .expect("claim history");
        if claimed.is_empty() {
            break;
        }
        store
            .complete_batch(&pool, &claimed)
            .await
            .expect("complete history");
    }

    store
        .enqueue_batch(&pool, queue, 2, 3)
        .await
        .expect("enqueue retry jobs");
    let to_retry = store
        .claim_runtime_batch(&pool, queue, 3, Duration::from_secs(30))
        .await
        .expect("claim retry jobs");
    assert_eq!(to_retry.len(), 3);
    for claimed in &to_retry {
        store
            .retry_after(
                &pool,
                claimed.job.id,
                claimed.job.run_lease,
                Duration::from_secs(3_600),
                None,
            )
            .await
            .expect("retry job")
            .expect("running job should become retryable");
    }

    store
        .enqueue_batch(&pool, queue, 2, 1)
        .await
        .expect("enqueue running job");
    let running = store
        .claim_runtime_batch(&pool, queue, 1, Duration::from_secs(30))
        .await
        .expect("claim running job");
    assert_eq!(running.len(), 1);
    let running_id = running[0].job.id;

    store
        .enqueue_batch(&pool, queue, 2, 2_500)
        .await
        .expect("enqueue available backlog");
    let scheduled: Vec<_> = (0..2_500)
        .map(|id| {
            insert::params_with(
                &CompleteJob { id },
                InsertOpts {
                    queue: queue.to_string(),
                    run_at: Some(Utc::now() + chrono::Duration::hours(1)),
                    ..Default::default()
                },
            )
            .expect("scheduled params")
        })
        .collect();
    store
        .enqueue_params_batch(&pool, &scheduled)
        .await
        .expect("enqueue scheduled backlog");
    let unique_opts = InsertOpts {
        queue: queue.to_string(),
        unique: Some(UniqueOpts::default()),
        ..Default::default()
    };
    for id in 0..3 {
        enqueue_job(
            &pool,
            &store,
            &CompleteJob { id: 900_000 + id },
            unique_opts.clone(),
        )
        .await;
    }

    store
        .enqueue_batch(&pool, other_queue, 2, 10)
        .await
        .expect("enqueue other available");
    let other_scheduled: Vec<_> = (0..10)
        .map(|id| {
            insert::params_with(
                &CompleteJob { id },
                InsertOpts {
                    queue: other_queue.to_string(),
                    run_at: Some(Utc::now() + chrono::Duration::hours(1)),
                    ..Default::default()
                },
            )
            .expect("other scheduled params")
        })
        .collect();
    store
        .enqueue_params_batch(&pool, &other_scheduled)
        .await
        .expect("enqueue other scheduled");

    let drained = admin::drain_queue(&pool, queue).await.expect("drain queue");
    assert_eq!(drained, 3 + 2_500 + 2_500 + 3);

    let counts = store
        .queue_counts(&pool, queue)
        .await
        .expect("queue counts after drain");
    assert_eq!(counts.available, 0);
    assert_eq!(counts.running, 1);
    assert_eq!(queue_deferred_count(&pool, &store, queue).await, 0);
    let dispatcher_counts = store
        .queue_counts_fast(&pool, queue)
        .await
        .expect("dispatcher counts after drain");
    assert_eq!(
        dispatcher_counts.available, 0,
        "the claim cursor should move past the drained rows"
    );
    let cancelled: i64 = sqlx::query_scalar(&format!(
        "SELECT count(*)::bigint FROM {}.done_entries WHERE queue = $1 AND state = 'cancelled'",
        store.schema()
    ))
    .bind(queue)
    .fetch_one(&pool)
    .await
    .expect("count cancelled jobs");
    assert_eq!(cancelled, drained as i64);
    let running_job = store
        .load_job(&pool, running_id)
        .await
        .expect("load running job")
        .expect("running job should exist");
    assert_eq!(running_job.state, JobState::Running);

    let other_counts = store
        .queue_counts(&pool, other_queue)
        .await
        .expect("other queue counts");
    assert_eq!(other_counts.available, 10);
    assert_eq!(queue_deferred_count(&pool, &store, other_queue).await, 10);

    // The drained unique jobs released their keys, and the lane's claim
    // cursor moved past the cancelled rows.
    let requeued = enqueue_job(&pool, &store, &CompleteJob { id: 900_000 }, unique_opts).await;
    let claimed = store
        .claim_runtime_batch(&pool, queue, 10, Duration::from_secs(30))
        .await
        .expect("claim after drain");
    let claimed_ids: Vec<i64> = claimed.iter().map(|claimed| claimed.job.id).collect();
    assert_eq!(claimed_ids, vec![requeued]);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_queue_storage_drain_queue_covers_every_stripe() {
    let (_db_guard, pool) = setup_pool(6).await;
    let queue = "qs_drain_striped";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: "awa_qs_drain_striped".to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            queue_stripe_count: 2,
            lease_claim_receipts: false,
            ..Default::default()
        },
    )
    .await;

    store
        .enqueue_batch(&pool, queue, 2, 20)
        .await
        .expect("enqueue striped available");
    let scheduled: Vec<_> = (0..20)
        .map(|id| {
            insert::params_with(
                &CompleteJob { id },
                InsertOpts {
                    queue: queue.to_string(),
                    run_at: Some(Utc::now() + chrono::Duration::hours(1)),
                    ..Default::default()
                },
            )
            .expect("scheduled params")
        })
        .collect();
    store
        .enqueue_params_batch(&pool, &scheduled)
        .await
        .expect("enqueue striped scheduled");

    let drained = admin::drain_queue(&pool, queue)
        .await
        .expect("drain striped queue");
    assert_eq!(drained, 40);
    for stripe in 0..2 {
        let physical = format!("{queue}#{stripe}");
        let counts = store
            .queue_counts(&pool, &physical)
            .await
            .expect("stripe counts");
        assert_eq!(counts.available, 0, "{physical} available");
        assert_eq!(
            queue_deferred_count(&pool, &store, &physical).await,
            0,
            "{physical} deferred"
        );
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_queue_storage_drain_queue_covers_stripes_holding_only_scheduled_jobs() {
    let (_db_guard, pool) = setup_pool(6).await;
    let queue = "qs_drain_scheduled_stripes";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: "awa_qs_drain_scheduled_stripes".to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            queue_stripe_count: 4,
            ..Default::default()
        },
    )
    .await;

    let scheduled: Vec<_> = (0..40)
        .map(|id| {
            insert::params_with(
                &CompleteJob { id },
                InsertOpts {
                    queue: queue.to_string(),
                    run_at: Some(Utc::now() + chrono::Duration::hours(1)),
                    ..Default::default()
                },
            )
            .expect("scheduled params")
        })
        .collect();
    store
        .enqueue_params_batch(&pool, &scheduled)
        .await
        .expect("enqueue striped scheduled");
    let stripes: i64 = sqlx::query_scalar(&format!(
        "SELECT count(DISTINCT queue)::bigint FROM {}.deferred_jobs",
        store.schema()
    ))
    .fetch_one(&pool)
    .await
    .expect("count scheduled stripes");
    assert!(stripes > 1, "scheduled jobs should spread across stripes");

    let drained = admin::drain_queue(&pool, queue)
        .await
        .expect("drain striped queue");
    assert_eq!(drained, 40);
    let remaining: i64 = sqlx::query_scalar(&format!(
        "SELECT count(*)::bigint FROM {}.deferred_jobs",
        store.schema()
    ))
    .fetch_one(&pool)
    .await
    .expect("count remaining scheduled");
    assert_eq!(remaining, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_queue_storage_drain_and_cancel_leave_claims_the_cursor_has_not_passed() {
    let (_db_guard, pool) = setup_pool(6).await;
    let queue = "qs_drain_claim_window";
    let store = create_store(&pool, "awa_qs_drain_claim_window").await;
    let schema = store.schema().to_string();

    store
        .enqueue_batch(&pool, queue, 2, 5)
        .await
        .expect("enqueue available");
    let (seq_name, cursor_before): (String, i64) = sqlx::query_as(&format!(
        "SELECT seq_name, {schema}.sequence_next_value(seq_name) \
         FROM {schema}.queue_claim_heads WHERE queue = $1"
    ))
    .bind(queue)
    .fetch_one(&pool)
    .await
    .expect("read claim cursor");
    let claimed = store
        .claim_runtime_batch(&pool, queue, 2, Duration::from_secs(30))
        .await
        .expect("claim two jobs");
    assert_eq!(claimed.len(), 2);
    // The claim committed but its post-commit cursor advance has not run.
    sqlx::query("SELECT setval(format('%I.%I', $1::text, $2::text)::regclass, $3, false)")
        .bind(&schema)
        .bind(&seq_name)
        .bind(cursor_before)
        .execute(&pool)
        .await
        .expect("rewind claim cursor");

    let cancelled = store
        .cancel_job(&pool, claimed[0].job.id)
        .await
        .expect("cancel a claimed job");
    assert!(
        cancelled.is_none_or(|row| row.run_lease == claimed[0].job.run_lease),
        "cancel must act on the running attempt, not the claimed ready row"
    );
    let moved = store
        .move_queue(
            &pool,
            claimed[1].job.id,
            "qs_drain_claim_window_moved",
            None,
        )
        .await
        .expect("move a claimed job");
    assert!(!moved, "a claimed job must not be re-enqueued elsewhere");
    let drained = admin::drain_queue(&pool, queue).await.expect("drain queue");
    assert_eq!(drained, 3);

    store
        .complete_runtime_batch(&pool, &claimed[1..])
        .await
        .expect("complete the other claimed job");
    let done_states: Vec<String> = sqlx::query_scalar(&format!(
        "SELECT state::text FROM {schema}.done_entries WHERE job_id = $1"
    ))
    .bind(claimed[1].job.id)
    .fetch_all(&pool)
    .await
    .expect("load done rows");
    assert_eq!(done_states, vec!["completed".to_string()]);
    let duplicated: i64 = sqlx::query_scalar(&format!(
        "SELECT count(*)::bigint FROM (
             SELECT job_id FROM {schema}.done_entries GROUP BY job_id HAVING count(*) > 1
         ) AS duplicated"
    ))
    .fetch_one(&pool)
    .await
    .expect("count duplicated done rows");
    assert_eq!(duplicated, 0);

    store
        .enqueue_batch(&pool, queue, 2, 1)
        .await
        .expect("enqueue after the drain");
    let next = store
        .claim_runtime_batch(&pool, queue, 1, Duration::from_secs(30))
        .await
        .expect("claim after the drain");
    assert_eq!(
        next.len(),
        1,
        "a job enqueued after a drain must be claimable on the next poll"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_queue_storage_drain_queue_waits_for_a_claim_in_flight() {
    let (_db_guard, pool) = setup_pool(6).await;
    let queue = "qs_drain_claim_in_flight";
    let store = create_store(&pool, "awa_qs_drain_claim_in_flight").await;
    let schema = store.schema().to_string();

    store
        .enqueue_batch(&pool, queue, 2, 5)
        .await
        .expect("enqueue available");
    let mut claim_tx = pool.begin().await.expect("begin claim");
    let claimed: Vec<i64> = sqlx::query_scalar(&format!(
        "SELECT job_id FROM {schema}.claim_ready_runtime($1, 2, 0::float8, 0::float8)"
    ))
    .bind(queue)
    .fetch_all(claim_tx.as_mut())
    .await
    .expect("claim two jobs");
    assert_eq!(claimed.len(), 2);

    let drain = tokio::spawn({
        let pool = pool.clone();
        async move { admin::drain_queue(&pool, queue).await }
    });
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(
        !drain.is_finished(),
        "the drain must wait for the claim on its lane"
    );
    claim_tx.commit().await.expect("commit claim");
    let drained = drain.await.expect("join drain").expect("drain queue");
    assert_eq!(drained, 3);

    let cancelled_claims: i64 = sqlx::query_scalar(&format!(
        "SELECT count(*)::bigint FROM {schema}.done_entries WHERE job_id = ANY($1)"
    ))
    .bind(&claimed)
    .fetch_one(&pool)
    .await
    .expect("count done rows of claimed jobs");
    assert_eq!(cancelled_claims, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_queue_storage_drain_queue_skips_a_locked_row_without_stopping() {
    let (_db_guard, pool) = setup_pool(6).await;
    let queue = "qs_drain_locked_row";
    let store = create_store(&pool, "awa_qs_drain_locked_row").await;
    let schema = store.schema().to_string();

    store
        .enqueue_batch(&pool, queue, 2, 2_500)
        .await
        .expect("enqueue available backlog");
    let mut holder = pool.begin().await.expect("begin lock holder");
    let locked_id: i64 = sqlx::query_scalar(&format!(
        "SELECT job_id FROM {schema}.ready_entries WHERE queue = $1 \
         ORDER BY lane_seq LIMIT 1 FOR UPDATE"
    ))
    .bind(queue)
    .fetch_one(holder.as_mut())
    .await
    .expect("lock the first ready row");

    let drained = admin::drain_queue(&pool, queue).await.expect("drain queue");
    assert_eq!(drained, 2_499);
    holder.commit().await.expect("release lock");

    let locked_job = store
        .load_job(&pool, locked_id)
        .await
        .expect("load locked job")
        .expect("locked job should exist");
    assert_eq!(locked_job.state, JobState::Available);
    let drained = admin::drain_queue(&pool, queue)
        .await
        .expect("drain the released row");
    assert_eq!(drained, 1);
}

/// A heartbeat that rewrites an expired claim after the deadline rescue took
/// its snapshot makes the rescue recheck that claim when it locks it.
/// PostgreSQL 18 frees run-time partition pruning state when that recheck ends
/// and a later pruning pass in the same statement reads the freed memory, which
/// crashes an assert-enabled server. The rescue must close every expired claim
/// without such a pass.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_receipt_deadline_rescue_after_a_heartbeat_recheck() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_deadline_rescue_recheck";
    let schema = "awa_qs_deadline_rescue_recheck";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            queue_stripe_count: 1,
            lease_claim_receipts: true,
            claim_slot_count: 2,
        },
    )
    .await;

    let mut job_ids = Vec::new();
    for id in 0..3 {
        job_ids.push(
            enqueue_job(
                &pool,
                &store,
                &CompleteJob { id },
                InsertOpts {
                    queue: queue.to_string(),
                    ..Default::default()
                },
            )
            .await,
        );
    }
    let claimed = store
        .claim_runtime_batch(&pool, queue, 3, Duration::from_millis(100))
        .await
        .expect("claim with a deadline");
    assert_eq!(claimed.len(), 3);
    let claim_slot: i32 = sqlx::query_scalar(&format!(
        "UPDATE {schema}.lease_claims \
         SET deadline_at = clock_timestamp() - interval '1 millisecond' \
         WHERE job_id = ANY($1) \
         RETURNING claim_slot"
    ))
    .bind(&job_ids)
    .fetch_all(&pool)
    .await
    .expect("expire claim deadlines")
    .into_iter()
    .next()
    .expect("claims have lease_claims rows");

    // Hold the slot's cursor row so the rescue waits after taking its
    // snapshot, then rewrite the expired claims the way a heartbeat does.
    let mut holder = pool.begin().await.expect("begin cursor row holder");
    sqlx::query(&format!(
        "SELECT 1 FROM {schema}.claim_ring_slots WHERE slot = $1 FOR UPDATE"
    ))
    .bind(claim_slot)
    .execute(holder.as_mut())
    .await
    .expect("lock cursor row");
    let heartbeat_pool = pool.clone();
    let heartbeat_ids = job_ids.clone();
    let release = tokio::spawn(async move {
        // Rewrite only once the rescue is waiting on the cursor row, so its
        // snapshot predates the rewrite.
        let waiting_since = Instant::now();
        loop {
            let waiting: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM pg_stat_activity \
                 WHERE wait_event_type = 'Lock' AND query LIKE '%deadline_cursor_deadline_at%')",
            )
            .fetch_one(&heartbeat_pool)
            .await
            .expect("poll for the waiting rescue");
            if waiting {
                break;
            }
            assert!(
                waiting_since.elapsed() < Duration::from_secs(30),
                "the rescue never waited on the cursor row"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        sqlx::query(&format!(
            "UPDATE {schema}.lease_claims \
             SET materialized_at = COALESCE(materialized_at, clock_timestamp()) \
             WHERE job_id = ANY($1)"
        ))
        .bind(&heartbeat_ids)
        .execute(&heartbeat_pool)
        .await
        .expect("rewrite claims");
        holder.commit().await.expect("release cursor row");
    });

    let rescued = store
        .rescue_expired_deadlines(&pool)
        .await
        .expect("rescue after the claim recheck");
    release.await.expect("join holder");
    let mut rescued_ids: Vec<i64> = rescued.iter().map(|job| job.id).collect();
    rescued_ids.sort_unstable();
    assert_eq!(rescued_ids, job_ids);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_shared_listener_disconnect_still_drains_both_queues() {
    let (_db_guard, pool) = setup_pool(12).await;
    let config = QueueStorageConfig {
        schema: "awa_qs_lost_notify".into(),
        ..Default::default()
    };
    let store = create_store_with_config(&pool, config.clone()).await;
    let client = Client::builder(pool.clone())
        .queue(
            "lost_notify_a",
            QueueConfig {
                max_workers: 1,
                poll_interval: Duration::from_millis(25),
                ..Default::default()
            },
        )
        .queue(
            "lost_notify_b",
            QueueConfig {
                max_workers: 1,
                poll_interval: Duration::from_millis(25),
                ..Default::default()
            },
        )
        .queue_storage(config, Duration::from_secs(60), Duration::from_secs(60))
        .claim_rotate_interval(Duration::from_secs(60))
        .max_concurrent_claims(1)
        .register_worker(CompleteWorker)
        .build()
        .unwrap();
    client.start().await.unwrap();
    let listener_pids: Vec<i32> = sqlx::query_scalar(
        "SELECT pid FROM pg_stat_activity WHERE datname = current_database()
         AND query LIKE 'LISTEN %lost_notify%'",
    )
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(listener_pids.len(), 1, "queues share a listener");
    // Notifications emitted while the listener reconnects are lossy. Polling
    // must drain every queue independently of a delivered wake-up.
    for pid in listener_pids {
        assert!(
            sqlx::query_scalar::<_, bool>("SELECT pg_terminate_backend($1)")
                .bind(pid)
                .fetch_one(&pool)
                .await
                .unwrap()
        );
    }
    let mut ids = Vec::new();
    for queue in ["lost_notify_a", "lost_notify_b"] {
        ids.push(
            enqueue_job(
                &pool,
                &store,
                &CompleteJob { id: 1 },
                InsertOpts {
                    queue: queue.into(),
                    ..Default::default()
                },
            )
            .await,
        );
    }
    for id in ids {
        wait_for_job_state(
            &store,
            &pool,
            id,
            &[JobState::Completed],
            Duration::from_secs(10),
        )
        .await;
    }
    tokio::time::timeout(
        Duration::from_secs(10),
        client.shutdown(Duration::from_secs(5)),
    )
    .await
    .unwrap();
    pool.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_many_queues_share_one_listener_and_notify_wakes_the_right_queue() {
    const QUEUE_COUNT: usize = 50;
    let (_db_guard, pool) = setup_pool(12).await;
    let config = QueueStorageConfig {
        schema: "awa_qs_many_queues".into(),
        ..Default::default()
    };
    let store = create_store_with_config(&pool, config.clone()).await;
    let queues: Vec<String> = (0..QUEUE_COUNT)
        .map(|index| format!("many_queues_{index:02}"))
        .collect();
    let mut builder = Client::builder(pool.clone());
    for queue in &queues {
        // A poll interval far beyond the test timeout means only a NOTIFY
        // can wake a queue in time.
        builder = builder.queue(
            queue.clone(),
            QueueConfig {
                max_workers: 1,
                poll_interval: Duration::from_secs(60),
                ..Default::default()
            },
        );
    }
    let client = builder
        .queue_storage(config, Duration::from_secs(60), Duration::from_secs(60))
        .claim_rotate_interval(Duration::from_secs(60))
        .register_worker(CompleteWorker)
        .build()
        .unwrap();
    client.start().await.unwrap();

    let listener_backends: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM pg_stat_activity
         WHERE datname = current_database() AND query LIKE 'LISTEN %many_queues_%'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(
        listener_backends, 1,
        "{QUEUE_COUNT} queues must share one LISTEN connection"
    );

    let target_queue = &queues[QUEUE_COUNT / 2];
    let other_queue = &queues[QUEUE_COUNT - 1];
    let target_id = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 1 },
        InsertOpts {
            queue: target_queue.clone(),
            ..Default::default()
        },
    )
    .await;
    wait_for_job_state(
        &store,
        &pool,
        target_id,
        &[JobState::Completed],
        Duration::from_secs(5),
    )
    .await;

    let other_id = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 2 },
        InsertOpts {
            queue: other_queue.clone(),
            ..Default::default()
        },
    )
    .await;
    wait_for_job_state(
        &store,
        &pool,
        other_id,
        &[JobState::Completed],
        Duration::from_secs(5),
    )
    .await;

    tokio::time::timeout(
        Duration::from_secs(10),
        client.shutdown(Duration::from_secs(5)),
    )
    .await
    .unwrap();
    pool.close().await;
}

/// A fast completion closes an attempt under its completion lock without
/// locking claim rows. A cancel of the same running attempt must not commit
/// alongside it: each attempt ends either completed or cancelled.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_cancel_racing_a_fast_completion_leaves_one_outcome() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_cancel_fast_race";
    let schema = "awa_qs_cancel_fast_race";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            queue_stripe_count: 1,
            lease_claim_receipts: true,
            claim_slot_count: 2,
        },
    )
    .await;

    let mut both = 0;
    let mut neither = 0;
    for id in 0..60 {
        enqueue_job(
            &pool,
            &store,
            &CompleteJob { id },
            InsertOpts {
                queue: queue.to_string(),
                ..Default::default()
            },
        )
        .await;
        let claimed = store
            .claim_runtime_batch(&pool, queue, 1, Duration::ZERO)
            .await
            .expect("claim");
        assert_eq!(claimed.len(), 1);
        let job_id = claimed[0].job.id;
        let (completed, cancelled) = tokio::join!(
            store.complete_runtime_batch(&pool, &claimed),
            store.cancel_job(&pool, job_id)
        );
        completed.expect("complete");
        cancelled.expect("cancel");
        let cancelled_rows: i64 = sqlx::query_scalar(&format!(
            "SELECT count(*)::bigint FROM {schema}.done_entries WHERE job_id = $1 AND state = 'cancelled'"
        ))
        .bind(job_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        let completion_batches: i64 = sqlx::query_scalar(&format!(
            "SELECT count(*)::bigint FROM {schema}.receipt_completion_batches WHERE job_ids @> ARRAY[$1]::bigint[]"
        ))
        .bind(job_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        if cancelled_rows > 0 && completion_batches > 0 {
            both += 1;
        }
        if cancelled_rows == 0 && completion_batches == 0 {
            neither += 1;
        }
    }
    assert_eq!(both, 0, "attempts both completed and cancelled");
    assert_eq!(neither, 0, "attempts neither completed nor cancelled");
}

/// The receipt paths lock their attempts' row-local claims in a statement of
/// their own before the statements that lock them again, so a claim rewritten
/// meanwhile is rechecked where nothing is pruned. With a rewrite of the claim
/// held open, the heartbeat must wait in that statement rather than a later one.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_receipt_claims_are_locked_before_the_heartbeat_statement() {
    let (_db_guard, pool) = setup_pool(10).await;
    let queue = "qs_receipt_claim_prelock";
    let schema = "awa_qs_receipt_claim_prelock";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            queue_stripe_count: 1,
            lease_claim_receipts: true,
            claim_slot_count: 2,
        },
    )
    .await;

    let job_id = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 70 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;
    let claimed = store
        .claim_runtime_batch(&pool, queue, 1, Duration::from_secs(60))
        .await
        .expect("claim with a deadline");
    assert_eq!(claimed.len(), 1);
    let run_lease = claimed[0].job.run_lease;

    let mut writer = pool.begin().await.expect("begin claim rewrite");
    let rewritten = sqlx::query(&format!(
        "UPDATE {schema}.lease_claims \
         SET materialized_at = COALESCE(materialized_at, clock_timestamp()) \
         WHERE job_id = $1 AND run_lease = $2"
    ))
    .bind(job_id)
    .bind(run_lease)
    .execute(writer.as_mut())
    .await
    .expect("rewrite claim")
    .rows_affected();
    assert_eq!(rewritten, 1, "the claim is row-local");

    let heartbeat = tokio::spawn({
        let pool = pool.clone();
        async move {
            let store = QueueStorage::new(QueueStorageConfig {
                schema: schema.to_string(),
                queue_slot_count: 4,
                lease_slot_count: 2,
                queue_stripe_count: 1,
                lease_claim_receipts: true,
                claim_slot_count: 2,
            })
            .expect("store");
            store.heartbeat_batch(&pool, &[(job_id, run_lease)]).await
        }
    });

    let waiting_since = Instant::now();
    loop {
        let waiting_query: Option<String> = sqlx::query_scalar(
            "SELECT query FROM pg_stat_activity \
             WHERE wait_event_type = 'Lock' AND query LIKE '%lease_claims%' LIMIT 1",
        )
        .fetch_optional(&pool)
        .await
        .expect("poll for the waiting heartbeat");
        if let Some(query) = waiting_query {
            assert!(
                query.contains("AS input(job_id, run_lease)")
                    && query.contains("FOR UPDATE OF claims"),
                "the heartbeat waited outside the claim prelock: {query}"
            );
            break;
        }
        assert!(
            waiting_since.elapsed() < Duration::from_secs(30),
            "the heartbeat never waited on the rewritten claim"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    writer.commit().await.expect("commit claim rewrite");
    heartbeat
        .await
        .expect("join heartbeat")
        .expect("heartbeat after the rewrite");
}

/// Claims and leases record a job's aged effective priority while its ready
/// row keeps the lane priority. Reads that join the two must still find the
/// running attempt: `load_job` (behind `get_job` and lifecycle events) and
/// the callback lookup behind external completion.
async fn aged_claim_is_visible_to_job_and_callback_reads(receipts: bool) {
    let (_db_guard, pool) = setup_pool(6).await;
    let queue = "qs_aged_claim_reads";
    let schema = if receipts {
        "awa_qs_aged_claim_reads_receipts"
    } else {
        "awa_qs_aged_claim_reads_leases"
    };
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            claim_slot_count: 2,
            lease_claim_receipts: receipts,
            ..Default::default()
        },
    )
    .await;
    let job_id = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 902 },
        InsertOpts {
            queue: queue.to_string(),
            priority: 4,
            ..Default::default()
        },
    )
    .await;
    backdate_one_lane_ready_job_run_at(
        &pool,
        schema,
        job_id,
        Utc::now() - chrono::Duration::minutes(5),
    )
    .await;
    let claimed = store
        .claim_runtime_batch_with_aging_for_instance(
            &pool,
            queue,
            1,
            Duration::ZERO,
            Duration::from_secs(60),
            Uuid::new_v4(),
            4,
            Duration::from_secs(30),
            Duration::from_secs(1),
        )
        .await
        .expect("claim with aging");
    assert_eq!(claimed.len(), 1);
    let run_lease = claimed[0].job.run_lease;
    assert!(
        claimed[0].job.priority < 4,
        "the claim must have aged the job for this test to mean anything"
    );

    let loaded = store
        .load_job(&pool, job_id)
        .await
        .expect("load aged job")
        .expect("aged job exists");
    assert_eq!(loaded.state, JobState::Running);
    assert_eq!(loaded.run_lease, run_lease);

    let callback_id = store
        .register_callback(&pool, job_id, run_lease, Duration::from_secs(300))
        .await
        .expect("register callback on aged job");
    let mut tx = pool.begin().await.unwrap();
    let by_callback = store
        .callback_job_in_tx(&mut tx, callback_id, Some(run_lease), false)
        .await
        .expect("callback lookup")
        .expect("callback lookup finds the aged job");
    tx.rollback().await.unwrap();
    assert_eq!(by_callback.id, job_id);
    assert_eq!(by_callback.run_lease, run_lease);
}

#[tokio::test]
async fn test_aged_receipt_claim_is_visible_to_job_and_callback_reads() {
    aged_claim_is_visible_to_job_and_callback_reads(true).await;
}

#[tokio::test]
async fn test_aged_materialized_lease_is_visible_to_job_and_callback_reads() {
    aged_claim_is_visible_to_job_and_callback_reads(false).await;
}

/// The admin reads join a materialized lease to its ready row. A lease records
/// the aged effective priority, so joining on priority hid a job that aged
/// before its claim from the job list, the kinds page and unique-key cancel.
#[tokio::test]
async fn test_aged_materialized_lease_is_visible_to_admin_reads() {
    let (_db_guard, pool) = setup_pool(6).await;
    let queue = "qs_aged_lease_admin_reads";
    let schema = "awa_qs_aged_lease_admin_reads";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            lease_claim_receipts: false,
            ..unique_cancel_store_config(schema)
        },
    )
    .await;
    let job_id = enqueue_job(
        &pool,
        &store,
        &unique_cancel_job("aged"),
        InsertOpts {
            priority: 4,
            ..unique_cancel_opts(queue, None)
        },
    )
    .await;
    backdate_one_lane_ready_job_run_at(
        &pool,
        schema,
        job_id,
        Utc::now() - chrono::Duration::minutes(5),
    )
    .await;
    let claimed = store
        .claim_runtime_batch_with_aging_for_instance(
            &pool,
            queue,
            1,
            Duration::ZERO,
            Duration::from_secs(60),
            Uuid::new_v4(),
            4,
            Duration::from_secs(30),
            Duration::from_secs(1),
        )
        .await
        .expect("claim with aging");
    assert_eq!(claimed.len(), 1);
    assert!(
        claimed[0].job.priority < 4,
        "the claim must have aged the job for this test to mean anything"
    );

    let running = admin::list_jobs(
        &pool,
        &admin::ListJobsFilter {
            state: Some(JobState::Running),
            queue: Some(queue.to_string()),
            ..Default::default()
        },
    )
    .await
    .expect("list running jobs");
    assert_eq!(
        running.iter().map(|job| job.id).collect::<Vec<_>>(),
        vec![job_id],
        "the aged running job must be listed"
    );

    let overview = admin::job_kind_overviews(&pool)
        .await
        .expect("job kind overviews");
    let kind = overview
        .iter()
        .find(|row| row.kind == UniqueCancelJob::kind())
        .expect("the aged job's kind is listed");
    assert_eq!(kind.job_count, 1, "the aged running job must be counted");

    let cancelled = cancel_unique(&pool, Some(queue), "aged")
        .await
        .expect("cancel by unique key finds the aged running job");
    assert_eq!(cancelled.id, job_id);
}

/// A finalizing attempt must not hold up unrelated heartbeats, and an old
/// heartbeat snapshot must not recreate state after durable completion.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_heartbeat_skips_closers_and_never_revives_closed_claims() {
    let (_db_guard, pool) = setup_pool(10).await;
    let config = QueueStorageConfig {
        schema: "awa_qs_heartbeat_closure".to_string(),
        ..Default::default()
    };
    let store = create_store_with_config(&pool, config).await;
    let queue = "heartbeat_closure";
    for id in 0..2 {
        enqueue_job(
            &pool,
            &store,
            &CompleteJob { id },
            InsertOpts {
                queue: queue.to_string(),
                ..Default::default()
            },
        )
        .await;
    }
    let jobs = store
        .claim_runtime_batch(&pool, queue, 2, Duration::ZERO)
        .await
        .expect("claim two compact receipts");
    assert_eq!(jobs.len(), 2);
    let claims: Vec<_> = jobs
        .iter()
        .map(|job| {
            awa::model::queue_storage::ClaimHeartbeatRef::from_claim(
                job.job.id,
                job.job.run_lease,
                &job.claim,
            )
            .expect("compact claim identity")
        })
        .collect();
    let mut closer = pool.begin().await.expect("begin closer");
    sqlx::query(
        "SELECT pg_advisory_xact_lock(hashtextextended(
             format('awa.receipt.complete:%s:%s', $1::bigint, $2::bigint), 0))",
    )
    .bind(jobs[0].job.id)
    .bind(jobs[0].job.run_lease)
    .execute(closer.as_mut())
    .await
    .expect("hold one attempt's closer lock");
    let refreshed = tokio::time::timeout(
        ci_timing::scaled_timeout(Duration::from_secs(2)),
        store.heartbeat_claims_batch(&pool, &claims),
    )
    .await
    .expect("a closer cannot stall the heartbeat pass")
    .expect("heartbeat the unlocked claim");
    assert_eq!(refreshed, 1);
    closer.rollback().await.expect("release closer");

    let completed = store
        .complete_runtime_batch(&pool, &jobs)
        .await
        .expect("durable completion");
    assert_eq!(completed.len(), 2);
    assert_eq!(
        store
            .heartbeat_claims_batch(&pool, &claims)
            .await
            .expect("a cached heartbeat snapshot after completion"),
        0,
    );
    let remaining: i64 = sqlx::query_scalar(&format!(
        "SELECT count(*) FROM {}.attempt_state WHERE job_id = ANY($1)",
        store.schema()
    ))
    .bind(jobs.iter().map(|job| job.job.id).collect::<Vec<_>>())
    .fetch_one(&pool)
    .await
    .expect("read attempt state");
    assert_eq!(
        remaining, 0,
        "a late heartbeat must not revive a closed attempt"
    );
}

/// A progress snapshot captured before a handler returns must not wait behind
/// its finalizer and prevent unrelated attempts from heartbeating.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_pending_progress_skips_a_closer_and_can_retry() {
    progress_snapshot_skips_closer(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_legacy_pending_progress_skips_a_closer_and_can_retry() {
    progress_snapshot_skips_closer(false).await;
}

async fn progress_snapshot_skips_closer(receipts: bool) {
    let (_db_guard, pool) = setup_pool(10).await;
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: if receipts {
                "awa_qs_pending_progress_closer".to_string()
            } else {
                "awa_qs_pending_progress_closer_legacy".to_string()
            },
            lease_claim_receipts: receipts,
            ..Default::default()
        },
    )
    .await;
    let queue = "pending_progress_closer";
    for id in 0..2 {
        enqueue_job(
            &pool,
            &store,
            &CompleteJob { id },
            InsertOpts {
                queue: queue.to_string(),
                ..Default::default()
            },
        )
        .await;
    }
    let jobs = store
        .claim_runtime_batch(&pool, queue, 2, Duration::ZERO)
        .await
        .expect("claim compact receipts");
    assert_eq!(jobs.len(), 2);
    let pending: Vec<_> = jobs
        .iter()
        .map(|job| {
            (
                job.job.id,
                job.job.run_lease,
                serde_json::json!({"step": 2}),
            )
        })
        .collect();
    let mut closer = pool.begin().await.expect("begin closer");
    if receipts {
        sqlx::query(
            "SELECT pg_advisory_xact_lock(hashtextextended(
             format('awa.receipt.complete:%s:%s', $1::bigint, $2::bigint), 0))",
        )
        .bind(jobs[0].job.id)
        .bind(jobs[0].job.run_lease)
        .execute(closer.as_mut())
        .await
        .expect("hold a closer lock after the progress snapshot");
    } else {
        sqlx::query(&format!(
            "SELECT 1 FROM {}.leases WHERE job_id = $1 AND run_lease = $2 FOR UPDATE",
            store.schema()
        ))
        .bind(jobs[0].job.id)
        .bind(jobs[0].job.run_lease)
        .execute(closer.as_mut())
        .await
        .expect("hold a legacy finalizer row lock");
    }
    let updated = tokio::time::timeout(
        ci_timing::scaled_timeout(Duration::from_secs(2)),
        store.heartbeat_progress_batch(&pool, &pending),
    )
    .await
    .expect("a stale progress snapshot cannot block the heartbeat pass")
    .expect("write the unlocked snapshot");
    assert_eq!(updated, 1);
    let pairs: Vec<_> = jobs
        .iter()
        .map(|job| (job.job.id, job.job.run_lease))
        .collect();
    assert_eq!(
        tokio::time::timeout(
            ci_timing::scaled_timeout(Duration::from_secs(2)),
            store.heartbeat_batch(&pool, &pairs),
        )
        .await
        .expect("heartbeat-only passes must also skip a closer")
        .expect("heartbeat unlocked claims"),
        1,
    );
    closer.rollback().await.expect("release closer");
    assert_eq!(
        store
            .heartbeat_progress_batch(&pool, &pending)
            .await
            .expect("retry the unacknowledged snapshots"),
        2,
    );
    let progress: Vec<serde_json::Value> = sqlx::query_scalar(&format!(
        "SELECT progress FROM {}.attempt_state WHERE job_id = ANY($1) ORDER BY job_id",
        store.schema()
    ))
    .bind(jobs.iter().map(|job| job.job.id).collect::<Vec<_>>())
    .fetch_all(&pool)
    .await
    .expect("read durable progress");
    assert_eq!(progress, vec![serde_json::json!({"step": 2}); 2]);
}

/// A lane move leaves immutable source rows behind. Wrap the ring so the
/// destination is in an earlier partition: point reads must use live evidence,
/// rather than depending on which equal-timestamp ready row the plan emits last.
async fn ready_point_read_wrap_fixture() -> (TestDbGuard, sqlx::PgPool, QueueStorage, i64) {
    let (guard, pool) = setup_pool(4).await;
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: "awa_qs_point_read_wrap".to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            claim_slot_count: 2,
            ..Default::default()
        },
    )
    .await;
    // A fresh empty ring can be positioned just before wrap without retaining
    // unrelated jobs. This is the state reached after three rotations/prunes.
    let schema = store.schema();
    sqlx::query(&format!(
        "UPDATE {schema}.queue_ring_state SET current_slot = 3, generation = 3 WHERE singleton"
    ))
    .execute(&pool)
    .await
    .expect("position empty ring before wrap");
    sqlx::query(&format!(
        "UPDATE {schema}.queue_ring_slots SET generation = 3 WHERE slot = 3"
    ))
    .execute(&pool)
    .await
    .expect("set current slot generation");
    let job_id = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 1 },
        InsertOpts {
            queue: "point_read_source".to_string(),
            priority: 4,
            ..Default::default()
        },
    )
    .await;
    assert!(matches!(
        store.rotate(&pool).await.expect("wrap to slot zero"),
        RotateOutcome::Rotated { slot: 0, .. }
    ));
    (guard, pool, store, job_id)
}

async fn assert_live_ready_row(
    pool: &sqlx::PgPool,
    store: &QueueStorage,
    job_id: i64,
    expected_queue: &str,
    expected_priority: i16,
) {
    let schema = store.schema();
    let live: Vec<(String, i16, i32)> = sqlx::query_as(&format!(
        "SELECT ready.queue, ready.priority, ready.ready_slot
         FROM {schema}.ready_entries AS ready
         WHERE ready.job_id = $1
           AND NOT EXISTS (
               SELECT 1 FROM {schema}.ready_tombstones AS tomb
               WHERE tomb.ready_slot = ready.ready_slot
                 AND tomb.ready_generation = ready.ready_generation
                 AND tomb.queue = ready.queue
                 AND tomb.priority = ready.priority
                 AND tomb.enqueue_shard = ready.enqueue_shard
                 AND tomb.lane_seq = ready.lane_seq
           )"
    ))
    .bind(job_id)
    .fetch_all(pool)
    .await
    .expect("read live ready evidence");
    assert_eq!(
        live,
        vec![(expected_queue.to_string(), expected_priority, 0)]
    );
}

#[tokio::test]
async fn test_point_read_uses_live_ready_priority_after_ring_wrap() {
    let (_guard, pool, store, job_id) = ready_point_read_wrap_fixture().await;
    assert!(store
        .set_priority(&pool, job_id, 1)
        .await
        .expect("set priority"));
    assert_live_ready_row(&pool, &store, job_id, "point_read_source", 1).await;
    let job = admin::get_job(&pool, job_id).await.expect("read moved job");
    assert_eq!(
        job.priority, 1,
        "point read must ignore the tombstoned source"
    );
}

#[tokio::test]
async fn test_point_read_uses_live_ready_queue_after_ring_wrap() {
    let (_guard, pool, store, job_id) = ready_point_read_wrap_fixture().await;
    assert!(store
        .move_queue(&pool, job_id, "point_read_destination", None)
        .await
        .expect("move queue"));
    assert_live_ready_row(&pool, &store, job_id, "point_read_destination", 4).await;
    let job = admin::get_job(&pool, job_id).await.expect("read moved job");
    assert_eq!(
        job.queue, "point_read_destination",
        "point read must ignore the tombstoned source"
    );
}

/// Aging moves a waiting job by tombstoning its ready row and re-inserting the
/// same attempt on the next lane. In a quiet queue the new lane hands out the
/// same `lane_seq`, so a lease joined to its ready row by attempt alone matched
/// both rows and the admin reads counted the running job twice.
async fn moved_ready_row_is_joined_once_by_attempt_reads(receipts: bool, row_local: bool) {
    let (_db_guard, pool) = setup_pool(6).await;
    let queue = "qs_moved_ready_lease_reads";
    let schema = if row_local {
        "awa_qs_moved_ready_row_claim_reads"
    } else if receipts {
        "awa_qs_moved_ready_compact_reads"
    } else {
        "awa_qs_moved_ready_lease_reads"
    };
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            lease_claim_receipts: receipts,
            ..unique_cancel_store_config(schema)
        },
    )
    .await;
    let job_id = enqueue_job(
        &pool,
        &store,
        &unique_cancel_job("moved"),
        InsertOpts {
            priority: 2,
            ..unique_cancel_opts(queue, None)
        },
    )
    .await;
    backdate_one_lane_ready_job_run_at(
        &pool,
        schema,
        job_id,
        Utc::now() - chrono::Duration::minutes(5),
    )
    .await;
    let aged = store
        .age_waiting_priorities(&pool, Duration::from_secs(60), 10)
        .await
        .expect("age waiting priorities");
    assert_eq!(aged, vec![job_id]);

    let same_position: i64 = sqlx::query_scalar(&format!(
        "SELECT count(DISTINCT priority)::bigint
         FROM {schema}.ready_entries
         WHERE job_id = $1
         GROUP BY ready_slot, ready_generation, enqueue_shard, lane_seq"
    ))
    .bind(job_id)
    .fetch_one(&pool)
    .await
    .expect("ready rows for the moved job");
    assert_eq!(
        same_position, 2,
        "the source and destination rows must share a position for this test to mean anything"
    );

    let claimed = store
        .claim_runtime_batch(
            &pool,
            queue,
            1,
            if receipts && !row_local {
                Duration::ZERO
            } else {
                Duration::from_secs(30)
            },
        )
        .await
        .expect("claim moved job");
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].job.id, job_id);
    assert_eq!(claimed[0].claim.lease_claim_receipt, receipts);
    assert_eq!(
        claimed[0].claim.claim_batch_id.is_some(),
        receipts && !row_local
    );
    let legacy_rows: i64 = sqlx::query_scalar(&format!(
        "SELECT count(*) FROM {schema}.lease_claims WHERE job_id = $1"
    ))
    .bind(job_id)
    .fetch_one(&pool)
    .await
    .expect("verify the claim representation");
    assert_eq!(legacy_rows, i64::from(row_local));

    // This is the production CTE used by current-job projections, not only
    // the point-read candidate list. Every attempt must hydrate exactly once.
    let projected: Vec<i64> = sqlx::query_scalar(&format!(
        "{} SELECT job_id FROM current_jobs WHERE queue = $1 AND state = 'running'",
        admin::queue_storage_current_jobs_cte(schema)
    ))
    .bind(queue)
    .fetch_all(&pool)
    .await
    .expect("project current running jobs");
    assert_eq!(projected, vec![job_id], "hydrate only the live ready row");

    let running = admin::list_jobs(
        &pool,
        &admin::ListJobsFilter {
            state: Some(JobState::Running),
            queue: Some(queue.to_string()),
            ..Default::default()
        },
    )
    .await
    .expect("list running jobs");
    assert_eq!(
        running.iter().map(|job| job.id).collect::<Vec<_>>(),
        vec![job_id],
        "the moved running job is listed once"
    );

    let overview = admin::job_kind_overviews(&pool)
        .await
        .expect("job kind overviews");
    let kind = overview
        .iter()
        .find(|row| row.kind == UniqueCancelJob::kind())
        .expect("the moved job's kind is listed");
    assert_eq!(kind.job_count, 1, "the moved running job is counted once");

    let loaded = store
        .load_job(&pool, job_id)
        .await
        .expect("load moved job")
        .expect("moved job exists");
    assert_eq!(loaded.state, JobState::Running);
    assert_eq!(loaded.priority, 1, "reads the live destination row");
    assert_eq!(
        loaded.metadata.get("_awa_original_priority"),
        Some(&serde_json::json!(2)),
        "payload comes from the aged destination, not its tombstoned source"
    );
}

#[tokio::test]
async fn test_moved_ready_row_is_joined_once_by_lease_reads() {
    moved_ready_row_is_joined_once_by_attempt_reads(false, false).await;
}

#[tokio::test]
async fn test_moved_ready_row_is_joined_once_by_compact_receipt_reads() {
    moved_ready_row_is_joined_once_by_attempt_reads(true, false).await;
}

#[tokio::test]
async fn test_moved_ready_row_is_joined_once_by_row_local_receipt_reads() {
    moved_ready_row_is_joined_once_by_attempt_reads(true, true).await;
}

async fn receipt_admin_ids(pool: &sqlx::PgPool, filter: admin::ListJobsFilter) -> Vec<i64> {
    admin::list_jobs(pool, &filter)
        .await
        .expect("list receipt-held jobs")
        .into_iter()
        .map(|job| job.id)
        .collect()
}

/// A per-slot receipt read touches only that slot's claim-ring partitions, so a
/// lock held on another slot's closure evidence, as claim-ring prune takes, does
/// not hold it up.
#[tokio::test]
async fn test_slot_scoped_receipt_reads_do_not_wait_on_other_slots_closures() {
    let (_db_guard, pool) = setup_pool(4).await;
    let schema = "awa_qs_slot_scoped_closures";
    let store = create_store_with_config(&pool, unique_cancel_store_config(schema)).await;
    let queue = "slot_scoped_closures";
    enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 1 },
        InsertOpts {
            queue: queue.into(),
            ..Default::default()
        },
    )
    .await;
    let claimed = store
        .claim_runtime_batch(&pool, queue, 1, Duration::ZERO)
        .await
        .expect("claim into a compact batch");
    assert_eq!(claimed.len(), 1);
    let other_slot = (claimed[0].claim.claim_slot + 1) % 2;

    let mut prune = pool.begin().await.expect("begin prune stand-in");
    sqlx::query(&format!(
        "LOCK TABLE {schema}.lease_claim_closures_{other_slot}, \
         {schema}.lease_claim_closure_batches_{other_slot} IN ACCESS EXCLUSIVE MODE"
    ))
    .execute(prune.as_mut())
    .await
    .expect("lock the other slot's closure evidence");
    let kinds = tokio::time::timeout(
        scaled_timeout(Duration::from_secs(5)),
        admin::job_kind_overviews(&pool),
    )
    .await
    .expect("the read does not wait on another slot's closure locks")
    .expect("read kind overviews");
    prune.rollback().await.expect("release the closure locks");
    let complete = kinds
        .iter()
        .find(|kind| kind.kind == CompleteJob::kind())
        .expect("the running job's kind");
    assert_eq!(complete.job_count, 1);
}

async fn receipt_admin_reads_preserve_scope_and_disposition(receipts: bool, row_local: bool) {
    let (_db_guard, pool) = setup_pool(6).await;
    let schema = match (receipts, row_local) {
        (false, _) => "awa_qs_admin_scope_leases",
        (true, false) => "awa_qs_admin_scope_compact",
        (true, true) => "awa_qs_admin_scope_row_claims",
    };
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            lease_claim_receipts: receipts,
            ..unique_cancel_store_config(schema)
        },
    )
    .await;
    let queue = "receipt_admin_scope";
    let other_queue = "receipt_admin_other";
    let first = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 1 },
        InsertOpts {
            queue: queue.into(),
            tags: vec!["selected".into()],
            ..Default::default()
        },
    )
    .await;
    let second = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 2 },
        InsertOpts {
            queue: queue.into(),
            tags: vec!["selected".into()],
            ..Default::default()
        },
    )
    .await;
    let other_kind = enqueue_job(
        &pool,
        &store,
        &DlqJob { id: 3 },
        InsertOpts {
            queue: queue.into(),
            tags: vec!["selected".into()],
            ..Default::default()
        },
    )
    .await;
    let other = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 4 },
        InsertOpts {
            queue: other_queue.into(),
            tags: vec!["selected".into()],
            ..Default::default()
        },
    )
    .await;
    let deadline = if receipts && !row_local {
        Duration::ZERO
    } else {
        Duration::from_secs(30)
    };
    let mut claims = store
        .claim_runtime_batch(&pool, queue, 3, deadline)
        .await
        .unwrap();
    if receipts {
        assert!(matches!(
            store
                .rotate_claims(&pool)
                .await
                .expect("rotate between queues"),
            RotateOutcome::Rotated { slot: 1, .. }
        ));
    }
    claims.extend(
        store
            .claim_runtime_batch(&pool, other_queue, 1, deadline)
            .await
            .unwrap(),
    );
    assert_eq!(claims.len(), 4);
    assert!(claims
        .iter()
        .all(|claim| claim.claim.lease_claim_receipt == receipts));
    assert!(claims
        .iter()
        .all(|claim| claim.claim.claim_batch_id.is_some() == (receipts && !row_local)));
    let row_claims: i64 =
        sqlx::query_scalar(&format!("SELECT count(*) FROM {schema}.lease_claims"))
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(row_claims, if row_local { 4 } else { 0 });

    let scoped = admin::ListJobsFilter {
        state: Some(JobState::Running),
        kind: Some(CompleteJob::kind().into()),
        queue: Some(queue.into()),
        tag: Some("selected".into()),
        limit: Some(1),
        ..Default::default()
    };
    assert_eq!(receipt_admin_ids(&pool, scoped.clone()).await, vec![second]);
    assert_eq!(
        receipt_admin_ids(
            &pool,
            admin::ListJobsFilter {
                before_id: Some(second),
                ..scoped.clone()
            }
        )
        .await,
        vec![first]
    );
    assert!(receipt_admin_ids(
        &pool,
        admin::ListJobsFilter {
            before_id: Some(first),
            ..scoped.clone()
        }
    )
    .await
    .is_empty());
    assert!(receipt_admin_ids(
        &pool,
        admin::ListJobsFilter {
            tag: Some("absent".into()),
            ..scoped.clone()
        }
    )
    .await
    .is_empty());
    assert!(receipt_admin_ids(
        &pool,
        admin::ListJobsFilter {
            state: Some(JobState::WaitingExternal),
            ..scoped.clone()
        }
    )
    .await
    .is_empty());
    assert_eq!(
        receipt_admin_ids(
            &pool,
            admin::ListJobsFilter {
                state: None,
                limit: Some(10),
                ..scoped.clone()
            }
        )
        .await,
        vec![second, first]
    );

    let projected: Vec<i64> = sqlx::query_scalar(&format!(
        "{} SELECT job_id FROM current_jobs WHERE state='running' ORDER BY job_id DESC",
        admin::queue_storage_current_jobs_cte(schema)
    ))
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(projected, vec![other, other_kind, second, first]);
    let kinds = admin::job_kind_overviews(&pool).await.unwrap();
    let complete = kinds
        .iter()
        .find(|kind| kind.kind == CompleteJob::kind())
        .unwrap();
    assert_eq!((complete.job_count, complete.queue_count), (3, 2));
    let alternate = kinds
        .iter()
        .find(|kind| kind.kind == DlqJob::kind())
        .unwrap();
    assert_eq!((alternate.job_count, alternate.queue_count), (1, 1));

    // Materialization keeps the same attempt running. The receipt leg must
    // yield to the lease leg rather than report both representations.
    let first_claim = claims.iter().find(|claim| claim.job.id == first).unwrap();
    store
        .register_callback(
            &pool,
            first,
            first_claim.job.run_lease,
            Duration::from_secs(60),
        )
        .await
        .expect("materialize one running attempt");
    assert_eq!(
        receipt_admin_ids(
            &pool,
            admin::ListJobsFilter {
                limit: Some(10),
                ..scoped.clone()
            }
        )
        .await,
        vec![second, first]
    );
    let running: i64 = sqlx::query_scalar(&format!(
        "{} SELECT count(*) FROM current_jobs WHERE state='running'",
        admin::queue_storage_current_jobs_cte(schema)
    ))
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(running, 4, "materialization does not duplicate the claim");

    let closed = claims
        .iter()
        .find(|claim| claim.job.id == second)
        .unwrap()
        .clone();
    assert_eq!(
        store
            .complete_runtime_batch(&pool, &[closed])
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        receipt_admin_ids(
            &pool,
            admin::ListJobsFilter {
                limit: Some(10),
                ..scoped
            }
        )
        .await,
        vec![first],
        "closed receipts leave running enumeration"
    );
    let running: i64 = sqlx::query_scalar(&format!(
        "{} SELECT count(*) FROM current_jobs WHERE state='running'",
        admin::queue_storage_current_jobs_cte(schema)
    ))
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(running, 3);
    let kinds = admin::job_kind_overviews(&pool).await.unwrap();
    let complete = kinds
        .iter()
        .find(|kind| kind.kind == CompleteJob::kind())
        .unwrap();
    assert_eq!(
        (complete.job_count, complete.queue_count),
        (3, 2),
        "the completed job is counted once, not as both running and terminal"
    );
}

#[tokio::test]
async fn test_receipt_admin_scope_compact() {
    receipt_admin_reads_preserve_scope_and_disposition(true, false).await;
}

#[tokio::test]
async fn test_receipt_admin_scope_row_local() {
    receipt_admin_reads_preserve_scope_and_disposition(true, true).await;
}

#[tokio::test]
async fn test_receipt_admin_scope_materialized_control() {
    receipt_admin_reads_preserve_scope_and_disposition(false, false).await;
}

#[tokio::test]
async fn test_schema_only_admin_reads_claims_in_installed_slot() {
    let (_db_guard, pool) = setup_pool(6).await;
    let schema = "awa_qs_admin_wide_claims";
    let queue = "admin_wide_claims";
    let default_claim_slots = QueueStorageConfig::default().claim_slot_count;
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            claim_slot_count: default_claim_slots + 2,
            ..unique_cancel_store_config(schema)
        },
    )
    .await;
    for _ in 0..default_claim_slots {
        assert!(matches!(
            store.rotate_claims(&pool).await.unwrap(),
            RotateOutcome::Rotated { .. }
        ));
    }
    let job_id = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 1 },
        InsertOpts {
            queue: queue.into(),
            ..Default::default()
        },
    )
    .await;
    let claims = store
        .claim_runtime_batch(&pool, queue, 1, Duration::ZERO)
        .await
        .unwrap();
    assert_eq!(claims.len(), 1);
    assert_eq!(claims[0].claim.claim_slot, default_claim_slots as i32);

    let running = admin::list_jobs(
        &pool,
        &admin::ListJobsFilter {
            state: Some(JobState::Running),
            queue: Some(queue.into()),
            ..Default::default()
        },
    )
    .await
    .expect("list running jobs through a schema-only store");
    assert_eq!(
        running.iter().map(|job| job.id).collect::<Vec<_>>(),
        vec![job_id]
    );
    let kinds = admin::job_kind_overviews(&pool)
        .await
        .expect("count kinds through a schema-only store");
    let complete = kinds
        .iter()
        .find(|kind| kind.kind == CompleteJob::kind())
        .unwrap();
    assert_eq!((complete.job_count, complete.queue_count), (1, 1));
}

async fn claim_aged_rescue_body_job(
    schema: &str,
    receipts: bool,
    deadline: Duration,
    max_attempts: i16,
) -> (
    TestDbGuard,
    sqlx::PgPool,
    QueueStorage,
    awa::model::ClaimedRuntimeJob,
) {
    let (guard, pool) = setup_pool(6).await;
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: schema.into(),
            lease_claim_receipts: receipts,
            queue_stripe_count: 1,
            ..Default::default()
        },
    )
    .await;
    let queue = "qs_aged_rescue_body";
    let job_id = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 9027 },
        InsertOpts {
            queue: queue.into(),
            priority: 4,
            max_attempts,
            metadata: serde_json::json!({"retained": "aged-rescue-body"}),
            ..Default::default()
        },
    )
    .await;
    // Control elapsed queue age without waiting five minutes; all claim,
    // rescue, terminal and retry transitions below use their real APIs.
    backdate_one_lane_ready_job_run_at(
        &pool,
        schema,
        job_id,
        Utc::now() - chrono::Duration::minutes(5),
    )
    .await;
    let mut claimed = store
        .claim_runtime_batch_with_aging(&pool, queue, 1, deadline, Duration::from_secs(60))
        .await
        .expect("claim aged job");
    assert_eq!(claimed.len(), 1);
    let original = claimed.remove(0);
    assert_eq!(original.job.id, job_id);
    assert_eq!(original.claim.priority, 4, "physical ready lane");
    assert_eq!(original.job.priority, 1, "aged effective priority");
    (guard, pool, store, original)
}

#[derive(Clone, Copy)]
enum AgedFailedConsumer {
    Retry,
    Carry,
    View,
}

async fn aged_rescued_failure_keeps_body(
    schema: &str,
    receipts: bool,
    deadline: Duration,
    consumer: AgedFailedConsumer,
) {
    let (_guard, pool, store, original) =
        claim_aged_rescue_body_job(schema, receipts, deadline, 1).await;
    let job_id = original.job.id;
    // Zero staleness makes this committed attempt eligible without sleeps
    // or rewriting receipt timestamps. No worker is running in this test.
    let rescued = store
        .rescue_stale_heartbeats(&pool, Duration::ZERO)
        .await
        .expect("rescue exhausted aged attempt");
    assert_eq!(rescued.len(), 1);
    assert_eq!(rescued[0].state, JobState::Failed);
    assert_eq!(rescued[0].args, original.job.args);
    assert_eq!(rescued[0].max_attempts, 1);
    let raw_body = done_body_columns(&pool, &store, job_id).await;
    assert!(
        raw_body.0.is_none() && raw_body.1.is_none(),
        "ready-backed failure stays narrow"
    );

    if matches!(consumer, AgedFailedConsumer::Carry) {
        assert!(matches!(
            store.rotate(&pool).await.expect("rotate"),
            RotateOutcome::Rotated { slot: 1, .. }
        ));
        match prune_retrying_blocked(&store, &pool, Duration::from_secs(3600), 0).await {
            PruneOutcome::Pruned {
                slot: 0,
                carried_failed_rows: 1,
            } => {}
            other => panic!("unexpected carry prune outcome: {other:?}"),
        }
        let carried = done_body_columns(&pool, &store, job_id).await;
        assert_eq!(
            carried.0,
            Some(original.job.args.clone()),
            "carry must hydrate before truncating ready backing"
        );
        assert_eq!(carried.1, Some(original.job.max_attempts));
        assert_eq!(carried.3, Some(original.job.created_at));
        let ready_count: i64 = sqlx::query_scalar(&format!(
            "SELECT count(*) FROM {schema}.ready_entries WHERE job_id = $1"
        ))
        .bind(job_id)
        .fetch_one(&pool)
        .await
        .expect("count pruned ready body");
        assert_eq!(
            ready_count, 0,
            "carried body must survive without ready backing"
        );
    }

    // This is the installed SQL view, independent of the Rust hydration helper.
    let view = terminal_view_body_columns(&pool, &store, job_id).await;
    if matches!(consumer, AgedFailedConsumer::View) {
        assert_eq!(
            view.0, original.job.args,
            "terminal_jobs must hydrate the aged failure"
        );
        assert_eq!(view.1, original.job.max_attempts);
    }
    let retained = store
        .load_job(&pool, job_id)
        .await
        .expect("load retained failure")
        .expect("retained failure");
    let retry = store
        .retry_job(&pool, job_id)
        .await
        .expect("retry aged failure")
        .expect("failed job retries");
    assert_eq!(
        retry.args, original.job.args,
        "manual retry must retain original arguments"
    );
    assert_eq!(
        retry.max_attempts, original.job.max_attempts,
        "manual retry must not default to25"
    );
    assert_eq!(retry.created_at, original.job.created_at);
    assert_eq!(retry.metadata["retained"], "aged-rescue-body");
    assert_eq!(retry.state, JobState::Available);
    assert_eq!(retry.attempt, 0);
    assert_eq!(view.0, original.job.args);
    assert_eq!(view.1, original.job.max_attempts);
    assert_eq!(view.3, original.job.created_at);
    assert_eq!(retained.args, original.job.args);
    assert_eq!(retained.max_attempts, original.job.max_attempts);
    let rerun = store
        .claim_runtime_batch(&pool, &original.job.queue, 1, Duration::from_secs(300))
        .await
        .expect("claim manual retry");
    assert_eq!(rerun.len(), 1);
    assert_eq!(rerun[0].job.args, original.job.args);
    assert_eq!(rerun[0].job.max_attempts, original.job.max_attempts);
    assert_eq!(rerun[0].job.run_lease, original.job.run_lease + 1);
}

#[tokio::test]
async fn test_aged_rescued_failure_compact_retry_preserves_body() {
    aged_rescued_failure_keeps_body(
        "awa_qs_aged_rescue_compact",
        true,
        Duration::ZERO,
        AgedFailedConsumer::Retry,
    )
    .await;
}

#[tokio::test]
async fn test_aged_rescued_failure_deadline_retry_preserves_body() {
    aged_rescued_failure_keeps_body(
        "awa_qs_aged_rescue_deadline",
        true,
        Duration::from_secs(300),
        AgedFailedConsumer::Retry,
    )
    .await;
}

#[tokio::test]
async fn test_aged_rescued_failure_legacy_retry_preserves_body() {
    aged_rescued_failure_keeps_body(
        "awa_qs_aged_rescue_legacy",
        false,
        Duration::from_secs(300),
        AgedFailedConsumer::Retry,
    )
    .await;
}

#[tokio::test]
async fn test_aged_rescued_failure_carry_preserves_body() {
    aged_rescued_failure_keeps_body(
        "awa_qs_aged_rescue_carry",
        true,
        Duration::ZERO,
        AgedFailedConsumer::Carry,
    )
    .await;
}

#[tokio::test]
async fn test_aged_rescued_failure_terminal_view_preserves_body() {
    aged_rescued_failure_keeps_body(
        "awa_qs_aged_rescue_view",
        true,
        Duration::ZERO,
        AgedFailedConsumer::View,
    )
    .await;
}

#[tokio::test]
async fn test_aged_rescued_failure_expired_deadline_retry_preserves_body() {
    let (_guard, pool, store, original) = claim_aged_rescue_body_job(
        "awa_qs_aged_rescue_expired_deadline",
        true,
        Duration::from_micros(1),
        1,
    )
    .await;
    // The real positive deadline has expired by the time its claim commits.
    // This exercises deadline rescue itself, separately from heartbeat rescue.
    let rescued = store
        .rescue_expired_deadlines(&pool)
        .await
        .expect("rescue expired aged attempt");
    assert_eq!(rescued.len(), 1);
    assert_eq!(rescued[0].id, original.job.id);
    assert_eq!(rescued[0].state, JobState::Failed);
    let view = terminal_view_body_columns(&pool, &store, original.job.id).await;
    let retry = store
        .retry_job(&pool, original.job.id)
        .await
        .expect("retry expired aged failure")
        .expect("failed job retries");
    assert_eq!(retry.args, original.job.args);
    assert_eq!(retry.max_attempts, original.job.max_attempts);
    assert_eq!(retry.created_at, original.job.created_at);
    assert_eq!(view.0, original.job.args);
    assert_eq!(view.1, original.job.max_attempts);
}

async fn aged_rescue_keeps_effective_policy_priority(dlq: bool) {
    let schema = if dlq {
        "awa_qs_aged_rescue_dlq"
    } else {
        "awa_qs_aged_rescue_retryable"
    };
    let max_attempts = if dlq { 1 } else { 3 };
    let (_guard, pool, store, original) =
        claim_aged_rescue_body_job(schema, true, Duration::ZERO, max_attempts).await;
    let rescued = store
        .rescue_stale_heartbeats_with_dlq(&pool, Duration::ZERO, &|_| dlq)
        .await
        .expect("rescue aged policy job");
    assert_eq!(rescued.len(), 1);
    assert_eq!(
        rescued[0].priority, 1,
        "deferred/DLQ policy keeps effective priority"
    );
    assert_eq!(rescued[0].args, original.job.args);
    assert_eq!(rescued[0].max_attempts, max_attempts);
    let table = if dlq { "dlq_entries" } else { "deferred_jobs" };
    let stored: (i16, serde_json::Value, i16) = sqlx::query_as(&format!(
        "SELECT priority, args, max_attempts FROM {schema}.{table} WHERE job_id = $1"
    ))
    .bind(original.job.id)
    .fetch_one(&pool)
    .await
    .expect("load self-contained policy row");
    assert_eq!(stored, (1, original.job.args, max_attempts));
}

#[tokio::test]
async fn test_aged_rescued_failure_dlq_keeps_effective_priority() {
    aged_rescue_keeps_effective_policy_priority(true).await;
}

#[tokio::test]
async fn test_aged_rescued_failure_retryable_keeps_effective_priority() {
    aged_rescue_keeps_effective_policy_priority(false).await;
}

async fn moved_rescued_failure_keeps_live_lane(
    initial_priority: i16,
    runtime_aging: Duration,
    consumer: AgedFailedConsumer,
) {
    let (_guard, pool) = setup_pool(4).await;
    let schema = "awa_qs_moved_rescue_identity";
    let queue = "qs_moved_rescue_identity";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: schema.into(),
            queue_stripe_count: 1,
            ..Default::default()
        },
    )
    .await;
    let job_id = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 9028 },
        InsertOpts {
            queue: queue.into(),
            priority: initial_priority,
            max_attempts: 1,
            ..Default::default()
        },
    )
    .await;
    backdate_one_lane_ready_job_run_at(
        &pool,
        schema,
        job_id,
        Utc::now() - chrono::Duration::minutes(5),
    )
    .await;
    assert_eq!(
        store
            .age_waiting_priorities(&pool, Duration::from_secs(60), 1)
            .await
            .expect("move queued job"),
        vec![job_id]
    );
    let claimed = store
        .claim_runtime_batch_with_aging(&pool, queue, 1, Duration::ZERO, runtime_aging)
        .await
        .expect("claim moved job");
    assert_eq!(claimed.len(), 1);
    let physical_priority = initial_priority - 1;
    assert_eq!(claimed[0].claim.priority, physical_priority);
    assert_eq!(claimed[0].job.priority, 1);
    // A physical reorder of the disposable fixture preserves all logical
    // tuples while exposing both legal fetch orders of the retained body.
    sqlx::raw_sql(&format!(
        "CLUSTER {schema}.ready_entries_0 USING idx_{schema}_ready_0_lane_shard"
    ))
    .execute(&pool)
    .await
    .expect("order retained fixture rows by physical lane");
    let physical_order: Vec<i16> = sqlx::query_scalar(&format!(
        "SELECT priority FROM {schema}.ready_entries_0 WHERE job_id = $1 ORDER BY ctid"
    ))
    .bind(job_id)
    .fetch_all(&pool)
    .await
    .expect("verify fixture row order");
    assert_eq!(physical_order, vec![physical_priority, initial_priority]);
    let rescued = store
        .rescue_stale_heartbeats(&pool, Duration::ZERO)
        .await
        .expect("rescue moved job");
    assert_eq!(rescued.len(), 1);
    if matches!(consumer, AgedFailedConsumer::Carry) {
        // Queued aging leaves its tombstoned source lane's cursor behind.
        // A real empty claim consumes it before that queue slot can prune.
        let remaining = store
            .claim_runtime_batch(&pool, queue, 10, Duration::ZERO)
            .await
            .expect("advance tombstoned source lane");
        assert!(
            remaining.is_empty(),
            "closed moved attempt must not run again"
        );
        assert!(matches!(
            store.rotate(&pool).await.expect("rotate"),
            RotateOutcome::Rotated { slot: 1, .. }
        ));
        match prune_retrying_blocked(&store, &pool, Duration::from_secs(3600), 0).await {
            PruneOutcome::Pruned {
                slot: 0,
                carried_failed_rows: 1,
            } => {}
            other => panic!("unexpected moved-failure prune outcome: {other:?}"),
        }
        let body = done_body_columns(&pool, &store, job_id).await;
        assert_eq!(body.0, Some(claimed[0].job.args.clone()));
        assert_eq!(body.1, Some(1));
    }
    let terminal: (i16, serde_json::Value, i16) = sqlx::query_as(&format!(
        "SELECT priority,args,max_attempts FROM {schema}.terminal_jobs WHERE job_id=$1"
    ))
    .bind(job_id)
    .fetch_one(&pool)
    .await
    .expect("read moved terminal view");
    if matches!(consumer, AgedFailedConsumer::View) {
        assert_eq!(
            terminal.0, physical_priority,
            "terminal view must retain the live lane"
        );
        assert_eq!(terminal.1, claimed[0].job.args);
        assert_eq!(terminal.2, 1);
    }
    let retried = store
        .retry_job(&pool, job_id)
        .await
        .expect("retry moved failure")
        .expect("failed job retries");
    assert_eq!(
        retried.priority, claimed[0].claim.priority,
        "retry must not select the tombstoned source lane"
    );
    assert_eq!(retried.args, claimed[0].job.args);
    assert_eq!(retried.max_attempts, 1);
    assert_eq!(terminal.0, physical_priority);
    assert_eq!(terminal.1, claimed[0].job.args);
    assert_eq!(
        retried.metadata.get("_awa_original_priority"),
        Some(&serde_json::json!(initial_priority))
    );
}

#[tokio::test]
async fn test_moved_rescued_failure_retry_keeps_live_lane() {
    moved_rescued_failure_keeps_live_lane(2, Duration::ZERO, AgedFailedConsumer::Retry).await;
}

#[tokio::test]
async fn test_moved_rescued_failure_aged_retry_keeps_live_lane() {
    moved_rescued_failure_keeps_live_lane(4, Duration::from_secs(60), AgedFailedConsumer::Retry)
        .await;
}

#[tokio::test]
async fn test_moved_rescued_failure_aged_carry_keeps_live_lane() {
    moved_rescued_failure_keeps_live_lane(4, Duration::from_secs(60), AgedFailedConsumer::Carry)
        .await;
}

#[tokio::test]
async fn test_moved_rescued_failure_aged_view_keeps_live_lane() {
    moved_rescued_failure_keeps_live_lane(4, Duration::from_secs(60), AgedFailedConsumer::View)
        .await;
}

async fn terminal_counts_by_priority(
    pool: &sqlx::PgPool,
    schema: &str,
    queue: &str,
) -> Vec<(i16, i64)> {
    sqlx::query_as(&format!(
        r#"
        SELECT priority, sum(n)::bigint
        FROM (
            SELECT priority, live_terminal_count AS n
            FROM {schema}.queue_terminal_live_counts WHERE queue = $1
            UNION ALL
            SELECT priority, terminal_delta AS n
            FROM {schema}.queue_terminal_count_deltas WHERE queue = $1
        ) AS counters
        GROUP BY priority HAVING sum(n) <> 0 ORDER BY priority
        "#
    ))
    .bind(queue)
    .fetch_all(pool)
    .await
    .expect("read per-priority terminal accounting")
}

#[derive(Clone, Copy, Debug)]
enum LegacyFailedConsumer {
    Retry,
    Carry,
    SingleDlq,
    BulkDlq,
    Discard,
}

async fn legacy_aged_failure_recovers_body(moved: bool, consumer: LegacyFailedConsumer) {
    let (_guard, pool) = setup_pool(4).await;
    let schema = "awa_qs_legacy_aged_body";
    let queue = "qs_legacy_aged_body";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: schema.into(),
            queue_stripe_count: 1,
            ..Default::default()
        },
    )
    .await;
    let job_id = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 9029 },
        InsertOpts {
            queue: queue.into(),
            priority: 4,
            max_attempts: 1,
            metadata: serde_json::json!({"retained": "legacy-aged-body", "ready_only": true, "shared": "ready"}),
            ..Default::default()
        },
    )
    .await;
    backdate_one_lane_ready_job_run_at(
        &pool,
        schema,
        job_id,
        Utc::now() - chrono::Duration::minutes(5),
    )
    .await;
    if moved {
        assert_eq!(
            store
                .age_waiting_priorities(&pool, Duration::from_secs(60), 1)
                .await
                .expect("move queued job"),
            vec![job_id]
        );
    }
    let claimed = store
        .claim_runtime_batch_with_aging(&pool, queue, 1, Duration::ZERO, Duration::from_secs(60))
        .await
        .expect("claim aged legacy-shape fixture");
    assert_eq!(claimed.len(), 1);
    let original = &claimed[0].job;
    let physical_priority = if moved { 3 } else { 4 };
    assert_eq!(claimed[0].claim.priority, physical_priority);
    assert_eq!(original.priority, 1);
    assert_eq!(
        store
            .rescue_stale_heartbeats(&pool, Duration::ZERO)
            .await
            .expect("rescue aged fixture")
            .len(),
        1
    );

    // Reproduce the persisted shape of an older writer: its narrow failed
    // row and positive terminal delta used the effective attempt priority.
    // The ready body and all real claim/closure evidence remain intact.
    assert_eq!(
        sqlx::query(&format!(
            "UPDATE {schema}.done_entries SET priority = $2 WHERE job_id = $1"
        ))
        .bind(job_id)
        .bind(original.priority)
        .execute(&pool)
        .await
        .expect("seed old terminal priority")
        .rows_affected(),
        1
    );
    assert_eq!(
        sqlx::query(&format!(
            "UPDATE {schema}.queue_terminal_count_deltas SET priority = $2 WHERE queue = $1"
        ))
        .bind(queue)
        .bind(original.priority)
        .execute(&pool)
        .await
        .expect("seed matching old terminal delta")
        .rows_affected(),
        1
    );
    // An old moved-body lookup could retain the source payload, losing
    // live-lane provenance. Keep terminal errors/custom overrides authoritative.
    let terminal_payload: serde_json::Value = sqlx::query_scalar(&format!(
        r#"UPDATE {schema}.done_entries
        SET payload = jsonb_set(
            COALESCE(payload, '{{}}'::jsonb), '{{metadata}}',
            (COALESCE(payload -> 'metadata', '{{}}'::jsonb) - '_awa_original_priority' - 'ready_only')
                || '{{"terminal_only":true,"shared":"terminal"}}'::jsonb
        ) || '{{"tags":["terminal-tag"],"progress":{{"terminal":true}}}}'::jsonb
        WHERE job_id = $1 RETURNING payload"#
    ))
    .bind(job_id)
    .fetch_one(&pool)
    .await
    .expect("seed old terminal payload without live provenance");
    assert!(terminal_payload["metadata"]
        .get("_awa_original_priority")
        .is_none());
    assert!(!terminal_payload["errors"].as_array().unwrap().is_empty());
    let body = done_body_columns(&pool, &store, job_id).await;
    assert!(
        body.0.is_none() && body.1.is_none(),
        "old row requires its ready body"
    );
    assert_eq!(
        terminal_counts_by_priority(&pool, schema, queue).await,
        vec![(1, 1)]
    );
    assert_eq!(store.queue_counts(&pool, queue).await.unwrap().terminal, 1);

    if matches!(consumer, LegacyFailedConsumer::Carry) {
        let remaining = store
            .claim_runtime_batch(&pool, queue, 10, Duration::ZERO)
            .await
            .expect("advance any tombstoned source cursor");
        assert!(remaining.is_empty());
        assert!(matches!(
            store.rotate(&pool).await.expect("rotate"),
            RotateOutcome::Rotated { slot: 1, .. }
        ));
        match prune_retrying_blocked(&store, &pool, Duration::from_secs(3600), 0).await {
            PruneOutcome::Pruned {
                slot: 0,
                carried_failed_rows: 1,
            } => {}
            other => panic!("unexpected legacy carry outcome: {other:?}"),
        }
        let body = done_body_columns(&pool, &store, job_id).await;
        assert_eq!(body.0, Some(original.args.clone()));
        assert_eq!(body.1, Some(original.max_attempts));
        let ready_count: i64 = sqlx::query_scalar(&format!(
            "SELECT count(*) FROM {schema}.ready_entries WHERE job_id = $1"
        ))
        .bind(job_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(
            ready_count, 0,
            "carry must preserve the body before its backing is pruned"
        );
        assert_eq!(
            terminal_counts_by_priority(&pool, schema, queue).await,
            vec![(physical_priority, 1)],
            "carried delta must match its replacement lane"
        );
        assert_eq!(store.queue_counts(&pool, queue).await.unwrap().terminal, 1);
    }
    let retry = match consumer {
        LegacyFailedConsumer::Retry | LegacyFailedConsumer::Carry => store
            .retry_job(&pool, job_id)
            .await
            .expect("retry legacy failure")
            .expect("legacy failed row retries"),
        LegacyFailedConsumer::SingleDlq | LegacyFailedConsumer::BulkDlq => {
            if matches!(consumer, LegacyFailedConsumer::SingleDlq) {
                let moved = store
                    .move_failed_to_dlq(&pool, job_id, "manual-legacy-test")
                    .await
                    .expect("move old failed row to DLQ")
                    .expect("one row moves");
                assert_eq!(moved.id, job_id);
                assert_eq!(moved.args, original.args);
                assert_eq!(moved.max_attempts, original.max_attempts);
            } else {
                assert_eq!(
                    store
                        .bulk_move_failed_to_dlq(
                            &pool,
                            Some(CompleteJob::kind()),
                            Some(queue),
                            "manual-legacy-test",
                        )
                        .await
                        .expect("bulk move old failed row to DLQ"),
                    1,
                    "one terminal row must not multiply through moved ready bodies"
                );
            }
            let dlq_rows: Vec<(i16, serde_json::Value, i16, serde_json::Value)> =
                sqlx::query_as(&format!(
                    "SELECT priority,args,max_attempts,COALESCE(payload,'{{}}'::jsonb) FROM {schema}.dlq_entries WHERE job_id=$1"
                )).bind(job_id).fetch_all(&pool).await.expect("read actual stored DLQ row");
            assert_eq!(dlq_rows.len(), 1);
            assert_eq!(dlq_rows[0].0, physical_priority);
            assert_eq!(dlq_rows[0].1, original.args);
            assert_eq!(dlq_rows[0].2, original.max_attempts);
            assert_eq!(dlq_rows[0].3["metadata"]["_awa_original_priority"], 4);
            assert_eq!(dlq_rows[0].3["metadata"]["shared"], "terminal");
            assert_eq!(dlq_rows[0].3["errors"], terminal_payload["errors"]);
            assert_eq!(done_entries_count(&pool, schema, queue).await, 0);
            assert!(
                terminal_counts_by_priority(&pool, schema, queue)
                    .await
                    .is_empty(),
                "DLQ move must decrement the stored priority-1 terminal key"
            );
            assert_eq!(store.queue_counts(&pool, queue).await.unwrap().terminal, 0);
            store
                .retry_from_dlq(&pool, job_id, &awa::model::RetryFromDlqOpts::default())
                .await
                .expect("retry recovered DLQ row")
                .expect("DLQ row retries")
        }
        LegacyFailedConsumer::Discard => {
            assert_eq!(
                store
                    .discard_failed_by_kind(&pool, CompleteJob::kind())
                    .await
                    .expect("discard old failed row"),
                1,
                "one terminal row must not multiply through moved ready bodies"
            );
            assert_eq!(done_entries_count(&pool, schema, queue).await, 0);
            let dlq_count: i64 = sqlx::query_scalar(&format!(
                "SELECT count(*) FROM {schema}.dlq_entries WHERE job_id=$1"
            ))
            .bind(job_id)
            .fetch_one(&pool)
            .await
            .unwrap();
            assert_eq!(dlq_count, 0);
            assert!(
                terminal_counts_by_priority(&pool, schema, queue)
                    .await
                    .is_empty(),
                "discard must decrement exactly its stored terminal lane"
            );
            assert_eq!(store.queue_counts(&pool, queue).await.unwrap().terminal, 0);
            return;
        }
    };
    assert_eq!(retry.args, original.args);
    assert_eq!(retry.max_attempts, original.max_attempts);
    assert_eq!(retry.created_at, original.created_at);
    assert_eq!(
        retry.priority, physical_priority,
        "manual retry restarts aging from its live lane"
    );
    assert_eq!(retry.metadata["retained"], "legacy-aged-body");
    assert_eq!(
        retry.metadata["ready_only"], true,
        "recover ready metadata defaults"
    );
    assert_eq!(retry.metadata["shared"], "terminal", "stored metadata wins");
    assert_eq!(retry.metadata["terminal_only"], true);
    if moved {
        assert_eq!(retry.metadata["_awa_original_priority"], 4);
    }
    assert_eq!(retry.tags, vec!["terminal-tag"]);
    assert_eq!(
        serde_json::to_value(&retry.errors).unwrap(),
        terminal_payload["errors"]
    );
    let expected_progress = if matches!(
        consumer,
        LegacyFailedConsumer::SingleDlq | LegacyFailedConsumer::BulkDlq
    ) {
        None // Existing DLQ retry clears progress before making the job ready.
    } else {
        Some(serde_json::json!({"terminal": true}))
    };
    assert_eq!(retry.progress, expected_progress);
    assert_eq!(retry.attempt, 0);
    assert_eq!(retry.state, JobState::Available);
    assert!(
        terminal_counts_by_priority(&pool, schema, queue)
            .await
            .is_empty(),
        "remove the stored terminal lane, not the recovered retry lane"
    );
    assert_eq!(store.queue_counts(&pool, queue).await.unwrap().terminal, 0);
}

#[tokio::test]
async fn test_legacy_aged_failure_retry_recovers_body() {
    legacy_aged_failure_recovers_body(false, LegacyFailedConsumer::Retry).await;
}

#[tokio::test]
async fn test_legacy_aged_moved_failure_retry_recovers_live_body() {
    legacy_aged_failure_recovers_body(true, LegacyFailedConsumer::Retry).await;
}

#[tokio::test]
async fn test_legacy_aged_moved_failure_carry_recovers_body_and_counters() {
    legacy_aged_failure_recovers_body(true, LegacyFailedConsumer::Carry).await;
}

#[tokio::test]
async fn test_legacy_aged_moved_terminal_dlq_and_discard_consumers() {
    tokio::task::LocalSet::new()
        .run_until(async {
            let mut failures = Vec::new();
            for consumer in [
                LegacyFailedConsumer::SingleDlq,
                LegacyFailedConsumer::BulkDlq,
                LegacyFailedConsumer::Discard,
            ] {
                // Exercise every parameter even after another panics. These
                // database futures do not require Send on a local task.
                if let Err(error) =
                    tokio::task::spawn_local(legacy_aged_failure_recovers_body(true, consumer))
                        .await
                {
                    failures.push(format!("{consumer:?}: {error}"));
                }
            }
            assert!(
                failures.is_empty(),
                "terminal consumer failures: {failures:?}"
            );
        })
        .await;
}

#[tokio::test]
async fn test_legacy_narrow_available_cancel_retry_keeps_tombstoned_body() {
    let (_guard, pool) = setup_pool(4).await;
    let schema = "awa_qs_legacy_cancel_body";
    let queue = "qs_legacy_cancel_body";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: schema.into(),
            queue_stripe_count: 1,
            ..Default::default()
        },
    )
    .await;
    let job_id = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 9030 },
        InsertOpts {
            queue: queue.into(),
            priority: 3,
            max_attempts: 7,
            metadata: serde_json::json!({"retained": "legacy-cancel-body"}),
            ..Default::default()
        },
    )
    .await;
    let cancelled = store
        .cancel_job(&pool, job_id)
        .await
        .expect("cancel available job")
        .expect("available job cancels");
    assert_eq!(cancelled.state, JobState::Cancelled);
    let backing: (i64, i64, bool) = sqlx::query_as(&format!(
        r#"
        SELECT done.run_lease, ready.run_lease, EXISTS (
            SELECT 1 FROM {schema}.ready_tombstones tomb
            WHERE tomb.ready_slot = ready.ready_slot
              AND tomb.ready_generation = ready.ready_generation
              AND tomb.queue = ready.queue AND tomb.priority = ready.priority
              AND tomb.enqueue_shard = ready.enqueue_shard
              AND tomb.lane_seq = ready.lane_seq AND tomb.job_id = ready.job_id
        )
        FROM {schema}.done_entries done JOIN {schema}.ready_entries ready
        ON ready.job_id = done.job_id AND ready.priority = done.priority
        WHERE done.job_id = $1
    "#
    ))
    .bind(job_id)
    .fetch_one(&pool)
    .await
    .expect("inspect cancelled body identity");
    assert_eq!(
        backing.0, backing.1,
        "unclaimed cancellation keeps the same run lease"
    );
    assert!(backing.2, "cancellation tombstones its retained body");
    // Older narrow cancellations legitimately hydrate a same-lease body
    // even though cancellation has already tombstoned that exact lane.
    assert_eq!(sqlx::query(&format!(
        "UPDATE {schema}.done_entries SET args=NULL, max_attempts=NULL, run_at=NULL, created_at=NULL WHERE job_id=$1"
    )).bind(job_id).execute(&pool).await.unwrap().rows_affected(), 1);
    assert_eq!(
        terminal_counts_by_priority(&pool, schema, queue).await,
        vec![(3, 1)]
    );
    let retry = store
        .retry_job(&pool, job_id)
        .await
        .expect("retry narrow cancellation")
        .expect("cancelled job retries");
    assert_eq!(retry.args, cancelled.args);
    assert_eq!(retry.max_attempts, 7);
    assert_eq!(retry.priority, 3);
    assert_eq!(retry.created_at, cancelled.created_at);
    assert_eq!(retry.metadata["retained"], "legacy-cancel-body");
    assert!(terminal_counts_by_priority(&pool, schema, queue)
        .await
        .is_empty());
    assert_eq!(store.queue_counts(&pool, queue).await.unwrap().terminal, 0);
}

#[tokio::test]
async fn test_receipt_list_refills_pages_past_closed_and_other_kind_claims() {
    let (_guard, pool) = setup_pool(6).await;
    let queue = "receipt_candidate_refill";
    let store = create_store_with_config(
        &pool,
        unique_cancel_store_config("awa_qs_receipt_candidate_refill"),
    )
    .await;
    let mut targets = Vec::new();
    for id in 0..3 {
        targets.push(
            enqueue_job(
                &pool,
                &store,
                &CompleteJob { id },
                InsertOpts {
                    queue: queue.into(),
                    tags: vec!["selected".into()],
                    ..Default::default()
                },
            )
            .await,
        );
    }
    let targets_claimed = store
        .claim_runtime_batch(&pool, queue, 3, Duration::ZERO)
        .await
        .expect("claim older targets");
    assert_eq!(targets_claimed.len(), 3);
    let first_target = targets_claimed
        .iter()
        .find(|claim| claim.job.id == targets[0])
        .expect("first target was claimed");
    // The same job appears in both the lease and raw-receipt candidate sources.
    store
        .register_callback(
            &pool,
            targets[0],
            first_target.job.run_lease,
            Duration::from_secs(60),
        )
        .await
        .expect("materialize one target");

    let mut all_ids = targets.clone();
    for id in 10..22 {
        all_ids.push(
            enqueue_job(
                &pool,
                &store,
                &CompleteJob { id },
                InsertOpts {
                    queue: queue.into(),
                    ..Default::default()
                },
            )
            .await,
        );
    }
    let finished = store
        .claim_runtime_batch(&pool, queue, 12, Duration::ZERO)
        .await
        .expect("claim newer completed candidates");
    assert_eq!(finished.len(), 12);
    assert_eq!(
        store
            .complete_runtime_batch(&pool, &finished)
            .await
            .unwrap()
            .len(),
        12
    );
    for id in 30..42 {
        all_ids.push(
            enqueue_job(
                &pool,
                &store,
                &DlqJob { id },
                InsertOpts {
                    queue: queue.into(),
                    ..Default::default()
                },
            )
            .await,
        );
    }
    assert_eq!(
        store
            .claim_runtime_batch(&pool, queue, 12, Duration::ZERO)
            .await
            .unwrap()
            .len(),
        12
    );

    let filter = admin::ListJobsFilter {
        state: Some(JobState::Running),
        kind: Some(CompleteJob::kind().into()),
        queue: Some(queue.into()),
        limit: Some(2),
        ..Default::default()
    };
    targets.sort_unstable_by(|a, b| b.cmp(a));
    let first = receipt_admin_ids(&pool, filter.clone()).await;
    assert_eq!(first, targets[..2]);
    let second = receipt_admin_ids(
        &pool,
        admin::ListJobsFilter {
            before_id: first.last().copied(),
            ..filter.clone()
        },
    )
    .await;
    assert_eq!(second, targets[2..]);
    assert_eq!(
        receipt_admin_ids(
            &pool,
            admin::ListJobsFilter {
                tag: Some("selected".into()),
                limit: Some(100),
                ..filter
            },
        )
        .await,
        targets
    );
    all_ids.sort_unstable_by(|a, b| b.cmp(a));
    assert_eq!(
        receipt_admin_ids(
            &pool,
            admin::ListJobsFilter {
                queue: Some(queue.into()),
                limit: Some(100),
                ..Default::default()
            },
        )
        .await,
        all_ids,
        "closed receipts and materialized claims must not duplicate results"
    );

    let missing_ids: Vec<i64> = (1..=13).map(|offset| all_ids[0] + offset).collect();
    let claim_slot: i32 = sqlx::query_scalar(&format!(
        "SELECT current_slot FROM {}.claim_ring_state WHERE singleton",
        store.schema()
    ))
    .fetch_one(&pool)
    .await
    .expect("read current receipt slot");
    sqlx::query(&format!(
        "INSERT INTO {}.lease_claims (claim_slot, job_id, run_lease, ready_slot, \
         ready_generation, queue, priority, attempt, max_attempts, lane_seq) \
         SELECT $1, job_id, 1, 0, 0, $2, 2, 1, 25, job_id \
         FROM unnest($3::bigint[]) AS missing(job_id)",
        store.schema()
    ))
    .bind(claim_slot)
    .bind(queue)
    .bind(&missing_ids)
    .execute(&pool)
    .await
    .expect("seed newer receipts without any job body");
    for job_id in &missing_ids {
        assert!(
            store
                .load_job(&pool, *job_id)
                .await
                .expect("missing-body receipt must not suppress a hydration error")
                .is_none(),
            "synthetic receipt {job_id} unexpectedly has a job body"
        );
    }
    let expected_running: Vec<i64> = all_ids
        .iter()
        .copied()
        .filter(|job_id| !finished.iter().any(|claim| claim.job.id == *job_id))
        .collect();
    let no_kind = admin::ListJobsFilter {
        state: Some(JobState::Running),
        queue: Some(queue.into()),
        limit: Some(2),
        ..Default::default()
    };
    let first = receipt_admin_ids(&pool, no_kind.clone()).await;
    assert_eq!(first, expected_running[..2]);
    let second = receipt_admin_ids(
        &pool,
        admin::ListJobsFilter {
            before_id: first.last().copied(),
            ..no_kind
        },
    )
    .await;
    assert_eq!(second, expected_running[2..4]);
    assert!(first.iter().all(|id| !second.contains(id)));
    assert_eq!(
        receipt_admin_ids(
            &pool,
            admin::ListJobsFilter {
                state: Some(JobState::Running),
                kind: Some(CompleteJob::kind().into()),
                queue: Some(queue.into()),
                limit: Some(2),
                ..Default::default()
            },
        )
        .await,
        targets[..2]
    );
}

struct PointReadControl {
    _guard: TestDbGuard,
    pool: sqlx::PgPool,
    reads: sqlx::PgPool,
    store: Arc<QueueStorage>,
    original: JobRow,
    reader_pid: i32,
}

impl PointReadControl {
    async fn new(schema: &str) -> Self {
        let (guard, pool) = setup_pool(6).await;
        let store = Arc::new(
            create_store_with_config(
                &pool,
                QueueStorageConfig {
                    schema: schema.into(),
                    ..Default::default()
                },
            )
            .await,
        );
        let job_id = enqueue_job(
            &pool,
            &store,
            &CompleteJob { id: 9030 },
            InsertOpts {
                queue: "qs_point_read_control".into(),
                max_attempts: 1,
                ..Default::default()
            },
        )
        .await;
        let reads = PgPoolOptions::new()
            .max_connections(1)
            .connect_with(
                (*pool.connect_options())
                    .clone()
                    .application_name("awa_point_read_control"),
            )
            .await
            .expect("point reader pool");
        let original = store
            .load_job(&reads, job_id)
            .await
            .expect("warm cached point queries")
            .expect("available job");
        let reader_pid = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&reads)
            .await
            .expect("point reader identity");
        Self {
            _guard: guard,
            pool,
            reads,
            store,
            original,
            reader_pid,
        }
    }

    async fn block_deferred(&self) -> sqlx::Transaction<'static, sqlx::Postgres> {
        let mut locker = self.pool.begin().await.expect("point read blocker");
        sqlx::query(&format!(
            "LOCK TABLE {}.deferred_jobs IN ACCESS EXCLUSIVE MODE",
            self.store.schema()
        ))
        .execute(locker.as_mut())
        .await
        .expect("hold point reader between ready and deferred legs");
        locker
    }

    fn start_read(&self) -> tokio::task::JoinHandle<Result<Option<JobRow>, AwaError>> {
        let store = self.store.clone();
        let reads = self.reads.clone();
        let job_id = self.original.id;
        tokio::spawn(async move { store.load_job(&reads, job_id).await })
    }

    async fn wait_until_blocked(&self) {
        let deadline = Instant::now() + ci_timing::scaled_timeout(Duration::from_secs(5));
        loop {
            let waiting: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE pid=$1 AND NOT granted)",
            )
            .bind(self.reader_pid)
            .fetch_one(&self.pool)
            .await
            .expect("observe point read barrier");
            if waiting {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "point read did not reach barrier"
            );
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    async fn assert_pool_has_no_read_transaction(&self) {
        let settings: (String, bool) = sqlx::query_as(
            "SELECT current_setting('transaction_isolation'), current_setting('transaction_read_only')::boolean",
        )
        .fetch_one(&self.reads)
        .await
        .expect("reuse point reader after interruption");
        assert_eq!(settings, ("read committed".into(), false));
        sqlx::query("CREATE TEMP TABLE point_read_write_control (value int)")
            .execute(&self.reads)
            .await
            .expect("next caller can write outside the read-only transaction");
    }
}

#[tokio::test]
async fn test_point_read_releases_earlier_locks_but_keeps_its_snapshot() {
    let control = PointReadControl::new("awa_qs_point_snapshot").await;
    let mut locker = control.block_deferred().await;
    let reading = control.start_read();
    control.wait_until_blocked().await;
    let held: Vec<String> = sqlx::query_scalar(
        "SELECT relation.relname FROM pg_locks AS locks JOIN pg_class AS relation ON relation.oid=locks.relation JOIN pg_namespace AS namespace ON namespace.oid=relation.relnamespace WHERE locks.pid=$1 AND locks.granted AND namespace.nspname=$2 AND relation.relkind IN ('r','p') AND relation.relname LIKE 'ready_entries%' ORDER BY relation.relname",
    )
    .bind(control.reader_pid)
    .bind(control.store.schema())
    .fetch_all(&control.pool)
    .await
    .expect("inspect retained ready relation locks");
    assert_eq!(
        held,
        vec!["ready_entries_0"],
        "retain the located body without pinning every ready partition"
    );
    let schema = control.store.schema();
    sqlx::query(&format!(
        "INSERT INTO {schema}.deferred_jobs (job_id,kind,queue,args,state,priority,attempt,run_lease,max_attempts,run_at,created_at,payload) SELECT job_id,kind,queue,args,'scheduled'::awa.job_state,priority,attempt,run_lease+1,max_attempts,clock_timestamp()+interval '1 hour',created_at,payload FROM {schema}.ready_entries WHERE job_id=$1"
    ))
    .bind(control.original.id)
    .execute(locker.as_mut())
    .await
    .expect("move the row after the reader's first leg");
    sqlx::query(&format!(
        "DELETE FROM {schema}.ready_entries WHERE job_id=$1"
    ))
    .bind(control.original.id)
    .execute(locker.as_mut())
    .await
    .expect("remove old ready row in the same transaction");
    locker.commit().await.expect("commit concurrent move");
    let old = reading
        .await
        .expect("point read task")
        .expect("point read")
        .expect("snapshot retained the old row");
    assert_eq!(old.state, JobState::Available);
    assert_eq!(old.run_lease, control.original.run_lease);
    let new = control
        .store
        .load_job(&control.reads, control.original.id)
        .await
        .expect("reuse cached point statements")
        .expect("next snapshot sees the successor");
    assert_eq!(new.state, JobState::Scheduled);
    assert_eq!(new.run_lease, control.original.run_lease + 1);
    assert_eq!(new.args, control.original.args);
    assert_eq!(new.max_attempts, control.original.max_attempts);
    control.reads.close().await;
}

#[tokio::test]
async fn test_point_read_cancellation_rolls_back_its_outer_transaction() {
    let control = PointReadControl::new("awa_qs_point_cancel").await;
    let locker = control.block_deferred().await;
    let reading = control.start_read();
    control.wait_until_blocked().await;
    reading.abort();
    assert!(reading.await.expect_err("read was aborted").is_cancelled());
    locker.rollback().await.expect("release point read barrier");
    control.assert_pool_has_no_read_transaction().await;
    control.reads.close().await;
}

#[tokio::test]
async fn test_point_read_query_error_rolls_back_its_outer_transaction() {
    let control = PointReadControl::new("awa_qs_point_error").await;
    sqlx::query("SET lock_timeout='100ms'")
        .execute(&control.reads)
        .await
        .expect("bound blocked point read");
    let locker = control.block_deferred().await;
    let result = control
        .store
        .load_job(&control.reads, control.original.id)
        .await;
    assert!(
        matches!(result, Err(AwaError::Database(ref error)) if error.as_database_error().is_some_and(|error| error.code().as_deref() == Some("55P03")))
    );
    locker.rollback().await.expect("release point read barrier");
    control.assert_pool_has_no_read_transaction().await;
    control.reads.close().await;
}

#[tokio::test]
async fn test_point_read_keeps_located_body_until_failed_carry_can_finish() {
    let control = PointReadControl::new("awa_qs_point_carry").await;
    let claimed = control
        .store
        .claim_runtime_batch(&control.pool, &control.original.queue, 1, Duration::ZERO)
        .await
        .expect("claim carry fixture");
    assert_eq!(claimed.len(), 1);
    let failed = control
        .store
        .rescue_stale_heartbeats(&control.pool, Duration::ZERO)
        .await
        .expect("exhaust carry fixture");
    assert_eq!(failed.len(), 1);
    assert_eq!(failed[0].state, JobState::Failed);
    assert!(matches!(
        control.store.rotate(&control.pool).await.expect("rotate"),
        RotateOutcome::Rotated { slot: 1, .. }
    ));
    let locker = control.block_deferred().await;
    let reading = control.start_read();
    control.wait_until_blocked().await;
    assert!(matches!(
        control
            .store
            .prune_oldest(&control.pool, Duration::from_secs(3600))
            .await
            .expect("prune while located body is in use"),
        PruneOutcome::Blocked { slot: 0 }
    ));
    locker.rollback().await.expect("release read barrier");
    let before = reading
        .await
        .expect("point read task")
        .expect("read before carry")
        .expect("retained failure");
    assert_eq!(before.state, JobState::Failed);
    assert_eq!(before.args, control.original.args);
    assert_eq!(before.max_attempts, 1);
    assert_eq!(before.errors, failed[0].errors);
    assert!(matches!(
        prune_retrying_blocked(&control.store, &control.pool, Duration::from_secs(3600), 0).await,
        PruneOutcome::Pruned {
            slot: 0,
            carried_failed_rows: 1
        }
    ));
    let after = control
        .store
        .load_job(&control.reads, control.original.id)
        .await
        .expect("read carried failure")
        .expect("carried failure remains visible");
    assert_eq!(after.state, JobState::Failed);
    assert_eq!(after.args, before.args);
    assert_eq!(after.max_attempts, before.max_attempts);
    assert_eq!(after.errors, before.errors);
    control.reads.close().await;
}

/// Commit the same installed claim function used by the runtime, deliberately
/// leaving its separate post-commit cursor update unsent.
async fn claim_before_aging_cursor_advance_in_tx(
    receipts: bool,
    deadline: Duration,
    occupy_replacement_lane: bool,
) -> (
    TestDbGuard,
    sqlx::PgPool,
    QueueStorage,
    RawReceiptClaimRow,
    sqlx::Transaction<'static, sqlx::Postgres>,
) {
    let (guard, pool) = setup_pool(6).await;
    let schema = "awa_qs_claimed_aging_body";
    let queue = "qs_claimed_aging_body";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: schema.into(),
            lease_claim_receipts: receipts,
            queue_stripe_count: 1,
            ..Default::default()
        },
    )
    .await;
    let job_id = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 9041 },
        InsertOpts {
            queue: queue.into(),
            priority: 4,
            max_attempts: 1,
            metadata: serde_json::json!({"retained":"claimed-before-aging"}),
            ..Default::default()
        },
    )
    .await;
    backdate_one_lane_ready_job_run_at(
        &pool,
        schema,
        job_id,
        Utc::now() - chrono::Duration::minutes(5),
    )
    .await;
    if occupy_replacement_lane {
        // Occupy the replacement lane's first position. Old physical aging must
        // append this job at seq2, not accidentally leave a live seq1 body that
        // matches the already committed claim's original reference.
        enqueue_job(
            &pool,
            &store,
            &CompleteJob { id: 9042 },
            InsertOpts {
                queue: queue.into(),
                priority: 3,
                ..Default::default()
            },
        )
        .await;
    }
    if !occupy_replacement_lane {
        store
            .prepare_queue(&pool, queue, 1)
            .await
            .expect("prepare empty replacement lane");
    }
    let mut tx = pool.begin().await.expect("begin exact runtime claim stage");
    let claimed: Vec<RawReceiptClaimRow> = sqlx::query_as(&format!(
        "SELECT ready_slot,ready_generation,job_id,priority,attempt,run_lease,lane_seq,claim_slot
         FROM {schema}.claim_ready_runtime($1,1,$2,60::float8)"
    ))
    .bind(queue)
    .bind(deadline.as_secs_f64())
    .fetch_all(tx.as_mut())
    .await
    .expect("claim old ready row");
    assert_eq!(claimed.len(), 1);
    let original = claimed.into_iter().next().unwrap();
    assert_eq!(original.job_id, job_id);
    assert_eq!(
        original.priority, 1,
        "claim-time effective aging remains enabled"
    );
    assert_eq!(
        claim_cursor_for(&pool, &store, queue, 4, 0).await,
        original.lane_seq
    );
    (guard, pool, store, original, tx)
}

async fn claim_before_aging_cursor_advance(
    receipts: bool,
    deadline: Duration,
) -> (TestDbGuard, sqlx::PgPool, QueueStorage, RawReceiptClaimRow) {
    let (guard, pool, store, claim, tx) =
        claim_before_aging_cursor_advance_in_tx(receipts, deadline, true).await;
    tx.commit()
        .await
        .expect("commit claim before advancing cursor");
    (guard, pool, store, claim)
}

async fn assert_claimed_aging_rescue_body(
    pool: &sqlx::PgPool,
    store: &QueueStorage,
    claim: &RawReceiptClaimRow,
    self_contained_terminal: bool,
) {
    let rescued = store
        .rescue_stale_heartbeats(pool, Duration::ZERO)
        .await
        .expect("hydrate retained claimed body");
    assert_eq!(rescued.len(), 1);
    assert_eq!(rescued[0].id, claim.job_id);
    assert_eq!(rescued[0].state, JobState::Failed);
    assert_eq!(rescued[0].args, serde_json::json!({"id":9041}));
    assert_eq!(rescued[0].max_attempts, 1);
    assert_eq!(
        rescued[0].priority, 4,
        "terminal body keeps its physical lane"
    );
    assert_eq!(rescued[0].metadata["retained"], "claimed-before-aging");
    assert_eq!(rescued[0].metadata["_awa_original_priority"], 4);
    let schema = store.schema();
    let terminal: (i64, bool) = sqlx::query_as(&format!(
        "SELECT lane_seq,args IS NOT NULL FROM {schema}.done_entries WHERE job_id=$1"
    ))
    .bind(claim.job_id)
    .fetch_one(pool)
    .await
    .expect("terminal backing identity");
    assert_eq!(
        terminal,
        (
            if self_contained_terminal {
                -claim.job_id
            } else {
                claim.lane_seq
            },
            self_contained_terminal,
        ),
        "only conflicting historical body recovery needs a self-contained terminal row"
    );
    for _ in 0..8 {
        let available = store
            .claim_runtime_batch(pool, "qs_claimed_aging_body", 1, Duration::from_secs(300))
            .await
            .expect("drain ready prefixes before explicit retry");
        assert!(available.iter().all(|row| row.job.id != claim.job_id));
    }
    let retried = store
        .retry_job(pool, claim.job_id)
        .await
        .expect("retry rescued body")
        .expect("failed attempt retries");
    assert_eq!(retried.args, rescued[0].args);
    assert_eq!(retried.max_attempts, 1);
    assert_eq!(retried.priority, 4);
    assert_eq!(retried.metadata["_awa_original_priority"], 4);
    let mut claimed_retries = Vec::new();
    for _ in 0..8 {
        claimed_retries.extend(
            store
                .claim_runtime_batch(pool, "qs_claimed_aging_body", 1, Duration::from_secs(300))
                .await
                .expect("claim only the new attempt after explicit retry")
                .into_iter()
                .filter(|row| row.job.id == claim.job_id),
        );
    }
    assert_eq!(claimed_retries.len(), 1);
    assert_eq!(claimed_retries[0].job.run_lease, claim.run_lease + 1);
}

async fn aging_skips_committed_claim_before_cursor(receipts: bool, deadline: Duration) {
    let (_guard, pool, store, claim) = claim_before_aging_cursor_advance(receipts, deadline).await;
    let aged = store
        .age_waiting_priorities(&pool, Duration::from_secs(60), 1)
        .await
        .expect("age with lagging claim cursor");
    assert!(
        aged.is_empty(),
        "a committed claim is not waiting, even before cursor advancement: {aged:?}"
    );
    assert_eq!(ready_tombstone_count(&pool, &store).await, 0);
    assert_claimed_aging_rescue_body(&pool, &store, &claim, false).await;
}

async fn historical_tombstoned_claim_fixture(
    receipts: bool,
    deadline: Duration,
    colliding_position: bool,
) -> (TestDbGuard, sqlx::PgPool, QueueStorage, RawReceiptClaimRow) {
    let (guard, pool, store, claim, tx) =
        claim_before_aging_cursor_advance_in_tx(receipts, deadline, !colliding_position).await;
    tx.commit()
        .await
        .expect("commit claim before old physical aging");
    // Reproduce the retained source and live replacement written by old aging.
    let schema = store.schema();
    let mut tx = pool.begin().await.expect("begin historical aging shape");
    sqlx::query(&format!(
        "INSERT INTO {schema}.ready_tombstones
         (ready_slot,ready_generation,queue,priority,enqueue_shard,lane_seq,job_id)
         SELECT ready_slot,ready_generation,queue,priority,enqueue_shard,lane_seq,job_id
         FROM {schema}.ready_entries WHERE job_id=$1"
    ))
    .bind(claim.job_id)
    .execute(tx.as_mut())
    .await
    .expect("historical source tombstone");
    sqlx::query(&format!(
        "INSERT INTO {schema}.ready_entries
         (ready_slot,ready_generation,job_id,kind,queue,args,priority,attempt,run_lease,max_attempts,
          lane_seq,enqueue_shard,run_at,attempted_at,created_at,unique_key,unique_states,payload)
         SELECT ready_slot,ready_generation,job_id,kind,queue,args,priority-1,attempt,run_lease,max_attempts,
          {schema}.reserve_enqueue_seq(queue,(priority-1)::smallint,enqueue_shard,1::bigint),enqueue_shard,
          run_at,attempted_at,created_at,unique_key,unique_states,
          jsonb_set(COALESCE(payload,'{{}}'::jsonb),'{{metadata}}',
              COALESCE(payload->'metadata','{{}}'::jsonb)
                  || jsonb_build_object('_awa_original_priority',priority))
         FROM {schema}.ready_entries WHERE job_id=$1"
    )).bind(claim.job_id).execute(tx.as_mut()).await.expect("historical replacement body");
    sqlx::query(&format!(
        "INSERT INTO {schema}.ready_segments
         (ready_slot,ready_generation,queue,priority,enqueue_shard,first_lane_seq,next_lane_seq,first_run_at)
         SELECT ready_slot,ready_generation,queue,priority,enqueue_shard,lane_seq,lane_seq+1,run_at
         FROM {schema}.ready_entries WHERE job_id=$1 AND priority=3"
    ))
    .bind(claim.job_id)
    .execute(tx.as_mut())
    .await
    .expect("publish historical replacement segment as physical aging does");
    tx.commit()
        .await
        .expect("commit historical source and replacement");
    let positions: Vec<i64> = sqlx::query_scalar(&format!(
        "SELECT lane_seq FROM {schema}.ready_entries WHERE job_id=$1 ORDER BY priority DESC"
    ))
    .bind(claim.job_id)
    .fetch_all(&pool)
    .await
    .expect("source/replacement positions");
    assert_eq!(positions, vec![1, if colliding_position { 1 } else { 2 }]);
    let provenance: Vec<(i16, Option<i64>)> = sqlx::query_as(&format!(
        "SELECT priority,(payload->'metadata'->>'_awa_original_priority')::bigint
         FROM {schema}.ready_entries WHERE job_id=$1 ORDER BY priority DESC"
    ))
    .bind(claim.job_id)
    .fetch_all(&pool)
    .await
    .expect("old writer provenance placement");
    assert_eq!(
        provenance,
        vec![(4, None), (3, Some(4))],
        "old physical aging adds provenance only to its replacement body"
    );
    (guard, pool, store, claim)
}

async fn historical_tombstoned_claim_hydrates(
    receipts: bool,
    deadline: Duration,
    colliding_position: bool,
) {
    let (_guard, pool, store, claim) =
        historical_tombstoned_claim_fixture(receipts, deadline, colliding_position).await;
    assert_claimed_aging_rescue_body(&pool, &store, &claim, colliding_position).await;
}

#[tokio::test]
async fn test_physical_aging_skips_committed_compact_claim_before_cursor() {
    aging_skips_committed_claim_before_cursor(true, Duration::ZERO).await;
}
#[tokio::test]
async fn test_physical_aging_skips_committed_deadline_claim_before_cursor() {
    aging_skips_committed_claim_before_cursor(true, Duration::from_secs(300)).await;
}
#[tokio::test]
async fn test_physical_aging_skips_committed_legacy_claim_before_cursor() {
    aging_skips_committed_claim_before_cursor(false, Duration::from_secs(300)).await;
}
#[tokio::test]
async fn test_historical_aged_tombstoned_compact_claim_rescues_body() {
    historical_tombstoned_claim_hydrates(true, Duration::ZERO, false).await;
}
#[tokio::test]
async fn test_historical_aged_tombstoned_deadline_claim_rescues_body() {
    historical_tombstoned_claim_hydrates(true, Duration::from_secs(300), false).await;
}
#[tokio::test]
async fn test_historical_aged_tombstoned_legacy_claim_rescues_body() {
    historical_tombstoned_claim_hydrates(false, Duration::from_secs(300), false).await;
}
#[tokio::test]
async fn test_historical_colliding_live_replacement_compact_rescues_claimed_body() {
    historical_tombstoned_claim_hydrates(true, Duration::ZERO, true).await;
}
#[tokio::test]
async fn test_historical_colliding_live_replacement_deadline_rescues_claimed_body() {
    historical_tombstoned_claim_hydrates(true, Duration::from_secs(300), true).await;
}

async fn moved_tombstoned_claim_lane(
    from: i16,
    to: i16,
    receipts: bool,
    reopen_as_legacy: bool,
    discovered_wide: bool,
) {
    let (_guard, pool) = setup_pool(6).await;
    let schema = "awa_qs_moved_tomb_claim";
    let queue = "qs_moved_tomb_claim";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: schema.into(),
            lease_claim_receipts: receipts,
            queue_slot_count: if discovered_wide {
                20
            } else {
                QueueStorageConfig::default().queue_slot_count
            },
            queue_stripe_count: 1,
            ..Default::default()
        },
    )
    .await;
    if discovered_wide {
        enqueue_job(
            &pool,
            &store,
            &CompleteJob { id: 9044 },
            InsertOpts {
                queue: "qs_wide_anchor".into(),
                ..Default::default()
            },
        )
        .await;
        for _ in 0..16 {
            assert!(matches!(
                store.rotate(&pool).await.unwrap(),
                RotateOutcome::Rotated { .. }
            ));
        }
    }
    let id = enqueue_job(&pool, &store, &CompleteJob { id: 9043 }, InsertOpts {
        queue: queue.into(), priority: from, max_attempts: 1,
        metadata: serde_json::json!({"retained":"moved-tomb-claim", "_awa_original_priority":from}),
        ..Default::default()
    }).await;
    backdate_one_lane_ready_job_run_at(
        &pool,
        schema,
        id,
        Utc::now() - chrono::Duration::minutes(5),
    )
    .await;
    assert!(store
        .set_priority(&pool, id, to)
        .await
        .expect("move before claim"));
    let body_positions: Vec<(i16, i64)> = sqlx::query_as(&format!(
        "SELECT priority,lane_seq FROM {schema}.ready_entries WHERE job_id=$1 ORDER BY priority"
    ))
    .bind(id)
    .fetch_all(&pool)
    .await
    .expect("shared moved positions");
    assert_eq!(body_positions.len(), 2);
    assert!(body_positions.iter().all(|row| row.1 == 1));
    let mut claims = Vec::new();
    for _ in 0..3 {
        claims = sqlx::query_as::<_, RawReceiptClaimRow>(&format!(
            "SELECT ready_slot,ready_generation,job_id,priority,attempt,run_lease,lane_seq,claim_slot
             FROM {schema}.claim_ready_runtime($1,1,300::float8,60::float8)"
        )).bind(queue).fetch_all(&pool).await.expect("claim moved body before cursor update");
        if !claims.is_empty() {
            break;
        }
        // A higher-priority tombstoned source may first consume its spent
        // cursor prefix; the actual target claim still omits cursor advance.
    }
    assert_eq!(claims.len(), 1);
    assert_eq!(claims[0].job_id, id);
    if discovered_wide {
        assert_eq!(claims[0].ready_slot, 16);
    }
    assert_eq!(
        claims[0].priority, 1,
        "effective priority cannot identify either physical lane"
    );
    let store = if reopen_as_legacy {
        store
            .register_callback(&pool, id, claims[0].run_lease, Duration::from_secs(60))
            .await
            .expect("materialize receipt before reopening");
        assert_eq!(lease_count(&pool, &store).await, 1);
        QueueStorage::new(QueueStorageConfig {
            schema: schema.into(),
            lease_claim_receipts: false,
            queue_stripe_count: 1,
            ..Default::default()
        })
        .expect("reopen existing custom store in legacy mode")
    } else if discovered_wide {
        QueueStorage::new(QueueStorageConfig {
            schema: schema.into(),
            ..Default::default()
        })
        .expect("open installed schema without its writer configuration")
    } else {
        store
    };
    // The old source was tombstoned by the real move. Model old physical aging
    // tombstoning the claimed source as well; both exact-ref bodies now remain.
    tombstone_ready_job(&pool, &store, id).await;
    assert_eq!(ready_tombstone_count(&pool, &store).await, 2);
    if discovered_wide {
        let loaded = store
            .load_job(&pool, id)
            .await
            .expect("read retained body in installed slot")
            .unwrap();
        assert_eq!(loaded.state, JobState::Running);
        assert_eq!(loaded.args, serde_json::json!({"id":9043}));
        assert_eq!(loaded.max_attempts, 1);
    }
    if !receipts {
        let other_queue = "qs_moved_tomb_claim_other";
        let other_id = enqueue_job(
            &pool,
            &store,
            &CompleteJob { id: 9044 },
            InsertOpts {
                queue: other_queue.into(),
                ..Default::default()
            },
        )
        .await;
        let other_claims = store
            .claim_runtime_batch(&pool, other_queue, 1, Duration::from_secs(300))
            .await
            .expect("claim an unrelated job");
        assert_eq!(other_claims.len(), 1);
        assert_eq!(lease_count(&pool, &store).await, 2);

        let rescued = store
            .rescue_stale_heartbeats(&pool, Duration::ZERO)
            .await
            .expect("an ambiguous attempt does not stop rescue of the others");
        assert_eq!(
            rescued.iter().map(|job| job.id).collect::<Vec<_>>(),
            vec![other_id]
        );
        assert_eq!(
            lease_count(&pool, &store).await,
            1,
            "the ambiguous attempt's mutation rolls back and it stays running"
        );
        return;
    }
    let emitted: Vec<i16> = sqlx::query_scalar(&format!(
        "SELECT priority FROM {schema}.ready_claim_attempt_batches WHERE queue=$1"
    ))
    .bind(queue)
    .fetch_all(&pool)
    .await
    .expect("physical emitted lane proof");
    assert_eq!(emitted, vec![to]);
    let rescued = store
        .rescue_stale_heartbeats(&pool, Duration::ZERO)
        .await
        .expect("use emitted physical lane for retained tombstoned body");
    assert_eq!(rescued.len(), 1);
    assert_eq!(rescued[0].priority, to);
    assert_eq!(rescued[0].args, serde_json::json!({"id":9043}));
    assert_eq!(rescued[0].max_attempts, 1);
    assert_eq!(rescued[0].metadata["_awa_original_priority"], from);
    let retried = store
        .retry_job(&pool, id)
        .await
        .expect("retry selected moved body")
        .unwrap();
    assert_eq!(retried.priority, to);
    assert_eq!(retried.args, rescued[0].args);
    assert_eq!(retried.max_attempts, 1);
    assert_eq!(retried.metadata["_awa_original_priority"], from);
}

#[tokio::test]
async fn test_historical_tombstoned_claim_uses_emitted_lane_low_to_high() {
    moved_tombstoned_claim_lane(2, 4, true, false, false).await;
}
#[tokio::test]
async fn test_historical_tombstoned_claim_uses_emitted_lane_high_to_low() {
    moved_tombstoned_claim_lane(4, 2, true, false, false).await;
}
/// An attempt whose retained ready bodies are ambiguous stays running. A batch's
/// worth of them, which every pass meets first, must not keep rescue from the stale
/// attempts behind them.
#[tokio::test]
async fn test_ambiguous_attempts_filling_a_batch_do_not_starve_rescue() {
    const AMBIGUOUS: i64 = 500;
    let (_guard, pool) = setup_pool(4).await;
    let schema = "awa_qs_ambiguous_backlog";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: schema.into(),
            lease_claim_receipts: false,
            queue_stripe_count: 1,
            ..Default::default()
        },
    )
    .await;
    let queue = "qs_ambiguous_backlog";
    store
        .enqueue_batch(&pool, queue, 2, AMBIGUOUS)
        .await
        .expect("enqueue the ambiguous backlog");
    let claimed = store
        .claim_runtime_batch(&pool, queue, AMBIGUOUS, Duration::from_secs(300))
        .await
        .expect("claim the ambiguous backlog");
    assert_eq!(claimed.len(), AMBIGUOUS as usize);
    // A second body at the same lane position under another priority, as older
    // physical aging could leave, leaves no way to choose each attempt's body.
    let duplicated = sqlx::query(&format!(
        "INSERT INTO {schema}.ready_entries
         (ready_slot,ready_generation,job_id,kind,queue,args,priority,attempt,run_lease,max_attempts,
          lane_seq,enqueue_shard,run_at,attempted_at,created_at,unique_key,unique_states,payload)
         SELECT ready_slot,ready_generation,job_id,kind,queue,args,priority-1,attempt,run_lease,
          max_attempts,lane_seq,enqueue_shard,run_at,attempted_at,created_at,unique_key,
          unique_states,payload
         FROM {schema}.ready_entries WHERE queue=$1"
    ))
    .bind(queue)
    .execute(&pool)
    .await
    .expect("duplicate the retained bodies");
    assert_eq!(duplicated.rows_affected(), AMBIGUOUS as u64);

    let other_queue = "qs_ambiguous_backlog_other";
    let other_id = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 9045 },
        InsertOpts {
            queue: other_queue.into(),
            ..Default::default()
        },
    )
    .await;
    let other_claims = store
        .claim_runtime_batch(&pool, other_queue, 1, Duration::from_secs(300))
        .await
        .expect("claim a recoverable job after the backlog");
    assert_eq!(other_claims.len(), 1);

    let rescued = store
        .rescue_stale_heartbeats(&pool, Duration::ZERO)
        .await
        .expect("ambiguous attempts do not stop rescue of the others");
    assert_eq!(
        rescued.iter().map(|job| job.id).collect::<Vec<_>>(),
        vec![other_id]
    );
    assert_eq!(
        lease_count(&pool, &store).await,
        AMBIGUOUS,
        "the ambiguous attempts stay running"
    );
}

#[tokio::test]
async fn test_historical_tombstoned_legacy_ambiguous_lane_is_skipped_by_rescue() {
    moved_tombstoned_claim_lane(2, 4, false, false, false).await;
}

#[tokio::test]
async fn test_historical_tombstoned_receipt_materialized_then_reopened_legacy_uses_evidence() {
    moved_tombstoned_claim_lane(2, 4, true, true, false).await;
}

#[tokio::test]
async fn test_schema_only_store_recovers_retained_body_in_installed_slot() {
    moved_tombstoned_claim_lane(2, 4, true, false, true).await;
}

#[tokio::test]
async fn test_historical_tombstoned_legacy_claim_completes_body() {
    let (_guard, pool, store, claim) =
        claim_before_aging_cursor_advance(false, Duration::from_secs(300)).await;
    tombstone_ready_job(&pool, &store, claim.job_id).await;
    let updated = store
        .complete_job_batch_by_id(&pool, &[(claim.job_id, claim.run_lease)])
        .await
        .expect("complete an already tombstoned claimed body");
    assert_eq!(updated, vec![(claim.job_id, claim.run_lease)]);
    let done = store
        .load_job(&pool, claim.job_id)
        .await
        .expect("read completion")
        .unwrap();
    assert_eq!(done.state, JobState::Completed);
    assert_eq!(done.args, serde_json::json!({"id":9041}));
    assert_eq!(done.max_attempts, 1);
    assert_eq!(done.priority, 4);
    assert_eq!(done.metadata["retained"], "claimed-before-aging");
    assert_eq!(done.metadata["_awa_original_priority"], 4);
}

async fn tombstoned_claim_cancels_body(receipts: bool, deadline: Duration) {
    let (_guard, pool, store, claim) = claim_before_aging_cursor_advance(receipts, deadline).await;
    tombstone_ready_job(&pool, &store, claim.job_id).await;
    let done = store
        .cancel_running(
            &pool,
            claim.job_id,
            claim.run_lease,
            "cancel retained body",
            None,
        )
        .await
        .expect("cancel an already tombstoned claimed body")
        .unwrap();
    assert_eq!(done.state, JobState::Cancelled);
    assert_eq!(done.args, serde_json::json!({"id":9041}));
    assert_eq!(done.max_attempts, 1);
    assert_eq!(done.priority, 4);
    assert_eq!(done.metadata["retained"], "claimed-before-aging");
    assert_eq!(done.metadata["_awa_original_priority"], 4);
}
#[tokio::test]
async fn test_historical_tombstoned_compact_claim_cancels_body() {
    tombstoned_claim_cancels_body(true, Duration::ZERO).await;
}
#[tokio::test]
async fn test_historical_tombstoned_deadline_claim_cancels_body() {
    tombstoned_claim_cancels_body(true, Duration::from_secs(300)).await;
}
#[tokio::test]
async fn test_historical_tombstoned_legacy_claim_cancels_body() {
    tombstoned_claim_cancels_body(false, Duration::from_secs(300)).await;
}

#[tokio::test]
async fn test_physical_aging_waits_for_claim_head_then_uses_fresh_snapshot() {
    let (_guard, pool, store, claim, mut claim_tx) =
        claim_before_aging_cursor_advance_in_tx(true, Duration::ZERO, true).await;
    let holder: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
        .fetch_one(claim_tx.as_mut())
        .await
        .expect("actual claim holder PID");
    let aging_pool = PgPoolOptions::new()
        .max_connections(1)
        .connect_with(
            (*pool.connect_options())
                .clone()
                .application_name("awa_aging_head_wait_control"),
        )
        .await
        .expect("separate aging connection");
    let age = store.age_waiting_priorities(&aging_pool, Duration::from_secs(60), 1);
    let release = async {
        tokio::time::timeout(ci_timing::scaled_timeout(Duration::from_secs(5)), async {
            loop {
                let waiting: bool = sqlx::query_scalar(
                    "SELECT EXISTS (SELECT 1 FROM pg_stat_activity
                     WHERE application_name='awa_aging_head_wait_control'
                       AND wait_event_type='Lock' AND $1=ANY(pg_blocking_pids(pid)))",
                )
                .bind(holder)
                .fetch_one(&pool)
                .await
                .expect("observe actual claim-head wait");
                if waiting {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("aging must wait for the actual uncommitted claim head");
        claim_tx
            .commit()
            .await
            .expect("publish claim while aging waits");
    };
    let (aged, ()) = tokio::join!(age, release);
    assert!(
        aged.expect("age after committed claim").is_empty(),
        "the statement after the head lock must see the committed claim"
    );
    assert_eq!(ready_tombstone_count(&pool, &store).await, 0);
    assert_claimed_aging_rescue_body(&pool, &store, &claim, false).await;
    aging_pool.close().await;
}

async fn aging_skips_claimed_candidates_before_limit(receipts: bool, deadline: Duration) {
    let (_guard, pool, store, claim) = claim_before_aging_cursor_advance(receipts, deadline).await;
    let waiting = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 9044 },
        InsertOpts {
            queue: "qs_claimed_aging_body".into(),
            priority: 4,
            ..Default::default()
        },
    )
    .await;
    backdate_one_lane_ready_job_run_at(
        &pool,
        store.schema(),
        waiting,
        Utc::now() - chrono::Duration::minutes(4),
    )
    .await;
    let aged = store
        .age_waiting_priorities(&pool, Duration::from_secs(60), 1)
        .await
        .expect("age past the oldest recorded claim");
    assert_eq!(
        aged,
        vec![waiting],
        "claimed rows cannot consume the candidate limit"
    );
    let waiting = store.load_job(&pool, waiting).await.unwrap().unwrap();
    assert_eq!(waiting.priority, 3);
    assert_eq!(waiting.metadata["_awa_original_priority"], 4);
    assert_claimed_aging_rescue_body(&pool, &store, &claim, false).await;
}

#[tokio::test]
async fn test_physical_aging_skips_claimed_candidates_before_limit_compact() {
    aging_skips_claimed_candidates_before_limit(true, Duration::ZERO).await;
}
#[tokio::test]
async fn test_physical_aging_skips_claimed_candidates_before_limit_deadline() {
    aging_skips_claimed_candidates_before_limit(true, Duration::from_secs(300)).await;
}
#[tokio::test]
async fn test_physical_aging_skips_claimed_candidates_before_limit_legacy() {
    aging_skips_claimed_candidates_before_limit(false, Duration::from_secs(300)).await;
}

fn assert_historical_active_body(job: &JobRow, claim: &RawReceiptClaimRow, state: JobState) {
    assert_eq!(job.id, claim.job_id);
    assert_eq!(job.state, state);
    assert_eq!(job.run_lease, claim.run_lease);
    assert_eq!(job.priority, claim.priority);
    assert_eq!(job.attempt, claim.attempt);
    assert_eq!(job.args, serde_json::json!({"id":9041}));
    assert_eq!(job.max_attempts, 1);
    assert_eq!(job.metadata["retained"], "claimed-before-aging");
    assert_eq!(job.metadata["_awa_original_priority"], 4);
}

async fn historical_tombstoned_claim_point_read(receipts: bool, deadline: Duration) {
    let (_guard, pool, store, claim) =
        historical_tombstoned_claim_fixture(receipts, deadline, false).await;
    let loaded = store
        .load_job(&pool, claim.job_id)
        .await
        .expect("read historically tombstoned active claim")
        .expect("claimed job remains visible");
    assert_historical_active_body(&loaded, &claim, JobState::Running);
    assert_claimed_aging_rescue_body(&pool, &store, &claim, false).await;
}

#[tokio::test]
async fn test_historical_tombstoned_compact_claim_point_read_is_running() {
    historical_tombstoned_claim_point_read(true, Duration::ZERO).await;
}

#[tokio::test]
async fn test_historical_tombstoned_deadline_claim_point_read_is_running() {
    historical_tombstoned_claim_point_read(true, Duration::from_secs(300)).await;
}

#[tokio::test]
async fn test_historical_tombstoned_legacy_lease_point_read_is_running() {
    historical_tombstoned_claim_point_read(false, Duration::from_secs(300)).await;
}

async fn historical_tombstoned_claim_callback_reads(receipts: bool, deadline: Duration) {
    let (_guard, pool, store, claim) =
        historical_tombstoned_claim_fixture(receipts, deadline, false).await;
    let callback_id = store
        .register_callback(
            &pool,
            claim.job_id,
            claim.run_lease,
            Duration::from_secs(300),
        )
        .await
        .expect("register callback for retained claim");
    let schema = store.schema();
    let progress = serde_json::json!({"phase":"retained-body"});
    sqlx::query(&format!(
        "INSERT INTO {schema}.attempt_state
         (job_id,run_lease,progress,callback_filter,callback_on_complete,callback_on_fail,callback_transform,updated_at)
         VALUES ($1,$2,$3,'payload.ok','payload.done','payload.fail','payload.value',clock_timestamp())
         ON CONFLICT (job_id,run_lease) DO UPDATE SET
         progress=EXCLUDED.progress,callback_filter=EXCLUDED.callback_filter,
         callback_on_complete=EXCLUDED.callback_on_complete,callback_on_fail=EXCLUDED.callback_on_fail,
         callback_transform=EXCLUDED.callback_transform"
    )).bind(claim.job_id).bind(claim.run_lease).bind(&progress)
        .execute(&pool).await.expect("set mutable callback state");
    let mut tx = pool.begin().await.unwrap();
    let running = store
        .load_active_lease_in_tx(&mut tx, claim.job_id, claim.run_lease)
        .await
        .expect("raw active lease lookup")
        .expect("running lease still has retained body");
    assert_historical_active_body(&running, &claim, JobState::Running);
    assert_eq!(running.callback_id, Some(callback_id));
    assert_eq!(running.progress, Some(progress.clone()));
    assert!(store
        .enter_callback_wait_in_tx(&mut tx, claim.job_id, claim.run_lease, callback_id)
        .await
        .expect("park retained claim"));
    let parked = store
        .load_active_lease_in_tx(&mut tx, claim.job_id, claim.run_lease)
        .await
        .expect("read post-park row in caller transaction")
        .expect("parked body");
    assert_historical_active_body(&parked, &claim, JobState::WaitingExternal);
    assert_eq!(parked.callback_id, Some(callback_id));
    assert_eq!(parked.callback_timeout_at, running.callback_timeout_at);
    assert_eq!(parked.heartbeat_at, None);
    assert_eq!(parked.deadline_at, None);
    for for_update in [false, true] {
        let callback = store
            .callback_job_in_tx(&mut tx, callback_id, Some(claim.run_lease), for_update)
            .await
            .expect("lookup retained callback body")
            .expect("callback exists");
        assert_historical_active_body(&callback, &claim, JobState::WaitingExternal);
        assert_eq!(callback.callback_id, Some(callback_id));
        assert_eq!(callback.callback_timeout_at, parked.callback_timeout_at);
        assert_eq!(callback.progress, Some(progress.clone()));
        assert_eq!(callback.callback_filter.as_deref(), Some("payload.ok"));
        assert_eq!(
            callback.callback_on_complete.as_deref(),
            Some("payload.done")
        );
        assert_eq!(callback.callback_on_fail.as_deref(), Some("payload.fail"));
        assert_eq!(
            callback.callback_transform.as_deref(),
            Some("payload.value")
        );
    }
    tx.commit().await.expect("commit parked lease");
    let loaded = store
        .load_job(&pool, claim.job_id)
        .await
        .expect("point read parked lease")
        .unwrap();
    assert_historical_active_body(&loaded, &claim, JobState::WaitingExternal);
    let mut locked = pool.begin().await.unwrap();
    store
        .callback_job_in_tx(&mut locked, callback_id, None, true)
        .await
        .expect("lock callback lease despite missing live body")
        .unwrap();
    let mut contender = pool.begin().await.unwrap();
    let err = sqlx::query(&format!(
        "SELECT job_id FROM {schema}.leases WHERE job_id=$1 AND run_lease=$2 FOR UPDATE NOWAIT"
    ))
    .bind(claim.job_id)
    .bind(claim.run_lease)
    .fetch_one(contender.as_mut())
    .await
    .expect_err("callback lookup must retain its lease row lock");
    assert_eq!(
        err.as_database_error()
            .and_then(|err| err.code())
            .as_deref(),
        Some("55P03")
    );
    contender.rollback().await.unwrap();
    locked.rollback().await.unwrap();
    let resumed = store
        .complete_external(
            &pool,
            callback_id,
            Some(serde_json::json!({"ok":true})),
            Some(claim.run_lease),
            true,
        )
        .await
        .expect("resume callback and read retained body inside update transaction");
    assert_historical_active_body(&resumed, &claim, JobState::Running);
    assert_eq!(resumed.callback_id, None);
    assert_eq!(resumed.progress, Some(progress));
    assert_eq!(
        resumed.metadata["_awa_callback_result"],
        serde_json::json!({"ok":true})
    );
}

#[tokio::test]
async fn test_historical_tombstoned_compact_claim_callback_reads_and_resume() {
    historical_tombstoned_claim_callback_reads(true, Duration::ZERO).await;
}

#[tokio::test]
async fn test_historical_tombstoned_deadline_claim_callback_reads_and_resume() {
    historical_tombstoned_claim_callback_reads(true, Duration::from_secs(300)).await;
}

#[tokio::test]
async fn test_historical_tombstoned_legacy_lease_callback_reads_and_resume() {
    historical_tombstoned_claim_callback_reads(false, Duration::from_secs(300)).await;
}

#[tokio::test]
async fn test_historical_tombstoned_colliding_receipt_point_reads_use_emitted_lane() {
    let (_guard, pool, store, claim) =
        historical_tombstoned_claim_fixture(true, Duration::ZERO, true).await;
    tombstone_ready_job(&pool, &store, claim.job_id).await;
    let loaded = store
        .load_job(&pool, claim.job_id)
        .await
        .expect("read emitted claimed lane")
        .unwrap();
    assert_historical_active_body(&loaded, &claim, JobState::Running);
    let callback_id = store
        .register_callback(
            &pool,
            claim.job_id,
            claim.run_lease,
            Duration::from_secs(300),
        )
        .await
        .expect("materialize retained emitted claim");
    let mut tx = pool.begin().await.unwrap();
    let active = store
        .load_active_lease_in_tx(&mut tx, claim.job_id, claim.run_lease)
        .await
        .expect("load retained emitted lease")
        .unwrap();
    assert_historical_active_body(&active, &claim, JobState::Running);
    let callback = store
        .callback_job_in_tx(&mut tx, callback_id, None, true)
        .await
        .expect("callback resolves emitted lane")
        .unwrap();
    assert_historical_active_body(&callback, &claim, JobState::Running);
    tx.rollback().await.unwrap();
}

#[tokio::test]
async fn test_historical_tombstoned_colliding_legacy_point_reads_fail_ambiguous() {
    let (_guard, pool, store, claim) =
        historical_tombstoned_claim_fixture(false, Duration::from_secs(300), true).await;
    let callback_id = store
        .register_callback(
            &pool,
            claim.job_id,
            claim.run_lease,
            Duration::from_secs(300),
        )
        .await
        .expect("register legacy callback");
    tombstone_ready_job(&pool, &store, claim.job_id).await;
    let expected = format!(
        "queue storage ready body ambiguous for deleted lease job {} run_lease {}",
        claim.job_id, claim.run_lease
    );
    let err = store
        .load_job(&pool, claim.job_id)
        .await
        .expect_err("point read cannot choose legacy lane");
    assert!(
        matches!(err, AwaError::Validation(ref message) if message == &expected),
        "{err}"
    );
    let mut tx = pool.begin().await.unwrap();
    let err = store
        .load_active_lease_in_tx(&mut tx, claim.job_id, claim.run_lease)
        .await
        .expect_err("active lookup cannot choose legacy lane");
    assert!(
        matches!(err, AwaError::Validation(ref message) if message == &expected),
        "{err}"
    );
    let err = store
        .callback_job_in_tx(&mut tx, callback_id, None, true)
        .await
        .expect_err("callback lookup cannot choose legacy lane");
    assert!(
        matches!(err, AwaError::Validation(ref message) if message == &expected),
        "{err}"
    );
    tx.rollback().await.unwrap();
    assert_eq!(lease_count(&pool, &store).await, 1);
}

async fn historical_generic_cancel_live_replacement(deadline: Duration, colliding_position: bool) {
    let (_guard, pool, store, claim) =
        historical_tombstoned_claim_fixture(true, deadline, colliding_position).await;
    let schema = store.schema();
    let live_bodies_sql = format!(
        "SELECT count(*)::bigint FROM {schema}.ready_entries AS ready
         WHERE ready.job_id=$1 AND NOT EXISTS (
             SELECT 1 FROM {schema}.ready_tombstones AS tomb
             WHERE tomb.ready_slot=ready.ready_slot AND tomb.ready_generation=ready.ready_generation
               AND tomb.queue=ready.queue AND tomb.priority=ready.priority
               AND tomb.enqueue_shard=ready.enqueue_shard AND tomb.lane_seq=ready.lane_seq
               AND tomb.job_id=ready.job_id)"
    );
    let live_before: i64 = sqlx::query_scalar(&live_bodies_sql)
        .bind(claim.job_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(live_before, 1);
    let cancelled = store
        .cancel_job(&pool, claim.job_id)
        .await
        .expect("cancel running receipt ahead of its historical live replacement")
        .expect("claimed attempt is cancelled");
    assert_eq!(cancelled.id, claim.job_id);
    assert_eq!(cancelled.state, JobState::Cancelled);
    assert_eq!(cancelled.run_lease, claim.run_lease);
    assert_eq!(cancelled.args, serde_json::json!({"id":9041}));
    assert_eq!(cancelled.max_attempts, 1);
    assert_eq!(cancelled.priority, 4);
    assert_eq!(cancelled.metadata["retained"], "claimed-before-aging");
    assert_eq!(cancelled.metadata["_awa_original_priority"], 4);
    let live_after: i64 = sqlx::query_scalar(&live_bodies_sql)
        .bind(claim.job_id)
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(live_after, 0);
    let loaded = store
        .load_job(&pool, claim.job_id)
        .await
        .expect("read cancelled receipt")
        .expect("cancelled receipt remains visible");
    assert_eq!(loaded.state, JobState::Cancelled);
    assert_eq!(loaded.run_lease, claim.run_lease);
    assert_eq!(loaded.args, cancelled.args);
    assert_eq!(loaded.priority, 4);
    assert_eq!(loaded.metadata["_awa_original_priority"], 4);
    assert!(store
        .rescue_stale_heartbeats(&pool, Duration::ZERO)
        .await
        .expect("cancelled receipt is closed")
        .is_empty());
    for _ in 0..8 {
        let before_retry = store
            .claim_runtime_batch(&pool, "qs_claimed_aging_body", 1, deadline)
            .await
            .expect("claim any unrelated ready job after cancel");
        assert!(before_retry
            .iter()
            .all(|entry| entry.job.id != claim.job_id));
    }
    let retried = store
        .retry_job(&pool, claim.job_id)
        .await
        .expect("retry generic receipt cancellation")
        .expect("cancelled receipt retries");
    assert_eq!(retried.args, cancelled.args);
    assert_eq!(retried.max_attempts, 1);
    assert_eq!(retried.priority, 4);
    assert_eq!(retried.metadata["_awa_original_priority"], 4);
    let mut claimed_retry = Vec::new();
    for _ in 0..8 {
        claimed_retry.extend(
            store
                .claim_runtime_batch(&pool, "qs_claimed_aging_body", 1, deadline)
                .await
                .expect("claim the explicit retry"),
        );
    }
    assert_eq!(claimed_retry.len(), 1);
    assert_eq!(claimed_retry[0].job.id, claim.job_id);
    assert_eq!(claimed_retry[0].job.run_lease, claim.run_lease + 1);
    assert_eq!(claimed_retry[0].job.priority, 4);
    assert!(store
        .claim_runtime_batch(&pool, "qs_claimed_aging_body", 10, deadline)
        .await
        .expect("old historical copy cannot emit another claim")
        .is_empty());
}

#[tokio::test]
async fn test_generic_cancel_historical_colliding_live_compact_replacement_keeps_claimed_lane() {
    historical_generic_cancel_live_replacement(Duration::ZERO, true).await;
}

#[tokio::test]
async fn test_generic_cancel_historical_live_deadline_replacement_keeps_claimed_lane() {
    historical_generic_cancel_live_replacement(Duration::from_secs(300), false).await;
}

async fn historical_recovery_head_contention_rolls_back(receipts: bool, deadline: Duration) {
    let (_guard, pool, store, claim) =
        historical_tombstoned_claim_fixture(receipts, deadline, false).await;
    let schema = store.schema();
    let mut blocker = pool.begin().await.unwrap();
    sqlx::query(&format!(
        "SELECT 1 FROM {schema}.queue_claim_heads
         WHERE queue='qs_claimed_aging_body' AND priority=3 AND enqueue_shard=0 FOR UPDATE"
    ))
    .execute(blocker.as_mut())
    .await
    .unwrap();
    let result = tokio::time::timeout(
        ci_timing::scaled_timeout(Duration::from_secs(2)),
        store.rescue_stale_heartbeats(&pool, Duration::ZERO),
    )
    .await
    .expect("contended recovery head is skipped without waiting")
    .expect("busy historical attempt is deferred");
    assert!(result.is_empty(), "busy attempt remains open");
    let done: i64 = sqlx::query_scalar(&format!(
        "SELECT count(*) FROM {schema}.done_entries WHERE job_id=$1"
    ))
    .bind(claim.job_id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(done, 0);
    assert_eq!(ready_tombstone_count(&pool, &store).await, 1);
    let active = store.load_job(&pool, claim.job_id).await.unwrap().unwrap();
    assert_historical_active_body(&active, &claim, JobState::Running);
    blocker.rollback().await.unwrap();
    assert_claimed_aging_rescue_body(&pool, &store, &claim, false).await;
}

#[tokio::test]
async fn test_historical_compact_recovery_head_contention_rolls_back() {
    historical_recovery_head_contention_rolls_back(true, Duration::ZERO).await;
}

#[tokio::test]
async fn test_historical_legacy_recovery_head_contention_rolls_back() {
    historical_recovery_head_contention_rolls_back(false, Duration::from_secs(300)).await;
}

async fn historical_tombstoned_claim_completes(receipts: bool, deadline: Duration) {
    let (_guard, pool, store, claim) =
        historical_tombstoned_claim_fixture(receipts, deadline, false).await;
    if receipts {
        store
            .register_callback(
                &pool,
                claim.job_id,
                claim.run_lease,
                Duration::from_secs(300),
            )
            .await
            .expect("materialize retained claim before completion");
    }
    let completed = store
        .complete_job_batch_by_id(&pool, &[(claim.job_id, claim.run_lease)])
        .await
        .expect("complete retained body after old aging race");
    assert_eq!(completed, vec![(claim.job_id, claim.run_lease)]);
    let loaded = store.load_job(&pool, claim.job_id).await.unwrap().unwrap();
    assert_eq!(loaded.state, JobState::Completed);
    assert_eq!(loaded.run_lease, claim.run_lease);
    assert_eq!(loaded.args, serde_json::json!({"id":9041}));
    assert_eq!(loaded.max_attempts, 1);
    assert_eq!(loaded.priority, 4);
    assert_eq!(loaded.metadata["_awa_original_priority"], 4);
    for _ in 0..8 {
        let available = store
            .claim_runtime_batch(&pool, "qs_claimed_aging_body", 10, deadline)
            .await
            .expect("old aging replacement cannot claim after hydrated completion");
        assert!(available.iter().all(|row| row.job.id != claim.job_id));
    }
    assert!(store
        .rescue_stale_heartbeats(&pool, Duration::ZERO)
        .await
        .unwrap()
        .iter()
        .all(|row| row.id != claim.job_id));
}

#[tokio::test]
async fn test_historical_tombstoned_compact_claim_completes_and_retires_copy() {
    historical_tombstoned_claim_completes(true, Duration::ZERO).await;
}

#[tokio::test]
async fn test_historical_tombstoned_deadline_claim_completes_and_retires_copy() {
    historical_tombstoned_claim_completes(true, Duration::from_secs(300)).await;
}

#[tokio::test]
async fn test_historical_tombstoned_legacy_claim_completes_and_retires_copy() {
    historical_tombstoned_claim_completes(false, Duration::from_secs(300)).await;
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum RetainedBatchTransition {
    Heartbeat,
    Deadline,
    Callback,
}

async fn retained_batch_transition(
    pool: &sqlx::PgPool,
    store: &QueueStorage,
    transition: RetainedBatchTransition,
) -> Vec<(i64, i64)> {
    tokio::time::timeout(ci_timing::scaled_timeout(Duration::from_secs(2)), async {
        match transition {
            RetainedBatchTransition::Heartbeat => store
                .rescue_stale_heartbeats(pool, Duration::ZERO)
                .await
                .expect("rescue unblocked stale attempts")
                .into_iter()
                .map(|job| (job.id, job.run_lease))
                .collect(),
            RetainedBatchTransition::Deadline => store
                .rescue_expired_deadlines(pool)
                .await
                .expect("rescue unblocked expired attempts")
                .into_iter()
                .map(|job| (job.id, job.run_lease))
                .collect(),
            RetainedBatchTransition::Callback => store
                .rescue_expired_callbacks(pool)
                .await
                .expect("rescue unblocked expired callbacks")
                .into_iter()
                .map(|job| (job.id, job.run_lease))
                .collect(),
        }
    })
    .await
    .expect("busy historical head cannot delay ordinary transitions")
}

async fn retained_receipt_cursor(
    pool: &sqlx::PgPool,
    store: &QueueStorage,
    slot: i32,
) -> serde_json::Value {
    sqlx::query_scalar(&format!(
        "SELECT jsonb_build_array(rescue_cursor_claimed_at, rescue_cursor_job_id,
             rescue_cursor_run_lease, deadline_cursor_deadline_at, deadline_cursor_job_id,
             deadline_cursor_run_lease)
         FROM {}.claim_ring_slots WHERE slot=$1",
        store.schema()
    ))
    .bind(slot)
    .fetch_one(pool)
    .await
    .expect("read receipt rescue cursors")
}

async fn retained_closed_receipts(
    pool: &sqlx::PgPool,
    store: &QueueStorage,
    pair: (i64, i64),
) -> i64 {
    let schema = store.schema();
    sqlx::query_scalar(&format!(
        "SELECT
          (SELECT count(*) FROM {schema}.lease_claim_closures WHERE job_id=$1 AND run_lease=$2)
          + (SELECT count(*) FROM {schema}.lease_claim_closure_batches AS closures
             WHERE EXISTS (
                 SELECT 1 FROM {schema}.lease_claim_batches AS claims
                 CROSS JOIN LATERAL unnest(claims.job_ids,claims.run_leases,claims.receipt_ids)
                     AS members(job_id,run_lease,receipt_id)
                 WHERE members.job_id=$1 AND members.run_lease=$2
                   AND closures.receipt_ranges @> members.receipt_id))
          + (SELECT count(*) FROM {schema}.lease_claims
             WHERE job_id=$1 AND run_lease=$2 AND closed_at IS NOT NULL)"
    ))
    .bind(pair.0)
    .bind(pair.1)
    .fetch_one(pool)
    .await
    .expect("count exact receipt closure evidence")
}

async fn historical_busy_attempt_does_not_block_batch(
    transition: RetainedBatchTransition,
    materialized: bool,
) {
    let deadline = if transition == RetainedBatchTransition::Heartbeat {
        Duration::ZERO
    } else {
        Duration::from_secs(300)
    };
    let (_guard, pool, store, historical) =
        historical_tombstoned_claim_fixture(true, deadline, false).await;
    let queue = "qs_unblocked_batch";
    let ordinary_id = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 9042 },
        InsertOpts {
            queue: queue.into(),
            priority: 4,
            max_attempts: 1,
            ..Default::default()
        },
    )
    .await;
    let claimed = store
        .claim_runtime_batch(&pool, queue, 1, deadline)
        .await
        .expect("claim ordinary batch member");
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].job.id, ordinary_id);
    let historical_pair = (historical.job_id, historical.run_lease);
    let ordinary_pair = (ordinary_id, claimed[0].job.run_lease);
    let pairs = [historical_pair, ordinary_pair];
    if materialized || transition == RetainedBatchTransition::Callback {
        for &(job_id, run_lease) in &pairs {
            let callback = store
                .register_callback(&pool, job_id, run_lease, Duration::from_secs(300))
                .await
                .expect("materialize attempt");
            if transition == RetainedBatchTransition::Callback {
                assert!(store
                    .enter_callback_wait(&pool, job_id, run_lease, callback)
                    .await
                    .expect("park callback attempt"));
            }
        }
    }
    let schema = store.schema();
    let progress = serde_json::json!({"phase":"before-retained-head"});
    sqlx::query(&format!(
        "INSERT INTO {schema}.attempt_state (job_id,run_lease,progress,heartbeat_at,updated_at)
         VALUES ($1,$2,$3,clock_timestamp()-interval '1 hour',clock_timestamp())
         ON CONFLICT (job_id,run_lease) DO UPDATE SET progress=EXCLUDED.progress,
             heartbeat_at=EXCLUDED.heartbeat_at"
    ))
    .bind(historical_pair.0)
    .bind(historical_pair.1)
    .bind(&progress)
    .execute(&pool)
    .await
    .expect("seed mutable attempt state");
    if transition == RetainedBatchTransition::Deadline {
        for table in ["leases", "lease_claims"] {
            sqlx::query(&format!(
                "UPDATE {schema}.{table} SET deadline_at=clock_timestamp()-interval '1 hour'
                 WHERE deadline_at IS NOT NULL"
            ))
            .execute(&pool)
            .await
            .expect("expire test deadlines");
        }
    }
    if transition == RetainedBatchTransition::Callback {
        sqlx::query(&format!(
            "UPDATE {schema}.leases SET callback_timeout_at=clock_timestamp()-interval '1 hour'
             WHERE state='waiting_external'"
        ))
        .execute(&pool)
        .await
        .expect("expire test callbacks");
    }
    let cursor_before = retained_receipt_cursor(&pool, &store, historical.claim_slot).await;
    assert_eq!(
        retained_closed_receipts(&pool, &store, historical_pair).await,
        0
    );
    let mut blocker = pool.begin().await.expect("begin retained lane blocker");
    sqlx::query(&format!(
        "SELECT 1 FROM {schema}.queue_claim_heads
         WHERE queue='qs_claimed_aging_body' AND priority=3 AND enqueue_shard=0 FOR UPDATE"
    ))
    .fetch_one(blocker.as_mut())
    .await
    .expect("hold one required historical head");

    assert_eq!(
        retained_batch_transition(&pool, &store, transition).await,
        vec![ordinary_pair]
    );
    let active = store
        .load_job(&pool, historical.job_id)
        .await
        .unwrap()
        .unwrap();
    let expected_state = if transition == RetainedBatchTransition::Callback {
        JobState::WaitingExternal
    } else {
        JobState::Running
    };
    assert_historical_active_body(&active, &historical, expected_state);
    assert_eq!(active.progress, Some(progress.clone()));
    let stored_progress: serde_json::Value = sqlx::query_scalar(&format!(
        "SELECT progress FROM {schema}.attempt_state WHERE job_id=$1 AND run_lease=$2"
    ))
    .bind(historical_pair.0)
    .bind(historical_pair.1)
    .fetch_one(&pool)
    .await
    .expect("blocked attempt state survives rollback");
    assert_eq!(stored_progress, progress);
    assert_eq!(
        retained_closed_receipts(&pool, &store, historical_pair).await,
        0
    );
    if !materialized {
        assert_eq!(
            retained_receipt_cursor(&pool, &store, historical.claim_slot).await,
            cursor_before,
            "an open first receipt remains eligible at its original cursor"
        );
    }
    assert_eq!(ready_tombstone_count(&pool, &store).await, 1);
    assert!(
        terminal_counts_by_priority(&pool, schema, "qs_claimed_aging_body")
            .await
            .is_empty()
    );
    assert_eq!(
        terminal_counts_by_priority(&pool, schema, queue).await,
        vec![(4, 1)]
    );
    blocker.rollback().await.expect("release retained head");
    assert_eq!(
        retained_batch_transition(&pool, &store, transition).await,
        vec![historical_pair]
    );
    assert!(retained_batch_transition(&pool, &store, transition)
        .await
        .is_empty());
    let terminals: Vec<(i64, i64, i64)> = sqlx::query_as(&format!(
        "SELECT job_id,run_lease,count(*) FROM {schema}.done_entries
         WHERE job_id=ANY($1) GROUP BY job_id,run_lease ORDER BY job_id"
    ))
    .bind(vec![historical.job_id, ordinary_id])
    .fetch_all(&pool)
    .await
    .expect("read terminal attempt uniqueness");
    let mut expected = vec![
        (historical_pair.0, historical_pair.1, 1),
        (ordinary_pair.0, ordinary_pair.1, 1),
    ];
    expected.sort_unstable();
    assert_eq!(terminals, expected);
    assert_eq!(
        terminal_counts_by_priority(&pool, schema, "qs_claimed_aging_body").await,
        vec![(4, 1)]
    );
    assert_eq!(
        terminal_counts_by_priority(&pool, schema, queue).await,
        vec![(4, 1)]
    );
    for _ in 0..8 {
        assert!(store
            .claim_runtime_batch(&pool, "qs_claimed_aging_body", 10, deadline)
            .await
            .expect("retired old replacement stays unclaimable")
            .iter()
            .all(|row| row.job.id != historical.job_id));
    }
}

#[tokio::test]
async fn test_busy_retained_head_does_not_block_compact_heartbeat_rescue() {
    historical_busy_attempt_does_not_block_batch(RetainedBatchTransition::Heartbeat, false).await;
}

#[tokio::test]
async fn test_busy_retained_head_does_not_block_receipt_deadline_rescue() {
    historical_busy_attempt_does_not_block_batch(RetainedBatchTransition::Deadline, false).await;
}

#[tokio::test]
async fn test_busy_retained_head_does_not_block_materialized_deadline_rescue() {
    historical_busy_attempt_does_not_block_batch(RetainedBatchTransition::Deadline, true).await;
}

#[tokio::test]
async fn test_busy_retained_head_does_not_block_callback_rescue() {
    historical_busy_attempt_does_not_block_batch(RetainedBatchTransition::Callback, true).await;
}

#[tokio::test]
async fn test_busy_retained_head_cancel_preserves_lock_not_available() {
    let (_guard, pool, store, claim) =
        historical_tombstoned_claim_fixture(true, Duration::ZERO, false).await;
    let mut blocker = pool.begin().await.unwrap();
    sqlx::query(&format!(
        "SELECT 1 FROM {}.queue_claim_heads
         WHERE queue='qs_claimed_aging_body' AND priority=3 AND enqueue_shard=0 FOR UPDATE",
        store.schema()
    ))
    .fetch_one(blocker.as_mut())
    .await
    .unwrap();
    let result = tokio::time::timeout(
        ci_timing::scaled_timeout(Duration::from_secs(2)),
        store.cancel_running(
            &pool,
            claim.job_id,
            claim.run_lease,
            "test cancellation",
            None,
        ),
    )
    .await
    .expect("single attempt cancellation fails without waiting");
    assert!(
        matches!(result, Err(AwaError::Database(ref error)) if error.as_database_error().is_some_and(|error| error.code().as_deref() == Some("55P03"))),
        "single attempt preserves lock_not_available: {result:?}"
    );
    assert_eq!(
        retained_closed_receipts(&pool, &store, (claim.job_id, claim.run_lease)).await,
        0
    );
    assert_eq!(
        store
            .load_job(&pool, claim.job_id)
            .await
            .unwrap()
            .unwrap()
            .state,
        JobState::Running
    );
    blocker.rollback().await.unwrap();
}

#[tokio::test]
async fn test_busy_retained_head_does_not_block_materialized_heartbeat_rescue() {
    historical_busy_attempt_does_not_block_batch(RetainedBatchTransition::Heartbeat, true).await;
}

/// Metadata completions validate the exact compact item and do not lock the
/// immutable batch shared with other attempts.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_storage_metadata_completion_validates_and_does_not_lock_compact_batch() {
    let (_db_guard, pool) = setup_pool(10).await;
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: "awa_qs_metadata_completion_identity".into(),
            ..Default::default()
        },
    )
    .await;
    let queue = "metadata_completion_identity";
    for id in 0..2 {
        enqueue_job(
            &pool,
            &store,
            &CompleteJob { id },
            InsertOpts {
                queue: queue.into(),
                tags: vec!["retained".into()],
                metadata: serde_json::json!({"source": "recovery"}),
                ..Default::default()
            },
        )
        .await;
    }
    let jobs = store
        .claim_runtime_batch(&pool, queue, 2, Duration::ZERO)
        .await
        .expect("claim compact jobs with metadata");
    assert_eq!(jobs.len(), 2);
    assert_eq!(jobs[0].claim.claim_batch_id, jobs[1].claim.claim_batch_id);
    let mut invalid = jobs[0].clone();
    invalid.claim.claim_batch_index = jobs[1].claim.claim_batch_index;
    assert!(store
        .complete_runtime_batch(&pool, &[invalid])
        .await
        .expect("reject a different batch item")
        .is_empty());

    let mut holder = pool.begin().await.expect("begin batch holder");
    sqlx::query(&format!(
        "SELECT batch_id FROM {}.lease_claim_batches \
         WHERE claim_slot = $1 AND batch_id = $2 FOR UPDATE",
        store.schema()
    ))
    .bind(jobs[0].claim.claim_slot)
    .bind(jobs[0].claim.claim_batch_id.expect("compact batch"))
    .execute(holder.as_mut())
    .await
    .expect("hold the immutable batch row");
    let completed = tokio::time::timeout(
        ci_timing::scaled_timeout(Duration::from_secs(2)),
        store.complete_runtime_batch(&pool, &jobs),
    )
    .await
    .expect("completion must not wait on an unrelated batch-row lock")
    .expect("complete metadata jobs");
    assert_eq!(completed.len(), 2);
    holder.rollback().await.expect("release batch row");
    for job in jobs {
        let durable = store
            .load_job(&pool, job.job.id)
            .await
            .expect("read completed job")
            .expect("completed job");
        assert_eq!(durable.state, JobState::Completed);
        assert_eq!(durable.tags, vec!["retained".to_string()]);
        assert_eq!(durable.metadata, serde_json::json!({"source": "recovery"}));
    }
}

/// Claim slots of `schema` whose `lease_claim_batches` partition carries the
/// GIN index on `job_ids`.
async fn claim_batch_job_index_slots(pool: &sqlx::PgPool, schema: &str) -> Vec<i32> {
    sqlx::query_scalar(
        r#"
        SELECT substring(index_class.relname FROM '^lease_claim_batches_([0-9]+)_job_ids_idx$')::int
        FROM pg_class AS index_class
        JOIN pg_index AS index_meta ON index_meta.indexrelid = index_class.oid
        JOIN pg_am AS method ON method.oid = index_class.relam
        WHERE index_class.relnamespace = to_regnamespace($1)
          AND index_class.relname LIKE 'lease\_claim\_batches\_%\_job\_ids\_idx'
          AND method.amname = 'gin'
        ORDER BY 1
        "#,
    )
    .bind(schema)
    .fetch_all(pool)
    .await
    .expect("Failed to list claim batch job_ids indexes")
}

async fn drop_claim_batch_job_index(pool: &sqlx::PgPool, schema: &str, slot: i32) {
    sqlx::query(&format!(
        "DROP INDEX {schema}.lease_claim_batches_{slot}_job_ids_idx"
    ))
    .execute(pool)
    .await
    .expect("Failed to drop claim batch job_ids index");
}

async fn ensure_claim_batch_job_index<'e, E>(executor: E, schema: &str, slot: i32) -> bool
where
    E: sqlx::PgExecutor<'e>,
{
    sqlx::query_scalar(&format!("SELECT {schema}.ensure_claim_batch_job_index($1)"))
        .bind(slot)
        .fetch_one(executor)
        .await
        .expect("ensure_claim_batch_job_index should not fail")
}

/// Index scans PostgreSQL has recorded on one claim partition's job_ids index.
async fn claim_batch_job_index_scans(pool: &sqlx::PgPool, schema: &str, slot: i32) -> i64 {
    sqlx::query_scalar(
        "SELECT idx_scan FROM pg_stat_user_indexes WHERE schemaname = $1 AND indexrelname = $2",
    )
    .bind(schema)
    .bind(format!("lease_claim_batches_{slot}_job_ids_idx"))
    .fetch_one(pool)
    .await
    .expect("Failed to read claim batch job_ids index statistics")
}

/// Run `work` on its own connection with sequential scans disabled, close
/// that connection so its statistics are flushed, and return how many scans
/// the job_ids index of `slot` gained. Disabling sequential scans makes a
/// lookup the index can serve use it even on a tiny table; a lookup it cannot
/// serve still scans the table and gains nothing.
async fn claim_batch_job_index_scans_during<F, Fut>(
    pool: &sqlx::PgPool,
    schema: &str,
    slot: i32,
    work: F,
) -> i64
where
    F: FnOnce(sqlx::PgPool) -> Fut,
    Fut: std::future::Future<Output = ()>,
{
    let before = claim_batch_job_index_scans(pool, schema, slot).await;
    let no_seqscan = PgPoolOptions::new()
        .max_connections(1)
        .connect_with(
            (*pool.connect_options())
                .clone()
                .options([("enable_seqscan", "off")]),
        )
        .await
        .expect("Failed to connect with sequential scans disabled");
    work(no_seqscan.clone()).await;
    no_seqscan.close().await;

    let deadline = Instant::now() + ci_timing::scaled_timeout(Duration::from_secs(5));
    loop {
        let gained = claim_batch_job_index_scans(pool, schema, slot).await - before;
        if gained > 0 || Instant::now() > deadline {
            return gained;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

/// The by-job lookups of compact claims (`load_job`, receipt heartbeat)
/// probe `lease_claim_batches` through the job_ids index and return the same
/// rows they did without it.
#[tokio::test]
async fn test_claim_batch_job_index_serves_compact_receipt_lookups() {
    let (_db_guard, pool) = setup_pool(4).await;
    let queue = "qs_claim_batch_job_index_lookup";
    let schema = "awa_qs_cbji_lookup";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            queue_stripe_count: 1,
            lease_claim_receipts: true,
            claim_slot_count: 2,
        },
    )
    .await;
    assert_eq!(
        claim_batch_job_index_slots(&pool, schema).await,
        vec![0, 1],
        "the installer indexes every empty claim partition"
    );

    let mut job_ids = Vec::new();
    for id in 0..3 {
        job_ids.push(
            enqueue_job(
                &pool,
                &store,
                &CompleteJob { id },
                InsertOpts {
                    queue: queue.to_string(),
                    ..Default::default()
                },
            )
            .await,
        );
    }
    let claimed = store
        .claim_runtime_batch(&pool, queue, 3, Duration::ZERO)
        .await
        .expect("compact claim of zero-deadline jobs");
    assert_eq!(claimed.len(), 3);
    assert!(claimed.iter().all(|job| job.claim.lease_claim_receipt));
    assert_eq!(lease_claim_count(&pool, &store).await, 0);
    assert_eq!(lease_claim_batch_count(&pool, &store).await, 1);
    let probe = &claimed[1];
    let store_ref = &store;

    let load_scans = claim_batch_job_index_scans_during(&pool, schema, 0, |indexed| async move {
        let job = store_ref
            .load_job(&indexed, probe.job.id)
            .await
            .expect("load_job of a compact claim")
            .expect("compact claim is visible to load_job");
        assert_eq!(job.state, JobState::Running);
        assert_eq!(job.run_lease, probe.job.run_lease);
    })
    .await;
    assert!(load_scans > 0, "load_job must probe the job_ids index");

    let heartbeat_scans =
        claim_batch_job_index_scans_during(&pool, schema, 0, |indexed| async move {
            let updated = store_ref
                .heartbeat_batch(&indexed, &[(probe.job.id, probe.job.run_lease)])
                .await
                .expect("heartbeat of a compact claim");
            assert_eq!(updated, 1);
        })
        .await;
    assert!(
        heartbeat_scans > 0,
        "receipt heartbeat must probe the job_ids index"
    );
    assert_eq!(attempt_state_count(&pool, &store).await, 1);

    let completed = store
        .complete_runtime_batch(&pool, &claimed)
        .await
        .expect("complete compact claims");
    assert_eq!(completed.len(), 3);
    for job_id in job_ids {
        let job = store
            .load_job(&pool, job_id)
            .await
            .expect("load completed job")
            .expect("completed job is visible");
        assert_eq!(job.state, JobState::Completed);
    }
    assert_eq!(open_receipt_claim_count(&pool, &store).await, 0);
}

/// `ensure_claim_batch_job_index` indexes an empty claim partition, leaves a
/// populated or busy one alone without waiting or keeping a lock, and claim
/// prune indexes a slot as it truncates it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_claim_batch_job_index_is_built_only_on_empty_partitions() {
    let (_db_guard, pool) = setup_pool(4).await;
    let queue = "qs_claim_batch_job_index_build";
    let schema = "awa_qs_cbji_build";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            queue_stripe_count: 1,
            lease_claim_receipts: true,
            claim_slot_count: 2,
        },
    )
    .await;

    let function = format!("{schema}.ensure_claim_batch_job_index(integer)");
    let (definer, config, public_execute): (bool, Vec<String>, bool) = sqlx::query_as(
        r#"
        SELECT routine.prosecdef,
               routine.proconfig,
               has_function_privilege('public', routine.oid, 'EXECUTE')
        FROM pg_proc AS routine
        WHERE routine.oid = $1::regprocedure
        "#,
    )
    .bind(&function)
    .fetch_one(&pool)
    .await
    .expect("Failed to read ensure_claim_batch_job_index");
    assert!(definer);
    assert_eq!(
        config,
        vec![
            "search_path=pg_catalog, pg_temp".to_string(),
            "quote_all_identifiers=off".to_string(),
        ]
    );
    assert!(!public_execute, "PUBLIC must not execute {function}");

    let grantee = "awa_qs_cbji_truncate_holder";
    let grantee_executes = |pool: sqlx::PgPool, function: String| async move {
        sqlx::query_scalar::<_, bool>(
            "SELECT has_function_privilege($1, $2::regprocedure, 'EXECUTE')",
        )
        .bind(grantee)
        .bind(&function)
        .fetch_one(&pool)
        .await
        .expect("read grantee EXECUTE")
    };
    let refresh_helper = |pool: sqlx::PgPool| async move {
        sqlx::query("SELECT awa.refresh_claim_batch_job_index_helper($1)")
            .bind(schema)
            .execute(&pool)
            .await
            .expect("refresh the claim batch job index helper");
    };
    sqlx::raw_sql(&format!(
        "DROP OWNED BY {grantee}; DROP ROLE IF EXISTS {grantee}"
    ))
    .execute(&pool)
    .await
    .ok();
    sqlx::raw_sql(&format!(
        "CREATE ROLE {grantee}; GRANT USAGE ON SCHEMA {schema} TO {grantee}; \
         GRANT TRUNCATE ON {schema}.lease_claim_batches TO {grantee}"
    ))
    .execute(&pool)
    .await
    .expect("create a TRUNCATE holder");
    refresh_helper(pool.clone()).await;
    assert!(grantee_executes(pool.clone(), function.clone()).await);
    sqlx::raw_sql(&format!(
        "REVOKE TRUNCATE ON {schema}.lease_claim_batches FROM {grantee}"
    ))
    .execute(&pool)
    .await
    .expect("revoke TRUNCATE");
    refresh_helper(pool.clone()).await;
    let still_executes = grantee_executes(pool.clone(), function.clone()).await;
    sqlx::raw_sql(&format!("DROP OWNED BY {grantee}; DROP ROLE {grantee}"))
        .execute(&pool)
        .await
        .expect("drop the TRUNCATE holder");
    assert!(
        !still_executes,
        "a role that lost TRUNCATE must lose EXECUTE on {function} when the helper is refreshed"
    );

    enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 1 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;
    let claimed = store
        .claim_runtime_batch(&pool, queue, 1, Duration::ZERO)
        .await
        .expect("compact claim of a zero-deadline job");
    assert_eq!(claimed.len(), 1);
    assert_eq!(
        receipt_claim_count_in_child(&pool, schema, 0, claimed[0].job.id).await,
        1
    );
    drop_claim_batch_job_index(&pool, schema, 0).await;
    drop_claim_batch_job_index(&pool, schema, 1).await;

    // Populated: no index, and no lock left on the partition afterwards.
    let mut tx = pool.begin().await.unwrap();
    assert!(!ensure_claim_batch_job_index(&mut *tx, schema, 0).await);
    let partition_locks: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM pg_locks WHERE pid = pg_backend_pid() AND relation = $1::regclass",
    )
    .bind(format!("{schema}.lease_claim_batches_0"))
    .fetch_one(&mut *tx)
    .await
    .unwrap();
    assert_eq!(
        partition_locks, 0,
        "a populated partition must not stay locked"
    );
    tx.rollback().await.unwrap();

    // Empty but locked by a writer: give up at once rather than queue.
    let mut writer = pool.begin().await.unwrap();
    sqlx::query(&format!(
        "LOCK TABLE {schema}.lease_claim_batches_1 IN ROW EXCLUSIVE MODE"
    ))
    .execute(&mut *writer)
    .await
    .unwrap();
    let busy = tokio::time::timeout(
        ci_timing::scaled_timeout(Duration::from_secs(5)),
        ensure_claim_batch_job_index(&pool, schema, 1),
    )
    .await
    .expect("ensure_claim_batch_job_index must not wait for a busy partition");
    assert!(!busy);
    writer.rollback().await.unwrap();
    assert_eq!(
        claim_batch_job_index_slots(&pool, schema).await,
        Vec::<i32>::new()
    );

    // Empty and free: indexed, and a second call is a no-op.
    assert!(ensure_claim_batch_job_index(&pool, schema, 1).await);
    assert!(ensure_claim_batch_job_index(&pool, schema, 1).await);
    assert_eq!(claim_batch_job_index_slots(&pool, schema).await, vec![1]);

    // Prune truncates slot 0 and indexes it in the same transaction.
    store
        .complete_runtime_batch(&pool, &claimed)
        .await
        .expect("complete compact claim");
    match store.rotate_claims(&pool).await.expect("rotate claim ring") {
        RotateOutcome::Rotated { slot, .. } => assert_eq!(slot, 1),
        other => panic!("expected claim ring rotation to slot 1, got {other:?}"),
    }
    match prune_ring_retrying_blocked(&store, &pool, PruneRing::Claim, 0).await {
        PruneOutcome::Pruned { slot, .. } => assert_eq!(slot, 0),
        other => panic!("unexpected claim prune outcome: {other:?}"),
    }
    assert_eq!(claim_batch_job_index_slots(&pool, schema).await, vec![0, 1]);
}

/// `(index name, partial)` for every GIN index on one claim partition.
async fn claim_partition_gin_indexes(
    pool: &sqlx::PgPool,
    schema: &str,
    slot: i32,
) -> Vec<(String, bool)> {
    sqlx::query_as(
        r#"
        SELECT index_class.relname::text, index_meta.indpred IS NOT NULL
        FROM pg_index AS index_meta
        JOIN pg_class AS index_class ON index_class.oid = index_meta.indexrelid
        JOIN pg_am AS method ON method.oid = index_class.relam
        WHERE index_meta.indrelid = to_regclass(format('%I.lease_claim_batches_%s', $1::text, $2::int))
          AND method.amname = 'gin'
        ORDER BY 1
        "#,
    )
    .bind(schema)
    .bind(slot)
    .fetch_all(pool)
    .await
    .expect("Failed to list claim partition GIN indexes")
}

/// Only a non-partial GIN index on `job_ids` counts as the claim batch index.
/// A partial one under another name does not stop the real index being
/// built; an index that already has the real index's name but another
/// definition is reported and left in place, never dropped or mistaken for
/// the real one. The check does not depend on the caller's
/// `quote_all_identifiers`.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_claim_batch_job_index_requires_a_full_job_ids_index() {
    let (_db_guard, pool) = setup_pool(4).await;
    let schema = "awa_qs_cbji_shape";
    let _store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            queue_stripe_count: 1,
            lease_claim_receipts: true,
            claim_slot_count: 2,
        },
    )
    .await;
    drop_claim_batch_job_index(&pool, schema, 0).await;
    drop_claim_batch_job_index(&pool, schema, 1).await;

    sqlx::raw_sql(&format!(
        "CREATE INDEX lease_claim_batches_0_job_ids_idx \
           ON {schema}.lease_claim_batches_0 USING GIN (job_ids) \
           WHERE cardinality(job_ids) > 1; \
         CREATE INDEX operator_partial_job_ids \
           ON {schema}.lease_claim_batches_1 USING GIN (job_ids) \
           WHERE cardinality(job_ids) > 1"
    ))
    .execute(&pool)
    .await
    .expect("create partial job_ids indexes");

    assert!(
        !ensure_claim_batch_job_index(&pool, schema, 0).await,
        "a partial index under the real index's name is not the real index"
    );
    assert_eq!(
        claim_partition_gin_indexes(&pool, schema, 0).await,
        vec![("lease_claim_batches_0_job_ids_idx".to_string(), true)],
        "the conflicting index is left in place"
    );

    assert!(ensure_claim_batch_job_index(&pool, schema, 1).await);
    assert_eq!(
        claim_partition_gin_indexes(&pool, schema, 1).await,
        vec![
            ("lease_claim_batches_1_job_ids_idx".to_string(), false),
            ("operator_partial_job_ids".to_string(), true),
        ],
        "a partial index under another name does not stand in for the real one"
    );

    // With the real index present the check returns before it would try
    // to lock the partition, so a busy partition still reports indexed, even
    // for a caller that quotes every identifier.
    let mut writer = pool.begin().await.unwrap();
    sqlx::query(&format!(
        "LOCK TABLE {schema}.lease_claim_batches_1 IN ROW EXCLUSIVE MODE"
    ))
    .execute(&mut *writer)
    .await
    .unwrap();
    let mut caller = pool.acquire().await.unwrap();
    sqlx::query("SET quote_all_identifiers = on")
        .execute(&mut *caller)
        .await
        .unwrap();
    let indexed = tokio::time::timeout(
        ci_timing::scaled_timeout(Duration::from_secs(5)),
        ensure_claim_batch_job_index(&mut *caller, schema, 1),
    )
    .await
    .expect("ensure_claim_batch_job_index must not wait for a busy partition");
    sqlx::query("RESET quote_all_identifiers")
        .execute(&mut *caller)
        .await
        .unwrap();
    drop(caller);
    writer.rollback().await.unwrap();
    assert!(indexed, "the existing job_ids index must be recognised");
}

/// The `claim_batch_job_index` patch is versionless and idempotent, installs
/// the index function without building any index, and claim prune then
/// indexes each slot it truncates. A schema without the patch keeps working
/// with unindexed lookups.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_claim_batch_job_index_patch_leaves_indexing_to_claim_prune() {
    let (_db_guard, pool) = setup_pool(4).await;
    let queue = "qs_claim_batch_job_index_patch";
    let schema = "awa_qs_cbji_patch";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            queue_stripe_count: 1,
            lease_claim_receipts: true,
            claim_slot_count: 2,
        },
    )
    .await;

    // The schema as a release without the patch left it.
    sqlx::raw_sql(
        r#"
        DO $$
        DECLARE v_object TEXT;
        BEGIN
            FOR v_object IN
                SELECT routine.oid::regprocedure::text FROM pg_proc AS routine
                WHERE routine.proname = 'ensure_claim_batch_job_index'
            LOOP
                EXECUTE format('DROP FUNCTION %s', v_object);
            END LOOP;
            FOR v_object IN
                SELECT index_class.oid::regclass::text FROM pg_class AS index_class
                WHERE index_class.relkind = 'i'
                  AND index_class.relname LIKE 'lease\_claim\_batches\_%\_job\_ids\_idx'
            LOOP
                EXECUTE format('DROP INDEX %s', v_object);
            END LOOP;
            DROP FUNCTION awa.refresh_claim_batch_job_index_helper(text);
        END
        $$;
        "#,
    )
    .execute(&pool)
    .await
    .expect("Failed to remove the claim_batch_job_index patch");

    let mut job_ids = Vec::new();
    for id in 0..2 {
        job_ids.push(
            enqueue_job(
                &pool,
                &store,
                &CompleteJob { id },
                InsertOpts {
                    queue: queue.to_string(),
                    ..Default::default()
                },
            )
            .await,
        );
    }

    // Unpatched: claim, look up, heartbeat, complete and prune all work.
    let first = store
        .claim_runtime_batch(&pool, queue, 1, Duration::ZERO)
        .await
        .expect("compact claim on an unpatched schema");
    assert_eq!(first.len(), 1);
    let running = store
        .load_job(&pool, first[0].job.id)
        .await
        .unwrap()
        .expect("compact claim visible without the index");
    assert_eq!(running.state, JobState::Running);
    assert_eq!(
        store
            .heartbeat_batch(&pool, &[(first[0].job.id, first[0].job.run_lease)])
            .await
            .unwrap(),
        1
    );
    store
        .complete_runtime_batch(&pool, &first)
        .await
        .expect("complete compact claim without the index");
    match store.rotate_claims(&pool).await.expect("rotate claim ring") {
        RotateOutcome::Rotated { slot, .. } => assert_eq!(slot, 1),
        other => panic!("expected claim ring rotation to slot 1, got {other:?}"),
    }
    let second = store
        .claim_runtime_batch(&pool, queue, 1, Duration::ZERO)
        .await
        .expect("compact claim into claim slot 1");
    assert_eq!(second.len(), 1);
    assert_eq!(
        receipt_claim_count_in_child(&pool, schema, 1, second[0].job.id).await,
        1
    );
    match prune_ring_retrying_blocked(&store, &pool, PruneRing::Claim, 0).await {
        PruneOutcome::Pruned { slot, .. } => assert_eq!(slot, 0),
        other => panic!("unexpected claim prune outcome: {other:?}"),
    }
    assert_eq!(
        claim_batch_job_index_slots(&pool, schema).await,
        Vec::<i32>::new()
    );

    let status = migrations::schema_patch_status(&pool)
        .await
        .unwrap()
        .into_iter()
        .find(|status| status.name == "claim_batch_job_index")
        .expect("claim_batch_job_index is a schema patch");
    assert!(!status.applied);
    assert_eq!(
        status.needs_repair,
        vec![
            "awa.refresh_claim_batch_job_index_helper".to_string(),
            "claim batch job index in schema awa".to_string(),
            format!("claim batch job index in schema {schema}"),
        ]
    );
    assert_eq!(
        migrations::pending_schema_patches(&pool)
            .await
            .unwrap()
            .iter()
            .map(|patch| patch.name)
            .collect::<Vec<_>>(),
        migrations::patches_to_apply(&["claim_batch_job_index"])
    );

    let schema_versions = || async {
        sqlx::query_as::<_, (i32, i64)>("SELECT max(version), count(*) FROM awa.schema_version")
            .fetch_one(&pool)
            .await
            .unwrap()
    };
    let versions_before = schema_versions().await;

    let report = migrations::run_with_report(&pool).await.unwrap();
    let patch = report
        .patches
        .iter()
        .find(|patch| patch.name == "claim_batch_job_index")
        .unwrap();
    assert_eq!(patch.outcome, migrations::PatchOutcome::Applied);
    assert!(patch.still_needs_repair.is_empty(), "{patch:?}");
    assert_eq!(
        claim_batch_job_index_slots(&pool, schema).await,
        Vec::<i32>::new(),
        "the patch builds no index, even on the empty slot"
    );

    let report = migrations::run_with_report(&pool).await.unwrap();
    let patch = report
        .patches
        .iter()
        .find(|patch| patch.name == "claim_batch_job_index")
        .unwrap();
    assert_eq!(patch.outcome, migrations::PatchOutcome::AlreadyPresent);

    // An index function from before the check pinned its settings (0.6.15)
    // leaves the patch pending until it is replaced.
    sqlx::raw_sql(&format!(
        "ALTER FUNCTION {schema}.ensure_claim_batch_job_index(integer) \
         RESET quote_all_identifiers"
    ))
    .execute(&pool)
    .await
    .expect("unpin the index function's settings");
    let status = migrations::schema_patch_status(&pool)
        .await
        .unwrap()
        .into_iter()
        .find(|status| status.name == "claim_batch_job_index")
        .unwrap();
    assert!(!status.applied);
    assert_eq!(
        status.needs_repair,
        vec![format!("claim batch job index in schema {schema}")]
    );
    let report = migrations::run_with_report(&pool).await.unwrap();
    let patch = report
        .patches
        .iter()
        .find(|patch| patch.name == "claim_batch_job_index")
        .unwrap();
    assert_eq!(patch.outcome, migrations::PatchOutcome::Applied);
    assert!(patch.still_needs_repair.is_empty(), "{patch:?}");

    let patch_sql = migrations::SCHEMA_PATCHES
        .iter()
        .find(|patch| patch.name == "claim_batch_job_index")
        .unwrap()
        .sql;
    sqlx::raw_sql(patch_sql)
        .execute(&pool)
        .await
        .expect("the patch re-applies cleanly");
    assert_eq!(
        claim_batch_job_index_slots(&pool, schema).await,
        Vec::<i32>::new()
    );
    assert_eq!(
        schema_versions().await,
        versions_before,
        "the patch is versionless"
    );

    let job = store
        .load_job(&pool, second[0].job.id)
        .await
        .unwrap()
        .expect("claim in the unindexed slot stays visible");
    assert_eq!(job.state, JobState::Running);
    store
        .complete_runtime_batch(&pool, &second)
        .await
        .expect("complete the claim in the unindexed slot");
    match store.rotate_claims(&pool).await.expect("rotate claim ring") {
        RotateOutcome::Rotated { slot, .. } => assert_eq!(slot, 0),
        other => panic!("expected claim ring rotation to slot 0, got {other:?}"),
    }
    match prune_ring_retrying_blocked(&store, &pool, PruneRing::Claim, 1).await {
        PruneOutcome::Pruned { slot, .. } => assert_eq!(slot, 1),
        other => panic!("unexpected claim prune outcome: {other:?}"),
    }
    assert_eq!(
        claim_batch_job_index_slots(&pool, schema).await,
        vec![1],
        "claim prune indexes the slot it truncates"
    );
    for job_id in job_ids {
        let job = store.load_job(&pool, job_id).await.unwrap().unwrap();
        assert_eq!(job.state, JobState::Completed);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_queue_storage_cursor_advance_requires_claim_evidence() {
    cursor_advance_requires_claim_evidence(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_queue_storage_legacy_cursor_advance_requires_claim_evidence() {
    cursor_advance_requires_claim_evidence(false).await;
}

async fn cursor_advance_requires_claim_evidence(receipts: bool) {
    let (_db_guard, pool) = setup_pool(10).await;
    let schema = "awa_qs_cursor_claim_evidence";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            lease_claim_receipts: receipts,
            ..Default::default()
        },
    )
    .await;
    let queue = "qs_cursor_claim_evidence";

    store
        .enqueue_batch(&pool, queue, 2, 1)
        .await
        .expect("failed to enqueue job");
    let claimed = store
        .claim_runtime_batch(&pool, queue, 1, Duration::from_secs(30))
        .await
        .expect("failed to claim job")
        .into_iter()
        .next()
        .expect("missing claimed job");
    let claim = claimed.claim.clone();
    assert_eq!(claim.receipt_id.is_some(), receipts);
    assert_eq!(
        claim_cursor_for(&pool, &store, queue, claim.priority, claim.enqueue_shard).await,
        claim.lane_seq + 1,
        "a recorded claim advances the cursor past its row"
    );

    // A committed claim with a lost cursor advance remains spent. Replaying
    // the real production advance repairs its cursor without emitting twice.
    sqlx::query(&format!(
        "SELECT setval(format('%I.%I', $1::text, seq_name)::regclass, $3, false)
         FROM {schema}.queue_claim_heads WHERE queue = $2"
    ))
    .bind(schema)
    .bind(queue)
    .bind(claim.lane_seq)
    .execute(&pool)
    .await
    .unwrap();
    store
        .replay_claim_cursor_advance(&pool, &claimed)
        .await
        .unwrap();
    assert_eq!(
        claim_cursor_for(&pool, &store, queue, claim.priority, claim.enqueue_shard).await,
        claim.lane_seq + 1,
        "committed evidence permits the replay"
    );

    // A server that never received the claim (e.g. a standby promoted before
    // the asynchronously committed claim replicated): no claim rows, and the
    // cursor still at the claimed row.
    for table in [
        "ready_claim_attempt_batches",
        "lease_claim_batches",
        "lease_claims",
        "leases",
    ] {
        sqlx::query(&format!("DELETE FROM {schema}.{table} WHERE queue = $1"))
            .bind(queue)
            .execute(&pool)
            .await
            .expect("failed to remove claim evidence");
    }
    sqlx::query(&format!(
        "SELECT setval(format('%I.%I', $1::text, seq_name)::regclass, $3, false)
         FROM {schema}.queue_claim_heads
         WHERE queue = $2"
    ))
    .bind(schema)
    .bind(queue)
    .bind(claim.lane_seq)
    .execute(&pool)
    .await
    .expect("failed to rewind claim cursor");

    store
        .replay_claim_cursor_advance(&pool, &claimed)
        .await
        .expect("cursor advance should not fail");
    assert_eq!(
        claim_cursor_for(&pool, &store, queue, claim.priority, claim.enqueue_shard).await,
        claim.lane_seq,
        "the cursor must not move past a row whose claim is not recorded"
    );

    let reclaimed = store
        .claim_runtime_batch(&pool, queue, 1, Duration::from_secs(30))
        .await
        .expect("failed to reclaim job");
    assert_eq!(
        reclaimed.iter().map(|job| job.job.id).collect::<Vec<_>>(),
        vec![claimed.job.id],
        "the job whose claim was lost stays claimable"
    );
}

/// Children of one sealed slot of each ring, as prune locks them.
fn sealed_slot_children(schema: &str, queue_slot: usize, claim_slot: usize) -> Vec<String> {
    let mut children: Vec<String> = [
        "ready_entries",
        "ready_claim_attempt_batches",
        "done_entries",
        "ready_tombstones",
        "ready_segments",
        "receipt_completion_batches",
        "receipt_completion_tombstones",
        "queue_terminal_count_deltas",
    ]
    .iter()
    .map(|table| format!("{schema}.{table}_{queue_slot}"))
    .collect();
    children.extend(
        [
            "lease_claims",
            "lease_claim_batches",
            "lease_claim_closures",
            "lease_claim_closure_batches",
        ]
        .iter()
        .map(|table| format!("{schema}.{table}_{claim_slot}")),
    );
    children
}

/// Runs `operation` while another session holds `ACCESS EXCLUSIVE` on
/// `locked`, and records its name if it had not finished after two seconds.
/// The lock is then released and the same operation is left to finish, so
/// later steps have its result.
async fn run_against_locked_children<T, F, Fut>(
    pool: &sqlx::PgPool,
    locked: &[String],
    blocked: &mut Vec<&'static str>,
    name: &'static str,
    operation: F,
) -> T
where
    F: FnOnce() -> Fut,
    Fut: std::future::Future<Output = T>,
{
    if locked.is_empty() {
        return operation().await;
    }
    let mut holder = pool.begin().await.expect("begin lock holder");
    sqlx::query(&format!(
        "LOCK TABLE {} IN {} MODE",
        locked.join(", "),
        std::env::var("AWA_AUDIT_LOCK_MODE").unwrap_or_else(|_| "ACCESS EXCLUSIVE".into())
    ))
    .execute(holder.as_mut())
    .await
    .expect("lock the sealed slot's children");
    let operation = operation();
    tokio::pin!(operation);
    match tokio::time::timeout(Duration::from_secs(2), &mut operation).await {
        Ok(value) => {
            holder.rollback().await.expect("release the sealed slot");
            value
        }
        Err(_) => {
            blocked.push(name);
            if std::env::var("AWA_AUDIT_SEALED_LOCKS").is_ok() {
                let waiting: Vec<(String, String, String)> = sqlx::query_as(
                    "SELECT l.mode, l.relation::regclass::text, left(regexp_replace(a.query, '\\s+', ' ', 'g'), 150)
                     FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid
                     WHERE NOT l.granted AND l.locktype = 'relation'",
                )
                .fetch_all(holder.as_mut())
                .await
                .expect("read waiting locks");
                for (mode, relation, query) in waiting {
                    eprintln!("WAIT {name}: {mode} on {relation} :: {query}");
                }
            }
            holder.rollback().await.expect("release the sealed slot");
            operation.await
        }
    }
}

/// Readers of the ring parents hold `ACCESS SHARE` on every child, sealed
/// slots included. When several of them overlap there is never a moment with
/// no holder, so a prune that only ever waits its base lock timeout cannot
/// win (#721). Each reader here holds the lock for 40 ms and four of them are
/// staggered 10 ms apart. They take the children in the order a claim and a
/// heartbeat do, so one that arrives while prune waits holds nothing prune
/// still needs.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn test_prune_wins_against_overlapping_short_readers() {
    let (_db_guard, pool) = setup_pool(12).await;
    let schema = "awa_qs_prune_overlapping_readers";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            claim_slot_count: 4,
            ..Default::default()
        },
    )
    .await;
    let queue = "qs_prune_overlapping_readers";

    store.enqueue_batch(&pool, queue, 2, 4).await.unwrap();
    let finished = store
        .claim_runtime_batch(&pool, queue, 4, Duration::from_secs(30))
        .await
        .unwrap();
    assert_eq!(finished.len(), 4);
    store
        .complete_runtime_batch(&pool, &finished)
        .await
        .unwrap();
    assert!(matches!(
        store.rotate(&pool).await.unwrap(),
        RotateOutcome::Rotated { slot: 1, .. }
    ));
    assert!(matches!(
        store.rotate_claims(&pool).await.unwrap(),
        RotateOutcome::Rotated { slot: 1, .. }
    ));

    let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let mut readers = Vec::new();
    for reader in 0..4u64 {
        let pool = pool.clone();
        let stop = stop.clone();
        let read = format!(
            "SELECT (SELECT count(*) FROM {schema}.ready_segments)
                  + (SELECT count(*) FROM {schema}.ready_entries)
                  + (SELECT count(*) FROM {schema}.ready_tombstones)
                  + (SELECT count(*) FROM {schema}.lease_claims)
                  + (SELECT count(*) FROM {schema}.lease_claim_closures)
             FROM pg_sleep(0.04)"
        );
        readers.push(tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(10 * reader)).await;
            let mut slowest = Duration::ZERO;
            while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                let started = Instant::now();
                let _: i64 = sqlx::query_scalar(&read)
                    .fetch_one(&pool)
                    .await
                    .expect("reader");
                slowest = slowest.max(started.elapsed());
            }
            slowest
        }));
    }
    tokio::time::sleep(Duration::from_millis(200)).await;

    let mut queue_outcomes = Vec::new();
    for _ in 0..5 {
        let outcome = store.prune_oldest(&pool, Duration::ZERO).await.unwrap();
        let pruned = matches!(outcome, PruneOutcome::Pruned { slot: 0, .. });
        queue_outcomes.push(outcome);
        if pruned {
            break;
        }
    }
    let mut claim_outcomes = Vec::new();
    for _ in 0..5 {
        let outcome = store.prune_oldest_claims(&pool).await.unwrap();
        let pruned = matches!(outcome, PruneOutcome::Pruned { slot: 0, .. });
        claim_outcomes.push(outcome);
        if pruned {
            break;
        }
    }

    stop.store(true, std::sync::atomic::Ordering::Relaxed);
    let mut slowest = Duration::ZERO;
    for reader in readers {
        slowest = slowest.max(reader.await.expect("reader task"));
    }

    assert!(
        matches!(
            queue_outcomes.last(),
            Some(PruneOutcome::Pruned { slot: 0, .. })
        ),
        "queue prune never won: {queue_outcomes:?}"
    );
    assert!(
        matches!(
            claim_outcomes.last(),
            Some(PruneOutcome::Pruned { slot: 0, .. })
        ),
        "claim prune never won: {claim_outcomes:?}"
    );
    // A reader waits at most one upgrade attempt, which is capped at 32
    // times the 10 ms lock timeout, on top of its own 40 ms.
    assert!(
        slowest < Duration::from_millis(1_000),
        "a reader stalled for {slowest:?} behind prune"
    );
}

/// A claim that writes a lease directly touches no child of the queue slot
/// it claims from, so freezing the slot's writers does not wait for it. If
/// it read its ready row before the freeze and commits while prune waits to
/// upgrade its lock, only the gates after the upgrade can see the lease.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_queue_prune_sees_a_lease_committed_while_it_waits_to_truncate() {
    let (_db_guard, pool) = setup_pool(6).await;
    let schema = "awa_qs_prune_late_lease";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            claim_slot_count: 4,
            ..Default::default()
        },
    )
    .await;
    let store = Arc::new(store);
    let queue = "qs_prune_late_lease";

    store.enqueue_batch(&pool, queue, 2, 2).await.unwrap();
    let finished = store
        .claim_runtime_batch(&pool, queue, 2, Duration::from_secs(30))
        .await
        .unwrap();
    store
        .complete_runtime_batch(&pool, &finished)
        .await
        .unwrap();
    assert!(matches!(
        store.rotate(&pool).await.unwrap(),
        RotateOutcome::Rotated { slot: 1, .. }
    ));
    let generation: i64 = sqlx::query_scalar(&format!(
        "SELECT generation FROM {schema}.queue_ring_slots WHERE slot = 0"
    ))
    .fetch_one(&pool)
    .await
    .unwrap();

    let mut claimer = pool.begin().await.unwrap();
    let _: i64 = sqlx::query_scalar(&format!("SELECT count(*) FROM {schema}.ready_entries_0"))
        .fetch_one(claimer.as_mut())
        .await
        .unwrap();
    sqlx::query(&format!(
        "INSERT INTO {schema}.leases
             (lease_slot, lease_generation, ready_slot, ready_generation,
              job_id, queue, priority, lane_seq)
         VALUES (0, 0, 0, $1, 9000001, $2, 2, 9000001)"
    ))
    .bind(generation)
    .bind(queue)
    .execute(claimer.as_mut())
    .await
    .unwrap();

    let prune = {
        let store = store.clone();
        let pool = pool.clone();
        tokio::spawn(async move { store.prune_oldest(&pool, Duration::ZERO).await })
    };
    tokio::time::sleep(Duration::from_millis(60)).await;
    claimer.commit().await.unwrap();

    let outcome = prune.await.expect("prune task").unwrap();
    assert!(
        matches!(
            outcome,
            PruneOutcome::SkippedActive {
                slot: 0,
                reason: SkipReason::QueueActiveLeases,
                ..
            }
        ),
        "prune truncated or missed a slot with a live lease: {outcome:?}"
    );
    let ready_rows: i64 =
        sqlx::query_scalar(&format!("SELECT count(*) FROM {schema}.ready_entries_0"))
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(ready_rows, 2, "the skipped prune left the slot intact");
}

/// Heartbeat, retry, fail and snooze read `lease_claims` and then update it
/// in one transaction, which locks every claim partition for reading and then
/// for writing. Claim prune must neither fail nor cancel such a transaction
/// when the write arrives while it is pruning a sealed slot.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_claim_prune_does_not_deadlock_with_a_read_then_write_transaction() {
    let (_db_guard, pool) = setup_pool(6).await;
    let schema = "awa_qs_claim_prune_read_write";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            claim_slot_count: 4,
            ..Default::default()
        },
    )
    .await;
    let store = Arc::new(store);
    let queue = "qs_claim_prune_read_write";

    store.enqueue_batch(&pool, queue, 2, 2).await.unwrap();
    let finished = store
        .claim_runtime_batch(&pool, queue, 2, Duration::from_secs(30))
        .await
        .unwrap();
    store
        .complete_runtime_batch(&pool, &finished)
        .await
        .unwrap();
    assert!(matches!(
        store.rotate_claims(&pool).await.unwrap(),
        RotateOutcome::Rotated { slot: 1, .. }
    ));

    let mut writer = pool.begin().await.unwrap();
    sqlx::query(&format!(
        "LOCK TABLE {schema}.lease_claims_0 IN ROW SHARE MODE"
    ))
    .execute(writer.as_mut())
    .await
    .unwrap();

    let prune = {
        let store = store.clone();
        let pool = pool.clone();
        tokio::spawn(async move { store.prune_oldest_claims(&pool).await })
    };
    tokio::time::sleep(Duration::from_millis(30)).await;
    sqlx::query(&format!(
        "LOCK TABLE {schema}.lease_claims_0 IN ROW EXCLUSIVE MODE"
    ))
    .execute(writer.as_mut())
    .await
    .expect("the writer must not be cancelled or time out behind prune");
    tokio::time::sleep(Duration::from_millis(30)).await;
    writer.commit().await.unwrap();

    let outcome = prune
        .await
        .expect("prune task")
        .expect("claim prune must not fail on a deadlock");
    assert!(
        matches!(outcome, PruneOutcome::Pruned { slot: 0, .. }),
        "claim prune should win once the writer commits, got {outcome:?}"
    );
}

/// Rescue takes its table locks on a claim slot's partitions and then locks
/// the slot's `claim_ring_slots` row for its cursor. Claim prune must not
/// hold that row while it waits for the partitions, or the two deadlock.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_claim_prune_does_not_hold_the_slot_row_while_it_waits_for_partitions() {
    let (_db_guard, pool) = setup_pool(6).await;
    let schema = "awa_qs_claim_prune_slot_row";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            claim_slot_count: 4,
            ..Default::default()
        },
    )
    .await;
    let store = Arc::new(store);
    let queue = "qs_claim_prune_slot_row";

    store.enqueue_batch(&pool, queue, 2, 2).await.unwrap();
    let finished = store
        .claim_runtime_batch(&pool, queue, 2, Duration::from_secs(30))
        .await
        .unwrap();
    store
        .complete_runtime_batch(&pool, &finished)
        .await
        .unwrap();
    assert!(matches!(
        store.rotate_claims(&pool).await.unwrap(),
        RotateOutcome::Rotated { slot: 1, .. }
    ));

    let mut rescue = pool.begin().await.unwrap();
    sqlx::query(&format!(
        "LOCK TABLE {schema}.lease_claims_0 IN ACCESS SHARE MODE"
    ))
    .execute(rescue.as_mut())
    .await
    .unwrap();

    let prune = {
        let store = store.clone();
        let pool = pool.clone();
        tokio::spawn(async move { store.prune_oldest_claims(&pool).await })
    };
    tokio::time::sleep(Duration::from_millis(30)).await;
    let started = Instant::now();
    sqlx::query(&format!(
        "SELECT slot FROM {schema}.claim_ring_slots WHERE slot = 0 FOR UPDATE"
    ))
    .execute(rescue.as_mut())
    .await
    .expect("lock the slot row");
    let row_wait = started.elapsed();
    tokio::time::sleep(Duration::from_millis(30)).await;
    rescue.commit().await.unwrap();

    let outcome = prune.await.expect("prune task").expect("claim prune");
    assert!(
        row_wait < Duration::from_millis(200),
        "the slot row lock waited {row_wait:?} behind claim prune"
    );
    assert!(
        matches!(outcome, PruneOutcome::Pruned { slot: 0, .. }),
        "claim prune should win once rescue commits, got {outcome:?}"
    );
}

/// Prune takes `ACCESS EXCLUSIVE` on the children of a sealed slot. Live
/// traffic works in the current slot, so it must not need a lock on any
/// sealed child (#721).
///
/// Set `AWA_AUDIT_SEALED_LOCKS` to lock one child at a time and print which
/// operations wait on it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "fails until the hot paths address slot children directly (#721)"]
async fn test_hot_paths_do_not_lock_sealed_slot_children() {
    let (_db_guard, pool) = setup_pool(10).await;
    let schema = "awa_qs_sealed_slot_locks";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: schema.to_string(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            claim_slot_count: 4,
            ..Default::default()
        },
    )
    .await;
    let queue = "qs_sealed_slot_locks";

    // Work that starts and finishes in slot 0 of the queue and claim rings.
    store.enqueue_batch(&pool, queue, 2, 2).await.unwrap();
    let finished = store
        .claim_runtime_batch(&pool, queue, 2, Duration::from_secs(30))
        .await
        .unwrap();
    assert_eq!(finished.len(), 2);
    store
        .complete_runtime_batch(&pool, &finished)
        .await
        .unwrap();
    assert!(matches!(
        store.rotate(&pool).await.unwrap(),
        RotateOutcome::Rotated { slot: 1, .. }
    ));
    assert!(matches!(
        store.rotate_claims(&pool).await.unwrap(),
        RotateOutcome::Rotated { slot: 1, .. }
    ));

    let all_locked = sealed_slot_children(schema, 0, 0);
    let audit = std::env::var("AWA_AUDIT_SEALED_LOCKS").is_ok();
    // Plans are cached per session and change shape after five executions,
    // so the traffic runs on one connection and is warmed up unlocked first.
    let mut lock_sets: Vec<Vec<String>> = vec![Vec::new(); 8];
    let audit_mode = std::env::var("AWA_AUDIT_SEALED_LOCKS").unwrap_or_default();
    if audit && audit_mode != "all" && audit_mode != "1" {
        // A comma-separated list of name fragments locks the matching
        // children together, which shows the one an operation takes first.
        lock_sets.push(
            all_locked
                .iter()
                .filter(|child| audit_mode.split(',').any(|part| child.contains(part)))
                .cloned()
                .collect(),
        );
    } else if audit && audit_mode != "all" {
        lock_sets.extend(all_locked.iter().map(|child| vec![child.clone()]));
    } else {
        lock_sets.push(all_locked.clone());
    }
    let holder_pool = pool.clone();
    let pool = PgPoolOptions::new()
        .max_connections(1)
        .connect_with((*pool.connect_options()).clone())
        .await
        .expect("single-connection traffic pool");
    let mut all_blocked = Vec::new();
    for locked in &lock_sets {
        let locked = locked.clone();
        let mut blocked = Vec::new();

        run_against_locked_children(&holder_pool, &locked, &mut blocked, "enqueue", || async {
            store.enqueue_batch(&pool, queue, 2, 8).await.unwrap()
        })
        .await;

        let deadline_claims = run_against_locked_children(
            &holder_pool,
            &locked,
            &mut blocked,
            "claim (deadline)",
            || async {
                store
                    .claim_runtime_batch(&pool, queue, 4, Duration::from_secs(30))
                    .await
                    .unwrap()
            },
        )
        .await;
        assert_eq!(deadline_claims.len(), 4);
        let pairs: Vec<(i64, i64)> = deadline_claims
            .iter()
            .map(|job| (job.job.id, job.job.run_lease))
            .collect();
        run_against_locked_children(&holder_pool, &locked, &mut blocked, "heartbeat", || async {
            store.heartbeat_batch(&pool, &pairs).await.unwrap()
        })
        .await;
        run_against_locked_children(
            &holder_pool,
            &locked,
            &mut blocked,
            "complete (deadline)",
            || async {
                store
                    .complete_runtime_batch(&pool, &deadline_claims[..1])
                    .await
                    .unwrap()
            },
        )
        .await;
        run_against_locked_children(&holder_pool, &locked, &mut blocked, "retry", || async {
            store
                .retry_after(
                    &pool,
                    deadline_claims[1].job.id,
                    deadline_claims[1].job.run_lease,
                    Duration::from_secs(60),
                    None,
                )
                .await
                .unwrap()
        })
        .await;
        run_against_locked_children(&holder_pool, &locked, &mut blocked, "fail", || async {
            store
                .fail_terminal(
                    &pool,
                    deadline_claims[2].job.id,
                    deadline_claims[2].job.run_lease,
                    "boom",
                    None,
                )
                .await
                .unwrap()
        })
        .await;
        run_against_locked_children(&holder_pool, &locked, &mut blocked, "snooze", || async {
            store
                .snooze(
                    &pool,
                    deadline_claims[3].job.id,
                    deadline_claims[3].job.run_lease,
                    Duration::from_secs(60),
                    None,
                )
                .await
                .unwrap()
        })
        .await;

        let compact_claims = run_against_locked_children(
            &holder_pool,
            &locked,
            &mut blocked,
            "claim (compact)",
            || async {
                store
                    .claim_runtime_batch(&pool, queue, 4, Duration::ZERO)
                    .await
                    .unwrap()
            },
        )
        .await;
        assert_eq!(compact_claims.len(), 4);
        let refs: Vec<_> = compact_claims
            .iter()
            .map(|job| {
                awa::model::queue_storage::ClaimHeartbeatRef::from_claim(
                    job.job.id,
                    job.job.run_lease,
                    &job.claim,
                )
                .expect("compact claim identity")
            })
            .collect();
        run_against_locked_children(
            &holder_pool,
            &locked,
            &mut blocked,
            "heartbeat (compact)",
            || async { store.heartbeat_claims_batch(&pool, &refs).await.unwrap() },
        )
        .await;
        run_against_locked_children(
            &holder_pool,
            &locked,
            &mut blocked,
            "complete (compact)",
            || async {
                store
                    .complete_runtime_batch(&pool, &compact_claims)
                    .await
                    .unwrap()
            },
        )
        .await;

        if audit {
            eprintln!("AUDIT {} => {blocked:?}", locked.join(","));
        }
        all_blocked.extend(blocked);
    }

    assert!(
        all_blocked.is_empty(),
        "hot paths waited on a sealed slot's children: {all_blocked:?}"
    );
}

/// Relfilenode, heap size and total size of each named relation.
async fn child_storage(pool: &sqlx::PgPool, relations: &[String]) -> Vec<(String, i64, i64, i64)> {
    let mut rows = Vec::with_capacity(relations.len());
    for relation in relations {
        let (filenode, heap, total): (i64, i64, i64) = sqlx::query_as(
            "SELECT pg_relation_filenode($1::regclass)::bigint,
                    pg_relation_size($1::regclass),
                    pg_total_relation_size($1::regclass)",
        )
        .bind(relation)
        .fetch_one(pool)
        .await
        .expect("read child storage");
        rows.push((relation.clone(), filenode, heap, total));
    }
    rows
}

fn queue_slot_children(schema: &str, slot: usize) -> Vec<String> {
    [
        "ready_segments",
        "done_entries",
        "ready_entries",
        "ready_claim_attempt_batches",
        "ready_tombstones",
        "receipt_completion_batches",
        "receipt_completion_tombstones",
        "queue_terminal_count_deltas",
    ]
    .iter()
    .map(|table| format!("{schema}.{table}_{slot}"))
    .collect()
}

fn claim_slot_children(schema: &str, slot: usize) -> Vec<String> {
    [
        "lease_claims",
        "lease_claim_batches",
        "lease_claim_closures",
        "lease_claim_closure_batches",
    ]
    .iter()
    .map(|table| format!("{schema}.{table}_{slot}"))
    .collect()
}

/// Queue and claim prune truncate only the children of the sealed slot that
/// hold storage beyond an empty table's metadata. Every child is empty
/// afterwards, children that never held a row keep their relfilenode, and the
/// slot is reused cleanly once the ring wraps.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_prune_truncates_only_ring_children_that_hold_rows() {
    let (_db_guard, pool) = setup_pool(8).await;
    let schema = "awa_qs_prune_used_children";
    let queue = "prune_used_children";
    let store = create_store_with_config(
        &pool,
        QueueStorageConfig {
            schema: schema.into(),
            queue_slot_count: 4,
            lease_slot_count: 2,
            claim_slot_count: 2,
            lease_claim_receipts: true,
            ..Default::default()
        },
    )
    .await;
    let children: Vec<String> = queue_slot_children(schema, 0)
        .into_iter()
        .chain(claim_slot_children(schema, 0))
        .collect();
    let fresh = child_storage(&pool, &children).await;
    assert!(fresh.iter().all(|(_, _, heap, _)| *heap == 0));

    store.enqueue_batch(&pool, queue, 2, 40).await.unwrap();
    let claimed = store
        .claim_runtime_batch(&pool, queue, 40, Duration::from_secs(60))
        .await
        .unwrap();
    assert_eq!(claimed.len(), 40);
    assert_eq!(
        store
            .complete_runtime_batch(&pool, &claimed)
            .await
            .unwrap()
            .len(),
        40
    );
    let used = child_storage(&pool, &children).await;

    assert!(matches!(
        store.rotate(&pool).await.unwrap(),
        RotateOutcome::Rotated { slot: 1, .. }
    ));
    assert!(matches!(
        store.rotate_claims(&pool).await.unwrap(),
        RotateOutcome::Rotated { slot: 1, .. }
    ));
    let pruned = prune_retrying_blocked(&store, &pool, Duration::ZERO, 0).await;
    assert!(
        matches!(pruned, PruneOutcome::Pruned { slot: 0, .. }),
        "{pruned:?}"
    );
    let pruned = prune_ring_retrying_blocked(&store, &pool, PruneRing::Claim, 0).await;
    assert!(
        matches!(pruned, PruneOutcome::Pruned { slot: 0, .. }),
        "{pruned:?}"
    );
    let after = child_storage(&pool, &children).await;

    let mut truncated = 0;
    let mut kept = 0;
    for ((fresh, used), after) in fresh.iter().zip(&used).zip(&after) {
        let relation = &fresh.0;
        let rows: i64 = sqlx::query_scalar(&format!("SELECT count(*) FROM {relation}"))
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(rows, 0, "{relation} keeps rows after prune");
        assert_eq!(after.2, 0, "{relation} keeps heap pages after prune");
        // Any page of an index method other than btree, GiST or BRIN (the
        // GIN index on claim batches) counts as storage to reclaim.
        let other_index_method: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM pg_index i
             JOIN pg_class c ON c.oid = i.indexrelid
             JOIN pg_am am ON am.oid = c.relam
             WHERE i.indrelid = $1::regclass AND am.amname NOT IN ('btree', 'gist', 'brin'))",
        )
        .bind(relation)
        .fetch_one(&pool)
        .await
        .unwrap();
        if used.2 > 0 {
            assert_ne!(
                after.1, used.1,
                "{relation} held rows but was not truncated"
            );
            truncated += 1;
        } else if used.3 == fresh.3 && !other_index_method {
            assert_eq!(
                after.1, used.1,
                "{relation} never held a row but was truncated"
            );
            kept += 1;
        }
    }
    assert!(
        truncated >= 3,
        "expected ready, receipt and claim batch children with rows: {used:?}"
    );
    assert!(
        kept >= 3,
        "expected unused children to be skipped: {used:?}"
    );

    // Wrap both rings back onto slot 0 and use it again.
    for expected in [2, 3, 0] {
        let rotated = store.rotate(&pool).await.unwrap();
        assert!(
            matches!(rotated, RotateOutcome::Rotated { slot, .. } if slot == expected),
            "{rotated:?}"
        );
    }
    assert!(matches!(
        store.rotate_claims(&pool).await.unwrap(),
        RotateOutcome::Rotated { slot: 0, .. }
    ));
    store.enqueue_batch(&pool, queue, 2, 7).await.unwrap();
    let claimed = store
        .claim_runtime_batch(&pool, queue, 40, Duration::from_secs(60))
        .await
        .unwrap();
    assert_eq!(claimed.len(), 7, "only the new jobs are claimable");
    assert_eq!(
        store
            .complete_runtime_batch(&pool, &claimed)
            .await
            .unwrap()
            .len(),
        7
    );
    let generations: Vec<i64> = sqlx::query_scalar(&format!(
        "SELECT DISTINCT ready_generation FROM {schema}.ready_entries_0"
    ))
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(generations, vec![4], "slot 0 holds only its new generation");
    let completed: i64 = sqlx::query_scalar(&format!(
        "SELECT COALESCE(sum(cardinality(job_ids)), 0)::bigint
         FROM {schema}.receipt_completion_batches_0"
    ))
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(completed, 7);
}

/// A child whose rows were deleted and vacuumed away can keep a zero-byte heap
/// with expanded indexes; prune still truncates it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_prune_truncates_a_vacuumed_child_with_expanded_indexes() {
    let (_db_guard, pool) = setup_pool(8).await;
    let schema = "awa_qs_prune_vacuumed_child";
    let queue = "prune_vacuumed_child";
    let store = create_store(&pool, schema).await;
    let done_child = format!("{schema}.done_entries_0");
    let fresh = child_storage(&pool, std::slice::from_ref(&done_child)).await[0].clone();

    store.enqueue_batch(&pool, queue, 2, 500).await.unwrap();
    let claimed = store
        .claim_runtime_batch(&pool, queue, 500, Duration::from_secs(60))
        .await
        .unwrap();
    assert_eq!(claimed.len(), 500);
    store.complete_runtime_batch(&pool, &claimed).await.unwrap();
    sqlx::raw_sql(&format!("DELETE FROM {done_child}"))
        .execute(&pool)
        .await
        .unwrap();
    let deadline = Instant::now() + ci_timing::scaled_timeout(Duration::from_secs(30));
    let vacuumed = loop {
        sqlx::raw_sql(&format!("VACUUM (TRUNCATE TRUE) {done_child}"))
            .execute(&pool)
            .await
            .unwrap();
        let storage = child_storage(&pool, std::slice::from_ref(&done_child)).await[0].clone();
        if storage.2 == 0 {
            break storage;
        }
        assert!(
            Instant::now() < deadline,
            "VACUUM never returned every heap page: {storage:?}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    assert!(vacuumed.3 > fresh.3, "the indexes keep their pages");

    assert!(matches!(
        store.rotate(&pool).await.unwrap(),
        RotateOutcome::Rotated { slot: 1, .. }
    ));
    let pruned = prune_retrying_blocked(&store, &pool, Duration::ZERO, 0).await;
    assert!(
        matches!(pruned, PruneOutcome::Pruned { slot: 0, .. }),
        "{pruned:?}"
    );
    let reclaimed = child_storage(&pool, std::slice::from_ref(&done_child)).await[0].clone();
    assert_ne!(reclaimed.1, vacuumed.1, "the vacuumed child is truncated");
    assert_eq!(reclaimed.3, fresh.3, "its indexes are back to empty");
}

#[tokio::test]
async fn test_prune_brin_fsm_baseline_follows_block_size() {
    let (_db_guard, pool) = setup_pool(2).await;
    // Equality is empty metadata; one more FSM page is reclaimable.
    let rows: Vec<(i64, bool, bool)> = sqlx::query_as(&format!(
        "WITH samples(block_size, empty_pages) AS (
             VALUES (1024::bigint, 4), (2048, 4), (4096, 3), (8192, 3), (16384, 3), (32768, 3)
         )
         SELECT block_size,
                empty_pages * block_size > block_size * ({depth}) AS empty_is_used,
                (empty_pages + 1) * block_size > block_size * ({depth}) AS extra_is_used
         FROM samples ORDER BY block_size",
        depth = storage_footprint_sql::brin_fsm_empty_pages_sql!(),
    ))
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(rows.len(), 6);
    for (block_size, empty_is_used, extra_is_used) in rows {
        assert!(
            !empty_is_used,
            "empty BRIN metadata at block_size={block_size}"
        );
        assert!(
            extra_is_used,
            "one extra FSM page at block_size={block_size}"
        );
    }
}

fn idle_gate_store_config(schema: &str) -> QueueStorageConfig {
    QueueStorageConfig {
        schema: schema.to_string(),
        queue_slot_count: 4,
        lease_slot_count: 2,
        claim_slot_count: 4,
        lease_claim_receipts: true,
        ..Default::default()
    }
}

/// `(current_slot, generation)` of the `queue`, `lease` or `claim` ring.
async fn ring_cursor(pool: &sqlx::PgPool, schema: &str, ring: &str) -> (i32, i64) {
    sqlx::query_as::<_, (i32, i64)>(&format!(
        "SELECT current_slot, generation FROM {schema}.{ring}_ring_state WHERE singleton = TRUE"
    ))
    .fetch_one(pool)
    .await
    .expect("read ring state")
}

/// `ctid` and `xmin` of a ring-state singleton; any UPDATE or row lock that
/// writes the tuple changes one of them.
async fn ring_row_identity(pool: &sqlx::PgPool, schema: &str, table: &str) -> (String, String) {
    sqlx::query_as::<_, (String, String)>(&format!(
        "SELECT ctid::text, xmax::text || '/' || xmin::text FROM {schema}.{table}"
    ))
    .fetch_one(pool)
    .await
    .expect("read ring-state row identity")
}

async fn ring_slot_generations(pool: &sqlx::PgPool, schema: &str) -> Vec<(i32, i64)> {
    sqlx::query_as::<_, (i32, i64)>(&format!(
        "SELECT slot, generation FROM {schema}.queue_ring_slots ORDER BY slot"
    ))
    .fetch_all(pool)
    .await
    .expect("read queue ring slots")
}

/// The cursor every rotation path maintains: each ring's current slot is its
/// generation modulo the slot count, and the queue ring's current slot row
/// carries the current generation.
async fn assert_ring_cursors_consistent(
    pool: &sqlx::PgPool,
    schema: &str,
    config: &QueueStorageConfig,
    context: &str,
) {
    for (ring, slot_count) in [
        ("queue", config.queue_slot_count),
        ("lease", config.lease_slot_count),
        ("claim", config.claim_slot_count),
    ] {
        let (slot, generation) = ring_cursor(pool, schema, ring).await;
        assert_eq!(
            i64::from(slot),
            generation.rem_euclid(slot_count as i64),
            "{context}: {ring} ring cursor ({slot}, {generation}) left the rotation sequence"
        );
    }
    let (slot, generation) = ring_cursor(pool, schema, "queue").await;
    let slots = ring_slot_generations(pool, schema).await;
    assert!(
        slots.contains(&(slot, generation)),
        "{context}: queue_ring_slots {slots:?} does not record the current generation {generation} for slot {slot}"
    );
    for (other_slot, other_generation) in &slots {
        assert!(
            *other_generation <= generation,
            "{context}: slot {other_slot} has generation {other_generation} ahead of the cursor {generation}"
        );
    }
}

async fn ring_row_total(pool: &sqlx::PgPool, schema: &str) -> i64 {
    let mut total = 0;
    for table in [
        "ready_segments",
        "done_entries",
        "ready_entries",
        "ready_claim_attempt_batches",
        "ready_tombstones",
        "receipt_completion_batches",
        "receipt_completion_tombstones",
        "queue_terminal_count_deltas",
        "queue_terminal_live_counts",
        "leases",
        "lease_claims",
        "lease_claim_batches",
        "lease_claim_closures",
        "lease_claim_closure_batches",
    ] {
        let (rows,): (i64,) = sqlx::query_as(&format!("SELECT count(*) FROM {schema}.{table}"))
            .fetch_one(pool)
            .await
            .expect("count ring rows");
        total += rows;
    }
    total
}

async fn prune_all_rings(store: &QueueStorage, pool: &sqlx::PgPool) {
    store
        .prune_oldest(pool, Duration::ZERO)
        .await
        .expect("prune queue ring");
    store
        .prune_oldest_leases(pool)
        .await
        .expect("prune lease ring");
    store
        .prune_oldest_claims(pool)
        .await
        .expect("prune claim ring");
}

async fn gated_rotate_all(store: &QueueStorage, pool: &sqlx::PgPool) -> [GatedRotateOutcome; 3] {
    [
        store
            .rotate_if_active(pool)
            .await
            .expect("gated queue rotate"),
        store
            .rotate_leases_if_active(pool)
            .await
            .expect("gated lease rotate"),
        store
            .rotate_claims_if_active(pool)
            .await
            .expect("gated claim rotate"),
    ]
}

async fn ungated_rotate_all(store: &QueueStorage, pool: &sqlx::PgPool) -> [RotateOutcome; 3] {
    [
        store.rotate(pool).await.expect("queue rotate"),
        store.rotate_leases(pool).await.expect("lease rotate"),
        store.rotate_claims(pool).await.expect("claim rotate"),
    ]
}

/// Rotate and prune with the gated paths until every ring reports
/// `SkippedIdle`, the way the maintenance leader converges on a quiet queue.
async fn drain_rings_until_idle(store: &QueueStorage, pool: &sqlx::PgPool) {
    let deadline = Instant::now() + ci_timing::scaled_timeout(Duration::from_secs(20));
    loop {
        let outcomes = gated_rotate_all(store, pool).await;
        if outcomes
            .iter()
            .all(|outcome| matches!(outcome, GatedRotateOutcome::SkippedIdle { .. }))
        {
            return;
        }
        assert!(
            Instant::now() < deadline,
            "rings did not drain to idle; last outcomes {outcomes:?}"
        );
        prune_all_rings(store, pool).await;
    }
}

/// Rotation of an empty ring is skipped without locking or writing its
/// ring-state row, and the matching prune has nothing to reclaim.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_idle_ring_rotation_skips_without_ring_state_churn() {
    let (_db_guard, pool) = setup_pool(4).await;
    let schema = "awa_qs_idle_rotation_skip";
    let store = create_store_with_config(&pool, idle_gate_store_config(schema)).await;

    let cursors_before = [
        ring_cursor(&pool, schema, "queue").await,
        ring_cursor(&pool, schema, "lease").await,
        ring_cursor(&pool, schema, "claim").await,
    ];
    let rows_before = [
        ring_row_identity(&pool, schema, "queue_ring_state").await,
        ring_row_identity(&pool, schema, "lease_ring_state").await,
        ring_row_identity(&pool, schema, "claim_ring_state").await,
    ];
    let slots_before = ring_slot_generations(&pool, schema).await;

    for round in 0..25 {
        let outcomes = gated_rotate_all(&store, &pool).await;
        for (outcome, (slot, generation)) in outcomes.iter().zip(cursors_before) {
            assert_eq!(
                *outcome,
                GatedRotateOutcome::SkippedIdle { slot, generation },
                "round {round}: an empty ring must skip rotation at its current cursor"
            );
        }
    }

    assert_eq!(
        [
            ring_cursor(&pool, schema, "queue").await,
            ring_cursor(&pool, schema, "lease").await,
            ring_cursor(&pool, schema, "claim").await,
        ],
        cursors_before
    );
    assert_eq!(
        [
            ring_row_identity(&pool, schema, "queue_ring_state").await,
            ring_row_identity(&pool, schema, "lease_ring_state").await,
            ring_row_identity(&pool, schema, "claim_ring_state").await,
        ],
        rows_before,
        "an idle skip must not update or lock a ring-state row"
    );
    assert_eq!(ring_slot_generations(&pool, schema).await, slots_before);
}

/// A ring that holds rows rotates through the gate exactly as the ungated
/// rotation does.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_active_ring_rotation_proceeds_despite_idle_gate() {
    let (_db_guard, pool) = setup_pool(4).await;
    let schema = "awa_qs_active_rotation_proceeds";
    let queue = "qs_active_rotation_proceeds";
    let store = create_store_with_config(&pool, idle_gate_store_config(schema)).await;

    let job_id = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 371 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;
    assert_eq!(
        store.rotate_if_active(&pool).await.expect("rotate queue"),
        GatedRotateOutcome::Attempted(RotateOutcome::Rotated {
            slot: 1,
            generation: 1
        })
    );

    let claimed = store
        .claim_runtime_batch(&pool, queue, 1, Duration::ZERO)
        .await
        .expect("claim job");
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].job.id, job_id);
    store
        .register_callback(
            &pool,
            claimed[0].job.id,
            claimed[0].job.run_lease,
            Duration::from_secs(30),
        )
        .await
        .expect("register callback to materialize a lease");
    assert_eq!(lease_count(&pool, &store).await, 1);

    assert_eq!(
        store
            .rotate_leases_if_active(&pool)
            .await
            .expect("rotate leases"),
        GatedRotateOutcome::Attempted(RotateOutcome::Rotated {
            slot: 1,
            generation: 1
        })
    );
    assert_eq!(
        store
            .rotate_claims_if_active(&pool)
            .await
            .expect("rotate claims"),
        GatedRotateOutcome::Attempted(RotateOutcome::Rotated {
            slot: 1,
            generation: 1
        })
    );
}

/// The gate looks at every partition, not just the current slot: rows left in
/// sealed slots keep rotation going until prune has reclaimed them, because
/// prune only reclaims the oldest sealed slot and only rotation moves which
/// slot that is.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_idle_gate_holds_rotation_open_until_sealed_slots_reclaimed() {
    let (_db_guard, pool) = setup_pool(4).await;
    let schema = "awa_qs_idle_reclaim";
    let queue = "idle_reclaim_q";
    let store = create_store_with_config(&pool, idle_gate_store_config(schema)).await;

    for (slot, generation) in [(0_i32, 0_i64), (1, 1)] {
        sqlx::query(&format!(
            "INSERT INTO {schema}.done_entries (
                ready_slot, ready_generation, job_id, kind, queue, state,
                priority, attempt, run_lease, lane_seq, enqueue_shard,
                attempted_at, finalized_at, payload
            ) VALUES ($1, $2, $3, 'idle_reclaim_job', $4,
                      'completed'::awa.job_state, 2::smallint, 1::smallint,
                      1::bigint, $5::bigint, 0::smallint, now(), now(),
                      '{{}}'::jsonb)"
        ))
        .bind(slot)
        .bind(generation)
        .bind(8_000_000_i64 + i64::from(slot))
        .bind(queue)
        .bind(100_i64 + i64::from(slot))
        .execute(&pool)
        .await
        .expect("seed sealed done row");
    }
    sqlx::query(&format!(
        "UPDATE {schema}.queue_ring_slots SET generation = slot WHERE slot IN (1, 2)"
    ))
    .execute(&pool)
    .await
    .expect("seal slot 1 and open slot 2");
    sqlx::query(&format!(
        "UPDATE {schema}.queue_ring_state SET current_slot = 2, generation = 2 WHERE singleton = TRUE"
    ))
    .execute(&pool)
    .await
    .expect("advance cursor as two rotations would");

    let outcome = store.rotate_if_active(&pool).await.expect("rotate");
    assert!(
        matches!(outcome, GatedRotateOutcome::Attempted(_)),
        "rotation must stay live while sealed slots hold rows, got {outcome:?}"
    );
    let pruned = prune_retrying_blocked(&store, &pool, Duration::ZERO, 0).await;
    assert!(
        matches!(pruned, PruneOutcome::Pruned { slot: 0, .. }),
        "first prune should reclaim slot 0, got {pruned:?}"
    );
    let outcome = store.rotate_if_active(&pool).await.expect("rotate");
    assert!(
        matches!(outcome, GatedRotateOutcome::Attempted(_)),
        "rotation must stay live while slot 1 still holds rows, got {outcome:?}"
    );
    let pruned = prune_retrying_blocked(&store, &pool, Duration::ZERO, 1).await;
    assert!(
        matches!(pruned, PruneOutcome::Pruned { slot: 1, .. }),
        "second prune should reclaim slot 1, got {pruned:?}"
    );

    let cursor = ring_cursor(&pool, schema, "queue").await;
    for _ in 0..3 {
        assert_eq!(
            store.rotate_if_active(&pool).await.expect("rotate"),
            GatedRotateOutcome::SkippedIdle {
                slot: cursor.0,
                generation: cursor.1
            },
            "a fully reclaimed ring should skip rotation"
        );
    }
    assert_eq!(ring_cursor(&pool, schema, "queue").await, cursor);
}

/// A per-slot terminal counter left behind without its done rows keeps the
/// queue ring rotating, so prune reaches its slot and deletes it as it did
/// before the gate.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_idle_gate_keeps_rotating_until_orphan_terminal_counts_are_cleared() {
    let (_db_guard, pool) = setup_pool(4).await;
    let schema = "awa_qs_idle_orphan_counts";
    let config = idle_gate_store_config(schema);
    let store = create_store_with_config(&pool, config.clone()).await;

    for _ in 0..3 {
        assert!(matches!(
            store.rotate(&pool).await.expect("rotate"),
            RotateOutcome::Rotated { .. }
        ));
    }
    sqlx::query(&format!(
        "INSERT INTO {schema}.queue_terminal_live_counts \
             (ready_slot, queue, priority, enqueue_shard, live_terminal_count) \
         VALUES (1, 'orphan_counts_q', 2, 0, 1)"
    ))
    .execute(&pool)
    .await
    .expect("seed an orphan terminal counter for sealed slot 1");

    let outcome = store.rotate_if_active(&pool).await.expect("rotate");
    assert!(
        matches!(outcome, GatedRotateOutcome::Attempted(_)),
        "an orphan counter must keep the ring rotating, got {outcome:?}"
    );
    drain_rings_until_idle(&store, &pool).await;
    let (orphans,): (i64,) = sqlx::query_as(&format!(
        "SELECT count(*) FROM {schema}.queue_terminal_live_counts"
    ))
    .fetch_one(&pool)
    .await
    .expect("count live counters");
    assert_eq!(orphans, 0, "prune should have deleted the orphan counter");
    assert_ring_cursors_consistent(&pool, schema, &config, "after drain").await;
}

/// A ring that carried traffic keeps rotating until prune has reclaimed it,
/// then freezes; the first write after that rotates on the very next call.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_drained_ring_rotation_skips_after_prune_and_resumes_on_work() {
    let (_db_guard, pool) = setup_pool(4).await;
    let schema = "awa_qs_drained_rotation_skips";
    let queue = "qs_drained_rotation_skips";
    let config = idle_gate_store_config(schema);
    let store = create_store_with_config(&pool, config.clone()).await;

    let job_id = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 1 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;
    let claimed = store
        .claim_runtime_batch(&pool, queue, 1, Duration::ZERO)
        .await
        .expect("claim job");
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].job.id, job_id);
    store
        .complete_runtime_batch(&pool, &claimed)
        .await
        .expect("complete job");

    assert!(matches!(
        store.rotate_if_active(&pool).await.expect("rotate queue"),
        GatedRotateOutcome::Attempted(RotateOutcome::Rotated { slot: 1, .. })
    ));
    assert!(matches!(
        store
            .rotate_claims_if_active(&pool)
            .await
            .expect("rotate claims"),
        GatedRotateOutcome::Attempted(RotateOutcome::Rotated { slot: 1, .. })
    ));
    assert!(
        matches!(
            store
                .rotate_leases_if_active(&pool)
                .await
                .expect("rotate leases"),
            GatedRotateOutcome::SkippedIdle {
                slot: 0,
                generation: 0
            }
        ),
        "receipt-path traffic never writes a lease row"
    );

    drain_rings_until_idle(&store, &pool).await;
    assert_eq!(ring_row_total(&pool, schema).await, 0);
    assert_ring_cursors_consistent(&pool, schema, &config, "drained").await;

    let queue_cursor = ring_cursor(&pool, schema, "queue").await;
    let lease_cursor = ring_cursor(&pool, schema, "lease").await;
    let claim_cursor = ring_cursor(&pool, schema, "claim").await;
    for _ in 0..3 {
        let outcomes = gated_rotate_all(&store, &pool).await;
        assert_eq!(
            outcomes,
            [
                GatedRotateOutcome::SkippedIdle {
                    slot: queue_cursor.0,
                    generation: queue_cursor.1
                },
                GatedRotateOutcome::SkippedIdle {
                    slot: lease_cursor.0,
                    generation: lease_cursor.1
                },
                GatedRotateOutcome::SkippedIdle {
                    slot: claim_cursor.0,
                    generation: claim_cursor.1
                },
            ]
        );
        prune_all_rings(&store, &pool).await;
    }

    let revived = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 2 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;
    assert_eq!(
        store.rotate_if_active(&pool).await.expect("rotate queue"),
        GatedRotateOutcome::Attempted(RotateOutcome::Rotated {
            slot: (queue_cursor.0 + 1).rem_euclid(config.queue_slot_count as i32),
            generation: queue_cursor.1 + 1
        }),
        "the first enqueue after an idle period must un-idle the queue ring"
    );

    let claimed = store
        .claim_runtime_batch(&pool, queue, 1, Duration::ZERO)
        .await
        .expect("claim revived job");
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].job.id, revived);
    assert_eq!(
        store
            .rotate_claims_if_active(&pool)
            .await
            .expect("rotate claims"),
        GatedRotateOutcome::Attempted(RotateOutcome::Rotated {
            slot: (claim_cursor.0 + 1).rem_euclid(config.claim_slot_count as i32),
            generation: claim_cursor.1 + 1
        }),
        "the first claim after an idle period must un-idle the claim ring"
    );

    store
        .register_callback(
            &pool,
            claimed[0].job.id,
            claimed[0].job.run_lease,
            Duration::from_secs(30),
        )
        .await
        .expect("register callback to materialize a lease");
    assert_eq!(
        store
            .rotate_leases_if_active(&pool)
            .await
            .expect("rotate leases"),
        GatedRotateOutcome::Attempted(RotateOutcome::Rotated {
            slot: (lease_cursor.0 + 1).rem_euclid(config.lease_slot_count as i32),
            generation: lease_cursor.1 + 1
        }),
        "the first lease after an idle period must un-idle the lease ring"
    );
    assert_ring_cursors_consistent(&pool, schema, &config, "resumed").await;
}

/// A fleet mixing leaders that rotate idle rings (0.6.17 and earlier) with
/// leaders that skip them advances one consistent cursor per ring: either
/// kind of rotation can follow the other, prune reclaims everything both
/// leave behind, and jobs flow throughout.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_mixed_gated_and_ungated_rotation_keeps_ring_consistent() {
    let (_db_guard, pool) = setup_pool(4).await;
    let schema = "awa_qs_mixed_idle_gate";
    let queue = "qs_mixed_idle_gate";
    let config = idle_gate_store_config(schema);
    let store = create_store_with_config(&pool, config.clone()).await;

    let mut completed = Vec::new();
    for round in 0..24_i64 {
        let ungated = round % 3 != 1;
        let traffic = (round / 4) % 2 == 0;
        let mut in_flight = Vec::new();
        if traffic {
            enqueue_job(
                &pool,
                &store,
                &CompleteJob { id: round },
                InsertOpts {
                    queue: queue.to_string(),
                    ..Default::default()
                },
            )
            .await;
            in_flight = store
                .claim_runtime_batch(&pool, queue, 1, Duration::ZERO)
                .await
                .expect("claim");
            assert_eq!(
                in_flight.len(),
                1,
                "round {round}: the job must be claimable"
            );
            if round % 2 == 0 {
                store
                    .register_callback(
                        &pool,
                        in_flight[0].job.id,
                        in_flight[0].job.run_lease,
                        Duration::from_secs(30),
                    )
                    .await
                    .expect("register callback");
            }
        }

        let before = [
            ring_cursor(&pool, schema, "queue").await,
            ring_cursor(&pool, schema, "lease").await,
            ring_cursor(&pool, schema, "claim").await,
        ];
        if ungated {
            for (ring, outcome) in ["queue", "lease", "claim"]
                .into_iter()
                .zip(ungated_rotate_all(&store, &pool).await)
            {
                assert!(
                    matches!(
                        outcome,
                        RotateOutcome::Rotated { .. } | RotateOutcome::SkippedBusy { .. }
                    ),
                    "round {round}: {ring} ungated rotate returned {outcome:?}"
                );
            }
        } else {
            for (index, outcome) in gated_rotate_all(&store, &pool)
                .await
                .into_iter()
                .enumerate()
            {
                if let GatedRotateOutcome::SkippedIdle { slot, generation } = outcome {
                    assert_eq!(
                        (slot, generation),
                        before[index],
                        "round {round}: an idle skip must report the cursor it left"
                    );
                }
            }
        }

        if !in_flight.is_empty() {
            store
                .complete_runtime_batch(&pool, &in_flight)
                .await
                .expect("complete");
            completed.push(in_flight[0].job.id);
        }
        prune_all_rings(&store, &pool).await;
        assert_ring_cursors_consistent(&pool, schema, &config, &format!("round {round}")).await;
    }

    for job_id in &completed {
        let job = store.load_job(&pool, *job_id).await.expect("load job");
        if let Some(job) = job {
            assert_eq!(job.state, JobState::Completed, "job {job_id}");
        }
    }
    assert!(!completed.is_empty());

    drain_rings_until_idle(&store, &pool).await;
    assert_eq!(
        ring_row_total(&pool, schema).await,
        0,
        "every row either fleet left must be reclaimable"
    );
    assert_ring_cursors_consistent(&pool, schema, &config, "drained").await;

    for _ in 0..3 {
        ungated_rotate_all(&store, &pool).await;
        prune_all_rings(&store, &pool).await;
        assert!(gated_rotate_all(&store, &pool)
            .await
            .iter()
            .all(|outcome| matches!(outcome, GatedRotateOutcome::SkippedIdle { .. })));
    }
    assert_ring_cursors_consistent(&pool, schema, &config, "idle after ungated laps").await;

    let job_id = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 1_000 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;
    assert!(matches!(
        store.rotate_if_active(&pool).await.expect("rotate"),
        GatedRotateOutcome::Attempted(RotateOutcome::Rotated { .. })
    ));
    let claimed = store
        .claim_runtime_batch(&pool, queue, 1, Duration::ZERO)
        .await
        .expect("claim after mixed laps");
    assert_eq!(claimed.len(), 1);
    assert_eq!(claimed[0].job.id, job_id);
}

/// The maintenance leader leaves an empty ring's cursor in place, rotates as
/// soon as a job arrives, and freezes again once prune has reclaimed it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_maintenance_idle_gate_freezes_and_resumes_rotation() {
    struct CountingCompleteWorker(Arc<AtomicUsize>);

    #[async_trait::async_trait]
    impl Worker for CountingCompleteWorker {
        fn kind(&self) -> &'static str {
            "complete_job"
        }

        async fn perform(&self, _ctx: &JobContext) -> Result<JobResult, JobError> {
            self.0.fetch_add(1, Ordering::SeqCst);
            Ok(JobResult::Completed)
        }
    }

    let (_db_guard, pool) = setup_pool(10).await;
    let schema = "awa_qs_maintenance_idle_gate";
    let queue = "qs_maintenance_idle_gate";
    let config = idle_gate_store_config(schema);
    let store = create_store_with_config(&pool, config.clone()).await;

    let performed = Arc::new(AtomicUsize::new(0));
    let client = Client::builder(pool.clone())
        .queue(
            queue,
            QueueConfig {
                max_workers: 2,
                poll_interval: Duration::from_millis(25),
                deadline_duration: Duration::ZERO,
                ..QueueConfig::default()
            },
        )
        .queue_storage(
            config.clone(),
            Duration::from_millis(50),
            Duration::from_millis(50),
        )
        .claim_rotate_interval(Duration::from_millis(50))
        .register_worker(CountingCompleteWorker(performed.clone()))
        .promote_interval(Duration::from_millis(25))
        .leader_election_interval(Duration::from_millis(100))
        .leader_check_interval(Duration::from_millis(50))
        .build()
        .expect("build client");
    client.start().await.expect("start client");

    let rows_before = [
        ring_row_identity(&pool, schema, "queue_ring_state").await,
        ring_row_identity(&pool, schema, "lease_ring_state").await,
        ring_row_identity(&pool, schema, "claim_ring_state").await,
    ];
    tokio::time::sleep(Duration::from_millis(750)).await;
    assert_eq!(
        [
            ring_row_identity(&pool, schema, "queue_ring_state").await,
            ring_row_identity(&pool, schema, "lease_ring_state").await,
            ring_row_identity(&pool, schema, "claim_ring_state").await,
        ],
        rows_before,
        "the leader must not touch an empty ring's state rows"
    );
    let idle_queue_cursor = ring_cursor(&pool, schema, "queue").await;

    enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 7 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;

    let deadline = Instant::now() + ci_timing::scaled_timeout(Duration::from_secs(30));
    loop {
        let advanced = ring_cursor(&pool, schema, "queue").await.1 > idle_queue_cursor.1;
        if performed.load(Ordering::SeqCst) == 1
            && advanced
            && ring_row_total(&pool, schema).await == 0
        {
            break;
        }
        assert!(
            Instant::now() < deadline,
            "the job should run, and the leader should rotate the ring once it arrives and reclaim it afterwards"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }

    let frozen = [
        ring_cursor(&pool, schema, "queue").await,
        ring_cursor(&pool, schema, "lease").await,
        ring_cursor(&pool, schema, "claim").await,
    ];
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(
        [
            ring_cursor(&pool, schema, "queue").await,
            ring_cursor(&pool, schema, "lease").await,
            ring_cursor(&pool, schema, "claim").await,
        ],
        frozen,
        "a reclaimed ring must stop rotating"
    );
    assert_ring_cursors_consistent(&pool, schema, &config, "after maintenance").await;

    client.shutdown(Duration::from_secs(5)).await;
}

/// `application_name` of the session the maintenance leader runs ring idle
/// checks on.
const IDLE_CHECK_APPLICATION_NAME: &str = "awa-maintenance-idle-check";
const MAINTENANCE_LEADER_LOCK_KEY: i64 = 0x4157_415f_4d41_494e;

const RING_TABLES: [(&str, &[&str]); 3] = [
    (
        "queue",
        &[
            "ready_segments",
            "done_entries",
            "ready_entries",
            "ready_claim_attempt_batches",
            "ready_tombstones",
            "receipt_completion_batches",
            "receipt_completion_tombstones",
            "queue_terminal_count_deltas",
            "queue_terminal_live_counts",
        ],
    ),
    ("lease", &["leases"]),
    (
        "claim",
        &[
            "lease_claims",
            "lease_claim_batches",
            "lease_claim_closures",
            "lease_claim_closure_batches",
        ],
    ),
];

/// Per ring, every index on a leaf partition of one of its tables.
async fn ring_partition_indexes(pool: &sqlx::PgPool, schema: &str) -> Vec<Vec<String>> {
    let mut rings = Vec::new();
    for (ring, tables) in RING_TABLES {
        let indexes: Vec<String> = sqlx::query_scalar(
            "SELECT ic.relname::text
             FROM unnest($1::text[]) AS t(name)
             CROSS JOIN LATERAL pg_partition_tree(t.name::regclass) tree
             JOIN pg_index x ON x.indrelid = tree.relid
             JOIN pg_class ic ON ic.oid = x.indexrelid
             WHERE tree.isleaf
             ORDER BY 1",
        )
        .bind(
            tables
                .iter()
                .map(|table| format!("{schema}.{table}"))
                .collect::<Vec<_>>(),
        )
        .fetch_all(pool)
        .await
        .expect("list ring partition indexes");
        assert!(
            !indexes.is_empty(),
            "the {ring} ring's partitions have no indexes"
        );
        rings.push(indexes);
    }
    rings
}

/// Per idle pooled session: its pid, and per ring how many of that ring's
/// partition indexes have relcache index info loaded in the session.
async fn pooled_ring_index_footprint(
    pool: &sqlx::PgPool,
    rings: &[Vec<String>],
) -> Vec<(i32, Vec<usize>)> {
    // A released connection rejoins the idle set asynchronously.
    let deadline = Instant::now() + ci_timing::scaled_timeout(Duration::from_secs(5));
    while pool.num_idle() < pool.size() as usize {
        assert!(Instant::now() < deadline, "pooled sessions did not go idle");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let mut held = Vec::new();
    while let Some(conn) = pool.try_acquire() {
        held.push(conn);
    }
    assert!(!held.is_empty(), "the pool has no idle sessions to inspect");
    let mut footprint = Vec::with_capacity(held.len());
    for conn in &mut held {
        let pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(&mut **conn)
            .await
            .expect("backend pid");
        footprint.push((pid, session_ring_index_footprint(conn, rings).await));
    }
    footprint
}

/// Per ring, how many of its partition indexes have relcache index info
/// loaded in `conn`'s session.
async fn session_ring_index_footprint(
    conn: &mut sqlx::PgConnection,
    rings: &[Vec<String>],
) -> Vec<usize> {
    let mut loaded = Vec::with_capacity(rings.len());
    for indexes in rings {
        let count: i64 = sqlx::query_scalar(
            "SELECT count(DISTINCT ident) FROM pg_backend_memory_contexts
             WHERE name = 'index info' AND ident = ANY($1)",
        )
        .bind(indexes)
        .fetch_one(&mut *conn)
        .await
        .expect("read backend memory contexts");
        loaded.push(count as usize);
    }
    loaded
}

/// The rings, by index into `rings`, whose every partition index is loaded in
/// some session of `footprint`.
fn fully_loaded_rings(footprint: &[(i32, Vec<usize>)], rings: &[Vec<String>]) -> Vec<usize> {
    (0..rings.len())
        .filter(|&ring| {
            footprint
                .iter()
                .any(|(_, loaded)| loaded[ring] == rings[ring].len())
        })
        .collect()
}

async fn idle_check_sessions(pool: &sqlx::PgPool) -> Vec<(i32, String)> {
    sqlx::query_as(
        "SELECT pid, coalesce(state, '') FROM pg_stat_activity
         WHERE datname = current_database() AND application_name = $1
         ORDER BY pid",
    )
    .bind(IDLE_CHECK_APPLICATION_NAME)
    .fetch_all(pool)
    .await
    .expect("list idle check sessions")
}

async fn runtime_pool(pool: &sqlx::PgPool, name: &str, size: u32) -> sqlx::PgPool {
    let options = (*pool.connect_options()).clone().application_name(name);
    let runtime_pool = PgPoolOptions::new()
        .max_connections(size)
        .connect_with(options)
        .await
        .expect("connect runtime pool");
    let mut warm = Vec::new();
    for _ in 0..size {
        warm.push(runtime_pool.acquire().await.expect("warm runtime pool"));
    }
    drop(warm);
    runtime_pool
}

fn idle_check_client(
    runtime_pool: sqlx::PgPool,
    queue: &str,
    config: QueueStorageConfig,
) -> Client {
    Client::builder(runtime_pool)
        .queue(
            queue,
            QueueConfig {
                max_workers: 1,
                poll_interval: Duration::from_millis(50),
                deadline_duration: Duration::ZERO,
                ..QueueConfig::default()
            },
        )
        .queue_storage(config, Duration::from_millis(25), Duration::from_millis(25))
        .claim_rotate_interval(Duration::from_millis(25))
        .register::<CompleteJob, _, _>(|_, _| async { Ok(JobResult::Completed) })
        .promote_interval(Duration::from_millis(25))
        .leader_election_interval(Duration::from_millis(25))
        .leader_check_interval(Duration::from_millis(50))
        .build()
        .expect("build client")
}

/// `reset` truncates `queue_lanes` and keeps the enqueue heads, so the next
/// enqueue to a lane registers it again.
#[tokio::test]
async fn test_enqueue_after_reset_registers_the_lane_again() {
    let (_db_guard, pool) = setup_pool(4).await;
    let schema = "awa_qs_reset_lane_registration";
    let queue = "qs_reset_lane_registration";
    let store = create_store_with_config(&pool, idle_gate_store_config(schema)).await;
    let opts = || InsertOpts {
        queue: queue.to_string(),
        ..Default::default()
    };
    enqueue_job(&pool, &store, &CompleteJob { id: 1 }, opts()).await;
    store.reset(&pool).await.expect("reset");

    let count = |table: &'static str| {
        let pool = pool.clone();
        async move {
            sqlx::query_scalar::<_, i64>(&format!(
                "SELECT count(*) FROM {schema}.{table} WHERE queue = $1"
            ))
            .bind(queue)
            .fetch_one(&pool)
            .await
            .expect("count lane rows")
        }
    };
    assert!(
        count("queue_enqueue_heads").await > 0,
        "reset keeps the heads"
    );
    assert_eq!(count("queue_lanes").await, 0, "reset clears the lanes");

    enqueue_job(&pool, &store, &CompleteJob { id: 2 }, opts()).await;
    assert_eq!(
        count("queue_lanes").await,
        1,
        "the enqueue after reset registers its lane"
    );
}

/// The maintenance leader runs every ring idle check on one session, so the
/// pool's sessions never load the ring partitions' metadata.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_maintenance_idle_checks_run_on_one_session() {
    let (_db_guard, pool) = setup_pool(12).await;
    let schema = "awa_qs_idle_check_one_session";
    let queue = "qs_idle_check_one_session";
    let config = idle_gate_store_config(schema);
    let store = create_store_with_config(&pool, config.clone()).await;
    let rings = ring_partition_indexes(&pool, schema).await;
    let cursors_before = [
        ring_cursor(&pool, schema, "queue").await,
        ring_cursor(&pool, schema, "lease").await,
        ring_cursor(&pool, schema, "claim").await,
    ];

    let runtime_pool = runtime_pool(&pool, "idle-check-runtime", 6).await;
    let client = idle_check_client(runtime_pool.clone(), queue, config);
    client.start().await.expect("start client");

    // About 120 gated checks at a 25ms rotate interval per ring.
    let mut check_sessions = HashSet::new();
    let mut seen_idle = false;
    let window = Instant::now() + Duration::from_secs(1);
    while Instant::now() < window {
        for (pid, state) in idle_check_sessions(&pool).await {
            seen_idle |= state == "idle";
            check_sessions.insert(pid);
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let longest_transaction: Option<f64> = sqlx::query_scalar(
        "SELECT extract(epoch FROM max(now() - xact_start))::float8 FROM pg_stat_activity
         WHERE datname = current_database() AND application_name = $1",
    )
    .bind(IDLE_CHECK_APPLICATION_NAME)
    .fetch_one(&pool)
    .await
    .expect("idle check transaction age");
    assert_eq!(
        [
            ring_cursor(&pool, schema, "queue").await,
            ring_cursor(&pool, schema, "lease").await,
            ring_cursor(&pool, schema, "claim").await,
        ],
        cursors_before,
        "every ring is empty, so the gate must skip every rotation"
    );

    client.shutdown(Duration::from_secs(5)).await;
    let deadline = Instant::now() + ci_timing::scaled_timeout(Duration::from_secs(5));
    while !idle_check_sessions(&pool).await.is_empty() {
        assert!(
            Instant::now() < deadline,
            "the idle check session must close when leadership ends"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let ring_sizes: Vec<usize> = rings.iter().map(Vec::len).collect();
    let footprint = pooled_ring_index_footprint(&runtime_pool, &rings).await;
    assert!(
        fully_loaded_rings(&footprint, &rings).is_empty(),
        "a pooled session loaded every partition index of a ring: {footprint:?} (ring sizes {ring_sizes:?})"
    );

    assert_eq!(
        check_sessions.len(),
        1,
        "the leader must run its idle checks on one session for the whole term; saw {check_sessions:?}"
    );
    assert!(
        seen_idle && longest_transaction.unwrap_or(0.0) < 1.0,
        "the idle check session must leave each check's transaction; open for {longest_transaction:?}s"
    );

    // The detector sees a session that ran the checks. A shared-invalidation
    // reset from concurrent DDL elsewhere empties a session's relcache, so a
    // pass that a reset interrupted is run again.
    let mut control = runtime_pool.acquire().await.expect("control session");
    let mut loaded = Vec::new();
    for _ in 0..5 {
        store
            .rotate_if_active_on(&mut control, &runtime_pool)
            .await
            .expect("queue check");
        store
            .rotate_leases_if_active_on(&mut control, &runtime_pool)
            .await
            .expect("lease check");
        store
            .rotate_claims_if_active_on(&mut control, &runtime_pool)
            .await
            .expect("claim check");
        loaded = session_ring_index_footprint(&mut control, &rings).await;
        if loaded == ring_sizes {
            break;
        }
    }
    assert_eq!(
        loaded, ring_sizes,
        "a session that ran the idle checks must hold every partition index of its rings"
    );
    drop(control);
    runtime_pool.close().await;
}

/// When a leader term ends, its idle check session closes and the next
/// term's checks gate rotation on a session of their own. Either runtime may
/// win the next term.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_idle_check_session_follows_leadership() {
    let (_db_guard, pool) = setup_pool(12).await;
    let schema = "awa_qs_idle_check_follows_leader";
    let queue = "qs_idle_check_follows_leader";
    let config = idle_gate_store_config(schema);
    let store = create_store_with_config(&pool, config.clone()).await;

    let pool_a = runtime_pool(&pool, "idle-check-a", 5).await;
    let client_a = idle_check_client(pool_a.clone(), queue, config.clone());
    client_a.start().await.expect("start client a");

    let deadline = Instant::now() + ci_timing::scaled_timeout(Duration::from_secs(10));
    let check_a = loop {
        let sessions = idle_check_sessions(&pool).await;
        if let [(pid, _)] = sessions[..] {
            if client_a.health_check().await.leader {
                break pid;
            }
        }
        assert!(
            Instant::now() < deadline,
            "client a did not lead with one idle check session; sessions {sessions:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    };

    let pool_b = runtime_pool(&pool, "idle-check-b", 5).await;
    let client_b = idle_check_client(pool_b.clone(), queue, config.clone());
    client_b.start().await.expect("start client b");

    // End client a's leadership by closing the session that holds the lock.
    let terminated: Vec<bool> = sqlx::query_scalar(
        "SELECT pg_terminate_backend(l.pid)
         FROM pg_locks l JOIN pg_stat_activity a ON a.pid = l.pid
         WHERE l.locktype = 'advisory' AND l.granted
           AND l.database = (SELECT oid FROM pg_database WHERE datname = current_database())
           AND ((l.classid::bigint << 32) | l.objid::bigint) = $1
           AND a.application_name = 'idle-check-a'",
    )
    .bind(MAINTENANCE_LEADER_LOCK_KEY)
    .fetch_all(&pool)
    .await
    .expect("terminate client a's leader session");
    assert_eq!(terminated, vec![true]);

    let deadline = Instant::now() + ci_timing::scaled_timeout(Duration::from_secs(15));
    let check_next = loop {
        let sessions = idle_check_sessions(&pool).await;
        let a_leads = client_a.health_check().await.leader;
        let b_leads = client_b.health_check().await.leader;
        if let [(pid, _)] = sessions[..] {
            if pid != check_a && a_leads != b_leads {
                break pid;
            }
        }
        assert!(
            Instant::now() < deadline,
            "a new term should start with a new idle check session; a leads {a_leads}, b leads {b_leads}, sessions {sessions:?}, old session {check_a}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    let old_session_open: bool =
        sqlx::query_scalar("SELECT EXISTS (SELECT 1 FROM pg_stat_activity WHERE pid = $1)")
            .bind(check_a)
            .fetch_one(&pool)
            .await
            .expect("look up old idle check session");
    assert!(
        !old_session_open,
        "client a must close its idle check session when its term ends"
    );
    let check_next_app: String =
        sqlx::query_scalar("SELECT application_name FROM pg_stat_activity WHERE pid = $1")
            .bind(check_next)
            .fetch_one(&pool)
            .await
            .expect("look up new idle check session");
    assert_eq!(check_next_app, IDLE_CHECK_APPLICATION_NAME);

    // The new leader's gate holds an idle ring, then rotates once a job lands.
    let idle_cursor = ring_cursor(&pool, schema, "queue").await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(ring_cursor(&pool, schema, "queue").await, idle_cursor);
    let job_id = enqueue_job(
        &pool,
        &store,
        &CompleteJob { id: 798 },
        InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        },
    )
    .await;
    let deadline = Instant::now() + ci_timing::scaled_timeout(Duration::from_secs(15));
    while ring_cursor(&pool, schema, "queue").await.1 <= idle_cursor.1 {
        assert!(
            Instant::now() < deadline,
            "the next term's leader should rotate the queue ring once job {job_id} lands"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        idle_check_sessions(&pool)
            .await
            .into_iter()
            .map(|(pid, _)| pid)
            .collect::<Vec<_>>(),
        vec![check_next],
        "the next term's leader keeps one idle check session"
    );

    client_b.shutdown(Duration::from_secs(5)).await;
    client_a.shutdown(Duration::from_secs(5)).await;
    pool_a.close().await;
    pool_b.close().await;
}

/// Each claim slot's receipt rescue walk has its own SQL text, naming that
/// slot's partition. The walks run unprepared, so a pooled session that runs
/// them keeps neither their statements nor their generic plans.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_receipt_rescue_walks_are_not_prepared() {
    let (_db_guard, pool) = setup_pool(4).await;
    let schema = "awa_qs_rescue_walks_unprepared";
    let store = create_store_with_config(&pool, idle_gate_store_config(schema)).await;
    let session = runtime_pool(&pool, "rescue-walk-session", 1).await;

    // Postgres switches a prepared statement to a generic plan on its sixth
    // execution in a session.
    for _ in 0..7 {
        store
            .rescue_stale_heartbeats_batch(
                &session,
                Duration::from_secs(90),
                &|_| false,
                &Default::default(),
            )
            .await
            .expect("stale heartbeat rescue");
        store
            .rescue_expired_deadlines_batch(&session, &|_| false, &Default::default())
            .await
            .expect("deadline rescue");
    }

    // The patterns are concatenated so this statement does not match itself.
    let walks: Vec<String> = sqlx::query_scalar(
        "SELECT left(statement, 120) FROM pg_prepared_statements
         WHERE statement LIKE '%rescue_cursor_' || 'claimed_at%'
            OR statement LIKE '%deadline_cursor_' || 'deadline_at%'",
    )
    .fetch_all(&session)
    .await
    .expect("read prepared statements");
    let prepared: i64 = sqlx::query_scalar("SELECT count(*) FROM pg_prepared_statements")
        .fetch_one(&session)
        .await
        .expect("count prepared statements");
    assert!(
        prepared > 0,
        "the session should hold the rescue passes' other prepared statements"
    );
    assert!(
        walks.is_empty(),
        "receipt rescue walks must not be prepared: {walks:#?}"
    );
    session.close().await;
}

/// Opt-in: per-session relcache size of pooled sessions after an idle window,
/// against a session that ran the idle checks and a fresh one. Set
/// `AWA_IDLE_CHECK_MEMORY_SECS` to lengthen the window.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "measurement; run with --ignored"]
async fn measure_idle_check_session_memory() {
    async fn cache_bytes(conn: &mut sqlx::PgConnection) -> (i64, i64) {
        sqlx::query_as(
            "SELECT
               (SELECT coalesce(sum(total_bytes), 0)::bigint FROM pg_backend_memory_contexts),
               (SELECT coalesce(sum(total_bytes), 0)::bigint FROM pg_backend_memory_contexts
                WHERE name = 'CacheMemoryContext' OR parent = 'CacheMemoryContext')",
        )
        .fetch_one(&mut *conn)
        .await
        .expect("read backend memory")
    }

    let (_db_guard, pool) = setup_pool(12).await;
    let schema = "awa_qs_idle_check_memory";
    let queue = "qs_idle_check_memory";
    let config = idle_gate_store_config(schema);
    let store = create_store_with_config(&pool, config.clone()).await;
    let secs: u64 = std::env::var("AWA_IDLE_CHECK_MEMORY_SECS")
        .ok()
        .and_then(|value| value.parse().ok())
        .unwrap_or(5);

    let runtime_pool = runtime_pool(&pool, "idle-check-memory", 6).await;
    let client = idle_check_client(runtime_pool.clone(), queue, config);
    client.start().await.expect("start client");
    tokio::time::sleep(Duration::from_secs(secs)).await;
    client.shutdown(Duration::from_secs(5)).await;

    let mut held = Vec::new();
    while let Some(conn) = runtime_pool.try_acquire() {
        held.push(conn);
    }
    for conn in &mut held {
        let (total, cache) = cache_bytes(conn).await;
        eprintln!("pooled session after {secs}s idle: total {total} B, relcache {cache} B");
    }
    drop(held);

    let options = (*pool.connect_options()).clone();
    let mut fresh = sqlx::ConnectOptions::connect(&options)
        .await
        .expect("fresh session");
    let (total, cache) = cache_bytes(&mut fresh).await;
    eprintln!("fresh session: total {total} B, relcache {cache} B");
    let mut checked = sqlx::ConnectOptions::connect(&options)
        .await
        .expect("check session");
    store
        .rotate_if_active_on(&mut checked, &pool)
        .await
        .expect("queue check");
    store
        .rotate_leases_if_active_on(&mut checked, &pool)
        .await
        .expect("lease check");
    store
        .rotate_claims_if_active_on(&mut checked, &pool)
        .await
        .expect("claim check");
    let (total, cache) = cache_bytes(&mut checked).await;
    eprintln!("session that ran the idle checks: total {total} B, relcache {cache} B");
    runtime_pool.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn test_queue_storage_enqueue_wakes_after_commit_coalesced() {
    let (_db_guard, pool) = setup_pool(10).await;
    let schema = "awa_qs_coalesced_wakeups";
    let store = create_store(&pool, schema).await;
    let queue = "qs_coalesced_wakeups";
    let mut listener = sqlx::postgres::PgListener::connect_with(&pool)
        .await
        .expect("connect listener");
    listener
        .listen(&format!("awa:{queue}"))
        .await
        .expect("listen");

    // Each enqueue commits its own transaction. Notifying inside each one
    // would deliver one notification per enqueue; coalesced wake-ups send
    // at most one per channel per window, the last after the final commit.
    const ENQUEUES: usize = 20;
    let started = Instant::now();
    for _ in 0..ENQUEUES {
        store.enqueue_batch(&pool, queue, 1, 1).await.unwrap();
    }
    let burst = started.elapsed();

    let mut received = 0;
    while let Ok(notification) =
        tokio::time::timeout(Duration::from_millis(300), listener.recv()).await
    {
        notification.expect("listener stays connected");
        received += 1;
    }
    assert!(received >= 1, "a burst of enqueues wakes its claimers");
    // One at the start of each 50 ms window, plus the trailing one.
    let bound = burst.as_millis() as usize / 50 + 2;
    assert!(
        received <= bound,
        "{ENQUEUES} enqueues in {burst:?} sent {received} notifications, more than one per window"
    );
}

#[tokio::test]
async fn test_queue_storage_flush_wakeups_sends_before_the_pool_closes() {
    let (_db_guard, pool) = setup_pool(10).await;
    let schema = "awa_qs_flush_wakeups";
    let store = create_store(&pool, schema).await;
    let queue = "qs_flush_wakeups";
    let mut listener = sqlx::postgres::PgListener::connect_with(&pool)
        .await
        .expect("connect listener");
    listener
        .listen(&format!("awa:{queue}"))
        .await
        .expect("listen");

    // A short-lived producer enqueues on its own pool and closes it at once.
    // Closing the pool fails a wake-up still waiting to be sent, so the
    // producer flushes first.
    let producer = PgPoolOptions::new()
        .max_connections(2)
        .connect_with((*pool.connect_options()).clone())
        .await
        .expect("connect producer pool");
    store.enqueue_batch(&producer, queue, 1, 1).await.unwrap();
    assert!(
        awa::flush_wakeups(&producer, Duration::from_secs(5)).await,
        "the flush finished before its timeout"
    );
    producer.close().await;

    let notification = tokio::time::timeout(Duration::from_secs(2), listener.recv())
        .await
        .expect("the flushed wake-up was delivered")
        .expect("listener stays connected");
    assert_eq!(notification.channel(), format!("awa:{queue}"));
}
