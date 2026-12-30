#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
use axum::body::{to_bytes, Body};
use axum::http::{Request, StatusCode};
use serde_json::Value;
use sqlx::postgres::PgPoolOptions;
use std::sync::OnceLock;
use std::time::{Duration, Instant};
use tokio::sync::Mutex;
use tower::util::ServiceExt;
use uuid::Uuid;

fn test_lock() -> &'static Mutex<()> {
    static LOCK: OnceLock<Mutex<()>> = OnceLock::new();
    LOCK.get_or_init(|| Mutex::new(()))
}

async fn setup_pool() -> sqlx::PgPool {
    let pool = awa_testing::setup::setup(4).await;
    awa_model::migrations::run(&pool)
        .await
        .expect("failed to run migrations for admin API tests");
    pool
}

/// Finding jobs by filter needs queue storage (ADR-049), so tests of the job
/// list and batch operations run on their own queue-storage database.
async fn queue_storage_db() -> awa_testing::setup::TestDatabase {
    awa_testing::setup::TestDatabase::queue_storage().await
}

async fn insert_job(pool: &sqlx::PgPool, kind: &str, queue: &str, priority: i16) {
    awa_model::insert_many(
        pool,
        &[awa_model::InsertParams {
            kind: kind.to_string(),
            args: serde_json::json!({}),
            opts: awa_model::InsertOpts {
                queue: queue.to_string(),
                priority,
                ..Default::default()
            },
        }],
    )
    .await
    .expect("fixture insert should succeed");
}

async fn setup_read_only_pool() -> sqlx::PgPool {
    PgPoolOptions::new()
        .max_connections(1)
        .after_connect(|conn, _meta| {
            Box::pin(async move {
                sqlx::query("SET default_transaction_read_only = on")
                    .execute(conn)
                    .await?;
                Ok(())
            })
        })
        .connect(&awa_testing::setup::database_url())
        .await
        .expect("failed to connect read-only test pool")
}

async fn clean_jobs(pool: &sqlx::PgPool, queues: &[&str], kinds: &[&str]) {
    if !queues.is_empty() {
        sqlx::query("DELETE FROM awa.jobs WHERE queue = ANY($1)")
            .bind(queues)
            .execute(pool)
            .await
            .expect("failed to clean jobs by queue");

        sqlx::query("DELETE FROM awa.queue_meta WHERE queue = ANY($1)")
            .bind(queues)
            .execute(pool)
            .await
            .expect("failed to clean queue meta");

        sqlx::query("DELETE FROM awa.queue_descriptors WHERE queue = ANY($1)")
            .bind(queues)
            .execute(pool)
            .await
            .expect("failed to clean queue descriptors");

        sqlx::query("DELETE FROM awa.queue_state_counts WHERE queue = ANY($1)")
            .bind(queues)
            .execute(pool)
            .await
            .expect("failed to clean queue state counts");

        sqlx::query("DELETE FROM awa.job_queue_catalog WHERE queue = ANY($1)")
            .bind(queues)
            .execute(pool)
            .await
            .expect("failed to clean queue catalog");
    }

    if !kinds.is_empty() {
        sqlx::query("DELETE FROM awa.job_kind_descriptors WHERE kind = ANY($1)")
            .bind(kinds)
            .execute(pool)
            .await
            .expect("failed to clean kind descriptors");

        sqlx::query("DELETE FROM awa.jobs WHERE kind = ANY($1)")
            .bind(kinds)
            .execute(pool)
            .await
            .expect("failed to clean jobs by kind");

        sqlx::query("DELETE FROM awa.job_kind_catalog WHERE kind = ANY($1)")
            .bind(kinds)
            .execute(pool)
            .await
            .expect("failed to clean kind catalog");
    }
}

async fn get_json(app: &axum::Router, path: &str) -> Value {
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(path)
                .body(Body::empty())
                .expect("request should build"),
        )
        .await
        .expect("request should succeed");

    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("response body should read");
    serde_json::from_slice(&body).expect("response should deserialize")
}

async fn post(app: &axum::Router, path: &str) -> (StatusCode, Value) {
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(path)
                .header("content-type", "application/json")
                .body(Body::empty())
                .expect("request should build"),
        )
        .await
        .expect("request should succeed");

    let status = response.status();
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("response body should read");
    let json = serde_json::from_slice(&body).expect("response should deserialize");
    (status, json)
}

async fn post_json(app: &axum::Router, path: &str, payload: Value) -> (StatusCode, Value) {
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(path)
                .header("content-type", "application/json")
                .body(Body::from(payload.to_string()))
                .expect("request should build"),
        )
        .await
        .expect("request should succeed");

    let status = response.status();
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("response body should read");
    let json = serde_json::from_slice(&body).expect("response should deserialize");
    (status, json)
}

async fn cleanup_scale_fixture(pool: &sqlx::PgPool, prefix: &str) {
    let queue_pattern = format!("{prefix}queue_%");
    let kind_pattern = format!("{prefix}kind_%");
    let mut conn = pool.acquire().await.expect("pool acquire should succeed");

    sqlx::query("SET session_replication_role = replica")
        .execute(&mut *conn)
        .await
        .expect("disable triggers should succeed");

    sqlx::query("DELETE FROM awa.jobs_hot WHERE queue LIKE $1 OR kind LIKE $2")
        .bind(&queue_pattern)
        .bind(&kind_pattern)
        .execute(&mut *conn)
        .await
        .expect("cleanup jobs_hot should succeed");
    sqlx::query("DELETE FROM awa.scheduled_jobs WHERE queue LIKE $1 OR kind LIKE $2")
        .bind(&queue_pattern)
        .bind(&kind_pattern)
        .execute(&mut *conn)
        .await
        .expect("cleanup scheduled_jobs should succeed");

    sqlx::query("SET session_replication_role = DEFAULT")
        .execute(&mut *conn)
        .await
        .expect("enable triggers should succeed");

    sqlx::query("DELETE FROM awa.queue_state_counts WHERE queue LIKE $1")
        .bind(&queue_pattern)
        .execute(&mut *conn)
        .await
        .expect("cleanup queue_state_counts should succeed");
    sqlx::query("DELETE FROM awa.job_queue_catalog WHERE queue LIKE $1")
        .bind(&queue_pattern)
        .execute(&mut *conn)
        .await
        .expect("cleanup job_queue_catalog should succeed");
    sqlx::query("DELETE FROM awa.job_kind_catalog WHERE kind LIKE $1")
        .bind(&kind_pattern)
        .execute(&mut *conn)
        .await
        .expect("cleanup job_kind_catalog should succeed");
}

async fn seed_scale_fixture(
    pool: &sqlx::PgPool,
    prefix: &str,
    scheduled_jobs: i64,
    available_jobs: i64,
    completed_jobs: i64,
    kind_buckets: i64,
    queue_buckets: i64,
) {
    cleanup_scale_fixture(pool, prefix).await;

    let mut conn = pool.acquire().await.expect("pool acquire should succeed");

    sqlx::query("SET session_replication_role = replica")
        .execute(&mut *conn)
        .await
        .expect("disable triggers should succeed");

    sqlx::query(
        r#"
        INSERT INTO awa.scheduled_jobs (kind, queue, args, state, run_at, created_at)
        SELECT
            format($1 || 'kind_%s', g % $3),
            format($1 || 'queue_%s', g % $4),
            '{}'::jsonb,
            'scheduled',
            now() + interval '1 day',
            now()
        FROM generate_series(1, $2) AS g
        "#,
    )
    .bind(prefix)
    .bind(scheduled_jobs)
    .bind(kind_buckets)
    .bind(queue_buckets)
    .execute(&mut *conn)
    .await
    .expect("seed scheduled jobs should succeed");

    sqlx::query(
        r#"
        INSERT INTO awa.jobs_hot (kind, queue, args, state, run_at, created_at)
        SELECT
            format($1 || 'kind_%s', g % $3),
            format($1 || 'queue_%s', g % $4),
            '{}'::jsonb,
            'available',
            now() - interval '30 seconds',
            now()
        FROM generate_series(1, $2) AS g
        "#,
    )
    .bind(prefix)
    .bind(available_jobs)
    .bind(kind_buckets)
    .bind(queue_buckets)
    .execute(&mut *conn)
    .await
    .expect("seed available jobs should succeed");

    sqlx::query(
        r#"
        INSERT INTO awa.jobs_hot (kind, queue, args, state, run_at, created_at, finalized_at)
        SELECT
            format($1 || 'kind_%s', g % $3),
            format($1 || 'queue_%s', g % $4),
            '{}'::jsonb,
            'completed',
            now() - interval '2 hours',
            now() - interval '2 hours',
            now() - interval '5 minutes'
        FROM generate_series(1, $2) AS g
        "#,
    )
    .bind(prefix)
    .bind(completed_jobs)
    .bind(kind_buckets)
    .bind(queue_buckets)
    .execute(&mut *conn)
    .await
    .expect("seed completed jobs should succeed");

    sqlx::query("SET session_replication_role = DEFAULT")
        .execute(&mut *conn)
        .await
        .expect("enable triggers should succeed");

    sqlx::query("SELECT awa.rebuild_admin_metadata()")
        .execute(&mut *conn)
        .await
        .expect("admin metadata rebuild should succeed");
}

async fn assert_admin_endpoints_within_budget(app: &axum::Router, budget: Duration) {
    for path in [
        "/api/stats",
        "/api/queues",
        "/api/stats/kinds",
        "/api/stats/queues",
    ] {
        let started = Instant::now();
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .uri(path)
                    .body(Body::empty())
                    .expect("request should build"),
            )
            .await
            .expect("request should succeed");
        let elapsed = started.elapsed();
        assert_eq!(response.status(), StatusCode::OK);
        assert!(
            elapsed < budget,
            "{path} took {:?}, expected under {:?}",
            elapsed,
            budget
        );
        println!("{path} {:?}", elapsed);
    }
}

#[tokio::test]
async fn test_stats_and_catalog_endpoints_reflect_cached_admin_metadata() {
    let _guard = test_lock().lock().await;
    let pool = setup_pool().await;
    let suffix = Uuid::new_v4().simple().to_string();
    let queue_a = format!("api_stats_meta_a_{suffix}");
    let queue_b = format!("api_stats_meta_b_{suffix}");
    let kind_a = format!("api_stats_meta_kind_a_{suffix}");
    let kind_b = format!("api_stats_meta_kind_b_{suffix}");
    let kind_c = format!("api_stats_meta_kind_c_{suffix}");
    clean_jobs(
        &pool,
        &[queue_a.as_str(), queue_b.as_str()],
        &[kind_a.as_str(), kind_b.as_str(), kind_c.as_str()],
    )
    .await;

    let app = awa_ui::router(pool.clone(), std::time::Duration::ZERO)
        .await
        .expect("router should initialize");
    let baseline = get_json(&app, "/api/stats").await;

    sqlx::query(
        r#"
        INSERT INTO awa.jobs (kind, queue, args, state, run_at)
        VALUES
            ($1, $2, '{}'::jsonb, 'available', now()),
            ($3, $2, '{}'::jsonb, 'scheduled', now() + interval '20 minutes'),
            ($4, $5, '{}'::jsonb, 'retryable', now() + interval '10 minutes')
        "#,
    )
    .bind(&kind_a)
    .bind(&queue_a)
    .bind(&kind_b)
    .bind(&kind_c)
    .bind(&queue_b)
    .execute(&pool)
    .await
    .expect("fixture insert should succeed");

    awa_model::admin::flush_dirty_admin_metadata(&pool)
        .await
        .unwrap();
    let stats = get_json(&app, "/api/stats").await;
    let count =
        |stats: &serde_json::Value, state: &str| stats["counts"][state].as_i64().unwrap_or(0);
    assert_eq!(
        count(&stats, "available"),
        count(&baseline, "available") + 1
    );
    assert_eq!(
        count(&stats, "scheduled"),
        count(&baseline, "scheduled") + 1
    );
    assert_eq!(
        count(&stats, "retryable"),
        count(&baseline, "retryable") + 1
    );
    assert_eq!(stats["available_is_estimate"], false);

    let kinds = get_json(&app, "/api/stats/kinds").await;
    let kinds = kinds.as_array().expect("kinds payload should be an array");
    assert!(kinds
        .iter()
        .any(|value| value.as_str() == Some(kind_a.as_str())));
    assert!(kinds
        .iter()
        .any(|value| value.as_str() == Some(kind_b.as_str())));
    assert!(kinds
        .iter()
        .any(|value| value.as_str() == Some(kind_c.as_str())));

    let queues = get_json(&app, "/api/stats/queues").await;
    let queues = queues
        .as_array()
        .expect("queues payload should be an array");
    assert!(queues
        .iter()
        .any(|value| value.as_str() == Some(queue_a.as_str())));
    assert!(queues
        .iter()
        .any(|value| value.as_str() == Some(queue_b.as_str())));

    sqlx::query("DELETE FROM awa.jobs WHERE kind = $1")
        .bind(&kind_c)
        .execute(&pool)
        .await
        .expect("delete should succeed");

    awa_model::admin::flush_dirty_admin_metadata(&pool)
        .await
        .unwrap();
    let kinds = get_json(&app, "/api/stats/kinds").await;
    let kinds = kinds.as_array().expect("kinds payload should be an array");
    assert!(!kinds
        .iter()
        .any(|value| value.as_str() == Some(kind_c.as_str())));

    let queues = get_json(&app, "/api/stats/queues").await;
    let queues = queues
        .as_array()
        .expect("queues payload should be an array");
    assert!(!queues
        .iter()
        .any(|value| value.as_str() == Some(queue_b.as_str())));
}

#[tokio::test]
async fn test_queues_endpoint_surfaces_total_queued_and_retryable_counts() {
    let _guard = test_lock().lock().await;
    let pool = setup_pool().await;
    let queue = "api_queue_stats_rollup";
    clean_jobs(&pool, &[queue], &[]).await;

    sqlx::query(
        r#"
        INSERT INTO awa.jobs (kind, queue, args, state, run_at, finalized_at)
        VALUES
            ('queue_api_available', $1, '{}'::jsonb, 'available', now() - interval '45 seconds', NULL),
            ('queue_api_scheduled', $1, '{}'::jsonb, 'scheduled', now() + interval '20 minutes', NULL),
            ('queue_api_retryable', $1, '{}'::jsonb, 'retryable', now() + interval '10 minutes', NULL),
            ('queue_api_running', $1, '{}'::jsonb, 'running', now(), NULL),
            ('queue_api_waiting', $1, '{}'::jsonb, 'waiting_external', now(), NULL),
            ('queue_api_failed', $1, '{}'::jsonb, 'failed', now(), now() - interval '5 minutes'),
            ('queue_api_completed', $1, '{}'::jsonb, 'completed', now(), now() - interval '5 minutes')
        "#,
    )
    .bind(queue)
    .execute(&pool)
    .await
    .expect("fixture insert should succeed");

    awa_model::admin::pause_queue(&pool, queue, Some("test"))
        .await
        .expect("pause should succeed");

    awa_model::admin::flush_dirty_admin_metadata(&pool)
        .await
        .unwrap();
    let app = awa_ui::router(pool.clone(), std::time::Duration::ZERO)
        .await
        .expect("router should initialize");
    let payload = get_json(&app, "/api/queues").await;
    let queue_stats = payload
        .as_array()
        .expect("queues payload should be an array")
        .iter()
        .find(|entry| entry.get("queue").and_then(Value::as_str) == Some(queue))
        .expect("seeded queue should be present");

    assert_eq!(
        queue_stats.get("total_queued").and_then(Value::as_i64),
        Some(5)
    );
    assert_eq!(
        queue_stats.get("scheduled").and_then(Value::as_i64),
        Some(1)
    );
    assert_eq!(
        queue_stats.get("available").and_then(Value::as_i64),
        Some(1)
    );
    assert_eq!(
        queue_stats.get("retryable").and_then(Value::as_i64),
        Some(1)
    );
    assert_eq!(queue_stats.get("running").and_then(Value::as_i64), Some(1));
    assert_eq!(
        queue_stats.get("waiting_external").and_then(Value::as_i64),
        Some(1)
    );
    assert_eq!(queue_stats.get("failed").and_then(Value::as_i64), Some(1));
    assert_eq!(
        queue_stats
            .get("completed_last_hour")
            .and_then(Value::as_i64),
        Some(1)
    );
    assert_eq!(
        queue_stats.get("paused").and_then(Value::as_bool),
        Some(true)
    );
    assert!(
        queue_stats
            .get("lag_seconds")
            .and_then(Value::as_f64)
            .unwrap_or(0.0)
            > 0.0
    );
    assert_eq!(queue_stats["paused_by"], Value::from("test"));
    assert!(queue_stats["paused_at"].is_string(), "{queue_stats}");

    awa_model::admin::resume_queue(&pool, queue)
        .await
        .expect("resume should succeed");
    let payload = get_json(&app, &format!("/api/queues/{queue}")).await;
    assert_eq!(payload["paused"], Value::from(false));
    assert!(payload["paused_at"].is_null(), "{payload}");
    assert!(payload["paused_by"].is_null(), "{payload}");
}

#[tokio::test]
async fn test_kinds_endpoint_breaks_out_states_and_lists_queues() {
    let _guard = test_lock().lock().await;
    let pool = setup_pool().await;
    let kind = "api_kind_state_counts";
    let queues = ["api_kind_counts_b", "api_kind_counts_a"];
    clean_jobs(&pool, &queues, &[kind]).await;

    sqlx::query(
        r#"
        INSERT INTO awa.jobs (kind, queue, args, state, run_at, finalized_at)
        VALUES
            ($1, $2, '{}'::jsonb, 'available', now(), NULL),
            ($1, $2, '{}'::jsonb, 'available', now(), NULL),
            ($1, $2, '{}'::jsonb, 'retryable', now() + interval '10 minutes', NULL),
            ($1, $3, '{}'::jsonb, 'running', now(), NULL),
            ($1, $3, '{}'::jsonb, 'waiting_external', now(), NULL),
            ($1, $3, '{}'::jsonb, 'failed', now(), now()),
            ($1, $3, '{}'::jsonb, 'completed', now(), now())
        "#,
    )
    .bind(kind)
    .bind(queues[0])
    .bind(queues[1])
    .execute(&pool)
    .await
    .expect("fixture insert should succeed");
    awa_model::admin::flush_dirty_admin_metadata(&pool)
        .await
        .unwrap();

    let app = awa_ui::router(pool.clone(), std::time::Duration::ZERO)
        .await
        .expect("router should initialize");
    let payload = get_json(&app, "/api/kinds").await;
    let overview = payload
        .as_array()
        .expect("kinds payload should be an array")
        .iter()
        .find(|entry| entry["kind"] == kind)
        .expect("seeded kind should be present")
        .clone();
    clean_jobs(&pool, &queues, &[kind]).await;

    assert_eq!(overview["available"], Value::from(2));
    assert_eq!(overview["retryable"], Value::from(1));
    assert_eq!(
        overview["running"],
        Value::from(1),
        "waiting jobs are apart"
    );
    assert_eq!(overview["failed"], Value::from(1));
    assert_eq!(overview["dead_lettered"], Value::from(0));
    assert_eq!(overview["queue_count"], Value::from(2));
    assert_eq!(
        overview["queues"],
        serde_json::json!(["api_kind_counts_a", "api_kind_counts_b"])
    );
}

#[tokio::test]
async fn test_queue_and_kind_overviews_on_queue_storage() {
    let db = queue_storage_db().await;
    let pool = db.pool().clone();
    let kind = "qs_overview_kind";
    insert_job(&pool, kind, "qs_overview_b", 2).await;
    insert_job(&pool, kind, "qs_overview_a", 2).await;
    insert_job(&pool, kind, "qs_overview_a", 2).await;
    awa_model::admin::pause_queue(&pool, "qs_overview_a", Some("ops"))
        .await
        .expect("pause should succeed");

    let app = awa_ui::router(pool.clone(), std::time::Duration::ZERO)
        .await
        .expect("router should build");
    let queue = get_json(&app, "/api/queues/qs_overview_a").await;
    assert_eq!(queue["paused"], Value::from(true));
    assert_eq!(queue["paused_by"], Value::from("ops"));
    assert!(queue["paused_at"].is_string(), "{queue}");
    let other = get_json(&app, "/api/queues/qs_overview_b").await;
    assert!(other["paused_at"].is_null() && other["paused_by"].is_null());

    let kinds = get_json(&app, "/api/kinds").await;
    let overview = kinds
        .as_array()
        .expect("kinds payload should be an array")
        .iter()
        .find(|entry| entry["kind"] == kind)
        .expect("inserted kind should be present");
    assert_eq!(overview["available"], Value::from(3));
    assert_eq!(overview["retryable"], Value::from(0));
    assert_eq!(overview["running"], Value::from(0));
    assert_eq!(overview["failed"], Value::from(0));
    assert_eq!(overview["dead_lettered"], Value::from(0));
    assert_eq!(
        overview["queues"],
        serde_json::json!(["qs_overview_a", "qs_overview_b"])
    );
}

#[tokio::test]
async fn test_queues_endpoint_surfaces_descriptors_for_declared_empty_queue() {
    let _guard = test_lock().lock().await;
    let pool = setup_pool().await;
    let suffix = Uuid::new_v4().simple().to_string();
    let queue = format!("api_queue_descriptor_{suffix}");
    clean_jobs(&pool, &[queue.as_str()], &[]).await;

    awa_model::admin::sync_queue_descriptors(
        &pool,
        &[awa_model::admin::NamedQueueDescriptor {
            queue: queue.clone(),
            descriptor: awa_model::QueueDescriptor::new()
                .display_name("Billing")
                .description("Invoice and payment processing")
                .owner("finance-platform")
                .docs_url("https://example.test/billing")
                .tag("critical"),
        }],
        Duration::from_secs(10),
    )
    .await
    .expect("descriptor sync should succeed");

    let app = awa_ui::router(pool.clone(), std::time::Duration::ZERO)
        .await
        .expect("router should initialize");

    let payload = get_json(&app, "/api/queues").await;
    let queue_stats = payload
        .as_array()
        .expect("queues payload should be an array")
        .iter()
        .find(|entry| entry.get("queue").and_then(Value::as_str) == Some(queue.as_str()))
        .expect("declared queue should be present");

    assert_eq!(
        queue_stats.get("display_name").and_then(Value::as_str),
        Some("Billing")
    );
    assert_eq!(
        queue_stats.get("description").and_then(Value::as_str),
        Some("Invoice and payment processing")
    );
    assert_eq!(
        queue_stats.get("owner").and_then(Value::as_str),
        Some("finance-platform")
    );
    assert_eq!(
        queue_stats.get("docs_url").and_then(Value::as_str),
        Some("https://example.test/billing")
    );
    assert_eq!(
        queue_stats.get("total_queued").and_then(Value::as_i64),
        Some(0)
    );
    assert_eq!(
        queue_stats
            .get("tags")
            .and_then(Value::as_array)
            .map(Vec::len),
        Some(1)
    );
    assert_eq!(
        queue_stats.get("descriptor_stale").and_then(Value::as_bool),
        Some(false)
    );
    assert!(queue_stats
        .get("descriptor_last_seen_at")
        .and_then(Value::as_str)
        .is_some());

    let detail = get_json(&app, &format!("/api/queues/{queue}")).await;
    assert_eq!(
        detail.get("queue").and_then(Value::as_str),
        Some(queue.as_str())
    );
    assert_eq!(
        detail.get("display_name").and_then(Value::as_str),
        Some("Billing")
    );
}

#[tokio::test]
async fn test_kinds_endpoint_surfaces_descriptors_for_declared_empty_kind() {
    let _guard = test_lock().lock().await;
    let pool = setup_pool().await;
    let suffix = Uuid::new_v4().simple().to_string();
    let kind = format!("api_kind_descriptor_{suffix}");
    clean_jobs(&pool, &[], &[kind.as_str()]).await;

    awa_model::admin::sync_job_kind_descriptors(
        &pool,
        &[awa_model::admin::NamedJobKindDescriptor {
            kind: kind.clone(),
            descriptor: awa_model::JobKindDescriptor::new()
                .display_name("Reconcile invoice")
                .description("Reconcile invoice state against PSP settlement events")
                .owner("finance-platform")
                .docs_url("https://example.test/reconcile")
                .tag("billing"),
        }],
        Duration::from_secs(10),
    )
    .await
    .expect("descriptor sync should succeed");

    let app = awa_ui::router(pool.clone(), std::time::Duration::ZERO)
        .await
        .expect("router should initialize");
    let payload = get_json(&app, "/api/kinds").await;
    let kind_overview = payload
        .as_array()
        .expect("kinds payload should be an array")
        .iter()
        .find(|entry| entry.get("kind").and_then(Value::as_str) == Some(kind.as_str()))
        .expect("declared kind should be present");

    assert_eq!(
        kind_overview.get("display_name").and_then(Value::as_str),
        Some("Reconcile invoice")
    );
    assert_eq!(
        kind_overview.get("job_count").and_then(Value::as_i64),
        Some(0)
    );
    assert_eq!(
        kind_overview.get("queue_count").and_then(Value::as_i64),
        Some(0)
    );
    assert_eq!(
        kind_overview
            .get("descriptor_stale")
            .and_then(Value::as_bool),
        Some(false)
    );
}

#[tokio::test]
async fn test_jobs_endpoint_includes_queue_and_kind_descriptors() {
    let db = queue_storage_db().await;
    let pool = db.pool().clone();
    let suffix = Uuid::new_v4().simple().to_string();
    let queue = format!("api_job_desc_queue_{suffix}");
    let kind = format!("api_job_desc_kind_{suffix}");

    awa_model::admin::sync_queue_descriptors(
        &pool,
        &[awa_model::admin::NamedQueueDescriptor {
            queue: queue.clone(),
            descriptor: awa_model::QueueDescriptor::new()
                .display_name("Billing")
                .description("Invoice and payment processing"),
        }],
        Duration::from_secs(10),
    )
    .await
    .expect("queue descriptor sync should succeed");

    awa_model::admin::sync_job_kind_descriptors(
        &pool,
        &[awa_model::admin::NamedJobKindDescriptor {
            kind: kind.clone(),
            descriptor: awa_model::JobKindDescriptor::new()
                .display_name("Reconcile invoice")
                .description("Reconcile invoice state against PSP settlement events"),
        }],
        Duration::from_secs(10),
    )
    .await
    .expect("kind descriptor sync should succeed");

    insert_job(&pool, &kind, &queue, 2).await;

    sqlx::query("SELECT awa.rebuild_admin_metadata()")
        .execute(&pool)
        .await
        .expect("admin metadata rebuild should succeed");

    let app = awa_ui::router(pool.clone(), std::time::Duration::ZERO)
        .await
        .expect("router should initialize");

    let payload = get_json(&app, &format!("/api/jobs?queue={queue}")).await;
    let job = payload
        .as_array()
        .expect("jobs payload should be an array")
        .first()
        .expect("job should be present");

    assert_eq!(
        job.get("queue_descriptor")
            .and_then(|value| value.get("display_name"))
            .and_then(Value::as_str),
        Some("Billing")
    );
    assert_eq!(
        job.get("kind_descriptor")
            .and_then(|value| value.get("display_name"))
            .and_then(Value::as_str),
        Some("Reconcile invoice")
    );
}

#[tokio::test]
async fn test_jobs_endpoint_keeps_legacy_rows_without_descriptors() {
    let db = queue_storage_db().await;
    let pool = db.pool().clone();
    let suffix = Uuid::new_v4().simple().to_string();
    let queue = format!("api_legacy_queue_{suffix}");
    let kind = format!("api_legacy_kind_{suffix}");

    insert_job(&pool, &kind, &queue, 2).await;

    let app = awa_ui::router(pool.clone(), std::time::Duration::ZERO)
        .await
        .expect("router should initialize");

    let payload = get_json(&app, &format!("/api/jobs?queue={queue}")).await;
    let job = payload
        .as_array()
        .expect("jobs payload should be an array")
        .first()
        .expect("job should be present");

    assert_eq!(job.get("queue_descriptor").and_then(Value::as_object), None);
    assert_eq!(job.get("kind_descriptor").and_then(Value::as_object), None);
}

#[tokio::test]
async fn test_descriptor_endpoints_surface_stale_status() {
    let _guard = test_lock().lock().await;
    let pool = setup_pool().await;
    let suffix = Uuid::new_v4().simple().to_string();
    let queue = format!("api_stale_queue_{suffix}");
    let kind = format!("api_stale_kind_{suffix}");
    clean_jobs(&pool, &[queue.as_str()], &[kind.as_str()]).await;

    awa_model::admin::sync_queue_descriptors(
        &pool,
        &[awa_model::admin::NamedQueueDescriptor {
            queue: queue.clone(),
            descriptor: awa_model::QueueDescriptor::new().display_name("Stale queue"),
        }],
        Duration::from_secs(1),
    )
    .await
    .expect("queue descriptor sync should succeed");

    awa_model::admin::sync_job_kind_descriptors(
        &pool,
        &[awa_model::admin::NamedJobKindDescriptor {
            kind: kind.clone(),
            descriptor: awa_model::JobKindDescriptor::new().display_name("Stale kind"),
        }],
        Duration::from_secs(1),
    )
    .await
    .expect("kind descriptor sync should succeed");

    sqlx::query(
        "UPDATE awa.queue_descriptors SET last_seen_at = now() - interval '5 minutes' WHERE queue = $1",
    )
    .bind(&queue)
    .execute(&pool)
    .await
    .expect("queue descriptor age update should succeed");

    sqlx::query(
        "UPDATE awa.job_kind_descriptors SET last_seen_at = now() - interval '5 minutes' WHERE kind = $1",
    )
    .bind(&kind)
    .execute(&pool)
    .await
    .expect("kind descriptor age update should succeed");

    let app = awa_ui::router(pool.clone(), std::time::Duration::ZERO)
        .await
        .expect("router should initialize");

    let queues = get_json(&app, "/api/queues").await;
    let queue_overview = queues
        .as_array()
        .expect("queues payload should be an array")
        .iter()
        .find(|entry| entry.get("queue").and_then(Value::as_str) == Some(queue.as_str()))
        .expect("declared queue should be present");
    assert_eq!(
        queue_overview
            .get("descriptor_stale")
            .and_then(Value::as_bool),
        Some(true)
    );

    let kinds = get_json(&app, "/api/kinds").await;
    let kind_overview = kinds
        .as_array()
        .expect("kinds payload should be an array")
        .iter()
        .find(|entry| entry.get("kind").and_then(Value::as_str) == Some(kind.as_str()))
        .expect("declared kind should be present");
    assert_eq!(
        kind_overview
            .get("descriptor_stale")
            .and_then(Value::as_bool),
        Some(true)
    );
}

#[tokio::test]
async fn test_descriptor_endpoints_surface_drift_status() {
    let _guard = test_lock().lock().await;
    let pool = setup_pool().await;
    let suffix = Uuid::new_v4().simple().to_string();
    let queue = format!("api_drift_queue_{suffix}");
    let kind = format!("api_drift_kind_{suffix}");
    clean_jobs(&pool, &[queue.as_str()], &[kind.as_str()]).await;

    awa_model::admin::sync_queue_descriptors(
        &pool,
        &[awa_model::admin::NamedQueueDescriptor {
            queue: queue.clone(),
            descriptor: awa_model::QueueDescriptor::new().display_name("Drift queue"),
        }],
        Duration::from_secs(10),
    )
    .await
    .expect("queue descriptor sync should succeed");

    awa_model::admin::sync_job_kind_descriptors(
        &pool,
        &[awa_model::admin::NamedJobKindDescriptor {
            kind: kind.clone(),
            descriptor: awa_model::JobKindDescriptor::new().display_name("Drift kind"),
        }],
        Duration::from_secs(10),
    )
    .await
    .expect("kind descriptor sync should succeed");

    let queue_hash_a = awa_model::QueueDescriptor::new()
        .display_name("Queue A")
        .descriptor_hash();
    let queue_hash_b = awa_model::QueueDescriptor::new()
        .display_name("Queue B")
        .descriptor_hash();
    let kind_hash_a = awa_model::JobKindDescriptor::new()
        .display_name("Kind A")
        .descriptor_hash();
    let kind_hash_b = awa_model::JobKindDescriptor::new()
        .display_name("Kind B")
        .descriptor_hash();

    for (instance_id, queue_hash, kind_hash) in [
        (Uuid::new_v4(), queue_hash_a.as_str(), kind_hash_a.as_str()),
        (Uuid::new_v4(), queue_hash_b.as_str(), kind_hash_b.as_str()),
    ] {
        sqlx::query(
            r#"
            INSERT INTO awa.runtime_instances (
                instance_id,
                hostname,
                pid,
                version,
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
                $1, 'test-host', 1234, 'test', now(), now(), 1000,
                true, true, true, true, true, false, false, NULL,
                '[]'::jsonb,
                jsonb_build_object($2, $3),
                jsonb_build_object($4, $5)
            )
            ON CONFLICT (instance_id) DO UPDATE SET
                last_seen_at = now(),
                queue_descriptor_hashes = EXCLUDED.queue_descriptor_hashes,
                job_kind_descriptor_hashes = EXCLUDED.job_kind_descriptor_hashes
            "#,
        )
        .bind(instance_id)
        .bind(&queue)
        .bind(queue_hash)
        .bind(&kind)
        .bind(kind_hash)
        .execute(&pool)
        .await
        .expect("runtime snapshot insert should succeed");
    }

    let app = awa_ui::router(pool.clone(), std::time::Duration::ZERO)
        .await
        .expect("router should initialize");

    let queues = get_json(&app, "/api/queues").await;
    let queue_overview = queues
        .as_array()
        .expect("queues payload should be an array")
        .iter()
        .find(|entry| entry.get("queue").and_then(Value::as_str) == Some(queue.as_str()))
        .expect("declared queue should be present");
    assert_eq!(
        queue_overview
            .get("descriptor_mismatch")
            .and_then(Value::as_bool),
        Some(true)
    );

    let kinds = get_json(&app, "/api/kinds").await;
    let kind_overview = kinds
        .as_array()
        .expect("kinds payload should be an array")
        .iter()
        .find(|entry| entry.get("kind").and_then(Value::as_str) == Some(kind.as_str()))
        .expect("declared kind should be present");
    assert_eq!(
        kind_overview
            .get("descriptor_mismatch")
            .and_then(Value::as_bool),
        Some(true)
    );
}

#[tokio::test]
async fn test_capabilities_endpoint_reports_writable_mode() {
    let _guard = test_lock().lock().await;
    let pool = setup_pool().await;
    let app = awa_ui::router(pool, std::time::Duration::ZERO)
        .await
        .expect("router should initialize");

    let payload = get_json(&app, "/api/capabilities").await;
    assert_eq!(
        payload.get("read_only").and_then(Value::as_bool),
        Some(false)
    );
    // Duration::ZERO cache TTL → min clamp of 5000ms poll interval
    assert_eq!(
        payload.get("poll_interval_ms").and_then(Value::as_u64),
        Some(5_000)
    );
}

#[tokio::test]
async fn test_capabilities_endpoint_reports_read_only_mode() {
    let _guard = test_lock().lock().await;
    let _writable_pool = setup_pool().await;
    let read_only_pool = setup_read_only_pool().await;
    let app = awa_ui::router(read_only_pool, std::time::Duration::ZERO)
        .await
        .expect("router should initialize");

    let payload = get_json(&app, "/api/capabilities").await;
    assert_eq!(
        payload.get("read_only").and_then(Value::as_bool),
        Some(true)
    );
    assert_eq!(
        payload.get("poll_interval_ms").and_then(Value::as_u64),
        Some(5_000)
    );
}

#[tokio::test]
async fn test_capabilities_poll_interval_scales_with_cache_ttl() {
    let _guard = test_lock().lock().await;
    let pool = setup_pool().await;
    let app = awa_ui::router(pool, std::time::Duration::from_secs(15))
        .await
        .expect("router should initialize");

    let payload = get_json(&app, "/api/capabilities").await;
    assert_eq!(
        payload.get("poll_interval_ms").and_then(Value::as_u64),
        Some(15_000),
        "poll_interval_ms should match cache TTL when TTL > 5s minimum"
    );
}

#[tokio::test]
async fn test_mutation_endpoint_returns_read_only_error() {
    let _guard = test_lock().lock().await;
    let writable_pool = setup_pool().await;
    let kind = format!("read_only_cancel_{}", Uuid::new_v4());
    let queue = format!("read_only_queue_{}", Uuid::new_v4());

    let job: (i64,) = sqlx::query_as(
        "INSERT INTO awa.jobs (kind, queue, args) VALUES ($1, $2, '{}'::jsonb) RETURNING id",
    )
    .bind(&kind)
    .bind(&queue)
    .fetch_one(&writable_pool)
    .await
    .expect("fixture insert should succeed");

    let read_only_pool = setup_read_only_pool().await;
    let app = awa_ui::router(read_only_pool, std::time::Duration::ZERO)
        .await
        .expect("router should initialize");
    let (status, payload) = post(&app, &format!("/api/jobs/{}/cancel", job.0)).await;

    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        payload.get("error").and_then(Value::as_str),
        Some("awa serve is connected to a read-only database; admin actions are disabled")
    );

    for path in ["/api/dlq/retry-matching", "/api/dlq/purge-matching"] {
        let (status, _) = post_json(
            &app,
            path,
            serde_json::json!({ "filter": { "queue": queue } }),
        )
        .await;
        assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{path}");
    }
}

#[tokio::test]
async fn test_admin_endpoints_perf_smoke_under_moderate_backlog() {
    let _guard = test_lock().lock().await;
    let pool = setup_pool().await;
    let prefix = "api_perf_smoke_";
    seed_scale_fixture(&pool, prefix, 20_000, 500, 500, 25, 50).await;
    let app = awa_ui::router(pool.clone(), std::time::Duration::ZERO)
        .await
        .expect("router should initialize");

    assert_admin_endpoints_within_budget(&app, Duration::from_millis(150)).await;

    cleanup_scale_fixture(&pool, prefix).await;
}

#[tokio::test]
#[ignore = "scale validation"]
async fn test_admin_endpoints_scale_with_large_deferred_backlog() {
    let _guard = test_lock().lock().await;
    let pool = setup_pool().await;
    let prefix = "api_scale_";
    seed_scale_fixture(&pool, prefix, 200_000, 2_000, 2_000, 50, 100).await;
    let app = awa_ui::router(pool.clone(), std::time::Duration::ZERO)
        .await
        .expect("router should initialize");

    assert_admin_endpoints_within_budget(&app, Duration::from_millis(50)).await;

    cleanup_scale_fixture(&pool, prefix).await;
}

#[tokio::test]
async fn test_batch_ops_api_preview_submit_and_cancel() {
    let db = queue_storage_db().await;
    let pool = db.pool().clone();
    let queue = "api_batch_ops";
    insert_job(&pool, "api_batch_job", queue, 4).await;

    let app = awa_ui::router(pool.clone(), std::time::Duration::ZERO)
        .await
        .expect("router should build");
    let payload = serde_json::json!({
        "op_kind": "set_priority",
        "filter": { "queue": queue },
        "spec": { "priority": 1 },
        "submitted_by": "api-test"
    });

    let (status, preview) = post_json(&app, "/api/batch-ops/preview", payload.clone()).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(preview["total_matched"], serde_json::json!(1));

    let (status, operation) = post_json(&app, "/api/batch-ops", payload).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(operation["state"], serde_json::json!("pending"));

    let id = operation["id"].as_str().expect("id should be string");
    let response = get_json(&app, &format!("/api/batch-ops/{id}")).await;
    assert_eq!(response["id"], operation["id"]);

    let patch_response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("PATCH")
                .uri(format!("/api/batch-ops/{id}"))
                .header("content-type", "application/json")
                .body(Body::from(r#"{"state":"cancelling"}"#))
                .expect("request should build"),
        )
        .await
        .expect("request should succeed");
    assert_eq!(patch_response.status(), StatusCode::OK);
}

async fn get_status(app: &axum::Router, path: &str) -> (StatusCode, Value) {
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .uri(path)
                .body(Body::empty())
                .expect("request should build"),
        )
        .await
        .expect("request should succeed");
    let status = response.status();
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("response body should read");
    (status, serde_json::from_slice(&body).unwrap_or(Value::Null))
}

#[tokio::test]
async fn test_batch_op_detail_is_404_for_unknown_and_malformed_ids() {
    let db = queue_storage_db().await;
    let app = awa_ui::router(db.pool().clone(), std::time::Duration::ZERO)
        .await
        .expect("router should build");

    for path in [
        format!("/api/batch-ops/{}", Uuid::new_v4()),
        "/api/batch-ops/not-a-uuid".to_string(),
    ] {
        let (status, body) = get_status(&app, &path).await;
        assert_eq!(status, StatusCode::NOT_FOUND, "{path}");
        assert!(
            body["error"]
                .as_str()
                .is_some_and(|error| error.contains("not found")),
            "{path}: {body}"
        );
    }
}

#[tokio::test]
async fn test_batch_ops_list_pages_by_submitted_at_and_id() {
    let db = queue_storage_db().await;
    let pool = db.pool().clone();
    let app = awa_ui::router(pool.clone(), std::time::Duration::ZERO)
        .await
        .expect("router should build");

    // Five operations, three of them submitted at the same instant, so the
    // cursor has to break ties on id.
    let tied: chrono::DateTime<chrono::Utc> = "2026-01-02T03:04:05.123456Z".parse().unwrap();
    let mut expected: Vec<(chrono::DateTime<chrono::Utc>, Uuid)> = vec![
        ("2026-01-01T00:00:00Z".parse().unwrap(), Uuid::new_v4()),
        (tied, Uuid::new_v4()),
        (tied, Uuid::new_v4()),
        (tied, Uuid::new_v4()),
        ("2026-01-03T00:00:00Z".parse().unwrap(), Uuid::new_v4()),
    ];
    for (submitted_at, id) in &expected {
        sqlx::query(
            "INSERT INTO awa.batch_operations (id, op_kind, filter, spec, state, submitted_at) \
             VALUES ($1, 'set_priority', '{}'::jsonb, '{\"op_kind\": \"set_priority\", \"priority\": 1}'::jsonb, 'completed', $2)",
        )
        .bind(id)
        .bind(submitted_at)
        .execute(&pool)
        .await
        .expect("fixture operation should insert");
    }
    expected.sort_by(|a, b| b.cmp(a));
    let expected: Vec<String> = expected.iter().map(|(_, id)| id.to_string()).collect();

    let mut seen = Vec::new();
    let mut path = "/api/batch-ops?limit=2".to_string();
    loop {
        let page = get_json(&app, &path).await;
        let page = page.as_array().expect("list should be an array").clone();
        assert!(page.len() <= 2);
        seen.extend(page.iter().map(|op| op["id"].as_str().unwrap().to_string()));
        let Some(last) = page.last().filter(|_| page.len() == 2) else {
            break;
        };
        let at = last["submitted_at"].as_str().unwrap();
        let id = last["id"].as_str().unwrap();
        path = format!(
            "/api/batch-ops?limit=2&before_submitted_at={}&before_id={id}",
            url::form_urlencoded::byte_serialize(at.as_bytes()).collect::<String>()
        );
    }
    assert_eq!(
        seen, expected,
        "pages walk the whole list once, newest first"
    );

    for bad in [
        "/api/batch-ops?before_submitted_at=yesterday&before_id=00000000-0000-0000-0000-000000000000",
        "/api/batch-ops?before_submitted_at=2026-01-01T00:00:00Z&before_id=nope",
        "/api/batch-ops?before_submitted_at=2026-01-01T00:00:00Z",
        "/api/batch-ops?before_id=00000000-0000-0000-0000-000000000000",
    ] {
        let (status, body) = get_status(&app, bad).await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{bad}: {body}");
        assert!(body["error"].is_string(), "{bad}: {body}");
    }
}

#[tokio::test]
async fn test_batch_ops_api_accepts_bulk_action_kinds() {
    let db = queue_storage_db().await;
    let pool = db.pool().clone();
    let queue = "api_batch_bulk";
    insert_job(&pool, "api_batch_bulk_job", queue, 2).await;
    let app = awa_ui::router(pool.clone(), std::time::Duration::ZERO)
        .await
        .expect("router should build");

    for (op_kind, spec, matched) in [
        ("cancel", serde_json::json!({}), 1),
        ("retry", serde_json::json!({}), 0),
        ("discard", serde_json::json!({}), 0),
        ("move_to_dlq", serde_json::json!({ "reason": "triage" }), 0),
        ("retry_from_dlq", serde_json::json!({}), 0),
        ("purge_dlq", serde_json::json!({}), 0),
    ] {
        let payload = serde_json::json!({
            "op_kind": op_kind,
            "filter": { "queue": queue },
            "spec": spec,
        });
        let (status, preview) = post_json(&app, "/api/batch-ops/preview", payload).await;
        assert_eq!(status, StatusCode::OK, "{op_kind}: {preview}");
        assert_eq!(
            preview["total_matched"],
            serde_json::json!(matched),
            "{op_kind}"
        );
    }

    let (status, operation) = post_json(
        &app,
        "/api/batch-ops",
        serde_json::json!({
            "op_kind": "move_to_dlq",
            "filter": { "queue": queue },
            "spec": { "reason": "triage" },
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{operation}");
    assert_eq!(operation["op_kind"], serde_json::json!("move_to_dlq"));
    assert_eq!(
        operation["spec"],
        serde_json::json!({ "op_kind": "move_to_dlq", "reason": "triage" })
    );

    // A filter outside the kind's states or DLQ scope is refused.
    for (op_kind, filter) in [
        (
            "retry",
            serde_json::json!({ "queue": queue, "state": "available" }),
        ),
        (
            "purge_dlq",
            serde_json::json!({ "queue": queue, "dead_lettered": false }),
        ),
    ] {
        let status = post_status(
            &app,
            "/api/batch-ops",
            serde_json::json!({ "op_kind": op_kind, "filter": filter, "spec": {} }),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST, "{op_kind}");
    }
    let status = post_status(
        &app,
        "/api/batch-ops",
        serde_json::json!({
            "op_kind": "retry",
            "filter": { "queue": queue },
            "spec": { "op_kind": "purge_dlq" },
        }),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
}

/// Apply chunks of any open operation, as the maintenance leader would,
/// until `id` is finalized.
async fn run_batch_operation_to_completion(
    pool: &sqlx::PgPool,
    id: Uuid,
) -> awa_model::batch_operations::BatchOperation {
    let runner = Uuid::new_v4();
    for _ in 0..100 {
        let outcome = awa_model::batch_operations::run_one_batch_operation_chunk(pool, runner, 100)
            .await
            .unwrap();
        let operation = awa_model::batch_operations::get_batch_operation(pool, id)
            .await
            .unwrap();
        if operation.finalized_at.is_some() {
            assert_eq!(
                operation.state,
                awa_model::batch_operations::BatchOperationState::Completed
            );
            return operation;
        }
        assert!(outcome.claimed, "an open operation is claimed");
    }
    panic!("batch operation {id} did not finalize");
}

async fn post_status(app: &axum::Router, path: &str, payload: Value) -> StatusCode {
    app.clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(path)
                .header("content-type", "application/json")
                .body(Body::from(payload.to_string()))
                .expect("request should build"),
        )
        .await
        .expect("request should succeed")
        .status()
}

/// A never-used install has no queue_storage backend yet, so its DLQ is
/// empty; the read endpoints say so instead of failing, and writes still
/// report that the DLQ is unavailable.
#[tokio::test]
async fn test_dlq_reads_are_empty_before_queue_storage_is_active() {
    let db = awa_testing::setup::TestDatabase::canonical().await;
    let pool = db.pool().clone();
    assert!(awa_model::queue_storage::QueueStorage::active_schema(&pool)
        .await
        .unwrap()
        .is_none());
    let app = awa_ui::router(pool.clone(), std::time::Duration::ZERO)
        .await
        .expect("router should build");

    assert_eq!(get_json(&app, "/api/dlq").await, serde_json::json!([]));
    assert_eq!(
        get_json(&app, "/api/dlq?queue=billing").await,
        serde_json::json!([])
    );
    assert_eq!(
        get_json(&app, "/api/dlq/depth").await,
        serde_json::json!({ "total": 0, "by_queue": [] })
    );
    assert_eq!(get_json(&app, "/api/dlq/42").await, Value::Null);

    assert_eq!(
        post_status(&app, "/api/dlq/42/retry", serde_json::json!({})).await,
        StatusCode::BAD_REQUEST
    );
}

/// A 0.6 server reads any body on the bulk-retry and bulk-purge paths as its
/// flat fields, so the full filter lives on the matching paths, which it
/// answers with 405. Neither path accepts a body that a 0.6 server would
/// read as the whole DLQ while this one narrows it.
#[tokio::test]
async fn test_dlq_bulk_bodies_never_mean_more_on_an_older_server() {
    use awa_model::queue_storage::QueueStorage;

    let db = queue_storage_db().await;
    let pool = db.pool().clone();
    let schema = QueueStorage::active_schema(&pool)
        .await
        .unwrap()
        .expect("queue storage should be active");
    let store = QueueStorage::from_existing_schema(schema).unwrap();
    let queue = "api_dlq_bulk";
    for tag in ["keep", "purge"] {
        awa_model::insert_many(
            &pool,
            &[awa_model::InsertParams {
                kind: "api_dlq_job".to_string(),
                args: serde_json::json!({}),
                opts: awa_model::InsertOpts {
                    queue: queue.to_string(),
                    tags: vec![tag.to_string()],
                    ..Default::default()
                },
            }],
        )
        .await
        .unwrap();
    }
    let claimed = store
        .claim_runtime_batch(&pool, queue, 2, Duration::from_secs(300))
        .await
        .unwrap();
    assert_eq!(claimed.len(), 2);
    for claim in &claimed {
        store
            .fail_to_dlq(
                &pool,
                claim.job.id,
                claim.job.run_lease,
                "poison",
                "bad",
                None,
            )
            .await
            .unwrap()
            .unwrap();
    }
    let depth = |pool: sqlx::PgPool| async move {
        awa_model::dlq::dlq_depth(&pool, Some(queue)).await.unwrap()
    };
    let app = awa_ui::router(pool.clone(), std::time::Duration::ZERO)
        .await
        .expect("router should build");

    for (path, body) in [
        (
            "/api/dlq/bulk-purge",
            serde_json::json!({ "filter": { "tag": "purge" }, "all": true }),
        ),
        (
            "/api/dlq/bulk-retry",
            serde_json::json!({ "queue": queue, "filter": { "tag": "purge" } }),
        ),
        (
            "/api/dlq/purge-matching",
            serde_json::json!({ "filter": { "tag": ["purge", "x"] }, "all": true }),
        ),
        (
            "/api/dlq/retry-matching",
            serde_json::json!({ "queue": queue }),
        ),
    ] {
        let status = post_status(&app, path, body.clone()).await;
        assert!(status.is_client_error(), "{path} {body} -> {status}");
    }
    assert_eq!(
        depth(pool.clone()).await,
        2,
        "a refused body changes nothing"
    );

    let (status, purge) = post_json(
        &app,
        "/api/dlq/purge-matching",
        serde_json::json!({ "filter": { "queue": queue, "tag": "purge" } }),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED, "{purge}");
    let id: Uuid = purge["id"].as_str().unwrap().parse().unwrap();
    let purge = run_batch_operation_to_completion(&pool, id).await;
    assert_eq!(purge.processed, 1);
    assert_eq!(depth(pool.clone()).await, 1);
    let (status, retried) = post_json(
        &app,
        "/api/dlq/bulk-retry",
        serde_json::json!({ "queue": queue, "tag": "keep" }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(retried["count"], serde_json::json!(1));
    assert_eq!(depth(pool.clone()).await, 0);
}

/// `retry-matching` and `purge-matching` submit a batch operation for the
/// filter and answer 202 with it; the DLQ changes only as the operation runs.
#[tokio::test]
async fn test_dlq_matching_endpoints_submit_batch_operations() {
    use awa_model::queue_storage::QueueStorage;

    let db = queue_storage_db().await;
    let pool = db.pool().clone();
    let schema = QueueStorage::active_schema(&pool)
        .await
        .unwrap()
        .expect("queue storage should be active");
    let store = QueueStorage::from_existing_schema(schema).unwrap();
    let queue = "api_dlq_matching";
    for tag in ["retry", "purge", "other"] {
        awa_model::insert_many(
            &pool,
            &[awa_model::InsertParams {
                kind: "api_dlq_matching_job".to_string(),
                args: serde_json::json!({}),
                opts: awa_model::InsertOpts {
                    queue: queue.to_string(),
                    tags: vec![tag.to_string()],
                    ..Default::default()
                },
            }],
        )
        .await
        .unwrap();
    }
    let claimed = store
        .claim_runtime_batch(&pool, queue, 3, Duration::from_secs(300))
        .await
        .unwrap();
    assert_eq!(claimed.len(), 3);
    let mut ids_by_tag = std::collections::HashMap::new();
    for claim in &claimed {
        ids_by_tag.insert(claim.job.tags[0].clone(), claim.job.id);
        store
            .fail_to_dlq(
                &pool,
                claim.job.id,
                claim.job.run_lease,
                "poison",
                "bad",
                None,
            )
            .await
            .unwrap()
            .unwrap();
    }
    let depth = |pool: sqlx::PgPool| async move {
        awa_model::dlq::dlq_depth(&pool, Some(queue)).await.unwrap()
    };
    let app = awa_ui::router(pool.clone(), std::time::Duration::ZERO)
        .await
        .expect("router should build");

    // Refused bodies submit nothing.
    for (path, body) in [
        (
            "/api/dlq/retry-matching",
            serde_json::json!({ "filter": {} }),
        ),
        (
            "/api/dlq/purge-matching",
            serde_json::json!({ "filter": { "dead_lettered": true } }),
        ),
        (
            "/api/dlq/retry-matching",
            serde_json::json!({ "filter": { "queue": queue }, "all": true }),
        ),
        (
            "/api/dlq/purge-matching",
            serde_json::json!({ "filter": { "queue": queue }, "submitted_by": "x" }),
        ),
        (
            "/api/dlq/retry-matching",
            serde_json::json!({ "filter": { "ids": [] } }),
        ),
        (
            "/api/dlq/purge-matching",
            serde_json::json!({ "filter": { "queue": queue, "state": ["failed", "available"] } }),
        ),
    ] {
        let status = post_status(&app, path, body.clone()).await;
        assert!(status.is_client_error(), "{path} {body} -> {status}");
    }
    let operations = get_json(&app, "/api/batch-ops").await;
    assert_eq!(operations, serde_json::json!([]));

    for (path, op_kind, tag) in [
        ("/api/dlq/retry-matching", "retry_from_dlq", "retry"),
        ("/api/dlq/purge-matching", "purge_dlq", "purge"),
    ] {
        let filter = serde_json::json!({ "queue": queue, "tag": tag });
        let (status, operation) =
            post_json(&app, path, serde_json::json!({ "filter": filter })).await;
        assert_eq!(status, StatusCode::ACCEPTED, "{path}: {operation}");
        assert_eq!(operation["op_kind"], serde_json::json!(op_kind));
        assert_eq!(operation["state"], serde_json::json!("pending"));
        assert_eq!(operation["filter"], filter);
        assert_eq!(operation["spec"], serde_json::json!({ "op_kind": op_kind }));
        assert_eq!(operation["submitted_by"], serde_json::json!("http"));
        assert_eq!(operation["processed"], serde_json::json!(0));
        let id = operation["id"].as_str().expect("id should be a string");
        assert_eq!(
            get_json(&app, &format!("/api/batch-ops/{id}")).await,
            operation,
            "the response is the operation as /api/batch-ops/{{id}} returns it"
        );
        assert_eq!(depth(pool.clone()).await, 3, "submitting changes no row");
    }

    let operations = get_json(&app, "/api/batch-ops").await;
    let ids: Vec<Uuid> = operations
        .as_array()
        .unwrap()
        .iter()
        .map(|operation| operation["id"].as_str().unwrap().parse().unwrap())
        .collect();
    assert_eq!(ids.len(), 2);
    for id in ids {
        let operation = run_batch_operation_to_completion(&pool, id).await;
        assert_eq!(
            (operation.processed, operation.skipped, operation.errored),
            (1, 0, 0)
        );
    }

    assert_eq!(depth(pool.clone()).await, 1);
    let remaining = awa_model::dlq::find_dlq(
        &pool,
        &awa_model::JobFilter::new().queue(queue),
        awa_model::DlqPage {
            before_dlq_at: None,
            before_id: None,
            limit: 10,
        },
    )
    .await
    .unwrap();
    assert_eq!(
        remaining.iter().map(|row| row.job.id).collect::<Vec<_>>(),
        vec![ids_by_tag["other"]]
    );
    let retried = awa_model::admin::get_job(&pool, ids_by_tag["retry"])
        .await
        .unwrap();
    assert_eq!(retried.state, awa_model::JobState::Available);
    assert!(
        awa_model::dlq::get_dlq_job(&pool, ids_by_tag["purge"])
            .await
            .unwrap()
            .is_none(),
        "the purged row is gone"
    );
}

/// `cron=` and `reason=` narrow the job and DLQ listings, and
/// `/api/dlq/reasons` groups the DLQ by reason, queue and kind.
#[tokio::test]
async fn test_cron_and_reason_filters_and_dlq_reasons() {
    use awa_model::queue_storage::QueueStorage;

    let db = queue_storage_db().await;
    let pool = db.pool().clone();
    let schema = QueueStorage::active_schema(&pool)
        .await
        .unwrap()
        .expect("queue storage should be active");
    let store = QueueStorage::from_existing_schema(schema).unwrap();
    let queue = "api_cron_reason";
    let params: Vec<awa_model::InsertParams> = ["nightly", "nightly", "hourly"]
        .iter()
        .map(|cron| awa_model::InsertParams {
            kind: "api_cron_reason_job".to_string(),
            args: serde_json::json!({}),
            opts: awa_model::InsertOpts {
                queue: queue.to_string(),
                metadata: serde_json::json!({ "cron_name": cron }),
                ..Default::default()
            },
        })
        .collect();
    let inserted = awa_model::insert_many(&pool, &params).await.unwrap();
    let claimed = store
        .claim_runtime_batch(&pool, queue, 3, Duration::from_secs(300))
        .await
        .unwrap();
    for claim in &claimed {
        let reason = if claim.job.id == inserted[2].id {
            "timeout"
        } else {
            "poison"
        };
        store
            .fail_to_dlq(
                &pool,
                claim.job.id,
                claim.job.run_lease,
                reason,
                "bad",
                None,
            )
            .await
            .unwrap()
            .unwrap();
    }
    let app = awa_ui::router(pool.clone(), std::time::Duration::ZERO)
        .await
        .expect("router should build");
    let ids = |value: Value| -> Vec<i64> {
        let mut ids: Vec<i64> = value
            .as_array()
            .unwrap()
            .iter()
            .map(|row| row["id"].as_i64().unwrap())
            .collect();
        ids.sort_unstable();
        ids
    };

    assert_eq!(
        ids(get_json(&app, "/api/jobs?cron=nightly").await),
        vec![inserted[0].id, inserted[1].id]
    );
    assert_eq!(
        ids(get_json(&app, "/api/dlq?cron=hourly").await),
        vec![inserted[2].id]
    );
    assert_eq!(
        ids(get_json(&app, &format!("/api/dlq?queue={queue}&reason=poison")).await),
        vec![inserted[0].id, inserted[1].id]
    );
    assert_eq!(
        ids(get_json(&app, "/api/jobs?reason=timeout").await),
        vec![inserted[2].id],
        "a reason lists dead-lettered jobs"
    );
    assert_eq!(
        get_json(&app, "/api/jobs?reason=timeout&dead_lettered=false").await,
        serde_json::json!([]),
        "as dead_lettered does, a reason that cannot match lists nothing"
    );
    assert_eq!(
        get_json(&app, "/api/jobs/count?cron=nightly&reason=poison").await["value"],
        serde_json::json!(2)
    );

    // The lists carry the latest errors; the job's own routes carry them all.
    let errors: Vec<_> = (1..=8)
        .map(|n| serde_json::json!({ "error": "bad", "attempt": n }))
        .collect();
    sqlx::query(awa_model::audited_sql(format!(
        "UPDATE {}.dlq_entries SET payload = payload || $1",
        store.schema()
    )))
    .bind(serde_json::json!({ "errors": errors }))
    .execute(&pool)
    .await
    .unwrap();
    let job = inserted[2].id;
    for list in ["/api/jobs?cron=hourly", "/api/dlq?cron=hourly"] {
        assert_eq!(
            get_json(&app, list).await[0]["errors"],
            serde_json::json!(errors[3..]),
            "{list}"
        );
    }
    for detail in [format!("/api/jobs/{job}"), format!("/api/dlq/{job}")] {
        assert_eq!(
            get_json(&app, &detail).await["errors"],
            serde_json::json!(errors),
            "{detail}"
        );
    }

    let groups = get_json(&app, "/api/dlq/reasons").await;
    let groups = groups.as_array().unwrap();
    assert_eq!(groups.len(), 2, "{groups:?}");
    assert_eq!(groups[0]["reason"], serde_json::json!("poison"));
    assert_eq!(groups[0]["queue"], serde_json::json!(queue));
    assert_eq!(groups[0]["kind"], serde_json::json!("api_cron_reason_job"));
    assert_eq!(groups[0]["count"], serde_json::json!(2));
    assert!(groups[0]["oldest"].is_string() && groups[0]["newest"].is_string());
    assert_eq!(groups[1]["reason"], serde_json::json!("timeout"));
    assert_eq!(
        get_json(&app, "/api/dlq/reasons?queue=elsewhere").await,
        serde_json::json!([])
    );
    assert_eq!(
        get_json(&app, "/api/dlq/reasons?kind=api_cron_reason_job&limit=1")
            .await
            .as_array()
            .unwrap()
            .len(),
        1
    );
    for path in [
        "/api/dlq/reasons?reason=poison",
        "/api/dlq/reasons?queue=",
        "/api/dlq/reasons?limit=x",
    ] {
        assert_eq!(
            get_status(&app, path).await.0,
            StatusCode::BAD_REQUEST,
            "{path}"
        );
    }

    let (status, body) = post_json(
        &app,
        "/api/batch-ops/preview",
        serde_json::json!({
            "op_kind": "retry",
            "filter": { "queue": queue, "dlq_reason": "poison" },
            "spec": {}
        }),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST, "{body}");
}

/// Another website must neither read the admin API nor change anything through
/// the browser of someone who can reach it.
#[tokio::test]
async fn test_other_websites_cannot_use_the_admin_api() {
    let _guard = test_lock().lock().await;
    let pool = setup_pool().await;
    let app = awa_ui::router(pool.clone(), std::time::Duration::ZERO)
        .await
        .expect("router should initialize");
    let queue = format!("cross_site_{}", uuid::Uuid::new_v4().simple());
    let send = |method: &str, path: String, headers: &[(&str, &str)]| {
        let mut request = axum::http::Request::builder()
            .method(method)
            .uri(path)
            .header("host", "awa.internal");
        for (name, value) in headers {
            request = request.header(*name, *value);
        }
        let request = request
            .body(axum::body::Body::empty())
            .expect("build request");
        let app = app.clone();
        async move { app.oneshot(request).await.expect("router responds") }
    };
    let other = ("origin", "https://other.example");

    let read = send("GET", "/api/stats".into(), &[other]).await;
    assert!(read.headers().get("access-control-allow-origin").is_none());

    let preflight = send(
        "OPTIONS",
        format!("/api/queues/{queue}/pause"),
        &[other, ("access-control-request-method", "POST")],
    )
    .await;
    assert!(preflight
        .headers()
        .get("access-control-allow-origin")
        .is_none());

    let resume = format!("/api/queues/{queue}/resume");
    let refused = send("POST", resume.clone(), &[other]).await;
    assert_eq!(refused.status(), axum::http::StatusCode::FORBIDDEN);
    let own_page = send("POST", resume.clone(), &[("sec-fetch-site", "same-origin")]).await;
    assert_eq!(own_page.status(), axum::http::StatusCode::OK);
    let script = send("POST", resume, &[]).await;
    assert_eq!(script.status(), axum::http::StatusCode::OK);
}
