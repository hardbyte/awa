#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]
use awa_model::admin::{
    self, QueueRuntimeConfigSnapshot, QueueRuntimeMode, QueueRuntimeSnapshot, RateLimitSnapshot,
    RuntimeOverview, RuntimeSnapshotInput, StorageCapability, TransitionRole,
};
use awa_model::storage::StorageStatusReport;
use axum::body::{to_bytes, Body};
use axum::http::{Request, StatusCode};
use chrono::{Duration, Utc};
use serde_json::Value;
use std::collections::HashMap;
use tower::util::ServiceExt;
use uuid::Uuid;

static TEST_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

async fn setup_pool() -> sqlx::PgPool {
    awa_testing::setup::setup(4).await
}

async fn runtime_api_test_guard() -> tokio::sync::MutexGuard<'static, ()> {
    TEST_LOCK.lock().await
}

async fn clean_runtime_snapshots_for_queue(pool: &sqlx::PgPool, queue: &str) {
    let queue_filter = serde_json::json!([{ "queue": queue }]);
    sqlx::query("DELETE FROM awa.runtime_instances WHERE queues @> $1::jsonb")
        .bind(queue_filter)
        .execute(pool)
        .await
        .expect("failed to clean runtime snapshots for test queue");
}

async fn seed_runtime_snapshot(pool: &sqlx::PgPool, queue: &str, hostname: &str) -> Uuid {
    clean_runtime_snapshots_for_queue(pool, queue).await;
    seed_runtime_snapshot_with(
        pool,
        RuntimeSnapshotInput {
            instance_id: Uuid::new_v4(),
            hostname: Some(hostname.to_string()),
            pid: 1234,
            version: "0.4.0-test".to_string(),
            storage_capability: StorageCapability::Canonical,
            transition_role: TransitionRole::Auto,
            started_at: Utc::now(),
            snapshot_interval_ms: 10_000,
            healthy: true,
            postgres_connected: true,
            poll_loop_alive: true,
            heartbeat_alive: true,
            maintenance_alive: true,
            shutting_down: false,
            leader: true,
            maintenance_leader: true,
            global_max_workers: Some(16),
            queues: vec![QueueRuntimeSnapshot {
                queue: queue.to_string(),
                in_flight: 4,
                overflow_held: Some(1),
                config: weighted_config(3),
                rate_control: None,
            }],
            queue_descriptor_hashes: HashMap::new(),
            job_kind_descriptor_hashes: HashMap::new(),
        },
    )
    .await
}

async fn seed_runtime_snapshot_with(pool: &sqlx::PgPool, snapshot: RuntimeSnapshotInput) -> Uuid {
    admin::upsert_runtime_snapshot(pool, &snapshot)
        .await
        .expect("failed to seed runtime snapshot");

    snapshot.instance_id
}

async fn mark_runtime_snapshot_stale(pool: &sqlx::PgPool, instance_id: Uuid) {
    sqlx::query("UPDATE awa.runtime_instances SET last_seen_at = $2 WHERE instance_id = $1")
        .bind(instance_id)
        .bind(Utc::now() - Duration::minutes(10))
        .execute(pool)
        .await
        .expect("failed to age runtime snapshot");
}

fn weighted_config(weight: u32) -> QueueRuntimeConfigSnapshot {
    QueueRuntimeConfigSnapshot {
        mode: QueueRuntimeMode::Weighted,
        max_workers: None,
        min_workers: Some(2),
        weight: Some(weight),
        global_max_workers: Some(16),
        poll_interval_ms: 200,
        deadline_duration_secs: 300,
        priority_aging_interval_secs: 60,
        claimers: Some(1),
        claim_batch_size: Some(128),
        dlq_enabled: Some(true),
        rate_limit: Some(RateLimitSnapshot {
            max_rate: 5.5,
            burst: 10,
        }),
        heartbeat_interval_ms: Some(30_000),
        fleet_rate_limit: None,
    }
}

#[tokio::test]
async fn test_get_runtime_endpoint_returns_runtime_overview() {
    let _guard = runtime_api_test_guard().await;
    let pool = setup_pool().await;
    let queue = "ui_runtime_api_overview";
    let instance_id = seed_runtime_snapshot(&pool, queue, "runtime-api-worker").await;
    let app = awa_ui::router(pool.clone(), std::time::Duration::ZERO)
        .await
        .expect("router should initialize");

    let response = app
        .oneshot(
            Request::builder()
                .uri("/api/runtime")
                .body(Body::empty())
                .expect("request should build"),
        )
        .await
        .expect("runtime request should succeed");

    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("response body should read");
    let overview: RuntimeOverview =
        serde_json::from_slice(&body).expect("runtime overview should deserialize");

    let instance = overview
        .instances
        .iter()
        .find(|instance| instance.instance_id == instance_id)
        .expect("seeded runtime instance should be present");
    assert_eq!(instance.hostname.as_deref(), Some("runtime-api-worker"));
    assert_eq!(instance.storage_capability, StorageCapability::Canonical);
    assert!(instance.leader);
    assert!(instance.maintenance_alive);
    assert!(instance
        .queues
        .iter()
        .any(|snapshot| snapshot.queue == queue));
}

#[tokio::test]
async fn test_runtime_endpoint_reports_runtimes_that_never_lead() {
    let _guard = runtime_api_test_guard().await;
    let pool = setup_pool().await;
    let queue = "ui_runtime_api_never_leads";
    clean_runtime_snapshots_for_queue(&pool, queue).await;
    let snapshot = RuntimeSnapshotInput {
        instance_id: Uuid::new_v4(),
        hostname: Some("runtime-api-never-leads".to_string()),
        pid: 4321,
        version: "0.6.16-test".to_string(),
        storage_capability: StorageCapability::Canonical,
        transition_role: TransitionRole::Auto,
        started_at: Utc::now(),
        snapshot_interval_ms: 10_000,
        healthy: true,
        postgres_connected: true,
        poll_loop_alive: true,
        heartbeat_alive: true,
        maintenance_alive: true,
        shutting_down: false,
        leader: false,
        maintenance_leader: false,
        global_max_workers: None,
        queues: vec![QueueRuntimeSnapshot {
            queue: queue.to_string(),
            in_flight: 0,
            overflow_held: None,
            config: weighted_config(1),
            rate_control: None,
        }],
        queue_descriptor_hashes: HashMap::new(),
        job_kind_descriptor_hashes: HashMap::new(),
    };
    let instance_id = seed_runtime_snapshot_with(&pool, snapshot).await;
    let app = awa_ui::router(pool.clone(), std::time::Duration::ZERO)
        .await
        .expect("router should initialize");

    let response = app
        .oneshot(
            Request::builder()
                .uri("/api/runtime")
                .body(Body::empty())
                .expect("request should build"),
        )
        .await
        .expect("runtime request should succeed");
    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("response body should read");
    let overview: RuntimeOverview =
        serde_json::from_slice(&body).expect("runtime overview should deserialize");

    let instance = overview
        .instances
        .iter()
        .find(|instance| instance.instance_id == instance_id)
        .expect("seeded runtime instance should be present");
    assert!(!instance.maintenance_leader);
    assert!(!instance.can_take_leadership());
    assert_eq!(
        overview.leader_eligible_instances,
        overview
            .instances
            .iter()
            .filter(|instance| instance.can_take_leadership())
            .count()
    );
}

#[tokio::test]
async fn test_runtime_endpoint_marks_stale_instances_and_excludes_them_from_live_counts() {
    let _guard = runtime_api_test_guard().await;
    let pool = setup_pool().await;
    let queue = "ui_runtime_api_stale";
    clean_runtime_snapshots_for_queue(&pool, queue).await;
    let stale_id = seed_runtime_snapshot_with(
        &pool,
        RuntimeSnapshotInput {
            instance_id: Uuid::new_v4(),
            hostname: Some("stale-worker".to_string()),
            pid: 4001,
            version: "0.4.0-test".to_string(),
            storage_capability: StorageCapability::Canonical,
            transition_role: TransitionRole::Auto,
            started_at: Utc::now() - Duration::minutes(30),
            snapshot_interval_ms: 10_000,
            healthy: true,
            postgres_connected: true,
            poll_loop_alive: true,
            heartbeat_alive: true,
            maintenance_alive: true,
            shutting_down: false,
            leader: true,
            maintenance_leader: true,
            global_max_workers: Some(16),
            queues: vec![QueueRuntimeSnapshot {
                queue: queue.to_string(),
                in_flight: 9,
                overflow_held: Some(4),
                config: weighted_config(5),
                rate_control: None,
            }],
            queue_descriptor_hashes: HashMap::new(),
            job_kind_descriptor_hashes: HashMap::new(),
        },
    )
    .await;
    let live_id = seed_runtime_snapshot_with(
        &pool,
        RuntimeSnapshotInput {
            instance_id: Uuid::new_v4(),
            hostname: Some("live-worker".to_string()),
            pid: 4002,
            version: "0.4.0-test".to_string(),
            storage_capability: StorageCapability::Canonical,
            transition_role: TransitionRole::Auto,
            started_at: Utc::now() - Duration::minutes(5),
            snapshot_interval_ms: 10_000,
            healthy: true,
            postgres_connected: true,
            poll_loop_alive: true,
            heartbeat_alive: true,
            maintenance_alive: true,
            shutting_down: false,
            leader: true,
            maintenance_leader: true,
            global_max_workers: Some(16),
            queues: vec![QueueRuntimeSnapshot {
                queue: queue.to_string(),
                in_flight: 4,
                overflow_held: Some(1),
                config: weighted_config(3),
                rate_control: None,
            }],
            queue_descriptor_hashes: HashMap::new(),
            job_kind_descriptor_hashes: HashMap::new(),
        },
    )
    .await;
    mark_runtime_snapshot_stale(&pool, stale_id).await;
    let app = awa_ui::router(pool.clone(), std::time::Duration::ZERO)
        .await
        .expect("router should initialize");

    let response = app
        .oneshot(
            Request::builder()
                .uri("/api/runtime")
                .body(Body::empty())
                .expect("request should build"),
        )
        .await
        .expect("runtime request should succeed");

    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("response body should read");
    let overview: RuntimeOverview =
        serde_json::from_slice(&body).expect("runtime overview should deserialize");

    let queue_instances: Vec<_> = overview
        .instances
        .iter()
        .filter(|instance| {
            instance
                .queues
                .iter()
                .any(|snapshot| snapshot.queue == queue)
        })
        .collect();
    assert_eq!(queue_instances.len(), 2);
    assert_eq!(queue_instances[0].instance_id, live_id);
    assert!(!queue_instances[0].stale);
    assert!(queue_instances[0].leader);
    assert_eq!(
        queue_instances[0].storage_capability,
        StorageCapability::Canonical
    );

    let stale = queue_instances
        .iter()
        .find(|instance| instance.instance_id == stale_id)
        .copied()
        .expect("stale instance should be present");
    assert!(stale.stale);
    assert!(stale.leader);
}

#[tokio::test]
async fn test_queue_summary_counts_stopped_workers_and_keeps_their_last_config() {
    let _guard = runtime_api_test_guard().await;
    let pool = setup_pool().await;
    let served = "ui_runtime_api_served_with_stale";
    let stopped = "ui_runtime_api_only_stale";
    clean_runtime_snapshots_for_queue(&pool, stopped).await;
    seed_runtime_snapshot(&pool, served, "live-worker").await;
    // Stopped a second apart. The one seen last has weight 7, the others 9.
    let entry = |queue: &str, weight| {
        serde_json::json!(QueueRuntimeSnapshot {
            queue: queue.to_string(),
            in_flight: 99,
            overflow_held: Some(50),
            config: weighted_config(weight),
            rate_control: None,
        })
    };
    sqlx::query(
        "INSERT INTO awa.runtime_instances \
             (instance_id, pid, version, started_at, last_seen_at, snapshot_interval_ms, healthy, \
              postgres_connected, poll_loop_alive, heartbeat_alive, shutting_down, leader, queues) \
         SELECT gen_random_uuid(), age, 'test', now(), now() - make_interval(secs => 60 + age), \
                1000, true, true, true, true, false, false, \
                CASE WHEN age = 1 THEN $1::jsonb ELSE $2::jsonb END \
         FROM generate_series(1, 300) AS age",
    )
    .bind(serde_json::json!([entry(served, 7), entry(stopped, 7)]))
    .bind(serde_json::json!([entry(served, 9), entry(stopped, 9)]))
    .execute(&pool)
    .await
    .expect("failed to seed stopped instances");

    let summaries = admin::queue_runtime_summary(&pool).await;
    sqlx::query("DELETE FROM awa.runtime_instances WHERE version = 'test'")
        .execute(&pool)
        .await
        .expect("failed to clean up stopped instances");
    let summaries = summaries.expect("queue summary should read");
    let summary = |queue: &str| {
        summaries
            .iter()
            .find(|summary| summary.queue == queue)
            .expect("seeded queue should be present")
    };
    let weight = |queue: &str| summary(queue).config.as_ref().and_then(|c| c.weight);

    let mixed = summary(served);
    assert_eq!(mixed.instance_count, 301);
    assert_eq!(mixed.live_instances, 1);
    assert_eq!(mixed.stale_instances, 300);
    assert_eq!(mixed.total_in_flight, 4);
    assert_eq!(mixed.overflow_held_total, Some(1));
    assert_eq!(weight(served), Some(3));
    assert!(!mixed.config_mismatch);

    let gone = summary(stopped);
    assert_eq!(gone.instance_count, 300);
    assert_eq!(gone.live_instances, 0);
    assert_eq!(gone.stale_instances, 300);
    assert_eq!(gone.healthy_instances, 0);
    assert_eq!(gone.total_in_flight, 0);
    assert_eq!(gone.overflow_held_total, Some(0));
    assert_eq!(weight(stopped), Some(7));
    assert!(gone.config_mismatch);
}

#[tokio::test]
async fn test_runtime_endpoint_lists_only_the_latest_stale_instances() {
    let _guard = runtime_api_test_guard().await;
    let pool = setup_pool().await;
    let queue = "ui_runtime_api_many_stale";
    let live_id = seed_runtime_snapshot(&pool, queue, "live-worker").await;
    // One stopped a second after the other, the last one a minute ago.
    let limit = admin::STALE_INSTANCES_LISTED;
    let stopped = limit + 50;
    sqlx::query(
        "INSERT INTO awa.runtime_instances \
             (instance_id, pid, version, started_at, last_seen_at, snapshot_interval_ms, healthy, \
              postgres_connected, poll_loop_alive, heartbeat_alive, shutting_down, leader, queues) \
         SELECT gen_random_uuid(), age, 'test', now(), now() - make_interval(secs => 60 + age), \
                1000, true, true, true, true, false, false, jsonb_build_array() \
         FROM generate_series(1, $1::int) AS age",
    )
    .bind(stopped as i32)
    .execute(&pool)
    .await
    .expect("failed to seed stopped instances");

    let app = awa_ui::router(pool.clone(), std::time::Duration::ZERO)
        .await
        .expect("router should initialize");
    let response = app
        .oneshot(
            Request::builder()
                .uri("/api/runtime")
                .body(Body::empty())
                .expect("request should build"),
        )
        .await
        .expect("runtime request should succeed");
    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("response body should read");
    let overview: RuntimeOverview =
        serde_json::from_slice(&body).expect("runtime overview should deserialize");
    let total: i64 = sqlx::query_scalar("SELECT count(*) FROM awa.runtime_instances")
        .fetch_one(&pool)
        .await
        .expect("failed to count instances");
    sqlx::query("DELETE FROM awa.runtime_instances WHERE version = 'test'")
        .execute(&pool)
        .await
        .expect("failed to clean up stopped instances");

    assert_eq!(overview.total_instances as i64, total);
    assert!(overview.stale_instances as i64 >= stopped);
    assert_eq!(
        overview.live_instances + overview.stale_instances,
        overview.total_instances
    );
    assert!(overview.instances.iter().any(|i| i.instance_id == live_id));
    let stale: Vec<_> = overview.instances.iter().filter(|i| i.stale).collect();
    assert_eq!(stale.len() as i64, limit);
    assert!(stale
        .windows(2)
        .filter(|pair| pair[0].leader == pair[1].leader)
        .all(|pair| pair[0].last_seen_at >= pair[1].last_seen_at));
    let listed: Vec<_> = stale.iter().filter(|i| i.version == "test").collect();
    assert!(listed.iter().any(|i| i.pid == 1));
    assert!(listed.iter().all(|i| i64::from(i.pid) <= limit));
}

#[tokio::test]
async fn test_get_queue_runtime_endpoint_returns_queue_summary() {
    let _guard = runtime_api_test_guard().await;
    let pool = setup_pool().await;
    let queue = "ui_runtime_api_queue_summary";
    seed_runtime_snapshot(&pool, queue, "runtime-queue-worker").await;
    let app = awa_ui::router(pool.clone(), std::time::Duration::ZERO)
        .await
        .expect("router should initialize");

    let response = app
        .oneshot(
            Request::builder()
                .uri("/api/queues/runtime")
                .body(Body::empty())
                .expect("request should build"),
        )
        .await
        .expect("queue runtime request should succeed");

    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("response body should read");
    let payload: Value = serde_json::from_slice(&body).expect("payload should deserialize");
    let queue_summary = payload
        .as_array()
        .expect("queue runtime payload should be an array")
        .iter()
        .find(|entry| entry.get("queue").and_then(Value::as_str) == Some(queue))
        .expect("seeded queue should be present");

    assert_eq!(
        queue_summary.get("instance_count").and_then(Value::as_u64),
        Some(1)
    );
    assert_eq!(
        queue_summary.get("total_in_flight").and_then(Value::as_u64),
        Some(4)
    );
    assert_eq!(
        queue_summary
            .get("config")
            .and_then(|cfg| cfg.get("mode"))
            .and_then(Value::as_str),
        Some("weighted")
    );
    assert_eq!(
        queue_summary
            .get("config")
            .and_then(|cfg| cfg.get("dlq_enabled"))
            .and_then(Value::as_bool),
        Some(true)
    );
    assert_eq!(
        queue_summary
            .get("config")
            .and_then(|cfg| cfg.get("rate_limit"))
            .and_then(|cfg| cfg.get("burst"))
            .and_then(Value::as_u64),
        Some(10)
    );
}

#[tokio::test]
async fn test_queue_runtime_endpoint_treats_unknown_dlq_policy_as_rollout_compatible() {
    let _guard = runtime_api_test_guard().await;
    let pool = setup_pool().await;
    let queue = "ui_runtime_api_queue_dlq_rollout";
    clean_runtime_snapshots_for_queue(&pool, queue).await;

    let mut legacy_config = weighted_config(3);
    legacy_config.dlq_enabled = None;

    seed_runtime_snapshot_with(
        &pool,
        RuntimeSnapshotInput {
            instance_id: Uuid::new_v4(),
            hostname: Some("worker-legacy".to_string()),
            pid: 5101,
            version: "0.5.x-test".to_string(),
            storage_capability: StorageCapability::Canonical,
            transition_role: TransitionRole::Auto,
            started_at: Utc::now() - Duration::minutes(2),
            snapshot_interval_ms: 10_000,
            healthy: true,
            postgres_connected: true,
            poll_loop_alive: true,
            heartbeat_alive: true,
            maintenance_alive: true,
            shutting_down: false,
            leader: true,
            maintenance_leader: true,
            global_max_workers: Some(16),
            queues: vec![QueueRuntimeSnapshot {
                queue: queue.to_string(),
                in_flight: 1,
                overflow_held: Some(0),
                config: legacy_config,
                rate_control: None,
            }],
            queue_descriptor_hashes: HashMap::new(),
            job_kind_descriptor_hashes: HashMap::new(),
        },
    )
    .await;

    seed_runtime_snapshot_with(
        &pool,
        RuntimeSnapshotInput {
            instance_id: Uuid::new_v4(),
            hostname: Some("worker-upgraded".to_string()),
            pid: 5102,
            version: "0.6.0-test".to_string(),
            storage_capability: StorageCapability::Canonical,
            transition_role: TransitionRole::Auto,
            started_at: Utc::now() - Duration::minutes(1),
            snapshot_interval_ms: 10_000,
            healthy: true,
            postgres_connected: true,
            poll_loop_alive: true,
            heartbeat_alive: true,
            maintenance_alive: true,
            shutting_down: false,
            leader: false,
            maintenance_leader: true,
            global_max_workers: Some(16),
            queues: vec![QueueRuntimeSnapshot {
                queue: queue.to_string(),
                in_flight: 2,
                overflow_held: Some(0),
                config: weighted_config(3),
                rate_control: None,
            }],
            queue_descriptor_hashes: HashMap::new(),
            job_kind_descriptor_hashes: HashMap::new(),
        },
    )
    .await;

    let app = awa_ui::router(pool.clone(), std::time::Duration::ZERO)
        .await
        .expect("router should initialize");
    let response = app
        .oneshot(
            Request::builder()
                .uri("/api/queues/runtime")
                .body(Body::empty())
                .expect("request should build"),
        )
        .await
        .expect("queue runtime request should succeed");

    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("response body should read");
    let summaries: Vec<Value> =
        serde_json::from_slice(&body).expect("queue summaries should deserialize");
    let queue_summary = summaries
        .iter()
        .find(|entry| entry.get("queue").and_then(Value::as_str) == Some(queue))
        .expect("seeded queue should be present");

    assert_eq!(
        queue_summary
            .get("config_mismatch")
            .and_then(Value::as_bool),
        Some(false)
    );
    assert_eq!(
        queue_summary
            .get("config")
            .and_then(|cfg| cfg.get("dlq_enabled"))
            .and_then(Value::as_bool),
        Some(true)
    );
}

#[tokio::test]
async fn test_queue_runtime_endpoint_aggregates_live_instances_and_flags_config_mismatch() {
    let _guard = runtime_api_test_guard().await;
    let pool = setup_pool().await;
    let queue = "ui_runtime_api_queue_mismatch";
    clean_runtime_snapshots_for_queue(&pool, queue).await;

    seed_runtime_snapshot_with(
        &pool,
        RuntimeSnapshotInput {
            instance_id: Uuid::new_v4(),
            hostname: Some("worker-a".to_string()),
            pid: 5001,
            version: "0.4.0-test".to_string(),
            storage_capability: StorageCapability::Canonical,
            transition_role: TransitionRole::Auto,
            started_at: Utc::now() - Duration::minutes(2),
            snapshot_interval_ms: 10_000,
            healthy: true,
            postgres_connected: true,
            poll_loop_alive: true,
            heartbeat_alive: true,
            maintenance_alive: true,
            shutting_down: false,
            leader: true,
            maintenance_leader: true,
            global_max_workers: Some(16),
            queues: vec![QueueRuntimeSnapshot {
                queue: queue.to_string(),
                in_flight: 4,
                overflow_held: Some(1),
                config: weighted_config(3),
                rate_control: None,
            }],
            queue_descriptor_hashes: HashMap::new(),
            job_kind_descriptor_hashes: HashMap::new(),
        },
    )
    .await;

    seed_runtime_snapshot_with(
        &pool,
        RuntimeSnapshotInput {
            instance_id: Uuid::new_v4(),
            hostname: Some("worker-b".to_string()),
            pid: 5002,
            version: "0.4.0-test".to_string(),
            storage_capability: StorageCapability::Canonical,
            transition_role: TransitionRole::Auto,
            started_at: Utc::now() - Duration::minutes(1),
            snapshot_interval_ms: 10_000,
            healthy: false,
            postgres_connected: true,
            poll_loop_alive: true,
            heartbeat_alive: false,
            maintenance_alive: true,
            shutting_down: false,
            leader: false,
            maintenance_leader: true,
            global_max_workers: Some(16),
            queues: vec![QueueRuntimeSnapshot {
                queue: queue.to_string(),
                in_flight: 6,
                overflow_held: Some(2),
                config: weighted_config(5),
                rate_control: None,
            }],
            queue_descriptor_hashes: HashMap::new(),
            job_kind_descriptor_hashes: HashMap::new(),
        },
    )
    .await;

    let stale_id = seed_runtime_snapshot_with(
        &pool,
        RuntimeSnapshotInput {
            instance_id: Uuid::new_v4(),
            hostname: Some("worker-stale".to_string()),
            pid: 5003,
            version: "0.4.0-test".to_string(),
            storage_capability: StorageCapability::Canonical,
            transition_role: TransitionRole::Auto,
            started_at: Utc::now() - Duration::minutes(20),
            snapshot_interval_ms: 10_000,
            healthy: true,
            postgres_connected: true,
            poll_loop_alive: true,
            heartbeat_alive: true,
            maintenance_alive: true,
            shutting_down: false,
            leader: false,
            maintenance_leader: true,
            global_max_workers: Some(16),
            queues: vec![QueueRuntimeSnapshot {
                queue: queue.to_string(),
                in_flight: 99,
                overflow_held: Some(50),
                config: weighted_config(9),
                rate_control: None,
            }],
            queue_descriptor_hashes: HashMap::new(),
            job_kind_descriptor_hashes: HashMap::new(),
        },
    )
    .await;
    mark_runtime_snapshot_stale(&pool, stale_id).await;

    let app = awa_ui::router(pool.clone(), std::time::Duration::ZERO)
        .await
        .expect("router should initialize");
    let response = app
        .oneshot(
            Request::builder()
                .uri("/api/queues/runtime")
                .body(Body::empty())
                .expect("request should build"),
        )
        .await
        .expect("queue runtime request should succeed");

    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("response body should read");
    let summaries: Vec<Value> =
        serde_json::from_slice(&body).expect("queue summaries should deserialize");
    let queue_summary = summaries
        .iter()
        .find(|entry| entry.get("queue").and_then(Value::as_str) == Some(queue))
        .expect("seeded queue should be present");

    assert_eq!(
        queue_summary.get("instance_count").and_then(Value::as_u64),
        Some(3)
    );
    assert_eq!(
        queue_summary.get("live_instances").and_then(Value::as_u64),
        Some(2)
    );
    assert_eq!(
        queue_summary.get("stale_instances").and_then(Value::as_u64),
        Some(1)
    );
    assert_eq!(
        queue_summary
            .get("healthy_instances")
            .and_then(Value::as_u64),
        Some(1)
    );
    assert_eq!(
        queue_summary.get("total_in_flight").and_then(Value::as_u64),
        Some(10)
    );
    assert_eq!(
        queue_summary
            .get("overflow_held_total")
            .and_then(Value::as_u64),
        Some(3)
    );
    assert_eq!(
        queue_summary
            .get("config_mismatch")
            .and_then(Value::as_bool),
        Some(true)
    );
    assert_eq!(
        queue_summary
            .get("config")
            .and_then(|cfg| cfg.get("weight"))
            .and_then(Value::as_u64),
        Some(3)
    );
}

#[tokio::test]
async fn test_storage_endpoint_returns_canonical_baseline_report() {
    let _guard = runtime_api_test_guard().await;
    let pool = setup_pool().await;
    // `storage_abort()` only returns to canonical from `prepared` or
    // `mixed_transition`. With v013's auto-finalize-on-fresh-DB
    // promoting straight to `active=queue_storage` whenever a runtime
    // started against this DB earlier, abort is a silent no-op and
    // the test sees `active_engine='queue_storage'`. Reset the
    // singleton row directly so this test's "canonical baseline"
    // precondition holds regardless of what previous tests in the
    // job did to the transition state.
    sqlx::query(
        "UPDATE awa.storage_transition_state \
         SET state = 'canonical', \
             current_engine = 'canonical', \
             prepared_engine = NULL, \
             details = '{}'::jsonb, \
             entered_at = now(), \
             updated_at = now(), \
             finalized_at = NULL, \
             transition_epoch = transition_epoch + 1 \
         WHERE singleton",
    )
    .execute(&pool)
    .await
    .expect("storage state reset should succeed");
    sqlx::query("DELETE FROM awa.runtime_storage_backends")
        .execute(&pool)
        .await
        .expect("storage backend reset should succeed");

    let app = awa_ui::router(pool.clone(), std::time::Duration::ZERO)
        .await
        .expect("router should initialize");

    let response = app
        .oneshot(
            Request::builder()
                .uri("/api/storage")
                .body(Body::empty())
                .expect("request should build"),
        )
        .await
        .expect("storage request should succeed");

    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("response body should read");
    let report: StorageStatusReport =
        serde_json::from_slice(&body).expect("storage report should deserialize");

    // On a canonical-only cluster the readiness gates should all be
    // closed — prepared_engine is None and no queue-storage runtimes
    // are reporting. The blocker lists must be populated so operators
    // can see what's missing before kicking off a rollout.
    assert_eq!(report.status.active_engine, "canonical");
    assert!(report.prepared_queue_storage_schema.is_none());
    assert!(!report.prepared_schema_ready);
    assert!(!report.can_enter_mixed_transition);
    assert!(!report.can_finalize);
    assert!(
        !report.enter_mixed_transition_blockers.is_empty(),
        "canonical baseline should list at least one enter-mixed-transition blocker"
    );
    assert!(
        !report.finalize_blockers.is_empty(),
        "canonical baseline should list at least one finalize blocker"
    );
}

#[tokio::test]
async fn test_storage_endpoint_omits_history_field_by_default() {
    let _guard = runtime_api_test_guard().await;
    let pool = setup_pool().await;
    let app = awa_ui::router(pool.clone(), std::time::Duration::ZERO)
        .await
        .expect("router should initialize");

    let response = app
        .oneshot(
            Request::builder()
                .uri("/api/storage")
                .body(Body::empty())
                .expect("request should build"),
        )
        .await
        .expect("storage request should succeed");

    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("response body should read");

    // The optional `history` field is skipped when serialized so legacy
    // clients (that don't pass ?history=true) see byte-for-byte the same
    // wire shape they did before this change landed.
    let payload: Value = serde_json::from_slice(&body).expect("payload should deserialize");
    assert!(
        payload.get("history").is_none(),
        "history field must be absent when ?history=true is not requested: {payload:?}"
    );

    // And the existing typed shape still deserializes unchanged.
    let report: StorageStatusReport =
        serde_json::from_slice(&body).expect("storage report should deserialize");
    assert!(report.history.is_none());
}

#[tokio::test]
async fn test_storage_endpoint_returns_history_field_when_requested() {
    let _guard = runtime_api_test_guard().await;
    let pool = setup_pool().await;
    let app = awa_ui::router(pool.clone(), std::time::Duration::ZERO)
        .await
        .expect("router should initialize");

    let response = app
        .oneshot(
            Request::builder()
                .uri("/api/storage?history=true")
                .body(Body::empty())
                .expect("request should build"),
        )
        .await
        .expect("storage request should succeed");

    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("response body should read");

    // history is present and an array. In the 0.6 server this is always
    // empty (samples are accumulated client-side, no audit table per
    // #180). The field exists so a future server-side ring buffer can
    // populate it without changing the wire contract.
    let payload: Value = serde_json::from_slice(&body).expect("payload should deserialize");
    let history = payload
        .get("history")
        .expect("history field should be present when ?history=true");
    let samples = history
        .as_array()
        .expect("history should be an array of samples");
    assert!(
        samples.is_empty(),
        "0.6 server should not accumulate samples server-side: {samples:?}"
    );

    // The rest of the payload should still match the schema clients
    // already speak — additive-only contract.
    let report: StorageStatusReport =
        serde_json::from_slice(&body).expect("storage report should deserialize");
    assert!(report.history.is_some());
    assert!(report.history.as_ref().unwrap().is_empty());
}

async fn get_controls(pool: &sqlx::PgPool) -> Value {
    let app = awa_ui::router(pool.clone(), std::time::Duration::ZERO)
        .await
        .expect("router should initialize");
    let response = app
        .oneshot(
            Request::builder()
                .uri("/api/runtime/controls")
                .body(Body::empty())
                .expect("request should build"),
        )
        .await
        .expect("controls request should succeed");
    assert_eq!(response.status(), StatusCode::OK);
    let body = to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("response body should read");
    serde_json::from_slice(&body).expect("controls should be JSON")
}

#[tokio::test]
async fn test_runtime_controls_endpoint_reports_a_prune_halt() {
    use awa_model::runtime_control::{halt, resume, PRUNE_SCOPE};

    let _guard = runtime_api_test_guard().await;
    let pool = setup_pool().await;
    let queue = "ui_runtime_api_controls";
    // A runtime that has reported no observation of the control.
    let instance_id = seed_runtime_snapshot(&pool, queue, "runtime-api-controls").await;

    let halted = halt(&pool, PRUNE_SCOPE, "lock pressure", "drain")
        .await
        .expect("halt should succeed");
    let halt_id = halted.halt_id.expect("a halt has an id");
    let body = get_controls(&pool).await;
    resume(&pool, PRUNE_SCOPE, halt_id)
        .await
        .expect("resume should succeed");

    assert_eq!(body["unavailable"], Value::Null);
    let prune = &body["prune"];
    assert_eq!(prune["requested"]["halt_id"], halt_id.to_string());
    assert_eq!(prune["requested"]["reason"], "lock pressure");
    assert_eq!(prune["state"], "unconfirmed");
    assert!(prune["unobserving_runtimes"]
        .as_array()
        .expect("unobserving runtimes should be a list")
        .iter()
        .any(|runtime| runtime["instance_id"] == instance_id.to_string()
            && runtime["observation_status"] == "missing"));

    let body = get_controls(&pool).await;
    assert_eq!(body["prune"]["requested"]["halt_id"], Value::Null);
    clean_runtime_snapshots_for_queue(&pool, queue).await;
}

/// The page keeps polling this read, so a role or schema that can't serve it
/// gets an answer rather than an error on every poll.
#[tokio::test]
async fn test_runtime_controls_endpoint_says_why_it_has_no_status() {
    let _guard = runtime_api_test_guard().await;
    let pool = setup_pool().await;

    sqlx::query("DELETE FROM awa.runtime_controls")
        .execute(&pool)
        .await
        .expect("control row should delete");
    let body = get_controls(&pool).await;
    sqlx::query("INSERT INTO awa.runtime_controls (scope) VALUES ('maintenance.prune')")
        .execute(&pool)
        .await
        .expect("control row should restore");
    assert_eq!(body["unavailable"], "row_missing", "{body}");
    assert_eq!(body["prune"], Value::Null);

    sqlx::query("ALTER TABLE awa.runtime_controls RENAME TO runtime_controls_hidden")
        .execute(&pool)
        .await
        .expect("table should rename");
    let body = get_controls(&pool).await;
    sqlx::query("ALTER TABLE awa.runtime_controls_hidden RENAME TO runtime_controls")
        .execute(&pool)
        .await
        .expect("table should rename back");
    assert_eq!(body["unavailable"], "not_installed", "{body}");
}
