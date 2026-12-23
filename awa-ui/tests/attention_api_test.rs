//! `GET /api/stats/attention`: running jobs past their deadline or with a
//! stale heartbeat, and callbacks about to time out, on queue storage
//! (materialised leases and open receipt claims) and on the canonical
//! engine; where the heartbeat interval comes from; and parameter
//! validation.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use awa_model::admin::{
    self, QueueRuntimeConfigSnapshot, QueueRuntimeMode, QueueRuntimeSnapshot, RuntimeSnapshotInput,
    StorageCapability, TransitionRole,
};
use awa_model::queue_storage::{ClaimedRuntimeJob, QueueStorage};
use awa_testing::setup::TestDatabase;
use axum::body::{to_bytes, Body};
use axum::http::{Request, StatusCode};
use chrono::{DateTime, Utc};
use serde::Deserialize;
use sqlx::PgPool;
use std::collections::HashMap;
use std::time::Duration;
use tower::util::ServiceExt;
use uuid::Uuid;

#[derive(Debug, Deserialize)]
struct Count {
    count: i64,
    examples: Vec<i64>,
}

#[derive(Debug, Deserialize)]
struct Attention {
    observed_at: DateTime<Utc>,
    stuck: Count,
    past_deadline: Count,
    stale_heartbeat: Count,
    heartbeat_interval_ms: u64,
    heartbeat_interval_source: String,
    stale_after_ms: u64,
    callback_timeouts: Count,
    callbacks_overdue: i64,
    callback_minutes: u32,
}

async fn get(app: &axum::Router, uri: &str) -> (StatusCode, Vec<u8>) {
    let response = app
        .clone()
        .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = response.status();
    let body = to_bytes(response.into_body(), usize::MAX).await.unwrap();
    (status, body.to_vec())
}

async fn attention(app: &axum::Router, uri: &str) -> Attention {
    let (status, body) = get(app, uri).await;
    assert_eq!(
        status,
        StatusCode::OK,
        "{uri}: {}",
        String::from_utf8_lossy(&body)
    );
    serde_json::from_slice(&body).unwrap()
}

async fn insert(pool: &PgPool, queue: &str, count: usize) -> Vec<i64> {
    let params: Vec<_> = (0..count)
        .map(|_| awa_model::InsertParams {
            kind: "attention".to_string(),
            args: serde_json::json!({}),
            opts: awa_model::InsertOpts {
                queue: queue.to_string(),
                ..Default::default()
            },
        })
        .collect();
    awa_model::insert_many(pool, &params)
        .await
        .unwrap()
        .into_iter()
        .map(|job| job.id)
        .collect()
}

/// Enqueue one job on its own queue and claim it, so its claim is a batch of
/// its own.
async fn claim_one(pool: &PgPool, store: &QueueStorage, queue: &str) -> ClaimedRuntimeJob {
    insert(pool, queue, 1).await;
    let mut claims = store
        .claim_runtime_batch(pool, queue, 1, Duration::from_secs(300))
        .await
        .unwrap();
    assert_eq!(claims.len(), 1, "{queue}");
    claims.pop().unwrap()
}

async fn execute(pool: &PgPool, sql: &str, job_id: i64) {
    sqlx::query(sqlx::AssertSqlSafe(sql.to_string()))
        .bind(job_id)
        .execute(pool)
        .await
        .unwrap();
}

fn sorted(mut ids: Vec<i64>) -> Vec<i64> {
    ids.sort_unstable();
    ids
}

fn snapshot(heartbeat_interval_ms: Option<u64>) -> RuntimeSnapshotInput {
    RuntimeSnapshotInput {
        instance_id: Uuid::new_v4(),
        hostname: Some("attention-worker".to_string()),
        pid: 1,
        version: "0.7.0-test".to_string(),
        storage_capability: StorageCapability::QueueStorage,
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
        global_max_workers: None,
        queues: vec![QueueRuntimeSnapshot {
            queue: "att_any".to_string(),
            in_flight: 0,
            overflow_held: None,
            rate_control: None,
            config: QueueRuntimeConfigSnapshot {
                mode: QueueRuntimeMode::HardReserved,
                max_workers: Some(4),
                min_workers: None,
                weight: None,
                global_max_workers: None,
                poll_interval_ms: 200,
                deadline_duration_secs: 300,
                priority_aging_interval_secs: 60,
                claimers: Some(1),
                claim_batch_size: Some(16),
                dlq_enabled: Some(false),
                rate_limit: None,
                heartbeat_interval_ms,
                fleet_rate_limit: None,
            },
        }],
        queue_descriptor_hashes: HashMap::new(),
        job_kind_descriptor_hashes: HashMap::new(),
    }
}

#[tokio::test]
async fn invalid_parameters_are_refused() {
    let db = TestDatabase::canonical().await;
    let app = awa_ui::router(db.pool().clone(), Duration::ZERO)
        .await
        .unwrap();
    for query in [
        "callback_minutes=0",
        "callback_minutes=1441",
        "callback_minutes=abc",
        "callback_minutes=",
        "minutes=60",
        "queue=default",
    ] {
        let uri = format!("/api/stats/attention?{query}");
        let (status, body) = get(&app, &uri).await;
        assert_eq!(
            status,
            StatusCode::BAD_REQUEST,
            "{uri}: {}",
            String::from_utf8_lossy(&body)
        );
    }
    let defaults = attention(&app, "/api/stats/attention").await;
    assert_eq!(defaults.callback_minutes, 10);
    assert_eq!(defaults.stuck.count, 0);
    assert!(defaults.stuck.examples.is_empty());
    assert_eq!(defaults.callback_timeouts.count, 0);
    let day = attention(&app, "/api/stats/attention?callback_minutes=1440").await;
    assert_eq!(day.callback_minutes, 1440);
}

#[tokio::test]
async fn a_live_runtime_that_reports_no_interval_counts_as_the_default() {
    let db = TestDatabase::canonical().await;
    let pool = db.pool().clone();
    let app = awa_ui::router(pool.clone(), Duration::ZERO).await.unwrap();

    admin::upsert_runtime_snapshot(&pool, &snapshot(Some(1_000)))
        .await
        .unwrap();
    let fast = attention(&app, "/api/stats/attention").await;
    assert_eq!(fast.heartbeat_interval_source, "runtime");
    assert_eq!(fast.heartbeat_interval_ms, 1_000);

    // An older runtime alongside it heartbeats at the default, so its
    // attempts are measured against 30 s, not 1 s.
    admin::upsert_runtime_snapshot(&pool, &snapshot(None))
        .await
        .unwrap();
    let mixed = attention(&app, "/api/stats/attention").await;
    assert_eq!(mixed.heartbeat_interval_source, "runtime");
    assert_eq!(mixed.heartbeat_interval_ms, 30_000);
    assert_eq!(mixed.stale_after_ms, 90_000);
}

#[tokio::test]
async fn queue_storage_counts_leases_and_open_claims() {
    let db = TestDatabase::queue_storage().await;
    let pool = db.pool().clone();
    let schema = QueueStorage::active_schema(&pool)
        .await
        .unwrap()
        .expect("queue storage is active");
    let store = QueueStorage::from_existing_schema(schema.clone()).unwrap();
    let batches = format!("{schema}.lease_claim_batches");

    // Open receipt claims, each its own batch.
    let past_deadline = claim_one(&pool, &store, "att_deadline").await.job.id;
    execute(
        &pool,
        &format!("UPDATE {batches} SET deadline_at = now() - interval '1 minute' WHERE $1 = ANY(job_ids)"),
        past_deadline,
    )
    .await;
    // Claimed ten minutes ago and never heartbeated: past the first-heartbeat
    // window, so stale.
    let silent = claim_one(&pool, &store, "att_silent").await.job.id;
    execute(
        &pool,
        &format!("UPDATE {batches} SET claimed_at = now() - interval '10 minutes' WHERE $1 = ANY(job_ids)"),
        silent,
    )
    .await;
    // Claimed just now with no heartbeat yet: within the window, not stale.
    let fresh = claim_one(&pool, &store, "att_fresh").await.job.id;
    // Claimed long ago but heartbeating.
    let beating = claim_one(&pool, &store, "att_beating").await;
    execute(
        &pool,
        &format!("UPDATE {batches} SET claimed_at = now() - interval '10 minutes' WHERE $1 = ANY(job_ids)"),
        beating.job.id,
    )
    .await;
    assert_eq!(
        store
            .heartbeat_batch(&pool, &[(beating.job.id, beating.job.run_lease)])
            .await
            .unwrap(),
        1
    );

    // Materialised leases: one running with an old heartbeat, three waiting
    // for callbacks timing out in a minute's past, five minutes and an hour.
    let lease = claim_one(&pool, &store, "att_lease").await;
    store
        .register_callback(
            &pool,
            lease.job.id,
            lease.job.run_lease,
            Duration::from_secs(3600),
        )
        .await
        .unwrap();
    for sql in [
        format!("UPDATE {schema}.leases SET heartbeat_at = now() - interval '10 minutes' WHERE job_id = $1"),
        format!("UPDATE {schema}.attempt_state SET heartbeat_at = now() - interval '10 minutes' WHERE job_id = $1"),
    ] {
        execute(&pool, &sql, lease.job.id).await;
    }
    let mut waiting = Vec::new();
    for (queue, timeout) in [
        ("att_overdue", Duration::from_secs(300)),
        ("att_soon", Duration::from_secs(300)),
        ("att_later", Duration::from_secs(3600)),
    ] {
        let claim = claim_one(&pool, &store, queue).await;
        let callback = store
            .register_callback(&pool, claim.job.id, claim.job.run_lease, timeout)
            .await
            .unwrap();
        assert!(store
            .enter_callback_wait(&pool, claim.job.id, claim.job.run_lease, callback)
            .await
            .unwrap());
        waiting.push(claim.job.id);
    }
    let [overdue, soon, later] = waiting[..] else {
        unreachable!()
    };
    execute(
        &pool,
        &format!("UPDATE {schema}.leases SET callback_timeout_at = now() - interval '1 minute' WHERE job_id = $1"),
        overdue,
    )
    .await;

    let app = awa_ui::router(pool.clone(), Duration::ZERO).await.unwrap();
    let counts = attention(&app, "/api/stats/attention").await;
    assert_eq!(counts.heartbeat_interval_source, "default");
    assert_eq!(counts.heartbeat_interval_ms, 30_000);
    assert_eq!(counts.stale_after_ms, 90_000);
    assert!((Utc::now() - counts.observed_at).num_seconds().abs() < 60);

    assert_eq!(counts.past_deadline.count, 1);
    assert_eq!(counts.past_deadline.examples, vec![past_deadline]);
    assert_eq!(counts.stale_heartbeat.count, 2);
    assert_eq!(
        sorted(counts.stale_heartbeat.examples.clone()),
        sorted(vec![silent, lease.job.id])
    );
    assert_eq!(counts.stuck.count, 3);
    assert_eq!(
        sorted(counts.stuck.examples.clone()),
        sorted(vec![past_deadline, silent, lease.job.id])
    );
    for id in [fresh, beating.job.id] {
        assert!(!counts.stuck.examples.contains(&id), "{id} is not stuck");
    }
    // The earliest timeout first.
    assert_eq!(counts.callback_timeouts.count, 2);
    assert_eq!(counts.callback_timeouts.examples, vec![overdue, soon]);
    assert_eq!(counts.callbacks_overdue, 1);

    let wide = attention(&app, "/api/stats/attention?callback_minutes=120").await;
    assert_eq!(wide.callback_minutes, 120);
    assert_eq!(wide.callback_timeouts.examples, vec![overdue, soon, later]);
    let narrow = attention(&app, "/api/stats/attention?callback_minutes=1").await;
    assert_eq!(narrow.callback_timeouts.examples, vec![overdue]);

    // A live runtime heartbeating every ten minutes moves the stale line to
    // thirty: neither ten-minute-old heartbeat counts.
    admin::upsert_runtime_snapshot(&pool, &snapshot(Some(600_000)))
        .await
        .unwrap();
    // One that doesn't report an interval counts as 30 s, under the ten
    // minutes; one no longer live is left out.
    admin::upsert_runtime_snapshot(&pool, &snapshot(None))
        .await
        .unwrap();
    let gone = snapshot(Some(3_600_000));
    admin::upsert_runtime_snapshot(&pool, &gone).await.unwrap();
    sqlx::query(
        "UPDATE awa.runtime_instances SET last_seen_at = now() - interval '10 minutes' \
         WHERE instance_id = $1",
    )
    .bind(gone.instance_id)
    .execute(&pool)
    .await
    .unwrap();
    let slow = attention(&app, "/api/stats/attention").await;
    assert_eq!(slow.heartbeat_interval_source, "runtime");
    assert_eq!(slow.heartbeat_interval_ms, 600_000);
    assert_eq!(slow.stale_after_ms, 1_800_000);
    assert_eq!(slow.stale_heartbeat.count, 0);
    assert_eq!(slow.stuck.examples, vec![past_deadline]);
}

#[tokio::test]
async fn queue_storage_examples_are_capped_and_ordered_across_sources() {
    let db = TestDatabase::queue_storage().await;
    let pool = db.pool().clone();
    let schema = QueueStorage::active_schema(&pool)
        .await
        .unwrap()
        .expect("queue storage is active");
    let store = QueueStorage::from_existing_schema(schema.clone()).unwrap();

    // Eight claims past their deadline, the n-th n minutes ago, and one
    // materialised lease twenty minutes past its deadline.
    let mut claimed = Vec::new();
    for n in 1..=8 {
        let id = claim_one(&pool, &store, &format!("att_cap_{n}"))
            .await
            .job
            .id;
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "UPDATE {schema}.lease_claim_batches \
             SET deadline_at = now() - make_interval(mins => $2) WHERE $1 = ANY(job_ids)"
        )))
        .bind(id)
        .bind(n)
        .execute(&pool)
        .await
        .unwrap();
        claimed.push(id);
    }
    let lease = claim_one(&pool, &store, "att_cap_lease").await;
    store
        .register_callback(
            &pool,
            lease.job.id,
            lease.job.run_lease,
            Duration::from_secs(3600),
        )
        .await
        .unwrap();
    execute(
        &pool,
        &format!(
            "UPDATE {schema}.leases SET deadline_at = now() - interval '20 minutes' WHERE job_id = $1"
        ),
        lease.job.id,
    )
    .await;

    let app = awa_ui::router(pool.clone(), Duration::ZERO).await.unwrap();
    let counts = attention(&app, "/api/stats/attention").await;
    assert_eq!(counts.past_deadline.count, 9);
    let mut expected = vec![lease.job.id];
    expected.extend(claimed.iter().rev().take(4));
    assert_eq!(counts.past_deadline.examples, expected);
    assert_eq!(counts.stuck.count, 9);
    assert_eq!(counts.stuck.examples, expected);
}

#[tokio::test]
async fn canonical_counts_running_and_waiting_jobs() {
    let db = TestDatabase::canonical().await;
    let pool = db.pool().clone();
    let ids = insert(&pool, "att_canonical", 6).await;
    let [past_deadline, stale, fresh, overdue, soon, later] = ids[..] else {
        unreachable!()
    };
    let running = "UPDATE awa.jobs_hot SET state = 'running', attempt = 1, run_lease = 1, \
                   attempted_at = now(), heartbeat_at = now() WHERE id = $1";
    for id in [past_deadline, stale, fresh] {
        execute(&pool, running, id).await;
    }
    execute(
        &pool,
        "UPDATE awa.jobs_hot SET deadline_at = now() - interval '1 minute' WHERE id = $1",
        past_deadline,
    )
    .await;
    execute(
        &pool,
        "UPDATE awa.jobs_hot SET heartbeat_at = now() - interval '5 minutes' WHERE id = $1",
        stale,
    )
    .await;
    for (id, offset) in [
        (overdue, "-1 minute"),
        (soon, "5 minutes"),
        (later, "1 hour"),
    ] {
        execute(
            &pool,
            &format!(
                "UPDATE awa.jobs_hot SET state = 'waiting_external', attempt = 1, run_lease = 1, \
                 attempted_at = now(), callback_id = gen_random_uuid(), \
                 callback_timeout_at = now() + interval '{offset}' WHERE id = $1"
            ),
            id,
        )
        .await;
    }

    let app = awa_ui::router(pool.clone(), Duration::ZERO).await.unwrap();
    let counts = attention(&app, "/api/stats/attention").await;
    assert_eq!(counts.past_deadline.examples, vec![past_deadline]);
    assert_eq!(counts.stale_heartbeat.examples, vec![stale]);
    assert_eq!(counts.stuck.count, 2);
    assert!(!counts.stuck.examples.contains(&fresh));
    assert_eq!(counts.callback_timeouts.examples, vec![overdue, soon]);
    assert_eq!(counts.callbacks_overdue, 1);
    let wide = attention(&app, "/api/stats/attention?callback_minutes=120").await;
    assert_eq!(wide.callback_timeouts.examples, vec![overdue, soon, later]);
}
