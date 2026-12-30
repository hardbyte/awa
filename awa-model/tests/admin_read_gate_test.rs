//! Admin reads over the queue-storage ring hold queue prune's gate.
//!
//! A statement over a ring table locks every partition until it ends, so
//! overlapping reads can keep queue prune from ever locking a sealed slot, and
//! a ring that is not pruned stops rotating (#721). A blocked prune takes the
//! gate exclusively and reads that hold it shared wait. That only works if
//! every such read holds it, so a new admin function has to be listed here.

use awa_model::admin::{self, ListJobsFilter};
use awa_model::batch_operations::{
    preview_batch_operation, BatchOperationFilter, BatchOperationSpec,
};
use awa_model::{
    migrations, storage, AwaError, PruneOutcome, QueueStorage, QueueStorageConfig, RotateOutcome,
};
use sqlx::PgPool;
use std::collections::BTreeSet;
use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

type Read = Pin<Box<dyn Future<Output = Result<(), AwaError>> + Send>>;

/// Every admin read that scans ring tables, by name.
fn gated_reads(pool: &PgPool) -> Vec<(&'static str, Read)> {
    macro_rules! read {
        ($name:literal, |$pool:ident| $call:expr) => {{
            let $pool = pool.clone();
            let read: Read = Box::pin(async move { $call.await.map(|_| ()) });
            ($name, read)
        }};
    }
    vec![
        read!("queue_overviews", |p| admin::queue_overviews(&p)),
        read!("queue_overview", |p| admin::queue_overview(&p, "q")),
        read!("list_jobs", |p| admin::list_jobs(
            &p,
            &ListJobsFilter::default()
        )),
        read!("list_jobs_with_latest_errors", |p| {
            admin::list_jobs_with_latest_errors(&p, &ListJobsFilter::default())
        }),
        read!("state_counts", |p| admin::state_counts(&p)),
        read!("job_kind_overviews", |p| admin::job_kind_overviews(&p)),
        read!("job_kind_overview", |p| admin::job_kind_overview(&p, "k")),
        read!("distinct_kinds", |p| admin::distinct_kinds(&p)),
        read!("distinct_queues", |p| admin::distinct_queues(&p)),
        read!("state_timeseries", |p| admin::state_timeseries(&p, 60)),
        read!("preview_batch_operation", |p| async move {
            preview_batch_operation(
                &p,
                BatchOperationSpec::SetPriority { priority: 1 },
                BatchOperationFilter {
                    queue: Some("q".into()),
                    ..Default::default()
                },
            )
            .await
        }),
    ]
}

/// The names in [`gated_reads`].
const GATED_NAMES: &[&str] = &[
    "queue_overviews",
    "queue_overview",
    "list_jobs",
    "list_jobs_with_latest_errors",
    "state_counts",
    "job_kind_overviews",
    "job_kind_overview",
    "distinct_kinds",
    "distinct_queues",
    "state_timeseries",
    "preview_batch_operation",
];

/// Functions that do not hold the gate, and why that is right.
const UNGATED: &[(&str, &[&str])] = &[
    (
        "run by the maintenance leader, which must not wait for its own prune",
        &["queue_overviews_for_maintenance"],
    ),
    (
        "read one job by id, which must not wait for a dashboard",
        &[
            "get_job",
            "get_job_with_source",
            "dump_job",
            "dump_run",
            "check_callback_state",
        ],
    ),
    (
        "read no ring table",
        &[
            "maintenance_eligibility_reportable",
            "list_runtime_instances",
            "another_runtime_can_lead",
            "runtime_overview",
            "queue_runtime_summary",
            "queue_descriptors_for_names",
            "job_kind_descriptors_for_names",
            "list_batch_operations",
            "get_batch_operation",
            "list_dlq",
            "list_dlq_with_latest_errors",
            "get_dlq_job",
            "dlq_depth",
            "dlq_depth_by_queue",
            "count_dlq",
        ],
    ),
    (
        "scan through functions that hold the gate, between short writes",
        &["run_one_batch_operation_chunk", "run_one_default_chunk"],
    ),
    (
        "change jobs, callbacks, queues or bookkeeping rather than report on them",
        &[
            "retry",
            "cancel",
            "cancel_tx",
            "cancel_by_unique_key",
            "cancel_by_unique_key_tx",
            "retry_failed_by_kind",
            "retry_failed_by_queue",
            "discard_failed",
            "pause_queue",
            "resume_queue",
            "drain_queue",
            "sync_queue_descriptors",
            "sync_job_kind_descriptors",
            "upsert_runtime_snapshot",
            "cleanup_runtime_maintenance_eligibility",
            "cleanup_runtime_snapshots",
            "cleanup_stale_descriptors",
            "recompute_dirty_admin_metadata",
            "flush_dirty_admin_metadata",
            "refresh_admin_metadata",
            "bulk_retry",
            "bulk_cancel",
            "retry_failed_by_kind_batch",
            "retry_failed_by_queue_batch",
            "discard_failed_batch",
            "drain_queue_batch",
            "bulk_retry_in_batches",
            "bulk_cancel_in_batches",
            "register_callback",
            "complete_external",
            "complete_external_in_tx",
            "resume_external",
            "resume_external_in_tx",
            "fail_external",
            "fail_external_in_tx",
            "retry_external",
            "retry_external_in_tx",
            "heartbeat_callback",
            "cancel_callback",
            "enter_callback_wait",
            "take_callback_payload",
            "register_callback_with_config",
            "resolve_callback",
            "resolve_callback_in_tx",
            "submit_batch_operation",
            "request_batch_operation_cancellation",
            "cleanup_expired_batch_operations",
            "purge_batch_operations_before",
            "finalize_expired_batch_operation_retention",
            "move_failed_to_dlq",
            "bulk_move_failed_to_dlq",
            "retry_from_dlq",
            "bulk_retry_from_dlq",
            "bulk_retry_from_dlq_batch",
            "bulk_move_failed_to_dlq_batch",
            "purge_dlq_batch",
            "purge_dlq",
            "purge_dlq_job",
            "cleanup_dlq",
        ],
    ),
];

async fn activate_queue_storage(pool: &PgPool) -> QueueStorage {
    migrations::run(pool).await.unwrap();
    let store = QueueStorage::new(QueueStorageConfig::default()).unwrap();
    store.prepare_schema(pool).await.unwrap();
    storage::prepare(
        pool,
        "queue_storage",
        serde_json::json!({ "schema": store.schema() }),
    )
    .await
    .unwrap();
    let gate = uuid::Uuid::new_v4();
    sqlx::query(
        r#"INSERT INTO awa.runtime_instances (
            instance_id, hostname, pid, version, storage_capability, transition_role,
            started_at, last_seen_at, snapshot_interval_ms, healthy, postgres_connected,
            poll_loop_alive, heartbeat_alive, maintenance_alive, shutting_down, leader,
            global_max_workers, queues, queue_descriptor_hashes, job_kind_descriptor_hashes)
        VALUES ($1, 'read-gate-test', 1, 'test', 'queue_storage', 'queue_storage_target',
            now(), now(), 10000, TRUE, TRUE, TRUE, TRUE, TRUE, FALSE, TRUE, NULL,
            '[]'::jsonb, '{}'::jsonb, '{}'::jsonb)"#,
    )
    .bind(gate)
    .execute(pool)
    .await
    .unwrap();
    storage::enter_mixed_transition(pool).await.unwrap();
    storage::finalize(pool).await.unwrap();
    store
}

#[sqlx::test(migrations = false)]
async fn every_admin_scan_waits_for_queue_prune(pool: PgPool) {
    let store = activate_queue_storage(&pool).await;
    let names: Vec<_> = gated_reads(&pool).iter().map(|(name, _)| *name).collect();
    assert_eq!(names, GATED_NAMES);
    for (name, read) in gated_reads(&pool) {
        tokio::time::timeout(Duration::from_secs(30), read)
            .await
            .unwrap_or_else(|_| panic!("{name} waits with the gate open"))
            .unwrap_or_else(|err| panic!("{name}: {err}"));
    }

    let held = store
        .hold_long_reads(&pool, Duration::from_secs(5))
        .await
        .unwrap()
        .expect("nothing else holds the gate");
    for (name, read) in gated_reads(&pool) {
        assert!(
            tokio::time::timeout(Duration::from_millis(500), read)
                .await
                .is_err(),
            "{name} did not wait for queue prune's gate"
        );
    }
    drop(held);
}

/// A pool on the same database that hands out at most `connections`.
async fn small_pool(pool: &PgPool, connections: u32) -> PgPool {
    sqlx::postgres::PgPoolOptions::new()
        .max_connections(connections)
        .acquire_timeout(Duration::from_secs(5))
        .connect_with((*pool.connect_options()).clone())
        .await
        .unwrap()
}

/// A read that held the gate while it waited for a second connection could
/// wait for reads that wait for the gate.
#[sqlx::test(migrations = false)]
async fn every_gated_read_needs_one_connection(pool: PgPool) {
    let store = activate_queue_storage(&pool).await;
    store.enqueue_batch(&pool, "q", 2, 3).await.unwrap();
    let one = small_pool(&pool, 1).await;
    for (name, read) in gated_reads(&one) {
        read.await.unwrap_or_else(|err| panic!("{name}: {err}"));
    }
}

/// The reads that wait for a gated prune can hold every connection it does not.
#[sqlx::test(migrations = false)]
async fn a_gated_prune_needs_no_second_connection(pool: PgPool) {
    let store = activate_queue_storage(&pool).await;
    store.enqueue_batch(&pool, "q", 2, 3).await.unwrap();
    let claimed = store
        .claim_runtime_batch(&pool, "q", 3, Duration::from_secs(60))
        .await
        .unwrap();
    store.complete_runtime_batch(&pool, &claimed).await.unwrap();
    assert!(matches!(
        store.rotate(&pool).await.unwrap(),
        RotateOutcome::Rotated { .. }
    ));

    let small = small_pool(&pool, 2).await;
    let mut held = store
        .hold_long_reads(&small, Duration::from_secs(5))
        .await
        .unwrap()
        .expect("nothing else holds the gate");
    let read = {
        let small = small.clone();
        tokio::spawn(async move { admin::state_counts(&small).await })
    };
    while small.num_idle() > 0 || small.size() < 2 {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    let outcome = store
        .prune_oldest_holding_reads(&mut held, Duration::ZERO)
        .await
        .unwrap();
    assert!(
        matches!(outcome, PruneOutcome::Pruned { .. }),
        "{outcome:?}"
    );
    assert!(!read.is_finished(), "the read waits until the release");
    held.release().await.unwrap();
    read.await.unwrap().unwrap();
}

/// A new public function in these modules has to be placed: behind the gate,
/// or in [`UNGATED`] with a reason.
#[test]
fn every_admin_function_is_placed() {
    let sources = [
        include_str!("../src/admin.rs"),
        include_str!("../src/batch_operations.rs"),
        include_str!("../src/dlq.rs"),
    ];
    let public: BTreeSet<&str> = sources
        .iter()
        .flat_map(|source| source.lines())
        .filter_map(|line| line.strip_prefix("pub async fn "))
        .map(|rest| rest.split(['(', '<']).next().unwrap())
        .collect();
    let gated: BTreeSet<&str> = GATED_NAMES.iter().copied().collect();
    let ungated: BTreeSet<&str> = UNGATED
        .iter()
        .flat_map(|(_, names)| names.iter().copied())
        .collect();
    assert!(gated.is_disjoint(&ungated));
    let placed: BTreeSet<&str> = gated.union(&ungated).copied().collect();
    let unplaced: Vec<_> = public.difference(&placed).collect();
    assert!(
        unplaced.is_empty(),
        "{unplaced:?}: a function that scans ring tables must hold queue prune's gate and be \
         added to gated_reads(); any other goes in UNGATED under its reason"
    );
    let gone: Vec<_> = placed.difference(&public).collect();
    assert!(gone.is_empty(), "{gone:?} no longer exist");
}
