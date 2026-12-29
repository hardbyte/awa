//! Admin reads over the queue-storage rings hold ring prune's gate.
//!
//! A statement over a ring table locks every partition until it ends, so
//! overlapping reads can keep prune from ever locking a sealed slot, and
//! a ring that is not pruned stops rotating (#721). A blocked prune takes the
//! gate exclusively and reads that hold it shared wait. That only works if
//! every such read holds it, so a new admin function has to be listed here.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use awa_model::admin::{self, AttentionQuery};
use awa_model::batch_operations::{
    preview_batch_operation, BatchOperationFilter, BatchOperationSpec,
};
use awa_model::filter::{JobFilter, JobPage};
use awa_model::{migrations, AwaError, QueueStorage, QueueStorageConfig};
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
        read!("find_jobs", |p| admin::find_jobs(
            &p,
            &JobFilter::default(),
            JobPage::default()
        )),
        read!("find_jobs_with_source", |p| admin::find_jobs_with_source(
            &p,
            &JobFilter::default(),
            JobPage::default()
        )),
        read!("find_jobs_with_latest_errors", |p| {
            admin::find_jobs_with_latest_errors(&p, &JobFilter::default(), JobPage::default())
        }),
        read!("list_jobs", |p| {
            #[allow(deprecated)]
            admin::list_jobs(&p, &admin::ListJobsFilter::default())
        }),
        read!("count_jobs", |p| admin::count_jobs(
            &p,
            &JobFilter::default()
        )),
        read!("state_counts", |p| admin::state_counts(&p)),
        read!("job_kind_overviews", |p| admin::job_kind_overviews(&p)),
        read!("job_kind_overview", |p| admin::job_kind_overview(&p, "k")),
        read!("state_timeseries", |p| admin::state_timeseries(&p, 60)),
        read!("attention_counts", |p| admin::attention_counts(
            &p,
            &AttentionQuery::default()
        )),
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
    "find_jobs",
    "find_jobs_with_source",
    "find_jobs_with_latest_errors",
    "list_jobs",
    "count_jobs",
    "state_counts",
    "job_kind_overviews",
    "job_kind_overview",
    "state_timeseries",
    "attention_counts",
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
        "read one queue slot per statement, so prune can take the others",
        &["distinct_kinds", "distinct_queues"],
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
            "get_dlq_job",
            "dlq_depth",
            "dlq_depth_by_queue",
            "attempt_instances",
            "runtime_attempts",
            "live_queue_rate_weights",
            "queue_override_application",
            "queue_runtime_overrides",
            "queue_runtime_override_state",
            "queue_runtime_override_states_for",
            "find_batch_operation",
            "find_dlq",
            "find_dlq_with_latest_errors",
            "dlq_metadata_for",
            "dlq_reasons",
            "job_outcomes",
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
            "purge_dlq_matching",
            "purge_dlq_matching_before",
            "bulk_retry_from_dlq_matching",
            "set_queue_runtime_overrides",
            "set_queue_runtime_overrides_audited",
            "clear_queue_runtime_overrides",
            "clear_queue_runtime_overrides_audited",
            "upsert_runtime_snapshot_on",
            "cleanup_runtime_attempts",
            "complete_external_with",
            "complete_external_with_in_tx",
            "complete_external_reporting_output",
            "complete_external_reporting_output_in_tx",
            "purge_dlq",
            "purge_dlq_job",
            "cleanup_dlq",
        ],
    ),
];

#[sqlx::test(migrations = false)]
async fn every_admin_scan_waits_for_ring_prune(pool: PgPool) {
    migrations::run(&pool).await.unwrap();
    let store = QueueStorage::new(QueueStorageConfig::default()).unwrap();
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
            "{name} did not wait for ring prune's gate"
        );
    }
    drop(held);
}

/// A read that took a second connection while it holds the gate could wait for
/// one that a read queued behind a prune holds, while that prune waits for it.
#[sqlx::test(migrations = false)]
async fn every_gated_read_runs_on_one_connection(pool: PgPool) {
    migrations::run(&pool).await.unwrap();
    let single = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .acquire_timeout(Duration::from_secs(3))
        .connect_with((*pool.connect_options()).clone())
        .await
        .unwrap();
    // A job for the reads that load what they find.
    awa_model::insert_with(&single, &OneJob {}, awa_model::InsertOpts::default())
        .await
        .unwrap();
    for (name, read) in gated_reads(&single) {
        read.await.unwrap_or_else(|err| panic!("{name}: {err}"));
    }
}

#[derive(serde::Serialize, serde::Deserialize, awa_model::JobArgs)]
struct OneJob {}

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
        "{unplaced:?}: a function that scans ring tables must hold ring prune's gate and be \
         added to gated_reads(); any other goes in UNGATED under its reason"
    );
    let gone: Vec<_> = placed.difference(&public).collect();
    assert!(gone.is_empty(), "{gone:?} no longer exist");
}

/// One statement over the queue ring holds every slot back from prune for as
/// long as it takes, and dashboards run such reads back to back.
#[sqlx::test(migrations = false)]
async fn the_queue_ring_is_read_one_slot_at_a_time(pool: PgPool) {
    migrations::run(&pool).await.unwrap();
    let store = QueueStorage::new(QueueStorageConfig::default()).unwrap();
    store.enqueue_batch(&pool, "slots", 1, 5).await.unwrap();
    for name in [
        "distinct_kinds",
        "distinct_queues",
        "job_kind_overviews",
        "queue_overviews",
        "state_counts",
        "find_jobs",
    ] {
        // The read stops at slot 5, after it has read some slots.
        let mut blocker = pool.begin().await.unwrap();
        sqlx::query("LOCK TABLE awa.ready_entries_5, awa.done_entries_5 IN ACCESS EXCLUSIVE MODE")
            .execute(&mut *blocker)
            .await
            .unwrap();
        let reading = tokio::spawn({
            let pool = pool.clone();
            async move {
                match name {
                    "distinct_kinds" => admin::distinct_kinds(&pool).await.map(|_| ()),
                    "distinct_queues" => admin::distinct_queues(&pool).await.map(|_| ()),
                    "job_kind_overviews" => admin::job_kind_overviews(&pool).await.map(|_| ()),
                    "queue_overviews" => admin::queue_overviews(&pool).await.map(|_| ()),
                    "state_counts" => admin::state_counts(&pool).await.map(|_| ()),
                    _ => admin::find_jobs(&pool, &JobFilter::default(), JobPage::default())
                        .await
                        .map(|_| ()),
                }
            }
        });
        let held = tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                // Null when the read waits for slot 5 and holds nothing.
                let held: Vec<Option<String>> = sqlx::query_scalar(
                    "SELECT held.relation::regclass::text FROM pg_locks AS waiting \
                     LEFT JOIN pg_locks AS held ON held.pid = waiting.pid AND held.granted \
                       AND held.locktype = 'relation' \
                     WHERE NOT waiting.granted \
                       AND waiting.relation IN ('awa.done_entries_5'::regclass, \
                                                'awa.ready_entries_5'::regclass)",
                )
                .fetch_all(&pool)
                .await
                .unwrap();
                if !held.is_empty() {
                    return held;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("{name} never reached slot 5"));
        let of_ring: Vec<_> = held
            .iter()
            .flatten()
            .filter(|relation| {
                ["ready_", "done_entries", "receipt_completion_"]
                    .iter()
                    .any(|table| relation.contains(table))
                    && !relation.contains("_5")
            })
            .collect();
        assert!(of_ring.is_empty(), "{name} also holds {of_ring:?}");
        blocker.rollback().await.unwrap();
        reading.await.unwrap().unwrap();
    }
}

/// The lists of kinds and queues read slot after slot without a snapshot. A
/// job that moves from a slot they have yet to read into one they have read
/// must still be listed.
#[sqlx::test(migrations = false)]
async fn distinct_names_include_a_job_that_moves_during_the_read(pool: PgPool) {
    migrations::run(&pool).await.unwrap();
    let store = QueueStorage::new(QueueStorageConfig::default()).unwrap();
    store.configure_ring_parking(&pool, true).await.unwrap();
    for (what, table, from, to, removal) in [
        (
            "prune carries a failed job into the live slot",
            "done_entries",
            1,
            0,
            "TRUNCATE awa.ready_entries_1, awa.done_entries_1",
        ),
        (
            "compaction moves a parked job",
            "ready_entries",
            1001,
            1000,
            "DELETE FROM awa.ready_entries_1001",
        ),
    ] {
        for kinds in [true, false] {
            let insert = |slot: i32| {
                let (state, value) = match table {
                    "done_entries" => (", state", ", 'failed'"),
                    _ => ("", ""),
                };
                sqlx::query(sqlx::AssertSqlSafe(format!(
                    "INSERT INTO awa.{table}
                         (ready_slot, ready_generation, job_id, kind, queue, priority,
                          lane_seq, run_lease{state})
                     VALUES ({slot}, 0, 1, 'moving', 'moving', 2, 1, 1{value})"
                )))
            };
            insert(from).execute(&pool).await.unwrap();
            let mut mover = pool.begin().await.unwrap();
            sqlx::query(sqlx::AssertSqlSafe(format!(
                "LOCK TABLE awa.ready_entries_{from}, awa.done_entries_{from}
                 IN ACCESS EXCLUSIVE MODE"
            )))
            .execute(&mut *mover)
            .await
            .unwrap();
            let reading = tokio::spawn({
                let pool = pool.clone();
                async move {
                    if kinds {
                        admin::distinct_kinds(&pool).await
                    } else {
                        admin::distinct_queues(&pool).await
                    }
                }
            });
            tokio::time::timeout(Duration::from_secs(20), async {
                while !sqlx::query_scalar::<_, bool>(
                    "SELECT EXISTS (SELECT 1 FROM pg_locks
                     WHERE NOT granted AND relation = to_regclass($1))",
                )
                .bind(format!("awa.ready_entries_{from}"))
                .fetch_one(&pool)
                .await
                .unwrap()
                {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("the read waits for the slot");
            insert(to).execute(&mut *mover).await.unwrap();
            sqlx::query(removal).execute(&mut *mover).await.unwrap();
            mover.commit().await.unwrap();
            assert_eq!(reading.await.unwrap().unwrap(), ["moving"], "{what}");
            sqlx::query(sqlx::AssertSqlSafe(format!("DELETE FROM awa.{table}")))
                .execute(&pool)
                .await
                .unwrap();
        }
    }
}

/// Looking up the kind of every completed job is the longest admin read, so it
/// must not hold prune's gate from one queue slot to the next.
#[sqlx::test(migrations = false)]
async fn completed_kind_counts_let_a_blocked_prune_through_between_slots(pool: PgPool) {
    migrations::run(&pool).await.unwrap();
    for slot in [2, 5] {
        sqlx::query(sqlx::AssertSqlSafe(format!(
            "WITH ready AS (
                 INSERT INTO awa.ready_entries
                     (ready_slot, ready_generation, job_id, kind, queue, priority, lane_seq)
                 VALUES ({slot}, 0, {slot}, 'done', 'done', 2, {slot})
             )
             INSERT INTO awa.receipt_completion_batches
                 (ready_slot, ready_generation, claim_slot, queue, priority, completed_count,
                  job_ids, run_leases, lane_seqs, attempts, attempted_ats)
             VALUES ({slot}, 0, 0, 'done', 2, 1, '{{{slot}}}', '{{1}}', '{{{slot}}}', '{{1}}',
                     ARRAY[now()])"
        )))
        .execute(&pool)
        .await
        .unwrap();
    }

    // Stops the read at slot 5. Nothing but the completed counts reads this
    // table.
    let mut blocker = pool.begin().await.unwrap();
    sqlx::query("LOCK TABLE awa.receipt_completion_batches_5 IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *blocker)
        .await
        .unwrap();
    let reading = tokio::spawn({
        let pool = pool.clone();
        async move { admin::job_kind_overviews(&pool).await }
    });
    let waits = |what: &'static str, sql: &'static str| {
        let pool = pool.clone();
        async move {
            tokio::time::timeout(Duration::from_secs(20), async {
                while !sqlx::query_scalar::<_, bool>(sql)
                    .fetch_one(&pool)
                    .await
                    .unwrap()
                {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .unwrap_or_else(|_| panic!("{what}"));
        }
    };
    waits(
        "the read never reached slot 5",
        "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE NOT granted
         AND relation = 'awa.receipt_completion_batches_5'::regclass)",
    )
    .await;
    let gate = tokio::spawn({
        let pool = pool.clone();
        let store = QueueStorage::new(QueueStorageConfig::default()).unwrap();
        async move { store.hold_long_reads(&pool, Duration::from_secs(20)).await }
    });
    waits(
        "the prune never waited for slot 5's read",
        "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE NOT granted AND locktype = 'advisory'
         AND mode = 'ExclusiveLock')",
    )
    .await;

    // Slot 5's read ends, and the prune goes before slot 6's.
    blocker.rollback().await.unwrap();
    let gate = gate
        .await
        .unwrap()
        .unwrap()
        .expect("the prune waits for one slot's read only");
    waits(
        "the read never waited for the prune",
        "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE NOT granted AND locktype = 'advisory'
         AND mode = 'ShareLock')",
    )
    .await;
    assert!(!reading.is_finished());
    gate.release().await.unwrap();
    let overviews = reading.await.unwrap().unwrap();
    assert_eq!(overviews.len(), 1);
    assert_eq!(
        (overviews[0].job_count, overviews[0].completed_last_hour),
        (2, 2)
    );
}
