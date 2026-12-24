//! The job list, single-job lookups and `awa.jobs` stay quick while the rings
//! retain many claims and completions whose jobs finished out of order. A slow
//! read holds back ring prune until it ends (#721).

use awa_model::admin::{self, ListJobsFilter};
use awa_model::{migrations, storage, JobState, QueueStorage, QueueStorageConfig};
use sqlx::PgPool;
use std::time::Duration;

const JOBS: i64 = 200_000;
const RUNNING: i64 = 20;
/// Each read takes a second or two at most. `awa.jobs` took over 45 before its
/// patch, and queue counts over 10.
const LIMIT: Duration = Duration::from_secs(10);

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
        VALUES ($1, 'retained-reads-test', 1, 'test', 'queue_storage', 'queue_storage_target',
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

/// The newest `RUNNING` jobs are claimed and open, the rest completed. Jobs
/// are claimed ten at a time in id order, and finish up to 500 places later,
/// or 20,000 for one in ten, so each batch that closes them spans many claim
/// batches. Every other claim batch is stored as row-local claims, as a queue
/// with a job deadline stores them.
async fn fill(pool: &PgPool) {
    sqlx::raw_sql(&format!(
        "CREATE TEMP TABLE history AS
           SELECT id, (id / 25000)::int AS ready_slot, (id / 35000)::int AS claim_slot,
                  id + CASE WHEN id % 10 = 3 THEN id * 7919 % 20000
                            ELSE id * 7919 % 500 END AS finishes
           FROM generate_series(1, {JOBS}) AS id;
         INSERT INTO awa.ready_entries
             (ready_slot, ready_generation, job_id, kind, queue, priority, lane_seq, run_lease)
           SELECT ready_slot, 0, id, 'history', 'history', 2, id, 0 FROM history;
         INSERT INTO awa.lease_claim_batches
             (claim_slot, ready_slot, ready_generation, queue, priority, claimed_count,
              job_ids, run_leases, receipt_ids, receipt_ranges, lane_seqs, attempts, max_attempts)
           SELECT claim_slot, ready_slot, 0, 'history', 2, count(*), array_agg(id),
                  array_agg(1::bigint), array_agg(id), range_agg(int8range(id, id, '[]')),
                  array_agg(id), array_agg(1::smallint), array_agg(5::smallint)
           FROM history WHERE id / 10 % 2 = 0 GROUP BY claim_slot, ready_slot, id / 10;
         INSERT INTO awa.lease_claims
             (claim_slot, job_id, run_lease, ready_slot, ready_generation, queue, priority,
              attempt, max_attempts, lane_seq, receipt_id)
           SELECT claim_slot, id, 1, ready_slot, 0, 'history', 2, 1, 5, id, id
           FROM history WHERE id / 10 % 2 = 1;
         INSERT INTO awa.lease_claim_closure_batches
             (claim_slot, outcome, closed_count, receipt_ids, receipt_ranges)
           SELECT claim_slot, 'completed', count(*), array_agg(id),
                  range_agg(int8range(id, id, '[]'))
           FROM (SELECT *, row_number() OVER (PARTITION BY claim_slot ORDER BY finishes) AS n
                 FROM history WHERE id <= {JOBS} - {RUNNING}) AS closed
           GROUP BY claim_slot, n / 10;
         INSERT INTO awa.receipt_completion_batches
             (ready_slot, ready_generation, claim_slot, queue, priority, completed_count,
              job_ids, run_leases, lane_seqs, attempts, attempted_ats)
           SELECT ready_slot, 0, 0, 'history', 2, count(*), array_agg(id), array_agg(1::bigint),
                  array_agg(id), array_agg(1::smallint), array_agg(now())
           FROM (SELECT *, row_number() OVER (PARTITION BY ready_slot ORDER BY finishes) AS n
                 FROM history WHERE id <= {JOBS} - {RUNNING}) AS completed
           GROUP BY ready_slot, n / 10;
         DROP TABLE history;"
    ))
    .execute(pool)
    .await
    .expect("fill the rings");
}

async fn quick<T, E: std::fmt::Debug>(
    what: &str,
    read: impl std::future::Future<Output = Result<T, E>>,
) -> T {
    let started = std::time::Instant::now();
    let value = tokio::time::timeout(LIMIT, read)
        .await
        .unwrap_or_else(|_| panic!("{what} took over {LIMIT:?}"))
        .unwrap_or_else(|error| panic!("{what} failed: {error:?}"));
    println!("{what}: {:?}", started.elapsed());
    value
}

#[sqlx::test(migrations = false)]
async fn job_reads_stay_quick_over_a_large_retained_history(pool: PgPool) {
    let store = activate_queue_storage(&pool).await;
    fill(&pool).await;
    let newest = |from: i64, count: i64| -> Vec<i64> { (0..count).map(|n| from - n).collect() };
    let list = |filter: ListJobsFilter| {
        let pool = pool.clone();
        async move {
            let jobs = admin::list_jobs(&pool, &filter).await?;
            Ok::<_, awa_model::AwaError>(
                jobs.into_iter()
                    .map(|job| (job.id, job.state))
                    .collect::<Vec<_>>(),
            )
        }
    };
    let expect = |ids: Vec<i64>, state: JobState| -> Vec<(i64, JobState)> {
        ids.into_iter().map(|id| (id, state)).collect()
    };

    // No ANALYZE: the planner knows least about a table that has just filled.
    let any = ListJobsFilter {
        limit: Some(5),
        ..Default::default()
    };
    assert_eq!(
        quick("the newest jobs", list(any.clone())).await,
        expect(newest(JOBS, 5), JobState::Running)
    );
    let running = ListJobsFilter {
        state: Some(JobState::Running),
        limit: Some(100),
        ..Default::default()
    };
    assert_eq!(
        quick("running jobs", list(running)).await,
        expect(newest(JOBS, RUNNING), JobState::Running)
    );
    let completed = ListJobsFilter {
        state: Some(JobState::Completed),
        limit: Some(20),
        ..Default::default()
    };
    assert_eq!(
        quick("completed jobs", list(completed.clone())).await,
        expect(newest(JOBS - RUNNING, 20), JobState::Completed)
    );
    let of_kind = |kind: &str| ListJobsFilter {
        kind: Some(kind.into()),
        ..completed.clone()
    };
    assert_eq!(
        quick("completed jobs of a kind", list(of_kind("history"))).await,
        expect(newest(JOBS - RUNNING, 20), JobState::Completed)
    );
    assert_eq!(
        quick("completed jobs of no kind", list(of_kind("none"))).await,
        []
    );
    let counts = quick("queue counts", store.queue_counts(&pool, "history")).await;
    assert_eq!(counts.running, RUNNING);
    let states = quick("state counts", admin::state_counts(&pool)).await;
    assert_eq!(states.counts.get(&JobState::Running), Some(&RUNNING));
    quick("queue overviews", admin::queue_overviews(&pool)).await;
    for (what, id, state) in [
        ("a completed job", JOBS / 2, JobState::Completed),
        ("a running job", JOBS, JobState::Running),
    ] {
        let job = quick(what, admin::get_job(&pool, id)).await;
        assert_eq!((job.id, job.state, job.attempt), (id, state, 1));
    }
    let view = quick(
        "awa.jobs",
        sqlx::query_as::<_, (String, i64)>("SELECT state::text, count(*) FROM awa.jobs GROUP BY 1")
            .fetch_all(&pool),
    )
    .await;
    // The 0.6 view leaves out jobs that run on a receipt alone.
    assert_eq!(view, [("completed".to_string(), JOBS - RUNNING)]);
}

/// The function behind `awa.jobs` as v028 released it.
fn released_jobs_compat() -> &'static str {
    let released = include_str!("../migrations/v028_ready_tombstones.sql");
    let start = released
        .find("CREATE OR REPLACE FUNCTION awa.jobs_compat()")
        .expect("v028 defines jobs_compat");
    let end = released[start..].find("\n$$;").expect("end of jobs_compat") + "\n$$;".len();
    &released[start..start + end]
}

/// Rows of `awa.jobs` that differ between the released function and the
/// current one, read by whichever role `conn` has.
async fn rows_that_differ(conn: &mut sqlx::PgConnection) -> i64 {
    sqlx::query_scalar(
        "SELECT count(*) FROM (
             (SELECT * FROM awa.jobs_released() EXCEPT ALL SELECT * FROM awa.jobs)
             UNION ALL
             (SELECT * FROM awa.jobs EXCEPT ALL SELECT * FROM awa.jobs_released())
         ) AS differing",
    )
    .fetch_one(conn)
    .await
    .expect("compare the functions")
}

/// `jobs_compat_linear_reads` changes how `awa.jobs` is read, not what it
/// holds, also for a role that may read `terminal_jobs` but not its tables.
#[sqlx::test(migrations = false)]
async fn the_patched_jobs_view_returns_the_released_rows(pool: PgPool) {
    let store = activate_queue_storage(&pool).await;
    sqlx::raw_sql(&released_jobs_compat().replace("awa.jobs_compat()", "awa.jobs_released()"))
        .execute(&pool)
        .await
        .expect("install the released function beside the new one");
    let queue = "view_rows";
    // Two rounds, one with receipts that have a deadline, so finished jobs
    // have both compact and row-local claims.
    for deadline in [Duration::ZERO, Duration::from_secs(60)] {
        store.enqueue_batch(&pool, queue, 2, 30).await.unwrap();
        let claims = store
            .claim_runtime_batch(&pool, queue, 20, deadline)
            .await
            .unwrap();
        assert_eq!(claims.len(), 20);
        store
            .complete_runtime_batch(&pool, &claims[..12])
            .await
            .unwrap();
        for claim in &claims[12..14] {
            let hour = Duration::from_secs(3_600);
            store
                .retry_after(&pool, claim.job.id, claim.job.run_lease, hour, None)
                .await
                .unwrap()
                .expect("retried");
        }
        admin::cancel(&pool, claims[14].job.id).await.unwrap();
        store
            .fail_terminal(
                &pool,
                claims[15].job.id,
                claims[15].job.run_lease,
                "no",
                None,
            )
            .await
            .unwrap()
            .expect("failed");
        let deleted = sqlx::query("DELETE FROM awa.jobs WHERE id = $1")
            .bind(claims[0].job.id)
            .execute(&pool)
            .await
            .unwrap();
        assert_eq!(deleted.rows_affected(), 1);
    }

    let mut conn = pool.acquire().await.unwrap();
    let states: Vec<(String, i64)> = sqlx::query_as(
        "SELECT state::text, count(*) FROM awa.jobs GROUP BY state ORDER BY state::text",
    )
    .fetch_all(&mut *conn)
    .await
    .unwrap();
    println!("{states:?}");
    assert!(
        states.contains(&("completed".to_string(), 22)),
        "{states:?}"
    );
    assert_eq!(rows_that_differ(&mut conn).await, 0);

    let role = format!("jobs_view_reader_{}", uuid::Uuid::new_v4().simple());
    sqlx::raw_sql(&format!(
        "CREATE ROLE {role};
         GRANT USAGE ON SCHEMA awa TO {role};
         GRANT SELECT ON ALL TABLES IN SCHEMA awa TO {role};
         GRANT SELECT ON ALL SEQUENCES IN SCHEMA awa TO {role};
         REVOKE SELECT ON awa.done_entries, awa.receipt_completion_batches,
             awa.receipt_completion_tombstones FROM {role};
         SET ROLE {role};"
    ))
    .execute(&mut *conn)
    .await
    .unwrap();
    let differing = rows_that_differ(&mut conn).await;
    let refused = sqlx::query("SELECT 1 FROM awa.done_entries")
        .execute(&mut *conn)
        .await;
    sqlx::raw_sql(&format!(
        "RESET ROLE; DROP OWNED BY {role}; DROP ROLE {role};"
    ))
    .execute(&mut *conn)
    .await
    .unwrap();
    assert_eq!(differing, 0);
    assert!(refused.is_err(), "the role must not read the tables itself");
}

async fn jobs_compat_source(pool: &PgPool) -> String {
    sqlx::query_scalar("SELECT prosrc FROM pg_proc WHERE oid = 'awa.jobs_compat()'::regprocedure")
        .fetch_one(pool)
        .await
        .expect("read jobs_compat")
}

/// `awa migrate` patches a database from an earlier 0.6 release, and keeps
/// the function's privileges. On a 0.7 schema, whose view returns more rows,
/// the exported script changes nothing.
#[sqlx::test(migrations = false)]
async fn migrate_patches_a_released_view_and_leaves_a_newer_one(pool: PgPool) {
    const PATCH: &str = "jobs_compat_linear_reads";
    let patch = migrations::SCHEMA_PATCHES
        .iter()
        .find(|patch| patch.name == PATCH)
        .expect("registered patch");
    migrations::run(&pool).await.expect("migrate");
    let patched = jobs_compat_source(&pool).await;

    sqlx::raw_sql(&format!(
        "{} REVOKE EXECUTE ON FUNCTION awa.jobs_compat() FROM PUBLIC;",
        released_jobs_compat()
    ))
    .execute(&pool)
    .await
    .unwrap();
    let released = jobs_compat_source(&pool).await;
    assert_ne!(released, patched);
    let pending: Vec<_> = migrations::pending_schema_patches(&pool)
        .await
        .unwrap()
        .iter()
        .map(|patch| patch.name)
        .collect();
    assert_eq!(pending, [PATCH]);

    // 0.7's function reads the claim batches; a comment stands in for that.
    let newer = released_jobs_compat().replace("BEGIN\n", "BEGIN -- lease_claim_batches\n");
    sqlx::raw_sql(&newer).execute(&pool).await.unwrap();
    let newer = jobs_compat_source(&pool).await;
    assert_ne!(newer, released);
    sqlx::raw_sql(patch.sql).execute(&pool).await.unwrap();
    assert_eq!(jobs_compat_source(&pool).await, newer);
    sqlx::raw_sql(released_jobs_compat())
        .execute(&pool)
        .await
        .unwrap();

    let report = migrations::run_with_report(&pool).await.expect("patch");
    assert!(report.complete());
    assert_eq!(jobs_compat_source(&pool).await, patched);
    let public: bool = sqlx::query_scalar(
        "SELECT proacl::text LIKE '%{=X/%' OR proacl::text LIKE '%,=X/%' FROM pg_proc
         WHERE oid = 'awa.jobs_compat()'::regprocedure",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(!public, "the patch keeps the function's privileges");
}
