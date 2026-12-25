//! The job list and single-job lookups stay quick while the rings retain many
//! claims and completions whose jobs finished out of order. A slow one holds
//! back ring prune until it ends (#721).
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use awa_model::admin::{self, ListJobsFilter};
use awa_model::queue_storage::{QueueStorage, QueueStorageConfig};
use awa_model::JobState;
use sqlx::PgPool;
use std::time::Duration;

const JOBS: i64 = 200_000;
const RUNNING: i64 = 20;
/// Each read takes well under a second. Looking up the closures of one claim
/// batch at a time took over ten.
const LIMIT: Duration = Duration::from_secs(5);

/// The newest `RUNNING` jobs are claimed and open, the rest completed. Jobs
/// are claimed ten at a time in id order, and finish up to 500 places later,
/// or 20,000 for one in ten, so each batch that closes them spans many claim
/// batches.
async fn fill(pool: &PgPool) {
    sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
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
           FROM history GROUP BY claim_slot, ready_slot, id / 10;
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
    )))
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
    awa_model::migrations::run(&pool).await.expect("migrate");
    fill(&pool).await;
    let newest = |from: i64, count: i64| -> Vec<i64> { (0..count).map(|n| from - n).collect() };
    let list = |filter: ListJobsFilter| {
        let pool = pool.clone();
        async move {
            #[allow(deprecated)]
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
        limit: Some(100),
        ..Default::default()
    };
    assert_eq!(
        quick("completed jobs", list(completed.clone())).await,
        expect(newest(JOBS - RUNNING, 100), JobState::Completed)
    );
    let of_kind = |kind: &str| ListJobsFilter {
        kind: Some(kind.into()),
        ..completed.clone()
    };
    assert_eq!(
        quick("completed jobs of a kind", list(of_kind("history"))).await,
        expect(newest(JOBS - RUNNING, 100), JobState::Completed)
    );
    assert_eq!(
        quick("completed jobs of no kind", list(of_kind("none"))).await,
        []
    );
    let store = QueueStorage::new(QueueStorageConfig::default()).expect("queue storage");
    let counts = quick("queue counts", store.queue_counts(&pool, "history")).await;
    assert_eq!(counts.running, RUNNING);
    let states = quick("state counts", admin::state_counts(&pool)).await;
    assert_eq!(states.counts.get(&JobState::Running), Some(&RUNNING));
    quick("queue overviews", admin::queue_overviews(&pool)).await;
    let kinds = quick("job kinds", admin::distinct_kinds(&pool)).await;
    assert_eq!(kinds, ["history"]);
    let queues = quick("queue names", admin::distinct_queues(&pool)).await;
    assert_eq!(queues, ["history"]);
    let overviews = quick("job kind overviews", admin::job_kind_overviews(&pool)).await;
    assert_eq!(overviews[0].job_count, JOBS);
    quick(
        "attention counts",
        admin::attention_counts(&pool, &Default::default()),
    )
    .await;
    for (what, id, state) in [
        ("a completed job", JOBS / 2, JobState::Completed),
        ("a running job", JOBS, JobState::Running),
    ] {
        let job = quick(what, admin::get_job(&pool, id)).await;
        assert_eq!((job.id, job.state, job.attempt), (id, state, 1));
    }
}
