//! `awa.maintenance.branch.running_age`: a maintenance branch that is stuck
//! has to be visible while it is stuck (#709).
//!
//! The leader lock is per database, so this test has a binary to itself.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod ci_timing;

use awa::model::migrations;
use awa::{Client, JobArgs, JobResult, PeriodicJob, QueueConfig};
use ci_timing::scaled_timeout;
use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData};
use opentelemetry_sdk::metrics::{InMemoryMetricExporter, SdkMeterProvider};
use serde::{Deserialize, Serialize};
use sqlx::postgres::PgPoolOptions;
use std::time::Duration;

const SCHEDULE: &str = "branch_age_nightly";
const QUEUE: &str = "branch_age";

#[derive(Serialize, Deserialize, JobArgs)]
struct BranchAgeJob {}

fn database_url() -> String {
    std::env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgres://postgres:test@localhost:15432/awa_test".to_string())
}

fn export(
    provider: &SdkMeterProvider,
    exporter: &InMemoryMetricExporter,
) -> Vec<opentelemetry_sdk::metrics::data::ResourceMetrics> {
    exporter.reset();
    provider.force_flush().expect("flush metrics");
    exporter.get_finished_metrics().expect("read metrics")
}

/// The delays recorded for the fires of `QUEUE`'s schedules, summed.
fn fire_delay(provider: &SdkMeterProvider, exporter: &InMemoryMetricExporter) -> f64 {
    let mut sum = 0.0;
    for resource in &export(provider, exporter) {
        for metric in resource.scope_metrics().flat_map(|scope| scope.metrics()) {
            if metric.name() != "awa.cron.fire.delay" {
                continue;
            }
            let AggregatedMetrics::F64(MetricData::Histogram(delays)) = metric.data() else {
                panic!("the fire delay should be a histogram of seconds");
            };
            for point in delays.data_points() {
                if point
                    .attributes()
                    .any(|kv| kv.key.as_str() == "awa.job.queue" && kv.value.as_str() == QUEUE)
                {
                    sum += point.sum();
                }
            }
        }
    }
    sum
}

/// The latest exported age of `branch`, if it has been recorded.
fn running_age(
    provider: &SdkMeterProvider,
    exporter: &InMemoryMetricExporter,
    branch: &str,
) -> Option<f64> {
    let exported = export(provider, exporter);
    for resource in &exported {
        for metric in resource.scope_metrics().flat_map(|scope| scope.metrics()) {
            if metric.name() != "awa.maintenance.branch.running_age" {
                continue;
            }
            let AggregatedMetrics::F64(MetricData::Gauge(gauge)) = metric.data() else {
                panic!("the branch age should be a gauge of seconds");
            };
            for point in gauge.data_points() {
                if point.attributes().any(|kv| {
                    kv.key.as_str() == "awa.maintenance.branch" && kv.value.as_str() == branch
                }) {
                    return Some(point.value());
                }
            }
        }
    }
    None
}

#[tokio::test(flavor = "multi_thread")]
async fn a_stuck_branch_reports_its_age_until_it_ends() {
    let pool = PgPoolOptions::new()
        .max_connections(10)
        .connect(&database_url())
        .await
        .expect("connect");
    migrations::run(&pool).await.expect("migrate");

    let exporter = InMemoryMetricExporter::default();
    let provider = SdkMeterProvider::builder()
        .with_periodic_exporter(exporter.clone())
        .build();
    // The new leader's first cron sync waits on this lock.
    let mut lock = pool.begin().await.expect("begin");
    sqlx::query(
        "INSERT INTO awa.cron_jobs (name, cron_expr, kind, queue) VALUES ($1, '0 3 * * *', 'branch_age_job', $2)
         ON CONFLICT (name) DO UPDATE SET updated_at = now()",
    )
    .bind(SCHEDULE)
    .bind(QUEUE)
    .execute(&mut *lock)
    .await
    .expect("lock the schedule's row");

    let client = Client::builder(pool.clone())
        .queue(QUEUE, QueueConfig::default())
        .register::<BranchAgeJob, _, _>(|_args, _ctx| async { Ok(JobResult::Completed) })
        .periodic(
            PeriodicJob::builder(SCHEDULE, "0 3 * * *")
                .queue(QUEUE)
                .build(&BranchAgeJob {})
                .expect("build schedule"),
        )
        .leader_election_interval(Duration::from_millis(50))
        .meter_provider(&provider)
        .build()
        .expect("build client");
    client.start().await.expect("start client");

    let deadline = tokio::time::Instant::now() + scaled_timeout(Duration::from_secs(30));
    while running_age(&provider, &exporter, "cron_sync").is_none_or(|age| age < 2.0) {
        assert!(
            tokio::time::Instant::now() < deadline,
            "a cron sync waiting on a lock should report a growing age"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    lock.rollback().await.expect("release the lock");
    let deadline = tokio::time::Instant::now() + scaled_timeout(Duration::from_secs(30));
    while running_age(&provider, &exporter, "cron_sync") != Some(0.0) {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the age should return to zero once the sync ends"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    // A missed yearly fire is caught up at once, and its delay recorded.
    sqlx::query(
        "UPDATE awa.cron_jobs SET cron_expr = '0 3 1 1 *', last_enqueued_at = now() - interval '2 years' WHERE name = $1",
    )
    .bind(SCHEDULE)
    .execute(&pool)
    .await
    .expect("make the schedule late");
    let deadline = tokio::time::Instant::now() + scaled_timeout(Duration::from_secs(30));
    while fire_delay(&provider, &exporter) == 0.0 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "a late fire should record its delay"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }

    client.shutdown(Duration::from_secs(5)).await;
    sqlx::query("DELETE FROM awa.cron_jobs WHERE name = $1")
        .bind(SCHEDULE)
        .execute(&pool)
        .await
        .expect("clean schedule");
}
