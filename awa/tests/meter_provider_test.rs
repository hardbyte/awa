//! A client built with `ClientBuilder::meter_provider` records awa's metrics
//! on that provider, with the global meter provider left unset (#912).
//!
//! This binary must not set the global meter provider anywhere.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use awa::model::{insert_with, migrations, InsertOpts};
use awa::{Client, JobArgs, JobResult, QueueConfig};
use opentelemetry_sdk::metrics::{InMemoryMetricExporter, SdkMeterProvider};
use serde::{Deserialize, Serialize};
use sqlx::postgres::PgPoolOptions;
use std::time::Duration;

#[derive(Debug, Serialize, Deserialize, JobArgs)]
struct MeterProviderJob {
    n: i64,
}

fn database_url() -> String {
    std::env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgres://postgres:test@localhost:15432/awa_test".to_string())
}

#[tokio::test(flavor = "multi_thread")]
async fn metrics_reach_the_provider_passed_to_the_builder() {
    let pool = PgPoolOptions::new()
        .max_connections(5)
        .connect(&database_url())
        .await
        .expect("connect");
    migrations::run(&pool).await.expect("migrate");
    let queue = "meter_provider_test";
    sqlx::query("DELETE FROM awa.jobs WHERE queue = $1")
        .bind(queue)
        .execute(&pool)
        .await
        .expect("clean queue");

    let exporter = InMemoryMetricExporter::default();
    let provider = SdkMeterProvider::builder()
        .with_periodic_exporter(exporter.clone())
        .build();

    let client = Client::builder(pool.clone())
        .queue(
            queue,
            QueueConfig {
                max_workers: 2,
                poll_interval: Duration::from_millis(50),
                ..Default::default()
            },
        )
        .register::<MeterProviderJob, _, _>(|_args, _ctx| async {
            // Long enough for a heartbeat pass to cover the attempt.
            tokio::time::sleep(Duration::from_millis(500)).await;
            Ok(JobResult::Completed)
        })
        .heartbeat_interval(Duration::from_millis(100))
        .meter_provider(&provider)
        .build()
        .expect("build client");
    client.start().await.expect("start client");

    insert_with(
        &pool,
        &MeterProviderJob { n: 1 },
        InsertOpts {
            queue: queue.into(),
            ..Default::default()
        },
    )
    .await
    .expect("insert job");

    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let completed: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM awa.jobs WHERE queue = $1 AND state = 'completed'",
        )
        .bind(queue)
        .fetch_one(&pool)
        .await
        .expect("count completed");
        if completed == 1 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the job did not complete within 30s"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    client.shutdown(Duration::from_secs(5)).await;

    provider.force_flush().expect("flush metrics");
    let exported = exporter.get_finished_metrics().expect("read metrics");
    for name in [
        "awa.job.completed",
        "awa.heartbeat.pass.duration",
        "awa.runtime.info",
    ] {
        let exported = exported.iter().any(|resource| {
            resource.scope_metrics().any(|scope| {
                scope.scope().name() == "awa" && scope.metrics().any(|metric| metric.name() == name)
            })
        });
        assert!(
            exported,
            "{name} should be exported through the provider passed to the builder"
        );
    }
}
