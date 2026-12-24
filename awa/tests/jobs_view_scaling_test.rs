//! `awa.jobs`, and every query in the Postgres dashboard and alert rules that
//! awa ships, stay quick while the rings retain many finished jobs (v077).
//!
//! Grafana repeats those queries every minute, and a long read holds back ring
//! prune until it ends.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use awa::model::queue_storage::{QueueStorage, QueueStorageConfig};
use awa::{InsertOpts, JobArgs};
use awa_testing::setup::TestDatabase;
use serde::{Deserialize, Serialize};
use std::time::Duration;

const QUEUE: &str = "jobs_view_scaling";
/// Jobs finished in small batches: a plan that compares each job with each
/// batch does so 45 million times here.
const FINISHED: i64 = 30_000;
const BATCH: i64 = 20;
const RUNNING: i64 = 7;
const RETRYING: i64 = 3;
const WAITING: i64 = 5;
/// Each read takes well under a second. Before v077 the view's ran past this
/// limit.
const READ_TIMEOUT: &str = "SET statement_timeout = '30s'";

const DASHBOARD: &str = include_str!("../../docs/grafana/awa-dashboard-postgres.json");
const ALERTS: &str = include_str!("../../docs/grafana/alerts/awa-alerts-postgres.yaml");

/// Every `rawSql` value in a Grafana dashboard.
fn dashboard_queries(value: &serde_json::Value, queries: &mut Vec<String>) {
    match value {
        serde_json::Value::Object(fields) => {
            for (name, field) in fields {
                match field {
                    // Grafana fills the variable from `awa.active_queue_storage_schema()`.
                    serde_json::Value::String(sql) if name == "rawSql" => {
                        queries.push(sql.replace("${awa_schema}", "awa"));
                    }
                    _ => dashboard_queries(field, queries),
                }
            }
        }
        serde_json::Value::Array(items) => {
            for item in items {
                dashboard_queries(item, queries);
            }
        }
        _ => {}
    }
}

/// Every `rawSql: |` block in the provisioned alert rules.
fn alert_queries(yaml: &str) -> Vec<String> {
    let indent = |line: &str| line.len() - line.trim_start().len();
    let mut lines = yaml.lines().peekable();
    let mut queries = Vec::new();
    while let Some(line) = lines.next() {
        if line.trim() != "rawSql: |" {
            continue;
        }
        let mut sql = String::new();
        while let Some(body) =
            lines.next_if(|body| body.trim().is_empty() || indent(body) > indent(line))
        {
            sql.push_str(body);
            sql.push('\n');
        }
        queries.push(sql);
    }
    queries
}

/// The queries awa ships for Grafana. A query in a form the parsers miss
/// would go unchecked, so each file must yield one per `rawSql` key.
fn shipped_queries() -> Vec<String> {
    let mut queries = Vec::new();
    dashboard_queries(
        &serde_json::from_str(DASHBOARD).expect("dashboard JSON"),
        &mut queries,
    );
    assert_eq!(queries.len(), DASHBOARD.matches("\"rawSql\"").count());
    let alerts = alert_queries(ALERTS);
    assert_eq!(alerts.len(), ALERTS.matches("rawSql:").count());
    queries.extend(alerts);
    // The view visits every retained job, so what Grafana repeats every minute
    // reads the live tables instead.
    assert!(!queries.iter().any(|sql| sql
        .split(|c: char| !(c.is_alphanumeric() || c == '_' || c == '.'))
        .any(|word| word == "awa.jobs")));
    queries
}

#[derive(Debug, Serialize, Deserialize, JobArgs)]
struct ViewJob {
    n: i64,
}

#[tokio::test]
async fn jobs_view_reads_a_large_finished_history_quickly() {
    let db = TestDatabase::queue_storage().await;
    let pool = db.pool();
    let store = QueueStorage::new(QueueStorageConfig::default()).expect("queue storage");

    let total = FINISHED + RUNNING + RETRYING + WAITING;
    let jobs: Vec<_> = (0..total)
        .map(|n| {
            awa::model::insert::params_with(
                &ViewJob { n },
                InsertOpts {
                    queue: QUEUE.into(),
                    ..Default::default()
                },
            )
            .expect("job params")
        })
        .collect();
    for chunk in jobs.chunks(5_000) {
        store
            .enqueue_params_copy(pool, chunk)
            .await
            .expect("enqueue");
    }

    let mut finished = 0;
    while finished < FINISHED {
        let claims = store
            .claim_runtime_batch(pool, QUEUE, BATCH.min(FINISHED - finished), Duration::ZERO)
            .await
            .expect("claim");
        assert!(!claims.is_empty(), "claims ran out after {finished} jobs");
        store
            .complete_runtime_batch(pool, &claims)
            .await
            .expect("complete");
        finished += claims.len() as i64;
    }
    let retrying = store
        .claim_runtime_batch(pool, QUEUE, RETRYING, Duration::ZERO)
        .await
        .expect("claim the retrying jobs");
    assert_eq!(retrying.len() as i64, RETRYING);
    for claim in &retrying {
        store
            .retry_after(
                pool,
                claim.job.id,
                claim.job.run_lease,
                Duration::from_secs(3_600),
                None,
            )
            .await
            .expect("retry")
            .expect("claimed job becomes retryable");
    }
    let running = store
        .claim_runtime_batch(pool, QUEUE, RUNNING, Duration::ZERO)
        .await
        .expect("claim the running jobs");
    assert_eq!(running.len() as i64, RUNNING);

    // No ANALYZE: a table that has just filled up is when the planner knows
    // least about it, and with fresh statistics even the old plans were fast.
    let mut conn = pool.acquire().await.expect("reader");
    sqlx::query(READ_TIMEOUT).execute(&mut *conn).await.unwrap();
    let counts: Vec<(String, i64, i64)> = sqlx::query_as(
        "SELECT state::text, count(*), count(DISTINCT id)
         FROM awa.jobs WHERE queue = $1 GROUP BY state ORDER BY state::text",
    )
    .bind(QUEUE)
    .fetch_all(&mut *conn)
    .await
    .expect("read awa.jobs within the timeout");
    assert_eq!(
        counts,
        [
            ("available".to_string(), WAITING, WAITING),
            ("completed".to_string(), FINISHED, FINISHED),
            ("retryable".to_string(), RETRYING, RETRYING),
            ("running".to_string(), RUNNING, RUNNING),
        ]
    );

    for sql in shipped_queries() {
        sqlx::raw_sql(sqlx::AssertSqlSafe(sql.clone()))
            .execute(&mut *conn)
            .await
            .unwrap_or_else(|error| panic!("shipped query failed: {error}\n{sql}"));
    }
}
