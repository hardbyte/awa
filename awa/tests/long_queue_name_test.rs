//! Queue names up to the schema's 200 characters work on queue storage: the
//! wake-up channel stays inside PostgreSQL's 63 bytes (v074).
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use awa::{Client, JobArgs, JobResult, QueueConfig};
use awa_model::{insert_many, insert_with, queue_channel, InsertOpts, InsertParams};
use awa_testing::setup::TestDatabase;
use serde::{Deserialize, Serialize};
use std::time::Duration;
use tokio::sync::mpsc;

#[derive(Debug, Serialize, Deserialize, JobArgs)]
struct LongNameJob {
    n: i64,
}

#[tokio::test]
async fn sql_and_rust_name_the_same_channel() {
    let db = TestDatabase::queue_storage().await;
    for queue in [
        "email".to_string(),
        String::new(),
        "q".repeat(59),
        "q".repeat(60),
        "q".repeat(200),
        // 58, 60 and 200 bytes of two-byte characters.
        "é".repeat(29),
        "é".repeat(30),
        "é".repeat(100),
        format!("{}é", "q".repeat(58)),
    ] {
        let sql: String = sqlx::query_scalar("SELECT awa.queue_notify_channel($1)")
            .bind(&queue)
            .fetch_one(db.pool())
            .await
            .expect("channel");
        assert_eq!(sql, queue_channel(&queue), "{queue}");
        assert!(sql.len() <= 63, "{sql}");
        if queue.len() <= 59 {
            assert_eq!(sql, format!("awa:{queue}"));
        }
    }
}

/// Every insert path into a 200-character queue succeeds and wakes a worker
/// whose poll interval is far longer than the test waits.
#[tokio::test]
async fn long_queue_names_insert_and_wake_the_worker() {
    let db = TestDatabase::queue_storage().await;
    let pool = db.pool().clone();
    let queue = "q".repeat(200);
    let (seen, mut runs) = mpsc::unbounded_channel();
    let client = Client::builder(pool.clone())
        .queue(
            queue.clone(),
            QueueConfig {
                poll_interval: Duration::from_secs(120),
                ..QueueConfig::default()
            },
        )
        .register::<LongNameJob, _, _>(move |args: LongNameJob, _ctx| {
            let seen = seen.clone();
            async move {
                let _ = seen.send(args.n);
                Ok(JobResult::Completed)
            }
        })
        .build()
        .expect("client should build");
    client.start().await.expect("client should start");
    // Let the first claim, which finds nothing, finish before inserting.
    tokio::time::sleep(Duration::from_secs(1)).await;

    let opts = || InsertOpts {
        queue: queue.clone(),
        ..Default::default()
    };
    insert_with(&pool, &LongNameJob { n: 1 }, opts())
        .await
        .expect("single insert");
    expect_run(&mut runs, 1).await;

    let params: Vec<InsertParams> =
        vec![awa_model::insert::params_with(&LongNameJob { n: 2 }, opts()).expect("params")];
    insert_many(&pool, &params).await.expect("batch insert");
    expect_run(&mut runs, 2).await;

    client.shutdown(Duration::from_secs(5)).await;
}

async fn expect_run(runs: &mut mpsc::UnboundedReceiver<i64>, n: i64) {
    let ran = tokio::time::timeout(Duration::from_secs(20), runs.recv())
        .await
        .expect("the insert should wake the worker");
    assert_eq!(ran, Some(n));
}
