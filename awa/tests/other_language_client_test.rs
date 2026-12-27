//! A real worker on the jobs that a client in another language added.
//!
//! `AWA_CLIENT_EXAMPLE` names the client's example program. It takes a queue, reads `DATABASE_URL`,
//! and adds the jobs `awa-blood/example/enqueue.blood` does. Each client's own workflow runs this:
//!
//! ```sh
//! (cd awa-blood && blood build awa.example.main -o /tmp/enqueue)
//! AWA_CLIENT_EXAMPLE=/tmp/enqueue cargo test -p awa --test other_language_client_test -- --ignored
//! ```
//!
//! `awa-python/tests/test_other_language_client.py` is the same for a Python worker.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use awa::{AwaError, Client, InsertOpts, JobArgs, JobResult, QueueConfig, UniqueOpts};
use awa_testing::setup::TestDatabase;
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::time::Duration;
use tokio::sync::mpsc;

#[derive(Debug, Serialize, Deserialize, JobArgs)]
struct SendEmail {
    to: String,
    template: String,
}

#[tokio::test]
#[ignore = "needs AWA_CLIENT_EXAMPLE, a client's example program"]
async fn a_worker_finishes_the_jobs_a_client_adds() {
    let example = std::env::var("AWA_CLIENT_EXAMPLE").expect("AWA_CLIENT_EXAMPLE");
    let db = TestDatabase::queue_storage().await;
    let queue = "client";
    sqlx::query("INSERT INTO awa.queue_meta (queue, enqueue_shards) VALUES ($1, 4)")
        .bind(queue)
        .execute(db.pool())
        .await
        .expect("shard the queue");
    let status = tokio::process::Command::new(example)
        .arg(queue)
        .env("DATABASE_URL", db.url())
        .status()
        .await
        .expect("run the example");
    assert!(status.success(), "{status}");

    // The key the client computed must stop the same job from Rust.
    let twin = SendEmail {
        to: "unique@example.com".into(),
        template: "welcome".into(),
    };
    let opts = InsertOpts {
        queue: queue.into(),
        unique: Some(UniqueOpts {
            by_queue: true,
            ..Default::default()
        }),
        ..Default::default()
    };
    let twin = awa::insert_with(db.pool(), &twin, opts).await;
    assert!(
        matches!(twin, Err(AwaError::UniqueConflict { .. })),
        "{twin:?}"
    );

    let (seen, mut runs) = mpsc::unbounded_channel();
    let client = Client::builder(db.pool().clone())
        .queue(queue, QueueConfig::default())
        .register::<SendEmail, _, _>(move |args: SendEmail, ctx| {
            let _ = seen.send((args.to, args.template, ctx.job.tags.clone()));
            async { Ok(JobResult::Completed) }
        })
        .build()
        .expect("client should build");
    client.start().await.expect("client should start");

    let mut expected: BTreeSet<String> = (0..10).map(|i| format!("batch{i}@example.com")).collect();
    expected.extend(["committed", "unique", "scheduled"].map(|name| format!("{name}@example.com")));
    let mut handled = BTreeSet::new();
    while handled.len() < expected.len() {
        let (to, template, tags) = tokio::time::timeout(Duration::from_secs(60), runs.recv())
            .await
            .unwrap_or_else(|_| panic!("only {handled:?} ran"))
            .expect("the worker is running");
        assert_eq!(template, "welcome");
        // The committed job has one tag, the client's language.
        assert_eq!(tags.len(), usize::from(to.starts_with("committed")));
        assert!(handled.insert(to.clone()), "{to} ran twice");
    }
    // Includes that the job the client rolled back never ran.
    assert_eq!(handled, expected);
    client.shutdown(Duration::from_secs(5)).await;
    assert!(runs.try_recv().is_err(), "an extra job ran");
}
