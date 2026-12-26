//! A real worker on jobs that the Blood client (`awa-blood`) added. The Blood workflow runs it:
//!
//! ```sh
//! (cd awa-blood && blood build awa.example.main -o /tmp/enqueue)
//! AWA_BLOOD_EXAMPLE=/tmp/enqueue cargo test -p awa --test blood_client_test -- --ignored
//! ```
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
#[ignore = "needs AWA_BLOOD_EXAMPLE, the built awa-blood example"]
async fn a_worker_finishes_the_jobs_blood_adds() {
    let example = std::env::var("AWA_BLOOD_EXAMPLE").expect("AWA_BLOOD_EXAMPLE");
    let db = TestDatabase::queue_storage().await;
    let queue = "blood";
    let status = tokio::process::Command::new(example)
        .arg(queue)
        .env("DATABASE_URL", db.url())
        .status()
        .await
        .expect("run the Blood example");
    assert!(status.success(), "{status}");

    // The key Blood computed must stop the same job from Rust.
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
        assert_eq!(
            tags.contains(&"blood".to_string()),
            to.starts_with("committed")
        );
        assert!(handled.insert(to.clone()), "{to} ran twice");
    }
    // Includes that the job Blood rolled back never ran.
    assert_eq!(handled, expected);
    client.shutdown(Duration::from_secs(5)).await;
    assert!(runs.try_recv().is_err(), "an extra job ran");
}
