//! Jobs whose `states` mask names `running` but not `available` wait
//! together and compete for their key when they are claimed. The job that
//! loses is cancelled as a duplicate, and the rest of its queue still runs
//! (#1019).

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use awa::{JobArgs, JobState, UniqueOpts};
use awa_model::queue_storage::{QueueStorage, QueueStorageConfig, CLAIMED_DUPLICATE_ERROR};
use awa_model::{admin, insert_with, InsertOpts};
use awa_testing::setup::fresh_queue_storage;
use serde::{Deserialize, Serialize};
use sqlx::PgPool;
use std::time::Duration;

const QUEUE: &str = "claim_unique";

#[derive(Debug, Serialize, Deserialize, JobArgs)]
struct ClaimUniqueJob {
    n: i64,
}

fn mask(states: &[JobState]) -> u8 {
    states
        .iter()
        .fold(0, |mask, state| mask | (1 << state.bit_position()))
}

async fn insert(pool: &PgPool, n: i64, states: Option<u8>) -> i64 {
    let unique = states.map(|states| UniqueOpts {
        by_queue: false,
        by_args: true,
        by_period: None,
        states,
    });
    insert_with(
        pool,
        &ClaimUniqueJob { n },
        InsertOpts {
            queue: QUEUE.into(),
            unique,
            ..Default::default()
        },
    )
    .await
    .expect("insert job")
    .id
}

async fn claim(store: &QueueStorage, pool: &PgPool, deadline: Duration) -> Vec<i64> {
    let mut ids: Vec<i64> = store
        .claim_runtime_batch(pool, QUEUE, 10, deadline)
        .await
        .expect("claim")
        .into_iter()
        .map(|claimed| claimed.job.id)
        .collect();
    ids.sort_unstable();
    ids
}

async fn claim_holders(pool: &PgPool) -> Vec<i64> {
    sqlx::query_scalar("SELECT job_id FROM awa.job_unique_claims")
        .fetch_all(pool)
        .await
        .expect("claim holders")
}

async fn assert_cancelled_as_duplicate(pool: &PgPool, id: i64) {
    let job = admin::get_job(pool, id).await.expect("read job");
    assert_eq!(job.state, JobState::Cancelled);
    let errors = job.errors.expect("errors");
    let error = errors.last().expect("an error entry");
    assert_eq!(error["error"], CLAIMED_DUPLICATE_ERROR);
    assert_eq!(error["terminal"], true);
}

async fn duplicates_do_not_stop_the_queue(name: &str, states: u8, deadline: Duration) {
    let pool = &fresh_queue_storage(name).await;
    let store = QueueStorage::new(QueueStorageConfig::default()).unwrap();

    let first = insert(pool, 1, Some(states)).await;
    let duplicate = insert(pool, 1, Some(states)).await;
    let plain = insert(pool, 2, None).await;
    assert_eq!(claim(&store, pool, deadline).await, [first, plain]);
    assert_cancelled_as_duplicate(pool, duplicate).await;
    assert_eq!(claim_holders(pool).await, [first]);

    // The same while the first job is still running.
    let later_duplicate = insert(pool, 1, Some(states)).await;
    let later_plain = insert(pool, 3, None).await;
    assert_eq!(claim(&store, pool, deadline).await, [later_plain]);
    assert_cancelled_as_duplicate(pool, later_duplicate).await;
    assert_eq!(claim_holders(pool).await, [first]);

    // Once the key is free, a retried duplicate runs.
    admin::cancel(pool, first).await.unwrap().unwrap();
    sqlx::query("DELETE FROM awa.job_unique_claims WHERE job_id = $1")
        .bind(first)
        .execute(pool)
        .await
        .expect("release the first job's key");
    admin::retry(pool, duplicate).await.unwrap().unwrap();
    assert_eq!(claim(&store, pool, deadline).await, [duplicate]);
    assert_eq!(claim_holders(pool).await, [duplicate]);
}

#[tokio::test]
async fn a_duplicate_is_cancelled_when_it_is_claimed() {
    let states = mask(&[JobState::Running, JobState::WaitingExternal]);
    duplicates_do_not_stop_the_queue("awa_claim_unique_a", states, Duration::ZERO).await;
    duplicates_do_not_stop_the_queue("awa_claim_unique_b", states, Duration::from_secs(300)).await;
}

#[tokio::test]
async fn a_duplicate_whose_mask_names_cancelled_does_not_take_the_key() {
    let states = mask(&[JobState::Running, JobState::Cancelled]);
    duplicates_do_not_stop_the_queue("awa_claim_unique_c", states, Duration::ZERO).await;
}

/// `claim_batch` moves unique claims as the runtime claim does (#827).
#[tokio::test]
async fn claim_batch_moves_unique_claims() {
    let pool = &fresh_queue_storage("awa_claim_unique_2").await;
    let store = QueueStorage::new(QueueStorageConfig::default()).unwrap();

    let released = mask(&[JobState::Available]);
    insert(pool, 1, Some(released)).await;
    assert_eq!(store.claim_batch(pool, QUEUE, 1).await.unwrap().len(), 1);
    assert!(claim_holders(pool).await.is_empty());

    let taken = mask(&[JobState::Running]);
    let first = insert(pool, 2, Some(taken)).await;
    let duplicate = insert(pool, 2, Some(taken)).await;
    assert_eq!(store.claim_batch(pool, QUEUE, 2).await.unwrap().len(), 1);
    assert_eq!(claim_holders(pool).await, [first]);
    assert_cancelled_as_duplicate(pool, duplicate).await;
}
