//! `awa queue await-drain`: wait until no job is running.

use awa_model::admin::QueueOverview;
use awa_model::AwaError;
use sqlx::PgPool;
use std::time::{Duration, Instant};

/// What must reach zero before the wait ends.
#[derive(Debug, Clone, Default)]
pub struct DrainTarget {
    /// The queues to watch; every queue when empty.
    pub queues: Vec<String>,
    /// Also wait for jobs that are ready to run or waiting for a retry.
    pub ready: bool,
    /// Also wait for jobs parked until an external callback arrives.
    pub waiting_external: bool,
}

/// What is still left in the watched queues.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Remaining {
    pub running: i64,
    pub waiting_external: i64,
    pub ready: i64,
}

impl std::ops::Add for Remaining {
    type Output = Self;

    fn add(self, other: Self) -> Self {
        Self {
            running: self.running + other.running,
            waiting_external: self.waiting_external + other.waiting_external,
            ready: self.ready + other.ready,
        }
    }
}

impl DrainTarget {
    fn watches(&self, queue: &str) -> bool {
        self.queues.is_empty() || self.queues.iter().any(|name| is_or_stripes(queue, name))
    }
}

/// Whether `queue` is `name` or one of its stripes, `name#N`, which are queues
/// of their own in the counts.
fn is_or_stripes(queue: &str, name: &str) -> bool {
    queue.strip_prefix(name).is_some_and(|rest| {
        rest.is_empty()
            || rest
                .strip_prefix('#')
                .is_some_and(|stripe| stripe.parse::<usize>().is_ok())
    })
}

impl Remaining {
    pub fn is_drained(self, target: &DrainTarget) -> bool {
        self.running == 0
            && (!target.waiting_external || self.waiting_external == 0)
            && (!target.ready || self.ready == 0)
    }

    fn describe(self, target: &DrainTarget) -> String {
        let mut text = format!("{} running", self.running);
        if target.waiting_external {
            text.push_str(&format!(
                ", {} waiting for a callback",
                self.waiting_external
            ));
        }
        if target.ready {
            text.push_str(&format!(", {} ready or retrying", self.ready));
        }
        text
    }
}

/// Adds up the watched queues. A named queue without an overview has no jobs.
pub fn remaining(overviews: &[QueueOverview], target: &DrainTarget) -> Remaining {
    overviews
        .iter()
        .filter(|overview| target.watches(&overview.queue))
        .map(|overview| Remaining {
            running: overview.running,
            waiting_external: overview.waiting_external,
            ready: overview.available + overview.retryable,
        })
        .fold(Remaining::default(), std::ops::Add::add)
}

/// The jobs left on canonical storage, counted from its tables.
///
/// [`awa_model::admin::queue_overviews`] leaves them out once new jobs go to
/// queue storage, although workers still finish them during the transition.
/// Before that it reads a cache that the maintenance leader refreshes, so it
/// misses running jobs when every worker was killed.
async fn canonical_remaining(pool: &PgPool, target: &DrainTarget) -> Result<Remaining, AwaError> {
    let rows: Vec<(String, i64, i64, i64)> = sqlx::query_as(
        r#"
        SELECT
            queue,
            count(*) FILTER (WHERE state = 'running')::bigint,
            count(*) FILTER (WHERE state = 'waiting_external')::bigint,
            count(*) FILTER (WHERE state IN ('available', 'retryable'))::bigint
        FROM (
            SELECT queue, state FROM awa.jobs_hot
            WHERE state IN ('running', 'waiting_external')
               OR (state IN ('available', 'retryable') AND $1)
            UNION ALL
            SELECT queue, state FROM awa.scheduled_jobs
            WHERE state = 'retryable' AND $1
        ) AS live
        GROUP BY queue
        "#,
    )
    .bind(target.ready)
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .filter(|(queue, ..)| target.watches(queue))
        .map(|(_, running, waiting_external, ready)| Remaining {
            running,
            waiting_external,
            ready,
        })
        .fold(Remaining::default(), std::ops::Add::add))
}

/// One reading of the watched queues, and the named queues Awa doesn't know.
async fn read(pool: &PgPool, target: &DrainTarget) -> Result<(Remaining, Vec<String>), AwaError> {
    let state = awa_model::storage::status(pool).await?.state;
    let overviews = awa_model::admin::queue_overviews(pool).await?;
    let unknown = target
        .queues
        .iter()
        .filter(|name| !overviews.iter().any(|row| is_or_stripes(&row.queue, name)))
        .cloned()
        .collect();
    let left = match state.as_str() {
        "active" => remaining(&overviews, target),
        "mixed_transition" => {
            remaining(&overviews, target) + canonical_remaining(pool, target).await?
        }
        _ => canonical_remaining(pool, target).await?,
    };
    Ok((left, unknown))
}

/// How the wait ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DrainOutcome {
    Drained,
    TimedOut(Remaining),
}

/// Polls until two readings in a row show nothing left, or a reading taken
/// after `timeout` shows that something is.
///
/// Two readings, because a job claimed between a worker's batches can be
/// missing from one: the counts are read without stopping the fleet.
pub async fn await_drain(
    pool: &PgPool,
    target: &DrainTarget,
    timeout: Option<Duration>,
    poll_interval: Duration,
) -> Result<DrainOutcome, AwaError> {
    let started = Instant::now();
    let mut last_reported = None;
    let mut drained_readings = 0;
    let mut warned = false;
    loop {
        let (left, unknown) = read(pool, target).await?;
        if !warned {
            for queue in unknown {
                eprintln!("warning: no queue named '{queue}' exists; counting it as drained");
            }
            warned = true;
        }
        if left.is_drained(target) {
            drained_readings += 1;
            if drained_readings == 2 {
                return Ok(DrainOutcome::Drained);
            }
            tokio::time::sleep(poll_interval).await;
        } else {
            drained_readings = 0;
            if last_reported != Some(left) {
                eprintln!(
                    "waiting: {} ({}s)",
                    left.describe(target),
                    started.elapsed().as_secs()
                );
                last_reported = Some(left);
            }
            let until_timeout = match timeout {
                Some(timeout) => match timeout.checked_sub(started.elapsed()) {
                    Some(rest) if !rest.is_zero() => rest,
                    _ => return Ok(DrainOutcome::TimedOut(left)),
                },
                None => poll_interval,
            };
            tokio::time::sleep(poll_interval.min(until_timeout)).await;
        }
    }
}

pub fn timed_out_message(left: Remaining, target: &DrainTarget, timeout: Duration) -> String {
    format!(
        "not drained after {}s: {}",
        timeout.as_secs(),
        left.describe(target)
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    fn overview(queue: &str, running: i64, waiting_external: i64, available: i64) -> QueueOverview {
        QueueOverview {
            queue: queue.to_string(),
            display_name: None,
            description: None,
            owner: None,
            docs_url: None,
            tags: vec![],
            extra: serde_json::Value::Null,
            descriptor_last_seen_at: None,
            descriptor_stale: false,
            descriptor_mismatch: false,
            total_queued: running + waiting_external + available,
            scheduled: 0,
            available,
            available_is_estimate: false,
            retryable: 1,
            running,
            failed: 7,
            waiting_external,
            completed_last_hour: 9,
            lag_seconds: None,
            paused: false,
            paused_at: None,
            paused_by: None,
        }
    }

    #[test]
    fn only_running_jobs_hold_the_default_wait() {
        let overviews = [overview("a", 0, 3, 5), overview("b", 0, 0, 0)];
        let target = DrainTarget::default();
        let left = remaining(&overviews, &target);
        assert_eq!(
            left,
            Remaining {
                running: 0,
                waiting_external: 3,
                ready: 7
            }
        );
        assert!(left.is_drained(&target));
        assert!(!left.is_drained(&DrainTarget {
            ready: true,
            ..Default::default()
        }));
        assert!(!left.is_drained(&DrainTarget {
            waiting_external: true,
            ..Default::default()
        }));
    }

    #[test]
    fn other_queues_do_not_hold_a_named_queue() {
        let overviews = [overview("a", 2, 0, 0), overview("b", 0, 0, 0)];
        let named = |queue: &str| DrainTarget {
            queues: vec![queue.to_string()],
            ..Default::default()
        };
        assert!(!remaining(&overviews, &DrainTarget::default()).is_drained(&DrainTarget::default()));
        assert!(!remaining(&overviews, &named("a")).is_drained(&named("a")));
        assert!(remaining(&overviews, &named("b")).is_drained(&named("b")));
        assert!(remaining(&overviews, &named("missing")).is_drained(&named("missing")));
    }

    #[test]
    fn a_named_queue_includes_its_stripes() {
        let target = DrainTarget {
            queues: vec!["a".to_string()],
            ..Default::default()
        };
        for (queue, watched) in [
            ("a", true),
            ("a#0", true),
            ("a#12", true),
            ("a#", false),
            ("a#x", false),
            ("a__p1", false),
            ("ab", false),
        ] {
            assert_eq!(target.watches(queue), watched, "{queue}");
        }
    }
}
