//! How old this runtime's own snapshot is, by its own clock. Once it passes
//! the stale cutoff, the other runtimes stop counting this one in their fleet
//! rate shares (ADR-056).

use crate::sync::MutexExt;
use awa_model::admin::RuntimeInstance;
use std::sync::Mutex;
use std::time::{Duration, Instant};

pub(crate) struct SnapshotAge {
    cutoff: Duration,
    published: Mutex<Option<Instant>>,
}

impl SnapshotAge {
    pub(crate) fn new(snapshot_interval: Duration) -> Self {
        let interval_ms = i64::try_from(snapshot_interval.as_millis()).unwrap_or(i64::MAX);
        Self {
            cutoff: RuntimeInstance::stale_cutoff(interval_ms)
                .to_std()
                .unwrap_or(Duration::MAX),
            published: Mutex::new(None),
        }
    }

    pub(crate) fn cutoff(&self) -> Duration {
        self.cutoff
    }

    /// Record a published snapshot whose transaction began after `began`.
    pub(crate) fn record(&self, began: Instant) {
        *self.published.lock_unpoisoned() = Some(began);
    }

    /// Zero before the first snapshot, which a runtime publishes as it starts.
    fn age(&self, now: Instant) -> Duration {
        self.published
            .lock_unpoisoned()
            .map_or(Duration::ZERO, |at| now.saturating_duration_since(at))
    }

    /// Whether the other runtimes have stopped counting this one.
    pub(crate) fn is_stale(&self, now: Instant) -> bool {
        self.age(now) > self.cutoff
    }

    /// Whether this runtime publishes well enough to believe that another
    /// one whose snapshot is stale has gone.
    ///
    /// Whatever stops one runtime publishing can stop them all, and each then
    /// sees the others go stale while they still run. Their last snapshots are
    /// up to one interval apart, so the first goes stale while the latest is
    /// at least two thirds of a cutoff old. Half a cutoff is under that and
    /// still leaves room for one late snapshot.
    pub(crate) fn can_judge_others(&self, now: Instant) -> bool {
        self.age(now) <= self.cutoff / 2
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stops_judging_others_before_the_first_of_them_goes_stale() {
        for interval in [1, 10, 60].map(Duration::from_secs) {
            let age = SnapshotAge::new(interval);
            let now = Instant::now();
            assert!(age.can_judge_others(now) && !age.is_stale(now));

            age.record(now);
            assert!(age.can_judge_others(now + interval));
            // Another runtime published one interval earlier, and then
            // neither could.
            let other_goes_stale = now + age.cutoff() - interval;
            assert!(!age.can_judge_others(other_goes_stale));
            assert!(!age.is_stale(other_goes_stale));
            assert!(age.is_stale(now + age.cutoff() + Duration::from_millis(1)));
        }
    }
}
