//! One reader of `queue_meta` runtime overrides (ADR-038) for a whole runtime,
//! which also keeps each queue's rate limit current (ADR-056).

use crate::dispatcher::{
    effective_rate_limit, override_rate_limit, QueueConfig, QueueRateControl, RateLimit,
};
use crate::snapshot_age::SnapshotAge;
use awa_model::admin::{
    fleet_rate_share, live_queue_rate_weights, queue_runtime_override_states_for,
    QueueRuntimeOverrideState, QueueRuntimeOverrides,
};
use sqlx::PgPool;
use std::collections::HashMap;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use tracing::debug;
use uuid::Uuid;

/// The overrides in force by queue. A queue without an entry has none.
/// `None` until the first read has finished or failed.
pub(crate) type SharedOverrides = Option<Arc<HashMap<String, QueueRuntimeOverrides>>>;

/// How often a runtime re-reads its queues' overrides. A deliberately slow
/// cadence: tuning changes apply within seconds, and an idle runtime issues
/// one query per interval however many queues it serves.
/// `AWA_OVERRIDE_REFRESH_MS` shortens or lengthens it (read once per process).
fn refresh_interval() -> Duration {
    static INTERVAL: OnceLock<Duration> = OnceLock::new();
    *INTERVAL.get_or_init(|| {
        std::env::var("AWA_OVERRIDE_REFRESH_MS")
            .ok()
            .and_then(|raw| raw.parse::<u64>().ok())
            // Zero would make the refresh loop spin.
            .map(|ms| Duration::from_millis(ms.max(50)))
            .unwrap_or(Duration::from_secs(10))
    })
}

/// What the refresher needs to keep one queue's rate limit current.
pub(crate) struct QueueRates {
    runtime: Option<RateLimit>,
    fleet: Option<RateLimit>,
    /// This runtime's worker capacity for the queue, its weight in the share.
    weight: u32,
    control: Arc<QueueRateControl>,
}

impl QueueRates {
    pub(crate) fn new(config: &QueueConfig, weight: u32, control: Arc<QueueRateControl>) -> Self {
        Self {
            runtime: config.rate_limit.clone(),
            fleet: config.fleet_rate_limit.clone(),
            weight,
            control,
        }
    }

    fn fleet_limit(&self, overrides: &QueueRuntimeOverrides) -> Option<RateLimit> {
        override_rate_limit(
            self.fleet.as_ref(),
            overrides.fleet_rate_limit,
            overrides.fleet_rate_burst,
        )
    }

    /// Enforce `state`'s limits, given the weights of the other live runtimes
    /// serving the queue. `None` means they could not be read: a queue with a
    /// fleet limit then keeps the limit it has. Without `may_raise_share`,
    /// the share can shrink but not grow.
    fn apply(
        &self,
        state: &QueueRuntimeOverrideState,
        others: Option<&[u32]>,
        may_raise_share: bool,
    ) {
        let fleet = self.fleet_limit(&state.overrides);
        let share = match (&fleet, others) {
            (None, _) => None,
            (Some(_), Some(others)) => {
                let share = fleet_rate_share(self.weight, others.iter().copied());
                let ceiling = self.control.snapshot().fleet_share;
                Some(match ceiling {
                    Some(current) if !may_raise_share => share.min(current),
                    _ => share,
                })
            }
            (Some(_), None) => return,
        };
        let runtime = override_rate_limit(
            self.runtime.as_ref(),
            state.overrides.rate_limit,
            state.overrides.rate_burst,
        );
        self.control.apply(
            effective_rate_limit(runtime.as_ref(), fleet.as_ref(), share.unwrap_or(1.0)),
            self.weight,
            share,
            state.revision,
        );
    }
}

/// Keep the overrides and rate limits of `queues` current until cancelled.
/// Subscribers wake only when a value changes, and rate limits are applied
/// before the first publish, so no dispatcher claims on the whole fleet
/// limit. A failed read keeps the last values; if the first read fails,
/// dispatchers start on their configured ones.
pub(crate) async fn run_refresher(
    pool: PgPool,
    instance_id: Uuid,
    queues: HashMap<String, QueueRates>,
    overrides: watch::Sender<SharedOverrides>,
    snapshot_age: Arc<SnapshotAge>,
    cancel: CancellationToken,
) {
    let names: Vec<String> = queues.keys().cloned().collect();
    let mut states = HashMap::new();
    let mut ticks = tokio::time::interval(refresh_interval());
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        let refresh = async {
            ticks.tick().await;
            let read = queue_runtime_override_states_for(&pool, &names).await;
            let read = read.map(|new| {
                states = new;
                states
                    .iter()
                    .map(|(queue, state)| (queue.clone(), state.overrides.clone()))
                    .collect()
            });
            refresh_rates(&pool, instance_id, &queues, &states, &snapshot_age).await;
            read
        };
        let read = tokio::select! {
            _ = cancel.cancelled() => return,
            read = refresh => read,
        };
        publish(&overrides, read);
    }
}

/// Recompute every queue's rate limit. A runtime's share of a fleet limit
/// moves as runtimes join and leave, so this runs on every refresh. The
/// other runtimes are read once, and only if some queue has a fleet limit.
async fn refresh_rates(
    pool: &PgPool,
    instance_id: Uuid,
    queues: &HashMap<String, QueueRates>,
    states: &HashMap<String, QueueRuntimeOverrideState>,
    snapshot_age: &SnapshotAge,
) {
    let unset = QueueRuntimeOverrideState::default();
    let state = |queue: &str| states.get(queue).unwrap_or(&unset);
    let any_fleet_limit = queues
        .iter()
        .any(|(queue, rates)| rates.fleet_limit(&state(queue).overrides).is_some());
    let weights = if any_fleet_limit {
        live_queue_rate_weights(pool, instance_id)
            .await
            .inspect_err(|err| {
                debug!(error = %err, "Fleet share refresh failed; keeping current rate limits")
            })
            .ok()
    } else {
        None
    };
    let may_raise_share = snapshot_age.can_judge_others(Instant::now());
    for (queue, rates) in queues {
        let others = weights
            .as_ref()
            .map(|weights| weights.get(queue).map_or(&[][..], Vec::as_slice));
        rates.apply(state(queue), others, may_raise_share);
    }
}

fn publish(
    overrides: &watch::Sender<SharedOverrides>,
    read: Result<HashMap<String, QueueRuntimeOverrides>, awa_model::AwaError>,
) {
    let read = read
        .inspect_err(|err| debug!(error = %err, "Override refresh failed; keeping current values"))
        .ok();
    overrides.send_if_modified(|current| match (read, current.as_deref()) {
        (Some(new), Some(old)) if new == *old => false,
        (None, Some(_)) => false,
        (new, _) => {
            *current = Some(Arc::new(new.unwrap_or_default()));
            true
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    fn poll_override(ms: i32) -> HashMap<String, QueueRuntimeOverrides> {
        HashMap::from([(
            "q".to_owned(),
            QueueRuntimeOverrides {
                poll_interval_ms: Some(ms),
                ..Default::default()
            },
        )])
    }

    #[test]
    fn unread_weights_keep_a_fleet_limit_but_not_a_runtime_limit() {
        let config = QueueConfig {
            fleet_rate_limit: Some(RateLimit {
                max_rate: 40.0,
                burst: 0,
            }),
            ..Default::default()
        };
        let control = QueueRateControl::new(&config, 10);
        let rates = QueueRates::new(&config, 10, control.clone());
        let mut state = QueueRuntimeOverrideState::default();
        rates.apply(&state, Some(&[10, 20]), true);
        assert_eq!(control.snapshot().fleet_share, Some(0.25));
        state.revision = 1;
        rates.apply(&state, None, true);
        let kept = control.snapshot();
        assert_eq!(kept.fleet_share, Some(0.25));
        assert_eq!(kept.applied_overrides_revision, 0);

        let config = QueueConfig::default();
        let control = QueueRateControl::new(&config, 10);
        state.overrides.rate_limit = Some(3.0);
        QueueRates::new(&config, 10, control.clone()).apply(&state, None, true);
        let applied = control.snapshot();
        assert_eq!(applied.effective_rate_limit.unwrap().max_rate, 3.0);
        assert_eq!(applied.applied_overrides_revision, 1);
    }

    #[test]
    fn a_runtime_that_cannot_judge_others_does_not_raise_its_share() {
        let config = QueueConfig {
            fleet_rate_limit: Some(RateLimit {
                max_rate: 40.0,
                burst: 0,
            }),
            ..Default::default()
        };
        let control = QueueRateControl::new(&config, 10);
        let rates = QueueRates::new(&config, 10, control.clone());
        let mut state = QueueRuntimeOverrideState::default();
        let share = || control.snapshot().fleet_share;
        rates.apply(&state, Some(&[10, 20]), true);
        rates.apply(&state, Some(&[]), false);
        assert_eq!(share(), Some(0.25));
        rates.apply(&state, Some(&[10, 20, 40]), false);
        assert_eq!(share(), Some(0.125));

        // A new limit still applies, on the share the runtime has.
        state.overrides.fleet_rate_limit = Some(8.0);
        rates.apply(&state, Some(&[]), false);
        let limit = control.snapshot().effective_rate_limit.unwrap();
        assert_eq!(limit.max_rate, 1.0);

        rates.apply(&state, Some(&[]), true);
        assert_eq!(share(), Some(1.0));
    }

    fn failure() -> awa_model::AwaError {
        awa_model::AwaError::Database(sqlx::Error::PoolTimedOut)
    }

    #[test]
    fn a_failed_first_read_releases_dispatchers_on_configured_values() {
        let (tx, mut rx) = watch::channel(None);
        publish(&tx, Err(failure()));
        assert!(rx.has_changed().unwrap());
        assert!(rx.borrow_and_update().as_ref().unwrap().is_empty());
    }

    #[test]
    fn subscribers_wake_only_for_a_changed_value() {
        let (tx, mut rx) = watch::channel(None);
        publish(&tx, Ok(poll_override(100)));
        rx.borrow_and_update();

        publish(&tx, Ok(poll_override(100)));
        assert!(!rx.has_changed().unwrap());

        publish(&tx, Err(failure()));
        assert!(!rx.has_changed().unwrap());
        assert_eq!(**rx.borrow().as_ref().unwrap(), poll_override(100));

        publish(&tx, Ok(HashMap::new()));
        assert!(rx.has_changed().unwrap());
    }
}
