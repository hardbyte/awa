//! One reader of `queue_meta` runtime overrides (ADR-038) for a whole runtime.

use awa_model::admin::QueueRuntimeOverrides;
use sqlx::PgPool;
use std::collections::HashMap;
use std::sync::{Arc, OnceLock};
use std::time::Duration;
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use tracing::debug;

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

/// Publish the overrides for `queues` until cancelled. Subscribers wake only
/// when a value changes. A failed read keeps the last values; if the first
/// read fails, dispatchers start on their configured ones.
pub(crate) async fn run_refresher(
    pool: PgPool,
    queues: Vec<String>,
    overrides: watch::Sender<SharedOverrides>,
    cancel: CancellationToken,
) {
    let mut ticks = tokio::time::interval(refresh_interval());
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        let read = async {
            ticks.tick().await;
            awa_model::admin::queue_runtime_overrides_for(&pool, &queues).await
        };
        let read = tokio::select! {
            _ = cancel.cancelled() => return,
            read = read => read,
        };
        publish(&overrides, read);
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
