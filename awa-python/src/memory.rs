//! Return the memory that large inserts free to the operating system.
//! `awa._memory` explains why the allocator would otherwise keep it.

use awa_model::InsertParams;
use pyo3::prelude::*;
use std::ops::Deref;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Duration;

/// Smaller batches free too little to be worth a pass.
const LARGE_BATCH_JOBS: usize = 500;

/// How long after a large batch the pass runs. Batches that end while one is
/// pending share it, and the caller has had time to drop the inserted jobs.
const MIN_DELAY: Duration = Duration::from_secs(1);

/// Waiting this many times as long as the last pass took limits passes to 1% of
/// the time.
const DELAY_PER_PASS_TIME: u32 = 100;

/// A pass visits the whole heap, the application's own memory included, and a
/// thread that allocates can stop until it ends. After one that took longer than
/// this, the process runs no more.
const LONGEST_PASS: Duration = Duration::from_millis(100);

static PENDING: AtomicBool = AtomicBool::new(false);
static LAST_PASS_MICROS: AtomicU64 = AtomicU64::new(0);

/// The jobs of one insert call. Dropping a large batch schedules a pass.
pub(crate) struct InsertBatch(Vec<InsertParams>);

impl InsertBatch {
    pub(crate) fn new(jobs: Vec<InsertParams>) -> Self {
        Self(jobs)
    }
}

impl Deref for InsertBatch {
    type Target = [InsertParams];

    fn deref(&self) -> &Self::Target {
        &self.0
    }
}

impl Drop for InsertBatch {
    fn drop(&mut self) {
        if self.0.len() < LARGE_BATCH_JOBS {
            return;
        }
        let Some(delay) = delay_after(last_pass()) else {
            return;
        };
        if PENDING.swap(true, Ordering::AcqRel) {
            return;
        }
        // Only the pass is tracked. A child forked during the delay inherits the
        // tracked tasks but not the threads that run them, so its exit would wait
        // for this one forever.
        pyo3_async_runtimes::tokio::get_runtime().spawn(async move {
            tokio::time::sleep(delay).await;
            // Cleared first, so a batch that ends during the pass schedules another.
            PENDING.store(false, Ordering::Release);
            // A pass that was running when this one was scheduled may have been slow.
            if last_pass() <= LONGEST_PASS {
                crate::async_bridge::spawn_tracked(async { release_freed_memory() });
            }
        });
    }
}

fn last_pass() -> Duration {
    Duration::from_micros(LAST_PASS_MICROS.load(Ordering::Relaxed))
}

/// How long to wait before the next pass, or `None` to run no more.
fn delay_after(last_pass: Duration) -> Option<Duration> {
    (last_pass <= LONGEST_PASS)
        .then(|| MIN_DELAY.max(last_pass.saturating_mul(DELAY_PER_PASS_TIME)))
}

fn release_freed_memory() {
    let pass = Python::attach(|py| {
        py.import("awa._memory")?
            .call_method0("release_freed_memory")?
            .extract::<Duration>()
    });
    match pass {
        Ok(took) => {
            if took > LONGEST_PASS {
                tracing::info!(?took, "returning freed memory is slow here, so it stops");
            }
            let micros = u64::try_from(took.as_micros()).unwrap_or(u64::MAX);
            LAST_PASS_MICROS.store(micros, Ordering::Relaxed);
        }
        Err(error) => {
            tracing::debug!(%error, "could not return freed memory to the operating system");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slower_passes_run_less_often_and_then_stop() {
        assert_eq!(delay_after(Duration::ZERO), Some(MIN_DELAY));
        assert_eq!(delay_after(Duration::from_millis(5)), Some(MIN_DELAY));
        assert_eq!(
            delay_after(Duration::from_millis(50)),
            Some(Duration::from_secs(5))
        );
        assert_eq!(delay_after(Duration::from_millis(101)), None);
    }
}
