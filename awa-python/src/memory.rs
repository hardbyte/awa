//! Return the memory that large inserts free to the operating system.
//! `awa._memory` explains why the allocator would otherwise keep it.

use awa_model::InsertParams;
use pyo3::prelude::*;
use std::ops::Deref;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::{Duration, Instant};

/// Smaller batches free too little to be worth a pass.
const LARGE_BATCH_JOBS: usize = 500;

/// How long after a large batch the pass runs. Batches that end while one is
/// pending share it, and the caller has had time to drop the inserted jobs.
const MIN_DELAY: Duration = Duration::from_secs(1);

/// A pass visits the whole heap, the application's own memory included. Waiting
/// this many times as long as the last one took limits passes to 1% of the time.
const DELAY_PER_PASS_TIME: u32 = 100;
const MAX_DELAY: Duration = Duration::from_secs(60);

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
        if self.0.len() >= LARGE_BATCH_JOBS && !PENDING.swap(true, Ordering::AcqRel) {
            crate::async_bridge::spawn_tracked(release_after_delay());
        }
    }
}

fn delay_after(last_pass: Duration) -> Duration {
    last_pass
        .saturating_mul(DELAY_PER_PASS_TIME)
        .clamp(MIN_DELAY, MAX_DELAY)
}

async fn release_after_delay() {
    let last_pass = Duration::from_micros(LAST_PASS_MICROS.load(Ordering::Relaxed));
    tokio::time::sleep(delay_after(last_pass)).await;
    // Cleared first, so a batch that ends during the pass schedules another.
    PENDING.store(false, Ordering::Release);
    let pass = Python::attach(|py| -> PyResult<Duration> {
        let release = py.import("awa._memory")?.getattr("release_freed_memory")?;
        let started = Instant::now();
        release.call0()?;
        Ok(started.elapsed())
    });
    match pass {
        Ok(took) => {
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
    fn slow_passes_run_less_often() {
        assert_eq!(delay_after(Duration::ZERO), MIN_DELAY);
        assert_eq!(delay_after(Duration::from_millis(5)), MIN_DELAY);
        assert_eq!(
            delay_after(Duration::from_millis(200)),
            Duration::from_secs(20)
        );
        assert_eq!(delay_after(Duration::from_secs(5)), MAX_DELAY);
    }
}
