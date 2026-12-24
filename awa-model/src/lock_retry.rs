//! Starting a transaction whose first step takes row locks without waiting.

use std::time::Duration;

use sqlx::{Postgres, Transaction};
use tokio::time::Instant;

use crate::AwaError;

/// How long a call keeps trying before it returns the contention to its
/// caller. Long enough for a claim, cancel or drain to let go of a lane, and
/// short enough for a request that waits on the answer.
const RETRY_FOR: Duration = Duration::from_secs(1);
const FIRST_PAUSE: Duration = Duration::from_millis(10);
const LONGEST_PAUSE: Duration = Duration::from_millis(100);

/// The tries of one [`begin_with_step!`](crate::begin_with_step).
pub struct LockRetry {
    deadline: Instant,
    pause: Duration,
}

impl LockRetry {
    #[allow(clippy::new_without_default)]
    pub fn new() -> Self {
        Self {
            deadline: Instant::now() + RETRY_FOR,
            pause: FIRST_PAUSE,
        }
    }

    /// End the failed `tx` and wait before the next try, or return `err` when
    /// trying again would not help or the time is up. A failure that itself
    /// took that long, such as a session's own `lock_timeout`, is therefore
    /// not repeated.
    pub async fn pause(
        &mut self,
        tx: Transaction<'_, Postgres>,
        err: AwaError,
    ) -> Result<(), AwaError> {
        if !err.is_lock_contention() || Instant::now() + self.pause >= self.deadline {
            return Err(err);
        }
        tx.rollback().await?;
        tokio::time::sleep(self.pause).await;
        self.pause = (self.pause * 2).min(LONGEST_PAUSE);
        Ok(())
    }
}

/// Begin a READ COMMITTED transaction on a pool, run a step on it, and
/// evaluate to both, uncommitted. An error returns from the enclosing
/// function.
///
/// Some steps lock a lane or a row without waiting, because waiting could
/// deadlock with the transaction that holds it. When a step fails for that
/// reason ([`AwaError::is_lock_contention`]) nothing it did is kept, so it
/// runs again on a new transaction, for up to a second. The step must
/// therefore do nothing outside its transaction.
///
/// A macro, because a function taking an async closure would make the futures
/// of its callers lose `Send`.
#[doc(hidden)]
#[macro_export]
macro_rules! begin_with_step {
    ($pool:expr, |$tx:ident| $step:expr) => {{
        let mut tries = $crate::lock_retry::LockRetry::new();
        loop {
            let mut owned = $crate::isolation::BeginReadCommitted::begin_read_committed($pool)
                .await
                .map_err($crate::AwaError::from)?;
            let outcome: Result<_, $crate::AwaError> = {
                let $tx = &mut owned;
                async { $step }.await
            };
            match outcome {
                Ok(value) => break (owned, value),
                Err(err) => tries.pause(owned, err).await?,
            }
        }
    }};
}
