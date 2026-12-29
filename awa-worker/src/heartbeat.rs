use crate::runtime::{InFlightMap, RunLease};
use crate::storage::{QueueStorageRuntime, RuntimeStorage};
use sqlx::PgPool;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};

/// How often a pass tries again to heartbeat the claims whose attempts another
/// transaction held, such as a move to the parked slots. Moves take a fraction
/// of a second, more on an overloaded database.
const HELD_CLAIM_RETRIES: u32 = 5;
const HELD_CLAIM_RETRY_DELAY: Duration = Duration::from_millis(200);

/// The wait before each retry. The other attempts wait for the pass to end, so
/// the waits add up to at most half an interval.
fn held_claim_retry_delay(interval: Duration) -> Duration {
    HELD_CLAIM_RETRY_DELAY.min(interval / (2 * HELD_CLAIM_RETRIES))
}

/// The wait after the `failures`th pass in a row that could not write all its
/// heartbeats: about a second, doubling up to a third of the interval.
///
/// A pass can fail by waiting a whole pool timeout for a connection, which by
/// default is as long as the interval. An interval of rest after that would
/// put the next pass at the usual staleness of three intervals, when rescue
/// may take the attempts.
fn failed_pass_retry_delay(interval: Duration, failures: u32) -> Duration {
    let first = Duration::from_secs(1).min(interval / 10);
    first
        .saturating_mul(2u32.saturating_pow(failures.saturating_sub(1)))
        .min(interval / 3)
}

/// How the writes of one pass went.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
struct PassWrites {
    /// A write failed, so some attempts still need their heartbeat.
    failed: bool,
    /// The pool had no connection to give within its timeout. The rest of the
    /// pass is left out: every batch would wait as long again, and a few such
    /// waits outlast the staleness window.
    no_connection: bool,
}

impl PassWrites {
    fn record_failure(&mut self, err: &sqlx::Error) {
        self.failed = true;
        self.no_connection |= matches!(err, sqlx::Error::PoolTimedOut);
    }

    fn record_storage_failure(&mut self, err: &awa_model::AwaError) {
        match err {
            awa_model::AwaError::Database(err) => self.record_failure(err),
            _ => self.failed = true,
        }
    }
}

/// Run `pass` every `interval` on a fixed grid until `cancel` fires. A pass
/// that outlasts the interval is followed by one full interval of rest, as
/// a sleep after each pass would give, rather than by an immediate pass. A
/// pass that returns false has failed, and is run again after
/// [`failed_pass_retry_delay`].
pub(crate) async fn run_on_grid<F, Fut>(interval: Duration, cancel: &CancellationToken, mut pass: F)
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = bool>,
{
    let mut ticks = tokio::time::interval_at(tokio::time::Instant::now() + interval, interval);
    ticks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut failures = 0_u32;
    loop {
        tokio::select! {
            _ = cancel.cancelled() => return,
            _ = ticks.tick() => {
                let started = tokio::time::Instant::now();
                if !pass().await {
                    failures = failures.saturating_add(1);
                    ticks.reset_after(failed_pass_retry_delay(interval, failures));
                    continue;
                }
                failures = 0;
                if started.elapsed() >= interval {
                    ticks.reset();
                }
            }
        }
    }
}

/// How long a pass may take before it logs a warning: the interval, or half
/// the staleness when that is shorter, so the warning comes before rescue
/// takes a live attempt.
fn slow_pass_threshold(
    interval: std::time::Duration,
    staleness: std::time::Duration,
) -> std::time::Duration {
    interval.min(staleness / 2)
}

/// Background heartbeat service that periodically updates heartbeat_at
/// for all in-flight jobs, and flushes pending progress updates.
pub struct HeartbeatService {
    pool: PgPool,
    storage: RuntimeStorage,
    in_flight: InFlightMap,
    interval: std::time::Duration,
    slow_pass: std::time::Duration,
    batch_size: usize,
    alive: Arc<AtomicBool>,
    cancel: CancellationToken,
    metrics: crate::metrics::AwaMetrics,
}

impl HeartbeatService {
    pub(crate) fn new(
        pool: PgPool,
        storage: RuntimeStorage,
        in_flight: InFlightMap,
        interval: std::time::Duration,
        alive: Arc<AtomicBool>,
        cancel: CancellationToken,
        metrics: crate::metrics::AwaMetrics,
    ) -> Self {
        Self {
            pool,
            storage,
            in_flight,
            interval,
            slow_pass: interval,
            batch_size: 500,
            alive,
            cancel,
            metrics,
        }
    }

    /// Warn about a slow pass before `staleness` lets rescue take its
    /// attempts.
    pub(crate) fn staleness(mut self, staleness: std::time::Duration) -> Self {
        self.slow_pass = slow_pass_threshold(self.interval, staleness);
        self
    }

    /// Returns whether every heartbeat of the pass was written.
    async fn timed_pass(&self) -> bool {
        let started = std::time::Instant::now();
        let (attempts, writes) = self.heartbeat_once().await;
        if attempts == 0 {
            return true;
        }
        let elapsed = started.elapsed();
        self.metrics
            .heartbeat_pass_duration_seconds
            .record(elapsed.as_secs_f64(), &[]);
        if elapsed > self.slow_pass {
            warn!(
                pass_ms = elapsed.as_millis() as u64,
                threshold_ms = self.slow_pass.as_millis() as u64,
                interval_ms = self.interval.as_millis() as u64,
                attempts,
                "Heartbeat pass took longer than the heartbeat interval or half the staleness; \
                 attempts it covered may be rescued as stale if this continues"
            );
        }
        !writes.failed
    }

    /// Run the heartbeat loop. Returns when cancelled.
    pub async fn run(&self) {
        self.alive.store(true, Ordering::SeqCst);
        debug!(
            interval_ms = self.interval.as_millis(),
            "Heartbeat service started"
        );

        run_on_grid(self.interval, &self.cancel, || self.timed_pass()).await;
        debug!("Heartbeat service shutting down");
        // Final heartbeat before exit
        self.heartbeat_once().await;

        self.alive.store(false, Ordering::SeqCst);
    }

    /// One heartbeat pass: refresh leases for in-flight jobs and flush any
    /// pending progress. Returns how many attempts were in flight and how the
    /// writes went; no-op when none were in flight.
    // Debug-level root span, as for the dispatcher's poll (#449, #455).
    #[tracing::instrument(
        level = "debug",
        parent = None,
        name = "heartbeat.tick",
        skip(self),
        fields(interval_ms = self.interval.as_millis() as u64)
    )]
    async fn heartbeat_once(&self) -> (usize, PassWrites) {
        let mut in_flight = self.in_flight.claim_refs();
        in_flight.sort_unstable_by_key(|(key, _)| *key);
        let all_keys: Vec<(i64, RunLease)> = in_flight.iter().map(|(key, _)| *key).collect();

        if all_keys.is_empty() {
            return (0, PassWrites::default());
        }

        // Snapshot pending progress updates from the in-flight registry.
        // This locks each ProgressState briefly and sets in_flight snapshots.
        let mut pending_progress = self.in_flight.snapshot_pending_progress();
        pending_progress.sort_unstable_by_key(|(job_id, run_lease, _, _)| (*job_id, *run_lease));
        let progress_keys: std::collections::HashSet<(i64, i64)> = pending_progress
            .iter()
            .map(|(id, lease, _, _)| (*id, *lease))
            .collect();

        // Partition jobs: those with progress updates vs. heartbeat-only
        let heartbeat_only: Vec<(i64, RunLease)> = all_keys
            .iter()
            .filter(|key| !progress_keys.contains(key))
            .copied()
            .collect();
        let writes = match &self.storage {
            RuntimeStorage::Canonical => {
                self.heartbeat_once_canonical(&heartbeat_only, &pending_progress)
                    .await
            }
            RuntimeStorage::QueueStorage(runtime) => {
                let progress_slots: HashMap<(i64, i64), i32> = in_flight
                    .iter()
                    .filter(|(key, _)| progress_keys.contains(key))
                    .filter_map(|(key, claim)| Some((*key, claim.as_ref()?.claim_slot)))
                    .collect();
                let (claimed, plain): (Vec<_>, Vec<_>) = in_flight
                    .iter()
                    .filter(|(key, _)| !progress_keys.contains(key))
                    .partition(|(_, claim)| claim.is_some());
                let claimed: Vec<awa_model::queue_storage::ClaimHeartbeatRef> =
                    claimed.into_iter().filter_map(|(_, claim)| claim).collect();
                let plain: Vec<(i64, RunLease)> = plain.into_iter().map(|(key, _)| key).collect();
                self.heartbeat_once_queue_storage(
                    runtime,
                    &claimed,
                    &plain,
                    &pending_progress,
                    &progress_slots,
                )
                .await
            }
        };
        if writes.no_connection {
            // Batches the pass left out still hold their progress snapshots.
            let unsent: Vec<(i64, i64, u64)> = pending_progress
                .iter()
                .map(|(id, lease, gen, _)| (*id, *lease, *gen))
                .collect();
            self.in_flight.clear_in_flight_progress(&unsent);
        }
        (all_keys.len(), writes)
    }

    async fn heartbeat_once_canonical(
        &self,
        heartbeat_only: &[(i64, RunLease)],
        pending_progress: &[(i64, i64, u64, serde_json::Value)],
    ) -> PassWrites {
        let mut writes = PassWrites::default();
        for chunk in heartbeat_only.chunks(self.batch_size) {
            if writes.no_connection {
                break;
            }
            let job_ids: Vec<i64> = chunk.iter().map(|(job_id, _)| *job_id).collect();
            let run_leases: Vec<i64> = chunk.iter().map(|(_, run_lease)| *run_lease).collect();
            match sqlx::query(
                r#"
                WITH inflight AS (
                    SELECT * FROM unnest($1::bigint[], $2::bigint[]) AS v(id, run_lease)
                ),
                locked AS (
                    SELECT jobs.ctid
                    FROM awa.jobs_hot AS jobs
                    JOIN inflight
                      ON jobs.id = inflight.id
                     AND jobs.run_lease = inflight.run_lease
                    WHERE jobs.state = 'running'
                    ORDER BY jobs.id
                    FOR UPDATE OF jobs SKIP LOCKED
                )
                UPDATE awa.jobs_hot AS jobs
                SET heartbeat_at = now()
                FROM locked
                WHERE jobs.ctid = locked.ctid
                "#,
            )
            .bind(&job_ids)
            .bind(&run_leases)
            .execute(&self.pool)
            .await
            {
                Ok(result) => {
                    self.metrics.heartbeat_batches.add(1, &[]);
                    debug!(
                        count = job_ids.len(),
                        updated = result.rows_affected(),
                        "Heartbeat batch sent"
                    );
                }
                Err(err) => {
                    writes.record_failure(&err);
                    warn!(error = %err, "Failed to send heartbeat batch");
                }
            }
        }

        if !pending_progress.is_empty() {
            for chunk in pending_progress.chunks(self.batch_size) {
                if writes.no_connection {
                    break;
                }
                let job_ids: Vec<i64> = chunk.iter().map(|(id, _, _, _)| *id).collect();
                let run_leases: Vec<i64> = chunk.iter().map(|(_, lease, _, _)| *lease).collect();
                let progress_values: Vec<serde_json::Value> =
                    chunk.iter().map(|(_, _, _, p)| p.clone()).collect();

                match sqlx::query(
                    r#"
                    WITH inflight AS (
                        SELECT * FROM unnest($1::bigint[], $2::bigint[], $3::jsonb[]) AS v(id, run_lease, progress)
                    ),
                    locked AS (
                        SELECT jobs.ctid, inflight.progress
                        FROM awa.jobs_hot AS jobs
                        JOIN inflight
                          ON jobs.id = inflight.id
                         AND jobs.run_lease = inflight.run_lease
                        WHERE jobs.state = 'running'
                        ORDER BY jobs.id
                        FOR UPDATE OF jobs SKIP LOCKED
                    )
                    UPDATE awa.jobs_hot AS jobs
                    SET heartbeat_at = now(),
                        progress = locked.progress
                    FROM locked
                    WHERE jobs.ctid = locked.ctid
                    "#,
                )
                .bind(&job_ids)
                .bind(&run_leases)
                .bind(&progress_values)
                .execute(&self.pool)
                .await
                {
                    Ok(result) => {
                        self.metrics.heartbeat_batches.add(1, &[]);
                        debug!(
                            count = job_ids.len(),
                            updated = result.rows_affected(),
                            "Heartbeat+progress batch sent"
                        );
                        let acked: Vec<(i64, i64, u64)> = chunk
                            .iter()
                            .map(|(id, lease, gen, _)| (*id, *lease, *gen))
                            .collect();
                        if result.rows_affected() as usize == chunk.len() {
                            self.in_flight.ack_progress(&acked);
                        } else {
                            // Re-send successful snapshots too: replay is safe,
                            // whereas acknowledging a skipped write loses progress.
                            self.in_flight.clear_in_flight_progress(&acked);
                        }
                    }
                    Err(err) => {
                        writes.record_failure(&err);
                        warn!(error = %err, "Failed to send heartbeat+progress batch");
                        let failed: Vec<(i64, i64, u64)> = chunk
                            .iter()
                            .map(|(id, lease, gen, _)| (*id, *lease, *gen))
                            .collect();
                        self.in_flight.clear_in_flight_progress(&failed);
                    }
                }
            }
        }
        writes
    }

    async fn heartbeat_once_queue_storage(
        &self,
        runtime: &QueueStorageRuntime,
        claimed: &[awa_model::queue_storage::ClaimHeartbeatRef],
        heartbeat_only: &[(i64, RunLease)],
        pending_progress: &[(i64, i64, u64, serde_json::Value)],
        progress_slots: &HashMap<(i64, i64), i32>,
    ) -> PassWrites {
        let mut writes = PassWrites::default();
        let mut held = self.heartbeat_claims(runtime, claimed, &mut writes).await;

        for chunk in heartbeat_only.chunks(self.batch_size) {
            if writes.no_connection {
                break;
            }
            match runtime.store.heartbeat_batch(&self.pool, chunk).await {
                Ok(updated) => {
                    self.metrics.heartbeat_batches.add(1, &[]);
                    debug!(count = chunk.len(), updated, "Heartbeat batch sent");
                }
                Err(err) => {
                    writes.record_storage_failure(&err);
                    warn!(error = %err, "Failed to send heartbeat batch");
                }
            }
        }

        if !pending_progress.is_empty() {
            for chunk in pending_progress.chunks(self.batch_size) {
                if writes.no_connection {
                    break;
                }
                let heartbeat_batch: Vec<(i64, i64, serde_json::Value)> = chunk
                    .iter()
                    .map(|(id, lease, _, progress)| (*id, *lease, progress.clone()))
                    .collect();
                match runtime
                    .store
                    .heartbeat_progress_batch_in_slots(&self.pool, &heartbeat_batch, progress_slots)
                    .await
                {
                    Ok(updated) => {
                        self.metrics.heartbeat_batches.add(1, &[]);
                        debug!(
                            count = chunk.len(),
                            updated, "Heartbeat+progress batch sent"
                        );
                        let acked: Vec<(i64, i64, u64)> = chunk
                            .iter()
                            .map(|(id, lease, gen, _)| (*id, *lease, *gen))
                            .collect();
                        if updated == chunk.len() {
                            self.in_flight.ack_progress(&acked);
                        } else {
                            self.in_flight.clear_in_flight_progress(&acked);
                        }
                    }
                    Err(err) => {
                        writes.record_storage_failure(&err);
                        warn!(error = %err, "Failed to send heartbeat+progress batch");
                        let failed: Vec<(i64, i64, u64)> = chunk
                            .iter()
                            .map(|(id, lease, gen, _)| (*id, *lease, *gen))
                            .collect();
                        self.in_flight.clear_in_flight_progress(&failed);
                    }
                }
            }
        }

        // Left until the next pass, an attempt would go two intervals and two
        // passes without a heartbeat. After a failed write the next pass is
        // about to cover it.
        for _ in 0..HELD_CLAIM_RETRIES {
            if writes.failed {
                break;
            }
            held.retain(|claim| {
                self.in_flight
                    .get_cancel((claim.job_id, claim.run_lease))
                    .is_some()
            });
            if held.is_empty() {
                break;
            }
            tokio::select! {
                _ = self.cancel.cancelled() => break,
                _ = tokio::time::sleep(held_claim_retry_delay(self.interval)) => {}
            }
            held = self.heartbeat_claims(runtime, &held, &mut writes).await;
        }
        writes
    }

    /// Returns the claims that were skipped because another transaction held
    /// their attempts.
    async fn heartbeat_claims(
        &self,
        runtime: &QueueStorageRuntime,
        claims: &[awa_model::queue_storage::ClaimHeartbeatRef],
        writes: &mut PassWrites,
    ) -> Vec<awa_model::queue_storage::ClaimHeartbeatRef> {
        let mut held = Vec::new();
        for chunk in claims.chunks(self.batch_size) {
            if writes.no_connection {
                break;
            }
            match runtime.store.heartbeat_free_claims(&self.pool, chunk).await {
                Ok((updated, skipped)) => {
                    self.metrics.heartbeat_batches.add(1, &[]);
                    debug!(count = chunk.len(), updated, "Heartbeat claim batch sent");
                    held.extend(skipped);
                }
                Err(err) => {
                    writes.record_storage_failure(&err);
                    warn!(error = %err, "Failed to send heartbeat claim batch");
                }
            }
        }
        held
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    const SECOND: Duration = Duration::from_secs(1);

    #[test]
    fn retries_of_held_claims_leave_room_for_the_next_pass() {
        for (interval, delay) in [(30_000, 200), (2_000, 200), (100, 10)] {
            assert_eq!(
                super::held_claim_retry_delay(Duration::from_millis(interval)),
                Duration::from_millis(delay)
            );
        }
    }

    #[test]
    fn a_slow_pass_warns_before_rescue_can_take_its_attempts() {
        assert_eq!(
            super::slow_pass_threshold(30 * SECOND, 90 * SECOND),
            30 * SECOND
        );
        assert_eq!(
            super::slow_pass_threshold(30 * SECOND, 40 * SECOND),
            20 * SECOND
        );
    }

    async fn pass_starts(pass_duration: Duration, passes: usize) -> Vec<u64> {
        pass_starts_failing(pass_duration, passes, 0).await
    }

    /// When `passes` passes of `pass_duration` start, the first `failing` of
    /// which fail.
    async fn pass_starts_failing(
        pass_duration: Duration,
        passes: usize,
        failing: usize,
    ) -> Vec<u64> {
        use std::sync::{Arc, Mutex};
        let cancel = tokio_util::sync::CancellationToken::new();
        let origin = tokio::time::Instant::now();
        let starts = Arc::new(Mutex::new(Vec::new()));
        let recorder = Arc::clone(&starts);
        let stopper = cancel.clone();
        super::run_on_grid(30 * SECOND, &cancel, move || {
            let recorder = Arc::clone(&recorder);
            let stopper = stopper.clone();
            async move {
                let count = {
                    let mut starts = recorder.lock().unwrap();
                    starts.push(origin.elapsed().as_secs());
                    starts.len()
                };
                tokio::time::sleep(pass_duration).await;
                if count == passes {
                    stopper.cancel();
                }
                count > failing
            }
        })
        .await;
        let starts = starts.lock().unwrap().clone();
        starts
    }

    #[tokio::test(start_paused = true)]
    async fn passes_shorter_than_the_interval_keep_the_grid() {
        assert_eq!(pass_starts(5 * SECOND, 4).await, vec![30, 60, 90, 120]);
    }

    /// A 45 s pass every 30 s would otherwise run back to back (30, 75, 120);
    /// each overrun is followed by a full interval of rest, as the previous
    /// sleep-after-pass loop gave.
    #[tokio::test(start_paused = true)]
    async fn an_overrunning_pass_is_followed_by_a_full_interval() {
        assert_eq!(pass_starts(45 * SECOND, 4).await, vec![30, 105, 180, 255]);
    }

    /// The default pool timeout is 30 s and the default staleness 90 s, so a
    /// pass that waits for a connection in vain must not cost an interval of
    /// rest as well.
    #[tokio::test(start_paused = true)]
    async fn a_failed_pass_is_tried_again_well_before_rescue() {
        assert_eq!(
            pass_starts_failing(30 * SECOND, 3, 1).await,
            vec![30, 61, 121]
        );
    }

    #[tokio::test(start_paused = true)]
    async fn passes_that_keep_failing_back_off_and_then_return_to_the_interval() {
        assert_eq!(
            pass_starts_failing(Duration::ZERO, 8, 6).await,
            vec![30, 31, 33, 37, 45, 55, 65, 95]
        );
    }

    #[test]
    fn a_failed_pass_waits_at_most_a_third_of_the_interval() {
        use super::failed_pass_retry_delay;
        for (interval, failures, delay) in [
            (30_000, 1, 1_000),
            (30_000, 5, 10_000),
            (30_000, u32::MAX, 10_000),
            (1_000, 1, 100),
            (1_000, 3, 333),
        ] {
            assert_eq!(
                failed_pass_retry_delay(Duration::from_millis(interval), failures).as_millis(),
                delay
            );
        }
    }

    /// On each storage engine a pass that finds no connection fails, and
    /// waits for one only once.
    #[tokio::test]
    async fn a_pass_without_a_connection_fails() {
        use crate::runtime::{InFlightRegistry, InFlightState, ProgressState};
        use crate::storage::{QueueStorageRuntime, RuntimeStorage};
        use std::sync::atomic::AtomicBool;
        use std::sync::{Arc, Mutex};

        const ACQUIRE_TIMEOUT: Duration = Duration::from_millis(500);
        let pool = sqlx::postgres::PgPoolOptions::new()
            .acquire_timeout(ACQUIRE_TIMEOUT)
            .connect_lazy("postgres://postgres:test@127.0.0.1:1/awa_test")
            .unwrap();
        let queue_storage =
            QueueStorageRuntime::new(awa_model::QueueStorageConfig::default(), SECOND, SECOND)
                .unwrap();
        let receipt = awa_model::queue_storage::ClaimHeartbeatRef::from_claim(
            1,
            1,
            &awa_model::queue_storage::ClaimedEntry {
                queue: "q".to_string(),
                priority: 2,
                lane_seq: 1,
                ready_slot: 0,
                ready_generation: 0,
                lease_slot: 0,
                lease_generation: 0,
                claim_slot: 0,
                receipt_id: Some(1),
                claim_batch_id: Some(1),
                claim_batch_index: Some(1),
                lease_claim_receipt: true,
                enqueue_shard: 0,
            },
        );
        assert!(receipt.is_some());
        for storage in [
            RuntimeStorage::Canonical,
            RuntimeStorage::QueueStorage(queue_storage),
        ] {
            // Each kind of write alone, then all three in one pass.
            let kinds = [(None, false), (None, true), (receipt, false)];
            for attempts in [&kinds[..1], &kinds[1..2], &kinds[2..], &kinds[..]] {
                let in_flight = Arc::new(InFlightRegistry::default());
                let service = super::HeartbeatService::new(
                    pool.clone(),
                    storage.clone(),
                    Arc::clone(&in_flight),
                    30 * SECOND,
                    Arc::new(AtomicBool::new(true)),
                    tokio_util::sync::CancellationToken::new(),
                    crate::metrics::AwaMetrics::from_global(),
                );
                assert_eq!(
                    service.heartbeat_once().await,
                    (0, super::PassWrites::default())
                );
                let mut progresses = Vec::new();
                for (job_id, (claim, progress)) in (1..).zip(attempts) {
                    let mut state = ProgressState::new(None);
                    if *progress {
                        state.set_progress(50, None);
                    }
                    let state = Arc::new(Mutex::new(state));
                    progresses.push(Arc::clone(&state));
                    in_flight.insert(
                        (job_id, 1),
                        InFlightState {
                            cancel: Arc::new(AtomicBool::new(false)),
                            progress: state,
                            claim: *claim,
                            finalizing: false,
                        },
                    );
                }
                let started = std::time::Instant::now();
                let (count, writes) = service.heartbeat_once().await;
                assert_eq!(count, attempts.len());
                assert!(writes.failed && writes.no_connection);
                assert!(
                    started.elapsed() < 2 * ACQUIRE_TIMEOUT,
                    "the pass waited for a connection more than once"
                );
                for progress in progresses {
                    assert!(
                        progress.lock().unwrap().in_flight.is_none(),
                        "progress that was not written must go out with the next pass"
                    );
                }
            }
        }
    }
}
