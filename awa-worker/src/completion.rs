use crate::runtime::RunLease;
use crate::storage::RuntimeStorage;
use crate::sync::MutexExt;
use awa_model::{AwaError, ClaimedEntry, ClaimedRuntimeJob};
use sqlx::PgPool;
use std::collections::HashSet;
use std::env;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot, Notify};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tracing::{debug, warn};

// Default completion batch size and flush cadence. Queue storage short-job
// completion uses a fused receipt-close + terminal-insert statement, so the
// default can keep finalization latency low while still batching enough work
// to amortise the durable completion path. Queue storage starts with one
// completion shard for ordinary runtimes, then uses four shards for very
// large single-runtime worker pools where one serialized flusher cannot keep
// permits full. Extra flushers can multiply fleet-wide contention in
// multi-process deployments. Tunable per-deployment via
// `AWA_COMPLETION_BATCH_SIZE`, `AWA_COMPLETION_FLUSH_MS`, and
// `AWA_COMPLETION_SHARDS`.
const COMPLETION_BATCH_SIZE: usize = 512;
const COMPLETION_FLUSH_INTERVAL: Duration = Duration::from_millis(1);
const COMPLETION_CHANNEL_CAPACITY: usize = 4096;
const QUEUE_STORAGE_COMPLETION_SHARD_WORKER_THRESHOLD: u32 = 512;

fn default_completion_shards(storage: &RuntimeStorage, runtime_worker_capacity: u32) -> usize {
    match storage {
        RuntimeStorage::Canonical => 8,
        RuntimeStorage::QueueStorage(_) => {
            if runtime_worker_capacity >= QUEUE_STORAGE_COMPLETION_SHARD_WORKER_THRESHOLD {
                4
            } else {
                1
            }
        }
    }
}

fn completion_batch_size() -> usize {
    env::var("AWA_COMPLETION_BATCH_SIZE")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .filter(|value| *value > 0)
        .unwrap_or(COMPLETION_BATCH_SIZE)
}

fn completion_flush_interval() -> Duration {
    env::var("AWA_COMPLETION_FLUSH_MS")
        .ok()
        .and_then(|value| value.parse::<u64>().ok())
        .filter(|value| *value > 0)
        .map(Duration::from_millis)
        .unwrap_or(COMPLETION_FLUSH_INTERVAL)
}

fn completion_shards(storage: &RuntimeStorage, runtime_worker_capacity: u32) -> usize {
    env::var("AWA_COMPLETION_SHARDS")
        .ok()
        .and_then(|value| value.parse::<usize>().ok())
        .filter(|value| *value > 0)
        .unwrap_or_else(|| default_completion_shards(storage, runtime_worker_capacity))
}
/// Completes canonical attempts, locking them in ID order.
///
/// The update finds its rows by ID, not by the `ctid` that `locked` could
/// return. When the lock waits for a heartbeat, it locks the version that the
/// heartbeat wrote. That version is newer than this statement's snapshot, so a
/// scan by its `ctid` finds nothing, and the finished attempt would be taken
/// for a stale one and stay running until rescue.
const COMPLETE_BATCH_SQL: &str = r#"
    WITH completed (id, run_lease) AS (
        SELECT * FROM unnest($1::bigint[], $2::bigint[])
    ),
    locked AS (
        SELECT jobs.id, jobs.run_lease
        FROM awa.jobs_hot AS jobs
        JOIN completed
          ON jobs.id = completed.id
         AND jobs.run_lease = completed.run_lease
        WHERE jobs.state = 'running'
        ORDER BY jobs.id
        FOR UPDATE OF jobs
    )
    UPDATE awa.jobs_hot AS jobs
    SET state = 'completed',
        finalized_at = now(),
        progress = NULL
    FROM locked
    WHERE jobs.id = locked.id
      AND jobs.run_lease = locked.run_lease
      AND jobs.state = 'running'
    RETURNING locked.id, locked.run_lease
"#;

/// Why the batcher did not complete an attempt.
#[derive(Debug, thiserror::Error)]
pub(crate) enum CompletionError {
    /// Another transaction holds the attempt's completion lock, so the batch
    /// left it out. The attempt is neither completed nor stale; complete it
    /// again once that transaction ends.
    #[error(
        "completion lock for job {job_id} run lease {run_lease} is held by another transaction"
    )]
    LockHeld { job_id: i64, run_lease: RunLease },
    #[error(transparent)]
    Storage(#[from] AwaError),
}

fn lock_held((job_id, run_lease): (i64, RunLease)) -> CompletionError {
    CompletionError::LockHeld { job_id, run_lease }
}

struct CompletionRequest {
    job_id: i64,
    run_lease: RunLease,
    claim: Option<ClaimedEntry>,
    runtime_job: Option<ClaimedRuntimeJob>,
    response: oneshot::Sender<Result<bool, CompletionError>>,
}

#[derive(Clone)]
pub(crate) struct FinalizationBudget {
    inner: Arc<BudgetClock>,
}

struct BudgetClock {
    state: Mutex<BudgetState>,
    changed: Notify,
}

struct BudgetState {
    deadline: Instant,
    paused_at: Option<Instant>,
    acknowledgement_waits: usize,
}

#[derive(Debug)]
pub(crate) struct FinalizationBudgetElapsed;

impl From<Duration> for FinalizationBudget {
    fn from(window: Duration) -> Self {
        Self {
            inner: Arc::new(BudgetClock {
                state: Mutex::new(BudgetState {
                    deadline: Instant::now() + window,
                    paused_at: None,
                    acknowledgement_waits: 0,
                }),
                changed: Notify::new(),
            }),
        }
    }
}

impl FinalizationBudget {
    pub(crate) fn is_elapsed(&self) -> bool {
        self.deadline()
            .is_some_and(|deadline| Instant::now() >= deadline)
    }

    fn deadline(&self) -> Option<Instant> {
        let state = self.inner.state.lock_unpoisoned();
        state.paused_at.is_none().then_some(state.deadline)
    }

    /// Stops the budget's clock until the returned guard is dropped, as a
    /// wait for an acknowledgement does.
    pub(crate) fn pause(&self) -> BudgetPause {
        BudgetPause {
            _wait: self.wait_for_acknowledgement(),
        }
    }

    fn wait_for_acknowledgement(&self) -> AcknowledgementWait {
        let mut state = self.inner.state.lock_unpoisoned();
        if state.acknowledgement_waits == 0 {
            state.paused_at = Some(Instant::now());
        }
        state.acknowledgement_waits += 1;
        drop(state);
        self.inner.changed.notify_waiters();
        AcknowledgementWait {
            budget: self.clone(),
        }
    }

    pub(crate) async fn timeout<F>(&self, future: F) -> Result<F::Output, FinalizationBudgetElapsed>
    where
        F: std::future::Future,
    {
        tokio::pin!(future);
        loop {
            let changed = self.inner.changed.notified();
            tokio::pin!(changed);
            changed.as_mut().enable();
            match self.deadline() {
                Some(deadline) => {
                    tokio::select! {
                        biased;
                        _ = tokio::time::sleep_until(deadline) => {
                            if self.deadline().is_some_and(|deadline| Instant::now() >= deadline) {
                                return Err(FinalizationBudgetElapsed);
                            }
                        }
                        outcome = &mut future => return Ok(outcome),
                        _ = &mut changed => {},
                    }
                }
                None => {
                    tokio::select! {
                        biased;
                        outcome = &mut future => return Ok(outcome),
                        _ = &mut changed => {},
                    }
                }
            }
        }
    }

    pub(crate) async fn timeout_unpaused<F>(
        &self,
        future: F,
    ) -> Result<F::Output, FinalizationBudgetElapsed>
    where
        F: std::future::Future,
    {
        #[expect(
            clippy::expect_used,
            reason = "callers use it only where the budget is never paused"
        )]
        let deadline = self.deadline().expect("unpaused finalization budget");
        tokio::time::timeout_at(deadline, future)
            .await
            .map_err(|_| FinalizationBudgetElapsed)
    }
}

struct AcknowledgementWait {
    budget: FinalizationBudget,
}

/// Keeps a [`FinalizationBudget`] paused while it lives.
pub(crate) struct BudgetPause {
    _wait: AcknowledgementWait,
}

impl Drop for AcknowledgementWait {
    fn drop(&mut self) {
        let mut state = self.budget.inner.state.lock_unpoisoned();
        state.acknowledgement_waits -= 1;
        if state.acknowledgement_waits == 0 {
            #[expect(
                clippy::expect_used,
                reason = "a pause start is recorded whenever a wait is outstanding"
            )]
            let paused_at = state
                .paused_at
                .take()
                .expect("a pause start is recorded while an acknowledgement wait is outstanding");
            state.deadline += Instant::now() - paused_at;
        }
        drop(state);
        self.budget.inner.changed.notify_waiters();
    }
}

struct CompletionReceipt {
    response: oneshot::Receiver<Result<bool, CompletionError>>,
    acknowledgement_wait: Option<AcknowledgementWait>,
}

impl CompletionReceipt {
    async fn acknowledge(self) -> Result<bool, CompletionError> {
        let result = self
            .response
            .await
            .map_err(|_| AwaError::Validation("completion batcher dropped response".into()))?;
        drop(self.acknowledgement_wait);
        result
    }
}

fn completion_sort_key(request: &CompletionRequest) -> (i32, i64, RunLease) {
    let claim_slot = request
        .runtime_job
        .as_ref()
        .map(|runtime_job| runtime_job.claim.claim_slot)
        .or_else(|| request.claim.as_ref().map(|claim| claim.claim_slot))
        .unwrap_or(i32::MAX);
    (claim_slot, request.job_id, request.run_lease)
}

#[derive(Clone)]
pub(crate) struct CompletionBatcherHandle {
    shards: Vec<mpsc::Sender<CompletionRequest>>,
    pipeline_capacity: usize,
    acknowledgement_budget: Option<FinalizationBudget>,
}

impl CompletionBatcherHandle {
    pub(crate) fn with_acknowledgement_budget(&self, budget: FinalizationBudget) -> Self {
        Self {
            acknowledgement_budget: Some(budget),
            ..self.clone()
        }
    }

    #[cfg(test)]
    pub(crate) fn pending_request_count(&self) -> usize {
        self.shards
            .iter()
            .map(|shard| shard.max_capacity() - shard.capacity())
            .sum()
    }

    pub fn finalizer_capacity(&self, runtime_worker_capacity: u32) -> usize {
        self.pipeline_capacity
            .max(runtime_worker_capacity.max(1) as usize)
            .min(tokio::sync::Semaphore::MAX_PERMITS)
    }

    pub async fn complete(
        &self,
        job_id: i64,
        run_lease: RunLease,
    ) -> Result<bool, CompletionError> {
        self.complete_inner(job_id, run_lease, None, None).await
    }

    pub async fn complete_runtime_job(
        &self,
        runtime_job: ClaimedRuntimeJob,
    ) -> Result<bool, CompletionError> {
        self.complete_inner(
            runtime_job.job.id,
            runtime_job.job.run_lease,
            Some(runtime_job.claim.clone()),
            Some(runtime_job),
        )
        .await
    }

    async fn complete_inner(
        &self,
        job_id: i64,
        run_lease: RunLease,
        claim: Option<ClaimedEntry>,
        runtime_job: Option<ClaimedRuntimeJob>,
    ) -> Result<bool, CompletionError> {
        self.submit(job_id, run_lease, claim, runtime_job)
            .await?
            .acknowledge()
            .await
    }

    async fn submit(
        &self,
        job_id: i64,
        run_lease: RunLease,
        claim: Option<ClaimedEntry>,
        runtime_job: Option<ClaimedRuntimeJob>,
    ) -> Result<CompletionReceipt, AwaError> {
        let shard = (job_id.rem_euclid(self.shards.len() as i64)) as usize;
        let (response_tx, response_rx) = oneshot::channel();
        let permit = self.shards[shard]
            .reserve()
            .await
            .map_err(|_| AwaError::Validation("completion batcher stopped".into()))?;
        let acknowledgement_wait = self
            .acknowledgement_budget
            .as_ref()
            .map(FinalizationBudget::wait_for_acknowledgement);
        permit.send(CompletionRequest {
            job_id,
            run_lease,
            claim,
            runtime_job,
            response: response_tx,
        });

        Ok(CompletionReceipt {
            response: response_rx,
            acknowledgement_wait,
        })
    }
}

pub(crate) struct CompletionBatcher {
    workers: Vec<CompletionWorker>,
}

impl CompletionBatcher {
    pub fn new(
        pool: PgPool,
        cancel: CancellationToken,
        metrics: crate::metrics::AwaMetrics,
        storage: RuntimeStorage,
        runtime_worker_capacity: u32,
    ) -> (Self, CompletionBatcherHandle) {
        let shard_count = completion_shards(&storage, runtime_worker_capacity);
        let batch_size = completion_batch_size();
        let flush_interval = completion_flush_interval();
        Self::with_batching(
            pool,
            cancel,
            metrics,
            storage,
            shard_count,
            batch_size,
            flush_interval,
        )
    }

    pub(crate) fn with_batching(
        pool: PgPool,
        cancel: CancellationToken,
        metrics: crate::metrics::AwaMetrics,
        storage: RuntimeStorage,
        shard_count: usize,
        batch_size: usize,
        flush_interval: Duration,
    ) -> (Self, CompletionBatcherHandle) {
        let mut shards = Vec::with_capacity(shard_count);
        let mut workers = Vec::with_capacity(shard_count);

        for shard_id in 0..shard_count {
            let (tx, rx) = mpsc::channel(COMPLETION_CHANNEL_CAPACITY);
            shards.push(tx);
            workers.push(CompletionWorker {
                rx,
                cancel: cancel.clone(),
                batch_size,
                flush_interval,
                flusher: CompletionFlusher {
                    shard_id,
                    shard_count,
                    pool: pool.clone(),
                    metrics: metrics.clone(),
                    storage: storage.clone(),
                },
            });
        }

        (
            Self { workers },
            CompletionBatcherHandle {
                shards,
                // Each shard needs an in-flight batch and a queued batch.
                pipeline_capacity: batch_size.saturating_mul(shard_count).saturating_mul(2),
                acknowledgement_budget: None,
            },
        )
    }

    pub fn spawn(self) -> Vec<tokio::task::JoinHandle<()>> {
        self.workers
            .into_iter()
            .map(|worker| tokio::spawn(async move { worker.run().await }))
            .collect()
    }
}

struct CompletionWorker {
    rx: mpsc::Receiver<CompletionRequest>,
    cancel: CancellationToken,
    batch_size: usize,
    flush_interval: Duration,
    flusher: CompletionFlusher,
}

impl CompletionWorker {
    async fn run(mut self) {
        collect_batches(
            &mut self.rx,
            &self.cancel,
            self.batch_size,
            self.flush_interval,
            &self.flusher,
        )
        .await;
        debug!(
            shard = self.flusher.shard_id,
            "Completion batcher shard stopped"
        );
    }
}

/// Writes one batch of pending requests and leaves `pending` empty.
trait FlushBatch<T> {
    fn flush(&self, pending: &mut Vec<T>) -> impl std::future::Future<Output = ()> + Send;
}

/// Groups requests from `rx` into batches and hands each to `flusher`.
///
/// A batch is flushed when it reaches `batch_size`, or `flush_interval` after
/// its first request arrived, whichever comes first. The deadline is fixed by
/// that first arrival, so a steady stream of requests cannot postpone it. On
/// cancellation or channel close, requests already in the channel are drained
/// and flushed before returning.
async fn collect_batches<T, F: FlushBatch<T>>(
    rx: &mut mpsc::Receiver<T>,
    cancel: &CancellationToken,
    batch_size: usize,
    flush_interval: Duration,
    flusher: &F,
) {
    let mut pending = Vec::with_capacity(batch_size);
    let mut deadline = Instant::now();

    loop {
        if pending.is_empty() {
            tokio::select! {
                _ = cancel.cancelled() => break,
                request = rx.recv() => {
                    match request {
                        Some(request) => {
                            deadline = Instant::now() + flush_interval;
                            pending.push(request);
                            if pending.len() >= batch_size {
                                flusher.flush(&mut pending).await;
                            }
                        }
                        None => break,
                    }
                }
            }
        } else {
            tokio::select! {
                _ = cancel.cancelled() => break,
                _ = tokio::time::sleep_until(deadline) => {
                    flusher.flush(&mut pending).await;
                }
                request = rx.recv() => {
                    match request {
                        Some(request) => {
                            pending.push(request);
                            if pending.len() >= batch_size {
                                flusher.flush(&mut pending).await;
                            }
                        }
                        None => break,
                    }
                }
            }
        }
    }

    while let Ok(request) = rx.try_recv() {
        pending.push(request);
        if pending.len() >= batch_size {
            flusher.flush(&mut pending).await;
        }
    }
    if !pending.is_empty() {
        flusher.flush(&mut pending).await;
    }
}

struct CompletionFlusher {
    shard_id: usize,
    shard_count: usize,
    pool: PgPool,
    metrics: crate::metrics::AwaMetrics,
    storage: RuntimeStorage,
}

impl FlushBatch<CompletionRequest> for CompletionFlusher {
    fn flush(
        &self,
        pending: &mut Vec<CompletionRequest>,
    ) -> impl std::future::Future<Output = ()> + Send {
        CompletionFlusher::flush(self, pending)
    }
}

impl CompletionFlusher {
    #[tracing::instrument(
        skip(self, pending),
        fields(shard = self.shard_id, batch_size = pending.len())
    )]
    async fn flush(&self, pending: &mut Vec<CompletionRequest>) {
        if pending.is_empty() {
            return;
        }

        let mut batch: Vec<_> = std::mem::take(pending);
        batch.sort_unstable_by_key(completion_sort_key);
        let job_ids: Vec<i64> = batch.iter().map(|request| request.job_id).collect();
        // Completion is routed to a shard by job_id, and each shard completes
        // its batch independently, so a misrouted job would let two shards race
        // the same job's terminal write. The routing is a pure function of
        // job_id, so this can only fire on a routing-logic regression.
        debug_assert!(
            job_ids
                .iter()
                .all(|id| id.rem_euclid(self.shard_count as i64) as usize == self.shard_id),
            "completion shard {} received a job routed to another shard (shard_count {})",
            self.shard_id,
            self.shard_count,
        );
        let run_leases: Vec<i64> = batch.iter().map(|request| request.run_lease).collect();
        let flush_start = std::time::Instant::now();
        // Requests whose own transaction committed before a later one in the
        // same flush failed; they still learn their outcome.
        let mut committed_job_ids: HashSet<i64> = HashSet::new();
        let mut committed_pairs: HashSet<(i64, i64)> = HashSet::new();
        // Attempts whose completion lock another transaction holds are left
        // out of the batch, so one held attempt cannot hold up the shard.
        let mut contended: HashSet<(i64, i64)> = HashSet::new();

        let updated = match &self.storage {
            RuntimeStorage::Canonical => sqlx::query_as::<_, (i64, i64)>(COMPLETE_BATCH_SQL)
                .bind(&job_ids)
                .bind(&run_leases)
                .fetch_all(&self.pool)
                .await
                .map_err(AwaError::Database),
            RuntimeStorage::QueueStorage(runtime) => {
                // Requests that carry their runtime job take the path that
                // keeps job outputs (ADR-048), even when another request in
                // the same flush carries only a claim or an ID.
                let (with_job, rest): (Vec<&CompletionRequest>, Vec<&CompletionRequest>) = batch
                    .iter()
                    .partition(|request| request.runtime_job.is_some());
                let runtime_jobs: Vec<ClaimedRuntimeJob> = with_job
                    .iter()
                    .filter_map(|request| request.runtime_job.clone())
                    .collect();
                let mut updated = Vec::with_capacity(batch.len());
                let mut result = Ok(());
                if !runtime_jobs.is_empty() {
                    match runtime
                        .store
                        .complete_runtime_batch_isolating(&self.pool, &runtime_jobs)
                        .await
                    {
                        Ok(outcome) => {
                            updated.extend(outcome.updated);
                            contended.extend(outcome.contended);
                        }
                        Err(err) => result = Err(err),
                    }
                }
                if result.is_ok() && !rest.is_empty() {
                    let rest_updated = if let Some(claimed) = rest
                        .iter()
                        .map(|request| request.claim.clone())
                        .collect::<Option<Vec<ClaimedEntry>>>()
                    {
                        runtime
                            .store
                            .complete_claimed_batch(&self.pool, &claimed)
                            .await
                    } else {
                        runtime
                            .store
                            .complete_job_batch_by_id(
                                &self.pool,
                                &rest
                                    .iter()
                                    .map(|request| (request.job_id, request.run_lease))
                                    .collect::<Vec<_>>(),
                            )
                            .await
                    };
                    match rest_updated {
                        Ok(rows) => updated.extend(rows),
                        Err(err) => {
                            committed_job_ids =
                                with_job.iter().map(|request| request.job_id).collect();
                            committed_pairs = updated.iter().copied().collect();
                            result = Err(err);
                        }
                    }
                }
                result.map(|()| updated)
            }
        };

        match updated {
            Ok(updated_rows) => {
                let updated: HashSet<(i64, i64)> = updated_rows.into_iter().collect();
                let updated_count = updated.len();
                self.metrics.record_completion_flush(
                    self.shard_id,
                    job_ids.len() as u64,
                    flush_start.elapsed(),
                );
                for request in batch {
                    let pair = (request.job_id, request.run_lease);
                    let response = if contended.contains(&pair) {
                        Err(lock_held(pair))
                    } else {
                        Ok(updated.contains(&pair))
                    };
                    let _ = request.response.send(response);
                }
                debug!(
                    shard = self.shard_id,
                    batch_size = job_ids.len(),
                    updated = updated_count,
                    contended = contended.len(),
                    "Flushed completed job batch"
                );
            }
            Err(err) => {
                warn!(
                    error = %err,
                    shard = self.shard_id,
                    batch_size = job_ids.len(),
                    "Failed to flush completed job batch"
                );
                if matches!(
                    &err,
                    AwaError::Database(sqlx::Error::Database(error))
                        if error.code().as_deref() == Some("55P03")
                ) {
                    if let RuntimeStorage::QueueStorage(runtime) = &self.storage {
                        for request in batch {
                            let pair = (request.job_id, request.run_lease);
                            if contended.contains(&pair) {
                                let _ = request.response.send(Err(lock_held(pair)));
                                continue;
                            }
                            let response = if committed_pairs.contains(&pair) {
                                Ok(true)
                            } else {
                                let updated = if let Some(runtime_job) = &request.runtime_job {
                                    match runtime
                                        .store
                                        .complete_runtime_batch_isolating(
                                            &self.pool,
                                            std::slice::from_ref(runtime_job),
                                        )
                                        .await
                                    {
                                        Ok(outcome) if outcome.contended.contains(&pair) => {
                                            let _ = request.response.send(Err(lock_held(pair)));
                                            continue;
                                        }
                                        Ok(outcome) => Ok(outcome.updated),
                                        Err(err) => Err(err),
                                    }
                                } else if let Some(claim) = &request.claim {
                                    runtime
                                        .store
                                        .complete_claimed_batch(
                                            &self.pool,
                                            std::slice::from_ref(claim),
                                        )
                                        .await
                                } else {
                                    runtime
                                        .store
                                        .complete_job_batch_by_id(&self.pool, &[pair])
                                        .await
                                };
                                updated.map(|updated| updated.contains(&pair))
                            };
                            if matches!(&response, Ok(true)) {
                                committed_pairs.insert(pair);
                            }
                            let _ = request.response.send(response.map_err(Into::into));
                        }
                        self.metrics.record_completion_flush(
                            self.shard_id,
                            job_ids.len() as u64,
                            flush_start.elapsed(),
                        );
                        return;
                    }
                }
                self.metrics.record_completion_flush(
                    self.shard_id,
                    job_ids.len() as u64,
                    flush_start.elapsed(),
                );
                let message = format!("completion batch flush failed: {err}");
                for request in batch {
                    let pair = (request.job_id, request.run_lease);
                    let response = if contended.contains(&pair) {
                        Err(lock_held(pair))
                    } else if committed_job_ids.contains(&request.job_id) {
                        Ok(committed_pairs.contains(&pair))
                    } else {
                        Err(AwaError::Validation(message.clone()).into())
                    };
                    let _ = request.response.send(response);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use awa_model::migrations;
    use sqlx::postgres::PgPoolOptions;
    use std::sync::Arc;
    use std::time::{Duration, Instant};

    fn controlled_completions(
        capacity: usize,
    ) -> (CompletionBatcherHandle, mpsc::Receiver<CompletionRequest>) {
        let (sender, receiver) = mpsc::channel(capacity);
        (
            CompletionBatcherHandle {
                shards: vec![sender],
                pipeline_capacity: capacity,
                acknowledgement_budget: None,
            },
            receiver,
        )
    }

    #[tokio::test(start_paused = true)]
    async fn accepted_completion_keeps_its_acknowledgement_after_the_budget() {
        use crate::events::{BoxedUntypedEventHandler, UntypedJobEvent};
        use std::collections::HashMap;
        use std::sync::atomic::{AtomicU32, Ordering};

        let (handle, mut requests) = controlled_completions(1);
        let budget = FinalizationBudget::from(Duration::from_millis(100));
        let handle = handle.with_acknowledgement_budget(budget.clone());
        let events = Arc::new(AtomicU32::new(0));
        let observed = events.clone();
        let handler: BoxedUntypedEventHandler = Arc::new(move |event| {
            assert!(matches!(event, UntypedJobEvent::Completed { job, .. }
                if job.id == 1 && job.run_lease == 2));
            observed.fetch_add(1, Ordering::SeqCst);
            Box::pin(async {})
        });
        let handlers = HashMap::from([("accepted_parent".into(), vec![handler])]);
        let task = tokio::spawn(async move {
            let updated = budget
                .timeout(handle.complete(1, 2))
                .await
                .unwrap()
                .unwrap();
            assert!(updated);
            let now = chrono::Utc::now();
            let job = serde_json::from_value(serde_json::json!({
                "id":1,"kind":"accepted_parent","queue":"test","args":{},
                "state":"completed","priority":2,"attempt":1,"run_lease":2,
                "max_attempts":5,"run_at":now,"attempted_at":now,"created_at":now,
                "finalized_at":now,"metadata":{},"tags":[],
            }))
            .unwrap();
            crate::executor::dispatch_lifecycle_event(
                &handlers,
                "accepted_parent",
                UntypedJobEvent::Completed {
                    job,
                    duration: Duration::ZERO,
                },
            )
            .await;
        });
        let request = requests.recv().await.unwrap();
        assert_eq!((request.job_id, request.run_lease), (1, 2));
        tokio::time::advance(Duration::from_millis(200)).await;
        tokio::task::yield_now().await;
        assert!(!task.is_finished(), "accepted work must keep its waiter");
        assert_eq!(events.load(Ordering::SeqCst), 0);
        assert!(request.response.send(Ok(true)).is_ok());
        task.await.unwrap();
        assert_eq!(events.load(Ordering::SeqCst), 1);
        assert!(requests.try_recv().is_err(), "one accepted request only");
    }

    #[tokio::test(start_paused = true)]
    async fn completion_admission_still_expires_when_the_channel_is_full() {
        let (handle, mut requests) = controlled_completions(1);
        assert!(handle.shards[0]
            .send(completion_request_with_claim_slot(1, 1, 0))
            .await
            .is_ok());
        let budget = FinalizationBudget::from(Duration::from_millis(100));
        let handle = handle.with_acknowledgement_budget(budget.clone());
        let started = tokio::time::Instant::now();
        assert!(budget.timeout(handle.complete(2, 1)).await.is_err());
        assert_eq!(started.elapsed(), Duration::from_millis(100));
        assert_eq!(requests.recv().await.unwrap().job_id, 1);
        assert!(
            requests.try_recv().is_err(),
            "expired admission cannot send"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn expired_budget_cannot_admit_work_to_a_ready_channel() {
        let (handle, mut requests) = controlled_completions(1);
        let budget = FinalizationBudget::from(Duration::from_millis(100));
        let handle = handle.with_acknowledgement_budget(budget.clone());
        tokio::time::advance(Duration::from_millis(100)).await;
        assert!(budget.timeout(handle.complete(1, 2)).await.is_err());
        assert!(requests.try_recv().is_err());
    }

    /// Records, for each flush, the time it ran and the arrival time of every
    /// request in the batch.
    #[derive(Default)]
    struct RecordingFlusher {
        flushes: Mutex<Vec<(tokio::time::Instant, Vec<tokio::time::Instant>)>>,
    }

    impl FlushBatch<tokio::time::Instant> for RecordingFlusher {
        async fn flush(&self, pending: &mut Vec<tokio::time::Instant>) {
            let batch = std::mem::take(pending);
            self.flushes
                .lock()
                .unwrap()
                .push((tokio::time::Instant::now(), batch));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn steady_arrivals_cannot_postpone_a_batch_past_its_flush_interval() {
        let flush_interval = Duration::from_millis(10);
        let arrival_gap = Duration::from_micros(500);
        let arrivals = 200;
        let (tx, mut rx) = mpsc::channel(COMPLETION_CHANNEL_CAPACITY);
        let cancel = CancellationToken::new();
        let flusher = Arc::new(RecordingFlusher::default());
        let batcher = tokio::spawn({
            let cancel = cancel.clone();
            let flusher = flusher.clone();
            async move {
                collect_batches(&mut rx, &cancel, 512, flush_interval, flusher.as_ref()).await;
            }
        });

        for _ in 0..arrivals {
            tx.send(tokio::time::Instant::now()).await.unwrap();
            tokio::time::advance(arrival_gap).await;
            tokio::task::yield_now().await;
        }
        cancel.cancel();
        batcher.await.unwrap();

        let flushes = flusher.flushes.lock().unwrap();
        let flushed: usize = flushes.iter().map(|(_, batch)| batch.len()).sum();
        assert_eq!(flushed, arrivals);
        // Every batch but the shutdown drain is flushed by its deadline.
        let (_, timed) = flushes.split_last().unwrap();
        assert!(
            timed.len() >= 5,
            "expected several deadline flushes in {:?} of arrivals, got {}",
            arrival_gap * arrivals as u32,
            timed.len()
        );
        // Tokio timers fire on whole-millisecond ticks, and a deadline that
        // falls on a half-millisecond arrival rounds up to the next tick.
        let timer_resolution = Duration::from_millis(1);
        for (flushed_at, batch) in timed {
            let first_arrival = batch[0];
            assert!(
                *flushed_at - first_arrival <= flush_interval + timer_resolution,
                "batch of {} flushed {:?} after its first arrival",
                batch.len(),
                *flushed_at - first_arrival
            );
        }
    }

    #[tokio::test(start_paused = true)]
    async fn a_batch_of_one_flushes_each_request_as_it_arrives() {
        let (tx, mut rx) = mpsc::channel(COMPLETION_CHANNEL_CAPACITY);
        let cancel = CancellationToken::new();
        let flusher = Arc::new(RecordingFlusher::default());
        let batcher = tokio::spawn({
            let cancel = cancel.clone();
            let flusher = flusher.clone();
            async move {
                collect_batches(
                    &mut rx,
                    &cancel,
                    1,
                    Duration::from_secs(60),
                    flusher.as_ref(),
                )
                .await;
            }
        });

        for _ in 0..3 {
            let sent_at = tokio::time::Instant::now();
            tx.send(sent_at).await.unwrap();
            tokio::task::yield_now().await;
            let flushes = flusher.flushes.lock().unwrap();
            let (flushed_at, batch) = flushes.last().expect("request was not flushed");
            assert_eq!(batch.as_slice(), &[sent_at]);
            assert_eq!(*flushed_at, sent_at);
        }
        cancel.cancel();
        batcher.await.unwrap();
        assert_eq!(flusher.flushes.lock().unwrap().len(), 3);
    }

    async fn assert_remaining_budget_after_acknowledgement(
        response: Result<bool, CompletionError>,
    ) {
        let (handle, mut requests) = controlled_completions(1);
        let budget = FinalizationBudget::from(Duration::from_millis(100));
        let handle = handle.with_acknowledgement_budget(budget.clone());
        let started = tokio::time::Instant::now();
        let task = tokio::spawn(async move {
            budget
                .timeout(async move {
                    tokio::time::sleep(Duration::from_millis(30)).await;
                    let outcome = handle.complete(1, 2).await;
                    tokio::time::sleep(Duration::from_millis(80)).await;
                    outcome
                })
                .await
        });
        let request = requests.recv().await.unwrap();
        assert_eq!(started.elapsed(), Duration::from_millis(30));
        tokio::time::advance(Duration::from_millis(200)).await;
        tokio::task::yield_now().await;
        assert!(!task.is_finished());
        assert!(request.response.send(response).is_ok());
        assert!(task.await.unwrap().is_err());
        assert_eq!(
            started.elapsed(),
            Duration::from_millis(300),
            "30ms before admission leaves 70ms after the 200ms acknowledgement wait"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn post_acknowledgement_work_uses_only_the_remaining_budget() {
        assert_remaining_budget_after_acknowledgement(Ok(true)).await;
    }

    #[tokio::test(start_paused = true)]
    async fn failed_acknowledgement_does_not_exempt_direct_fallback() {
        assert_remaining_budget_after_acknowledgement(Err(AwaError::Validation(
            "completion flush failed".into(),
        )
        .into()))
        .await;
    }

    #[tokio::test(start_paused = true)]
    async fn dropping_an_accepted_receipt_resumes_its_budget() {
        let (handle, mut requests) = controlled_completions(1);
        let budget = FinalizationBudget::from(Duration::from_millis(100));
        let handle = handle.with_acknowledgement_budget(budget.clone());
        let started = tokio::time::Instant::now();
        tokio::time::sleep(Duration::from_millis(30)).await;
        let receipt = handle.submit(1, 2, None, None).await.unwrap();
        let request = requests.recv().await.unwrap();
        tokio::time::advance(Duration::from_millis(200)).await;
        drop(receipt);
        assert!(request.response.send(Ok(true)).is_err());
        assert!(budget
            .timeout(tokio::time::sleep(Duration::from_millis(80)))
            .await
            .is_err());
        assert_eq!(started.elapsed(), Duration::from_millis(300));
    }

    #[tokio::test(start_paused = true)]
    async fn unscoped_batch_acknowledgement_retains_the_original_timeout() {
        let (handle, mut requests) = controlled_completions(1);
        let budget = FinalizationBudget::from(Duration::from_millis(100));
        let started = tokio::time::Instant::now();
        let task =
            tokio::spawn(async move { budget.timeout_unpaused(handle.complete(1, 2)).await });
        let request = requests.recv().await.unwrap();
        assert!(task.await.unwrap().is_err());
        assert_eq!(started.elapsed(), Duration::from_millis(100));
        assert!(request.response.send(Ok(true)).is_err());
    }

    fn base_database_url() -> String {
        std::env::var("DATABASE_URL")
            .unwrap_or_else(|_| "postgres://postgres:test@localhost:15432/awa_test".to_string())
    }

    fn replace_database_name(url: &str, database_name: &str) -> String {
        let (without_query, query_suffix) = match url.split_once('?') {
            Some((prefix, query)) => (prefix, Some(query)),
            None => (url, None),
        };
        let (base, _) = without_query
            .rsplit_once('/')
            .expect("database URL should include a database name");
        let mut out = format!("{base}/{database_name}");
        if let Some(query) = query_suffix {
            out.push('?');
            out.push_str(query);
        }
        out
    }

    fn database_url() -> String {
        std::env::var("DATABASE_URL_WORKER_COMPLETION").unwrap_or_else(|_| {
            replace_database_name(&base_database_url(), "awa_test_worker_completion")
        })
    }

    async fn ensure_database_exists(url: &str) {
        let database_name = url
            .split_once('?')
            .map(|(prefix, _)| prefix)
            .unwrap_or(url)
            .rsplit_once('/')
            .map(|(_, database_name)| database_name.to_string())
            .expect("database URL should include a database name");
        let admin_url = replace_database_name(url, "postgres");
        let admin_pool = PgPoolOptions::new()
            .max_connections(1)
            .connect(&admin_url)
            .await
            .expect("Failed to connect to admin database for completion tests");
        let create_sql = format!("CREATE DATABASE {database_name}");
        match sqlx::query(awa_model::audited_sql(create_sql))
            .execute(&admin_pool)
            .await
        {
            Ok(_) => {}
            Err(sqlx::Error::Database(db_err)) if db_err.code().as_deref() == Some("42P04") => {}
            Err(sqlx::Error::Database(db_err)) if db_err.code().as_deref() == Some("23505") => {}
            Err(err) => {
                panic!("Failed to create completion test database {database_name}: {err}")
            }
        }
    }

    async fn setup(max_conns: u32) -> PgPool {
        let url = database_url();
        ensure_database_exists(&url).await;
        let pool = PgPoolOptions::new()
            .max_connections(max_conns)
            .acquire_timeout(Duration::from_secs(5))
            .connect(&url)
            .await
            .expect("Failed to connect to database");
        migrations::run(&pool).await.expect("Failed to migrate");
        pool
    }

    fn completion_request_with_claim_slot(
        job_id: i64,
        run_lease: i64,
        claim_slot: i32,
    ) -> CompletionRequest {
        let (response, _rx) = oneshot::channel();
        CompletionRequest {
            job_id,
            run_lease,
            claim: Some(ClaimedEntry {
                queue: "default".to_string(),
                priority: 0,
                lane_seq: job_id,
                ready_slot: 0,
                ready_generation: 0,
                lease_slot: 0,
                lease_generation: 0,
                claim_slot,
                receipt_id: Some(job_id),
                claim_batch_id: None,
                claim_batch_index: None,
                lease_claim_receipt: true,
                enqueue_shard: 0,
            }),
            runtime_job: None,
            response,
        }
    }

    #[test]
    fn completion_sort_groups_receipt_slots_before_job_id() {
        let mut requests = [
            completion_request_with_claim_slot(10, 1, 3),
            completion_request_with_claim_slot(2, 1, 1),
            completion_request_with_claim_slot(1, 1, 3),
        ];

        requests.sort_unstable_by_key(completion_sort_key);

        let ordered: Vec<_> = requests
            .iter()
            .map(|request| {
                (
                    request.claim.as_ref().unwrap().claim_slot,
                    request.job_id,
                    request.run_lease,
                )
            })
            .collect();
        assert_eq!(ordered, vec![(1, 2, 1), (3, 1, 1), (3, 10, 1)]);
    }

    #[test]
    fn queue_storage_completion_shards_scale_with_runtime_capacity() {
        let runtime = crate::storage::QueueStorageRuntime::new(
            awa_model::QueueStorageConfig::default(),
            Duration::from_millis(1_000),
            Duration::from_millis(50),
        )
        .expect("queue storage runtime config should be valid");
        let high_capacity_runtime = runtime.clone();

        assert_eq!(
            default_completion_shards(&crate::storage::RuntimeStorage::Canonical, 50),
            8
        );
        assert_eq!(
            default_completion_shards(&crate::storage::RuntimeStorage::QueueStorage(runtime), 50),
            1
        );
        assert_eq!(
            default_completion_shards(
                &crate::storage::RuntimeStorage::QueueStorage(high_capacity_runtime),
                QUEUE_STORAGE_COMPLETION_SHARD_WORKER_THRESHOLD,
            ),
            4
        );
    }

    #[test]
    fn completion_defaults_use_throughput_oriented_batch_size() {
        assert_eq!(COMPLETION_BATCH_SIZE, 512);
        assert_eq!(COMPLETION_FLUSH_INTERVAL, Duration::from_millis(1));
    }

    async fn clean_queue(pool: &PgPool, queue: &str) {
        sqlx::query("DELETE FROM awa.jobs_hot WHERE queue = $1")
            .bind(queue)
            .execute(pool)
            .await
            .expect("Failed to clean canonical queue jobs");
        sqlx::query("DELETE FROM awa.jobs WHERE queue = $1")
            .bind(queue)
            .execute(pool)
            .await
            .expect("Failed to clean queue jobs");
        sqlx::query("DELETE FROM awa.queue_meta WHERE queue = $1")
            .bind(queue)
            .execute(pool)
            .await
            .expect("Failed to clean queue meta");
    }

    async fn seed_running_jobs(pool: &PgPool, queue: &str, total_jobs: i64) -> Vec<(i64, i64)> {
        sqlx::query(
            r#"
            INSERT INTO awa.jobs_hot (
                kind, queue, args, state, priority, attempt, run_lease,
                max_attempts, run_at, attempted_at, heartbeat_at, deadline_at,
                metadata, tags
            )
            SELECT
                'bench_job',
                $1,
                jsonb_build_object('seq', g),
                'running'::awa.job_state,
                2,
                1,
                1,
                25,
                now(),
                now(),
                now(),
                now() + interval '5 minutes',
                '{}'::jsonb,
                '{}'::text[]
            FROM generate_series(1, $2) AS g
            "#,
        )
        .bind(queue)
        .bind(total_jobs)
        .execute(pool)
        .await
        .expect("Failed to seed running jobs");

        sqlx::query_as::<_, (i64, i64)>(
            "SELECT id, run_lease FROM awa.jobs_hot WHERE queue = $1 ORDER BY id ASC",
        )
        .bind(queue)
        .fetch_all(pool)
        .await
        .expect("Failed to load seeded rows")
    }

    async fn reset_running_jobs(pool: &PgPool, queue: &str) {
        sqlx::query(
            r#"
            UPDATE awa.jobs_hot
            SET state = 'running',
                finalized_at = NULL,
                heartbeat_at = now(),
                progress = NULL
            WHERE queue = $1
            "#,
        )
        .bind(queue)
        .execute(pool)
        .await
        .expect("Failed to reset running jobs");
    }

    async fn set_run_lease(pool: &PgPool, job_id: i64, run_lease: i64) {
        sqlx::query(
            r#"
            UPDATE awa.jobs_hot
            SET run_lease = $2,
                attempt = GREATEST(attempt, $2::smallint),
                heartbeat_at = now(),
                finalized_at = NULL,
                progress = NULL
            WHERE id = $1
            "#,
        )
        .bind(job_id)
        .bind(run_lease)
        .execute(pool)
        .await
        .expect("Failed to set run lease");
    }

    async fn complete_jobs_in_lock_order(
        pool: &PgPool,
        first_id: i64,
        first_lease: i64,
        second_id: i64,
        second_lease: i64,
    ) -> Vec<(i64, i64)> {
        sqlx::query_as::<_, (i64, i64)>(COMPLETE_BATCH_SQL)
            .bind(vec![second_id, first_id])
            .bind(vec![second_lease, first_lease])
            .fetch_all(pool)
            .await
            .expect("completion sweep failed")
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn completion_and_heartbeat_batches_do_not_deadlock_with_reversed_input_order() {
        let pool = setup(10).await;
        let queue = "test_completion_heartbeat_lock_order";
        clean_queue(&pool, queue).await;

        let jobs = seed_running_jobs(&pool, queue, 2).await;
        let (first_id, first_lease) = jobs[0];
        let (second_id, second_lease) = jobs[1];

        for iteration in 0..20 {
            if iteration > 0 {
                reset_running_jobs(&pool, queue).await;
            }

            let barrier = Arc::new(tokio::sync::Barrier::new(3));

            let completion_pool = pool.clone();
            let completion_barrier = barrier.clone();
            let completion_task = tokio::spawn(async move {
                completion_barrier.wait().await;
                complete_jobs_in_lock_order(
                    &completion_pool,
                    first_id,
                    first_lease,
                    second_id,
                    second_lease,
                )
                .await
            });

            let heartbeat_pool = pool.clone();
            let heartbeat_barrier = barrier.clone();
            let heartbeat_task = tokio::spawn(async move {
                heartbeat_barrier.wait().await;
                sqlx::query(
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
                        FOR UPDATE OF jobs
                    )
                    UPDATE awa.jobs_hot AS jobs
                    SET heartbeat_at = now(),
                        progress = locked.progress
                    FROM locked
                    WHERE jobs.ctid = locked.ctid
                    "#,
                )
                .bind(vec![first_id, second_id])
                .bind(vec![first_lease, second_lease])
                .bind(vec![
                    serde_json::json!({ "iteration": iteration, "job": 1 }),
                    serde_json::json!({ "iteration": iteration, "job": 2 }),
                ])
                .execute(&heartbeat_pool)
                .await
            });

            barrier.wait().await;

            let (completed_ids, heartbeat_result) =
                tokio::time::timeout(Duration::from_secs(5), async move {
                    let completed_ids = completion_task.await.expect("completion task panicked");
                    let heartbeat_result = heartbeat_task.await.expect("heartbeat task panicked");
                    (completed_ids, heartbeat_result)
                })
                .await
                .expect("concurrent completion/heartbeat batches timed out");

            heartbeat_result.expect("heartbeat batch query failed");
            assert!(
                completed_ids.len() <= 2,
                "completion batch returned too many rows in iteration {iteration}"
            );

            complete_jobs_in_lock_order(&pool, first_id, first_lease, second_id, second_lease)
                .await;

            let completed: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM awa.jobs_hot WHERE queue = $1 AND state = 'completed'",
            )
            .bind(queue)
            .fetch_one(&pool)
            .await
            .expect("Failed to count completed rows");
            assert_eq!(
                completed, 2,
                "expected both rows completed after concurrent batch iteration {iteration}"
            );
        }
    }

    #[tokio::test]
    async fn completion_that_waits_for_a_heartbeat_still_completes() {
        let pool = setup(4).await;
        let queue = "test_completion_waits_for_heartbeat";
        clean_queue(&pool, queue).await;
        let jobs = seed_running_jobs(&pool, queue, 1).await;
        let (job_id, run_lease) = jobs[0];

        let mut heartbeat = pool.begin().await.expect("begin heartbeat");
        let heartbeat_pid: i32 = sqlx::query_scalar("SELECT pg_backend_pid()")
            .fetch_one(heartbeat.as_mut())
            .await
            .expect("heartbeat backend");
        sqlx::query("UPDATE awa.jobs_hot SET heartbeat_at = clock_timestamp() WHERE id = $1")
            .bind(job_id)
            .execute(heartbeat.as_mut())
            .await
            .expect("heartbeat the attempt");

        let completion_pool = pool.clone();
        let completion = tokio::spawn(async move {
            sqlx::query_as::<_, (i64, i64)>(COMPLETE_BATCH_SQL)
                .bind(vec![job_id])
                .bind(vec![run_lease])
                .fetch_all(&completion_pool)
                .await
        });
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let waiting: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM pg_stat_activity \
                 WHERE $1 = ANY(pg_blocking_pids(pid)))",
            )
            .bind(heartbeat_pid)
            .fetch_one(&pool)
            .await
            .expect("look for the waiting completion");
            if waiting {
                break;
            }
            assert!(Instant::now() < deadline, "the completion never waited");
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        heartbeat.commit().await.expect("commit heartbeat");

        let completed = completion
            .await
            .expect("completion task")
            .expect("completion batch");
        assert_eq!(completed, vec![(job_id, run_lease)]);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn stale_completion_in_same_batch_returns_false_for_old_run_lease() {
        let pool = setup(10).await;
        let queue = "test_completion_stale_lease_batch";
        clean_queue(&pool, queue).await;

        let jobs = seed_running_jobs(&pool, queue, 1).await;
        let (job_id, stale_lease) = jobs[0];
        let current_lease = stale_lease + 1;
        set_run_lease(&pool, job_id, current_lease).await;

        let (batcher, handle) = CompletionBatcher::new(
            pool.clone(),
            CancellationToken::new(),
            crate::metrics::AwaMetrics::from_global(),
            crate::storage::RuntimeStorage::Canonical,
            2,
        );
        let workers = batcher.spawn();

        let barrier = Arc::new(tokio::sync::Barrier::new(3));

        let stale_handle = handle.clone();
        let stale_barrier = barrier.clone();
        let stale_task = tokio::spawn(async move {
            stale_barrier.wait().await;
            stale_handle.complete(job_id, stale_lease).await
        });

        let current_handle = handle.clone();
        let current_barrier = barrier.clone();
        let current_task = tokio::spawn(async move {
            current_barrier.wait().await;
            current_handle.complete(job_id, current_lease).await
        });

        barrier.wait().await;

        let stale_result = stale_task
            .await
            .expect("stale completion task panicked")
            .expect("stale completion request failed");
        let current_result = current_task
            .await
            .expect("current completion task panicked")
            .expect("current completion request failed");

        assert!(
            !stale_result,
            "stale completion should be reported as ignored"
        );
        assert!(
            current_result,
            "current completion should be reported as applied"
        );

        let row: (String, i64) =
            sqlx::query_as("SELECT state::text, run_lease FROM awa.jobs_hot WHERE id = $1")
                .bind(job_id)
                .fetch_one(&pool)
                .await
                .expect("Failed to load completed row");
        assert_eq!(row.0, "completed");
        assert_eq!(row.1, current_lease);

        for worker in workers {
            worker.abort();
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn completion_and_heartbeat_only_batches_do_not_deadlock_with_reversed_input_order() {
        let pool = setup(10).await;
        let queue = "test_completion_heartbeat_only_lock_order";
        clean_queue(&pool, queue).await;

        let jobs = seed_running_jobs(&pool, queue, 2).await;
        let (first_id, first_lease) = jobs[0];
        let (second_id, second_lease) = jobs[1];

        for iteration in 0..20 {
            if iteration > 0 {
                reset_running_jobs(&pool, queue).await;
            }

            let barrier = Arc::new(tokio::sync::Barrier::new(3));

            let completion_pool = pool.clone();
            let completion_barrier = barrier.clone();
            let completion_task = tokio::spawn(async move {
                completion_barrier.wait().await;
                complete_jobs_in_lock_order(
                    &completion_pool,
                    first_id,
                    first_lease,
                    second_id,
                    second_lease,
                )
                .await
            });

            let heartbeat_pool = pool.clone();
            let heartbeat_barrier = barrier.clone();
            let heartbeat_task = tokio::spawn(async move {
                heartbeat_barrier.wait().await;
                sqlx::query(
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
                        FOR UPDATE OF jobs
                    )
                    UPDATE awa.jobs_hot AS jobs
                    SET heartbeat_at = now()
                    FROM locked
                    WHERE jobs.ctid = locked.ctid
                    "#,
                )
                .bind(vec![first_id, second_id])
                .bind(vec![first_lease, second_lease])
                .execute(&heartbeat_pool)
                .await
            });

            barrier.wait().await;

            let (completed_ids, heartbeat_result) =
                tokio::time::timeout(Duration::from_secs(5), async move {
                    let completed_ids = completion_task.await.expect("completion task panicked");
                    let heartbeat_result = heartbeat_task.await.expect("heartbeat task panicked");
                    (completed_ids, heartbeat_result)
                })
                .await
                .expect("concurrent completion/heartbeat-only batches timed out");

            heartbeat_result.expect("heartbeat-only batch query failed");
            assert!(
                completed_ids.len() <= 2,
                "completion batch returned too many rows in iteration {iteration}"
            );

            complete_jobs_in_lock_order(&pool, first_id, first_lease, second_id, second_lease)
                .await;

            let completed: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM awa.jobs_hot WHERE queue = $1 AND state = 'completed'",
            )
            .bind(queue)
            .fetch_one(&pool)
            .await
            .expect("Failed to count completed rows");
            assert_eq!(
                completed, 2,
                "expected both rows completed after concurrent heartbeat-only iteration {iteration}"
            );
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore]
    async fn benchmark_completion_batcher_ack_throughput() {
        let pool = setup(20).await;
        let queue = "bench_completion_batcher";
        clean_queue(&pool, queue).await;

        let jobs = seed_running_jobs(&pool, queue, 10_000).await;
        let (batcher, handle) = CompletionBatcher::new(
            pool.clone(),
            CancellationToken::new(),
            crate::metrics::AwaMetrics::from_global(),
            crate::storage::RuntimeStorage::Canonical,
            2,
        );
        let workers = batcher.spawn();

        let start = Instant::now();
        let mut set = tokio::task::JoinSet::new();
        for (job_id, run_lease) in jobs {
            let handle = handle.clone();
            set.spawn(async move { handle.complete(job_id, run_lease).await });
        }

        let mut completed = 0usize;
        while let Some(result) = set.join_next().await {
            let updated = result
                .expect("completion task panicked")
                .expect("completion failed");
            assert!(updated, "Expected completion batcher to update row");
            completed += 1;
        }
        let elapsed = start.elapsed();

        let completed_rows: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM awa.jobs WHERE queue = $1 AND state = 'completed'",
        )
        .bind(queue)
        .fetch_one(&pool)
        .await
        .unwrap();

        println!(
            "[completion] batcher_ack completed={} in {:.3}s ({:.0}/s)",
            completed,
            elapsed.as_secs_f64(),
            completed as f64 / elapsed.as_secs_f64()
        );
        assert_eq!(completed_rows, completed as i64);

        for worker in workers {
            worker.abort();
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[ignore]
    async fn benchmark_completion_direct_batched_query_throughput() {
        let pool = setup(20).await;
        let queue = "bench_completion_direct";
        clean_queue(&pool, queue).await;

        let jobs = seed_running_jobs(&pool, queue, 10_000).await;
        let start = Instant::now();
        for chunk in jobs.chunks(COMPLETION_BATCH_SIZE) {
            let job_ids: Vec<i64> = chunk.iter().map(|(job_id, _)| *job_id).collect();
            let run_leases: Vec<i64> = chunk.iter().map(|(_, run_lease)| *run_lease).collect();
            let updated: Vec<i64> = sqlx::query_scalar(
                r#"
                WITH completed (id, run_lease) AS (
                    SELECT * FROM unnest($1::bigint[], $2::bigint[])
                )
                UPDATE awa.jobs_hot AS jobs
                SET state = 'completed',
                    finalized_at = now()
                FROM completed
                WHERE jobs.id = completed.id
                  AND jobs.run_lease = completed.run_lease
                  AND jobs.state = 'running'
                RETURNING jobs.id
                "#,
            )
            .bind(&job_ids)
            .bind(&run_leases)
            .fetch_all(&pool)
            .await
            .expect("Direct completion batch failed");
            assert_eq!(updated.len(), chunk.len());
        }
        let elapsed = start.elapsed();

        println!(
            "[completion] direct_batched_sql completed={} in {:.3}s ({:.0}/s)",
            jobs.len(),
            elapsed.as_secs_f64(),
            jobs.len() as f64 / elapsed.as_secs_f64()
        );
    }
    async fn queue_storage_busy_completion_responses(with_claim: bool) {
        let pool = setup(6).await;
        let schema = format!("awa_complete_busy_{}", uuid::Uuid::new_v4().simple());
        let runtime = crate::storage::QueueStorageRuntime::new(
            awa_model::QueueStorageConfig {
                schema: schema.clone(),
                queue_slot_count: 4,
                lease_slot_count: 2,
                claim_slot_count: 2,
                queue_stripe_count: 1,
                lease_claim_receipts: false,
            },
            Duration::from_secs(1),
            Duration::from_secs(1),
        )
        .unwrap();
        let store = runtime.store.clone();
        store.prepare_schema(&pool).await.unwrap();
        let mut jobs = Vec::new();
        for queue in ["busy", "ordinary", "stale", "carried"] {
            store.enqueue_batch(&pool, queue, 4, 1).await.unwrap();
            let mut claimed = store
                .claim_runtime_batch(&pool, queue, 1, Duration::from_secs(300))
                .await
                .unwrap();
            assert_eq!(claimed.len(), 1);
            jobs.push(claimed.remove(0));
        }
        let historical = jobs.remove(0);
        let ordinary = jobs.remove(0);
        let stale = jobs.remove(0);
        let mut carried = jobs.remove(0);
        carried.job.output = Some(serde_json::json!({"result":"preserved"}));
        assert_eq!(
            store
                .complete_runtime_batch(&pool, std::slice::from_ref(&stale))
                .await
                .unwrap(),
            vec![(stale.job.id, stale.job.run_lease)]
        );
        store.enqueue_batch(&pool, "busy", 3, 1).await.unwrap();
        sqlx::query(awa_model::audited_sql(format!(
            "INSERT INTO {schema}.ready_tombstones
             (ready_slot,ready_generation,queue,priority,enqueue_shard,lane_seq,job_id)
             SELECT ready_slot,ready_generation,queue,priority,enqueue_shard,lane_seq,job_id
             FROM {schema}.ready_entries WHERE job_id=$1;"
        )))
        .bind(historical.job.id)
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query(awa_model::audited_sql(format!(
            "INSERT INTO {schema}.ready_entries
             (ready_slot,ready_generation,job_id,kind,queue,args,priority,attempt,run_lease,max_attempts,
              lane_seq,enqueue_shard,run_at,attempted_at,created_at,unique_key,unique_states,payload)
             SELECT ready_slot,ready_generation,job_id,kind,queue,args,3::smallint,attempt,run_lease,max_attempts,
              {schema}.reserve_enqueue_seq(queue,3::smallint,enqueue_shard,1::bigint),enqueue_shard,
              run_at,attempted_at,created_at,unique_key,unique_states,payload
             FROM {schema}.ready_entries WHERE job_id=$1"
        )))
        .bind(historical.job.id)
        .execute(&pool)
        .await
        .unwrap();
        let mut blocker = pool.begin().await.unwrap();
        sqlx::query(awa_model::audited_sql(format!(
            "SELECT 1 FROM {schema}.queue_claim_heads
             WHERE queue='busy' AND priority=3 AND enqueue_shard=0 FOR UPDATE"
        )))
        .fetch_one(blocker.as_mut())
        .await
        .unwrap();
        let pairs = [
            (historical.job.id, historical.job.run_lease),
            (ordinary.job.id, ordinary.job.run_lease),
        ];
        let strict = if with_claim {
            store
                .complete_claimed_batch(&pool, &[historical.claim.clone(), ordinary.claim.clone()])
                .await
        } else {
            store.complete_job_batch_by_id(&pool, &pairs).await
        };
        assert!(matches!(strict, Err(AwaError::Database(ref error))
            if error.as_database_error().is_some_and(|error| error.code().as_deref()==Some("55P03"))));
        let mut caller_tx = pool.begin().await.unwrap();
        let strict = store
            .complete_job_batch_by_id_in_tx(&mut caller_tx, &pairs)
            .await;
        assert!(matches!(strict, Err(AwaError::Database(ref error))
            if error.as_database_error().is_some_and(|error| error.code().as_deref()==Some("55P03"))));
        caller_tx.rollback().await.unwrap();
        assert_eq!(
            store
                .load_job(&pool, ordinary.job.id)
                .await
                .unwrap()
                .unwrap()
                .state,
            awa_model::JobState::Running
        );

        let (mut batcher, _) = CompletionBatcher::with_batching(
            pool.clone(),
            CancellationToken::new(),
            crate::metrics::AwaMetrics::from_global(),
            RuntimeStorage::QueueStorage(runtime),
            1,
            4,
            Duration::from_millis(1),
        );
        let worker = batcher.workers.pop().unwrap();
        let mut batch = Vec::new();
        let mut responses = Vec::new();
        for job in [&historical, &ordinary, &stale, &carried] {
            let (response, rx) = oneshot::channel();
            batch.push(CompletionRequest {
                job_id: job.job.id,
                run_lease: job.job.run_lease,
                claim: with_claim.then(|| job.claim.clone()),
                runtime_job: (job.job.id == carried.job.id).then(|| job.clone()),
                response,
            });
            responses.push(rx);
        }
        tokio::time::timeout(Duration::from_secs(5), worker.flusher.flush(&mut batch))
            .await
            .expect("contended batch isolates singleton errors without waiting");
        let busy = responses.remove(0).await.unwrap();
        assert!(
            matches!(busy, Err(CompletionError::Storage(AwaError::Database(ref error)))
            if error.as_database_error().is_some_and(|error| error.code().as_deref()==Some("55P03"))),
            "busy attempt must report its real error, never stale: {busy:?}"
        );
        assert!(responses.remove(0).await.unwrap().unwrap());
        assert!(!responses.remove(0).await.unwrap().unwrap());
        assert!(responses.remove(0).await.unwrap().unwrap());
        assert_eq!(
            store
                .load_job(&pool, historical.job.id)
                .await
                .unwrap()
                .unwrap()
                .state,
            awa_model::JobState::Running
        );
        assert_eq!(
            store
                .load_job(&pool, ordinary.job.id)
                .await
                .unwrap()
                .unwrap()
                .state,
            awa_model::JobState::Completed
        );
        assert_eq!(
            store
                .load_job(&pool, carried.job.id)
                .await
                .unwrap()
                .unwrap()
                .output,
            carried.job.output
        );
        blocker.rollback().await.unwrap();
        let (response, rx) = oneshot::channel();
        worker
            .flusher
            .flush(&mut vec![CompletionRequest {
                job_id: historical.job.id,
                run_lease: historical.job.run_lease,
                claim: with_claim.then(|| historical.claim.clone()),
                runtime_job: None,
                response,
            }])
            .await;
        assert!(rx.await.unwrap().unwrap());
        let terminals: Vec<(i64, i64, i64)> = sqlx::query_as(awa_model::audited_sql(format!(
            "SELECT job_id,run_lease,count(*) FROM {schema}.done_entries
             WHERE job_id=ANY($1) GROUP BY job_id,run_lease ORDER BY job_id"
        )))
        .bind(vec![
            historical.job.id,
            ordinary.job.id,
            stale.job.id,
            carried.job.id,
        ])
        .fetch_all(&pool)
        .await
        .unwrap();
        let mut expected: Vec<_> = [&historical, &ordinary, &stale, &carried]
            .into_iter()
            .map(|job| (job.job.id, job.job.run_lease, 1_i64))
            .collect();
        expected.sort_unstable();
        assert_eq!(terminals, expected);
        sqlx::query(awa_model::audited_sql(format!(
            "DROP SCHEMA {schema} CASCADE"
        )))
        .execute(&pool)
        .await
        .unwrap();
        pool.close().await;
    }

    #[tokio::test]
    async fn queue_storage_id_completion_contention_isolates_responses() {
        queue_storage_busy_completion_responses(false).await;
    }

    #[tokio::test]
    async fn queue_storage_claim_completion_contention_isolates_responses() {
        queue_storage_busy_completion_responses(true).await;
    }
}
