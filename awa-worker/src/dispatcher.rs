use crate::executor::{DispatchedJob, JobExecutor};
use crate::runtime::InFlightMap;
use crate::runtime_overrides::SharedOverrides;
use crate::storage::RuntimeStorage;
use crate::sync::MutexExt;
use awa_model::JobRow;
use sqlx::PgPool;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex as StdMutex, OnceLock};
use std::time::{Duration, Instant};
use tokio::sync::{watch, Mutex, Notify, Semaphore};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};
use uuid::Uuid;

const DEFAULT_CLAIM_BATCH_LIMIT: usize = 512;
const MAX_CLAIMERS_PER_QUEUE: i16 = 4;
const CLAIMER_LEASE_TTL: Duration = Duration::from_secs(3);
const CLAIMER_IDLE_THRESHOLD: Duration = Duration::from_millis(500);

fn max_claimers_per_queue() -> i16 {
    static MAX_CLAIMERS: OnceLock<i16> = OnceLock::new();
    *MAX_CLAIMERS.get_or_init(|| {
        let Ok(raw) = std::env::var("AWA_MAX_CLAIMERS_PER_QUEUE") else {
            return MAX_CLAIMERS_PER_QUEUE;
        };

        match raw.parse::<i16>() {
            Ok(value) if value > 0 => value,
            Ok(value) => {
                warn!(
                    value,
                    default = MAX_CLAIMERS_PER_QUEUE,
                    "AWA_MAX_CLAIMERS_PER_QUEUE must be positive; using default"
                );
                MAX_CLAIMERS_PER_QUEUE
            }
            Err(error) => {
                warn!(
                    raw = %raw,
                    %error,
                    default = MAX_CLAIMERS_PER_QUEUE,
                    "Failed to parse AWA_MAX_CLAIMERS_PER_QUEUE; using default"
                );
                MAX_CLAIMERS_PER_QUEUE
            }
        }
    })
}

#[derive(Debug, Clone, Copy)]
enum WakeReason {
    Notify,
    Capacity,
    Poll,
}

impl WakeReason {
    fn as_str(self) -> &'static str {
        match self {
            WakeReason::Notify => "notify",
            WakeReason::Capacity => "capacity",
            WakeReason::Poll => "poll",
        }
    }
}

/// Rate limit configuration for a queue.
#[derive(Debug, Clone)]
pub struct RateLimit {
    /// Maximum sustained dispatch rate (jobs per second).
    pub max_rate: f64,
    /// Maximum burst size. Defaults to ceil(max_rate) if 0.
    pub burst: u32,
}

impl RateLimit {
    /// The burst, with 0 resolved to `ceil(max_rate)`, at least 1.
    fn resolved_burst(&self) -> u32 {
        if self.burst == 0 {
            (self.max_rate.ceil() as u32).max(1)
        } else {
            self.burst
        }
    }
}

/// Internal token bucket state for rate limiting.
pub(crate) struct TokenBucket {
    tokens: f64,
    max_tokens: f64,
    refill_rate: f64,
    last_refill: Instant,
}

impl TokenBucket {
    fn new(rate_limit: &RateLimit) -> Self {
        let burst = rate_limit.resolved_burst();
        Self {
            tokens: burst as f64,
            max_tokens: burst as f64,
            refill_rate: rate_limit.max_rate,
            last_refill: Instant::now(),
        }
    }

    /// Return how many whole tokens are available after refilling.
    fn available(&mut self) -> u32 {
        let now = Instant::now();
        let elapsed = now.duration_since(self.last_refill).as_secs_f64();
        self.tokens = (self.tokens + elapsed * self.refill_rate).min(self.max_tokens);
        self.last_refill = now;
        self.tokens.floor() as u32
    }

    /// Consume `n` tokens (caller must ensure n <= available()).
    fn consume(&mut self, n: u32) {
        self.tokens -= n as f64;
    }

    fn refund(&mut self, n: u32) {
        self.tokens = (self.tokens + n as f64).min(self.max_tokens);
    }

    /// Live retune (ADR-038): change the sustained rate and burst without
    /// granting tokens beyond the new ceiling, so a retune never hands out a
    /// fresh burst.
    pub(crate) fn reconfigure(&mut self, rate_limit: &RateLimit) {
        // Bank what accrued at the old rate before switching rates.
        self.available();
        self.max_tokens = rate_limit.resolved_burst() as f64;
        self.tokens = self.tokens.min(self.max_tokens);
        self.refill_rate = rate_limit.max_rate;
    }
}

/// The rate limit one runtime enforces for a queue: the lower of its runtime
/// limit and its `share` of the fleet limit (ADR-056). A share's burst is
/// floored at one token, or the bucket could never start a job.
pub(crate) fn effective_rate_limit(
    runtime: Option<&RateLimit>,
    fleet: Option<&RateLimit>,
    share: f64,
) -> Option<RateLimit> {
    let fleet_share = fleet.map(|fleet| RateLimit {
        max_rate: fleet.max_rate * share,
        burst: ((fleet.resolved_burst() as f64 * share).ceil() as u32).max(1),
    });
    let runtime = runtime.map(|runtime| RateLimit {
        max_rate: runtime.max_rate,
        burst: runtime.resolved_burst(),
    });
    match (runtime, fleet_share) {
        (Some(runtime), Some(fleet_share)) => Some(RateLimit {
            max_rate: runtime.max_rate.min(fleet_share.max_rate),
            burst: runtime.burst.min(fleet_share.burst),
        }),
        (limit, None) | (None, limit) => limit,
    }
}

/// A queue's rate limiting in one runtime (ADR-056), shared by its claimers
/// and read by the runtime snapshot. The bucket is absent while the queue is
/// unlimited, so an override can enable, retune or remove a limit live.
pub(crate) struct QueueRateControl {
    bucket: StdMutex<Option<TokenBucket>>,
    applied: StdMutex<awa_model::admin::QueueRateControlSnapshot>,
}

impl QueueRateControl {
    /// The control for a queue at startup: its builder limits, with the
    /// whole fleet limit until the first refresh computes this runtime's
    /// share, before any dispatcher claims.
    pub(crate) fn new(config: &QueueConfig, weight: u32) -> Arc<Self> {
        let effective = effective_rate_limit(
            config.rate_limit.as_ref(),
            config.fleet_rate_limit.as_ref(),
            1.0,
        );
        Arc::new(Self {
            bucket: StdMutex::new(effective.as_ref().map(TokenBucket::new)),
            applied: StdMutex::new(awa_model::admin::QueueRateControlSnapshot {
                weight,
                applied_overrides_revision: 0,
                fleet_share: config.fleet_rate_limit.as_ref().map(|_| 1.0),
                effective_rate_limit: effective.as_ref().map(rate_limit_snapshot),
            }),
        })
    }

    /// Take up to `wanted` tokens, all of them when the queue is unlimited.
    fn take(&self, wanted: usize) -> usize {
        let mut bucket = self.bucket.lock_unpoisoned();
        match bucket.as_mut() {
            None => wanted,
            Some(bucket) => {
                let taken = wanted.min(bucket.available() as usize);
                if taken > 0 {
                    bucket.consume(taken as u32);
                }
                taken
            }
        }
    }

    fn refund(&self, n: usize) {
        if let Some(bucket) = self.bucket.lock_unpoisoned().as_mut() {
            bucket.refund(n as u32);
        }
    }

    /// Install `effective` as the enforced limit and record what was applied.
    pub(crate) fn apply(
        &self,
        effective: Option<RateLimit>,
        weight: u32,
        fleet_share: Option<f64>,
        revision: i64,
    ) {
        {
            let mut bucket = self.bucket.lock_unpoisoned();
            match (bucket.as_mut(), effective.as_ref()) {
                (Some(current), Some(limit)) => current.reconfigure(limit),
                (None, Some(limit)) => *bucket = Some(TokenBucket::new(limit)),
                (_, None) => *bucket = None,
            }
        }
        *self.applied.lock_unpoisoned() = awa_model::admin::QueueRateControlSnapshot {
            weight,
            applied_overrides_revision: revision,
            fleet_share,
            effective_rate_limit: effective.as_ref().map(rate_limit_snapshot),
        };
    }

    #[cfg(test)]
    fn available_tokens(&self) -> Option<u32> {
        self.bucket
            .lock_unpoisoned()
            .as_mut()
            .map(TokenBucket::available)
    }

    /// What this runtime applied, for its snapshot.
    pub(crate) fn snapshot(&self) -> awa_model::admin::QueueRateControlSnapshot {
        self.applied.lock_unpoisoned().clone()
    }
}

fn rate_limit_snapshot(limit: &RateLimit) -> awa_model::admin::RateLimitSnapshot {
    awa_model::admin::RateLimitSnapshot {
        max_rate: limit.max_rate,
        burst: limit.resolved_burst(),
    }
}

/// A limit with its override applied: an overridden rate replaces the
/// builder's rate, and its burst comes from the burst override, or is derived
/// from the overridden rate. A rate override enables a limit the builder did
/// not configure.
pub(crate) fn override_rate_limit(
    base: Option<&RateLimit>,
    rate: Option<f64>,
    burst: Option<i32>,
) -> Option<RateLimit> {
    let burst_override = burst.map(|burst| burst.max(1) as u32);
    match (rate, base) {
        (Some(max_rate), _) => Some(RateLimit {
            max_rate,
            burst: burst_override.unwrap_or(0),
        }),
        (None, Some(base)) => Some(RateLimit {
            max_rate: base.max_rate,
            burst: burst_override.unwrap_or(base.burst),
        }),
        (None, None) => None,
    }
}

/// Configuration for a single queue.
#[derive(Debug, Clone)]
pub struct QueueConfig {
    pub max_workers: u32,
    pub poll_interval: Duration,
    pub deadline_duration: Duration,
    pub priority_aging_interval: Duration,
    /// Optional rate limit for this queue in this runtime (ADR-010). None
    /// means unlimited.
    pub rate_limit: Option<RateLimit>,
    /// Optional rate limit across every live runtime serving this queue
    /// (ADR-056). Each runtime enforces its share, weighted by its worker
    /// capacity for the queue. None means no fleet limit.
    pub fleet_rate_limit: Option<RateLimit>,
    /// Minimum guaranteed workers in weighted mode (default: 0).
    pub min_workers: u32,
    /// Weight for overflow allocation in weighted mode (default: 1).
    pub weight: u32,
    /// Number of dispatcher/claimer loops for this queue.
    ///
    /// `max_workers` / `min_workers` still define total queue capacity;
    /// claimers share those permits. Raising this above 1 lets one runtime
    /// use multiple queue-storage claimer leases for hot queues.
    pub claimers: u16,
    /// Maximum jobs a dispatcher attempts to claim in one DB round-trip.
    pub claim_batch_size: usize,
}

impl Default for QueueConfig {
    fn default() -> Self {
        Self {
            max_workers: 50,
            poll_interval: Duration::from_millis(200),
            deadline_duration: Duration::from_secs(300), // 5 minutes
            priority_aging_interval: Duration::from_secs(60),
            rate_limit: None,
            fleet_rate_limit: None,
            min_workers: 0,
            weight: 1,
            claimers: 1,
            claim_batch_size: DEFAULT_CLAIM_BATCH_LIMIT,
        }
    }
}

/// Poll sleep after `idle_polls` consecutive empty polls: doubles from
/// `poll_interval` up to `idle_poll_interval` (never below `poll_interval`).
fn idle_poll_sleep(
    poll_interval: Duration,
    idle_poll_interval: Duration,
    idle_polls: u32,
) -> Duration {
    poll_interval
        .saturating_mul(1u32 << idle_polls.min(16))
        .min(idle_poll_interval.max(poll_interval))
}

/// Wraps permits so the correct resource is released on drop.
/// The OwnedSemaphorePermit fields are held purely for their Drop behavior.
#[allow(dead_code)]
pub(crate) enum DispatchPermit {
    /// Hard-reserved semaphore permit (current default behavior).
    Hard(tokio::sync::OwnedSemaphorePermit),
    /// Local (guaranteed minimum) semaphore permit in weighted mode.
    Local(tokio::sync::OwnedSemaphorePermit),
    /// Overflow permit from the shared OverflowPool.
    Overflow {
        pool: Arc<OverflowPool>,
        queue: String,
    },
}

impl Drop for DispatchPermit {
    fn drop(&mut self) {
        if let DispatchPermit::Overflow { pool, queue } = self {
            pool.release(queue, 1);
        }
        // OwnedSemaphorePermit auto-releases on drop for Hard/Local
    }
}

/// Concurrency mode for a dispatcher.
pub(crate) enum ConcurrencyMode {
    /// Each queue has its own semaphore. No sharing. Default behavior.
    HardReserved { semaphore: Arc<Semaphore> },
    /// Queues share a global overflow pool with per-queue minimum guarantees.
    Weighted {
        local_semaphore: Arc<Semaphore>,
        overflow_pool: Arc<OverflowPool>,
        queue_name: String,
    },
}

/// Centralized overflow capacity allocator for weighted mode.
/// Thread-safe: called from multiple dispatcher poll loops via Mutex.
pub(crate) struct OverflowPool {
    total: u32,
    state: std::sync::Mutex<OverflowState>,
}

struct OverflowState {
    /// Per-queue: currently held overflow permits (decremented on release).
    held: HashMap<String, u32>,
    /// Per-queue: last-declared demand (updated every try_acquire call).
    demand: HashMap<String, u32>,
    /// Per-queue: configured weight (immutable after construction).
    weights: HashMap<String, u32>,
}

impl OverflowPool {
    pub fn new(total: u32, weights: HashMap<String, u32>) -> Self {
        Self {
            total,
            state: std::sync::Mutex::new(OverflowState {
                held: HashMap::new(),
                demand: HashMap::new(),
                weights,
            }),
        }
    }

    /// Try to acquire up to `wanted` overflow permits for `queue`.
    /// Returns the number actually granted (0..=wanted).
    ///
    /// Calling with wanted=0 is valid — it clears this queue's demand signal.
    pub fn try_acquire(&self, queue: &str, wanted: u32) -> u32 {
        let mut state = self.state.lock_unpoisoned();

        // Always update demand — this is the key signal for fairness
        state.demand.insert(queue.to_string(), wanted);

        if wanted == 0 {
            return 0;
        }

        let currently_used: u32 = state.held.values().sum();
        let available = self.total.saturating_sub(currently_used);
        if available == 0 {
            return 0;
        }

        let my_weight = state.weights.get(queue).copied().unwrap_or(1);

        // Contending = queues with demand > 0 OR held > 0
        let contending_weight: u32 = state
            .weights
            .iter()
            .filter(|(q, _)| {
                state.demand.get(q.as_str()).copied().unwrap_or(0) > 0
                    || state.held.get(q.as_str()).copied().unwrap_or(0) > 0
            })
            .map(|(_, w)| *w)
            .sum();

        if contending_weight == 0 {
            return 0;
        }

        // My fair share of the TOTAL pool (not just available)
        let my_fair_share =
            ((self.total as f64) * (my_weight as f64 / contending_weight as f64)).ceil() as u32;
        let my_held = state.held.get(queue).copied().unwrap_or(0);
        let room = my_fair_share.saturating_sub(my_held);

        let granted = wanted.min(available).min(room);
        if granted > 0 {
            *state.held.entry(queue.to_string()).or_insert(0) += granted;
        }
        granted
    }

    /// Release `n` overflow permits back to the pool.
    pub fn release(&self, queue: &str, n: u32) {
        let mut state = self.state.lock_unpoisoned();
        if let Some(held) = state.held.get_mut(queue) {
            *held = held.saturating_sub(n);
        }
    }

    /// Total overflow permits shared by the weighted queues.
    pub fn total(&self) -> u32 {
        self.total
    }

    /// Get the number of overflow permits currently held by a queue.
    pub fn held(&self, queue: &str) -> u32 {
        let state = self.state.lock_unpoisoned();
        state.held.get(queue).copied().unwrap_or(0)
    }
}

/// Dispatcher polls a single queue for available jobs and dispatches them.
pub struct Dispatcher {
    queue: String,
    runtime_instance_id: Uuid,
    config: QueueConfig,
    pool: PgPool,
    executor: Arc<JobExecutor>,
    metrics: crate::metrics::AwaMetrics,
    _in_flight: InFlightMap,
    concurrency: ConcurrencyMode,
    alive: Arc<AtomicBool>,
    cancel: CancellationToken,
    job_set: Arc<Mutex<JoinSet<()>>>,
    rate_control: Arc<QueueRateControl>,
    /// Builder-configured baseline for the hot-reloadable knobs (ADR-038):
    /// a NULL override reverts to these.
    base_poll_interval: Duration,
    base_claim_batch_size: usize,
    base_deadline_duration: Duration,
    /// The runtime's reading of `queue_meta` overrides (ADR-038). `None`
    /// keeps the configured values.
    runtime_overrides: Option<watch::Receiver<SharedOverrides>>,
    applied_overrides: awa_model::admin::QueueRuntimeOverrides,
    storage: RuntimeStorage,
    capacity_wake: Arc<Notify>,
    /// Shared per-queue wake signalled by the runtime's notify hub.
    /// `None` means notifications are unavailable and the loop polls only.
    notify_wake: Option<Arc<Notify>>,
    /// Runtime-wide bound on concurrent claim round-trips.
    claim_gate: Arc<Semaphore>,
    claimer_owner_id: Uuid,
    /// How long past the deadline a handler may keep running before the
    /// executor drops it; see [`Self::abandon_after`].
    abandon_grace: Duration,
    /// Set for a timer wake that follows an empty poll: before claiming,
    /// read the queue's ready signal and skip the claim when it is zero.
    check_ready_signal: bool,
    /// How long the last claim took, if it got every job it asked for. A
    /// backlog is then likely, and the next claim may wait to fill up; see
    /// [`batch_fill_wait`].
    last_full_claim: Option<Duration>,
    recent_job_time: Arc<RecentJobTime>,
    /// The lanes pinning the queue ring, for aging escalation. `None` leaves
    /// claims at the configured aging interval.
    ring_pin_watch: Option<Arc<crate::ring_pin::RingPinWatch>>,
}

/// Resolves when a new override reading is published. Pending without a
/// refresher, or once it has stopped.
async fn overrides_changed(overrides: &mut Option<watch::Receiver<SharedOverrides>>) {
    if let Some(overrides) = overrides {
        if overrides.changed().await.is_ok() {
            return;
        }
    }
    std::future::pending().await
}

/// Whether `err` is the database's `numeric_value_out_of_range`, or the
/// `datetime_field_overflow` PostgreSQL 16 raises for the age of an infinite
/// `run_at`.
fn is_numeric_overflow(err: &awa_model::AwaError) -> bool {
    matches!(
        err,
        awa_model::AwaError::Database(sqlx::Error::Database(db_err))
            if matches!(db_err.code().as_deref(), Some("22003" | "22008"))
    )
}

/// Two default deadline-rescue scans.
const DEFAULT_ABANDON_GRACE: Duration =
    crate::maintenance::DEFAULT_DEADLINE_RESCUE_INTERVAL.saturating_mul(2);

/// The longest a dispatcher waits for more of its workers to finish before it
/// claims from a backlog.
const MAX_BATCH_FILL_WAIT: Duration = Duration::from_millis(2);

/// How long a dispatcher waits for more of its workers to finish before it
/// claims from a backlog.
///
/// With two groups of workers that claim in turn, one group's jobs run while
/// the other claims. Jobs that take longer than a claim fill that time, and
/// merging the groups would only leave workers idle. Shorter jobs leave their
/// workers waiting for the other group's claim, and one claim for all of them
/// is quicker as long as the wait is shorter than the time it saves.
fn batch_fill_wait(claim_time: Duration, job_time: Duration) -> Duration {
    (claim_time.saturating_sub(job_time) / 2).min(MAX_BATCH_FILL_WAIT)
}

/// A moving average of how long a queue's jobs hold their worker.
#[derive(Default)]
struct RecentJobTime(AtomicU64);

impl RecentJobTime {
    /// Two jobs that end at once may lose one sample, which does not matter.
    fn record(&self, elapsed: Duration) {
        let sample = u64::try_from(elapsed.as_micros()).unwrap_or(u64::MAX) / 8;
        let average = self.0.load(Ordering::Relaxed);
        self.0
            .store(average - average / 8 + sample, Ordering::Relaxed);
    }

    fn get(&self) -> Duration {
        Duration::from_micros(self.0.load(Ordering::Relaxed))
    }
}

impl Dispatcher {
    /// Create a dispatcher with a specific concurrency mode (used for weighted mode).
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn with_concurrency(
        queue: String,
        runtime_instance_id: Uuid,
        config: QueueConfig,
        pool: PgPool,
        executor: Arc<JobExecutor>,
        metrics: crate::metrics::AwaMetrics,
        in_flight: InFlightMap,
        alive: Arc<AtomicBool>,
        cancel: CancellationToken,
        job_set: Arc<Mutex<JoinSet<()>>>,
        concurrency: ConcurrencyMode,
        rate_control: Arc<QueueRateControl>,
        capacity_wake: Arc<Notify>,
        notify_wake: Option<Arc<Notify>>,
        claim_gate: Arc<Semaphore>,
        claimer_owner_id: Uuid,
        storage: RuntimeStorage,
    ) -> Self {
        Self {
            queue,
            runtime_instance_id,
            base_poll_interval: config.poll_interval,
            base_claim_batch_size: config.claim_batch_size,
            base_deadline_duration: config.deadline_duration,
            config,
            pool,
            executor,
            metrics,
            _in_flight: in_flight,
            concurrency,
            alive,
            cancel,
            job_set,
            rate_control,
            runtime_overrides: None,
            applied_overrides: awa_model::admin::QueueRuntimeOverrides::default(),
            storage,
            capacity_wake,
            notify_wake,
            claim_gate,
            claimer_owner_id,
            abandon_grace: DEFAULT_ABANDON_GRACE,
            check_ready_signal: false,
            last_full_claim: None,
            recent_job_time: Arc::default(),
            ring_pin_watch: None,
        }
    }

    /// Escalate this queue's aging while one of its lanes is starved and pins
    /// the queue ring.
    pub(crate) fn ring_pin_watch(mut self, watch: Arc<crate::ring_pin::RingPinWatch>) -> Self {
        self.ring_pin_watch = Some(watch);
        self
    }

    /// Apply this queue's overrides as the runtime's refresher publishes them.
    pub(crate) fn runtime_overrides(mut self, overrides: watch::Receiver<SharedOverrides>) -> Self {
        self.runtime_overrides = Some(overrides);
        self
    }

    /// The aging interval to claim with, and whether it is escalated: the
    /// configured one, or a shorter one while a lane of this queue is
    /// starved and pins the queue ring.
    fn claim_aging_interval(&self) -> (Duration, bool) {
        let configured = self.config.priority_aging_interval;
        let escalated = self
            .ring_pin_watch
            .as_ref()
            .and_then(|watch| watch.escalated_interval(&self.queue, configured, Instant::now()));
        match escalated {
            Some(interval) => (interval, true),
            None => (configured, false),
        }
    }

    /// Grace past the deadline before an unresponsive handler is dropped.
    /// Set it to cover maintenance's deadline-rescue cadence, so the attempt
    /// has been rescued (and its retry is waiting) by the time its worker slot
    /// is reclaimed.
    pub(crate) fn abandon_grace(mut self, grace: Duration) -> Self {
        self.abandon_grace = grace;
        self
    }

    /// When the executor gives up on a handler that ignores cancellation.
    /// Without this a handler stuck on an await that never resolves holds
    /// its permit forever: the rescued retry cannot be claimed, and with
    /// one worker the queue stops. `None` when the queue has no deadline.
    fn abandon_after(&self) -> Option<Duration> {
        let deadline = self.config.deadline_duration;
        (!deadline.is_zero()).then(|| deadline.saturating_add(self.abandon_grace))
    }

    /// Run the poll loop. Returns when cancelled.
    pub async fn run(mut self) {
        self.alive.store(true, Ordering::SeqCst);
        info!(
            queue = %self.queue,
            messaging.destination.name = %self.queue,
            runtime_instance_id = %self.runtime_instance_id,
            claimer_owner_id = %self.claimer_owner_id,
            poll_interval_ms = self.config.poll_interval.as_millis(),
            "Dispatcher started"
        );

        let notify_wake = self.notify_wake.clone();
        let mut idle_polls: u32 = 0;
        // The first claim already honours the overrides in force.
        let mut runtime_overrides = self.runtime_overrides.take();
        if let Some(overrides) = &mut runtime_overrides {
            tokio::select! {
                _ = self.cancel.cancelled() => {}
                _ = overrides.wait_for(Option::is_some) => {}
            }
            self.apply_published_overrides(overrides);
        }
        loop {
            let sleep_for = idle_poll_sleep(
                self.config.poll_interval,
                Duration::from_secs(2),
                idle_polls,
            );
            tokio::select! {
                _ = self.cancel.cancelled() => {
                    debug!(queue = %self.queue, messaging.destination.name = %self.queue, "Dispatcher shutting down");
                    break;
                }
                _ = async {
                    match &notify_wake {
                        Some(wake) => wake.notified().await,
                        None => std::future::pending::<()>().await,
                    }
                } => {
                    debug!(queue = %self.queue, messaging.destination.name = %self.queue, "Woken by NOTIFY");
                    idle_polls = 0;
                    self.drain_ready(WakeReason::Notify, Instant::now()).await;
                }
                _ = self.capacity_wake.notified() => {
                    self.drain_ready(WakeReason::Capacity, Instant::now()).await;
                }
                _ = overrides_changed(&mut runtime_overrides) => {
                    if let Some(overrides) = &mut runtime_overrides {
                        self.apply_published_overrides(overrides);
                    }
                }
                _ = tokio::time::sleep(sleep_for) => {
                    // After an empty poll, a zero ready signal ends this
                    // fallback poll without claiming.
                    self.check_ready_signal = idle_polls > 0 && notify_wake.is_some();
                    let claimed = self.drain_ready(WakeReason::Poll, Instant::now()).await;
                    self.check_ready_signal = false;
                    if claimed || notify_wake.is_none() {
                        idle_polls = 0;
                    } else {
                        idle_polls = idle_polls.saturating_add(1);
                    }
                }
            }
        }

        self.alive.store(false, Ordering::SeqCst);
    }

    /// Acquires up to `wanted` permits without waiting.
    fn acquire_permits(&self, wanted: usize) -> Vec<DispatchPermit> {
        let mut permits = Vec::new();
        match &self.concurrency {
            ConcurrencyMode::HardReserved { semaphore } => {
                for _ in 0..wanted {
                    match semaphore.clone().try_acquire_owned() {
                        Ok(p) => permits.push(DispatchPermit::Hard(p)),
                        Err(_) => break,
                    }
                }
            }
            ConcurrencyMode::Weighted {
                local_semaphore,
                overflow_pool,
                queue_name,
            } => {
                // First: local (guaranteed) permits
                for _ in 0..wanted {
                    match local_semaphore.clone().try_acquire_owned() {
                        Ok(p) => permits.push(DispatchPermit::Local(p)),
                        Err(_) => break,
                    }
                }
                // Then: overflow permits for the rest.
                let overflow_wanted = wanted.saturating_sub(permits.len()) as u32;
                let granted = overflow_pool.try_acquire(queue_name, overflow_wanted);
                for _ in 0..granted {
                    permits.push(DispatchPermit::Overflow {
                        pool: overflow_pool.clone(),
                        queue: queue_name.clone(),
                    });
                }
            }
        }
        permits
    }

    /// Permits of this queue in use, those a claim in progress holds included.
    fn permits_in_use(&self) -> usize {
        match &self.concurrency {
            ConcurrencyMode::HardReserved { semaphore } => {
                (self.config.max_workers as usize).saturating_sub(semaphore.available_permits())
            }
            ConcurrencyMode::Weighted {
                local_semaphore,
                overflow_pool,
                queue_name,
            } => (self.config.min_workers as usize)
                .saturating_sub(local_semaphore.available_permits())
                .saturating_add(overflow_pool.held(queue_name) as usize),
        }
    }

    /// Adds the permits of jobs that finish within `wait` to `permits`, until
    /// the batch is full or no other worker of the queue is busy.
    ///
    /// A claim costs the database about the same for one job as for hundreds.
    /// Jobs claimed together finish at about the same time, so without this
    /// wait the first few to finish trigger a small claim, the rest wait for
    /// it, and the workers stay split into groups that each claim alone.
    async fn fill_batch(&self, permits: &mut Vec<DispatchPermit>, wait: Duration) {
        let limit = self.config.claim_batch_size;
        let deadline = tokio::time::Instant::now() + wait;
        while permits.len() < limit {
            // Read before acquiring: a job that finishes in between frees a
            // permit and then signals, so its signal starts another round.
            let others_busy = self.permits_in_use() > permits.len();
            permits.extend(self.acquire_permits(limit - permits.len()));
            if !others_busy || permits.len() == limit {
                return;
            }
            tokio::select! {
                biased;
                _ = self.cancel.cancelled() => return,
                _ = tokio::time::sleep_until(deadline) => return,
                _ = self.capacity_wake.notified() => {}
            }
        }
    }

    /// Waits for a slot in this runtime's claim gate. Returns `None`, with the
    /// batch's rate tokens refunded, when dispatch is cancelled or the gate is
    /// closed first.
    async fn acquire_claim_slot(
        &self,
        batch_size: usize,
    ) -> Option<tokio::sync::SemaphorePermit<'_>> {
        tokio::select! {
            biased;
            _ = self.cancel.cancelled() => {
                self.refund_rate_limit(batch_size);
                None
            }
            permit = self.claim_gate.acquire() => match permit {
                Ok(permit) => Some(permit),
                Err(_) => {
                    self.refund_rate_limit(batch_size);
                    None
                }
            }
        }
    }

    /// In weighted mode, clear this queue's overflow demand.
    fn clear_overflow_demand(&self) {
        if let ConcurrencyMode::Weighted {
            overflow_pool,
            queue_name,
            ..
        } = &self.concurrency
        {
            overflow_pool.try_acquire(queue_name, 0);
        }
    }

    fn refund_rate_limit(&self, n: usize) {
        if n == 0 {
            return;
        }
        self.rate_control.refund(n);
    }

    /// Apply this queue's entry in the runtime's latest override reading.
    fn apply_published_overrides(&mut self, overrides: &mut watch::Receiver<SharedOverrides>) {
        let current = overrides
            .borrow_and_update()
            .as_ref()
            .and_then(|by_queue| by_queue.get(&self.queue).cloned())
            .unwrap_or_default();
        self.apply_runtime_overrides(current);
    }

    /// ADR-038 hot reload. An unset override reverts its knob to the
    /// builder-configured baseline. A deadline override never crosses the
    /// zero boundary — receipts-vs-legacy claim mode is chosen by
    /// zero/non-zero deadline and must stay stable while running. The
    /// refresher applies rate limits itself (ADR-056).
    fn apply_runtime_overrides(&mut self, overrides: awa_model::admin::QueueRuntimeOverrides) {
        if overrides == self.applied_overrides {
            return;
        }

        self.config.poll_interval = overrides
            .poll_interval_ms
            .map(|ms| Duration::from_millis(ms as u64))
            .unwrap_or(self.base_poll_interval);
        self.config.claim_batch_size = overrides
            .claim_batch_size
            .map(|n| (n as usize).max(1))
            .unwrap_or(self.base_claim_batch_size);

        match overrides.deadline_ms {
            Some(ms) if self.base_deadline_duration.is_zero() != (ms == 0) => {
                warn!(
                    queue = %self.queue,
                    messaging.destination.name = %self.queue,
                    override_deadline_ms = ms,
                    "Ignoring deadline override that crosses the zero boundary: \
                     the receipts-vs-legacy claim mode is fixed at startup"
                );
                self.config.deadline_duration = self.base_deadline_duration;
            }
            Some(ms) => {
                self.config.deadline_duration = Duration::from_millis(ms as u64);
            }
            None => {
                self.config.deadline_duration = self.base_deadline_duration;
            }
        }

        info!(
            queue = %self.queue,
            messaging.destination.name = %self.queue,
            ?overrides,
            "Applied queue runtime overrides"
        );
        self.applied_overrides = overrides;
    }

    /// Drain immediately available work after a wake-up until the queue is empty,
    /// capacity is exhausted, rate limiting stops us, or shutdown is requested.
    /// Returns whether any job was claimed.
    async fn drain_ready(&mut self, wake_reason: WakeReason, woke_at: Instant) -> bool {
        self.metrics
            .record_dispatch_wake(&self.queue, wake_reason.as_str());
        let mut first_iteration = true;
        let mut claimed_any = false;
        while !self.cancel.is_cancelled() {
            let wake_context = first_iteration.then_some((wake_reason, woke_at));
            if !self.poll_once(wake_context).await {
                break;
            }
            claimed_any = true;
            first_iteration = false;
        }
        claimed_any
    }

    /// Single poll iteration: pre-acquire permits, claim jobs, dispatch.
    ///
    /// Returns whether the caller should keep polling.
    // Debug-level root span: this runs on `poll_interval` whether or not there
    // is work, and empty polls are already covered by metrics (#449, #455).
    #[tracing::instrument(
        level = "debug",
        parent = None,
        skip(self),
        fields(
            queue = %self.queue,
            otel.name = %format!("receive {}", self.queue),
            otel.kind = "consumer",
            messaging.system = "awa",
            messaging.operation.r#type = "receive",
            messaging.destination.name = %self.queue,
            messaging.batch.message_count = tracing::field::Empty,
        )
    )]
    async fn poll_once(&mut self, wake_context: Option<(WakeReason, Instant)>) -> bool {
        // Only the first claim of a drain is gated on the ready signal.
        let check_ready_signal = std::mem::take(&mut self.check_ready_signal);
        // Phase 1: Pre-acquire permits (non-blocking)
        let mut permits = self.acquire_permits(self.config.claim_batch_size);
        if permits.is_empty() {
            return false;
        }
        // Kept until here: with every worker busy after a full claim, the wait
        // belongs to the wake-up that finds the first free one.
        if let Some(claim_time) = self.last_full_claim.take() {
            let wait = batch_fill_wait(claim_time, self.recent_job_time.get());
            if !wait.is_zero() {
                self.fill_batch(&mut permits, wait).await;
            }
        }
        if let Some((reason, woke_at)) = wake_context {
            self.metrics.record_dispatch_wake_to_claim(
                &self.queue,
                reason.as_str(),
                woke_at.elapsed(),
            );
            self.metrics.record_dispatch_capacity_available(
                &self.queue,
                reason.as_str(),
                permits.len() as u64,
            );
        }

        // Phase 2: Apply rate limit
        let batch_size = self
            .rate_control
            .take(permits.len().min(self.config.claim_batch_size));
        if batch_size == 0 {
            // Drop all permits — rate limited
            if let Some((reason, _)) = wake_context {
                self.metrics
                    .record_dispatch_rate_limited(&self.queue, reason.as_str());
            }
            return false;
        }
        let rate_limited = batch_size < permits.len();
        // Release excess permits beyond what rate limit allows
        while permits.len() > batch_size {
            permits.pop(); // Drop releases the permit
        }

        // Phase 3: Claim jobs from DB.
        //
        // Uses a CTE (not a FROM-subquery) so the LIMIT is enforced as a
        // materialization barrier. PostgreSQL's planner can merge a
        // FROM-subquery with the UPDATE target when both reference the same
        // table, which under concurrent load causes the LIMIT to be ignored.
        //
        // Single index scan on idx_awa_jobs_hot_dequeue with FOR UPDATE SKIP LOCKED
        // acquires row locks during the scan. Priority ordering is strict
        // (priority ASC, run_at ASC, id ASC); cross-priority fairness is handled
        // by the maintenance leader's age_waiting_priorities task (ADR-005).
        let deadline_secs = self.config.deadline_duration.as_secs_f64();
        let abandon_after = self.abandon_after();
        let claim_start = Instant::now();

        let jobs: Vec<DispatchedJob> = match &self.storage {
            RuntimeStorage::Canonical => {
                let Some(claim_slot) = self.acquire_claim_slot(batch_size).await else {
                    return false;
                };
                let claimed = sqlx::query_as::<_, JobRow>(
                    r#"
                    WITH claimed AS (
                        SELECT id
                        FROM awa.jobs_hot
                        WHERE state = 'available'
                          AND queue = $1
                          AND run_at <= now()
                          AND NOT EXISTS (
                              SELECT 1 FROM awa.queue_meta
                              WHERE queue = $1 AND paused = TRUE
                          )
                        ORDER BY priority ASC, run_at ASC, id ASC
                        LIMIT $2
                        FOR UPDATE SKIP LOCKED
                    )
                    UPDATE awa.jobs_hot
                    SET state = 'running',
                        attempt = attempt + 1,
                        run_lease = run_lease + 1,
                        attempted_at = now(),
                        heartbeat_at = now(),
                        deadline_at = now() + make_interval(secs => NULLIF($3, 0))
                    FROM claimed
                    WHERE awa.jobs_hot.id = claimed.id
                      AND awa.jobs_hot.state = 'available'
                    RETURNING awa.jobs_hot.*
                    "#,
                )
                .bind(&self.queue)
                .bind(batch_size as i32)
                .bind(deadline_secs)
                .fetch_all(&self.pool)
                .await;
                drop(claim_slot);
                match claimed {
                    Ok(jobs) => jobs
                        .into_iter()
                        .map(|job| DispatchedJob {
                            job,
                            queue_storage_claim: None,
                            queue_storage_unique_states: None,
                            abandon_after,
                        })
                        .collect(),
                    Err(err) => {
                        warn!(queue = %self.queue, messaging.destination.name = %self.queue, error = %err, "Failed to claim jobs");
                        self.refund_rate_limit(batch_size);
                        return false;
                    }
                }
            }
            RuntimeStorage::QueueStorage(runtime) => {
                let Some(claim_slot) = self.acquire_claim_slot(batch_size).await else {
                    return false;
                };
                if check_ready_signal {
                    match runtime
                        .store
                        .queue_may_have_ready(&self.pool, &self.queue)
                        .await
                    {
                        Ok(false) => {
                            drop(claim_slot);
                            self.refund_rate_limit(batch_size);
                            self.clear_overflow_demand();
                            return false;
                        }
                        Ok(true) => {}
                        Err(err) => {
                            debug!(
                                queue = %self.queue,
                                messaging.destination.name = %self.queue,
                                error = %err,
                                "Ready signal read failed; claiming"
                            );
                        }
                    }
                    // Shutdown may have begun while the read waited.
                    if self.cancel.is_cancelled() {
                        drop(claim_slot);
                        self.refund_rate_limit(batch_size);
                        return false;
                    }
                }
                let (aging_interval, mut aging_escalated) = self.claim_aging_interval();
                let claim_with = |aging_interval: Duration| {
                    runtime.store.claim_runtime_batch_with_aging_for_instance(
                        &self.pool,
                        &self.queue,
                        batch_size as i64,
                        self.config.deadline_duration,
                        aging_interval,
                        self.claimer_owner_id,
                        max_claimers_per_queue().max(self.config.claimers as i16),
                        CLAIMER_LEASE_TTL,
                        CLAIMER_IDLE_THRESHOLD,
                    )
                };
                let mut claimed = claim_with(aging_interval).await;
                if aging_escalated && claimed.as_ref().is_err_and(is_numeric_overflow) {
                    // A row of the claimed batch is older than the escalated
                    // interval allows (the claim computes its priority as a
                    // smallint), and the failed claim moved no cursor. Claim
                    // with the configured interval instead, and leave the
                    // queue unescalated until the pin is read again.
                    self.metrics
                        .record_dispatch_ring_pin_escalation_overflow(&self.queue);
                    if let Some(watch) = &self.ring_pin_watch {
                        watch.suppress(&self.queue, aging_interval);
                        if watch.overflow_warn_due(&self.queue, Instant::now()) {
                            warn!(
                                queue = %self.queue,
                                escalated_interval_secs = aging_interval.as_secs_f64(),
                                "A claim with the escalated aging interval overflowed on an old row; claiming with the configured interval until the queue ring pin is read again, and escalating to a longer interval after"
                            );
                        }
                    }
                    aging_escalated = false;
                    claimed = claim_with(self.config.priority_aging_interval).await;
                }
                // Before migration v081, a job that has waited longer than
                // 32,767 intervals, 22 days at the default, overflows the same
                // way without escalation. Age the lane in longer steps, and at
                // last not at all, so that it can be claimed.
                for longer in [100, 100_000, 0] {
                    if !claimed.as_ref().is_err_and(is_numeric_overflow) {
                        break;
                    }
                    debug!(
                        queue = %self.queue,
                        "The queue holds a job too old for the priority aging interval; claiming with a longer one"
                    );
                    claimed = claim_with(
                        self.config
                            .priority_aging_interval
                            .saturating_mul(longer)
                            .min(awa_model::reschedule::MAX_DELAY),
                    )
                    .await;
                }
                drop(claim_slot);
                match claimed {
                    Ok(jobs) => {
                        if aging_escalated && !jobs.is_empty() {
                            self.metrics
                                .record_dispatch_ring_pin_escalated_claim(&self.queue);
                        }
                        jobs.into_iter()
                            .map(|claimed| DispatchedJob {
                                job: claimed.job,
                                queue_storage_claim: Some(claimed.claim),
                                queue_storage_unique_states: claimed.unique_states,
                                abandon_after,
                            })
                            .collect()
                    }
                    Err(err) => {
                        warn!(
                            queue = %self.queue,
                            messaging.destination.name = %self.queue,
                            error = %err,
                            "Failed to claim queue storage jobs"
                        );
                        self.refund_rate_limit(batch_size);
                        return false;
                    }
                }
            }
        };
        let claim_time = claim_start.elapsed();
        self.metrics
            .record_claim_batch(&self.queue, jobs.len() as u64, claim_time);
        if jobs.len() == batch_size && !rate_limited {
            self.last_full_claim = Some(claim_time);
        }
        tracing::Span::current().record("messaging.batch.message_count", jobs.len() as u64);
        if !jobs.is_empty() {
            // Queue-storage carries an `enqueue_shard` on every claim;
            // bucket the batch so dashboards can sum
            // `awa.job.claimed` by `awa.enqueue.shard` and confirm the
            // claim ordering rotates across shards. Canonical claims
            // have no shard and report through the un-decorated form.
            let mut by_shard: std::collections::BTreeMap<i16, u64> =
                std::collections::BTreeMap::new();
            let mut canonical_count: u64 = 0;
            for dispatched in &jobs {
                match &dispatched.queue_storage_claim {
                    Some(claim) => *by_shard.entry(claim.enqueue_shard).or_default() += 1,
                    None => canonical_count += 1,
                }
            }
            for (shard, count) in by_shard {
                self.metrics
                    .record_job_claimed_by_shard(&self.queue, shard, count);
            }
            if canonical_count > 0 {
                self.metrics
                    .record_job_claimed(&self.queue, canonical_count);
            }
            // Wait duration = created_at → now() (claim moment).
            //
            // Earlier this used `attempted_at - created_at`, but the
            // queue_storage claim path only populates `attempted_at`
            // when deadline_duration > 0. Receipt-plane jobs (zero
            // deadline, the 0.6 default) get NULL attempted_at on the
            // ClaimedRuntimeJob, so the previous version silently
            // skipped the metric — it never appeared on the
            // dashboard. Falling back to `Utc::now()` measures the
            // same operator-visible quantity ("time from enqueue to
            // claim") regardless of whether the receipt-plane
            // optimisation skipped the attempted_at write.
            let now = chrono::Utc::now();
            for job in &jobs {
                let claim_at = job.job.attempted_at.unwrap_or(now);
                let wait_secs = (claim_at - job.job.created_at).num_milliseconds() as f64 / 1000.0;
                if wait_secs >= 0.0 {
                    self.metrics.record_wait_duration(&self.queue, wait_secs);
                }
            }
        }
        if jobs.len() < batch_size {
            self.refund_rate_limit(batch_size - jobs.len());
        }

        // Phase 4: Release excess permits if DB had fewer jobs
        let unused_permits = permits.len().saturating_sub(jobs.len());
        while permits.len() > jobs.len() {
            permits.pop();
        }
        if unused_permits > 0 {
            self.metrics
                .record_dispatch_unused_permits(&self.queue, unused_permits as u64);
        }

        // Phase 5: Clear overflow demand if no jobs found
        if jobs.is_empty() {
            if let Some((reason, _)) = wake_context {
                self.metrics
                    .record_dispatch_empty_claim(&self.queue, reason.as_str());
            }
            self.clear_overflow_demand();
            return false;
        }

        debug!(queue = %self.queue, messaging.destination.name = %self.queue, count = jobs.len(), "Claimed jobs");

        // Phase 6: Dispatch (each job takes one pre-acquired permit)
        let mut set = self.job_set.lock().await;
        // Reap completed task handles. JoinSet retains JoinHandles (and the
        // task Cell they keep alive) until join_next() consumes them; under
        // steady-state load that pins the entire execute_task closure
        // captures and leaks ~3 GB/h/replica. Drain here so the set only
        // holds in-flight tasks.
        while set.try_join_next().is_some() {}
        for (job, permit) in jobs.into_iter().zip(permits) {
            let cancel_flag = Arc::new(AtomicBool::new(false));
            let task = self.executor.execute_task(job, cancel_flag.clone());
            let dispatch_cancel = self.cancel.clone();
            let capacity_wake = self.capacity_wake.clone();
            let recent_job_time = self.recent_job_time.clone();
            set.spawn(async move {
                let started = Instant::now();
                run_with_dispatch_cancellation(task, cancel_flag, dispatch_cancel).await;
                recent_job_time.record(started.elapsed());
                drop(permit);
                capacity_wake.notify_one();
            });
        }

        true
    }
}

// A claim can finish while shutdown signals the current in-flight map.
// Carry cancellation into execution even before the task registers itself.
async fn run_with_dispatch_cancellation(
    task: impl std::future::Future<Output = ()>,
    cancel_flag: Arc<AtomicBool>,
    dispatch_cancel: CancellationToken,
) {
    tokio::pin!(task);
    tokio::select! {
        biased;
        _ = dispatch_cancel.cancelled() => {
            cancel_flag.store(true, Ordering::SeqCst);
            task.await;
        }
        _ = &mut task => {}
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn blocked_dispatcher() -> (Dispatcher, Arc<Semaphore>, CancellationToken) {
        blocked_dispatcher_on("postgres://postgres:test@localhost/awa_test")
    }

    fn blocked_dispatcher_on(
        database_url: &str,
    ) -> (Dispatcher, Arc<Semaphore>, CancellationToken) {
        let storage = RuntimeStorage::QueueStorage(
            crate::storage::QueueStorageRuntime::new(
                awa_model::QueueStorageConfig::default(),
                Duration::from_secs(60),
                Duration::from_secs(60),
            )
            .unwrap(),
        );
        blocked_dispatcher_with(database_url, storage)
    }

    fn blocked_dispatcher_with(
        database_url: &str,
        storage: RuntimeStorage,
    ) -> (Dispatcher, Arc<Semaphore>, CancellationToken) {
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy(database_url)
            .unwrap();
        let metrics =
            crate::metrics::AwaMetrics::new(&opentelemetry::global::meter("dispatcher-test"));
        let in_flight = Arc::new(crate::runtime::InFlightRegistry::default());
        let (_, completion) = crate::completion::CompletionBatcher::new(
            pool.clone(),
            CancellationToken::new(),
            metrics.clone(),
            storage.clone(),
            1,
        );
        let executor = Arc::new(JobExecutor::new(
            pool.clone(),
            Arc::new(HashMap::new()),
            Arc::new(HashMap::new()),
            Arc::new(HashMap::new()),
            in_flight.clone(),
            Arc::new(HashMap::new()),
            Arc::new(HashMap::new()),
            metrics.clone(),
            completion,
            storage.clone(),
            crate::executor::DlqPolicy::default(),
            tokio_util::task::TaskTracker::new(),
            CancellationToken::new(),
            1,
            4,
            None,
        ));
        let config = QueueConfig {
            max_workers: 1,
            rate_limit: Some(RateLimit {
                max_rate: 0.0,
                burst: 1,
            }),
            ..Default::default()
        };
        let rate_control = QueueRateControl::new(&config, config.max_workers);
        let capacity = Arc::new(Semaphore::new(1));
        let cancel = CancellationToken::new();
        let dispatcher = Dispatcher::with_concurrency(
            "blocked".into(),
            Uuid::new_v4(),
            config,
            pool,
            executor,
            metrics,
            in_flight,
            Arc::new(AtomicBool::new(false)),
            cancel.clone(),
            Arc::new(Mutex::new(JoinSet::new())),
            ConcurrencyMode::HardReserved {
                semaphore: capacity.clone(),
            },
            rate_control,
            Arc::new(Notify::new()),
            None,
            Arc::new(Semaphore::new(0)),
            Uuid::new_v4(),
            storage,
        );
        (dispatcher, capacity, cancel)
    }

    /// Longer than the real wait, because timers here have whole milliseconds.
    const FILL_WAIT: Duration = Duration::from_millis(20);

    /// A dispatcher with `workers` workers, of which `busy` run a job.
    async fn partly_busy_dispatcher(
        workers: u32,
        busy: usize,
    ) -> (Dispatcher, Vec<DispatchPermit>, CancellationToken) {
        let (mut dispatcher, _, cancel) = blocked_dispatcher();
        dispatcher.config.max_workers = workers;
        dispatcher.config.claim_batch_size = 512;
        dispatcher.concurrency = ConcurrencyMode::HardReserved {
            semaphore: Arc::new(Semaphore::new(workers as usize)),
        };
        let busy = dispatcher.acquire_permits(busy);
        (dispatcher, busy, cancel)
    }

    /// Ends one job of `busy` every `every`.
    fn finish_jobs(dispatcher: &Dispatcher, mut busy: Vec<DispatchPermit>, every: Duration) {
        let wake = dispatcher.capacity_wake.clone();
        tokio::spawn(async move {
            while !busy.is_empty() {
                tokio::time::sleep(every).await;
                busy.pop();
                wake.notify_one();
            }
        });
    }

    /// Fills a batch from the free workers. Returns its size and the wait.
    async fn filled_batch(dispatcher: &Dispatcher) -> (usize, Duration) {
        let started = tokio::time::Instant::now();
        let mut permits = dispatcher.acquire_permits(dispatcher.config.claim_batch_size);
        dispatcher.fill_batch(&mut permits, FILL_WAIT).await;
        (permits.len(), started.elapsed())
    }

    #[test]
    fn a_batch_waits_only_for_jobs_shorter_than_a_claim() {
        let ms = Duration::from_millis;
        assert_eq!(batch_fill_wait(ms(3), ms(1)), ms(1));
        assert_eq!(batch_fill_wait(ms(50), ms(1)), MAX_BATCH_FILL_WAIT);
        assert_eq!(batch_fill_wait(ms(3), ms(3)), Duration::ZERO);
        assert_eq!(batch_fill_wait(ms(3), ms(100)), Duration::ZERO);
    }

    #[test]
    fn recent_job_time_follows_the_jobs() {
        let recent = RecentJobTime::default();
        for _ in 0..100 {
            recent.record(Duration::from_millis(80));
        }
        assert!((70..=80).contains(&recent.get().as_millis()));
        for _ in 0..100 {
            recent.record(Duration::from_millis(1));
        }
        assert!(recent.get() < Duration::from_millis(2));
        recent.record(Duration::MAX);
        recent.record(Duration::MAX);
        assert!(recent.get() > Duration::from_secs(3600));
    }

    #[tokio::test(start_paused = true)]
    async fn a_batch_fills_with_the_workers_that_finish_in_time() {
        let (dispatcher, busy, _cancel) = partly_busy_dispatcher(8, 3).await;
        finish_jobs(&dispatcher, busy, Duration::from_millis(3));
        let (size, waited) = filled_batch(&dispatcher).await;
        assert_eq!(size, 8);
        assert!(waited < FILL_WAIT, "stops once every worker is free");

        let (dispatcher, busy, _cancel) = partly_busy_dispatcher(8, 3).await;
        finish_jobs(&dispatcher, busy, Duration::from_millis(15));
        let (size, waited) = filled_batch(&dispatcher).await;
        assert_eq!(size, 6, "claims without the workers that are still busy");
        assert!(waited >= FILL_WAIT && waited < FILL_WAIT * 2);
    }

    #[tokio::test(start_paused = true)]
    async fn a_batch_takes_the_workers_that_finished_just_before_it_looked() {
        let (dispatcher, busy, _cancel) = partly_busy_dispatcher(8, 3).await;
        let mut permits = dispatcher.acquire_permits(512);
        assert_eq!(permits.len(), 5);
        drop(busy);
        dispatcher.fill_batch(&mut permits, FILL_WAIT).await;
        assert_eq!(permits.len(), 8);
    }

    #[tokio::test(start_paused = true)]
    async fn a_batch_stops_waiting_once_it_is_full() {
        let (mut dispatcher, mut busy, _cancel) = partly_busy_dispatcher(8, 6).await;
        dispatcher.config.claim_batch_size = 3;
        let first_to_finish = busy.split_off(5);
        finish_jobs(&dispatcher, first_to_finish, Duration::from_millis(3));
        let (size, waited) = filled_batch(&dispatcher).await;
        assert_eq!((size, busy.len()), (3, 5));
        assert!(waited < FILL_WAIT, "the other jobs run on");
    }

    #[tokio::test(start_paused = true)]
    async fn a_batch_does_not_wait_when_it_cannot_grow() {
        let (dispatcher, _busy, _cancel) = partly_busy_dispatcher(8, 0).await;
        assert_eq!(filled_batch(&dispatcher).await, (8, Duration::ZERO));

        let (mut dispatcher, _busy, _cancel) = partly_busy_dispatcher(8, 3).await;
        dispatcher.config.claim_batch_size = 4;
        assert_eq!(filled_batch(&dispatcher).await, (4, Duration::ZERO));

        let (dispatcher, _busy, cancel) = partly_busy_dispatcher(8, 3).await;
        cancel.cancel();
        assert_eq!(filled_batch(&dispatcher).await, (5, Duration::ZERO));
    }

    #[tokio::test(start_paused = true)]
    async fn a_weighted_batch_fills_from_both_kinds_of_permit() {
        let (mut dispatcher, _busy, _cancel) = partly_busy_dispatcher(0, 0).await;
        dispatcher.config.min_workers = 2;
        dispatcher.concurrency = ConcurrencyMode::Weighted {
            local_semaphore: Arc::new(Semaphore::new(2)),
            overflow_pool: Arc::new(OverflowPool::new(
                4,
                HashMap::from([("blocked".to_string(), 1)]),
            )),
            queue_name: "blocked".into(),
        };
        let busy = dispatcher.acquire_permits(4);
        assert_eq!((busy.len(), dispatcher.permits_in_use()), (4, 4));
        finish_jobs(&dispatcher, busy, Duration::from_millis(3));
        let (size, waited) = filled_batch(&dispatcher).await;
        assert_eq!(size, 6);
        assert!(waited < FILL_WAIT);
        assert_eq!(dispatcher.permits_in_use(), 0);
    }

    /// Only a claim that got all it asked for suggests a backlog. After any
    /// other, a new job must not wait for a batch to fill.
    #[sqlx::test(migrations = false)]
    async fn only_a_full_claim_makes_the_next_one_wait(pool: PgPool) {
        let mut probe = probe_runtime(&pool, "batch_fill_wait", 2).await;
        assert!(probe.dispatcher.poll_once(None).await);
        let claim = probe.dispatcher.last_full_claim;
        assert!(claim.is_some());
        drain(&probe.job_set).await;

        let busy = probe.dispatcher.acquire_permits(2);
        assert!(!probe.dispatcher.poll_once(None).await);
        assert_eq!(probe.dispatcher.last_full_claim, claim, "kept while busy");
        drop(busy);

        assert!(!probe.dispatcher.poll_once(None).await);
        assert_eq!(probe.dispatcher.last_full_claim, None);
    }

    #[tokio::test]
    async fn saturated_claim_gate_cancellation_releases_capacity_and_rate_tokens() {
        let (mut dispatcher, capacity, cancel) = blocked_dispatcher();
        {
            let poll = dispatcher.poll_once(None);
            tokio::pin!(poll);
            tokio::select! {
                biased;
                _ = &mut poll => panic!("a saturated gate must block before SQL"),
                _ = tokio::task::yield_now() => {}
            }
            assert_eq!(capacity.available_permits(), 0);
            cancel.cancel();
            assert!(!tokio::time::timeout(Duration::from_secs(1), poll)
                .await
                .unwrap());
        }
        assert_eq!(capacity.available_permits(), 1);
        assert_eq!(dispatcher.rate_control.available_tokens().unwrap(), 1);
        assert!(dispatcher.job_set.lock().await.is_empty());
        // Cancellation wins even if a gate permit becomes available concurrently.
        dispatcher.claim_gate.add_permits(1);
        assert!(
            !tokio::time::timeout(Duration::from_secs(1), dispatcher.poll_once(None))
                .await
                .unwrap()
        );
        assert_eq!(dispatcher.claim_gate.available_permits(), 1);
    }

    #[tokio::test]
    async fn ready_signal_read_waits_for_the_claim_gate() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let (mut dispatcher, _capacity, cancel) = blocked_dispatcher_on(&format!(
            "postgres://postgres:test@127.0.0.1:{port}/awa_test"
        ));
        dispatcher.check_ready_signal = true;
        {
            let poll = dispatcher.poll_once(None);
            tokio::pin!(poll);
            tokio::select! {
                biased;
                _ = &mut poll => panic!("a saturated gate must block the ready signal read"),
                accepted = listener.accept() => {
                    panic!("ready signal read opened a connection past a saturated gate: {accepted:?}")
                }
                _ = tokio::time::sleep(Duration::from_millis(300)) => {}
            }
            cancel.cancel();
            assert!(!tokio::time::timeout(Duration::from_secs(1), poll)
                .await
                .unwrap());
        }
        assert_eq!(dispatcher.claim_gate.available_permits(), 0);
    }

    /// Cancelling the dispatcher while its ready-signal read waits must not
    /// let a claim start once the read returns.
    #[tokio::test]
    async fn cancellation_during_the_ready_signal_read_starts_no_claim() {
        let url = std::env::var("DATABASE_URL")
            .unwrap_or_else(|_| "postgres://postgres:test@localhost:15432/awa_test".to_string());
        let pool = sqlx::postgres::PgPoolOptions::new()
            .max_connections(4)
            .connect(&url)
            .await
            .unwrap();
        awa_model::migrations::run(&pool).await.unwrap();
        let config = awa_model::QueueStorageConfig {
            schema: "awa_dispatch_cancel_signal".into(),
            ..Default::default()
        };
        let store = awa_model::QueueStorage::new(config.clone()).unwrap();
        store.install(&pool).await.unwrap();
        store.reset(&pool).await.unwrap();
        store
            .enqueue_params_batch(
                &pool,
                &[awa_model::job::InsertParams {
                    kind: "signal_job".into(),
                    args: serde_json::json!({}),
                    opts: awa_model::InsertOpts {
                        queue: "blocked".into(),
                        ..Default::default()
                    },
                }],
            )
            .await
            .unwrap();
        let storage = RuntimeStorage::QueueStorage(
            crate::storage::QueueStorageRuntime::new(
                config,
                Duration::from_secs(60),
                Duration::from_secs(60),
            )
            .unwrap(),
        );
        let (mut dispatcher, capacity, cancel) = blocked_dispatcher_with(&url, storage);
        dispatcher.check_ready_signal = true;
        dispatcher.claim_gate.add_permits(1);

        let mut lock = pool.begin().await.unwrap();
        sqlx::query(
            "LOCK TABLE awa_dispatch_cancel_signal.queue_enqueue_heads IN ACCESS EXCLUSIVE MODE",
        )
        .execute(&mut *lock)
        .await
        .unwrap();
        {
            let poll = dispatcher.poll_once(None);
            tokio::pin!(poll);
            tokio::select! {
                biased;
                _ = &mut poll => panic!("the ready signal read must wait for the lock"),
                _ = tokio::time::sleep(Duration::from_millis(300)) => {}
            }
            cancel.cancel();
            lock.commit().await.unwrap();
            assert!(!tokio::time::timeout(Duration::from_secs(10), poll)
                .await
                .unwrap());
        }
        assert_eq!(capacity.available_permits(), 1);
        assert_eq!(dispatcher.rate_control.available_tokens().unwrap(), 1);
        let claimed = store
            .claim_runtime_batch(&pool, "blocked", 10, Duration::from_secs(60))
            .await
            .unwrap();
        assert_eq!(claimed.len(), 1, "a claim started after cancellation");
    }

    #[tokio::test]
    async fn canonical_claim_waits_for_the_claim_gate() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let (mut dispatcher, capacity, cancel) = blocked_dispatcher_with(
            &format!("postgres://postgres:test@127.0.0.1:{port}/awa_test"),
            RuntimeStorage::Canonical,
        );
        {
            let poll = dispatcher.poll_once(None);
            tokio::pin!(poll);
            tokio::select! {
                biased;
                _ = &mut poll => panic!("a saturated gate must block the canonical claim"),
                accepted = listener.accept() => {
                    panic!("canonical claim opened a connection past a saturated gate: {accepted:?}")
                }
                _ = tokio::time::sleep(Duration::from_millis(300)) => {}
            }
            cancel.cancel();
            assert!(!tokio::time::timeout(Duration::from_secs(1), poll)
                .await
                .unwrap());
        }
        assert_eq!(capacity.available_permits(), 1);
        assert_eq!(dispatcher.rate_control.available_tokens().unwrap(), 1);
        assert_eq!(dispatcher.claim_gate.available_permits(), 0);
    }

    #[tokio::test]
    async fn claim_finishing_during_shutdown_starts_with_cancelled_context() {
        let flag = Arc::new(AtomicBool::new(false));
        let observed = flag.clone();
        let shutdown = CancellationToken::new();
        shutdown.cancel();
        run_with_dispatch_cancellation(
            async move {
                assert!(
                    observed.load(Ordering::SeqCst),
                    "late registration must see shutdown"
                );
            },
            flag,
            shutdown,
        )
        .await;
    }

    #[tokio::test]
    async fn shutdown_signals_task_that_has_not_registered_in_flight() {
        let flag = Arc::new(AtomicBool::new(false));
        let observed = flag.clone();
        let shutdown = CancellationToken::new();
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (finish_tx, finish_rx) = tokio::sync::oneshot::channel();
        let task = tokio::spawn(run_with_dispatch_cancellation(
            async move {
                entered_tx.send(()).unwrap();
                finish_rx.await.unwrap();
                assert!(observed.load(Ordering::SeqCst));
            },
            flag.clone(),
            shutdown.clone(),
        ));
        entered_rx.await.unwrap();
        shutdown.cancel();
        tokio::time::timeout(Duration::from_secs(1), async {
            while !flag.load(Ordering::SeqCst) {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        finish_tx.send(()).unwrap();
        task.await.unwrap();
    }

    fn limit(max_rate: f64, burst: u32) -> RateLimit {
        RateLimit { max_rate, burst }
    }

    #[test]
    fn a_fleet_share_takes_the_lower_rate_and_floors_its_burst_at_one() {
        // A quarter of 40/s with burst 40: 10/s, burst 10.
        let share = effective_rate_limit(None, Some(&limit(40.0, 0)), 0.25).unwrap();
        assert_eq!((share.max_rate, share.burst), (10.0, 10));
        // A runtime limit below the share wins, with its own burst.
        let both = effective_rate_limit(Some(&limit(4.0, 2)), Some(&limit(40.0, 0)), 0.25).unwrap();
        assert_eq!((both.max_rate, both.burst), (4.0, 2));
        // A tiny share still holds one whole token.
        let tiny = effective_rate_limit(None, Some(&limit(1.0, 1)), 0.01).unwrap();
        assert_eq!((tiny.max_rate, tiny.burst), (0.01, 1));
        assert!(effective_rate_limit(None, None, 0.5).is_none());
        let runtime_only = effective_rate_limit(Some(&limit(3.0, 0)), None, 0.5).unwrap();
        assert_eq!((runtime_only.max_rate, runtime_only.burst), (3.0, 3));
    }

    #[test]
    fn a_rate_override_enables_retunes_and_takes_its_own_burst() {
        // No builder limit: an override enables one, burst derived.
        let enabled = override_rate_limit(None, Some(5.0), None).unwrap();
        assert_eq!((enabled.max_rate, enabled.resolved_burst()), (5.0, 5));
        // An overridden rate derives its burst unless the burst is overridden.
        let base = limit(10.0, 30);
        let retuned = override_rate_limit(Some(&base), Some(2.0), None).unwrap();
        assert_eq!(retuned.resolved_burst(), 2);
        let with_burst = override_rate_limit(Some(&base), Some(2.0), Some(8)).unwrap();
        assert_eq!(with_burst.resolved_burst(), 8);
        // A burst override alone keeps the builder rate.
        let burst_only = override_rate_limit(Some(&base), None, Some(4)).unwrap();
        assert_eq!((burst_only.max_rate, burst_only.burst), (10.0, 4));
        assert!(override_rate_limit(None, None, Some(4)).is_none());
    }

    #[test]
    fn rate_control_enables_retunes_without_a_fresh_burst_and_removes() {
        let control = QueueRateControl::new(&QueueConfig::default(), 50);
        assert_eq!(control.available_tokens(), None, "built unlimited");
        assert_eq!(control.take(7), 7);

        control.apply(Some(limit(0.001, 3)), 50, None, 1);
        assert_eq!(
            control.take(10),
            3,
            "an enabled limit starts with its burst"
        );
        assert_eq!(control.take(1), 0);

        control.apply(Some(limit(0.001, 20)), 50, Some(0.5), 2);
        assert_eq!(control.take(10), 0, "a retune grants no fresh burst");
        let applied = control.snapshot();
        assert_eq!(applied.applied_overrides_revision, 2);
        assert_eq!(applied.fleet_share, Some(0.5));
        assert_eq!(applied.effective_rate_limit.unwrap().burst, 20);

        control.apply(None, 50, None, 3);
        assert_eq!(control.take(9), 9, "a cleared limit is unlimited again");
        assert!(control.snapshot().effective_rate_limit.is_none());
    }

    #[test]
    fn idle_poll_sleep_doubles_up_to_the_idle_cap() {
        let poll = Duration::from_millis(200);
        let cap = Duration::from_secs(2);
        assert_eq!(idle_poll_sleep(poll, cap, 0), poll);
        assert_eq!(idle_poll_sleep(poll, cap, 1), Duration::from_millis(400));
        assert_eq!(idle_poll_sleep(poll, cap, 3), Duration::from_millis(1600));
        assert_eq!(idle_poll_sleep(poll, cap, 4), cap);
        assert_eq!(idle_poll_sleep(poll, cap, 40), cap);
        assert_eq!(idle_poll_sleep(poll, Duration::from_millis(50), 5), poll);
    }

    const PROBE_KIND: &str = "dispatch_probe";

    #[derive(Default)]
    struct Recorder {
        performed: std::sync::atomic::AtomicU32,
        started_uncancelled: std::sync::atomic::AtomicU32,
    }

    struct RecordingWorker(Arc<Recorder>);

    #[async_trait::async_trait]
    impl crate::executor::Worker for RecordingWorker {
        fn kind(&self) -> &'static str {
            PROBE_KIND
        }

        async fn perform(
            &self,
            ctx: &crate::context::JobContext,
        ) -> Result<crate::executor::JobResult, crate::executor::JobError> {
            self.0.performed.fetch_add(1, Ordering::SeqCst);
            if ctx.is_cancelled() {
                return Ok(crate::executor::JobResult::Cancel("cancelled".into()));
            }
            self.0.started_uncancelled.fetch_add(1, Ordering::SeqCst);
            Ok(crate::executor::JobResult::Completed)
        }
    }

    struct ProbeRuntime {
        dispatcher: Dispatcher,
        in_flight: InFlightMap,
        job_set: Arc<Mutex<JoinSet<()>>>,
        recorder: Arc<Recorder>,
        store: Arc<awa_model::QueueStorage>,
        job_ids: Vec<i64>,
        _completions: Vec<tokio::task::JoinHandle<()>>,
    }

    /// A dispatcher on a migrated queue-storage schema with `jobs` jobs
    /// waiting on `queue`. Its claimer already owns a lease whose last claim
    /// is old, so the first claim refreshes the lease after it commits: a
    /// lock on that lease row holds the dispatcher between claim commit and
    /// dispatch.
    async fn probe_runtime(pool: &PgPool, queue: &str, jobs: usize) -> ProbeRuntime {
        awa_model::migrations::run(pool).await.unwrap();
        let config = awa_model::QueueStorageConfig {
            queue_stripe_count: 1,
            ..Default::default()
        };
        let runtime = crate::storage::QueueStorageRuntime::new(
            config,
            Duration::from_secs(60),
            Duration::from_secs(60),
        )
        .unwrap();
        let store = runtime.store.clone();
        store.prepare_queue(pool, queue, 1).await.unwrap();
        // Route admin operations to this schema, as a finalized storage
        // transition would.
        sqlx::query(
            "INSERT INTO awa.runtime_storage_backends (backend, schema_name)
             VALUES ('queue_storage', $1)
             ON CONFLICT (backend) DO UPDATE SET schema_name = EXCLUDED.schema_name",
        )
        .bind(store.schema())
        .execute(pool)
        .await
        .unwrap();
        let params: Vec<_> = (0..jobs)
            .map(|n| awa_model::job::InsertParams {
                kind: PROBE_KIND.into(),
                args: serde_json::json!({ "n": n }),
                opts: awa_model::InsertOpts {
                    queue: queue.into(),
                    ..Default::default()
                },
            })
            .collect();
        store.enqueue_params_batch(pool, &params).await.unwrap();
        let schema = store.schema().to_string();
        let job_ids: Vec<i64> = sqlx::query_scalar(awa_model::audited_sql(format!(
            "SELECT job_id FROM {schema}.ready_entries WHERE queue = $1 ORDER BY job_id"
        )))
        .bind(queue)
        .fetch_all(pool)
        .await
        .unwrap();
        assert_eq!(job_ids.len(), jobs);

        let claimer_owner_id = Uuid::new_v4();
        sqlx::query(awa_model::audited_sql(format!(
            "INSERT INTO {schema}.queue_claimer_leases
               (queue, claimer_slot, owner_instance_id, lease_epoch, leased_at, last_claimed_at, expires_at)
             VALUES ($1, 0, $2, 0, now() - interval '1 hour', now() - interval '1 hour', now() + interval '1 hour')"
        )))
        .bind(queue)
        .bind(claimer_owner_id)
        .execute(pool)
        .await
        .unwrap();

        let storage = RuntimeStorage::QueueStorage(runtime);
        let metrics =
            crate::metrics::AwaMetrics::new(&opentelemetry::global::meter("dispatcher-test"));
        let in_flight = Arc::new(crate::runtime::InFlightRegistry::default());
        let (completion, completion_handle) = crate::completion::CompletionBatcher::new(
            pool.clone(),
            CancellationToken::new(),
            metrics.clone(),
            storage.clone(),
            jobs as u32,
        );
        let completions = completion.spawn();
        let recorder = Arc::new(Recorder::default());
        let executor = Arc::new(JobExecutor::new(
            pool.clone(),
            Arc::new(HashMap::from([(
                PROBE_KIND.to_string(),
                Box::new(RecordingWorker(recorder.clone())) as crate::executor::BoxedWorker,
            )])),
            Arc::new(HashMap::new()),
            Arc::new(HashMap::new()),
            in_flight.clone(),
            Arc::new(HashMap::new()),
            Arc::new(HashMap::new()),
            metrics.clone(),
            completion_handle,
            storage.clone(),
            crate::executor::DlqPolicy::default(),
            tokio_util::task::TaskTracker::new(),
            CancellationToken::new(),
            jobs as u32,
            4,
            None,
        ));
        let config = QueueConfig {
            max_workers: jobs as u32,
            deadline_duration: Duration::ZERO,
            ..Default::default()
        };
        let job_set = Arc::new(Mutex::new(JoinSet::new()));
        let rate_control = QueueRateControl::new(&config, config.max_workers);
        let dispatcher = Dispatcher::with_concurrency(
            queue.into(),
            Uuid::new_v4(),
            config,
            pool.clone(),
            executor,
            metrics,
            in_flight.clone(),
            Arc::new(AtomicBool::new(true)),
            CancellationToken::new(),
            job_set.clone(),
            ConcurrencyMode::HardReserved {
                semaphore: Arc::new(Semaphore::new(jobs)),
            },
            rate_control,
            Arc::new(Notify::new()),
            None,
            Arc::new(Semaphore::new(1)),
            claimer_owner_id,
            storage,
        );
        ProbeRuntime {
            dispatcher,
            in_flight,
            job_set,
            recorder,
            store,
            job_ids,
            _completions: completions,
        }
    }

    /// Locks the claimer lease row of `queue` in an open transaction.
    async fn hold_claimer_lease(
        pool: &PgPool,
        store: &awa_model::QueueStorage,
        queue: &str,
    ) -> sqlx::Transaction<'static, sqlx::Postgres> {
        let mut tx = pool.begin().await.unwrap();
        sqlx::query(awa_model::audited_sql(format!(
            "SELECT 1 FROM {}.queue_claimer_leases WHERE queue = $1 FOR UPDATE",
            store.schema()
        )))
        .bind(queue)
        .fetch_one(tx.as_mut())
        .await
        .unwrap();
        tx
    }

    /// The backend blocked on the held claimer lease row: the claim it
    /// follows has committed.
    async fn claimer_refresh_waiter(pool: &PgPool) -> i32 {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                let waiter: Option<i32> = sqlx::query_scalar(
                    "SELECT pid FROM pg_stat_activity
                     WHERE datname = current_database()
                       AND pid <> pg_backend_pid()
                       AND wait_event_type = 'Lock'
                       AND query LIKE '%UPDATE%queue_claimer_leases%'
                     LIMIT 1",
                )
                .fetch_optional(pool)
                .await
                .unwrap();
                if let Some(pid) = waiter {
                    return pid;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("the claim must commit and reach the claimer lease refresh")
    }

    async fn drain(job_set: &Mutex<JoinSet<()>>) {
        let mut set = job_set.lock().await;
        while let Some(joined) = set.join_next().await {
            joined.unwrap();
        }
    }

    async fn wait_for_state(pool: &PgPool, job_id: i64, state: awa_model::JobState) {
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let job = awa_model::admin::get_job(pool, job_id).await.unwrap();
            if job.state == state {
                return;
            }
            assert!(
                Instant::now() < deadline,
                "job {job_id} is {:?}, expected {state:?}",
                job.state
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    /// The claimer lease refresh runs after the claim has committed. When it
    /// fails, the claimed jobs are already the runtime's: they must still be
    /// dispatched, not left open until rescue.
    #[sqlx::test(migrations = false)]
    async fn claimed_jobs_are_dispatched_when_the_claimer_refresh_fails(pool: PgPool) {
        let queue = "claimer_refresh_fault";
        let mut probe = probe_runtime(&pool, queue, 2).await;
        let lease = hold_claimer_lease(&pool, &probe.store, queue).await;
        let poll = tokio::spawn(async move {
            let dispatched = probe.dispatcher.poll_once(None).await;
            (probe.dispatcher, dispatched)
        });
        let waiter = claimer_refresh_waiter(&pool).await;
        let cancelled: bool = sqlx::query_scalar("SELECT pg_cancel_backend($1)")
            .bind(waiter)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert!(cancelled);
        let (_dispatcher, dispatched) = poll.await.unwrap();
        lease.rollback().await.unwrap();
        assert!(
            dispatched,
            "a failed claimer refresh must not drop the committed claim"
        );
        drain(&probe.job_set).await;
        assert_eq!(probe.recorder.performed.load(Ordering::SeqCst), 2);
        for job_id in &probe.job_ids {
            wait_for_state(&pool, *job_id, awa_model::JobState::Completed).await;
        }
    }

    /// An operator cancel that commits after the claim but before the
    /// attempt registers in flight must still reach it: the handler does not
    /// run.
    #[sqlx::test(migrations = false)]
    async fn operator_cancel_between_claim_and_dispatch_reaches_the_attempt(pool: PgPool) {
        let queue = "cancel_before_dispatch";
        let mut probe = probe_runtime(&pool, queue, 1).await;
        let job_id = probe.job_ids[0];
        let mut notifications = sqlx::postgres::PgListener::connect_with(&pool)
            .await
            .unwrap();
        notifications.listen("awa:cancel").await.unwrap();
        let listener = crate::cancel_listener::CancelListener::new(
            pool.clone(),
            probe.in_flight.clone(),
            CancellationToken::new(),
        );

        let lease = hold_claimer_lease(&pool, &probe.store, queue).await;
        let poll = tokio::spawn(async move {
            let dispatched = probe.dispatcher.poll_once(None).await;
            (probe.dispatcher, dispatched)
        });
        claimer_refresh_waiter(&pool).await;

        let cancelled = awa_model::admin::cancel(&pool, job_id)
            .await
            .unwrap()
            .expect("the claimed job is cancellable");
        assert_eq!(cancelled.state, awa_model::JobState::Cancelled);
        let notification = tokio::time::timeout(Duration::from_secs(5), notifications.recv())
            .await
            .expect("the cancel notifies on commit")
            .unwrap();
        listener.handle_notification(notification.payload());

        lease.commit().await.unwrap();
        let (_dispatcher, dispatched) = poll.await.unwrap();
        assert!(dispatched);
        drain(&probe.job_set).await;
        assert_eq!(
            probe.recorder.started_uncancelled.load(Ordering::SeqCst),
            0,
            "the handler ran without seeing the committed cancel"
        );
        assert_eq!(
            probe.recorder.performed.load(Ordering::SeqCst),
            0,
            "the handler ran although its attempt was cancelled before it started"
        );
        assert!(probe
            .in_flight
            .get_cancel((job_id, cancelled.run_lease))
            .is_none());
        wait_for_state(&pool, job_id, awa_model::JobState::Cancelled).await;
    }
}
