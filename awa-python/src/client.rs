use crate::args::{derive_kind, get_type_class_name, serialize_args};
use crate::errors::{
    map_awa_error, map_connect_error, map_sqlx_error, state_error, validation_error,
};
use crate::job::{py_to_json, PyJob};
use crate::memory::InsertBatch;
use crate::transaction::{
    insert_raw_job, parse_ordering_key, parse_run_at, parse_unique_opts, PySyncTransaction,
    PyTransaction,
};
use crate::worker::PythonWorker;
use awa_model::admin::{JobKindDescriptor, QueueDescriptor};
use awa_model::batch_operations::{
    BatchOperationFilter, BatchOperationKind, BatchOperationSpec, BatchOperationState,
    ListBatchOperationsFilter, SubmitBatchOperation,
};
use awa_model::{
    CronMissedFirePolicy, InsertOpts, InsertParams, JobState, PeriodicJob, QueueStorage,
    QueueStorageConfig, RingRotationCadence,
};
use chrono::{DateTime, Utc};
use pyo3::prelude::*;
use pyo3::types::PyDict;
use sqlx::postgres::PgPoolOptions;
use sqlx::PgPool;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, RwLock};

use crate::sync::{MutexExt, RwLockExt};
use std::time::Duration;
use uuid::Uuid;

/// How long `close()` waits for pending queue wake-ups to be sent before
/// closing the pool.
const CLOSE_WAKEUP_FLUSH_TIMEOUT: Duration = Duration::from_secs(1);

/// Run schema migrations off the asyncio event loop.
///
/// `migrations::run` is `!Send` (it holds a pooled connection / open
/// transaction across awaits), so it cannot be awaited directly inside the
/// `future_into_py` bridge, whose future must be `Send`. We drive it with
/// `Handle::block_on` on the shared bridge runtime inside `spawn_blocking`,
/// which keeps the asyncio loop free and accepts a `!Send` future.
///
/// It must be the shared runtime, not a throwaway one: connections the pool
/// opens during the migration register their sockets with whichever runtime
/// is driving them, and they go back into the client's pool afterwards. With
/// a throwaway runtime those connections outlive their I/O driver, and the
/// next acquire that picks one up can stall until the pool's acquire timeout
/// ("pool timed out while waiting for an open connection").
///
/// Note that `asyncio.wait_for()` cancellation only detaches
/// the outer await: a `spawn_blocking` task cannot be interrupted, so the
/// migration keeps running to completion in the background. The migration
/// itself stays crash/cancel-safe through its transaction-scoped advisory lock.
///
/// This lives in a dedicated `async fn` (taking the pool *by value*) rather
/// than inline in each caller on purpose: the `!Send` migration future is
/// confined to this function's concrete, named future, so it never leaks into
/// the caller's `future_into_py` block where rustc's auto-trait solver would
/// otherwise have to reason about it. Awaiting the `!Send` `block_on` result
/// inline (via `spawn_blocking(..).await`) trips a higher-ranked
/// `Send`/`Executor is not general enough` inference error on some rustc
/// versions (observed on 1.97); routing through this helper keeps the outer
/// future unambiguously `Send` across toolchains.
/// Run the migrations and return the schema version before and after.
pub(crate) async fn run_migrations(pool: &PgPool) -> Result<(i32, i32), awa_model::AwaError> {
    let before = awa_model::migrations::current_version_readonly(pool).await?;
    awa_model::migrations::run(pool).await?;
    let after = awa_model::migrations::current_version_readonly(pool).await?;
    Ok((before, after))
}

async fn run_migrations_offthread(pool: PgPool) -> PyResult<(i32, i32)> {
    let runtime = pyo3_async_runtimes::tokio::get_runtime().handle().clone();
    tokio::task::spawn_blocking(move || runtime.block_on(run_migrations(&pool)))
        .await
        .map_err(|e| state_error(format!("migration task failed: {e}")))?
        .map_err(map_awa_error)
}

/// `seconds` as a duration. Anything too long to hold becomes the longest one,
/// and a negative or NaN value becomes zero.
pub(crate) fn saturating_secs(seconds: f64) -> Duration {
    Duration::try_from_secs_f64(seconds.max(0.0)).unwrap_or(Duration::MAX)
}

fn validate_timeout_seconds(timeout_seconds: f64) -> PyResult<Duration> {
    if !timeout_seconds.is_finite() || timeout_seconds.is_sign_negative() {
        return Err(map_awa_error(awa_model::AwaError::Validation(
            "timeout_seconds must be a finite, non-negative number".into(),
        )));
    }

    Ok(saturating_secs(timeout_seconds))
}

/// Default pool connection lifetime, equal to sqlx's own default.
const DEFAULT_POOL_MAX_LIFETIME_SECONDS: f64 = 1800.0;

fn validate_max_lifetime_seconds(max_lifetime_seconds: f64) -> PyResult<Duration> {
    if !max_lifetime_seconds.is_finite() || max_lifetime_seconds <= 0.0 {
        return Err(map_awa_error(awa_model::AwaError::Validation(
            "max_lifetime_seconds must be a finite, positive number or None".into(),
        )));
    }

    let lifetime = Duration::try_from_secs_f64(max_lifetime_seconds).map_err(|_| {
        map_awa_error(awa_model::AwaError::Validation(
            "max_lifetime_seconds is too large".into(),
        ))
    })?;
    if lifetime.is_zero() {
        return Err(map_awa_error(awa_model::AwaError::Validation(
            "max_lifetime_seconds must be at least one nanosecond".into(),
        )));
    }
    Ok(lifetime)
}

fn parse_transition_worker_role(value: Option<&str>) -> PyResult<awa_worker::TransitionWorkerRole> {
    match value.unwrap_or("auto") {
        "auto" => Ok(awa_worker::TransitionWorkerRole::Auto),
        "canonical_drain" => Ok(awa_worker::TransitionWorkerRole::CanonicalDrain),
        "queue_storage_target" => Ok(awa_worker::TransitionWorkerRole::QueueStorageTarget),
        other => Err(pyo3::exceptions::PyValueError::new_err(format!(
            "storage_transition_role must be one of 'auto', 'canonical_drain', or 'queue_storage_target' (got '{other}')"
        ))),
    }
}

fn build_queue_descriptor(
    py: Python<'_>,
    display_name: Option<String>,
    description: Option<String>,
    owner: Option<String>,
    docs_url: Option<String>,
    tags: Option<Vec<String>>,
    extra: Option<Py<PyAny>>,
) -> PyResult<QueueDescriptor> {
    let mut descriptor = QueueDescriptor::new();
    if let Some(value) = display_name {
        descriptor = descriptor.display_name(value);
    }
    if let Some(value) = description {
        descriptor = descriptor.description(value);
    }
    if let Some(value) = owner {
        descriptor = descriptor.owner(value);
    }
    if let Some(value) = docs_url {
        descriptor = descriptor.docs_url(value);
    }
    if let Some(value) = tags {
        descriptor = descriptor.tags(value);
    }
    if let Some(value) = extra {
        descriptor = descriptor.extra(py_to_json(py, value.bind(py))?);
    }
    Ok(descriptor)
}

fn build_job_kind_descriptor(
    py: Python<'_>,
    display_name: Option<String>,
    description: Option<String>,
    owner: Option<String>,
    docs_url: Option<String>,
    tags: Option<Vec<String>>,
    extra: Option<Py<PyAny>>,
) -> PyResult<JobKindDescriptor> {
    let mut descriptor = JobKindDescriptor::new();
    if let Some(value) = display_name {
        descriptor = descriptor.display_name(value);
    }
    if let Some(value) = description {
        descriptor = descriptor.description(value);
    }
    if let Some(value) = owner {
        descriptor = descriptor.owner(value);
    }
    if let Some(value) = docs_url {
        descriptor = descriptor.docs_url(value);
    }
    if let Some(value) = tags {
        descriptor = descriptor.tags(value);
    }
    if let Some(value) = extra {
        descriptor = descriptor.extra(py_to_json(py, value.bind(py))?);
    }
    Ok(descriptor)
}

/// Python result types for worker handlers.
#[pyclass(frozen, name = "RetryAfter", skip_from_py_object)]
#[derive(Debug, Clone)]
pub struct PyRetryAfter {
    #[pyo3(get)]
    pub seconds: f64,
}

#[pymethods]
impl PyRetryAfter {
    #[new]
    fn new(seconds: f64) -> Self {
        Self { seconds }
    }
}

#[pyclass(frozen, name = "Snooze", skip_from_py_object)]
#[derive(Debug, Clone)]
pub struct PySnooze {
    #[pyo3(get)]
    pub seconds: f64,
}

#[pymethods]
impl PySnooze {
    #[new]
    fn new(seconds: f64) -> Self {
        Self { seconds }
    }
}

#[pyclass(frozen, name = "Cancel", skip_from_py_object)]
#[derive(Debug, Clone)]
pub struct PyCancel {
    #[pyo3(get)]
    pub reason: String,
}

#[pymethods]
impl PyCancel {
    #[new]
    #[pyo3(signature = (reason="cancelled by handler".to_string()))]
    fn new(reason: String) -> Self {
        Self { reason }
    }
}

/// Signal that the job should be parked to wait for an external callback.
///
/// Pass the token returned by `job.register_callback()`.
#[pyclass(frozen, name = "WaitForCallback", skip_from_py_object)]
#[derive(Debug, Clone)]
pub struct PyWaitForCallback {
    #[pyo3(get)]
    pub callback_id: String,
}

#[pymethods]
impl PyWaitForCallback {
    #[new]
    fn new(py: Python<'_>, token: Py<crate::job::PyCallbackToken>) -> Self {
        let token = token.bind(py).borrow();
        Self {
            callback_id: token.id.clone(),
        }
    }
}

/// Result of `resolve_callback`.
#[pyclass(frozen, name = "ResolveResult", skip_from_py_object)]
#[derive(Debug, Clone)]
pub struct PyResolveResult {
    /// One of "completed", "failed", "ignored".
    #[pyo3(get)]
    pub outcome: String,
    /// The job row (None when ignored).
    pub job: Option<PyJob>,
    /// Transformed payload (only for completed).
    pub payload_json: Option<serde_json::Value>,
    /// Why the callback was ignored (only for ignored).
    #[pyo3(get)]
    pub reason: Option<String>,
}

#[pymethods]
impl PyResolveResult {
    #[getter]
    fn job(&self, _py: Python<'_>) -> PyResult<Option<PyJob>> {
        Ok(self.job.clone())
    }

    #[getter]
    fn payload(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        match &self.payload_json {
            Some(v) => crate::job::json_to_py(py, v),
            None => Ok(py.None()),
        }
    }

    fn is_completed(&self) -> bool {
        self.outcome == "completed"
    }

    fn is_failed(&self) -> bool {
        self.outcome == "failed"
    }

    fn is_ignored(&self) -> bool {
        self.outcome == "ignored"
    }

    fn __repr__(&self) -> String {
        format!("ResolveResult(outcome='{}')", self.outcome)
    }
}

#[pyclass(frozen, name = "RetryFailedResult", skip_from_py_object)]
#[derive(Debug, Clone)]
pub struct PyRetryFailedResult {
    /// The jobs that were actually moved back to available.
    jobs: Vec<PyJob>,
    /// Number of unique failed jobs matched by the filter before retrying.
    /// `matched - len(jobs)` jobs raced or were pruned past retention.
    #[pyo3(get)]
    pub matched: u64,
    /// Cumulative count of failed rows pruned past retention for the queue
    /// (no longer retryable). `None` on the by-kind path, which has no
    /// queue/priority rollup dimension to read.
    #[pyo3(get)]
    pub pruned_failed_count: Option<u64>,
}

#[pymethods]
impl PyRetryFailedResult {
    #[getter]
    fn jobs(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let list = pyo3::types::PyList::empty(py);
        for job in &self.jobs {
            list.append(Py::new(py, job.clone())?)?;
        }
        Ok(list.into_any().unbind())
    }

    fn __repr__(&self) -> String {
        format!(
            "RetryFailedResult(jobs={}, matched={}, pruned_failed_count={:?})",
            self.jobs.len(),
            self.matched,
            self.pruned_failed_count
        )
    }
}

impl From<awa_model::RetryFailedOutcome> for PyRetryFailedResult {
    fn from(outcome: awa_model::RetryFailedOutcome) -> Self {
        Self {
            jobs: outcome.retried.into_iter().map(PyJob::from).collect(),
            matched: outcome.matched,
            pruned_failed_count: outcome.pruned_failed_count,
        }
    }
}

#[pyclass(frozen, name = "QueueHealth", skip_from_py_object)]
#[derive(Debug, Clone)]
pub struct PyQueueHealth {
    #[pyo3(get)]
    pub in_flight: u32,
    #[pyo3(get)]
    pub available: u64,
    /// Hard-reserved mode only: maximum workers for this queue.
    #[pyo3(get)]
    pub max_workers: Option<u32>,
    /// Weighted mode only: minimum guaranteed workers.
    #[pyo3(get)]
    pub min_workers: Option<u32>,
    /// Weighted mode only: queue weight for overflow allocation.
    #[pyo3(get)]
    pub weight: Option<u32>,
    /// Weighted mode only: current overflow permits held.
    #[pyo3(get)]
    pub overflow_held: Option<u32>,
}

#[pyclass(frozen, name = "QueueStat", skip_from_py_object)]
#[derive(Debug, Clone)]
pub struct PyQueueStat {
    #[pyo3(get)]
    pub queue: String,
    #[pyo3(get)]
    pub total_queued: i64,
    #[pyo3(get)]
    pub scheduled: i64,
    #[pyo3(get)]
    pub available: i64,
    #[pyo3(get)]
    pub available_is_estimate: bool,
    #[pyo3(get)]
    pub retryable: i64,
    #[pyo3(get)]
    pub running: i64,
    #[pyo3(get)]
    pub failed: i64,
    #[pyo3(get)]
    pub waiting_external: i64,
    #[pyo3(get)]
    pub completed_last_hour: i64,
    #[pyo3(get)]
    pub lag_seconds: Option<f64>,
    #[pyo3(get)]
    pub paused: bool,
}

#[pymethods]
impl PyQueueStat {
    fn __repr__(&self) -> String {
        format!(
            "QueueStat(queue='{}', total_queued={}, available={}, running={}, failed={})",
            self.queue, self.total_queued, self.available, self.running, self.failed
        )
    }
}

#[pyclass(frozen, name = "HealthCheck", skip_from_py_object)]
#[derive(Debug, Clone)]
pub struct PyHealthCheck {
    #[pyo3(get)]
    pub healthy: bool,
    #[pyo3(get)]
    pub postgres_connected: bool,
    #[pyo3(get)]
    pub poll_loop_alive: bool,
    #[pyo3(get)]
    pub heartbeat_alive: bool,
    #[pyo3(get)]
    pub shutting_down: bool,
    #[pyo3(get)]
    pub leader: bool,
    queues: HashMap<String, PyQueueHealth>,
}

#[pymethods]
impl PyHealthCheck {
    #[getter]
    fn queues(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let dict = PyDict::new(py);
        for (queue, health) in &self.queues {
            dict.set_item(queue, Py::new(py, health.clone())?)?;
        }
        Ok(dict.into_any().unbind())
    }
}

/// Worker registration entry.
pub struct WorkerEntry {
    pub kind: String,
    pub handler: Py<PyAny>,
    pub args_type: Py<PyAny>,
    /// The output type given to `task(..., output=...)`, which `set_output`
    /// checks values against.
    pub output_type: Option<Py<PyAny>>,
    /// Published as the kind descriptor's output.
    pub output_descriptor: Option<awa_model::OutputDescriptor>,
    pub queue: String,
    pub task_locals: pyo3_async_runtimes::TaskLocals,
}

impl Clone for WorkerEntry {
    fn clone(&self) -> Self {
        Python::attach(|py| Self {
            kind: self.kind.clone(),
            handler: self.handler.clone_ref(py),
            args_type: self.args_type.clone_ref(py),
            output_type: self.output_type.as_ref().map(|tp| tp.clone_ref(py)),
            output_descriptor: self.output_descriptor.clone(),
            queue: self.queue.clone(),
            task_locals: self.task_locals.clone(),
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RuntimeLifecycle {
    Idle,
    InstallingQueueStorage,
    Running,
    ShuttingDown,
}

fn set_runtime_lifecycle(lifecycle: &Mutex<RuntimeLifecycle>, state: RuntimeLifecycle) {
    *lifecycle.lock_unpoisoned() = state;
}

fn begin_queue_storage_install(lifecycle: &Mutex<RuntimeLifecycle>) -> PyResult<()> {
    let mut guard = lifecycle.lock_unpoisoned();
    match *guard {
        RuntimeLifecycle::Idle => {
            *guard = RuntimeLifecycle::InstallingQueueStorage;
            Ok(())
        }
        RuntimeLifecycle::InstallingQueueStorage => Err(state_error(
            "queue storage installation is already in progress",
        )),
        RuntimeLifecycle::Running => Err(state_error(
            "cannot install queue storage while the worker runtime is running",
        )),
        RuntimeLifecycle::ShuttingDown => Err(state_error(
            "cannot install queue storage while the worker runtime is shutting down",
        )),
    }
}

fn begin_runtime_start(lifecycle: &Mutex<RuntimeLifecycle>) -> PyResult<()> {
    let mut guard = lifecycle.lock_unpoisoned();
    match *guard {
        RuntimeLifecycle::Idle => {
            *guard = RuntimeLifecycle::Running;
            Ok(())
        }
        RuntimeLifecycle::InstallingQueueStorage => Err(state_error(
            "cannot start the worker runtime while queue storage installation is in progress",
        )),
        RuntimeLifecycle::Running => Err(state_error("worker runtime is already running")),
        RuntimeLifecycle::ShuttingDown => Err(state_error("worker runtime is shutting down")),
    }
}

fn begin_runtime_shutdown(lifecycle: &Mutex<RuntimeLifecycle>) -> PyResult<()> {
    let mut guard = lifecycle.lock_unpoisoned();
    match *guard {
        RuntimeLifecycle::Idle | RuntimeLifecycle::Running => {
            *guard = RuntimeLifecycle::ShuttingDown;
            Ok(())
        }
        RuntimeLifecycle::InstallingQueueStorage => Err(state_error(
            "cannot shut down the worker runtime while queue storage installation is in progress",
        )),
        RuntimeLifecycle::ShuttingDown => Err(state_error("worker runtime is shutting down")),
    }
}

/// The main Python client.
#[pyclass(name = "Client")]
pub struct PyClient {
    pool: PgPool,
    workers: Arc<RwLock<HashMap<String, WorkerEntry>>>,
    periodic_jobs: Arc<Mutex<Vec<PeriodicJob>>>,
    periodic_reconciliation: Arc<Mutex<Option<awa_model::PeriodicReconciliation>>>,
    queue_descriptors: Arc<Mutex<HashMap<String, QueueDescriptor>>>,
    job_kind_descriptors: Arc<Mutex<HashMap<String, JobKindDescriptor>>>,
    lifecycle: Arc<Mutex<RuntimeLifecycle>>,
    runtime: Arc<Mutex<Option<Arc<awa_worker::Client>>>>,
    handler_registry: Py<PyAny>,
    runtime_lock: Arc<tokio::sync::Mutex<()>>,
    /// Cached `AwaMetrics` handle. `AwaMetrics::from_global()` builds the
    /// full instrument set on every call; on hot paths (per-batch
    /// `enqueue_many_copy` recording in particular) we keep one instance
    /// and reuse it.
    metrics: awa_worker::AwaMetrics,
}

/// Validated inputs for a cron schedule, shared by `periodic()` and the
/// runtime `upsert_cron_job` bindings (client and transaction).
pub(crate) struct PeriodicJobSpec {
    pub name: String,
    pub cron_expr: String,
    pub kind: String,
    pub timezone: String,
    pub queue: String,
    pub priority: i16,
    pub max_attempts: i16,
    pub tags: Vec<String>,
    pub missed_fire_policy: String,
}

/// Build a `PeriodicJob`, validating the cron expression, timezone, priority,
/// attempts and missed-fire policy.
pub(crate) fn build_periodic_job(
    py: Python<'_>,
    spec: PeriodicJobSpec,
    args: &Bound<'_, PyAny>,
    metadata: Option<&Py<PyAny>>,
) -> PyResult<PeriodicJob> {
    let args_json = serialize_args(py, args)?;
    let metadata_json = metadata
        .map(|value| py_to_json(py, value.bind(py)))
        .transpose()?
        .unwrap_or(serde_json::json!({}));
    let missed_fire_policy =
        CronMissedFirePolicy::parse(&spec.missed_fire_policy).map_err(map_awa_error)?;

    PeriodicJob::builder(&spec.name, &spec.cron_expr)
        .timezone(&spec.timezone)
        .queue(&spec.queue)
        .priority(spec.priority)
        .max_attempts(spec.max_attempts)
        .tags(spec.tags)
        .metadata(metadata_json)
        .missed_fire_policy(missed_fire_policy)
        .build_raw(spec.kind, args_json)
        .map_err(map_awa_error)
}

/// Kind for a runtime schedule: explicit, else derived from the args class
/// name exactly as `insert` does.
pub(crate) fn schedule_kind(args: &Bound<'_, PyAny>, kind: Option<String>) -> PyResult<String> {
    match kind {
        Some(kind) => Ok(kind),
        None => Ok(derive_kind(&get_type_class_name(args.get_type().as_any())?)),
    }
}

/// Bind values `$1`..`$11` of `UPSERT_CRON_JOB_SQL` for a runtime schedule,
/// validated and serialized as `Client.upsert_cron_job` does, so `awa.bridge`
/// can write the schedule on the caller's own connection.
#[pyfunction]
#[pyo3(signature = (name, cron_expr, args, *, kind=None, timezone="UTC".to_string(), queue="default".to_string(), priority=2, max_attempts=25, tags=vec![], metadata=None, missed_fire_policy="coalesce".to_string()))]
#[allow(clippy::too_many_arguments, clippy::type_complexity)]
pub fn cron_job_bind_values(
    py: Python<'_>,
    name: String,
    cron_expr: String,
    args: Py<PyAny>,
    kind: Option<String>,
    timezone: String,
    queue: String,
    priority: i16,
    max_attempts: i16,
    tags: Vec<String>,
    metadata: Option<Py<PyAny>>,
    missed_fire_policy: String,
) -> PyResult<(
    String,
    String,
    String,
    String,
    String,
    String,
    i16,
    i16,
    Vec<String>,
    String,
    String,
)> {
    let kind = schedule_kind(args.bind(py), kind)?;
    let job = build_periodic_job(
        py,
        PeriodicJobSpec {
            name,
            cron_expr,
            kind,
            timezone,
            queue,
            priority,
            max_attempts,
            tags,
            missed_fire_policy,
        },
        args.bind(py),
        metadata.as_ref(),
    )?;
    Ok((
        job.name,
        job.cron_expr.into(),
        job.timezone.into(),
        job.kind,
        job.queue,
        job.args.to_string(),
        job.priority,
        job.max_attempts,
        job.tags,
        job.metadata.to_string(),
        job.missed_fire_policy.as_str().to_string(),
    ))
}

/// Upper bound on `count` for `cron_next_fire_times`.
const MAX_CRON_NEXT_FIRE_TIMES: usize = 1000;

/// Next `count` fire times of a cron expression, strictly after `after`
/// (default now), evaluated like the maintenance leader.
#[pyfunction]
#[pyo3(signature = (cron_expr, timezone="UTC".to_string(), *, after=None, count=1))]
pub fn cron_next_fire_times(
    py: Python<'_>,
    cron_expr: String,
    timezone: String,
    after: Option<Py<PyAny>>,
    count: i64,
) -> PyResult<Vec<chrono::DateTime<chrono::Utc>>> {
    let count = usize::try_from(count)
        .ok()
        .filter(|count| (1..=MAX_CRON_NEXT_FIRE_TIMES).contains(count))
        .ok_or_else(|| {
            validation_error(format!(
                "count must be between 1 and {MAX_CRON_NEXT_FIRE_TIMES}, got {count}"
            ))
        })?;
    let after = match after {
        Some(value) => crate::transaction::parse_run_at(py, value.bind(py))?,
        None => chrono::Utc::now(),
    };
    py.detach(|| awa_model::cron::next_fire_times_after(&cron_expr, &timezone, after, count))
        .map_err(map_awa_error)
}

#[pymethods]
impl PyClient {
    #[new]
    #[pyo3(signature = (database_url, max_connections=10, *, max_lifetime_seconds=Some(DEFAULT_POOL_MAX_LIFETIME_SECONDS)))]
    fn new(
        py: Python<'_>,
        database_url: String,
        max_connections: u32,
        max_lifetime_seconds: Option<f64>,
    ) -> PyResult<Self> {
        if max_connections == 0 {
            return Err(validation_error("max_connections must be > 0"));
        }
        let max_lifetime = max_lifetime_seconds
            .map(validate_max_lifetime_seconds)
            .transpose()?;
        // Release the GIL during pool connect so other Python threads can
        // make progress. The block_on is unavoidable here (__init__ must be
        // sync) but is bounded by the 30s timeout.
        let pool = py
            .detach(|| {
                pyo3_async_runtimes::tokio::get_runtime().block_on(async {
                    tokio::time::timeout(
                        Duration::from_secs(30),
                        PgPoolOptions::new()
                            .max_connections(max_connections)
                            .acquire_timeout(Duration::from_secs(30))
                            .max_lifetime(max_lifetime)
                            .connect(&database_url),
                    )
                    .await
                    .map_err(|_| sqlx::Error::PoolTimedOut)?
                })
            })
            .map_err(map_connect_error)?;

        Ok(Self {
            pool,
            workers: Arc::new(RwLock::new(HashMap::new())),
            periodic_jobs: Arc::new(Mutex::new(Vec::new())),
            periodic_reconciliation: Arc::new(Mutex::new(None)),
            queue_descriptors: Arc::new(Mutex::new(HashMap::new())),
            job_kind_descriptors: Arc::new(Mutex::new(HashMap::new())),
            lifecycle: Arc::new(Mutex::new(RuntimeLifecycle::Idle)),
            runtime: Arc::new(Mutex::new(None)),
            handler_registry: py
                .import("awa._handler_task")?
                .getattr("HandlerRegistry")?
                .call0()?
                .unbind(),
            runtime_lock: Arc::new(tokio::sync::Mutex::new(())),
            metrics: awa_worker::AwaMetrics::from_global(),
        })
    }

    #[pyo3(signature = (args, *, kind=None, queue="default".to_string(), priority=2, max_attempts=25, tags=vec![], metadata=None, run_at=None, unique_opts=None, ordering_key=None))]
    #[allow(clippy::too_many_arguments)]
    fn insert<'py>(
        &self,
        py: Python<'py>,
        args: Py<PyAny>,
        kind: Option<String>,
        queue: String,
        priority: i16,
        max_attempts: i16,
        tags: Vec<String>,
        metadata: Option<Py<PyAny>>,
        run_at: Option<Py<PyAny>>,
        unique_opts: Option<Py<PyAny>>,
        ordering_key: Option<Py<PyAny>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let pool = self.pool.clone();

        crate::async_bridge::future_into_py(py, async move {
            let (kind_str, args_json, metadata_json, run_at, unique, ordering_key) =
                Python::attach(|py| {
                    let args_bound = args.bind(py);
                    let kind_str = match kind {
                        Some(k) => k,
                        None => {
                            let class_name = get_type_class_name(args_bound.get_type().as_any())?;
                            derive_kind(&class_name)
                        }
                    };
                    let mut metadata_json = metadata
                        .as_ref()
                        .map(|value| py_to_json(py, value.bind(py)))
                        .transpose()?
                        .unwrap_or(serde_json::json!({}));
                    let run_at = run_at
                        .as_ref()
                        .map(|value| parse_run_at(py, value.bind(py)))
                        .transpose()?;
                    let unique = unique_opts
                        .as_ref()
                        .map(|value| parse_unique_opts(value.bind(py), &mut metadata_json))
                        .transpose()?;
                    let ordering_key = ordering_key
                        .as_ref()
                        .map(|value| parse_ordering_key(py, value.bind(py)))
                        .transpose()?;
                    Ok::<_, PyErr>((
                        kind_str,
                        serialize_args(py, args_bound)?,
                        metadata_json,
                        run_at,
                        unique,
                        ordering_key,
                    ))
                })?;

            let row = insert_raw_job(
                &pool,
                &kind_str,
                &args_json,
                InsertOpts {
                    queue,
                    priority,
                    max_attempts,
                    run_at,
                    metadata: metadata_json,
                    tags,
                    unique,
                    ordering_key,
                    ..Default::default()
                },
            )
            .await
            .map_err(map_awa_error)?;

            Ok(PyJob::from(row))
        })
    }

    /// Close the connection pool, releasing all database connections.
    ///
    /// Call after `shutdown()` to release connections, or call directly
    /// if the client was used only for queries (no workers started).
    /// If workers are running, call `shutdown()` first.
    fn close<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let pool = self.pool.clone();
        crate::async_bridge::future_into_py(py, async move {
            awa_model::flush_wakeups(&pool, CLOSE_WAKEUP_FLUSH_TIMEOUT).await;
            pool.close().await;
            Ok(())
        })
    }

    fn migrate<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let pool = self.pool.clone();
        crate::async_bridge::future_into_py(py, async move { run_migrations_offthread(pool).await })
    }

    /// Materialize the queue-storage schema's tables / indexes /
    /// functions without changing the storage transition state.
    ///
    /// Mirrors `awa storage prepare-queue-storage-schema` on the CLI:
    /// the operator-facing prep step that pairs with
    /// `storage_prepare(...)` for a staged 0.5 → 0.6 transition. Use
    /// this when you want the queue-storage tables to exist before
    /// any worker starts but do *not* want to activate the backend
    /// yet (i.e. `state` should stay at `prepared` rather than jumping
    /// to `active`). For the "all in one shot" path, see
    /// [`Self::install_queue_storage`].
    fn prepare_queue_storage_schema<'py>(
        &self,
        py: Python<'py>,
        schema: String,
        queue_slot_count: u32,
        lease_slot_count: u32,
    ) -> PyResult<Bound<'py, PyAny>> {
        let pool = self.pool.clone();
        crate::async_bridge::future_into_py(py, async move {
            let store = QueueStorage::new(QueueStorageConfig {
                schema,
                queue_slot_count: queue_slot_count as usize,
                lease_slot_count: lease_slot_count as usize,
                ..Default::default()
            })
            .map_err(map_awa_error)?;
            store.prepare_schema(&pool).await.map_err(map_awa_error)?;
            Ok(())
        })
    }

    fn install_queue_storage<'py>(
        &self,
        py: Python<'py>,
        schema: String,
        queue_slot_count: u32,
        lease_slot_count: u32,
        reset: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        let pool = self.pool.clone();
        let lifecycle = self.lifecycle.clone();
        crate::async_bridge::future_into_py(py, async move {
            begin_queue_storage_install(&lifecycle)?;
            let result = async {
                let store = QueueStorage::new(QueueStorageConfig {
                    schema,
                    queue_slot_count: queue_slot_count as usize,
                    lease_slot_count: lease_slot_count as usize,
                    ..Default::default()
                })
                .map_err(map_awa_error)?;
                if reset {
                    awa_model::storage::abort(&pool)
                        .await
                        .map_err(map_awa_error)?;
                    let drop_sql = format!("DROP SCHEMA IF EXISTS {} CASCADE", store.schema());
                    sqlx::query(awa_model::audited_sql(drop_sql))
                        .execute(&pool)
                        .await
                        .map_err(map_sqlx_error)?;
                    // The queue-storage schema is `awa` by default,
                    // so the CASCADE above also dropped the
                    // control-plane migrations the queue-storage tables
                    // depend on (`awa.job_state` etc). Re-run them
                    // before `prepare_schema` so `leases.state
                    // awa.job_state` parses. When the queue-storage
                    // schema is configured to a non-`awa` name this is
                    // just a quick idempotent no-op.
                    //
                    // Re-run the control-plane migrations off-thread (they are
                    // `!Send`), the same pattern `Self::migrate` uses. Routed
                    // through the shared helper so the `!Send` migration future
                    // stays out of this `future_into_py` block — see
                    // `run_migrations_offthread`.
                    run_migrations_offthread(pool.clone()).await?;
                    store.prepare_schema(&pool).await.map_err(map_awa_error)?;
                    store.reset(&pool).await.map_err(map_awa_error)?;
                    store.activate_backend(&pool).await.map_err(map_awa_error)?;
                } else {
                    store.install(&pool).await.map_err(map_awa_error)?;
                }
                Ok(())
            }
            .await;
            set_runtime_lifecycle(&lifecycle, RuntimeLifecycle::Idle);
            result
        })
    }

    fn transaction<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let pool = self.pool.clone();
        crate::async_bridge::future_into_py(py, async move {
            // isolation: the application owns this transaction, so it keeps the
            // session's default isolation level.
            let tx = pool.begin().await.map_err(map_sqlx_error)?;
            Ok(PyTransaction::new(tx))
        })
    }

    #[pyo3(signature = (args_type, *, kind=None, queue="default".to_string(), output=None, output_descriptor=None))]
    fn worker(
        &self,
        py: Python<'_>,
        args_type: Py<PyAny>,
        kind: Option<String>,
        queue: String,
        output: Option<Py<PyAny>>,
        output_descriptor: Option<Py<PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        let output_descriptor = output_descriptor
            .map(|descriptor| {
                serde_json::from_value::<awa_model::OutputDescriptor>(py_to_json(
                    py,
                    descriptor.bind(py),
                )?)
                .map_err(|err| validation_error(format!("invalid output descriptor: {err}")))
            })
            .transpose()?;
        let workers = self.workers.clone();
        let kind_str = kind.unwrap_or_else(|| {
            Python::attach(|py| {
                let class_name = get_type_class_name(args_type.bind(py).as_any())
                    .unwrap_or_else(|_| "unknown".to_string());
                derive_kind(&class_name)
            })
        });

        let decorator = pyo3::types::PyCFunction::new_closure(
            py,
            None,
            None,
            move |args: &Bound<'_, pyo3::types::PyTuple>,
                  _kwargs: Option<&Bound<'_, PyDict>>|
                  -> PyResult<Py<PyAny>> {
                let py = args.py();
                let handler = args.get_item(0)?;
                let handler_py = handler.unbind();

                let entry = WorkerEntry {
                    kind: kind_str.clone(),
                    handler: handler_py.clone_ref(py),
                    args_type: args_type.clone_ref(py),
                    output_type: output.as_ref().map(|tp| tp.clone_ref(py)),
                    output_descriptor: output_descriptor.clone(),
                    queue: queue.clone(),
                    task_locals: crate::async_bridge::get_current_locals(py)?,
                };

                let workers = workers.clone();
                let kind = kind_str.clone();
                workers.write_unpoisoned().insert(kind, entry);

                Ok(handler_py)
            },
        )?;

        Ok(decorator.into_any().unbind())
    }

    /// Explicit complete-set declaration; empty periodic registration is intentional.
    #[pyo3(signature = (owner, revision, *, grace_seconds=60.0))]
    fn periodic_reconciliation(
        &self,
        owner: String,
        revision: String,
        grace_seconds: f64,
    ) -> PyResult<()> {
        let grace = Duration::try_from_secs_f64(grace_seconds)
            .map_err(|_| validation_error("cron grace_seconds must be finite and nonnegative"))?;
        let config = awa_model::PeriodicReconciliation::authoritative(owner, revision, grace)
            .map_err(map_awa_error)?;
        *self.periodic_reconciliation.lock_unpoisoned() = Some(config);
        Ok(())
    }

    fn cron_reconciliation_plan<'py>(
        &self,
        py: Python<'py>,
        owner: String,
    ) -> PyResult<Bound<'py, PyAny>> {
        let pool = self.pool.clone();
        crate::async_bridge::future_into_py(py, async move {
            let result = awa_model::cron_reconciliation::plan(&pool, &owner)
                .await
                .map_err(map_awa_error)?;
            serde_json::to_string(&result).map_err(|e| validation_error(e.to_string()))
        })
    }

    fn cron_reconciliation_plan_sync(&self, py: Python<'_>, owner: String) -> PyResult<String> {
        let pool = self.pool.clone();
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime().block_on(async {
                let result = awa_model::cron_reconciliation::plan(&pool, &owner)
                    .await
                    .map_err(map_awa_error)?;
                serde_json::to_string(&result).map_err(|e| validation_error(e.to_string()))
            })
        })
    }

    #[pyo3(signature = (action_json, *, actor="python".to_string(), apply=false))]
    fn cron_owner_action<'py>(
        &self,
        py: Python<'py>,
        action_json: String,
        actor: String,
        apply: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        let pool = self.pool.clone();
        let action = serde_json::from_str(&action_json)
            .map_err(|e| validation_error(format!("invalid cron action: {e}")))?;
        crate::async_bridge::future_into_py(py, async move {
            let result = awa_model::cron_reconciliation::operate(&pool, action, &actor, apply)
                .await
                .map_err(map_awa_error)?;
            serde_json::to_string(&result).map_err(|e| validation_error(e.to_string()))
        })
    }

    #[pyo3(signature = (action_json, *, actor="python".to_string(), apply=false))]
    fn cron_owner_action_sync(
        &self,
        py: Python<'_>,
        action_json: String,
        actor: String,
        apply: bool,
    ) -> PyResult<String> {
        let pool = self.pool.clone();
        let action = serde_json::from_str(&action_json)
            .map_err(|e| validation_error(format!("invalid cron action: {e}")))?;
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime().block_on(async {
                let result = awa_model::cron_reconciliation::operate(&pool, action, &actor, apply)
                    .await
                    .map_err(map_awa_error)?;
                serde_json::to_string(&result).map_err(|e| validation_error(e.to_string()))
            })
        })
    }

    /// Register a periodic (cron) job schedule.
    ///
    /// The schedule is synced to the database by the leader and evaluated
    /// every second to enqueue jobs when they're due.
    #[pyo3(signature = (name, cron_expr, args_type, args, *, timezone="UTC".to_string(), queue="default".to_string(), priority=2, max_attempts=25, tags=vec![], metadata=None, missed_fire_policy="coalesce".to_string()))]
    #[allow(clippy::too_many_arguments)]
    fn periodic(
        &self,
        py: Python<'_>,
        name: String,
        cron_expr: String,
        args_type: Py<PyAny>,
        args: Py<PyAny>,
        timezone: String,
        queue: String,
        priority: i16,
        max_attempts: i16,
        tags: Vec<String>,
        metadata: Option<Py<PyAny>>,
        missed_fire_policy: String,
    ) -> PyResult<()> {
        let kind = {
            let class_name = get_type_class_name(args_type.bind(py).as_any())?;
            derive_kind(&class_name)
        };
        let periodic_job = build_periodic_job(
            py,
            PeriodicJobSpec {
                name,
                cron_expr,
                kind,
                timezone,
                queue,
                priority,
                max_attempts,
                tags,
                missed_fire_policy,
            },
            args.bind(py),
            metadata.as_ref(),
        )?;

        self.periodic_jobs.lock_unpoisoned().push(periodic_job);

        Ok(())
    }

    // Backs AsyncClient.queue_descriptor(). User-facing docs live on the
    // Python wrapper; the bridge only stashes the descriptor for use at
    // start() time.
    #[pyo3(signature = (
        queue,
        *,
        display_name=None,
        description=None,
        owner=None,
        docs_url=None,
        tags=None,
        extra=None,
    ))]
    #[allow(clippy::too_many_arguments)]
    fn queue_descriptor(
        &self,
        py: Python<'_>,
        queue: String,
        display_name: Option<String>,
        description: Option<String>,
        owner: Option<String>,
        docs_url: Option<String>,
        tags: Option<Vec<String>>,
        extra: Option<Py<PyAny>>,
    ) -> PyResult<()> {
        // Mutation after start() is a footgun: the runtime only reads
        // queue_descriptors during startup, so the late call would
        // silently have no effect. Fail loudly instead.
        if !matches!(*self.lifecycle.lock_unpoisoned(), RuntimeLifecycle::Idle) {
            return Err(state_error(
                "queue_descriptor() must be called before start()",
            ));
        }
        let descriptor =
            build_queue_descriptor(py, display_name, description, owner, docs_url, tags, extra)?;
        self.queue_descriptors
            .lock_unpoisoned()
            .insert(queue, descriptor);
        Ok(())
    }

    // Backs AsyncClient.job_kind_descriptor(). See the Python wrapper for
    // user-facing semantics.
    #[pyo3(signature = (
        kind,
        *,
        display_name=None,
        description=None,
        owner=None,
        docs_url=None,
        tags=None,
        extra=None,
    ))]
    #[allow(clippy::too_many_arguments)]
    fn job_kind_descriptor(
        &self,
        py: Python<'_>,
        kind: String,
        display_name: Option<String>,
        description: Option<String>,
        owner: Option<String>,
        docs_url: Option<String>,
        tags: Option<Vec<String>>,
        extra: Option<Py<PyAny>>,
    ) -> PyResult<()> {
        if !matches!(*self.lifecycle.lock_unpoisoned(), RuntimeLifecycle::Idle) {
            return Err(state_error(
                "job_kind_descriptor() must be called before start()",
            ));
        }
        let descriptor =
            build_job_kind_descriptor(py, display_name, description, owner, docs_url, tags, extra)?;
        self.job_kind_descriptors
            .lock_unpoisoned()
            .insert(kind, descriptor);
        Ok(())
    }

    fn retry<'py>(&self, py: Python<'py>, job_id: i64) -> PyResult<Bound<'py, PyAny>> {
        let pool = self.pool.clone();
        crate::async_bridge::future_into_py(py, async move {
            let row = awa_model::admin::retry(&pool, job_id)
                .await
                .map_err(map_awa_error)?;
            Ok(row.map(PyJob::from))
        })
    }

    fn cancel<'py>(&self, py: Python<'py>, job_id: i64) -> PyResult<Bound<'py, PyAny>> {
        let pool = self.pool.clone();
        crate::async_bridge::future_into_py(py, async move {
            let row = awa_model::admin::cancel(&pool, job_id)
                .await
                .map_err(map_awa_error)?;
            Ok(row.map(PyJob::from))
        })
    }

    /// Cancel a job by its unique key components (kind + optional queue/args/period).
    ///
    /// Reconstructs the BLAKE3 unique key from the same inputs used at insert
    /// time, then cancels the oldest matching non-terminal job. Returns the
    /// cancelled job, or None if no matching job was found.
    #[pyo3(signature = (kind, *, queue=None, args=None, period_bucket=None))]
    fn cancel_by_unique_key<'py>(
        &self,
        py: Python<'py>,
        kind: String,
        queue: Option<String>,
        args: Option<pyo3::Bound<'py, pyo3::types::PyAny>>,
        period_bucket: Option<i64>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let args_json: Option<serde_json::Value> = args
            .map(|a| pythonize::depythonize(&a))
            .transpose()
            .map_err(|e| {
                pyo3::exceptions::PyValueError::new_err(format!("Failed to serialize args: {e}"))
            })?;
        let pool = self.pool.clone();
        crate::async_bridge::future_into_py(py, async move {
            let row = awa_model::admin::cancel_by_unique_key(
                &pool,
                &kind,
                queue.as_deref(),
                args_json.as_ref(),
                period_bucket,
            )
            .await
            .map_err(map_awa_error)?;
            Ok(row.map(PyJob::from))
        })
    }

    #[pyo3(signature = (*, kind=None, queue=None))]
    fn retry_failed<'py>(
        &self,
        py: Python<'py>,
        kind: Option<String>,
        queue: Option<String>,
    ) -> PyResult<Bound<'py, PyAny>> {
        match (&kind, &queue) {
            (Some(_), None) | (None, Some(_)) => {}
            _ => {
                return Err(pyo3::exceptions::PyValueError::new_err(
                    "Specify exactly one of kind or queue",
                ));
            }
        }
        let pool = self.pool.clone();
        crate::async_bridge::future_into_py(py, async move {
            let outcome = match (kind, queue) {
                (Some(kind), None) => awa_model::admin::retry_failed_by_kind(&pool, &kind).await,
                (None, Some(queue)) => awa_model::admin::retry_failed_by_queue(&pool, &queue).await,
                _ => unreachable!(),
            }
            .map_err(map_awa_error)?;

            Ok(PyRetryFailedResult::from(outcome))
        })
    }

    fn discard_failed<'py>(&self, py: Python<'py>, kind: String) -> PyResult<Bound<'py, PyAny>> {
        let pool = self.pool.clone();
        crate::async_bridge::future_into_py(py, async move {
            let count = awa_model::admin::discard_failed(&pool, &kind)
                .await
                .map_err(map_awa_error)?;
            Ok(count)
        })
    }

    #[pyo3(signature = (queue, paused_by=None))]
    fn pause_queue<'py>(
        &self,
        py: Python<'py>,
        queue: String,
        paused_by: Option<String>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let pool = self.pool.clone();
        crate::async_bridge::future_into_py(py, async move {
            awa_model::admin::pause_queue(&pool, &queue, paused_by.as_deref())
                .await
                .map_err(map_awa_error)?;
            Ok(())
        })
    }

    fn resume_queue<'py>(&self, py: Python<'py>, queue: String) -> PyResult<Bound<'py, PyAny>> {
        let pool = self.pool.clone();
        crate::async_bridge::future_into_py(py, async move {
            awa_model::admin::resume_queue(&pool, &queue)
                .await
                .map_err(map_awa_error)?;
            Ok(())
        })
    }

    fn drain_queue<'py>(&self, py: Python<'py>, queue: String) -> PyResult<Bound<'py, PyAny>> {
        let pool = self.pool.clone();
        crate::async_bridge::future_into_py(py, async move {
            let count = awa_model::admin::drain_queue(&pool, &queue)
                .await
                .map_err(map_awa_error)?;
            Ok(count)
        })
    }

    /// Drain ALL dirty keys and recompute cached admin counters until the
    /// backlog is empty. Call before queue_stats() in tests without a
    /// maintenance leader to ensure the cache is fully fresh.
    fn flush_admin_metadata<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let pool = self.pool.clone();
        crate::async_bridge::future_into_py(py, async move {
            awa_model::admin::flush_dirty_admin_metadata(&pool)
                .await
                .map_err(map_awa_error)?;
            Ok(())
        })
    }

    fn flush_admin_metadata_sync(&self, py: Python<'_>) -> PyResult<()> {
        let pool = self.pool.clone();
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime().block_on(async {
                awa_model::admin::flush_dirty_admin_metadata(&pool)
                    .await
                    .map_err(map_awa_error)?;
                Ok(())
            })
        })
    }

    // ── Admin introspection: dumps, cron catalog, storage status ────────
    //
    // These return JSON strings (matching the Rust CLI's admin commands) so
    // the Python CLI can print them verbatim and callers that want structured
    // data can json.loads them. Keeping the shape as JSON avoids a churn of
    // PyO3 struct mappings whenever an admin field is added.

    fn dump_job<'py>(&self, py: Python<'py>, job_id: i64) -> PyResult<Bound<'py, PyAny>> {
        let pool = self.pool.clone();
        crate::async_bridge::future_into_py(py, async move {
            let dump = awa_model::admin::dump_job(&pool, job_id)
                .await
                .map_err(map_awa_error)?;
            serde_json::to_string_pretty(&dump).map_err(|e| {
                pyo3::exceptions::PyRuntimeError::new_err(format!("dump serialization failed: {e}"))
            })
        })
    }

    fn dump_job_sync(&self, py: Python<'_>, job_id: i64) -> PyResult<String> {
        let pool = self.pool.clone();
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime().block_on(async {
                let dump = awa_model::admin::dump_job(&pool, job_id)
                    .await
                    .map_err(map_awa_error)?;
                serde_json::to_string_pretty(&dump).map_err(|e| {
                    pyo3::exceptions::PyRuntimeError::new_err(format!(
                        "dump serialization failed: {e}"
                    ))
                })
            })
        })
    }

    #[pyo3(signature = (job_id, attempt=None))]
    fn dump_run<'py>(
        &self,
        py: Python<'py>,
        job_id: i64,
        attempt: Option<i16>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let pool = self.pool.clone();
        crate::async_bridge::future_into_py(py, async move {
            let dump = awa_model::admin::dump_run(&pool, job_id, attempt)
                .await
                .map_err(map_awa_error)?;
            serde_json::to_string_pretty(&dump).map_err(|e| {
                pyo3::exceptions::PyRuntimeError::new_err(format!(
                    "run dump serialization failed: {e}"
                ))
            })
        })
    }

    #[pyo3(signature = (job_id, attempt=None))]
    fn dump_run_sync(&self, py: Python<'_>, job_id: i64, attempt: Option<i16>) -> PyResult<String> {
        let pool = self.pool.clone();
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime().block_on(async {
                let dump = awa_model::admin::dump_run(&pool, job_id, attempt)
                    .await
                    .map_err(map_awa_error)?;
                serde_json::to_string_pretty(&dump).map_err(|e| {
                    pyo3::exceptions::PyRuntimeError::new_err(format!(
                        "run dump serialization failed: {e}"
                    ))
                })
            })
        })
    }

    fn storage_status<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let pool = self.pool.clone();
        crate::async_bridge::future_into_py(py, async move {
            let report = awa_model::storage::status_report(&pool)
                .await
                .map_err(map_awa_error)?;
            serde_json::to_string_pretty(&report).map_err(|e| {
                pyo3::exceptions::PyRuntimeError::new_err(format!(
                    "storage status serialization failed: {e}"
                ))
            })
        })
    }

    fn storage_status_sync(&self, py: Python<'_>) -> PyResult<String> {
        let pool = self.pool.clone();
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime().block_on(async {
                let report = awa_model::storage::status_report(&pool)
                    .await
                    .map_err(map_awa_error)?;
                serde_json::to_string_pretty(&report).map_err(|e| {
                    pyo3::exceptions::PyRuntimeError::new_err(format!(
                        "storage status serialization failed: {e}"
                    ))
                })
            })
        })
    }

    fn list_cron_jobs<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let pool = self.pool.clone();
        crate::async_bridge::future_into_py(py, async move {
            let rows = awa_model::cron::list_cron_jobs(&pool)
                .await
                .map_err(map_awa_error)?;
            serde_json::to_string(&rows).map_err(|e| {
                pyo3::exceptions::PyRuntimeError::new_err(format!(
                    "cron list serialization failed: {e}"
                ))
            })
        })
    }

    fn list_cron_jobs_sync(&self, py: Python<'_>) -> PyResult<String> {
        let pool = self.pool.clone();
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime().block_on(async {
                let rows = awa_model::cron::list_cron_jobs(&pool)
                    .await
                    .map_err(map_awa_error)?;
                serde_json::to_string(&rows).map_err(|e| {
                    pyo3::exceptions::PyRuntimeError::new_err(format!(
                        "cron list serialization failed: {e}"
                    ))
                })
            })
        })
    }

    fn delete_cron_job<'py>(&self, py: Python<'py>, name: String) -> PyResult<Bound<'py, PyAny>> {
        let pool = self.pool.clone();
        crate::async_bridge::future_into_py(py, async move {
            awa_model::cron::delete_cron_job(&pool, &name)
                .await
                .map_err(map_awa_error)
        })
    }

    fn delete_cron_job_sync(&self, py: Python<'_>, name: String) -> PyResult<bool> {
        let pool = self.pool.clone();
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime().block_on(async {
                awa_model::cron::delete_cron_job(&pool, &name)
                    .await
                    .map_err(map_awa_error)
            })
        })
    }

    #[pyo3(signature = (name, cron_expr, args, *, kind=None, timezone="UTC".to_string(), queue="default".to_string(), priority=2, max_attempts=25, tags=vec![], metadata=None, missed_fire_policy="coalesce".to_string()))]
    #[allow(clippy::too_many_arguments)]
    fn upsert_cron_job<'py>(
        &self,
        py: Python<'py>,
        name: String,
        cron_expr: String,
        args: Py<PyAny>,
        kind: Option<String>,
        timezone: String,
        queue: String,
        priority: i16,
        max_attempts: i16,
        tags: Vec<String>,
        metadata: Option<Py<PyAny>>,
        missed_fire_policy: String,
    ) -> PyResult<Bound<'py, PyAny>> {
        let kind = schedule_kind(args.bind(py), kind)?;
        let job = build_periodic_job(
            py,
            PeriodicJobSpec {
                name,
                cron_expr,
                kind,
                timezone,
                queue,
                priority,
                max_attempts,
                tags,
                missed_fire_policy,
            },
            args.bind(py),
            metadata.as_ref(),
        )?;
        let pool = self.pool.clone();
        crate::async_bridge::future_into_py(py, async move {
            awa_model::cron::upsert_runtime_cron_job(&pool, &job)
                .await
                .map_err(map_awa_error)
        })
    }

    #[pyo3(signature = (name, cron_expr, args, *, kind=None, timezone="UTC".to_string(), queue="default".to_string(), priority=2, max_attempts=25, tags=vec![], metadata=None, missed_fire_policy="coalesce".to_string()))]
    #[allow(clippy::too_many_arguments)]
    fn upsert_cron_job_sync(
        &self,
        py: Python<'_>,
        name: String,
        cron_expr: String,
        args: Py<PyAny>,
        kind: Option<String>,
        timezone: String,
        queue: String,
        priority: i16,
        max_attempts: i16,
        tags: Vec<String>,
        metadata: Option<Py<PyAny>>,
        missed_fire_policy: String,
    ) -> PyResult<()> {
        let kind = schedule_kind(args.bind(py), kind)?;
        let job = build_periodic_job(
            py,
            PeriodicJobSpec {
                name,
                cron_expr,
                kind,
                timezone,
                queue,
                priority,
                max_attempts,
                tags,
                missed_fire_policy,
            },
            args.bind(py),
            metadata.as_ref(),
        )?;
        let pool = self.pool.clone();
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime().block_on(async {
                awa_model::cron::upsert_runtime_cron_job(&pool, &job)
                    .await
                    .map_err(map_awa_error)
            })
        })
    }

    #[pyo3(signature = (name, *, paused_by=None))]
    fn pause_cron_job<'py>(
        &self,
        py: Python<'py>,
        name: String,
        paused_by: Option<String>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let pool = self.pool.clone();
        crate::async_bridge::future_into_py(py, async move {
            awa_model::cron::pause_cron_job(&pool, &name, paused_by.as_deref())
                .await
                .map_err(map_awa_error)
        })
    }

    #[pyo3(signature = (name, *, paused_by=None))]
    fn pause_cron_job_sync(
        &self,
        py: Python<'_>,
        name: String,
        paused_by: Option<String>,
    ) -> PyResult<bool> {
        let pool = self.pool.clone();
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime().block_on(async {
                awa_model::cron::pause_cron_job(&pool, &name, paused_by.as_deref())
                    .await
                    .map_err(map_awa_error)
            })
        })
    }

    fn resume_cron_job<'py>(&self, py: Python<'py>, name: String) -> PyResult<Bound<'py, PyAny>> {
        let pool = self.pool.clone();
        crate::async_bridge::future_into_py(py, async move {
            awa_model::cron::resume_cron_job(&pool, &name)
                .await
                .map_err(map_awa_error)
        })
    }

    fn resume_cron_job_sync(&self, py: Python<'_>, name: String) -> PyResult<bool> {
        let pool = self.pool.clone();
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime().block_on(async {
                awa_model::cron::resume_cron_job(&pool, &name)
                    .await
                    .map_err(map_awa_error)
            })
        })
    }

    fn trigger_cron_job<'py>(&self, py: Python<'py>, name: String) -> PyResult<Bound<'py, PyAny>> {
        let pool = self.pool.clone();
        crate::async_bridge::future_into_py(py, async move {
            let row = awa_model::cron::trigger_cron_job(&pool, &name)
                .await
                .map_err(map_awa_error)?;
            Ok(PyJob::from(row))
        })
    }

    fn trigger_cron_job_sync(&self, py: Python<'_>, name: String) -> PyResult<PyJob> {
        let pool = self.pool.clone();
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime().block_on(async {
                let row = awa_model::cron::trigger_cron_job(&pool, &name)
                    .await
                    .map_err(map_awa_error)?;
                Ok(PyJob::from(row))
            })
        })
    }

    fn queue_stats<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let pool = self.pool.clone();
        crate::async_bridge::future_into_py(py, async move {
            let stats = awa_model::admin::queue_overviews(&pool)
                .await
                .map_err(map_awa_error)?;
            Python::attach(|py| {
                let list = pyo3::types::PyList::empty(py);
                for stat in &stats {
                    list.append(Py::new(
                        py,
                        PyQueueStat {
                            queue: stat.queue.clone(),
                            total_queued: stat.total_queued,
                            scheduled: stat.scheduled,
                            available: stat.available,
                            available_is_estimate: stat.available_is_estimate,
                            retryable: stat.retryable,
                            running: stat.running,
                            failed: stat.failed,
                            waiting_external: stat.waiting_external,
                            completed_last_hour: stat.completed_last_hour,
                            lag_seconds: stat.lag_seconds,
                            paused: stat.paused,
                        },
                    )?)?;
                }
                Ok(list.unbind())
            })
        })
    }

    #[pyo3(signature = (*, state=None, kind=None, queue=None, tag=None, before_id=None, limit=100))]
    #[allow(clippy::too_many_arguments)]
    fn list_jobs<'py>(
        &self,
        py: Python<'py>,
        state: Option<String>,
        kind: Option<String>,
        queue: Option<String>,
        tag: Option<String>,
        before_id: Option<i64>,
        limit: i64,
    ) -> PyResult<Bound<'py, PyAny>> {
        let pool = self.pool.clone();
        let parsed_state = state.as_deref().map(parse_job_state).transpose()?;
        crate::async_bridge::future_into_py(py, async move {
            let mut filter = awa_model::JobFilter {
                kind,
                queue,
                ..Default::default()
            }
            .tags(tag);
            if let Some(state) = parsed_state {
                filter = filter.state(state);
            }
            let page = awa_model::JobPage { before_id, limit };
            let jobs = awa_model::admin::find_jobs(&pool, &filter, page)
                .await
                .map_err(map_awa_error)?;
            Python::attach(|py| {
                let list = pyo3::types::PyList::empty(py);
                for job in jobs {
                    list.append(Py::new(py, PyJob::from(job))?)?;
                }
                Ok(list.unbind())
            })
        })
    }

    /// Jobs matching a filter dict (ADR-049), newest first.
    #[pyo3(signature = (filter=None, *, before_id=None, limit=100))]
    fn find_jobs<'py>(
        &self,
        py: Python<'py>,
        filter: Option<Py<PyAny>>,
        before_id: Option<i64>,
        limit: i64,
    ) -> PyResult<Bound<'py, PyAny>> {
        let filter = crate::filter::parse_job_filter(py, filter.as_ref())?;
        let pool = self.pool.clone();
        crate::async_bridge::future_into_py(py, async move {
            let page = awa_model::JobPage { before_id, limit };
            let jobs = awa_model::admin::find_jobs(&pool, &filter, page)
                .await
                .map_err(map_awa_error)?;
            Python::attach(|py| {
                let list = pyo3::types::PyList::empty(py);
                for job in jobs {
                    list.append(Py::new(py, PyJob::from(job))?)?;
                }
                Ok(list.unbind())
            })
        })
    }

    /// How many jobs a filter dict selects, capped (ADR-049).
    #[pyo3(signature = (filter=None))]
    fn count_jobs<'py>(
        &self,
        py: Python<'py>,
        filter: Option<Py<PyAny>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let filter = crate::filter::parse_job_filter(py, filter.as_ref())?;
        let pool = self.pool.clone();
        crate::async_bridge::future_into_py(py, async move {
            let count = awa_model::admin::count_jobs(&pool, &filter)
                .await
                .map_err(map_awa_error)?;
            Python::attach(|py| crate::filter::count_to_py(py, count))
        })
    }

    /// Get a single job by ID.
    fn get_job<'py>(&self, py: Python<'py>, job_id: i64) -> PyResult<Bound<'py, PyAny>> {
        let pool = self.pool.clone();
        crate::async_bridge::future_into_py(py, async move {
            let job = awa_model::admin::get_job(&pool, job_id)
                .await
                .map_err(map_awa_error)?;
            Ok(PyJob::from(job))
        })
    }

    /// List DLQ entries, filtered by a filter dict and/or kind/queue/tag,
    /// newest first by `(dlq_at, id)`. Pass the last row's `dlq_at` and id as
    /// `before_dlq_at` and `before_id` for the next page.
    #[pyo3(signature = (*, kind=None, queue=None, tag=None, filter=None, before_id=None, before_dlq_at=None, limit=100))]
    #[allow(clippy::too_many_arguments)]
    fn list_dlq<'py>(
        &self,
        py: Python<'py>,
        kind: Option<String>,
        queue: Option<String>,
        tag: Option<String>,
        filter: Option<Py<PyAny>>,
        before_id: Option<i64>,
        before_dlq_at: Option<DateTime<Utc>>,
        limit: i64,
    ) -> PyResult<Bound<'py, PyAny>> {
        let filter = crate::filter::with_legacy_fields(
            crate::filter::parse_job_filter(py, filter.as_ref())?,
            kind,
            queue,
            tag,
        )?;
        let pool = self.pool.clone();
        crate::async_bridge::future_into_py(py, async move {
            let page = awa_model::DlqPage {
                before_dlq_at,
                before_id,
                limit,
            };
            let rows = awa_model::dlq::find_dlq(&pool, &filter, page)
                .await
                .map_err(map_awa_error)?;
            Python::attach(|py| {
                let list = pyo3::types::PyList::empty(py);
                for row in rows {
                    let entry = crate::dlq::dlq_row_to_entry(py, row)?;
                    list.append(Py::new(py, entry)?)?;
                }
                Ok(list.unbind())
            })
        })
    }

    /// Preview a durable batch operation without submitting it.
    #[pyo3(signature = (op_kind, spec, *, filter=None))]
    fn preview_batch_operation<'py>(
        &self,
        py: Python<'py>,
        op_kind: String,
        spec: Py<PyAny>,
        filter: Option<Py<PyAny>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let spec = parse_batch_operation_spec(py, &op_kind, &spec)?;
        let filter = parse_batch_operation_filter(py, filter.as_ref())?;
        let pool = self.pool.clone();
        crate::async_bridge::future_into_py(py, async move {
            let preview = awa_model::batch_operations::preview_batch_operation(&pool, spec, filter)
                .await
                .map_err(map_awa_error)?;
            Python::attach(|py| batch_operation_to_py(py, &preview))
        })
    }

    /// Submit a durable batch operation for maintenance-led execution.
    #[pyo3(signature = (op_kind, spec, *, filter=None, submitted_by=None, allow_all=false))]
    fn submit_batch_operation<'py>(
        &self,
        py: Python<'py>,
        op_kind: String,
        spec: Py<PyAny>,
        filter: Option<Py<PyAny>>,
        submitted_by: Option<String>,
        allow_all: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        let spec = parse_batch_operation_spec(py, &op_kind, &spec)?;
        let filter = parse_batch_operation_filter(py, filter.as_ref())?;
        let pool = self.pool.clone();
        crate::async_bridge::future_into_py(py, async move {
            submit_operation(
                &pool,
                SubmitBatchOperation {
                    spec,
                    filter,
                    submitted_by,
                    allow_all,
                },
            )
            .await
        })
    }

    /// List recent durable batch operations.
    #[pyo3(signature = (*, state=None, limit=100))]
    fn list_batch_operations<'py>(
        &self,
        py: Python<'py>,
        state: Option<String>,
        limit: i64,
    ) -> PyResult<Bound<'py, PyAny>> {
        let state = state
            .as_deref()
            .map(parse_batch_operation_state)
            .transpose()?;
        let pool = self.pool.clone();
        crate::async_bridge::future_into_py(py, async move {
            let operations = awa_model::batch_operations::list_batch_operations(
                &pool,
                &ListBatchOperationsFilter {
                    state,
                    limit: Some(limit),
                    ..Default::default()
                },
            )
            .await
            .map_err(map_awa_error)?;
            Python::attach(|py| batch_operation_to_py(py, &operations))
        })
    }

    /// Fetch one durable batch operation by UUID string.
    fn get_batch_operation<'py>(&self, py: Python<'py>, id: String) -> PyResult<Bound<'py, PyAny>> {
        let id = Uuid::parse_str(&id).map_err(|err| {
            pyo3::exceptions::PyValueError::new_err(format!("invalid batch operation id: {err}"))
        })?;
        let pool = self.pool.clone();
        crate::async_bridge::future_into_py(py, async move {
            let operation = awa_model::batch_operations::get_batch_operation(&pool, id)
                .await
                .map_err(map_awa_error)?;
            Python::attach(|py| batch_operation_to_py(py, &operation))
        })
    }

    /// Request cooperative cancellation for an active durable batch operation.
    fn cancel_batch_operation<'py>(
        &self,
        py: Python<'py>,
        id: String,
    ) -> PyResult<Bound<'py, PyAny>> {
        let id = Uuid::parse_str(&id).map_err(|err| {
            pyo3::exceptions::PyValueError::new_err(format!("invalid batch operation id: {err}"))
        })?;
        let pool = self.pool.clone();
        crate::async_bridge::future_into_py(py, async move {
            let operation =
                awa_model::batch_operations::request_batch_operation_cancellation(&pool, id)
                    .await
                    .map_err(map_awa_error)?;
            Python::attach(|py| batch_operation_to_py(py, &operation))
        })
    }

    /// Purge finalized durable batch operations older than `before`.
    #[pyo3(signature = (before, *, limit=1000))]
    fn purge_batch_operations<'py>(
        &self,
        py: Python<'py>,
        before: DateTime<Utc>,
        limit: i64,
    ) -> PyResult<Bound<'py, PyAny>> {
        let pool = self.pool.clone();
        crate::async_bridge::future_into_py(py, async move {
            awa_model::batch_operations::purge_batch_operations_before(&pool, before, limit)
                .await
                .map_err(map_awa_error)
        })
    }

    /// Fetch a single DLQ entry by id. Returns `None` if the row isn't in the DLQ.
    fn get_dlq_job<'py>(&self, py: Python<'py>, job_id: i64) -> PyResult<Bound<'py, PyAny>> {
        let pool = self.pool.clone();
        crate::async_bridge::future_into_py(py, async move {
            let row = awa_model::dlq::get_dlq_job(&pool, job_id)
                .await
                .map_err(map_awa_error)?;
            Python::attach(|py| {
                Ok(match row {
                    Some(row) => crate::dlq::dlq_row_to_entry(py, row)?
                        .into_pyobject(py)?
                        .into_any()
                        .unbind(),
                    None => py.None(),
                })
            })
        })
    }

    /// Count DLQ rows, optionally filtered by queue.
    #[pyo3(signature = (*, queue=None))]
    fn dlq_depth<'py>(
        &self,
        py: Python<'py>,
        queue: Option<String>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let pool = self.pool.clone();
        crate::async_bridge::future_into_py(py, async move {
            let count = awa_model::dlq::dlq_depth(&pool, queue.as_deref())
                .await
                .map_err(map_awa_error)?;
            Ok(count)
        })
    }

    /// DLQ row counts grouped by queue (descending).
    fn dlq_depth_by_queue<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let pool = self.pool.clone();
        crate::async_bridge::future_into_py(py, async move {
            let rows = awa_model::dlq::dlq_depth_by_queue(&pool)
                .await
                .map_err(map_awa_error)?;
            Ok(rows)
        })
    }

    /// Retry a single DLQ'd job. Returns the revived PyJob or `None` if the
    /// DLQ row no longer exists.
    #[pyo3(signature = (job_id, *, run_at=None, priority=None, queue=None))]
    fn retry_from_dlq<'py>(
        &self,
        py: Python<'py>,
        job_id: i64,
        run_at: Option<DateTime<Utc>>,
        priority: Option<i16>,
        queue: Option<String>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let pool = self.pool.clone();
        let metrics = self.metrics.clone();
        let opts = crate::dlq::build_retry_opts(run_at, priority, queue);
        crate::async_bridge::future_into_py(py, async move {
            let job = awa_model::dlq::retry_from_dlq(&pool, job_id, &opts)
                .await
                .map_err(map_awa_error)?;
            if let Some(job) = job.as_ref() {
                metrics.record_dlq_retried(Some(&job.queue), 1);
            }
            Python::attach(|py| {
                Ok(match job {
                    Some(job) => PyJob::from(job).into_pyobject(py)?.into_any().unbind(),
                    None => py.None(),
                })
            })
        })
    }

    /// Submit a `retry_from_dlq` batch operation for the DLQ rows matching a
    /// filter dict and/or kind/queue/tag, and return it. Requires a filter
    /// unless `allow_all=True`.
    #[pyo3(signature = (*, kind=None, queue=None, tag=None, filter=None, allow_all=false))]
    fn bulk_retry_from_dlq<'py>(
        &self,
        py: Python<'py>,
        kind: Option<String>,
        queue: Option<String>,
        tag: Option<String>,
        filter: Option<Py<PyAny>>,
        allow_all: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        let request = dlq_batch_operation(
            py,
            BatchOperationSpec::RetryFromDlq,
            kind,
            queue,
            tag,
            filter,
            allow_all,
        )?;
        let pool = self.pool.clone();
        crate::async_bridge::future_into_py(
            py,
            async move { submit_operation(&pool, request).await },
        )
    }

    /// Move an already-failed job (in `jobs_hot`) into the DLQ. Returns the
    /// resulting DlqEntry, or `None` if the row wasn't in `failed` state.
    fn move_failed_to_dlq<'py>(
        &self,
        py: Python<'py>,
        job_id: i64,
        reason: String,
    ) -> PyResult<Bound<'py, PyAny>> {
        let pool = self.pool.clone();
        let metrics = self.metrics.clone();
        crate::async_bridge::future_into_py(py, async move {
            let row = awa_model::dlq::move_failed_to_dlq(&pool, job_id, &reason)
                .await
                .map_err(map_awa_error)?;
            if let Some(row) = row.as_ref() {
                metrics.record_dlq_moved(&row.job.kind, &row.job.queue, &reason);
            }
            Python::attach(|py| {
                Ok(match row {
                    Some(row) => crate::dlq::dlq_row_to_entry(py, row)?
                        .into_pyobject(py)?
                        .into_any()
                        .unbind(),
                    None => py.None(),
                })
            })
        })
    }

    /// Bulk-move failed jobs into the DLQ.
    ///
    /// Requires at least one of `kind` or `queue` unless `allow_all=True`.
    #[pyo3(signature = (*, kind=None, queue=None, reason="manual".to_string(), allow_all=false))]
    fn bulk_move_failed_to_dlq<'py>(
        &self,
        py: Python<'py>,
        kind: Option<String>,
        queue: Option<String>,
        reason: String,
        allow_all: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        let pool = self.pool.clone();
        let metrics = self.metrics.clone();
        crate::async_bridge::future_into_py(py, async move {
            let kind_attr = kind.clone();
            let queue_attr = queue.clone();
            let count = awa_model::dlq::bulk_move_failed_to_dlq(
                &pool,
                kind.as_deref(),
                queue.as_deref(),
                &reason,
                allow_all,
            )
            .await
            .map_err(map_awa_error)?;
            if count > 0 {
                metrics.record_dlq_moved_bulk(
                    kind_attr.as_deref(),
                    queue_attr.as_deref(),
                    &reason,
                    count,
                );
            }
            Ok(count)
        })
    }

    /// Purge a single DLQ row. Returns `True` if the row was deleted.
    fn purge_dlq_job<'py>(&self, py: Python<'py>, job_id: i64) -> PyResult<Bound<'py, PyAny>> {
        let pool = self.pool.clone();
        let metrics = self.metrics.clone();
        crate::async_bridge::future_into_py(py, async move {
            let queue = awa_model::dlq::get_dlq_job(&pool, job_id)
                .await
                .map_err(map_awa_error)?
                .map(|row| row.job.queue);
            let deleted = awa_model::dlq::purge_dlq_job(&pool, job_id)
                .await
                .map_err(map_awa_error)?;
            if deleted {
                metrics.record_dlq_purged(queue.as_deref(), 1);
            }
            Ok(deleted)
        })
    }

    /// Submit a `purge_dlq` batch operation for the DLQ rows matching a
    /// filter dict and/or kind/queue/tag, and return it. Requires a filter
    /// unless `allow_all=True`.
    #[pyo3(signature = (*, kind=None, queue=None, tag=None, filter=None, allow_all=false))]
    fn purge_dlq<'py>(
        &self,
        py: Python<'py>,
        kind: Option<String>,
        queue: Option<String>,
        tag: Option<String>,
        filter: Option<Py<PyAny>>,
        allow_all: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        let request = dlq_batch_operation(
            py,
            BatchOperationSpec::PurgeDlq,
            kind,
            queue,
            tag,
            filter,
            allow_all,
        )?;
        let pool = self.pool.clone();
        crate::async_bridge::future_into_py(
            py,
            async move { submit_operation(&pool, request).await },
        )
    }

    /// Purge, in one transaction, the DLQ rows matching a filter dict and/or
    /// kind/queue/tag that sort before the `(before_dlq_at, before_id)`
    /// cursor, and return how many were deleted. Requires at least one of
    /// `before_id` / `before_dlq_at`, and a filter unless `allow_all=True`.
    #[pyo3(signature = (*, kind=None, queue=None, tag=None, filter=None, before_id=None, before_dlq_at=None, allow_all=false))]
    #[allow(clippy::too_many_arguments)]
    fn purge_dlq_before<'py>(
        &self,
        py: Python<'py>,
        kind: Option<String>,
        queue: Option<String>,
        tag: Option<String>,
        filter: Option<Py<PyAny>>,
        before_id: Option<i64>,
        before_dlq_at: Option<DateTime<Utc>>,
        allow_all: bool,
    ) -> PyResult<Bound<'py, PyAny>> {
        require_dlq_cursor(before_id, before_dlq_at)?;
        let filter = crate::filter::with_legacy_fields(
            crate::filter::parse_job_filter(py, filter.as_ref())?,
            kind,
            queue,
            tag,
        )?;
        let pool = self.pool.clone();
        let metrics = self.metrics.clone();
        crate::async_bridge::future_into_py(py, async move {
            let count = awa_model::dlq::purge_dlq_matching_before(
                &pool,
                &filter,
                before_dlq_at,
                before_id,
                allow_all,
            )
            .await
            .map_err(map_awa_error)?;
            if count > 0 {
                metrics.record_dlq_purged(filter.queue.as_deref(), count);
            }
            Ok(count)
        })
    }

    fn health_check<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyAny>> {
        let pool = self.pool.clone();
        let runtime = self.runtime.lock_unpoisoned().clone();
        crate::async_bridge::future_into_py(py, async move {
            if let Some(runtime) = runtime {
                let health = runtime.health_check().await;
                return Ok(map_health_check(health));
            }

            let postgres_connected = sqlx::query("SELECT 1").execute(&pool).await.is_ok();
            Ok(PyHealthCheck {
                healthy: false,
                postgres_connected,
                poll_loop_alive: false,
                heartbeat_alive: false,
                shutting_down: false,
                leader: false,
                queues: HashMap::new(),
            })
        })
    }

    #[pyo3(signature = (queues=None, *, poll_interval_ms=200, global_max_workers=None, completed_retention_hours=None, failed_retention_hours=None, dlq_enabled_by_default=false, descriptor_retention_days=None, cleanup_batch_size=None, leader_election_interval_ms=None, maintenance_leader=true, heartbeat_interval_ms=None, promote_interval_ms=None, heartbeat_rescue_interval_ms=None, heartbeat_staleness_ms=None, deadline_rescue_interval_ms=None, callback_rescue_interval_ms=None, rescue_pass_budget_ms=None, rescue_pass_max_rows=None, terminal_count_rollup_interval_ms=None, ring_authority_auto_flip=true, queue_storage_schema=None, queue_storage_queue_slot_count=16, queue_storage_lease_slot_count=8, queue_storage_claim_slot_count=8, queue_storage_queue_stripe_count=1, queue_storage_queue_rotate_interval_ms=1000, queue_storage_lease_rotate_interval_ms=1000, queue_storage_claim_rotate_interval_ms=None, queue_storage_prune_lock_timeout_ms=None, queue_storage_rotate_min_slot_age_ms=None, queue_storage_rotate_target_slot_bytes=None, queue_storage_rotate_min_slot_rows=None, queue_storage_rotate_max_slot_age_ms=None, storage_transition_role=None))]
    #[allow(clippy::too_many_arguments)]
    fn start<'py>(
        &self,
        py: Python<'py>,
        queues: Option<Py<PyAny>>,
        poll_interval_ms: u64,
        global_max_workers: Option<u32>,
        completed_retention_hours: Option<f64>,
        failed_retention_hours: Option<f64>,
        dlq_enabled_by_default: bool,
        descriptor_retention_days: Option<f64>,
        cleanup_batch_size: Option<i64>,
        leader_election_interval_ms: Option<u64>,
        maintenance_leader: bool,
        heartbeat_interval_ms: Option<u64>,
        promote_interval_ms: Option<u64>,
        heartbeat_rescue_interval_ms: Option<u64>,
        heartbeat_staleness_ms: Option<u64>,
        deadline_rescue_interval_ms: Option<u64>,
        callback_rescue_interval_ms: Option<u64>,
        rescue_pass_budget_ms: Option<u64>,
        rescue_pass_max_rows: Option<usize>,
        terminal_count_rollup_interval_ms: Option<u64>,
        ring_authority_auto_flip: bool,
        queue_storage_schema: Option<String>,
        queue_storage_queue_slot_count: u32,
        queue_storage_lease_slot_count: u32,
        queue_storage_claim_slot_count: u32,
        queue_storage_queue_stripe_count: u32,
        queue_storage_queue_rotate_interval_ms: u64,
        queue_storage_lease_rotate_interval_ms: u64,
        queue_storage_claim_rotate_interval_ms: Option<u64>,
        queue_storage_prune_lock_timeout_ms: Option<u64>,
        queue_storage_rotate_min_slot_age_ms: Option<u64>,
        queue_storage_rotate_target_slot_bytes: Option<u64>,
        queue_storage_rotate_min_slot_rows: Option<u64>,
        queue_storage_rotate_max_slot_age_ms: Option<u64>,
        storage_transition_role: Option<String>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let entries: Vec<_> = self.workers.read_unpoisoned().values().cloned().collect();
        if entries.is_empty() {
            return Err(state_error(
                "register at least one worker before starting the runtime",
            ));
        }

        let parsed_configs = parse_queue_configs(py, queues.as_ref(), global_max_workers)?;
        let queue_configs = normalize_queue_configs(parsed_configs, &entries, global_max_workers)?;

        let mut builder = awa_worker::Client::builder(self.pool.clone());
        for config in &queue_configs {
            // The Rust QueueConfig defaults (5m deadline, 60s
            // priority aging) carry through unless the dict form
            // overrides them; `Some(0)` is a meaningful value
            // (disables that knob for this queue).
            let mut queue_config = awa_worker::QueueConfig {
                max_workers: config.max_workers,
                poll_interval: Duration::from_millis(poll_interval_ms),
                rate_limit: config.rate_limit.clone(),
                min_workers: config.min_workers,
                weight: config.weight,
                ..Default::default()
            };
            if let Some(ms) = config.priority_aging_interval_ms {
                queue_config.priority_aging_interval = Duration::from_millis(ms);
            }
            if let Some(ms) = config.deadline_duration_ms {
                queue_config.deadline_duration = Duration::from_millis(ms);
            }
            if let Some(claimers) = config.claimers {
                queue_config.claimers = claimers;
            }
            if let Some(claim_batch_size) = config.claim_batch_size {
                queue_config.claim_batch_size = claim_batch_size;
            }
            builder = builder.queue(config.name.clone(), queue_config);
            if let Some(enabled) = config.ring_pin_aging_escalation {
                builder = builder.queue_ring_pin_aging_escalation(config.name.clone(), enabled);
            }
        }
        if let Some(global_max) = global_max_workers {
            builder = builder.global_max_workers(global_max);
        }
        if let Some(hours) = completed_retention_hours {
            if !hours.is_finite() || hours < 0.0 {
                return Err(pyo3::exceptions::PyValueError::new_err(
                    "completed_retention_hours must be a non-negative finite number",
                ));
            }
            builder = builder.completed_retention(saturating_secs(hours * 3600.0));
        }
        if let Some(hours) = failed_retention_hours {
            if !hours.is_finite() || hours < 0.0 {
                return Err(pyo3::exceptions::PyValueError::new_err(
                    "failed_retention_hours must be a non-negative finite number",
                ));
            }
            builder = builder.failed_retention(saturating_secs(hours * 3600.0));
        }
        if let Some(days) = descriptor_retention_days {
            if !days.is_finite() || days < 0.0 {
                return Err(pyo3::exceptions::PyValueError::new_err(
                    "descriptor_retention_days must be a non-negative finite number (0 disables)",
                ));
            }
            builder = builder.descriptor_retention(saturating_secs(days * 86400.0));
        }
        if let Some(batch_size) = cleanup_batch_size {
            if batch_size <= 0 {
                return Err(pyo3::exceptions::PyValueError::new_err(
                    "cleanup_batch_size must be > 0",
                ));
            }
            builder = builder.cleanup_batch_size(batch_size);
        }

        builder = builder.dlq_enabled_by_default(dlq_enabled_by_default);
        for (queue_name, enabled) in parse_queue_dlq_overrides(py, queues.as_ref())? {
            builder = builder.queue_dlq_enabled(queue_name, enabled);
        }

        // Apply per-queue retention overrides collected from queue config dicts
        let queue_overrides = parse_queue_retention_overrides(py, queues.as_ref())?;
        for (queue_name, policy) in queue_overrides {
            builder = builder.queue_retention(queue_name, policy);
        }

        if let Some(ms) = leader_election_interval_ms {
            builder = builder.leader_election_interval(Duration::from_millis(ms));
        }
        builder = builder.maintenance_leader(maintenance_leader);
        if let Some(ms) = heartbeat_interval_ms {
            if ms == 0 {
                return Err(pyo3::exceptions::PyValueError::new_err(
                    "heartbeat_interval_ms must be > 0",
                ));
            }
            builder = builder.heartbeat_interval(Duration::from_millis(ms));
        }
        if let Some(ms) = promote_interval_ms {
            builder = builder.promote_interval(Duration::from_millis(ms));
        }
        if let Some(ms) = heartbeat_rescue_interval_ms {
            builder = builder.heartbeat_rescue_interval(Duration::from_millis(ms));
        }
        if let Some(ms) = heartbeat_staleness_ms {
            builder = builder.heartbeat_staleness(Duration::from_millis(ms));
        }
        if let Some(ms) = deadline_rescue_interval_ms {
            builder = builder.deadline_rescue_interval(Duration::from_millis(ms));
        }
        if let Some(ms) = callback_rescue_interval_ms {
            builder = builder.callback_rescue_interval(Duration::from_millis(ms));
        }
        if let Some(ms) = rescue_pass_budget_ms {
            builder = builder.rescue_pass_budget(Duration::from_millis(ms));
        }
        if let Some(max_rows) = rescue_pass_max_rows {
            builder = builder.rescue_pass_max_rows(max_rows);
        }
        builder = builder.ring_authority_auto_flip(ring_authority_auto_flip);
        if let Some(ms) = terminal_count_rollup_interval_ms {
            if ms == 0 {
                return Err(pyo3::exceptions::PyValueError::new_err(
                    "terminal_count_rollup_interval_ms must be > 0",
                ));
            }
            builder = builder.terminal_count_rollup_interval(Duration::from_millis(ms));
        }
        if queue_storage_queue_slot_count == 0 {
            return Err(pyo3::exceptions::PyValueError::new_err(
                "queue_storage_queue_slot_count must be > 0",
            ));
        }
        if queue_storage_lease_slot_count == 0 {
            return Err(pyo3::exceptions::PyValueError::new_err(
                "queue_storage_lease_slot_count must be > 0",
            ));
        }
        if queue_storage_claim_slot_count == 0 {
            return Err(pyo3::exceptions::PyValueError::new_err(
                "queue_storage_claim_slot_count must be > 0",
            ));
        }
        if queue_storage_queue_stripe_count == 0 {
            return Err(pyo3::exceptions::PyValueError::new_err(
                "queue_storage_queue_stripe_count must be > 0",
            ));
        }
        if queue_storage_queue_rotate_interval_ms == 0 {
            return Err(pyo3::exceptions::PyValueError::new_err(
                "queue_storage_queue_rotate_interval_ms must be > 0",
            ));
        }
        if queue_storage_lease_rotate_interval_ms == 0 {
            return Err(pyo3::exceptions::PyValueError::new_err(
                "queue_storage_lease_rotate_interval_ms must be > 0",
            ));
        }
        if let Some(ms) = queue_storage_claim_rotate_interval_ms {
            if ms == 0 {
                return Err(pyo3::exceptions::PyValueError::new_err(
                    "queue_storage_claim_rotate_interval_ms must be > 0",
                ));
            }
        }

        if queue_storage_prune_lock_timeout_ms == Some(0) {
            return Err(pyo3::exceptions::PyValueError::new_err(
                "queue_storage_prune_lock_timeout_ms must be > 0",
            ));
        }

        builder = builder.queue_storage(
            QueueStorageConfig {
                schema: queue_storage_schema
                    .unwrap_or_else(|| QueueStorageConfig::default().schema),
                queue_slot_count: queue_storage_queue_slot_count as usize,
                lease_slot_count: queue_storage_lease_slot_count as usize,
                claim_slot_count: queue_storage_claim_slot_count as usize,
                queue_stripe_count: queue_storage_queue_stripe_count as usize,
                ..Default::default()
            },
            Duration::from_millis(queue_storage_queue_rotate_interval_ms),
            Duration::from_millis(queue_storage_lease_rotate_interval_ms),
        );
        // Claim ring rotation cadence defaults to queue_rotate_interval if
        // unset (matches the Rust ClientBuilder default — see
        // awa-worker/src/client.rs::claim_rotate_interval). Passing it
        // explicitly only takes effect on queue storage; canonical mode
        // ignores it.
        if let Some(ms) = queue_storage_claim_rotate_interval_ms {
            builder = builder.claim_rotate_interval(Duration::from_millis(ms));
        }
        if let Some(ms) = queue_storage_prune_lock_timeout_ms {
            builder = builder.prune_lock_timeout(Duration::from_millis(ms));
        }
        if queue_storage_rotate_min_slot_age_ms.is_some()
            || queue_storage_rotate_target_slot_bytes.is_some()
            || queue_storage_rotate_min_slot_rows.is_some()
            || queue_storage_rotate_max_slot_age_ms.is_some()
        {
            let default = RingRotationCadence::default();
            builder = builder.ring_rotation_cadence(
                default
                    .with_min_slot_age(
                        queue_storage_rotate_min_slot_age_ms
                            .map_or(default.min_slot_age, Duration::from_millis),
                    )
                    .with_target_slot_bytes(
                        queue_storage_rotate_target_slot_bytes.unwrap_or(default.target_slot_bytes),
                    )
                    .with_min_slot_rows(
                        queue_storage_rotate_min_slot_rows.unwrap_or(default.min_slot_rows),
                    )
                    .with_max_slot_age(
                        queue_storage_rotate_max_slot_age_ms
                            .map_or(default.max_slot_age, Duration::from_millis),
                    ),
            );
        }
        builder = builder.transition_role(parse_transition_worker_role(
            storage_transition_role.as_deref(),
        )?);

        for entry in &entries {
            builder =
                builder.register_worker(PythonWorker::from_entry(entry, &self.handler_registry));
        }

        if let Some(config) = self.periodic_reconciliation.lock_unpoisoned().clone() {
            builder = builder.periodic_reconciliation(config);
        }
        // Register periodic jobs
        let periodic_jobs = self.periodic_jobs.lock_unpoisoned().clone();
        for job in periodic_jobs {
            builder = builder.periodic(job);
        }

        // Attach descriptors. Using `job_kind_descriptor_kind` (by name) keeps
        // the Python surface symmetric with `queue_descriptor` and sidesteps
        // the typed T::kind() path, which requires Rust-side generics.
        let queue_descriptors = self.queue_descriptors.lock_unpoisoned().clone();
        for (queue, descriptor) in queue_descriptors {
            builder = builder.queue_descriptor(queue, descriptor);
        }
        let mut job_kind_descriptors = self.job_kind_descriptors.lock_unpoisoned().clone();
        for entry in &entries {
            if let Some(output) = &entry.output_descriptor {
                let descriptor = job_kind_descriptors.entry(entry.kind.clone()).or_default();
                if descriptor.output.is_none() {
                    descriptor.output = Some(output.clone());
                }
            }
        }
        for (kind, descriptor) in job_kind_descriptors {
            builder = builder.job_kind_descriptor_kind(kind, descriptor);
        }

        let runtime_store = self.runtime.clone();
        let lifecycle = self.lifecycle.clone();
        let runtime_lock = self.runtime_lock.clone();
        let handler_registry = self.handler_registry.clone_ref(py);
        crate::async_bridge::future_into_py(py, async move {
            let _operation = runtime_lock
                .try_lock()
                .map_err(|_| state_error("worker runtime is already running or shutting down"))?;
            begin_runtime_start(&lifecycle)?;
            if let Err(err) =
                Python::attach(|py| handler_registry.call_method0(py, "reopen").map(|_| ()))
            {
                set_runtime_lifecycle(&lifecycle, RuntimeLifecycle::Idle);
                return Err(err);
            }
            let runtime = match builder.build() {
                Ok(runtime) => Arc::new(runtime),
                Err(err) => {
                    set_runtime_lifecycle(&lifecycle, RuntimeLifecycle::Idle);
                    return Err(state_error(err.to_string()));
                }
            };
            // Publish only after bridge acceptance, before starting so an
            // accepted concurrent shutdown can find the runtime.
            *runtime_store.lock_unpoisoned() = Some(runtime.clone());
            if let Err(e) = runtime.start().await {
                runtime_store.lock_unpoisoned().take();
                set_runtime_lifecycle(&lifecycle, RuntimeLifecycle::Idle);
                return Err(map_awa_error(e));
            }
            Ok(())
        })
    }

    #[pyo3(signature = (timeout_ms=2000))]
    fn shutdown<'py>(&self, py: Python<'py>, timeout_ms: u64) -> PyResult<Bound<'py, PyAny>> {
        let runtime_store = self.runtime.clone();
        let lifecycle = self.lifecycle.clone();
        let handler_registry = self.handler_registry.clone_ref(py);
        let runtime_lock = self.runtime_lock.clone();
        let locals = crate::async_bridge::get_current_locals(py)?;
        let shutdown = crate::async_bridge::future_into_py(py, async move {
            let _operation = runtime_lock.lock().await;
            begin_runtime_shutdown(&lifecycle)?;
            let runtime = runtime_store.lock_unpoisoned().take();
            if let Some(runtime) = runtime {
                runtime.shutdown(Duration::from_millis(timeout_ms)).await;
            }
            let cleanup = Python::attach(|py| {
                let drain = handler_registry.call_method0(py, "drain")?;
                pyo3_async_runtimes::into_future_with_locals(&locals, drain.into_bound(py))
            });
            let result = match cleanup {
                Ok(cleanup) => cleanup.await.map(|_| ()),
                Err(err) => Err(err),
            };
            set_runtime_lifecycle(&lifecycle, RuntimeLifecycle::Idle);
            result
        })?;
        // Once accepted, shutdown owns cleanup even if its Python waiter is
        // cancelled. The tracked native bridge still owns interpreter safety.
        py.import("asyncio")?.call_method1("shield", (shutdown,))
    }

    // ── External callback completion (async + sync) ─────────────────

    #[pyo3(signature = (callback_id, payload=None, *, output=None))]
    fn complete_external<'py>(
        &self,
        py: Python<'py>,
        callback_id: String,
        payload: Option<Py<PyAny>>,
        output: Option<Py<PyAny>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let pool = self.pool.clone();
        let metrics = self.metrics.clone();
        let payload_json = payload
            .as_ref()
            .map(|value| Python::attach(|py| py_to_json(py, value.bind(py))))
            .transpose()?;
        let output_json = output
            .as_ref()
            .map(|value| crate::job::output_json(py, value.bind(py)))
            .transpose()?
            .flatten();
        crate::async_bridge::future_into_py(py, async move {
            let uuid = uuid::Uuid::parse_str(&callback_id)
                .map_err(|e| map_awa_error(awa_model::AwaError::Validation(e.to_string())))?;
            let row = complete_external_row(&pool, &metrics, uuid, payload_json, output_json)
                .await
                .map_err(map_awa_error)?;
            Ok(PyJob::from(row))
        })
    }

    fn fail_external<'py>(
        &self,
        py: Python<'py>,
        callback_id: String,
        error: String,
    ) -> PyResult<Bound<'py, PyAny>> {
        let pool = self.pool.clone();
        crate::async_bridge::future_into_py(py, async move {
            let uuid = uuid::Uuid::parse_str(&callback_id)
                .map_err(|e| map_awa_error(awa_model::AwaError::Validation(e.to_string())))?;
            let row = awa_model::admin::fail_external(&pool, uuid, &error, None)
                .await
                .map_err(map_awa_error)?;
            Ok(PyJob::from(row))
        })
    }

    fn retry_external<'py>(
        &self,
        py: Python<'py>,
        callback_id: String,
    ) -> PyResult<Bound<'py, PyAny>> {
        let pool = self.pool.clone();
        crate::async_bridge::future_into_py(py, async move {
            let uuid = uuid::Uuid::parse_str(&callback_id)
                .map_err(|e| map_awa_error(awa_model::AwaError::Validation(e.to_string())))?;
            let row = awa_model::admin::retry_external(&pool, uuid, None)
                .await
                .map_err(map_awa_error)?;
            Ok(PyJob::from(row))
        })
    }

    /// Resume a waiting job via external callback, returning it to running state.
    ///
    /// The handler resumes with the payload data. Use this for sequential
    /// callback patterns where the job needs to continue execution.
    #[pyo3(signature = (callback_id, payload=None))]
    fn resume_external<'py>(
        &self,
        py: Python<'py>,
        callback_id: String,
        payload: Option<Py<PyAny>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let pool = self.pool.clone();
        let payload_json = payload
            .as_ref()
            .map(|value| Python::attach(|py| py_to_json(py, value.bind(py))))
            .transpose()?;
        crate::async_bridge::future_into_py(py, async move {
            let uuid = uuid::Uuid::parse_str(&callback_id)
                .map_err(|e| map_awa_error(awa_model::AwaError::Validation(e.to_string())))?;
            let row = awa_model::admin::resume_external(&pool, uuid, payload_json, None)
                .await
                .map_err(map_awa_error)?;
            Ok(PyJob::from(row))
        })
    }

    #[pyo3(signature = (callback_id, payload=None))]
    fn resume_external_sync(
        &self,
        py: Python<'_>,
        callback_id: String,
        payload: Option<Py<PyAny>>,
    ) -> PyResult<PyJob> {
        let pool = self.pool.clone();
        let payload_json = payload
            .as_ref()
            .map(|value| py_to_json(py, value.bind(py)))
            .transpose()?;
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime().block_on(async {
                let uuid = uuid::Uuid::parse_str(&callback_id)
                    .map_err(|e| map_awa_error(awa_model::AwaError::Validation(e.to_string())))?;
                let row = awa_model::admin::resume_external(&pool, uuid, payload_json, None)
                    .await
                    .map_err(map_awa_error)?;
                Ok(PyJob::from(row))
            })
        })
    }

    /// Reset the callback timeout for a long-running external operation.
    #[pyo3(signature = (callback_id, timeout_seconds=3600.0))]
    fn heartbeat_callback<'py>(
        &self,
        py: Python<'py>,
        callback_id: String,
        timeout_seconds: f64,
    ) -> PyResult<Bound<'py, PyAny>> {
        let pool = self.pool.clone();
        crate::async_bridge::future_into_py(py, async move {
            let uuid = uuid::Uuid::parse_str(&callback_id)
                .map_err(|e| map_awa_error(awa_model::AwaError::Validation(e.to_string())))?;
            let timeout = validate_timeout_seconds(timeout_seconds)?;
            let row = awa_model::admin::heartbeat_callback(&pool, uuid, timeout)
                .await
                .map_err(map_awa_error)?;
            Ok(PyJob::from(row))
        })
    }

    fn heartbeat_callback_sync(
        &self,
        py: Python<'_>,
        callback_id: String,
        timeout_seconds: Option<f64>,
    ) -> PyResult<PyJob> {
        let pool = self.pool.clone();
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime().block_on(async {
                let uuid = uuid::Uuid::parse_str(&callback_id)
                    .map_err(|e| map_awa_error(awa_model::AwaError::Validation(e.to_string())))?;
                let timeout = validate_timeout_seconds(timeout_seconds.unwrap_or(3600.0))?;
                let row = awa_model::admin::heartbeat_callback(&pool, uuid, timeout)
                    .await
                    .map_err(map_awa_error)?;
                Ok(PyJob::from(row))
            })
        })
    }

    #[pyo3(signature = (callback_id, payload=None, *, output=None))]
    fn complete_external_sync(
        &self,
        py: Python<'_>,
        callback_id: String,
        payload: Option<Py<PyAny>>,
        output: Option<Py<PyAny>>,
    ) -> PyResult<PyJob> {
        let pool = self.pool.clone();
        let metrics = self.metrics.clone();
        let payload_json = payload
            .as_ref()
            .map(|value| py_to_json(py, value.bind(py)))
            .transpose()?;
        let output_json = output
            .as_ref()
            .map(|value| crate::job::output_json(py, value.bind(py)))
            .transpose()?
            .flatten();
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime().block_on(async {
                let uuid = uuid::Uuid::parse_str(&callback_id)
                    .map_err(|e| map_awa_error(awa_model::AwaError::Validation(e.to_string())))?;
                let row = complete_external_row(&pool, &metrics, uuid, payload_json, output_json)
                    .await
                    .map_err(map_awa_error)?;
                Ok(PyJob::from(row))
            })
        })
    }

    fn fail_external_sync(
        &self,
        py: Python<'_>,
        callback_id: String,
        error: String,
    ) -> PyResult<PyJob> {
        let pool = self.pool.clone();
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime().block_on(async {
                let uuid = uuid::Uuid::parse_str(&callback_id)
                    .map_err(|e| map_awa_error(awa_model::AwaError::Validation(e.to_string())))?;
                let row = awa_model::admin::fail_external(&pool, uuid, &error, None)
                    .await
                    .map_err(map_awa_error)?;
                Ok(PyJob::from(row))
            })
        })
    }

    fn retry_external_sync(&self, py: Python<'_>, callback_id: String) -> PyResult<PyJob> {
        let pool = self.pool.clone();
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime().block_on(async {
                let uuid = uuid::Uuid::parse_str(&callback_id)
                    .map_err(|e| map_awa_error(awa_model::AwaError::Validation(e.to_string())))?;
                let row = awa_model::admin::retry_external(&pool, uuid, None)
                    .await
                    .map_err(map_awa_error)?;
                Ok(PyJob::from(row))
            })
        })
    }

    // ── Resolve callback (async + sync) ─────────────────────────────

    #[pyo3(signature = (callback_id, payload=None, default_action="ignore"))]
    fn resolve_callback<'py>(
        &self,
        py: Python<'py>,
        callback_id: String,
        payload: Option<Py<PyAny>>,
        default_action: &str,
    ) -> PyResult<Bound<'py, PyAny>> {
        let pool = self.pool.clone();
        let payload_json = payload
            .as_ref()
            .map(|value| Python::attach(|py| py_to_json(py, value.bind(py))))
            .transpose()?;
        let action = parse_default_action(default_action)?;
        crate::async_bridge::future_into_py(py, async move {
            let uuid = uuid::Uuid::parse_str(&callback_id)
                .map_err(|e| map_awa_error(awa_model::AwaError::Validation(e.to_string())))?;
            let outcome =
                awa_model::admin::resolve_callback(&pool, uuid, payload_json, action, None)
                    .await
                    .map_err(map_awa_error)?;
            Ok(resolve_outcome_to_py(outcome))
        })
    }

    #[pyo3(signature = (callback_id, payload=None, default_action="ignore"))]
    fn resolve_callback_sync(
        &self,
        py: Python<'_>,
        callback_id: String,
        payload: Option<Py<PyAny>>,
        default_action: &str,
    ) -> PyResult<PyResolveResult> {
        let pool = self.pool.clone();
        let payload_json = payload
            .as_ref()
            .map(|value| py_to_json(py, value.bind(py)))
            .transpose()?;
        let action = parse_default_action(default_action)?;
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime().block_on(async {
                let uuid = uuid::Uuid::parse_str(&callback_id)
                    .map_err(|e| map_awa_error(awa_model::AwaError::Validation(e.to_string())))?;
                let outcome =
                    awa_model::admin::resolve_callback(&pool, uuid, payload_json, action, None)
                        .await
                        .map_err(map_awa_error)?;
                Ok(resolve_outcome_to_py(outcome))
            })
        })
    }

    // ── COPY batch insert/enqueue (async + sync) ────────────────────

    #[pyo3(signature = (jobs, *, kind=None, queue="default".to_string(), priority=2, max_attempts=25, tags=vec![], metadata=None, run_at=None, unique_opts=None, ordering_key=None, opts=None))]
    #[allow(clippy::too_many_arguments)]
    fn insert_many_copy<'py>(
        &self,
        py: Python<'py>,
        jobs: Vec<Py<PyAny>>,
        kind: Option<String>,
        queue: String,
        priority: i16,
        max_attempts: i16,
        tags: Vec<String>,
        metadata: Option<Py<PyAny>>,
        run_at: Option<Py<PyAny>>,
        unique_opts: Option<Py<PyAny>>,
        ordering_key: Option<Py<PyAny>>,
        opts: Option<Vec<Py<PyAny>>>,
    ) -> PyResult<Bound<'py, PyAny>> {
        let pool = self.pool.clone();
        let insert_params = prepare_insert_many_params(
            py,
            &jobs,
            kind,
            &queue,
            priority,
            max_attempts,
            &tags,
            metadata.as_ref(),
            run_at.as_ref(),
            unique_opts.as_ref(),
            ordering_key.as_ref(),
            opts.as_deref(),
        )?;

        crate::async_bridge::future_into_py(py, async move {
            let results = awa_model::insert_many_copy_from_pool(&pool, &insert_params)
                .await
                .map_err(map_awa_error)?;
            Python::attach(|py| {
                let list = pyo3::types::PyList::empty(py);
                for row in results {
                    list.append(Py::new(py, PyJob::from(row))?)?;
                }
                Ok(list.unbind())
            })
        })
    }

    #[pyo3(signature = (jobs, *, kind=None, queue="default".to_string(), priority=2, max_attempts=25, tags=vec![], metadata=None, run_at=None, unique_opts=None, ordering_key=None, opts=None))]
    #[allow(clippy::too_many_arguments)]
    fn insert_many_copy_sync(
        &self,
        py: Python<'_>,
        jobs: Vec<Py<PyAny>>,
        kind: Option<String>,
        queue: String,
        priority: i16,
        max_attempts: i16,
        tags: Vec<String>,
        metadata: Option<Py<PyAny>>,
        run_at: Option<Py<PyAny>>,
        unique_opts: Option<Py<PyAny>>,
        ordering_key: Option<Py<PyAny>>,
        opts: Option<Vec<Py<PyAny>>>,
    ) -> PyResult<Vec<PyJob>> {
        let pool = self.pool.clone();
        let insert_params = prepare_insert_many_params(
            py,
            &jobs,
            kind,
            &queue,
            priority,
            max_attempts,
            &tags,
            metadata.as_ref(),
            run_at.as_ref(),
            unique_opts.as_ref(),
            ordering_key.as_ref(),
            opts.as_deref(),
        )?;

        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime().block_on(async {
                let results = awa_model::insert_many_copy_from_pool(&pool, &insert_params)
                    .await
                    .map_err(map_awa_error)?;
                Ok(results.into_iter().map(PyJob::from).collect())
            })
        })
    }

    #[pyo3(signature = (jobs, *, kind=None, queue="default".to_string(), priority=2, max_attempts=25, tags=vec![], metadata=None, run_at=None, unique_opts=None, ordering_key=None, opts=None, queue_storage_queue_stripe_count=1))]
    #[allow(clippy::too_many_arguments)]
    fn enqueue_many_copy<'py>(
        &self,
        py: Python<'py>,
        jobs: Vec<Py<PyAny>>,
        kind: Option<String>,
        queue: String,
        priority: i16,
        max_attempts: i16,
        tags: Vec<String>,
        metadata: Option<Py<PyAny>>,
        run_at: Option<Py<PyAny>>,
        unique_opts: Option<Py<PyAny>>,
        ordering_key: Option<Py<PyAny>>,
        opts: Option<Vec<Py<PyAny>>>,
        queue_storage_queue_stripe_count: u32,
    ) -> PyResult<Bound<'py, PyAny>> {
        if queue_storage_queue_stripe_count == 0 {
            return Err(pyo3::exceptions::PyValueError::new_err(
                "queue_storage_queue_stripe_count must be > 0",
            ));
        }

        let pool = self.pool.clone();
        let metrics = self.metrics.clone();
        let insert_params = prepare_insert_many_params(
            py,
            &jobs,
            kind,
            &queue,
            priority,
            max_attempts,
            &tags,
            metadata.as_ref(),
            run_at.as_ref(),
            unique_opts.as_ref(),
            ordering_key.as_ref(),
            opts.as_deref(),
        )?;
        let queue_counts = enqueue_batch_queue_counts(&insert_params);

        crate::async_bridge::future_into_py(py, async move {
            let schema = QueueStorage::active_schema(&pool)
                .await
                .map_err(map_awa_error)?
                .ok_or_else(|| {
                    map_awa_error(awa_model::AwaError::Validation(
                        "enqueue_many_copy requires an active queue_storage backend".into(),
                    ))
                })?;
            let store = QueueStorage::new(QueueStorageConfig {
                schema,
                queue_stripe_count: queue_storage_queue_stripe_count as usize,
                ..Default::default()
            })
            .map_err(map_awa_error)?;
            let started = std::time::Instant::now();
            let count = store
                .enqueue_params_copy(&pool, &insert_params)
                .await
                .map_err(map_awa_error)?;
            record_enqueue_batch_metrics(&metrics, &queue_counts, count as u64, started.elapsed());
            Ok(count)
        })
    }

    #[pyo3(signature = (jobs, *, kind=None, queue="default".to_string(), priority=2, max_attempts=25, tags=vec![], metadata=None, run_at=None, unique_opts=None, ordering_key=None, opts=None, queue_storage_queue_stripe_count=1))]
    #[allow(clippy::too_many_arguments)]
    fn enqueue_many_copy_sync(
        &self,
        py: Python<'_>,
        jobs: Vec<Py<PyAny>>,
        kind: Option<String>,
        queue: String,
        priority: i16,
        max_attempts: i16,
        tags: Vec<String>,
        metadata: Option<Py<PyAny>>,
        run_at: Option<Py<PyAny>>,
        unique_opts: Option<Py<PyAny>>,
        ordering_key: Option<Py<PyAny>>,
        opts: Option<Vec<Py<PyAny>>>,
        queue_storage_queue_stripe_count: u32,
    ) -> PyResult<usize> {
        if queue_storage_queue_stripe_count == 0 {
            return Err(pyo3::exceptions::PyValueError::new_err(
                "queue_storage_queue_stripe_count must be > 0",
            ));
        }

        let pool = self.pool.clone();
        let metrics = self.metrics.clone();
        let insert_params = prepare_insert_many_params(
            py,
            &jobs,
            kind,
            &queue,
            priority,
            max_attempts,
            &tags,
            metadata.as_ref(),
            run_at.as_ref(),
            unique_opts.as_ref(),
            ordering_key.as_ref(),
            opts.as_deref(),
        )?;
        let queue_counts = enqueue_batch_queue_counts(&insert_params);

        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime().block_on(async {
                let schema = QueueStorage::active_schema(&pool)
                    .await
                    .map_err(map_awa_error)?
                    .ok_or_else(|| {
                        map_awa_error(awa_model::AwaError::Validation(
                            "enqueue_many_copy requires an active queue_storage backend".into(),
                        ))
                    })?;
                let store = QueueStorage::new(QueueStorageConfig {
                    schema,
                    queue_stripe_count: queue_storage_queue_stripe_count as usize,
                    ..Default::default()
                })
                .map_err(map_awa_error)?;
                let started = std::time::Instant::now();
                let count = store
                    .enqueue_params_copy(&pool, &insert_params)
                    .await
                    .map_err(map_awa_error)?;
                record_enqueue_batch_metrics(
                    &metrics,
                    &queue_counts,
                    count as u64,
                    started.elapsed(),
                );
                Ok(count)
            })
        })
    }

    // ── Sync counterparts ───────────────────────────────────────────

    #[pyo3(signature = (args, *, kind=None, queue="default".to_string(), priority=2, max_attempts=25, tags=vec![], metadata=None, run_at=None, unique_opts=None, ordering_key=None))]
    #[allow(clippy::too_many_arguments)]
    fn insert_sync(
        &self,
        py: Python<'_>,
        args: Py<PyAny>,
        kind: Option<String>,
        queue: String,
        priority: i16,
        max_attempts: i16,
        tags: Vec<String>,
        metadata: Option<Py<PyAny>>,
        run_at: Option<Py<PyAny>>,
        unique_opts: Option<Py<PyAny>>,
        ordering_key: Option<Py<PyAny>>,
    ) -> PyResult<PyJob> {
        let pool = self.pool.clone();
        let args_bound = args.bind(py);
        let kind_str = match kind {
            Some(k) => k,
            None => {
                let class_name = get_type_class_name(args_bound.get_type().as_any())?;
                derive_kind(&class_name)
            }
        };
        let mut metadata_json = metadata
            .as_ref()
            .map(|value| py_to_json(py, value.bind(py)))
            .transpose()?
            .unwrap_or(serde_json::json!({}));
        let run_at_dt = run_at
            .as_ref()
            .map(|value| parse_run_at(py, value.bind(py)))
            .transpose()?;
        let args_json = serialize_args(py, args_bound)?;
        let unique = unique_opts
            .as_ref()
            .map(|value| parse_unique_opts(value.bind(py), &mut metadata_json))
            .transpose()?;
        let ordering_key = ordering_key
            .as_ref()
            .map(|value| parse_ordering_key(py, value.bind(py)))
            .transpose()?;

        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime().block_on(async {
                let row = insert_raw_job(
                    &pool,
                    &kind_str,
                    &args_json,
                    InsertOpts {
                        queue,
                        priority,
                        max_attempts,
                        run_at: run_at_dt,
                        metadata: metadata_json,
                        tags,
                        unique,
                        ordering_key,
                        ..Default::default()
                    },
                )
                .await
                .map_err(map_awa_error)?;
                Ok(PyJob::from(row))
            })
        })
    }

    fn close_sync(&self, py: Python<'_>) -> PyResult<()> {
        let pool = self.pool.clone();
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime().block_on(async {
                awa_model::flush_wakeups(&pool, CLOSE_WAKEUP_FLUSH_TIMEOUT).await;
                pool.close().await;
                Ok(())
            })
        })
    }

    fn migrate_sync(&self, py: Python<'_>) -> PyResult<(i32, i32)> {
        let pool = self.pool.clone();
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime()
                .block_on(run_migrations(&pool))
                .map_err(map_awa_error)
        })
    }

    fn install_queue_storage_sync(
        &self,
        py: Python<'_>,
        schema: String,
        queue_slot_count: u32,
        lease_slot_count: u32,
        reset: bool,
    ) -> PyResult<()> {
        begin_queue_storage_install(&self.lifecycle)?;
        let pool = self.pool.clone();
        let lifecycle = self.lifecycle.clone();
        py.detach(|| {
            let result = pyo3_async_runtimes::tokio::get_runtime().block_on(async {
                let store = QueueStorage::new(QueueStorageConfig {
                    schema,
                    queue_slot_count: queue_slot_count as usize,
                    lease_slot_count: lease_slot_count as usize,
                    ..Default::default()
                })
                .map_err(map_awa_error)?;
                if reset {
                    awa_model::storage::abort(&pool)
                        .await
                        .map_err(map_awa_error)?;
                    let drop_sql = format!("DROP SCHEMA IF EXISTS {} CASCADE", store.schema());
                    sqlx::query(awa_model::audited_sql(drop_sql))
                        .execute(&pool)
                        .await
                        .map_err(map_sqlx_error)?;
                    // The queue-storage schema is `awa` by default,
                    // so the CASCADE above also dropped the
                    // control-plane migrations the queue-storage tables
                    // depend on (`awa.job_state` etc). Re-run them
                    // before `prepare_schema` so `leases.state
                    // awa.job_state` parses. When the queue-storage
                    // schema is configured to a non-`awa` name this is
                    // just a quick idempotent no-op.
                    awa_model::migrations::run(&pool)
                        .await
                        .map_err(map_awa_error)?;
                    store.prepare_schema(&pool).await.map_err(map_awa_error)?;
                    store.reset(&pool).await.map_err(map_awa_error)?;
                    store.activate_backend(&pool).await.map_err(map_awa_error)?;
                } else {
                    store.install(&pool).await.map_err(map_awa_error)?;
                }
                Ok(())
            });
            set_runtime_lifecycle(&lifecycle, RuntimeLifecycle::Idle);
            result
        })
    }

    fn transaction_sync(&self, py: Python<'_>) -> PyResult<PySyncTransaction> {
        let pool = self.pool.clone();
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime().block_on(async {
                // isolation: the application owns this transaction, so it keeps the
                // session's default isolation level.
                let tx = pool.begin().await.map_err(map_sqlx_error)?;
                Ok(PySyncTransaction::new(tx))
            })
        })
    }

    fn retry_sync(&self, py: Python<'_>, job_id: i64) -> PyResult<Option<PyJob>> {
        let pool = self.pool.clone();
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime().block_on(async {
                let row = awa_model::admin::retry(&pool, job_id)
                    .await
                    .map_err(map_awa_error)?;
                Ok(row.map(PyJob::from))
            })
        })
    }

    fn cancel_sync(&self, py: Python<'_>, job_id: i64) -> PyResult<Option<PyJob>> {
        let pool = self.pool.clone();
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime().block_on(async {
                let row = awa_model::admin::cancel(&pool, job_id)
                    .await
                    .map_err(map_awa_error)?;
                Ok(row.map(PyJob::from))
            })
        })
    }

    /// Cancel a job by its unique key components (sync version).
    #[pyo3(signature = (kind, *, queue=None, args=None, period_bucket=None))]
    fn cancel_by_unique_key_sync(
        &self,
        py: Python<'_>,
        kind: String,
        queue: Option<String>,
        args: Option<pyo3::Bound<'_, pyo3::types::PyAny>>,
        period_bucket: Option<i64>,
    ) -> PyResult<Option<PyJob>> {
        let args_json: Option<serde_json::Value> = args
            .map(|a| pythonize::depythonize(&a))
            .transpose()
            .map_err(|e| {
                pyo3::exceptions::PyValueError::new_err(format!("Failed to serialize args: {e}"))
            })?;
        let pool = self.pool.clone();
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime().block_on(async {
                let row = awa_model::admin::cancel_by_unique_key(
                    &pool,
                    &kind,
                    queue.as_deref(),
                    args_json.as_ref(),
                    period_bucket,
                )
                .await
                .map_err(map_awa_error)?;
                Ok(row.map(PyJob::from))
            })
        })
    }

    #[pyo3(signature = (*, kind=None, queue=None))]
    fn retry_failed_sync(
        &self,
        py: Python<'_>,
        kind: Option<String>,
        queue: Option<String>,
    ) -> PyResult<PyRetryFailedResult> {
        match (&kind, &queue) {
            (Some(_), None) | (None, Some(_)) => {}
            _ => {
                return Err(pyo3::exceptions::PyValueError::new_err(
                    "Specify exactly one of kind or queue",
                ));
            }
        }
        let pool = self.pool.clone();
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime().block_on(async {
                let outcome = match (kind, queue) {
                    (Some(kind), None) => {
                        awa_model::admin::retry_failed_by_kind(&pool, &kind).await
                    }
                    (None, Some(queue)) => {
                        awa_model::admin::retry_failed_by_queue(&pool, &queue).await
                    }
                    _ => unreachable!(),
                }
                .map_err(map_awa_error)?;
                Ok(PyRetryFailedResult::from(outcome))
            })
        })
    }

    fn discard_failed_sync(&self, py: Python<'_>, kind: String) -> PyResult<u64> {
        let pool = self.pool.clone();
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime().block_on(async {
                let count = awa_model::admin::discard_failed(&pool, &kind)
                    .await
                    .map_err(map_awa_error)?;
                Ok(count)
            })
        })
    }

    #[pyo3(signature = (queue, paused_by=None))]
    fn pause_queue_sync(
        &self,
        py: Python<'_>,
        queue: String,
        paused_by: Option<String>,
    ) -> PyResult<()> {
        let pool = self.pool.clone();
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime().block_on(async {
                awa_model::admin::pause_queue(&pool, &queue, paused_by.as_deref())
                    .await
                    .map_err(map_awa_error)?;
                Ok(())
            })
        })
    }

    fn resume_queue_sync(&self, py: Python<'_>, queue: String) -> PyResult<()> {
        let pool = self.pool.clone();
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime().block_on(async {
                awa_model::admin::resume_queue(&pool, &queue)
                    .await
                    .map_err(map_awa_error)?;
                Ok(())
            })
        })
    }

    fn drain_queue_sync(&self, py: Python<'_>, queue: String) -> PyResult<u64> {
        let pool = self.pool.clone();
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime().block_on(async {
                let count = awa_model::admin::drain_queue(&pool, &queue)
                    .await
                    .map_err(map_awa_error)?;
                Ok(count)
            })
        })
    }

    fn queue_stats_sync(&self, py: Python<'_>) -> PyResult<Vec<PyQueueStat>> {
        let pool = self.pool.clone();
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime().block_on(async {
                let stats = awa_model::admin::queue_overviews(&pool)
                    .await
                    .map_err(map_awa_error)?;
                Ok(stats
                    .iter()
                    .map(|s| PyQueueStat {
                        queue: s.queue.clone(),
                        total_queued: s.total_queued,
                        scheduled: s.scheduled,
                        available: s.available,
                        available_is_estimate: s.available_is_estimate,
                        retryable: s.retryable,
                        running: s.running,
                        failed: s.failed,
                        waiting_external: s.waiting_external,
                        completed_last_hour: s.completed_last_hour,
                        lag_seconds: s.lag_seconds,
                        paused: s.paused,
                    })
                    .collect())
            })
        })
    }

    #[pyo3(signature = (*, state=None, kind=None, queue=None, tag=None, before_id=None, limit=100))]
    #[allow(clippy::too_many_arguments)]
    fn list_jobs_sync(
        &self,
        py: Python<'_>,
        state: Option<String>,
        kind: Option<String>,
        queue: Option<String>,
        tag: Option<String>,
        before_id: Option<i64>,
        limit: i64,
    ) -> PyResult<Vec<PyJob>> {
        let pool = self.pool.clone();
        let parsed_state = state.as_deref().map(parse_job_state).transpose()?;
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime().block_on(async {
                let mut filter = awa_model::JobFilter {
                    kind,
                    queue,
                    ..Default::default()
                }
                .tags(tag);
                if let Some(state) = parsed_state {
                    filter = filter.state(state);
                }
                let page = awa_model::JobPage { before_id, limit };
                let jobs = awa_model::admin::find_jobs(&pool, &filter, page)
                    .await
                    .map_err(map_awa_error)?;
                Ok(jobs.into_iter().map(PyJob::from).collect())
            })
        })
    }

    #[pyo3(signature = (filter=None, *, before_id=None, limit=100))]
    fn find_jobs_sync(
        &self,
        py: Python<'_>,
        filter: Option<Py<PyAny>>,
        before_id: Option<i64>,
        limit: i64,
    ) -> PyResult<Vec<PyJob>> {
        let filter = crate::filter::parse_job_filter(py, filter.as_ref())?;
        let pool = self.pool.clone();
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime().block_on(async {
                let page = awa_model::JobPage { before_id, limit };
                let jobs = awa_model::admin::find_jobs(&pool, &filter, page)
                    .await
                    .map_err(map_awa_error)?;
                Ok(jobs.into_iter().map(PyJob::from).collect())
            })
        })
    }

    #[pyo3(signature = (filter=None))]
    fn count_jobs_sync(&self, py: Python<'_>, filter: Option<Py<PyAny>>) -> PyResult<Py<PyAny>> {
        let filter = crate::filter::parse_job_filter(py, filter.as_ref())?;
        let pool = self.pool.clone();
        let count = py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime().block_on(async {
                awa_model::admin::count_jobs(&pool, &filter)
                    .await
                    .map_err(map_awa_error)
            })
        })?;
        crate::filter::count_to_py(py, count)
    }

    #[pyo3(signature = (op_kind, spec, *, filter=None))]
    fn preview_batch_operation_sync(
        &self,
        py: Python<'_>,
        op_kind: String,
        spec: Py<PyAny>,
        filter: Option<Py<PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        let spec = parse_batch_operation_spec(py, &op_kind, &spec)?;
        let filter = parse_batch_operation_filter(py, filter.as_ref())?;
        let pool = self.pool.clone();
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime().block_on(async {
                let preview =
                    awa_model::batch_operations::preview_batch_operation(&pool, spec, filter)
                        .await
                        .map_err(map_awa_error)?;
                Python::attach(|py| batch_operation_to_py(py, &preview))
            })
        })
    }

    #[pyo3(signature = (op_kind, spec, *, filter=None, submitted_by=None, allow_all=false))]
    fn submit_batch_operation_sync(
        &self,
        py: Python<'_>,
        op_kind: String,
        spec: Py<PyAny>,
        filter: Option<Py<PyAny>>,
        submitted_by: Option<String>,
        allow_all: bool,
    ) -> PyResult<Py<PyAny>> {
        let spec = parse_batch_operation_spec(py, &op_kind, &spec)?;
        let filter = parse_batch_operation_filter(py, filter.as_ref())?;
        let pool = self.pool.clone();
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime().block_on(submit_operation(
                &pool,
                SubmitBatchOperation {
                    spec,
                    filter,
                    submitted_by,
                    allow_all,
                },
            ))
        })
    }

    #[pyo3(signature = (*, state=None, limit=100))]
    fn list_batch_operations_sync(
        &self,
        py: Python<'_>,
        state: Option<String>,
        limit: i64,
    ) -> PyResult<Py<PyAny>> {
        let state = state
            .as_deref()
            .map(parse_batch_operation_state)
            .transpose()?;
        let pool = self.pool.clone();
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime().block_on(async {
                let operations = awa_model::batch_operations::list_batch_operations(
                    &pool,
                    &ListBatchOperationsFilter {
                        state,
                        limit: Some(limit),
                        ..Default::default()
                    },
                )
                .await
                .map_err(map_awa_error)?;
                Python::attach(|py| batch_operation_to_py(py, &operations))
            })
        })
    }

    fn get_batch_operation_sync(&self, py: Python<'_>, id: String) -> PyResult<Py<PyAny>> {
        let id = Uuid::parse_str(&id).map_err(|err| {
            pyo3::exceptions::PyValueError::new_err(format!("invalid batch operation id: {err}"))
        })?;
        let pool = self.pool.clone();
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime().block_on(async {
                let operation = awa_model::batch_operations::get_batch_operation(&pool, id)
                    .await
                    .map_err(map_awa_error)?;
                Python::attach(|py| batch_operation_to_py(py, &operation))
            })
        })
    }

    fn cancel_batch_operation_sync(&self, py: Python<'_>, id: String) -> PyResult<Py<PyAny>> {
        let id = Uuid::parse_str(&id).map_err(|err| {
            pyo3::exceptions::PyValueError::new_err(format!("invalid batch operation id: {err}"))
        })?;
        let pool = self.pool.clone();
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime().block_on(async {
                let operation =
                    awa_model::batch_operations::request_batch_operation_cancellation(&pool, id)
                        .await
                        .map_err(map_awa_error)?;
                Python::attach(|py| batch_operation_to_py(py, &operation))
            })
        })
    }

    #[pyo3(signature = (before, *, limit=1000))]
    fn purge_batch_operations_sync(
        &self,
        py: Python<'_>,
        before: DateTime<Utc>,
        limit: i64,
    ) -> PyResult<u64> {
        let pool = self.pool.clone();
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime().block_on(async {
                awa_model::batch_operations::purge_batch_operations_before(&pool, before, limit)
                    .await
                    .map_err(map_awa_error)
            })
        })
    }

    /// Get a single job by ID (sync).
    fn get_job_sync(&self, py: Python<'_>, job_id: i64) -> PyResult<PyJob> {
        let pool = self.pool.clone();
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime().block_on(async {
                let job = awa_model::admin::get_job(&pool, job_id)
                    .await
                    .map_err(map_awa_error)?;
                Ok(PyJob::from(job))
            })
        })
    }

    // --- DLQ sync versions -------------------------------------------------

    #[pyo3(signature = (*, kind=None, queue=None, tag=None, filter=None, before_id=None, before_dlq_at=None, limit=100))]
    #[allow(clippy::too_many_arguments)]
    fn list_dlq_sync(
        &self,
        py: Python<'_>,
        kind: Option<String>,
        queue: Option<String>,
        tag: Option<String>,
        filter: Option<Py<PyAny>>,
        before_id: Option<i64>,
        before_dlq_at: Option<DateTime<Utc>>,
        limit: i64,
    ) -> PyResult<Vec<crate::dlq::PyDlqEntry>> {
        let filter = crate::filter::with_legacy_fields(
            crate::filter::parse_job_filter(py, filter.as_ref())?,
            kind,
            queue,
            tag,
        )?;
        let pool = self.pool.clone();
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime().block_on(async {
                let page = awa_model::DlqPage {
                    before_dlq_at,
                    before_id,
                    limit,
                };
                let rows = awa_model::dlq::find_dlq(&pool, &filter, page)
                    .await
                    .map_err(map_awa_error)?;
                Python::attach(|py| {
                    rows.into_iter()
                        .map(|row| crate::dlq::dlq_row_to_entry(py, row))
                        .collect()
                })
            })
        })
    }

    fn get_dlq_job_sync(
        &self,
        py: Python<'_>,
        job_id: i64,
    ) -> PyResult<Option<crate::dlq::PyDlqEntry>> {
        let pool = self.pool.clone();
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime().block_on(async {
                let row = awa_model::dlq::get_dlq_job(&pool, job_id)
                    .await
                    .map_err(map_awa_error)?;
                Python::attach(|py| row.map(|r| crate::dlq::dlq_row_to_entry(py, r)).transpose())
            })
        })
    }

    #[pyo3(signature = (*, queue=None))]
    fn dlq_depth_sync(&self, py: Python<'_>, queue: Option<String>) -> PyResult<i64> {
        let pool = self.pool.clone();
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime().block_on(async {
                awa_model::dlq::dlq_depth(&pool, queue.as_deref())
                    .await
                    .map_err(map_awa_error)
            })
        })
    }

    fn dlq_depth_by_queue_sync(&self, py: Python<'_>) -> PyResult<Vec<(String, i64)>> {
        let pool = self.pool.clone();
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime().block_on(async {
                awa_model::dlq::dlq_depth_by_queue(&pool)
                    .await
                    .map_err(map_awa_error)
            })
        })
    }

    #[pyo3(signature = (job_id, *, run_at=None, priority=None, queue=None))]
    fn retry_from_dlq_sync(
        &self,
        py: Python<'_>,
        job_id: i64,
        run_at: Option<DateTime<Utc>>,
        priority: Option<i16>,
        queue: Option<String>,
    ) -> PyResult<Option<PyJob>> {
        let pool = self.pool.clone();
        let metrics = self.metrics.clone();
        let opts = crate::dlq::build_retry_opts(run_at, priority, queue);
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime().block_on(async {
                let job = awa_model::dlq::retry_from_dlq(&pool, job_id, &opts)
                    .await
                    .map_err(map_awa_error)?;
                if let Some(job) = job.as_ref() {
                    metrics.record_dlq_retried(Some(&job.queue), 1);
                }
                Ok(job.map(PyJob::from))
            })
        })
    }

    #[pyo3(signature = (*, kind=None, queue=None, tag=None, filter=None, allow_all=false))]
    fn bulk_retry_from_dlq_sync(
        &self,
        py: Python<'_>,
        kind: Option<String>,
        queue: Option<String>,
        tag: Option<String>,
        filter: Option<Py<PyAny>>,
        allow_all: bool,
    ) -> PyResult<Py<PyAny>> {
        let request = dlq_batch_operation(
            py,
            BatchOperationSpec::RetryFromDlq,
            kind,
            queue,
            tag,
            filter,
            allow_all,
        )?;
        let pool = self.pool.clone();
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime().block_on(submit_operation(&pool, request))
        })
    }

    fn move_failed_to_dlq_sync(
        &self,
        py: Python<'_>,
        job_id: i64,
        reason: String,
    ) -> PyResult<Option<crate::dlq::PyDlqEntry>> {
        let pool = self.pool.clone();
        let metrics = self.metrics.clone();
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime().block_on(async {
                let row = awa_model::dlq::move_failed_to_dlq(&pool, job_id, &reason)
                    .await
                    .map_err(map_awa_error)?;
                if let Some(row) = row.as_ref() {
                    metrics.record_dlq_moved(&row.job.kind, &row.job.queue, &reason);
                }
                Python::attach(|py| row.map(|r| crate::dlq::dlq_row_to_entry(py, r)).transpose())
            })
        })
    }

    #[pyo3(signature = (*, kind=None, queue=None, reason="manual".to_string(), allow_all=false))]
    fn bulk_move_failed_to_dlq_sync(
        &self,
        py: Python<'_>,
        kind: Option<String>,
        queue: Option<String>,
        reason: String,
        allow_all: bool,
    ) -> PyResult<u64> {
        let pool = self.pool.clone();
        let metrics = self.metrics.clone();
        let kind_attr = kind.clone();
        let queue_attr = queue.clone();
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime().block_on(async {
                let count = awa_model::dlq::bulk_move_failed_to_dlq(
                    &pool,
                    kind.as_deref(),
                    queue.as_deref(),
                    &reason,
                    allow_all,
                )
                .await
                .map_err(map_awa_error)?;
                if count > 0 {
                    metrics.record_dlq_moved_bulk(
                        kind_attr.as_deref(),
                        queue_attr.as_deref(),
                        &reason,
                        count,
                    );
                }
                Ok(count)
            })
        })
    }

    fn purge_dlq_job_sync(&self, py: Python<'_>, job_id: i64) -> PyResult<bool> {
        let pool = self.pool.clone();
        let metrics = self.metrics.clone();
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime().block_on(async {
                let queue = awa_model::dlq::get_dlq_job(&pool, job_id)
                    .await
                    .map_err(map_awa_error)?
                    .map(|row| row.job.queue);
                let deleted = awa_model::dlq::purge_dlq_job(&pool, job_id)
                    .await
                    .map_err(map_awa_error)?;
                if deleted {
                    metrics.record_dlq_purged(queue.as_deref(), 1);
                }
                Ok(deleted)
            })
        })
    }

    #[pyo3(signature = (*, kind=None, queue=None, tag=None, filter=None, allow_all=false))]
    fn purge_dlq_sync(
        &self,
        py: Python<'_>,
        kind: Option<String>,
        queue: Option<String>,
        tag: Option<String>,
        filter: Option<Py<PyAny>>,
        allow_all: bool,
    ) -> PyResult<Py<PyAny>> {
        let request = dlq_batch_operation(
            py,
            BatchOperationSpec::PurgeDlq,
            kind,
            queue,
            tag,
            filter,
            allow_all,
        )?;
        let pool = self.pool.clone();
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime().block_on(submit_operation(&pool, request))
        })
    }

    #[pyo3(signature = (*, kind=None, queue=None, tag=None, filter=None, before_id=None, before_dlq_at=None, allow_all=false))]
    #[allow(clippy::too_many_arguments)]
    fn purge_dlq_before_sync(
        &self,
        py: Python<'_>,
        kind: Option<String>,
        queue: Option<String>,
        tag: Option<String>,
        filter: Option<Py<PyAny>>,
        before_id: Option<i64>,
        before_dlq_at: Option<DateTime<Utc>>,
        allow_all: bool,
    ) -> PyResult<u64> {
        require_dlq_cursor(before_id, before_dlq_at)?;
        let filter = crate::filter::with_legacy_fields(
            crate::filter::parse_job_filter(py, filter.as_ref())?,
            kind,
            queue,
            tag,
        )?;
        let pool = self.pool.clone();
        let metrics = self.metrics.clone();
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime().block_on(async {
                let count = awa_model::dlq::purge_dlq_matching_before(
                    &pool,
                    &filter,
                    before_dlq_at,
                    before_id,
                    allow_all,
                )
                .await
                .map_err(map_awa_error)?;
                if count > 0 {
                    metrics.record_dlq_purged(filter.queue.as_deref(), count);
                }
                Ok(count)
            })
        })
    }

    fn health_check_sync(&self, py: Python<'_>) -> PyResult<PyHealthCheck> {
        let pool = self.pool.clone();
        let runtime = self.runtime.lock_unpoisoned().clone();
        py.detach(|| {
            pyo3_async_runtimes::tokio::get_runtime().block_on(async {
                if let Some(runtime) = runtime {
                    let health = runtime.health_check().await;
                    return Ok(map_health_check(health));
                }
                let postgres_connected = sqlx::query("SELECT 1").execute(&pool).await.is_ok();
                Ok(PyHealthCheck {
                    healthy: false,
                    postgres_connected,
                    poll_loop_alive: false,
                    heartbeat_alive: false,
                    shutting_down: false,
                    leader: false,
                    queues: HashMap::new(),
                })
            })
        })
    }
}

/// Group prepared COPY params by their routed queue for enqueue metrics.
///
/// Per-job `opts` can route one batch across several queues, so the
/// enqueue metrics cannot attribute the whole batch to the batch-level
/// default queue name. Counts are prepared rows per queue; uniqueness
/// skips inside the store are not visible per queue, so a homogeneous
/// batch should prefer the store-reported total.
fn enqueue_batch_queue_counts(params: &[InsertParams]) -> Vec<(String, u64)> {
    let mut counts: std::collections::BTreeMap<&str, u64> = std::collections::BTreeMap::new();
    for param in params {
        *counts.entry(param.opts.queue.as_str()).or_insert(0) += 1;
    }
    counts
        .into_iter()
        .map(|(queue, count)| (queue.to_string(), count))
        .collect()
}

fn record_enqueue_batch_metrics(
    metrics: &awa_worker::AwaMetrics,
    queue_counts: &[(String, u64)],
    stored_total: u64,
    elapsed: std::time::Duration,
) {
    match queue_counts {
        [(queue, _)] => metrics.record_enqueue_batch(queue, stored_total, elapsed),
        many => {
            for (queue, prepared) in many {
                metrics.record_enqueue_batch(queue, *prepared, elapsed);
            }
        }
    }
}

/// Per-job overrides parsed from a COPY batch `opts` entry.
///
/// `ordering_key` is tri-state: absent falls back to the batch-level
/// key, while an explicit `None` clears it for that job.
#[derive(Debug, Clone, Default)]
struct PerJobInsertOpts {
    queue: Option<String>,
    ordering_key: Option<Option<Vec<u8>>>,
}

/// Convert a list of Python job args into InsertParams for the COPY path.
#[allow(clippy::too_many_arguments)]
fn prepare_insert_many_params(
    py: Python<'_>,
    jobs: &[Py<PyAny>],
    kind: Option<String>,
    queue: &str,
    priority: i16,
    max_attempts: i16,
    tags: &[String],
    metadata: Option<&Py<PyAny>>,
    run_at: Option<&Py<PyAny>>,
    unique_opts: Option<&Py<PyAny>>,
    ordering_key: Option<&Py<PyAny>>,
    opts: Option<&[Py<PyAny>]>,
) -> PyResult<InsertBatch> {
    let mut metadata_json = metadata
        .map(|value| py_to_json(py, value.bind(py)))
        .transpose()?
        .unwrap_or(serde_json::json!({}));
    let run_at_dt = run_at
        .map(|value| parse_run_at(py, value.bind(py)))
        .transpose()?;
    let unique = unique_opts
        .map(|value| parse_unique_opts(value.bind(py), &mut metadata_json))
        .transpose()?;
    let ordering_key = ordering_key
        .map(|value| parse_ordering_key(py, value.bind(py)))
        .transpose()?;
    let per_job_opts = parse_per_job_insert_opts(py, opts, jobs.len())?;

    jobs.iter()
        .enumerate()
        .map(|(idx, job)| {
            let bound = job.bind(py);
            let kind_str = match &kind {
                Some(k) => k.clone(),
                None => {
                    let class_name = get_type_class_name(bound.get_type().as_any())?;
                    Ok::<_, PyErr>(derive_kind(&class_name))
                }?,
            };
            let args_json = serialize_args(py, bound)?;
            let job_opts = per_job_opts.as_ref().map(|items| &items[idx]);
            let job_queue = job_opts
                .and_then(|opts| opts.queue.as_ref())
                .cloned()
                .unwrap_or_else(|| queue.to_string());
            let job_ordering_key = match job_opts.and_then(|opts| opts.ordering_key.as_ref()) {
                Some(value) => value.clone(),
                None => ordering_key.clone(),
            };
            Ok(InsertParams {
                kind: kind_str,
                args: args_json,
                opts: InsertOpts {
                    queue: job_queue,
                    priority,
                    max_attempts,
                    run_at: run_at_dt,
                    metadata: metadata_json.clone(),
                    tags: tags.to_vec(),
                    unique: unique.clone(),
                    ordering_key: job_ordering_key,
                    ..Default::default()
                },
            })
        })
        .collect::<PyResult<Vec<_>>>()
        .map(InsertBatch::new)
}

fn parse_per_job_insert_opts(
    py: Python<'_>,
    opts: Option<&[Py<PyAny>]>,
    jobs_len: usize,
) -> PyResult<Option<Vec<PerJobInsertOpts>>> {
    let Some(opts) = opts else {
        return Ok(None);
    };

    if opts.len() != jobs_len {
        return Err(validation_error(format!(
            "opts length must match jobs length (got {}, expected {})",
            opts.len(),
            jobs_len
        )));
    }

    opts.iter()
        .map(|item| parse_one_job_insert_opts(py, item.bind(py)))
        .collect::<PyResult<Vec<_>>>()
        .map(Some)
}

fn parse_one_job_insert_opts(
    py: Python<'_>,
    item: &Bound<'_, PyAny>,
) -> PyResult<PerJobInsertOpts> {
    if item.is_none() {
        return Ok(PerJobInsertOpts::default());
    }

    let dict: &Bound<'_, PyDict> = item
        .cast()
        .map_err(|_| validation_error("each opts entry must be a dict or None"))?;

    for (key, _) in dict.iter() {
        let key: String = key
            .extract()
            .map_err(|_| validation_error("opts keys must be strings"))?;
        match key.as_str() {
            "queue" | "ordering_key" => {}
            other => {
                return Err(validation_error(format!(
                    "unsupported opts key '{other}'; expected 'queue' or 'ordering_key'"
                )));
            }
        }
    }

    let queue = dict
        .get_item("queue")?
        .filter(|value| !value.is_none())
        .map(|value| {
            value
                .extract::<String>()
                .map_err(|_| validation_error("opts queue must be a string"))
        })
        .transpose()?;
    if queue.as_deref() == Some("") {
        return Err(validation_error("opts queue must not be empty"));
    }

    let ordering_key = match dict.get_item("ordering_key")? {
        None => None,
        Some(value) if value.is_none() => Some(None),
        Some(value) => Some(Some(parse_ordering_key(py, &value)?)),
    };

    Ok(PerJobInsertOpts {
        queue,
        ordering_key,
    })
}

/// Parsed queue configuration from Python input.
struct ParsedQueueConfig {
    name: String,
    max_workers: u32,
    min_workers: u32,
    weight: u32,
    rate_limit: Option<awa_worker::RateLimit>,
    /// Per-queue priority-aging cadence. `None` keeps the Rust
    /// `QueueConfig` default (60s); `Some(0)` disables claim-time
    /// priority escalation entirely.
    priority_aging_interval_ms: Option<u64>,
    /// Per-queue per-attempt deadline. `None` keeps the Rust
    /// `QueueConfig` default (5m); `Some(0)` skips the deadline
    /// rescue path for this queue.
    deadline_duration_ms: Option<u64>,
    /// Number of dispatcher/claimer loops for this queue. `None` keeps
    /// the Rust `QueueConfig` default.
    claimers: Option<u16>,
    /// Maximum jobs claimed per dispatcher round-trip. `None` keeps the
    /// Rust `QueueConfig` default.
    claim_batch_size: Option<usize>,
    /// Whether the queue claims with a shorter aging interval while one of
    /// its lanes is starved and keeps the queue ring from being reclaimed.
    /// `None` keeps the client default (on).
    ring_pin_aging_escalation: Option<bool>,
}

/// Parse queue configs from Python input (list of tuples or dicts).
fn parse_queue_configs(
    py: Python<'_>,
    queues: Option<&Py<PyAny>>,
    global_max_workers: Option<u32>,
) -> PyResult<Option<Vec<ParsedQueueConfig>>> {
    let queues = match queues {
        Some(q) => q,
        None => {
            if global_max_workers.is_some() {
                return Err(pyo3::exceptions::PyValueError::new_err(
                    "weighted mode requires explicit queue configs (global_max_workers set but queues=None)",
                ));
            }
            return Ok(None);
        }
    };

    let bound = queues.bind(py);
    let list: Vec<Bound<'_, PyAny>> = bound.extract()?;
    let mut configs = Vec::new();

    for item in &list {
        // Try tuple form first: (name, max_workers)
        if let Ok(tuple) = item.extract::<(String, u32)>() {
            if global_max_workers.is_some() {
                return Err(pyo3::exceptions::PyValueError::new_err(
                    "tuple queue config is not supported with global_max_workers; use dict form with min_workers/weight",
                ));
            }
            configs.push(ParsedQueueConfig {
                name: tuple.0,
                max_workers: tuple.1,
                min_workers: 0,
                weight: 1,
                rate_limit: None,
                priority_aging_interval_ms: None,
                deadline_duration_ms: None,
                claimers: None,
                claim_batch_size: None,
                ring_pin_aging_escalation: None,
            });
            continue;
        }

        // Dict form
        let dict: &Bound<'_, PyDict> = item.cast().map_err(|_| {
            pyo3::exceptions::PyTypeError::new_err(
                "queue config must be a (name, max_workers) tuple or a dict",
            )
        })?;

        let name: String = dict
            .get_item("name")?
            .ok_or_else(|| {
                pyo3::exceptions::PyValueError::new_err("queue config dict must have 'name' key")
            })?
            .extract()?;

        let has_max = dict.get_item("max_workers")?.is_some();
        let has_min = dict.get_item("min_workers")?.is_some();

        if has_max && has_min {
            return Err(pyo3::exceptions::PyValueError::new_err(
                "use max_workers for hard-reserved mode or min_workers for weighted mode, not both",
            ));
        }

        let max_workers = if has_max {
            #[expect(
                clippy::expect_used,
                reason = "has_max was computed from the same key under the GIL"
            )]
            let max_item = dict
                .get_item("max_workers")?
                .expect("max_workers key is present when has_max is set");
            max_item.extract()?
        } else if global_max_workers.is_none() && !has_min {
            return Err(pyo3::exceptions::PyValueError::new_err(
                "max_workers required in hard-reserved mode (no global_max_workers set)",
            ));
        } else {
            50 // default, unused in weighted mode
        };

        let min_workers: u32 = dict
            .get_item("min_workers")?
            .map(|v| v.extract())
            .transpose()?
            .unwrap_or(0);

        let weight: u32 = dict
            .get_item("weight")?
            .map(|v| v.extract())
            .transpose()?
            .unwrap_or(1);

        if weight == 0 {
            return Err(pyo3::exceptions::PyValueError::new_err(
                "weight must be > 0",
            ));
        }

        let rate_limit = if let Some(rl_val) = dict.get_item("rate_limit")? {
            if rl_val.is_none() {
                None
            } else {
                let (max_rate, burst): (f64, u32) = rl_val.extract().map_err(|_| {
                    pyo3::exceptions::PyTypeError::new_err(
                        "rate_limit must be a (max_rate: float, burst: int) tuple or None",
                    )
                })?;
                Some(awa_worker::RateLimit { max_rate, burst })
            }
        } else {
            None
        };

        let priority_aging_interval_ms: Option<u64> = dict
            .get_item("priority_aging_interval_ms")?
            .map(|v| v.extract())
            .transpose()?;
        let deadline_duration_ms: Option<u64> = dict
            .get_item("deadline_duration_ms")?
            .map(|v| v.extract())
            .transpose()?;
        let claimers: Option<u16> = dict
            .get_item("claimers")?
            .map(|v| v.extract())
            .transpose()?;
        let claim_batch_size: Option<usize> = dict
            .get_item("claim_batch_size")?
            .map(|v| v.extract())
            .transpose()?;
        let ring_pin_aging_escalation: Option<bool> = dict
            .get_item("ring_pin_aging_escalation")?
            .map(|v| v.extract())
            .transpose()?;
        if claimers == Some(0) {
            return Err(pyo3::exceptions::PyValueError::new_err(
                "claimers must be > 0",
            ));
        }
        if claim_batch_size == Some(0) {
            return Err(pyo3::exceptions::PyValueError::new_err(
                "claim_batch_size must be > 0",
            ));
        }

        configs.push(ParsedQueueConfig {
            name,
            max_workers,
            min_workers,
            weight,
            rate_limit,
            priority_aging_interval_ms,
            deadline_duration_ms,
            claimers,
            claim_batch_size,
            ring_pin_aging_escalation,
        });
    }

    Ok(Some(configs))
}

fn normalize_queue_configs(
    parsed: Option<Vec<ParsedQueueConfig>>,
    entries: &[WorkerEntry],
    global_max_workers: Option<u32>,
) -> PyResult<Vec<ParsedQueueConfig>> {
    let configured = if let Some(configs) = parsed {
        configs
    } else {
        // Infer from registered workers
        let mut inferred = Vec::new();
        let mut seen = HashSet::new();
        for entry in entries {
            if seen.insert(entry.queue.clone()) {
                let default_max = if global_max_workers.is_some() { 50 } else { 10 };
                inferred.push(ParsedQueueConfig {
                    name: entry.queue.clone(),
                    max_workers: default_max,
                    min_workers: 0,
                    weight: 1,
                    rate_limit: None,
                    priority_aging_interval_ms: None,
                    deadline_duration_ms: None,
                    claimers: None,
                    claim_batch_size: None,
                    ring_pin_aging_escalation: None,
                });
            }
        }
        inferred
    };

    let configured_names: HashSet<_> = configured.iter().map(|c| c.name.clone()).collect();
    let missing: Vec<_> = entries
        .iter()
        .filter(|entry| !configured_names.contains(&entry.queue))
        .map(|entry| entry.queue.clone())
        .collect();
    if !missing.is_empty() {
        return Err(pyo3::exceptions::PyValueError::new_err(format!(
            "start() must configure the worker queues declared via @client.worker(..., queue=...): {}",
            missing.join(", ")
        )));
    }

    Ok(configured)
}

fn map_health_check(health: awa_worker::HealthCheck) -> PyHealthCheck {
    PyHealthCheck {
        healthy: health.healthy,
        postgres_connected: health.postgres_connected,
        poll_loop_alive: health.poll_loop_alive,
        heartbeat_alive: health.heartbeat_alive,
        shutting_down: health.shutting_down,
        leader: health.leader,
        queues: health
            .queues
            .into_iter()
            .map(|(queue, stats)| {
                let (max_workers, min_workers, weight, overflow_held) = match stats.capacity {
                    awa_worker::QueueCapacity::HardReserved { max_workers } => {
                        (Some(max_workers), None, None, None)
                    }
                    awa_worker::QueueCapacity::Weighted {
                        min_workers,
                        weight,
                        overflow_held,
                    } => (None, Some(min_workers), Some(weight), Some(overflow_held)),
                };
                (
                    queue,
                    PyQueueHealth {
                        in_flight: stats.in_flight,
                        available: stats.available,
                        max_workers,
                        min_workers,
                        weight,
                        overflow_held,
                    },
                )
            })
            .collect(),
    }
}

fn parse_job_state(value: &str) -> PyResult<JobState> {
    match value {
        "scheduled" => Ok(JobState::Scheduled),
        "available" => Ok(JobState::Available),
        "running" => Ok(JobState::Running),
        "completed" => Ok(JobState::Completed),
        "retryable" => Ok(JobState::Retryable),
        "failed" => Ok(JobState::Failed),
        "cancelled" => Ok(JobState::Cancelled),
        "waiting_external" => Ok(JobState::WaitingExternal),
        other => Err(pyo3::exceptions::PyValueError::new_err(format!(
            "unknown job state: {other}"
        ))),
    }
}

fn parse_batch_operation_kind(value: &str) -> PyResult<BatchOperationKind> {
    BatchOperationKind::try_from(value).map_err(map_awa_error)
}

fn parse_batch_operation_state(value: &str) -> PyResult<BatchOperationState> {
    BatchOperationState::try_from(value).map_err(map_awa_error)
}

fn parse_batch_operation_spec(
    py: Python<'_>,
    op_kind: &str,
    spec: &Py<PyAny>,
) -> PyResult<BatchOperationSpec> {
    let spec = spec.bind(py);
    let dict: &Bound<'_, PyDict> = spec.cast().map_err(|_| {
        pyo3::exceptions::PyTypeError::new_err("batch operation spec must be a dict")
    })?;

    match parse_batch_operation_kind(op_kind)? {
        BatchOperationKind::SetPriority => {
            let priority: i16 = required_dict_item(dict, "priority")?.extract()?;
            Ok(BatchOperationSpec::SetPriority { priority })
        }
        BatchOperationKind::MoveQueue => {
            let queue: String = required_dict_item(dict, "queue")?.extract()?;
            let priority = optional_dict_item(dict, "priority")?
                .map(|value| value.extract::<i16>())
                .transpose()?;
            Ok(BatchOperationSpec::MoveQueue { queue, priority })
        }
        BatchOperationKind::Retry => Ok(BatchOperationSpec::Retry),
        BatchOperationKind::Cancel => Ok(BatchOperationSpec::Cancel),
        BatchOperationKind::Discard => Ok(BatchOperationSpec::Discard),
        BatchOperationKind::MoveToDlq => {
            let reason = optional_dict_item(dict, "reason")?
                .map(|value| value.extract::<String>())
                .transpose()?;
            Ok(BatchOperationSpec::MoveToDlq { reason })
        }
        BatchOperationKind::RetryFromDlq => Ok(BatchOperationSpec::RetryFromDlq),
        BatchOperationKind::PurgeDlq => Ok(BatchOperationSpec::PurgeDlq),
    }
}

fn parse_batch_operation_filter(
    py: Python<'_>,
    filter: Option<&Py<PyAny>>,
) -> PyResult<BatchOperationFilter> {
    crate::filter::parse_job_filter(py, filter)
}

fn optional_dict_item<'py>(
    dict: &Bound<'py, PyDict>,
    key: &str,
) -> PyResult<Option<Bound<'py, PyAny>>> {
    Ok(dict.get_item(key)?.filter(|value| !value.is_none()))
}

fn required_dict_item<'py>(dict: &Bound<'py, PyDict>, key: &str) -> PyResult<Bound<'py, PyAny>> {
    optional_dict_item(dict, key)?.ok_or_else(|| {
        pyo3::exceptions::PyValueError::new_err(format!("batch operation spec missing '{key}'"))
    })
}

async fn submit_operation(pool: &PgPool, request: SubmitBatchOperation) -> PyResult<Py<PyAny>> {
    let operation = awa_model::batch_operations::submit_batch_operation(pool, request)
        .await
        .map_err(map_awa_error)?;
    Python::attach(|py| batch_operation_to_py(py, &operation))
}

fn require_dlq_cursor(
    before_id: Option<i64>,
    before_dlq_at: Option<DateTime<Utc>>,
) -> PyResult<()> {
    if before_id.is_none() && before_dlq_at.is_none() {
        return Err(pyo3::exceptions::PyValueError::new_err(
            "purge_dlq_before needs before_id or before_dlq_at; use purge_dlq to purge every matching row",
        ));
    }
    Ok(())
}

/// `submitted_by` of the batch operations the DLQ bulk helpers submit.
const DLQ_SUBMITTED_BY: &str = "python";

fn dlq_batch_operation(
    py: Python<'_>,
    spec: BatchOperationSpec,
    kind: Option<String>,
    queue: Option<String>,
    tag: Option<String>,
    filter: Option<Py<PyAny>>,
    allow_all: bool,
) -> PyResult<SubmitBatchOperation> {
    let filter = crate::filter::with_legacy_fields(
        crate::filter::parse_job_filter(py, filter.as_ref())?,
        kind,
        queue,
        tag,
    )?;
    Ok(SubmitBatchOperation {
        spec,
        filter,
        submitted_by: Some(DLQ_SUBMITTED_BY.to_string()),
        allow_all,
    })
}

fn batch_operation_to_py<T: serde::Serialize>(py: Python<'_>, value: &T) -> PyResult<Py<PyAny>> {
    let json = serde_json::to_value(value)
        .map_err(awa_model::AwaError::Serialization)
        .map_err(map_awa_error)?;
    crate::job::json_to_py(py, &json)
}

fn parse_default_action(value: &str) -> PyResult<awa_model::admin::DefaultAction> {
    match value {
        "complete" => Ok(awa_model::admin::DefaultAction::Complete),
        "fail" => Ok(awa_model::admin::DefaultAction::Fail),
        "ignore" => Ok(awa_model::admin::DefaultAction::Ignore),
        other => Err(pyo3::exceptions::PyValueError::new_err(format!(
            "unknown default_action: {other} (expected 'complete', 'fail', or 'ignore')"
        ))),
    }
}

fn resolve_outcome_to_py(outcome: awa_model::admin::ResolveOutcome) -> PyResolveResult {
    match outcome {
        awa_model::admin::ResolveOutcome::Completed { payload, job } => PyResolveResult {
            outcome: "completed".to_string(),
            job: Some(PyJob::from(job)),
            payload_json: payload,
            reason: None,
        },
        awa_model::admin::ResolveOutcome::Failed { job } => PyResolveResult {
            outcome: "failed".to_string(),
            job: Some(PyJob::from(job)),
            payload_json: None,
            reason: None,
        },
        awa_model::admin::ResolveOutcome::Ignored { reason } => PyResolveResult {
            outcome: "ignored".to_string(),
            job: None,
            payload_json: None,
            reason: Some(reason),
        },
    }
}

/// The `dlq_enabled` setting of each queue config dict that has one.
fn parse_queue_dlq_overrides(
    py: Python<'_>,
    queues: Option<&Py<PyAny>>,
) -> PyResult<Vec<(String, bool)>> {
    let Some(queues) = queues else {
        return Ok(Vec::new());
    };
    let Ok(list) = queues.bind(py).extract::<Vec<Bound<'_, PyAny>>>() else {
        return Ok(Vec::new());
    };

    let mut overrides = Vec::new();
    for item in &list {
        // The (name, max_workers) form has no per-queue settings.
        let Ok(dict) = item.cast::<PyDict>() else {
            continue;
        };
        let enabled = match dict.get_item("dlq_enabled")? {
            Some(value) if !value.is_none() => value.extract::<bool>().map_err(|_| {
                pyo3::exceptions::PyTypeError::new_err("dlq_enabled must be a bool")
            })?,
            _ => continue,
        };
        let name = dict
            .get_item("name")?
            .ok_or_else(|| {
                pyo3::exceptions::PyValueError::new_err(
                    "queue config dict with dlq_enabled must have 'name' key",
                )
            })?
            .extract()?;
        overrides.push((name, enabled));
    }
    Ok(overrides)
}

/// Parse per-queue retention overrides from the queue config dicts.
///
/// Looks for an optional `"retention"` key in each dict, expecting:
/// `{"completed_hours": float, "failed_hours": float}`
fn parse_queue_retention_overrides(
    py: Python<'_>,
    queues: Option<&Py<PyAny>>,
) -> PyResult<Vec<(String, awa_worker::RetentionPolicy)>> {
    let queues = match queues {
        Some(q) => q,
        None => return Ok(Vec::new()),
    };

    let bound = queues.bind(py);
    let list: Vec<Bound<'_, PyAny>> = match bound.extract() {
        Ok(l) => l,
        Err(_) => return Ok(Vec::new()),
    };

    let mut overrides = Vec::new();

    for item in &list {
        // Only dict-form configs can have retention
        let dict: &Bound<'_, PyDict> = match item.cast() {
            Ok(d) => d,
            Err(_) => continue,
        };

        let retention_val = match dict.get_item("retention")? {
            Some(v) if !v.is_none() => v,
            _ => continue,
        };

        let retention_dict: &Bound<'_, PyDict> = retention_val.cast().map_err(|_| {
            pyo3::exceptions::PyTypeError::new_err(
                "retention must be a dict with 'completed_hours' and/or 'failed_hours' keys",
            )
        })?;

        let name: String = dict
            .get_item("name")?
            .ok_or_else(|| {
                pyo3::exceptions::PyValueError::new_err(
                    "queue config dict with retention must have 'name' key",
                )
            })?
            .extract()?;

        let default_policy = awa_worker::RetentionPolicy::default();
        let completed_hours: f64 = retention_dict
            .get_item("completed_hours")?
            .map(|v| v.extract())
            .transpose()?
            .unwrap_or(default_policy.completed.as_secs_f64() / 3600.0);
        if !completed_hours.is_finite() || completed_hours < 0.0 {
            return Err(pyo3::exceptions::PyValueError::new_err(
                "retention completed_hours must be a non-negative finite number",
            ));
        }
        let failed_hours: f64 = retention_dict
            .get_item("failed_hours")?
            .map(|v| v.extract())
            .transpose()?
            .unwrap_or(default_policy.failed.as_secs_f64() / 3600.0);
        if !failed_hours.is_finite() || failed_hours < 0.0 {
            return Err(pyo3::exceptions::PyValueError::new_err(
                "retention failed_hours must be a non-negative finite number",
            ));
        }

        overrides.push((
            name,
            awa_worker::RetentionPolicy {
                completed: saturating_secs(completed_hours * 3600.0),
                failed: saturating_secs(failed_hours * 3600.0),
                dlq: None,
            },
        ));
    }

    Ok(overrides)
}

/// Complete a waiting job externally, storing `output` as its output when
/// one is given (ADR-048). The payload is not stored on completion.
async fn complete_external_row(
    pool: &sqlx::PgPool,
    metrics: &awa_worker::AwaMetrics,
    callback_id: uuid::Uuid,
    payload: Option<serde_json::Value>,
    output: Option<serde_json::Value>,
) -> Result<awa_model::JobRow, awa_model::AwaError> {
    match output {
        Some(output) => {
            let (row, dropped) = awa_model::admin::complete_external_reporting_output(
                pool,
                callback_id,
                awa_model::ExternalCompletion::new().output(output),
            )
            .await?;
            metrics.record_external_output(&row, dropped);
            if let Some(reason) = dropped {
                awa_model::admin::warn_external_output_dropped(reason);
            }
            Ok(row)
        }
        None => awa_model::admin::complete_external(pool, callback_id, payload, None).await,
    }
}

#[cfg(test)]
mod tests {
    use super::enqueue_batch_queue_counts;
    use awa_model::{InsertOpts, InsertParams};

    fn params_for_queue(queue: &str) -> InsertParams {
        InsertParams {
            kind: "test".to_string(),
            args: serde_json::json!({}),
            opts: InsertOpts {
                queue: queue.to_string(),
                ..Default::default()
            },
        }
    }

    #[test]
    fn enqueue_batch_queue_counts_groups_by_routed_queue() {
        let params = vec![
            params_for_queue("partition-a"),
            params_for_queue("partition-b"),
            params_for_queue("partition-a"),
        ];

        assert_eq!(
            enqueue_batch_queue_counts(&params),
            vec![
                ("partition-a".to_string(), 2),
                ("partition-b".to_string(), 1),
            ]
        );
    }

    #[test]
    fn enqueue_batch_queue_counts_homogeneous_batch_is_single_entry() {
        let params = vec![params_for_queue("email"), params_for_queue("email")];

        assert_eq!(
            enqueue_batch_queue_counts(&params),
            vec![("email".to_string(), 2)]
        );
    }
}
