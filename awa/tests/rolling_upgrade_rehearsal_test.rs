//! Released-artifact rolling-upgrade rehearsal (#427).
//!
//! These cells exercise migration and rolling operation from the latest
//! released 0.6 patch to the current schema while traffic remains live. The old
//! worker is a PyPI wheel installed by the workflow, not a source checkout.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

mod ci_timing;

use async_trait::async_trait;
use awa::audited_sql;
use awa::model::{
    admin,
    cron::{pause_cron_job, trigger_cron_job, upsert_cron_job, PeriodicJob},
    dlq, insert_with, migrations, storage, InsertOpts, JobState, QueueStorage, QueueStorageConfig,
};
use awa::{Client, ClientBuilder, JobArgs, JobContext, JobError, JobResult, QueueConfig, Worker};
use chrono::Utc;
use serde::{Deserialize, Serialize};
use sqlx::postgres::PgPoolOptions;
use std::collections::{BTreeSet, HashMap, HashSet};
use std::env;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::process::{Child, Command};
use tokio::sync::oneshot;
use uuid::Uuid;

static REHEARSAL_LOCK: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// Machine-readable evidence for one rehearsal cell (#427): phase
/// transitions, census watermarks, flip status, and the final
/// reconciliation, written as JSON when `AWA_REHEARSAL_ARTIFACT_DIR` is
/// set (each cell writes `<dir>/<cell>.json`). The release gate uploads
/// the directory as a workflow artifact, so a failed pre-tag run leaves
/// inspectable evidence rather than only scrollback. Without the env var
/// this is a no-op, so local `cargo test` runs are unaffected.
struct RehearsalReport {
    cell: &'static str,
    started: Instant,
    phases: Vec<serde_json::Value>,
    facts: serde_json::Map<String, serde_json::Value>,
}

impl RehearsalReport {
    fn new(cell: &'static str) -> Self {
        Self {
            cell,
            started: Instant::now(),
            phases: Vec::new(),
            facts: serde_json::Map::new(),
        }
    }

    /// Record a phase transition with elapsed-ms watermark.
    fn phase(&mut self, name: &str) {
        eprintln!("[rehearsal:{}] phase: {name}", self.cell);
        self.phases.push(serde_json::json!({
            "name": name,
            "elapsed_ms": self.started.elapsed().as_millis() as u64,
        }));
    }

    /// Record a named fact (census count, flip outcome, version…).
    fn fact(&mut self, key: &str, value: impl Into<serde_json::Value>) {
        self.facts.insert(key.to_string(), value.into());
    }

    /// Write the cell report. Called on the success path only — a panic
    /// means no report file, which the gate treats as failure evidence in
    /// combination with the captured test output.
    fn finish(mut self) {
        self.phase("complete");
        let Some(dir) = env::var_os("AWA_REHEARSAL_ARTIFACT_DIR") else {
            return;
        };
        let report = serde_json::json!({
            "cell": self.cell,
            "result": "pass",
            "current_version": env!("CARGO_PKG_VERSION"),
            "git_sha": option_env!("GITHUB_SHA"),
            "released_python": env::var("AWA_N_MINUS_ONE_PYTHON").ok(),
            "duration_ms": self.started.elapsed().as_millis() as u64,
            "phases": self.phases,
            "facts": serde_json::Value::Object(self.facts),
        });
        let dir = PathBuf::from(dir);
        std::fs::create_dir_all(&dir).expect("create rehearsal artifact dir");
        let path = dir.join(format!("{}.json", self.cell));
        std::fs::write(
            &path,
            serde_json::to_vec_pretty(&report).expect("serialize report"),
        )
        .expect("write rehearsal report");
        eprintln!(
            "[rehearsal:{}] report written to {}",
            self.cell,
            path.display()
        );
    }
}

fn database_url() -> String {
    env::var("DATABASE_URL")
        .unwrap_or_else(|_| "postgres://postgres:test@localhost:5432/awa_test".to_string())
}

fn workspace_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("manifest dir has parent")
        .to_path_buf()
}

fn released_python() -> PathBuf {
    let path = env::var_os("AWA_N_MINUS_ONE_PYTHON")
        .map(PathBuf::from)
        .expect("AWA_N_MINUS_ONE_PYTHON must name the released-artifact interpreter");
    if path.is_absolute() {
        path
    } else {
        workspace_root().join(path)
    }
}

/// Whether the released artifact is `minimum` or later.
fn released_version_at_least(minimum: [u32; 3]) -> bool {
    let output = std::process::Command::new(released_python())
        .args([
            "-c",
            "import importlib.metadata as m; print(m.version('awa-pg'))",
        ])
        .output()
        .expect("read the released awa-pg version");
    let version = String::from_utf8(output.stdout).expect("version is UTF-8");
    let parts: Vec<u32> = version
        .trim()
        .split('.')
        .map(|part| part.parse().expect("a final release such as 0.6.21"))
        .collect();
    parts.as_slice() >= minimum.as_slice()
}

fn mixed_fleet_helper() -> PathBuf {
    workspace_root().join("awa-python/tests/mixed_fleet_helper.py")
}

async fn pool() -> sqlx::PgPool {
    PgPoolOptions::new()
        .max_connections(30)
        .acquire_timeout(Duration::from_secs(10))
        .connect(&database_url())
        .await
        .expect("connect to upgrade rehearsal database")
}

async fn reset_database(pool: &sqlx::PgPool) {
    sqlx::query("DROP SCHEMA IF EXISTS awa CASCADE")
        .execute(pool)
        .await
        .expect("drop awa schema");
}

#[derive(Debug, Clone, Serialize, Deserialize, JobArgs)]
struct SimpleChaosJob {
    seq: i64,
}

#[derive(Debug, Clone, Serialize, Deserialize, JobArgs)]
struct UpgradeWorkloadJob {
    seq: i64,
    mode: String,
}

/// Runs every designed workload outcome. Each mode maps to exactly one
/// expected terminal `(state, attempt)` pair, asserted at reconciliation.
#[derive(Clone, Default)]
struct WorkloadWorker {
    snoozed: Arc<Mutex<HashSet<i64>>>,
}

#[async_trait]
impl Worker for WorkloadWorker {
    fn kind(&self) -> &'static str {
        "upgrade_workload_job"
    }

    async fn perform(&self, ctx: &JobContext) -> Result<JobResult, JobError> {
        let args: UpgradeWorkloadJob = serde_json::from_value(ctx.job.args.clone())
            .map_err(|err| JobError::terminal(format!("failed to decode workload args: {err}")))?;
        match args.mode.as_str() {
            "complete" => Ok(JobResult::Completed),
            "retry_once" => {
                if ctx.job.attempt == 1 {
                    Ok(JobResult::RetryAfter(Duration::from_millis(100)))
                } else {
                    Ok(JobResult::Completed)
                }
            }
            "fail_terminal" => Err(JobError::terminal("designed terminal failure")),
            // Exhaustion must use the error path: `max_attempts` bounds
            // handler failures, and only failures move a job to the DLQ.
            "exhaust_retries" => Err(JobError::retryable_msg("designed retryable failure")),
            "snooze_once" => {
                if self.snoozed.lock().unwrap().insert(args.seq) {
                    Ok(JobResult::Snooze(Duration::from_millis(100)))
                } else {
                    Ok(JobResult::Completed)
                }
            }
            "cancel_self" => Ok(JobResult::Cancel("designed handler cancellation".into())),
            "callback_then_complete" => {
                if ctx.job.attempt == 1 {
                    let callback = ctx
                        .register_callback(Duration::from_millis(150))
                        .await
                        .map_err(JobError::retryable)?;
                    Ok(JobResult::WaitForCallback(callback))
                } else {
                    Ok(JobResult::Completed)
                }
            }
            "multi_second" => {
                tokio::time::sleep(Duration::from_secs(2)).await;
                Ok(JobResult::Completed)
            }
            other => Err(JobError::terminal(format!(
                "unknown workload mode: {other}"
            ))),
        }
    }
}

#[derive(Clone)]
struct RecordingWorker {
    completed: Arc<Mutex<HashSet<i64>>>,
    delay: Duration,
}

#[async_trait]
impl Worker for RecordingWorker {
    fn kind(&self) -> &'static str {
        "simple_chaos_job"
    }

    async fn perform(&self, ctx: &JobContext) -> Result<JobResult, JobError> {
        let seq = ctx
            .job
            .args
            .get("seq")
            .and_then(serde_json::Value::as_i64)
            .expect("simple_chaos_job args must contain seq");
        tokio::time::sleep(self.delay).await;
        self.completed.lock().unwrap().insert(seq);
        Ok(JobResult::Completed)
    }
}

/// A current-build `simple_chaos_job` handler that records an output on
/// every attempt (ADR-048). Sequence ranges pick the outcome: below
/// `OUTPUT_RETRY_SEQ` completes, `OUTPUT_RETRY_SEQ..OUTPUT_FAIL_SEQ` asks for
/// a later retry, and from `OUTPUT_FAIL_SEQ` fails terminally.
#[derive(Clone)]
struct OutputRecordingWorker {
    completed: Arc<Mutex<HashSet<i64>>>,
    attempted: Arc<Mutex<HashSet<i64>>>,
}

const OUTPUT_RETRY_SEQ: i64 = 1_000;
const OUTPUT_FAIL_SEQ: i64 = 2_000;

fn rehearsal_output(seq: i64) -> serde_json::Value {
    serde_json::json!({ "seq": seq, "by": "current" })
}

#[async_trait]
impl Worker for OutputRecordingWorker {
    fn kind(&self) -> &'static str {
        "simple_chaos_job"
    }

    async fn perform(&self, ctx: &JobContext) -> Result<JobResult, JobError> {
        let seq = ctx
            .job
            .args
            .get("seq")
            .and_then(serde_json::Value::as_i64)
            .expect("simple_chaos_job args must contain seq");
        ctx.set_output(&rehearsal_output(seq))
            .map_err(|err| JobError::terminal(err.to_string()))?;
        tokio::time::sleep(Duration::from_millis(40)).await;
        self.attempted.lock().unwrap().insert(seq);
        if seq >= OUTPUT_FAIL_SEQ {
            return Err(JobError::terminal("designed failure with an output"));
        }
        if seq >= OUTPUT_RETRY_SEQ {
            // Long enough that this runtime shuts down before the retry is
            // due, so the released worker runs the second attempt.
            return Ok(JobResult::RetryAfter(Duration::from_secs(3)));
        }
        self.completed.lock().unwrap().insert(seq);
        Ok(JobResult::Completed)
    }
}

struct ReleasedWorker {
    child: Child,
    started: Arc<Mutex<HashSet<i64>>>,
    /// In completion order. A job that ran twice is in it twice.
    completed: Arc<Mutex<Vec<i64>>>,
    _stdout_reader: tokio::task::JoinHandle<()>,
}

impl ReleasedWorker {
    fn completed(&self) -> HashSet<i64> {
        self.completed.lock().unwrap().iter().copied().collect()
    }

    fn completions(&self) -> usize {
        self.completed.lock().unwrap().len()
    }

    fn started(&self) -> HashSet<i64> {
        self.started.lock().unwrap().clone()
    }

    async fn shutdown(&mut self) {
        let _ = self.child.kill().await;
        let _ = self.child.wait().await;
    }
}

async fn spawn_released_worker(queue: &str) -> ReleasedWorker {
    spawn_released_worker_with(queue, 80, None, false, None).await
}

async fn spawn_released_worker_with(
    queue: &str,
    sleep_ms: u64,
    deadline_duration_ms: Option<u64>,
    schema_already_current: bool,
    queue_rotate_interval: Option<Duration>,
) -> ReleasedWorker {
    spawn_released_worker_with_env(
        queue,
        sleep_ms,
        deadline_duration_ms,
        schema_already_current,
        queue_rotate_interval,
        &[],
    )
    .await
}

/// [`spawn_released_worker_with`] plus extra helper settings, such as
/// `MIXED_MAINTENANCE_LEADER`, `MIXED_HEARTBEAT_STALENESS_MS` and
/// `MIXED_CLAIM_ROTATE_INTERVAL_MS` (see `mixed_fleet_helper.py`).
async fn spawn_released_worker_with_env(
    queue: &str,
    sleep_ms: u64,
    deadline_duration_ms: Option<u64>,
    schema_already_current: bool,
    queue_rotate_interval: Option<Duration>,
    extra_env: &[(&str, &str)],
) -> ReleasedWorker {
    let python = released_python();
    assert!(
        python.exists(),
        "released-artifact interpreter not found at {}",
        python.display()
    );

    let mut command = Command::new(python);
    command
        .arg(mixed_fleet_helper())
        .env("DATABASE_URL", database_url())
        .env("MIXED_QUEUE", queue)
        .env("MIXED_MODE", "worker_simple_chaos_job")
        .env("MIXED_SIMPLE_SLEEP_MS", sleep_ms.to_string())
        .env("MIXED_LEADER_ELECTION_INTERVAL_MS", "100")
        .env("MIXED_QS_SCHEMA", "awa")
        .env("MIXED_TRANSITION_ROLE", "auto")
        .env("PYTHONUNBUFFERED", "1")
        .stdout(Stdio::piped())
        .stderr(Stdio::inherit())
        .kill_on_drop(true);
    if schema_already_current {
        command.env("MIXED_SKIP_MIGRATE", "1");
    }
    if let Some(interval) = queue_rotate_interval {
        command.env(
            "MIXED_QUEUE_ROTATE_INTERVAL_MS",
            interval.as_millis().to_string(),
        );
    }
    if let Some(deadline_duration_ms) = deadline_duration_ms {
        command.env(
            "MIXED_DEADLINE_DURATION_MS",
            deadline_duration_ms.to_string(),
        );
    }
    command.envs(extra_env.iter().copied());

    let mut child = command.spawn().expect("spawn released 0.6 worker");
    let stdout = child.stdout.take().expect("released worker stdout");
    let started = Arc::new(Mutex::new(HashSet::new()));
    let started_reader = started.clone();
    let completed = Arc::new(Mutex::new(Vec::new()));
    let completed_reader = completed.clone();
    let (ready_tx, ready_rx) = oneshot::channel();
    let reader = tokio::spawn(async move {
        let mut ready_tx = Some(ready_tx);
        let mut lines = BufReader::new(stdout).lines();
        while let Ok(Some(line)) = lines.next_line().await {
            eprintln!("[released-0.6] {line}");
            if line.starts_with("READY") {
                if let Some(tx) = ready_tx.take() {
                    let _ = tx.send(());
                }
            }
            if line.starts_with("START") {
                if let Some(seq) = line
                    .split("seq=")
                    .nth(1)
                    .and_then(|value| value.trim().parse::<i64>().ok())
                {
                    started_reader.lock().unwrap().insert(seq);
                }
            }
            if line.starts_with("COMPLETE") {
                if let Some(seq) = line
                    .split("seq=")
                    .nth(1)
                    .and_then(|value| value.trim().parse::<i64>().ok())
                {
                    completed_reader.lock().unwrap().push(seq);
                }
            }
        }
    });

    tokio::time::timeout(Duration::from_secs(30), ready_rx)
        .await
        .expect("released worker did not become ready within 30s")
        .expect("released worker exited before READY");

    ReleasedWorker {
        child,
        started,
        completed,
        _stdout_reader: reader,
    }
}

async fn wait_for_released_start(worker: &ReleasedWorker, seq: i64, timeout: Duration) {
    let start = Instant::now();
    loop {
        if worker.started().contains(&seq) {
            return;
        }
        assert!(
            start.elapsed() < timeout,
            "released worker did not start job seq={seq}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn wait_for_expired_compact_claim(pool: &sqlx::PgPool, job_id: i64, timeout: Duration) {
    let start = Instant::now();
    loop {
        let expired: bool = sqlx::query_scalar(
            r#"
            SELECT EXISTS (
                SELECT 1
                FROM awa.lease_claim_batches AS batches
                CROSS JOIN LATERAL unnest(batches.job_ids) AS items(job_id)
                WHERE items.job_id = $1
                  AND batches.deadline_at < clock_timestamp()
            )
            "#,
        )
        .bind(job_id)
        .fetch_one(pool)
        .await
        .expect("inspect compact deadline claim");
        if expired {
            return;
        }
        assert!(
            start.elapsed() < timeout,
            "released worker did not create an expired compact claim"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// A released worker that migrates at startup, as the helper does, is refused
/// by the newer schema and exits. This says nothing about a released worker
/// that does not migrate: it starts and runs jobs after the flip, but cannot
/// rotate the rings.
async fn assert_released_worker_cannot_migrate(queue: &str) {
    let output = tokio::time::timeout(Duration::from_secs(20), async {
        Command::new(released_python())
            .arg(mixed_fleet_helper())
            .env("DATABASE_URL", database_url())
            .env("MIXED_QUEUE", queue)
            .env("MIXED_MODE", "worker_simple_chaos_job")
            .env("MIXED_QS_SCHEMA", "awa")
            .env("MIXED_TRANSITION_ROLE", "auto")
            .env("PYTHONUNBUFFERED", "1")
            .kill_on_drop(true)
            .output()
            .await
            .expect("run released worker after flip")
    })
    .await
    .expect("released worker stayed alive after ledger-authority flip");

    assert!(
        !output.status.success(),
        "released worker unexpectedly started after ledger-authority flip"
    );
    let refusal = format!(
        "{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
    assert!(
        refusal.contains("schema") || refusal.contains("partition"),
        "released worker must fail loudly when it migrates; output:\n{refusal}"
    );
}

fn current_client(pool: sqlx::PgPool, queue: &str, completed: Arc<Mutex<HashSet<i64>>>) -> Client {
    current_client_with_heartbeat_rescue(pool, queue, completed, Duration::from_millis(100))
}

fn current_client_with_heartbeat_rescue(
    pool: sqlx::PgPool,
    queue: &str,
    completed: Arc<Mutex<HashSet<i64>>>,
    heartbeat_rescue_interval: Duration,
) -> Client {
    current_builder(pool, queue, heartbeat_rescue_interval)
        .register_worker(RecordingWorker {
            completed,
            delay: Duration::from_millis(80),
        })
        .build()
        .expect("build current worker")
}

fn current_builder(
    pool: sqlx::PgPool,
    queue: &str,
    heartbeat_rescue_interval: Duration,
) -> ClientBuilder {
    Client::builder(pool)
        .queue(
            queue,
            QueueConfig {
                max_workers: 2,
                poll_interval: Duration::from_millis(20),
                ..QueueConfig::default()
            },
        )
        .queue_storage(
            QueueStorageConfig {
                schema: "awa".to_string(),
                ..Default::default()
            },
            Duration::from_millis(1_000),
            Duration::from_millis(50),
        )
        .heartbeat_interval(Duration::from_millis(50))
        .promote_interval(Duration::from_millis(50))
        .leader_election_interval(Duration::from_millis(100))
        .leader_check_interval(Duration::from_millis(100))
        // Both fleets heartbeat their claims every 50ms, so silence past the
        // scaled staleness (500ms unscaled) means a dead worker; a hard-killed released worker's in-flight job
        // must be rescued well inside the drain windows below.
        .heartbeat_staleness(ci_timing::scaled_staleness(Duration::from_millis(500)))
        .heartbeat_rescue_interval(heartbeat_rescue_interval)
        .deadline_rescue_interval(Duration::from_millis(100))
}

/// A current-build runtime serving the shared simple queue alongside the
/// full designed-outcome workload queue.
fn workload_client(
    pool: sqlx::PgPool,
    simple_queue: &str,
    workload_queue: &str,
    simple_completed: Arc<Mutex<HashSet<i64>>>,
) -> Client {
    Client::builder(pool)
        .queue(
            simple_queue,
            QueueConfig {
                max_workers: 2,
                poll_interval: Duration::from_millis(20),
                ..QueueConfig::default()
            },
        )
        .queue(
            workload_queue,
            QueueConfig {
                max_workers: 4,
                poll_interval: Duration::from_millis(20),
                // Long enough for every handler, so that no attempt is rescued.
                deadline_duration: ci_timing::scaled_timeout(Duration::from_secs(10)),
                ..QueueConfig::default()
            },
        )
        .queue_storage(
            QueueStorageConfig {
                schema: "awa".to_string(),
                ..Default::default()
            },
            // Rotation must not fire inside this cell: reconciliation loads
            // every job's terminal row back from hot storage at the end, and
            // ring rotation prunes aged done-partitions. The other cells keep
            // the aggressive one-second cadence, so rotation churn during the
            // upgrade window stays covered there.
            Duration::from_secs(600),
            Duration::from_millis(50),
        )
        .heartbeat_interval(Duration::from_millis(50))
        .promote_interval(Duration::from_millis(50))
        .leader_election_interval(Duration::from_millis(100))
        .leader_check_interval(Duration::from_millis(100))
        .heartbeat_staleness(ci_timing::scaled_staleness(Duration::from_millis(500)))
        .heartbeat_rescue_interval(Duration::from_millis(100))
        .deadline_rescue_interval(Duration::from_millis(100))
        .callback_rescue_interval(Duration::from_millis(100))
        .register_worker(RecordingWorker {
            completed: simple_completed,
            delay: Duration::from_millis(80),
        })
        .register_worker(WorkloadWorker::default())
        .build()
        .expect("build workload worker")
}

/// One designed workload job and the exact terminal outcome it must reach.
struct WorkloadExpectation {
    id: i64,
    mode: &'static str,
    state: JobState,
    /// Expected terminal attempt; `None` where the design never claims the
    /// job (admin-cancelled parked work).
    attempt: Option<i64>,
}

/// Insert one batch of every designed workload outcome and record each job's
/// expected terminal `(state, attempt)`. Returns the ids of the parked jobs
/// the caller must admin-cancel.
async fn bank_workload_batch(
    pool: &sqlx::PgPool,
    queue: &str,
    seq_base: i64,
    expectations: &mut Vec<WorkloadExpectation>,
) -> Vec<i64> {
    // (insertion label, handler mode, count, expected state, expected attempt)
    let plan: &[(&'static str, &'static str, i64, JobState, Option<i64>)] = &[
        ("complete", "complete", 3, JobState::Completed, Some(1)),
        ("retry_once", "retry_once", 3, JobState::Completed, Some(2)),
        (
            "fail_terminal",
            "fail_terminal",
            3,
            JobState::Failed,
            Some(1),
        ),
        (
            "exhaust_retries",
            "exhaust_retries",
            3,
            JobState::Failed,
            Some(2),
        ),
        (
            "snooze_once",
            "snooze_once",
            3,
            JobState::Completed,
            Some(1),
        ),
        (
            "cancel_self",
            "cancel_self",
            3,
            JobState::Cancelled,
            Some(1),
        ),
        (
            "callback_then_complete",
            "callback_then_complete",
            3,
            JobState::Completed,
            Some(2),
        ),
        (
            "multi_second",
            "multi_second",
            2,
            JobState::Completed,
            Some(1),
        ),
        ("scheduled", "complete", 3, JobState::Completed, Some(1)),
        ("parked", "complete", 3, JobState::Cancelled, None),
    ];

    let mut parked_ids = Vec::new();
    let mut seq = seq_base;
    for &(label, handler_mode, count, state, attempt) in plan {
        for _ in 0..count {
            seq += 1;
            let mut opts = InsertOpts {
                queue: queue.to_string(),
                ..Default::default()
            };
            match label {
                "exhaust_retries" => opts.max_attempts = 2,
                "scheduled" => opts.run_at = Some(Utc::now() + chrono::Duration::seconds(3)),
                "parked" => opts.run_at = Some(Utc::now() + chrono::Duration::hours(1)),
                _ => {}
            }
            let inserted = insert_with(
                pool,
                &UpgradeWorkloadJob {
                    seq,
                    mode: handler_mode.to_string(),
                },
                opts,
            )
            .await
            .unwrap_or_else(|error| panic!("insert workload job {label}: {error}"));
            if label == "parked" {
                parked_ids.push(inserted.id);
            }
            expectations.push(WorkloadExpectation {
                id: inserted.id,
                mode: label,
                state,
                attempt,
            });
        }
    }
    parked_ids
}

struct Producer {
    running: Arc<AtomicBool>,
    accepted: Arc<Mutex<HashSet<i64>>>,
    handle: tokio::task::JoinHandle<()>,
}

impl Producer {
    async fn stop(self) -> HashSet<i64> {
        self.running.store(false, Ordering::Relaxed);
        self.handle.await.expect("producer task");
        self.accepted.lock().unwrap().clone()
    }
}

fn start_producer(pool: sqlx::PgPool, queue: String) -> Producer {
    let running = Arc::new(AtomicBool::new(true));
    let running_task = running.clone();
    let accepted = Arc::new(Mutex::new(HashSet::new()));
    let accepted_task = accepted.clone();
    let next_seq = Arc::new(AtomicI64::new(0));
    let handle = tokio::spawn(async move {
        while running_task.load(Ordering::Relaxed) {
            let seq = next_seq.fetch_add(1, Ordering::Relaxed);
            match insert_with(
                &pool,
                &SimpleChaosJob { seq },
                InsertOpts {
                    queue: queue.clone(),
                    ..Default::default()
                },
            )
            .await
            {
                Ok(_) => {
                    accepted_task.lock().unwrap().insert(seq);
                }
                Err(error) => {
                    eprintln!("[producer] insert {seq} failed during rollout: {error}");
                }
            }
            tokio::time::sleep(Duration::from_millis(15)).await;
        }
    });

    Producer {
        running,
        accepted,
        handle,
    }
}

async fn wait_for_accepted(producer: &Producer, minimum: usize, timeout: Duration) {
    let start = Instant::now();
    loop {
        if producer.accepted.lock().unwrap().len() >= minimum {
            return;
        }
        assert!(start.elapsed() < timeout, "producer accepted too few jobs");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

async fn schema_version(pool: &sqlx::PgPool) -> i32 {
    sqlx::query_scalar("SELECT max(version)::int FROM awa.schema_version")
        .fetch_one(pool)
        .await
        .expect("read schema version")
}

/// Whether parked slots and compact claim routing are on.
async fn parking_and_routing(pool: &sqlx::PgPool) -> (bool, bool) {
    let enabled = async |table: &str| -> bool {
        let installed: bool = sqlx::query_scalar("SELECT to_regclass($1) IS NOT NULL")
            .bind(table)
            .fetch_one(pool)
            .await
            .unwrap();
        installed
            && sqlx::query_scalar(audited_sql(format!("SELECT enabled FROM {table}")))
                .fetch_one(pool)
                .await
                .unwrap()
    };
    (
        enabled("awa.ring_parking_state").await,
        enabled("awa.claim_route_state").await,
    )
}

async fn ring_cursor_pair(pool: &sqlx::PgPool, ring: &str) -> ((i32, i64), (i32, i64)) {
    let (column_slot, column_generation, ledger_slot, ledger_generation) =
        sqlx::query_as::<_, (i32, i64, i32, i64)>(audited_sql(format!(
            "SELECT state.current_slot, state.generation, ledger.slot, ledger.generation \
         FROM awa.{ring}_ring_state AS state \
         CROSS JOIN LATERAL ( \
             SELECT slot, generation FROM awa.{ring}_ring_rotations \
             ORDER BY generation DESC LIMIT 1 \
         ) AS ledger \
         WHERE state.singleton"
        )))
        .fetch_one(pool)
        .await
        .expect("read ring cursors");
    (
        (column_slot, column_generation),
        (ledger_slot, ledger_generation),
    )
}

async fn wait_for_old_only_rotation(pool: &sqlx::PgPool, timeout: Duration) {
    let start = Instant::now();
    loop {
        for ring in ["queue", "lease", "claim"] {
            let (columns, ledger) = ring_cursor_pair(pool, ring).await;
            if columns.1 > ledger.1 {
                eprintln!(
                    "[upgrade] observed released-only {ring} rotation: columns={columns:?} ledger={ledger:?}"
                );
                return;
            }
        }
        assert!(
            start.elapsed() < timeout,
            "released worker never advanced a compat cursor beyond its shadow ledger"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

async fn wait_for_mixed_fleet(
    old: &ReleasedWorker,
    old_before_migration: usize,
    current: &Arc<Mutex<HashSet<i64>>>,
    current_before_migration: usize,
    timeout: Duration,
) {
    let start = Instant::now();
    loop {
        if old.completed().len() > old_before_migration
            && current.lock().unwrap().len() > current_before_migration
        {
            return;
        }
        assert!(
            start.elapsed() < timeout,
            "both released and current workers must complete jobs after migration"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// Flip ring authority once every pre-flip (NULL `binary_version`) heartbeat
/// is stale, while stamped current heartbeats may remain fresh. Mirrors the
/// operator flow the migrate-first cell proved: refusal is asserted there;
/// these cells assert a live stamped fleet does not block the flip.
///
/// The flip runs under live current traffic by design, so its
/// `claim_ring_slots` writes can lose a deadlock race against a concurrent
/// claim (observed under 2-core contention: SQLSTATE 40P01 at
/// `flip_ring_authority` line 108 vs `claim_ready_runtime`). PostgreSQL
/// detects the cycle and the flip rolls back atomically, so a bounded retry
/// re-runs the whole gate — the same policy `migrations::run` applies at its
/// atomic boundary (#433). Only 40P01 retries; a refusal or any other error
/// still fails the cell.
async fn flip_after_released_heartbeats_stale(pool: &sqlx::PgPool) {
    tokio::time::sleep(Duration::from_secs(1)).await;
    let mut retry = 0;
    let flipped: String = loop {
        match sqlx::query_scalar("SELECT awa.flip_ring_authority($1, FALSE, 0.5)")
            .bind("awa")
            .fetch_one(pool)
            .await
        {
            Ok(authority) => break authority,
            Err(sqlx::Error::Database(database))
                if database.code().as_deref() == Some("40P01") && retry < 5 =>
            {
                retry += 1;
                let delay = Duration::from_millis(50 * (1 << (retry - 1)));
                eprintln!(
                    "[rehearsal] flip lost a deadlock race to live traffic \
                     (retry {retry}/5, backing off {}ms)",
                    delay.as_millis()
                );
                tokio::time::sleep(delay).await;
            }
            Err(error) => panic!("flip after released heartbeats become stale: {error}"),
        }
    };
    assert_eq!(flipped, "ledger");
}

async fn wait_for_drain(
    store: &QueueStorage,
    pool: &sqlx::PgPool,
    queue: &str,
    terminal: usize,
    timeout: Duration,
) {
    let start = Instant::now();
    loop {
        let counts = store
            .queue_counts(pool, queue)
            .await
            .expect("queue counts during upgrade rehearsal");
        if counts.available == 0 && counts.running == 0 && counts.terminal == terminal as i64 {
            return;
        }
        assert!(
            start.elapsed() < timeout,
            "upgrade rehearsal failed to drain: expected={terminal} counts={counts:?}"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "requires a released awa-pg environment"]
async fn test_migrate_first_mixed_fleet_flip_and_fence() {
    let _rehearsal_guard = REHEARSAL_LOCK.lock().await;
    let mut report = RehearsalReport::new("migrate_first_mixed_fleet_flip_and_fence");
    report.phase("start");
    let pool = pool().await;
    reset_database(&pool).await;
    let queue = format!("upgrade_rehearsal_{}", Uuid::new_v4().simple());

    // The released worker owns the initial install, proving the starting
    // schema is the real N-1 artifact's v040 shape.
    let mut old_worker = spawn_released_worker(&queue).await;
    assert_eq!(schema_version(&pool).await, 40);
    let initial_status = storage::status(&pool)
        .await
        .expect("initial storage status");
    assert_eq!(initial_status.state, "active");
    assert_eq!(initial_status.active_engine, "queue_storage");
    report.phase("released_v040_installed");

    let producer = start_producer(pool.clone(), queue.clone());
    wait_for_accepted(&producer, 25, Duration::from_secs(20)).await;
    let old_before_migration = old_worker.completed().len();

    // Apply all current migrations while the released runtime and producer remain live.
    migrations::run(&pool)
        .await
        .expect("current migrations must accept a live released runtime");
    assert_eq!(schema_version(&pool).await, migrations::CURRENT_VERSION);
    assert_eq!(parking_and_routing(&pool).await, (false, false));
    let authority: String =
        sqlx::query_scalar("SELECT authority FROM awa.ring_cursor_authority WHERE singleton")
            .fetch_one(&pool)
            .await
            .expect("read ring authority");
    assert_eq!(authority, "columns");
    report.phase("migrated_to_current_columns_authority");

    let current_completed = Arc::new(Mutex::new(HashSet::new()));
    let current = current_client(pool.clone(), &queue, current_completed.clone());
    current
        .start()
        .await
        .expect("start current worker on current schema");
    wait_for_mixed_fleet(
        &old_worker,
        old_before_migration,
        &current_completed,
        0,
        Duration::from_secs(30),
    )
    .await;
    report.phase("mixed_fleet_both_completing");

    // Leave the released runtime as the only rotator and prove it can advance
    // the authoritative columns after the current worker's last shadow write.
    current.shutdown(Duration::from_secs(5)).await;
    wait_for_old_only_rotation(&pool, Duration::from_secs(30)).await;
    report.phase("released_only_rotation_advanced_columns");

    let accepted = producer.stop().await;
    let store = QueueStorage::new(QueueStorageConfig {
        schema: "awa".to_string(),
        ..Default::default()
    })
    .expect("queue storage");
    wait_for_drain(
        &store,
        &pool,
        &queue,
        accepted.len(),
        Duration::from_secs(60),
    )
    .await;

    old_worker.shutdown().await;
    let final_columns = [
        ("queue", ring_cursor_pair(&pool, "queue").await.0),
        ("lease", ring_cursor_pair(&pool, "lease").await.0),
        ("claim", ring_cursor_pair(&pool, "claim").await.0),
    ];

    let status = storage::ring_authority_status(&pool, "awa")
        .await
        .expect("ring authority status");
    assert!(
        status.blocking_instances >= 1,
        "fresh released runtime must block the flip"
    );
    let refusal = storage::flip_ring_authority(&pool, "awa", false)
        .await
        .expect_err("flip must refuse while the released heartbeat is fresh");
    assert!(refusal.to_string().contains("refusing to flip"));
    report.phase("flip_refused_while_released_heartbeat_fresh");
    report.fact("flip_blocking_instances", status.blocking_instances);

    tokio::time::sleep(Duration::from_secs(1)).await;
    let flipped: String = sqlx::query_scalar("SELECT awa.flip_ring_authority($1, FALSE, 0.5)")
        .bind("awa")
        .fetch_one(&pool)
        .await
        .expect("flip after released heartbeat becomes stale");
    assert_eq!(flipped, "ledger");
    report.phase("authority_flipped");
    report.fact("authority", "ledger");

    for (ring, expected) in final_columns {
        let (_, ledger) = ring_cursor_pair(&pool, ring).await;
        assert_eq!(
            ledger, expected,
            "{ring} ledger must match final compat cursor"
        );
    }

    assert_released_worker_cannot_migrate(&queue).await;
    report.phase("returning_released_artifact_refused_at_migrate");

    let current_after_flip = current_client(pool.clone(), &queue, current_completed.clone());
    current_after_flip
        .start()
        .await
        .expect("current worker must start after flip");
    let mut all_accepted = accepted;
    let first_post_flip = all_accepted.iter().max().copied().unwrap_or(0) + 1;
    for seq in first_post_flip..first_post_flip + 20 {
        insert_with(
            &pool,
            &SimpleChaosJob { seq },
            InsertOpts {
                queue: queue.clone(),
                ..Default::default()
            },
        )
        .await
        .expect("post-flip insert");
        all_accepted.insert(seq);
    }

    wait_for_drain(
        &store,
        &pool,
        &queue,
        all_accepted.len(),
        Duration::from_secs(60),
    )
    .await;
    current_after_flip.shutdown(Duration::from_secs(5)).await;

    let mut observed = old_worker.completed();
    observed.extend(current_completed.lock().unwrap().iter().copied());
    report.fact("accepted", all_accepted.len());
    report.fact("observed", observed.len());
    assert_eq!(
        observed, all_accepted,
        "accepted and observed job sets differ"
    );
    report.phase("reconciled_exact");
    report.finish();
}

/// Migrate-first with a released worker holding a deadline-bound job past its
/// deadline. Released 0.6.12 and older never rescue the expired compact claim
/// (their deadline sweep reads only row-local claims), so the current
/// runtime's deadline rescue closes it once it takes maintenance leadership.
/// From 0.6.13 the released worker drops the overdue handler and its own
/// heartbeat rescue retries the job. Either way the expired attempt must be
/// rescued exactly once, its successor must start only after the released
/// process is gone, and the job must complete on attempt 2. Which runtime
/// rescued is recorded in the report, not asserted.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "requires a released awa-pg environment"]
async fn test_migrate_first_expired_deadline_claim_rescued_once_in_mixed_fleet() {
    let _rehearsal_guard = REHEARSAL_LOCK.lock().await;
    let mut report = RehearsalReport::new("migrate_first_deadline_rescue_handoff");
    report.phase("start");
    let pool = pool().await;
    reset_database(&pool).await;
    let queue = format!("upgrade_deadline_{}", Uuid::new_v4().simple());
    let seq = 1;

    // The released handler sleeps far past its 300ms deadline, so only a
    // rescue can end attempt 1.
    let mut old_worker = spawn_released_worker_with(&queue, 60_000, Some(300), false, None).await;
    assert_eq!(schema_version(&pool).await, 40);

    report.phase("released_v040_installed");
    migrations::run(&pool)
        .await
        .expect("migrate with released deadline worker live");
    assert_eq!(schema_version(&pool).await, migrations::CURRENT_VERSION);
    report.phase("migrated_to_current");

    let inserted = insert_with(
        &pool,
        &SimpleChaosJob { seq },
        InsertOpts {
            queue: queue.clone(),
            ..Default::default()
        },
    )
    .await
    .expect("insert deadline-bound job after migration");
    wait_for_released_start(&old_worker, seq, Duration::from_secs(20)).await;
    wait_for_expired_compact_claim(&pool, inserted.id, Duration::from_secs(10)).await;
    report.phase("compact_claim_expired_under_released_leader");

    let store = QueueStorage::new(QueueStorageConfig {
        schema: "awa".to_string(),
        ..Default::default()
    })
    .expect("queue storage");

    // Current joins as a worker while the released runtime stays leader.
    // Its heartbeat rescue is kept out of the race, so a rescue by current
    // can only come from its deadline sweep after it takes leadership.
    let current_completed = Arc::new(Mutex::new(HashSet::new()));
    let current = current_client_with_heartbeat_rescue(
        pool.clone(),
        &queue,
        current_completed.clone(),
        Duration::from_secs(60),
    );
    current
        .start()
        .await
        .expect("start current maintenance runtime");

    // Give the released fleet time to rescue attempt 1 itself (0.6.13+).
    // Stop as soon as attempt 1 is closed: the retry's backoff (at least 1s)
    // leaves room to remove the released worker before attempt 2 is due.
    let window = Instant::now();
    let closed_under_released = loop {
        let job = store
            .load_job(&pool, inserted.id)
            .await
            .expect("load claim during mixed-version leadership")
            .expect("claim must remain visible during mixed-version leadership");
        if job.state != JobState::Running || job.attempt != 1 {
            assert_eq!(
                (job.state, job.attempt),
                (JobState::Retryable, 1),
                "a released rescue must leave attempt 1 retryable, not start a successor"
            );
            break true;
        }
        if window.elapsed() >= Duration::from_secs(5) {
            break false;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    report.phase("observed_released_leadership_window");

    // Hard-kill the released runtime. Any successor attempt must start after
    // this point, so it never overlaps a released attempt.
    old_worker.shutdown().await;
    let released_gone_at: chrono::DateTime<Utc> = sqlx::query_scalar("SELECT clock_timestamp()")
        .fetch_one(&pool)
        .await
        .expect("read kill timestamp");
    report.phase("released_worker_killed");

    let start = Instant::now();
    loop {
        if current_completed.lock().unwrap().contains(&seq) {
            break;
        }
        assert!(
            start.elapsed() < Duration::from_secs(20),
            "current runtime did not complete the rescued job"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    wait_for_drain(&store, &pool, &queue, 1, Duration::from_secs(20)).await;
    current.shutdown(Duration::from_secs(5)).await;

    let completed = store
        .load_job(&pool, inserted.id)
        .await
        .expect("load rescued terminal job")
        .expect("rescued job must remain visible");
    let errors = completed.errors.clone().unwrap_or_default();
    // Claim closures for this job, row-local and compact, in claim order.
    let closures: Vec<String> = sqlx::query_scalar(
        "SELECT outcome FROM ( \
           SELECT run_lease AS ord, outcome FROM awa.lease_claim_closures WHERE job_id = $1 \
           UNION ALL \
           SELECT c.batch_id, c.outcome FROM awa.lease_claim_batches AS batches \
           CROSS JOIN LATERAL unnest(batches.job_ids, batches.receipt_ids) AS items(job_id, receipt_id) \
           JOIN awa.lease_claim_closure_batches AS c \
             ON c.claim_slot = batches.claim_slot AND items.receipt_id <@ c.receipt_ranges \
           WHERE items.job_id = $1 \
         ) AS closed ORDER BY ord",
    )
    .bind(inserted.id)
    .fetch_all(&pool)
    .await
    .expect("read claim closures");
    eprintln!(
        "[diag] job {} state={:?} attempt={} attempted_at={:?} released_gone_at={released_gone_at} errors={errors:?} closures={closures:?}",
        inserted.id, completed.state, completed.attempt, completed.attempted_at
    );
    assert_eq!(completed.state, JobState::Completed);
    assert_eq!(
        completed.attempt, 2,
        "expired compact claim must be rescued exactly once"
    );
    assert_eq!(
        errors.len(),
        1,
        "exactly one rescue must be recorded against attempt 1: {errors:?}"
    );
    assert_eq!(errors[0]["attempt"], serde_json::json!(1));
    let successor_started = completed
        .attempted_at
        .expect("completed attempt records its start");
    assert!(
        successor_started > released_gone_at,
        "attempt 2 started at {successor_started} while the released worker was live (killed at {released_gone_at})"
    );
    assert!(
        !old_worker.completed().contains(&seq),
        "released worker must not report a completion"
    );
    report.phase("rescued_exactly_once_and_completed");

    let rescue_error = errors[0]["error"].as_str().unwrap_or_default().to_string();
    report.fact("rescued_attempt", 2);
    report.fact(
        "rescued_by",
        if closed_under_released {
            "released_fleet"
        } else {
            "current_leader"
        },
    );
    report.fact("rescue_error", rescue_error);
    report.fact("claim_closures", closures);
    report.finish();
}

/// `application_name` of the current runtime's connections in
/// [`test_compat_rescue_after_released_leader_rotates_claim_ring`], so the
/// cell can tell which runtime's session holds the maintenance leader lock.
const CURRENT_RUNTIME_APPLICATION_NAME: &str = "awa_rehearsal_current";

/// The maintenance leader's session advisory lock key ("AWA_MAIN"), the same
/// in 0.6 and current runtimes. `pg_locks` shows a bigint advisory lock as
/// `classid` (high 32 bits), `objid` (low 32 bits) and `objsubid = 1`.
const MAINTENANCE_LEADER_LOCK_KEY: i64 = 0x4157_415f_4d41_494e;

/// Mirrors awa-model's private `CLAIM_SLOT_PROOF_TTL`: how long rescue
/// trusts a cached proof that a sealed claim slot's claims are all closed.
const CLAIM_SLOT_PROOF_TTL: Duration = Duration::from_secs(30);

async fn pool_named(application_name: &str) -> sqlx::PgPool {
    let options = database_url()
        .parse::<sqlx::postgres::PgConnectOptions>()
        .expect("parse DATABASE_URL")
        .application_name(application_name);
    PgPoolOptions::new()
        .max_connections(30)
        .acquire_timeout(Duration::from_secs(10))
        .connect_with(options)
        .await
        .expect("connect named rehearsal pool")
}

/// The backend holding the maintenance leader lock in this database, and
/// whether it is one of the current runtime's sessions.
async fn maintenance_leader_backend(pool: &sqlx::PgPool) -> Option<(i32, bool)> {
    sqlx::query_as::<_, (i32, bool)>(
        "SELECT locks.pid, activity.application_name IS NOT DISTINCT FROM $3 \
         FROM pg_locks AS locks \
         JOIN pg_stat_activity AS activity ON activity.pid = locks.pid \
         WHERE locks.locktype = 'advisory' AND locks.granted \
           AND locks.database = (SELECT oid FROM pg_database WHERE datname = current_database()) \
           AND locks.classid::bigint = $1 AND locks.objid::bigint = $2 AND locks.objsubid = 1",
    )
    .bind(MAINTENANCE_LEADER_LOCK_KEY >> 32)
    .bind(MAINTENANCE_LEADER_LOCK_KEY & 0xffff_ffff)
    .bind(CURRENT_RUNTIME_APPLICATION_NAME)
    .fetch_optional(pool)
    .await
    .expect("read maintenance leader lock holder")
}

/// Wait until a current (`to_current`) or released runtime holds the
/// maintenance leader lock. While a current runtime holds it and a released
/// one is wanted, terminate the current runtime's lock session: the current
/// runtime keeps its process and its in-memory state, notices the loss
/// within its leader check interval, and re-enters leader election. A
/// released leader is stopped by killing its process instead, as a 0.6
/// leader whose lock session is terminated keeps leading for a while.
async fn move_maintenance_leadership(pool: &sqlx::PgPool, to_current: bool, timeout: Duration) {
    let start = Instant::now();
    loop {
        match maintenance_leader_backend(pool).await {
            Some((_, is_current)) if is_current == to_current => return,
            Some((pid, true)) => {
                sqlx::query("SELECT pg_terminate_backend($1)")
                    .bind(pid)
                    .execute(pool)
                    .await
                    .expect("terminate leader lock session");
            }
            Some((_, false)) | None => {}
        }
        assert!(
            start.elapsed() < timeout,
            "maintenance leadership did not move to the {} runtime",
            if to_current { "current" } else { "released" }
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The claim slot of every claim taken for `job_id`, row-local or compact.
async fn claim_slots_of(pool: &sqlx::PgPool, job_id: i64) -> Vec<i32> {
    sqlx::query_scalar(
        "SELECT claim_slot FROM awa.lease_claims WHERE job_id = $1 \
         UNION ALL \
         SELECT claim_slot FROM awa.lease_claim_batches WHERE $1 = ANY(job_ids)",
    )
    .bind(job_id)
    .fetch_all(pool)
    .await
    .expect("read claim slots")
}

/// Wait until `job_id` leaves `running`, which a killed claimer's job does
/// only through rescue, and return the row; `None` once `timeout` passes.
async fn wait_for_rescue(
    store: &QueueStorage,
    pool: &sqlx::PgPool,
    job_id: i64,
    timeout: Duration,
) -> Option<awa::model::JobRow> {
    let start = Instant::now();
    loop {
        let job = store
            .load_job(pool, job_id)
            .await
            .expect("load claimed job")
            .expect("claimed job must remain visible");
        if job.state != JobState::Running {
            return Some(job);
        }
        if start.elapsed() >= timeout {
            return None;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Wait until the claim ring's compat cursor satisfies `done`, and return it.
async fn wait_for_claim_cursor(
    pool: &sqlx::PgPool,
    what: &str,
    timeout: Duration,
    done: impl Fn((i32, i64)) -> bool,
) -> (i32, i64) {
    let start = Instant::now();
    loop {
        let (columns, _) = ring_cursor_pair(pool, "claim").await;
        if done(columns) {
            return columns;
        }
        assert!(
            start.elapsed() < timeout,
            "claim ring never {what}: cursor {columns:?}"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Compat claim-slot proofs across a released leader's claim rotations
/// (#906). Rescue caches a proof that a sealed claim slot's claims are all
/// closed on its `QueueStorage`, keyed by the slot's generation, for up to
/// `CLAIM_SLOT_PROOF_TTL`. A released 0.6 rotator advances only
/// `claim_ring_state`, so a key read from `claim_ring_slots.generation`
/// stayed frozen while 0.6 rotated the ring into a slot and out again, and
/// rescue skipped a dead claim taken there until the proof expired.
///
/// The current runtime leads first and proves the sealed slots closed. It
/// loses leadership without restarting, so its proof cache survives, and a
/// released runtime leads. The released leader rotates the claim ring into a
/// slot, a released claimer takes a claim there and is killed, and the
/// released leader rotates past the slot. Leadership returns to the same
/// current process, which must rescue the dead claim well before any proof
/// it made could expire. Every runtime here is a real binary: the 0.6
/// rotation is the released artifact's own, not SQL that emulates it.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "requires a released awa-pg environment"]
async fn test_compat_rescue_after_released_leader_rotates_claim_ring() {
    const CANARY_SEQ: i64 = 900_001;
    const DOOMED_SEQ: i64 = 900_002;
    let _rehearsal_guard = REHEARSAL_LOCK.lock().await;
    let mut report = RehearsalReport::new("compat_rescue_after_released_leader_rotates_claim_ring");
    report.phase("start");
    let pool = pool().await;
    reset_database(&pool).await;
    let run_id = Uuid::new_v4().simple().to_string();
    let traffic_queue = format!("upgrade_proof_traffic_{run_id}");
    let leader_queue = format!("upgrade_proof_leader_{run_id}");
    let canary_queue = format!("upgrade_proof_canary_{run_id}");
    let doomed_queue = format!("upgrade_proof_doomed_{run_id}");
    let leadership_timeout = ci_timing::scaled_timeout(Duration::from_secs(15));

    // A released runtime installs v040 and leads while the migration runs.
    // Its own queue never gets a job.
    let mut released_installer = spawn_released_worker(&leader_queue).await;
    assert_eq!(schema_version(&pool).await, 40);
    migrations::run(&pool)
        .await
        .expect("current migrations must accept a live released runtime");
    assert_eq!(schema_version(&pool).await, migrations::CURRENT_VERSION);
    let authority: String =
        sqlx::query_scalar("SELECT authority FROM awa.ring_cursor_authority WHERE singleton")
            .fetch_one(&pool)
            .await
            .expect("read ring authority");
    assert_eq!(authority, "columns");
    report.phase("migrated_to_current_columns_authority");

    // Released claimers that never lead. Their handlers outlast the cell, so
    // only a kill ends their claims.
    let claimer_env: &[(&str, &str)] = &[("MIXED_MAINTENANCE_LEADER", "0")];
    let mut canary_claimer =
        spawn_released_worker_with_env(&canary_queue, 600_000, None, true, None, claimer_env).await;
    let mut doomed_claimer =
        spawn_released_worker_with_env(&doomed_queue, 600_000, None, true, None, claimer_env).await;

    // The current runtime rescues every 100ms with a short staleness. Its
    // claim rotation never fires, so every claim-ring rotation in this cell
    // is the released leader's.
    let store = QueueStorage::new(QueueStorageConfig {
        schema: "awa".to_string(),
        ..Default::default()
    })
    .expect("queue storage");
    let current_completed = Arc::new(Mutex::new(HashSet::new()));
    let current = current_builder(
        pool_named(CURRENT_RUNTIME_APPLICATION_NAME).await,
        &traffic_queue,
        Duration::from_millis(100),
    )
    .claim_rotate_interval(Duration::from_secs(600))
    .register_worker(RecordingWorker {
        completed: current_completed.clone(),
        delay: Duration::from_millis(80),
    })
    .build()
    .expect("build current runtime");
    // The current runtime proves claim slots only while it leads, so none of
    // its proofs is older than this.
    let current_started = Instant::now();
    current.start().await.expect("start current runtime");
    // Stop the installer to hand leadership over: a 0.6 leader whose lock
    // session is terminated does not notice promptly and keeps rotating.
    released_installer.shutdown().await;
    move_maintenance_leadership(&pool, true, leadership_timeout).await;
    let (claim_at_current_lead, ledger_at_current_lead) = ring_cursor_pair(&pool, "claim").await;
    report.phase("current_runtime_leads");

    // The released runtime that leads later waits as a follower. Its
    // staleness outlasts the cell, so it never rescues: only the current
    // runtime can rescue the dead claim.
    let mut released_leader = spawn_released_worker_with_env(
        &leader_queue,
        80,
        None,
        true,
        None,
        &[
            ("MIXED_HEARTBEAT_STALENESS_MS", "600000"),
            ("MIXED_CLAIM_ROTATE_INTERVAL_MS", "500"),
        ],
    )
    .await;

    // Traffic in the current claim slot keeps the claim ring active, so the
    // released leader's rotate_claims_if_active does not skip it later.
    let mut accepted = HashSet::new();
    for seq in 0..10 {
        insert_with(
            &pool,
            &SimpleChaosJob { seq },
            InsertOpts {
                queue: traffic_queue.clone(),
                ..Default::default()
            },
        )
        .await
        .expect("insert traffic");
        accepted.insert(seq);
    }
    let start = Instant::now();
    while *current_completed.lock().unwrap() != accepted {
        assert!(
            start.elapsed() < ci_timing::scaled_timeout(Duration::from_secs(20)),
            "current runtime did not complete the traffic"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // A released claim killed under the current leader must be rescued. That
    // shows the leader's rescue passes run, and each pass first proves the
    // sealed claim slots closed: they are empty, as the ring has not left
    // its current slot.
    let canary = insert_with(
        &pool,
        &SimpleChaosJob { seq: CANARY_SEQ },
        InsertOpts {
            queue: canary_queue.clone(),
            ..Default::default()
        },
    )
    .await
    .expect("insert canary");
    wait_for_released_start(&canary_claimer, CANARY_SEQ, Duration::from_secs(20)).await;
    canary_claimer.shutdown().await;
    let canary_rescued = wait_for_rescue(
        &store,
        &pool,
        canary.id,
        ci_timing::scaled_timeout(Duration::from_secs(15)),
    )
    .await
    .expect("current leader did not rescue the canary claim");
    assert_eq!(canary_rescued.attempt, 1);
    let (claim_before_handoff, ledger_before_handoff) = ring_cursor_pair(&pool, "claim").await;
    assert_eq!(
        (claim_before_handoff, ledger_before_handoff),
        (claim_at_current_lead, ledger_at_current_lead),
        "the current runtime must not rotate the claim ring"
    );
    report.fact("claim_cursor_under_current", claim_before_handoff.0);
    report.phase("current_leader_rescue_ran");

    // Take leadership from the current runtime without restarting it: kill
    // its lock session until the released leader wins the election.
    move_maintenance_leadership(&pool, false, leadership_timeout).await;
    report.phase("released_runtime_leads");

    // The released leader rotates the claim ring into a new slot, and only
    // then does a released claimer take a claim, which lands in that slot.
    let rotation_timeout = ci_timing::scaled_timeout(Duration::from_secs(10));
    wait_for_claim_cursor(
        &pool,
        "rotated under the released leader",
        rotation_timeout,
        |c| c.1 > claim_before_handoff.1,
    )
    .await;
    let doomed = insert_with(
        &pool,
        &SimpleChaosJob { seq: DOOMED_SEQ },
        InsertOpts {
            queue: doomed_queue.clone(),
            ..Default::default()
        },
    )
    .await
    .expect("insert doomed job");
    wait_for_released_start(&doomed_claimer, DOOMED_SEQ, Duration::from_secs(20)).await;
    doomed_claimer.shutdown().await;
    let killed_cursor = ring_cursor_pair(&pool, "claim").await.0;
    let doomed_slots = claim_slots_of(&pool, doomed.id).await;
    assert_eq!(doomed_slots.len(), 1, "one claim for the doomed job");
    let doomed_slot = doomed_slots[0];
    let slot_count = store.claim_slot_count() as i32;
    let doomed_slot_generation =
        killed_cursor.1 - i64::from((killed_cursor.0 - doomed_slot).rem_euclid(slot_count));
    assert!(
        doomed_slot_generation > claim_before_handoff.1,
        "the dead claim's slot {doomed_slot} must be one the released leader opened \
         (opened at generation {doomed_slot_generation}, handoff at {claim_before_handoff:?})"
    );
    assert!(
        doomed_slot_generation < claim_before_handoff.1 + i64::from(slot_count),
        "the claim ring wrapped before the claim, so the current leader may never \
         have proven slot {doomed_slot} closed"
    );
    report.phase("released_claimer_killed_in_released_slot");

    // The released leader rotates past the dead claim's slot, sealing it.
    let sealed_cursor = wait_for_claim_cursor(
        &pool,
        "rotated past the dead claim's slot",
        rotation_timeout,
        |c| c.1 > killed_cursor.1 && c.0 != doomed_slot,
    )
    .await;
    let (_, ledger_after_released) = ring_cursor_pair(&pool, "claim").await;
    assert_eq!(
        ledger_after_released, ledger_before_handoff,
        "no current runtime rotated the claim ring under the released leader"
    );
    assert!(
        sealed_cursor.1 > ledger_after_released.1,
        "claim_ring_state must show the released leader's rotations"
    );
    let (_, leader_is_current) = maintenance_leader_backend(&pool)
        .await
        .expect("a runtime holds maintenance leadership");
    assert!(
        !leader_is_current,
        "the released runtime must lead while it rotates"
    );
    let still_open = store
        .load_job(&pool, doomed.id)
        .await
        .expect("load doomed job")
        .expect("doomed job visible");
    assert_eq!(
        (still_open.state, still_open.attempt),
        (JobState::Running, 1),
        "nothing may rescue the dead claim before the current runtime leads again"
    );
    report.fact("dead_claim_slot", doomed_slot);
    report.fact("dead_claim_slot_generation", doomed_slot_generation);
    report.fact("claim_cursor_when_sealed", serde_json::json!(sealed_cursor));
    report.fact("claim_ledger_generation", ledger_after_released.1);
    report.phase("released_leader_sealed_dead_claim_slot");

    // Hand leadership back to the same current process.
    released_leader.shutdown().await;
    move_maintenance_leadership(&pool, true, leadership_timeout).await;
    let handback = Instant::now();
    report.phase("current_runtime_leads_again");

    // A fresh proof finds the dead claim within a few rescue passes after
    // its staleness. A cached proof of the slot made while the current
    // runtime first led would hide it until at least `current_started +
    // CLAIM_SLOT_PROOF_TTL`, so the bound must end before that to tell the
    // two apart.
    let bound = ci_timing::scaled_timeout(Duration::from_secs(3));
    let since_start = handback.duration_since(current_started);
    assert!(
        since_start + bound < CLAIM_SLOT_PROOF_TTL,
        "leadership returned {since_start:?} after the current runtime started; with a \
         {bound:?} bound the cell can no longer tell a fresh proof from an expired one"
    );
    let rescued = wait_for_rescue(&store, &pool, doomed.id, bound).await;
    let rescue_latency = handback.elapsed();
    let Some(rescued) = rescued else {
        panic!(
            "the current runtime did not rescue the dead claim in sealed slot {doomed_slot} \
             within {bound:?} of leading again; a proof cached before the released leader \
             rotated through the slot is hiding it"
        );
    };
    assert_eq!(rescued.attempt, 1);
    report.fact("bound_ms", bound.as_millis() as u64);
    report.fact("handback_after_start_ms", since_start.as_millis() as u64);
    report.fact("rescue_latency_ms", rescue_latency.as_millis() as u64);
    report.phase("current_runtime_rescued_dead_claim");

    // The rescued job completes exactly once, on a fresh released claimer.
    let mut finisher =
        spawn_released_worker_with_env(&doomed_queue, 80, None, true, None, claimer_env).await;
    let finished = wait_for_job_states(
        &store,
        &pool,
        &[doomed.id],
        JobState::Completed,
        ci_timing::scaled_timeout(Duration::from_secs(30)),
    )
    .await
    .remove(0);
    finisher.shutdown().await;
    current.shutdown(Duration::from_secs(5)).await;
    let errors = finished.errors.clone().unwrap_or_default();
    assert_eq!(
        finished.attempt, 2,
        "the dead claim must be rescued exactly once"
    );
    assert_eq!(errors.len(), 1, "one rescue recorded: {errors:?}");
    assert!(
        !doomed_claimer.completed().contains(&DOOMED_SEQ),
        "the killed claimer must not complete"
    );
    assert_eq!(finisher.completed(), HashSet::from([DOOMED_SEQ]));
    let observed = current_completed.lock().unwrap().clone();
    assert_eq!(observed, accepted, "accepted and observed traffic differ");
    report.fact("traffic_accepted", accepted.len());
    report.phase("reconciled_exact");
    report.finish();
}

/// Binary-first upgrade order: the current binary is deployed before
/// the current migrations apply. The current runtime requires relations they
/// add, so on the released artifact's v040 schema it must refuse startup
/// loudly — naming pending migrations, not silently degrading — while the
/// released fleet keeps draining traffic. The roll completes only after the
/// migration lands; the released worker is then hard-killed (SIGKILL)
/// mid-traffic, and the current fleet must rescue its in-flight work.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "requires a released awa-pg environment"]
async fn test_binary_first_current_refuses_v040_then_rolls_after_migration() {
    let _rehearsal_guard = REHEARSAL_LOCK.lock().await;
    let mut report = RehearsalReport::new("binary_first_refusal_then_roll");
    report.phase("start");
    let pool = pool().await;
    reset_database(&pool).await;
    let queue = format!("upgrade_binary_first_{}", Uuid::new_v4().simple());

    // The released artifact owns the install, proving the starting schema is
    // the real N-1 artifact's v040 shape, and banks a completion baseline.
    let mut old_worker = spawn_released_worker(&queue).await;
    assert_eq!(schema_version(&pool).await, 40);

    let producer = start_producer(pool.clone(), queue.clone());
    wait_for_accepted(&producer, 25, Duration::from_secs(20)).await;

    // A current runtime deployed before the migration must fail closed with
    // operator guidance, not claim work against relations that don't exist.
    let refused_completions = Arc::new(Mutex::new(HashSet::new()));
    let refused = current_client(pool.clone(), &queue, refused_completions.clone());
    let refusal = refused
        .start()
        .await
        .expect_err("current runtime must refuse to start on a v040 schema");
    let refusal_message = refusal.to_string();
    assert!(
        refusal_message.contains("awa migrate"),
        "startup refusal must direct the operator to pending migrations: {refusal_message}"
    );
    assert!(
        refused_completions.lock().unwrap().is_empty(),
        "a refused runtime must not complete any work"
    );
    report.phase("current_refused_on_v040");

    // The released fleet alone must keep draining traffic while the current
    // deployment is refused.
    let old_during_refusal = old_worker.completed().len();
    let refusal_window = Instant::now();
    loop {
        if old_worker.completed().len() > old_during_refusal + 10 {
            break;
        }
        assert!(
            refusal_window.elapsed() < Duration::from_secs(30),
            "released fleet must keep completing while the current deployment is refused"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let old_before_migration = old_worker.completed().len();
    migrations::run(&pool)
        .await
        .expect("migration must apply with the released fleet live");
    assert_eq!(schema_version(&pool).await, migrations::CURRENT_VERSION);
    let authority: String =
        sqlx::query_scalar("SELECT authority FROM awa.ring_cursor_authority WHERE singleton")
            .fetch_one(&pool)
            .await
            .expect("read ring authority");
    assert_eq!(authority, "columns");
    report.phase("migrated_with_released_fleet_live");

    // The roll now completes: the same binary that was refused on v040 must
    // start unaided and join the released fleet.
    let current_completed = Arc::new(Mutex::new(HashSet::new()));
    let current = current_client(pool.clone(), &queue, current_completed.clone());
    current
        .start()
        .await
        .expect("current worker must start once the migration has applied");
    wait_for_mixed_fleet(
        &old_worker,
        old_before_migration,
        &current_completed,
        0,
        Duration::from_secs(30),
    )
    .await;
    report.phase("roll_completed_unaided_mixed_fleet");

    // Retire the released fleet the adversarial way: SIGKILL mid-traffic.
    // Any in-flight released claim must be rescued by the current fleet for
    // the exact drain below to hold.
    old_worker.shutdown().await;

    let accepted = producer.stop().await;
    let store = QueueStorage::new(QueueStorageConfig {
        schema: "awa".to_string(),
        ..Default::default()
    })
    .expect("queue storage");
    wait_for_drain(
        &store,
        &pool,
        &queue,
        accepted.len(),
        Duration::from_secs(60),
    )
    .await;

    // Flip while the stamped current fleet stays live: only fresh NULL
    // binary_version heartbeats (pre-flip binaries) may block the flip.
    report.phase("released_fleet_hard_killed");
    flip_after_released_heartbeats_stale(&pool).await;
    report.phase("authority_flipped_with_stamped_fleet_live");

    assert_released_worker_cannot_migrate(&queue).await;
    report.phase("returning_released_artifact_refused_at_migrate");

    // The same current runtime keeps operating across the flip, with no
    // restart, and drains post-flip traffic in ledger authority.
    let mut all_accepted = accepted;
    let first_post_flip = all_accepted.iter().max().copied().unwrap_or(0) + 1;
    for seq in first_post_flip..first_post_flip + 20 {
        insert_with(
            &pool,
            &SimpleChaosJob { seq },
            InsertOpts {
                queue: queue.clone(),
                ..Default::default()
            },
        )
        .await
        .expect("post-flip insert");
        all_accepted.insert(seq);
    }
    wait_for_drain(
        &store,
        &pool,
        &queue,
        all_accepted.len(),
        Duration::from_secs(60),
    )
    .await;
    current.shutdown(Duration::from_secs(5)).await;

    let mut observed = old_worker.completed();
    observed.extend(current_completed.lock().unwrap().iter().copied());
    report.fact("accepted", all_accepted.len());
    report.fact("observed", observed.len());
    assert_eq!(
        observed, all_accepted,
        "accepted and observed job sets differ"
    );
    report.phase("reconciled_exact");
    report.finish();
}

// Sequence numbers of the jobs that the current version leaves to the released
// one in `test_rollback_to_released_fleet`. The producer's start at zero.
const LEFT_SCHEDULED: i64 = 1_000_000;
const LEFT_RETRYABLE: i64 = 1_000_001;
const LEFT_RUNNING: i64 = 1_000_002;
const LEFT_WAITING: i64 = 1_000_003;

/// Completes a job, except those that a rollback has to find unfinished.
struct LeavesWorkBehind {
    completed: Arc<Mutex<Vec<i64>>>,
}

#[async_trait]
impl Worker for LeavesWorkBehind {
    fn kind(&self) -> &'static str {
        "simple_chaos_job"
    }

    async fn perform(&self, ctx: &JobContext) -> Result<JobResult, JobError> {
        let args: SimpleChaosJob = serde_json::from_value(ctx.job.args.clone()).unwrap();
        match args.seq {
            LEFT_RETRYABLE => Ok(JobResult::RetryAfter(Duration::from_secs(8))),
            LEFT_RUNNING => std::future::pending().await,
            LEFT_WAITING => {
                let callback = ctx
                    .register_callback(Duration::from_secs(8))
                    .await
                    .map_err(JobError::retryable)?;
                Ok(JobResult::WaitForCallback(callback))
            }
            seq => {
                self.completed.lock().unwrap().push(seq);
                Ok(JobResult::Completed)
            }
        }
    }
}

/// The rollback that the upgrade guide offers while `authority=columns`: only
/// current workers are left, they die, and the released version takes over on
/// the migrated schema. It finds jobs that the current version scheduled, set
/// to retry, left running and left waiting for a callback, and finishes each
/// one. It also leads maintenance until the queue ring has gone round. The
/// upgrade is then repeated and carried through the flip.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "requires a released awa-pg environment"]
async fn test_rollback_to_released_fleet() {
    let _rehearsal_guard = REHEARSAL_LOCK.lock().await;
    let mut report = RehearsalReport::new("rollback_to_released_fleet");
    report.phase("start");
    let pool = pool().await;
    reset_database(&pool).await;
    let queue = format!("rollback_{}", Uuid::new_v4().simple());

    let mut before = spawn_released_worker_with(&queue, 5, None, false, None).await;
    assert_eq!(schema_version(&pool).await, 40);
    let producer = start_producer(pool.clone(), queue.clone());
    wait_for_accepted(
        &producer,
        25,
        ci_timing::scaled_timeout(Duration::from_secs(20)),
    )
    .await;
    migrations::run(&pool).await.expect("migrate to current");

    let current_completed = Arc::new(Mutex::new(Vec::new()));
    // A runtime of its own, so that shutting it down stops the workers where
    // they stand, as a killed process does.
    let process = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    process.spawn({
        let queue = queue.clone();
        let completed = current_completed.clone();
        async move {
            let client = current_builder(self::pool().await, &queue, Duration::from_millis(100))
                .ring_authority_auto_flip(false)
                .register_worker(LeavesWorkBehind { completed })
                .build()
                .unwrap();
            client.start().await.expect("start the current worker");
            std::future::pending::<()>().await;
        }
    });
    let start = Instant::now();
    while current_completed.lock().unwrap().is_empty() {
        assert!(start.elapsed() < ci_timing::scaled_timeout(Duration::from_secs(30)));
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    before.shutdown().await;
    report.phase("only_current_workers_left");

    let mut ids = HashMap::new();
    for seq in [LEFT_SCHEDULED, LEFT_RETRYABLE, LEFT_RUNNING, LEFT_WAITING] {
        let opts = InsertOpts {
            queue: queue.clone(),
            run_at: (seq == LEFT_SCHEDULED).then(|| Utc::now() + chrono::Duration::seconds(8)),
            ..Default::default()
        };
        let job = insert_with(&pool, &SimpleChaosJob { seq }, opts)
            .await
            .unwrap();
        ids.insert(seq, job.id);
    }
    let designed = [
        (LEFT_SCHEDULED, JobState::Scheduled),
        (LEFT_RETRYABLE, JobState::Retryable),
        (LEFT_RUNNING, JobState::Running),
        (LEFT_WAITING, JobState::WaitingExternal),
    ];
    for (seq, state) in designed {
        let start = Instant::now();
        while admin::get_job(&pool, ids[&seq]).await.unwrap().state != state {
            assert!(
                start.elapsed() < ci_timing::scaled_timeout(Duration::from_secs(20)),
                "{seq}: {state}"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
    let completed_before_kill = current_completed.lock().unwrap().len();
    process.shutdown_background();
    report.phase("current_workers_killed");

    // A deployment that runs its migrations first can't start on the newer
    // schema. One that skips them can.
    assert_released_worker_cannot_migrate(&queue).await;
    assert_eq!(schema_version(&pool).await, migrations::CURRENT_VERSION);
    let status = storage::ring_authority_status(&pool, "awa").await.unwrap();
    assert_eq!(status.authority, "columns");
    let generation = ring_cursor_pair(&pool, "queue").await.0 .1;
    let mut rolled_back =
        spawn_released_worker_with(&queue, 5, None, true, Some(Duration::from_millis(200))).await;
    for (seq, _) in designed {
        let start = Instant::now();
        while !rolled_back.completed().contains(&seq) {
            assert!(
                start.elapsed() < ci_timing::scaled_timeout(Duration::from_secs(90)),
                "the released worker never completed {seq}"
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
    report.phase("released_fleet_finished_jobs_of_the_current_one");

    // The ring reaches a slot again only after its leader has pruned it.
    let slots: i32 = sqlx::query_scalar("SELECT slot_count FROM awa.queue_ring_state")
        .fetch_one(&pool)
        .await
        .unwrap();
    let start = Instant::now();
    loop {
        let reached = ring_cursor_pair(&pool, "queue").await.0 .1;
        if reached > generation + i64::from(slots) + 1 {
            break;
        }
        assert!(
            start.elapsed() < ci_timing::scaled_timeout(Duration::from_secs(90)),
            "the queue ring stopped at generation {reached}, from {generation}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    report.phase("queue_ring_wrapped_under_the_released_leader");

    let mut accepted = producer.stop().await;
    accepted.extend([LEFT_SCHEDULED, LEFT_RETRYABLE, LEFT_RUNNING, LEFT_WAITING]);
    let store = QueueStorage::new(QueueStorageConfig::default()).unwrap();
    let timeout = ci_timing::scaled_timeout(Duration::from_secs(60));
    wait_for_drain(&store, &pool, &queue, accepted.len(), timeout).await;
    rolled_back.shutdown().await;
    report.phase("drained_after_rollback");

    let again_completed = Arc::new(Mutex::new(HashSet::new()));
    let again = current_client(pool.clone(), &queue, again_completed.clone());
    again.start().await.expect("upgrade again");
    flip_after_released_heartbeats_stale(&pool).await;
    let after: HashSet<i64> = (1..=20).map(|n| 2_000_000 + n).collect();
    for &seq in &after {
        let opts = InsertOpts {
            queue: queue.clone(),
            ..Default::default()
        };
        insert_with(&pool, &SimpleChaosJob { seq }, opts)
            .await
            .unwrap();
    }
    let total = accepted.len() + after.len();
    wait_for_drain(&store, &pool, &queue, total, timeout).await;
    again.shutdown(Duration::from_secs(5)).await;
    assert_eq!(*again_completed.lock().unwrap(), after);
    report.phase("upgraded_again_and_flipped");

    // A worker killed between a job's end and its completion leaves that job
    // to run once more. Nothing else may run twice. The first released worker
    // has one job at a time, the current one two.
    let current_runs = current_completed.lock().unwrap().clone();
    let by_current: HashSet<i64> = current_runs.iter().copied().collect();
    let by_before = before.completed();
    let by_rolled_back = rolled_back.completed();
    assert_eq!(before.completions(), by_before.len());
    assert_eq!(current_runs.len(), by_current.len());
    assert_eq!(rolled_back.completions(), by_rolled_back.len());
    let runs = by_before.len() + by_current.len() + by_rolled_back.len();
    let all: HashSet<i64> = by_before
        .iter()
        .chain(&by_current)
        .chain(&by_rolled_back)
        .copied()
        .collect();
    assert_eq!(all, accepted);
    assert!(runs - all.len() <= 3, "{} second runs", runs - all.len());
    report.fact("completed_by_current", completed_before_kill);
    report.fact("completed_after_rollback", by_rolled_back.len());
    report.phase("reconciled_exact");
    report.finish();
}

/// Migrate-first upgrade under the full designed-outcome workload: a backlog
/// banked on the released artifact's v040 schema covers normal completions,
/// controlled retries, terminal and exhausted failures, snoozes, handler and
/// admin cancellations, callback waits, future-scheduled work and
/// multi-second jobs, all with a deadline; cron fires before and after
/// the authority flip. Simple traffic keeps flowing on a shared queue and the
/// released worker is hard-killed mid-window. Reconciliation loads every
/// workload job from the discrete storage tables and requires its exact
/// designed terminal state and attempt, and the DLQ to hold exactly the
/// designed failures.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "requires a released awa-pg environment"]
async fn test_migrate_first_full_workload_reconciles_designed_outcomes() {
    let _rehearsal_guard = REHEARSAL_LOCK.lock().await;
    let mut report = RehearsalReport::new("migrate_first_full_workload");
    report.phase("start");
    let pool = pool().await;
    reset_database(&pool).await;
    let run_id = Uuid::new_v4().simple().to_string();
    let queue = format!("upgrade_workload_simple_{run_id}");
    let workload_queue = format!("upgrade_workload_outcomes_{run_id}");

    let mut old_worker = spawn_released_worker(&queue).await;
    assert_eq!(schema_version(&pool).await, 40);

    let producer = start_producer(pool.clone(), queue.clone());
    wait_for_accepted(&producer, 25, Duration::from_secs(20)).await;
    let old_before_migration = old_worker.completed().len();

    // Bank the full designed backlog on the real v040 schema. Nothing serves
    // the workload queue yet, so every one of these jobs crosses the
    // migration boundary in a pre-terminal state.
    let mut expectations = Vec::new();
    let pre_flip_parked = bank_workload_batch(&pool, &workload_queue, 0, &mut expectations).await;

    report.phase("workload_banked_on_v040");
    migrations::run(&pool)
        .await
        .expect("migration must apply with the released fleet and banked backlog live");
    assert_eq!(schema_version(&pool).await, migrations::CURRENT_VERSION);

    let simple_completed = Arc::new(Mutex::new(HashSet::new()));
    let current = workload_client(
        pool.clone(),
        &queue,
        &workload_queue,
        simple_completed.clone(),
    );
    current
        .start()
        .await
        .expect("start current workload runtime on current schema");
    wait_for_mixed_fleet(
        &old_worker,
        old_before_migration,
        &simple_completed,
        0,
        Duration::from_secs(30),
    )
    .await;
    report.phase("migrated_mixed_fleet_completing");

    // Cron work fires while both fleets are live, before any flip. The
    // schedule itself must never fire on its own — the test wants exactly
    // the two explicit trigger_cron_job() calls below and nothing else.
    // `*/5 * * * *` looks inert but can coincide with a real wall-clock
    // boundary on a slow/contended run, and the periodic dispatcher fires
    // independently of manual triggers, producing an uncounted third
    // completion that overshoots `expectations` by one. Registering and
    // pausing in the same transaction closes the window entirely: the
    // periodic dispatcher only ever observes the committed (paused) row,
    // never an intermediate unpaused one. trigger_cron_job() keeps working
    // on a paused schedule by design ("manual trigger is an explicit
    // operator action"), so the two intentional fires are unaffected.
    let cron_name = format!("upgrade_rehearsal_cron_{run_id}");
    let cron_job = PeriodicJob::builder(cron_name.clone(), "*/5 * * * *")
        .queue(workload_queue.clone())
        .build(&UpgradeWorkloadJob {
            seq: -1,
            mode: "complete".to_string(),
        })
        .expect("build cron job");
    let mut cron_setup_tx = pool.begin().await.expect("begin cron registration");
    upsert_cron_job(cron_setup_tx.as_mut(), &cron_job)
        .await
        .expect("upsert cron job");
    pause_cron_job(cron_setup_tx.as_mut(), &cron_name, Some("rehearsal-test"))
        .await
        .expect("pause cron schedule so only explicit triggers fire it");
    cron_setup_tx
        .commit()
        .await
        .expect("commit paused cron registration");
    let pre_flip_fire = trigger_cron_job(&pool, &cron_name)
        .await
        .expect("trigger cron before flip");
    expectations.push(WorkloadExpectation {
        id: pre_flip_fire.id,
        mode: "cron",
        state: JobState::Completed,
        attempt: Some(1),
    });

    // Admin cancellation must terminate parked scheduled work exactly once.
    for job_id in pre_flip_parked {
        let cancelled = admin::cancel(&pool, job_id)
            .await
            .expect("admin cancel parked job")
            .expect("parked job must exist when cancelled");
        assert_eq!(cancelled.state, JobState::Cancelled);
    }

    // Hard-kill the released worker mid-traffic; its in-flight simple job
    // must be rescued by the current fleet for the exact drains below.
    old_worker.shutdown().await;

    let accepted = producer.stop().await;
    let store = QueueStorage::new(QueueStorageConfig {
        schema: "awa".to_string(),
        ..Default::default()
    })
    .expect("queue storage");
    wait_for_drain(
        &store,
        &pool,
        &queue,
        accepted.len(),
        Duration::from_secs(60),
    )
    .await;
    wait_for_drain(
        &store,
        &pool,
        &workload_queue,
        expectations.len(),
        Duration::from_secs(120),
    )
    .await;

    report.phase("pre_flip_workload_drained");
    flip_after_released_heartbeats_stale(&pool).await;
    assert_released_worker_cannot_migrate(&queue).await;
    report.phase("flipped_and_old_migrate_refused");

    // The same designed workload must reconcile identically in ledger
    // authority, including a post-flip cron fire.
    let post_flip_parked =
        bank_workload_batch(&pool, &workload_queue, 1_000, &mut expectations).await;
    let post_flip_fire = trigger_cron_job(&pool, &cron_name)
        .await
        .expect("trigger cron after flip");
    expectations.push(WorkloadExpectation {
        id: post_flip_fire.id,
        mode: "cron",
        state: JobState::Completed,
        attempt: Some(1),
    });
    for job_id in post_flip_parked {
        let cancelled = admin::cancel(&pool, job_id)
            .await
            .expect("admin cancel parked job after flip")
            .expect("post-flip parked job must exist when cancelled");
        assert_eq!(cancelled.state, JobState::Cancelled);
    }
    wait_for_drain(
        &store,
        &pool,
        &workload_queue,
        expectations.len(),
        Duration::from_secs(120),
    )
    .await;
    current.shutdown(Duration::from_secs(5)).await;

    // Every workload job must land on its designed terminal outcome, read
    // back from the discrete storage tables.
    for expectation in &expectations {
        let job = store
            .load_job(&pool, expectation.id)
            .await
            .expect("load workload job")
            .unwrap_or_else(|| {
                panic!(
                    "workload job {} ({}) must remain visible",
                    expectation.id, expectation.mode
                )
            });
        assert_eq!(
            job.state, expectation.state,
            "job {} ({}) terminal state",
            expectation.id, expectation.mode
        );
        if let Some(attempt) = expectation.attempt {
            assert_eq!(
                i64::from(job.attempt),
                attempt,
                "job {} ({}) terminal attempt",
                expectation.id,
                expectation.mode
            );
        }
    }

    // Failed rows enter the durable DLQ archive when ring rotation prunes
    // them out of hot storage. Rotation is disabled in this cell (the per-job
    // loads above depend on it), so designed failures normally stay visible
    // as `failed` rows — but any row that does reach the archive must be a
    // designed failure, and nothing else may.
    let designed_failure_ids: HashSet<i64> = expectations
        .iter()
        .filter(|expectation| expectation.state == JobState::Failed)
        .map(|expectation| expectation.id)
        .collect();
    let archived = dlq::find_dlq(
        &pool,
        &awa::JobFilter::new().queue(workload_queue.clone()),
        awa::DlqPage::default(),
    )
    .await
    .expect("list workload DLQ archive");
    for row in &archived {
        assert!(
            designed_failure_ids.contains(&row.job.id),
            "DLQ archive holds job {} which was not a designed failure",
            row.job.id
        );
    }

    let mut observed = old_worker.completed();
    observed.extend(simple_completed.lock().unwrap().iter().copied());
    report.fact("workload_jobs", expectations.len());
    report.fact("designed_failures", designed_failure_ids.len());
    report.fact("simple_accepted", accepted.len());
    report.fact("simple_observed", observed.len());
    assert_eq!(
        observed, accepted,
        "accepted and observed simple job sets differ"
    );
    report.phase("designed_outcomes_reconciled");
    report.finish();
}

/// Overlapped upgrade order: the current deployment and the migration race
/// under live released traffic. A rolling deployment keeps restarting its new
/// pods, so the current runtime start-retries through its schema refusal and
/// must come up unaided the moment the current migrations commit. Both versions must then
/// claim and complete work concurrently before any flip.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "requires a released awa-pg environment"]
async fn test_overlap_current_roll_races_live_migration() {
    let _rehearsal_guard = REHEARSAL_LOCK.lock().await;
    let mut report = RehearsalReport::new("overlap_roll_races_migration");
    report.phase("start");
    let pool = pool().await;
    reset_database(&pool).await;
    let queue = format!("upgrade_overlap_{}", Uuid::new_v4().simple());

    let mut old_worker = spawn_released_worker(&queue).await;
    assert_eq!(schema_version(&pool).await, 40);

    let producer = start_producer(pool.clone(), queue.clone());
    wait_for_accepted(&producer, 25, Duration::from_secs(20)).await;
    let old_before_migration = old_worker.completed().len();

    // Roll and migrate concurrently. Each refused start is a crash-loop
    // iteration; only the schema-pending refusal is an acceptable reason.
    let current_completed = Arc::new(Mutex::new(HashSet::new()));
    let start_retry_pool = pool.clone();
    let start_retry_queue = queue.clone();
    let start_retry_completed = current_completed.clone();
    let start_retry = async move {
        let deadline = Instant::now();
        loop {
            let candidate = current_client(
                start_retry_pool.clone(),
                &start_retry_queue,
                start_retry_completed.clone(),
            );
            match candidate.start().await {
                Ok(()) => return candidate,
                Err(error) => {
                    let message = error.to_string();
                    assert!(
                        message.contains("awa migrate"),
                        "mid-roll start may only be refused for pending migrations: {message}"
                    );
                    assert!(
                        deadline.elapsed() < Duration::from_secs(30),
                        "current worker never came up after the live migration"
                    );
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
        }
    };
    let (current, migration_result) = tokio::join!(start_retry, migrations::run(&pool));
    migration_result.expect("migration must apply with both fleets and the producer live");
    report.phase("migration_committed_during_roll");
    assert_eq!(schema_version(&pool).await, migrations::CURRENT_VERSION);

    // Both versions claim and complete concurrently after migration, before
    // any flip.
    wait_for_mixed_fleet(
        &old_worker,
        old_before_migration,
        &current_completed,
        0,
        Duration::from_secs(30),
    )
    .await;
    report.phase("both_versions_completing_pre_flip");

    let accepted = producer.stop().await;
    let store = QueueStorage::new(QueueStorageConfig {
        schema: "awa".to_string(),
        ..Default::default()
    })
    .expect("queue storage");
    wait_for_drain(
        &store,
        &pool,
        &queue,
        accepted.len(),
        Duration::from_secs(60),
    )
    .await;

    // Retire the released fleet (hard kill), flip with the stamped current
    // fleet still live, and fence the returning released artifact.
    old_worker.shutdown().await;
    flip_after_released_heartbeats_stale(&pool).await;
    assert_released_worker_cannot_migrate(&queue).await;
    report.phase("flipped_and_old_migrate_refused");

    let mut all_accepted = accepted;
    let first_post_flip = all_accepted.iter().max().copied().unwrap_or(0) + 1;
    for seq in first_post_flip..first_post_flip + 20 {
        insert_with(
            &pool,
            &SimpleChaosJob { seq },
            InsertOpts {
                queue: queue.clone(),
                ..Default::default()
            },
        )
        .await
        .expect("post-flip insert");
        all_accepted.insert(seq);
    }
    wait_for_drain(
        &store,
        &pool,
        &queue,
        all_accepted.len(),
        Duration::from_secs(60),
    )
    .await;
    current.shutdown(Duration::from_secs(5)).await;

    let mut observed = old_worker.completed();
    observed.extend(current_completed.lock().unwrap().iter().copied());
    report.fact("accepted", all_accepted.len());
    report.fact("observed", observed.len());
    assert_eq!(
        observed, all_accepted,
        "accepted and observed job sets differ"
    );
    report.phase("reconciled_exact");
    report.finish();
}

/// Run the released admin surface once: read every id in `read_ids`, list
/// the queue, then retry every id in `retry_ids`. Returns its stdout.
async fn run_released_admin(queue: &str, read_ids: &[i64], retry_ids: &[i64]) -> String {
    let join = |ids: &[i64]| ids.iter().map(i64::to_string).collect::<Vec<_>>().join(",");
    let output = tokio::time::timeout(Duration::from_secs(60), async {
        Command::new(released_python())
            .arg(mixed_fleet_helper())
            .env("DATABASE_URL", database_url())
            .env("MIXED_QUEUE", queue)
            .env("MIXED_MODE", "admin_read_and_retry")
            .env("MIXED_SKIP_MIGRATE", "1")
            .env("MIXED_READ_IDS", join(read_ids))
            .env("MIXED_RETRY_IDS", join(retry_ids))
            .env("PYTHONUNBUFFERED", "1")
            .kill_on_drop(true)
            .output()
            .await
            .expect("run released admin helper")
    })
    .await
    .expect("released admin helper did not finish within 60s");
    let stdout = String::from_utf8_lossy(&output.stdout).into_owned();
    assert!(
        output.status.success(),
        "released admin helper failed:\n{stdout}\n{}",
        String::from_utf8_lossy(&output.stderr)
    );
    stdout
}

async fn wait_for_job_states(
    store: &QueueStorage,
    pool: &sqlx::PgPool,
    ids: &[i64],
    expected: JobState,
    timeout: Duration,
) -> Vec<awa::model::JobRow> {
    let start = Instant::now();
    loop {
        let mut rows = Vec::with_capacity(ids.len());
        for id in ids {
            rows.push(
                store
                    .load_job(pool, *id)
                    .await
                    .expect("load job")
                    .expect("job exists"),
            );
        }
        if rows.iter().all(|row| row.state == expected) {
            return rows;
        }
        assert!(
            start.elapsed() < timeout,
            "jobs did not all reach {expected:?}: {:?}",
            rows.iter()
                .map(|row| (row.id, row.state))
                .collect::<Vec<_>>()
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

fn error_outputs(row: &awa::model::JobRow) -> Vec<Option<serde_json::Value>> {
    row.errors
        .iter()
        .flatten()
        .map(|entry| entry.get("output").cloned())
        .collect()
}

/// ADR-048 across a mixed fleet: the released 0.6 runtime and the current
/// runtime share one migrated queue. Current completions keep their outputs
/// and released completions have none; a failed attempt's output, kept in
/// its error entry, is read, retried and completed by the released
/// artifact without loss; compact receipt batches with and without
/// outputs coexist.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "requires a released awa-pg environment"]
async fn test_migrate_first_mixed_fleet_job_output() {
    let _rehearsal_guard = REHEARSAL_LOCK.lock().await;
    let mut report = RehearsalReport::new("migrate_first_mixed_fleet_job_output");
    report.phase("start");
    let pool = pool().await;
    reset_database(&pool).await;
    let queue = format!("upgrade_output_{}", Uuid::new_v4().simple());
    let store = QueueStorage::new(QueueStorageConfig {
        schema: "awa".to_string(),
        ..Default::default()
    })
    .expect("queue storage");
    let insert = |seq: i64| {
        let pool = pool.clone();
        let queue = queue.clone();
        async move {
            insert_with(
                &pool,
                &SimpleChaosJob { seq },
                InsertOpts {
                    queue,
                    ..Default::default()
                },
            )
            .await
            .expect("insert")
            .id
        }
    };

    // A slow queue ring keeps either leader from pruning the cell's own
    // completed jobs before the cell reads their outputs.
    let queue_rotate_interval = Duration::from_secs(600);
    let mut old_worker =
        spawn_released_worker_with(&queue, 80, None, false, Some(queue_rotate_interval)).await;
    assert_eq!(schema_version(&pool).await, 40);
    migrations::run(&pool)
        .await
        .expect("current migrations must accept a live released runtime");
    assert_eq!(schema_version(&pool).await, migrations::CURRENT_VERSION);
    report.phase("migrated_with_released_runtime_live");

    // Phase 1: both fleets complete jobs from one queue.
    let current_completed = Arc::new(Mutex::new(HashSet::new()));
    let current_attempted = Arc::new(Mutex::new(HashSet::new()));
    let current = current_builder(pool.clone(), &queue, Duration::from_millis(100))
        .queue_storage(
            QueueStorageConfig {
                schema: "awa".to_string(),
                ..Default::default()
            },
            queue_rotate_interval,
            Duration::from_millis(50),
        )
        .register_worker(OutputRecordingWorker {
            completed: current_completed.clone(),
            attempted: current_attempted.clone(),
        })
        .build()
        .expect("build current worker");
    current.start().await.expect("start current worker");

    let mut completed_ids = Vec::new();
    for seq in 0..80 {
        completed_ids.push((seq, insert(seq).await));
    }
    let ids: Vec<i64> = completed_ids.iter().map(|(_, id)| *id).collect();
    let rows = wait_for_job_states(
        &store,
        &pool,
        &ids,
        JobState::Completed,
        Duration::from_secs(60),
    )
    .await;
    let by_current = current_completed.lock().unwrap().clone();
    let by_released = old_worker.completed();
    let (mut with_output, mut without_output) = (0, 0);
    for ((seq, _), row) in completed_ids.iter().zip(&rows) {
        match (by_current.contains(seq), by_released.contains(seq)) {
            (true, false) => {
                assert_eq!(row.output, Some(rehearsal_output(*seq)), "seq {seq}");
                with_output += 1;
            }
            (false, true) => {
                assert_eq!(row.output, None, "released completion of seq {seq}");
                without_output += 1;
            }
            // A rescued attempt can run on both; either completion may win.
            (true, true) => {}
            (false, false) => panic!("seq {seq} completed but no worker reported it"),
        }
    }
    assert!(
        with_output > 0 && without_output > 0,
        "both fleets must complete jobs: current {with_output}, released {without_output}"
    );
    report.fact("completed_with_output", with_output);
    report.fact("completed_without_output", without_output);
    report.phase("mixed_fleet_outputs_reconciled");

    // Phase 2: only the current runtime runs, so it alone records failed
    // outputs: one retry it asks for, one terminal failure.
    old_worker.shutdown().await;
    let retry_ids: Vec<i64> =
        futures_join((OUTPUT_RETRY_SEQ..OUTPUT_RETRY_SEQ + 5).map(insert)).await;
    let failed_ids: Vec<i64> =
        futures_join((OUTPUT_FAIL_SEQ..OUTPUT_FAIL_SEQ + 5).map(insert)).await;
    let failed_rows = wait_for_job_states(
        &store,
        &pool,
        &failed_ids,
        JobState::Failed,
        Duration::from_secs(30),
    )
    .await;
    let start = Instant::now();
    while current_attempted
        .lock()
        .unwrap()
        .iter()
        .filter(|seq| (OUTPUT_RETRY_SEQ..OUTPUT_FAIL_SEQ).contains(*seq))
        .count()
        < retry_ids.len()
    {
        assert!(
            start.elapsed() < Duration::from_secs(30),
            "current worker did not attempt every retry job"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    current.shutdown(Duration::from_secs(5)).await;
    for (offset, row) in failed_rows.iter().enumerate() {
        let seq = OUTPUT_FAIL_SEQ + offset as i64;
        assert_eq!(row.output, None, "a failed job has no completion output");
        assert_eq!(error_outputs(row), vec![Some(rehearsal_output(seq))]);
    }
    report.phase("current_recorded_failed_outputs");

    // Phase 3: the released admin surface reads every row the current
    // runtime wrote and retries the terminal failures.
    let mut read_ids = ids.clone();
    read_ids.extend(&retry_ids);
    read_ids.extend(&failed_ids);
    let admin = run_released_admin(&queue, &read_ids, &failed_ids).await;
    assert_eq!(
        admin
            .lines()
            .filter(|line| line.starts_with("READ"))
            .count(),
        read_ids.len(),
        "released reads:\n{admin}"
    );
    assert!(admin.contains("LISTED"), "released list:\n{admin}");
    assert_eq!(
        admin
            .lines()
            .filter(|line| line.starts_with("RETRIED"))
            .count(),
        failed_ids.len(),
        "released retries:\n{admin}"
    );
    report.phase("released_admin_read_and_retried");

    // Phase 4: a released worker runs the next attempt of every job whose
    // previous attempt recorded an output.
    let mut old_worker =
        spawn_released_worker_with(&queue, 80, None, true, Some(queue_rotate_interval)).await;
    let mut resumed = retry_ids.clone();
    resumed.extend(&failed_ids);
    let resumed_rows = wait_for_job_states(
        &store,
        &pool,
        &resumed,
        JobState::Completed,
        Duration::from_secs(60),
    )
    .await;
    old_worker.shutdown().await;
    let released_done = old_worker.completed();
    let resumed_seqs =
        (OUTPUT_RETRY_SEQ..OUTPUT_RETRY_SEQ + 5).chain(OUTPUT_FAIL_SEQ..OUTPUT_FAIL_SEQ + 5);
    for (seq, row) in resumed_seqs.zip(&resumed_rows) {
        assert!(
            released_done.contains(&seq),
            "released worker must run seq {seq}"
        );
        assert_eq!(row.output, None, "released completion of seq {seq}");
        let kept = error_outputs(row);
        assert_eq!(
            kept.last().cloned().flatten(),
            Some(rehearsal_output(seq)),
            "seq {seq} lost its failed output: {:?}",
            row.errors
        );
    }
    report.phase("released_completed_after_failed_outputs");

    let (with_outputs, without_outputs): (i64, i64) = sqlx::query_as(
        "SELECT count(*) FILTER (WHERE outputs IS NOT NULL), \
                count(*) FILTER (WHERE outputs IS NULL) \
         FROM awa.receipt_completion_batches",
    )
    .fetch_one(&pool)
    .await
    .expect("count compact batches");
    report.fact("compact_batches_with_outputs", with_outputs);
    report.fact("compact_batches_without_outputs", without_outputs);
    assert!(
        with_outputs > 0,
        "no current completion rode a compact batch with outputs"
    );
    report.phase("reconciled");
    report.finish();
}

async fn futures_join<F: std::future::Future<Output = i64>>(
    futures: impl Iterator<Item = F>,
) -> Vec<i64> {
    let mut ids = Vec::new();
    for future in futures {
        ids.push(future.await);
    }
    ids
}

#[tokio::test]
#[ignore = "requires a released awa-pg environment"]
async fn test_released_producer_across_claim_route_activation() {
    let _guard = REHEARSAL_LOCK.lock().await;
    let mut report = RehearsalReport::new("released_producer_claim_routes");
    let pool = pool().await;
    reset_database(&pool).await;
    let queue = format!("routes_{}", Uuid::new_v4().simple());
    let store = QueueStorage::new(QueueStorageConfig::default()).unwrap();
    let mut installer = spawn_released_worker(&queue).await;
    installer.shutdown().await;
    sqlx::query("UPDATE awa.runtime_instances SET last_seen_at = now() - interval '10 minutes'")
        .execute(&pool)
        .await
        .unwrap();
    let mut seen = HashSet::new();
    let mut markers = HashSet::new();
    let mut expected = HashSet::new();
    let mut rotated_slot = None;
    for phase in ["released", "compact", "rollback"] {
        if phase == "compact" {
            assert_eq!(schema_version(&pool).await, 40);
            migrations::run(&pool).await.unwrap();
            // A runtime reported here, though no job was ever inserted.
            assert_eq!(parking_and_routing(&pool).await, (false, false));
            sqlx::query("SELECT awa.configure_claim_routes('awa',true)")
                .execute(&pool)
                .await
                .unwrap();
            let awa::model::RotateOutcome::Rotated { slot, .. } =
                store.rotate(&pool).await.unwrap()
            else {
                panic!("expected a rotation after the released batch");
            };
            rotated_slot = Some(slot);
            report.fact("rotated_slot", slot);
        } else if phase == "rollback" {
            sqlx::query("SELECT awa.configure_claim_routes('awa',false)")
                .execute(&pool)
                .await
                .unwrap();
        }
        let mut command = Command::new(released_python());
        command
            .arg(mixed_fleet_helper())
            .env("DATABASE_URL", database_url())
            .env("MIXED_MODE", "insert_chaos_probe_batch")
            .env("MIXED_QUEUE", &queue)
            .env("MIXED_PREFIX", phase)
            .env("MIXED_COUNT", "8");
        command.env("MIXED_SKIP_MIGRATE", "1");
        let output = command.output().await.unwrap();
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        expected.extend((0..8).map(|index| format!("{phase}-{index}")));
        report.phase(phase);
        if phase == "released" {
            continue;
        }
        let compact: bool = sqlx::query_scalar(
            "SELECT position('awa.next_run' IN pg_get_functiondef(
                'awa.claim_ready_runtime(text,bigint,double precision,double precision)'::regprocedure)) > 0"
        ).fetch_one(&pool).await.unwrap();
        assert_eq!(compact, phase == "compact");
        report.fact(&format!("{phase}_uses_next_run"), compact);
        loop {
            let batch = store
                .claim_runtime_batch(&pool, &queue, 8, Duration::ZERO)
                .await
                .unwrap();
            if batch.is_empty() {
                break;
            }
            for job in &batch {
                assert!(seen.insert(job.job.id));
                let marker = job.job.args["marker"].as_str().unwrap();
                assert_eq!(
                    Some(job.claim.ready_slot) == rotated_slot,
                    !marker.starts_with("released-"),
                    "{marker}"
                );
                assert!(markers.insert(marker.to_owned()), "duplicate {marker}");
            }
            assert_eq!(
                store
                    .complete_runtime_batch(&pool, &batch)
                    .await
                    .unwrap()
                    .len(),
                batch.len()
            );
        }
        assert_eq!(markers, expected);
        report.fact(&format!("{phase}_matched_markers"), markers.len());
    }
    report.fact("unique_completed", seen.len());
    report.finish();
}

/// Released workers on a database that a newer build created, so parked slots
/// and claim routing are on (v079). A released leader can't rotate there,
/// because a new database starts on the ledger (v043), but its worker claims
/// and completes jobs. Beside a current leader it keeps doing so while the
/// queue ring wraps.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
#[ignore = "requires a released awa-pg environment"]
async fn test_released_workers_on_a_new_database() {
    let _guard = REHEARSAL_LOCK.lock().await;
    let mut report = RehearsalReport::new("released_workers_on_a_new_database");
    let pool = pool().await;
    reset_database(&pool).await;
    migrations::run(&pool).await.unwrap();
    assert_eq!(parking_and_routing(&pool).await, (true, true));

    let queue = format!("new_database_{}", Uuid::new_v4().simple());
    let mut leader = spawn_released_worker_with(&queue, 5, None, true, None).await;
    let producer = start_producer(pool.clone(), queue.clone());
    let wait_until = async |what: &str, done: &mut dyn FnMut() -> bool| {
        let start = Instant::now();
        while !done() {
            assert!(start.elapsed() < Duration::from_secs(30), "{what}");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    wait_until("the released leader completes jobs", &mut || {
        leader.completed().len() >= 100
    })
    .await;
    let (_, (_, generation)) = ring_cursor_pair(&pool, "queue").await;
    assert_eq!(generation, 0, "a released leader rotated the ledger");
    leader.shutdown().await;
    report.phase("released_leader_completed_jobs");

    let mut released = spawn_released_worker_with_env(
        &queue,
        5,
        None,
        true,
        None,
        &[("MIXED_MAINTENANCE_LEADER", "0")],
    )
    .await;
    let current_completed = Arc::new(Mutex::new(Vec::new()));
    let current = current_builder(pool.clone(), &queue, Duration::from_millis(100))
        .ring_rotation_cadence(awa::model::RingRotationCadence::EAGER)
        .register::<SimpleChaosJob, _, _>({
            let completed = current_completed.clone();
            move |job, _| {
                completed.lock().unwrap().push(job.seq);
                async { Ok(JobResult::Completed) }
            }
        })
        .build()
        .unwrap();
    current.start().await.unwrap();
    let slots: i32 = sqlx::query_scalar("SELECT slot_count FROM awa.queue_ring_state")
        .fetch_one(&pool)
        .await
        .unwrap();
    // The ring reaches a slot again only after its leader has pruned it.
    let start = Instant::now();
    loop {
        let (_, (_, generation)) = ring_cursor_pair(&pool, "queue").await;
        if generation > i64::from(slots) + 1 {
            break;
        }
        assert!(
            start.elapsed() < Duration::from_secs(60),
            "the queue ring stopped at generation {generation}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let after_wrap = released.completed().len();
    wait_until(
        "the released worker completes jobs after the wrap",
        &mut || released.completed().len() > after_wrap + 10,
    )
    .await;
    report.phase("queue_ring_wrapped_beside_released_worker");

    let accepted = producer.stop().await;
    let store = QueueStorage::new(QueueStorageConfig::default()).unwrap();
    wait_for_drain(
        &store,
        &pool,
        &queue,
        accepted.len(),
        Duration::from_secs(60),
    )
    .await;
    released.shutdown().await;
    current.shutdown(Duration::from_secs(5)).await;

    // The first released worker may have been stopped between a job's end and
    // its completion, so that job can run once more. Nothing else may.
    let by_leader = leader.completed();
    let by_released = released.completed();
    let current_runs = current_completed.lock().unwrap().clone();
    let by_current: HashSet<i64> = current_runs.iter().copied().collect();
    assert_eq!(leader.completions(), by_leader.len());
    assert_eq!(released.completions(), by_released.len());
    assert_eq!(current_runs.len(), by_current.len());
    report.fact("completed_by_released", by_leader.len() + by_released.len());
    report.fact("completed_by_current", by_current.len());
    assert!(by_released.is_disjoint(&by_current));
    let later: HashSet<i64> = by_released.union(&by_current).copied().collect();
    assert!(by_leader.intersection(&later).count() <= 1);
    assert_eq!(
        by_leader.union(&later).copied().collect::<HashSet<_>>(),
        accepted
    );
    report.phase("reconciled_exact");
    report.finish();
}

/// A released worker beside parked slots (v071, ADR-058). It works off rows
/// that were parked before it joined. Its attempts stay put while its runtime
/// is reported. One can still move once the report has lapsed. A completion
/// from 0.6.21 or later finds it by job and attempt and ends it. An earlier
/// one looks for it under its old slot, cannot end it, and the job is rescued
/// and runs again.
#[tokio::test]
#[ignore = "requires a released awa-pg environment"]
async fn test_released_worker_beside_parked_slots() {
    use awa::model::{AttemptParkOutcome, LaneParkOutcome};

    let _guard = REHEARSAL_LOCK.lock().await;
    let mut report = RehearsalReport::new("released_worker_parked_slots");
    let pool = pool().await;
    reset_database(&pool).await;
    migrations::run(&pool).await.unwrap();
    let store = QueueStorage::new(QueueStorageConfig::default()).unwrap();
    let queue = format!("parked_{}", Uuid::new_v4().simple());
    // The first runtime makes queue storage active on a fresh database.
    let first = current_client(pool.clone(), &queue, Arc::default());
    first.start().await.unwrap();
    first.shutdown(Duration::from_secs(5)).await;
    // Enabling refuses a prerelease, which this build can be.
    sqlx::query("DELETE FROM awa.runtime_instances")
        .execute(&pool)
        .await
        .unwrap();
    store.configure_ring_parking(&pool, true).await.unwrap();
    let insert = async |seq: i64| {
        let opts = InsertOpts {
            queue: queue.clone(),
            ..Default::default()
        };
        insert_with(&pool, &SimpleChaosJob { seq }, opts)
            .await
            .unwrap()
            .id
    };
    let wait_for = async |id: i64, state: JobState, attempt: i16| {
        let start = Instant::now();
        loop {
            let job = admin::get_job(&pool, id).await.unwrap();
            if (job.state, job.attempt) == (state, attempt) {
                return;
            }
            assert!(
                start.elapsed() < Duration::from_secs(60),
                "job {id} is {:?} on attempt {}, not {state:?} on attempt {attempt}",
                job.state,
                job.attempt
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };

    let mut ids = vec![insert(0).await, insert(1).await];
    let slot: i32 = sqlx::query_scalar("SELECT ready_slot FROM awa.ready_entries LIMIT 1")
        .fetch_one(&pool)
        .await
        .unwrap();
    store.rotate(&pool).await.unwrap();
    let outcome = store.park_lane(&pool, &queue, 2, 0, slot).await.unwrap();
    assert!(
        matches!(outcome, LaneParkOutcome::Moved { rows: 2, .. }),
        "{outcome:?}"
    );
    report.phase("backlog_parked");

    let mut released = spawn_released_worker_with_env(
        &queue,
        2_000,
        None,
        true,
        None,
        &[("MIXED_MAINTENANCE_LEADER", "0")],
    )
    .await;
    for id in &ids {
        wait_for(*id, JobState::Completed, 1).await;
    }
    report.phase("backlog_completed_by_released_worker");

    ids.push(insert(2).await);
    wait_for_released_start(&released, 2, Duration::from_secs(20)).await;
    while !released.completed().contains(&2) {
        let outcome = store.park_attempts(&pool, Duration::ZERO).await.unwrap();
        assert!(
            !matches!(outcome, AttemptParkOutcome::Parked { .. }),
            "moved an attempt of a reported older runtime"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    wait_for(ids[2], JobState::Completed, 1).await;
    report.phase("reported_runtime_keeps_its_attempt");

    ids.push(insert(3).await);
    wait_for_released_start(&released, 3, Duration::from_secs(20)).await;
    loop {
        sqlx::query("DELETE FROM awa.runtime_instances")
            .execute(&pool)
            .await
            .unwrap();
        if let AttemptParkOutcome::Parked { attempts, .. } =
            store.park_attempts(&pool, Duration::ZERO).await.unwrap()
        {
            assert_eq!(attempts, 1);
            break;
        }
        assert!(
            !released.completed().contains(&3),
            "the attempt ended before it was moved"
        );
    }
    while !released.completed().contains(&3) {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    tokio::time::sleep(Duration::from_secs(1)).await;
    let released_ends_moved_attempts = released_version_at_least([0, 6, 21]);
    let (state, phase) = if released_ends_moved_attempts {
        (
            JobState::Completed,
            "unreported_attempt_moved_and_completed",
        )
    } else {
        (
            JobState::Running,
            "unreported_attempt_moved_and_not_completed",
        )
    };
    wait_for(ids[3], state, 1).await;
    released.shutdown().await;
    report.phase(phase);

    let completed = Arc::new(Mutex::new(HashSet::new()));
    let current = current_client(pool.clone(), &queue, completed.clone());
    current.start().await.unwrap();
    if released_ends_moved_attempts {
        // Long enough for a rescue to hand the job out again, if one would.
        // The finished job may be pruned in that time.
        tokio::time::sleep(Duration::from_secs(5)).await;
    } else {
        wait_for(ids[3], JobState::Completed, 2).await;
    }
    current.shutdown(Duration::from_secs(5)).await;
    let rerun = if released_ends_moved_attempts {
        HashSet::new()
    } else {
        HashSet::from([3])
    };
    assert_eq!(*completed.lock().unwrap(), rerun);
    let open: i64 = sqlx::query_scalar("SELECT count(*) FROM awa.leases")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(open, 0);
    report.phase("rescued_and_reconciled");
    report.finish();
}

/// The token of `job_id`'s first attempt, read from its claim because a
/// released worker's job has no `attempt_token`.
async fn first_attempt_token(pool: &sqlx::PgPool, job_id: i64) -> awa::AttemptToken {
    let (claim_slot, receipt_id, batch_id, batch_index) = sqlx::query_as(
        "SELECT claim_slot, receipt_id, NULL::bigint, NULL::int FROM awa.lease_claims \
         WHERE job_id = $1 AND run_lease = 1 \
         UNION ALL \
         SELECT batches.claim_slot, item.receipt_id, batches.batch_id, item.index::int \
         FROM awa.lease_claim_batches AS batches \
         CROSS JOIN LATERAL unnest(batches.job_ids, batches.run_leases, batches.receipt_ids) \
           WITH ORDINALITY AS item(job_id, run_lease, receipt_id, index) \
         WHERE item.job_id = $1 AND item.run_lease = 1",
    )
    .bind(job_id)
    .fetch_one(pool)
    .await
    .expect("find the attempt's claim");
    let mut token = awa::AttemptToken::materialized(job_id, 1);
    token.claim_slot = claim_slot;
    token.receipt_id = receipt_id;
    token.batch_id = batch_id;
    token.batch_index = batch_index;
    token
}

/// An attempt guard (v078, ADR-042) in a fleet with a released worker that
/// knows nothing of it. While a guard is open, the released leader's rescue
/// must skip that attempt and still rescue others, and the released worker's
/// own completion of a guarded attempt must wait and then land.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "requires a released awa-pg environment"]
async fn test_released_worker_beside_an_attempt_guard() {
    let _guard = REHEARSAL_LOCK.lock().await;
    let mut report = RehearsalReport::new("released_worker_attempt_guard");
    let pool = pool().await;
    reset_database(&pool).await;
    migrations::run(&pool).await.unwrap();
    let store = QueueStorage::new(QueueStorageConfig::default()).unwrap();
    let queue = format!("guard_{}", Uuid::new_v4().simple());
    let current_queue = format!("{queue}_current");
    // The first runtime makes queue storage active on a fresh database.
    let first = current_client(pool.clone(), &queue, Arc::default());
    first.start().await.unwrap();
    first.shutdown(Duration::from_secs(5)).await;

    let insert = async |queue: &str, seq: i64| {
        let opts = InsertOpts {
            queue: queue.to_string(),
            ..Default::default()
        };
        insert_with(&pool, &SimpleChaosJob { seq }, opts)
            .await
            .unwrap()
            .id
    };
    let state_of = async |id: i64| {
        let job = admin::get_job(&pool, id).await.unwrap();
        (job.state, job.attempt)
    };

    // Two attempts whose worker never heartbeats. A released leader does not
    // rescue compact claims by deadline, so staleness is what ends them.
    let guarded = insert(&current_queue, 0).await;
    let other = insert(&current_queue, 1).await;
    let claimed = store
        .claim_runtime_batch(&pool, &current_queue, 2, Duration::from_secs(300))
        .await
        .unwrap();
    assert_eq!(claimed.len(), 2);
    let token = first_attempt_token(&pool, guarded).await;
    let mut held = pool.begin().await.unwrap();
    let state = store
        .assert_attempt_in_tx(&mut held, &token, None, None)
        .await
        .unwrap();
    assert_eq!(state, JobState::Running);
    report.phase("guard_open");

    // The released runtime is the only one, so it leads and rescues.
    let mut leader = spawn_released_worker_with(&queue, 1_500, None, true, None).await;
    let rescued = wait_for_rescue(&store, &pool, other, Duration::from_secs(30))
        .await
        .expect("the guard must not hold up rescue of another attempt");
    assert_eq!(
        (rescued.state, rescued.attempt),
        (JobState::Retryable, 1),
        "rescued by the released leader"
    );
    // Many more passes of the released leader's 100 ms heartbeat rescue.
    tokio::time::sleep(Duration::from_secs(2)).await;
    assert_eq!(state_of(guarded).await, (JobState::Running, 1));
    report.phase("released_leader_skipped_guarded_attempt");

    held.commit().await.unwrap();
    let rescued = wait_for_rescue(&store, &pool, guarded, Duration::from_secs(30))
        .await
        .expect("rescue follows the guard");
    assert_eq!((rescued.state, rescued.attempt), (JobState::Retryable, 1));
    let mut late = pool.begin().await.unwrap();
    let stale = store
        .assert_attempt_in_tx(&mut late, &token, None, None)
        .await;
    assert!(
        matches!(stale, Err(awa::AwaError::StaleAttempt { .. })),
        "{stale:?}"
    );
    late.rollback().await.unwrap();
    leader.shutdown().await;
    report.phase("rescued_after_guard");

    // Heartbeats skip a guarded attempt, so this runtime needs a staleness
    // that the guard cannot reach.
    let mut released = spawn_released_worker_with_env(
        &queue,
        1_500,
        None,
        true,
        None,
        &[("MIXED_HEARTBEAT_STALENESS_MS", "120000")],
    )
    .await;

    let own = insert(&queue, 2).await;
    wait_for_released_start(&released, 2, Duration::from_secs(20)).await;
    let token = first_attempt_token(&pool, own).await;
    let mut held = pool.begin().await.unwrap();
    store
        .assert_attempt_in_tx(&mut held, &token, None, None)
        .await
        .unwrap();
    let start = Instant::now();
    while !released.completed().contains(&2) {
        assert!(start.elapsed() < Duration::from_secs(20), "handler ended");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert_eq!(state_of(own).await, (JobState::Running, 1));
    held.commit().await.unwrap();
    let start = Instant::now();
    while state_of(own).await != (JobState::Completed, 1) {
        assert!(
            start.elapsed() < Duration::from_secs(20),
            "the released completion must land after the guard: {:?}",
            state_of(own).await
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    released.shutdown().await;
    report.phase("released_completion_waited_for_guard");
    report.finish();
}

/// Every object in the `awa` schema, one line each: relations with their
/// storage options, columns, constraints, indexes, views, triggers, types and
/// functions. Column order is left out, because a column added by a later
/// migration is last in an upgraded table.
async fn schema_inventory(pool: &sqlx::PgPool) -> BTreeSet<String> {
    let facts: Vec<String> = sqlx::query_scalar(
        r#"
        SELECT format('relation %s kind=%s options=%s', c.relname, c.relkind,
                      (SELECT string_agg(option, ',' ORDER BY option)
                       FROM unnest(c.reloptions) AS option))
        FROM pg_class AS c
        WHERE c.relnamespace = 'awa'::regnamespace
        UNION ALL
        SELECT format('column %s.%s %s not_null=%s default=%s', c.relname, a.attname,
                      format_type(a.atttypid, a.atttypmod), a.attnotnull,
                      pg_get_expr(d.adbin, d.adrelid))
        FROM pg_class AS c
        JOIN pg_attribute AS a ON a.attrelid = c.oid
        LEFT JOIN pg_attrdef AS d ON d.adrelid = c.oid AND d.adnum = a.attnum
        WHERE c.relnamespace = 'awa'::regnamespace
          AND c.relkind IN ('r', 'p', 'v', 'm')
          AND a.attnum > 0 AND NOT a.attisdropped
        UNION ALL
        SELECT format('constraint %s.%s %s', conrelid::regclass, conname,
                      pg_get_constraintdef(oid))
        FROM pg_constraint WHERE connamespace = 'awa'::regnamespace
          -- PostgreSQL 18 lists NOT NULL here too. The column facts have it.
          AND contype <> 'n'
        UNION ALL
        SELECT format('index %s', indexdef) FROM pg_indexes WHERE schemaname = 'awa'
        UNION ALL
        SELECT format('view %s %s', viewname, md5(definition))
        FROM pg_views WHERE schemaname = 'awa'
        UNION ALL
        SELECT format('trigger %s', pg_get_triggerdef(t.oid))
        FROM pg_trigger AS t
        JOIN pg_class AS c ON c.oid = t.tgrelid
        WHERE c.relnamespace = 'awa'::regnamespace AND NOT t.tgisinternal
        UNION ALL
        SELECT format('type %s %s', t.typname,
                      (SELECT string_agg(e.enumlabel, ',' ORDER BY e.enumsortorder)
                       FROM pg_enum AS e WHERE e.enumtypid = t.oid))
        FROM pg_type AS t
        WHERE t.typnamespace = 'awa'::regnamespace AND t.typtype IN ('e', 'd')
        UNION ALL
        SELECT format('function %s %s', p.oid::regprocedure,
                      CASE WHEN p.prokind = 'a' THEN 'aggregate'
                           ELSE md5(pg_get_functiondef(p.oid)) END)
        FROM pg_proc AS p WHERE p.pronamespace = 'awa'::regnamespace
        "#,
    )
    .fetch_all(pool)
    .await
    .expect("read the awa schema's catalog");
    facts.into_iter().collect()
}

/// Whether an upgraded schema is known to differ from a fresh one in `fact`.
fn known_upgrade_difference(fact: &str) -> bool {
    // 0.7 keeps the ring position in the rotation ledgers. A new schema
    // leaves these compatibility columns empty; an upgraded one keeps 0.6's
    // NOT NULL and has no default.
    ["queue_ring", "lease_ring", "claim_ring"]
        .iter()
        .any(|ring| {
            [
                "_state.current_slot ",
                "_state.generation ",
                "_slots.generation ",
            ]
            .iter()
            .any(|column| fact.starts_with(&format!("column {ring}{column}")))
        })
        // Added to a table that may already hold rows, so an upgrade does not
        // scan them to validate it.
        || (fact.starts_with("constraint ")
            && fact.contains("receipt_completion_batches_outputs_cardinality"))
}

/// The facts only `upgraded` has, and those only `fresh` has.
fn schema_drift<'a>(
    upgraded: &'a BTreeSet<String>,
    fresh: &'a BTreeSet<String>,
) -> (Vec<&'a String>, Vec<&'a String>) {
    let only_in = |left: &'a BTreeSet<String>, right: &'a BTreeSet<String>| {
        left.difference(right)
            .filter(|fact| !known_upgrade_difference(fact))
            .collect()
    };
    (only_in(upgraded, fresh), only_in(fresh, upgraded))
}

/// Drop the `awa` schema and install the released version's.
async fn install_released_schema(pool: &sqlx::PgPool) -> i32 {
    reset_database(pool).await;
    let released = Command::new(released_python())
        .args([
            "-c",
            "import os, awa; awa.Client(os.environ['DATABASE_URL']).migrate()",
        ])
        .env("DATABASE_URL", database_url())
        .kill_on_drop(true)
        .output()
        .await
        .expect("run the released migrations");
    assert!(
        released.status.success(),
        "released migrations failed:\n{}",
        String::from_utf8_lossy(&released.stderr)
    );
    let version = schema_version(pool).await;
    assert!(version < migrations::CURRENT_VERSION);
    version
}

/// A database upgraded from the released version holds the same objects as a
/// new one, whether awa applies the migrations or another tool runs their
/// SQL. A 0.6 release can add a function or index outside the numbered
/// migrations, and this fails when 0.7 neither adopts nor drops it.
#[tokio::test]
#[ignore = "requires a released awa-pg environment"]
async fn test_upgraded_schema_matches_a_fresh_install() {
    let _guard = REHEARSAL_LOCK.lock().await;
    let mut report = RehearsalReport::new("schema_inventory");
    let pool = pool().await;

    let released_version = install_released_schema(&pool).await;
    report.fact("released_schema_version", released_version);
    migrations::run(&pool)
        .await
        .expect("upgrade the released schema");
    let upgraded = schema_inventory(&pool).await;
    report.phase("upgraded");

    install_released_schema(&pool).await;
    for (version, _, sql) in migrations::migration_sql_range(released_version, i32::MAX) {
        sqlx::raw_sql(audited_sql(sql))
            .execute(&pool)
            .await
            .unwrap_or_else(|err| panic!("apply the SQL of v{version}: {err}"));
    }
    let upgraded_by_sql = schema_inventory(&pool).await;
    report.phase("upgraded_by_sql");

    reset_database(&pool).await;
    migrations::run(&pool).await.expect("install a new schema");
    let fresh = schema_inventory(&pool).await;
    report.fact("fresh_objects", fresh.len());
    report.phase("fresh_schema_installed");

    let (left_over, absent) = schema_drift(&upgraded, &fresh);
    assert!(
        left_over.is_empty() && absent.is_empty(),
        "only in the upgraded schema: {left_over:#?}\nonly in the fresh schema: {absent:#?}"
    );
    let (left_over, mut absent) = schema_drift(&upgraded_by_sql, &fresh);
    // The upgrade guide has these built with `awa storage build-tag-index`.
    absent.retain(|fact| !fact.contains("_tags_idx"));
    assert!(
        left_over.is_empty() && absent.is_empty(),
        "only in the schema upgraded by SQL: {left_over:#?}\nonly in the fresh schema: {absent:#?}"
    );

    // The comparison notices an object that no migration knows about.
    sqlx::raw_sql("CREATE FUNCTION awa.left_behind() RETURNS int LANGUAGE sql AS 'SELECT 1'")
        .execute(&pool)
        .await
        .expect("create an orphaned function");
    let orphaned = schema_inventory(&pool).await;
    let (left_over, absent) = schema_drift(&orphaned, &fresh);
    assert_eq!(left_over.len(), 1, "{left_over:?}");
    assert!(left_over[0].starts_with("function awa.left_behind()"));
    assert!(absent.is_empty(), "{absent:?}");

    reset_database(&pool).await;
    report.finish();
}
