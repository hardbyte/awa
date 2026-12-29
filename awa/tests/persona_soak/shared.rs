//! State shared by every persona, the oracle and the report.

use super::config::{Persona, SoakConfig};
use super::db::{Budget, ServerInfo};
use super::fleet::Fleet;
use super::ledger::{expect, flag, JobRecord, Ledger};
use super::registry::{InFlightGuard, QueueRegistry};
use super::rng::percentile;
use super::stop::Stop;
use awa::{JobRow, UntypedJobEvent};
use serde::Serialize;
use std::collections::{BTreeMap, HashMap};
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::Instant;

#[derive(Debug, Clone, Serialize)]
pub struct TimelineEvent {
    pub at_ms: i64,
    pub source: String,
    pub text: String,
}

#[derive(Debug, Clone, Serialize)]
pub struct Violation {
    pub kind: String,
    pub at_ms: i64,
    pub during_chaos: bool,
    pub summary: String,
    /// The violating rows, as JSON text.
    pub rows: Vec<String>,
}

#[derive(Default)]
pub struct Stats {
    counters: Mutex<BTreeMap<String, i64>>,
    samples: Mutex<BTreeMap<String, Vec<i64>>>,
}

impl Stats {
    pub fn add(&self, name: &str, amount: i64) {
        *self
            .counters
            .lock()
            .expect("stats")
            .entry(name.to_string())
            .or_insert(0) += amount;
    }

    pub fn set_max(&self, name: &str, value: i64) {
        let mut counters = self.counters.lock().expect("stats");
        let slot = counters.entry(name.to_string()).or_insert(i64::MIN);
        *slot = (*slot).max(value);
    }

    pub fn get(&self, name: &str) -> i64 {
        self.counters
            .lock()
            .expect("stats")
            .get(name)
            .copied()
            .unwrap_or(0)
    }

    /// Records a latency-style sample; kept bounded so long runs stay small.
    pub fn observe(&self, name: &str, value: i64) {
        let mut samples = self.samples.lock().expect("stats");
        let list = samples.entry(name.to_string()).or_default();
        if list.len() < 400_000 {
            list.push(value);
        }
    }

    pub fn counters(&self) -> BTreeMap<String, i64> {
        self.counters.lock().expect("stats").clone()
    }

    pub fn summaries(&self) -> BTreeMap<String, SampleSummary> {
        self.samples
            .lock()
            .expect("stats")
            .iter()
            .map(|(name, values)| {
                let mut sorted = values.clone();
                sorted.sort_unstable();
                (
                    name.clone(),
                    SampleSummary {
                        count: sorted.len() as i64,
                        p50: percentile(&sorted, 0.5),
                        p99: percentile(&sorted, 0.99),
                        max: sorted.last().copied().unwrap_or(0),
                    },
                )
            })
            .collect()
    }
}

#[derive(Debug, Clone, Serialize)]
pub struct SampleSummary {
    pub count: i64,
    pub p50: i64,
    pub p99: i64,
    pub max: i64,
}

pub struct Shared {
    pub config: SoakConfig,
    pub info: ServerInfo,
    pub started: Instant,
    pub ledger: Ledger,
    pub gate_proof: OnceLock<super::gate_proof::GateProof>,
    pub queues: QueueRegistry,
    pub budget: Budget,
    pub load_stop: Stop,
    pub drain_stop: Stop,
    pub timeline: Mutex<Vec<TimelineEvent>>,
    pub violations: Mutex<Vec<Violation>>,
    /// Required oracle evidence was unavailable; the run cannot establish a pass.
    pub oracle_incomplete: AtomicBool,
    /// How often each reason for incomplete evidence came up, by [`incomplete_reason`].
    incomplete_reasons: Mutex<HashMap<String, u32>>,
    /// Problems that are not invariant violations (slow admin queries); reported, not fatal.
    pub findings: Mutex<Vec<Violation>>,
    pub stats: HashMap<Persona, Stats>,
    pub ui: super::personas::ui::UiMetrics,
    /// Handlers currently running in the Python process, from its own reports.
    pub python_active: AtomicI64,
    /// Set once the post-load drain finished with no live work left.
    pub quiesced: std::sync::atomic::AtomicBool,
    /// The running Python process, so the chaos persona can kill it.
    pub python: Mutex<Option<Arc<super::personas::python::PythonHandle>>>,
    /// Run-wide measurements (resource use, oracle probes).
    pub run: Stats,
    pub fleets: Mutex<HashMap<String, Arc<Fleet>>>,
    /// State of the shard-ops persona and the checks that go with it.
    pub shardops: super::shard_oracle::ShardOpsState,
    /// State of the claim-and-abandon persona and the checks that go with it.
    pub abandon: super::abandon_oracle::AbandonState,
    /// Resident memory of this process over the run, and the growth gate's verdict.
    pub memory: super::memory::MemoryLog,
    /// States the personas put the system in on purpose, which the checks allow.
    pub intents: super::intent::IntentLog,
    /// Epoch milliseconds at `started`, to place exported metrics on the run's clock.
    pub started_epoch_ms: i64,
    /// Skipped samples and the session timeouts of each sampler pool.
    pub samplers: super::sampling::SamplerLog,
    /// When each periodic check last had an answer.
    pub evidence: super::sampling::Evidence,
    /// Postgres backends, connections, prepared statements and idle rates.
    pub resources: super::resources::ResourceLog,
    pub admin_latency: super::admin_latency::AdminLatency,
    pub drains: super::drain_check::DrainLog,
    /// When each lane's claim cursor was seen moving.
    pub progress: super::maintenance_checks::ProgressLog,
    /// The queue ring's pin and the maintenance leader, read from the database.
    pub rings: super::maintenance_checks::RingLog,
    load_started_ms: AtomicI64,
    chaos_until_ms: AtomicI64,
}

const INCOMPLETE_REPEATS_LOGGED: u32 = 50;

/// The reason in an incomplete check's summary, without the ids and counts that differ between
/// repeats: words holding a digit are left out.
fn incomplete_reason(summary: &str) -> String {
    summary
        .split_whitespace()
        .filter(|word| !word.contains(|c: char| c.is_ascii_digit()))
        .take(16)
        .collect::<Vec<_>>()
        .join(" ")
}

impl Shared {
    pub fn new(config: SoakConfig, info: ServerInfo, budget: Budget) -> Arc<Self> {
        let stats = Persona::ALL
            .into_iter()
            .map(|persona| (persona, Stats::default()))
            .collect();
        Arc::new(Self {
            config,
            info,
            started: Instant::now(),
            ledger: Ledger::new(),
            gate_proof: OnceLock::new(),
            queues: QueueRegistry::default(),
            budget,
            load_stop: Stop::new(),
            drain_stop: Stop::new(),
            timeline: Mutex::new(Vec::new()),
            violations: Mutex::new(Vec::new()),
            oracle_incomplete: AtomicBool::new(false),
            incomplete_reasons: Mutex::new(HashMap::new()),
            findings: Mutex::new(Vec::new()),
            stats,
            run: Stats::default(),
            ui: Default::default(),
            python_active: AtomicI64::new(0),
            quiesced: std::sync::atomic::AtomicBool::new(false),
            python: Mutex::new(None),
            fleets: Mutex::new(HashMap::new()),
            shardops: Default::default(),
            abandon: Default::default(),
            memory: Default::default(),
            intents: Default::default(),
            started_epoch_ms: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|elapsed| elapsed.as_millis() as i64)
                .unwrap_or(0),
            samplers: Default::default(),
            evidence: Default::default(),
            resources: Default::default(),
            admin_latency: Default::default(),
            drains: Default::default(),
            progress: Default::default(),
            rings: Default::default(),
            load_started_ms: AtomicI64::new(0),
            chaos_until_ms: AtomicI64::new(0),
        })
    }

    pub fn started_load(&self, _at: Instant) {
        self.load_started_ms.store(self.now_ms(), Ordering::Relaxed);
    }

    /// Run time at which the load phase began.
    pub fn load_started_ms(&self) -> i64 {
        self.load_started_ms.load(Ordering::Relaxed)
    }

    /// Declares an intent for `queue` (a logical or physical name), or for the whole run
    /// with `None`, until the returned guard drops. A paused or unserved queue that is
    /// registered also counts as held by the stall check while the guard lives.
    pub fn declare(
        self: &Arc<Self>,
        queue: Option<&str>,
        intent: super::intent::Intent,
        detail: impl Into<String>,
    ) -> super::intent::IntentGuard {
        let id = self.intents.begin(queue, intent, detail, self.now_ms());
        let held = queue
            .filter(|_| intent.holds())
            .and_then(|queue| self.queues.get(queue));
        super::intent::IntentGuard::new(self.clone(), id, held)
    }

    /// Records a skipped sample of `sampler`: a query a sampler bound cut short is counted
    /// and reported, any other failure too, with the first few noted on the timeline.
    pub fn sample_skipped(&self, sampler: &str, error: &sqlx::Error) {
        let reason = super::sampling::skip_reason(error).unwrap_or("error");
        let count = self.samplers.skipped(sampler, reason, &error.to_string());
        if count <= 3 {
            self.note(
                "sampler",
                format!("{sampler} sample skipped ({reason}): {error}"),
            );
        }
    }

    /// An oracle query failed: a timeout the sampler pools set skips the sample, any other
    /// failure leaves the oracle incomplete.
    pub fn oracle_query_failed(&self, check: &str, error: &sqlx::Error) {
        if super::sampling::skip_reason(error).is_some() {
            self.sample_skipped(&format!("oracle.{check}"), error);
            self.evidence.skipped(check);
        } else {
            self.incomplete(format!("{check} query failed: {error}"), vec![]);
        }
    }

    /// Longest stretch a periodic check may go without an answer: a stall that began and
    /// ended inside a longer one could have been seen by no sample.
    fn evidence_limit_ms(&self) -> i64 {
        (self.config.stall_window + self.config.chaos_slack).as_millis() as i64
    }

    /// Every query of the periodic check `check` answered. Skipped samples that left it
    /// unanswered for too long make the oracle incomplete.
    pub fn check_answered(&self, check: &str) {
        self.samplers.ok(&format!("oracle.{check}"));
        if let Some(gap_ms) = self.evidence.answered(
            check,
            self.now_ms(),
            self.load_started_ms(),
            self.evidence_limit_ms(),
        ) {
            self.incomplete(
                format!("every {check} sample was skipped for {} s", gap_ms / 1000),
                vec![],
            );
        }
    }

    /// Makes the oracle incomplete for each periodic check that was still unanswered when
    /// its sampling ended.
    pub fn close_evidence(&self) {
        for (check, gap_ms) in self.evidence.open_gaps(
            self.now_ms(),
            self.load_started_ms(),
            self.evidence_limit_ms(),
        ) {
            self.report_open_gap(&check, gap_ms);
        }
    }

    /// Ends one periodic check whose sampling stopped before the others', making the oracle
    /// incomplete when it was still unanswered.
    pub fn close_check(&self, check: &str) {
        if let Some(gap_ms) = self.evidence.close(
            check,
            self.now_ms(),
            self.load_started_ms(),
            self.evidence_limit_ms(),
        ) {
            self.report_open_gap(check, gap_ms);
        }
    }

    fn report_open_gap(&self, check: &str, gap_ms: i64) {
        self.incomplete(
            format!(
                "the last {check} samples were all skipped, for {} s",
                gap_ms / 1000
            ),
            vec![],
        );
    }

    pub fn now_ms(&self) -> i64 {
        self.started.elapsed().as_millis() as i64
    }

    pub fn stats(&self, persona: Persona) -> &Stats {
        &self.stats[&persona]
    }

    pub fn note(&self, source: &str, text: impl Into<String>) {
        let text = text.into();
        let at_ms = self.now_ms();
        eprintln!("[{:>7.1}s] {source:<6} {text}", at_ms as f64 / 1000.0);
        self.timeline.lock().expect("timeline").push(TimelineEvent {
            at_ms,
            source: source.to_string(),
            text,
        });
    }

    /// Marks a disruptive window (kill, failover, connection termination) so that the
    /// time-based checks allow the system its recovery time.
    pub fn chaos_window(&self, duration: std::time::Duration) {
        let now = self.now_ms();
        let until = now + duration.as_millis() as i64;
        self.chaos_until_ms.fetch_max(until, Ordering::Relaxed);
        self.intents.window(
            None,
            super::intent::Intent::Disruption,
            "chaos window",
            now,
            until,
        );
    }

    /// Recovery time the time-based checks allow during a disruptive window: the configured
    /// slack, plus the completion stall while one has been run, since claiming and promotion
    /// wait on the stalled tables for its whole length.
    pub fn chaos_slack(&self) -> std::time::Duration {
        let stalled = self.memory.stalled_for();
        self.config.chaos_slack + stalled
    }

    pub fn chaos_active(&self) -> bool {
        self.now_ms() < self.chaos_until_ms.load(Ordering::Relaxed)
    }

    pub fn violation(&self, kind: &str, summary: impl Into<String>, rows: Vec<String>) {
        let violation = Violation {
            kind: kind.to_string(),
            at_ms: self.now_ms(),
            during_chaos: self.chaos_active(),
            summary: summary.into(),
            rows,
        };
        eprintln!(
            "[{:>7.1}s] VIOLATION {}: {}",
            violation.at_ms as f64 / 1000.0,
            violation.kind,
            violation.summary
        );
        self.violations.lock().expect("violations").push(violation);
    }

    /// As [`Shared::violation`], placed at `at_ms` on the run's clock: for checks judged
    /// after the run, so the reproducer's timeline is the one around the violating samples.
    pub fn violation_at(
        &self,
        kind: &str,
        at_ms: i64,
        summary: impl Into<String>,
        rows: Vec<String>,
    ) {
        let violation = Violation {
            kind: kind.to_string(),
            at_ms,
            during_chaos: false,
            summary: summary.into(),
            rows,
        };
        eprintln!(
            "[{:>7.1}s] VIOLATION {} (at {:.1}s): {}",
            self.now_ms() as f64 / 1000.0,
            violation.kind,
            at_ms as f64 / 1000.0,
            violation.summary
        );
        self.violations.lock().expect("violations").push(violation);
    }

    /// Marks the evidence incomplete. The first check of each distinct reason is a violation;
    /// repeats of a reason are logged, up to [`INCOMPLETE_REPEATS_LOGGED`] in all.
    pub fn incomplete(&self, summary: impl Into<String>, rows: Vec<String>) {
        let summary = summary.into();
        self.run.add("oracle_incomplete_checks", 1);
        self.oracle_incomplete.store(true, Ordering::Relaxed);
        let seen = {
            let mut reasons = self.incomplete_reasons.lock().expect("incomplete reasons");
            let seen = reasons.entry(incomplete_reason(&summary)).or_insert(0);
            *seen += 1;
            *seen
        };
        if seen == 1 {
            self.violation("oracle_incomplete", summary, rows);
        } else if seen <= INCOMPLETE_REPEATS_LOGGED {
            eprintln!(
                "[{:>7.1}s] oracle_incomplete again ({seen}): {summary} {}",
                self.now_ms() as f64 / 1000.0,
                rows.join(" ")
            );
        }
    }

    /// Records a non-fatal finding: something worth a bug report that is not one of the
    /// invariants the soak fails on.
    pub fn finding(&self, kind: &str, summary: impl Into<String>, rows: Vec<String>) {
        let finding = Violation {
            kind: kind.to_string(),
            at_ms: self.now_ms(),
            during_chaos: self.chaos_active(),
            summary: summary.into(),
            rows,
        };
        eprintln!(
            "[{:>7.1}s] FINDING {}: {}",
            finding.at_ms as f64 / 1000.0,
            finding.kind,
            finding.summary
        );
        self.findings.lock().expect("findings").push(finding);
    }

    /// Records a successful operator cancel: the job may legitimately end cancelled, a
    /// handler must not start after it, and it must not overwrite a completion.
    pub fn record_operator_cancel(
        &self,
        persona: Persona,
        job_id: i64,
        run_lease: i64,
        completed_before: bool,
        call_started_ms: u32,
    ) {
        let now = self.now_ms() as u32;
        self.stats(persona).add("cancelled", 1);
        self.ledger.with(
            job_id,
            || JobRecord::new(persona, u32::MAX, now, expect::ANY_TERMINAL, 0),
            |record| {
                record.flags |= flag::OPERATOR_REMOVED | flag::OPERATOR_CANCEL_OK;
                record.operator_cancel_ms = now;
                record.operator_cancel_run_lease = Some(run_lease);
            },
        );
        if completed_before {
            self.violation(
                "cancel_overwrote_completed",
                format!("operator cancel of job {job_id} succeeded after it was reported completed (call began at {call_started_ms} ms)"),
                vec![format!("{{\"job_id\":{job_id}}}")],
            );
        }
    }

    pub fn fleet(&self, name: &str) -> Option<Arc<Fleet>> {
        self.fleets.lock().expect("fleets").get(name).cloned()
    }

    pub fn fleets_of(&self, persona: Persona) -> Vec<Arc<Fleet>> {
        self.fleets
            .lock()
            .expect("fleets")
            .values()
            .filter(|fleet| fleet.persona == persona)
            .cloned()
            .collect()
    }

    /// Records that a handler returned `Completed`, in the ledger and, with the gate proof
    /// on, as a durable handler-return witness. A return is not a commit.
    pub async fn record_completed_return(&self, persona: Persona, job: &JobRow) {
        if let Some(proof) = self.gate_proof.get() {
            let started = Instant::now();
            if let Err(error) = proof.returned_completed(job, persona.name()).await {
                self.incomplete(error, vec![]);
                self.run.add("gate_handler_return_write_failures", 1);
            }
            self.run.add(
                "gate_handler_return_write_us",
                started.elapsed().as_micros().min(i64::MAX as u128) as i64,
            );
        }
        self.ledger.mark(job.id, flag::RETURNED_COMPLETED);
    }

    /// Records the start of a handler. Hold the returned guard for the duration of
    /// `perform`; dropping it, including when the runtime is killed, ends the execution.
    pub fn begin_execution(
        self: &Arc<Self>,
        persona: Persona,
        job: &JobRow,
        no_events: bool,
    ) -> ExecGuard {
        let queue = self.queues.get(&job.queue);
        let queue_index = queue.as_ref().map_or(u32::MAX, |queue| queue.index);
        let now = self.now_ms() as u32;
        let default_flags = if no_events { flag::NO_EVENTS } else { 0 };
        let deadline_ms = job.deadline_at.map_or(0, |deadline| {
            let left_ms = (deadline - chrono::Utc::now()).num_milliseconds();
            (i64::from(now) + left_ms).clamp(1, i64::from(u32::MAX)) as u32
        });
        let (ran_after_cancel, second_start) = self.ledger.with(
            job.id,
            || {
                JobRecord::new(
                    persona,
                    queue_index,
                    now,
                    expect::ANY_TERMINAL,
                    default_flags,
                )
            },
            |record| {
                let second_start = (record.in_flight > 0).then(|| SecondStart {
                    excuse: record.second_start_excuse(now),
                    start_ms: record.last_start_ms,
                    run_lease: record.latest_run_lease,
                    rescued: record.has(flag::RESCUED),
                });
                record.overlapped |= second_start.is_some();
                record.in_flight = record.in_flight.saturating_add(1);
                record.executions = record.executions.saturating_add(1);
                record.max_attempt = record.max_attempt.max(job.attempt);
                record.latest_run_lease = record.latest_run_lease.max(job.run_lease);
                if record.first_start_ms == 0 {
                    record.first_start_ms = now.max(1);
                }
                record.last_start_ms = now;
                record.deadline_ms = deadline_ms;
                // Cancelling a running handler is cooperative: the attempt
                // the cancel closed was claimed before it and may still reach
                // its handler afterwards. The completion check below and the
                // final verdict make sure that attempt never counts as done.
                // Any other attempt starting after the cancel was claimed
                // after it.
                let ran_after_cancel = record.operator_cancel_ms != 0
                    && now > record.operator_cancel_ms
                    && record.operator_cancel_run_lease != Some(job.run_lease);
                (ran_after_cancel, second_start)
            },
        );
        if ran_after_cancel {
            self.violation(
                "ran_after_cancel",
                format!("job {} started after its operator cancel committed", job.id),
                vec![format!(
                    "{{\"job_id\":{},\"queue\":\"{}\",\"attempt\":{}}}",
                    job.id, job.queue, job.attempt
                )],
            );
        }
        if let Some(first) = second_start {
            self.report_second_start(persona, job, first);
        }
        if let Some(name) = job
            .metadata
            .get("cron_name")
            .and_then(|value| value.as_str())
        {
            let fire = job
                .metadata
                .get("cron_fire_time")
                .and_then(|value| value.as_str())
                .unwrap_or_default();
            // Manually triggered jobs carry the schedule's name but no fire time.
            if !fire.is_empty()
                && !self
                    .ledger
                    .note_cron_fire(name.to_string(), fire.to_string(), job.id)
            {
                self.violation(
                    "cron_double_fire",
                    format!(
                        "cron {name} fire {fire} produced more than one job (latest {})",
                        job.id
                    ),
                    vec![],
                );
            }
        }
        if let Some(queue) = &queue {
            queue.started.fetch_add(1, Ordering::Relaxed);
        }
        self.stats(persona).add("executions", 1);
        ExecGuard {
            _flight: InFlightGuard::new(queue),
            shared: self.clone(),
            job_id: job.id,
        }
    }

    /// A job started while the handler of an earlier attempt still ran.
    fn report_second_start(&self, persona: Persona, job: &JobRow, first: SecondStart) {
        let stats = self.stats(persona);
        stats.add("overlapping_executions", 1);
        if let Some(reason) = first.excuse {
            stats.add(&format!("overlapping_{reason}"), 1);
            return;
        }
        stats.add("overlapping_live", 1);
        let summary = format!(
            "job {} on {} started again at attempt {} while the live attempt that started at \
             {:.1}s still ran",
            job.id,
            job.queue,
            job.attempt,
            f64::from(first.start_ms) / 1000.0,
        );
        if self.config.live_jobs_stay_fresh() {
            self.violation(
                "live_job_started_twice",
                summary,
                vec![format!(
                    "{{\"job_id\":{},\"queue\":\"{}\",\"attempt\":{},\"run_lease\":{},\
                     \"first_start_ms\":{},\"first_run_lease\":{},\"rescued_event\":{}}}",
                    job.id,
                    job.queue,
                    job.attempt,
                    job.run_lease,
                    first.start_ms,
                    first.run_lease,
                    first.rescued
                )],
            );
        } else if stats.get("overlapping_live") <= SECOND_STARTS_NOTED {
            self.note(persona.name(), summary);
        }
    }

    /// Records a lifecycle event emitted by a runtime after the transition committed.
    pub fn on_event(&self, event: &UntypedJobEvent) {
        let job = event.job();
        let now = self.now_ms() as u32;
        let queue_index = self
            .queues
            .get(&job.queue)
            .map_or(u32::MAX, |queue| queue.index);
        let persona = self
            .queues
            .get(&job.queue)
            .map_or(Persona::Chaos, |queue| queue.persona);
        let mut double_complete = false;
        let mut cancelled_attempt_completed = false;
        self.ledger.with(
            job.id,
            || JobRecord::new(persona, queue_index, now, expect::ANY_TERMINAL, 0),
            |record| match event {
                UntypedJobEvent::Completed { .. } => {
                    record.note_terminal(job.run_lease);
                    record.completed_events = record.completed_events.saturating_add(1);
                    record.completed_event_ms = now;
                    record.flags |= flag::COMPLETED_EVENT;
                    double_complete = record.completed_events > 1 && !record.has(flag::DLQ_RETRIED);
                    cancelled_attempt_completed =
                        record.operator_cancel_run_lease == Some(job.run_lease);
                }
                UntypedJobEvent::Exhausted { .. } => {
                    record.note_terminal(job.run_lease);
                    record.exhausted_events = record.exhausted_events.saturating_add(1);
                    record.flags |= flag::EXHAUSTED;
                }
                UntypedJobEvent::Cancelled { .. } => {
                    record.note_terminal(job.run_lease);
                    record.cancel_events = record.cancel_events.saturating_add(1);
                    record.flags |= flag::HANDLER_CANCELLED;
                }
                UntypedJobEvent::Rescued { .. } => record.flags |= flag::RESCUED,
                _ => {}
            },
        );
        match event {
            UntypedJobEvent::Rescued { reason, .. } => {
                if persona == Persona::ShardOps {
                    self.note(
                        "events",
                        format!(
                            "job {} on {} rescued ({}) at attempt {}",
                            job.id,
                            job.queue,
                            reason.as_str(),
                            job.attempt
                        ),
                    );
                }
                self.stats(persona)
                    .add(&format!("rescued_{}", reason.as_str()), 1);
            }
            UntypedJobEvent::Exhausted { .. } => self.stats(persona).add("exhausted", 1),
            UntypedJobEvent::Completed { .. } => self.stats(persona).add("completed_events", 1),
            UntypedJobEvent::Cancelled { .. } => self.stats(persona).add("handler_cancelled", 1),
            UntypedJobEvent::Retried { .. } => self.stats(persona).add("retried", 1),
            _ => {}
        }
        if cancelled_attempt_completed {
            self.violation(
                "cancelled_attempt_completed",
                format!(
                    "job {} attempt {} was reported completed after an operator cancel of that attempt succeeded",
                    job.id, job.run_lease
                ),
                vec![format!(
                    "{{\"job_id\":{},\"queue\":\"{}\",\"run_lease\":{}}}",
                    job.id, job.queue, job.run_lease
                )],
            );
        }
        if double_complete {
            self.violation(
                "duplicate_terminal_event",
                format!("job {} reported completed more than once", job.id),
                vec![format!(
                    "{{\"job_id\":{},\"queue\":\"{}\"}}",
                    job.id, job.queue
                )],
            );
        }
    }
}

/// Second starts of live jobs written to the timeline, for each persona. All are counted.
const SECOND_STARTS_NOTED: i64 = 50;

/// What the ledger held about the earlier attempt when a job started while that attempt's
/// handler still ran.
struct SecondStart {
    excuse: Option<&'static str>,
    start_ms: u32,
    run_lease: i64,
    rescued: bool,
}

pub struct ExecGuard {
    _flight: InFlightGuard,
    shared: Arc<Shared>,
    job_id: i64,
}

impl Drop for ExecGuard {
    fn drop(&mut self) {
        self.shared.ledger.with(
            self.job_id,
            || JobRecord::new(Persona::Chaos, u32::MAX, 0, expect::ANY_TERMINAL, 0),
            |record| record.in_flight = record.in_flight.saturating_sub(1),
        );
    }
}
