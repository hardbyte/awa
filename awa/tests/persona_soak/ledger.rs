//! The client-side ledger: every job a persona enqueued, what the workers saw, and
//! what the system reported back. The database may prune terminal rows long before
//! the run ends, so the ledger is the oracle's memory of outcomes.

use super::config::Persona;
use std::collections::HashMap;
use std::sync::Mutex;

const SHARDS: usize = 64;

/// NO_EVENTS workloads keep their fast path; durable loss detection covers
/// this deterministic sample, chosen from the immutable assigned job ID.
pub const TERMINAL_PROOF_STRIDE: i64 = 64;

pub fn samples_terminal_proof(job_id: i64) -> bool {
    job_id.rem_euclid(TERMINAL_PROOF_STRIDE) == 0
}

/// What a job is allowed to end as.
pub mod expect {
    pub const COMPLETED: u8 = 1;
    /// Failed, which with the DLQ enabled means a DLQ row.
    pub const FAILED: u8 = 2;
    pub const CANCELLED: u8 = 4;
    pub const ANY_TERMINAL: u8 = COMPLETED | FAILED | CANCELLED;
}

/// Facts about a job, accumulated as the run proceeds.
pub mod flag {
    /// An operator cancel, drain or purge may legitimately have removed the job.
    pub const OPERATOR_REMOVED: u32 = 1 << 0;
    pub const OPERATOR_CANCEL_OK: u32 = 1 << 1;
    pub const OPERATOR_MOVED: u32 = 1 << 2;
    pub const DLQ_RETRIED: u32 = 1 << 3;
    pub const HANDLER_CANCELLED: u32 = 1 << 4;
    pub const RESCUED: u32 = 1 << 5;
    pub const EXHAUSTED: u32 = 1 << 6;
    pub const COMPLETED_EVENT: u32 = 1 << 7;
    pub const RETURNED_COMPLETED: u32 = 1 << 8;
    /// The job is served by a firehose queue where lifecycle events are not collected.
    pub const NO_EVENTS: u32 = 1 << 9;
    /// First seen at execution time (cron-created); not enqueued by a producer.
    pub const UNREGISTERED: u32 = 1 << 10;
    /// A DLQ row for this job was purged by an operator.
    pub const DLQ_PURGED: u32 = 1 << 11;
    pub const CHAOS_VICTIM: u32 = 1 << 12;
    /// Terminal rows read from the store for jobs whose runtime reports no lifecycle events.
    pub const DB_SEEN_COMPLETED: u32 = 1 << 13;
    pub const DB_SEEN_FAILED: u32 = 1 << 14;
    pub const DB_SEEN_CANCELLED: u32 = 1 << 15;
    /// How a firehose job was enqueued.
    pub const SRC_BURST: u32 = 1 << 16;
    pub const SRC_COPY: u32 = 1 << 17;
    pub const SRC_STEADY: u32 = 1 << 18;
    /// The handler was about to return a cancel. The cancelled event follows the commit, so
    /// a runtime killed in between never reports it.
    pub const RETURNED_CANCELLED: u32 = 1 << 19;
}

#[derive(Debug, Clone)]
pub struct JobRecord {
    pub persona: Persona,
    pub queue: u32,
    pub enqueued_ms: u32,
    pub expect: u8,
    pub flags: u32,
    pub executions: u16,
    pub in_flight: u8,
    pub overlapped: bool,
    pub max_attempt: i16,
    pub latest_run_lease: i64,
    pub terminal_run_lease: Option<i64>,
    pub first_start_ms: u32,
    pub last_start_ms: u32,
    /// The deadline of the attempt that started last, 0 if it has none.
    pub deadline_ms: u32,
    pub completed_events: u8,
    pub exhausted_events: u8,
    pub cancel_events: u8,
    pub completed_event_ms: u32,
    /// When an operator cancel on this job committed, 0 if none.
    pub operator_cancel_ms: u32,
    /// The run lease of the row that operator cancel returned: the attempt it
    /// cancelled, or for a job that was not running, the attempt a later
    /// claim would have superseded.
    pub operator_cancel_run_lease: Option<i64>,
}

impl JobRecord {
    pub fn new(persona: Persona, queue: u32, enqueued_ms: u32, expect: u8, flags: u32) -> Self {
        Self {
            persona,
            queue,
            enqueued_ms,
            expect,
            flags,
            executions: 0,
            in_flight: 0,
            overlapped: false,
            max_attempt: 0,
            latest_run_lease: 0,
            terminal_run_lease: None,
            first_start_ms: 0,
            last_start_ms: 0,
            deadline_ms: 0,
            completed_events: 0,
            exhausted_events: 0,
            cancel_events: 0,
            completed_event_ms: 0,
            operator_cancel_ms: 0,
            operator_cancel_run_lease: None,
        }
    }

    /// Why a job may start at `now_ms` while a handler of an earlier attempt still runs:
    /// that attempt was over, which its handler may take a while to notice. `None` if it
    /// was a live attempt that something took the job from.
    pub fn second_start_excuse(&self, now_ms: u32) -> Option<&'static str> {
        if self.deadline_ms != 0 && now_ms >= self.deadline_ms {
            Some("past_deadline")
        } else if self.has(flag::DLQ_RETRIED) {
            Some("operator_retried")
        } else if self.operator_cancel_ms != 0 || self.has(flag::OPERATOR_REMOVED) {
            Some("operator_cancelled")
        } else {
            None
        }
    }

    pub fn note_terminal(&mut self, run_lease: i64) {
        if self.terminal_run_lease.is_none_or(|old| run_lease > old) {
            // DB outcome bits belong to the newest proven attempt. A later
            // lifecycle proof also supersedes an older observed DB state.
            self.flags &=
                !(flag::DB_SEEN_COMPLETED | flag::DB_SEEN_FAILED | flag::DB_SEEN_CANCELLED);
            self.terminal_run_lease = Some(run_lease);
        }
    }

    pub fn note_observed_terminal(&mut self, run_lease: i64, state: &str) {
        self.note_terminal(run_lease);
        if self.terminal_run_lease == Some(run_lease) {
            // The query is unordered: an older row can follow a newer proof.
            // Different states at the same lease remain visible as a conflict.
            self.flags |= match state {
                "completed" => flag::DB_SEEN_COMPLETED,
                "failed" => flag::DB_SEEN_FAILED,
                "cancelled" => flag::DB_SEEN_CANCELLED,
                _ => 0,
            };
        }
    }

    pub fn has_durable_terminal(&self) -> bool {
        self.terminal_run_lease
            .is_some_and(|lease| lease >= self.latest_run_lease)
    }

    pub fn has(&self, flag: u32) -> bool {
        self.flags & flag != 0
    }
}

pub struct Ledger {
    shards: Vec<Mutex<HashMap<i64, JobRecord>>>,
    /// `(cron name, fire time)` -> job ids executed for it; more than one is a fencing failure.
    cron_fires: Mutex<HashMap<(String, String), Vec<i64>>>,
}

impl Default for Ledger {
    fn default() -> Self {
        Self::new()
    }
}

impl Ledger {
    pub fn new() -> Self {
        Self {
            shards: (0..SHARDS).map(|_| Mutex::new(HashMap::new())).collect(),
            cron_fires: Mutex::new(HashMap::new()),
        }
    }

    fn shard(&self, id: i64) -> &Mutex<HashMap<i64, JobRecord>> {
        &self.shards[(id as u64 % SHARDS as u64) as usize]
    }

    /// Records an enqueue. A fast worker can run the job before its producer gets here, so
    /// an existing record keeps what the workers already reported.
    pub fn register(&self, id: i64, record: JobRecord) {
        let mut shard = self.shard(id).lock().expect("ledger");
        match shard.get_mut(&id) {
            Some(existing) => {
                existing.persona = record.persona;
                existing.queue = record.queue;
                existing.enqueued_ms = record.enqueued_ms;
                existing.expect = record.expect;
                existing.flags = (existing.flags | record.flags) & !flag::UNREGISTERED;
            }
            None => {
                shard.insert(id, record);
            }
        }
    }

    /// Applies `update` to the job's record, creating an unregistered record when the
    /// job was not enqueued by a producer (cron fires, operator moves).
    pub fn with<R>(
        &self,
        id: i64,
        default: impl FnOnce() -> JobRecord,
        update: impl FnOnce(&mut JobRecord) -> R,
    ) -> R {
        let mut shard = self.shard(id).lock().expect("ledger");
        let record = shard.entry(id).or_insert_with(|| {
            let mut record = default();
            record.flags |= flag::UNREGISTERED;
            record
        });
        update(record)
    }

    pub fn mark(&self, id: i64, flags: u32) {
        if let Some(record) = self.shard(id).lock().expect("ledger").get_mut(&id) {
            record.flags |= flags;
        }
    }

    pub fn mark_many(&self, ids: &[i64], flags: u32) {
        for id in ids {
            self.mark(*id, flags);
        }
    }

    /// Adds `flags` to every record for which `predicate` holds.
    pub fn mark_where(&self, predicate: impl Fn(&JobRecord) -> bool, flags: u32) -> usize {
        let mut marked = 0;
        for shard in &self.shards {
            for record in shard.lock().expect("ledger").values_mut() {
                if predicate(record) {
                    record.flags |= flags;
                    marked += 1;
                }
            }
        }
        marked
    }

    pub fn get(&self, id: i64) -> Option<JobRecord> {
        self.shard(id).lock().expect("ledger").get(&id).cloned()
    }

    pub fn len(&self) -> usize {
        self.shards
            .iter()
            .map(|shard| shard.lock().expect("ledger").len())
            .sum()
    }

    /// Calls `visit` for every record. Shards are locked one at a time.
    pub fn for_each(&self, mut visit: impl FnMut(i64, &JobRecord)) {
        for shard in &self.shards {
            let shard = shard.lock().expect("ledger");
            for (id, record) in shard.iter() {
                visit(*id, record);
            }
        }
    }

    pub fn note_cron_fire(&self, name: String, fire_time: String, job_id: i64) -> bool {
        let mut fires = self.cron_fires.lock().expect("cron fires");
        let ids = fires.entry((name, fire_time)).or_default();
        if !ids.contains(&job_id) {
            ids.push(job_id);
        }
        ids.len() == 1
    }

    pub fn cron_duplicates(&self) -> Vec<((String, String), Vec<i64>)> {
        self.cron_fires
            .lock()
            .expect("cron fires")
            .iter()
            .filter(|(_, ids)| ids.len() > 1)
            .map(|(key, ids)| (key.clone(), ids.clone()))
            .collect()
    }

    pub fn cron_fire_count(&self) -> usize {
        self.cron_fires.lock().expect("cron fires").len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_live_attempt_leaves_a_second_start_without_an_excuse() {
        let record = |deadline_ms, flags| JobRecord {
            in_flight: 1,
            deadline_ms,
            ..JobRecord::new(Persona::Mia, 0, 0, expect::ANY_TERMINAL, flags)
        };
        assert_eq!(record(0, 0).second_start_excuse(5_000), None);
        assert_eq!(record(5_001, 0).second_start_excuse(5_000), None);
        assert_eq!(record(0, flag::RESCUED).second_start_excuse(5_000), None);
        assert!(record(5_000, 0).second_start_excuse(5_000).is_some());
        for excused in [flag::DLQ_RETRIED, flag::OPERATOR_REMOVED] {
            assert!(record(0, excused).second_start_excuse(5_000).is_some());
        }
        let mut cancelled = record(0, 0);
        cancelled.operator_cancel_ms = 4_000;
        assert!(cancelled.second_start_excuse(5_000).is_some());
    }
}
