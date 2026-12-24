//! Sampler hygiene: what each oracle and sampler query ran under, and the samples a
//! timeout skipped. A skipped sample is counted and reported, never dropped silently.

use serde::Serialize;
use std::collections::BTreeMap;
use std::sync::Mutex;

/// The last answered sample of each check whose misses are only skipped, not failures.
#[derive(Default)]
pub struct Evidence {
    checks: Mutex<BTreeMap<String, CheckEvidence>>,
}

#[derive(Default)]
struct CheckEvidence {
    last_ok_ms: Option<i64>,
    skips_since: u64,
}

impl CheckEvidence {
    fn open_gap(&self, now_ms: i64, started_ms: i64, limit_ms: i64) -> Option<i64> {
        let gap = now_ms - self.last_ok_ms.unwrap_or(started_ms);
        (self.skips_since > 0 && (self.last_ok_ms.is_none() || gap > limit_ms)).then_some(gap)
    }
}

impl Evidence {
    /// Records an answered sample. Returns the length of the gap it closed when samples
    /// were skipped for longer than `limit_ms`.
    pub fn answered(
        &self,
        check: &str,
        now_ms: i64,
        started_ms: i64,
        limit_ms: i64,
    ) -> Option<i64> {
        let mut checks = self.checks.lock().expect("evidence");
        let entry = checks.entry(check.to_string()).or_default();
        let gap = now_ms - entry.last_ok_ms.unwrap_or(started_ms);
        let starved = entry.skips_since > 0 && gap > limit_ms;
        entry.last_ok_ms = Some(now_ms);
        entry.skips_since = 0;
        starved.then_some(gap)
    }

    pub fn skipped(&self, check: &str) {
        self.checks
            .lock()
            .expect("evidence")
            .entry(check.to_string())
            .or_default()
            .skips_since += 1;
    }

    /// Starts a check over that was not due, such as a sample of a process that is not
    /// running. Its time does not count as unwatched.
    pub fn not_due(&self, check: &str, now_ms: i64) {
        if let Some(entry) = self.checks.lock().expect("evidence").get_mut(check) {
            entry.last_ok_ms = Some(now_ms);
            entry.skips_since = 0;
        }
    }

    /// Ends `check`, whose sampling stopped, and forgets it. Returns the length of the gap it
    /// leaves open, judged as [`Self::open_gaps`] does.
    pub fn close(&self, check: &str, now_ms: i64, started_ms: i64, limit_ms: i64) -> Option<i64> {
        self.checks
            .lock()
            .expect("evidence")
            .remove(check)
            .and_then(|entry| entry.open_gap(now_ms, started_ms, limit_ms))
    }

    /// When sampling ends, or part of it does: the checks that were never answered, or whose last skipped
    /// samples left more than `limit_ms` unwatched, with the length of that gap. A later
    /// call only reports checks that skipped samples again.
    pub fn open_gaps(&self, now_ms: i64, started_ms: i64, limit_ms: i64) -> Vec<(String, i64)> {
        self.checks
            .lock()
            .expect("evidence")
            .iter_mut()
            .filter_map(|(check, entry)| {
                let gap = entry.open_gap(now_ms, started_ms, limit_ms);
                entry.skips_since = 0;
                gap.map(|gap| (check.clone(), gap))
            })
            .collect()
    }
}

/// Why a query gave up without an answer, when it was one of the bounds the samplers set
/// on purpose rather than a failure of the check.
pub fn skip_reason(error: &sqlx::Error) -> Option<&'static str> {
    match error {
        sqlx::Error::Database(database) => match database.code().as_deref() {
            Some("57014") => Some("statement_timeout"),
            Some("55P03") => Some("lock_timeout"),
            _ => None,
        },
        sqlx::Error::PoolTimedOut => Some("pool_timeout"),
        _ => None,
    }
}

#[derive(Debug, Clone, Default, Serialize)]
pub struct SamplerStats {
    pub ok: u64,
    pub skipped: BTreeMap<String, u64>,
    pub last_skip: Option<String>,
}

#[derive(Default)]
pub struct SamplerLog {
    samplers: Mutex<BTreeMap<String, SamplerStats>>,
    /// Pool name to the `statement_timeout` and `lock_timeout` its sessions run under.
    pools: Mutex<BTreeMap<String, String>>,
}

impl SamplerLog {
    pub fn ok(&self, sampler: &str) {
        self.samplers
            .lock()
            .expect("sampler log")
            .entry(sampler.to_string())
            .or_default()
            .ok += 1;
    }

    /// Records a skipped sample; returns how many `reason` skips the sampler has had.
    pub fn skipped(&self, sampler: &str, reason: &str, detail: &str) -> u64 {
        let mut samplers = self.samplers.lock().expect("sampler log");
        let stats = samplers.entry(sampler.to_string()).or_default();
        stats.last_skip = Some(detail.chars().take(300).collect());
        let count = stats.skipped.entry(reason.to_string()).or_default();
        *count += 1;
        *count
    }

    pub fn register_pool(&self, pool: &str, settings: String) {
        self.pools
            .lock()
            .expect("sampler pools")
            .insert(pool.to_string(), settings);
    }

    pub fn stats(&self) -> BTreeMap<String, SamplerStats> {
        self.samplers.lock().expect("sampler log").clone()
    }

    pub fn pools(&self) -> BTreeMap<String, String> {
        self.pools.lock().expect("sampler pools").clone()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_check_whose_samples_were_all_skipped_leaves_a_gap() {
        let evidence = Evidence::default();
        assert_eq!(evidence.answered("stall", 5_000, 0, 60_000), None);
        evidence.skipped("stall");
        assert_eq!(evidence.answered("stall", 20_000, 0, 60_000), None);
        // A slow but answered check is no gap; skipped samples are.
        assert_eq!(evidence.answered("stall", 100_000, 0, 60_000), None);
        evidence.skipped("stall");
        assert_eq!(evidence.answered("stall", 180_000, 0, 60_000), Some(80_000));

        assert!(evidence.open_gaps(400_000, 0, 60_000).is_empty());
        evidence.skipped("stall");
        evidence.skipped("promotion");
        assert_eq!(
            evidence.open_gaps(200_000, 190_000, 60_000),
            vec![("promotion".to_string(), 10_000)],
            "a check never answered counts however short the run"
        );
        assert!(
            evidence.open_gaps(400_000, 0, 60_000).is_empty(),
            "a check that stopped sampling is not reported again"
        );
        evidence.skipped("stall");
        evidence.skipped("promotion");
        assert_eq!(evidence.open_gaps(400_000, 0, 60_000).len(), 2);
        evidence.skipped("stall");
        evidence.not_due("stall", 500_000);
        assert!(evidence.open_gaps(700_000, 0, 60_000).is_empty());
    }

    #[test]
    fn closing_a_check_reports_its_open_gap_once() {
        let evidence = Evidence::default();
        evidence.answered("lanes", 5_000, 0, 60_000);
        evidence.skipped("lanes");
        evidence.skipped("stall");
        assert_eq!(evidence.close("lanes", 200_000, 0, 60_000), Some(195_000));
        assert_eq!(evidence.close("lanes", 400_000, 0, 60_000), None);
        assert_eq!(
            evidence.open_gaps(400_000, 0, 60_000),
            vec![("stall".to_string(), 400_000)],
            "closing one check leaves the others"
        );
        evidence.answered("placement", 5_000, 0, 60_000);
        evidence.skipped("placement");
        assert_eq!(evidence.close("placement", 20_000, 0, 60_000), None);
        assert!(evidence.open_gaps(400_000, 0, 60_000).is_empty());
    }

    #[test]
    fn skips_are_counted_by_reason() {
        let log = SamplerLog::default();
        log.ok("stall");
        assert_eq!(log.skipped("stall", "statement_timeout", "canceled"), 1);
        assert_eq!(
            log.skipped("stall", "statement_timeout", "canceled again"),
            2
        );
        assert_eq!(log.skipped("stall", "lock_timeout", "lock"), 1);
        let stats = log.stats();
        assert_eq!(stats["stall"].ok, 1);
        assert_eq!(stats["stall"].skipped["statement_timeout"], 2);
        assert_eq!(stats["stall"].last_skip.as_deref(), Some("lock"));
        assert_eq!(
            skip_reason(&sqlx::Error::PoolTimedOut),
            Some("pool_timeout")
        );
        assert_eq!(skip_reason(&sqlx::Error::RowNotFound), None);
    }
}
