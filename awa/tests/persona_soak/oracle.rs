//! The invariant oracle: periodic checks while the load runs and a final
//! reconciliation of the client ledger against the database.

use super::ledger::{expect, flag, samples_terminal_proof, JobRecord};
use super::pgserver::PgWatch;
use super::shared::Shared;
use super::stop::Stop;
use awa::model::queue_storage::open_receipt_running_claims_sql;
use sqlx::PgPool;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

const MAX_ROWS: usize = 25;

/// The terminal checks read every row the queue ring retains. They run this often while they
/// are quick, and take at most a tenth of the time once a ring that does not turn retains
/// enough rows to slow them down.
const TERMINAL_CHECK_MIN_GAP: Duration = Duration::from_secs(10);
const TERMINAL_CHECK_MAX_GAP: Duration = Duration::from_secs(45);

/// job id, run lease, the terminal rows of that attempt.
type DuplicateRow = (i64, i64, Vec<String>);
/// job id, where it is live, terminal run lease, live run lease.
type OverlapRow = (i64, String, i64, i64);

/// count, min and max job id, min and max lane sequence.
type ForensicRow = (i64, Option<i64>, Option<i64>, Option<i64>, Option<i64>);

fn schema(shared: &Shared) -> String {
    shared
        .info
        .queue_storage_schema
        .clone()
        .unwrap_or_else(|| "awa".to_string())
}

/// Every terminal outcome the store records, one row per `(job, attempt)`.
fn terminal_cte(schema: &str) -> String {
    format!(
        "terminal AS (
            SELECT job_id, run_lease, 'done:' || state::text AS src FROM {schema}.done_entries
            UNION ALL SELECT job_id, run_lease, 'dlq' FROM {schema}.dlq_entries
            UNION ALL SELECT b.job_id, b.run_lease, 'receipt_completed'
              FROM {schema}.receipt_completion_batches c,
                   LATERAL unnest(c.job_ids, c.run_leases) AS b(job_id, run_lease)
        )"
    )
}

/// Jobs the lane cursors still consider claimable: at or after the claim cursor and
/// not tombstoned.
pub fn available_cte(schema: &str) -> String {
    available_where(schema, "")
}

/// [`available_cte`], reading only one queue slot's partitions.
fn available_in_slot_cte(schema: &str, slot: i32) -> String {
    available_where(schema, &format!("AND r.ready_slot = {slot}"))
}

fn available_where(schema: &str, slot: &str) -> String {
    format!(
        "heads AS MATERIALIZED (
            SELECT queue, priority, enqueue_shard, {schema}.sequence_next_value(seq_name) AS claim_seq
            FROM {schema}.queue_claim_heads
        ),
        available AS MATERIALIZED (
            SELECT r.job_id, r.run_lease, r.queue
            FROM {schema}.ready_entries r
            JOIN heads h ON h.queue = r.queue AND h.priority = r.priority AND h.enqueue_shard = r.enqueue_shard
            WHERE r.lane_seq >= h.claim_seq {slot}
              AND NOT EXISTS (
                SELECT 1 FROM {schema}.ready_tombstones t
                WHERE t.ready_slot = r.ready_slot AND t.ready_generation = r.ready_generation
                  AND t.queue = r.queue AND t.priority = r.priority
                  AND t.enqueue_shard = r.enqueue_shard AND t.lane_seq = r.lane_seq
              )
        )"
    )
}

/// queue, priority, enqueue shard, backlog, claim cursor.
type LaneCursorRow = (String, i16, i16, i64, i64);

#[derive(Default)]
struct StallTracker {
    /// queue -> (claim cursor, millis when the cursor last moved, already reported)
    cursors: HashMap<String, (i64, i64, bool)>,
}

pub struct Oracle {
    shared: Arc<Shared>,
    pool: PgPool,
    watch: Arc<PgWatch>,
    stall: StallTracker,
    last_cancel_scan_ms: i64,
    reported_duplicates: std::collections::HashSet<(i64, i64)>,
    reported_cancel: std::collections::HashSet<i64>,
    initial_stats_reset: std::sync::Mutex<Option<Option<String>>>,
    /// Set for the final reconciliation, where a failed query always leaves the oracle
    /// incomplete instead of skipping a sample.
    final_phase: bool,
}

impl Oracle {
    pub fn new(shared: Arc<Shared>, pool: PgPool, watch: Arc<PgWatch>) -> Self {
        Self {
            shared,
            pool,
            watch,
            stall: StallTracker::default(),
            last_cancel_scan_ms: 0,
            reported_duplicates: Default::default(),
            reported_cancel: Default::default(),
            initial_stats_reset: Default::default(),
            final_phase: false,
        }
    }

    /// Switches to the final reconciliation's pool, whose statement timeout is longer.
    pub fn begin_final_phase(&mut self, pool: PgPool) {
        self.pool = pool;
        self.final_phase = true;
    }

    fn query_failed(&self, check: &str, error: &sqlx::Error) {
        if self.final_phase {
            self.shared
                .incomplete(format!("{check} query failed: {error}"), vec![]);
        } else {
            self.shared.oracle_query_failed(check, error);
        }
    }

    /// Runs the periodic checks until `stop`.
    pub async fn run(mut self, stop: Stop) -> Self {
        let mut tick = 0u64;
        let mut terminal_check_due = std::time::Instant::now() + TERMINAL_CHECK_MIN_GAP;
        loop {
            if stop.sleep(Duration::from_secs(5)).await {
                return self;
            }
            tick += 1;
            self.probe_server().await;
            self.check_stall().await;
            self.check_promotion().await;
            if std::time::Instant::now() >= terminal_check_due {
                let started = std::time::Instant::now();
                let answered = self.check_terminal_uniqueness().await;
                let gap = if answered {
                    (started.elapsed() * 10).clamp(TERMINAL_CHECK_MIN_GAP, TERMINAL_CHECK_MAX_GAP)
                } else {
                    TERMINAL_CHECK_MIN_GAP
                };
                terminal_check_due = started + gap;
            }
            if tick.is_multiple_of(2) {
                self.check_unexplained_cancels().await;
            }
            if tick.is_multiple_of(3) {
                self.sample_resources().await;
            }
        }
    }

    /// Crash recovery discards the cumulative statistics, so a changed reset time means the
    /// server restarted its processes even though the postmaster, and its start time, survived.
    async fn probe_stats_reset(&self) {
        let reset: Result<Option<String>, _> =
            sqlx::query_scalar("SELECT stats_reset::text FROM pg_stat_bgwriter")
                .fetch_one(&self.pool)
                .await;
        let reset = match reset {
            Ok(reset) => reset,
            Err(error) => {
                self.shared
                    .incomplete(format!("crash-recovery probe failed: {error}"), vec![]);
                return;
            }
        };
        let mut initial = self.initial_stats_reset.lock().expect("stats reset");
        match initial.as_ref() {
            None => *initial = Some(reset),
            Some(first) if *first != reset => {
                let message = format!("pg_stat_bgwriter.stats_reset changed from {first:?} to {reset:?}: the server went through crash recovery");
                *initial = Some(reset);
                drop(initial);
                self.shared
                    .violation("server_crash_recovery", message, vec![]);
            }
            Some(_) => {}
        }
    }

    async fn probe_server(&self) {
        self.probe_stats_reset().await;
        let mut last_error = String::new();
        for attempt in 0..4 {
            match PgWatch::postmaster_start(&self.pool).await {
                Ok(start) if start == self.watch.started_at => return,
                Ok(start) => {
                    self.shared.violation(
                        "server_restart",
                        format!(
                            "pg_postmaster_start_time changed from {} to {start}",
                            self.watch.started_at
                        ),
                        vec![],
                    );
                    return;
                }
                Err(error) => {
                    last_error = error.to_string();
                    tokio::time::sleep(Duration::from_secs(1 + attempt)).await;
                }
            }
        }
        self.shared.run.add("server_probe_failures", 1);
        self.shared.incomplete(
            format!("server probe failed repeatedly: {last_error}"),
            vec![],
        );
    }

    /// Returns whether every query answered.
    async fn check_terminal_uniqueness(&mut self) -> bool {
        super::gate_proof::check_lease_duplicates(&self.shared).await;
        let started = std::time::Instant::now();
        let answered = match self.read_terminal_uniqueness().await {
            Ok((duplicates, overlaps)) => {
                self.report_terminal_duplicates(duplicates);
                self.report_terminal_and_live(overlaps);
                self.shared.check_answered("terminal_uniqueness");
                true
            }
            Err(error) => {
                self.query_failed("terminal_uniqueness", &error);
                false
            }
        };
        self.shared.run.observe(
            "oracle_terminal_check_ms",
            started.elapsed().as_millis() as i64,
        );
        answered
    }

    /// Attempts with more than one terminal row, and terminal jobs that are still live.
    ///
    /// The terminal rows are copied to a temporary table one queue slot at a time, each in a
    /// transaction of its own, so prune never waits for more than one slot's read. A row can
    /// move while the slots are read, so whatever looks wrong is read again in one snapshot,
    /// and only what that snapshot shows counts.
    async fn read_terminal_uniqueness(
        &self,
    ) -> Result<(Vec<DuplicateRow>, Vec<OverlapRow>), sqlx::Error> {
        let schema = schema(&self.shared);
        let mut conn = self.pool.acquire().await?;
        sqlx::raw_sql(
            "DROP TABLE IF EXISTS pg_temp.soak_terminal;
             CREATE TEMP TABLE soak_terminal (job_id bigint, run_lease bigint)",
        )
        .execute(&mut *conn)
        .await?;
        let slots = super::terminal_proof::queue_slots(&mut *conn, &schema).await?;
        sqlx::query(awa::audited_sql(format!(
            "INSERT INTO soak_terminal SELECT job_id, run_lease FROM {schema}.dlq_entries"
        )))
        .execute(&mut *conn)
        .await?;
        for slot in &slots {
            // The slot is a literal, so the plan leaves the other partitions unlocked.
            sqlx::raw_sql(awa::audited_sql(format!(
                "INSERT INTO soak_terminal
                 SELECT job_id, run_lease FROM {schema}.done_entries WHERE ready_slot = {slot}
                 UNION ALL SELECT b.job_id, b.run_lease
                   FROM {schema}.receipt_completion_batches c,
                        LATERAL unnest(c.job_ids, c.run_leases) AS b(job_id, run_lease)
                  WHERE c.ready_slot = {slot}"
            )))
            .execute(&mut *conn)
            .await?;
        }
        sqlx::raw_sql("ANALYZE soak_terminal")
            .execute(&mut *conn)
            .await?;

        let suspects: Vec<i64> = sqlx::query_scalar(awa::audited_sql(format!(
            "SELECT job_id FROM soak_terminal GROUP BY job_id, run_lease HAVING count(*) > 1
             ORDER BY job_id LIMIT {MAX_ROWS}"
        )))
        .fetch_all(&mut *conn)
        .await?;
        let terminal = terminal_cte(&schema);
        let duplicates = if suspects.is_empty() {
            Vec::new()
        } else {
            sqlx::query_as(awa::audited_sql(format!(
                "WITH {terminal}
                 SELECT job_id, run_lease, array_agg(src ORDER BY src)
                 FROM terminal WHERE job_id = ANY($1)
                 GROUP BY job_id, run_lease HAVING count(*) > 1 ORDER BY job_id"
            )))
            .bind(&suspects)
            .fetch_all(&mut *conn)
            .await?
        };

        let mut suspects: Vec<i64> = sqlx::query_scalar(awa::audited_sql(format!(
            "SELECT t.job_id FROM soak_terminal t
               JOIN {schema}.deferred_jobs d ON d.job_id = t.job_id AND d.run_lease <= t.run_lease
             UNION ALL
             SELECT t.job_id FROM soak_terminal t
               JOIN {schema}.leases l ON l.job_id = t.job_id AND l.run_lease <= t.run_lease
             LIMIT {MAX_ROWS}"
        )))
        .fetch_all(&mut *conn)
        .await?;
        for slot in &slots {
            let available = available_in_slot_cte(&schema, *slot);
            let found: Vec<i64> = sqlx::query_scalar(awa::audited_sql(format!(
                "WITH {available}
                 SELECT t.job_id FROM soak_terminal t
                   JOIN available a ON a.job_id = t.job_id AND a.run_lease <= t.run_lease
                 LIMIT {MAX_ROWS}"
            )))
            .persistent(false)
            .fetch_all(&mut *conn)
            .await?;
            suspects.extend(found);
        }
        let overlaps = if suspects.is_empty() {
            Vec::new()
        } else {
            let available = available_cte(&schema);
            sqlx::query_as(awa::audited_sql(format!(
                "WITH {terminal}, {available}
                 SELECT t.job_id, 'available'::text, t.run_lease, a.run_lease
                   FROM terminal t JOIN available a ON a.job_id = t.job_id AND a.run_lease <= t.run_lease
                  WHERE t.job_id = ANY($1)
                 UNION ALL
                 SELECT t.job_id, 'deferred:' || d.state::text, t.run_lease, d.run_lease
                   FROM terminal t JOIN {schema}.deferred_jobs d ON d.job_id = t.job_id AND d.run_lease <= t.run_lease
                  WHERE t.job_id = ANY($1)
                 UNION ALL
                 SELECT t.job_id, 'leased:' || l.state::text, t.run_lease, l.run_lease
                   FROM terminal t JOIN {schema}.leases l ON l.job_id = t.job_id AND l.run_lease <= t.run_lease
                  WHERE t.job_id = ANY($1)
                 LIMIT {MAX_ROWS}"
            )))
            .bind(&suspects)
            .fetch_all(&mut *conn)
            .await?
        };
        sqlx::raw_sql("DROP TABLE soak_terminal")
            .execute(&mut *conn)
            .await?;
        Ok((duplicates, overlaps))
    }

    fn report_terminal_duplicates(&mut self, rows: Vec<DuplicateRow>) {
        let fresh: Vec<String> = rows
            .into_iter()
            .filter(|(job_id, run_lease, _)| {
                self.reported_duplicates.insert((*job_id, *run_lease))
            })
            .map(|(job_id, run_lease, sources)| {
                format!("{{\"job_id\":{job_id},\"run_lease\":{run_lease},\"terminal_rows\":{sources:?}}}")
            })
            .collect();
        if !fresh.is_empty() {
            self.shared.violation(
                "duplicate_terminal_rows",
                format!(
                    "{} job attempt(s) have more than one terminal row",
                    fresh.len()
                ),
                fresh,
            );
        }
    }

    fn report_terminal_and_live(&mut self, rows: Vec<OverlapRow>) {
        let fresh: Vec<String> = rows
            .into_iter()
            .filter(|row| self.reported_duplicates.insert((row.0, -row.2 - 1)))
            .map(|(job_id, place, terminal_lease, live_lease)| {
                format!("{{\"job_id\":{job_id},\"also_in\":\"{place}\",\"terminal_run_lease\":{terminal_lease},\"live_run_lease\":{live_lease}}}")
            })
            .collect();
        if !fresh.is_empty() {
            self.shared.violation(
                "terminal_and_live",
                format!(
                    "{} job(s) are terminal and still available, deferred or leased",
                    fresh.len()
                ),
                fresh,
            );
        }
    }

    /// A `cancelled` terminal row nobody asked for: no operator cancel, drain or purge
    /// touched the job and its handler did not cancel it.
    async fn check_unexplained_cancels(&mut self) {
        let schema = schema(&self.shared);
        let since_ms = self.last_cancel_scan_ms;
        let scan_started_ms = self.shared.now_ms();
        let rows: Result<Vec<(i64, String, i64)>, _> = sqlx::query_as(awa::audited_sql(format!(
            "SELECT job_id, queue, run_lease FROM {schema}.done_entries
             WHERE state = 'cancelled' AND finalized_at > now() - make_interval(secs => $1)"
        )))
        .bind(((scan_started_ms - since_ms) as f64 / 1000.0 + 15.0).max(20.0))
        .fetch_all(&self.pool)
        .await;
        let rows = match rows {
            Ok(rows) => {
                // A skipped scan leaves its rows to the next one.
                self.last_cancel_scan_ms = scan_started_ms;
                self.shared.check_answered("unexplained_cancels");
                rows
            }
            Err(error) => {
                self.query_failed("unexplained_cancels", &error);
                return;
            }
        };
        let mut unexplained = Vec::new();
        for (job_id, queue_name, run_lease) in rows {
            let Some(record) = self.shared.ledger.get(job_id) else {
                continue;
            };
            if record.has(flag::RETURNED_CANCELLED) && record.latest_run_lease == run_lease {
                self.shared.ledger.with(
                    job_id,
                    || record.clone(),
                    |record| record.note_observed_terminal(run_lease, "cancelled"),
                );
                continue;
            }
            let drained = self
                .shared
                .queues
                .get(&queue_name)
                .is_some_and(|queue| drain_covers(&queue, &record));
            let explained = record.has(flag::OPERATOR_REMOVED)
                || record.has(flag::HANDLER_CANCELLED)
                || record.has(flag::OPERATOR_MOVED)
                || drained;
            if !explained {
                // An operator flag is set just after its cancel commits; look again before accusing.
                let lag = if self
                    .shared
                    .ledger
                    .get(job_id)
                    .is_some_and(|record| record.persona == super::config::Persona::Python)
                {
                    4500
                } else {
                    1500
                };
                tokio::time::sleep(Duration::from_millis(lag)).await;
            }
            let explained = explained
                || self.shared.ledger.get(job_id).is_some_and(|record| {
                    record.has(flag::OPERATOR_REMOVED) || record.has(flag::HANDLER_CANCELLED)
                });
            if !explained && self.reported_cancel.insert(job_id) {
                unexplained.push(format!(
                    "{{\"job_id\":{job_id},\"queue\":\"{queue_name}\",\"run_lease\":{run_lease},\"executions\":{},\"running_now\":{},\"completed_events\":{}}}",
                    record.executions, record.in_flight, record.completed_events
                ));
            }
        }
        if !unexplained.is_empty() {
            self.shared.violation(
                "unexplained_cancel",
                format!(
                    "{} job(s) recorded as cancelled with no operator or handler cancel",
                    unexplained.len()
                ),
                unexplained.into_iter().take(MAX_ROWS).collect(),
            );
        }
    }

    async fn check_promotion(&self) {
        let schema = schema(&self.shared);
        let mut threshold = self.shared.config.promotion_overdue;
        if self.shared.chaos_active() {
            threshold += self.shared.chaos_slack();
        }
        let rows: Result<Vec<(i64, String, f64)>, _> = sqlx::query_as(awa::audited_sql(format!(
            "SELECT job_id, queue, extract(epoch FROM now() - run_at)::float8
             FROM {schema}.deferred_jobs
             WHERE state IN ('scheduled', 'retryable') AND run_at < now() - make_interval(secs => $1)
             ORDER BY run_at LIMIT {MAX_ROWS}"
        )))
        .bind(threshold.as_secs_f64())
        .fetch_all(&self.pool)
        .await;
        let rows = match rows {
            Ok(rows) => rows,
            Err(error) => {
                self.query_failed("promotion", &error);
                return;
            }
        };
        if rows.is_empty() {
            self.shared.check_answered("promotion");
            return;
        }
        // Re-read so that a job promoted a moment ago is not reported.
        tokio::time::sleep(Duration::from_secs(2)).await;
        let ids: Vec<i64> = rows.iter().map(|row| row.0).collect();
        let still: Result<Vec<i64>, _> = sqlx::query_scalar(awa::audited_sql(format!(
            "SELECT job_id FROM {schema}.deferred_jobs WHERE job_id = ANY($1) AND state IN ('scheduled','retryable')"
        )))
        .bind(&ids)
        .fetch_all(&self.pool)
        .await;
        let still = match still {
            Ok(still) => still,
            Err(error) => {
                self.query_failed("promotion", &error);
                return;
            }
        };
        self.shared.check_answered("promotion");
        let stuck: Vec<_> = rows.iter().filter(|row| still.contains(&row.0)).collect();
        if stuck.is_empty() {
            return;
        }
        let worst = stuck.iter().map(|row| row.2).fold(0.0, f64::max);
        self.shared
            .run
            .set_max("promotion_overdue_max_s", worst as i64);
        self.shared.violation(
            "promotion_stall",
            format!(
                "{} scheduled job(s) overdue beyond {}s, worst {worst:.1}s",
                stuck.len(),
                threshold.as_secs()
            ),
            stuck
                .iter()
                .map(|(job_id, queue, overdue)| {
                    format!(
                        "{{\"job_id\":{job_id},\"queue\":\"{queue}\",\"overdue_s\":{overdue:.1}}}"
                    )
                })
                .collect(),
        );
    }

    async fn check_stall(&mut self) {
        let schema = schema(&self.shared);
        let rows: Result<Vec<LaneCursorRow>, _> = sqlx::query_as(awa::audited_sql(format!(
            "SELECT queue, priority, enqueue_shard, enqueue_seq - claim_seq, claim_seq
             FROM (
                 SELECT c.queue, c.priority, c.enqueue_shard,
                        {schema}.sequence_next_value(e.seq_name) AS enqueue_seq,
                        {schema}.sequence_next_value(c.seq_name) AS claim_seq
                 FROM {schema}.queue_claim_heads c
                 JOIN {schema}.queue_enqueue_heads e
                   ON e.queue = c.queue AND e.priority = c.priority AND e.enqueue_shard = c.enqueue_shard
             ) AS lanes"
        )))
        .fetch_all(&self.pool)
        .await;
        let rows = match rows {
            Ok(rows) => rows,
            Err(error) => {
                self.query_failed("stall", &error);
                return;
            }
        };
        let now = self.shared.now_ms();
        let mut queues: std::collections::BTreeMap<String, (i64, i64)> = Default::default();
        for (queue, priority, shard, backlog, cursor) in rows {
            let totals = queues.entry(queue.clone()).or_default();
            totals.0 += backlog;
            totals.1 += cursor;
            self.shared.progress.observe(
                super::maintenance_checks::Lane::new(queue, priority, shard),
                cursor,
                now,
            );
        }
        let mut answered = true;
        let mut window = self.shared.config.stall_window;
        if self.shared.chaos_active() {
            window += self.shared.chaos_slack();
        }
        let mut candidates = Vec::new();
        for (queue_name, (backlog, cursor)) in queues {
            let entry = self
                .stall
                .cursors
                .entry(queue_name.clone())
                .or_insert((cursor, now, false));
            if entry.0 != cursor {
                *entry = (cursor, now, false);
                continue;
            }
            let Some(queue) = self.shared.queues.get(&queue_name) else {
                continue;
            };
            let capacity = queue.capacity.load(std::sync::atomic::Ordering::Relaxed);
            let in_flight = queue.in_flight.load(std::sync::atomic::Ordering::Relaxed);
            let held = queue.is_held() || queue.rate_limited;
            let idle_workers = capacity > 0 && in_flight < capacity;
            if !entry.2
                && backlog > 0
                && idle_workers
                && !held
                && (now - entry.1) as u64 >= window.as_millis() as u64
            {
                candidates.push((queue_name, backlog, cursor, entry.1, capacity, in_flight));
            } else if !idle_workers || held || backlog <= 0 {
                // Busy or deliberately held: the stall clock restarts.
                entry.1 = now;
            }
        }
        for (queue_name, backlog, cursor, since, capacity, in_flight) in candidates {
            let exact: Result<i64, _> = sqlx::query_scalar(awa::audited_sql(format!(
                "WITH {} SELECT count(*)::bigint FROM available WHERE queue = $1",
                available_cte(&schema)
            )))
            .bind(&queue_name)
            .fetch_one(&self.pool)
            .await;
            let available = match exact {
                Ok(available) => available,
                Err(error) => {
                    answered = false;
                    self.query_failed("stall", &error);
                    continue;
                }
            };
            if available > 0 {
                if let Some(entry) = self.stall.cursors.get_mut(&queue_name) {
                    entry.2 = true;
                }
                self.shared.run.add("stalls", 1);
                self.shared.violation(
                    "stall",
                    format!(
                        "queue {queue_name}: {available} available job(s), claim cursor frozen at {cursor} for {}s with {}/{} workers busy",
                        (now - since) / 1000,
                        in_flight,
                        capacity
                    ),
                    vec![format!(
                        "{{\"queue\":\"{queue_name}\",\"available\":{available},\"lane_backlog\":{backlog},\"claim_cursor\":{cursor},\"workers_busy\":{in_flight},\"worker_capacity\":{capacity}}}"
                    )],
                );
            } else if let Some(entry) = self.stall.cursors.get_mut(&queue_name) {
                entry.1 = now;
            }
        }
        if answered {
            self.shared.check_answered("stall");
        }
    }

    /// Stops the run before it can fill the disk it shares with other work.
    fn check_disk(&self) {
        let output = std::process::Command::new("df")
            .args(["--output=avail", "-BM"])
            .arg(&self.shared.config.report_dir)
            .output();
        let Ok(output) = output else { return };
        let text = String::from_utf8_lossy(&output.stdout);
        let Some(free_mb) = text
            .lines()
            .nth(1)
            .and_then(|line| line.trim().trim_end_matches('M').parse::<i64>().ok())
        else {
            return;
        };
        self.shared.run.observe("free_disk_gb", free_mb / 1024);
        if free_mb < self.shared.config.min_free_disk_gb * 1024
            && !self.shared.load_stop.is_stopped()
        {
            self.shared.violation(
                "disk_low",
                format!(
                    "only {} GB free on the report directory's filesystem; stopping the load phase",
                    free_mb / 1024
                ),
                vec![],
            );
            self.shared.load_stop.trigger();
        }
    }

    async fn sample_resources(&self) {
        self.check_disk();
        let connections: Result<i64, _> = sqlx::query_scalar(
            "SELECT count(*)::bigint FROM pg_stat_activity WHERE backend_type = 'client backend'",
        )
        .fetch_one(&self.pool)
        .await;
        match connections {
            Ok(connections) => {
                self.shared.samplers.ok("oracle.connections");
                self.shared.run.set_max("peak_connections", connections);
                self.shared.run.observe("connections", connections);
            }
            Err(error) => self.shared.sample_skipped("oracle.connections", &error),
        }
        let size: Result<i64, _> =
            sqlx::query_scalar("SELECT pg_database_size(current_database())")
                .fetch_one(&self.pool)
                .await;
        match size {
            Ok(size) => {
                self.shared.samplers.ok("oracle.database_size");
                self.shared.run.set_max("peak_db_mb", size / (1024 * 1024));
                self.shared.run.observe("db_mb", size / (1024 * 1024));
            }
            Err(error) => self.shared.sample_skipped("oracle.database_size", &error),
        }
        if let Ok(status) = std::fs::read_to_string("/proc/self/status") {
            if let Some(kb) = status
                .lines()
                .find_map(|line| line.strip_prefix("VmRSS:"))
                .and_then(|rest| {
                    rest.trim()
                        .trim_end_matches("kB")
                        .trim()
                        .parse::<i64>()
                        .ok()
                })
            {
                self.shared.run.set_max("peak_harness_rss_mb", kb / 1024);
            }
        }
        if let Ok(load) = std::fs::read_to_string("/proc/loadavg") {
            if let Some(one_minute) = load
                .split_whitespace()
                .next()
                .and_then(|v| v.parse::<f64>().ok())
            {
                self.shared
                    .run
                    .observe("loadavg_x100", (one_minute * 100.0) as i64);
            }
        }
    }

    /// Claims no attempt has closed yet. A process killed while it held them leaves them
    /// open, in no table the live count reads, until a stale-heartbeat pass rescues them.
    /// `None` when the count could not be read.
    async fn open_receipt_claims(&self, schema: &str) -> Option<i64> {
        let open: Result<i64, _> = sqlx::query_scalar(awa::audited_sql(format!(
            "SELECT count(*) FROM ({}) AS open_claims",
            open_receipt_running_claims_sql(schema)
        )))
        .fetch_one(&self.pool)
        .await;
        match open {
            Ok(open) => {
                self.shared.samplers.ok("oracle.open_claims");
                Some(open)
            }
            Err(error) => {
                self.shared.sample_skipped("oracle.open_claims", &error);
                None
            }
        }
    }

    /// Waits for the system to quiesce after load stops. Returns true when no live
    /// work remains.
    pub async fn wait_quiescent(&mut self, timeout: Duration) -> bool {
        let schema = schema(&self.shared);
        let deadline = std::time::Instant::now() + timeout;
        let mut quiet_polls = 0;
        loop {
            let live: Result<i64, _> = sqlx::query_scalar(awa::audited_sql(format!(
                "WITH {} SELECT (SELECT count(*) FROM available) + (SELECT count(*) FROM {schema}.leases)
                       + (SELECT count(*) FROM {schema}.deferred_jobs WHERE run_at < now() + interval '1 second')",
                available_cte(&schema)
            )))
            .fetch_one(&self.pool)
            .await;
            if let Err(error) = &live {
                self.shared
                    .incomplete(format!("quiescence query failed: {error}"), vec![]);
            }
            let mut pending_terminal_proof = 0usize;
            self.shared.ledger.for_each(|id, record| {
                if record.has(flag::RETURNED_COMPLETED)
                    && !record.has_durable_terminal()
                    && !record.has(flag::OPERATOR_REMOVED)
                    && !record.has(flag::DLQ_PURGED)
                    && (!record.has(flag::NO_EVENTS) || samples_terminal_proof(id))
                {
                    pending_terminal_proof += 1;
                }
            });
            let in_flight: i64 = self
                .shared
                .queues
                .all()
                .iter()
                .map(|queue| queue.in_flight.load(std::sync::atomic::Ordering::Relaxed))
                .sum();
            let python_active = self
                .shared
                .python_active
                .load(std::sync::atomic::Ordering::Relaxed);
            // Claims abandoned by a killed process sit in no table the live count reads.
            let abandoned_open = self
                .shared
                .abandon
                .open_claims
                .load(std::sync::atomic::Ordering::Relaxed);
            let mut open_claims = None;
            let otherwise_idle = in_flight == 0
                && python_active == 0
                && abandoned_open == 0
                && pending_terminal_proof == 0
                && matches!(live, Ok(count) if count_is_idle(count));
            if otherwise_idle {
                // Read last, because it checks every retained claim for a closure.
                open_claims = self.open_receipt_claims(&schema).await;
            }
            if open_claims.is_some_and(count_is_idle) {
                quiet_polls += 1;
            } else {
                quiet_polls = 0;
            }
            if quiet_polls >= 3 {
                return true;
            }
            if std::time::Instant::now() >= deadline {
                self.shared.note(
                    "oracle",
                    format!(
                        "not quiescent after {}s: handlers running={in_flight}, live rows={live:?}, open claims={open_claims:?}",
                        timeout.as_secs()
                    ),
                );
                return false;
            }
            self.probe_server().await;
            self.check_stall().await;
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    }

    /// Final reconciliation of the ledger against the database.
    pub async fn final_check(&mut self, quiesced: bool) {
        let schema = schema(&self.shared);
        self.check_terminal_uniqueness().await;
        self.check_unexplained_cancels().await;
        self.check_promotion().await;
        self.probe_server().await;

        self.shared.run.add(
            "cron_fires_executed",
            self.shared.ledger.cron_fire_count() as i64,
        );
        for ((name, fire), ids) in self.shared.ledger.cron_duplicates() {
            self.shared.violation(
                "cron_double_fire",
                format!("cron {name} fire {fire} produced jobs {ids:?}"),
                vec![],
            );
        }

        // Jobs with no terminal evidence on the client side have to be found in the database.
        let mut unresolved: Vec<i64> = Vec::new();
        let mut unexpected: Vec<String> = Vec::new();
        let mut sampled = 0i64;
        let mut confirmed = 0i64;
        let mut excluded = 0i64;
        let mut cancelled_completed: Vec<String> = Vec::new();
        self.shared.ledger.for_each(|id, record| {
            // The lifecycle check in `on_event` misses jobs without events;
            // their terminal rows read from the store cover the same rule.
            if record.operator_cancel_run_lease.is_some()
                && record.operator_cancel_run_lease == record.terminal_run_lease
                && record.has(flag::DB_SEEN_COMPLETED)
                && cancelled_completed.len() < MAX_ROWS
            {
                cancelled_completed.push(format!(
                    "{{\"job_id\":{id},\"run_lease\":{}}}",
                    record.terminal_run_lease.unwrap_or_default()
                ));
            }
            if record.has(flag::OPERATOR_REMOVED) || record.has(flag::DLQ_PURGED) {
                return;
            }
            let sampled_no_events = record.has(flag::NO_EVENTS) && samples_terminal_proof(id);
            sampled += i64::from(sampled_no_events);
            if record.has_durable_terminal() {
                confirmed += i64::from(sampled_no_events);
                let queue = self.shared.queues.by_index(record.queue);
                let drained = queue
                    .as_ref()
                    .is_some_and(|queue| drain_covers(queue, record));
                for outcome in unexpected_terminal_outcomes(record) {
                    if unexpected.len() >= MAX_ROWS {
                        break;
                    }
                    if outcome == "cancelled" && drained {
                        continue;
                    }
                    unexpected.push(serde_json::json!({
                        "job_id": id,
                        "outcome": outcome,
                        "allowed": record.expect,
                        "persona": record.persona.name(),
                        "queue": queue.as_ref().map(|queue| queue.name.chars().take(256).collect::<String>()),
                        "flags": record.flags,
                        "latest_run_lease": record.latest_run_lease,
                        "terminal_run_lease": record.terminal_run_lease,
                        "executions": record.executions,
                        "in_flight": record.in_flight,
                        "max_attempt": record.max_attempt,
                        "completed_events": record.completed_events,
                        "exhausted_events": record.exhausted_events,
                        "cancel_events": record.cancel_events,
                        "enqueued_ms": record.enqueued_ms,
                        "first_start_ms": record.first_start_ms,
                        "last_start_ms": record.last_start_ms,
                        "completed_event_ms": record.completed_event_ms,
                        "operator_cancel_ms": record.operator_cancel_ms,
                        "queue_drained_at_ms": queue.as_ref().map(|queue| queue.drained_at_ms.load(std::sync::atomic::Ordering::Relaxed)),
                    }).to_string());
                }
            } else if record.has(flag::NO_EVENTS)
                && record.has(flag::RETURNED_COMPLETED)
                && !sampled_no_events
            {
                // This optimized workload is sampled, not proven per job.
                // A return is execution evidence only, never commit evidence.
                excluded += 1;
            } else {
                unresolved.push(id);
            }
        });
        if !cancelled_completed.is_empty() {
            self.shared.violation(
                "cancelled_attempt_completed",
                format!(
                    "{} job(s) stored a completion for the attempt an operator cancel had closed",
                    cancelled_completed.len()
                ),
                cancelled_completed,
            );
        }
        if !unexpected.is_empty() {
            self.shared.violation(
                "unexpected_outcome",
                format!(
                    "{} job(s) ended in an outcome their persona did not allow",
                    unexpected.len()
                ),
                unexpected,
            );
        }

        let mut live_stuck = Vec::new();
        let mut forensic_ids: Vec<i64> = Vec::new();
        let mut lost = Vec::new();
        let mut lost_after_run = Vec::new();
        let mut terminal_in_db = 0usize;
        let gate_proof = self.shared.gate_proof.get().is_some();
        let completed = if gate_proof {
            "SELECT job_id, 'audit_completed', run_lease FROM public.awa_soak_completed_inserts WHERE job_id = ANY($1)".to_string()
        } else {
            format!("SELECT b.job_id, 'receipt_completed', b.run_lease
                      FROM {schema}.receipt_completion_batches c, LATERAL unnest(c.job_ids, c.run_leases) AS b(job_id, run_lease)
                      WHERE c.job_ids && $1 AND b.job_id = ANY($1)")
        };
        let done_filter = if gate_proof {
            "AND state <> 'completed'"
        } else {
            ""
        };
        for chunk in unresolved.chunks(5000) {
            let found: Result<Vec<(i64, String, Option<i64>)>, _> = sqlx::query_as(awa::audited_sql(format!(
                "SELECT job_id, string_agg(place, ','), max(terminal_run_lease) FROM (
                    SELECT job_id, 'done:' || state::text AS place, run_lease AS terminal_run_lease FROM {schema}.done_entries WHERE job_id = ANY($1) {done_filter}
                    UNION ALL SELECT job_id, 'dlq', run_lease FROM {schema}.dlq_entries WHERE job_id = ANY($1)
                    UNION ALL {completed}
                    UNION ALL SELECT job_id, 'deferred:' || state::text, NULL::bigint FROM {schema}.deferred_jobs WHERE job_id = ANY($1)
                    UNION ALL SELECT job_id, 'ready', NULL::bigint FROM {schema}.ready_entries WHERE job_id = ANY($1)
                    UNION ALL SELECT job_id, 'leased:' || state::text, NULL::bigint FROM {schema}.leases WHERE job_id = ANY($1)
                 ) places GROUP BY job_id"
            )))
            .bind(chunk)
            .fetch_all(&self.pool)
            .await;
            let found: HashMap<i64, (String, Option<i64>)> = match found {
                Ok(rows) => rows
                    .into_iter()
                    .map(|(id, place, lease)| (id, (place, lease)))
                    .collect(),
                Err(error) => {
                    self.shared.run.add("final_lookup_errors", 1);
                    self.shared.incomplete(
                        format!(
                            "final lookup failed for {} unresolved jobs: {error}",
                            chunk.len()
                        ),
                        vec![],
                    );
                    continue;
                }
            };
            for id in chunk {
                let record = self.shared.ledger.get(*id);
                let describe = |place: &str| {
                    let record = record.clone();
                    format!(
                        "{{\"job_id\":{id},\"found\":\"{place}\",\"executions\":{},\"persona\":\"{}\",\"flags\":{},\"enqueued_at_s\":{:.1},\"queue\":\"{}\"}}",
                        record.as_ref().map_or(0, |r| r.executions),
                        record.as_ref().map_or("?", |r| r.persona.name()),
                        record.as_ref().map_or(0, |r| r.flags),
                        record.as_ref().map_or(0.0, |r| f64::from(r.enqueued_ms) / 1000.0),
                        record
                            .as_ref()
                            .and_then(|r| self.shared.queues.by_index(r.queue))
                            .map_or("?".to_string(), |queue| queue.name.clone())
                    )
                };
                if record
                    .as_ref()
                    .is_some_and(|record| record.has_durable_terminal())
                {
                    confirmed += i64::from(
                        record
                            .as_ref()
                            .is_some_and(|record| record.has(flag::NO_EVENTS))
                            && samples_terminal_proof(*id),
                    );
                    continue;
                }
                match found.get(id) {
                    Some((place, terminal_lease))
                        if terminal_lease.is_some_and(|lease| {
                            lease >= record.as_ref().map_or(0, |record| record.latest_run_lease)
                        }) =>
                    {
                        terminal_in_db += 1;
                        confirmed += i64::from(
                            record
                                .as_ref()
                                .is_some_and(|record| record.has(flag::NO_EVENTS))
                                && samples_terminal_proof(*id),
                        );
                        if place.contains("done:cancelled") {
                            if let Some(record) = &record {
                                let queue = self.shared.queues.by_index(record.queue);
                                let drained =
                                    queue.is_some_and(|queue| drain_covers(&queue, record));
                                if !(record.has(flag::OPERATOR_REMOVED) || drained)
                                    && record.expect & expect::CANCELLED == 0
                                {
                                    lost_after_run.push(describe(place));
                                    forensic_ids.push(*id);
                                }
                            }
                        }
                    }
                    Some((place, _)) => live_stuck.push(describe(place)),
                    None => {
                        let executed = record.as_ref().is_some_and(|r| r.executions > 0);
                        let returned = record
                            .as_ref()
                            .is_some_and(|r| r.has(flag::RETURNED_COMPLETED));
                        let drained = record.as_ref().is_some_and(|r| {
                            self.shared
                                .queues
                                .by_index(r.queue)
                                .is_some_and(|queue| drain_covers(&queue, r))
                        });
                        if drained {
                            eprintln!(
                                "unresolved at the end, on a drained queue: {}",
                                describe("absent")
                            );
                            continue;
                        }
                        if !executed {
                            lost.push(describe("absent"));
                            forensic_ids.push(*id);
                        } else if !returned {
                            lost_after_run.push(describe("absent"));
                            forensic_ids.push(*id);
                        } else {
                            self.shared.incomplete(
                                "a returned handler has no durable terminal proof; a missed pruned outcome cannot be distinguished from a lost finalize",
                                vec![describe("absent without durable terminal evidence")],
                            );
                        }
                    }
                }
            }
        }
        if !forensic_ids.is_empty() {
            self.record_forensics(&schema, &forensic_ids).await;
        }
        self.shared
            .run
            .add("terminal_proof_no_events_sampled", sampled);
        self.shared
            .run
            .add("terminal_proof_no_events_confirmed", confirmed);
        self.shared
            .run
            .add("terminal_proof_no_events_excluded", excluded);
        self.shared
            .run
            .add("final_unresolved_ids", unresolved.len() as i64);
        self.shared
            .run
            .add("final_terminal_in_db", terminal_in_db as i64);
        let report = |kind: &str, what: &str, rows: Vec<String>| {
            if !rows.is_empty() {
                let count = rows.len();
                self.shared.violation(
                    kind,
                    format!("{count} job(s) {what}"),
                    rows.into_iter().take(MAX_ROWS).collect(),
                );
            }
        };
        if quiesced {
            report(
                "stuck_job",
                "never reached a terminal state although the system went quiet (available/deferred/leased)",
                live_stuck,
            );
        } else if !live_stuck.is_empty() {
            // Work still queued when the grace ended is backlog, not loss: the run was
            // sized beyond what the server could clear.
            self.shared.finding(
                "backlog_at_end",
                format!(
                    "{} job(s) were still queued when the drain grace ended",
                    live_stuck.len()
                ),
                live_stuck.into_iter().take(MAX_ROWS).collect(),
            );
        }
        report(
            "lost_job",
            "were enqueued, never ran and are in no table",
            lost,
        );
        report("lost_job_after_run", "ran without a recorded terminal outcome and are in no table, or ended cancelled without cause", lost_after_run);
    }

    /// For jobs that look lost: everywhere the store could still mention them, written to
    /// the timeline so the reproducer carries it.
    async fn record_forensics(&self, schema: &str, ids: &[i64]) {
        let sample: Vec<i64> = ids.iter().copied().take(200).collect();
        let tables: [(&str, String); 8] = [
            ("ready_entries", format!("SELECT count(*), min(job_id), max(job_id), min(lane_seq), max(lane_seq) FROM {schema}.ready_entries WHERE job_id = ANY($1)")),
            ("ready_tombstones", format!("SELECT count(*), min(job_id), max(job_id), min(lane_seq), max(lane_seq) FROM {schema}.ready_tombstones WHERE job_id = ANY($1)")),
            ("lease_claims", format!("SELECT count(*), min(job_id), max(job_id), min(lane_seq), max(lane_seq) FROM {schema}.lease_claims WHERE job_id = ANY($1)")),
            ("lease_claim_batches", format!("SELECT count(*), min(j), max(j), 0::bigint, 0::bigint FROM {schema}.lease_claim_batches b, LATERAL unnest(b.job_ids) AS j WHERE b.job_ids && $1 AND j = ANY($1)")),
            ("lease_claim_closures", format!("SELECT count(*), min(job_id), max(job_id), 0::bigint, 0::bigint FROM {schema}.lease_claim_closures WHERE job_id = ANY($1)")),
            ("attempt_state", format!("SELECT count(*), min(job_id), max(job_id), 0::bigint, 0::bigint FROM {schema}.attempt_state WHERE job_id = ANY($1)")),
            ("receipt_completion_tombstones", format!("SELECT count(*), 0::bigint, 0::bigint, 0::bigint, 0::bigint FROM {schema}.receipt_completion_tombstones")),
            ("job_unique_claims", "SELECT count(*), min(job_id), max(job_id), 0::bigint, 0::bigint FROM awa.job_unique_claims WHERE job_id = ANY($1)".to_string()),
        ];
        let mut lines = Vec::new();
        for (name, sql) in tables {
            let row: Result<ForensicRow, _> = sqlx::query_as(awa::audited_sql(&sql))
                .bind(&sample)
                .fetch_one(&self.pool)
                .await;
            match row {
                Ok((count, min_id, max_id, min_seq, max_seq)) => lines.push(format!("{name}: {count} row(s) for the sampled ids (job ids {min_id:?}..{max_id:?}, lane_seq {min_seq:?}..{max_seq:?})")),
                Err(error) => lines.push(format!("{name}: query failed: {error}")),
            }
        }
        self.shared.note(
            "oracle",
            format!(
                "forensics for {} lost-looking job(s), first {:?}: {}",
                ids.len(),
                &ids[..ids.len().min(5)],
                lines.join("; ")
            ),
        );
    }

    pub fn crash_scan(&self) -> Vec<String> {
        match self.watch.log_since_start(&self.shared.config) {
            Some(log) => super::pgserver::crash_excerpts(&log),
            None => Vec::new(),
        }
    }
}

/// Whether an operator's drain can have cancelled the job: it was enqueued before the
/// queue's last drain ended. The second allows for the insert's commit.
fn drain_covers(queue: &super::registry::QueueInfo, record: &JobRecord) -> bool {
    let drained_at = queue
        .drained_at_ms
        .load(std::sync::atomic::Ordering::Relaxed);
    drained_at > 0 && i64::from(record.enqueued_ms) <= drained_at + 1000
}

/// The final verdict's outcome predicates, shared by deterministic lease-order controls.
fn unexpected_terminal_outcomes(record: &JobRecord) -> Vec<&'static str> {
    if !record.has_durable_terminal() {
        return Vec::new();
    }
    let completed = record.completed_events > 0
        || record.has(flag::RETURNED_COMPLETED)
        || record.has(flag::DB_SEEN_COMPLETED);
    [
        (
            "cancelled",
            record.has(flag::DB_SEEN_CANCELLED)
                && record.expect & expect::CANCELLED == 0
                && !record.has(flag::HANDLER_CANCELLED)
                && !record.has(flag::RETURNED_CANCELLED),
        ),
        (
            "completed",
            completed && record.expect & expect::COMPLETED == 0,
        ),
        (
            "failed",
            (record.exhausted_events > 0 || record.has(flag::DB_SEEN_FAILED))
                && record.expect & expect::FAILED == 0,
        ),
    ]
    .into_iter()
    .filter_map(|(outcome, unexpected)| unexpected.then_some(outcome))
    .collect()
}

fn count_is_idle(count: i64) -> bool {
    count <= 0
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::persona_soak::config::{replace_database_name, Persona, SoakConfig};
    use crate::persona_soak::db::{self, Budget};
    use awa::model::{ClaimedRuntimeJob, QueueStorage, QueueStorageConfig};
    use std::sync::atomic::Ordering;

    fn current_terminal_record() -> JobRecord {
        let mut record = JobRecord::new(Persona::Tom, 0, 0, expect::COMPLETED, 0);
        record.latest_run_lease = 1;
        record
    }

    #[test]
    fn terminal_state_old_cancel_then_new_completion_is_completed() {
        let mut record = current_terminal_record();
        record.note_observed_terminal(0, "cancelled");
        record.note_observed_terminal(1, "completed");
        assert!(unexpected_terminal_outcomes(&record).is_empty());
        assert_eq!(record.terminal_run_lease, Some(1));
        assert!(!record.has(flag::DB_SEEN_CANCELLED));
        assert!(record.has(flag::DB_SEEN_COMPLETED));
    }

    #[test]
    fn terminal_state_new_completion_then_old_cancel_is_completed() {
        let mut record = current_terminal_record();
        record.note_observed_terminal(1, "completed");
        record.note_observed_terminal(0, "cancelled");
        assert!(unexpected_terminal_outcomes(&record).is_empty());
        assert!(!record.has(flag::DB_SEEN_CANCELLED));
        assert!(record.has(flag::DB_SEEN_COMPLETED));
    }

    #[test]
    fn terminal_state_lifecycle_completion_supersedes_old_db_cancel() {
        let mut record = current_terminal_record();
        record.note_observed_terminal(0, "cancelled");
        record.note_terminal(1);
        record.completed_events += 1;
        assert!(unexpected_terminal_outcomes(&record).is_empty());
        assert!(!record.has(flag::DB_SEEN_CANCELLED));
        record.note_observed_terminal(0, "cancelled");
        assert!(!record.has(flag::DB_SEEN_CANCELLED));
        assert!(unexpected_terminal_outcomes(&record).is_empty());
    }

    #[test]
    fn terminal_state_new_cancel_remains_an_unexpected_outcome() {
        let mut record = current_terminal_record();
        record.note_observed_terminal(0, "completed");
        record.note_observed_terminal(1, "cancelled");
        assert!(record.has(flag::DB_SEEN_CANCELLED));
        assert_eq!(unexpected_terminal_outcomes(&record), vec!["cancelled"]);
    }

    #[test]
    fn drain_covers_only_jobs_enqueued_before_it_ended() {
        let queue = super::super::registry::QueueRegistry::default().register(
            "drained",
            super::super::config::Persona::Tom,
            false,
        );
        let mut record = current_terminal_record();
        record.enqueued_ms = 5_000;
        assert!(!drain_covers(&queue, &record), "never drained");
        queue
            .drained_at_ms
            .store(6_000, std::sync::atomic::Ordering::Relaxed);
        assert!(drain_covers(&queue, &record));
        record.enqueued_ms = 7_001;
        assert!(!drain_covers(&queue, &record), "enqueued after the drain");
    }

    #[test]
    fn terminal_state_same_lease_conflicting_states_remain_visible() {
        for states in [["cancelled", "completed"], ["completed", "cancelled"]] {
            let mut record = current_terminal_record();
            for state in states {
                record.note_observed_terminal(1, state);
            }
            assert!(record.has(flag::DB_SEEN_CANCELLED));
            assert!(record.has(flag::DB_SEEN_COMPLETED));
            assert_eq!(unexpected_terminal_outcomes(&record), vec!["cancelled"]);
        }
    }

    fn cancel_fixture() -> Arc<Shared> {
        let config = SoakConfig::for_test(
            "postgres://postgres:test@localhost/awa_soak_cancel_lease".to_string(),
        );
        let info = db::ServerInfo::default();
        let budget = Budget::new(&info, 0);
        Shared::new(config, info, budget)
    }

    fn attempt(job_id: i64, run_lease: i64) -> awa::JobRow {
        let now = chrono::Utc::now();
        serde_json::from_value(serde_json::json!({
            "id": job_id, "kind": "cancel_lease", "queue": "cancel_lease", "args": {},
            "state": "running", "priority": 2, "attempt": run_lease, "run_lease": run_lease,
            "max_attempts": 5, "run_at": now, "attempted_at": now,
            "created_at": now, "metadata": {}, "tags": [],
        }))
        .expect("job row")
    }

    fn violations_of(shared: &Shared, kind: &str) -> usize {
        shared
            .violations
            .lock()
            .expect("violations")
            .iter()
            .filter(|violation| violation.kind == kind)
            .count()
    }

    /// Cancellation of a running handler is cooperative, so the attempt the
    /// operator cancelled may still start after the cancel committed: its
    /// claim committed first and it was on its way to the handler. Only a
    /// newer attempt, which a claim after the cancel would produce, shows
    /// the cancel did not stop the job.
    #[test]
    fn handler_start_after_cancel_is_judged_by_run_lease() {
        let shared = cancel_fixture();
        // The ledger reads a cancel at 0 ms as none.
        std::thread::sleep(Duration::from_millis(5));
        shared.record_operator_cancel(Persona::Alex, 42, 3, false, 0);
        std::thread::sleep(Duration::from_millis(5));

        drop(shared.begin_execution(Persona::Tom, &attempt(42, 3), false));
        assert_eq!(violations_of(&shared, "ran_after_cancel"), 0);

        drop(shared.begin_execution(Persona::Tom, &attempt(42, 4), false));
        assert_eq!(violations_of(&shared, "ran_after_cancel"), 1);
    }

    /// The cancelled attempt may start, but it must never be reported
    /// completed: the cancel already ended it.
    #[test]
    fn completion_of_the_cancelled_attempt_is_a_violation() {
        let shared = cancel_fixture();
        shared.record_operator_cancel(Persona::Alex, 42, 3, false, 0);
        drop(shared.begin_execution(Persona::Tom, &attempt(42, 3), false));
        shared.on_event(&awa::UntypedJobEvent::Completed {
            job: attempt(42, 3),
            duration: Duration::ZERO,
        });
        assert_eq!(violations_of(&shared, "cancelled_attempt_completed"), 1);
    }

    struct TestRun {
        shared: Arc<Shared>,
        pool: PgPool,
        store: QueueStorage,
        claim: ClaimedRuntimeJob,
        oracle: Oracle,
    }

    impl TestRun {
        async fn create() -> Self {
            Self::create_with(true, true).await
        }

        async fn create_with(no_events: bool, sampled: bool) -> Self {
            Self::create_configured(no_events, sampled, |_| {}).await
        }

        async fn create_configured(
            no_events: bool,
            sampled: bool,
            configure: impl FnOnce(&mut SoakConfig),
        ) -> Self {
            let base = std::env::var("DATABASE_URL").unwrap_or_else(|_| {
                "postgres://postgres:test@localhost:15432/awa_test".to_string()
            });
            let name = format!("awa_soak_oracle_{}", uuid::Uuid::new_v4().simple());
            let mut config = SoakConfig::for_test(replace_database_name(&base, &name));
            configure(&mut config);
            db::recreate_database(&config)
                .await
                .expect("create isolated oracle database");
            let pool = db::connect_pool(&config.database_url, "soak_oracle_regression", 4)
                .await
                .expect("connect oracle");
            let info = db::server_info(&pool).await.expect("server info");
            let watch = Arc::new(PgWatch::begin(&config, &pool).await.expect("watch server"));
            let budget = Budget::new(&info, 0);
            let shared = Shared::new(config, info, budget);
            let queue = shared
                .queues
                .register("oracle_proof", Persona::Priya, false);
            let store = QueueStorage::new(QueueStorageConfig::default()).expect("store");
            store
                .enqueue_batch(&pool, "oracle_proof", 2, 64)
                .await
                .expect("enqueue sample candidates");
            let claimed = store
                .claim_runtime_batch(&pool, "oracle_proof", 64, Duration::ZERO)
                .await
                .expect("claim sample");
            let claim = claimed
                .into_iter()
                .find(|claim| samples_terminal_proof(claim.job.id) == sampled)
                .expect("immutable job ID selects the requested sample status");
            shared.ledger.register(
                claim.job.id,
                JobRecord::new(
                    Persona::Priya,
                    queue.index,
                    0,
                    expect::COMPLETED,
                    if no_events { flag::NO_EVENTS } else { 0 },
                ),
            );
            // The handler returned, but its caller has not finalized the claim.
            let execution = shared.begin_execution(Persona::Priya, &claim.job, no_events);
            shared.ledger.mark(claim.job.id, flag::RETURNED_COMPLETED);
            drop(execution);
            let oracle = Oracle::new(shared.clone(), pool.clone(), watch);
            Self {
                shared,
                pool,
                store,
                claim,
                oracle,
            }
        }

        async fn drop(self) {
            if let Some(proof) = self.shared.gate_proof.get() {
                proof.close().await.expect("close proof pool");
            }
            self.pool.close().await;
            let admin = db::connect_pool(&self.shared.config.admin_url(), "oracle_cleanup", 1)
                .await
                .expect("cleanup connection");
            sqlx::query(awa::audited_sql(format!(
                "DROP DATABASE {} WITH (FORCE)",
                self.shared.config.database_name()
            )))
            .execute(&admin)
            .await
            .expect("drop oracle database");
            admin.close().await;
        }
    }

    #[tokio::test]
    async fn cancel_scan_reads_every_cancellation_in_its_window() {
        let mut run = TestRun::create().await;
        let schema = schema(&run.shared);
        for (queue, count) in [("oracle_cancel_bulk", 2_000), ("oracle_cancel_late", 1)] {
            run.store
                .enqueue_batch(&run.pool, queue, 2, count)
                .await
                .expect("enqueue jobs to cancel");
            awa::model::admin::drain_queue(&run.pool, queue)
                .await
                .expect("cancel the queue");
        }
        let late: i64 = sqlx::query_scalar(awa::audited_sql(format!(
            "SELECT job_id FROM {schema}.done_entries WHERE queue = 'oracle_cancel_late'"
        )))
        .fetch_one(&run.pool)
        .await
        .expect("the late cancellation");
        run.shared.ledger.register(
            late,
            JobRecord::new(Persona::Priya, u32::MAX, 0, expect::COMPLETED, 0),
        );
        run.oracle.check_unexplained_cancels().await;
        assert!(
            run.shared
                .violations
                .lock()
                .expect("violations")
                .iter()
                .any(|violation| violation.kind == "unexplained_cancel"
                    && violation
                        .rows
                        .iter()
                        .any(|row| row.contains(&format!("\"job_id\":{late},")))),
            "a cancellation after the first 2,000 in the window is still checked"
        );
        run.drop().await;
    }

    /// The handler's cancel committed and its runtime was killed before the event.
    #[tokio::test]
    async fn a_returned_cancel_without_its_event_is_explained_and_terminal() {
        let mut run = TestRun::create().await;
        let schema = schema(&run.shared);
        let queue = "oracle_returned_cancel";
        run.store
            .enqueue_batch(&run.pool, queue, 2, 2)
            .await
            .expect("enqueue jobs to cancel");
        awa::model::admin::drain_queue(&run.pool, queue)
            .await
            .expect("cancel the queue");
        let ids: Vec<i64> = sqlx::query_scalar(awa::audited_sql(format!(
            "SELECT job_id FROM {schema}.done_entries WHERE queue = $1 ORDER BY job_id"
        )))
        .bind(queue)
        .fetch_all(&run.pool)
        .await
        .expect("the cancelled jobs");
        let (returned, silent) = (ids[0], ids[1]);
        for (id, flags) in [(returned, flag::RETURNED_CANCELLED), (silent, 0)] {
            run.shared.ledger.register(
                id,
                JobRecord::new(Persona::Mia, u32::MAX, 0, expect::ANY_TERMINAL, flags),
            );
        }
        run.oracle.check_unexplained_cancels().await;
        let record = |id| run.shared.ledger.get(id).expect("record");
        assert!(record(returned).has_durable_terminal());
        assert!(!record(silent).has_durable_terminal());
        let rows: Vec<String> = run
            .shared
            .violations
            .lock()
            .expect("violations")
            .iter()
            .filter(|violation| violation.kind == "unexplained_cancel")
            .flat_map(|violation| violation.rows.clone())
            .collect();
        assert_eq!(rows.len(), 1, "{rows:?}");
        assert!(rows[0].contains(&format!("\"job_id\":{silent},")));
        run.drop().await;
    }

    /// The terminal checks read one queue slot at a time; a contradiction between two slots,
    /// or between a terminal row and a live one, must still be found.
    #[tokio::test]
    async fn terminal_check_finds_contradictions_across_queue_slots() {
        terminal_check_finds_contradictions_in("(d.ready_slot + 1) % 16").await;
    }

    /// Parked slots lie outside the queue ring.
    #[tokio::test]
    async fn terminal_check_finds_contradictions_in_a_parked_slot() {
        terminal_check_finds_contradictions_in("1000").await;
    }

    async fn terminal_check_finds_contradictions_in(slot: &str) {
        let mut run =
            TestRun::create_configured(true, true, |config| config.ring_parking = true).await;
        let schema = schema(&run.shared);
        for queue in ["oracle_done", "oracle_live"] {
            run.store
                .enqueue_batch(&run.pool, queue, 2, 1)
                .await
                .expect("enqueue");
        }
        awa::model::admin::drain_queue(&run.pool, "oracle_done")
            .await
            .expect("cancel the queue");
        assert!(run.oracle.check_terminal_uniqueness().await);
        assert!(
            run.shared.violations.lock().expect("violations").is_empty(),
            "one terminal row for one job and a live job are consistent"
        );

        let live: i64 = sqlx::query_scalar(awa::audited_sql(format!(
            "SELECT job_id FROM {schema}.ready_entries WHERE queue = 'oracle_live'"
        )))
        .fetch_one(&run.pool)
        .await
        .expect("the live job");
        // A second terminal row for the cancelled job in another slot, and one for the live job.
        for job_id in [None, Some(live)] {
            sqlx::query(awa::audited_sql(format!(
                "INSERT INTO {schema}.done_entries
                 SELECT (jsonb_populate_record(d, jsonb_build_object(
                            'ready_slot', {slot},
                            'lane_seq', d.lane_seq + coalesce($1, 0),
                            'job_id', coalesce($1, d.job_id)))).*
                 FROM {schema}.done_entries d WHERE queue = 'oracle_done' ORDER BY job_id, lane_seq LIMIT 1"
            )))
            .bind(job_id)
            .execute(&run.pool)
            .await
            .expect("contradicting terminal row");
        }
        for _ in 0..2 {
            assert!(run.oracle.check_terminal_uniqueness().await);
        }
        assert_eq!(violations_of(&run.shared, "duplicate_terminal_rows"), 1);
        assert_eq!(violations_of(&run.shared, "terminal_and_live"), 1);
        run.drop().await;
    }

    /// Mia's training job loses its last attempt to a killed process, so a rescue moves it
    /// to the DLQ and only a `Rescued` event says so. An operator then purges the DLQ.
    #[tokio::test]
    async fn a_purged_dead_letter_is_reported_only_without_the_operators_mark() {
        use crate::persona_soak::personas::mia::{self, MiaJob, TRAIN_QUEUE};

        for through_the_persona in [true, false] {
            let mut run = TestRun::create_with(false, true).await;
            let queue = run.shared.queues.register(TRAIN_QUEUE, Persona::Mia, false);
            let args = MiaJob {
                seq: 1,
                behavior: "train".to_string(),
                work_ms: 1,
            };
            let job = awa::model::insert_with(
                &run.pool,
                &args,
                awa::InsertOpts {
                    queue: TRAIN_QUEUE.to_string(),
                    max_attempts: 1,
                    ..Default::default()
                },
            )
            .await
            .expect("enqueue the training job");
            run.shared.ledger.register(
                job.id,
                JobRecord::new(Persona::Mia, queue.index, 0, expect::COMPLETED, 0),
            );
            let claimed = run
                .store
                .claim_runtime_batch(&run.pool, TRAIN_QUEUE, 1, Duration::ZERO)
                .await
                .expect("claim the only attempt");
            drop(
                run.shared
                    .begin_execution(Persona::Mia, &claimed[0].job, false),
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
            let rescued = run
                .store
                .rescue_stale_heartbeats_with_dlq(&run.pool, Duration::from_millis(1), &|_| true)
                .await
                .expect("rescue the dead process's claims");
            let rescued = rescued
                .into_iter()
                .find(|rescued| rescued.id == job.id)
                .expect("the training job is rescued");
            run.shared.on_event(&awa::UntypedJobEvent::Rescued {
                job: rescued,
                reason: awa::RescueReason::StaleHeartbeat,
            });

            let purged = if through_the_persona {
                mia::purge_training_dead_letters(&run.shared, &run.pool).await
            } else {
                let filter = awa::model::JobFilter::new().queue(TRAIN_QUEUE);
                awa::model::dlq::purge_dlq_matching(&run.pool, &filter, false).await
            };
            assert_eq!(purged.expect("purge"), 1);
            run.oracle.final_check(true).await;
            // Stuck while its ready row awaits the next queue prune, lost after that.
            let reported = run
                .shared
                .violations
                .lock()
                .expect("violations")
                .iter()
                .any(|violation| {
                    violation
                        .rows
                        .iter()
                        .any(|row| row.contains(&format!("\"job_id\":{},", job.id)))
                });
            assert_eq!(reported, !through_the_persona);
            run.drop().await;
        }
    }

    #[tokio::test]
    async fn returned_handler_without_finalization_cannot_pass_the_oracle() {
        let mut run = TestRun::create().await;
        run.oracle.final_check(true).await;
        assert!(
            run.shared
                .violations
                .lock()
                .expect("violations")
                .iter()
                .any(|violation| violation.kind == "stuck_job"),
            "a handler return must not stand in for a terminal commit"
        );
        run.drop().await;
    }

    #[tokio::test]
    async fn a_claim_left_by_a_killed_process_is_not_quiet() {
        let mut run = TestRun::create().await;
        // The harness's job completes. The rest of its batch stays claimed, with no handler,
        // lease or ready row, as a killed process leaves it.
        run.store
            .complete_runtime_batch(&run.pool, &[run.claim.clone()])
            .await
            .expect("commit completion");
        super::super::terminal_proof::observe(&run.shared, &run.pool).await;
        let schema = schema(&run.shared);
        let open = run.oracle.open_receipt_claims(&schema).await;
        assert!(open.is_some_and(|open| open > 0), "{open:?}");
        assert!(!run.oracle.wait_quiescent(Duration::from_secs(8)).await);
        run.store.reset(&run.pool).await.expect("drop the claims");
        assert!(run.oracle.wait_quiescent(Duration::from_secs(30)).await);
        run.drop().await;
    }

    #[tokio::test]
    async fn sampled_terminal_pruned_before_observation_is_inconclusive() {
        let mut run = TestRun::create().await;
        run.store
            .complete_runtime_batch(&run.pool, &[run.claim.clone()])
            .await
            .expect("commit completion");
        run.store
            .reset(&run.pool)
            .await
            .expect("remove retained evidence");
        run.oracle.final_check(true).await;
        assert!(
            run.shared.oracle_incomplete.load(Ordering::Relaxed),
            "an unobserved pruned result cannot establish a pass or a lost-job claim"
        );
        run.drop().await;
    }

    #[tokio::test]
    async fn observed_terminal_survives_pruning_in_the_client_ledger() {
        let mut run = TestRun::create().await;
        run.store
            .complete_runtime_batch(&run.pool, &[run.claim.clone()])
            .await
            .expect("commit completion");
        super::super::terminal_proof::observe(&run.shared, &run.pool).await;
        assert!(run
            .shared
            .ledger
            .get(run.claim.job.id)
            .expect("sample record")
            .has_durable_terminal());
        run.store
            .reset(&run.pool)
            .await
            .expect("prune retained evidence");
        run.oracle.final_check(true).await;
        assert!(
            run.shared.violations.lock().expect("violations").is_empty(),
            "captured durable proof must survive pruning"
        );
        run.drop().await;
    }

    #[tokio::test]
    async fn eventful_observed_terminal_without_callback_survives_pruning() {
        let mut run = TestRun::create_with(false, false).await;
        assert!(!samples_terminal_proof(run.claim.job.id));
        let completed = run
            .store
            .complete_runtime_batch(&run.pool, &[run.claim.clone()])
            .await
            .expect("commit completion without a lifecycle callback");
        assert_eq!(completed, vec![(run.claim.job.id, run.claim.job.run_lease)]);
        let durable: bool = sqlx::query_scalar(
            "SELECT EXISTS (
                 SELECT 1 FROM awa.receipt_completion_batches AS batch,
                 LATERAL unnest(batch.job_ids, batch.run_leases) AS item(job_id, run_lease)
                 WHERE item.job_id = $1 AND item.run_lease = $2
             )",
        )
        .bind(run.claim.job.id)
        .bind(run.claim.job.run_lease)
        .fetch_one(&run.pool)
        .await
        .expect("read committed completion independently of the observer");
        assert!(durable);
        super::super::terminal_proof::observe(&run.shared, &run.pool).await;
        let record = run
            .shared
            .ledger
            .get(run.claim.job.id)
            .expect("eventful record");
        assert!(record.has_durable_terminal());
        assert!(record.has(flag::DB_SEEN_COMPLETED));
        assert_eq!(record.completed_events, 0);
        run.store
            .reset(&run.pool)
            .await
            .expect("prune retained evidence");
        run.oracle.final_check(true).await;
        assert!(run.shared.violations.lock().expect("violations").is_empty());
        run.drop().await;
    }

    #[tokio::test]
    async fn eventful_return_without_finalization_cannot_gain_terminal_proof() {
        let mut run = TestRun::create_with(false, false).await;
        super::super::terminal_proof::observe(&run.shared, &run.pool).await;
        assert!(!run
            .shared
            .ledger
            .get(run.claim.job.id)
            .expect("record")
            .has_durable_terminal());
        run.oracle.final_check(true).await;
        assert!(run
            .shared
            .violations
            .lock()
            .expect("violations")
            .iter()
            .any(|violation| violation.kind == "stuck_job"));
        run.drop().await;
    }

    #[tokio::test]
    async fn eventful_terminal_pruned_before_observation_stays_inconclusive() {
        let mut run = TestRun::create_with(false, false).await;
        run.store
            .complete_runtime_batch(&run.pool, &[run.claim.clone()])
            .await
            .expect("commit completion");
        run.store
            .reset(&run.pool)
            .await
            .expect("remove evidence before observation");
        super::super::terminal_proof::observe(&run.shared, &run.pool).await;
        run.oracle.final_check(true).await;
        assert!(run.shared.oracle_incomplete.load(Ordering::Relaxed));
        run.drop().await;
    }

    #[tokio::test]
    async fn eventful_terminal_observer_query_failure_stays_inconclusive() {
        let run = TestRun::create_with(false, false).await;
        run.store
            .complete_runtime_batch(&run.pool, std::slice::from_ref(&run.claim))
            .await
            .expect("commit completion");
        sqlx::query("ALTER TABLE awa.receipt_completion_batches_0 RENAME TO receipt_completion_batches_unavailable")
            .execute(&run.pool).await.expect("inject observer query failure");
        super::super::terminal_proof::observe(&run.shared, &run.pool).await;
        assert!(run.shared.oracle_incomplete.load(Ordering::Relaxed));
        assert!(!run
            .shared
            .ledger
            .get(run.claim.job.id)
            .expect("record")
            .has_durable_terminal());
        run.drop().await;
    }

    /// Attempts can end in a parked slot, which is not one of the ring's.
    #[tokio::test]
    async fn eventful_terminal_in_a_parked_slot_is_observed() {
        let run =
            TestRun::create_configured(false, false, |config| config.ring_parking = true).await;
        run.store
            .complete_runtime_batch(&run.pool, std::slice::from_ref(&run.claim))
            .await
            .expect("commit completion");
        let moved = sqlx::query(
            "WITH moved AS (DELETE FROM awa.receipt_completion_batches AS batch RETURNING batch)
             INSERT INTO awa.receipt_completion_batches
             SELECT (jsonb_populate_record(batch, '{\"ready_slot\": 1000}')).* FROM moved",
        )
        .execute(&run.pool)
        .await
        .expect("move the completion to a parked slot");
        assert_eq!(moved.rows_affected(), 1);
        super::super::terminal_proof::observe(&run.shared, &run.pool).await;
        assert!(run
            .shared
            .ledger
            .get(run.claim.job.id)
            .expect("record")
            .has_durable_terminal());
        run.drop().await;
    }

    #[tokio::test]
    async fn eventful_terminal_observer_requires_the_exact_attempt() {
        let run = TestRun::create_with(false, false).await;
        run.store
            .complete_runtime_batch(&run.pool, std::slice::from_ref(&run.claim))
            .await
            .expect("complete old attempt");
        run.shared.ledger.with(
            run.claim.job.id,
            || unreachable!("registered"),
            |record| {
                record.latest_run_lease += 1;
            },
        );
        super::super::terminal_proof::observe(&run.shared, &run.pool).await;
        let record = run.shared.ledger.get(run.claim.job.id).expect("record");
        assert!(!record.has_durable_terminal());
        assert!(!record.has(flag::DB_SEEN_COMPLETED));
        run.drop().await;
    }

    #[tokio::test]
    async fn unsampled_no_events_job_does_not_gain_periodic_terminal_proof() {
        let run = TestRun::create_with(true, false).await;
        run.store
            .complete_runtime_batch(&run.pool, std::slice::from_ref(&run.claim))
            .await
            .expect("commit completion");
        super::super::terminal_proof::observe(&run.shared, &run.pool).await;
        assert!(!run
            .shared
            .ledger
            .get(run.claim.job.id)
            .expect("record")
            .has_durable_terminal());
        run.drop().await;
    }

    #[tokio::test]
    async fn failed_final_lookup_cannot_omit_unchecked_jobs_and_pass() {
        let mut run = TestRun::create().await;
        sqlx::query("ALTER TABLE awa.ready_entries RENAME TO ready_entries_unavailable")
            .execute(&run.pool)
            .await
            .expect("inject a lookup failure");
        run.oracle.final_check(true).await;
        assert!(run.shared.oracle_incomplete.load(Ordering::Relaxed));
        assert_eq!(
            run.shared.run.get("final_lookup_errors"),
            1,
            "the failed lookup chunk must be accounted for"
        );
        run.drop().await;
    }

    #[tokio::test]
    async fn gate_handler_return_without_finalization_cannot_gain_terminal_proof() {
        let mut run = TestRun::create().await;
        super::super::gate_proof::GateProof::install(&run.shared)
            .await
            .expect("install gate proof");
        run.shared
            .record_completed_return(Persona::Priya, &run.claim.job)
            .await;
        let counts: (i64, i64) = sqlx::query_as(
            "SELECT (SELECT count(*) FROM public.awa_soak_handler_returns),
                    (SELECT count(*) FROM public.awa_soak_completed_inserts)",
        )
        .fetch_one(&run.pool)
        .await
        .expect("read independent witnesses");
        assert_eq!(counts, (1, 0));
        super::super::terminal_proof::observe(&run.shared, &run.pool).await;
        assert!(!run
            .shared
            .ledger
            .get(run.claim.job.id)
            .expect("record")
            .has_durable_terminal());
        run.oracle.final_check(true).await;
        assert!(run
            .shared
            .violations
            .lock()
            .expect("violations")
            .iter()
            .any(|row| row.kind == "stuck_job"));
        run.drop().await;
    }

    #[tokio::test]
    async fn gate_completed_audit_survives_compact_and_materialized_terminal_pruning() {
        for materialized in [false, true] {
            let mut run = TestRun::create().await;
            super::super::gate_proof::GateProof::install(&run.shared)
                .await
                .expect("install gate proof");
            run.shared
                .record_completed_return(Persona::Priya, &run.claim.job)
                .await;
            if materialized {
                run.store
                    .register_callback(
                        &run.pool,
                        run.claim.job.id,
                        run.claim.job.run_lease,
                        Duration::from_secs(30),
                    )
                    .await
                    .expect("materialize receipt claim");
            }
            run.store
                .complete_runtime_batch(&run.pool, std::slice::from_ref(&run.claim))
                .await
                .expect("complete");
            let shape: String = sqlx::query_scalar("SELECT writer_shape FROM public.awa_soak_completed_inserts WHERE job_id=$1 AND run_lease=$2")
                .bind(run.claim.job.id).bind(run.claim.job.run_lease).fetch_one(&run.pool).await.expect("audit insert");
            assert_eq!(
                shape,
                if materialized {
                    "done"
                } else {
                    "receipt_batch"
                }
            );
            run.store
                .reset(&run.pool)
                .await
                .expect("remove retained product evidence");
            super::super::terminal_proof::observe(&run.shared, &run.pool).await;
            assert!(run
                .shared
                .ledger
                .get(run.claim.job.id)
                .expect("record")
                .has_durable_terminal());
            run.oracle.final_check(true).await;
            super::super::gate_proof::reconcile(&run.shared).await;
            assert_eq!(run.shared.run.get("gate_completed_unique_pairs"), 1);
            assert!(run.shared.violations.lock().expect("violations").is_empty());
            run.drop().await;
        }
    }

    #[tokio::test]
    async fn gate_duplicate_completed_insert_evidence_is_visible_and_fatal() {
        let run = TestRun::create().await;
        super::super::gate_proof::GateProof::install(&run.shared)
            .await
            .expect("install gate proof");
        run.store
            .complete_runtime_batch(&run.pool, std::slice::from_ref(&run.claim))
            .await
            .expect("complete");
        sqlx::query("INSERT INTO public.awa_soak_completed_inserts(job_id,run_lease,attempt,queue,writer_shape)
                     SELECT job_id,run_lease,attempt,queue,writer_shape FROM public.awa_soak_completed_inserts")
            .execute(&run.pool).await.expect("inject duplicate without pair uniqueness");
        super::super::gate_proof::reconcile(&run.shared).await;
        assert_eq!(run.shared.run.get("gate_completed_insert_rows"), 2);
        assert_eq!(run.shared.run.get("gate_completed_unique_pairs"), 1);
        assert!(run
            .shared
            .violations
            .lock()
            .expect("violations")
            .iter()
            .any(|row| row.kind == "duplicate_completed_inserts"));
        run.drop().await;
    }

    #[tokio::test]
    async fn gate_completions_of_one_job_under_distinct_leases_are_fatal() {
        let run = TestRun::create().await;
        super::super::gate_proof::GateProof::install(&run.shared)
            .await
            .expect("install gate proof");
        run.store
            .complete_runtime_batch(&run.pool, std::slice::from_ref(&run.claim))
            .await
            .expect("complete");
        // A stale attempt and its replacement both commit: one job, two run leases, each
        // completed once.
        sqlx::query("INSERT INTO public.awa_soak_completed_inserts(job_id,run_lease,attempt,queue,writer_shape)
                     SELECT job_id,run_lease+1,attempt+1,queue,writer_shape FROM public.awa_soak_completed_inserts")
            .execute(&run.pool).await.expect("inject a second attempt's completion");
        super::super::gate_proof::reconcile(&run.shared).await;
        assert_eq!(run.shared.run.get("gate_completed_insert_rows"), 2);
        assert_eq!(run.shared.run.get("gate_completed_unique_pairs"), 2);
        assert_eq!(run.shared.run.get("gate_completed_unique_jobs"), 1);
        let violations = run.shared.violations.lock().expect("violations").clone();
        let duplicate = violations
            .iter()
            .find(|row| row.kind == "duplicate_completed_jobs")
            .expect("a job completed under two run leases is fatal");
        let row: serde_json::Value =
            serde_json::from_str(&duplicate.rows[0]).expect("violation row is JSON");
        assert_eq!(duplicate.rows.len(), 1);
        assert_eq!(row["job_id"], run.claim.job.id);
        assert_eq!(
            row["run_leases"],
            serde_json::json!([run.claim.job.run_lease, run.claim.job.run_lease + 1])
        );
        assert!(!violations
            .iter()
            .any(|row| row.kind == "duplicate_completed_inserts"));
        run.drop().await;
    }

    #[tokio::test]
    async fn completion_stall_gives_up_on_a_held_lock_instead_of_hanging() {
        let run = TestRun::create_configured(true, true, |config| {
            config.load = Duration::ZERO;
            config.completion_stall = Duration::from_secs(1);
            config.completion_stall_acquire_timeout = Duration::from_millis(500);
        })
        .await;
        let schema = schema(&run.shared);
        let mut holder = run.pool.begin().await.expect("begin lock holder");
        sqlx::query(awa::audited_sql(format!(
            "LOCK TABLE {schema}.receipt_completion_batches IN ACCESS EXCLUSIVE MODE"
        )))
        .execute(&mut *holder)
        .await
        .expect("hold the completion table");
        tokio::time::timeout(
            Duration::from_secs(10),
            super::super::memory::stall_completions(run.shared.clone()),
        )
        .await
        .expect("the stall gives up once its acquisition budget is spent");
        holder
            .rollback()
            .await
            .expect("release the completion table");
        super::super::memory::evaluate(&run.shared, 0);
        let violations = run.shared.violations.lock().expect("violations").clone();
        let stall = violations
            .iter()
            .find(|row| row.kind == "memory_growth_under_stall")
            .expect("a stall that could not start fails the gate");
        assert!(
            stall.summary.contains("could not start"),
            "{}",
            stall.summary
        );
        run.drop().await;
    }

    #[tokio::test]
    async fn final_queue_ring_pin_is_read_from_storage() {
        let run = TestRun::create().await;
        let pinned =
            super::super::maintenance_metrics::pinning_lanes_now(&run.pool, &schema(&run.shared))
                .await
                .expect("read the pin before any rotation");
        assert_eq!(pinned, 0);
        run.store
            .enqueue_batch(&run.pool, "oracle_pinned", 2, 3)
            .await
            .expect("enqueue an unclaimed lane");
        run.store
            .rotate(&run.pool)
            .await
            .expect("rotate queue ring");
        let pinned =
            super::super::maintenance_metrics::pinning_lanes_now(&run.pool, &schema(&run.shared))
                .await
                .expect("read the pin after the lane's slot sealed");
        assert_eq!(pinned, 1);
        run.drop().await;
    }

    #[tokio::test]
    async fn gate_materialized_lease_duplicate_is_visible_without_counting_receipts() {
        let run = TestRun::create().await;
        super::super::gate_proof::GateProof::install(&run.shared)
            .await
            .expect("install gate proof");
        run.store
            .register_callback(
                &run.pool,
                run.claim.job.id,
                run.claim.job.run_lease,
                Duration::from_secs(30),
            )
            .await
            .expect("materialize receipt claim");
        super::super::gate_proof::check_lease_duplicates(&run.shared).await;
        assert!(run.shared.violations.lock().expect("violations").is_empty());
        sqlx::query(
            "INSERT INTO awa.leases SELECT (jsonb_populate_record(NULL::awa.leases,
                     to_jsonb(lease)||jsonb_build_object('lane_seq',lease.lane_seq+1000000))).*
                     FROM awa.leases AS lease WHERE job_id=$1 AND run_lease=$2",
        )
        .bind(run.claim.job.id)
        .bind(run.claim.job.run_lease)
        .execute(&run.pool)
        .await
        .expect("inject second materialized lease");
        super::super::gate_proof::check_lease_duplicates(&run.shared).await;
        assert!(run
            .shared
            .violations
            .lock()
            .expect("violations")
            .iter()
            .any(|row| row.kind == "duplicate_materialized_leases"));
        run.drop().await;
    }

    #[tokio::test]
    async fn gate_imported_no_events_sample_with_unknown_lease_recovers_pruned_audit() {
        let mut run = TestRun::create().await;
        assert_eq!(
            run.claim
                .job
                .id
                .rem_euclid(super::super::ledger::TERMINAL_PROOF_STRIDE),
            0
        );
        assert!(samples_terminal_proof(run.claim.job.id));
        run.shared.ledger.with(
            run.claim.job.id,
            || unreachable!("registered"),
            |record| {
                let mut imported = JobRecord::new(
                    Persona::ClaimAbandon,
                    record.queue,
                    0,
                    expect::COMPLETED,
                    flag::NO_EVENTS,
                );
                imported.executions = 1;
                imported.max_attempt = run.claim.job.attempt;
                *record = imported;
            },
        );
        let imported = run
            .shared
            .ledger
            .get(run.claim.job.id)
            .expect("imported start");
        assert_eq!(imported.latest_run_lease, 0);
        assert!(!imported.has(flag::RETURNED_COMPLETED));
        assert!(!imported.has_durable_terminal());
        super::super::gate_proof::GateProof::install(&run.shared)
            .await
            .expect("install gate proof");
        run.store
            .complete_runtime_batch(&run.pool, std::slice::from_ref(&run.claim))
            .await
            .expect("complete actual attempt");
        run.store
            .reset(&run.pool)
            .await
            .expect("remove retained product evidence");
        super::super::terminal_proof::observe(&run.shared, &run.pool).await;
        let observed = run
            .shared
            .ledger
            .get(run.claim.job.id)
            .expect("observed sample");
        assert_eq!(observed.latest_run_lease, 0);
        assert_eq!(observed.terminal_run_lease, Some(run.claim.job.run_lease));
        assert!(observed.has_durable_terminal());
        run.oracle.final_check(true).await;
        assert!(!run.shared.oracle_incomplete.load(Ordering::Relaxed));
        assert!(run.shared.violations.lock().expect("violations").is_empty());
        run.drop().await;
    }
}
