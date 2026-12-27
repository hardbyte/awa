//! Compiles a [`JobFilter`] to SQL over queue storage (ADR-049). The
//! deprecated canonical engine isn't supported (ADR-037).
//!
//! The SQL narrows candidates: it writes a predicate only for a field the
//! filter sets, so a prepared statement's generic plan keeps nothing it
//! cannot use, and it reads only the storage a filter's states can reach.
//! It does not decide a job's state. On queue storage the available branch
//! compares lane sequences with a cursor outside MVCC (ADR-044), so a job
//! whose claim is in flight can sit in no branch or in two; the batched
//! loader settles each candidate's current row and the filter is re-checked
//! against it.

use crate::admin::OpenClaims;
use crate::audited_sql;
use crate::error::{map_sqlx_error, AwaError};
use crate::filter::{JobCount, JobFilter};
use crate::job::{JobRow, JobState};
use crate::queue_storage::{ErrorHistory, QueueStorage};
use crate::read_transaction::{
    read_until_untruncated, GuardedSnapshot, PruneGate, TruncationGuard,
};
use chrono::{DateTime, Utc};
use sqlx::PgPool;

/// Every state, in the order a job usually moves through them.
pub(crate) const ALL_STATES: [JobState; 8] = [
    JobState::Scheduled,
    JobState::Available,
    JobState::Running,
    JobState::WaitingExternal,
    JobState::Retryable,
    JobState::Completed,
    JobState::Failed,
    JobState::Cancelled,
];

/// Which way, and how far, a candidate query reads.
#[derive(Debug, Clone, Copy)]
pub(crate) enum Window {
    /// Ids below `before_id` (all ids when `None`), largest first.
    NewestFirst { before_id: Option<i64>, limit: i64 },
    /// Ids in `(after_id, max_id]`, smallest first: a batch scan.
    OldestFirst {
        after_id: i64,
        max_id: i64,
        limit: i64,
    },
    /// Every candidate, for counting; with a cap, at most one past it.
    Unbounded { cap: Option<i64> },
}

#[derive(Clone)]
pub(crate) enum Bind {
    Text(String),
    Int(i64),
    Ints(Vec<i64>),
    Time(DateTime<Utc>),
    States(Vec<String>),
    Json(serde_json::Value),
}

/// Which queue-ring partitions a branch reads.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Ring {
    /// Every slot, through the parent tables, in one statement.
    All,
    /// One slot, through its own partitions. Running receipt claims come from
    /// `open_claims`, read beforehand, rather than from the claim ring.
    Slot(usize),
}

impl Ring {
    fn table(self, schema: &str, parent: &str, child: fn(&str, usize) -> String) -> String {
        match self {
            Self::All => format!("{schema}.{parent}"),
            Self::Slot(slot) => child(schema, slot),
        }
    }

    fn ready(self, schema: &str) -> String {
        self.table(
            schema,
            "ready_entries",
            crate::queue_storage::ready_child_name,
        )
    }

    fn ready_tombstones(self, schema: &str) -> String {
        self.table(
            schema,
            "ready_tombstones",
            crate::queue_storage::ready_tombstone_child_name,
        )
    }

    fn done(self, schema: &str) -> String {
        self.table(
            schema,
            "done_entries",
            crate::queue_storage::done_child_name,
        )
    }

    fn completions(self, schema: &str) -> String {
        self.table(
            schema,
            "receipt_completion_batches",
            crate::queue_storage::receipt_completion_batch_child_name,
        )
    }

    fn completion_tombstones(self, schema: &str) -> String {
        self.table(
            schema,
            "receipt_completion_tombstones",
            crate::queue_storage::receipt_completion_tombstone_child_name,
        )
    }
}

/// Each lane's claim head sequence, a column per field.
#[derive(Clone, Default)]
struct ClaimHeads {
    queues: Vec<String>,
    priorities: Vec<i64>,
    shards: Vec<i64>,
    claim_seqs: Vec<i64>,
}

#[derive(Clone)]
struct Statement {
    sql: String,
    binds: Vec<Bind>,
}

impl Statement {
    fn param(&mut self, bind: Bind) -> String {
        self.binds.push(bind);
        format!("${}", self.binds.len())
    }

    fn query_scalar<'q>(
        self,
    ) -> sqlx::query::QueryScalar<'q, sqlx::Postgres, i64, sqlx::postgres::PgArguments> {
        let mut query = sqlx::query_scalar(audited_sql(self.sql));
        for bind in self.binds {
            query = match bind {
                Bind::Text(v) => query.bind(v),
                Bind::Int(v) => query.bind(v),
                Bind::Ints(v) => query.bind(v),
                Bind::Time(v) => query.bind(v),
                Bind::States(v) => query.bind(v),
                Bind::Json(v) => query.bind(v),
            };
        }
        query
    }
}

/// A `WHERE` fragment over `dlq_entries` and its parameters, numbered from
/// `$1`, for the DLQ's list, purge and bulk-retry statements.
pub(crate) struct Predicate {
    pub(crate) conditions: Vec<String>,
    binds: Vec<Bind>,
}

impl Predicate {
    pub(crate) fn param(&mut self, bind: Bind) -> String {
        self.binds.push(bind);
        format!("${}", self.binds.len())
    }

    /// `WHERE ...`, or nothing when no condition applies.
    pub(crate) fn where_clause(&self) -> String {
        if self.conditions.is_empty() {
            String::new()
        } else {
            format!("WHERE {}", self.conditions.join(" AND "))
        }
    }

    pub(crate) fn bind_query_as<'q, O>(
        &self,
        mut query: sqlx::query::QueryAs<'q, sqlx::Postgres, O, sqlx::postgres::PgArguments>,
    ) -> sqlx::query::QueryAs<'q, sqlx::Postgres, O, sqlx::postgres::PgArguments> {
        for bind in self.binds.iter().cloned() {
            query = match bind {
                Bind::Text(v) => query.bind(v),
                Bind::Int(v) => query.bind(v),
                Bind::Ints(v) => query.bind(v),
                Bind::Time(v) => query.bind(v),
                Bind::States(v) => query.bind(v),
                Bind::Json(v) => query.bind(v),
            };
        }
        query
    }
}

/// The DLQ rows `filter` selects, or `None` when it can select none: every
/// DLQ row is a dead-lettered, failed job.
pub(crate) fn dlq_predicate(filter: &JobFilter) -> Option<Predicate> {
    // No `..`: this bounds a DELETE, so a new field must be handled here
    // before it compiles.
    let JobFilter {
        kind,
        queue,
        states,
        tags,
        dead_lettered,
        ids,
        created_at_gte,
        created_at_lt,
        cron_name,
        dlq_reason,
    } = filter;
    if *dead_lettered == Some(false) || (!states.is_empty() && !states.contains(&JobState::Failed))
    {
        return None;
    }
    let mut predicate = Predicate {
        conditions: Vec::new(),
        binds: Vec::new(),
    };
    if let Some(kind) = kind {
        let p = predicate.param(Bind::Text(kind.clone()));
        predicate.conditions.push(format!("kind = {p}"));
    }
    if let Some(queue) = queue {
        let p = predicate.param(Bind::Text(queue.clone()));
        predicate.conditions.push(format!("queue = {p}"));
    }
    if !tags.is_empty() {
        let p = predicate.param(Bind::Json(serde_json::json!(tags)));
        predicate.conditions.push(tag_condition("payload", &p));
    }
    if let Some(ids) = ids {
        let p = predicate.param(Bind::Ints(ids.clone()));
        predicate
            .conditions
            .push(format!("job_id = ANY({p}::bigint[])"));
    }
    if let Some(gte) = *created_at_gte {
        let p = predicate.param(Bind::Time(gte));
        predicate.conditions.push(format!("created_at >= {p}"));
    }
    if let Some(lt) = *created_at_lt {
        let p = predicate.param(Bind::Time(lt));
        predicate.conditions.push(format!("created_at < {p}"));
    }
    if let Some(name) = cron_name {
        let p = predicate.param(Bind::Text(name.clone()));
        predicate
            .conditions
            .push(format!("{} = {p}", cron_name_of("payload")));
    }
    if let Some(reason) = dlq_reason {
        let p = predicate.param(Bind::Text(reason.clone()));
        predicate.conditions.push(format!("dlq_reason = {p}"));
    }
    Some(predicate)
}

/// `payload` holds every tag in `param`. Starts with the tag index's own
/// predicate so the planner can use that partial index.
fn tag_condition(payload: &str, param: &str) -> String {
    format!(
        "{} AND {payload} -> 'tags' @> {param}::jsonb",
        crate::tag_index::has_tags(payload)
    )
}

/// The `cron_name` a cron schedule writes into a job's metadata, read from
/// the payload column `payload`.
fn cron_name_of(payload: &str) -> String {
    format!("({payload} -> 'metadata' ->> 'cron_name')")
}

fn state_names(states: &[JobState]) -> Vec<String> {
    states.iter().map(|state| state.to_string()).collect()
}

/// One place a job's row can live, described by the expressions a filter
/// predicate needs.
struct Branch {
    /// Reads queue-ring partitions.
    in_ring: bool,
    /// The states a row in this branch can report.
    states: &'static [JobState],
    dead_lettered: bool,
    from: String,
    conditions: Vec<String>,
    id: &'static str,
    kind: &'static str,
    queue: &'static str,
    /// `None` when every row reports the branch's single state.
    state: Option<&'static str>,
    created_at: &'static str,
    /// The payload column holding this row's tags, when it has one an index
    /// can serve.
    payload: Option<&'static str>,
    /// The job's `cron_name` metadata, or `None` where no job with metadata
    /// can be.
    cron_name: Option<String>,
    /// The DLQ reason column, on the branch that has one.
    dlq_reason: Option<&'static str>,
}

impl Branch {
    fn reads_cursors(&self) -> bool {
        self.from.contains("claim_cursors")
    }

    fn reads_open_claims(&self) -> bool {
        self.from.starts_with("open_claims")
    }

    fn compile(
        &self,
        statement: &mut Statement,
        filter: &JobFilter,
        states: &[JobState],
        window: Window,
    ) -> String {
        // No `..`, so a new field must be handled here before it compiles.
        // `states` and `dead_lettered` arrive as `states` and through the
        // choice of branch; a `dlq_reason` also limits the choice to the DLQ.
        let JobFilter {
            kind,
            queue,
            states: _,
            tags,
            dead_lettered: _,
            ids,
            created_at_gte,
            created_at_lt,
            cron_name,
            dlq_reason,
        } = filter;
        let mut conditions = self.conditions.clone();
        if let Some(kind) = kind {
            let p = statement.param(Bind::Text(kind.clone()));
            conditions.push(format!("{} = {p}", self.kind));
        }
        if let Some(queue) = queue {
            let p = statement.param(Bind::Text(queue.clone()));
            conditions.push(format!("{} = {p}", self.queue));
        }
        let reachable: Vec<JobState> = self
            .states
            .iter()
            .copied()
            .filter(|state| states.contains(state))
            .collect();
        if let Some(column) = self.state {
            if reachable.len() < self.states.len() {
                let p = statement.param(Bind::States(state_names(&reachable)));
                conditions.push(format!("{column} = ANY({p}::awa.job_state[])"));
            }
        }
        if !tags.is_empty() {
            #[expect(
                clippy::expect_used,
                reason = "branches without a tag payload are filtered out when tags are present"
            )]
            let payload = self
                .payload
                .expect("branches without a tag payload are skipped for tag filters");
            let p = statement.param(Bind::Json(serde_json::json!(tags)));
            conditions.push(tag_condition(payload, &p));
        }
        if let Some(ids) = ids {
            let p = statement.param(Bind::Ints(ids.clone()));
            conditions.push(format!("{} = ANY({p}::bigint[])", self.id));
        }
        if let Some(gte) = *created_at_gte {
            let p = statement.param(Bind::Time(gte));
            conditions.push(format!("{} >= {p}", self.created_at));
        }
        if let Some(lt) = *created_at_lt {
            let p = statement.param(Bind::Time(lt));
            conditions.push(format!("{} < {p}", self.created_at));
        }
        if let Some(name) = cron_name {
            let p = statement.param(Bind::Text(name.clone()));
            #[expect(
                clippy::expect_used,
                reason = "branches without metadata are filtered out when a cron name is present"
            )]
            let column = self
                .cron_name
                .as_ref()
                .expect("branches without metadata are skipped for cron filters");
            conditions.push(format!("{column} = {p}"));
        }
        if let Some(reason) = dlq_reason {
            #[expect(
                clippy::expect_used,
                reason = "a DLQ reason filter selects only the DLQ branch, which has the column"
            )]
            let column = self
                .dlq_reason
                .expect("a DLQ reason filter reads only the DLQ branch");
            let p = statement.param(Bind::Text(reason.clone()));
            conditions.push(format!("{column} = {p}"));
        }
        // With a tag, the order is computed rather than read from the
        // `job_id` index: otherwise the planner walks that index backwards,
        // expecting the tag to match soon, and tests every row for a rare
        // one instead of asking the tag index.
        let order = if tags.is_empty() {
            self.id.to_string()
        } else {
            format!("({} + 0)", self.id)
        };
        let tail = match window {
            Window::NewestFirst { before_id, limit } => {
                if let Some(before_id) = before_id {
                    let p = statement.param(Bind::Int(before_id));
                    conditions.push(format!("{} < {p}", self.id));
                }
                let p = statement.param(Bind::Int(limit));
                format!(" ORDER BY {order} DESC LIMIT {p}")
            }
            Window::OldestFirst {
                after_id,
                max_id,
                limit,
            } => {
                let after = statement.param(Bind::Int(after_id));
                let max = statement.param(Bind::Int(max_id));
                conditions.push(format!("{} > {after} AND {} <= {max}", self.id, self.id));
                let p = statement.param(Bind::Int(limit));
                format!(" ORDER BY {order} ASC LIMIT {p}")
            }
            Window::Unbounded { cap } => capped_tail(statement, cap),
        };
        let where_clause = if conditions.is_empty() {
            String::new()
        } else {
            format!(" WHERE {}", conditions.join(" AND "))
        };
        counted_branch(
            format!(
                "SELECT {} AS job_id FROM {}{where_clause}{tail}",
                self.id, self.from
            ),
            window,
        )
    }
}

/// A capped count reads at most one row past the cap from each branch, so
/// the cost is bounded by the cap rather than by the population.
fn capped_tail(statement: &mut Statement, cap: Option<i64>) -> String {
    match cap {
        Some(cap) => format!(" LIMIT {}", statement.param(Bind::Int(cap + 1))),
        None => String::new(),
    }
}

/// A branch's select, carrying for a capped count how many rows the branch
/// returned: one that reached its limit means the count is past the cap.
fn counted_branch(select: String, window: Window) -> String {
    match window {
        Window::Unbounded { cap: Some(_) } => {
            format!("(SELECT job_id, count(*) OVER () AS branch_rows FROM ({select}) AS branch)")
        }
        _ => format!("({select})"),
    }
}

/// The ready row a claim, lease or completion names, as a lateral probe of
/// the `job_id` index in that ring slot's partition. The lane's priority is
/// not compared: a lease records the priority it was claimed at, which aging
/// can leave different from its ready row's.
fn ready_join(
    ring: Ring,
    schema: &str,
    alias: &str,
    id: &str,
    run_lease: &str,
    lane_seq: &str,
) -> String {
    let ready = ring.ready(schema);
    let tombstones = ring.ready_tombstones(schema);
    format!(
        "CROSS JOIN LATERAL ( \
           SELECT * FROM {ready} AS rp \
           WHERE rp.job_id = {id} \
             AND rp.ready_slot = {alias}.ready_slot \
             AND rp.ready_generation = {alias}.ready_generation \
             AND rp.queue = {alias}.queue \
             AND rp.run_lease + 1 = {run_lease} \
             AND rp.enqueue_shard = {alias}.enqueue_shard \
             AND rp.lane_seq = {lane_seq} \
             AND NOT EXISTS ( \
                 SELECT 1 FROM {tombstones} AS tomb \
                 WHERE tomb.ready_slot = rp.ready_slot \
                   AND tomb.ready_generation = rp.ready_generation \
                   AND tomb.queue = rp.queue \
                   AND tomb.priority = rp.priority \
                   AND tomb.enqueue_shard = rp.enqueue_shard \
                   AND tomb.lane_seq = rp.lane_seq \
                 OFFSET 0) \
           OFFSET 0) AS r"
    )
}

/// A receipt claim is still open while nothing has closed or superseded it.
fn open_receipt_conditions(schema: &str, id: &str, run_lease: &str) -> Vec<String> {
    ["leases", "done_entries", "deferred_jobs", "dlq_entries"]
        .iter()
        .map(|table| {
            format!(
                "NOT EXISTS (SELECT 1 FROM {schema}.{table} AS x \
                 WHERE x.job_id = {id} AND x.run_lease = {run_lease})"
            )
        })
        .collect()
}

/// `{probe}`'s row with the same ring position as `{outer}`'s, as a lateral
/// primary-key probe.
fn same_position(table: &str, probe: &str, outer: &str, extra: &str) -> String {
    format!(
        "(SELECT * FROM {table} AS {probe} \
          WHERE {probe}.ready_slot = {outer}.ready_slot \
            AND {probe}.ready_generation = {outer}.ready_generation \
            AND {probe}.queue = {outer}.queue \
            AND {probe}.priority = {outer}.priority \
            AND {probe}.enqueue_shard = {outer}.enqueue_shard \
            AND {probe}.lane_seq = {outer}.lane_seq{extra} \
          OFFSET 0)"
    )
}

/// The running receipt claims, in one statement over the claim ring.
fn open_claim_ring_branches(schema: &str) -> Vec<Branch> {
    use JobState::Running;
    let ring = Ring::All;
    let mut branches = Vec::new();
    let mut claim_conditions = vec![
        "c.closed_at IS NULL".to_string(),
        format!(
            "NOT EXISTS (SELECT 1 FROM {schema}.lease_claim_closures AS cx \
             WHERE cx.claim_slot = c.claim_slot AND cx.job_id = c.job_id \
               AND cx.run_lease = c.run_lease)"
        ),
        format!(
            "NOT EXISTS (SELECT 1 FROM {schema}.lease_claim_closure_batches AS cb \
             WHERE cb.receipt_ranges @> c.receipt_id)"
        ),
    ];
    claim_conditions.extend(open_receipt_conditions(schema, "c.job_id", "c.run_lease"));
    branches.push(Branch {
        in_ring: true,
        states: &[Running],
        dead_lettered: false,
        from: format!(
            "{schema}.lease_claims AS c {}",
            ready_join(ring, schema, "c", "c.job_id", "c.run_lease", "c.lane_seq")
        ),
        conditions: claim_conditions,
        id: "c.job_id",
        kind: "r.kind",
        queue: "c.queue",
        state: None,
        created_at: "r.created_at",
        payload: Some("r.payload"),
        cron_name: Some(cron_name_of("r.payload")),
        dlq_reason: None,
    });
    let mut batch_conditions = vec![format!(
        "NOT EXISTS (SELECT 1 FROM {schema}.lease_claim_closures AS cx \
             WHERE cx.claim_slot = b.claim_slot AND cx.job_id = i.job_id \
               AND cx.run_lease = i.run_lease)"
    )];
    batch_conditions.extend(open_receipt_conditions(schema, "i.job_id", "i.run_lease"));
    branches.push(Branch {
        in_ring: true,
        states: &[Running],
        dead_lettered: false,
        from: format!(
            "{} AS b \
             CROSS JOIN LATERAL ( \
               SELECT * FROM unnest(b.job_ids, b.run_leases, b.receipt_ids, b.lane_seqs) \
                 AS items(job_id, run_lease, receipt_id, lane_seq) \
               WHERE (b.closed_ranges @> items.receipt_id) IS NOT TRUE \
               OFFSET 0) AS i {}",
            crate::queue_storage::batches_with_closed_receipts_sql(schema),
            ready_join(ring, schema, "b", "i.job_id", "i.run_lease", "i.lane_seq")
        ),
        conditions: batch_conditions,
        id: "i.job_id",
        kind: "r.kind",
        queue: "b.queue",
        state: None,
        created_at: "r.created_at",
        payload: Some("r.payload"),
        cron_name: Some(cron_name_of("r.payload")),
        dlq_reason: None,
    });
    branches
}

fn queue_storage_branches(schema: &str, filter: &JobFilter, ring: Ring) -> Vec<Branch> {
    let ready = ring.ready(schema);
    let ready_tombstones = ring.ready_tombstones(schema);
    let done = ring.done(schema);
    let completions = ring.completions(schema);
    let completion_tombstones = ring.completion_tombstones(schema);
    use JobState::*;
    let tagged = !filter.tags.is_empty();
    // Lateral probes with `OFFSET 0` keep each lookup a primary-key range or
    // probe. Joined plainly, the planner overestimates partial-index hits and
    // the cursor's reach, and hashes every retained row of the other table.

    // Unclaimed rows sit above each lane's cursor, in whichever ring slot
    // they were written to. Untagged, that is one primary-key range per lane
    // and slot. Tagged, the tag index finds the rows and the cursor only
    // checks them, so the cost follows the matches rather than the backlog.
    let slots = match ring {
        Ring::All => crate::queue_storage::queue_slots_sql(schema),
        Ring::Slot(slot) => format!("(SELECT {slot} AS slot)"),
    };
    let available_from = if tagged {
        format!(
            "{ready} AS r \
             JOIN claim_cursors AS cc \
               ON cc.queue = r.queue AND cc.priority = r.priority \
              AND cc.enqueue_shard = r.enqueue_shard \
              AND r.lane_seq >= cc.claim_seq"
        )
    } else {
        format!(
            "claim_cursors AS cc CROSS JOIN {slots} AS rs \
             CROSS JOIN LATERAL ( \
               SELECT * FROM {ready} AS lane \
               WHERE lane.ready_slot = rs.slot AND lane.queue = cc.queue \
                 AND lane.priority = cc.priority \
                 AND lane.enqueue_shard = cc.enqueue_shard \
                 AND lane.lane_seq >= cc.claim_seq \
               OFFSET 0) AS r"
        )
    };
    let mut branches = vec![Branch {
        in_ring: true,
        states: &[Available],
        dead_lettered: false,
        from: available_from,
        conditions: vec![format!(
            "NOT EXISTS (SELECT 1 FROM {ready_tombstones} AS tomb \
                 WHERE tomb.ready_slot = r.ready_slot \
                   AND tomb.ready_generation = r.ready_generation \
                   AND tomb.queue = r.queue AND tomb.priority = r.priority \
                   AND tomb.enqueue_shard = r.enqueue_shard \
                   AND tomb.lane_seq = r.lane_seq \
                 OFFSET 0)"
        )],
        id: "r.job_id",
        kind: "r.kind",
        // On the cursor, so a queue filter narrows the lanes probed.
        queue: "cc.queue",
        state: None,
        created_at: "r.created_at",
        payload: Some("r.payload"),
        cron_name: Some(cron_name_of("r.payload")),
        dlq_reason: None,
    }];
    branches.push(Branch {
        in_ring: false,
        states: &[Scheduled, Retryable],
        dead_lettered: false,
        from: format!("{schema}.deferred_jobs AS d"),
        conditions: vec![],
        id: "d.job_id",
        kind: "d.kind",
        queue: "d.queue",
        state: Some("d.state"),
        created_at: "d.created_at",
        payload: Some("d.payload"),
        cron_name: Some(cron_name_of("d.payload")),
        dlq_reason: None,
    });
    branches.push(Branch {
        in_ring: true,
        states: &[Running, WaitingExternal],
        dead_lettered: false,
        from: format!(
            "{schema}.leases AS l {}",
            ready_join(ring, schema, "l", "l.job_id", "l.run_lease", "l.lane_seq")
        ),
        conditions: match ring {
            Ring::All => vec![],
            Ring::Slot(slot) => vec![format!("l.ready_slot = {slot}")],
        },
        id: "l.job_id",
        kind: "r.kind",
        queue: "l.queue",
        state: Some("l.state"),
        created_at: "r.created_at",
        payload: Some("r.payload"),
        cron_name: Some(cron_name_of("r.payload")),
        dlq_reason: None,
    });
    match ring {
        Ring::All => branches.extend(open_claim_ring_branches(schema)),
        Ring::Slot(_) => branches.push(Branch {
            in_ring: true,
            states: &[Running],
            dead_lettered: false,
            // Settled as open already, so its ready row is found by the
            // attempt alone.
            from: format!(
                "open_claims AS c CROSS JOIN LATERAL ( \
                   SELECT * FROM {ready} AS rp \
                   WHERE rp.job_id = c.job_id AND rp.run_lease + 1 = c.run_lease \
                     AND NOT EXISTS ( \
                         SELECT 1 FROM {ready_tombstones} AS tomb \
                         WHERE tomb.ready_slot = rp.ready_slot \
                           AND tomb.ready_generation = rp.ready_generation \
                           AND tomb.queue = rp.queue AND tomb.priority = rp.priority \
                           AND tomb.enqueue_shard = rp.enqueue_shard \
                           AND tomb.lane_seq = rp.lane_seq \
                         OFFSET 0) \
                   OFFSET 0) AS r"
            ),
            conditions: vec![],
            id: "c.job_id",
            kind: "r.kind",
            queue: "r.queue",
            state: None,
            created_at: "r.created_at",
            payload: Some("r.payload"),
            cron_name: Some(cron_name_of("r.payload")),
            dlq_reason: None,
        }),
    }
    let done_created = "COALESCE(d.created_at, r.created_at, d.finalized_at)";
    // A done row with a NULL payload, or a narrow one without metadata,
    // takes its metadata from the ready row in the same ring slot.
    let done_cron_name = format!(
        "COALESCE({}, {})",
        cron_name_of("d.payload"),
        cron_name_of("r.payload")
    );
    if tagged {
        // A done row identical to its ready row stores a NULL payload; its
        // tags live on the ready row in the same ring slot. Each half reads
        // the payload an index covers, and the NULL test keeps them disjoint.
        branches.push(Branch {
            in_ring: true,
            states: &[Completed, Failed, Cancelled],
            dead_lettered: false,
            from: format!(
                "{done} AS d LEFT JOIN LATERAL {} AS r ON true",
                same_position(&ready, "rp", "d", "")
            ),
            conditions: vec!["d.payload IS NOT NULL".to_string()],
            id: "d.job_id",
            kind: "d.kind",
            queue: "d.queue",
            state: Some("d.state"),
            created_at: done_created,
            payload: Some("d.payload"),
            cron_name: Some(done_cron_name),
            dlq_reason: None,
        });
        branches.push(Branch {
            in_ring: true,
            states: &[Completed, Failed, Cancelled],
            dead_lettered: false,
            from: format!(
                "{ready} AS r CROSS JOIN LATERAL {} AS d",
                same_position(&done, "dp", "r", " AND dp.payload IS NULL")
            ),
            conditions: vec![],
            id: "d.job_id",
            kind: "d.kind",
            queue: "d.queue",
            state: Some("d.state"),
            created_at: done_created,
            payload: Some("r.payload"),
            cron_name: Some(cron_name_of("r.payload")),
            dlq_reason: None,
        });
    } else {
        branches.push(Branch {
            in_ring: true,
            states: &[Completed, Failed, Cancelled],
            dead_lettered: false,
            from: format!(
                "{done} AS d LEFT JOIN LATERAL {} AS r ON true",
                same_position(&ready, "rp", "d", "")
            ),
            conditions: vec![],
            id: "d.job_id",
            kind: "d.kind",
            queue: "d.queue",
            state: Some("d.state"),
            created_at: done_created,
            payload: None,
            cron_name: Some(done_cron_name),
            dlq_reason: None,
        });
        // Compact completions. A tagged job never takes this path
        // (`receipt_fast_complete_candidate` requires an empty tag list), so
        // tag filters skip it. Nor does a job with metadata, such as a cron
        // job, so cron filters skip it too.
        branches.push(Branch {
            in_ring: true,
            states: &[Completed],
            dead_lettered: false,
            from: format!(
                "{completions} AS b \
                 CROSS JOIN LATERAL unnest(b.job_ids, b.run_leases, b.lane_seqs) \
                   AS i(job_id, run_lease, lane_seq) \
                 CROSS JOIN LATERAL ( \
                   SELECT * FROM {ready} AS rp \
                   WHERE rp.job_id = i.job_id \
                     AND rp.ready_slot = b.ready_slot \
                     AND rp.ready_generation = b.ready_generation \
                     AND rp.queue = b.queue AND rp.priority = b.priority \
                     AND rp.enqueue_shard = b.enqueue_shard \
                     AND rp.lane_seq = i.lane_seq \
                   OFFSET 0) AS r"
            ),
            conditions: vec![format!(
                "NOT EXISTS (SELECT 1 FROM {completion_tombstones} AS tomb \
                 WHERE tomb.ready_slot = b.ready_slot \
                   AND tomb.ready_generation = b.ready_generation \
                   AND tomb.job_id = i.job_id AND tomb.run_lease = i.run_lease)"
            )],
            id: "i.job_id",
            kind: "r.kind",
            queue: "b.queue",
            state: None,
            created_at: "r.created_at",
            payload: None,
            cron_name: None,
            dlq_reason: None,
        });
    }
    branches.push(Branch {
        in_ring: false,
        states: &[Failed],
        dead_lettered: true,
        from: format!("{schema}.dlq_entries AS q"),
        conditions: vec![],
        id: "q.job_id",
        kind: "q.kind",
        queue: "q.queue",
        state: None,
        created_at: "q.created_at",
        payload: Some("q.payload"),
        cron_name: Some(cron_name_of("q.payload")),
        dlq_reason: Some("q.dlq_reason"),
    });
    branches
}

/// The branches that can hold a match, with the states `filter` selects
/// among `eligible`, or `None` when no branch can.
fn reachable_branches(
    schema: &str,
    filter: &JobFilter,
    eligible: &[JobState],
    ring: Ring,
) -> Option<(Vec<JobState>, Vec<Branch>)> {
    let states = filter.effective_states(eligible);
    let branches: Vec<Branch> = queue_storage_branches(schema, filter, ring)
        .into_iter()
        .filter(|branch| branch.states.iter().any(|state| states.contains(state)))
        .filter(|branch| {
            filter
                .dead_lettered_scope()
                .is_none_or(|wanted| wanted == branch.dead_lettered)
        })
        .filter(|branch| filter.tags.is_empty() || branch.payload.is_some())
        .filter(|branch| filter.cron_name.is_none() || branch.cron_name.is_some())
        .collect();
    (!branches.is_empty()).then_some((states, branches))
}

/// The `WITH` prefix a statement needs when any of `branches` reads lane
/// cursors, or nothing.
fn cursor_prefix<'a>(schema: &str, mut branches: impl Iterator<Item = &'a Branch>) -> String {
    if branches.any(Branch::reads_cursors) {
        // One cursor read per lane: the function is VOLATILE and would
        // otherwise run once per ready row (#422).
        format!(
            "WITH claim_cursors AS MATERIALIZED ( \
               SELECT claims.queue, claims.priority, claims.enqueue_shard, \
                      {schema}.sequence_next_value(claims.seq_name) AS claim_seq \
               FROM {schema}.queue_claim_heads AS claims) "
        )
    } else {
        String::new()
    }
}

/// Makes `statement` read what `phase` leaves undefined: its lane cursors from
/// `heads`, which [`claim_heads`] captured earlier in the same transaction,
/// and the receipt claims `open` found running in ready slot `phase.slot`.
fn with_captured(phase: &Phase, heads: &ClaimHeads, open: &OpenClaims) -> Statement {
    let mut statement = phase.statement.clone();
    let mut ctes = Vec::new();
    if phase.reads_cursors {
        let queues = statement.param(Bind::States(heads.queues.clone()));
        let priorities = statement.param(Bind::Ints(heads.priorities.clone()));
        let shards = statement.param(Bind::Ints(heads.shards.clone()));
        let claim_seqs = statement.param(Bind::Ints(heads.claim_seqs.clone()));
        ctes.push(format!(
            "claim_cursors AS MATERIALIZED ( \
               SELECT heads.queue, heads.priority::smallint AS priority, \
                      heads.enqueue_shard::smallint AS enqueue_shard, heads.claim_seq \
               FROM unnest({queues}::text[], {priorities}::bigint[], {shards}::bigint[], \
                           {claim_seqs}::bigint[]) \
                 AS heads(queue, priority, enqueue_shard, claim_seq))"
        ));
    }
    if phase.reads_open_claims {
        let (job_ids, run_leases): (Vec<i64>, Vec<i64>) = open
            .ready_slots
            .iter()
            .zip(open.job_ids.iter().zip(&open.run_leases))
            .filter(|(slot, _)| usize::try_from(**slot).ok() == phase.slot)
            .map(|(_, (job_id, run_lease))| (*job_id, *run_lease))
            .unzip();
        let job_ids = statement.param(Bind::Ints(job_ids));
        let run_leases = statement.param(Bind::Ints(run_leases));
        ctes.push(format!(
            "open_claims AS MATERIALIZED ( \
               SELECT * FROM unnest({job_ids}::bigint[], {run_leases}::bigint[]) \
                 AS claims(job_id, run_lease))"
        ));
    }
    if !ctes.is_empty() {
        statement.sql = format!("WITH {} {}", ctes.join(", "), statement.sql);
    }
    statement
}

/// Each lane's claim head, as the first query of a snapshot read. A sequence
/// is outside the snapshot, so it has to be read no later than the snapshot is
/// taken: a job claimed in between would be past its lane's head and in no
/// claim the snapshot sees.
async fn claim_heads(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    schema: &str,
) -> Result<ClaimHeads, sqlx::Error> {
    // The savepoint releases the locks on the sequences.
    sqlx::query("SAVEPOINT awa_job_query_heads")
        .execute(tx.as_mut())
        .await?;
    let rows: Vec<(String, i16, i16, i64)> = sqlx::query_as(audited_sql(format!(
        "SELECT claims.queue, claims.priority, claims.enqueue_shard, \
                {schema}.sequence_next_value(claims.seq_name) \
         FROM {schema}.queue_claim_heads AS claims"
    )))
    .fetch_all(tx.as_mut())
    .await?;
    sqlx::query("ROLLBACK TO SAVEPOINT awa_job_query_heads")
        .execute(tx.as_mut())
        .await?;
    sqlx::query("RELEASE SAVEPOINT awa_job_query_heads")
        .execute(tx.as_mut())
        .await?;
    let mut heads = ClaimHeads::default();
    for (queue, priority, shard, claim_seq) in rows {
        heads.queues.push(queue);
        heads.priorities.push(priority.into());
        heads.shards.push(shard.into());
        heads.claim_seqs.push(claim_seq);
    }
    Ok(heads)
}

/// One statement of a windowed read; see [`queue_storage_phases`].
struct Phase {
    /// The ready slot whose partitions it reads, or `None` for the tables
    /// outside the queue ring.
    slot: Option<usize>,
    /// Reads `claim_cursors`, which the statement leaves undefined.
    reads_cursors: bool,
    /// Reads `open_claims`, which the statement leaves undefined.
    reads_open_claims: bool,
    statement: Statement,
}

/// The count statement for queue storage, or `None` when no branch can hold
/// a match.
fn queue_storage_statement(
    schema: &str,
    filter: &JobFilter,
    eligible: &[JobState],
    window: Window,
) -> Option<Statement> {
    let (states, branches) = reachable_branches(schema, filter, eligible, Ring::All)?;
    let mut statement = Statement {
        sql: String::new(),
        binds: Vec::new(),
    };
    let parts: Vec<String> = branches
        .iter()
        .map(|branch| branch.compile(&mut statement, filter, &states, window))
        .collect();
    let cursors = cursor_prefix(schema, branches.iter());
    statement.sql = finish(cursors, parts.join(" UNION ALL "), window, &mut statement);
    Some(statement)
}

/// The candidate statements of a windowed read: one per ready slot in `slots`
/// that a match can be in, then one for each table outside the queue ring.
/// Each returns every branch's first `limit` ids; [`merge_window`] combines
/// them.
///
/// Run as separate phases, each slot's partitions are locked only while its
/// own statement reads them (see [`fetch_phases`]). One statement over the
/// ring would lock every slot until it ends, and a slot that prune wants with
/// them.
fn queue_storage_phases(
    schema: &str,
    filter: &JobFilter,
    eligible: &[JobState],
    window: Window,
    slots: &[usize],
) -> Vec<Phase> {
    let mut phases = Vec::new();
    let mut push = |slot: Option<usize>, states: &[JobState], branches: Vec<Branch>| {
        if branches.is_empty() {
            return;
        }
        let mut statement = Statement {
            sql: String::new(),
            binds: Vec::new(),
        };
        let parts: Vec<String> = branches
            .iter()
            .map(|branch| branch.compile(&mut statement, filter, states, window))
            .collect();
        statement.sql = format!(
            "SELECT job_id FROM ({}) AS phase",
            parts.join(" UNION ALL ")
        );
        phases.push(Phase {
            slot,
            reads_cursors: branches.iter().any(Branch::reads_cursors),
            reads_open_claims: branches.iter().any(Branch::reads_open_claims),
            statement,
        });
    };
    for &slot in slots {
        if let Some((states, branches)) =
            reachable_branches(schema, filter, eligible, Ring::Slot(slot))
        {
            let in_ring = branches.into_iter().filter(|branch| branch.in_ring);
            push(Some(slot), &states, in_ring.collect());
        }
    }
    if let Some((states, branches)) = reachable_branches(schema, filter, eligible, Ring::All) {
        for branch in branches {
            if !branch.in_ring {
                push(None, &states, vec![branch]);
            }
        }
    }
    phases
}

/// The distinct ids across `phases`, in `window` order, up to its limit:
/// what one `UNION ALL` of the branches grouped, ordered and limited would
/// return, since each phase already holds its branch's first `limit` ids.
fn merge_window(phases: Vec<Vec<i64>>, window: Window) -> Vec<i64> {
    let ids: std::collections::BTreeSet<i64> = phases.into_iter().flatten().collect();
    match window {
        Window::NewestFirst { limit, .. } => ids.into_iter().rev().take(limit as usize).collect(),
        Window::OldestFirst { limit, .. } => ids.into_iter().take(limit as usize).collect(),
        Window::Unbounded { .. } => ids.into_iter().collect(),
    }
}

/// Wraps the branches: candidate ids de-duplicated in window order, or the
/// capped count of distinct ids.
fn finish(prefix: String, union: String, window: Window, statement: &mut Statement) -> String {
    match window {
        Window::NewestFirst { limit, .. } => {
            let p = statement.param(Bind::Int(limit));
            format!(
                "{prefix}SELECT job_id FROM ({union}) AS candidates \
                 GROUP BY job_id ORDER BY job_id DESC LIMIT {p}"
            )
        }
        Window::OldestFirst { limit, .. } => {
            let p = statement.param(Bind::Int(limit));
            format!(
                "{prefix}SELECT job_id FROM ({union}) AS candidates \
                 GROUP BY job_id ORDER BY job_id ASC LIMIT {p}"
            )
        }
        Window::Unbounded { cap: Some(cap) } => {
            let p = statement.param(Bind::Int(cap));
            format!(
                "{prefix}SELECT (CASE WHEN max(branch_rows) > {p} THEN {p} + 1 \
                   ELSE count(DISTINCT job_id) END)::bigint \
                 FROM ({union}) AS candidates"
            )
        }
        Window::Unbounded { cap: None } => {
            format!("{prefix}SELECT count(DISTINCT job_id)::bigint FROM ({union}) AS candidates")
        }
    }
}

/// The active queue-storage engine. Finding jobs by filter is a
/// queue-storage feature: the canonical engine is deprecated (ADR-037).
///
/// A canonical database that holds no jobs answers `None`, so every filter
/// selects nothing. That is a fresh install whose first worker hasn't
/// started yet, and an empty list is the true answer there. Once canonical
/// holds jobs, a filter is refused rather than answered wrongly.
pub(crate) async fn active_store(pool: &PgPool) -> Result<Option<QueueStorage>, AwaError> {
    if let Some(schema) = QueueStorage::active_schema(pool).await? {
        return QueueStorage::from_existing_schema(schema).map(Some);
    }
    let holds_jobs: bool = sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM awa.jobs_hot) \
             OR EXISTS (SELECT 1 FROM awa.scheduled_jobs)",
    )
    .fetch_one(pool)
    .await
    .map_err(map_sqlx_error)?;
    if holds_jobs {
        return Err(AwaError::Validation(CANONICAL_REFUSAL.to_string()));
    }
    Ok(None)
}

pub(crate) const CANONICAL_REFUSAL: &str =
    "finding jobs by filter requires an active queue_storage backend; \
     the canonical engine is deprecated (ADR-037)";

/// The count statement, or `None` when no job can match.
async fn statement(
    pool: &PgPool,
    filter: &JobFilter,
    eligible: &[JobState],
    window: Window,
) -> Result<Option<(QueueStorage, Statement)>, AwaError> {
    let Some(store) = active_store(pool).await? else {
        return Ok(None);
    };
    Ok(
        queue_storage_statement(store.schema(), filter, eligible, window)
            .map(|statement| (store, statement)),
    )
}

/// Candidate ids for a windowed read, in window order, with the store to
/// load them from; `None` when no job can match.
async fn candidates(
    pool: &PgPool,
    filter: &JobFilter,
    eligible: &[JobState],
    window: Window,
    timeout: Option<std::time::Duration>,
) -> Result<Option<(QueueStorage, Vec<i64>)>, AwaError> {
    let Some(store) = active_store(pool).await? else {
        return Ok(None);
    };
    if reachable_branches(store.schema(), filter, eligible, Ring::All).is_none() {
        return Ok(None);
    }
    let deadline = timeout.map(|timeout| std::time::Instant::now() + timeout);
    let results = read_until_untruncated(|guard| {
        let timeout =
            deadline.map(|deadline| deadline.saturating_duration_since(std::time::Instant::now()));
        fetch_phases(pool, &store, filter, eligible, window, timeout, guard)
    })
    .await?;
    let ids = merge_window(results, window);
    Ok(Some((store, ids)))
}

/// Run a windowed read's candidate phases in one `REPEATABLE READ` snapshot, so a job that
/// moves between branches mid-read is still seen in one of them. Rolling
/// back to a savepoint after each phase releases the locks that phase took
/// on its partitions while keeping the snapshot. Also returns whether no ring
/// partition was truncated while the snapshot was in use.
async fn fetch_phases(
    pool: &PgPool,
    store: &QueueStorage,
    filter: &JobFilter,
    eligible: &[JobState],
    window: Window,
    timeout: Option<std::time::Duration>,
    guard: TruncationGuard,
) -> Result<(Vec<Vec<i64>>, bool), AwaError> {
    let schema = store.schema();
    let mut begin_guard = crate::read_transaction::BeginGuard::acquire(pool)
        .await
        .map_err(map_sqlx_error)?;
    let started = std::time::Instant::now();
    let gate = PruneGate::for_timeout(timeout);
    let snapshot = GuardedSnapshot::before_begin(&mut begin_guard.connection, schema, guard, gate)
        .await
        .map_err(map_sqlx_error)?;
    let mut tx = sqlx::Connection::begin_with(
        &mut *begin_guard.connection,
        "BEGIN ISOLATION LEVEL REPEATABLE READ, READ ONLY",
    )
    .await
    .map_err(map_sqlx_error)?;
    begin_guard.begin_pending = false;
    plan_reads(&mut tx, false).await?;
    if let Some(timeout) = timeout {
        set_statement_timeout(&mut tx, timeout.saturating_sub(started.elapsed())).await?;
    }
    snapshot
        .after_begin(tx.as_mut(), schema)
        .await
        .map_err(map_sqlx_error)?;
    let reachable = reachable_branches(schema, filter, eligible, Ring::Slot(0))
        .map(|(_, branches)| branches)
        .unwrap_or_default();
    let heads = if reachable.iter().any(Branch::reads_cursors) {
        claim_heads(&mut tx, schema).await.map_err(map_sqlx_error)?
    } else {
        ClaimHeads::default()
    };
    snapshot
        .enter_gate(tx.as_mut(), schema)
        .await
        .map_err(map_sqlx_error)?;
    let slots = if reachable.iter().any(|branch| branch.in_ring) {
        crate::admin::queue_storage_ready_slots(tx.as_mut(), schema).await?
    } else {
        Vec::new()
    };
    let open = if reachable.iter().any(Branch::reads_open_claims) {
        crate::admin::queue_storage_open_claims(&mut tx, store).await?
    } else {
        OpenClaims::default()
    };
    let phases = queue_storage_phases(schema, filter, eligible, window, &slots);
    sqlx::query("SAVEPOINT awa_job_query_phase")
        .execute(tx.as_mut())
        .await
        .map_err(map_sqlx_error)?;
    let mut results = Vec::with_capacity(phases.len());
    for phase in &phases {
        // A slot's statement names its partitions, so it runs unprepared
        // rather than staying in a pooled connection's statement cache.
        results.push(
            with_captured(phase, &heads, &open)
                .query_scalar()
                .persistent(phase.slot.is_none())
                .fetch_all(tx.as_mut())
                .await
                .map_err(map_sqlx_error)?,
        );
        sqlx::query("ROLLBACK TO SAVEPOINT awa_job_query_phase")
            .execute(tx.as_mut())
            .await
            .map_err(map_sqlx_error)?;
    }
    tx.commit().await.map_err(map_sqlx_error)?;
    let untruncated = snapshot
        .untruncated(&mut begin_guard.connection, schema)
        .await
        .map_err(map_sqlx_error)?;
    drop(begin_guard);
    Ok((results, untruncated))
}

/// Run a count statement. Interactive reads pass the time left in their
/// [`ReadBudget`]; a batch operation's preview count passes `None`.
async fn fetch_scalars(
    pool: &PgPool,
    schema: &str,
    statement: Statement,
    timeout: Option<std::time::Duration>,
) -> Result<Vec<i64>, AwaError> {
    let mut begin_guard = crate::read_transaction::BeginGuard::acquire(pool)
        .await
        .map_err(map_sqlx_error)?;
    let started = std::time::Instant::now();
    let gate = PruneGate::for_timeout(timeout);
    gate.wait(&mut begin_guard.connection, schema)
        .await
        .map_err(map_sqlx_error)?;
    // The statement locks its partitions before it takes a READ COMMITTED
    // snapshot, so no truncation can fall between the two.
    let mut tx = sqlx::Connection::begin_with(
        &mut *begin_guard.connection,
        "BEGIN ISOLATION LEVEL READ COMMITTED",
    )
    .await
    .map_err(map_sqlx_error)?;
    begin_guard.begin_pending = false;
    plan_reads(&mut tx, false).await?;
    if let Some(timeout) = timeout {
        set_statement_timeout(&mut tx, timeout.saturating_sub(started.elapsed())).await?;
    }
    gate.enter(tx.as_mut(), schema)
        .await
        .map_err(map_sqlx_error)?;
    let rows = statement
        .query_scalar()
        .fetch_all(tx.as_mut())
        .await
        .map_err(map_sqlx_error)?;
    tx.commit().await.map_err(map_sqlx_error)?;
    drop(begin_guard);
    Ok(rows)
}

/// Cap each statement for the rest of `tx`.
pub(crate) async fn set_statement_timeout(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    timeout: std::time::Duration,
) -> Result<(), AwaError> {
    sqlx::query(audited_sql(format!(
        "SET LOCAL statement_timeout = '{}ms'",
        timeout.as_millis().max(1)
    )))
    .execute(tx.as_mut())
    .await
    .map_err(map_sqlx_error)?;
    Ok(())
}

/// Settings for the filter and loader reads, for the rest of `tx`.
///
/// - No JIT. These plans are many cheap index probes whose estimated cost
///   can still cross the JIT threshold; compiling them takes about a second
///   and saves nothing.
/// - With `generic`, a prepared statement's first plan is kept for every
///   later call on the connection. Postgres otherwise keeps planning a
///   statement over partitioned tables afresh, because the generic plan
///   prices every partition that runtime pruning will skip.
pub(crate) async fn plan_reads(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    generic: bool,
) -> Result<(), AwaError> {
    sqlx::query("SET LOCAL jit = off")
        .execute(tx.as_mut())
        .await
        .map_err(map_sqlx_error)?;
    if generic {
        sqlx::query("SET LOCAL plan_cache_mode = force_generic_plan")
            .execute(tx.as_mut())
            .await
            .map_err(map_sqlx_error)?;
    }
    Ok(())
}

/// How long one interactive filtered read may run, from its first candidate
/// query to its last loaded row.
pub(crate) const READ_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);

/// One interactive read's share of [`READ_TIMEOUT`]. Every candidate pass and
/// load takes the time that is left as its statement timeout, so repeated
/// passes cannot each spend the whole allowance.
pub(crate) struct ReadBudget {
    deadline: tokio::time::Instant,
}

impl ReadBudget {
    pub(crate) fn start() -> Self {
        Self {
            deadline: tokio::time::Instant::now() + READ_TIMEOUT,
        }
    }

    pub(crate) fn remaining(&self) -> Result<std::time::Duration, AwaError> {
        let left = self
            .deadline
            .saturating_duration_since(tokio::time::Instant::now());
        if left.is_zero() {
            return Err(over_budget());
        }
        Ok(left)
    }

    /// Run `read` within the budget. Statement timeouts end the SQL; this
    /// also bounds the time spent waiting for a pool connection.
    pub(crate) async fn run<T>(
        &self,
        read: impl std::future::Future<Output = Result<T, AwaError>>,
    ) -> Result<T, AwaError> {
        // A little past the deadline, so Postgres cancels a running statement
        // itself rather than the connection being dropped mid-query.
        let backstop = self.deadline + std::time::Duration::from_secs(1);
        match tokio::time::timeout_at(backstop, read).await {
            Ok(Err(err)) if err.is_statement_timeout() => Err(over_budget()),
            Ok(result) => result,
            Err(_) => Err(over_budget()),
        }
    }
}

fn over_budget() -> AwaError {
    AwaError::Validation(format!(
        "finding jobs took longer than {}s; narrow the filter",
        READ_TIMEOUT.as_secs()
    ))
}

/// Load the current rows of `ids`, in that order, each with whether it is
/// dead-lettered.
async fn load(
    pool: &PgPool,
    store: &QueueStorage,
    ids: &[i64],
    errors: ErrorHistory,
    timeout: std::time::Duration,
) -> Result<Vec<(JobRow, bool)>, AwaError> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    store
        .load_jobs_without_output(pool, ids, errors, Some(timeout))
        .await
}

/// Jobs in `filter`'s population that `eligible` allows, in `window` order:
/// candidates from SQL, loaded in batches and re-checked against their
/// current rows, reading further while the page is short.
pub(crate) async fn find(
    pool: &PgPool,
    filter: &JobFilter,
    eligible: &[JobState],
    window: Window,
    errors: ErrorHistory,
) -> Result<Vec<JobRow>, AwaError> {
    let budget = ReadBudget::start();
    budget
        .run(find_within(pool, filter, eligible, window, errors, &budget))
        .await
}

async fn find_within(
    pool: &PgPool,
    filter: &JobFilter,
    eligible: &[JobState],
    window: Window,
    errors: ErrorHistory,
    budget: &ReadBudget,
) -> Result<Vec<JobRow>, AwaError> {
    let limit = match window {
        Window::NewestFirst { limit, .. } | Window::OldestFirst { limit, .. } => limit,
        Window::Unbounded { .. } => {
            return Err(AwaError::Validation(
                "an unbounded window can only be counted".to_string(),
            ))
        }
    };
    let effective = filter.effective_states(eligible);
    // Over-fetch so a page usually fills in one round even when some
    // candidates turn out to have moved on.
    let fetch = (limit * 2).clamp(limit, limit + 200);
    let mut cursor = window;
    let mut jobs = Vec::new();
    // Each round moves the cursor past the ids it read, and the read budget
    // ends a long run of stale candidates with an error. A fixed round limit
    // would instead return a short page while matches remain, which a caller
    // paging until a short page would take for the end.
    loop {
        let cursor_window = match cursor {
            Window::NewestFirst { before_id, .. } => Window::NewestFirst {
                before_id,
                limit: fetch,
            },
            Window::OldestFirst {
                after_id, max_id, ..
            } => Window::OldestFirst {
                after_id,
                max_id,
                limit: fetch,
            },
            Window::Unbounded { .. } => unreachable!("rejected above"),
        };
        let Some((store, ids)) = candidates(
            pool,
            filter,
            eligible,
            cursor_window,
            Some(budget.remaining()?),
        )
        .await?
        else {
            return Ok(Vec::new());
        };
        let exhausted = (ids.len() as i64) < fetch;
        let loaded = load(pool, &store, &ids, errors, budget.remaining()?).await?;
        let reasons = dlq_reasons(pool, filter, &loaded, budget).await?;
        for (job, dead_lettered) in loaded {
            if effective.contains(&job.state)
                && filter.matches(&job, dead_lettered)
                && filter.matches_dlq_reason(reasons.get(&job.id).map(String::as_str))
            {
                jobs.push(job);
                if jobs.len() as i64 >= limit {
                    return Ok(jobs);
                }
            }
        }
        let Some(&last) = ids.last() else {
            return Ok(jobs);
        };
        if exhausted {
            return Ok(jobs);
        }
        cursor = match cursor {
            Window::NewestFirst { limit, .. } => Window::NewestFirst {
                before_id: Some(last),
                limit,
            },
            Window::OldestFirst { max_id, limit, .. } => Window::OldestFirst {
                after_id: last,
                max_id,
                limit,
            },
            Window::Unbounded { .. } => unreachable!("rejected above"),
        };
    }
}

/// The DLQ reasons of the dead-lettered jobs among `loaded`, read only
/// when `filter` names a reason: a job row does not carry one.
async fn dlq_reasons(
    pool: &PgPool,
    filter: &JobFilter,
    loaded: &[(JobRow, bool)],
    budget: &ReadBudget,
) -> Result<std::collections::HashMap<i64, String>, AwaError> {
    if filter.dlq_reason.is_none() {
        return Ok(Default::default());
    }
    let ids: Vec<i64> = loaded
        .iter()
        .filter(|(_, dead_lettered)| *dead_lettered)
        .map(|(job, _)| job.id)
        .collect();
    budget.remaining()?;
    Ok(crate::dlq::dlq_metadata_for(pool, &ids)
        .await?
        .into_iter()
        .map(|(id, metadata)| (id, metadata.reason))
        .collect())
}

/// How many jobs `filter` selects among `eligible` states, counted in SQL
/// over candidates. With a `cap`, counting stops past it. Advisory for jobs
/// whose claim is in flight.
pub(crate) async fn count(
    pool: &PgPool,
    filter: &JobFilter,
    eligible: &[JobState],
    cap: Option<i64>,
) -> Result<JobCount, AwaError> {
    let budget = ReadBudget::start();
    budget
        .run(count_within(pool, filter, eligible, cap, &budget))
        .await
}

async fn count_within(
    pool: &PgPool,
    filter: &JobFilter,
    eligible: &[JobState],
    cap: Option<i64>,
    budget: &ReadBudget,
) -> Result<JobCount, AwaError> {
    let Some((store, statement)) =
        statement(pool, filter, eligible, Window::Unbounded { cap }).await?
    else {
        return Ok(JobCount::Exact(0));
    };
    let n = fetch_scalars(pool, store.schema(), statement, Some(budget.remaining()?))
        .await?
        .first()
        .copied()
        .unwrap_or(0);
    Ok(match cap {
        Some(cap) if n > cap => JobCount::AtLeast(cap),
        _ => JobCount::Exact(n),
    })
}

/// The largest candidate id `filter` selects among `eligible`, the upper
/// bound a batch scan freezes.
pub(crate) async fn max_id(
    pool: &PgPool,
    filter: &JobFilter,
    eligible: &[JobState],
) -> Result<Option<i64>, AwaError> {
    let window = Window::NewestFirst {
        before_id: None,
        limit: 1,
    };
    Ok(candidates(pool, filter, eligible, window, None)
        .await?
        .and_then(|(_, ids)| ids.first().copied()))
}

/// Candidate ids for a batch scan's next chunk, oldest first. The runner
/// re-checks each job when it applies the operation, so stale candidates
/// are counted as skipped there.
pub(crate) async fn scan_ids(
    pool: &PgPool,
    filter: &JobFilter,
    eligible: &[JobState],
    after_id: i64,
    max_id: i64,
    limit: i64,
) -> Result<Vec<i64>, AwaError> {
    let window = Window::OldestFirst {
        after_id,
        max_id,
        limit,
    };
    Ok(candidates(pool, filter, eligible, window, None)
        .await?
        .map(|(_, ids)| ids)
        .unwrap_or_default())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_spent_budget_stops_the_read_with_a_hint() {
        let spent = ReadBudget {
            deadline: tokio::time::Instant::now(),
        };
        let err = spent.remaining().unwrap_err();
        assert!(err.to_string().contains("narrow the filter"), "{err}");
        // A read that never finishes, such as one waiting on the pool, is
        // cut off at the backstop just past the deadline.
        let err = spent
            .run(std::future::pending::<Result<(), AwaError>>())
            .await
            .unwrap_err();
        assert!(err.to_string().contains("narrow the filter"), "{err}");
    }

    const NEWEST: Window = Window::NewestFirst {
        before_id: None,
        limit: 10,
    };

    /// Every phase of a listing read of two ready slots, joined for
    /// inspection, or `None` when there is none.
    fn sql(filter: &JobFilter, eligible: &[JobState]) -> Option<String> {
        let phases = queue_storage_phases("awa", filter, eligible, NEWEST, &[0, 1000]);
        (!phases.is_empty()).then(|| {
            phases
                .into_iter()
                .map(|phase| phase.statement.sql)
                .collect::<Vec<_>>()
                .join(" UNION ALL ")
        })
    }

    /// A statement that names a ring's parent locks every slot, which holds
    /// back prune for as long as the statement runs.
    #[test]
    fn a_phase_names_one_slots_partitions() {
        for filter in [JobFilter::new(), JobFilter::new().tag("t")] {
            for phase in queue_storage_phases("awa", &filter, &ALL_STATES, NEWEST, &[0, 1000]) {
                let sql = &phase.statement.sql;
                for table in [
                    "ready_entries",
                    "ready_tombstones",
                    "done_entries",
                    "receipt_completion_batches",
                    "receipt_completion_tombstones",
                ] {
                    let named = sql.matches(table).count();
                    let own = phase
                        .slot
                        .map_or(0, |slot| sql.matches(&format!("{table}_{slot} ")).count());
                    assert_eq!(named, own, "{table} in {sql}");
                }
                for table in ["lease_claims", "lease_claim_batches"] {
                    assert!(!sql.contains(table), "{sql}");
                }
            }
        }
    }

    #[test]
    fn phases_merge_into_one_window() {
        let phases = vec![vec![9, 7, 3], vec![8, 7], vec![], vec![10, 2]];
        let newest = Window::NewestFirst {
            before_id: None,
            limit: 4,
        };
        assert_eq!(merge_window(phases.clone(), newest), vec![10, 9, 8, 7]);
        let oldest = Window::OldestFirst {
            after_id: 0,
            max_id: 10,
            limit: 3,
        };
        assert_eq!(merge_window(phases, oldest), vec![2, 3, 7]);
    }

    #[test]
    fn only_present_predicates_are_written() {
        let sql = sql(&JobFilter::new(), &ALL_STATES).unwrap();
        assert!(!sql.contains("IS NULL OR"), "{sql}");
        assert!(!sql.contains("kind ="), "{sql}");
        let sql = self::sql(&JobFilter::new().kind("k"), &ALL_STATES).unwrap();
        assert!(sql.contains("r.kind = $"), "{sql}");
    }

    #[test]
    fn states_prune_branches() {
        let failed = sql(&JobFilter::new().state(JobState::Failed), &ALL_STATES).unwrap();
        assert!(!failed.contains("deferred_jobs AS d"), "{failed}");
        assert!(!failed.contains("claim_cursors"), "{failed}");
        assert!(failed.contains("dlq_entries AS q"), "{failed}");
        let batch = sql(
            &JobFilter::new(),
            &[JobState::Available, JobState::Scheduled],
        )
        .unwrap();
        assert!(!batch.contains("AS d LEFT"), "{batch}");
        assert!(!batch.contains("dlq_entries AS q"), "{batch}");
        assert!(sql(
            &JobFilter::new().state(JobState::Running),
            &[JobState::Available]
        )
        .is_none());
    }

    #[test]
    fn tag_filters_read_indexed_payloads_and_skip_compact_completions() {
        let sql = sql(&JobFilter::new().tag("order:1"), &ALL_STATES).unwrap();
        assert!(!sql.contains("receipt_completion_batches"), "{sql}");
        assert!(sql.contains("dp.payload IS NULL"), "{sql}");
        assert!(sql.contains("d.payload IS NOT NULL"), "{sql}");
        assert!(
            sql.contains("(r.payload -> 'tags') <> '[]'::jsonb"),
            "{sql}"
        );
    }

    #[test]
    fn tagged_available_rows_are_found_by_the_tag_index() {
        let tagged = sql(
            &JobFilter::new().tag("order:1").state(JobState::Available),
            &ALL_STATES,
        )
        .unwrap();
        assert!(
            tagged.contains("ready_entries_0 AS r JOIN claim_cursors"),
            "{tagged}"
        );
        assert!(!tagged.contains("CROSS JOIN LATERAL"), "{tagged}");
        let untagged = sql(&JobFilter::new().state(JobState::Available), &ALL_STATES).unwrap();
        assert!(
            untagged.contains("claim_cursors AS cc CROSS JOIN"),
            "{untagged}"
        );
    }

    #[test]
    fn dead_lettered_selects_only_the_dlq() {
        let sql = sql(&JobFilter::new().dead_lettered(true), &ALL_STATES).unwrap();
        assert!(sql.contains("dlq_entries AS q"), "{sql}");
        assert!(!sql.contains("done_entries"), "{sql}");
        let none = self::sql(&JobFilter::new().dead_lettered(false), &ALL_STATES).unwrap();
        assert!(!none.contains("dlq_entries AS q"), "{none}");
    }

    #[test]
    fn a_dlq_reason_reads_only_the_dlq_and_its_reason_column() {
        let sql = sql(&JobFilter::new().dlq_reason("bad input"), &ALL_STATES).unwrap();
        assert!(sql.contains("q.dlq_reason = $"), "{sql}");
        assert!(!sql.contains("done_entries"), "{sql}");
        assert!(!sql.contains("claim_cursors"), "{sql}");
        assert!(self::sql(
            &JobFilter::new()
                .dlq_reason("bad input")
                .dead_lettered(false),
            &ALL_STATES
        )
        .is_none());
        assert!(self::sql(
            &JobFilter::new().dlq_reason("bad input"),
            &[JobState::Available, JobState::Scheduled]
        )
        .is_none());
        let predicate = dlq_predicate(&JobFilter::new().dlq_reason("bad input")).unwrap();
        assert_eq!(predicate.conditions, vec!["dlq_reason = $1".to_string()]);
    }

    #[test]
    fn a_cron_name_reads_job_metadata_in_every_branch() {
        let sql = sql(&JobFilter::new().cron_name("nightly"), &ALL_STATES).unwrap();
        assert!(
            sql.contains("(r.payload -> 'metadata' ->> 'cron_name') = $"),
            "{sql}"
        );
        assert!(
            sql.contains("(d.payload -> 'metadata' ->> 'cron_name') = $"),
            "{sql}"
        );
        assert!(
            sql.contains(
                "COALESCE((d.payload -> 'metadata' ->> 'cron_name'), \
                 (r.payload -> 'metadata' ->> 'cron_name')) = $"
            ),
            "{sql}"
        );
        assert!(!sql.contains("receipt_completion_batches"), "{sql}");
        let predicate = dlq_predicate(&JobFilter::new().cron_name("nightly")).unwrap();
        assert_eq!(
            predicate.conditions,
            vec!["(payload -> 'metadata' ->> 'cron_name') = $1".to_string()]
        );
    }
}
