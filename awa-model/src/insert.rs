use crate::error::{map_sqlx_error, AwaError};
use crate::isolation::BeginReadCommitted;
use crate::job::{InsertOpts, InsertParams, JobRow, JobState};
use crate::queue_storage::ordering_key_hash64;
use crate::unique::compute_unique_key;
use crate::JobArgs;
use chrono::{Datelike, SubsecRound};
use sqlx::postgres::PgConnection;
use sqlx::{PgExecutor, PgPool};
use std::collections::HashSet;

// ── Lane lock order ─────────────────────────────────────────────────────
//
// On queue storage every available-state insert holds a transaction-scoped
// advisory lock on its `(queue, priority, enqueue_shard)` lane until the
// enclosing transaction ends, so two transactions that enqueue into the same
// lanes in opposite orders can deadlock. Every multi-row enqueue therefore
// takes its lane locks in one canonical order: `(queue, priority, shard)`
// ascending, queues compared bytewise (`COLLATE "C"`, the order of Rust's
// `str`). `QueueStorage` batch enqueues group rows in a `BTreeMap` keyed that
// way.
//
// `insert_many`, `insert_many_copy` and `insert_many_skip_unique_conflicts` use
// `awa.insert_jobs_compat_batch` (migration v055), which does the
// lane-independent work first (job ids, unique claims, payloads) and then registers and reserves its lanes one at a time in
// canonical order. Each lane's lock is taken when the batch reaches that
// lane rather than at the batch's first ready row, and like every enqueue
// lock it is held until the transaction ends. From migration v057, while it
// holds claims or lanes it waits at most 500 ms (or half of its session's
// `deadlock_timeout`, if lower) for another; a longer wait releases them all
// and retries, so a per-row producer that holds a lane and waits for one of
// the batch's keys usually proceeds instead of deadlocking with it. After 2 s
// of retries it makes one last attempt with ordinary lock waits.
//
// `insert_many_copy` falls back to inserting row by row when the batch function
// is missing or may not be executed: rows are sorted by the same key, stably,
// before they reach `awa.insert_job_compat`, and returned in input order. Both
// paths take the same lane lock, so producers on either, and older binaries,
// share a lane without reordering it.
//
// `awa.insert_job_compat` claims a row's unique key and then reserves its
// lane. The row-by-row fallback takes every key its rows claim before the first
// row, in key order, like the batch function and the `QueueStorage` enqueue
// paths, and skips the rows whose key was held at that point instead of trying
// them. It therefore never waits for a key while it holds a lane: a holder that
// released the key later could otherwise let a fresh enqueue take it and wait
// for the batch's lane.
//
// The shard is derived as `insert_job_compat` derives it: rows with an
// ordering key use `ordering_key_hash64 % enqueue_shards`, other rows
// `pg_backend_pid() % enqueue_shards`, with `enqueue_shards` read from
// `awa.queue_meta` (default 1).
//
// A transaction that enqueues with separate statements takes its locks in
// statement order and is not covered; it must enqueue lanes in canonical order
// itself, or enqueue them with one batch call.

const COPY_NULL_SENTINEL: &str = "__AWA_NULL__";
const INSERT_COMPAT_SQL: &str = r#"
    SELECT *
    FROM awa.insert_job_compat(
        $1,
        $2,
        $3,
        $4::awa.job_state,
        $5,
        $6,
        $7,
        $8,
        $9,
        $10,
        $11::text::bit(8),
        $12
    )
"#;

/// Canonical SQL for inserting one prepared Awa job through a Postgres driver.
///
/// This statement accepts simple driver-friendly bind values for the custom
/// Awa enum and bitmask columns:
///
/// - `$4`: state as text, cast to `awa.job_state`
/// - `$11`: unique states as a text bit-string, cast to `bit(8)`
///
/// `state::text AS state_str` is included for drivers that cannot decode the
/// custom enum directly. SQLx callers can ignore the extra column.
pub(crate) const POSTGRES_INSERT_JOB_SQL: &str = r#"
    SELECT *, state::text AS state_str
    FROM awa.insert_job_compat(
        $1,
        $2,
        $3,
        $4::text::awa.job_state,
        $5::smallint,
        $6::smallint,
        $7,
        $8,
        $9::text[],
        $10,
        $11::text::bit(8),
        $12
    )
"#;

// ── Shared insert preparation ───────────────────────────────────────────
//
// Single source of truth for computing all derived insert values:
// kind, serialized args, null-byte validation, state, unique_key,
// unique_states. Used by:
// - insert_with (single sqlx insert)
// - precompute_row_values (batch insert_many / insert_many_copy)
// - bridge adapters (tokio-postgres, etc.)

/// Reject JSON values containing null bytes (`\u0000`), which Postgres
/// JSONB does not support. Produces a clear validation error instead of
/// an opaque database error.
pub(crate) fn reject_null_bytes(value: &serde_json::Value) -> Result<(), AwaError> {
    match value {
        serde_json::Value::String(s) if s.contains('\0') => Err(AwaError::Validation(
            "job args/metadata must not contain null bytes (\\u0000): Postgres JSONB does not support them".into(),
        )),
        serde_json::Value::Array(arr) => {
            for v in arr {
                reject_null_bytes(v)?;
            }
            Ok(())
        }
        serde_json::Value::Object(map) => {
            for (k, v) in map {
                if k.contains('\0') {
                    return Err(AwaError::Validation(
                        "job args/metadata keys must not contain null bytes (\\u0000)".into(),
                    ));
                }
                reject_null_bytes(v)?;
            }
            Ok(())
        }
        _ => Ok(()),
    }
}

/// The most levels of arrays and objects a job's args or metadata may nest.
///
/// PostgreSQL stores deeper JSON, but workers can't read it back: `serde_json`
/// stops at 128 levels, and some reads nest the value in a few of their own. A
/// job that can't be read fails every claim that includes it, and so stops its
/// queue.
pub const MAX_JSON_DEPTH: usize = 100;

pub(crate) fn nests_deeper_than(value: &serde_json::Value, levels: usize) -> bool {
    let mut children: Box<dyn Iterator<Item = &serde_json::Value>> = match value {
        serde_json::Value::Array(items) => Box::new(items.iter()),
        serde_json::Value::Object(map) => Box::new(map.values()),
        _ => return false,
    };
    levels == 0 || children.any(|child| nests_deeper_than(child, levels - 1))
}

/// Refuse JSON that PostgreSQL can't store or a worker can't read back.
/// `what` names the value in the error.
#[doc(hidden)]
pub fn check_storable_json(what: &str, value: &serde_json::Value) -> Result<(), AwaError> {
    if nests_deeper_than(value, MAX_JSON_DEPTH) {
        return Err(AwaError::Validation(format!(
            "{what} must not nest arrays and objects more than {MAX_JSON_DEPTH} levels deep"
        )));
    }
    reject_null_bytes(value)
}

/// The limits every job is held to, whichever way it is inserted.
/// `awa.insert_job_compat` enforces the same ones, but the direct
/// queue-storage inserts don't go through it.
pub(crate) fn check_job_fields(
    kind: &str,
    queue: &str,
    args: &serde_json::Value,
    priority: i16,
    max_attempts: i16,
    metadata: &serde_json::Value,
    tags: &[String],
) -> Result<(), AwaError> {
    let refuse = |message: String| Err(AwaError::Validation(message));
    for (what, name) in [("job kind", kind), ("queue name", queue)] {
        let length = name.chars().count();
        if length > 200 {
            return refuse(format!(
                "{what} must be at most 200 characters, got {length}"
            ));
        }
        if name.contains('\0') {
            return refuse(format!("{what} must not contain null bytes"));
        }
    }
    if !(1..=4).contains(&priority) {
        return refuse(format!("priority must be between 1 and 4, got {priority}"));
    }
    if !(1..=1000).contains(&max_attempts) {
        return refuse(format!(
            "max_attempts must be between 1 and 1000, got {max_attempts}"
        ));
    }
    if tags.len() > 20 {
        return refuse(format!(
            "a job must have at most 20 tags, got {}",
            tags.len()
        ));
    }
    if tags.iter().any(|tag| tag.contains('\0')) {
        return refuse("job tags must not contain null bytes".into());
    }
    if !metadata.is_object() {
        return refuse("job metadata must be a JSON object".into());
    }
    check_storable_json("job args", args)?;
    check_storable_json("job metadata", metadata)
}

/// `run_at` as PostgreSQL stores it, to the microsecond. Rounding down keeps
/// the latest time chrono can hold readable. PostgreSQL's timestamps start in
/// 4713 BC.
fn storable_run_at(
    run_at: chrono::DateTime<chrono::Utc>,
) -> Result<chrono::DateTime<chrono::Utc>, AwaError> {
    if run_at.year() < -4711 {
        return Err(AwaError::Validation(format!(
            "run_at {run_at} is before the earliest time PostgreSQL can store"
        )));
    }
    Ok(run_at.trunc_subsecs(6))
}

/// Pre-computed values for a single job row, ready to bind into any driver.
///
/// External adapters should construct this with [`prepare_job_insert`] or
/// [`prepare_raw_job_insert`], then bind values to
/// [`crate::adapter::postgres::INSERT_JOB_SQL`] in the getter order below.
#[derive(Debug, Clone)]
pub struct PreparedJobInsert {
    pub(crate) kind: String,
    pub(crate) queue: String,
    pub(crate) args: serde_json::Value,
    pub(crate) state: JobState,
    pub(crate) priority: i16,
    pub(crate) max_attempts: i16,
    pub(crate) run_at: Option<chrono::DateTime<chrono::Utc>>,
    pub(crate) metadata: serde_json::Value,
    pub(crate) tags: Vec<String>,
    pub(crate) unique_key: Option<Vec<u8>>,
    pub(crate) unique_states: Option<String>,
    pub(crate) ordering_key: Option<Vec<u8>>,
}

pub(crate) type PreparedRow = PreparedJobInsert;

impl PreparedJobInsert {
    /// Job kind string.
    pub fn kind(&self) -> &str {
        &self.kind
    }

    /// Queue name.
    pub fn queue(&self) -> &str {
        &self.queue
    }

    /// Serialized job arguments.
    pub fn args(&self) -> &serde_json::Value {
        &self.args
    }

    /// Initial job state.
    pub fn state(&self) -> JobState {
        self.state
    }

    /// Initial job state as the canonical Postgres enum text value.
    pub fn state_db_str(&self) -> &'static str {
        self.state.as_str()
    }

    /// Initial priority.
    pub fn priority(&self) -> i16 {
        self.priority
    }

    /// Maximum attempts.
    pub fn max_attempts(&self) -> i16 {
        self.max_attempts
    }

    /// Optional scheduled run time.
    pub fn run_at(&self) -> Option<chrono::DateTime<chrono::Utc>> {
        self.run_at
    }

    /// Job metadata JSON.
    pub fn metadata(&self) -> &serde_json::Value {
        &self.metadata
    }

    /// Job tags.
    pub fn tags(&self) -> &[String] {
        &self.tags
    }

    /// Precomputed unique key bytes.
    pub fn unique_key(&self) -> Option<&[u8]> {
        self.unique_key.as_deref()
    }

    /// Precomputed unique-state bit mask as a Postgres `bit(8)` text value.
    pub fn unique_states_bit_string(&self) -> Option<&str> {
        self.unique_states.as_deref()
    }

    /// Optional ordering key used by sharded queue storage.
    pub fn ordering_key(&self) -> Option<&[u8]> {
        self.ordering_key.as_deref()
    }
}

/// Compute unique_key and unique_states from opts.
fn compute_unique_fields(
    kind: &str,
    args: &serde_json::Value,
    opts: &InsertOpts,
) -> (Option<Vec<u8>>, Option<String>) {
    let unique_key = opts.unique.as_ref().map(|u| {
        compute_unique_key(
            kind,
            if u.by_queue { Some(&opts.queue) } else { None },
            if u.by_args { Some(args) } else { None },
            u.by_period,
        )
    });

    let unique_states = opts.unique.as_ref().map(|u| {
        // Build a bit string where PG bit position N (leftmost = 0) corresponds
        // to Rust bit N (least-significant = 0). PostgreSQL's get_bit(bitmask, N)
        // reads from the left, so we place Rust bit 0 at the leftmost position.
        let mut bit_string = String::with_capacity(8);
        for bit_position in 0..8 {
            if u.states & (1 << bit_position) != 0 {
                bit_string.push('1');
            } else {
                bit_string.push('0');
            }
        }
        bit_string
    });

    (unique_key, unique_states)
}

/// Prepare a single job insert from typed job args and options.
///
/// This is the stable preparation entry point for external adapters. It
/// performs the same validation and derived-field computation as
/// [`insert_with`].
pub fn prepare_job_insert(
    args: &impl JobArgs,
    opts: InsertOpts,
) -> Result<PreparedJobInsert, AwaError> {
    let kind = args.kind_str().to_string();
    let args_value = args.to_args()?;
    prepare_raw_job_insert(kind, args_value, opts)
}

/// Prepare a single job insert from raw kind, JSON args, and options.
///
/// Use this when building adapters for dynamic producers that do not have a
/// Rust [`JobArgs`] implementation.
///
/// Returns [`AwaError::Validation`] for a job outside awa's limits: priority 1
/// to 4, `max_attempts` 1 to 1000, at most 20 tags, kind and queue up to 200
/// characters, metadata a JSON object, and args and metadata at most
/// [`MAX_JSON_DEPTH`] levels deep. Null metadata counts as an empty object.
pub fn prepare_raw_job_insert(
    kind: impl Into<String>,
    args: impl Into<serde_json::Value>,
    mut opts: InsertOpts,
) -> Result<PreparedJobInsert, AwaError> {
    let kind = kind.into();
    let args = args.into();
    if opts.metadata.is_null() {
        opts.metadata = serde_json::json!({});
    }
    check_job_fields(
        &kind,
        &opts.queue,
        &args,
        opts.priority,
        opts.max_attempts,
        &opts.metadata,
        &opts.tags,
    )?;
    opts.run_at = opts.run_at.map(storable_run_at).transpose()?;
    crate::trace::inject_traceparent(&mut opts.metadata);

    let state = if opts.run_at.is_some() {
        JobState::Scheduled
    } else {
        JobState::Available
    };

    let (unique_key, unique_states) = compute_unique_fields(&kind, &args, &opts);

    Ok(PreparedJobInsert {
        kind,
        queue: opts.queue,
        args,
        state,
        priority: opts.priority,
        max_attempts: opts.max_attempts,
        run_at: opts.run_at,
        metadata: opts.metadata,
        tags: opts.tags,
        unique_key,
        unique_states,
        ordering_key: opts.ordering_key,
    })
}

/// Prepare a single row from typed job args and options.
pub(crate) fn prepare_row(args: &impl JobArgs, opts: InsertOpts) -> Result<PreparedRow, AwaError> {
    prepare_job_insert(args, opts)
}

/// Prepare a single row from raw kind, JSON args, and options.
pub(crate) fn prepare_row_raw(
    kind: String,
    args: serde_json::Value,
    opts: InsertOpts,
) -> Result<PreparedRow, AwaError> {
    prepare_raw_job_insert(kind, args, opts)
}

// ── sqlx insert functions ───────────────────────────────────────────────

/// Insert a job with default options.
pub async fn insert<'e, E>(executor: E, args: &impl JobArgs) -> Result<JobRow, AwaError>
where
    E: PgExecutor<'e>,
{
    insert_with(executor, args, InsertOpts::default()).await
}

/// Insert a job with custom options.
#[tracing::instrument(
    skip(executor, args),
    fields(
        job.kind = args.kind_str(),
        job.queue = %opts.queue,
        otel.name = %format!("send {}", opts.queue),
        otel.kind = "producer",
        messaging.system = "awa",
        messaging.destination.name = %opts.queue,
        messaging.operation.r#type = "send",
    )
)]
pub async fn insert_with<'e, E>(
    executor: E,
    args: &impl JobArgs,
    opts: InsertOpts,
) -> Result<JobRow, AwaError>
where
    E: PgExecutor<'e>,
{
    let row = prepare_row(args, opts)?;
    execute_prepared(executor, &row).await
}

/// Insert a job prepared by [`prepare_job_insert`] or [`prepare_raw_job_insert`].
///
/// Preparing ahead of the insert fixes the unique key (including its
/// `by_period` bucket) and the captured trace context at preparation time,
/// which suits callers that build the row in one place and insert it later,
/// in another transaction.
#[tracing::instrument(
    skip(executor, row),
    fields(
        job.kind = row.kind(),
        job.queue = row.queue(),
        otel.name = %format!("send {}", row.queue()),
        otel.kind = "producer",
        messaging.system = "awa",
        messaging.destination.name = row.queue(),
        messaging.operation.r#type = "send",
    )
)]
pub async fn insert_prepared<'e, E>(
    executor: E,
    row: &PreparedJobInsert,
) -> Result<JobRow, AwaError>
where
    E: PgExecutor<'e>,
{
    execute_prepared(executor, row).await
}

async fn execute_prepared<'e, E>(executor: E, row: &PreparedJobInsert) -> Result<JobRow, AwaError>
where
    E: PgExecutor<'e>,
{
    sqlx::query_as::<_, JobRow>(INSERT_COMPAT_SQL)
        .bind(&row.kind)
        .bind(&row.queue)
        .bind(&row.args)
        .bind(row.state)
        .bind(row.priority)
        .bind(row.max_attempts)
        .bind(row.run_at)
        .bind(&row.metadata)
        .bind(&row.tags)
        .bind(&row.unique_key)
        .bind(&row.unique_states)
        .bind(&row.ordering_key)
        .fetch_one(executor)
        .await
        .map_err(map_sqlx_error)
}

/// Pre-compute all row values including unique keys from InsertParams.
fn precompute_rows(jobs: &[InsertParams]) -> Result<Vec<PreparedRow>, AwaError> {
    jobs.iter()
        .map(|job| prepare_row_raw(job.kind.clone(), job.args.clone(), job.opts.clone()))
        .collect()
}

/// [`ordering_key_hash64`] of a row's ordering key as decimal text, the form
/// the batch statements cast to `numeric` to derive the row's shard.
fn ordering_hash_text(row: &PreparedRow) -> Option<String> {
    row.ordering_key
        .as_deref()
        .map(|key| ordering_key_hash64(key).to_string())
}

/// Insert multiple jobs in a single statement.
///
/// Supports uniqueness constraints — jobs with `unique` opts will have their
/// `unique_key` and `unique_states` computed and included. A job whose unique
/// key is already claimed fails the whole batch with a unique violation
/// (SQLSTATE `23505`, as [`AwaError::Database`]); use
/// [`insert_many_skip_unique_conflicts`] to insert the rest instead.
///
/// Inserts the batch through `awa.insert_jobs_compat_batch` (migration v055,
/// also installed by 0.6.15 and later). On a schema without it, returns
/// [`AwaError::Validation`] asking for `awa migrate`; PostgreSQL has then
/// aborted the caller's transaction, if there is one. [`insert_many_copy`]
/// works on such a schema, one row at a time.
///
/// The whole batch travels in one message, which PostgreSQL limits to 1 GB. A
/// larger batch returns [`AwaError::Validation`] and sends nothing. The server
/// needs 10 to 20 times the payload in memory while the batch runs, so keep it
/// to tens of megabytes, or use [`insert_many_copy`].
#[tracing::instrument(
    skip(executor, jobs),
    fields(
        job.count = jobs.len(),
        otel.name = "send",
        otel.kind = "producer",
        messaging.system = "awa",
        messaging.operation.r#type = "send",
        messaging.batch.message_count = jobs.len(),
    )
)]
pub async fn insert_many<'e, E>(executor: E, jobs: &[InsertParams]) -> Result<Vec<JobRow>, AwaError>
where
    E: PgExecutor<'e>,
{
    if jobs.is_empty() {
        return Ok(Vec::new());
    }

    let rows = precompute_rows(jobs)?;
    insert_batch(executor, &rows, false, "insert_many").await
}

/// `awa.insert_jobs_compat_batch` over parallel column arrays, one element per
/// job. `state` and `unique_states` travel as text and `tags` as one JSON array per
/// job, because sqlx has no array encoding for the enum, the bit string, or a
/// ragged array of arrays. `$12` is each row's [`ordering_key_hash64`] as
/// decimal text (the value exceeds `bigint`); `$13` skips rows whose unique key is
/// already claimed instead of failing the batch. Rows come back in input
/// order; skipped rows are absent.
const INSERT_MANY_BATCH_SQL: &str = r#"
    SELECT *
    FROM awa.insert_jobs_compat_batch(
        $1::text[],
        $2::text[],
        $3::jsonb[],
        $4::text[],
        $5::smallint[],
        $6::smallint[],
        $7::timestamptz[],
        $8::jsonb[],
        $9::jsonb[],
        $10::bytea[],
        $11::text[],
        $12::text[],
        $13
    )
"#;

/// Whether the connected role may call `awa.insert_jobs_compat_batch`,
/// and whether the staging table holds rows.
const BEFORE_STAGED_INSERT_SQL: &str = "SELECT COALESCE(has_function_privilege(to_regprocedure(\
    'awa.insert_jobs_compat_batch(text[],text[],jsonb[],text[],smallint[],smallint[],\
    timestamptz[],jsonb[],jsonb[],bytea[],text[],text[],boolean)'), 'EXECUTE'), FALSE), \
    EXISTS (SELECT 1 FROM pg_temp.awa_copy_staging)";

/// Insert multiple jobs in a single statement, skipping those whose unique key
/// is already claimed.
///
/// Returns the rows that were inserted, in input order; a skipped job has no
/// entry in the result. Jobs without `unique` opts are always inserted. A key
/// repeated inside the batch inserts its first job. Unlike [`insert_many`],
/// which fails the batch with a unique violation, this is what a caller that
/// replays work wants, and it takes each lane lock once for the batch rather
/// than once per job as a row-by-row retry does.
///
/// Requires `awa.insert_jobs_compat_batch` (migration v055, `awa migrate`); on
/// a schema without it, returns [`AwaError::Validation`]. [`insert_many_copy`]
/// skips unique conflicts with or without it, through a connection, and is
/// what Python's `insert_many_copy` calls.
#[tracing::instrument(
    skip(executor, jobs),
    fields(
        job.count = jobs.len(),
        otel.name = "send",
        otel.kind = "producer",
        messaging.system = "awa",
        messaging.operation.r#type = "send",
        messaging.batch.message_count = jobs.len(),
    )
)]
pub async fn insert_many_skip_unique_conflicts<'e, E>(
    executor: E,
    jobs: &[InsertParams],
) -> Result<Vec<JobRow>, AwaError>
where
    E: PgExecutor<'e>,
{
    if jobs.is_empty() {
        return Ok(Vec::new());
    }
    let rows = precompute_rows(jobs)?;
    insert_batch(executor, &rows, true, "insert_many_skip_unique_conflicts").await
}

/// The longest message PostgreSQL accepts from a client (`MaxAllocSize - 1`).
/// It drops the connection on a longer one, without an error the client sees.
const MAX_MESSAGE_BYTES: usize = 0x3fff_fffe;

/// Counts the bytes written to it.
struct ByteCount(usize);

impl std::io::Write for ByteCount {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0 += bytes.len();
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// At most this many bytes per row go to array length prefixes and to the
/// columns with a bounded size.
const ROW_OVERHEAD_BYTES: usize = 96;

/// How many bytes `rows` take up in the batch statement's parameters, or
/// slightly more.
fn batch_payload_bytes(rows: &[PreparedRow]) -> Result<usize, AwaError> {
    let mut bytes = ByteCount(0);
    for row in rows {
        serde_json::to_writer(&mut bytes, &row.args)?;
        serde_json::to_writer(&mut bytes, &row.metadata)?;
        serde_json::to_writer(&mut bytes, &row.tags)?;
        bytes.0 += ROW_OVERHEAD_BYTES
            + row.kind.len()
            + row.queue.len()
            + row.unique_key.as_ref().map_or(0, Vec::len)
            + row.unique_states.as_ref().map_or(0, |states| states.len());
    }
    Ok(bytes.0)
}

/// Refuse a batch that PostgreSQL would drop the connection over.
fn check_batch_fits_a_message(rows: &[PreparedRow], limit: usize) -> Result<(), AwaError> {
    let bytes = batch_payload_bytes(rows)?;
    if bytes > limit {
        return Err(AwaError::Validation(format!(
            "a batch of {} jobs takes about {bytes} bytes, over PostgreSQL's message limit of {limit} bytes; insert it in smaller batches",
            rows.len()
        )));
    }
    Ok(())
}

/// Run [`INSERT_MANY_BATCH_SQL`] on behalf of the public function `caller`.
async fn insert_batch<'e, E>(
    executor: E,
    rows: &[PreparedRow],
    skip_unique_conflicts: bool,
    caller: &str,
) -> Result<Vec<JobRow>, AwaError>
where
    E: PgExecutor<'e>,
{
    check_batch_fits_a_message(rows, MAX_MESSAGE_BYTES)?;
    match bind_batch_columns(sqlx::query_as::<_, JobRow>(INSERT_MANY_BATCH_SQL), rows)
        .bind(skip_unique_conflicts)
        .fetch_all(executor)
        .await
    {
        Ok(results) => Ok(results),
        Err(err) if is_missing_batch_function(&err) => Err(AwaError::Validation(format!(
            "{caller} needs awa.insert_jobs_compat_batch (migration v055); run `awa migrate`"
        ))),
        Err(err) => Err(err.into()),
    }
}

/// `undefined_function` naming the batch function: the schema predates v055,
/// or the function was dropped.
fn is_missing_batch_function(err: &sqlx::Error) -> bool {
    matches!(
        err,
        sqlx::Error::Database(db_err)
            if db_err.code().as_deref() == Some("42883")
                && db_err.message().contains("insert_jobs_compat_batch")
    )
}

fn bind_batch_columns<'q>(
    query: sqlx::query::QueryAs<'q, sqlx::Postgres, JobRow, sqlx::postgres::PgArguments>,
    rows: &'q [PreparedRow],
) -> sqlx::query::QueryAs<'q, sqlx::Postgres, JobRow, sqlx::postgres::PgArguments> {
    query
        .bind(rows.iter().map(|row| row.kind.as_str()).collect::<Vec<_>>())
        .bind(
            rows.iter()
                .map(|row| row.queue.as_str())
                .collect::<Vec<_>>(),
        )
        .bind(rows.iter().map(|row| &row.args).collect::<Vec<_>>())
        .bind(
            rows.iter()
                .map(|row| row.state_db_str())
                .collect::<Vec<_>>(),
        )
        .bind(rows.iter().map(|row| row.priority).collect::<Vec<_>>())
        .bind(rows.iter().map(|row| row.max_attempts).collect::<Vec<_>>())
        .bind(rows.iter().map(|row| row.run_at).collect::<Vec<_>>())
        .bind(rows.iter().map(|row| &row.metadata).collect::<Vec<_>>())
        .bind(
            rows.iter()
                .map(|row| serde_json::json!(row.tags))
                .collect::<Vec<_>>(),
        )
        .bind(
            rows.iter()
                .map(|row| row.unique_key.as_deref())
                .collect::<Vec<_>>(),
        )
        .bind(
            rows.iter()
                .map(|row| row.unique_states.as_deref())
                .collect::<Vec<_>>(),
        )
        .bind(rows.iter().map(ordering_hash_text).collect::<Vec<_>>())
}

/// CTEs that number the staged rows in staging order and re-sort them into
/// canonical lane order (see "Lane lock order" above); `staged_in_lane_order`
/// carries the staging-order position as `ord`.
macro_rules! staged_in_lane_order_ctes {
    () => {
        r#"
        staged AS (
            SELECT *, row_number() OVER () AS ord
            FROM pg_temp.awa_copy_staging
        ),
        staged_in_lane_order AS MATERIALIZED (
            SELECT
                staged.*,
                MOD(
                    CASE WHEN staged.ordering_hash IS NULL
                         THEN pg_backend_pid()::numeric
                         ELSE staged.ordering_hash::numeric
                    END,
                    COALESCE(
                        (SELECT meta.enqueue_shards FROM awa.queue_meta AS meta WHERE meta.queue = staged.queue),
                        1
                    )::numeric
                ) AS lane_shard
            FROM staged
            ORDER BY staged.queue COLLATE "C", staged.priority, lane_shard, staged.ord
        )
        "#
    };
}

/// Insert many jobs through the compatibility COPY surface.
///
/// Uses a temp staging table with no constraints for fast COPY ingestion,
/// then inserts the staged rows through `awa.insert_jobs_compat_batch`, or, on
/// a schema before migration v055, through `awa.insert_job_compat` row by
/// row. Jobs whose unique key is already
/// claimed are skipped and absent from the result. Accepts
/// `&mut PgConnection` so callers can use pool connections or transactions
/// (Transaction derefs to PgConnection). A connection with no transaction open
/// gets one for the batch. For high-volume queue-storage
/// producers, prefer [`QueueStorage::enqueue_params_copy`](crate::QueueStorage::enqueue_params_copy)
/// on a `QueueStorage` built with the same config as the worker fleet.
#[tracing::instrument(
    skip(conn, jobs),
    fields(
        job.count = jobs.len(),
        otel.name = "send",
        otel.kind = "producer",
        messaging.system = "awa",
        messaging.operation.r#type = "send",
        messaging.batch.message_count = jobs.len(),
    )
)]
pub async fn insert_many_copy(
    conn: &mut PgConnection,
    jobs: &[InsertParams],
) -> Result<Vec<JobRow>, AwaError> {
    if jobs.is_empty() {
        return Ok(Vec::new());
    }

    let rows = precompute_rows(jobs)?;
    if let Some(results) = copy_through_staging(conn, &rows).await? {
        return Ok(results);
    }

    // The staged rows went when the staging statement committed, so the
    // caller has no transaction open.
    let mut tx = crate::isolation::begin_read_committed_on(conn).await?;
    let results = copy_through_staging(&mut tx, &rows).await?.ok_or_else(|| {
        AwaError::Validation("the staged jobs were gone before they could be inserted".into())
    })?;
    tx.commit().await?;
    Ok(results)
}

/// Stage `rows` in a temporary table and insert them from there. Returns
/// `None`, with nothing inserted, when no transaction is open on `conn`: the
/// table empties at the end of each one.
async fn copy_through_staging(
    conn: &mut PgConnection,
    rows: &[PreparedRow],
) -> Result<Option<Vec<JobRow>>, AwaError> {
    // 1. Create or reuse a session-local staging table.
    //
    // Keeping the temp table structure across transactions avoids repeated
    // catalog churn under concurrent producers while preserving transactional
    // cleanup of staged rows at commit/rollback boundaries.
    sqlx::query(
        r#"
        CREATE TEMP TABLE IF NOT EXISTS pg_temp.awa_copy_staging (
            kind        TEXT NOT NULL,
            queue       TEXT NOT NULL,
            args        JSONB NOT NULL,
            state       awa.job_state NOT NULL,
            priority    SMALLINT NOT NULL,
            max_attempts SMALLINT NOT NULL,
            run_at      TIMESTAMPTZ,
            metadata    JSONB NOT NULL,
            tags        TEXT[] NOT NULL,
            unique_key  BYTEA,
            unique_states BIT(8),
            ordering_key BYTEA,
            ordering_hash TEXT
        ) ON COMMIT DELETE ROWS
        "#,
    )
    .execute(&mut *conn)
    .await?;

    // 2. Fill the staging table: one `unnest` INSERT for small batches,
    // COPY via CSV for large ones.
    if rows.len() < crate::queue_storage::COPY_MIN_ROWS {
        stage_rows_with_insert(conn, rows).await?;
    } else {
        let mut csv_buf = Vec::with_capacity(rows.len() * 256);
        for row in rows {
            write_csv_row(&mut csv_buf, row);
        }

        let mut copy_in = conn
            .copy_in_raw(
                "COPY pg_temp.awa_copy_staging (kind, queue, args, state, priority, max_attempts, run_at, metadata, tags, unique_key, unique_states, ordering_key, ordering_hash) FROM STDIN WITH (FORMAT csv, NULL '__AWA_NULL__')",
            )
            .await?;
        copy_in.send(csv_buf).await?;
        copy_in.finish().await?;
    }

    // 3. Insert the staged rows. With the batch function, unique conflicts are
    // skipped in the one statement; without it, each unique row goes through
    // the per-row function in its own savepoint.
    let has_unique = rows.iter().any(|r| r.unique_key.is_some());
    let (batch_function_usable, staged) = probe_before_insert(conn).await?;
    if !staged {
        return Ok(None);
    }
    let results = if batch_function_usable {
        insert_staged_rows_with_batch_function(conn, has_unique).await?
    } else {
        insert_staged_rows_per_row(conn, has_unique).await?
    };

    // Keep the session-local staging table reusable across multiple COPY calls
    // within the same outer transaction.
    sqlx::query("DELETE FROM pg_temp.awa_copy_staging")
        .execute(&mut *conn)
        .await?;

    Ok(Some(results))
}

/// Whether the batch function is usable, and whether the staged rows are there.
/// Probed on every COPY call, on the caller's own connection: a process can
/// write to databases that differ in whether they have the function, and a role
/// without EXECUTE on the function keeps the per-row path.
async fn probe_before_insert(conn: &mut PgConnection) -> Result<(bool, bool), AwaError> {
    Ok(sqlx::query_as(BEFORE_STAGED_INSERT_SQL)
        .fetch_one(&mut *conn)
        .await?)
}

async fn insert_staged_rows_with_batch_function(
    conn: &mut PgConnection,
    skip_unique_conflicts: bool,
) -> Result<Vec<JobRow>, AwaError> {
    Ok(sqlx::query_as::<_, JobRow>(
        r#"
        WITH staged AS (
            SELECT *, row_number() OVER () AS ord
            FROM pg_temp.awa_copy_staging
        ),
        columns AS (
            SELECT
                array_agg(kind ORDER BY ord) AS kinds,
                array_agg(queue ORDER BY ord) AS queues,
                array_agg(args ORDER BY ord) AS args,
                array_agg(state::text ORDER BY ord) AS states,
                array_agg(priority ORDER BY ord) AS priorities,
                array_agg(max_attempts ORDER BY ord) AS max_attempts,
                array_agg(run_at ORDER BY ord) AS run_ats,
                array_agg(metadata ORDER BY ord) AS metadata,
                array_agg(to_jsonb(tags) ORDER BY ord) AS tags,
                array_agg(unique_key ORDER BY ord) AS unique_keys,
                array_agg(unique_states::text ORDER BY ord) AS unique_states,
                array_agg(ordering_hash ORDER BY ord) AS ordering_hashes
            FROM staged
        )
        SELECT inserted.*
        FROM columns
        CROSS JOIN LATERAL awa.insert_jobs_compat_batch(
            columns.kinds,
            columns.queues,
            columns.args,
            columns.states,
            columns.priorities,
            columns.max_attempts,
            columns.run_ats,
            columns.metadata,
            columns.tags,
            columns.unique_keys,
            columns.unique_states,
            columns.ordering_hashes,
            $1
        ) AS inserted
        "#,
    )
    .bind(skip_unique_conflicts)
    .fetch_all(&mut *conn)
    .await?)
}

async fn insert_staged_rows_per_row(
    conn: &mut PgConnection,
    has_unique: bool,
) -> Result<Vec<JobRow>, AwaError> {
    let results: Vec<JobRow> = if has_unique {
        // The compatibility `awa.jobs` surface is now a view backed by hot and
        // deferred tables, so the old `ON CONFLICT` path is no longer available
        // here. Keep COPY for staging/parsing, then insert unique rows one at a
        // time and skip duplicates explicitly.
        let staged_rows = sqlx::query_as::<
            _,
            (
                i64,
                String,
                String,
                serde_json::Value,
                String,
                i16,
                i16,
                Option<chrono::DateTime<chrono::Utc>>,
                serde_json::Value,
                Vec<String>,
                Option<Vec<u8>>,
                Option<String>,
                Option<Vec<u8>>,
                bool,
            ),
        >(concat!(
            "WITH",
            staged_in_lane_order_ctes!(),
            r#"
            SELECT
                ord,
                kind,
                queue,
                args,
                state::text,
                priority,
                max_attempts,
                run_at,
                metadata,
                tags,
                unique_key,
                unique_states::text,
                ordering_key,
                COALESCE(
                    unique_key IS NOT NULL
                        AND unique_states IS NOT NULL
                        AND awa.job_state_in_bitmask(unique_states, state),
                    FALSE
                )
            FROM staged_in_lane_order
            ORDER BY queue COLLATE "C", priority, lane_shard, ord
            "#
        ))
        .fetch_all(&mut *conn)
        .await?;

        // Take every free key the rows claim, in key order, before the first
        // row reserves a lane. A key another job holds stays with it: its
        // rows are skipped below without being tried, since trying one later
        // could wait for the key while holding a lane.
        let held_elsewhere: HashSet<Vec<u8>> = sqlx::query_scalar(
            r#"
            WITH claim_keys AS (
                SELECT DISTINCT staged.unique_key
                FROM pg_temp.awa_copy_staging AS staged
                WHERE staged.unique_key IS NOT NULL
                  AND staged.unique_states IS NOT NULL
                  AND awa.job_state_in_bitmask(staged.unique_states, staged.state)
            ),
            held AS MATERIALIZED (
                INSERT INTO awa.job_unique_claims (unique_key, job_id)
                SELECT claim_keys.unique_key, 0
                FROM claim_keys
                ORDER BY claim_keys.unique_key
                ON CONFLICT (unique_key) DO NOTHING
                RETURNING unique_key, job_id
            ),
            released AS MATERIALIZED (
                SELECT
                    held.unique_key,
                    awa.release_queue_storage_unique_claim(held.job_id, held.unique_key, '11111111', 'available')
                FROM held
            )
            SELECT claim_keys.unique_key
            FROM claim_keys
            WHERE NOT EXISTS (
                SELECT 1 FROM released WHERE released.unique_key = claim_keys.unique_key
            )
            "#,
        )
        .fetch_all(&mut *conn)
        .await?
        .into_iter()
        .collect();

        let mut inserted = Vec::with_capacity(staged_rows.len());
        for (
            staged_position,
            kind,
            queue,
            args,
            state,
            priority,
            max_attempts,
            run_at,
            metadata,
            tags,
            unique_key,
            unique_states,
            ordering_key,
            claims,
        ) in staged_rows
        {
            if claims
                && unique_key
                    .as_ref()
                    .is_some_and(|key| held_elsewhere.contains(key))
            {
                continue;
            }
            sqlx::query("SAVEPOINT awa_copy_unique_row")
                .execute(&mut *conn)
                .await?;

            let result = sqlx::query_as::<_, JobRow>(POSTGRES_INSERT_JOB_SQL)
                .bind(&kind)
                .bind(&queue)
                .bind(&args)
                .bind(&state)
                .bind(priority)
                .bind(max_attempts)
                .bind(run_at)
                .bind(&metadata)
                .bind(&tags)
                .bind(&unique_key)
                .bind(&unique_states)
                .bind(&ordering_key)
                .fetch_one(&mut *conn)
                .await;

            match result {
                Ok(row) => {
                    inserted.push((staged_position, row));
                    sqlx::query("RELEASE SAVEPOINT awa_copy_unique_row")
                        .execute(&mut *conn)
                        .await?;
                }
                Err(sqlx::Error::Database(db_err)) if db_err.code().as_deref() == Some("23505") => {
                    sqlx::query("ROLLBACK TO SAVEPOINT awa_copy_unique_row")
                        .execute(&mut *conn)
                        .await?;
                    sqlx::query("RELEASE SAVEPOINT awa_copy_unique_row")
                        .execute(&mut *conn)
                        .await?;
                    continue;
                }
                Err(err) => {
                    sqlx::query("ROLLBACK TO SAVEPOINT awa_copy_unique_row")
                        .execute(&mut *conn)
                        .await?;
                    sqlx::query("RELEASE SAVEPOINT awa_copy_unique_row")
                        .execute(&mut *conn)
                        .await?;
                    return Err(AwaError::Database(err));
                }
            }
        }

        inserted.sort_unstable_by_key(|(staged_position, _)| *staged_position);
        inserted.into_iter().map(|(_, row)| row).collect()
    } else {
        sqlx::query_as::<_, JobRow>(concat!(
            "WITH",
            staged_in_lane_order_ctes!(),
            r#"
            SELECT inserted.*
            FROM staged_in_lane_order AS staged
            CROSS JOIN LATERAL awa.insert_job_compat(
                staged.kind,
                staged.queue,
                staged.args,
                staged.state,
                staged.priority,
                staged.max_attempts,
                staged.run_at,
                staged.metadata,
                staged.tags,
                staged.unique_key,
                staged.unique_states,
                staged.ordering_key
            ) AS inserted
            ORDER BY staged.ord
            "#
        ))
        .fetch_all(&mut *conn)
        .await?
    };
    Ok(results)
}

/// Convenience wrapper that acquires a connection from the pool.
///
/// Wraps the operation in a transaction so the staging rows are cleaned up at
/// commit time even if the caller does not reuse the connection afterward.
#[tracing::instrument(
    skip(pool, jobs),
    fields(
        job.count = jobs.len(),
        otel.name = "send",
        otel.kind = "producer",
        messaging.system = "awa",
        messaging.operation.r#type = "send",
        messaging.batch.message_count = jobs.len(),
    )
)]
pub async fn insert_many_copy_from_pool(
    pool: &PgPool,
    jobs: &[InsertParams],
) -> Result<Vec<JobRow>, AwaError> {
    if jobs.is_empty() {
        return Ok(Vec::new());
    }

    let mut tx = pool.begin_read_committed().await?;
    let results = insert_many_copy(&mut tx, jobs).await?;
    tx.commit().await?;

    Ok(results)
}

async fn stage_rows_with_insert(
    conn: &mut PgConnection,
    rows: &[PreparedRow],
) -> Result<(), AwaError> {
    sqlx::query(
        r#"
        INSERT INTO pg_temp.awa_copy_staging (kind, queue, args, state, priority, max_attempts, run_at, metadata, tags, unique_key, unique_states, ordering_key, ordering_hash)
        SELECT
            kind,
            queue,
            args,
            state::awa.job_state,
            priority,
            max_attempts,
            run_at,
            metadata,
            ARRAY(
                SELECT tag
                FROM jsonb_array_elements_text(tags) WITH ORDINALITY AS elements (tag, position)
                ORDER BY position
            ),
            unique_key,
            unique_states::bit(8),
            ordering_key,
            ordering_hash
        FROM unnest(
            $1::text[], $2::text[], $3::jsonb[], $4::text[], $5::smallint[], $6::smallint[],
            $7::timestamptz[], $8::jsonb[], $9::jsonb[], $10::bytea[], $11::text[], $12::bytea[],
            $13::text[]
        ) AS rows (kind, queue, args, state, priority, max_attempts, run_at, metadata, tags, unique_key, unique_states, ordering_key, ordering_hash)
        "#,
    )
    .bind(rows.iter().map(|row| row.kind.as_str()).collect::<Vec<_>>())
    .bind(rows.iter().map(|row| row.queue.as_str()).collect::<Vec<_>>())
    .bind(rows.iter().map(|row| &row.args).collect::<Vec<_>>())
    .bind(rows.iter().map(|row| row.state.as_str()).collect::<Vec<_>>())
    .bind(rows.iter().map(|row| row.priority).collect::<Vec<_>>())
    .bind(rows.iter().map(|row| row.max_attempts).collect::<Vec<_>>())
    .bind(rows.iter().map(|row| row.run_at).collect::<Vec<_>>())
    .bind(rows.iter().map(|row| &row.metadata).collect::<Vec<_>>())
    .bind(
        rows.iter()
            .map(|row| serde_json::json!(row.tags))
            .collect::<Vec<_>>(),
    )
    .bind(rows.iter().map(|row| row.unique_key.as_deref()).collect::<Vec<_>>())
    .bind(rows.iter().map(|row| row.unique_states.as_deref()).collect::<Vec<_>>())
    .bind(rows.iter().map(|row| row.ordering_key.as_deref()).collect::<Vec<_>>())
    .bind(rows.iter().map(ordering_hash_text).collect::<Vec<_>>())
    .execute(&mut *conn)
    .await?;
    Ok(())
}

// ── CSV serialization helpers ────────────────────────────────────────

/// Write one PreparedRow as a CSV line to the buffer.
fn write_csv_row(buf: &mut Vec<u8>, row: &PreparedRow) {
    // kind
    write_csv_field(buf, &row.kind);
    buf.push(b',');
    // queue
    write_csv_field(buf, &row.queue);
    buf.push(b',');
    // args (JSONB as text)
    #[expect(
        clippy::expect_used,
        reason = "a serde_json::Value always serializes to JSON"
    )]
    let args_str = serde_json::to_string(&row.args).expect("JSON serialization should not fail");
    write_csv_field(buf, &args_str);
    buf.push(b',');
    // state
    write_csv_field(buf, &row.state.to_string());
    buf.push(b',');
    // priority
    buf.extend_from_slice(row.priority.to_string().as_bytes());
    buf.push(b',');
    // max_attempts
    buf.extend_from_slice(row.max_attempts.to_string().as_bytes());
    buf.push(b',');
    // run_at (TIMESTAMPTZ as RFC 3339, or the COPY null sentinel)
    match &row.run_at {
        Some(dt) => write_csv_field(buf, &pg_timestamp_text(*dt)),
        None => buf.extend_from_slice(COPY_NULL_SENTINEL.as_bytes()),
    }
    buf.push(b',');
    // metadata (JSONB as text)
    #[expect(
        clippy::expect_used,
        reason = "a serde_json::Value always serializes to JSON"
    )]
    let metadata_str =
        serde_json::to_string(&row.metadata).expect("JSON serialization should not fail");
    write_csv_field(buf, &metadata_str);
    buf.push(b',');
    // tags (Postgres text[] literal)
    write_pg_text_array(buf, &row.tags);
    buf.push(b',');
    // unique_key (bytea hex format, or the COPY null sentinel)
    match &row.unique_key {
        Some(key) => {
            let bytea_hex = format!("\\x{}", hex::encode(key));
            write_csv_field(buf, &bytea_hex);
        }
        None => buf.extend_from_slice(COPY_NULL_SENTINEL.as_bytes()),
    }
    buf.push(b',');
    // unique_states (bit string, or the COPY null sentinel)
    match &row.unique_states {
        Some(bits) => write_csv_field(buf, bits),
        None => buf.extend_from_slice(COPY_NULL_SENTINEL.as_bytes()),
    }
    buf.push(b',');
    // ordering_key (bytea hex format, or the COPY null sentinel)
    match &row.ordering_key {
        Some(key) => {
            let bytea_hex = format!("\\x{}", hex::encode(key));
            write_csv_field(buf, &bytea_hex);
        }
        None => buf.extend_from_slice(COPY_NULL_SENTINEL.as_bytes()),
    }
    buf.push(b',');
    // ordering_hash (decimal text, or the COPY null sentinel)
    match ordering_hash_text(row) {
        Some(hash) => write_csv_field(buf, &hash),
        None => buf.extend_from_slice(COPY_NULL_SENTINEL.as_bytes()),
    }
    buf.push(b'\n');
}

/// `at` in a form PostgreSQL reads. RFC 3339 puts a sign before a year past
/// 9999, which PostgreSQL takes for a time zone.
pub(crate) fn pg_timestamp_text(at: chrono::DateTime<chrono::Utc>) -> String {
    let text = at.to_rfc3339();
    text.strip_prefix('+').map(str::to_owned).unwrap_or(text)
}

/// Write a CSV field, quoting if it contains special characters.
fn write_csv_field(buf: &mut Vec<u8>, value: &str) {
    if value.contains(',')
        || value.contains('"')
        || value.contains('\n')
        || value.contains('\r')
        || value.contains('\\')
        || value == COPY_NULL_SENTINEL
    {
        buf.push(b'"');
        for byte in value.bytes() {
            if byte == b'"' {
                buf.push(b'"');
            }
            buf.push(byte);
        }
        buf.push(b'"');
    } else {
        buf.extend_from_slice(value.as_bytes());
    }
}

/// Write a Postgres text[] array literal: `{elem1,"elem with , comma"}`.
/// The entire literal is CSV-quoted because it always contains braces.
fn write_pg_text_array(buf: &mut Vec<u8>, values: &[String]) {
    buf.push(b'"');
    buf.push(b'{');
    for (i, val) in values.iter().enumerate() {
        if i > 0 {
            buf.push(b',');
        }
        if val.is_empty()
            || val.contains(',')
            || val.contains('"')
            || val.contains('\\')
            || val.contains('{')
            || val.contains('}')
            || val.contains(char::is_whitespace)
            || val.eq_ignore_ascii_case("NULL")
        {
            buf.push(b'"');
            buf.push(b'"');
            for ch in val.chars() {
                match ch {
                    '"' => buf.extend_from_slice(b"\\\"\""),
                    '\\' => buf.extend_from_slice(b"\\\\"),
                    _ => {
                        let mut utf8_buf = [0u8; 4];
                        buf.extend_from_slice(ch.encode_utf8(&mut utf8_buf).as_bytes());
                    }
                }
            }
            buf.push(b'"');
            buf.push(b'"');
        } else {
            buf.extend_from_slice(val.as_bytes());
        }
    }
    buf.push(b'}');
    buf.push(b'"');
}

/// Convenience: create InsertParams from a JobArgs impl.
pub fn params(args: &impl JobArgs) -> Result<InsertParams, AwaError> {
    params_with(args, InsertOpts::default())
}

/// Convenience: create InsertParams from a JobArgs impl with options.
pub fn params_with(args: &impl JobArgs, opts: InsertOpts) -> Result<InsertParams, AwaError> {
    Ok(InsertParams {
        kind: args.kind_str().to_string(),
        args: args.to_args()?,
        opts,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::job::UniqueOpts;
    use chrono::TimeZone;

    #[test]
    fn a_batch_over_the_message_limit_is_refused() {
        let row = |text: &str| {
            prepare_row_raw(
                "kind".into(),
                serde_json::json!({ "text": text }),
                InsertOpts::default(),
            )
            .unwrap()
        };
        let rows = [row("a\"é"), row("b")];
        let expected: usize = rows
            .iter()
            .map(|row| {
                ROW_OVERHEAD_BYTES
                    + "[]".len()
                    + row.kind.len()
                    + row.queue.len()
                    + row.args.to_string().len()
                    + row.metadata.to_string().len()
            })
            .sum();
        assert_eq!(batch_payload_bytes(&rows).unwrap(), expected);
        assert!(check_batch_fits_a_message(&rows, expected).is_ok());
        let refused = check_batch_fits_a_message(&rows, expected - 1).unwrap_err();
        assert!(matches!(refused, AwaError::Validation(_)), "{refused:?}");
    }

    #[derive(serde::Serialize)]
    struct SendEmail {
        to: String,
        subject: String,
    }

    impl JobArgs for SendEmail {
        fn kind() -> &'static str {
            "send_email"
        }
    }

    #[test]
    fn prepare_job_insert_exposes_canonical_adapter_values() {
        let run_at = chrono::Utc.with_ymd_and_hms(2026, 5, 15, 12, 0, 0).unwrap();
        let prepared = prepare_job_insert(
            &SendEmail {
                to: "ada@example.com".to_string(),
                subject: "hello".to_string(),
            },
            InsertOpts {
                queue: "email".to_string(),
                priority: 1,
                max_attempts: 3,
                run_at: Some(run_at),
                metadata: serde_json::json!({"source": "test"}),
                tags: vec!["welcome".to_string(), "external".to_string()],
                unique: Some(UniqueOpts {
                    by_queue: true,
                    by_args: true,
                    by_period: Some(60),
                    states: 0b1000_0001,
                }),
                ordering_key: Some(vec![1, 2, 3]),
                ..Default::default()
            },
        )
        .unwrap();

        assert_eq!(prepared.kind(), "send_email");
        assert_eq!(prepared.queue(), "email");
        assert_eq!(prepared.args()["to"], "ada@example.com");
        assert_eq!(prepared.state(), JobState::Scheduled);
        assert_eq!(prepared.state_db_str(), "scheduled");
        assert_eq!(prepared.priority(), 1);
        assert_eq!(prepared.max_attempts(), 3);
        assert_eq!(prepared.run_at(), Some(run_at));
        assert_eq!(prepared.metadata()["source"], "test");
        assert_eq!(prepared.tags(), ["welcome", "external"]);
        assert!(prepared.unique_key().is_some());
        assert_eq!(prepared.unique_states_bit_string(), Some("10000001"));
        assert_eq!(prepared.ordering_key(), Some(&[1, 2, 3][..]));
    }

    #[test]
    fn prepare_raw_job_insert_reuses_null_byte_validation() {
        let err = prepare_raw_job_insert(
            "send_email",
            serde_json::json!({"subject": "hello\u{0000}world"}),
            InsertOpts::default(),
        )
        .unwrap_err();

        assert!(matches!(err, AwaError::Validation(_)));
    }

    #[test]
    fn postgres_adapter_sql_uses_driver_friendly_casts() {
        assert!(POSTGRES_INSERT_JOB_SQL.contains("state::text AS state_str"));
        assert!(POSTGRES_INSERT_JOB_SQL.contains("$4::text::awa.job_state"));
        assert!(POSTGRES_INSERT_JOB_SQL.contains("$11::text::bit(8)"));
        assert!(POSTGRES_INSERT_JOB_SQL.contains("$12"));
    }
}
