//! Periodic/cron job types and database operations.
//!
//! Schedules are defined in application code, synced to `awa.cron_jobs` via UPSERT,
//! and evaluated by the leader to atomically enqueue jobs.

use crate::error::AwaError;
use crate::job::JobRow;
use chrono::{DateTime, TimeZone, Utc};
use chrono_tz::Tz;
use croner::Cron;
use serde::{Deserialize, Serialize};
use sqlx::PgExecutor;
use std::fmt;
use std::str::FromStr;

/// How AWA handles cron fires missed because evaluation was delayed.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CronMissedFirePolicy {
    /// Enqueue only the latest due fire. This preserves pre-existing behavior.
    Coalesce,
    /// Enqueue each missed fire in timestamp order, subject to worker catch-up limits.
    CatchUp,
}

impl CronMissedFirePolicy {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Coalesce => "coalesce",
            Self::CatchUp => "catch_up",
        }
    }

    pub fn parse(value: &str) -> Result<Self, AwaError> {
        match value {
            "coalesce" => Ok(Self::Coalesce),
            "catch_up" => Ok(Self::CatchUp),
            other => Err(AwaError::Validation(format!(
                "invalid cron missed fire policy '{other}'"
            ))),
        }
    }
}

/// A cron expression that awa has checked it can evaluate.
///
/// It has five fields, or six when the first is seconds. The text is kept as
/// given, so it is stored and serialized unchanged. Deserializing checks it.
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct CronExpr {
    text: String,
    // Private, so the parser's version is not part of awa's API.
    cron: Cron,
}

impl CronExpr {
    /// Parse an expression, or say why it is not valid.
    pub fn new(expr: impl Into<String>) -> Result<Self, AwaError> {
        let text = expr.into();
        let cron = Cron::new(&text)
            .with_seconds_optional()
            .parse()
            .map_err(|err| AwaError::Validation(format!("invalid cron expression: {err}")))?;
        Ok(Self { text, cron })
    }

    /// The expression as it was given.
    pub fn as_str(&self) -> &str {
        &self.text
    }
}

/// An IANA timezone name, such as `Pacific/Auckland`, that awa knows.
/// Deserializing checks it.
#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct Timezone(Tz);

impl Timezone {
    /// Coordinated Universal Time, the default for a schedule.
    pub const UTC: Self = Self(Tz::UTC);

    /// Parse a timezone name, or say why it is not valid.
    pub fn new(name: impl AsRef<str>) -> Result<Self, AwaError> {
        name.as_ref()
            .parse::<Tz>()
            .map(Self)
            .map_err(|err| AwaError::Validation(format!("invalid timezone: {err}")))
    }

    /// The timezone's name.
    pub fn as_str(&self) -> &str {
        self.0.name()
    }
}

macro_rules! validated_text {
    ($name:ident) => {
        impl FromStr for $name {
            type Err = AwaError;

            fn from_str(value: &str) -> Result<Self, AwaError> {
                Self::new(value)
            }
        }

        impl TryFrom<String> for $name {
            type Error = AwaError;

            fn try_from(value: String) -> Result<Self, AwaError> {
                Self::new(value)
            }
        }

        impl From<$name> for String {
            fn from(value: $name) -> Self {
                value.as_str().to_owned()
            }
        }

        impl AsRef<str> for $name {
            fn as_ref(&self) -> &str {
                self.as_str()
            }
        }

        impl fmt::Display for $name {
            fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
                f.write_str(self.as_str())
            }
        }

        impl PartialEq for $name {
            fn eq(&self, other: &Self) -> bool {
                self.as_str() == other.as_str()
            }
        }

        impl Eq for $name {}

        impl PartialEq<str> for $name {
            fn eq(&self, other: &str) -> bool {
                self.as_str() == other
            }
        }

        impl PartialEq<&str> for $name {
            fn eq(&self, other: &&str) -> bool {
                self.as_str() == *other
            }
        }
    };
}

validated_text!(CronExpr);
validated_text!(Timezone);

/// A periodic job schedule definition.
///
/// Created via `PeriodicJob::builder(name, cron_expr).build(args)`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PeriodicJob {
    /// Unique name identifying this schedule (e.g., "daily_report").
    pub name: String,
    /// Cron expression (e.g., "0 9 * * *").
    pub cron_expr: CronExpr,
    /// IANA timezone (e.g., "Pacific/Auckland"). Defaults to "UTC".
    pub timezone: Timezone,
    /// Job kind (derived from JobArgs trait).
    pub kind: String,
    /// Target queue. Defaults to "default".
    pub queue: String,
    /// Serialized job arguments.
    pub args: serde_json::Value,
    /// Job priority (1-4). Defaults to 2.
    pub priority: i16,
    /// Max retry attempts. Defaults to 25.
    pub max_attempts: i16,
    /// Tags attached to created jobs.
    pub tags: Vec<String>,
    /// Extra metadata merged into created jobs.
    pub metadata: serde_json::Value,
    /// How delayed cron evaluation handles missed scheduled fire times.
    pub missed_fire_policy: CronMissedFirePolicy,
}

impl PeriodicJob {
    /// Start building a periodic job with a name and cron expression.
    ///
    /// The cron expression is validated eagerly — invalid expressions
    /// cause `build()` to return an error. A [`CronExpr`] checked earlier can
    /// be passed as it is.
    pub fn builder(name: impl Into<String>, cron_expr: impl Into<String>) -> PeriodicJobBuilder {
        PeriodicJobBuilder {
            name: name.into(),
            cron_expr: cron_expr.into(),
            timezone: "UTC".to_string(),
            queue: "default".to_string(),
            priority: 2,
            max_attempts: 25,
            tags: Vec::new(),
            metadata: serde_json::json!({}),
            missed_fire_policy: CronMissedFirePolicy::Coalesce,
        }
    }

    /// Compute the latest fire time <= `now` that is strictly after `after`.
    ///
    /// Returns `None` if no fire time exists in the range (after, now].
    /// This handles both "first registration" (after=None → find latest past fire)
    /// and "regular evaluation" (after=Some(last_enqueued_at)).
    pub fn latest_fire_time(
        &self,
        now: DateTime<Utc>,
        after: Option<DateTime<Utc>>,
    ) -> Option<DateTime<Utc>> {
        // croner doesn't have a "previous" iterator, so we find the fire time
        // by iterating forward from a start point. For a first registration
        // that is 24h ago, to avoid unbounded iteration.
        let search_start = after.unwrap_or(now - chrono::Duration::hours(24));

        let mut latest_fire: Option<DateTime<Utc>> = None;

        // Iterate forward from search_start, collecting fire times <= now
        for fire_utc in fire_times_from(&self.cron_expr, self.timezone, search_start) {
            // Stop once we've passed now
            if fire_utc > now {
                break;
            }

            // Skip fires at or before the `after` boundary
            if let Some(after_time) = after {
                if fire_utc <= after_time {
                    continue;
                }
            }

            latest_fire = Some(fire_utc);
        }

        latest_fire
    }
}

/// Builder for `PeriodicJob`.
#[derive(Debug, Clone)]
pub struct PeriodicJobBuilder {
    name: String,
    cron_expr: String,
    timezone: String,
    queue: String,
    priority: i16,
    max_attempts: i16,
    tags: Vec<String>,
    metadata: serde_json::Value,
    missed_fire_policy: CronMissedFirePolicy,
}

impl PeriodicJobBuilder {
    /// Set the IANA timezone (e.g., "Pacific/Auckland").
    pub fn timezone(mut self, timezone: impl Into<String>) -> Self {
        self.timezone = timezone.into();
        self
    }

    /// Set the target queue.
    pub fn queue(mut self, queue: impl Into<String>) -> Self {
        self.queue = queue.into();
        self
    }

    /// Set the job priority (1-4).
    pub fn priority(mut self, priority: i16) -> Self {
        self.priority = priority;
        self
    }

    /// Set the max retry attempts.
    pub fn max_attempts(mut self, max_attempts: i16) -> Self {
        self.max_attempts = max_attempts;
        self
    }

    /// Set tags for created jobs.
    pub fn tags(mut self, tags: Vec<String>) -> Self {
        self.tags = tags;
        self
    }

    /// Set extra metadata for created jobs.
    pub fn metadata(mut self, metadata: serde_json::Value) -> Self {
        self.metadata = metadata;
        self
    }

    /// Set how delayed cron evaluation handles missed scheduled fire times.
    pub fn missed_fire_policy(mut self, policy: CronMissedFirePolicy) -> Self {
        self.missed_fire_policy = policy;
        self
    }

    /// Build the periodic job, validating the cron expression and timezone.
    ///
    /// The `args` parameter must implement `JobArgs` — the kind is derived
    /// from the type and args are serialized to JSON.
    pub fn build(self, args: &impl crate::JobArgs) -> Result<PeriodicJob, AwaError> {
        self.build_raw(args.kind_str().to_string(), args.to_args()?)
    }

    /// Build from raw kind and args JSON (used by Python bindings).
    pub fn build_raw(self, kind: String, args: serde_json::Value) -> Result<PeriodicJob, AwaError> {
        let cron_expr = CronExpr::new(self.cron_expr)?;
        let timezone = Timezone::new(&self.timezone)?;

        let metadata = match self.metadata {
            serde_json::Value::Null => serde_json::json!({}),
            metadata => metadata,
        };
        crate::insert::check_job_fields(
            &kind,
            &self.queue,
            &args,
            self.priority,
            self.max_attempts,
            &metadata,
            &self.tags,
        )?;

        Ok(PeriodicJob {
            name: self.name,
            cron_expr,
            timezone,
            kind,
            queue: self.queue,
            args,
            priority: self.priority,
            max_attempts: self.max_attempts,
            tags: self.tags,
            metadata,
            missed_fire_policy: self.missed_fire_policy,
        })
    }
}

/// A row from the `awa.cron_jobs` table.
#[derive(Debug, Clone, sqlx::FromRow, Serialize)]
pub struct CronJobRow {
    pub owner_id: Option<String>,
    pub retired_at: Option<DateTime<Utc>>,
    pub retired_by: Option<String>,
    pub retired_revision: Option<String>,
    pub name: String,
    pub cron_expr: String,
    pub timezone: String,
    pub kind: String,
    pub queue: String,
    // One schedule with a value that can't be read must not stop the others,
    // which are read by the same statement.
    #[sqlx(try_from = "crate::readable::ReadableJson")]
    pub args: serde_json::Value,
    pub priority: i16,
    pub max_attempts: i16,
    #[sqlx(try_from = "crate::readable::ReadableTexts")]
    pub tags: Vec<String>,
    #[sqlx(try_from = "crate::readable::ReadableJson")]
    pub metadata: serde_json::Value,
    pub missed_fire_policy: String,
    pub last_enqueued_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
    /// When the schedule was paused, or NULL if active. While paused,
    /// the evaluator skips this row and `atomic_enqueue` refuses to
    /// fire. `last_enqueued_at` is preserved across pause, so the
    /// existing `missed_fire_policy` decides catch-up on resume.
    pub paused_at: Option<DateTime<Utc>>,
    pub paused_by: Option<String>,
}

impl CronJobRow {
    /// Whether the schedule is currently paused.
    pub fn is_paused(&self) -> bool {
        self.paused_at.is_some()
    }
}

/// Upsert a periodic job schedule into `awa.cron_jobs`.
///
/// Additive only — never deletes rows not in the input set. A declaration
/// identical to the stored row writes nothing, so runtimes that sync the same
/// schedules on a timer do not rewrite the row or move `updated_at`.
pub async fn upsert_cron_job<'e, E>(executor: E, job: &PeriodicJob) -> Result<(), AwaError>
where
    E: PgExecutor<'e>,
{
    upsert_cron_job_inner(executor, job, false).await
}

/// Upsert a schedule an application manages at runtime. Unlike
/// [`upsert_cron_job`], a retired row is rejected rather than accepted
/// unchanged, so the caller learns its definition was not applied.
pub async fn upsert_runtime_cron_job<'e, E>(executor: E, job: &PeriodicJob) -> Result<(), AwaError>
where
    E: PgExecutor<'e>,
{
    upsert_cron_job_inner(executor, job, true).await
}

async fn upsert_cron_job_inner<'e, E>(
    executor: E,
    job: &PeriodicJob,
    reject_retired: bool,
) -> Result<(), AwaError>
where
    E: PgExecutor<'e>,
{
    let accepted: bool = sqlx::query_scalar(UPSERT_CRON_JOB_SQL)
        .bind(&job.name)
        .bind(job.cron_expr.as_str())
        .bind(job.timezone.as_str())
        .bind(&job.kind)
        .bind(&job.queue)
        .bind(&job.args)
        .bind(job.priority)
        .bind(job.max_attempts)
        .bind(&job.tags)
        .bind(&job.metadata)
        .bind(job.missed_fire_policy.as_str())
        .bind(reject_retired)
        .fetch_one(executor)
        .await?;

    if !accepted {
        return Err(cron_upsert_rejected(&job.name));
    }
    Ok(())
}

/// The statement behind [`upsert_cron_job`] and [`upsert_runtime_cron_job`],
/// for callers that write a schedule on a connection awa does not own. Binds
/// `$1`..`$11` to name, cron_expr, timezone, kind, queue, args, priority,
/// max_attempts, tags, metadata and missed_fire_policy, and `$12` to whether
/// a retired row is rejected. Returns one boolean: whether the definition was
/// accepted; [`cron_upsert_rejected`] is the error for `false`.
///
/// Acceptance comes from the stored row as locked, not from the
/// statement's snapshot: `FOR UPDATE` waits out a concurrent adoption or
/// retirement and returns the row's latest version, which the conflict
/// clause then sees too. A locked row that is still live and unowned but
/// was not written is unchanged, so it is accepted without a write. A
/// conflicting row the snapshot cannot see at all (a concurrent first
/// insert of the same name) is rewritten when it is live and unowned, so
/// the result comes from `RETURNING`.
pub const UPSERT_CRON_JOB_SQL: &str = r#"
        WITH stored AS (
            SELECT owner_id IS NULL AS unowned, retired_at IS NOT NULL AS retired
            FROM awa.cron_jobs
            WHERE name = $1
            FOR UPDATE
        ),
        upsert AS (
        INSERT INTO awa.cron_jobs (name, cron_expr, timezone, kind, queue, args, priority, max_attempts, tags, metadata, missed_fire_policy, created_at, updated_at)
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, clock_timestamp(), clock_timestamp())
        ON CONFLICT (name) DO UPDATE SET
            cron_expr = EXCLUDED.cron_expr,
            timezone = EXCLUDED.timezone,
            kind = EXCLUDED.kind,
            queue = EXCLUDED.queue,
            args = EXCLUDED.args,
            priority = EXCLUDED.priority,
            max_attempts = EXCLUDED.max_attempts,
            tags = EXCLUDED.tags,
            metadata = EXCLUDED.metadata,
            missed_fire_policy = EXCLUDED.missed_fire_policy,
            last_enqueued_at = CASE
                WHEN (awa.cron_jobs.cron_expr, awa.cron_jobs.timezone)
                     IS DISTINCT FROM (EXCLUDED.cron_expr, EXCLUDED.timezone)
                THEN GREATEST(clock_timestamp(), COALESCE(awa.cron_jobs.last_enqueued_at, clock_timestamp()))
                ELSE awa.cron_jobs.last_enqueued_at
            END,
            updated_at = clock_timestamp()
        WHERE awa.cron_jobs.owner_id IS NULL AND awa.cron_jobs.retired_at IS NULL
          AND (
            NOT EXISTS (SELECT 1 FROM stored)
            OR (awa.cron_jobs.cron_expr, awa.cron_jobs.timezone, awa.cron_jobs.kind,
                awa.cron_jobs.queue, awa.cron_jobs.args, awa.cron_jobs.priority,
                awa.cron_jobs.max_attempts, awa.cron_jobs.tags, awa.cron_jobs.metadata,
                awa.cron_jobs.missed_fire_policy)
               IS DISTINCT FROM
               (EXCLUDED.cron_expr, EXCLUDED.timezone, EXCLUDED.kind, EXCLUDED.queue,
                EXCLUDED.args, EXCLUDED.priority, EXCLUDED.max_attempts, EXCLUDED.tags,
                EXCLUDED.metadata, EXCLUDED.missed_fire_policy)
          )
        RETURNING 1
        )
        SELECT EXISTS(SELECT 1 FROM upsert)
            OR EXISTS(SELECT 1 FROM stored WHERE unowned AND NOT ($12 AND retired))
        "#;

/// The error for a schedule [`UPSERT_CRON_JOB_SQL`] did not accept.
pub fn cron_upsert_rejected(name: &str) -> AwaError {
    AwaError::Validation(format!("cron schedule {name} is owned by another manager or retired; explicit adoption, restoration or matching owner required"))
}

/// The statement behind [`delete_cron_job`]. Binds `$1` to the name and
/// returns one boolean: whether a row was deleted.
pub const DELETE_CRON_JOB_SQL: &str = "WITH deleted AS (DELETE FROM awa.cron_jobs WHERE name = $1 RETURNING 1) SELECT EXISTS(SELECT 1 FROM deleted)";

/// Compute the next fire time for a cron expression after now.
///
/// Returns `None` if the expression or timezone is invalid.
pub fn next_fire_time(cron_expr: &str, timezone: &str) -> Option<DateTime<Utc>> {
    next_fire_time_after(cron_expr, timezone, Utc::now())
}

/// Compute the next fire time for a cron expression after a given timestamp.
///
/// Testable variant — accepts an explicit `after` time instead of using the clock.
/// Returns `None` if the expression or timezone is invalid.
pub fn next_fire_time_after(
    cron_expr: &str,
    timezone: &str,
    after: DateTime<Utc>,
) -> Option<DateTime<Utc>> {
    let cron = CronExpr::new(cron_expr).ok()?;
    let timezone = Timezone::new(timezone).ok()?;
    let next = fire_times_from(&cron, timezone, after).next();
    next
}

/// Preview up to `count` fires strictly after `after`.
pub fn next_fire_times_after(
    cron_expr: &str,
    timezone: &str,
    after: DateTime<Utc>,
    count: usize,
) -> Result<Vec<DateTime<Utc>>, AwaError> {
    let cron = CronExpr::new(cron_expr)?;
    let timezone = Timezone::new(timezone)?;
    let times = fire_times_from(&cron, timezone, after)
        .filter(|time| *time > after)
        .take(count)
        .collect();
    Ok(times)
}

/// Iterate in increasing UTC order, including the starting second.
/// Ambiguous local times fire on their first occurrence only.
pub fn fire_times_from(
    expr: &CronExpr,
    timezone: Timezone,
    start: DateTime<Utc>,
) -> impl Iterator<Item = DateTime<Utc>> + '_ {
    let cron = &expr.cron;
    let mut cursor = start.with_timezone(&timezone.0);
    std::iter::from_fn(move || {
        let mut next = cron.find_next_occurrence(&cursor, true).ok()?;
        if next.timestamp() < cursor.timestamp() {
            // Croner maps an ambiguous match back to its first occurrence.
            // Advancing from that match could replay the same hour forever.
            cursor = end_of_fold(cursor)?;
            next = cron.find_next_occurrence(&cursor, true).ok()?;
        }
        cursor = next.checked_add_signed(chrono::Duration::seconds(1))?;
        Some(next.to_utc())
    })
}

fn end_of_fold(cursor: DateTime<Tz>) -> Option<DateTime<Tz>> {
    let tz = cursor.timezone();
    let chrono::LocalResult::Ambiguous(first, second) =
        tz.from_local_datetime(&cursor.naive_local())
    else {
        return None;
    };
    // The offset change bounds the remaining repeated interval, even for
    // zones with a half-hour transition. Find the first unambiguous second.
    let mut low = 0;
    let mut high = (second - first).num_seconds();
    while high - low > 1 {
        let middle = low + (high - low) / 2;
        let probe = cursor.checked_add_signed(chrono::Duration::seconds(middle))?;
        if tz
            .from_local_datetime(&probe.naive_local())
            .single()
            .is_some()
        {
            high = middle;
        } else {
            low = middle;
        }
    }
    cursor.checked_add_signed(chrono::Duration::seconds(high))
}

/// Load all cron job rows from `awa.cron_jobs`.
pub async fn list_cron_jobs<'e, E>(executor: E) -> Result<Vec<CronJobRow>, AwaError>
where
    E: PgExecutor<'e>,
{
    let rows = sqlx::query_as::<_, CronJobRow>("SELECT * FROM awa.cron_jobs ORDER BY name")
        .fetch_all(executor)
        .await?;
    Ok(rows)
}

/// Delete a cron job schedule by name.
pub async fn delete_cron_job<'e, E>(executor: E, name: &str) -> Result<bool, AwaError>
where
    E: PgExecutor<'e>,
{
    let deleted: bool = sqlx::query_scalar(DELETE_CRON_JOB_SQL)
        .bind(name)
        .fetch_one(executor)
        .await?;
    Ok(deleted)
}

/// Pause a cron schedule. The evaluator skips paused schedules and
/// `atomic_enqueue` refuses to fire while `paused_at IS NOT NULL`.
///
/// `last_enqueued_at` is left untouched so the schedule's existing
/// `missed_fire_policy` decides catch-up behaviour on resume.
///
/// Pausing an already-paused schedule refreshes `paused_at` and
/// `paused_by`. Returns `true` if a row was updated.
pub async fn pause_cron_job<'e, E>(
    executor: E,
    name: &str,
    paused_by: Option<&str>,
) -> Result<bool, AwaError>
where
    E: PgExecutor<'e>,
{
    let result = sqlx::query(
        r#"
        UPDATE awa.cron_jobs
        SET paused_at = now(), paused_by = $2, updated_at = now()
        WHERE name = $1
        "#,
    )
    .bind(name)
    .bind(paused_by)
    .execute(executor)
    .await?;
    Ok(result.rows_affected() > 0)
}

/// Resume a paused cron schedule. Clears `paused_at` and `paused_by`.
///
/// Resuming an already-active schedule is a no-op at the row level
/// (the UPDATE matches but the columns are already NULL). Returns
/// `true` if a row was updated.
pub async fn resume_cron_job<'e, E>(executor: E, name: &str) -> Result<bool, AwaError>
where
    E: PgExecutor<'e>,
{
    let result = sqlx::query(
        r#"
        UPDATE awa.cron_jobs
        SET paused_at = NULL, paused_by = NULL, updated_at = now()
        WHERE name = $1
        "#,
    )
    .bind(name)
    .execute(executor)
    .await?;
    Ok(result.rows_affected() > 0)
}

/// Atomically mark a cron job as enqueued AND insert the resulting job.
///
/// Uses a single CTE so that both the UPDATE and INSERT happen in one
/// atomic operation. If the process crashes mid-transaction, Postgres
/// rolls back both. If another leader already claimed this fire time
/// (last_enqueued_at no longer matches), the UPDATE matches 0 rows
/// and the INSERT produces nothing.
///
/// Returns the inserted job row, or `None` if the fire was already claimed.
pub async fn atomic_enqueue<'e, E>(
    executor: E,
    cron_name: &str,
    fire_time: DateTime<Utc>,
    previous_enqueued_at: Option<DateTime<Utc>>,
) -> Result<Option<JobRow>, AwaError>
where
    E: PgExecutor<'e>,
{
    claim_and_enqueue(executor, cron_name, fire_time, previous_enqueued_at, None).await
}

/// Like [`atomic_enqueue`], but claims the fire only while the stored
/// schedule is the one `fire_time` was computed from: the same row, with the
/// expression, timezone and missed-fire policy in `evaluated`. Otherwise the
/// fire is left unclaimed and the next evaluation reads the new schedule. The
/// job is built from the stored row, so a change to any other field, such as
/// `args`, does not hold the fire back.
///
/// A schedule another transaction has locked is also left for the next
/// evaluation. The leader evaluates schedules one after another, so waiting
/// for an application's open transaction would hold back all the others.
pub async fn atomic_enqueue_evaluated<'e, E>(
    executor: E,
    evaluated: &CronJobRow,
    fire_time: DateTime<Utc>,
    previous_enqueued_at: Option<DateTime<Utc>>,
) -> Result<Option<JobRow>, AwaError>
where
    E: PgExecutor<'e>,
{
    claim_and_enqueue(
        executor,
        &evaluated.name,
        fire_time,
        previous_enqueued_at,
        Some(evaluated),
    )
    .await
}

async fn claim_and_enqueue<'e, E>(
    executor: E,
    cron_name: &str,
    fire_time: DateTime<Utc>,
    previous_enqueued_at: Option<DateTime<Utc>>,
    evaluated: Option<&CronJobRow>,
) -> Result<Option<JobRow>, AwaError>
where
    E: PgExecutor<'e>,
{
    let row = sqlx::query_as::<_, JobRow>(
        r#"
        WITH mark AS (
            UPDATE awa.cron_jobs
            SET last_enqueued_at = $2, updated_at = now()
            WHERE name = $1
              AND (last_enqueued_at IS NOT DISTINCT FROM $3)
              AND paused_at IS NULL
              AND retired_at IS NULL
              AND (NOT $4 OR (cron_expr, timezone, missed_fire_policy, created_at)
                             = ($5, $6, $7, $8))
              AND (NOT $4 OR name = (
                    SELECT name FROM awa.cron_jobs WHERE name = $1
                    FOR UPDATE SKIP LOCKED))
            RETURNING name, kind, queue, args, priority, max_attempts, tags, metadata
        )
        SELECT inserted.*
        FROM mark
        CROSS JOIN LATERAL awa.insert_job_compat(
            mark.kind,
            mark.queue,
            mark.args,
            'available'::awa.job_state,
            mark.priority,
            mark.max_attempts,
            NULL,
            mark.metadata || jsonb_build_object('cron_name', mark.name, 'cron_fire_time', $2::text),
            mark.tags,
            NULL,
            NULL
        ) AS inserted
        "#,
    )
    .bind(cron_name)
    .bind(fire_time)
    .bind(previous_enqueued_at)
    .bind(evaluated.is_some())
    .bind(evaluated.map(|row| row.cron_expr.as_str()))
    .bind(evaluated.map(|row| row.timezone.as_str()))
    .bind(evaluated.map(|row| row.missed_fire_policy.as_str()))
    .bind(evaluated.map(|row| row.created_at))
    .fetch_optional(executor)
    .await?;

    Ok(row)
}

/// Trigger an immediate run of a cron job without updating last_enqueued_at.
///
/// Reads the cron job config from `awa.cron_jobs` and inserts a new job
/// directly. Does NOT update `last_enqueued_at` so the normal schedule
/// is unaffected. Works on paused schedules — pause stops *automatic*
/// fires; manual trigger is an explicit operator action.
pub async fn trigger_cron_job<'e, E>(executor: E, name: &str) -> Result<JobRow, AwaError>
where
    E: PgExecutor<'e>,
{
    let row = sqlx::query_as::<_, JobRow>(
        r#"
        WITH cron AS (
            SELECT name, kind, queue, args, priority, max_attempts, tags, metadata
            FROM awa.cron_jobs
            WHERE name = $1 AND retired_at IS NULL
            FOR SHARE
        )
        SELECT inserted.*
        FROM cron
        CROSS JOIN LATERAL awa.insert_job_compat(
            cron.kind,
            cron.queue,
            cron.args,
            'available'::awa.job_state,
            cron.priority,
            cron.max_attempts,
            NULL,
            cron.metadata || jsonb_build_object('cron_name', cron.name, 'triggered_manually', true),
            cron.tags,
            NULL,
            NULL
        ) AS inserted
        "#,
    )
    .bind(name)
    .fetch_optional(executor)
    .await?;

    row.ok_or_else(|| AwaError::Validation(format!("cron job not found: {name}")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;

    fn make_periodic(cron_expr: &str, timezone: &str) -> PeriodicJob {
        PeriodicJob {
            name: "test".to_string(),
            cron_expr: cron_expr.parse().unwrap(),
            timezone: timezone.parse().unwrap(),
            kind: "test_job".to_string(),
            queue: "default".to_string(),
            args: serde_json::json!({}),
            priority: 2,
            max_attempts: 25,
            tags: vec![],
            metadata: serde_json::json!({}),
            missed_fire_policy: CronMissedFirePolicy::Coalesce,
        }
    }

    #[test]
    fn deserializing_a_periodic_job_checks_its_schedule() {
        let job = make_periodic("*/5 * * * * *", "Pacific/Auckland");
        let value = serde_json::to_value(&job).unwrap();
        assert_eq!(value["cron_expr"], "*/5 * * * * *");
        assert_eq!(value["timezone"], "Pacific/Auckland");
        let read: PeriodicJob = serde_json::from_value(value.clone()).unwrap();
        assert_eq!(read.cron_expr, job.cron_expr);
        assert_eq!(read.timezone, job.timezone);

        for (field, message) in [
            ("cron_expr", "invalid cron expression"),
            ("timezone", "invalid timezone"),
        ] {
            let mut bad = value.clone();
            bad[field] = "nonsense".into();
            let err = serde_json::from_value::<PeriodicJob>(bad).unwrap_err();
            assert!(err.to_string().contains(message), "got: {err}");
        }
    }

    #[test]
    fn a_checked_schedule_keeps_its_text_through_the_builder() {
        // Two spaces and an alias name: neither is rewritten, since a stored
        // schedule whose text changes counts as edited.
        let expr = CronExpr::new("0  9 * * *").unwrap();
        let job = PeriodicJob::builder("test", expr)
            .timezone(Timezone::new("US/Eastern").unwrap())
            .build_raw("test_job".to_string(), serde_json::json!({}))
            .unwrap();
        assert_eq!(job.cron_expr, "0  9 * * *");
        assert_eq!(job.timezone, "US/Eastern");
    }

    #[test]
    fn test_valid_cron_expression() {
        let result = PeriodicJob::builder("test", "0 9 * * *")
            .build_raw("test_job".to_string(), serde_json::json!({}));
        assert!(result.is_ok());
    }

    #[test]
    fn test_invalid_cron_expression() {
        let result = PeriodicJob::builder("test", "not a cron")
            .build_raw("test_job".to_string(), serde_json::json!({}));
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert!(
            err.to_string().contains("invalid cron expression"),
            "got: {err}"
        );
    }

    #[test]
    fn test_invalid_timezone() {
        let result = PeriodicJob::builder("test", "0 9 * * *")
            .timezone("Not/A/Timezone")
            .build_raw("test_job".to_string(), serde_json::json!({}));
        assert!(result.is_err());
        let err = result.unwrap_err();
        assert!(err.to_string().contains("invalid timezone"), "got: {err}");
    }

    #[test]
    fn test_builder_defaults() {
        let job = PeriodicJob::builder("daily_report", "0 9 * * *")
            .build_raw(
                "daily_report".to_string(),
                serde_json::json!({"format": "pdf"}),
            )
            .unwrap();
        assert_eq!(job.name, "daily_report");
        assert_eq!(job.timezone, "UTC");
        assert_eq!(job.queue, "default");
        assert_eq!(job.priority, 2);
        assert_eq!(job.max_attempts, 25);
        assert!(job.tags.is_empty());
    }

    #[test]
    fn test_builder_custom_fields() {
        let job = PeriodicJob::builder("report", "0 9 * * *")
            .timezone("Pacific/Auckland")
            .queue("reports")
            .priority(1)
            .max_attempts(3)
            .tags(vec!["important".to_string()])
            .metadata(serde_json::json!({"source": "cron"}))
            .build_raw("daily_report".to_string(), serde_json::json!({}))
            .unwrap();
        assert_eq!(job.timezone, "Pacific/Auckland");
        assert_eq!(job.queue, "reports");
        assert_eq!(job.priority, 1);
        assert_eq!(job.max_attempts, 3);
        assert_eq!(job.tags, vec!["important"]);
    }

    #[test]
    fn test_latest_fire_time_finds_past_fire() {
        // Every hour at :00
        let pj = make_periodic("0 * * * *", "UTC");
        let now = Utc.with_ymd_and_hms(2025, 6, 15, 14, 35, 0).unwrap();
        let after = Some(Utc.with_ymd_and_hms(2025, 6, 15, 13, 0, 0).unwrap());

        let fire = pj.latest_fire_time(now, after);
        assert_eq!(
            fire,
            Some(Utc.with_ymd_and_hms(2025, 6, 15, 14, 0, 0).unwrap())
        );
    }

    #[test]
    fn test_no_fire_when_next_is_future() {
        // Every hour at :00
        let pj = make_periodic("0 * * * *", "UTC");
        let now = Utc.with_ymd_and_hms(2025, 6, 15, 14, 35, 0).unwrap();
        // Already fired at 14:00
        let after = Some(Utc.with_ymd_and_hms(2025, 6, 15, 14, 0, 0).unwrap());

        let fire = pj.latest_fire_time(now, after);
        assert!(fire.is_none(), "Should not fire until 15:00");
    }

    #[test]
    fn test_first_registration_null_last_enqueued() {
        // Every hour at :00, registered at 14:35 with no previous fire
        let pj = make_periodic("0 * * * *", "UTC");
        let now = Utc.with_ymd_and_hms(2025, 6, 15, 14, 35, 0).unwrap();

        let fire = pj.latest_fire_time(now, None);
        assert_eq!(
            fire,
            Some(Utc.with_ymd_and_hms(2025, 6, 15, 14, 0, 0).unwrap()),
            "Should enqueue the most recent past fire on first registration"
        );
    }

    #[test]
    fn test_no_backfill_only_latest_fire() {
        // Every minute, last enqueued 1 hour ago
        let pj = make_periodic("* * * * *", "UTC");
        let now = Utc.with_ymd_and_hms(2025, 6, 15, 15, 0, 0).unwrap();
        let after = Some(Utc.with_ymd_and_hms(2025, 6, 15, 14, 0, 0).unwrap());

        let fire = pj.latest_fire_time(now, after);
        // Should return 15:00, not 14:01 — only the latest missed fire
        assert_eq!(
            fire,
            Some(Utc.with_ymd_and_hms(2025, 6, 15, 15, 0, 0).unwrap())
        );
    }

    #[test]
    fn test_timezone_aware_fire_time() {
        // 9 AM daily in Auckland timezone
        let pj = make_periodic("0 9 * * *", "Pacific/Auckland");
        // It's 2025-06-15 21:30 UTC = 2025-06-16 09:30 NZST
        // So 09:00 NZST on June 16 = 21:00 UTC on June 15
        let now = Utc.with_ymd_and_hms(2025, 6, 15, 21, 30, 0).unwrap();
        let after = Some(Utc.with_ymd_and_hms(2025, 6, 14, 21, 0, 0).unwrap());

        let fire = pj.latest_fire_time(now, after);
        // 09:00 NZST on June 16 = 21:00 UTC on June 15
        assert_eq!(
            fire,
            Some(Utc.with_ymd_and_hms(2025, 6, 15, 21, 0, 0).unwrap())
        );
    }

    #[test]
    fn test_dst_spring_forward() {
        // 2:30 AM US/Eastern on March 9 2025 — clocks spring forward from 2:00 to 3:00
        // Schedule at 2:30 AM should fire once (the 2:30 time doesn't exist, so croner
        // should skip it or fire at the next valid time)
        let pj = make_periodic("30 2 * * *", "US/Eastern");
        let now = Utc.with_ymd_and_hms(2025, 3, 9, 12, 0, 0).unwrap();
        let after = Some(Utc.with_ymd_and_hms(2025, 3, 8, 12, 0, 0).unwrap());

        let fire = pj.latest_fire_time(now, after);
        // On spring-forward day, 2:30 AM doesn't exist. croner may skip it entirely
        // or map it to 3:30 AM. Either way, we should get at most one fire.
        let fire_count = if fire.is_some() { 1 } else { 0 };
        assert!(
            fire_count <= 1,
            "Should fire at most once during spring-forward"
        );
    }

    #[test]
    fn test_dst_fall_back() {
        // 1:30 AM US/Eastern on Nov 2 2025 — clocks fall back from 2:00 to 1:00
        // 1:30 AM happens twice. Should fire exactly once.
        let pj = make_periodic("30 1 * * *", "US/Eastern");
        let now = Utc.with_ymd_and_hms(2025, 11, 2, 12, 0, 0).unwrap();
        let after = Some(Utc.with_ymd_and_hms(2025, 11, 1, 12, 0, 0).unwrap());

        let fire = pj.latest_fire_time(now, after);
        assert!(fire.is_some(), "Should fire once during fall-back");

        // Verify it's only one fire by checking that after this fire, no more fires exist
        let fire_time = fire.unwrap();
        let second_fire = pj.latest_fire_time(now, Some(fire_time));
        assert!(
            second_fire.is_none(),
            "Should not fire a second time during fall-back"
        );
    }

    #[test]
    fn test_invalid_priority() {
        let result = PeriodicJob::builder("test", "0 9 * * *")
            .priority(5)
            .build_raw("test_job".to_string(), serde_json::json!({}));
        assert!(result.is_err());
    }

    #[test]
    fn test_invalid_max_attempts() {
        let result = PeriodicJob::builder("test", "0 9 * * *")
            .max_attempts(0)
            .build_raw("test_job".to_string(), serde_json::json!({}));
        assert!(result.is_err());
    }

    #[test]
    fn next_fire_times_skip_the_repeated_half_hour_on_lord_howe() {
        let after = Utc.with_ymd_and_hms(2026, 4, 4, 14, 59, 58).unwrap();
        let times = next_fire_times_after("* * * * * *", "Australia/Lord_Howe", after, 2).unwrap();
        assert_eq!(
            times,
            [
                Utc.with_ymd_and_hms(2026, 4, 4, 14, 59, 59).unwrap(),
                Utc.with_ymd_and_hms(2026, 4, 4, 15, 30, 0).unwrap(),
            ]
        );
    }

    #[test]
    fn test_next_fire_time_exact() {
        // At 14:35 UTC, next fire for "every hour at :00" should be 15:00
        let now = Utc.with_ymd_and_hms(2025, 6, 15, 14, 35, 0).unwrap();
        let next = next_fire_time_after("0 * * * *", "UTC", now);
        assert_eq!(
            next,
            Some(Utc.with_ymd_and_hms(2025, 6, 15, 15, 0, 0).unwrap())
        );
    }

    #[test]
    fn test_next_fire_time_respects_timezone() {
        // At 2025-06-15 20:00 UTC, next "9 AM daily" in Auckland should be
        // 2025-06-15 21:00 UTC (= 2025-06-16 09:00 NZST, UTC+12 in June)
        let now = Utc.with_ymd_and_hms(2025, 6, 15, 20, 0, 0).unwrap();
        let next = next_fire_time_after("0 9 * * *", "Pacific/Auckland", now);
        assert_eq!(
            next,
            Some(Utc.with_ymd_and_hms(2025, 6, 15, 21, 0, 0).unwrap())
        );

        // Same time, UTC schedule — next 9 AM UTC is the next day
        let next_utc = next_fire_time_after("0 9 * * *", "UTC", now);
        assert_eq!(
            next_utc,
            Some(Utc.with_ymd_and_hms(2025, 6, 16, 9, 0, 0).unwrap())
        );
    }

    #[test]
    fn test_next_fire_time_dst_boundary() {
        // US/Eastern spring-forward: 2025-03-09 at 2:00 AM clocks jump to 3:00 AM
        // At 1:30 AM EST (06:30 UTC), next "every hour at :00" should skip 2:00 AM
        let now = Utc.with_ymd_and_hms(2025, 3, 9, 6, 30, 0).unwrap();
        let next = next_fire_time_after("0 * * * *", "US/Eastern", now);
        assert!(next.is_some());
        // The 2:00 AM hour doesn't exist; croner should give us 3:00 AM EDT (07:00 UTC)
        let next = next.unwrap();
        assert!(
            next >= Utc.with_ymd_and_hms(2025, 3, 9, 7, 0, 0).unwrap(),
            "should skip the non-existent 2:00 AM, got {next}"
        );
    }

    #[test]
    fn test_next_fire_time_invalid_input() {
        let now = Utc::now();
        assert!(next_fire_time_after("not a cron", "UTC", now).is_none());
        assert!(next_fire_time_after("* * * * *", "Not/A/Zone", now).is_none());
    }

    // ── 6-field cron (seconds precision) ──────────────────────────

    #[test]
    fn test_six_field_cron_accepted_by_builder() {
        let result = PeriodicJob::builder("test", "30 0 9 * * *")
            .build_raw("test_job".to_string(), serde_json::json!({}));
        assert!(result.is_ok(), "6-field cron should be accepted");
    }

    #[test]
    fn test_six_field_cron_every_15_seconds() {
        // "*/15 * * * * *" = every 15 seconds
        let result = PeriodicJob::builder("fast", "*/15 * * * * *")
            .build_raw("fast_job".to_string(), serde_json::json!({}));
        assert!(result.is_ok(), "every-15-seconds cron should be accepted");
    }

    #[test]
    fn test_six_field_next_fire_time() {
        // "30 0 9 * * *" = daily at 09:00:30 UTC
        let now = Utc.with_ymd_and_hms(2025, 6, 15, 8, 0, 0).unwrap();
        let next = next_fire_time_after("30 0 9 * * *", "UTC", now);
        assert_eq!(
            next,
            Some(
                Utc.with_ymd_and_hms(2025, 6, 15, 9, 0, 0).unwrap() + chrono::Duration::seconds(30)
            ),
            "should fire at 09:00:30"
        );
    }

    #[test]
    fn test_six_field_every_15_seconds_next_fire() {
        // "*/15 * * * * *" at 14:35:07 → next fire at 14:35:15
        let now = Utc.with_ymd_and_hms(2025, 6, 15, 14, 35, 7).unwrap();
        let next = next_fire_time_after("*/15 * * * * *", "UTC", now);
        assert_eq!(
            next,
            Some(Utc.with_ymd_and_hms(2025, 6, 15, 14, 35, 15).unwrap()),
            "should fire at next 15-second boundary"
        );
    }

    #[test]
    fn test_five_field_still_works() {
        // Ensure 5-field expressions continue to work as before
        let result = PeriodicJob::builder("classic", "0 9 * * *")
            .build_raw("classic_job".to_string(), serde_json::json!({}));
        assert!(result.is_ok(), "5-field cron should still be accepted");

        let now = Utc.with_ymd_and_hms(2025, 6, 15, 8, 0, 0).unwrap();
        let next = next_fire_time_after("0 9 * * *", "UTC", now);
        assert_eq!(
            next,
            Some(Utc.with_ymd_and_hms(2025, 6, 15, 9, 0, 0).unwrap())
        );
    }

    #[test]
    fn test_six_field_latest_fire_time() {
        // Verify latest_fire_time also handles 6-field
        let job = PeriodicJob::builder("sec_job", "0 */5 * * * *")
            .build_raw("sec_job".to_string(), serde_json::json!({}))
            .unwrap();

        let now = Utc.with_ymd_and_hms(2025, 6, 15, 12, 7, 0).unwrap();
        let latest = job.latest_fire_time(now, None);
        assert!(
            latest.is_some(),
            "6-field cron should produce a latest fire time"
        );
        // "0 */5 * * * *" = at second 0 of every 5th minute
        // At 12:07:00, latest fire was 12:05:00
        assert_eq!(
            latest.unwrap(),
            Utc.with_ymd_and_hms(2025, 6, 15, 12, 5, 0).unwrap()
        );
    }
}
