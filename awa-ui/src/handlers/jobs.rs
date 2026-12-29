use axum::extract::{Path, Query, State};
use axum::Json;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeSet, HashMap};

use awa_model::dlq::DlqMetadata;
use awa_model::job::{JobRow, JobState};
use awa_model::{admin, bulk};

use crate::error::ApiError;
use crate::state::AppState;

/// API response for a job. Separates the API contract from the database row.
/// Includes computed fields that are not stored in the database.
#[derive(Debug, Serialize)]
pub struct JobResponse {
    #[serde(flatten)]
    pub row: JobRow,
    /// The priority assigned at enqueue time, if the job has been aged by the
    /// maintenance leader. Read from `metadata._awa_original_priority`.
    /// Equals `priority` when the job has not been aged.
    pub original_priority: i16,
    pub queue_descriptor: Option<admin::QueueDescriptor>,
    pub kind_descriptor: Option<admin::JobKindDescriptor>,
    /// Populated when the job has been moved to the Dead Letter Queue. The
    /// frontend should send retry/cancel actions through `/api/dlq/*` rather
    /// than `/api/jobs/*` when this is present.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dlq: Option<DlqMetadata>,
}

impl JobResponse {
    fn from_row(
        row: JobRow,
        queue_descriptors: &HashMap<String, admin::QueueDescriptor>,
        kind_descriptors: &HashMap<String, admin::JobKindDescriptor>,
    ) -> Self {
        Self::from_row_with_dlq(row, queue_descriptors, kind_descriptors, None)
    }

    fn from_row_with_dlq(
        row: JobRow,
        queue_descriptors: &HashMap<String, admin::QueueDescriptor>,
        kind_descriptors: &HashMap<String, admin::JobKindDescriptor>,
        dlq: Option<DlqMetadata>,
    ) -> Self {
        let original_priority = row
            .metadata
            .get("_awa_original_priority")
            .and_then(|v| v.as_i64())
            .map(|v| v as i16)
            .unwrap_or(row.priority);
        Self {
            queue_descriptor: queue_descriptors.get(&row.queue).cloned(),
            kind_descriptor: kind_descriptors.get(&row.kind).cloned(),
            row,
            original_priority,
            dlq,
        }
    }

    async fn from_rows(
        pool: &sqlx::PgPool,
        rows: Vec<JobRow>,
    ) -> Result<Vec<Self>, awa_model::AwaError> {
        let queue_names: Vec<String> = rows
            .iter()
            .map(|row| row.queue.clone())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let kind_names: Vec<String> = rows
            .iter()
            .map(|row| row.kind.clone())
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();

        let queue_descriptors = admin::queue_descriptors_for_names(pool, &queue_names).await?;
        let kind_descriptors = admin::job_kind_descriptors_for_names(pool, &kind_names).await?;

        Ok(rows
            .into_iter()
            .map(|row| Self::from_row(row, &queue_descriptors, &kind_descriptors))
            .collect())
    }
}

#[derive(Debug, Deserialize)]
pub struct ListJobsParams {
    pub state: Option<JobState>,
    pub kind: Option<String>,
    pub queue: Option<String>,
    pub tag: Option<String>,
    pub before_id: Option<i64>,
    pub limit: Option<i64>,
}

pub async fn list_jobs(
    State(state): State<AppState>,
    Query(params): Query<ListJobsParams>,
) -> Result<Json<Vec<JobResponse>>, ApiError> {
    let filter = admin::ListJobsFilter {
        state: params.state,
        kind: params.kind,
        queue: params.queue,
        tag: params.tag,
        before_id: params.before_id,
        limit: params.limit,
    };
    let jobs = admin::list_jobs_with_latest_errors(&state.pool, &filter).await?;
    Ok(Json(JobResponse::from_rows(&state.pool, jobs).await?))
}

pub async fn get_job(
    State(state): State<AppState>,
    Path(job_id): Path<i64>,
) -> Result<Json<JobResponse>, ApiError> {
    // Queue storage keeps DLQ rows in `dlq_entries`, not the live job tables.
    // `get_job_with_source` resolves that and surfaces `.dlq` metadata so the
    // frontend can route retry/cancel through the `/api/dlq/*` endpoints.
    let (job, dlq) = admin::get_job_with_source(&state.pool, job_id).await?;
    let queue_descriptors =
        admin::queue_descriptors_for_names(&state.pool, std::slice::from_ref(&job.queue)).await?;
    let kind_descriptors =
        admin::job_kind_descriptors_for_names(&state.pool, std::slice::from_ref(&job.kind)).await?;
    Ok(Json(JobResponse::from_row_with_dlq(
        job,
        &queue_descriptors,
        &kind_descriptors,
        dlq,
    )))
}

pub async fn retry_job(
    State(state): State<AppState>,
    Path(job_id): Path<i64>,
) -> Result<Json<Option<JobResponse>>, ApiError> {
    state.require_writable()?;
    let job = admin::retry(&state.pool, job_id).await?;
    if job.is_some() {
        state.invalidate_dashboard_caches();
    }
    match job {
        Some(job) => {
            let mut rows = JobResponse::from_rows(&state.pool, vec![job]).await?;
            Ok(Json(Some(rows.remove(0))))
        }
        None => Ok(Json(None)),
    }
}

pub async fn cancel_job(
    State(state): State<AppState>,
    Path(job_id): Path<i64>,
) -> Result<Json<Option<JobResponse>>, ApiError> {
    state.require_writable()?;
    let job = admin::cancel(&state.pool, job_id).await?;
    if job.is_some() {
        state.invalidate_dashboard_caches();
    }
    match job {
        Some(job) => {
            let mut rows = JobResponse::from_rows(&state.pool, vec![job]).await?;
            Ok(Json(Some(rows.remove(0))))
        }
        None => Ok(Json(None)),
    }
}

#[derive(Debug, Deserialize)]
pub struct BulkIdsPayload {
    pub ids: Vec<i64>,
}

/// The jobs a chunked bulk call changed. When a later chunk failed, the
/// earlier chunks stay committed: invalidate the caches for them, then
/// return the error.
fn changed_jobs(
    state: &AppState,
    result: Result<awa_model::BulkIds, awa_model::BulkError<awa_model::BulkIds>>,
) -> Result<awa_model::BulkIds, ApiError> {
    let (outcome, error) = match result {
        Ok(outcome) => (outcome, None),
        Err(err) => (err.partial, Some(err.error)),
    };
    if !outcome.jobs.is_empty() {
        state.invalidate_dashboard_caches();
    }
    match error {
        Some(error) => Err(ApiError::after_partial(
            error,
            crate::error::bulk::Committed {
                changed: outcome.jobs.len() as u64,
                skipped: outcome.skipped,
                conflicts: outcome.conflicts,
            },
        )),
        None => Ok(outcome),
    }
}

#[derive(Debug, Deserialize)]
pub struct BulkRetryPayload {
    pub ids: Vec<i64>,
    /// Return a [`BulkRetryReport`] instead of the array of retried jobs.
    /// A server that predates the field ignores it and returns the array,
    /// so a client that sets it accepts either shape.
    #[serde(default)]
    pub report_skipped: bool,
}

#[derive(Debug, Serialize)]
pub struct BulkRetryReport {
    /// The jobs retried.
    pub jobs: Vec<JobResponse>,
    /// Jobs skipped because a live job holds their unique key.
    pub skipped: u64,
    /// IDs of skipped jobs, at most `bulk::MAX_REPORTED_CONFLICTS`.
    pub conflicts: Vec<i64>,
}

/// The array of retried jobs, the response every client understands, or
/// the report a client asked for with `report_skipped`.
#[derive(Debug, Serialize)]
#[serde(untagged)]
pub enum BulkRetryResponse {
    Jobs(Vec<JobResponse>),
    Report(BulkRetryReport),
}

pub async fn bulk_retry(
    State(state): State<AppState>,
    Json(payload): Json<BulkRetryPayload>,
) -> Result<Json<BulkRetryResponse>, ApiError> {
    state.require_writable()?;
    let outcome = changed_jobs(
        &state,
        admin::bulk_retry_in_batches(&state.pool, &payload.ids, bulk::DEFAULT_BATCH_SIZE).await,
    )?;
    let jobs = JobResponse::from_rows(&state.pool, outcome.jobs).await?;
    Ok(Json(if payload.report_skipped {
        BulkRetryResponse::Report(BulkRetryReport {
            jobs,
            skipped: outcome.skipped,
            conflicts: outcome.conflicts,
        })
    } else {
        BulkRetryResponse::Jobs(jobs)
    }))
}

pub async fn bulk_cancel(
    State(state): State<AppState>,
    Json(payload): Json<BulkIdsPayload>,
) -> Result<Json<Vec<JobResponse>>, ApiError> {
    state.require_writable()?;
    let jobs = changed_jobs(
        &state,
        admin::bulk_cancel_in_batches(&state.pool, &payload.ids, bulk::DEFAULT_BATCH_SIZE).await,
    )?
    .jobs;
    Ok(Json(JobResponse::from_rows(&state.pool, jobs).await?))
}
