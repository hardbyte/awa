use axum::extract::{Query, State};
use axum::response::{IntoResponse, Response};
use serde::{Deserialize, Serialize};

use awa_model::admin;
use awa_model::runtime_control::{self, RuntimeControlStatus};
use awa_model::storage;
use awa_model::AwaError;

use crate::error::ApiError;
use crate::state::AppState;

/// Query parameters accepted by `GET /api/storage`.
///
/// `history=true` opts in to the epoch-anchored backlog history field on
/// the response. The 0.6 server has no persistent store for these samples
/// (see #180), so the field is currently an empty slice — clients
/// accumulate samples themselves, keyed by `transition_epoch`. The query
/// param exists so the contract is stable for future versions that may
/// add a server-side ring buffer without changing the API shape.
#[derive(Debug, Default, Deserialize)]
pub struct StorageQuery {
    #[serde(default)]
    pub history: bool,
}

pub async fn get_runtime(State(state): State<AppState>) -> Result<Response, ApiError> {
    let pool = state.pool.clone();
    let overview = state
        .cache
        .runtime
        .get(|| admin::runtime_overview(&pool))
        .await?;
    Ok(overview.into_response())
}

/// Why `GET /api/runtime/controls` has no control status to report.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ControlsUnavailable {
    /// The schema predates v067, so there is no control to read.
    NotInstalled,
    /// The server's database role cannot read the control tables.
    NotPermitted,
    /// The control row was deleted, which keeps every runtime from pruning.
    RowMissing,
}

/// Body of `GET /api/runtime/controls`. Exactly one field is set.
#[derive(Debug, Clone, Serialize)]
pub struct RuntimeControls {
    pub prune: Option<RuntimeControlStatus>,
    pub unavailable: Option<ControlsUnavailable>,
}

/// The reason a status read failed, when it is a state of the installation
/// that repeating the read won't change.
fn controls_unavailable(error: &AwaError) -> Option<ControlsUnavailable> {
    match error {
        AwaError::Database(sqlx::Error::RowNotFound) => Some(ControlsUnavailable::RowMissing),
        AwaError::Database(sqlx::Error::Database(database)) => match database.code().as_deref() {
            Some("42P01") => Some(ControlsUnavailable::NotInstalled),
            Some("42501") => Some(ControlsUnavailable::NotPermitted),
            _ => None,
        },
        _ => None,
    }
}

/// The maintenance prune control and whether the fleet has confirmed it. Halt
/// and resume stay with `awa control`, whose operator role this server's
/// database role need not hold.
pub async fn get_runtime_controls(State(state): State<AppState>) -> Result<Response, ApiError> {
    let pool = state.pool.clone();
    let controls = state
        .cache
        .runtime_controls
        .get(|| async {
            match runtime_control::status(&pool).await {
                Ok(status) => Ok(RuntimeControls {
                    prune: Some(status),
                    unavailable: None,
                }),
                Err(error) => match controls_unavailable(&error) {
                    Some(reason) => Ok(RuntimeControls {
                        prune: None,
                        unavailable: Some(reason),
                    }),
                    None => Err(error),
                },
            }
        })
        .await?;
    Ok(controls.into_response())
}

pub async fn list_queue_runtime(State(state): State<AppState>) -> Result<Response, ApiError> {
    let pool = state.pool.clone();
    let summary = state
        .cache
        .queue_runtime
        .get(|| admin::queue_runtime_summary(&pool))
        .await?;
    Ok(summary.into_response())
}

pub async fn get_storage(
    State(state): State<AppState>,
    Query(query): Query<StorageQuery>,
) -> Result<Response, ApiError> {
    let pool = state.pool.clone();
    let mut report = state
        .cache
        .storage
        .get(|| storage::status_report(&pool))
        .await?;
    if query.history {
        // Per #180 (rejected new audit table) the 0.6 server doesn't
        // accumulate samples. We still return the field — as an empty
        // vector — so clients can rely on its presence to detect the
        // contract and start their own client-side accumulation.
        report = report.map(|report| report.history = Some(Vec::new()));
    }
    Ok(report.into_response())
}
