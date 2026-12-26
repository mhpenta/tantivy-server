use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::Json;
use serde::Serialize;

use super::json::DefaultJson;
use super::{ApiResult, SharedState};
use crate::backup::{RestoreRequest, SnapshotRequest, SnapshotStatus, SnapshotSummary};
use crate::error::{AppError, Result};

fn require_snapshots(state: &SharedState) -> Result<&std::sync::Arc<crate::backup::BackupManager>> {
    state
        .snapshots
        .as_ref()
        .ok_or_else(|| AppError::ServiceUnavailable("snapshots are not configured".into()))
}

#[derive(Serialize)]
pub(super) struct SnapshotList {
    snapshots: Vec<SnapshotSummary>,
}

#[derive(Serialize)]
pub(super) struct Accepted {
    accepted: bool,
    snapshot: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    status_url: Option<String>,
}

pub(super) async fn list_snapshots(
    State(state): State<SharedState>,
) -> ApiResult<Json<SnapshotList>> {
    let mgr = require_snapshots(&state)?;
    let snapshots = mgr.list_snapshots().await?;
    Ok(Json(SnapshotList { snapshots }))
}

pub(super) async fn create_snapshot(
    State(state): State<SharedState>,
    Path(name): Path<String>,
    DefaultJson(req): DefaultJson<SnapshotRequest>,
) -> ApiResult<(StatusCode, Json<Accepted>)> {
    let mgr = require_snapshots(&state)?;
    mgr.start_snapshot(&name, req).await?;
    let escaped = percent_encoding::utf8_percent_encode(&name, percent_encoding::NON_ALPHANUMERIC)
        .to_string();
    Ok((
        StatusCode::ACCEPTED,
        Json(Accepted {
            accepted: true,
            snapshot: name,
            status_url: Some(format!("/_snapshot/{escaped}/_status")),
        }),
    ))
}

pub(super) async fn snapshot_status(
    State(state): State<SharedState>,
    Path(name): Path<String>,
) -> ApiResult<Json<SnapshotStatus>> {
    let mgr = require_snapshots(&state)?;
    let status = mgr.snapshot_status(&name).await?;
    Ok(Json(status))
}

pub(super) async fn restore_snapshot(
    State(state): State<SharedState>,
    Path(name): Path<String>,
    DefaultJson(req): DefaultJson<RestoreRequest>,
) -> ApiResult<Json<Accepted>> {
    let mgr = require_snapshots(&state)?;
    mgr.restore_snapshot(&name, req).await?;
    Ok(Json(Accepted {
        accepted: true,
        snapshot: name,
        status_url: None,
    }))
}
