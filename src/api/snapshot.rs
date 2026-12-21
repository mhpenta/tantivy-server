use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::Json;
use serde::Serialize;

use super::json::DefaultJson;
use crate::api::{decode_path_segment, SharedState};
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

pub async fn list_snapshots(State(state): State<SharedState>) -> Result<Json<SnapshotList>> {
    let mgr = require_snapshots(&state)?;
    let snapshots = mgr.list_snapshots().await?;
    Ok(Json(SnapshotList { snapshots }))
}

pub async fn create_snapshot(
    State(state): State<SharedState>,
    Path(snapshot): Path<String>,
    DefaultJson(req): DefaultJson<SnapshotRequest>,
) -> Result<(StatusCode, Json<Accepted>)> {
    let name = decode_path_segment(&snapshot);
    let mgr = require_snapshots(&state)?;
    mgr.start_snapshot(&name, req).await?;
    let escaped = percent_encoding::utf8_percent_encode(
        &name,
        percent_encoding::NON_ALPHANUMERIC,
    )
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

pub async fn snapshot_status(
    State(state): State<SharedState>,
    Path(snapshot): Path<String>,
) -> Result<Json<SnapshotStatus>> {
    let name = decode_path_segment(&snapshot);
    let mgr = require_snapshots(&state)?;
    let status = mgr.snapshot_status(&name).await?;
    Ok(Json(status))
}

pub async fn restore_snapshot(
    State(state): State<SharedState>,
    Path(snapshot): Path<String>,
    DefaultJson(req): DefaultJson<RestoreRequest>,
) -> Result<Json<Accepted>> {
    let name = decode_path_segment(&snapshot);
    let mgr = require_snapshots(&state)?;
    mgr.restore_snapshot(&name, req).await?;
    Ok(Json(Accepted {
        accepted: true,
        snapshot: name,
        status_url: None,
    }))
}
