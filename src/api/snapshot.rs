use axum::body::Bytes;
use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::Json;
use serde_json::{json, Value};

use crate::api::{decode_path_segment, SharedState};
use crate::backup::{RestoreRequest, SnapshotRequest};
use crate::error::{AppError, Result};

fn require_snapshots(state: &SharedState) -> Result<&std::sync::Arc<crate::backup::BackupManager>> {
    match state.snapshots.as_ref() {
        Some(mgr) if mgr.is_configured() => Ok(mgr),
        _ => Err(AppError::ServiceUnavailable(
            "snapshots are not configured".into(),
        )),
    }
}

pub async fn list_snapshots(State(state): State<SharedState>) -> Result<Json<Value>> {
    let mgr = require_snapshots(&state)?;
    let snapshots = mgr.list_snapshots().await?;
    Ok(Json(json!({ "snapshots": snapshots })))
}

pub async fn create_snapshot(
    State(state): State<SharedState>,
    Path(snapshot): Path<String>,
    body: Bytes,
) -> Result<(StatusCode, Json<Value>)> {
    let name = decode_path_segment(&snapshot);
    let req: SnapshotRequest = if body.is_empty() {
        SnapshotRequest::default()
    } else {
        serde_json::from_slice(&body)?
    };
    let mgr = require_snapshots(&state)?;
    mgr.start_snapshot(&name, req).await?;
    let escaped = percent_encoding::utf8_percent_encode(
        &name,
        percent_encoding::NON_ALPHANUMERIC,
    )
    .to_string();
    Ok((
        StatusCode::ACCEPTED,
        Json(json!({
            "accepted": true,
            "snapshot": name,
            "status_url": format!("/_snapshot/{escaped}/_status")
        })),
    ))
}

pub async fn snapshot_status(
    State(state): State<SharedState>,
    Path(snapshot): Path<String>,
) -> Result<Json<Value>> {
    let name = decode_path_segment(&snapshot);
    let mgr = require_snapshots(&state)?;
    let status = mgr.snapshot_status(&name).await?;
    Ok(Json(serde_json::to_value(status)?))
}

pub async fn restore_snapshot(
    State(state): State<SharedState>,
    Path(snapshot): Path<String>,
    body: Bytes,
) -> Result<Json<Value>> {
    let name = decode_path_segment(&snapshot);
    let req: RestoreRequest = if body.is_empty() {
        RestoreRequest::default()
    } else {
        serde_json::from_slice(&body)?
    };
    let mgr = require_snapshots(&state)?;
    mgr.restore_snapshot(&name, req).await?;
    Ok(Json(json!({
        "accepted": true,
        "snapshot": name
    })))
}
