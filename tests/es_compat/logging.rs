//! Run in a separate test process because tracing caches callsite interest
//! across threads. Other HTTP tests must not register the request event first.

mod app;

use std::fs::{self, File};

use axum::body::Body;
use axum::http::{Request, StatusCode};
use serde_json::Value;
use tantivy_server::{config::LogFormat, logging::build_subscriber};
use tempfile::TempDir;
use tower::ServiceExt;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn structured_json_http_request_logging_is_flat_and_correlated(
) -> Result<(), Box<dyn std::error::Error>> {
    let tmp = TempDir::new()?;
    let log = tmp.path().join("requests.jsonl");
    let subscriber = build_subscriber("info", LogFormat::Json, File::create(&log)?);
    tracing::subscriber::set_global_default(subscriber)?;
    let (app, engine) = app::test_app(&tmp);

    // Exercise the same log callsite from another task before the health request.
    let requests = [("/", "trace-req-41"), ("/_cluster/health", "trace-req-42")];
    for (path, id) in requests {
        let req = Request::get(path)
            .header("x-request-id", id)
            .body(Body::empty())?;
        let resp = tokio::spawn(app.clone().oneshot(req)).await??;
        assert_eq!(resp.status(), StatusCode::OK);
        assert_eq!(resp.headers()["x-request-id"], id);
    }
    engine.shutdown().await?;

    let output = fs::read_to_string(log)?;
    let events = output
        .lines()
        .map(serde_json::from_str::<Value>)
        .collect::<Result<Vec<_>, _>>()?;
    let mut logs = events
        .iter()
        .filter(|event| event["message"] == "http request");
    for (path, id) in requests {
        let event = logs
            .next()
            .unwrap_or_else(|| panic!("missing request log for {id}, got:\n{output}"));
        assert_eq!(event["level"], "INFO");
        assert_eq!(event["request_id"], id);
        assert_eq!(event["method"], "GET");
        assert_eq!(event["route"], path);
        assert_eq!(event["path"], path);
        assert_eq!(event["status"], 200);
        assert!(event["duration_ms"].is_u64());
        assert!(event.get("fields").is_none());
    }
    assert!(
        logs.next().is_none(),
        "unexpected request log, got:\n{output}"
    );
    Ok(())
}
