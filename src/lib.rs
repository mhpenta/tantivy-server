pub mod api;
pub mod backup;
pub mod config;
pub mod engine;
pub mod error;
pub mod logging;
pub mod metrics;

/// Run synchronous filesystem or CPU work on the blocking pool and surface
/// worker panics through the same error path as the operation itself.
pub(crate) async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> error::Result<T> + Send + 'static,
) -> error::Result<T> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|err| error::AppError::Internal(format!("blocking task failed: {err}")))?
}
