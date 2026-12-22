use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;

#[cfg(target_os = "linux")]
#[global_allocator]
static GLOBAL: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

use clap::Parser;
use tokio::net::TcpListener;

use tantivy_server::api::{build_router, AppState};
use tantivy_server::backup::cron::BackupScheduler;
use tantivy_server::backup::BackupManager;
use tantivy_server::config::Config;
use tantivy_server::engine::Engine;
use tantivy_server::error::{AppError, Result};
use tantivy_server::metrics::Metrics;

#[derive(Parser, Debug)]
#[command(
    name = "tantivy-server",
    version = concat!(env!("CARGO_PKG_VERSION"), " (", env!("TANTIVY_SERVER_GIT_REVISION"), ")"),
    about = "Single-node ES-compatible search server on Tantivy"
)]
struct Cli {
    /// Path to YAML configuration file (overrides TANTIVY_SERVER_CONFIG)
    #[arg(short, long)]
    config: Option<PathBuf>,
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();
    let cfg_path = cli.config.or_else(|| {
        std::env::var("TANTIVY_SERVER_CONFIG")
            .ok()
            .map(PathBuf::from)
    });

    let cfg = match Config::load(cfg_path.as_deref()) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("failed to load config: {e}");
            return ExitCode::FAILURE;
        }
    };

    tantivy_server::logging::init(&cfg.logging.level, cfg.logging.format);
    tantivy_server::logging::install_panic_hook();

    match run(cfg).await {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            tracing::error!(%error, "server failed");
            ExitCode::FAILURE
        }
    }
}

async fn run(cfg: Config) -> Result<()> {
    // Validate and bind before starting writers or scheduling any backups.
    let addr: SocketAddr = format!("{}:{}", cfg.server.host, cfg.server.port)
        .parse()
        .map_err(|e| AppError::Invalid(format!("invalid listen address: {e}")))?;
    let listener = TcpListener::bind(addr)
        .await
        .map_err(|e| AppError::Internal(format!("failed to bind TCP listener {addr}: {e}")))?;
    let engine = Arc::new(Engine::open(cfg.data.clone(), cfg.writer.clone())?);
    let result = serve(cfg, listener, Arc::clone(&engine)).await;
    tracing::info!("shutting down search engine...");
    engine.shutdown().await;
    tracing::info!("shutdown complete");
    result
}

async fn serve(cfg: Config, listener: TcpListener, engine: Arc<Engine>) -> Result<()> {
    let addr = listener.local_addr()?;
    let metrics = Arc::new(Metrics::new());
    let snapshots = BackupManager::from_config(
        cfg.backup.clone(),
        Arc::clone(&engine),
        Arc::clone(&metrics),
    )?
    .map(Arc::new);
    let mut scheduler = match &snapshots {
        Some(mgr) => BackupScheduler::start(&cfg.backup, Arc::clone(mgr))?,
        None => None,
    };

    let state = AppState {
        engine,
        config: Arc::new(cfg),
        metrics,
        snapshots: snapshots.clone(),
        version: env!("CARGO_PKG_VERSION").to_string(),
    };

    if !state.config.auth.enabled && !addr.ip().is_loopback() {
        tracing::warn!(
            %addr,
            "authentication is disabled on a non-loopback address; anyone who can reach it can read and delete data"
        );
    }

    let router = build_router(state);
    tracing::info!(%addr, revision = env!("TANTIVY_SERVER_GIT_REVISION"), "tantivy-server listening");
    let result = axum::serve(listener, router)
        .with_graceful_shutdown(shutdown_signal())
        .await;

    if let Some(ref mut s) = scheduler {
        s.stop().await;
    }
    if let Some(ref mgr) = snapshots {
        mgr.stop().await;
    }
    result.map_err(AppError::from)
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };
    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        }
    };
    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {},
        _ = terminate => {},
    }
}
