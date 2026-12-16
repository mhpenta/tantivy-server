use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use clap::Parser;
use tokio::net::TcpListener;
use tracing_subscriber::EnvFilter;

use tantivy_server::api::{build_router, AppState};
use tantivy_server::backup::cron::BackupScheduler;
use tantivy_server::backup::BackupManager;
use tantivy_server::config::Config;
use tantivy_server::engine::Engine;
use tantivy_server::metrics::Metrics;

#[derive(Parser, Debug)]
#[command(name = "tantivy-server", about = "Single-node ES-compatible search server on Tantivy")]
struct Cli {
    /// Path to YAML configuration file (overrides TANTIVY_SERVER_CONFIG)
    #[arg(short, long)]
    config: Option<PathBuf>,
}

#[tokio::main]
async fn main() {
    let cli = Cli::parse();
    let cfg_path = cli
        .config
        .or_else(|| std::env::var("TANTIVY_SERVER_CONFIG").ok().map(PathBuf::from));

    let cfg = match Config::load(cfg_path.as_deref()) {
        Ok(c) => c,
        Err(e) => {
            eprintln!("failed to load config: {e}");
            std::process::exit(1);
        }
    };

    init_logging(&cfg.logging.level, &cfg.logging.format);

    let metrics = Arc::new(Metrics::new());

    let engine = match Engine::open(cfg.data.clone(), cfg.writer.clone()) {
        Ok(e) => Arc::new(e),
        Err(e) => {
            tracing::error!(error = %e, "failed to initialize search engine");
            std::process::exit(1);
        }
    };

    let snapshots = match BackupManager::new(
        cfg.backup.clone(),
        Arc::clone(&engine),
        Arc::clone(&metrics),
    ) {
        Ok(mgr) => {
            if mgr.is_configured() {
                Some(Arc::new(mgr))
            } else {
                None
            }
        }
        Err(e) => {
            tracing::error!(error = %e, "failed to initialize backup manager");
            std::process::exit(1);
        }
    };

    let mut scheduler = if let Some(ref mgr) = snapshots {
        match BackupScheduler::start(&cfg.backup, Arc::clone(mgr)) {
            Ok(s) => s,
            Err(e) => {
                tracing::error!(error = %e, "failed to start backup scheduler");
                std::process::exit(1);
            }
        }
    } else {
        None
    };

    let addr: SocketAddr = format!("{}:{}", cfg.server.host, cfg.server.port)
        .parse()
        .unwrap_or_else(|e| {
            tracing::error!(error = %e, "invalid listen address");
            std::process::exit(1);
        });

    let state = AppState {
        engine: Arc::clone(&engine),
        config: Arc::new(cfg),
        metrics,
        snapshots: snapshots.clone(),
        version: env!("CARGO_PKG_VERSION").to_string(),
    };

    let router = build_router(state);
    let listener = TcpListener::bind(addr).await.unwrap_or_else(|e| {
        tracing::error!(error = %e, %addr, "failed to bind TCP listener");
        std::process::exit(1);
    });

    tracing::info!(%addr, "tantivy-server listening");

    axum::serve(listener, router)
        .with_graceful_shutdown(shutdown_signal())
        .await
        .unwrap_or_else(|e| {
            tracing::error!(error = %e, "server error");
        });

    if let Some(ref mut s) = scheduler {
        s.stop().await;
    }
    if let Some(ref mgr) = snapshots {
        mgr.stop().await;
    }
    tracing::info!("shutting down search engine...");
    engine.shutdown().await;
    tracing::info!("shutdown complete");
}

fn init_logging(level: &str, format: &str) {
    let filter = EnvFilter::try_new(level).unwrap_or_else(|_| EnvFilter::new("info"));
    if format == "text" {
        tracing_subscriber::fmt().with_env_filter(filter).init();
    } else {
        tracing_subscriber::fmt()
            .json()
            .with_env_filter(filter)
            .init();
    }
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
