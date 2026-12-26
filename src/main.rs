//! Run the HTTP server with optional TLS and scheduled backups.
mod tls;

use std::net::{AddrParseError, IpAddr, SocketAddr};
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
use tantivy_server::config::{Config, TlsConfig};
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
    let cfg_path = cli
        .config
        .or_else(|| std::env::var_os("TANTIVY_SERVER_CONFIG").map(PathBuf::from));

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

fn listen_address(host: &str, port: u16) -> std::result::Result<SocketAddr, AddrParseError> {
    // Keep bracketed IPv6, including numeric scope IDs, working for existing configs.
    if host.starts_with('[') {
        return format!("{host}:{port}").parse();
    }
    Ok(SocketAddr::new(host.parse::<IpAddr>()?, port))
}

async fn run(cfg: Config) -> Result<()> {
    // Validate and bind before starting writers or scheduling any backups.
    let addr = listen_address(&cfg.server.host, cfg.server.port)
        .map_err(|e| AppError::Invalid(format!("invalid listen address: {e}")))?;
    let listener = TcpListener::bind(addr)
        .await
        .map_err(|e| AppError::Internal(format!("failed to bind TCP listener {addr}: {e}")))?;
    let tls = tls::Tls::prepare(&cfg.tls)
        .await
        .map_err(|e| AppError::Invalid(format!("TLS configuration failed: {e}")))?;
    let engine = Engine::open(cfg.data.clone(), cfg.writer.clone())?;
    let result = serve(cfg, listener, tls, engine.clone()).await;
    tracing::info!("shutting down search engine...");
    let result = result.and(engine.shutdown().await);
    if result.is_ok() {
        tracing::info!("shutdown complete");
    }
    result
}

async fn serve(
    cfg: Config,
    listener: TcpListener,
    tls: Option<tls::Tls>,
    engine: Engine,
) -> Result<()> {
    let addr = listener.local_addr()?;
    if matches!(cfg.tls, TlsConfig::Acme { .. }) && addr.port() != 443 {
        tracing::info!(%addr, "ACME TLS-ALPN-01 requires forwarding public TCP port 443 to this listener without TLS termination");
    }
    let shutdown = shutdown_signal()
        .map_err(|e| AppError::Internal(format!("failed to register shutdown signals: {e}")))?;
    let metrics = Arc::new(Metrics::new());
    // Configuring a path-style S3 profile may invoke the AWS CLI.
    let snapshots = {
        let backup = cfg.backup.clone();
        let engine = engine.clone();
        let metrics = Arc::clone(&metrics);
        tokio::task::spawn_blocking(move || BackupManager::from_config(backup, engine, metrics))
            .await??
            .map(Arc::new)
    };
    let scheduler = match &snapshots {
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
    tracing::info!(%addr, https = tls.is_some(), revision = env!("TANTIVY_SERVER_GIT_REVISION"), "tantivy-server listening");
    let result = match tls {
        Some(tls) => tls.serve(listener, router, shutdown).await,
        None => {
            axum::serve(listener, router)
                .with_graceful_shutdown(shutdown)
                .await
        }
    };

    let stopped = match scheduler {
        Some(scheduler) => scheduler.stop().await,
        None => Ok(()),
    };
    // Drain in-flight snapshots even if the scheduler task failed.
    if let Some(mgr) = snapshots {
        mgr.stop().await;
    }
    result.map_err(AppError::from).and(stopped)
}

// Register before serving so setup errors fail startup and reach main.
#[cfg(unix)]
fn shutdown_signal() -> std::io::Result<impl std::future::Future<Output = ()>> {
    use tokio::signal::unix::{signal, SignalKind};
    let mut interrupt = signal(SignalKind::interrupt())?;
    let mut terminate = signal(SignalKind::terminate())?;
    Ok(async move {
        tokio::select! {
            Some(()) = interrupt.recv() => {},
            Some(()) = terminate.recv() => {},
            else => tracing::error!("shutdown signal streams closed"),
        }
    })
}

#[cfg(windows)]
fn shutdown_signal() -> std::io::Result<impl std::future::Future<Output = ()>> {
    let mut interrupt = tokio::signal::windows::ctrl_c()?;
    Ok(async move {
        if interrupt.recv().await.is_none() {
            tracing::error!("shutdown signal stream closed");
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn listen_address_accepts_ip_literals_and_preserves_ipv6_scopes() {
        for (host, expected) in [
            ("127.0.0.1", "127.0.0.1:9200"),
            ("::1", "[::1]:9200"),
            ("[::1]", "[::1]:9200"),
            ("[fe80::1%3]", "[fe80::1%3]:9200"),
        ] {
            assert_eq!(listen_address(host, 9200).unwrap().to_string(), expected);
        }
        for host in ["[::1", "127.0.0.1:42", "localhost"] {
            assert!(listen_address(host, 9200).is_err());
        }
    }
}
