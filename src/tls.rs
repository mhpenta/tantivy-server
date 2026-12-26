//! The same Axum router serves HTTP and HTTPS. ACME validation ends at the TLS
//! handshake and never needs an unauthenticated HTTP route or a second port.
use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use axum::serve::Listener;
use axum::Router;
use futures_util::{future::BoxFuture, StreamExt};
use parking_lot::RwLock;
use rustls_acme::{caches::DirCache, is_tls_alpn_challenge, AcmeConfig};
use sha2::{Digest, Sha256};
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::task::JoinSet;
use tokio::time::{sleep, timeout};
use tokio_rustls::rustls::pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer};
use tokio_rustls::rustls::{crypto::aws_lc_rs, ServerConfig};
use tokio_rustls::{server::TlsStream, LazyConfigAcceptor};

use tantivy_server::config::TlsConfig;

type CurrentConfig = Arc<RwLock<Arc<ServerConfig>>>;

pub(super) struct Tls {
    https: CurrentConfig,
    challenge: Option<Arc<ServerConfig>>,
    maintenance: BoxFuture<'static, ()>,
}

impl Tls {
    pub(super) async fn prepare(cfg: &TlsConfig) -> io::Result<Option<Self>> {
        match cfg {
            TlsConfig::Off => Ok(None),
            TlsConfig::Manual {
                cert_path,
                key_path,
                reload_interval_secs,
            } => {
                let (cert_path, key_path) = (cert_path.clone(), key_path.clone());
                let interval = Duration::from_secs(*reload_interval_secs);
                let (initial, mut digest) = read_pair(&cert_path, &key_path).await?;
                let https = Arc::new(RwLock::new(initial));
                let current = Arc::clone(&https);
                let maintenance = Box::pin(async move {
                    loop {
                        sleep(interval).await;
                        match read_pair(&cert_path, &key_path).await {
                            Ok((next, hash)) if hash != digest => {
                                *current.write() = next;
                                digest = hash;
                                tracing::info!("reloaded TLS certificate and key");
                            }
                            Ok(_) => {}
                            Err(error) => {
                                tracing::warn!(%error, "keeping previous TLS certificate")
                            }
                        }
                    }
                });
                Ok(Some(Self {
                    https,
                    challenge: None,
                    maintenance,
                }))
            }
            TlsConfig::Acme {
                domain,
                email,
                cache_dir,
                staging,
            } => {
                prepare_cache_dir(cache_dir).await?;
                let config = AcmeConfig::new([domain.to_ascii_lowercase()])
                    .directory_lets_encrypt(!staging)
                    .contact(email.iter().map(|e| format!("mailto:{e}")))
                    .cache(DirCache::new(cache_dir.clone()));
                tracing::info!(%domain, %staging, "using Let's Encrypt TLS-ALPN-01");
                Ok(Some(Self::acme(config)))
            }
        }
    }

    fn acme(config: AcmeConfig<io::Error>) -> Self {
        let mut state = config.state();
        let challenge = Some(state.challenge_rustls_config());
        let https = Arc::new(RwLock::new(state.default_rustls_config()));
        let maintenance = Box::pin(async move {
            // Polling drives cache load, issuance, backoff and automatic renewal.
            while let Some(event) = state.next().await {
                match event {
                    Ok(event) => tracing::info!(?event, "ACME"),
                    Err(error) => tracing::error!(%error, "ACME"),
                }
            }
        });
        Self {
            https,
            challenge,
            maintenance,
        }
    }

    pub(super) async fn serve(
        self,
        tcp: TcpListener,
        router: Router,
        shutdown: impl Future<Output = ()> + Send + 'static,
    ) -> io::Result<()> {
        let listener = HttpsListener {
            tcp,
            https: self.https,
            challenge: self.challenge,
            pending: JoinSet::new(),
        };
        // Keep certificate maintenance scoped to the lifetime of the server.
        tokio::select! {
            result = axum::serve(listener, router).with_graceful_shutdown(shutdown) => result,
            () = self.maintenance => Err(io::Error::other("TLS maintenance ended unexpectedly")),
        }
    }
}

// Check both new and existing directories before the ACME client loads keys.
// Do not silently chmod an operator-managed directory.
async fn prepare_cache_dir(path: &Path) -> io::Result<()> {
    let path = path.to_owned();
    tokio::task::spawn_blocking(move || {
        let mut builder = std::fs::DirBuilder::new();
        builder.recursive(true);
        #[cfg(unix)]
        {
            use std::os::unix::fs::DirBuilderExt;
            builder.mode(0o700);
        }
        builder.create(&path)?;
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            if std::fs::metadata(&path)?.permissions().mode() & 0o077 != 0 {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    format!(
                        "tls.cache_dir {} must be private (use mode 0700)",
                        path.display()
                    ),
                ));
            }
        }
        // Fail before opening the engine if credentials cannot be persisted.
        tempfile::NamedTempFile::new_in(path)?.close()
    })
    .await
    .map_err(io::Error::other)?
}

async fn read_pair(cert_path: &Path, key_path: &Path) -> io::Result<(Arc<ServerConfig>, [u8; 32])> {
    let read = async |path: &Path| {
        tokio::fs::read(path)
            .await
            .map_err(|e| io::Error::new(e.kind(), format!("cannot read {}: {e}", path.display())))
    };
    let cert = read(cert_path).await?;
    let key = read(key_path).await?;
    let digest = Sha256::new()
        .chain_update(&cert)
        .chain_update(&key)
        .finalize()
        .into();
    let chain = CertificateDer::pem_slice_iter(&cert)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|_| io::Error::other("invalid certificate PEM"))?;
    let key = PrivateKeyDer::from_pem_slice(&key)
        .map_err(|_| io::Error::other("invalid private key PEM"))?;
    // rustls checks the end-entity certificate against the private key.
    let config = ServerConfig::builder_with_provider(Arc::new(aws_lc_rs::default_provider()))
        .with_safe_default_protocol_versions()
        .map_err(io::Error::other)?
        .with_no_client_auth()
        .with_single_cert(chain, key)
        .map_err(io::Error::other)?;
    Ok((Arc::new(config), digest))
}

struct HttpsListener {
    tcp: TcpListener,
    https: CurrentConfig,
    challenge: Option<Arc<ServerConfig>>,
    pending: JoinSet<Option<(TlsStream<TcpStream>, SocketAddr)>>,
}

impl Listener for HttpsListener {
    type Io = TlsStream<TcpStream>;
    type Addr = SocketAddr;

    fn local_addr(&self) -> io::Result<SocketAddr> {
        self.tcp.local_addr()
    }

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        // A slow TLS client must not block accepts or create unbounded handshake tasks.
        const MAX_HANDSHAKES: usize = 256;
        loop {
            tokio::select! {
                result = self.pending.join_next(), if !self.pending.is_empty() => {
                    match result {
                        Some(Ok(Some(connection))) => return connection,
                        Some(Err(error)) => tracing::warn!(%error, "TLS handshake task failed"),
                        _ => {}
                    }
                }
                (tcp, addr) = Listener::accept(&mut self.tcp), if self.pending.len() < MAX_HANDSHAKES => {
                    let config = self.https.read().clone();
                    let challenge = self.challenge.clone();
                    self.pending.spawn(async move {
                        match timeout(Duration::from_secs(10), handshake(tcp, config, challenge)).await {
                            Ok(Ok(stream)) => return stream.map(|s| (s, addr)),
                            Ok(Err(error)) => tracing::debug!(%error, "TLS handshake failed"),
                            Err(_) => tracing::debug!("TLS handshake timed out"),
                        }
                        None
                    });
                }
            }
        }
    }
}

async fn handshake(
    tcp: TcpStream,
    https: Arc<ServerConfig>,
    challenge: Option<Arc<ServerConfig>>,
) -> io::Result<Option<TlsStream<TcpStream>>> {
    let hello = LazyConfigAcceptor::new(Default::default(), tcp).await?;
    if is_tls_alpn_challenge(&hello.client_hello()) {
        let config = challenge.ok_or_else(|| io::Error::other("ACME is disabled"))?;
        hello.into_stream(config).await?.shutdown().await?;
        return Ok(None);
    }
    hello.into_stream(https).await.map(Some)
}

#[cfg(test)]
mod tests;
