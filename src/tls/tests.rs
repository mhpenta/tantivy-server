use super::*;
use rcgen::{generate_simple_self_signed, CertifiedKey, KeyPair};
use rustls_acme::{acme::LETS_ENCRYPT_STAGING_DIRECTORY, CertCache, CertType};
use tokio::io::{AsyncBufReadExt, AsyncReadExt, BufReader};
use tokio::sync::oneshot;
use tokio_rustls::rustls::{ClientConfig, RootCertStore};
use tokio_rustls::TlsConnector;

const HOST: &str = "search.example.com";

fn identity() -> CertifiedKey<KeyPair> {
    generate_simple_self_signed(vec![HOST.to_owned()]).unwrap()
}

fn client(id: &CertifiedKey<KeyPair>) -> ClientConfig {
    let mut roots = RootCertStore::empty();
    roots.add(id.cert.der().clone()).unwrap();
    ClientConfig::builder_with_provider(Arc::new(aws_lc_rs::default_provider()))
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_root_certificates(roots)
        .with_no_client_auth()
}

async fn connect(
    addr: SocketAddr,
    cfg: ClientConfig,
) -> io::Result<tokio_rustls::client::TlsStream<TcpStream>> {
    TlsConnector::from(Arc::new(cfg))
        .connect(HOST.try_into().unwrap(), TcpStream::connect(addr).await?)
        .await
}

struct Running {
    addr: SocketAddr,
    stop: oneshot::Sender<()>,
    task: tokio::task::JoinHandle<io::Result<()>>,
}

impl Running {
    async fn start(tls: Tls) -> Self {
        let tcp = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = tcp.local_addr().unwrap();
        let (stop, rx) = oneshot::channel();
        let router = Router::new().route("/", axum::routing::get(|| async { "ok" }));
        let task = tokio::spawn(tls.serve(tcp, router, async move {
            let _ = rx.await;
        }));
        Self { addr, stop, task }
    }

    async fn request(&self, id: &CertifiedKey<KeyPair>) -> io::Result<()> {
        let mut stream = connect(self.addr, client(id)).await?;
        stream
            .write_all(b"GET / HTTP/1.1\r\nHost: search.example.com\r\nConnection: close\r\n\r\n")
            .await?;
        let mut line = String::new();
        BufReader::new(stream).read_line(&mut line).await?;
        assert_eq!(line, "HTTP/1.1 200 OK\r\n");
        Ok(())
    }

    async fn wait_for(&self, id: &CertifiedKey<KeyPair>) {
        timeout(Duration::from_secs(5), async {
            while self.request(id).await.is_err() {
                sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .expect("expected certificate never served");
    }

    async fn shutdown(self) {
        self.stop.send(()).unwrap();
        timeout(Duration::from_secs(2), self.task)
            .await
            .unwrap()
            .unwrap()
            .unwrap();
    }
}

#[tokio::test]
async fn manual_tls_rejects_bad_pairs_reloads_and_drains_with_stalled_handshakes() {
    let dir = tempfile::tempdir().unwrap();
    let cert_path = dir.path().join("chain.pem");
    let key_path = dir.path().join("key.pem");
    let config = TlsConfig::Manual {
        cert_path: cert_path.clone(),
        key_path: key_path.clone(),
        reload_interval_secs: 1,
    };
    assert!(Tls::prepare(&TlsConfig::Off).await.unwrap().is_none());
    assert!(Tls::prepare(&config).await.is_err());
    let old = identity();
    let new = identity();
    std::fs::write(&cert_path, old.cert.pem()).unwrap();
    std::fs::write(&key_path, new.signing_key.serialize_pem()).unwrap();
    assert!(Tls::prepare(&config).await.is_err());
    std::fs::write(&key_path, old.signing_key.serialize_pem()).unwrap();
    let server = Running::start(Tls::prepare(&config).await.unwrap().unwrap()).await;
    let _slow = TcpStream::connect(server.addr).await.unwrap();
    server.wait_for(&old).await;
    assert!(server.request(&new).await.is_err());

    let mut plain = TcpStream::connect(server.addr).await.unwrap();
    plain
        .write_all(b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n")
        .await
        .unwrap();
    let mut bytes = [0u8; 64];
    let _ = timeout(Duration::from_secs(2), plain.read(&mut bytes))
        .await
        .unwrap();
    assert!(!bytes.starts_with(b"HTTP/"));

    // The two files are intentionally replaced on different polling cycles.
    std::fs::write(&cert_path, new.cert.pem()).unwrap();
    sleep(Duration::from_millis(1200)).await;
    server.request(&old).await.unwrap();
    std::fs::write(&key_path, new.signing_key.serialize_pem()).unwrap();
    server.wait_for(&new).await;
    assert!(server.request(&old).await.is_err());
    server.shutdown().await;
}

#[tokio::test]
async fn acme_serves_cached_identity_after_restart_without_contacting_a_ca() {
    let dir = tempfile::tempdir().unwrap();
    let cache = dir.path().join("acme");
    prepare_cache_dir(&cache).await.unwrap();
    let id = identity();
    let pem = format!("{}\n{}", id.signing_key.serialize_pem(), id.cert.pem());
    DirCache::new(&cache)
        .store_cert(
            &[HOST.to_owned()],
            LETS_ENCRYPT_STAGING_DIRECTORY,
            &CertType::default(),
            pem.as_bytes(),
        )
        .await
        .unwrap();
    let config = TlsConfig::Acme {
        domain: HOST.to_uppercase(),
        email: Some("ops@example.com".into()),
        cache_dir: cache,
        staging: true,
    };
    for _ in 0..2 {
        let server = Running::start(Tls::prepare(&config).await.unwrap().unwrap()).await;
        server.wait_for(&id).await;
        server.shutdown().await;
    }
}

#[cfg(unix)]
#[tokio::test]
async fn acme_cache_must_be_private_on_creation_and_reuse() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempfile::tempdir().unwrap();
    let cache = dir.path().join("keys");
    prepare_cache_dir(&cache).await.unwrap();
    let mode = || std::fs::metadata(&cache).unwrap().permissions().mode() & 0o777;
    assert_eq!(mode(), 0o700);
    for permissions in [0o750, 0o701, 0o755] {
        std::fs::set_permissions(&cache, std::fs::Permissions::from_mode(permissions)).unwrap();
        let err = prepare_cache_dir(&cache).await.unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
        assert!(err.to_string().contains("0700"));
        assert_eq!(mode(), permissions);
    }
    assert_eq!(std::fs::read_dir(cache).unwrap().count(), 0);
}

#[tokio::test]
async fn acme_validation_gets_a_separate_certificate_and_no_http() {
    let dir = tempfile::tempdir().unwrap();
    let validation = identity();
    let cert = dir.path().join("cert.pem");
    let key = dir.path().join("key.pem");
    std::fs::write(&cert, validation.cert.pem()).unwrap();
    std::fs::write(&key, validation.signing_key.serialize_pem()).unwrap();
    let (mut challenge, _) = read_pair(&cert, &key).await.unwrap();
    let mut verifier = client(&validation);
    verifier.alpn_protocols = vec![b"acme-tls/1".to_vec()];
    Arc::get_mut(&mut challenge).unwrap().alpn_protocols = verifier.alpn_protocols.clone();
    let mut tls = Tls::acme(AcmeConfig::new([HOST]).cache(DirCache::new(dir.path().to_owned())));
    // Isolate the listener's TLS-ALPN-01 dispatch from network issuance.
    tls.maintenance = Box::pin(std::future::pending());
    tls.challenge = Some(challenge);
    let server = Running::start(tls).await;
    let mut stream = connect(server.addr, verifier).await.unwrap();
    assert_eq!(
        stream.get_ref().1.alpn_protocol(),
        Some(b"acme-tls/1".as_slice())
    );
    assert_eq!(
        timeout(Duration::from_secs(2), stream.read(&mut [0; 1]))
            .await
            .unwrap()
            .unwrap(),
        0
    );
    assert!(server.request(&validation).await.is_err());
    server.shutdown().await;
}
