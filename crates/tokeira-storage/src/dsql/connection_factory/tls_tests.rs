//! SQLx chooses its own provider from Cargo features. Exercise that choice
//! independently of any provider installed by the executable.

#[path = "../../../tests/support/tls.rs"]
mod peer;

use std::{
    io,
    sync::{Arc, Mutex},
    task::{Context, Poll},
};

#[cfg(feature = "dsql-integration")]
use anyhow::Context as _;
use sqlx::{Connection, PgConnection, postgres::PgSslMode};
use sqlx_core::{
    io::ReadBuf,
    net::{
        Socket, SocketIntoBox,
        tls::{self, CertificateInput, TlsConfig},
    },
};
#[cfg(feature = "dsql-integration")]
use tokio::net::TcpStream;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::TcpListener,
};
use tokio_rustls::{
    TlsAcceptor,
    rustls::{
        ServerConnection,
        crypto::{SupportedKxGroup, aws_lc_rs::kx_group},
    },
};
#[cfg(feature = "dsql-integration")]
use tokio_rustls::{
    TlsConnector,
    rustls::{ClientConfig, RootCertStore, crypto::aws_lc_rs, pki_types::ServerName},
};

use super::ConnectionFactory;

// PostgreSQL SSLRequest is an eight-byte message with request code 80877103.
const SSL_REQUEST: [u8; 8] = [0, 0, 0, 8, 4, 210, 22, 47];

// SQLx's TLS boundary takes a Socket. Drive the peer synchronously on each
// write so the test needs no listener and observes the actual SQLx handshake.
struct Peer(Arc<Mutex<ServerConnection>>);

impl Socket for Peer {
    fn try_read(&mut self, buf: &mut dyn ReadBuf) -> io::Result<usize> {
        self.0.lock().unwrap().write_tls(&mut buf.init_mut())
    }

    fn try_write(&mut self, mut buf: &[u8]) -> io::Result<usize> {
        let mut server = self.0.lock().unwrap();
        let n = server.read_tls(&mut buf)?;
        server.process_new_packets().map_err(io::Error::other)?;
        Ok(n)
    }

    fn poll_read_ready(&mut self, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_write_ready(&mut self, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(&mut self, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

async fn sqlx_handshake(only: &'static dyn SupportedKxGroup) {
    let (server, cert) = peer::server(only);
    let server = Arc::new(Mutex::new(ServerConnection::new(server).unwrap()));
    let options = ConnectionFactory::new("localhost", "us-east-1")
        .unwrap()
        .pg_options;
    assert!(matches!(options.get_ssl_mode(), PgSslMode::VerifyFull));
    let root = CertificateInput::Inline(
        pem::encode(&pem::Pem::new("CERTIFICATE", cert.as_ref())).into_bytes(),
    );
    let config = TlsConfig {
        hostname: options.get_host(),
        accept_invalid_certs: false,
        accept_invalid_hostnames: false,
        root_cert_path: Some(&root),
        client_cert_path: None,
        client_key_path: None,
    };
    let _client = tls::handshake(Peer(server.clone()), config, SocketIntoBox)
        .await
        .unwrap();
    let server = server.lock().unwrap();
    assert!(!server.is_handshaking());
    let negotiated = server.negotiated_key_exchange_group().unwrap().name();
    peer::check_exchange(negotiated, only);
}

#[tokio::test]
async fn sqlx_negotiates_hybrid() {
    sqlx_handshake(kx_group::X25519MLKEM768).await;
}

#[tokio::test]
async fn sqlx_negotiates_classical() {
    sqlx_handshake(kx_group::X25519).await;
}

async fn postgres_handshake(only: &'static dyn SupportedKxGroup) {
    let (server, cert) = peer::server(only);
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let options = ConnectionFactory::new("127.0.0.1", "us-east-1")
        .unwrap()
        .pg_options
        .port(listener.local_addr().unwrap().port())
        .ssl_root_cert_from_pem(
            pem::encode(&pem::Pem::new("CERTIFICATE", cert.as_ref())).into_bytes(),
        );
    assert!(matches!(options.get_ssl_mode(), PgSslMode::VerifyFull));

    let respond = async {
        let (mut socket, _) = listener.accept().await?;
        let mut request = [0; 8];
        socket.read_exact(&mut request).await?;
        assert_eq!(request, SSL_REQUEST);
        socket.write_all(b"S").await?;
        let mut stream = TlsAcceptor::from(server).accept(socket).await?;
        let negotiated = stream
            .get_ref()
            .1
            .negotiated_key_exchange_group()
            .unwrap()
            .name();
        // SQLx returns a connection only after the PostgreSQL startup
        // exchange. Accept the startup packet without requesting credentials.
        let size = stream.read_u32().await?;
        let mut startup = (&mut stream).take(u64::from(size - 4));
        tokio::io::copy(&mut startup, &mut tokio::io::sink()).await?;
        stream.write_all(b"R\0\0\0\x08\0\0\0\0Z\0\0\0\x05I").await?;
        stream.flush().await?;
        Ok::<_, sqlx::Error>(negotiated)
    };
    let (_, negotiated) = tokio::time::timeout(super::CONNECT_TIMEOUT, async {
        tokio::try_join!(PgConnection::connect_with(&options), respond)
    })
    .await
    .unwrap()
    .unwrap();
    peer::check_exchange(negotiated, only);
}

#[tokio::test]
async fn postgres_negotiates_hybrid() {
    postgres_handshake(kx_group::X25519MLKEM768).await;
}

#[tokio::test]
async fn postgres_negotiates_classical() {
    postgres_handshake(kx_group::X25519).await;
}

#[cfg(feature = "dsql-integration")]
#[tokio::test]
#[ignore = "requires an operator-selected Aurora DSQL endpoint"]
#[allow(clippy::print_stderr)] // The live run retains the endpoint's TLS selection.
async fn dsql_live_tls_key_exchange() -> anyhow::Result<()> {
    // Both configuration and handshake errors can include the endpoint.
    // Drop the entire error chain before the test harness prints it.
    let negotiated = live_key_exchange()
        .await
        .map_err(|_| anyhow::anyhow!("DSQL TLS key exchange probe failed"))?;
    eprintln!("DSQL negotiated {negotiated:?}");
    Ok(())
}

#[cfg(feature = "dsql-integration")]
async fn live_key_exchange() -> anyhow::Result<tokio_rustls::rustls::NamedGroup> {
    let endpoint = std::env::var("TOKEIRA_DSQL_TEST_ENDPOINT")?;
    let region = std::env::var("TOKEIRA_DSQL_TEST_REGION")?;
    let options = ConnectionFactory::new(&endpoint, &region)?.pg_options;
    // SQLx hides the negotiated session. Stop at the TLS boundary, before
    // any IAM exchange, with the same provider and roots as sqlx-core 0.9.0
    // (src/net/tls/tls_rustls.rs:94-108,211-214).
    let config = ClientConfig::builder_with_provider(aws_lc_rs::default_provider().into())
        .with_safe_default_protocol_versions()?
        .with_root_certificates(RootCertStore::from_iter(
            webpki_roots::TLS_SERVER_ROOTS.iter().cloned(),
        ))
        .with_no_client_auth();
    let name = ServerName::try_from(options.get_host().to_owned())?;
    let tls = TlsConnector::from(Arc::new(config));
    let stream = tokio::time::timeout(super::CONNECT_TIMEOUT, async {
        let mut socket = TcpStream::connect((options.get_host(), options.get_port())).await?;
        socket.write_all(&SSL_REQUEST).await?;
        anyhow::ensure!(
            socket.read_u8().await? == b'S',
            "DSQL declined PostgreSQL SSLRequest"
        );
        Ok::<_, anyhow::Error>(tls.connect(name, socket).await?)
    })
    .await??;
    let negotiated = stream
        .get_ref()
        .1
        .negotiated_key_exchange_group()
        .context("DSQL did not negotiate a key exchange")?
        .name();
    Ok(negotiated)
}
