//! Nexus uses the same TLS policy for operations, completion callbacks and
//! manual runtimes, including in applications that embed the runtime.

use rustls::{ClientConfig, RootCertStore};

/// Preserve reqwest's trust sources even when the host application chooses
/// a different process-wide provider.
pub(super) fn builder() -> reqwest::ClientBuilder {
    // A preconfigured client bypasses reqwest's root loading and ALPN.
    // Preserve both enabled root sources and its treatment of malformed
    // native certificates (reqwest 0.12.28, src/async_impl/client.rs:686-732).
    let mut roots = RootCertStore::from_iter(webpki_roots::TLS_SERVER_ROOTS.iter().cloned());
    let (valid, invalid) =
        roots.add_parsable_certificates(rustls_native_certs::load_native_certs().certs);
    assert!(
        valid > 0 || invalid == 0,
        "zero valid certificates found in native root store"
    );
    with_roots(roots)
}

fn with_roots(roots: RootCertStore) -> reqwest::ClientBuilder {
    // `super::redirect` follows the redirects.
    reqwest::Client::builder()
        .use_preconfigured_tls(config(roots))
        .redirect(reqwest::redirect::Policy::none())
}

fn config(roots: RootCertStore) -> ClientConfig {
    // Match the first TLS 1.3 offer in Go 1.26.8 (src/crypto/tls/defaults.go:21-35,
    // common/auth/tls_config_helper.go:20-55 @ v1.32.0). The provider's
    // other exchanges keep classical-only endpoints reachable.
    let mut tls =
        ClientConfig::builder_with_provider(rustls::crypto::aws_lc_rs::default_provider().into())
            .with_safe_default_protocol_versions()
            .expect("the default provider supports the default TLS versions")
            .with_root_certificates(roots)
            .with_no_client_auth();
    tls.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
    tls
}

#[cfg(test)]
mod peer;

#[cfg(test)]
mod tests {
    use rustls::{
        RootCertStore,
        crypto::{SupportedKxGroup, aws_lc_rs::kx_group},
        pki_types::ServerName,
    };
    use tokio::{
        io::{AsyncBufReadExt, AsyncWriteExt, BufReader, duplex},
        net::TcpListener,
    };
    use tokio_rustls::{LazyConfigAcceptor, TlsAcceptor, TlsConnector};

    use super::{config, peer};
    use crate::{
        nexus::{NEXUS_REQUEST_TIMEOUT, NexusCancelResult, NexusHttpClient, NexusRequestOptions},
        nexus_http::{HttpNexusClient, HttpNexusCompletionClient},
    };

    #[test]
    fn hybrid_is_offered_first() {
        let tls = config(RootCertStore::empty());
        assert_eq!(
            tls.crypto_provider().kx_groups[0].name(),
            kx_group::X25519MLKEM768.name()
        );
        assert_eq!(tls.alpn_protocols, [b"h2".to_vec(), b"http/1.1".to_vec()]);
    }

    async fn check_first_offer(client: reqwest::Client) {
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let url = format!("https://{}", listener.local_addr().unwrap());
        let request = client
            .get(url)
            .timeout(NEXUS_REQUEST_TIMEOUT.unsigned_abs())
            .send();
        // Read the ClientHello before certificate verification so the test
        // exercises the production constructor without replacing its roots.
        let hello = async {
            let (socket, _) = listener.accept().await.unwrap();
            LazyConfigAcceptor::new(rustls::server::Acceptor::default(), socket)
                .await
                .unwrap()
        };
        let handshake = tokio::select! {
            hello = hello => hello,
            result = request => panic!("request ended before ClientHello: {result:?}"),
        };
        assert_eq!(
            handshake.client_hello().named_groups().unwrap().first(),
            Some(&kx_group::X25519MLKEM768.name())
        );
    }

    #[tokio::test]
    async fn nexus_operation_client_offers_hybrid_first() {
        check_first_offer(HttpNexusClient::new().http).await;
    }

    #[tokio::test]
    async fn nexus_completion_client_offers_hybrid_first() {
        check_first_offer(HttpNexusCompletionClient::new().http).await;
    }

    async fn nexus_handshake(only: &'static dyn SupportedKxGroup) {
        let (server, cert) = peer::server(only);
        let mut roots = RootCertStore::empty();
        roots.add(cert).unwrap();
        let client = TlsConnector::from(std::sync::Arc::new(config(roots)));
        let server = TlsAcceptor::from(server);
        let (outgoing, incoming) = duplex(16 * 1024);
        let (client, server) = tokio::try_join!(
            client.connect(ServerName::try_from("localhost").unwrap(), outgoing),
            server.accept(incoming)
        )
        .unwrap();
        let negotiated = client
            .get_ref()
            .1
            .negotiated_key_exchange_group()
            .unwrap()
            .name();
        peer::check_exchange(negotiated, only);
        assert_eq!(
            server
                .get_ref()
                .1
                .negotiated_key_exchange_group()
                .unwrap()
                .name(),
            negotiated
        );
    }

    #[tokio::test]
    async fn nexus_requires_a_trusted_certificate_for_the_requested_host() {
        for (host, trust_peer) in [("localhost", false), ("other.invalid", true)] {
            let (server, cert) = peer::server(kx_group::X25519);
            let mut roots = RootCertStore::empty();
            if trust_peer {
                roots.add(cert).unwrap();
            }
            let client = TlsConnector::from(std::sync::Arc::new(config(roots)));
            let server = TlsAcceptor::from(server);
            let (outgoing, incoming) = duplex(16 * 1024);
            let error = tokio::try_join!(
                client.connect(ServerName::try_from(host).unwrap(), outgoing),
                server.accept(incoming)
            )
            .unwrap_err();
            assert!(
                matches!(
                    error
                        .get_ref()
                        .and_then(|cause| cause.downcast_ref::<rustls::Error>()),
                    Some(rustls::Error::InvalidCertificate(_))
                ),
                "{error}"
            );
        }
    }

    #[tokio::test]
    async fn nexus_negotiates_hybrid() {
        nexus_handshake(kx_group::X25519MLKEM768).await;
    }

    #[tokio::test]
    async fn nexus_negotiates_classical() {
        nexus_handshake(kx_group::X25519).await;
    }

    async fn nexus_request(only: &'static dyn SupportedKxGroup) {
        let (server, cert) = peer::server(only);
        let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
        let address = format!("https://{}", listener.local_addr().unwrap());
        let mut roots = RootCertStore::empty();
        roots.add(cert).unwrap();
        let http = super::with_roots(roots).no_proxy().build().unwrap();
        let client = HttpNexusClient::with_client(http);
        let respond = async {
            let (socket, _) = listener.accept().await?;
            let stream = TlsAcceptor::from(server).accept(socket).await?;
            let negotiated = stream
                .get_ref()
                .1
                .negotiated_key_exchange_group()
                .unwrap()
                .name();
            let mut stream = BufReader::new(stream);
            let mut line = String::new();
            loop {
                line.clear();
                assert_ne!(stream.read_line(&mut line).await?, 0);
                if line == "\r\n" {
                    break;
                }
            }
            stream
                .write_all(b"HTTP/1.1 202 Accepted\r\nContent-Length: 0\r\n\r\n")
                .await?;
            stream.flush().await?;
            anyhow::Ok(negotiated)
        };
        let options = NexusRequestOptions {
            request: NEXUS_REQUEST_TIMEOUT.unsigned_abs(),
            headers: Default::default(),
        };
        let request = client.cancel_operation(&address, "service", "operation", "op", options, &[]);
        let (result, negotiated) = tokio::try_join!(request, respond).unwrap();
        assert_eq!(result, NexusCancelResult::Succeeded);
        peer::check_exchange(negotiated, only);
    }

    #[tokio::test]
    async fn nexus_https_hybrid() {
        nexus_request(kx_group::X25519MLKEM768).await;
    }

    #[tokio::test]
    async fn nexus_https_classical() {
        nexus_request(kx_group::X25519).await;
    }
}
