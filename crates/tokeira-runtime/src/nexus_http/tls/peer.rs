//! A TLS peer for the Nexus tests. The storage crate keeps its own copy,
//! because each crate has to format and publish without the others beside it.
//!
//! Each run gets its own trust anchor so the tests need neither a stored
//! private key nor a system CA.

use std::sync::Arc;

use aws_lc_rs::signature::{Ed25519KeyPair, KeyPair};
use simple_asn1::{
    ASN1Block::{
        BitString, Explicit, GeneralizedTime, Integer, ObjectIdentifier, OctetString, Sequence,
        Set, UTF8String, Unknown,
    },
    ASN1Class::ContextSpecific,
    oid, to_der,
};
use time::macros::datetime;
use tokio_rustls::rustls::{
    NamedGroup, ServerConfig,
    crypto::{SupportedKxGroup, aws_lc_rs::default_provider},
    pki_types::{CertificateDer, PrivatePkcs8KeyDer},
};

pub(crate) fn server(
    only: &'static dyn SupportedKxGroup,
) -> (Arc<ServerConfig>, CertificateDer<'static>) {
    let key = Ed25519KeyPair::generate().unwrap();
    let ed25519 = Sequence(0, vec![ObjectIdentifier(0, oid!(1, 3, 101, 112))]);
    let name = Sequence(
        0,
        vec![Set(
            0,
            vec![Sequence(
                0,
                vec![
                    ObjectIdentifier(0, oid!(2, 5, 4, 3)),
                    UTF8String(0, "localhost".into()),
                ],
            )],
        )],
    );
    let names = Sequence(
        0,
        vec![
            Unknown(ContextSpecific, false, 0, 2u8.into(), b"localhost".to_vec()),
            Unknown(ContextSpecific, false, 0, 7u8.into(), vec![127, 0, 0, 1]),
        ],
    );
    let san = Sequence(
        0,
        vec![
            ObjectIdentifier(0, oid!(2, 5, 29, 17)),
            OctetString(0, to_der(&names).unwrap()),
        ],
    );
    let tbs = Sequence(
        0,
        vec![
            Explicit(
                ContextSpecific,
                0,
                0u8.into(),
                Box::new(Integer(0, 2.into())),
            ),
            Integer(0, 1.into()),
            ed25519.clone(),
            name.clone(),
            Sequence(
                0,
                vec![
                    GeneralizedTime(0, datetime!(2020-01-01 0:00)),
                    GeneralizedTime(0, datetime!(9999-12-31 23:59:59)),
                ],
            ),
            name,
            Sequence(
                0,
                vec![
                    ed25519.clone(),
                    BitString(0, 256, key.public_key().as_ref().to_vec()),
                ],
            ),
            Explicit(
                ContextSpecific,
                0,
                3u8.into(),
                Box::new(Sequence(0, vec![san])),
            ),
        ],
    );
    let signature = key.sign(&to_der(&tbs).unwrap());
    let signed = Sequence(
        0,
        vec![tbs, ed25519, BitString(0, 512, signature.as_ref().to_vec())],
    );
    let cert = CertificateDer::from(to_der(&signed).unwrap());
    let private = PrivatePkcs8KeyDer::from(key.to_pkcs8v1().unwrap().as_ref().to_vec());
    let mut provider = default_provider();
    provider.kx_groups = vec![only];
    let config = ServerConfig::builder_with_provider(provider.into())
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![cert.clone()], private.into())
        .unwrap();
    (Arc::new(config), cert)
}

#[allow(clippy::print_stderr)] // Retain the TLS selection with the handshake test output.
pub(crate) fn check_exchange(negotiated: NamedGroup, only: &dyn SupportedKxGroup) {
    eprintln!("TLS negotiated {negotiated:?}");
    assert_eq!(negotiated, only.name());
}
