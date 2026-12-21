//! Ephemeral CA, server, and mTLS client certificate fixtures for loopback TLS tests.

use std::io::Cursor;
use std::sync::Arc;

use rcgen::{
    BasicConstraints, CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair,
};
use rustls::pki_types::{CertificateDer, PrivateKeyDer};
use rustls::server::WebPkiClientVerifier;
use rustls::{ClientConfig, RootCertStore, ServerConfig};
use tokio_rustls::TlsAcceptor;

/// Install `rustls`' `aws-lc-rs` `CryptoProvider` as the process default if none is installed yet.
pub fn install_rustls_provider() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
}

/// Ephemeral CA + server + client certificate bundle generated via `rcgen`.
#[derive(Debug, Clone)]
pub struct TestTlsBundle {
    pub ca_cert_pem: String,
    pub ca_cert_der: Vec<u8>,
    pub server_cert_pem: String,
    pub server_cert_der: Vec<u8>,
    pub server_key_pem: String,
    pub server_key_der: Vec<u8>,
    pub client_cert_pem: String,
    pub client_cert_der: Vec<u8>,
    pub client_key_pem: String,
    pub client_key_der: Vec<u8>,
}

impl TestTlsBundle {
    /// Generate a CA-signed server certificate for `localhost` / `127.0.0.1` and a CA-signed mTLS client certificate.
    #[must_use]
    pub fn generate() -> Self {
        Self::generate_for_hosts(vec!["localhost".to_string(), "127.0.0.1".to_string()])
    }

    /// Generate a CA-signed server certificate for custom SANs and a CA-signed mTLS client certificate.
    #[must_use]
    pub fn generate_for_hosts(hosts: Vec<String>) -> Self {
        install_rustls_provider();

        let ca_key = KeyPair::generate().expect("generate CA key");
        let mut ca_params = CertificateParams::new(Vec::<String>::new()).expect("CA params");
        ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        ca_params
            .distinguished_name
            .push(DnType::CommonName, "Vertebra Test Root CA");
        let ca_cert = ca_params.self_signed(&ca_key).expect("self-sign CA");
        let ca_issuer = Issuer::new(ca_params, &ca_key);

        let server_key = KeyPair::generate().expect("generate server key");
        let mut server_params = CertificateParams::new(hosts).expect("server params");
        server_params
            .distinguished_name
            .push(DnType::CommonName, "localhost");
        server_params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ServerAuth];
        let server_cert = server_params
            .signed_by(&server_key, &ca_issuer)
            .expect("sign server cert");

        let client_key = KeyPair::generate().expect("generate client key");
        let mut client_params =
            CertificateParams::new(Vec::<String>::new()).expect("client params");
        client_params
            .distinguished_name
            .push(DnType::CommonName, "vertebra-test-client");
        client_params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ClientAuth];
        let client_cert = client_params
            .signed_by(&client_key, &ca_issuer)
            .expect("sign client cert");

        Self {
            ca_cert_pem: ca_cert.pem(),
            ca_cert_der: ca_cert.der().to_vec(),
            server_cert_pem: server_cert.pem(),
            server_cert_der: server_cert.der().to_vec(),
            server_key_pem: server_key.serialize_pem(),
            server_key_der: server_key.serialize_der(),
            client_cert_pem: client_cert.pem(),
            client_cert_der: client_cert.der().to_vec(),
            client_key_pem: client_key.serialize_pem(),
            client_key_der: client_key.serialize_der(),
        }
    }

    /// Build a server-side [`TlsAcceptor`] without client certificate verification.
    #[must_use]
    pub fn build_tls_acceptor(&self) -> TlsAcceptor {
        build_tls_acceptor(self)
    }

    /// Build a server-side [`TlsAcceptor`] requiring a client certificate signed by this bundle's CA.
    #[must_use]
    pub fn build_mtls_acceptor(&self) -> TlsAcceptor {
        build_mtls_acceptor(self)
    }

    /// Build a [`ClientConfig`] trusting this bundle's CA certificate.
    #[must_use]
    pub fn build_client_config(&self) -> Arc<ClientConfig> {
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let roots = self.root_cert_store();
        Arc::new(
            ClientConfig::builder_with_provider(provider)
                .with_safe_default_protocol_versions()
                .expect("TLS protocol versions")
                .with_root_certificates(roots)
                .with_no_client_auth(),
        )
    }

    /// Build an mTLS [`ClientConfig`] trusting this bundle's CA and presenting its client certificate.
    #[must_use]
    pub fn build_mtls_client_config(&self) -> Arc<ClientConfig> {
        let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
        let roots = self.root_cert_store();
        let certs = parse_pem_certs(&self.client_cert_pem);
        let key = parse_pem_key(&self.client_key_pem);
        Arc::new(
            ClientConfig::builder_with_provider(provider)
                .with_safe_default_protocol_versions()
                .expect("TLS protocol versions")
                .with_root_certificates(roots)
                .with_client_auth_cert(certs, key)
                .expect("build mTLS client config"),
        )
    }

    fn root_cert_store(&self) -> RootCertStore {
        let mut roots = RootCertStore::empty();
        for cert in parse_pem_certs(&self.ca_cert_pem) {
            roots.add(cert).expect("add CA cert to root store");
        }
        roots
    }
}

fn parse_pem_certs(pem: &str) -> Vec<CertificateDer<'static>> {
    let mut cursor = Cursor::new(pem.as_bytes());
    rustls_pemfile::certs(&mut cursor)
        .collect::<Result<Vec<_>, _>>()
        .expect("parse PEM certificates")
}

fn parse_pem_key(pem: &str) -> PrivateKeyDer<'static> {
    let mut cursor = Cursor::new(pem.as_bytes());
    rustls_pemfile::private_key(&mut cursor)
        .expect("parse PEM private key")
        .expect("PEM private key present")
}

/// Build a server-side [`TlsAcceptor`] for the given [`TestTlsBundle`] without client auth.
#[must_use]
pub fn build_tls_acceptor(bundle: &TestTlsBundle) -> TlsAcceptor {
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let certs = parse_pem_certs(&bundle.server_cert_pem);
    let key = parse_pem_key(&bundle.server_key_pem);
    let config = ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .expect("TLS protocol versions")
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .expect("build TLS server config");
    TlsAcceptor::from(Arc::new(config))
}

/// Build a server-side mTLS [`TlsAcceptor`] requiring a client certificate signed by `bundle`'s CA.
#[must_use]
pub fn build_mtls_acceptor(bundle: &TestTlsBundle) -> TlsAcceptor {
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let roots = bundle.root_cert_store();
    let verifier =
        WebPkiClientVerifier::builder_with_provider(Arc::new(roots), Arc::clone(&provider))
            .build()
            .expect("build mTLS client verifier");
    let certs = parse_pem_certs(&bundle.server_cert_pem);
    let key = parse_pem_key(&bundle.server_key_pem);
    let config = ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .expect("TLS protocol versions")
        .with_client_cert_verifier(verifier)
        .with_single_cert(certs, key)
        .expect("build mTLS server config");
    TlsAcceptor::from(Arc::new(config))
}
