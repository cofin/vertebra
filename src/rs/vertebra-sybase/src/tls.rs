//! Direct `rustls` client configuration built from `vertebra_core::tls::TlsProfile`
//! using the `aws-lc-rs` crypto provider without pulling `vertebra-db/transport`.

use std::io::BufReader;
use std::net::IpAddr;
use std::sync::Arc;

use rustls::client::WebPkiServerVerifier;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::{CryptoProvider, verify_tls12_signature, verify_tls13_signature};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use rustls::{
    CertificateError, ClientConfig, DigitallySignedStruct, RootCertStore, SignatureScheme,
};

use crate::config::{SybaseClientConfig, SybaseTlsMode};
use crate::errors::SybaseError;

fn load_root_store(ca_pem: Option<&[u8]>) -> Result<RootCertStore, SybaseError> {
    let mut roots = RootCertStore::empty();
    if let Some(pem) = ca_pem {
        let certs: Vec<CertificateDer<'static>> = rustls_pemfile::certs(&mut BufReader::new(pem))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| SybaseError::config(format!("invalid Sybase CA PEM bundle: {e}")))?;
        if certs.is_empty() {
            return Err(SybaseError::config(
                "Sybase CA PEM bundle contained zero certificates",
            ));
        }
        let (added, _) = roots.add_parsable_certificates(certs);
        if added == 0 {
            return Err(SybaseError::config(
                "failed to parse any valid X.509 CA certificate from Sybase CA bundle",
            ));
        }
    } else {
        roots.add_parsable_certificates(webpki_root_certs::TLS_SERVER_ROOT_CERTS.iter().cloned());
    }
    Ok(roots)
}

fn parse_client_identity(
    cert_pem: &[u8],
    key_pem: &[u8],
) -> Result<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>), SybaseError> {
    let certs: Vec<CertificateDer<'static>> = rustls_pemfile::certs(&mut BufReader::new(cert_pem))
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| SybaseError::config(format!("invalid Sybase client cert PEM: {e}")))?;
    if certs.is_empty() {
        return Err(SybaseError::config(
            "Sybase client certificate PEM contained zero certificates",
        ));
    }
    let key = rustls_pemfile::private_key(&mut BufReader::new(key_pem))
        .map_err(|e| SybaseError::config(format!("invalid Sybase client key PEM: {e}")))?
        .ok_or_else(|| SybaseError::config("no private key found in Sybase client key PEM"))?;
    Ok((certs, key))
}

fn apply_client_identity(
    want_auth: rustls::ConfigBuilder<ClientConfig, rustls::client::WantsClientCert>,
    identity: Option<(Vec<CertificateDer<'static>>, PrivateKeyDer<'static>)>,
) -> Result<ClientConfig, SybaseError> {
    match identity {
        Some((certs, key)) => want_auth
            .with_client_auth_cert(certs, key)
            .map_err(|e| SybaseError::config(format!("invalid Sybase mTLS identity: {e}"))),
        None => Ok(want_auth.with_no_client_auth()),
    }
}

/// Build an optional `rustls::ClientConfig` for a Sybase connection.
///
/// Returns `Ok(None)` when `config.tls_mode` is [`SybaseTlsMode::Disable`].
pub fn build_rustls_client_config(
    config: &SybaseClientConfig,
) -> Result<Option<Arc<ClientConfig>>, SybaseError> {
    if config.tls_mode == SybaseTlsMode::Disable {
        return Ok(None);
    }

    vertebra_db::install_rustls_provider();
    let provider = Arc::new(config.tls_profile.crypto_provider());
    let builder = ClientConfig::builder_with_provider(Arc::clone(&provider))
        .with_protocol_versions(config.tls_profile.protocol_versions())
        .map_err(|e| {
            SybaseError::config(format!("failed to configure Sybase TLS versions: {e}"))
        })?;

    let client_identity = match (
        config.client_cert_pem.as_deref(),
        config.client_key_pem.as_deref(),
    ) {
        (Some(cert), Some(key)) => Some(parse_client_identity(cert, key)?),
        (None, None) => None,
        _ => {
            return Err(SybaseError::config(
                "both client_cert_pem and client_key_pem must be provided for Sybase mTLS",
            ));
        }
    };

    let client_config = match config.tls_mode {
        SybaseTlsMode::Disable => return Ok(None),
        SybaseTlsMode::VerifyFull => {
            let roots = load_root_store(config.ca_pem.as_deref())?;
            apply_client_identity(builder.with_root_certificates(roots), client_identity)?
        }
        SybaseTlsMode::VerifyCa => {
            let roots = Arc::new(load_root_store(config.ca_pem.as_deref())?);
            let inner = WebPkiServerVerifier::builder_with_provider(roots, Arc::clone(&provider))
                .build()
                .map_err(|e| {
                    SybaseError::config(format!("failed to build Sybase CA verifier: {e}"))
                })?;
            let verifier = Arc::new(CaOnlyVerifier { inner });
            apply_client_identity(
                builder
                    .dangerous()
                    .with_custom_certificate_verifier(verifier),
                client_identity,
            )?
        }
        SybaseTlsMode::Prefer | SybaseTlsMode::Require => {
            let verifier = Arc::new(EncryptOnlyVerifier { provider });
            apply_client_identity(
                builder
                    .dangerous()
                    .with_custom_certificate_verifier(verifier),
                client_identity,
            )?
        }
    };

    Ok(Some(Arc::new(client_config)))
}

/// Resolve the TLS SNI [`ServerName`] from `config.server_name`, falling back to `config.host`.
pub fn server_name(config: &SybaseClientConfig) -> Result<ServerName<'static>, SybaseError> {
    let raw = config
        .server_name
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(config.host.as_str());
    let trimmed = raw.trim().trim_start_matches('[').trim_end_matches(']');
    if let Ok(ip) = trimmed.parse::<IpAddr>() {
        return Ok(ServerName::IpAddress(ip.into()));
    }
    ServerName::try_from(trimmed.to_string())
        .map_err(|e| SybaseError::config(format!("invalid Sybase TLS server name `{raw}`: {e}")))
}

#[derive(Debug)]
struct CaOnlyVerifier {
    inner: Arc<WebPkiServerVerifier>,
}

impl ServerCertVerifier for CaOnlyVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        intermediates: &[CertificateDer<'_>],
        server_name: &ServerName<'_>,
        ocsp_response: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        match self.inner.verify_server_cert(
            end_entity,
            intermediates,
            server_name,
            ocsp_response,
            now,
        ) {
            Ok(_)
            | Err(rustls::Error::InvalidCertificate(
                CertificateError::NotValidForName | CertificateError::NotValidForNameContext { .. },
            )) => Ok(ServerCertVerified::assertion()),
            Err(other) => Err(other),
        }
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.inner.verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.inner.verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.inner.supported_verify_schemes()
    }
}

#[derive(Debug)]
struct EncryptOnlyVerifier {
    provider: Arc<CryptoProvider>,
}

impl ServerCertVerifier for EncryptOnlyVerifier {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls12_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls13_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.provider
            .signature_verification_algorithms
            .supported_schemes()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::errors::SybaseErrorKind;
    use vertebra_core::tls::TlsProfile;

    #[test]
    fn disable_mode_returns_none() {
        let cfg = SybaseClientConfig::from_dsn("sybase://127.0.0.1/master").unwrap();
        assert!(build_rustls_client_config(&cfg).unwrap().is_none());
    }

    #[test]
    fn strict_profile_offers_only_tls13() {
        let cfg = SybaseClientConfig::from_dsn("sybases://db.internal/master?tls_profile=strict")
            .unwrap();
        let tls_cfg = build_rustls_client_config(&cfg)
            .unwrap()
            .expect("TLS config");
        let versions: Vec<_> = cfg
            .tls_profile
            .protocol_versions()
            .iter()
            .map(|v| v.version)
            .collect();
        assert_eq!(versions, vec![rustls::ProtocolVersion::TLSv1_3]);
        assert_eq!(
            tls_cfg
                .crypto_provider()
                .kx_groups
                .iter()
                .map(|g| g.name())
                .collect::<Vec<_>>(),
            vec![
                rustls::NamedGroup::X25519MLKEM768,
                rustls::NamedGroup::secp384r1MLKEM1024,
                rustls::NamedGroup::secp384r1,
            ]
        );
    }

    #[test]
    fn custom_rcgen_ca_loads_single_certificate() {
        let cert = rcgen::generate_simple_self_signed(vec!["db.internal".to_string()]).unwrap();
        let pem = cert.cert.pem().into_bytes();

        let store = load_root_store(Some(&pem)).unwrap();
        assert_eq!(store.len(), 1);

        let mut cfg = SybaseClientConfig::from_dsn("sybases://db.internal/master").unwrap();
        cfg.ca_pem = Some(pem);
        assert!(build_rustls_client_config(&cfg).unwrap().is_some());
    }

    #[test]
    fn invalid_pem_returns_interface_error() {
        let mut cfg = SybaseClientConfig::from_dsn("sybases://db.internal/master").unwrap();
        cfg.ca_pem = Some(b"not-a-cert".to_vec());
        let err = build_rustls_client_config(&cfg).unwrap_err();
        assert_eq!(err.kind, SybaseErrorKind::Interface);
    }

    #[test]
    fn server_name_prefers_override_over_host() {
        let mut cfg = SybaseClientConfig::from_dsn("sybases://127.0.0.1/master").unwrap();
        cfg.server_name = Some("db.internal".to_string());
        let sn = server_name(&cfg).unwrap();
        assert_eq!(sn, ServerName::try_from("db.internal".to_string()).unwrap());

        cfg.server_name = None;
        let ip_sn = server_name(&cfg).unwrap();
        assert_eq!(
            ip_sn,
            ServerName::IpAddress("127.0.0.1".parse::<IpAddr>().unwrap().into())
        );
    }

    #[test]
    fn prefer_require_and_verify_ca_build_configs() {
        for mode in [
            SybaseTlsMode::Prefer,
            SybaseTlsMode::Require,
            SybaseTlsMode::VerifyCa,
            SybaseTlsMode::VerifyFull,
        ] {
            let cfg = SybaseClientConfig {
                tls_mode: mode,
                tls_profile: TlsProfile::Compatible,
                ..SybaseClientConfig::default()
            };
            assert!(build_rustls_client_config(&cfg).unwrap().is_some());
        }
    }
}
