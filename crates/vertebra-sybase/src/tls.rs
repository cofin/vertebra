//! Direct `rustls` client configuration built from `vertebra_core::tls::TlsProfile`
//! using the `aws-lc-rs` crypto provider without pulling `vertebra-db/transport`.

use std::sync::Arc;

use rustls::ClientConfig;
use rustls::pki_types::ServerName;
use vertebra_core::tls::{
    CaRootMode, ServerVerificationMode, TlsClientCerts, TlsClientConfigOptions,
    build_rustls_client_config_with_verification, parse_server_name,
};

use crate::config::{SybaseClientConfig, SybaseTlsMode};
use crate::errors::SybaseError;

/// Build an optional `rustls::ClientConfig` for a Sybase connection.
///
/// Returns `Ok(None)` when `config.tls_mode` is [`SybaseTlsMode::Disable`].
pub fn build_rustls_client_config(
    config: &SybaseClientConfig,
) -> Result<Option<Arc<ClientConfig>>, SybaseError> {
    if config.tls_mode == SybaseTlsMode::Disable {
        return Ok(None);
    }

    let client_certs = match (
        config.client_cert_pem.as_deref(),
        config.client_key_pem.as_deref(),
    ) {
        (Some(cert_pem), Some(key_pem)) => Some(TlsClientCerts { cert_pem, key_pem }),
        (None, None) => None,
        _ => {
            return Err(SybaseError::config(
                "both client_cert_pem and client_key_pem must be provided for Sybase mTLS",
            ));
        }
    };

    let has_ca_pem = config.ca_pem.as_deref().is_some_and(|pem| !pem.is_empty());
    let verification = match (config.tls_mode, has_ca_pem) {
        (SybaseTlsMode::Disable, _) => return Ok(None),
        (SybaseTlsMode::VerifyFull, _) => ServerVerificationMode::VerifyFull,
        (SybaseTlsMode::VerifyCa, _) | (SybaseTlsMode::Require, true) => {
            ServerVerificationMode::VerifyCa
        }
        (SybaseTlsMode::Prefer, _) | (SybaseTlsMode::Require, false) => {
            ServerVerificationMode::EncryptOnly
        }
    };

    let options = TlsClientConfigOptions {
        profile: config.tls_profile,
        ca_pem: config.ca_pem.as_deref(),
        ca_root_mode: CaRootMode::Replace,
        strict_ca_pem: false,
        extra_der_roots: &[],
        client_certs,
        alpn_protocols: Vec::new(),
    };
    let client_config = build_rustls_client_config_with_verification(&options, verification)
        .map_err(|e| SybaseError::config(format!("failed to configure Sybase TLS: {e}")))?;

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
    parse_server_name(raw)
        .map_err(|e| SybaseError::config(format!("invalid Sybase TLS server name `{raw}`: {e}")))
}

#[cfg(test)]
mod tests {
    use std::net::IpAddr;

    use vertebra_core::tls::{TlsProfile, build_root_cert_store};

    use super::*;
    use crate::errors::SybaseErrorKind;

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

        let store = build_root_cert_store(Some(&pem), CaRootMode::Replace, false, &[]).unwrap();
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
