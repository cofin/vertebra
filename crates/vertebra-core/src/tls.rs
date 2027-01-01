//! TLS profile shared by the HTTP server and outbound database and cache clients.
//!
//! [`TlsProfile`] names the protocol versions and key exchange groups a TLS endpoint offers.
//! The enum itself has no TLS library dependency; the `rustls-provider` feature adds the
//! mapping to a `rustls` [`CryptoProvider`](rustls::crypto::CryptoProvider) and protocol versions.

/// Protocol version and key exchange group selection for a TLS endpoint.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Default)]
pub enum TlsProfile {
    /// TLS 1.2 and TLS 1.3 with the default key exchange groups of the TLS library.
    #[default]
    Compatible,
    /// TLS 1.3 only, with key exchange limited to `X25519MLKEM768`, `SECP384R1MLKEM1024`, and then `SECP384R1`.
    Strict,
}

/// A TLS profile name that is neither `compatible` nor `strict`.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("invalid TLS profile {value:?}: expected `compatible` or `strict`")]
pub struct TlsProfileParseError {
    value: String,
}

impl TlsProfile {
    /// Parse a profile name, ignoring surrounding whitespace and ASCII case.
    pub fn parse(value: &str) -> Result<Self, TlsProfileParseError> {
        let name = value.trim();
        if name.eq_ignore_ascii_case(Self::Compatible.as_str()) {
            Ok(Self::Compatible)
        } else if name.eq_ignore_ascii_case(Self::Strict.as_str()) {
            Ok(Self::Strict)
        } else {
            Err(TlsProfileParseError {
                value: value.to_string(),
            })
        }
    }

    /// Return the lowercase profile name accepted by [`TlsProfile::parse`].
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Compatible => "compatible",
            Self::Strict => "strict",
        }
    }
}

#[cfg(feature = "rustls-provider")]
static STRICT_PROTOCOL_VERSIONS: &[&rustls::SupportedProtocolVersion] = &[&rustls::version::TLS13];

#[cfg(feature = "rustls-provider")]
impl TlsProfile {
    /// Build the `aws-lc-rs` `CryptoProvider` carrying this profile's key exchange groups.
    ///
    /// `Compatible` returns the unmodified `aws-lc-rs` default provider. `Strict` keeps the
    /// default cipher suites and signature algorithms and replaces the key exchange groups
    /// with `X25519MLKEM768`, `SECP384R1MLKEM1024`, and then `SECP384R1`.
    pub fn crypto_provider(self) -> rustls::crypto::CryptoProvider {
        use rustls::crypto::aws_lc_rs::{default_provider, kx_group};

        let mut provider = default_provider();
        if self == Self::Strict {
            provider.kx_groups = vec![
                kx_group::X25519MLKEM768,
                kx_group::SECP384R1MLKEM1024,
                kx_group::SECP384R1,
            ];
        }
        provider
    }

    /// Return the protocol versions to pass to a `rustls` config builder's
    /// `with_protocol_versions`.
    pub fn protocol_versions(self) -> &'static [&'static rustls::SupportedProtocolVersion] {
        match self {
            Self::Compatible => rustls::DEFAULT_VERSIONS,
            Self::Strict => STRICT_PROTOCOL_VERSIONS,
        }
    }
}

/// Install `rustls`' `aws-lc-rs` `CryptoProvider` as the process default if none is installed yet.
#[cfg(feature = "rustls-provider")]
pub fn install_default_crypto_provider() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
}

/// How custom CA PEM certificates interact with the bundled WebPKI root store.
#[cfg(feature = "tls-client")]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CaRootMode {
    /// Trust bundled WebPKI roots and append any supplied custom CA PEM certificates.
    Extend,
    /// Trust only supplied custom CA PEM certificates when provided; fall back to WebPKI roots when `None`.
    Replace,
}

/// Client mTLS certificate chain and private key PEM buffers.
#[cfg(feature = "tls-client")]
#[derive(Debug, Clone, Copy)]
pub struct TlsClientCerts<'a> {
    pub cert_pem: &'a [u8],
    pub key_pem: &'a [u8],
}

/// Options for building a shared `rustls::ClientConfig`.
#[cfg(feature = "tls-client")]
#[derive(Debug, Clone)]
pub struct TlsClientConfigOptions<'a> {
    pub profile: TlsProfile,
    pub ca_pem: Option<&'a [u8]>,
    pub ca_root_mode: CaRootMode,
    pub strict_ca_pem: bool,
    pub extra_der_roots: &'a [rustls::pki_types::CertificateDer<'static>],
    pub client_certs: Option<TlsClientCerts<'a>>,
    pub alpn_protocols: Vec<Vec<u8>>,
}

#[cfg(feature = "tls-client")]
impl<'a> TlsClientConfigOptions<'a> {
    /// Create options for `profile` extending bundled WebPKI roots with no client auth or ALPN.
    #[must_use]
    pub fn new(profile: TlsProfile) -> Self {
        Self {
            profile,
            ca_pem: None,
            ca_root_mode: CaRootMode::Extend,
            strict_ca_pem: false,
            extra_der_roots: &[],
            client_certs: None,
            alpn_protocols: Vec::new(),
        }
    }
}

/// Errors returned while assembling a `rustls::ClientConfig` or its root/identity material.
#[cfg(feature = "tls-client")]
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum TlsClientConfigError {
    #[error("invalid CA certificate: {0}")]
    InvalidCaPem(String),
    #[error("invalid client TLS identity: {0}")]
    InvalidClientIdentity(String),
    #[error("invalid TLS profile configuration: {0}")]
    InvalidProfile(String),
    #[error("invalid mTLS client credentials: {0}")]
    InvalidClientAuth(String),
}

/// Build a `rustls::RootCertStore` according to `mode`, optional custom `ca_pem`, and extra DER roots.
#[cfg(feature = "tls-client")]
pub fn build_root_cert_store(
    ca_pem: Option<&[u8]>,
    mode: CaRootMode,
    strict_ca_pem: bool,
    extra_der_roots: &[rustls::pki_types::CertificateDer<'static>],
) -> Result<rustls::RootCertStore, TlsClientConfigError> {
    let mut roots = rustls::RootCertStore::empty();
    let include_webpki = match mode {
        CaRootMode::Extend => true,
        CaRootMode::Replace => ca_pem.is_none(),
    };
    if include_webpki {
        let _ = roots
            .add_parsable_certificates(webpki_root_certs::TLS_SERVER_ROOT_CERTS.iter().cloned());
    }
    if !extra_der_roots.is_empty() {
        let _ = roots.add_parsable_certificates(extra_der_roots.iter().cloned());
    }
    if let Some(pem) = ca_pem {
        let certs = parse_pem_certs(pem).map_err(TlsClientConfigError::InvalidCaPem)?;
        if certs.is_empty() {
            return Err(TlsClientConfigError::InvalidCaPem(
                "no PEM certificate blocks found".to_owned(),
            ));
        }
        if strict_ca_pem {
            for cert in certs {
                roots
                    .add(cert)
                    .map_err(|e| TlsClientConfigError::InvalidCaPem(e.to_string()))?;
            }
        } else {
            let (added, _) = roots.add_parsable_certificates(certs);
            if added == 0 {
                return Err(TlsClientConfigError::InvalidCaPem(
                    "no valid X.509 certificates found".to_owned(),
                ));
            }
        }
    }
    Ok(roots)
}

/// Parse all PEM-encoded X.509 certificates from `pem`.
#[cfg(feature = "rustls-provider")]
pub fn parse_pem_certs(
    pem: &[u8],
) -> Result<Vec<rustls::pki_types::CertificateDer<'static>>, String> {
    use rustls::pki_types::pem::PemObject;
    rustls::pki_types::CertificateDer::pem_slice_iter(pem)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|e| e.to_string())
}

/// Parse the first PEM-encoded private key from `pem`, returning `Ok(None)` when absent.
#[cfg(feature = "rustls-provider")]
pub fn parse_pem_private_key(
    pem: &[u8],
) -> Result<Option<rustls::pki_types::PrivateKeyDer<'static>>, String> {
    use rustls::pki_types::pem::{Error as PemError, PemObject};
    match rustls::pki_types::PrivateKeyDer::from_pem_slice(pem) {
        Ok(key) => Ok(Some(key)),
        Err(PemError::NoItemsFound) => Ok(None),
        Err(err) => Err(err.to_string()),
    }
}

/// Parse PEM-encoded client certificate chain and private key for mTLS.
#[cfg(feature = "tls-client")]
pub fn parse_client_identity(
    cert_pem: &[u8],
    key_pem: &[u8],
) -> Result<
    (
        Vec<rustls::pki_types::CertificateDer<'static>>,
        rustls::pki_types::PrivateKeyDer<'static>,
    ),
    TlsClientConfigError,
> {
    let certs = parse_pem_certs(cert_pem).map_err(|e| {
        TlsClientConfigError::InvalidClientIdentity(format!("invalid client cert PEM: {e}"))
    })?;
    if certs.is_empty() {
        return Err(TlsClientConfigError::InvalidClientIdentity(
            "client certificate PEM contained zero certificates".to_owned(),
        ));
    }
    let key = parse_pem_private_key(key_pem)
        .map_err(|e| {
            TlsClientConfigError::InvalidClientIdentity(format!("invalid client key PEM: {e}"))
        })?
        .ok_or_else(|| {
            TlsClientConfigError::InvalidClientIdentity(
                "no private key found in client key PEM".to_owned(),
            )
        })?;
    Ok((certs, key))
}

/// Finish a `rustls::ConfigBuilder` with optional mTLS client credentials.
#[cfg(feature = "tls-client")]
pub fn apply_client_identity(
    want_auth: rustls::ConfigBuilder<rustls::ClientConfig, rustls::client::WantsClientCert>,
    identity: Option<(
        Vec<rustls::pki_types::CertificateDer<'static>>,
        rustls::pki_types::PrivateKeyDer<'static>,
    )>,
) -> Result<rustls::ClientConfig, TlsClientConfigError> {
    match identity {
        Some((certs, key)) => want_auth
            .with_client_auth_cert(certs, key)
            .map_err(|e| TlsClientConfigError::InvalidClientAuth(e.to_string())),
        None => Ok(want_auth.with_no_client_auth()),
    }
}

/// Server certificate verification policy for outbound `rustls` clients.
#[cfg(feature = "tls-client")]
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum ServerVerificationMode {
    /// Verify the certificate chain against trusted roots and match the server hostname or IP.
    #[default]
    VerifyFull,
    /// Verify the certificate chain against trusted roots without checking the server hostname.
    VerifyCa,
    /// Verify TLS handshake signatures only, skipping certificate chain and hostname checks.
    EncryptOnly,
}

/// `rustls` verifier that enforces WebPKI chain validation while ignoring hostname mismatches.
#[cfg(feature = "tls-client")]
#[derive(Debug)]
pub struct CaOnlyVerifier {
    inner: std::sync::Arc<rustls::client::WebPkiServerVerifier>,
}

#[cfg(feature = "tls-client")]
impl CaOnlyVerifier {
    /// Wrap a `WebPkiServerVerifier` built for `roots` and `provider`.
    pub fn new(
        roots: std::sync::Arc<rustls::RootCertStore>,
        provider: std::sync::Arc<rustls::crypto::CryptoProvider>,
    ) -> Result<Self, String> {
        let inner = rustls::client::WebPkiServerVerifier::builder_with_provider(roots, provider)
            .build()
            .map_err(|e| e.to_string())?;
        Ok(Self { inner })
    }
}

#[cfg(feature = "tls-client")]
impl rustls::client::danger::ServerCertVerifier for CaOnlyVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &rustls::pki_types::CertificateDer<'_>,
        intermediates: &[rustls::pki_types::CertificateDer<'_>],
        server_name: &rustls::pki_types::ServerName<'_>,
        ocsp_response: &[u8],
        now: rustls::pki_types::UnixTime,
    ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        match self.inner.verify_server_cert(
            end_entity,
            intermediates,
            server_name,
            ocsp_response,
            now,
        ) {
            Ok(_)
            | Err(rustls::Error::InvalidCertificate(
                rustls::CertificateError::NotValidForName
                | rustls::CertificateError::NotValidForNameContext { .. },
            )) => Ok(rustls::client::danger::ServerCertVerified::assertion()),
            Err(other) => Err(other),
        }
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &rustls::pki_types::CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        self.inner.verify_tls12_signature(message, cert, dss)
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &rustls::pki_types::CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        self.inner.verify_tls13_signature(message, cert, dss)
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        self.inner.supported_verify_schemes()
    }
}

/// `rustls` verifier for encrypt-only or local/test connections that validates TLS handshake
/// signatures while skipping certificate chain and hostname checks.
#[cfg(feature = "tls-client")]
#[derive(Debug)]
pub struct EncryptOnlyServerVerifier {
    provider: std::sync::Arc<rustls::crypto::CryptoProvider>,
}

#[cfg(feature = "tls-client")]
impl EncryptOnlyServerVerifier {
    /// Construct an encrypt-only verifier backed by `provider`'s signature algorithms.
    #[must_use]
    pub fn new(provider: std::sync::Arc<rustls::crypto::CryptoProvider>) -> Self {
        Self { provider }
    }
}

#[cfg(feature = "tls-client")]
impl rustls::client::danger::ServerCertVerifier for EncryptOnlyServerVerifier {
    fn verify_server_cert(
        &self,
        _end_entity: &rustls::pki_types::CertificateDer<'_>,
        _intermediates: &[rustls::pki_types::CertificateDer<'_>],
        _server_name: &rustls::pki_types::ServerName<'_>,
        _ocsp_response: &[u8],
        _now: rustls::pki_types::UnixTime,
    ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        Ok(rustls::client::danger::ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &rustls::pki_types::CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &rustls::pki_types::CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &self.provider.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        self.provider
            .signature_verification_algorithms
            .supported_schemes()
    }
}

/// Parse a hostname or bracketed/unbracketed IP address into an owned `rustls` `ServerName`.
#[cfg(feature = "tls-client")]
pub fn parse_server_name(raw: &str) -> Result<rustls::pki_types::ServerName<'static>, String> {
    let trimmed = raw.trim().trim_start_matches('[').trim_end_matches(']');
    if let Ok(ip) = trimmed.parse::<std::net::IpAddr>() {
        return Ok(rustls::pki_types::ServerName::IpAddress(ip.into()));
    }
    rustls::pki_types::ServerName::try_from(trimmed.to_string()).map_err(|e| e.to_string())
}

/// Build a `rustls::ClientConfig` from [`TlsClientConfigOptions`] with full certificate verification.
#[cfg(feature = "tls-client")]
pub fn build_rustls_client_config(
    options: &TlsClientConfigOptions<'_>,
) -> Result<rustls::ClientConfig, TlsClientConfigError> {
    build_rustls_client_config_with_verification(options, ServerVerificationMode::VerifyFull)
}

/// Build a `rustls::ClientConfig` from [`TlsClientConfigOptions`] using `verification`.
#[cfg(feature = "tls-client")]
pub fn build_rustls_client_config_with_verification(
    options: &TlsClientConfigOptions<'_>,
    verification: ServerVerificationMode,
) -> Result<rustls::ClientConfig, TlsClientConfigError> {
    install_default_crypto_provider();
    let identity = match options.client_certs {
        Some(certs) => Some(parse_client_identity(certs.cert_pem, certs.key_pem)?),
        None => None,
    };
    let provider = std::sync::Arc::new(options.profile.crypto_provider());
    let base = rustls::ClientConfig::builder_with_provider(std::sync::Arc::clone(&provider))
        .with_protocol_versions(options.profile.protocol_versions())
        .map_err(|e| TlsClientConfigError::InvalidProfile(e.to_string()))?;
    let want_auth = match verification {
        ServerVerificationMode::VerifyFull => {
            let roots = build_root_cert_store(
                options.ca_pem,
                options.ca_root_mode,
                options.strict_ca_pem,
                options.extra_der_roots,
            )?;
            base.with_root_certificates(roots)
        }
        ServerVerificationMode::VerifyCa => {
            let roots = std::sync::Arc::new(build_root_cert_store(
                options.ca_pem,
                options.ca_root_mode,
                options.strict_ca_pem,
                options.extra_der_roots,
            )?);
            let verifier = std::sync::Arc::new(
                CaOnlyVerifier::new(roots, provider)
                    .map_err(TlsClientConfigError::InvalidProfile)?,
            );
            base.dangerous().with_custom_certificate_verifier(verifier)
        }
        ServerVerificationMode::EncryptOnly => {
            let verifier = std::sync::Arc::new(EncryptOnlyServerVerifier::new(provider));
            base.dangerous().with_custom_certificate_verifier(verifier)
        }
    };
    let mut cfg = apply_client_identity(want_auth, identity)?;
    if !options.alpn_protocols.is_empty() {
        cfg.alpn_protocols.clone_from(&options.alpn_protocols);
    }
    Ok(cfg)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_profile_is_compatible() {
        assert_eq!(TlsProfile::default(), TlsProfile::Compatible);
    }

    #[test]
    fn parse_accepts_both_names_in_any_case_and_trims() {
        for (raw, expected) in [
            ("compatible", TlsProfile::Compatible),
            ("Compatible", TlsProfile::Compatible),
            ("COMPATIBLE", TlsProfile::Compatible),
            ("  cOmPaTiBlE\n", TlsProfile::Compatible),
            ("strict", TlsProfile::Strict),
            ("Strict", TlsProfile::Strict),
            ("STRICT", TlsProfile::Strict),
            ("\tsTrIcT ", TlsProfile::Strict),
        ] {
            assert_eq!(TlsProfile::parse(raw), Ok(expected), "input {raw:?}");
        }
    }

    #[test]
    fn parse_rejects_other_names_and_lists_valid_values() {
        for raw in ["", "   ", "modern", "tls1.3", "strict-ish", "compat", "1"] {
            let err = TlsProfile::parse(raw).expect_err("unknown profile name must be rejected");
            let message = err.to_string();
            assert!(message.contains(&format!("{raw:?}")), "{message}");
            assert!(message.contains("`compatible`"), "{message}");
            assert!(message.contains("`strict`"), "{message}");
        }
    }

    #[test]
    fn as_str_round_trips_through_parse() {
        for profile in [TlsProfile::Compatible, TlsProfile::Strict] {
            assert_eq!(TlsProfile::parse(profile.as_str()), Ok(profile));
        }
    }

    #[cfg(feature = "rustls-provider")]
    #[test]
    fn strict_provider_offers_only_the_hybrid_and_p384_groups_on_tls13() {
        use rustls::NamedGroup;

        let groups: Vec<NamedGroup> = TlsProfile::Strict
            .crypto_provider()
            .kx_groups
            .iter()
            .map(|group| group.name())
            .collect();
        assert_eq!(
            groups,
            [
                NamedGroup::X25519MLKEM768,
                NamedGroup::secp384r1MLKEM1024,
                NamedGroup::secp384r1,
            ]
        );

        let versions: Vec<rustls::ProtocolVersion> = TlsProfile::Strict
            .protocol_versions()
            .iter()
            .map(|version| version.version)
            .collect();
        assert_eq!(versions, [rustls::ProtocolVersion::TLSv1_3]);
    }

    #[cfg(feature = "rustls-provider")]
    #[test]
    fn compatible_provider_matches_the_library_defaults() {
        use rustls::NamedGroup;

        let default_groups: Vec<NamedGroup> = rustls::crypto::aws_lc_rs::default_provider()
            .kx_groups
            .iter()
            .map(|group| group.name())
            .collect();
        let groups: Vec<NamedGroup> = TlsProfile::Compatible
            .crypto_provider()
            .kx_groups
            .iter()
            .map(|group| group.name())
            .collect();
        assert_eq!(groups, default_groups);

        let versions: Vec<rustls::ProtocolVersion> = TlsProfile::Compatible
            .protocol_versions()
            .iter()
            .map(|version| version.version)
            .collect();
        assert_eq!(
            versions,
            [
                rustls::ProtocolVersion::TLSv1_3,
                rustls::ProtocolVersion::TLSv1_2
            ]
        );
    }
}
