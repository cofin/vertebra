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
