//! Snowflake client configuration, session context, account normalization, and secret-redacted `Debug`.

use std::collections::BTreeMap;
use std::fmt;
use std::time::Duration;

use pkcs8::der::zeroize::Zeroize as _;
use url::Url;
use vertebra_core::TlsProfile;

use crate::arrow_ipc::DEFAULT_MAX_DECOMPRESSED_CHUNK_BYTES;
use crate::download::PRESIGNED_PREFETCH_CONCURRENCY;
use crate::errors::{SnowflakeError, sanitize_secret_text};
use crate::token::SnowflakeTokenType;

/// Default Snowflake SQL REST API v2 statement wait timeout in seconds.
pub const DEFAULT_WAIT_TIMEOUT_SECS: u64 = 30;

/// Snowflake session execution context propagated on SQL REST API v2 requests.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SnowflakeSessionContext {
    pub warehouse: Option<String>,
    pub role: Option<String>,
    pub database: Option<String>,
    pub schema: Option<String>,
    pub session_parameters: BTreeMap<String, String>,
}

impl SnowflakeSessionContext {
    /// Merge an optional per-statement override onto this baseline context.
    #[must_use]
    pub fn merged_with(&self, override_ctx: Option<&Self>) -> Self {
        let Some(ov) = override_ctx else {
            return self.clone();
        };
        let mut session_parameters = self.session_parameters.clone();
        for (k, v) in &ov.session_parameters {
            session_parameters.insert(k.clone(), v.clone());
        }
        Self {
            warehouse: ov.warehouse.clone().or_else(|| self.warehouse.clone()),
            role: ov.role.clone().or_else(|| self.role.clone()),
            database: ov.database.clone().or_else(|| self.database.clone()),
            schema: ov.schema.clone().or_else(|| self.schema.clone()),
            session_parameters,
        }
    }
}

/// Authentication configuration for [`SnowflakeClientConfig`].
#[derive(Clone)]
pub enum SnowflakeAuthConfig {
    KeyPairJwt {
        private_key_pem: Vec<u8>,
        passphrase: Option<String>,
        user: String,
    },
    OAuth {
        token: String,
    },
    ProgrammaticAccessToken {
        token: String,
    },
    PasswordMfa {
        user: String,
        password: String,
        passcode: Option<String>,
        authenticator: Option<String>,
    },
    ExternalToken {
        token_type: SnowflakeTokenType,
    },
}

impl Drop for SnowflakeAuthConfig {
    fn drop(&mut self) {
        match self {
            Self::KeyPairJwt {
                private_key_pem,
                passphrase,
                ..
            } => {
                private_key_pem.zeroize();
                if let Some(pass) = passphrase {
                    pass.zeroize();
                }
            }
            Self::OAuth { token } | Self::ProgrammaticAccessToken { token } => {
                token.zeroize();
            }
            Self::PasswordMfa {
                password, passcode, ..
            } => {
                password.zeroize();
                if let Some(code) = passcode {
                    code.zeroize();
                }
            }
            Self::ExternalToken { .. } => {}
        }
    }
}

/// Secret-free runtime and endpoint settings retained by [`crate::rest_client::SnowflakeRestClient`].
#[derive(Clone, Debug)]
pub struct SnowflakeRuntimeConfig {
    pub account: String,
    pub base_url: Url,
    pub user: Option<String>,
    pub wait_timeout_secs: u64,
    pub query_timeout: Option<Duration>,
    pub tls_profile: TlsProfile,
    pub user_agent: String,
    pub max_decompressed_chunk_bytes: usize,
    pub prefetch_concurrency: usize,
}

impl From<&SnowflakeClientConfig> for SnowflakeRuntimeConfig {
    fn from(config: &SnowflakeClientConfig) -> Self {
        Self {
            account: config.account.clone(),
            base_url: config.base_url.clone(),
            user: config.user.clone(),
            wait_timeout_secs: config.wait_timeout_secs,
            query_timeout: config.query_timeout,
            tls_profile: config.tls_profile,
            user_agent: config.user_agent.clone(),
            max_decompressed_chunk_bytes: config.max_decompressed_chunk_bytes,
            prefetch_concurrency: config.prefetch_concurrency,
        }
    }
}

impl fmt::Debug for SnowflakeAuthConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::KeyPairJwt {
                user, passphrase, ..
            } => f
                .debug_struct("SnowflakeAuthConfig::KeyPairJwt")
                .field("user", user)
                .field("private_key_pem", &"[REDACTED]")
                .field("passphrase", &passphrase.as_ref().map(|_| "[REDACTED]"))
                .finish(),
            Self::OAuth { .. } => f
                .debug_struct("SnowflakeAuthConfig::OAuth")
                .field("token", &"[REDACTED]")
                .finish(),
            Self::ProgrammaticAccessToken { .. } => f
                .debug_struct("SnowflakeAuthConfig::ProgrammaticAccessToken")
                .field("token", &"[REDACTED]")
                .finish(),
            Self::PasswordMfa {
                user,
                passcode,
                authenticator,
                ..
            } => f
                .debug_struct("SnowflakeAuthConfig::PasswordMfa")
                .field("user", user)
                .field("password", &"[REDACTED]")
                .field("passcode", &passcode.as_ref().map(|_| "[REDACTED]"))
                .field("authenticator", authenticator)
                .finish(),
            Self::ExternalToken { token_type } => f
                .debug_struct("SnowflakeAuthConfig::ExternalToken")
                .field("token_type", token_type)
                .finish(),
        }
    }
}

/// Configuration for [`crate::rest_client::SnowflakeRestClient`] and [`crate::client::SnowflakeClient`].
#[derive(Clone)]
pub struct SnowflakeClientConfig {
    pub account: String,
    pub base_url: Url,
    pub user: Option<String>,
    pub session: SnowflakeSessionContext,
    pub auth: SnowflakeAuthConfig,
    pub wait_timeout_secs: u64,
    pub query_timeout: Option<Duration>,
    pub ca_pem: Option<Vec<u8>>,
    pub tls_profile: TlsProfile,
    pub user_agent: String,
    pub max_decompressed_chunk_bytes: usize,
    pub prefetch_concurrency: usize,
}

impl SnowflakeClientConfig {
    /// Default product `User-Agent` string for `vertebra-snowflake`.
    #[must_use]
    pub fn default_user_agent() -> String {
        format!("vertebra-snowflake/{}", env!("CARGO_PKG_VERSION"))
    }

    /// Validate account, base URL scheme against `tls_profile`, and bounded streaming limits.
    pub fn validate(&self) -> Result<(), SnowflakeError> {
        validate_identifier_no_ctl(&self.account, "account")?;
        if !matches!(self.base_url.scheme(), "https" | "http") {
            return Err(SnowflakeError::Config(format!(
                "unsupported Snowflake base URL scheme `{}` (expected https or http)",
                self.base_url.scheme()
            )));
        }
        if self.base_url.host_str().is_none_or(str::is_empty) {
            return Err(SnowflakeError::Config(
                "Snowflake base URL is missing a hostname".to_string(),
            ));
        }
        if self.tls_profile == TlsProfile::Strict && self.base_url.scheme() != "https" {
            return Err(SnowflakeError::Config(
                "Snowflake tls_profile='strict' requires an https:// endpoint URL".to_string(),
            ));
        }
        if self.max_decompressed_chunk_bytes == 0 {
            return Err(SnowflakeError::Config(
                "max_decompressed_chunk_bytes must be greater than zero".to_string(),
            ));
        }
        if self.prefetch_concurrency == 0 {
            return Err(SnowflakeError::Config(
                "prefetch_concurrency must be greater than zero".to_string(),
            ));
        }
        if self.prefetch_concurrency > PRESIGNED_PREFETCH_CONCURRENCY {
            return Err(SnowflakeError::Config(format!(
                "prefetch_concurrency ({}) exceeds maximum of {PRESIGNED_PREFETCH_CONCURRENCY}",
                self.prefetch_concurrency
            )));
        }
        Ok(())
    }
}

impl fmt::Debug for SnowflakeClientConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SnowflakeClientConfig")
            .field("account", &self.account)
            .field("base_url", &self.base_url.as_str())
            .field("user", &self.user)
            .field("session", &self.session)
            .field("auth", &self.auth)
            .field("wait_timeout_secs", &self.wait_timeout_secs)
            .field("query_timeout", &self.query_timeout)
            .field("ca_pem_len", &self.ca_pem.as_ref().map(Vec::len))
            .field("tls_profile", &self.tls_profile)
            .field("user_agent", &self.user_agent)
            .field(
                "max_decompressed_chunk_bytes",
                &self.max_decompressed_chunk_bytes,
            )
            .field("prefetch_concurrency", &self.prefetch_concurrency)
            .finish()
    }
}

/// Reject blank or CR/LF/NUL-tainted Snowflake identifiers.
pub fn validate_identifier_no_ctl(raw: &str, field_name: &str) -> Result<String, SnowflakeError> {
    if raw.contains(['\r', '\n', '\0']) {
        return Err(SnowflakeError::Config(format!(
            "Snowflake {field_name} must not contain CR, LF, or NUL characters"
        )));
    }
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(SnowflakeError::Config(format!(
            "Snowflake {field_name} must not be empty"
        )));
    }
    Ok(trimmed.to_string())
}

/// Normalize a Snowflake account identifier for key-pair JWT `iss`/`sub` claims.
///
/// Strips any URL scheme, `.snowflakecomputing.com` host suffix, and legacy region/cloud
/// qualifiers (`.us-east-1.aws`), preserves hyphenated `ORG-ACCOUNT` identifiers, and converts
/// the result to uppercase.
pub fn normalize_account_for_jwt(account: &str) -> Result<String, SnowflakeError> {
    let cleaned = validate_identifier_no_ctl(account, "account")?;
    let lowered_input = cleaned.to_ascii_lowercase();
    let without_scheme = lowered_input
        .strip_prefix("https://")
        .or_else(|| lowered_input.strip_prefix("http://"))
        .unwrap_or(&lowered_input);
    let host_part = without_scheme.split('/').next().unwrap_or(without_scheme);
    let host_no_port = host_part.split(':').next().unwrap_or(host_part);
    let stripped = host_no_port
        .strip_suffix(".snowflakecomputing.com")
        .unwrap_or(host_no_port);
    let trimmed = stripped.trim_end_matches('.');
    if trimmed.is_empty() {
        return Err(SnowflakeError::Config(
            "Snowflake account identifier must not be empty".to_string(),
        ));
    }
    let locator = match trimmed.find('.') {
        Some(dot_idx) => &trimmed[..dot_idx],
        None => trimmed,
    };
    if locator.is_empty() {
        return Err(SnowflakeError::Config(format!(
            "invalid Snowflake account identifier `{account}`"
        )));
    }
    Ok(locator.to_ascii_uppercase())
}

/// Derive the Snowflake REST endpoint base URL from `account` and an optional `host_override`.
pub fn derive_base_url(account: &str, host_override: Option<&str>) -> Result<Url, SnowflakeError> {
    let cleaned_account = validate_identifier_no_ctl(account, "account")?;
    if !cleaned_account.contains("://")
        && cleaned_account
            .chars()
            .any(|ch| matches!(ch, '/' | '?' | '#' | '@') || ch.is_whitespace())
    {
        return Err(SnowflakeError::Config(format!(
            "invalid Snowflake account identifier `{}`",
            sanitize_secret_text(&cleaned_account)
        )));
    }
    let raw_endpoint = if let Some(host) = host_override.map(str::trim).filter(|s| !s.is_empty()) {
        validate_identifier_no_ctl(host, "host")?
    } else if cleaned_account.contains("://") {
        cleaned_account
    } else if cleaned_account
        .to_ascii_lowercase()
        .ends_with(".snowflakecomputing.com")
    {
        format!("https://{cleaned_account}")
    } else {
        format!("https://{cleaned_account}.snowflakecomputing.com")
    };

    let candidate = if raw_endpoint.contains("://") {
        raw_endpoint
    } else {
        format!("https://{raw_endpoint}")
    };

    let url = Url::parse(&candidate).map_err(|err| {
        SnowflakeError::Config(format!(
            "invalid Snowflake endpoint `{}`: {err}",
            sanitize_secret_text(&candidate)
        ))
    })?;
    if !matches!(url.scheme(), "https" | "http") {
        return Err(SnowflakeError::Config(format!(
            "unsupported Snowflake endpoint scheme `{}` (expected https or http)",
            url.scheme()
        )));
    }
    if url.host_str().is_none_or(str::is_empty) {
        return Err(SnowflakeError::Config(format!(
            "Snowflake endpoint `{}` is missing a hostname",
            sanitize_secret_text(&candidate)
        )));
    }
    Ok(url)
}

/// Parse a `tls_profile` string (`"compatible"` or `"strict"`).
pub fn parse_tls_profile(raw: &str) -> Result<TlsProfile, SnowflakeError> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "" | "compatible" => Ok(TlsProfile::Compatible),
        "strict" => Ok(TlsProfile::Strict),
        other => Err(SnowflakeError::InvalidArgument(format!(
            "unsupported tls_profile `{other}` (expected 'compatible' or 'strict')"
        ))),
    }
}

/// Default client configuration builder for convenient Rust construction.
impl SnowflakeClientConfig {
    /// Construct a new configuration with sensible defaults for chunk bounds and prefetch concurrency.
    pub fn new(
        account: impl Into<String>,
        base_url: Url,
        auth: SnowflakeAuthConfig,
    ) -> Result<Self, SnowflakeError> {
        let cfg = Self {
            account: account.into(),
            base_url,
            user: None,
            session: SnowflakeSessionContext::default(),
            auth,
            wait_timeout_secs: DEFAULT_WAIT_TIMEOUT_SECS,
            query_timeout: None,
            ca_pem: None,
            tls_profile: TlsProfile::Compatible,
            user_agent: Self::default_user_agent(),
            max_decompressed_chunk_bytes: DEFAULT_MAX_DECOMPRESSED_CHUNK_BYTES,
            prefetch_concurrency: PRESIGNED_PREFETCH_CONCURRENCY,
        };
        cfg.validate()?;
        Ok(cfg)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_account_locators_and_org_identifiers() {
        assert_eq!(
            normalize_account_for_jwt("xy12345.us-east-1.aws.snowflakecomputing.com").unwrap(),
            "XY12345"
        );
        assert_eq!(
            normalize_account_for_jwt("xy12345.east-us-2.azure").unwrap(),
            "XY12345"
        );
        assert_eq!(
            normalize_account_for_jwt("myorg-myacct.snowflakecomputing.com").unwrap(),
            "MYORG-MYACCT"
        );
        assert_eq!(
            normalize_account_for_jwt("myorg-myacct").unwrap(),
            "MYORG-MYACCT"
        );
        assert_eq!(
            normalize_account_for_jwt("HTTPS://XY12345.us-east-1.aws.snowflakecomputing.com")
                .unwrap(),
            "XY12345"
        );
        assert!(matches!(
            normalize_account_for_jwt("  "),
            Err(SnowflakeError::Config(_))
        ));
        assert!(matches!(
            normalize_account_for_jwt("acct\r\nHeader: evil"),
            Err(SnowflakeError::Config(_))
        ));
        for bad in [
            "acct/evil",
            "acct?x=1",
            "acct#frag",
            "user@acct",
            "acct name",
        ] {
            assert!(matches!(
                derive_base_url(bad, None),
                Err(SnowflakeError::Config(_))
            ));
        }
    }

    #[test]
    fn rejects_excessive_prefetch_concurrency() {
        let url = derive_base_url("acct", None).unwrap();
        let mut cfg = SnowflakeClientConfig::new(
            "acct",
            url,
            SnowflakeAuthConfig::OAuth {
                token: "tok".to_string(),
            },
        )
        .unwrap();
        cfg.prefetch_concurrency = PRESIGNED_PREFETCH_CONCURRENCY + 1;
        assert!(matches!(cfg.validate(), Err(SnowflakeError::Config(_))));
    }

    #[test]
    fn debug_redacts_secrets_across_auth_variants() {
        let url = derive_base_url("myorg-myacct", None).unwrap();
        assert_eq!(url.as_str(), "https://myorg-myacct.snowflakecomputing.com/");

        let key_cfg = SnowflakeClientConfig::new(
            "myorg-myacct",
            url.clone(),
            SnowflakeAuthConfig::KeyPairJwt {
                private_key_pem: b"SUPER_SECRET_PEM".to_vec(),
                passphrase: Some("SUPER_SECRET_PASS".to_string()),
                user: "alice".to_string(),
            },
        )
        .unwrap();
        let dbg = format!("{key_cfg:?}");
        assert!(!dbg.contains("SUPER_SECRET_PEM"));
        assert!(!dbg.contains("SUPER_SECRET_PASS"));
        assert!(dbg.contains("[REDACTED]"));

        let pw_cfg = SnowflakeClientConfig::new(
            "myorg-myacct",
            url,
            SnowflakeAuthConfig::PasswordMfa {
                user: "alice".to_string(),
                password: "SUPER_SECRET_PASSWORD".to_string(),
                passcode: Some("123456".to_string()),
                authenticator: Some("username_password_mfa".to_string()),
            },
        )
        .unwrap();
        let pw_dbg = format!("{pw_cfg:?}");
        assert!(!pw_dbg.contains("SUPER_SECRET_PASSWORD"));
        assert!(!pw_dbg.contains("123456"));
        assert!(pw_dbg.contains("[REDACTED]"));
    }

    #[test]
    fn strict_tls_rejects_http_base_url() {
        let http_url = derive_base_url("acct", Some("http://127.0.0.1:8080")).unwrap();
        let mut cfg = SnowflakeClientConfig::new(
            "acct",
            http_url,
            SnowflakeAuthConfig::OAuth {
                token: "tok".to_string(),
            },
        )
        .unwrap();
        cfg.tls_profile = TlsProfile::Strict;
        assert!(matches!(cfg.validate(), Err(SnowflakeError::Config(_))));
    }
}
