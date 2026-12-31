//! Sybase client configuration, `sybase://` / `sybases://` DSN parsing, and validation.

use std::fmt;
use std::time::Duration;

use url::Url;
use vertebra_core::tls::TlsProfile;

use crate::errors::SybaseError;

/// Default TCP port for Sybase Adaptive Server Enterprise (ASE).
pub const DEFAULT_SYBASE_PORT: u16 = 5000;
/// Default TDS 5.0 negotiated packet size in bytes.
pub const DEFAULT_SYBASE_PACKET_SIZE: u16 = 2048;
/// Minimum TDS 5.0 packet size in bytes (also the required increment).
pub const MIN_SYBASE_PACKET_SIZE: u16 = 512;
/// Default TCP/TLS connect timeout in milliseconds.
pub const DEFAULT_CONNECT_TIMEOUT_MS: u64 = 10_000;
/// Default query execution timeout in milliseconds.
pub const DEFAULT_QUERY_TIMEOUT_MS: u64 = 30_000;

/// Local TLS verification policy for `vertebra-sybase` connections.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SybaseTlsMode {
    #[default]
    Disable,
    Prefer,
    Require,
    VerifyCa,
    VerifyFull,
}

impl SybaseTlsMode {
    /// Parse a TLS mode string (`disable`, `prefer`, `require`, `verify-ca`, `verify-full`).
    pub fn parse(raw: &str) -> Result<Self, SybaseError> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "disable" | "false" | "off" => Ok(Self::Disable),
            "prefer" | "allow" => Ok(Self::Prefer),
            "require" | "true" | "on" => Ok(Self::Require),
            "verify-ca" | "verify_ca" => Ok(Self::VerifyCa),
            "verify-full" | "verify_full" => Ok(Self::VerifyFull),
            other => Err(SybaseError::config(format!(
                "unsupported Sybase TLS mode `{other}`"
            ))),
        }
    }

    /// Return the canonical lowercase mode name accepted by [`SybaseTlsMode::parse`].
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Disable => "disable",
            Self::Prefer => "prefer",
            Self::Require => "require",
            Self::VerifyCa => "verify-ca",
            Self::VerifyFull => "verify-full",
        }
    }

    /// Return `true` when this mode always performs an immediate TLS handshake.
    pub const fn requires_immediate_tls(self) -> bool {
        matches!(self, Self::Require | Self::VerifyCa | Self::VerifyFull)
    }
}

/// Password encryption policy for Sybase TDS 5.0 ENCRYPT4 negotiation.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum SybasePasswordEncryption {
    #[default]
    Auto,
    Required,
    Disabled,
}

impl SybasePasswordEncryption {
    /// Parse a password encryption policy (`auto`, `required`, `disabled`).
    pub fn parse(raw: &str) -> Result<Self, SybaseError> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "auto" => Ok(Self::Auto),
            "required" | "require" | "true" | "on" => Ok(Self::Required),
            "disabled" | "disable" | "false" | "off" => Ok(Self::Disabled),
            other => Err(SybaseError::config(format!(
                "unsupported Sybase password_encryption policy `{other}`: expected `auto`, `required`, or `disabled`"
            ))),
        }
    }

    /// Return the canonical lowercase policy name.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Auto => "auto",
            Self::Required => "required",
            Self::Disabled => "disabled",
        }
    }
}

/// Sybase transaction isolation levels (`0`..`3`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SybaseIsolationLevel {
    ReadUncommitted,
    ReadCommitted,
    RepeatableRead,
    Serializable,
}

impl SybaseIsolationLevel {
    /// Parse a transaction isolation level string or Sybase numeric level (`0`..`3`).
    pub fn parse(raw: &str) -> Result<Self, SybaseError> {
        match raw.trim().to_ascii_lowercase().replace('-', "_").as_str() {
            "0" | "read_uncommitted" | "read uncommitted" => Ok(Self::ReadUncommitted),
            "1" | "read_committed" | "read committed" => Ok(Self::ReadCommitted),
            "2" | "repeatable_read" | "repeatable read" => Ok(Self::RepeatableRead),
            "3" | "serializable" => Ok(Self::Serializable),
            other => Err(SybaseError::config(format!(
                "unsupported Sybase isolation level `{other}`"
            ))),
        }
    }

    /// Return the Sybase `SET TRANSACTION ISOLATION LEVEL` statement for this level.
    pub const fn set_sql(self) -> &'static str {
        match self {
            Self::ReadUncommitted => "SET TRANSACTION ISOLATION LEVEL 0",
            Self::ReadCommitted => "SET TRANSACTION ISOLATION LEVEL 1",
            Self::RepeatableRead => "SET TRANSACTION ISOLATION LEVEL 2",
            Self::Serializable => "SET TRANSACTION ISOLATION LEVEL 3",
        }
    }
}

/// Validated connection configuration for a native `vertebra.db.adapters.sybase._native` client.
#[derive(Clone)]
pub struct SybaseClientConfig {
    pub dsn: String,
    pub host: String,
    pub port: u16,
    pub database: String,
    pub user: String,
    pub password: String,
    pub application_name: String,
    pub charset: String,
    pub packet_size: u16,
    pub tls_mode: SybaseTlsMode,
    pub tls_profile: TlsProfile,
    pub password_encryption: SybasePasswordEncryption,
    pub ca_pem: Option<Vec<u8>>,
    pub client_cert_pem: Option<Vec<u8>>,
    pub client_key_pem: Option<Vec<u8>>,
    pub server_name: Option<String>,
    pub connect_timeout: Duration,
    pub query_timeout: Duration,
    pub statement_cache_capacity: usize,
    pub enable_lowercase_column_names: bool,
    pub allow_plaintext_login: bool,
}

impl Default for SybaseClientConfig {
    fn default() -> Self {
        Self {
            dsn: format!("sybase://sa@127.0.0.1:{DEFAULT_SYBASE_PORT}/master"),
            host: "127.0.0.1".to_string(),
            port: DEFAULT_SYBASE_PORT,
            database: "master".to_string(),
            user: "sa".to_string(),
            password: String::new(),
            application_name: "vertebra-sybase".to_string(),
            charset: "utf8".to_string(),
            packet_size: DEFAULT_SYBASE_PACKET_SIZE,
            tls_mode: SybaseTlsMode::Disable,
            tls_profile: TlsProfile::Compatible,
            password_encryption: SybasePasswordEncryption::Auto,
            ca_pem: None,
            client_cert_pem: None,
            client_key_pem: None,
            server_name: None,
            connect_timeout: Duration::from_millis(DEFAULT_CONNECT_TIMEOUT_MS),
            query_timeout: Duration::from_millis(DEFAULT_QUERY_TIMEOUT_MS),
            statement_cache_capacity: 128,
            enable_lowercase_column_names: false,
            allow_plaintext_login: false,
        }
    }
}

impl fmt::Debug for SybaseClientConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SybaseClientConfig")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("database", &self.database)
            .field("user", &self.user)
            .field("password", &"[REDACTED]")
            .field("application_name", &self.application_name)
            .field("charset", &self.charset)
            .field("packet_size", &self.packet_size)
            .field("tls_mode", &self.tls_mode)
            .field("tls_profile", &self.tls_profile)
            .field("password_encryption", &self.password_encryption)
            .field("has_ca_pem", &self.ca_pem.is_some())
            .field("has_client_cert", &self.client_cert_pem.is_some())
            .field("server_name", &self.server_name)
            .field("connect_timeout", &self.connect_timeout)
            .field("query_timeout", &self.query_timeout)
            .field("statement_cache_capacity", &self.statement_cache_capacity)
            .field(
                "enable_lowercase_column_names",
                &self.enable_lowercase_column_names,
            )
            .field("allow_plaintext_login", &self.allow_plaintext_login)
            .finish()
    }
}

/// Validate a Sybase database identifier for safe bracket-quoted `USE [db]` dispatch.
pub fn validate_database_name(database: &str) -> Result<(), SybaseError> {
    if database.is_empty() {
        return Err(SybaseError::config(
            "Sybase database name must not be empty",
        ));
    }
    if database
        .chars()
        .any(|c| c == '\0' || c == ']' || c.is_control())
    {
        return Err(SybaseError::config(format!(
            "invalid Sybase database name `{database}`: must not contain control characters, NUL, or `]`"
        )));
    }
    Ok(())
}

fn percent_decode(raw: &str) -> Result<String, SybaseError> {
    vertebra_core::util::percent_decode_strict(raw)
        .map(std::borrow::Cow::into_owned)
        .map_err(|e| {
            SybaseError::config(format!(
                "invalid percent-encoding in DSN component `{raw}`: {e}"
            ))
        })
}

fn parse_dsn_bool(key: &str, raw: &str) -> Result<bool, SybaseError> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" | "on" => Ok(true),
        "false" | "0" | "no" | "off" => Ok(false),
        _ => Err(SybaseError::config(format!(
            "invalid {key} value `{raw}`: expected true/false, 1/0, yes/no, or on/off"
        ))),
    }
}

impl SybaseClientConfig {
    /// Parse and validate a `sybase://` or `sybases://` DSN.
    pub fn from_dsn(dsn: &str) -> Result<Self, SybaseError> {
        let parsed =
            Url::parse(dsn).map_err(|e| SybaseError::config(format!("invalid Sybase DSN: {e}")))?;

        let default_tls_mode = match parsed.scheme() {
            "sybase" => SybaseTlsMode::Disable,
            "sybases" => SybaseTlsMode::VerifyFull,
            other => {
                return Err(SybaseError::config(format!(
                    "unsupported Sybase DSN scheme `{other}`: expected `sybase` or `sybases`"
                )));
            }
        };

        let host = parsed
            .host_str()
            .ok_or_else(|| SybaseError::config("Sybase DSN must include a host"))?
            .to_string();
        let port = parsed.port().unwrap_or(DEFAULT_SYBASE_PORT);

        let mut cfg = Self {
            dsn: dsn.to_string(),
            host,
            port,
            tls_mode: default_tls_mode,
            ..Self::default()
        };

        if !parsed.username().is_empty() {
            cfg.user = percent_decode(parsed.username())?;
        }
        if let Some(raw_pw) = parsed.password() {
            cfg.password = percent_decode(raw_pw)?;
        }

        let trimmed_path = parsed.path().trim_start_matches('/');
        if !trimmed_path.is_empty() {
            cfg.database = percent_decode(trimmed_path)?;
        }

        for (key, value) in parsed.query_pairs() {
            match key.to_ascii_lowercase().as_str() {
                "tls_mode" | "sslmode" => {
                    cfg.tls_mode = SybaseTlsMode::parse(&value)?;
                }
                "tls_profile" => {
                    cfg.tls_profile = TlsProfile::parse(&value)
                        .map_err(|e| SybaseError::config(e.to_string()))?;
                }
                "password_encryption" => {
                    cfg.password_encryption = SybasePasswordEncryption::parse(&value)?;
                }
                "charset" => {
                    cfg.charset = value.into_owned();
                }
                "packet_size" => {
                    cfg.packet_size = value.parse::<u16>().map_err(|e| {
                        SybaseError::config(format!("invalid Sybase `packet_size` `{value}`: {e}"))
                    })?;
                }
                "application_name" => {
                    cfg.application_name = value.into_owned();
                }
                "server_name" => {
                    let s = value.trim();
                    cfg.server_name = (!s.is_empty()).then(|| s.to_string());
                }
                "connect_timeout_ms" => {
                    let ms = value.parse::<u64>().map_err(|e| {
                        SybaseError::config(format!(
                            "invalid Sybase `connect_timeout_ms` `{value}`: {e}"
                        ))
                    })?;
                    cfg.connect_timeout = Duration::from_millis(ms);
                }
                "query_timeout_ms" => {
                    let ms = value.parse::<u64>().map_err(|e| {
                        SybaseError::config(format!(
                            "invalid Sybase `query_timeout_ms` `{value}`: {e}"
                        ))
                    })?;
                    cfg.query_timeout = Duration::from_millis(ms);
                }
                "enable_lowercase_column_names" => {
                    cfg.enable_lowercase_column_names =
                        parse_dsn_bool("enable_lowercase_column_names", &value)?;
                }
                "allow_plaintext_login" => {
                    cfg.allow_plaintext_login = parse_dsn_bool("allow_plaintext_login", &value)?;
                }
                _ => {}
            }
        }

        cfg.validate()?;
        Ok(cfg)
    }

    /// Validate all configuration invariants before dialing.
    pub fn validate(&self) -> Result<(), SybaseError> {
        if self.host.trim().is_empty() {
            return Err(SybaseError::config("Sybase host must not be empty"));
        }
        if self.port == 0 {
            return Err(SybaseError::config("Sybase port must be non-zero"));
        }
        if self.packet_size < MIN_SYBASE_PACKET_SIZE
            || !self.packet_size.is_multiple_of(MIN_SYBASE_PACKET_SIZE)
        {
            return Err(SybaseError::config(format!(
                "Sybase packet_size {} must be at least {} and a multiple of {}",
                self.packet_size, MIN_SYBASE_PACKET_SIZE, MIN_SYBASE_PACKET_SIZE
            )));
        }
        if self.client_cert_pem.is_some() != self.client_key_pem.is_some() {
            return Err(SybaseError::config(
                "both client_cert_pem and client_key_pem must be provided for Sybase mTLS",
            ));
        }
        validate_database_name(&self.database)?;

        if self.tls_profile == TlsProfile::Strict && !self.tls_mode.requires_immediate_tls() {
            return Err(SybaseError::config(format!(
                "tls_profile `strict` cannot be combined with TLS mode `{}` because it permits a \
                 plaintext connection; use `require` with `ca_pem`, `verify-ca`, or `verify-full`",
                self.tls_mode.as_str()
            )));
        }
        if self.tls_profile == TlsProfile::Strict
            && self.tls_mode == SybaseTlsMode::Require
            && self.ca_pem.is_none()
        {
            return Err(SybaseError::config(
                "tls_profile `strict` cannot be combined with TLS mode `require` without `ca_pem` \
                 because it skips server certificate verification; provide `ca_pem` or use \
                 `verify-ca` or `verify-full`",
            ));
        }
        Ok(())
    }

    /// Return a validated clone of this configuration targeting a different database.
    pub fn with_database(&self, database: impl Into<String>) -> Result<Self, SybaseError> {
        let next_db = database.into();
        validate_database_name(&next_db)?;

        let mut cloned = self.clone();
        cloned.database = next_db.clone();
        if let Ok(mut parsed) = Url::parse(&self.dsn) {
            parsed.set_path(&format!("/{next_db}"));
            cloned.dsn = parsed.to_string();
        } else {
            let scheme = if matches!(self.tls_mode, SybaseTlsMode::Disable) {
                "sybase"
            } else {
                "sybases"
            };
            cloned.dsn = format!(
                "{scheme}://{}@{}:{}/{next_db}",
                self.user, self.host, self.port
            );
        }
        cloned.validate()?;
        Ok(cloned)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::errors::SybaseErrorKind;

    #[test]
    fn default_sybase_dsn_uses_port_5000_and_disable_tls() {
        let cfg = SybaseClientConfig::from_dsn("sybase://sa:secret%21pw@db.local/appdb").unwrap();
        assert_eq!(cfg.host, "db.local");
        assert_eq!(cfg.port, 5000);
        assert_eq!(cfg.user, "sa");
        assert_eq!(cfg.password, "secret!pw");
        assert_eq!(cfg.database, "appdb");
        assert_eq!(cfg.tls_mode, SybaseTlsMode::Disable);
        assert_eq!(cfg.password_encryption, SybasePasswordEncryption::Auto);
    }

    #[test]
    fn secure_sybases_dsn_defaults_to_verify_full() {
        let cfg = SybaseClientConfig::from_dsn("sybases://sa:pw@db.local:5001/appdb").unwrap();
        assert_eq!(cfg.port, 5001);
        assert_eq!(cfg.tls_mode, SybaseTlsMode::VerifyFull);
        assert_eq!(cfg.database, "appdb");
    }

    #[test]
    fn strict_profile_rejects_disable_and_prefer_modes() {
        let err =
            SybaseClientConfig::from_dsn("sybase://db.local/appdb?tls_profile=strict").unwrap_err();
        assert_eq!(err.kind, SybaseErrorKind::Interface);
        assert!(
            err.message
                .contains("use `require` with `ca_pem`, `verify-ca`, or `verify-full`")
        );

        let err_prefer = SybaseClientConfig::from_dsn(
            "sybase://db.local/appdb?tls_mode=prefer&tls_profile=strict",
        )
        .unwrap_err();
        assert_eq!(err_prefer.kind, SybaseErrorKind::Interface);

        let err_require_no_ca = SybaseClientConfig::from_dsn(
            "sybase://db.local/appdb?tls_mode=require&tls_profile=strict",
        )
        .unwrap_err();
        assert_eq!(err_require_no_ca.kind, SybaseErrorKind::Interface);
        assert!(err_require_no_ca.message.contains("without `ca_pem`"));

        let mut require_with_ca =
            SybaseClientConfig::from_dsn("sybase://db.local/appdb?tls_mode=require").unwrap();
        require_with_ca.tls_profile = TlsProfile::Strict;
        require_with_ca.ca_pem =
            Some(b"-----BEGIN CERTIFICATE-----\ntest\n-----END CERTIFICATE-----\n".to_vec());
        assert!(require_with_ca.validate().is_ok());
    }

    #[test]
    fn strict_profile_accepts_verify_full_on_sybases() {
        let cfg =
            SybaseClientConfig::from_dsn("sybases://db.local/appdb?tls_profile=strict").unwrap();
        assert_eq!(cfg.tls_profile, TlsProfile::Strict);
        assert_eq!(cfg.tls_mode, SybaseTlsMode::VerifyFull);
    }

    #[test]
    fn unknown_scheme_returns_interface_error() {
        let err = SybaseClientConfig::from_dsn("memory://sybase").unwrap_err();
        assert_eq!(err.kind, SybaseErrorKind::Interface);
    }

    #[test]
    fn invalid_packet_sizes_fail_validation() {
        for bad in [256_u16, 1000] {
            let err = SybaseClientConfig::from_dsn(&format!(
                "sybase://db.local/master?packet_size={bad}"
            ))
            .unwrap_err();
            assert_eq!(err.kind, SybaseErrorKind::Interface);
        }
    }

    #[test]
    fn with_database_clones_and_updates_dsn() {
        let base = SybaseClientConfig::from_dsn("sybase://sa:pw@db.local/master").unwrap();
        let updated = base.with_database("reporting").unwrap();
        assert_eq!(updated.database, "reporting");
        assert!(updated.dsn.ends_with("/reporting"));
        assert_eq!(base.database, "master");

        let bad = base.with_database("bad]name").unwrap_err();
        assert_eq!(bad.kind, SybaseErrorKind::Interface);
    }

    #[test]
    fn debug_redacts_password() {
        let cfg =
            SybaseClientConfig::from_dsn("sybase://sa:super-secret-value@db.local/master").unwrap();
        let dbg = format!("{cfg:?}");
        assert!(dbg.contains("[REDACTED]"));
        assert!(!dbg.contains("super-secret-value"));
    }

    #[test]
    fn isolation_levels_render_sybase_sql() {
        assert_eq!(
            SybaseIsolationLevel::parse("read-uncommitted")
                .unwrap()
                .set_sql(),
            "SET TRANSACTION ISOLATION LEVEL 0"
        );
        assert_eq!(
            SybaseIsolationLevel::parse("read_committed")
                .unwrap()
                .set_sql(),
            "SET TRANSACTION ISOLATION LEVEL 1"
        );
        assert_eq!(
            SybaseIsolationLevel::parse("repeatable_read")
                .unwrap()
                .set_sql(),
            "SET TRANSACTION ISOLATION LEVEL 2"
        );
        assert_eq!(
            SybaseIsolationLevel::parse("serializable")
                .unwrap()
                .set_sql(),
            "SET TRANSACTION ISOLATION LEVEL 3"
        );
    }

    #[test]
    fn enable_lowercase_column_names_defaults_to_false_and_parses_dsn_variants() {
        assert!(!SybaseClientConfig::default().enable_lowercase_column_names);
        let default_cfg = SybaseClientConfig::from_dsn("sybase://sa@db.local/master").unwrap();
        assert!(!default_cfg.enable_lowercase_column_names);

        for raw in ["true", "1", "yes", "on", "TRUE", "On"] {
            let cfg = SybaseClientConfig::from_dsn(&format!(
                "sybase://sa@db.local/master?enable_lowercase_column_names={raw}"
            ))
            .unwrap();
            assert!(
                cfg.enable_lowercase_column_names,
                "expected `{raw}` to parse as true"
            );
        }

        for raw in ["false", "0", "no", "off", "FALSE", "Off"] {
            let cfg = SybaseClientConfig::from_dsn(&format!(
                "sybase://sa@db.local/master?enable_lowercase_column_names={raw}"
            ))
            .unwrap();
            assert!(
                !cfg.enable_lowercase_column_names,
                "expected `{raw}` to parse as false"
            );
        }

        let upper_key = SybaseClientConfig::from_dsn(
            "sybase://sa@db.local/master?ENABLE_LOWERCASE_COLUMN_NAMES=yes",
        )
        .unwrap();
        assert!(upper_key.enable_lowercase_column_names);
        assert!(format!("{upper_key:?}").contains("enable_lowercase_column_names: true"));

        for bad in ["invalid", "maybe", "2", ""] {
            let err = SybaseClientConfig::from_dsn(&format!(
                "sybase://sa@db.local/master?enable_lowercase_column_names={bad}"
            ))
            .unwrap_err();
            assert_eq!(err.kind, SybaseErrorKind::Interface);
            assert!(
                err.message
                    .contains("invalid enable_lowercase_column_names value")
            );
        }
    }

    #[test]
    fn allow_plaintext_login_defaults_to_false_and_parses_dsn_variants() {
        assert!(!SybaseClientConfig::default().allow_plaintext_login);
        let default_cfg = SybaseClientConfig::from_dsn("sybase://sa@db.local/master").unwrap();
        assert!(!default_cfg.allow_plaintext_login);

        for raw in ["true", "1", "yes", "on", "TRUE", "On"] {
            let cfg = SybaseClientConfig::from_dsn(&format!(
                "sybase://sa@db.local/master?allow_plaintext_login={raw}"
            ))
            .unwrap();
            assert!(
                cfg.allow_plaintext_login,
                "expected `{raw}` to parse as true"
            );
        }

        for raw in ["false", "0", "no", "off", "FALSE", "Off"] {
            let cfg = SybaseClientConfig::from_dsn(&format!(
                "sybase://sa@db.local/master?allow_plaintext_login={raw}"
            ))
            .unwrap();
            assert!(
                !cfg.allow_plaintext_login,
                "expected `{raw}` to parse as false"
            );
        }

        let upper_key =
            SybaseClientConfig::from_dsn("sybase://sa@db.local/master?ALLOW_PLAINTEXT_LOGIN=yes")
                .unwrap();
        assert!(upper_key.allow_plaintext_login);
        assert!(format!("{upper_key:?}").contains("allow_plaintext_login: true"));

        for bad in ["invalid", "maybe", "2", ""] {
            let err = SybaseClientConfig::from_dsn(&format!(
                "sybase://sa@db.local/master?allow_plaintext_login={bad}"
            ))
            .unwrap_err();
            assert_eq!(err.kind, SybaseErrorKind::Interface);
            assert!(err.message.contains("invalid allow_plaintext_login value"));
        }
    }

    #[test]
    fn validate_database_name_rejects_closing_bracket_across_entry_points() {
        let base = SybaseClientConfig::from_dsn("sybase://sa:pw@db.local/master").unwrap();
        for bad_db in ["db]injection", "bad]name", "]leading", "trailing]"] {
            let direct_err = validate_database_name(bad_db).unwrap_err();
            assert_eq!(direct_err.kind, SybaseErrorKind::Interface);

            let with_err = base.with_database(bad_db).unwrap_err();
            assert_eq!(with_err.kind, SybaseErrorKind::Interface);

            let raw_dsn = format!("sybase://sa:pw@db.local/{bad_db}");
            let dsn_err = SybaseClientConfig::from_dsn(&raw_dsn).unwrap_err();
            assert_eq!(dsn_err.kind, SybaseErrorKind::Interface);

            let encoded_dsn = format!("sybase://sa:pw@db.local/{}", bad_db.replace(']', "%5D"));
            let encoded_err = SybaseClientConfig::from_dsn(&encoded_dsn).unwrap_err();
            assert_eq!(encoded_err.kind, SybaseErrorKind::Interface);
        }
    }
}
