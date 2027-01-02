//! Pure in-memory configuration validation and secret redaction for `vertebra-oracle`.

use std::collections::BTreeMap;
use std::fmt;
use std::time::Duration;

use vertebra_core::TlsProfile;

use crate::errors::OracleError;

/// Default Oracle DSN when no endpoint overrides are supplied.
pub const DEFAULT_ORACLE_DSN: &str = "oracle://localhost:1521/FREEPDB1";

/// Authentication mode for an Oracle Thin connection.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum OracleAuthMode {
    /// Traditional O5LOGON password verifier.
    #[default]
    Password,
    /// IAM or OAuth2 bearer token authentication.
    Token,
    /// External wallet / SEPS authentication (`cwallet.sso` / `ewallet.p12`).
    External,
}

impl OracleAuthMode {
    /// Parse an authentication mode string (`"password"`, `"token"`, or `"external"`).
    pub fn parse(value: &str) -> Result<Self, OracleError> {
        match value.trim() {
            v if v.eq_ignore_ascii_case("password") => Ok(Self::Password),
            v if v.eq_ignore_ascii_case("token") => Ok(Self::Token),
            v if v.eq_ignore_ascii_case("external") => Ok(Self::External),
            other => Err(OracleError::Config(format!(
                "invalid Oracle auth_mode {other:?}; expected 'password', 'token', or 'external'"
            ))),
        }
    }

    /// Return the canonical string identifier for this authentication mode.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Password => "password",
            Self::Token => "token",
            Self::External => "external",
        }
    }
}

/// Database Resident Connection Pooling (DRCP) session purity.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum DrcpPurity {
    /// Reuse a pooled server process (`ATTR_PURITY_SELF`).
    #[default]
    SelfPurity,
    /// Require a fresh server process (`ATTR_PURITY_NEW`).
    NewPurity,
}

impl DrcpPurity {
    /// Parse a DRCP purity value (`"SELF"` or `"NEW"`).
    pub fn parse(value: &str) -> Result<Self, OracleError> {
        match value.trim() {
            v if v.eq_ignore_ascii_case("SELF") => Ok(Self::SelfPurity),
            v if v.eq_ignore_ascii_case("NEW") => Ok(Self::NewPurity),
            other => Err(OracleError::Config(format!(
                "invalid Oracle DRCP purity {other:?}; expected 'SELF' or 'NEW'"
            ))),
        }
    }

    /// Return the canonical uppercase string (`"SELF"` or `"NEW"`).
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::SelfPurity => "SELF",
            Self::NewPurity => "NEW",
        }
    }
}

/// Transport protocol for an Oracle TNS listener endpoint.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum OracleProtocol {
    /// Plain TCP listener (`PROTOCOL=tcp`).
    #[default]
    Tcp,
    /// Mutual-TLS / TLS listener (`PROTOCOL=tcps`).
    Tcps,
}

impl OracleProtocol {
    /// Parse a transport protocol identifier (`"tcp"` or `"tcps"`).
    pub fn parse(value: &str) -> Result<Self, OracleError> {
        match value.trim() {
            v if v.eq_ignore_ascii_case("tcp") => Ok(Self::Tcp),
            v if v.eq_ignore_ascii_case("tcps") => Ok(Self::Tcps),
            other => Err(OracleError::Config(format!(
                "invalid Oracle protocol {other:?}; expected 'tcp' or 'tcps'"
            ))),
        }
    }

    /// Return the canonical lowercase protocol name (`"tcp"` or `"tcps"`).
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Tcp => "tcp",
            Self::Tcps => "tcps",
        }
    }
}

/// Action to take for Oracle `SESSIONTIMEZONE` immediately after connecting.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SessionTimezoneAction {
    /// Leave the database/session default timezone untouched (skip `ALTER SESSION SET TIME_ZONE`).
    Inherit,
    /// Apply a strictly validated offset (`[+-]HH:MM`) or IANA region name.
    Set(String),
}

fn is_valid_iana_segment(segment: &str, max_len: usize, require_leading_alpha: bool) -> bool {
    let bytes = segment.as_bytes();
    if bytes.is_empty() || bytes.len() > max_len {
        return false;
    }
    if require_leading_alpha && !bytes[0].is_ascii_alphabetic() {
        return false;
    }
    bytes
        .iter()
        .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'+' | b'-'))
}

fn is_valid_tz_offset(raw: &str) -> bool {
    let bytes = raw.as_bytes();
    if bytes.len() != 6 || !matches!(bytes[0], b'+' | b'-') || bytes[3] != b':' {
        return false;
    }
    if !bytes[1].is_ascii_digit()
        || !bytes[2].is_ascii_digit()
        || !bytes[4].is_ascii_digit()
        || !bytes[5].is_ascii_digit()
    {
        return false;
    }
    let hours = i32::from(bytes[1] - b'0') * 10 + i32::from(bytes[2] - b'0');
    let minutes = i32::from(bytes[4] - b'0') * 10 + i32::from(bytes[5] - b'0');
    if minutes > 59 {
        return false;
    }
    let total_minutes = hours * 60 + minutes;
    let signed = if bytes[0] == b'-' {
        -total_minutes
    } else {
        total_minutes
    };
    (-12 * 60..=14 * 60).contains(&signed)
}

fn is_valid_iana_timezone(raw: &str) -> bool {
    if raw.is_empty() || raw.len() > 64 {
        return false;
    }
    let mut parts = raw.split('/');
    let Some(first) = parts.next() else {
        return false;
    };
    if !is_valid_iana_segment(first, 32, true) {
        return false;
    }
    let mut count = 1usize;
    for part in parts {
        count += 1;
        if count > 3 || !is_valid_iana_segment(part, 32, false) {
            return false;
        }
    }
    true
}

/// Strictly validate an Oracle `session_timezone` option before any socket I/O.
///
/// Accepts `"inherit"` (case-insensitive) to skip `ALTER SESSION SET TIME_ZONE`, numeric offsets
/// `[+-]HH:MM` within `-12:00..=+14:00`, `"UTC"`, or strict IANA region names (max 64 bytes, zero
/// quotes, semicolons, or whitespace).
pub fn validate_session_timezone(raw: &str) -> Result<SessionTimezoneAction, OracleError> {
    if raw.contains('\0') {
        return Err(OracleError::Config(
            "Oracle option 'session_timezone' must not contain NUL bytes".to_owned(),
        ));
    }
    if raw.eq_ignore_ascii_case("inherit") {
        return Ok(SessionTimezoneAction::Inherit);
    }
    if is_valid_tz_offset(raw) || is_valid_iana_timezone(raw) {
        return Ok(SessionTimezoneAction::Set(raw.to_owned()));
    }
    Err(OracleError::Config(format!(
        "invalid Oracle session_timezone {raw:?}; expected 'inherit', a [+-]HH:MM offset in -12:00..=+14:00, 'UTC', or an IANA region name"
    )))
}

/// Unvalidated keyword options passed into `SyncOracleClient`, `AsyncOracleClient`, or pool constructors.
#[derive(Clone)]
pub struct RawOracleOptions {
    pub user: Option<String>,
    pub password: Option<String>,
    pub proxy_user: Option<String>,
    pub session_timezone: Option<String>,
    pub dsn: Option<String>,
    pub host: String,
    pub port: i32,
    pub service_name: String,
    pub sid: Option<String>,
    pub tns_admin: Option<String>,
    pub connect_descriptor: Option<String>,
    pub protocol: String,
    pub ssl_server_dn_match: bool,
    pub ssl_server_cert_dn: Option<String>,
    pub tls_profile: String,
    pub wallet_location: Option<String>,
    pub wallet_password: Option<String>,
    pub pem_cert_data: Option<Vec<u8>>,
    pub cwallet_sso_data: Option<Vec<u8>>,
    pub auth_mode: String,
    pub externalauth: bool,
    pub access_token: Option<String>,
    pub token_auth_options: Option<BTreeMap<String, String>>,
    pub cclass: Option<String>,
    pub purity: String,
    pub connection_tag: Option<String>,
    pub stmtcachesize: i32,
    pub prefetchrows: i64,
    pub arraysize: i64,
    pub call_timeout_ms: Option<i64>,
    pub connect_timeout: f64,
    pub enable_lowercase_column_names: bool,
    pub client_identifier: Option<String>,
    pub module: Option<String>,
    pub action: Option<String>,
    pub ecid: Option<String>,
}

impl Default for RawOracleOptions {
    fn default() -> Self {
        Self {
            user: None,
            password: None,
            proxy_user: None,
            session_timezone: None,
            dsn: None,
            host: "localhost".to_owned(),
            port: 1521,
            service_name: "FREEPDB1".to_owned(),
            sid: None,
            tns_admin: None,
            connect_descriptor: None,
            protocol: "tcp".to_owned(),
            ssl_server_dn_match: true,
            ssl_server_cert_dn: None,
            tls_profile: TlsProfile::Compatible.as_str().to_owned(),
            wallet_location: None,
            wallet_password: None,
            pem_cert_data: None,
            cwallet_sso_data: None,
            auth_mode: "password".to_owned(),
            externalauth: false,
            access_token: None,
            token_auth_options: None,
            cclass: None,
            purity: "SELF".to_owned(),
            connection_tag: None,
            stmtcachesize: 64,
            prefetchrows: 256,
            arraysize: 256,
            call_timeout_ms: None,
            connect_timeout: 10.0,
            enable_lowercase_column_names: true,
            client_identifier: None,
            module: None,
            action: None,
            ecid: None,
        }
    }
}

impl fmt::Debug for RawOracleOptions {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("RawOracleOptions")
            .field("user", &self.user)
            .field("password", &redact_opt(self.password.as_ref()))
            .field("proxy_user", &self.proxy_user)
            .field("session_timezone", &self.session_timezone)
            .field("dsn", &self.dsn)
            .field("host", &self.host)
            .field("port", &self.port)
            .field("service_name", &self.service_name)
            .field("sid", &self.sid)
            .field("tns_admin", &self.tns_admin)
            .field("connect_descriptor", &self.connect_descriptor)
            .field("protocol", &self.protocol)
            .field("ssl_server_dn_match", &self.ssl_server_dn_match)
            .field("ssl_server_cert_dn", &self.ssl_server_cert_dn)
            .field("tls_profile", &self.tls_profile)
            .field("wallet_location", &self.wallet_location)
            .field(
                "wallet_password",
                &redact_opt(self.wallet_password.as_ref()),
            )
            .field("pem_cert_data", &redact_opt(self.pem_cert_data.as_ref()))
            .field(
                "cwallet_sso_data",
                &redact_opt(self.cwallet_sso_data.as_ref()),
            )
            .field("auth_mode", &self.auth_mode)
            .field("externalauth", &self.externalauth)
            .field("access_token", &redact_opt(self.access_token.as_ref()))
            .field(
                "token_auth_options",
                &redact_opt(self.token_auth_options.as_ref()),
            )
            .field("cclass", &self.cclass)
            .field("purity", &self.purity)
            .field("connection_tag", &self.connection_tag)
            .field("stmtcachesize", &self.stmtcachesize)
            .field("prefetchrows", &self.prefetchrows)
            .field("arraysize", &self.arraysize)
            .field("call_timeout_ms", &self.call_timeout_ms)
            .field("connect_timeout", &self.connect_timeout)
            .field(
                "enable_lowercase_column_names",
                &self.enable_lowercase_column_names,
            )
            .field("client_identifier", &self.client_identifier)
            .field("module", &self.module)
            .field("action", &self.action)
            .field("ecid", &self.ecid)
            .finish()
    }
}

/// Validated, immutable Oracle client configuration with secret-redacted `Debug` formatting.
#[derive(Clone, PartialEq, Eq)]
pub struct OracleClientConfig {
    pub user: Option<String>,
    pub password: Option<String>,
    pub proxy_user: Option<String>,
    pub session_timezone: Option<String>,
    pub dsn: Option<String>,
    pub host: String,
    pub port: u16,
    pub service_name: String,
    pub sid: Option<String>,
    pub tns_admin: Option<String>,
    pub connect_descriptor: Option<String>,
    pub protocol: OracleProtocol,
    pub ssl_server_dn_match: bool,
    pub ssl_server_cert_dn: Option<String>,
    pub tls_profile: TlsProfile,
    pub wallet_location: Option<String>,
    pub wallet_password: Option<String>,
    pub pem_cert_data: Option<Vec<u8>>,
    pub cwallet_sso_data: Option<Vec<u8>>,
    pub auth_mode: OracleAuthMode,
    pub externalauth: bool,
    pub access_token: Option<String>,
    pub token_auth_options: Option<BTreeMap<String, String>>,
    pub cclass: Option<String>,
    pub purity: DrcpPurity,
    pub connection_tag: Option<String>,
    pub stmtcachesize: u32,
    pub prefetchrows: u32,
    pub arraysize: u32,
    pub call_timeout_ms: Option<u64>,
    pub connect_timeout: Duration,
    pub enable_lowercase_column_names: bool,
    pub enable_reset_relay: bool,
    pub client_identifier: Option<String>,
    pub module: Option<String>,
    pub action: Option<String>,
    pub ecid: Option<String>,
}

fn check_no_nul(field_name: &str, value: &str) -> Result<(), OracleError> {
    if value.contains('\0') {
        return Err(OracleError::Config(format!(
            "Oracle option '{field_name}' must not contain NUL bytes"
        )));
    }
    Ok(())
}

fn check_opt_no_nul(field_name: &str, value: Option<&String>) -> Result<(), OracleError> {
    if let Some(v) = value {
        check_no_nul(field_name, v)?;
    }
    Ok(())
}

const fn redact_opt<T>(opt: Option<&T>) -> Option<&'static str> {
    if opt.is_some() {
        Some("<redacted>")
    } else {
        None
    }
}

fn parse_supported_tls_profile(raw: &str) -> Result<TlsProfile, OracleError> {
    match TlsProfile::parse(raw).map_err(|e| OracleError::Config(e.to_string()))? {
        TlsProfile::Compatible => Ok(TlsProfile::Compatible),
        TlsProfile::Strict => Err(OracleError::Config(
            "tls_profile `strict` is not available for the Oracle driver: its TLS setup does \
             not expose protocol version or key exchange group selection; use `compatible`"
                .to_owned(),
        )),
    }
}

fn reject_synthetic_memory_dsn(field_name: &str, value: &str) -> Result<(), OracleError> {
    let trimmed = value.trim();
    let lower = trimmed.to_ascii_lowercase();
    let is_memory = lower == ":memory:"
        || lower == "memory"
        || lower.starts_with("memory://")
        || lower.contains("://:memory:")
        || lower == "oracle://memory"
        || lower.starts_with("oracle://memory/")
        || lower.starts_with("oracle://memory:")
        || lower == "oracle+thin://memory"
        || lower.starts_with("oracle+thin://memory/")
        || lower.starts_with("oracle+thin://memory:");
    if is_memory {
        return Err(OracleError::Config(format!(
            "Oracle {field_name} {trimmed:?} is unsupported; configure a real Oracle TNS/EZConnect endpoint"
        )));
    }
    Ok(())
}

impl OracleClientConfig {
    /// Validate raw constructor options purely in memory without DNS, filesystem, or socket I/O.
    pub fn validate(raw: RawOracleOptions) -> Result<Self, OracleError> {
        check_opt_no_nul("user", raw.user.as_ref())?;
        check_opt_no_nul("password", raw.password.as_ref())?;
        check_opt_no_nul("proxy_user", raw.proxy_user.as_ref())?;
        if let Some(v) = raw.proxy_user.as_deref() {
            if v.trim().is_empty() {
                return Err(OracleError::Config(
                    "Oracle option 'proxy_user' must not be empty or whitespace".to_owned(),
                ));
            }
            if v != v.trim() {
                return Err(OracleError::Config(
                    "Oracle option 'proxy_user' must not have leading or trailing whitespace"
                        .to_owned(),
                ));
            }
            if v.bytes().any(|b| b < 0x20 || b == 0x7f) {
                return Err(OracleError::Config(
                    "Oracle option 'proxy_user' must not contain ASCII control characters"
                        .to_owned(),
                ));
            }
        }
        check_opt_no_nul("session_timezone", raw.session_timezone.as_ref())?;
        if let Some(ref tz) = raw.session_timezone {
            validate_session_timezone(tz)?;
        }
        check_opt_no_nul("dsn", raw.dsn.as_ref())?;
        check_no_nul("host", &raw.host)?;
        check_no_nul("service_name", &raw.service_name)?;
        check_opt_no_nul("sid", raw.sid.as_ref())?;
        check_opt_no_nul("tns_admin", raw.tns_admin.as_ref())?;
        check_opt_no_nul("connect_descriptor", raw.connect_descriptor.as_ref())?;
        check_no_nul("protocol", &raw.protocol)?;
        check_opt_no_nul("ssl_server_cert_dn", raw.ssl_server_cert_dn.as_ref())?;
        check_opt_no_nul("wallet_location", raw.wallet_location.as_ref())?;
        check_opt_no_nul("wallet_password", raw.wallet_password.as_ref())?;
        check_no_nul("auth_mode", &raw.auth_mode)?;
        check_opt_no_nul("access_token", raw.access_token.as_ref())?;
        check_opt_no_nul("cclass", raw.cclass.as_ref())?;
        check_no_nul("purity", &raw.purity)?;
        check_opt_no_nul("connection_tag", raw.connection_tag.as_ref())?;
        check_opt_no_nul("client_identifier", raw.client_identifier.as_ref())?;
        check_opt_no_nul("module", raw.module.as_ref())?;
        check_opt_no_nul("action", raw.action.as_ref())?;
        check_opt_no_nul("ecid", raw.ecid.as_ref())?;

        if let Some(opts) = raw.token_auth_options.as_ref() {
            for (k, v) in opts {
                check_no_nul("token_auth_options.key", k)?;
                check_no_nul("token_auth_options.value", v)?;
            }
        }

        let port = u16::try_from(raw.port)
            .ok()
            .filter(|&p| p >= 1)
            .ok_or_else(|| {
                OracleError::Config(format!(
                    "Oracle port must be in 1..=65535; got {}",
                    raw.port
                ))
            })?;

        let host_trimmed = raw.host.trim();
        if host_trimmed.eq_ignore_ascii_case("memory")
            || host_trimmed.eq_ignore_ascii_case(":memory:")
        {
            return Err(OracleError::Config(format!(
                "Oracle host {host_trimmed:?} is unsupported; configure a real Oracle listener hostname"
            )));
        }
        if let Some(dsn) = raw.dsn.as_deref() {
            reject_synthetic_memory_dsn("dsn", dsn)?;
        }
        if let Some(desc) = raw.connect_descriptor.as_deref() {
            reject_synthetic_memory_dsn("connect_descriptor", desc)?;
        }

        if raw.dsn.is_none() && raw.connect_descriptor.is_none() && host_trimmed.is_empty() {
            return Err(OracleError::Config(
                "Oracle host must not be empty when dsn and connect_descriptor are unset"
                    .to_owned(),
            ));
        }

        if raw.dsn.is_none()
            && raw.connect_descriptor.is_none()
            && raw.sid.as_deref().unwrap_or("").trim().is_empty()
            && raw.service_name.trim().is_empty()
        {
            return Err(OracleError::Config(
                "Oracle service_name or sid must not be empty".to_owned(),
            ));
        }

        if !raw.connect_timeout.is_finite() || raw.connect_timeout <= 0.0 {
            return Err(OracleError::Config(format!(
                "Oracle connect_timeout must be finite and > 0.0; got {}",
                raw.connect_timeout
            )));
        }
        let connect_timeout = Duration::from_secs_f64(raw.connect_timeout);

        let stmtcachesize = u32::try_from(raw.stmtcachesize).map_err(|_| {
            OracleError::Config(format!(
                "Oracle stmtcachesize must be >= 0; got {}",
                raw.stmtcachesize
            ))
        })?;

        let prefetchrows = u32::try_from(raw.prefetchrows)
            .ok()
            .filter(|&v| v > 0)
            .ok_or_else(|| {
                OracleError::Config(format!(
                    "Oracle prefetchrows must be > 0; got {}",
                    raw.prefetchrows
                ))
            })?;

        let arraysize = u32::try_from(raw.arraysize)
            .ok()
            .filter(|&v| v > 0)
            .ok_or_else(|| {
                OracleError::Config(format!(
                    "Oracle arraysize must be > 0; got {}",
                    raw.arraysize
                ))
            })?;

        let call_timeout_ms = match raw.call_timeout_ms {
            Some(ms) if ms <= 0 => {
                return Err(OracleError::Config(format!(
                    "Oracle call_timeout_ms must be > 0 when set; got {ms}"
                )));
            }
            Some(ms) => Some(ms as u64),
            None => None,
        };

        let protocol = OracleProtocol::parse(&raw.protocol)?;
        let tls_profile = parse_supported_tls_profile(&raw.tls_profile)?;
        let mut auth_mode = OracleAuthMode::parse(&raw.auth_mode)?;
        if raw.externalauth {
            if auth_mode == OracleAuthMode::Token {
                return Err(OracleError::Config(
                    "Oracle externalauth=True cannot be combined with auth_mode='token'".to_owned(),
                ));
            }
            auth_mode = OracleAuthMode::External;
        }
        let externalauth = raw.externalauth || auth_mode == OracleAuthMode::External;
        let purity = DrcpPurity::parse(&raw.purity)?;

        Ok(Self {
            user: raw.user,
            password: raw.password,
            proxy_user: raw.proxy_user,
            session_timezone: raw.session_timezone,
            dsn: raw.dsn,
            host: raw.host,
            port,
            service_name: raw.service_name,
            sid: raw.sid,
            tns_admin: raw.tns_admin,
            connect_descriptor: raw.connect_descriptor,
            protocol,
            ssl_server_dn_match: raw.ssl_server_dn_match,
            ssl_server_cert_dn: raw.ssl_server_cert_dn,
            tls_profile,
            wallet_location: raw.wallet_location,
            wallet_password: raw.wallet_password,
            pem_cert_data: raw.pem_cert_data,
            cwallet_sso_data: raw.cwallet_sso_data,
            auth_mode,
            externalauth,
            access_token: raw.access_token,
            token_auth_options: raw.token_auth_options,
            cclass: raw.cclass,
            purity,
            connection_tag: raw.connection_tag,
            stmtcachesize,
            prefetchrows,
            arraysize,
            call_timeout_ms,
            connect_timeout,
            enable_lowercase_column_names: raw.enable_lowercase_column_names,
            enable_reset_relay: true,
            client_identifier: raw.client_identifier,
            module: raw.module,
            action: raw.action,
            ecid: raw.ecid,
        })
    }

    /// Resolve the validated [`SessionTimezoneAction`] for this configuration.
    ///
    /// Defaults to `SessionTimezoneAction::Set("+00:00")` when `session_timezone` is `None`.
    pub fn session_timezone_action(&self) -> Result<SessionTimezoneAction, OracleError> {
        match self.session_timezone.as_deref() {
            None => Ok(SessionTimezoneAction::Set("+00:00".to_owned())),
            Some(raw) => validate_session_timezone(raw),
        }
    }
}

impl fmt::Debug for OracleClientConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("OracleClientConfig")
            .field("user", &self.user)
            .field("password", &redact_opt(self.password.as_ref()))
            .field("proxy_user", &self.proxy_user)
            .field("session_timezone", &self.session_timezone)
            .field("dsn", &self.dsn)
            .field("host", &self.host)
            .field("port", &self.port)
            .field("service_name", &self.service_name)
            .field("sid", &self.sid)
            .field("tns_admin", &self.tns_admin)
            .field("connect_descriptor", &self.connect_descriptor)
            .field("protocol", &self.protocol)
            .field("ssl_server_dn_match", &self.ssl_server_dn_match)
            .field("ssl_server_cert_dn", &self.ssl_server_cert_dn)
            .field("tls_profile", &self.tls_profile)
            .field("wallet_location", &self.wallet_location)
            .field(
                "wallet_password",
                &redact_opt(self.wallet_password.as_ref()),
            )
            .field("pem_cert_data", &redact_opt(self.pem_cert_data.as_ref()))
            .field(
                "cwallet_sso_data",
                &redact_opt(self.cwallet_sso_data.as_ref()),
            )
            .field("auth_mode", &self.auth_mode)
            .field("externalauth", &self.externalauth)
            .field("access_token", &redact_opt(self.access_token.as_ref()))
            .field(
                "token_auth_options",
                &redact_opt(self.token_auth_options.as_ref()),
            )
            .field("cclass", &self.cclass)
            .field("purity", &self.purity)
            .field("connection_tag", &self.connection_tag)
            .field("stmtcachesize", &self.stmtcachesize)
            .field("prefetchrows", &self.prefetchrows)
            .field("arraysize", &self.arraysize)
            .field("call_timeout_ms", &self.call_timeout_ms)
            .field("connect_timeout", &self.connect_timeout)
            .field(
                "enable_lowercase_column_names",
                &self.enable_lowercase_column_names,
            )
            .field("enable_reset_relay", &self.enable_reset_relay)
            .field("client_identifier", &self.client_identifier)
            .field("module", &self.module)
            .field("action", &self.action)
            .field("ecid", &self.ecid)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use super::{
        DrcpPurity, OracleAuthMode, OracleClientConfig, OracleProtocol, RawOracleOptions,
        SessionTimezoneAction, TlsProfile, validate_session_timezone,
    };
    use crate::errors::OracleError;

    #[test]
    fn default_options_validate_cleanly() {
        let cfg = OracleClientConfig::validate(RawOracleOptions::default()).expect("default valid");
        assert_eq!(cfg.host, "localhost");
        assert_eq!(cfg.port, 1521);
        assert_eq!(cfg.service_name, "FREEPDB1");
        assert_eq!(cfg.protocol, OracleProtocol::Tcp);
        assert_eq!(cfg.auth_mode, OracleAuthMode::Password);
        assert_eq!(cfg.purity, DrcpPurity::SelfPurity);
        assert_eq!(cfg.stmtcachesize, 64);
        assert_eq!(cfg.prefetchrows, 256);
        assert_eq!(cfg.arraysize, 256);
        assert!(cfg.enable_lowercase_column_names);
    }

    #[test]
    fn tls_profile_accepts_compatible_and_rejects_strict() {
        let default_cfg = OracleClientConfig::validate(RawOracleOptions::default()).unwrap();
        assert_eq!(default_cfg.tls_profile, TlsProfile::Compatible);

        for protocol in ["tcp", "tcps"] {
            let compatible = OracleClientConfig::validate(RawOracleOptions {
                protocol: protocol.to_owned(),
                tls_profile: "Compatible".to_owned(),
                ..RawOracleOptions::default()
            })
            .unwrap();
            assert_eq!(compatible.tls_profile, TlsProfile::Compatible);

            let Err(OracleError::Config(message)) =
                OracleClientConfig::validate(RawOracleOptions {
                    protocol: protocol.to_owned(),
                    tls_profile: "strict".to_owned(),
                    ..RawOracleOptions::default()
                })
            else {
                panic!("strict with protocol {protocol} must be a configuration error");
            };
            assert!(
                message.contains("not available for the Oracle driver"),
                "{message}"
            );
        }

        let Err(OracleError::Config(message)) = OracleClientConfig::validate(RawOracleOptions {
            tls_profile: "modern".to_owned(),
            ..RawOracleOptions::default()
        }) else {
            panic!("unknown tls_profile must be a configuration error");
        };
        assert!(message.contains("`compatible`"), "{message}");
        assert!(message.contains("`strict`"), "{message}");
    }

    #[test]
    fn invalid_options_rejected_with_config_error() {
        let bad_purity = RawOracleOptions {
            purity: "INVALID".to_owned(),
            ..Default::default()
        };
        assert!(matches!(
            OracleClientConfig::validate(bad_purity),
            Err(OracleError::Config(_))
        ));

        let bad_port_zero = RawOracleOptions {
            port: 0,
            ..Default::default()
        };
        assert!(matches!(
            OracleClientConfig::validate(bad_port_zero),
            Err(OracleError::Config(_))
        ));

        let bad_port_high = RawOracleOptions {
            port: 70_000,
            ..Default::default()
        };
        assert!(matches!(
            OracleClientConfig::validate(bad_port_high),
            Err(OracleError::Config(_))
        ));

        let bad_timeout = RawOracleOptions {
            connect_timeout: -1.0,
            ..Default::default()
        };
        assert!(matches!(
            OracleClientConfig::validate(bad_timeout),
            Err(OracleError::Config(_))
        ));

        let nan_timeout = RawOracleOptions {
            connect_timeout: f64::NAN,
            ..Default::default()
        };
        assert!(matches!(
            OracleClientConfig::validate(nan_timeout),
            Err(OracleError::Config(_))
        ));

        let nul_user = RawOracleOptions {
            user: Some("scott\0tiger".to_owned()),
            ..Default::default()
        };
        assert!(matches!(
            OracleClientConfig::validate(nul_user),
            Err(OracleError::Config(_))
        ));

        let bad_auth = RawOracleOptions {
            auth_mode: "kerberos".to_owned(),
            ..Default::default()
        };
        assert!(matches!(
            OracleClientConfig::validate(bad_auth),
            Err(OracleError::Config(_))
        ));

        let bad_prefetch = RawOracleOptions {
            prefetchrows: 0,
            ..Default::default()
        };
        assert!(matches!(
            OracleClientConfig::validate(bad_prefetch),
            Err(OracleError::Config(_))
        ));

        let bad_arraysize = RawOracleOptions {
            arraysize: 0,
            ..Default::default()
        };
        assert!(matches!(
            OracleClientConfig::validate(bad_arraysize),
            Err(OracleError::Config(_))
        ));

        let bad_stmtcache = RawOracleOptions {
            stmtcachesize: -1,
            ..Default::default()
        };
        assert!(matches!(
            OracleClientConfig::validate(bad_stmtcache),
            Err(OracleError::Config(_))
        ));

        for memory_host in ["memory", "MEMORY", ":memory:"] {
            let bad_host = RawOracleOptions {
                host: memory_host.to_owned(),
                ..Default::default()
            };
            assert!(matches!(
                OracleClientConfig::validate(bad_host),
                Err(OracleError::Config(_))
            ));
        }

        for memory_dsn in [
            ":memory:",
            "memory://",
            "oracle://:memory:",
            "oracle://memory/FREEPDB1",
            "oracle+thin://memory:1521/FREEPDB1",
        ] {
            let bad_dsn = RawOracleOptions {
                dsn: Some(memory_dsn.to_owned()),
                ..Default::default()
            };
            assert!(matches!(
                OracleClientConfig::validate(bad_dsn),
                Err(OracleError::Config(_))
            ));
        }
    }

    #[test]
    fn debug_output_redacts_all_secret_fields() {
        let mut token_opts = BTreeMap::new();
        token_opts.insert("client_secret".to_owned(), "super-secret-value".to_owned());
        let cfg = OracleClientConfig::validate(RawOracleOptions {
            user: Some("system".to_owned()),
            password: Some("s3cr3t".to_owned()),
            wallet_password: Some("w4ll3t-p4ss".to_owned()),
            pem_cert_data: Some(vec![1, 2, 3]),
            cwallet_sso_data: Some(vec![4, 5, 6]),
            access_token: Some("tok-123".to_owned()),
            token_auth_options: Some(token_opts),
            ..Default::default()
        })
        .expect("valid config");

        let rendered = format!("{cfg:?}");
        assert!(rendered.starts_with("OracleClientConfig {"));
        assert!(rendered.contains("<redacted>"));
        assert!(!rendered.contains("s3cr3t"));
        assert!(!rendered.contains("w4ll3t-p4ss"));
        assert!(!rendered.contains("tok-123"));
        assert!(!rendered.contains("super-secret-value"));
    }

    #[test]
    fn enable_reset_relay_defaults_to_true_and_prints_in_debug() {
        let cfg = OracleClientConfig::validate(RawOracleOptions::default()).expect("default valid");
        assert!(cfg.enable_reset_relay);

        let rendered = format!("{cfg:?}");
        assert!(rendered.contains("enable_reset_relay: true"));

        let mut disabled = cfg;
        disabled.enable_reset_relay = false;
        assert!(format!("{disabled:?}").contains("enable_reset_relay: false"));
    }

    #[test]
    fn externalauth_sets_external_mode_and_rejects_token_conflict() {
        let ext = OracleClientConfig::validate(RawOracleOptions {
            externalauth: true,
            ..Default::default()
        })
        .expect("externalauth valid");
        assert!(ext.externalauth);
        assert_eq!(ext.auth_mode, OracleAuthMode::External);

        let via_mode = OracleClientConfig::validate(RawOracleOptions {
            auth_mode: "external".to_owned(),
            ..Default::default()
        })
        .expect("auth_mode external valid");
        assert!(via_mode.externalauth);
        assert_eq!(via_mode.auth_mode, OracleAuthMode::External);

        let conflict = RawOracleOptions {
            auth_mode: "token".to_owned(),
            externalauth: true,
            ..Default::default()
        };
        assert!(matches!(
            OracleClientConfig::validate(conflict),
            Err(OracleError::Config(_))
        ));
    }

    #[test]
    fn proxy_user_validation_accepts_non_empty_and_rejects_empty_whitespace_and_nul() {
        let cfg = OracleClientConfig::validate(RawOracleOptions {
            proxy_user: Some("app_tenant".to_owned()),
            ..Default::default()
        })
        .expect("valid proxy_user");
        assert_eq!(cfg.proxy_user.as_deref(), Some("app_tenant"));
        assert!(format!("{cfg:?}").contains("app_tenant"));

        for bad in [
            "",
            "   ",
            "\t\n",
            "app\0user",
            " app_tenant",
            "app_tenant ",
            " app_tenant ",
            "app\x01user",
            "app\x1fuser",
            "app\x7fuser",
            "app\ruser",
            "app\nuser",
            "app\tuser",
        ] {
            let err = OracleClientConfig::validate(RawOracleOptions {
                proxy_user: Some(bad.to_owned()),
                ..Default::default()
            });
            assert!(
                matches!(err, Err(OracleError::Config(_))),
                "proxy_user={bad:?} must be rejected"
            );
        }
    }

    #[test]
    fn session_timezone_validation_accepts_inherit_offsets_and_iana_and_rejects_injection() {
        let default_cfg =
            OracleClientConfig::validate(RawOracleOptions::default()).expect("default valid");
        assert_eq!(default_cfg.session_timezone, None);
        assert_eq!(
            default_cfg.session_timezone_action().expect("default tz"),
            SessionTimezoneAction::Set("+00:00".to_owned())
        );

        for inherit in ["inherit", "INHERIT", "Inherit"] {
            assert_eq!(
                validate_session_timezone(inherit).expect("inherit valid"),
                SessionTimezoneAction::Inherit
            );
            let cfg = OracleClientConfig::validate(RawOracleOptions {
                session_timezone: Some(inherit.to_owned()),
                ..Default::default()
            })
            .expect("inherit cfg valid");
            assert_eq!(
                cfg.session_timezone_action().expect("inherit action"),
                SessionTimezoneAction::Inherit
            );
        }

        for valid in [
            "+00:00",
            "-00:00",
            "-05:30",
            "-12:00",
            "+14:00",
            "UTC",
            "America/New_York",
            "America/Argentina/Buenos_Aires",
            "Etc/GMT+5",
            "Etc/GMT-12",
        ] {
            assert_eq!(
                validate_session_timezone(valid).expect("valid tz"),
                SessionTimezoneAction::Set(valid.to_owned()),
                "expected {valid:?} to validate"
            );
            let cfg = OracleClientConfig::validate(RawOracleOptions {
                session_timezone: Some(valid.to_owned()),
                ..Default::default()
            })
            .expect("valid tz cfg");
            assert_eq!(
                cfg.session_timezone_action().expect("set action"),
                SessionTimezoneAction::Set(valid.to_owned())
            );
        }

        let overlong = format!("{}/{}", "A".repeat(32), "B".repeat(33));
        for invalid in [
            "",
            " ",
            "+00:00 ",
            " +00:00",
            "UTC'; DROP TABLE t--",
            "UTC;SELECT 1",
            "UTC'OR'1'='1",
            "+15:00",
            "-12:01",
            "+14:01",
            "+05:99",
            "-05:60",
            "+5:00",
            "123/456",
            "America//New_York",
            "/UTC",
            "UTC/",
            "A/B/C/D",
            "America/New_York\0",
            overlong.as_str(),
        ] {
            assert!(
                matches!(
                    validate_session_timezone(invalid),
                    Err(OracleError::Config(_))
                ),
                "expected {invalid:?} to fail validate_session_timezone"
            );
            assert!(
                matches!(
                    OracleClientConfig::validate(RawOracleOptions {
                        session_timezone: Some(invalid.to_owned()),
                        ..Default::default()
                    }),
                    Err(OracleError::Config(_))
                ),
                "expected {invalid:?} to fail OracleClientConfig::validate"
            );
        }
    }
}
