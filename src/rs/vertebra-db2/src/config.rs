//! IBM Db2 LUW client configuration, `db2://`/`db2s://` URL parser, IBM `security` option
//! mapping, TLS validation, and fail-closed GSSAPI token source rules.

use std::fmt;
use std::io::Cursor;
use std::sync::Arc;

use url::Url;
use vertebra_db::py_cursor::DEFAULT_PLAN_CACHE_CAPACITY;

use crate::errors::Db2Error;

/// Default plaintext IBM Db2 DRDA port (`50000`).
pub const DEFAULT_DB2_PORT: u16 = 50_000;

/// Default TLS IBM Db2 DRDA port (`50001`).
pub const DEFAULT_DB2_TLS_PORT: u16 = 50_001;

/// Default connection timeout (`10` seconds).
pub const DEFAULT_CONNECT_TIMEOUT_MS: u64 = 10_000;

/// Default query timeout (`30` seconds).
pub const DEFAULT_QUERY_TIMEOUT_MS: u64 = 30_000;

/// Default Arrow/row fetch batch size (`1024` rows).
pub const DEFAULT_FETCH_BATCH_SIZE: usize = 1_024;

/// Default progressive LOB read chunk size (`64 KiB`).
pub const DEFAULT_LOB_CHUNK_SIZE: usize = 65_536;

/// IBM Db2 transport/authentication security mode.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Db2SecurityMode {
    #[default]
    None,
    Ssl,
    Kerberos,
    KerberosSsl,
}

impl Db2SecurityMode {
    /// Canonical lowercase representation for Python properties and logs.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::None => "none",
            Self::Ssl => "ssl",
            Self::Kerberos => "kerberos",
            Self::KerberosSsl => "kerberos+ssl",
        }
    }
}

/// DRDA password authentication security mechanism (SECMEC) mode.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Db2SecmecMode {
    #[default]
    Auto,
    PlaintextPassword,
    EncryptedPassword,
    EncryptedUserAndPassword,
}

/// TLS verification profile for Db2 connections.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum Db2TlsProfile {
    #[default]
    Compatible,
    Strict,
}

impl Db2TlsProfile {
    /// Canonical lowercase representation for Python properties.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Compatible => "compatible",
            Self::Strict => "strict",
        }
    }
}

/// Synchronous callback producing fresh GSSAPI token bytes on each physical connection.
pub type Db2TokenProvider = Arc<dyn Fn() -> Result<Vec<u8>, Db2Error> + Send + Sync>;

/// Caller-supplied GSSAPI token source for SECMEC `11`.
#[derive(Clone)]
pub enum Db2TokenSource {
    Static(Arc<[u8]>),
    Provider(Db2TokenProvider),
}

impl fmt::Debug for Db2TokenSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Static(_) => f.write_str("[REDACTED]"),
            Self::Provider(_) => f.write_str("<provider>"),
        }
    }
}

/// Authentication method for a Db2 connection.
#[derive(Clone)]
pub enum Db2AuthMethod {
    Password {
        user: String,
        password: String,
        secmec: Db2SecmecMode,
    },
    Gssapi {
        token: Db2TokenSource,
        principal: Option<String>,
    },
}

impl fmt::Debug for Db2AuthMethod {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Password { user, secmec, .. } => f
                .debug_struct("Password")
                .field("user", user)
                .field("password", &"[REDACTED]")
                .field("secmec", secmec)
                .finish(),
            Self::Gssapi { token, principal } => f
                .debug_struct("Gssapi")
                .field("token", token)
                .field("principal", principal)
                .finish(),
        }
    }
}

/// Validated IBM Db2 LUW client configuration.
#[derive(Clone)]
pub struct Db2ClientConfig {
    pub dsn: String,
    pub host: String,
    pub port: u16,
    pub database: String,
    pub application_name: String,
    pub current_schema: Option<String>,
    pub security: Db2SecurityMode,
    pub tls_enabled: bool,
    pub tls_profile: Db2TlsProfile,
    pub trust_server_certificate: bool,
    pub ca_pem: Option<Vec<u8>>,
    pub server_name: Option<String>,
    pub auth: Db2AuthMethod,
    pub connect_timeout_ms: u64,
    pub query_timeout_ms: u64,
    pub pool_min_size: u32,
    pub pool_max_size: u32,
    pub statement_cache_capacity: usize,
    pub fetch_batch_size: usize,
    pub lob_chunk_size: usize,
    pub enable_lowercase_column_names: bool,
}

impl fmt::Debug for Db2ClientConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Db2ClientConfig")
            .field("dsn", &redact_dsn_for_debug(&self.dsn))
            .field("host", &self.host)
            .field("port", &self.port)
            .field("database", &self.database)
            .field("application_name", &self.application_name)
            .field("current_schema", &self.current_schema)
            .field("security", &self.security)
            .field("tls_enabled", &self.tls_enabled)
            .field("tls_profile", &self.tls_profile)
            .field("trust_server_certificate", &self.trust_server_certificate)
            .field("ca_pem", &self.ca_pem.as_ref().map(|b| b.len()))
            .field("server_name", &self.server_name)
            .field("auth", &self.auth)
            .field("connect_timeout_ms", &self.connect_timeout_ms)
            .field("query_timeout_ms", &self.query_timeout_ms)
            .field("pool_min_size", &self.pool_min_size)
            .field("pool_max_size", &self.pool_max_size)
            .field("statement_cache_capacity", &self.statement_cache_capacity)
            .field("fetch_batch_size", &self.fetch_batch_size)
            .field("lob_chunk_size", &self.lob_chunk_size)
            .field(
                "enable_lowercase_column_names",
                &self.enable_lowercase_column_names,
            )
            .finish()
    }
}

/// Redact any userinfo password in a DSN before formatting for logs or `Debug`.
pub fn redact_dsn_for_debug(dsn: &str) -> String {
    justybase_db2::redact_dsn(dsn)
}

/// Parse an IBM Db2 `security` option value.
pub fn parse_security_option(raw: Option<&str>) -> Result<Db2SecurityMode, Db2Error> {
    let Some(value) = raw else {
        return Ok(Db2SecurityMode::None);
    };
    match value.trim().to_ascii_lowercase().as_str() {
        "" | "none" | "tcp" | "tcpip" => Ok(Db2SecurityMode::None),
        "ssl" | "tls" => Ok(Db2SecurityMode::Ssl),
        "kerberos" | "gssapi" => Ok(Db2SecurityMode::Kerberos),
        "kerberos+ssl" | "ssl+kerberos" | "gssapi+ssl" | "ssl+gssapi" => {
            Ok(Db2SecurityMode::KerberosSsl)
        }
        other => Err(Db2Error::config(format!(
            "unsupported Db2 security mode `{other}`; expected none, ssl, kerberos, or kerberos+ssl"
        ))),
    }
}

/// Parse a DRDA password SECMEC mode string.
pub fn parse_secmec_mode(raw: Option<&str>) -> Result<Db2SecmecMode, Db2Error> {
    let Some(value) = raw else {
        return Ok(Db2SecmecMode::Auto);
    };
    match value.trim().to_ascii_lowercase().as_str() {
        "" | "auto" | "0" => Ok(Db2SecmecMode::Auto),
        "3" | "usridpwd" | "server" | "plaintext" | "secmec3" => {
            Ok(Db2SecmecMode::PlaintextPassword)
        }
        "7" | "usrencpwd" | "secmec7" => Ok(Db2SecmecMode::EncryptedPassword),
        "9" | "eusridpwd" | "server_encrypt" | "secmec9" => {
            Ok(Db2SecmecMode::EncryptedUserAndPassword)
        }
        other => Err(Db2Error::config(format!(
            "unsupported Db2 secmec mode `{other}`; expected auto, 3/usridpwd/server, 7/usrencpwd, or 9/eusridpwd/server_encrypt"
        ))),
    }
}

fn parse_bool_query(key: &str, raw: &str) -> Result<bool, Db2Error> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "1" | "true" | "yes" | "on" => Ok(true),
        "0" | "false" | "no" | "off" => Ok(false),
        other => Err(Db2Error::config(format!(
            "invalid boolean value `{other}` for Db2 option `{key}`"
        ))),
    }
}

fn parse_tls_profile(raw: &str) -> Result<Db2TlsProfile, Db2Error> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "" | "compatible" => Ok(Db2TlsProfile::Compatible),
        "strict" => Ok(Db2TlsProfile::Strict),
        other => Err(Db2Error::config(format!(
            "unsupported Db2 tls_profile `{other}`; expected compatible or strict"
        ))),
    }
}

fn percent_decode_component(raw: &str) -> Result<String, Db2Error> {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            if i + 2 >= bytes.len() {
                return Err(Db2Error::config("malformed percent-encoding in Db2 DSN"));
            }
            let hi = hex_nibble(bytes[i + 1])
                .ok_or_else(|| Db2Error::config("malformed percent-encoding in Db2 DSN"))?;
            let lo = hex_nibble(bytes[i + 2])
                .ok_or_else(|| Db2Error::config("malformed percent-encoding in Db2 DSN"))?;
            out.push((hi << 4) | lo);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    String::from_utf8(out)
        .map_err(|_| Db2Error::config("Db2 DSN percent-decoded component is not valid UTF-8"))
}

fn hex_nibble(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        b'A'..=b'F' => Some(byte - b'A' + 10),
        _ => None,
    }
}

/// Parse a `db2://` or `db2s://` DSN without running final validation (used when callers apply
/// keyword overrides such as `krb_token` before calling [`Db2ClientConfig::validate`]).
pub fn parse_db2_dsn_unvalidated(dsn: &str) -> Result<Db2ClientConfig, Db2Error> {
    if dsn.contains('\0') {
        return Err(Db2Error::config("Db2 DSN must not contain NUL bytes"));
    }
    let trimmed = dsn.trim();
    if trimmed.is_empty() {
        return Err(Db2Error::config("Db2 DSN must not be empty"));
    }
    if trimmed.eq_ignore_ascii_case(":memory:")
        || trimmed.eq_ignore_ascii_case("memory")
        || trimmed.to_ascii_lowercase().starts_with("memory://")
    {
        return Err(Db2Error::config(
            "in-memory Db2 DSNs (`:memory:`, `memory`, `memory://`) are not supported",
        ));
    }

    let Some((raw_scheme, _)) = trimmed.split_once("://") else {
        return Err(Db2Error::config(
            "Db2 DSN must include a `db2://` or `db2s://` scheme",
        ));
    };
    let lower_scheme = raw_scheme.to_ascii_lowercase();
    let scheme_forces_tls = match lower_scheme.as_str() {
        "db2" => false,
        "db2s" => true,
        other => {
            return Err(Db2Error::config(format!(
                "unsupported Db2 DSN scheme `{other}://`; expected `db2://` or `db2s://`"
            )));
        }
    };

    let parsed = Url::parse(trimmed)
        .map_err(|err| Db2Error::config(format!("invalid Db2 DSN URL: {err}")))?;

    let host = parsed
        .host_str()
        .map(|h| h.trim_matches(['[', ']']).to_string())
        .filter(|h| !h.is_empty())
        .ok_or_else(|| Db2Error::config("Db2 DSN is missing a host"))?;

    let explicit_port = parsed.port();
    let user = percent_decode_component(parsed.username())?;
    let password = match parsed.password() {
        Some(raw_pw) => percent_decode_component(raw_pw)?,
        None => String::new(),
    };

    let raw_db = parsed.path().trim_start_matches('/');
    if raw_db.is_empty() {
        return Err(Db2Error::config("Db2 DSN is missing a database name"));
    }
    if raw_db.contains('/') {
        return Err(Db2Error::config(
            "Db2 DSN path must contain only the database name",
        ));
    }
    let database = percent_decode_component(raw_db)?;

    let mut explicit_security: Option<Db2SecurityMode> = None;
    let mut explicit_tls: Option<bool> = None;
    let mut secmec = Db2SecmecMode::Auto;
    let mut tls_profile = Db2TlsProfile::Compatible;
    let mut trust_server_certificate = false;
    let mut server_name: Option<String> = None;
    let mut current_schema: Option<String> = None;
    let mut application_name = "vertebra".to_string();
    let mut connect_timeout_ms = DEFAULT_CONNECT_TIMEOUT_MS;
    let mut query_timeout_ms = DEFAULT_QUERY_TIMEOUT_MS;
    let mut enable_lowercase_column_names = true;

    for (key, value) in parsed.query_pairs() {
        let lower_key = key.to_ascii_lowercase();
        let val = value.as_ref();
        match lower_key.as_str() {
            "security" => {
                explicit_security = Some(parse_security_option(Some(val))?);
            }
            "ssl" | "tls" => {
                let flag = parse_bool_query(&lower_key, val)?;
                if let Some(prev) = explicit_tls
                    && prev != flag
                {
                    return Err(Db2Error::config(
                        "conflicting `ssl`/`tls` query parameters in Db2 DSN",
                    ));
                }
                explicit_tls = Some(flag);
            }
            "secmec" => {
                secmec = parse_secmec_mode(Some(val))?;
            }
            "tls_profile" => {
                tls_profile = parse_tls_profile(val)?;
            }
            "trust_server_certificate" => {
                trust_server_certificate = parse_bool_query(&lower_key, val)?;
            }
            "server_name" => {
                if !val.is_empty() {
                    server_name = Some(val.to_string());
                }
            }
            "current_schema" => {
                if !val.is_empty() {
                    current_schema = Some(val.to_string());
                }
            }
            "application_name" => {
                if !val.is_empty() {
                    application_name = val.to_string();
                }
            }
            "connect_timeout_ms" => {
                connect_timeout_ms = val
                    .parse::<u64>()
                    .map_err(|_| Db2Error::config(format!("invalid connect_timeout_ms `{val}`")))?;
            }
            "query_timeout_ms" => {
                query_timeout_ms = val
                    .parse::<u64>()
                    .map_err(|_| Db2Error::config(format!("invalid query_timeout_ms `{val}`")))?;
            }
            "enable_lowercase_column_names" => {
                enable_lowercase_column_names = parse_bool_query(&lower_key, val)?;
            }
            _ => {}
        }
    }

    if scheme_forces_tls {
        if explicit_tls == Some(false) {
            return Err(Db2Error::config(
                "db2s:// requires TLS and refuses plaintext downgrade (`tls=false`/`ssl=false`)",
            ));
        }
        if matches!(
            explicit_security,
            Some(Db2SecurityMode::None | Db2SecurityMode::Kerberos)
        ) {
            return Err(Db2Error::config(
                "db2s:// requires TLS and refuses non-SSL `security` downgrade",
            ));
        }
    }

    let security_requires_tls = matches!(
        explicit_security,
        Some(Db2SecurityMode::Ssl | Db2SecurityMode::KerberosSsl)
    );
    if security_requires_tls && explicit_tls == Some(false) {
        return Err(Db2Error::config(
            "security=SSL requires TLS and refuses `tls=false`/`ssl=false` downgrade",
        ));
    }

    let tls_enabled = scheme_forces_tls || security_requires_tls || explicit_tls.unwrap_or(false);
    let security = match (explicit_security, tls_enabled) {
        (Some(Db2SecurityMode::Kerberos), true) | (Some(Db2SecurityMode::KerberosSsl), _) => {
            Db2SecurityMode::KerberosSsl
        }
        (Some(Db2SecurityMode::Kerberos), false) => Db2SecurityMode::Kerberos,
        (Some(Db2SecurityMode::Ssl), _) | (None | Some(Db2SecurityMode::None), true) => {
            Db2SecurityMode::Ssl
        }
        (None | Some(Db2SecurityMode::None), false) => Db2SecurityMode::None,
    };

    let port = match explicit_port {
        Some(p) => {
            if tls_enabled && p == DEFAULT_DB2_PORT {
                return Err(Db2Error::config(
                    "TLS with explicit port 50000 is rejected because justybase-db2 rewrites port 50000 to 50001 when use_ssl is set; omit the port to default to 50001 or specify a non-50000 TLS port",
                ));
            }
            p
        }
        None => {
            if tls_enabled {
                DEFAULT_DB2_TLS_PORT
            } else {
                DEFAULT_DB2_PORT
            }
        }
    };

    Ok(Db2ClientConfig {
        dsn: trimmed.to_string(),
        host,
        port,
        database,
        application_name,
        current_schema,
        security,
        tls_enabled,
        tls_profile,
        trust_server_certificate,
        ca_pem: None,
        server_name,
        auth: Db2AuthMethod::Password {
            user,
            password,
            secmec,
        },
        connect_timeout_ms,
        query_timeout_ms,
        pool_min_size: 1,
        pool_max_size: 10,
        statement_cache_capacity: DEFAULT_PLAN_CACHE_CAPACITY,
        fetch_batch_size: DEFAULT_FETCH_BATCH_SIZE,
        lob_chunk_size: DEFAULT_LOB_CHUNK_SIZE,
        enable_lowercase_column_names,
    })
}

/// Parse and validate a `db2://` or `db2s://` DSN string into a [`Db2ClientConfig`].
pub fn parse_db2_dsn(dsn: &str) -> Result<Db2ClientConfig, Db2Error> {
    parse_db2_dsn_unvalidated(dsn)?.validate()
}

impl Db2ClientConfig {
    /// Enforce all Db2 transport, TLS, GSSAPI token, and pool sizing invariants.
    pub fn validate(mut self) -> Result<Self, Db2Error> {
        if self.dsn.contains('\0') {
            return Err(Db2Error::config("Db2 DSN must not contain NUL bytes"));
        }
        if self.host.trim().is_empty() || self.host.contains('\0') {
            return Err(Db2Error::config(
                "Db2 host must not be empty or contain NUL",
            ));
        }
        if self.port == 0 {
            return Err(Db2Error::config("Db2 port must be non-zero"));
        }
        if self.database.trim().is_empty() || self.database.contains('\0') {
            return Err(Db2Error::config(
                "Db2 database name must not be empty or contain NUL",
            ));
        }

        if matches!(
            self.security,
            Db2SecurityMode::Ssl | Db2SecurityMode::KerberosSsl
        ) && !self.tls_enabled
        {
            return Err(Db2Error::config(
                "TLS cannot be disabled when Db2 security mode requires SSL",
            ));
        }
        if self.tls_enabled && self.port == DEFAULT_DB2_PORT {
            return Err(Db2Error::config(
                "TLS with explicit port 50000 is rejected because justybase-db2 rewrites port 50000 to 50001 when use_ssl is set; use port 50001 or another non-50000 TLS port",
            ));
        }

        if self.tls_profile == Db2TlsProfile::Strict {
            return Err(Db2Error::config(
                "tls_profile='strict' is not supported by Db2; upstream connect_tls manages TLS configuration",
            ));
        }
        if self.trust_server_certificate {
            return Err(Db2Error::config(
                "trust_server_certificate=True is not supported by Db2; supply ca_pem for custom CAs",
            ));
        }
        if self.server_name.as_deref().is_some_and(|s| !s.is_empty()) {
            return Err(Db2Error::config(
                "server_name SNI override is not supported by Db2; upstream verifies against the connection host",
            ));
        }

        if let Some(ref pem) = self.ca_pem {
            if pem.is_empty() {
                return Err(Db2Error::config("ca_pem must not be empty"));
            }
            let mut cursor = Cursor::new(pem.as_slice());
            let mut count = 0usize;
            for cert in rustls_pemfile::certs(&mut cursor) {
                cert.map_err(|err| {
                    Db2Error::config(format!("ca_pem contains invalid PEM data: {err}"))
                })?;
                count += 1;
            }
            if count == 0 {
                return Err(Db2Error::config(
                    "ca_pem must contain at least one PEM certificate",
                ));
            }
        }

        let security_requires_kerberos = matches!(
            self.security,
            Db2SecurityMode::Kerberos | Db2SecurityMode::KerberosSsl
        );

        match &self.auth {
            Db2AuthMethod::Gssapi { token, .. } => {
                self.security = if self.tls_enabled {
                    Db2SecurityMode::KerberosSsl
                } else {
                    Db2SecurityMode::Kerberos
                };
                match token {
                    Db2TokenSource::Static(bytes) => {
                        if bytes.is_empty() {
                            return Err(Db2Error::auth("GSSAPI static token must not be empty"));
                        }
                        self.pool_max_size = 1;
                        self.pool_min_size = self.pool_min_size.min(1);
                    }
                    Db2TokenSource::Provider(_) => {}
                }
            }
            Db2AuthMethod::Password { .. } => {
                if security_requires_kerberos {
                    return Err(Db2Error::auth(
                        "Kerberos/GSSAPI security requires a caller-supplied krb_token or token_provider; password fallback is forbidden",
                    ));
                }
                if self.tls_enabled {
                    self.security = Db2SecurityMode::Ssl;
                }
            }
        }

        if self.pool_max_size == 0 {
            return Err(Db2Error::config("pool_max_size must be >= 1"));
        }
        if self.pool_min_size > self.pool_max_size {
            return Err(Db2Error::config(
                "pool_min_size must not exceed pool_max_size",
            ));
        }
        if self.fetch_batch_size == 0 {
            return Err(Db2Error::config("fetch_batch_size must be >= 1"));
        }
        if self.lob_chunk_size == 0 {
            return Err(Db2Error::config("lob_chunk_size must be >= 1"));
        }
        if self.connect_timeout_ms == 0 {
            return Err(Db2Error::config("connect_timeout_ms must be >= 1"));
        }
        if self.query_timeout_ms == 0 {
            return Err(Db2Error::config("query_timeout_ms must be >= 1"));
        }

        Ok(self)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::errors::Db2ErrorKind;

    const TEST_CA_PEM: &[u8] = b"-----BEGIN CERTIFICATE-----\n\
MIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8AMIIBCgKCAQEA0Z3VS5JJcds3xfn/ygWy\n\
F8PbnGy0AHB7MhgJ2b6z5v0J7z9m9eG6q1Y0e6W9vN0eK4w4e7Z7vN0eK4w4e7Z7\n\
-----END CERTIFICATE-----\n";

    #[test]
    fn test_parse_db2_and_db2s_urls() {
        let plain =
            parse_db2_dsn("db2://db2inst1:sec%40ret@db2.local:50000/SAMPLE?secmec=server_encrypt&current_schema=APP&application_name=myapp&connect_timeout_ms=5000&query_timeout_ms=15000")
                .expect("parse db2 url");
        assert_eq!(plain.host, "db2.local");
        assert_eq!(plain.port, 50_000);
        assert_eq!(plain.database, "SAMPLE");
        assert!(!plain.tls_enabled);
        assert_eq!(plain.security, Db2SecurityMode::None);
        assert_eq!(plain.current_schema.as_deref(), Some("APP"));
        assert_eq!(plain.application_name, "myapp");
        assert_eq!(plain.connect_timeout_ms, 5_000);
        assert_eq!(plain.query_timeout_ms, 15_000);
        match &plain.auth {
            Db2AuthMethod::Password {
                user,
                password,
                secmec,
            } => {
                assert_eq!(user, "db2inst1");
                assert_eq!(password, "sec@ret");
                assert_eq!(*secmec, Db2SecmecMode::EncryptedUserAndPassword);
            }
            Db2AuthMethod::Gssapi { .. } => panic!("expected password auth"),
        }

        let tls = parse_db2_dsn("db2s://db2inst1:pw@db2.local/PRODDB").expect("parse db2s url");
        assert!(tls.tls_enabled);
        assert_eq!(tls.port, 50_001);
        assert_eq!(tls.security, Db2SecurityMode::Ssl);
    }

    #[test]
    fn test_reject_memory_and_nul_bytes() {
        for bad in [
            "",
            "   ",
            ":memory:",
            "memory",
            "memory://",
            "memory://db2",
            "db2://u:p@h/DB\0",
            "postgres://u:p@h/DB",
        ] {
            let err = parse_db2_dsn(bad).expect_err(&format!("should reject {bad:?}"));
            assert_eq!(err.kind, Db2ErrorKind::Interface);
        }
        let scheme_err = parse_db2_dsn("mysql://u:p@h/DB").expect_err("unknown scheme");
        assert!(scheme_err.message.contains("mysql"));
    }

    #[test]
    fn test_security_option_mapping() {
        assert_eq!(
            parse_security_option(None).expect("none"),
            Db2SecurityMode::None
        );
        assert_eq!(
            parse_security_option(Some("TCP")).expect("tcp"),
            Db2SecurityMode::None
        );
        assert_eq!(
            parse_security_option(Some("tcpip")).expect("tcpip"),
            Db2SecurityMode::None
        );
        assert_eq!(
            parse_security_option(Some("SSL")).expect("ssl"),
            Db2SecurityMode::Ssl
        );
        assert_eq!(
            parse_security_option(Some("tls")).expect("tls"),
            Db2SecurityMode::Ssl
        );
        assert_eq!(
            parse_security_option(Some("Kerberos")).expect("kerberos"),
            Db2SecurityMode::Kerberos
        );
        assert_eq!(
            parse_security_option(Some("gssapi")).expect("gssapi"),
            Db2SecurityMode::Kerberos
        );
        assert_eq!(
            parse_security_option(Some("kerberos+ssl")).expect("kerberos+ssl"),
            Db2SecurityMode::KerberosSsl
        );
        assert_eq!(
            parse_security_option(Some("ssl+kerberos")).expect("ssl+kerberos"),
            Db2SecurityMode::KerberosSsl
        );
        assert_eq!(
            parse_security_option(Some("gssapi+ssl")).expect("gssapi+ssl"),
            Db2SecurityMode::KerberosSsl
        );
        assert!(parse_security_option(Some("bogus")).is_err());

        assert_eq!(
            parse_secmec_mode(Some("auto")).expect("auto"),
            Db2SecmecMode::Auto
        );
        assert_eq!(
            parse_secmec_mode(Some("3")).expect("3"),
            Db2SecmecMode::PlaintextPassword
        );
        assert_eq!(
            parse_secmec_mode(Some("SERVER")).expect("server"),
            Db2SecmecMode::PlaintextPassword
        );
        assert_eq!(
            parse_secmec_mode(Some("7")).expect("7"),
            Db2SecmecMode::EncryptedPassword
        );
        assert_eq!(
            parse_secmec_mode(Some("USRENCPWD")).expect("usrencpwd"),
            Db2SecmecMode::EncryptedPassword
        );
        assert_eq!(
            parse_secmec_mode(Some("9")).expect("9"),
            Db2SecmecMode::EncryptedUserAndPassword
        );
        assert_eq!(
            parse_secmec_mode(Some("SERVER_ENCRYPT")).expect("server_encrypt"),
            Db2SecmecMode::EncryptedUserAndPassword
        );
        assert!(parse_secmec_mode(Some("99")).is_err());
    }

    #[test]
    fn test_db2s_refuses_tls_downgrade() {
        assert!(parse_db2_dsn("db2s://u:p@h/DB?tls=false").is_err());
        assert!(parse_db2_dsn("db2s://u:p@h/DB?ssl=false").is_err());
        assert!(parse_db2_dsn("db2s://u:p@h/DB?security=TCP").is_err());
        assert!(parse_db2_dsn("db2://u:p@h/DB?security=SSL&tls=false").is_err());
    }

    #[test]
    fn test_tls_default_port_and_explicit_50000_rejected() {
        let tls = parse_db2_dsn("db2://u:p@h/DB?security=SSL").expect("default tls port");
        assert_eq!(tls.port, 50_001);
        assert!(tls.tls_enabled);

        let err = parse_db2_dsn("db2s://u:p@h:50000/DB").expect_err("explicit 50000 with TLS");
        assert_eq!(err.kind, Db2ErrorKind::Interface);
        assert!(err.message.contains("50000"));
        assert!(err.message.contains("50001"));

        let err2 = parse_db2_dsn("db2://u:p@h:50000/DB?tls=true")
            .expect_err("explicit 50000 with tls=true");
        assert_eq!(err2.kind, Db2ErrorKind::Interface);
    }

    #[test]
    fn test_strict_tls_trust_cert_and_sni_override_rejected() {
        assert!(parse_db2_dsn("db2s://u:p@h/DB?tls_profile=strict").is_err());
        assert!(parse_db2_dsn("db2s://u:p@h/DB?trust_server_certificate=true").is_err());
        assert!(parse_db2_dsn("db2s://u:p@h/DB?server_name=alt.example.com").is_err());
    }

    #[test]
    fn test_ca_pem_validation_rejects_garbage() {
        let mut cfg = parse_db2_dsn("db2s://u:p@h/DB").expect("base");
        cfg.ca_pem = Some(b"not a pem cert".to_vec());
        assert!(cfg.clone().validate().is_err());

        cfg.ca_pem = Some(Vec::new());
        assert!(cfg.clone().validate().is_err());

        cfg.ca_pem = Some(TEST_CA_PEM.to_vec());
        assert!(cfg.validate().is_ok());
    }

    #[test]
    fn test_kerberos_requires_token_and_holds_no_password() {
        let err =
            parse_db2_dsn("db2://u:secret@h/DB?security=kerberos").expect_err("missing token");
        assert_eq!(err.kind, Db2ErrorKind::Interface);
        assert_eq!(err.sqlstate.as_deref(), Some("28000"));

        let mut cfg = parse_db2_dsn_unvalidated("db2://h/DB?security=kerberos").expect("unval");
        cfg.auth = Db2AuthMethod::Gssapi {
            token: Db2TokenSource::Static(Arc::from(b"".as_slice())),
            principal: None,
        };
        let empty_err = cfg.validate().expect_err("empty static token");
        assert_eq!(empty_err.sqlstate.as_deref(), Some("28000"));
    }

    #[test]
    fn test_static_token_forces_single_connection_pool() {
        let mut cfg = parse_db2_dsn("db2://u:p@h/DB").expect("base");
        cfg.pool_min_size = 4;
        cfg.pool_max_size = 8;
        cfg.auth = Db2AuthMethod::Gssapi {
            token: Db2TokenSource::Static(Arc::from(b"static-gss-token".as_slice())),
            principal: Some("db2/h@EXAMPLE.COM".to_string()),
        };
        let validated = cfg.validate().expect("validate static token");
        assert_eq!(validated.pool_max_size, 1);
        assert_eq!(validated.pool_min_size, 1);
        assert_eq!(validated.security, Db2SecurityMode::Kerberos);
    }

    #[test]
    fn test_provider_token_keeps_pool_size() {
        let mut cfg = parse_db2_dsn("db2s://u:p@h/DB").expect("base");
        cfg.pool_min_size = 2;
        cfg.pool_max_size = 8;
        cfg.auth = Db2AuthMethod::Gssapi {
            token: Db2TokenSource::Provider(Arc::new(|| Ok(b"fresh-token".to_vec()))),
            principal: None,
        };
        let validated = cfg.validate().expect("validate provider token");
        assert_eq!(validated.pool_min_size, 2);
        assert_eq!(validated.pool_max_size, 8);
        assert_eq!(validated.security, Db2SecurityMode::KerberosSsl);
    }

    #[test]
    fn test_debug_redacts_password_and_token() {
        let pwd_cfg = parse_db2_dsn("db2://alice:s3cr3t_pw@h/DB").expect("pwd");
        let pwd_dbg = format!("{pwd_cfg:?}");
        assert!(!pwd_dbg.contains("s3cr3t_pw"));
        assert!(pwd_dbg.contains("[REDACTED]"));

        let mut tok_cfg = parse_db2_dsn("db2://alice:pw@h/DB").expect("base");
        tok_cfg.auth = Db2AuthMethod::Gssapi {
            token: Db2TokenSource::Static(Arc::from(b"top_secret_gss_bytes".as_slice())),
            principal: None,
        };
        let tok_dbg = format!("{tok_cfg:?}");
        assert!(!tok_dbg.contains("top_secret_gss_bytes"));
        assert!(tok_dbg.contains("[REDACTED]"));

        tok_cfg.auth = Db2AuthMethod::Gssapi {
            token: Db2TokenSource::Provider(Arc::new(|| Ok(b"tok".to_vec()))),
            principal: None,
        };
        let prov_dbg = format!("{tok_cfg:?}");
        assert!(prov_dbg.contains("<provider>"));
    }

    #[test]
    fn test_enable_lowercase_column_names_dsn_option() {
        let default_cfg = parse_db2_dsn("db2://u:p@h/DB").expect("default");
        assert!(default_cfg.enable_lowercase_column_names);

        let disabled =
            parse_db2_dsn("db2://u:p@h/DB?enable_lowercase_column_names=false").expect("disabled");
        assert!(!disabled.enable_lowercase_column_names);
    }
}
