//! Configuration types for `vertebra-mssql` TDS 7.4 connections, TLS encryption modes,
//! transaction isolation levels, and Cloud SQL for SQL Server (`:3307`) mTLS dialing.

use std::net::SocketAddr;
use std::sync::{Arc, RwLock};
use std::time::Duration;

use tiberius::{AuthMethod, Config as TiberiusConfig, EncryptionLevel, IsolationLevel};
use vertebra_core::util::percent_decode_lossy;
use vertebra_db::connection::{CloudPeerIdentity, TlsProfile};
use vertebra_db::{
    AuthType, CloudSqlDialer, CloudSqlInstanceUri, ConnectOptions, EndpointTarget, IpType, TlsMode,
};

use crate::browser::{SQL_BROWSER_UDP_PORT, validate_instance_name};
use crate::errors::{MssqlError, MssqlErrorKind};

/// Default SQL Server TCP port (`1433`).
pub const DEFAULT_MSSQL_PORT: u16 = 1433;

/// Default connection timeout (`10` seconds).
pub const DEFAULT_CONNECT_TIMEOUT_MS: u64 = 10_000;

/// Default query execution timeout (`30` seconds).
pub const DEFAULT_QUERY_TIMEOUT_MS: u64 = 30_000;

/// TDS `PRELOGIN` encryption negotiation mode.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum MssqlEncryptionMode {
    /// Encrypt only the `LOGIN7` credentials packet (`ENCRYPT_OFF`).
    LoginOnly,
    /// Encrypt the entire TDS session when supported by the server (`ENCRYPT_ON` / `Required`).
    #[default]
    Required,
    /// Strict TLS wrapping where TLS is established before any TDS packet (`Strict` / Cloud SQL `:3307` mTLS).
    Strict,
    /// Do not encrypt (`ENCRYPT_NOT_SUP`, only for local loopback/testing).
    Disabled,
}

impl MssqlEncryptionMode {
    /// Parse an encryption mode string (`"required"`, `"optional"`, `"strict"`, `"login_only"`, `"not_supported"`, `"disabled"`).
    pub fn parse(raw: &str) -> Result<Self, MssqlError> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "required" | "require" | "true" | "on" | "yes" | "mandatory" => Ok(Self::Required),
            "strict" | "verify-full" | "verify_full" | "verify-ca" | "verify_ca" => {
                Ok(Self::Strict)
            }
            "login_only" | "login-only" | "prefer" | "optional" => Ok(Self::LoginOnly),
            "disabled" | "disable" | "false" | "off" | "no" | "not_supported" => Ok(Self::Disabled),
            other => Err(MssqlError::config(format!(
                "unsupported MSSQL encryption mode `{other}`; expected required, optional, strict, login_only, or not_supported"
            ))),
        }
    }

    /// Return the corresponding [`tiberius::EncryptionLevel`] for standard TDS connections.
    ///
    /// Note: When [`Self::Strict`] or Cloud SQL `:3307` mTLS is used, TLS is established on the
    /// outer [`vertebra_db::TransportStream`] prior to TDS `PRELOGIN`, so the inner `tiberius`
    /// framer operates with [`EncryptionLevel::NotSupported`] to avoid double TLS handshakes.
    pub const fn to_tiberius_level(self, pre_encrypted_stream: bool) -> EncryptionLevel {
        if pre_encrypted_stream {
            return EncryptionLevel::NotSupported;
        }
        match self {
            Self::LoginOnly => EncryptionLevel::Off,
            Self::Required | Self::Strict => EncryptionLevel::Required,
            Self::Disabled => EncryptionLevel::NotSupported,
        }
    }

    /// Return `true` when `tiberius` negotiates and owns TLS above
    /// [`crate::transport::ResettableTdsStream`] for post-login TDS traffic.
    ///
    /// When `pre_encrypted_stream` is `true` (TDS 8.0 `Strict` or Cloud SQL `:3307` mTLS),
    /// [`vertebra_db::TransportStream`] owns TLS below the stream wrapper, so `tiberius` writes
    /// plaintext TDS frames into the wrapper and TDS header patching remains valid. When
    /// `pre_encrypted_stream` is `false` and `self` is [`Self::Required`] or [`Self::Strict`],
    /// `tiberius` layers TLS above the stream wrapper for the full session, so the wrapper sees
    /// ciphertext and must pass bytes through verbatim.
    pub const fn tiberius_owns_tls(self, pre_encrypted_stream: bool) -> bool {
        !pre_encrypted_stream && matches!(self, Self::Required | Self::Strict)
    }

    /// Canonical string representation of this encryption mode.
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::LoginOnly => "login_only",
            Self::Required => "required",
            Self::Strict => "strict",
            Self::Disabled => "disabled",
        }
    }
}

/// SQL Server transaction isolation level.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub enum MssqlIsolationLevel {
    ReadUncommitted,
    #[default]
    ReadCommitted,
    RepeatableRead,
    Serializable,
    Snapshot,
}

impl MssqlIsolationLevel {
    /// Parse a transaction isolation level string.
    pub fn parse(raw: &str) -> Result<Self, MssqlError> {
        let normalized = raw.trim().to_ascii_uppercase().replace(['_', '-'], " ");
        match normalized.as_str() {
            "READ UNCOMMITTED" => Ok(Self::ReadUncommitted),
            "READ COMMITTED" => Ok(Self::ReadCommitted),
            "REPEATABLE READ" => Ok(Self::RepeatableRead),
            "SERIALIZABLE" => Ok(Self::Serializable),
            "SNAPSHOT" => Ok(Self::Snapshot),
            other => Err(MssqlError::programming(format!(
                "unsupported SQL Server isolation level `{other}`"
            ))),
        }
    }

    /// Convert to [`tiberius::IsolationLevel`].
    pub const fn to_tiberius(self) -> IsolationLevel {
        match self {
            Self::ReadUncommitted => IsolationLevel::ReadUncommitted,
            Self::ReadCommitted => IsolationLevel::ReadCommitted,
            Self::RepeatableRead => IsolationLevel::RepeatableRead,
            Self::Serializable => IsolationLevel::Serializable,
            Self::Snapshot => IsolationLevel::Snapshot,
        }
    }
}

/// Optional Cloud SQL for SQL Server (`:3307`) mTLS dialer configuration.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MssqlCloudSqlConfig {
    pub instance_uri: CloudSqlInstanceUri,
    pub ip_type: IpType,
    pub auth_type: AuthType,
    pub proxy_addr: Option<SocketAddr>,
    pub server_ca_pem: Option<Vec<u8>>,
    pub client_cert_pem: Option<Vec<u8>>,
    pub client_key_pem: Option<Vec<u8>>,
}

impl MssqlCloudSqlConfig {
    /// Build a [`CloudSqlDialer`] for this configuration.
    pub fn dialer(&self) -> CloudSqlDialer {
        CloudSqlDialer {
            uri: self.instance_uri.clone(),
            ip_type: self.ip_type,
            auth_type: self.auth_type,
            server_port: CloudSqlInstanceUri::default_server_port(),
        }
    }
}

/// Validated configuration for a native `vertebra.db.adapters.mssql._native` client.
pub struct MssqlClientConfig {
    pub dsn: String,
    pub host: String,
    pub port: Option<u16>,
    pub instance_name: Option<String>,
    pub browser_port: u16,
    pub database: String,
    pub user: String,
    pub password: String,
    pub aad_token: Option<String>,
    pub application_name: String,
    pub encryption: MssqlEncryptionMode,
    pub trust_server_certificate: bool,
    pub tls_profile: TlsProfile,
    pub ca_pem: Option<Vec<u8>>,
    pub client_cert_pem: Option<Vec<u8>>,
    pub client_key_pem: Option<Vec<u8>>,
    pub server_name: Option<String>,
    pub connect_timeout: Duration,
    pub query_timeout: Duration,
    pub pool_size: u32,
    pub max_overflow: u32,
    pub statement_cache_capacity: u32,
    pub read_only_intent: bool,
    pub cloudsql: Option<MssqlCloudSqlConfig>,
    aad_token_override: Arc<RwLock<Option<Option<String>>>>,
}

impl Clone for MssqlClientConfig {
    fn clone(&self) -> Self {
        let override_snapshot = self
            .aad_token_override
            .read()
            .map(|guard| guard.clone())
            .unwrap_or(None);
        Self {
            dsn: self.dsn.clone(),
            host: self.host.clone(),
            port: self.port,
            instance_name: self.instance_name.clone(),
            browser_port: self.browser_port,
            database: self.database.clone(),
            user: self.user.clone(),
            password: self.password.clone(),
            aad_token: self.aad_token.clone(),
            application_name: self.application_name.clone(),
            encryption: self.encryption,
            trust_server_certificate: self.trust_server_certificate,
            tls_profile: self.tls_profile,
            ca_pem: self.ca_pem.clone(),
            client_cert_pem: self.client_cert_pem.clone(),
            client_key_pem: self.client_key_pem.clone(),
            server_name: self.server_name.clone(),
            connect_timeout: self.connect_timeout,
            query_timeout: self.query_timeout,
            pool_size: self.pool_size,
            max_overflow: self.max_overflow,
            statement_cache_capacity: self.statement_cache_capacity,
            read_only_intent: self.read_only_intent,
            cloudsql: self.cloudsql.clone(),
            aad_token_override: Arc::new(RwLock::new(override_snapshot)),
        }
    }
}

impl std::fmt::Debug for MssqlClientConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let has_aad_token = self.effective_aad_token().is_some();
        f.debug_struct("MssqlClientConfig")
            .field("host", &self.host)
            .field("port", &self.port)
            .field("instance_name", &self.instance_name)
            .field("browser_port", &self.browser_port)
            .field("database", &self.database)
            .field("user", &self.user)
            .field("password", &"[REDACTED]")
            .field("aad_token", &has_aad_token.then_some("[REDACTED]"))
            .field("application_name", &self.application_name)
            .field("encryption", &self.encryption)
            .field("trust_server_certificate", &self.trust_server_certificate)
            .field("tls_profile", &self.tls_profile)
            .field("server_name", &self.server_name)
            .field("connect_timeout", &self.connect_timeout)
            .field("query_timeout", &self.query_timeout)
            .field("pool_size", &self.pool_size)
            .field("max_overflow", &self.max_overflow)
            .field("statement_cache_capacity", &self.statement_cache_capacity)
            .field("read_only_intent", &self.read_only_intent)
            .field("cloudsql", &self.cloudsql.as_ref().map(|c| &c.instance_uri))
            .finish()
    }
}

impl std::fmt::Display for MssqlClientConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match (self.port, &self.instance_name) {
            (Some(port), Some(inst)) => write!(
                f,
                "mssql://{}:[REDACTED]@{}:{}/{}?instance_name={}",
                self.user, self.host, port, self.database, inst
            ),
            (Some(port), None) => write!(
                f,
                "mssql://{}:[REDACTED]@{}:{}/{}",
                self.user, self.host, port, self.database
            ),
            (None, Some(inst)) => write!(
                f,
                "mssql://{}:[REDACTED]@{}\\{}/{}",
                self.user, self.host, inst, self.database
            ),
            (None, None) => write!(
                f,
                "mssql://{}:[REDACTED]@{}/{}",
                self.user, self.host, self.database
            ),
        }
    }
}

impl Default for MssqlClientConfig {
    fn default() -> Self {
        Self {
            dsn: "mssql://localhost:1433/master".to_string(),
            host: "127.0.0.1".to_string(),
            port: Some(DEFAULT_MSSQL_PORT),
            instance_name: None,
            browser_port: SQL_BROWSER_UDP_PORT,
            database: "master".to_string(),
            user: "sa".to_string(),
            password: String::new(),
            aad_token: None,
            application_name: "vertebra-mssql".to_string(),
            encryption: MssqlEncryptionMode::Required,
            trust_server_certificate: false,
            tls_profile: TlsProfile::Compatible,
            ca_pem: None,
            client_cert_pem: None,
            client_key_pem: None,
            server_name: None,
            connect_timeout: Duration::from_millis(DEFAULT_CONNECT_TIMEOUT_MS),
            query_timeout: Duration::from_millis(DEFAULT_QUERY_TIMEOUT_MS),
            pool_size: 5,
            max_overflow: 10,
            statement_cache_capacity: 128,
            read_only_intent: false,
            cloudsql: None,
            aad_token_override: Arc::new(RwLock::new(None)),
        }
    }
}

impl MssqlClientConfig {
    /// Validate an optional Azure Entra ID bearer token, rejecting NUL bytes and blank strings.
    pub fn validate_aad_token(token: Option<&str>) -> Result<Option<String>, MssqlError> {
        match token {
            None => Ok(None),
            Some(raw) => {
                if raw.contains('\0') {
                    return Err(MssqlError::config(
                        "MSSQL `aad_token` must not contain NUL bytes",
                    ));
                }
                let trimmed = raw.trim();
                if trimmed.is_empty() {
                    return Err(MssqlError::config(
                        "MSSQL `aad_token` must not be empty or whitespace",
                    ));
                }
                Ok(Some(trimmed.to_string()))
            }
        }
    }

    /// Update the stored Azure Entra ID bearer token for future reconnects without rebuilding the client.
    pub fn set_aad_token(&self, aad_token: Option<String>) -> Result<(), MssqlError> {
        let validated = Self::validate_aad_token(aad_token.as_deref())?;
        if let Ok(mut guard) = self.aad_token_override.write() {
            *guard = Some(validated);
        }
        Ok(())
    }

    /// Return the active Azure Entra ID bearer token (runtime override if set, otherwise `self.aad_token`).
    pub fn effective_aad_token(&self) -> Option<String> {
        if let Ok(guard) = self.aad_token_override.read()
            && let Some(ref overridden) = *guard
        {
            return overridden.clone();
        }
        self.aad_token.clone()
    }

    /// Validate port bounds (`1..=65535`), NUL-byte invariants, `aad_token`, PEM inputs, and
    /// the TLS profile against the encryption mode.
    pub fn validate(&self) -> Result<(), MssqlError> {
        self.validate_fields()?;
        self.validate_tls_profile()
    }

    /// Check that [`TlsProfile::Strict`] is only used where TLS is established before the TDS
    /// handshake.
    ///
    /// Encryption mode `strict` and Cloud SQL connector endpoints open TLS through
    /// [`vertebra_db::TransportStream`], which applies the profile. The `required` mode
    /// negotiates TLS inside the TDS login exchange, where the profile cannot be applied, and
    /// `login_only` and `disabled` send plaintext.
    pub fn validate_tls_profile(&self) -> Result<(), MssqlError> {
        if self.tls_profile != TlsProfile::Strict {
            return Ok(());
        }
        if self.trust_server_certificate {
            return Err(MssqlError::config(
                "MSSQL tls_profile `strict` cannot be combined with \
                 trust_server_certificate=true because it skips server certificate verification"
                    .to_string(),
            ));
        }
        let cloud_connector = self
            .cloudsql
            .as_ref()
            .is_some_and(|csql| csql.proxy_addr.is_some());
        if self.encryption == MssqlEncryptionMode::Strict || cloud_connector {
            return Ok(());
        }
        let reason = match self.encryption {
            MssqlEncryptionMode::Required => {
                "negotiates TLS inside the TDS login exchange, where the profile cannot be applied"
            }
            MssqlEncryptionMode::LoginOnly | MssqlEncryptionMode::Disabled => {
                "permits a plaintext connection"
            }
            MssqlEncryptionMode::Strict => unreachable!("strict encryption returns earlier"),
        };
        Err(MssqlError::config(format!(
            "MSSQL tls_profile `strict` cannot be combined with encryption mode `{}` because it \
             {reason}; use encryption mode `strict` or a Cloud SQL connector endpoint",
            self.encryption.as_str()
        )))
    }

    fn validate_fields(&self) -> Result<(), MssqlError> {
        if self.port == Some(0) {
            return Err(MssqlError::config(
                "MSSQL TCP port must be between 1 and 65535",
            ));
        }
        if let Some(ref inst) = self.instance_name {
            validate_instance_name(inst)?;
        }
        if self.port.is_none() && self.instance_name.is_none() && self.cloudsql.is_none() {
            return Err(MssqlError::config(
                "MSSQL port is required unless instance_name or cloudsql is configured",
            ));
        }
        for (field, value) in [
            ("dsn", self.dsn.as_str()),
            ("host", self.host.as_str()),
            ("database", self.database.as_str()),
            ("user", self.user.as_str()),
            ("application_name", self.application_name.as_str()),
            ("server_name", self.server_name.as_deref().unwrap_or("")),
        ] {
            if value.contains('\0') {
                return Err(MssqlError::config(format!(
                    "MSSQL `{field}` must not contain NUL bytes"
                )));
            }
        }
        if self.host.trim().is_empty() {
            return Err(MssqlError::config("MSSQL host must not be empty"));
        }
        Self::validate_aad_token(self.effective_aad_token().as_deref())?;
        if let Some(ref ca) = self.ca_pem {
            validate_pem_bytes("ca_pem", ca)?;
        }
        if let Some(ref cert) = self.client_cert_pem {
            validate_pem_bytes("client_cert_pem", cert)?;
        }
        if let Some(ref key) = self.client_key_pem {
            validate_pem_bytes("client_key_pem", key)?;
        }
        if self.client_cert_pem.is_some() != self.client_key_pem.is_some() {
            return Err(MssqlError::config(
                "MSSQL mTLS requires both client_cert_pem and client_key_pem",
            ));
        }
        Ok(())
    }

    /// Build a [`tiberius::Config`] for the given target host/port and stream encryption state.
    pub fn to_tiberius_config(
        &self,
        host: &str,
        port: u16,
        pre_encrypted_stream: bool,
    ) -> TiberiusConfig {
        let mut cfg = TiberiusConfig::new();
        cfg.host(host);
        cfg.port(port);
        if let Some(ref inst) = self.instance_name {
            cfg.instance_name(inst);
        }
        cfg.database(&self.database);
        cfg.application_name(&self.application_name);
        if let Some(ref token) = self.effective_aad_token() {
            cfg.authentication(AuthMethod::aad_token(token));
        } else {
            cfg.authentication(AuthMethod::sql_server(&self.user, &self.password));
        }
        cfg.encryption(self.encryption.to_tiberius_level(pre_encrypted_stream));
        if self.trust_server_certificate {
            cfg.trust_cert();
        }
        if self.read_only_intent {
            cfg.readonly(true);
        }
        cfg
    }

    /// Build [`vertebra_db::ConnectOptions`] for establishing the underlying [`vertebra_db::TransportStream`].
    pub fn to_connect_options(&self, host: &str, port: u16) -> Result<ConnectOptions, MssqlError> {
        if let Some(ref csql) = self.cloudsql
            && let Some(addr) = csql.proxy_addr
        {
            let server_ca = csql
                .server_ca_pem
                .clone()
                .or_else(|| self.ca_pem.clone())
                .ok_or_else(|| {
                    MssqlError::new(
                        MssqlErrorKind::ConnectionFailure,
                        "Cloud SQL for SQL Server mTLS requires server_ca_pem",
                        Some("08001"),
                        None,
                        false,
                    )
                })?;
            let (client_cert, client_key) = match (&csql.client_cert_pem, &csql.client_key_pem) {
                (Some(c), Some(k)) => (c.clone(), k.clone()),
                _ => {
                    let (cert_str, key_str) = csql
                        .dialer()
                        .generate_ephemeral_keypair()
                        .map_err(MssqlError::config)?;
                    (cert_str.into_bytes(), key_str.into_bytes())
                }
            };
            return Ok(ConnectOptions {
                target: EndpointTarget::CloudSql {
                    instance: csql.instance_uri.clone(),
                    addr,
                    server_ca_pem: server_ca,
                    client_cert_pem: client_cert,
                    client_key_pem: client_key,
                    peer_identity: CloudPeerIdentity::CloudSql {
                        server_name: self.server_name.clone(),
                        expected_cn: format!(
                            "{}:{}",
                            csql.instance_uri.project, csql.instance_uri.instance
                        ),
                    },
                },
                tls_mode: TlsMode::VerifyCa,
                tls_profile: self.tls_profile,
                ca_pem: self.ca_pem.clone(),
                client_cert_pem: self.client_cert_pem.clone(),
                client_key_pem: self.client_key_pem.clone(),
                server_name: self.server_name.clone(),
                connect_timeout: self.connect_timeout,
                tcp_nodelay: true,
                application_name: Some(self.application_name.clone()),
            });
        }

        let tls_mode = match self.encryption {
            MssqlEncryptionMode::Strict => {
                if self.trust_server_certificate {
                    if self.tls_profile == TlsProfile::Strict {
                        return Err(MssqlError::config(
                            "MSSQL tls_profile `strict` cannot be combined with \
                             trust_server_certificate=true because it skips server certificate \
                             verification"
                                .to_string(),
                        ));
                    }
                    TlsMode::Require
                } else if self.ca_pem.is_some() {
                    TlsMode::VerifyCa
                } else {
                    TlsMode::VerifyFull
                }
            }
            MssqlEncryptionMode::Required
            | MssqlEncryptionMode::LoginOnly
            | MssqlEncryptionMode::Disabled => TlsMode::Disable,
        };

        let mut opts = ConnectOptions::tcp(host.to_string(), port)
            .with_tls_mode(tls_mode)
            .with_tls_profile(self.tls_profile)
            .with_connect_timeout(self.connect_timeout);
        if let Some(ref ca) = self.ca_pem {
            opts = opts.with_ca_pem(ca.clone());
        }
        if let (Some(cert), Some(key)) = (&self.client_cert_pem, &self.client_key_pem) {
            opts = opts.with_client_identity(cert.clone(), key.clone());
        }
        if let Some(ref sni) = self.server_name {
            opts = opts.with_server_name(sni.clone());
        }
        Ok(opts)
    }

    /// Parse a SQL Server DSN (`mssql://user:pass@host:port/database?...`) into a [`MssqlClientConfig`].
    pub fn from_dsn(dsn: &str) -> Result<Self, MssqlError> {
        let cfg = Self::parse_dsn(dsn)?;
        cfg.validate_tls_profile()?;
        Ok(cfg)
    }

    /// Parse a SQL Server DSN and validate its fields, leaving the TLS profile check to the
    /// caller so keyword overrides of the encryption mode are applied first.
    pub(crate) fn parse_dsn(dsn: &str) -> Result<Self, MssqlError> {
        let (cfg, _) = Self::parse_dsn_with_explicit_port(dsn)?;
        Ok(cfg)
    }

    /// Parse a SQL Server DSN and return `(config, explicit_port_in_dsn)`.
    pub(crate) fn parse_dsn_with_explicit_port(dsn: &str) -> Result<(Self, bool), MssqlError> {
        let trimmed = dsn.trim();
        if trimmed.is_empty() {
            return Err(MssqlError::config("MSSQL DSN must not be empty"));
        }
        if trimmed.starts_with("memory://") || trimmed == ":memory:" {
            return Err(MssqlError::config(
                "MSSQL driver requires a network TCP/TLS or Cloud SQL endpoint; `memory://` stand-in URIs are not supported",
            ));
        }

        let mut cfg = Self {
            dsn: trimmed.to_string(),
            ..Self::default()
        };
        let mut explicit_port = false;

        let rest = if let Some(stripped) = trimmed.strip_prefix("mssql+vertebra://") {
            stripped
        } else if let Some(stripped) = trimmed.strip_prefix("mssql://") {
            stripped
        } else if let Some(stripped) = trimmed.strip_prefix("sqlserver://") {
            stripped
        } else {
            return Err(MssqlError::config(format!(
                "invalid MSSQL DSN scheme in `{trimmed}`; expected mssql:// or sqlserver://"
            )));
        };

        let (authority_and_path, query_opt) = match rest.split_once('?') {
            Some((ap, q)) => (ap, Some(q)),
            None => (rest, None),
        };

        let (authority, path_db) = match authority_and_path.split_once('/') {
            Some((a, p)) => (a, p),
            None => (authority_and_path, ""),
        };

        if !path_db.trim().is_empty() {
            cfg.database = path_db.trim().to_string();
        }

        let host_port = if let Some((userinfo, hp)) = authority.rsplit_once('@') {
            if let Some((u, p)) = userinfo.split_once(':') {
                if !u.is_empty() {
                    cfg.user = percent_decode_lossy(u).into_owned();
                }
                cfg.password = percent_decode_lossy(p).into_owned();
            } else if !userinfo.is_empty() {
                cfg.user = percent_decode_lossy(userinfo).into_owned();
            }
            hp
        } else {
            authority
        };

        if !host_port.is_empty() {
            let (raw_host_inst, port_str_opt) = if let Some(rest_after_open) =
                host_port.strip_prefix('[')
            {
                let Some((inside_brackets, after_close)) = rest_after_open.split_once(']') else {
                    return Err(MssqlError::config(format!(
                        "invalid MSSQL IPv6 host `{host_port}` in DSN: missing closing `]`"
                    )));
                };
                if let Some((before_colon, port_s)) = after_close.rsplit_once(':') {
                    (format!("{inside_brackets}{before_colon}"), Some(port_s))
                } else {
                    (format!("{inside_brackets}{after_close}"), None)
                }
            } else if let Some((h, p_str)) = host_port.rsplit_once(':') {
                (h.to_string(), Some(p_str))
            } else {
                (host_port.to_string(), None)
            };

            if !raw_host_inst.is_empty() {
                let (parsed_host, parsed_instance) = split_host_instance(&raw_host_inst)?;
                if !parsed_host.is_empty() {
                    cfg.host = parsed_host;
                }
                if let Some(inst) = parsed_instance {
                    cfg.instance_name = Some(inst);
                }
            }
            if let Some(p_str) = port_str_opt
                && !p_str.is_empty()
            {
                let parsed_port = p_str.parse::<u16>().map_err(|_| {
                    MssqlError::config(format!("invalid MSSQL TCP port `{p_str}` in DSN"))
                })?;
                cfg.port = Some(parsed_port);
                explicit_port = true;
            }
        }

        if let Some(query) = query_opt {
            for pair in query.split('&') {
                if pair.is_empty() {
                    continue;
                }
                let (k, v) = pair.split_once('=').unwrap_or((pair, ""));
                let key = k.trim().to_ascii_lowercase();
                let val = percent_decode_lossy(v.trim()).into_owned();
                match key.as_str() {
                    "encrypt" | "encryption" => {
                        cfg.encryption = MssqlEncryptionMode::parse(&val)?;
                    }
                    "tls_profile" => {
                        cfg.tls_profile = TlsProfile::parse(&val)
                            .map_err(|e| MssqlError::config(e.to_string()))?;
                    }
                    "trustservercertificate" | "trust_server_certificate" | "trust_cert" => {
                        cfg.trust_server_certificate = matches!(
                            val.to_ascii_lowercase().as_str(),
                            "true" | "1" | "yes" | "on"
                        );
                    }
                    "applicationname" | "application_name" | "app_name" => {
                        if !val.is_empty() {
                            cfg.application_name = val;
                        }
                    }
                    "applicationintent" | "application_intent" => {
                        cfg.read_only_intent = val.eq_ignore_ascii_case("readonly");
                    }
                    "instance_name" | "instance" => {
                        let validated = validate_instance_name(&val)?;
                        if let Some(ref existing) = cfg.instance_name {
                            if !existing.eq_ignore_ascii_case(&validated) {
                                return Err(MssqlError::config(format!(
                                    "conflicting MSSQL instance names `{existing}` and `{validated}` in DSN"
                                )));
                            }
                        } else {
                            cfg.instance_name = Some(validated);
                        }
                    }
                    "connect_timeout" | "login_timeout" => {
                        if let Ok(secs) = val.parse::<u64>() {
                            cfg.connect_timeout = Duration::from_secs(secs.max(1));
                        }
                    }
                    "query_timeout" | "command_timeout" => {
                        if let Ok(secs) = val.parse::<u64>() {
                            cfg.query_timeout = Duration::from_secs(secs.max(1));
                        }
                    }
                    "cloudsql_instance" | "instance_connection_name" => {
                        let uri = CloudSqlInstanceUri::parse(&val).map_err(MssqlError::config)?;
                        cfg.cloudsql = Some(MssqlCloudSqlConfig {
                            instance_uri: uri,
                            ip_type: IpType::Public,
                            auth_type: AuthType::Password,
                            proxy_addr: None,
                            server_ca_pem: None,
                            client_cert_pem: None,
                            client_key_pem: None,
                        });
                    }
                    _ => {}
                }
            }
        }

        if !explicit_port && cfg.instance_name.is_some() {
            cfg.port = None;
        }

        cfg.validate_fields()?;
        Ok((cfg, explicit_port))
    }
}

/// Split an optional `host\instance` (or `%5C`-escaped) endpoint into `(host, instance_name)`.
pub fn split_host_instance(raw_host: &str) -> Result<(String, Option<String>), MssqlError> {
    let normalized = raw_host.replace("%5C", "\\").replace("%5c", "\\");
    let Some((host_part, inst_part)) = normalized.split_once('\\') else {
        return Ok((normalized, None));
    };
    if inst_part.contains('\\') {
        return Err(MssqlError::config(format!(
            "invalid MSSQL host\\instance `{raw_host}`: multiple backslashes are not allowed"
        )));
    }
    if host_part.trim().is_empty() {
        return Err(MssqlError::config(format!(
            "invalid MSSQL host\\instance `{raw_host}`: host must not be empty"
        )));
    }
    if inst_part.trim().is_empty() {
        return Err(MssqlError::config(format!(
            "invalid MSSQL host\\instance `{raw_host}`: instance name must not be empty"
        )));
    }
    let validated_inst = validate_instance_name(inst_part)?;
    Ok((host_part.to_string(), Some(validated_inst)))
}

fn validate_pem_bytes(field: &str, bytes: &[u8]) -> Result<(), MssqlError> {
    let text = std::str::from_utf8(bytes).map_err(|_| {
        MssqlError::config(format!(
            "invalid MSSQL `{field}`: expected UTF-8 PEM-encoded block"
        ))
    })?;
    if !text.contains("-----BEGIN ") || !text.contains("-----END ") {
        return Err(MssqlError::config(format!(
            "invalid MSSQL `{field}`: expected PEM header/footer (`-----BEGIN ...`)"
        )));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn dsn_parsing_and_encryption_modes() {
        let cfg = MssqlClientConfig::from_dsn(
            "mssql://sa:Str0ng%21Pass@sql.example.internal:14330/sales?encrypt=strict&trust_server_certificate=true&application_name=vtb-test&application_intent=ReadOnly",
        )
        .expect("parse dsn");
        assert_eq!(cfg.user, "sa");
        assert_eq!(cfg.password, "Str0ng!Pass");
        assert_eq!(cfg.host, "sql.example.internal");
        assert_eq!(cfg.port, Some(14330));
        assert_eq!(cfg.instance_name, None);
        assert_eq!(cfg.database, "sales");
        assert_eq!(cfg.encryption, MssqlEncryptionMode::Strict);
        assert!(cfg.trust_server_certificate);
        assert_eq!(cfg.application_name, "vtb-test");
        assert!(cfg.read_only_intent);

        assert!(MssqlClientConfig::from_dsn("memory://mssql").is_err());
        assert!(MssqlClientConfig::from_dsn(":memory:").is_err());
        assert!(MssqlClientConfig::from_dsn("mssql://sa:pw@127.0.0.1:0/master").is_err());
        assert!(MssqlClientConfig::from_dsn("mssql://sa:pw@127.0.0.1:1433/mas\0ter").is_err());
        assert_eq!(
            MssqlEncryptionMode::parse("optional").unwrap(),
            MssqlEncryptionMode::LoginOnly
        );

        let dbg_str = format!("{cfg:?}");
        let disp_str = format!("{cfg}");
        assert!(dbg_str.contains("[REDACTED]"));
        assert!(!dbg_str.contains("Str0ng!Pass"));
        assert!(disp_str.contains("[REDACTED]"));
        assert!(!disp_str.contains("Str0ng!Pass"));
    }

    #[test]
    fn tls_profile_requires_tls_before_the_tds_handshake() {
        let default_cfg = MssqlClientConfig::from_dsn("mssql://sa:pw@sql.internal/master").unwrap();
        assert_eq!(default_cfg.tls_profile, TlsProfile::Compatible);

        let strict = MssqlClientConfig::from_dsn(
            "mssql://sa:pw@sql.internal/master?encrypt=strict&tls_profile=Strict",
        )
        .unwrap();
        assert_eq!(strict.tls_profile, TlsProfile::Strict);
        let opts = strict.to_connect_options("sql.internal", 1433).unwrap();
        assert_eq!(opts.tls_profile, TlsProfile::Strict);
        assert_eq!(opts.tls_mode, TlsMode::VerifyFull);
        opts.validate_tls_profile().unwrap();

        let trusted_err = MssqlClientConfig::from_dsn(
            "mssql://sa:pw@sql.internal/master?encrypt=strict&trust_server_certificate=true&tls_profile=strict",
        )
        .unwrap_err()
        .to_string();
        assert!(
            trusted_err.contains("trust_server_certificate"),
            "{trusted_err}"
        );

        let compatible_trusted = MssqlClientConfig::from_dsn(
            "mssql://sa:pw@sql.internal/master?encrypt=strict&trust_server_certificate=true",
        )
        .unwrap();
        let opts = compatible_trusted
            .to_connect_options("sql.internal", 1433)
            .unwrap();
        assert_eq!(opts.tls_mode, TlsMode::Require);
        opts.validate_tls_profile().unwrap();

        for encrypt in ["required", "login_only", "disabled"] {
            let dsn =
                format!("mssql://sa:pw@sql.internal/master?encrypt={encrypt}&tls_profile=strict");
            let message = MssqlClientConfig::from_dsn(&dsn).unwrap_err().to_string();
            assert!(message.contains("tls_profile `strict`"), "{message}");
            assert!(message.contains(&format!("`{encrypt}`")), "{message}");
            assert!(message.contains("encryption mode `strict`"), "{message}");

            let compatible = format!("mssql://sa:pw@sql.internal/master?encrypt={encrypt}");
            MssqlClientConfig::from_dsn(&compatible).unwrap();
        }

        let mut cloud = MssqlClientConfig {
            tls_profile: TlsProfile::Strict,
            cloudsql: Some(MssqlCloudSqlConfig {
                instance_uri: CloudSqlInstanceUri::parse("proj-a:us-central1:inst-1").unwrap(),
                ip_type: IpType::Public,
                auth_type: AuthType::Password,
                proxy_addr: Some("127.0.0.1:3307".parse().unwrap()),
                server_ca_pem: None,
                client_cert_pem: None,
                client_key_pem: None,
            }),
            ..MssqlClientConfig::default()
        };
        cloud.validate().unwrap();
        cloud.cloudsql.as_mut().unwrap().proxy_addr = None;
        assert!(cloud.validate().is_err());

        let message = MssqlClientConfig::from_dsn(
            "mssql://sa:pw@sql.internal/master?encrypt=strict&tls_profile=modern",
        )
        .unwrap_err()
        .to_string();
        assert!(message.contains("`compatible`"), "{message}");
        assert!(message.contains("`strict`"), "{message}");
    }

    #[test]
    fn named_instance_dsn_parsing_validation_and_tiberius_forwarding() {
        let backslash =
            MssqlClientConfig::from_dsn(r"mssql://sa:pw@myhost\SQLEXPRESS/mydb").unwrap();
        assert_eq!(backslash.host, "myhost");
        assert_eq!(backslash.instance_name.as_deref(), Some("SQLEXPRESS"));
        assert_eq!(backslash.port, None);
        assert_eq!(backslash.database, "mydb");
        assert_eq!(
            format!("{backslash}"),
            r"mssql://sa:[REDACTED]@myhost\SQLEXPRESS/mydb"
        );

        let escaped =
            MssqlClientConfig::from_dsn("mssql://sa:pw@myhost%5CSQLEXPRESS/mydb").unwrap();
        assert_eq!(escaped.host, "myhost");
        assert_eq!(escaped.instance_name.as_deref(), Some("SQLEXPRESS"));
        assert_eq!(escaped.port, None);

        let query_only =
            MssqlClientConfig::from_dsn("mssql://sa:pw@myhost/mydb?instance_name=SQLEXPRESS")
                .unwrap();
        assert_eq!(query_only.host, "myhost");
        assert_eq!(query_only.instance_name.as_deref(), Some("SQLEXPRESS"));
        assert_eq!(query_only.port, None);

        let explicit_port =
            MssqlClientConfig::from_dsn("mssql://sa:pw@myhost:50000/mydb?instance_name=SQLEXPRESS")
                .unwrap();
        assert_eq!(explicit_port.host, "myhost");
        assert_eq!(explicit_port.instance_name.as_deref(), Some("SQLEXPRESS"));
        assert_eq!(explicit_port.port, Some(50000));
        assert_eq!(
            format!("{explicit_port}"),
            "mssql://sa:[REDACTED]@myhost:50000/mydb?instance_name=SQLEXPRESS"
        );

        let same_case_insensitive = MssqlClientConfig::from_dsn(
            r"mssql://sa:pw@myhost\SQLEXPRESS/mydb?instance=sqlexpress",
        )
        .unwrap();
        assert_eq!(
            same_case_insensitive.instance_name.as_deref(),
            Some("SQLEXPRESS")
        );
        assert_eq!(same_case_insensitive.port, None);

        let _tib_cfg = backslash.to_tiberius_config("myhost", 51433, false);

        for invalid_dsn in [
            r"mssql://sa:pw@myhost\/mydb",
            r"mssql://sa:pw@\SQLEXPRESS/mydb",
            r"mssql://sa:pw@a\b\c/mydb",
            r"mssql://sa:pw@myhost\INST_A/mydb?instance_name=INST_B",
            "mssql://sa:pw@myhost/mydb?instance_name=INST_A&instance=INST_B",
            "mssql://sa:pw@myhost:0/mydb?instance_name=SQLEXPRESS",
        ] {
            let err = MssqlClientConfig::from_dsn(invalid_dsn)
                .expect_err("invalid named instance DSN must fail");
            assert_eq!(err.kind, MssqlErrorKind::Interface, "{invalid_dsn}: {err}");
        }

        let missing_port_and_instance = MssqlClientConfig {
            port: None,
            instance_name: None,
            cloudsql: None,
            ..MssqlClientConfig::default()
        };
        let err = missing_port_and_instance
            .validate()
            .expect_err("missing port without instance_name or cloudsql must fail");
        assert_eq!(err.kind, MssqlErrorKind::Interface);
    }

    #[test]
    fn encryption_mode_tiberius_owns_tls_and_level_mapping() {
        assert!(MssqlEncryptionMode::Required.tiberius_owns_tls(false));
        assert_eq!(
            MssqlEncryptionMode::Required.to_tiberius_level(false),
            EncryptionLevel::Required
        );

        assert!(!MssqlEncryptionMode::Required.tiberius_owns_tls(true));
        assert_eq!(
            MssqlEncryptionMode::Required.to_tiberius_level(true),
            EncryptionLevel::NotSupported
        );

        assert!(!MssqlEncryptionMode::Strict.tiberius_owns_tls(true));
        assert_eq!(
            MssqlEncryptionMode::Strict.to_tiberius_level(true),
            EncryptionLevel::NotSupported
        );

        assert!(MssqlEncryptionMode::Strict.tiberius_owns_tls(false));
        assert_eq!(
            MssqlEncryptionMode::Strict.to_tiberius_level(false),
            EncryptionLevel::Required
        );

        assert!(!MssqlEncryptionMode::LoginOnly.tiberius_owns_tls(false));
        assert_eq!(
            MssqlEncryptionMode::LoginOnly.to_tiberius_level(false),
            EncryptionLevel::Off
        );

        assert!(!MssqlEncryptionMode::Disabled.tiberius_owns_tls(false));
        assert_eq!(
            MssqlEncryptionMode::Disabled.to_tiberius_level(false),
            EncryptionLevel::NotSupported
        );
    }
}
