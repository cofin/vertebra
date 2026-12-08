//! Client configuration validation, URI redaction, DocumentDB defaults, and `ClientOptions` assembly.

use std::fmt;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use mongodb::options::{AuthMechanism, ClientOptions, Credential, Tls, TlsOptions};
use pyo3::prelude::*;

use crate::bson_decode::DecodeOptions;
use crate::error::{MongoError, redact_uri_credentials};
use crate::oidc::build_machine_callback;
use crate::tls_ca::TempCaFile;

/// Default server selection timeout in milliseconds (`5_000`).
pub const DEFAULT_SERVER_SELECTION_TIMEOUT_MS: u64 = 5_000;

/// Default TCP connection timeout in milliseconds (`10_000`).
pub const DEFAULT_CONNECT_TIMEOUT_MS: u64 = 10_000;

const DOCUMENTDB_SUFFIXES: &[&str] = &[".docdb.amazonaws.com", ".docdb.amazonaws.com.cn"];

/// Validated configuration used to build [`mongodb::options::ClientOptions`] and run [`crate::engine::MongoEngine`].
#[derive(Clone)]
pub struct MongoClientConfig {
    pub uri: String,
    pub default_database: Option<String>,
    pub app_name: Option<String>,
    pub username: Option<String>,
    pub password: Option<String>,
    pub auth_source: Option<String>,
    pub auth_mechanism: Option<String>,
    pub oidc_callback: Option<Arc<Py<PyAny>>>,
    pub server_selection_timeout_ms: u64,
    pub connect_timeout_ms: Option<u64>,
    pub socket_timeout_ms: Option<u64>,
    pub max_pool_size: Option<u32>,
    pub min_pool_size: Option<u32>,
    pub max_idle_time_ms: Option<u64>,
    pub retry_writes: Option<bool>,
    pub retry_reads: Option<bool>,
    pub direct_connection: Option<bool>,
    pub load_balanced: Option<bool>,
    pub tls: Option<bool>,
    pub tls_profile: String,
    pub tls_ca_file: Option<String>,
    pub tls_ca_pem: Option<String>,
    pub tls_cert_key_file: Option<String>,
    pub tls_allow_invalid_certificates: bool,
    pub tls_allow_invalid_hostnames: bool,
    pub decode_options: DecodeOptions,
}

impl Default for MongoClientConfig {
    fn default() -> Self {
        Self {
            uri: "mongodb://localhost:27017".to_string(),
            default_database: None,
            app_name: Some("vertebra-mongodb".to_string()),
            username: None,
            password: None,
            auth_source: None,
            auth_mechanism: None,
            oidc_callback: None,
            server_selection_timeout_ms: DEFAULT_SERVER_SELECTION_TIMEOUT_MS,
            connect_timeout_ms: Some(DEFAULT_CONNECT_TIMEOUT_MS),
            socket_timeout_ms: None,
            max_pool_size: None,
            min_pool_size: None,
            max_idle_time_ms: None,
            retry_writes: None,
            retry_reads: None,
            direct_connection: None,
            load_balanced: None,
            tls: None,
            tls_profile: "compatible".to_string(),
            tls_ca_file: None,
            tls_ca_pem: None,
            tls_cert_key_file: None,
            tls_allow_invalid_certificates: false,
            tls_allow_invalid_hostnames: false,
            decode_options: DecodeOptions::default(),
        }
    }
}

impl fmt::Debug for MongoClientConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("MongoClientConfig")
            .field("uri", &redact_uri(&self.uri))
            .field("default_database", &self.default_database)
            .field("app_name", &self.app_name)
            .field("username", &self.username)
            .field("password", &self.password.as_ref().map(|_| "***"))
            .field("auth_source", &self.auth_source)
            .field("auth_mechanism", &self.auth_mechanism)
            .field("has_oidc_callback", &self.oidc_callback.is_some())
            .field(
                "server_selection_timeout_ms",
                &self.server_selection_timeout_ms,
            )
            .field("connect_timeout_ms", &self.connect_timeout_ms)
            .field("socket_timeout_ms", &self.socket_timeout_ms)
            .field("max_pool_size", &self.max_pool_size)
            .field("min_pool_size", &self.min_pool_size)
            .field("max_idle_time_ms", &self.max_idle_time_ms)
            .field("retry_writes", &self.retry_writes)
            .field("retry_reads", &self.retry_reads)
            .field("direct_connection", &self.direct_connection)
            .field("load_balanced", &self.load_balanced)
            .field("tls", &self.tls)
            .field("tls_profile", &self.tls_profile)
            .field("tls_ca_file", &self.tls_ca_file)
            .field(
                "tls_ca_pem",
                &self.tls_ca_pem.as_ref().map(|_| "<redacted>"),
            )
            .field("tls_cert_key_file", &self.tls_cert_key_file)
            .field(
                "tls_allow_invalid_certificates",
                &self.tls_allow_invalid_certificates,
            )
            .field(
                "tls_allow_invalid_hostnames",
                &self.tls_allow_invalid_hostnames,
            )
            .field("decode_options", &self.decode_options)
            .finish()
    }
}

/// Mask only the password portion in `user:password@host` within a MongoDB URI.
pub fn redact_uri(uri: &str) -> String {
    redact_uri_credentials(uri)
}

/// Return `true` if any seed host in `uri` ends with `.docdb.amazonaws.com` or
/// `.docdb.amazonaws.com.cn` (case-insensitive).
///
/// Amazon DocumentDB Elastic clusters (`.docdb-elastic.amazonaws.com`) do not match.
pub fn is_documentdb_host(uri: &str) -> bool {
    let lower_scheme = uri.to_ascii_lowercase();
    let after_scheme = if lower_scheme.starts_with("mongodb+srv://") {
        &uri["mongodb+srv://".len()..]
    } else if lower_scheme.starts_with("mongodb://") {
        &uri["mongodb://".len()..]
    } else {
        return false;
    };
    let authority_end = after_scheme
        .find(['/', '?', '#'])
        .unwrap_or(after_scheme.len());
    let authority = &after_scheme[..authority_end];
    let host_list = match authority.rfind('@') {
        Some(idx) => &authority[idx + 1..],
        None => authority,
    };

    host_list.split(',').any(|entry| {
        let trimmed = entry.trim();
        if trimmed.is_empty() || trimmed.starts_with('[') {
            return false;
        }
        let host = trimmed
            .split_once(':')
            .map_or(trimmed, |(h, _)| h)
            .trim()
            .trim_end_matches('.')
            .to_ascii_lowercase();
        DOCUMENTDB_SUFFIXES
            .iter()
            .any(|suffix| host.len() > suffix.len() && host.ends_with(suffix))
    })
}

fn parse_auth_mechanism(raw: &str) -> Result<AuthMechanism, MongoError> {
    match raw.trim().to_ascii_uppercase().as_str() {
        "SCRAM-SHA-256" => Ok(AuthMechanism::ScramSha256),
        "SCRAM-SHA-1" => Ok(AuthMechanism::ScramSha1),
        "MONGODB-X509" => Ok(AuthMechanism::MongoDbX509),
        "PLAIN" => Ok(AuthMechanism::Plain),
        "MONGODB-OIDC" => Ok(AuthMechanism::MongoDbOidc),
        "GSSAPI" => Err(MongoError::not_supported(
            "GSSAPI authentication is not supported in vertebra-mongodb",
        )),
        "MONGODB-AWS" => {
            #[cfg(feature = "aws-auth")]
            {
                Ok(AuthMechanism::MongoDbAws)
            }
            #[cfg(not(feature = "aws-auth"))]
            {
                Err(MongoError::not_supported(
                    "MONGODB-AWS authentication requires building vertebra-mongodb with the `aws-auth` Cargo feature",
                ))
            }
        }
        _ => Err(MongoError::config(format!(
            "unsupported auth_mechanism {raw:?}; expected SCRAM-SHA-256, SCRAM-SHA-1, MONGODB-X509, PLAIN, MONGODB-OIDC, or MONGODB-AWS"
        ))),
    }
}

impl MongoClientConfig {
    /// Validate scheme, timeouts, TLS profile/flags, CA exclusivity, and authentication mechanism
    /// without performing network I/O.
    pub fn validate(&self) -> Result<(), MongoError> {
        if self.uri.contains('\0') {
            return Err(MongoError::config("MongoDB URI must not contain NUL bytes"));
        }
        let lower_uri = self.uri.to_ascii_lowercase();
        if !lower_uri.starts_with("mongodb://") && !lower_uri.starts_with("mongodb+srv://") {
            return Err(MongoError::config(format!(
                "unsupported MongoDB URI scheme in {:?}; expected `mongodb://` or `mongodb+srv://`",
                redact_uri(&self.uri)
            )));
        }

        if self.server_selection_timeout_ms == 0 {
            return Err(MongoError::config(
                "server_selection_timeout_ms must be greater than 0",
            ));
        }
        if self.connect_timeout_ms == Some(0) {
            return Err(MongoError::config(
                "connect_timeout_ms must be greater than 0",
            ));
        }
        if self.socket_timeout_ms == Some(0) {
            return Err(MongoError::config(
                "socket_timeout_ms must be greater than 0",
            ));
        }

        if self.tls_ca_file.is_some() && self.tls_ca_pem.is_some() {
            return Err(MongoError::config(
                "specify at most one of tls_ca_file and tls_ca_pem",
            ));
        }
        if let Some(ref pem) = self.tls_ca_pem
            && (pem.trim().is_empty() || !pem.contains("BEGIN CERTIFICATE"))
        {
            return Err(MongoError::config(
                "tls_ca_pem must contain at least one PEM certificate (`BEGIN CERTIFICATE`)",
            ));
        }

        let normalized_profile = self.tls_profile.trim().to_ascii_lowercase();
        match normalized_profile.as_str() {
            "compatible" => {}
            "strict" => {
                return Err(MongoError::config(
                    "tls_profile=\"strict\" is not supported by mongodb 3.10.2 because rustls::ClientConfig is constructed internally without protocol or key-exchange hooks",
                ));
            }
            _ => {
                return Err(MongoError::config(format!(
                    "unsupported tls_profile {:?}; expected \"compatible\"",
                    self.tls_profile
                )));
            }
        }

        if self.tls_allow_invalid_hostnames {
            return Err(MongoError::not_supported(
                "tls_allow_invalid_hostnames=True is not supported under the rustls TLS backend",
            ));
        }

        if self.tls == Some(false)
            && (self.tls_ca_file.is_some()
                || self.tls_ca_pem.is_some()
                || self.tls_cert_key_file.is_some()
                || self.tls_allow_invalid_certificates)
        {
            return Err(MongoError::config(
                "cannot disable tls while TLS CA, certificate, or allow_invalid_certificates options are set",
            ));
        }

        let parsed_mech = match self.auth_mechanism.as_deref() {
            Some(raw) => Some(parse_auth_mechanism(raw)?),
            None => None,
        };
        if self.oidc_callback.is_some()
            && let Some(ref mech) = parsed_mech
            && *mech != AuthMechanism::MongoDbOidc
        {
            return Err(MongoError::config(
                "oidc_callback requires auth_mechanism to be None or \"MONGODB-OIDC\"",
            ));
        }

        Ok(())
    }

    /// Parse `self.uri` and apply explicit overrides, DocumentDB defaults, OIDC callbacks, and
    /// temporary PEM CA files to produce [`ClientOptions`] and an optional [`TempCaFile`] guard.
    pub async fn build_client_options(
        &self,
    ) -> Result<(ClientOptions, Option<Arc<TempCaFile>>), MongoError> {
        self.validate()?;

        let mut options = ClientOptions::parse(&self.uri)
            .await
            .map_err(MongoError::from)?;

        if let Some(ref db) = self.default_database {
            options.default_database = Some(db.clone());
        }
        if let Some(ref app_name) = self.app_name {
            options.app_name = Some(app_name.clone());
        }

        options.server_selection_timeout =
            Some(Duration::from_millis(self.server_selection_timeout_ms));
        if let Some(ms) = self.connect_timeout_ms {
            options.connect_timeout = Some(Duration::from_millis(ms));
        }
        if let Some(max_pool) = self.max_pool_size {
            options.max_pool_size = Some(max_pool);
        }
        if let Some(min_pool) = self.min_pool_size {
            options.min_pool_size = Some(min_pool);
        }
        if let Some(ms) = self.max_idle_time_ms {
            options.max_idle_time = Some(Duration::from_millis(ms));
        }

        if let Some(rw) = self.retry_writes {
            options.retry_writes = Some(rw);
        } else if options.retry_writes.is_none() && is_documentdb_host(&self.uri) {
            options.retry_writes = Some(false);
        }

        if let Some(rr) = self.retry_reads {
            options.retry_reads = Some(rr);
        }
        if let Some(dc) = self.direct_connection {
            options.direct_connection = Some(dc);
        }
        if let Some(lb) = self.load_balanced {
            options.load_balanced = Some(lb);
        }

        let has_cred_override = self.username.is_some()
            || self.password.is_some()
            || self.auth_source.is_some()
            || self.auth_mechanism.is_some()
            || self.oidc_callback.is_some();
        if has_cred_override {
            let mut cred: Credential = options.credential.take().unwrap_or_default();
            if let Some(ref u) = self.username {
                cred.username = Some(u.clone());
            }
            if let Some(ref p) = self.password {
                cred.password = Some(p.clone());
            }
            if let Some(ref src) = self.auth_source {
                cred.source = Some(src.clone());
            }
            if let Some(ref raw_mech) = self.auth_mechanism {
                cred.mechanism = Some(parse_auth_mechanism(raw_mech)?);
            }
            if let Some(ref cb) = self.oidc_callback {
                cred.mechanism = Some(AuthMechanism::MongoDbOidc);
                cred.oidc_callback = build_machine_callback(Arc::clone(cb));
            }
            options.credential = Some(cred);
        }

        let temp_ca = match &self.tls_ca_pem {
            Some(pem) => Some(Arc::new(TempCaFile::write_pem(pem)?)),
            None => None,
        };

        let has_tls_material = self.tls_ca_file.is_some()
            || temp_ca.is_some()
            || self.tls_cert_key_file.is_some()
            || self.tls_allow_invalid_certificates;
        if self.tls == Some(false) {
            options.tls = Some(Tls::Disabled);
        } else if self.tls == Some(true) || has_tls_material {
            let mut tls_opts = match options.tls.take() {
                Some(Tls::Enabled(existing)) => existing,
                _ => TlsOptions::default(),
            };
            if let Some(ref ca_file) = self.tls_ca_file {
                tls_opts.ca_file_path = Some(PathBuf::from(ca_file));
            }
            if let Some(ref temp) = temp_ca {
                tls_opts.ca_file_path = Some(temp.path().to_path_buf());
            }
            if let Some(ref cert_key) = self.tls_cert_key_file {
                tls_opts.cert_key_file_path = Some(PathBuf::from(cert_key));
            }
            if self.tls_allow_invalid_certificates {
                tls_opts.allow_invalid_certificates = Some(true);
            }
            options.tls = Some(Tls::Enabled(tls_opts));
        }

        Ok((options, temp_ca))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_config(uri: &str) -> MongoClientConfig {
        MongoClientConfig {
            uri: uri.to_string(),
            ..MongoClientConfig::default()
        }
    }

    #[test]
    fn test_validate_schemes_and_timeouts() {
        assert!(test_config("mongodb://127.0.0.1:27017").validate().is_ok());
        assert!(
            test_config("mongodb+srv://cluster.example.com/app")
                .validate()
                .is_ok()
        );

        for bad_uri in ["http://localhost:27017", "postgres://localhost:5432/db"] {
            let err = test_config(bad_uri)
                .validate()
                .expect_err("non-mongo scheme must fail");
            assert!(matches!(err, MongoError::ImproperConfiguration { .. }));
        }

        let mut zero_sel = test_config("mongodb://127.0.0.1:27017");
        zero_sel.server_selection_timeout_ms = 0;
        assert!(matches!(
            zero_sel.validate(),
            Err(MongoError::ImproperConfiguration { .. })
        ));

        let mut zero_conn = test_config("mongodb://127.0.0.1:27017");
        zero_conn.connect_timeout_ms = Some(0);
        assert!(matches!(
            zero_conn.validate(),
            Err(MongoError::ImproperConfiguration { .. })
        ));

        let mut zero_sock = test_config("mongodb://127.0.0.1:27017");
        zero_sock.socket_timeout_ms = Some(0);
        assert!(matches!(
            zero_sock.validate(),
            Err(MongoError::ImproperConfiguration { .. })
        ));
    }

    #[test]
    fn test_auth_mechanism_routing_and_rejections() {
        for mech in [
            "SCRAM-SHA-256",
            "scram-sha-1",
            "MONGODB-X509",
            "plain",
            "MONGODB-OIDC",
        ] {
            let mut cfg = test_config("mongodb://127.0.0.1:27017");
            cfg.auth_mechanism = Some(mech.to_string());
            assert!(cfg.validate().is_ok(), "mechanism {mech} should validate");
        }

        let mut gssapi = test_config("mongodb://127.0.0.1:27017");
        gssapi.auth_mechanism = Some("gssapi".to_string());
        assert!(matches!(
            gssapi.validate(),
            Err(MongoError::NotSupported { .. })
        ));

        let mut aws = test_config("mongodb://127.0.0.1:27017");
        aws.auth_mechanism = Some("MONGODB-AWS".to_string());
        #[cfg(not(feature = "aws-auth"))]
        {
            let err = aws
                .validate()
                .expect_err("MONGODB-AWS without feature must fail");
            assert!(matches!(err, MongoError::NotSupported { .. }));
            assert!(err.to_string().contains("aws-auth"));
        }
        #[cfg(feature = "aws-auth")]
        assert!(aws.validate().is_ok());

        let mut bogus = test_config("mongodb://127.0.0.1:27017");
        bogus.auth_mechanism = Some("KERBEROS-MAGIC".to_string());
        assert!(matches!(
            bogus.validate(),
            Err(MongoError::ImproperConfiguration { .. })
        ));
    }

    #[test]
    fn test_tls_profile_strict_and_invalid_hostnames_rejected() {
        let mut strict = test_config("mongodb://127.0.0.1:27017");
        strict.tls_profile = "strict".to_string();
        assert!(matches!(
            strict.validate(),
            Err(MongoError::ImproperConfiguration { .. })
        ));

        let mut bogus = test_config("mongodb://127.0.0.1:27017");
        bogus.tls_profile = "bogus".to_string();
        assert!(matches!(
            bogus.validate(),
            Err(MongoError::ImproperConfiguration { .. })
        ));

        let mut invalid_host = test_config("mongodb://127.0.0.1:27017");
        invalid_host.tls_allow_invalid_hostnames = true;
        assert!(matches!(
            invalid_host.validate(),
            Err(MongoError::NotSupported { .. })
        ));

        let mut both_ca = test_config("mongodb://127.0.0.1:27017");
        both_ca.tls_ca_file = Some("/tmp/ca.pem".to_string());
        both_ca.tls_ca_pem =
            Some("-----BEGIN CERTIFICATE-----\nAAAA\n-----END CERTIFICATE-----\n".to_string());
        assert!(matches!(
            both_ca.validate(),
            Err(MongoError::ImproperConfiguration { .. })
        ));
    }

    #[test]
    fn test_redact_uri_masks_password_only() {
        assert_eq!(
            redact_uri("mongodb://alice:s3cr3t@127.0.0.1:27017/app?authSource=admin"),
            "mongodb://alice:***@127.0.0.1:27017/app?authSource=admin"
        );
        assert_eq!(
            redact_uri("mongodb+srv://bob:pw!123@cluster0.example.net/db"),
            "mongodb+srv://bob:***@cluster0.example.net/db"
        );
        assert_eq!(
            redact_uri("mongodb://alice@127.0.0.1:27017/app"),
            "mongodb://alice@127.0.0.1:27017/app"
        );
        assert_eq!(
            redact_uri("mongodb://127.0.0.1:27017/app"),
            "mongodb://127.0.0.1:27017/app"
        );
    }

    #[test]
    fn test_documentdb_host_detection() {
        assert!(is_documentdb_host(
            "mongodb://u:p@my-cluster.cluster-abc.us-east-1.docdb.amazonaws.com:27017/db"
        ));
        assert!(is_documentdb_host(
            "mongodb://MY-CLUSTER.CN-NORTH-1.DOCDB.AMAZONAWS.COM.CN:27017/"
        ));
        assert!(!is_documentdb_host(
            "mongodb://my-elastic.docdb-elastic.amazonaws.com:27017/"
        ));
        assert!(!is_documentdb_host("mongodb+srv://cluster.mongodb.net/app"));
        assert!(!is_documentdb_host("mongodb://localhost:27017/app"));
    }

    #[tokio::test]
    async fn test_documentdb_defaults_retry_writes_false_unless_explicit() {
        let docdb_cfg =
            test_config("mongodb://my-cluster.cluster-abc.us-east-1.docdb.amazonaws.com:27017/app");
        let (opts, _) = docdb_cfg
            .build_client_options()
            .await
            .expect("build DocumentDB options");
        assert_eq!(opts.retry_writes, Some(false));

        let uri_true = test_config(
            "mongodb://my-cluster.cluster-abc.us-east-1.docdb.amazonaws.com:27017/app?retryWrites=true",
        );
        let (opts_uri_true, _) = uri_true
            .build_client_options()
            .await
            .expect("build DocumentDB options with URI retryWrites=true");
        assert_eq!(opts_uri_true.retry_writes, Some(true));

        let mut cfg_true =
            test_config("mongodb://my-cluster.cluster-abc.us-east-1.docdb.amazonaws.com:27017/app");
        cfg_true.retry_writes = Some(true);
        let (opts_cfg_true, _) = cfg_true
            .build_client_options()
            .await
            .expect("build DocumentDB options with config retry_writes=true");
        assert_eq!(opts_cfg_true.retry_writes, Some(true));

        let plain_cfg = test_config("mongodb://127.0.0.1:27017/app");
        let (plain_opts, _) = plain_cfg
            .build_client_options()
            .await
            .expect("build plain options");
        assert_eq!(plain_opts.retry_writes, None);
    }

    #[tokio::test]
    async fn test_build_client_options_applies_overrides_and_defaults() {
        let mut cfg = test_config("mongodb://127.0.0.1:27017/app");
        cfg.retry_writes = Some(false);
        cfg.load_balanced = Some(true);
        cfg.tls_ca_pem = Some(
            "-----BEGIN CERTIFICATE-----\nMIIBIjANBgkqhkiG9w0BAQEFAAOCAQ8A\n-----END CERTIFICATE-----\n"
                .to_string(),
        );

        let (opts, ca_guard) = cfg
            .build_client_options()
            .await
            .expect("build client options");
        assert_eq!(opts.retry_writes, Some(false));
        assert_eq!(opts.load_balanced, Some(true));
        assert_eq!(
            opts.server_selection_timeout,
            Some(Duration::from_millis(DEFAULT_SERVER_SELECTION_TIMEOUT_MS))
        );
        let guard = ca_guard.expect("TempCaFile guard must be returned for tls_ca_pem");
        assert!(guard.path().exists());
        match opts.tls {
            Some(Tls::Enabled(tls_opts)) => {
                assert_eq!(tls_opts.ca_file_path.as_deref(), Some(guard.path()));
            }
            other => panic!("expected Tls::Enabled with ca_file_path, got {other:?}"),
        }
    }
}
