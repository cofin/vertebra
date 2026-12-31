//! DRDA transport opening, aws-lc-rs rustls provider installation, GSSAPI fail-closed token
//! staging, and optional async DRDA interrupt handling.

use std::fmt;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;

use vertebra_db::install_rustls_provider;
use vertebra_db::py_async::db_runtime_handle;
use vertebra_db::temp_secret::TempSecretFile;

use crate::config::{Db2AuthMethod, Db2ClientConfig, Db2SecmecMode, Db2TokenSource};
use crate::errors::{Db2Error, Db2ErrorKind};
use crate::secrets::{Db2StagedSecrets, stage_ephemeral_token};

/// DRDA auto-negotiated security mechanism.
pub const SECMEC_AUTO: u16 = 0;

/// DRDA plaintext user ID and password (`USRIDPWD`).
pub const SECMEC_USRIDPWD: u16 = 3;

/// DRDA encrypted password (`USRENCPWD`).
pub const SECMEC_USRENCPWD: u16 = 7;

/// DRDA encrypted user ID and password (`EUSRIDPWD`).
pub const SECMEC_EUSRIDPWD: u16 = 9;

/// DRDA Kerberos / GSSAPI token authentication (`KERBEROS`).
pub const SECMEC_KERBEROS: u16 = 11;

/// Live opened DRDA session paired with its optional interrupt handle and per-connect token file.
pub struct Db2OpenedSession {
    pub session: justybase_db2::Db2Session,
    pub cancel: Db2CancelHandle,
    pub token_file: Option<TempSecretFile>,
}

/// Thread-safe handle for issuing out-of-band DRDA `INTRDBRQS` interrupts against an active
/// Db2 command without blocking callers.
#[derive(Clone)]
pub struct Db2CancelHandle {
    inner: Option<justybase_db2::Db2InterruptHandle>,
    query_timeout: Duration,
    _secrets: Arc<Db2StagedSecrets>,
    closed: Arc<AtomicBool>,
}

impl fmt::Debug for Db2CancelHandle {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Db2CancelHandle")
            .field("supported", &self.inner.is_some())
            .field("query_timeout", &self.query_timeout)
            .field("closed", &self.closed.load(Ordering::Acquire))
            .finish()
    }
}

impl Db2CancelHandle {
    /// Construct a cancel handle wrapping an optional upstream [`justybase_db2::Db2InterruptHandle`].
    pub fn new(
        inner: Option<justybase_db2::Db2InterruptHandle>,
        query_timeout: Duration,
        secrets: Arc<Db2StagedSecrets>,
    ) -> Self {
        Self {
            inner,
            query_timeout,
            _secrets: secrets,
            closed: Arc::new(AtomicBool::new(false)),
        }
    }

    /// Construct a cancel handle representing a session with no server-supplied interrupt token.
    pub fn unsupported(query_timeout: Duration, secrets: Arc<Db2StagedSecrets>) -> Self {
        Self::new(None, query_timeout, secrets)
    }

    /// Return `true` when the server supplied an RDB interrupt token during handshake.
    pub fn is_supported(&self) -> bool {
        self.inner.is_some()
    }

    /// Mark the owning connection closed so future `cancel()` calls become no-ops.
    pub fn mark_closed(&self) {
        self.closed.store(true, Ordering::Release);
    }

    /// Schedule a non-blocking DRDA interrupt on the background DB runtime.
    ///
    /// Returns `Ok(())` if already closed, or `NotSupported` when the server provided no
    /// interrupt token.
    pub fn cancel(&self) -> Result<(), Db2Error> {
        if self.closed.load(Ordering::Acquire) {
            return Ok(());
        }
        if self.inner.is_none() {
            return Err(Db2Error::not_supported(
                "Db2 server did not provide an RDB interrupt token; cancel is not supported",
            ));
        }
        let cloned = self.clone();
        db_runtime_handle().spawn(async move {
            let _ = cloned.interrupt().await;
        });
        Ok(())
    }

    /// Install the `aws-lc-rs` rustls provider and send a bounded async DRDA interrupt.
    pub async fn interrupt(&self) -> Result<(), Db2Error> {
        if self.closed.load(Ordering::Acquire) {
            return Ok(());
        }
        let Some(ref handle) = self.inner else {
            return Err(Db2Error::not_supported(
                "Db2 server did not provide an RDB interrupt token; cancel is not supported",
            ));
        };
        install_rustls_provider();
        match tokio::time::timeout(self.query_timeout, handle.interrupt()).await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(err)) => Err(Db2Error::from(err)),
            Err(_) => Err(Db2Error::connection_failure(
                "Db2 DRDA interrupt request timed out",
            )),
        }
    }
}

/// Build an upstream [`justybase_db2::Config`] from a validated [`Db2ClientConfig`], staged
/// secrets, and optional per-connect GSSAPI token file path.
pub fn build_upstream_config(
    cfg: &Db2ClientConfig,
    secrets: &Db2StagedSecrets,
    token_file: Option<&Path>,
) -> justybase_db2::Config {
    let mut upstream = justybase_db2::Config {
        host: cfg.host.clone(),
        port: cfg.port,
        database: cfg.database.clone(),
        use_ssl: cfg.tls_enabled,
        timeout_ms: i64::try_from(cfg.connect_timeout_ms).unwrap_or(i64::MAX),
        client_appl_name: cfg.application_name.clone(),
        ..Default::default()
    };

    if let Some(ca_path) = secrets.ca_path() {
        upstream.ssl_root_ca_path = ca_path.to_string_lossy().into_owned();
    }

    match &cfg.auth {
        Db2AuthMethod::Password {
            user,
            password,
            secmec,
        } => {
            upstream.user = user.clone();
            upstream.password = password.clone();
            upstream.security_mechanism = match secmec {
                Db2SecmecMode::Auto => SECMEC_AUTO,
                Db2SecmecMode::PlaintextPassword => SECMEC_USRIDPWD,
                Db2SecmecMode::EncryptedPassword => SECMEC_USRENCPWD,
                Db2SecmecMode::EncryptedUserAndPassword => SECMEC_EUSRIDPWD,
            };
        }
        Db2AuthMethod::Gssapi { principal, .. } => {
            upstream.security_mechanism = SECMEC_KERBEROS;
            upstream.password.clear();
            upstream.user = principal
                .as_deref()
                .filter(|p| !p.is_empty())
                .unwrap_or("gssapi")
                .to_string();
            if let Some(spn) = principal {
                upstream.kerberos_spn = spn.clone();
            }
            if let Some(path) = token_file.or_else(|| secrets.static_token_path()) {
                upstream.gssapi_token_file = path.to_string_lossy().into_owned();
            }
        }
    }

    upstream
}

/// Install the `aws-lc-rs` rustls provider, resolve any per-connect GSSAPI provider token, and
/// open a bounded DRDA session through [`justybase_db2::Db2Session::connect`].
pub async fn open_drda_connection(
    cfg: &Db2ClientConfig,
    secrets: &Arc<Db2StagedSecrets>,
) -> Result<Db2OpenedSession, Db2Error> {
    install_rustls_provider();

    let token_file = match &cfg.auth {
        Db2AuthMethod::Gssapi {
            token: Db2TokenSource::Provider(provider),
            ..
        } => {
            let provider_cb = Arc::clone(provider);
            let bytes = tokio::task::spawn_blocking(move || provider_cb())
                .await
                .map_err(|err| {
                    Db2Error::internal(format!("token_provider task failed: {err}"))
                })??;
            Some(stage_ephemeral_token(&bytes)?)
        }
        Db2AuthMethod::Gssapi {
            token: Db2TokenSource::Static(bytes),
            ..
        } => {
            if bytes.is_empty() || secrets.static_token_path().is_none() {
                return Err(Db2Error::auth(
                    "GSSAPI static token is missing or empty; password fallback is forbidden",
                ));
            }
            None
        }
        Db2AuthMethod::Password { .. } => None,
    };

    let upstream_cfg =
        build_upstream_config(cfg, secrets, token_file.as_ref().map(TempSecretFile::path));
    let connect_timeout = Duration::from_millis(cfg.connect_timeout_ms);

    let session = match tokio::time::timeout(
        connect_timeout,
        justybase_db2::Db2Session::connect(upstream_cfg),
    )
    .await
    {
        Ok(Ok(session)) => session,
        Ok(Err(err)) => {
            let mapped = Db2Error::from(err);
            if mapped.kind == Db2ErrorKind::Internal {
                return Err(Db2Error::connection_failure(mapped.message));
            }
            return Err(mapped);
        }
        Err(_) => {
            return Err(Db2Error::connection_failure(format!(
                "Db2 connection to {}:{} timed out after {} ms",
                cfg.host, cfg.port, cfg.connect_timeout_ms
            )));
        }
    };

    let interrupt_handle = session.interrupt_handle().ok();
    let cancel = Db2CancelHandle::new(
        interrupt_handle,
        Duration::from_millis(cfg.query_timeout_ms),
        Arc::clone(secrets),
    );

    Ok(Db2OpenedSession {
        session,
        cancel,
        token_file,
    })
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicUsize;

    use tokio::net::TcpListener;

    use super::*;
    use crate::config::parse_db2_dsn;

    #[test]
    fn test_provider_install_allows_client_config_builder() {
        install_rustls_provider();
        let provider = rustls::crypto::CryptoProvider::get_default().unwrap();
        let _cfg = rustls::ClientConfig::builder_with_provider(Arc::clone(provider))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_root_certificates(rustls::RootCertStore::empty())
            .with_no_client_auth();
    }

    #[tokio::test]
    async fn test_tls_connect_to_closing_listener_errors_without_panic() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let server = tokio::spawn(async move {
            if let Ok((sock, _)) = listener.accept().await {
                drop(sock);
            }
        });

        let dsn = format!("db2s://db2inst1:pw@127.0.0.1:{port}/TESTDB?connect_timeout_ms=3000");
        let cfg = parse_db2_dsn(&dsn).expect("parse");
        let secrets = Db2StagedSecrets::stage(&cfg).expect("stage");

        let err = match open_drda_connection(&cfg, &secrets).await {
            Ok(_) => panic!("closing TLS listener must fail"),
            Err(err) => err,
        };
        assert_eq!(err.kind, Db2ErrorKind::ConnectionFailure);
        let _ = server.await;
    }

    #[test]
    fn test_build_upstream_config_maps_secmec_0_3_7_9_and_11() {
        let cases = [
            (Db2SecmecMode::Auto, SECMEC_AUTO),
            (Db2SecmecMode::PlaintextPassword, SECMEC_USRIDPWD),
            (Db2SecmecMode::EncryptedPassword, SECMEC_USRENCPWD),
            (Db2SecmecMode::EncryptedUserAndPassword, SECMEC_EUSRIDPWD),
        ];
        for (mode, expected) in cases {
            let mut cfg = parse_db2_dsn("db2://alice:pw@db2.local:50000/DB").expect("parse");
            cfg.auth = Db2AuthMethod::Password {
                user: "alice".to_string(),
                password: "pw".to_string(),
                secmec: mode,
            };
            let secrets = Db2StagedSecrets::stage(&cfg).expect("stage");
            let upstream = build_upstream_config(&cfg, &secrets, None);
            assert_eq!(upstream.security_mechanism, expected);
            assert_eq!(upstream.user, "alice");
            assert_eq!(upstream.password, "pw");
        }
    }

    #[test]
    fn test_gssapi_config_clears_password_and_sets_token_file() {
        let mut cfg = parse_db2_dsn("db2s://alice:pw@db2.local:50001/DB").expect("parse");
        cfg.auth = Db2AuthMethod::Gssapi {
            token: Db2TokenSource::Static(Arc::from(b"gss-token-bytes".as_slice())),
            principal: Some("db2/db2.local@EXAMPLE.COM".to_string()),
        };
        let cfg = cfg.validate().expect("validate");
        let secrets = Db2StagedSecrets::stage(&cfg).expect("stage");
        let upstream = build_upstream_config(&cfg, &secrets, None);
        assert_eq!(upstream.security_mechanism, SECMEC_KERBEROS);
        assert!(upstream.password.is_empty());
        assert_eq!(
            upstream.gssapi_token_file,
            secrets
                .static_token_path()
                .expect("token path")
                .to_string_lossy()
        );
        assert_eq!(upstream.kerberos_spn, "db2/db2.local@EXAMPLE.COM");
    }

    #[tokio::test]
    async fn test_provider_empty_token_fails_before_io() {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let port = listener.local_addr().expect("addr").port();
        let accepts = Arc::new(AtomicUsize::new(0));
        let accepts_bg = Arc::clone(&accepts);
        let server = tokio::spawn(async move {
            let _ = tokio::time::timeout(Duration::from_millis(150), async {
                if listener.accept().await.is_ok() {
                    accepts_bg.fetch_add(1, Ordering::SeqCst);
                }
            })
            .await;
        });

        let mut cfg = parse_db2_dsn(&format!("db2://alice:pw@127.0.0.1:{port}/DB")).expect("parse");
        cfg.auth = Db2AuthMethod::Gssapi {
            token: Db2TokenSource::Provider(Arc::new(|| Ok(Vec::new()))),
            principal: None,
        };
        let cfg = cfg.validate().expect("validate");
        let secrets = Db2StagedSecrets::stage(&cfg).expect("stage");

        let err = match open_drda_connection(&cfg, &secrets).await {
            Ok(_) => panic!("empty provider token must fail"),
            Err(err) => err,
        };
        assert_eq!(err.kind, Db2ErrorKind::Interface);
        assert_eq!(err.sqlstate.as_deref(), Some("28000"));
        let _ = server.await;
        assert_eq!(accepts.load(Ordering::SeqCst), 0);
    }

    #[test]
    fn test_cancel_without_interrupt_token_returns_not_supported() {
        let cfg = parse_db2_dsn("db2://u:p@h/DB").expect("parse");
        let secrets = Db2StagedSecrets::stage(&cfg).expect("stage");
        let handle = Db2CancelHandle::unsupported(Duration::from_secs(5), secrets);
        assert!(!handle.is_supported());
        let err = handle.cancel().expect_err("no interrupt token");
        assert_eq!(err.kind, Db2ErrorKind::NotSupported);
    }

    #[test]
    fn test_cancel_after_close_is_noop() {
        let cfg = parse_db2_dsn("db2://u:p@h/DB").expect("parse");
        let secrets = Db2StagedSecrets::stage(&cfg).expect("stage");
        let handle = Db2CancelHandle::unsupported(Duration::from_secs(5), secrets);
        handle.mark_closed();
        assert!(handle.cancel().is_ok());
    }
}
