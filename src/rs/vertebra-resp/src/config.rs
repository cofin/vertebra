//! RESP connection configuration, URL validation, Rustls TLS/mTLS, and GCP Memorystore IAM auth.

use std::collections::HashMap;
use std::io::Cursor;
use std::path::PathBuf;
use std::sync::Arc;
#[cfg(feature = "pyo3")]
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

#[cfg(feature = "pyo3")]
use parking_lot::{Mutex as SyncMutex, RwLock as SyncRwLock};
#[cfg(feature = "pyo3")]
use pyo3::prelude::*;
#[cfg(feature = "pyo3")]
use pyo3::types::PyCapsule;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::{CryptoProvider, verify_tls12_signature, verify_tls13_signature};
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use rustls::{ClientConfig, DigitallySignedStruct, RootCertStore, SignatureScheme};
use url::Url;
#[cfg(feature = "pyo3")]
use vertebra_core::gcp_auth::{GCP_TOKEN_CACHE_CAPSULE_NAME, GcpTokenCacheCapsule};
use vertebra_core::gcp_auth::{GcpTokenCache, SharedGcpTokenCacheHandle};

use crate::TlsProfile;
use crate::ensure_rustls_provider;
use crate::error::RespError;

/// Internal endpoint target representation for RESP connections.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RespTarget {
    Tcp { host: String, port: u16 },
    Unix { path: PathBuf },
}

/// Redis topology mode descriptor.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum RedisTopologyMode {
    #[default]
    Standalone,
    Cluster,
    Sentinel,
}

impl RedisTopologyMode {
    /// Parse `"standalone"`, `"cluster"`, or `"sentinel"` (case-insensitive).
    pub fn parse(s: &str) -> Result<Self, RespError> {
        match s.to_ascii_lowercase().as_str() {
            "standalone" => Ok(Self::Standalone),
            "cluster" => Ok(Self::Cluster),
            "sentinel" => Ok(Self::Sentinel),
            other => Err(RespError::config(format!(
                "Invalid Redis topology mode '{other}'; expected 'standalone', 'cluster', or 'sentinel'"
            ))),
        }
    }
}

#[cfg(feature = "pyo3")]
pub type PendingPythonTokenRx = tokio::sync::watch::Receiver<Option<Result<(), RespError>>>;
#[cfg(feature = "pyo3")]
type PendingPythonTokenTx = tokio::sync::watch::Sender<Option<Result<(), RespError>>>;

#[cfg(feature = "pyo3")]
struct PythonTokenState {
    cached: Option<(String, u64)>,
    inflight: Option<PendingPythonTokenRx>,
}

/// Thread-safe cache for a Python `token_provider` callable resolved strictly on Python caller threads.
#[cfg(feature = "pyo3")]
pub struct PythonTokenProvider {
    callable: Py<PyAny>,
    state: SyncRwLock<PythonTokenState>,
    next_generation: AtomicU64,
}

#[cfg(feature = "pyo3")]
impl PythonTokenProvider {
    /// Wrap a Python `token_provider` callable with an initially empty pure-Rust credential cache.
    #[must_use]
    pub fn new(callable: Py<PyAny>) -> Arc<Self> {
        Arc::new(Self {
            callable,
            state: SyncRwLock::new(PythonTokenState {
                cached: None,
                inflight: None,
            }),
            next_generation: AtomicU64::new(1),
        })
    }

    /// Return whether a valid token is currently cached in pure Rust.
    #[must_use]
    pub fn has_cached_token(&self) -> bool {
        self.state.read().cached.is_some()
    }

    /// Store a newly resolved non-empty token and advance the generation counter.
    pub fn store_token(&self, token: String) -> Result<u64, RespError> {
        if token.is_empty() {
            return Err(RespError::gcp_auth(
                "IAM token_provider returned an empty token",
                false,
            ));
        }
        let gen_id = self.next_generation.fetch_add(1, Ordering::Relaxed);
        let mut guard = self.state.write();
        guard.cached = Some((token, gen_id));
        guard.inflight = None;
        Ok(gen_id)
    }

    fn clear_inflight(&self) {
        let mut guard = self.state.write();
        guard.inflight = None;
    }

    /// Read or invalidate the cached token from a Tokio worker without attaching to Python.
    pub fn resolve_cached(
        &self,
        invalidate_generation: Option<u64>,
    ) -> Result<(String, u64), RespError> {
        if let Some(inv_gen) = invalidate_generation {
            let mut guard = self.state.write();
            if guard.cached.as_ref().is_some_and(|(_, g)| *g == inv_gen) {
                guard.cached = None;
            }
            if let Some((ref tok, g)) = guard.cached {
                return Ok((tok.clone(), g));
            }
            return Err(RespError::from_server_error(
                "WRONGPASS IAM token rejected; refresh required".to_string(),
            ));
        }
        let guard = self.state.read();
        if let Some((ref tok, g)) = guard.cached {
            Ok((tok.clone(), g))
        } else {
            Err(RespError::gcp_auth(
                "IAM Python token_provider cache is unprimed",
                true,
            ))
        }
    }

    /// Invoke the Python `token_provider` synchronously on the caller's Python thread before `py.detach`.
    pub fn ensure_token_sync(&self, py: Python<'_>, force_refresh: bool) -> Result<(), RespError> {
        if !force_refresh && self.has_cached_token() {
            return Ok(());
        }
        let res = self.callable.bind(py).call0().map_err(|e| {
            RespError::gcp_auth(format!("IAM token_provider callback failed: {e}"), false)
        })?;
        let val = if res.hasattr("__await__").unwrap_or(false) {
            let asyncio = py.import("asyncio").map_err(|e| {
                RespError::operational(format!("Failed to import asyncio: {e}"), false)
            })?;
            if asyncio.call_method0("get_running_loop").is_ok() {
                return Err(RespError::config(
                    "Async IAM token_provider cannot be invoked from a synchronous Valkey client inside a running event loop",
                ));
            }
            asyncio.call_method1("run", (&res,)).map_err(|e| {
                RespError::gcp_auth(format!("IAM async token_provider failed: {e}"), false)
            })?
        } else {
            res
        };
        let token = val
            .extract::<String>()
            .map_err(|e| RespError::config(format!("IAM token_provider must return str: {e}")))?;
        self.store_token(token)?;
        Ok(())
    }

    /// Prime or schedule the Python `token_provider` on the caller's Python thread before spawning a Tokio task.
    pub fn prepare_token_async(
        self: &Arc<Self>,
        py: Python<'_>,
        force_refresh: bool,
    ) -> Result<Option<PendingPythonTokenRx>, RespError> {
        if !force_refresh {
            let guard = self.state.read();
            if guard.cached.is_some() {
                return Ok(None);
            }
            if let Some(ref rx) = guard.inflight {
                return Ok(Some(rx.clone()));
            }
        }

        let res = self.callable.bind(py).call0().map_err(|e| {
            RespError::gcp_auth(format!("IAM token_provider callback failed: {e}"), false)
        })?;
        if !res.hasattr("__await__").unwrap_or(false) {
            let token = res.extract::<String>().map_err(|e| {
                RespError::config(format!("IAM token_provider must return str: {e}"))
            })?;
            self.store_token(token)?;
            return Ok(None);
        }

        let asyncio = py
            .import("asyncio")
            .map_err(|e| RespError::operational(format!("Failed to import asyncio: {e}"), false))?;
        let py_task = asyncio
            .call_method1("ensure_future", (&res,))
            .map_err(|e| {
                RespError::gcp_auth(
                    format!("Failed to schedule async IAM token_provider: {e}"),
                    false,
                )
            })?;
        let (tx, rx) = tokio::sync::watch::channel(None);
        {
            let mut guard = self.state.write();
            if force_refresh {
                guard.cached = None;
            }
            guard.inflight = Some(rx.clone());
        }
        let cb = Py::new(
            py,
            RespTokenDoneCallback {
                provider: Arc::clone(self),
                tx: SyncMutex::new(Some(tx)),
            },
        )
        .map_err(|e| RespError::operational(format!("Callback alloc failed: {e}"), false))?;
        py_task
            .call_method1("add_done_callback", (cb,))
            .map_err(|e| {
                self.clear_inflight();
                RespError::operational(format!("Failed to attach IAM token callback: {e}"), false)
            })?;
        Ok(Some(rx))
    }
}

/// Await completion of a Python-loop-scheduled async `token_provider` purely in Rust.
#[cfg(feature = "pyo3")]
pub async fn await_pending_python_token(mut rx: PendingPythonTokenRx) -> Result<(), RespError> {
    loop {
        if let Some(res) = rx.borrow_and_update().clone() {
            return res;
        }
        if rx.changed().await.is_err() {
            if let Some(res) = rx.borrow().clone() {
                return res;
            }
            return Err(RespError::cancelled(
                "IAM async token_provider task ended before producing a token",
            ));
        }
    }
}

#[cfg(feature = "pyo3")]
#[pyclass(
    name = "_TokenDoneCallback",
    module = "vertebra.db.adapters.valkey._native",
    frozen,
    immutable_type
)]
struct RespTokenDoneCallback {
    provider: Arc<PythonTokenProvider>,
    tx: SyncMutex<Option<PendingPythonTokenTx>>,
}

#[cfg(feature = "pyo3")]
#[pymethods]
impl RespTokenDoneCallback {
    fn __call__(&self, task: &Bound<'_, PyAny>) -> PyResult<()> {
        let outcome = if task
            .call_method0("cancelled")
            .and_then(|v| v.extract::<bool>())
            .unwrap_or(false)
        {
            self.provider.clear_inflight();
            Err(RespError::cancelled(
                "IAM async token_provider was cancelled",
            ))
        } else {
            match task.call_method0("result") {
                Ok(val) => match val.extract::<String>() {
                    Ok(token) => match self.provider.store_token(token) {
                        Ok(_) => Ok(()),
                        Err(e) => {
                            self.provider.clear_inflight();
                            Err(e)
                        }
                    },
                    Err(e) => {
                        self.provider.clear_inflight();
                        Err(RespError::config(format!(
                            "IAM token_provider must return str: {e}"
                        )))
                    }
                },
                Err(err) => {
                    self.provider.clear_inflight();
                    Err(RespError::gcp_auth(
                        format!("IAM async token_provider failed: {err}"),
                        false,
                    ))
                }
            }
        };
        if let Some(tx) = self.tx.lock().take() {
            let _ = tx.send(Some(outcome));
        }
        Ok(())
    }
}

/// Abstracted Google Cloud Memorystore IAM token source.
#[derive(Clone)]
pub enum GcpAuthSource {
    Handle(SharedGcpTokenCacheHandle),
    #[cfg(feature = "pyo3")]
    PythonCallable(Arc<PythonTokenProvider>),
}

impl std::fmt::Debug for GcpAuthSource {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Handle(_) => f.write_str("GcpAuthSource::Handle(..)"),
            #[cfg(feature = "pyo3")]
            Self::PythonCallable(_) => f.write_str("GcpAuthSource::PythonCallable(..)"),
        }
    }
}

/// Opt-in certificate verifier for `tls_insecure` (local/test servers only) that skips
/// certificate chain and hostname checks while still verifying TLS handshake signatures.
#[derive(Debug)]
struct InsecureServerCertVerifier(Arc<CryptoProvider>);

impl ServerCertVerifier for InsecureServerCertVerifier {
    fn verify_server_cert(
        &self,
        _end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        Ok(ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls12_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls13_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}

/// Optional timeout, TLS/mTLS, and Sentinel configuration overrides for
/// [`RespConfig::build_redis_with_options`].
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct RedisBuildOptions {
    pub connect_timeout_ms: Option<u64>,
    pub command_timeout_ms: Option<u64>,
    pub tls_ca_pem: Option<String>,
    pub tls_cert_pem: Option<String>,
    pub tls_key_pem: Option<String>,
    pub tls_server_name: Option<String>,
    /// Opt-in bypass of server certificate chain and hostname verification for local/test servers only.
    ///
    /// Handshake signatures are still verified against the presented certificate's public key.
    pub tls_insecure: bool,
    pub sentinel_username: Option<String>,
    pub sentinel_password: Option<String>,
    pub verify_sentinel_role: bool,
    pub shared_pubsub_socket: bool,
    pub read_from_replicas: bool,
    pub enable_capa_redirect: bool,
}

/// Core configuration struct backing both Valkey and Redis RESP clients.
#[derive(Clone, Debug)]
pub struct RespConfig {
    pub url_redacted: String,
    pub target: RespTarget,
    pub host: String,
    pub port: u16,
    pub db: u16,
    pub username: Option<String>,
    pub password: Option<String>,
    pub tls: bool,
    pub tls_ca_pem: Option<String>,
    pub tls_cert_pem: Option<String>,
    pub tls_key_pem: Option<String>,
    pub tls_server_name: Option<String>,
    /// Opt-in bypass of server certificate chain and hostname verification for local/test servers only.
    pub tls_insecure: bool,
    pub tls_profile: TlsProfile,
    pub tls_config: Option<Arc<ClientConfig>>,
    pub pool_min_size: usize,
    pub pool_max_size: usize,
    pub connect_timeout: Duration,
    pub command_timeout: Duration,
    pub max_redirections: usize,
    pub cluster_enabled: bool,
    pub cluster_nodes: Vec<String>,
    pub read_from_replicas: bool,
    pub sentinel_service_name: Option<String>,
    pub sentinel_nodes: Vec<String>,
    pub sentinel_username: Option<String>,
    pub sentinel_password: Option<String>,
    pub client_tracking_enabled: bool,
    pub client_tracking_prefixes: Vec<String>,
    pub client_tracking_capacity: usize,
    pub client_tracking_ttl: Option<Duration>,
    pub client_name: Option<String>,
    pub enable_gcp_memorystore_iam: bool,
    pub gcp_auth: Option<GcpAuthSource>,
    pub protocol_resp3: bool,
    pub enable_capa_redirect: bool,
    pub verify_sentinel_role: bool,
    pub shared_pubsub_socket: bool,
}

/// Parse a `tls_profile` option value (`compatible` or `strict`) into a [`TlsProfile`].
pub fn parse_tls_profile(raw: &str) -> Result<TlsProfile, RespError> {
    TlsProfile::parse(raw).map_err(|e| RespError::config(e.to_string()))
}

/// Validate that a non-empty `sentinel_username` is paired with a non-empty `sentinel_password`.
pub fn validate_sentinel_credentials(
    sentinel_username: Option<&str>,
    sentinel_password: Option<&str>,
) -> Result<(), RespError> {
    if sentinel_username.is_some_and(|u| !u.is_empty())
        && sentinel_password.is_none_or(str::is_empty)
    {
        return Err(RespError::config(
            "sentinel_username requires sentinel_password to be configured",
        ));
    }
    Ok(())
}

/// Combine the `tls_profile` argument with an optional `tls_profile` URL query value and
/// reject [`TlsProfile::Strict`] on a connection that does not use TLS.
///
/// `Strict` in either place selects the strict profile, so a URL cannot relax an explicit
/// argument and an argument cannot relax a URL.
fn resolve_tls_profile(
    argument: TlsProfile,
    url_value: Option<TlsProfile>,
    tls_enabled: bool,
    tls_hint: &str,
) -> Result<TlsProfile, RespError> {
    let profile = if url_value == Some(TlsProfile::Strict) {
        TlsProfile::Strict
    } else {
        argument
    };
    if profile == TlsProfile::Strict && !tls_enabled {
        return Err(RespError::config(format!(
            "tls_profile `strict` requires a TLS connection; {tls_hint}"
        )));
    }
    Ok(profile)
}

/// Normalize and validate a Redis connection URL scheme (`redis://`, `rediss://`, `unix://`).
pub fn normalize_redis_url(raw: &str) -> Result<String, RespError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(RespError::config("Redis connection URL cannot be empty"));
    }

    let lower = trimmed.to_ascii_lowercase();
    if lower.starts_with("valkey://") || lower.starts_with("valkeys://") {
        return Err(RespError::config(
            "Valkey URLs ('valkey://', 'valkeys://') are not supported by vertebra.db.adapters.redis._native; install and use vertebra.db.adapters.valkey._native via vertebra-core[valkey].",
        ));
    }

    if lower.starts_with("memory://") {
        return Err(RespError::config(
            "In-memory scheme 'memory://' is not supported by vertebra.db.adapters.redis._native.",
        ));
    }

    if let Some(path_part) = trimmed.strip_prefix("unix://") {
        return Ok(format!("redis+unix:///{path_part}"));
    }

    if let Some(path_part) = trimmed.strip_prefix("unix:") {
        return Ok(format!("redis+unix:///{path_part}"));
    }

    if trimmed.starts_with("redis+unix://") || trimmed.starts_with("redis+unix:") {
        return Ok(trimmed.to_string());
    }

    if trimmed.starts_with("redis://") || trimmed.starts_with("rediss://") {
        return Ok(trimmed.to_string());
    }

    Err(RespError::config(format!(
        "Unsupported Redis URL scheme in '{trimmed}'; expected redis://, rediss://, or unix://"
    )))
}

impl RespConfig {
    /// Build a [`RespConfig`] purely in Rust from a Valkey URL without Python objects.
    pub fn from_url_str(url_str: &str) -> Result<Self, RespError> {
        Self::build(
            Some(url_str.to_string()),
            "127.0.0.1".to_string(),
            6379,
            0,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            false,
            TlsProfile::Compatible,
            None,
            1,
            16,
            5000,
            5000,
            8,
            false,
            Vec::new(),
            false,
            None,
            Vec::new(),
            None,
            None,
            false,
            Vec::new(),
            4096,
            None,
            None,
            false,
            None,
            true,
            true,
        )
    }

    /// Build a validated Valkey [`RespConfig`].
    pub fn build(
        url: Option<String>,
        host: String,
        port: u16,
        db: u16,
        username: Option<String>,
        password: Option<String>,
        tls: Option<bool>,
        tls_ca_pem: Option<String>,
        tls_cert_pem: Option<String>,
        tls_key_pem: Option<String>,
        tls_server_name: Option<String>,
        tls_insecure: bool,
        tls_profile: TlsProfile,
        unix_socket_path: Option<String>,
        pool_min_size: usize,
        pool_max_size: usize,
        connect_timeout_ms: u64,
        command_timeout_ms: u64,
        max_redirections: usize,
        cluster_enabled: bool,
        cluster_nodes: Vec<String>,
        read_from_replicas: bool,
        sentinel_service_name: Option<String>,
        sentinel_nodes: Vec<String>,
        sentinel_username: Option<String>,
        sentinel_password: Option<String>,
        client_tracking_enabled: bool,
        client_tracking_prefixes: Vec<String>,
        client_tracking_capacity: usize,
        client_tracking_ttl_ms: Option<u64>,
        client_name: Option<String>,
        enable_gcp_memorystore_iam: bool,
        gcp_auth: Option<GcpAuthSource>,
        protocol_resp3: bool,
        enable_capa_redirect: bool,
    ) -> Result<Self, RespError> {
        ensure_rustls_provider();

        let mut parsed_host = host;
        let mut parsed_port = port;
        let mut parsed_db = db;
        let mut parsed_user = username;
        let mut parsed_pass = password;
        let mut parsed_tls = tls.unwrap_or(false);
        let mut parsed_unix = unix_socket_path;
        let mut parsed_connect_ms = connect_timeout_ms;
        let mut parsed_command_ms = command_timeout_ms;
        let mut parsed_client_name = client_name;
        let mut url_tls_profile = None;

        if let Some(raw_url) = url {
            let trimmed = raw_url.trim();
            if trimmed.is_empty() {
                return Err(RespError::config("Valkey connection URL cannot be empty"));
            }
            let parsed = Url::parse(trimmed)
                .map_err(|e| RespError::config(format!("Invalid Valkey URL '{trimmed}': {e}")))?;
            match parsed.scheme() {
                "valkey" => {
                    parsed_tls = tls == Some(true);
                    let uhost = parsed.host_str().unwrap_or_default().trim();
                    if uhost.is_empty() {
                        return Err(RespError::config(format!(
                            "Hostless Valkey URL is invalid: '{trimmed}'"
                        )));
                    }
                    parsed_host = uhost
                        .trim_start_matches('[')
                        .trim_end_matches(']')
                        .to_string();
                    parsed_port = parsed.port().unwrap_or(6379);
                    parsed_unix = None;
                }
                "valkeys" => {
                    if tls == Some(false) {
                        return Err(RespError::config("valkeys:// scheme requires TLS enabled"));
                    }
                    parsed_tls = true;
                    let uhost = parsed.host_str().unwrap_or_default().trim();
                    if uhost.is_empty() {
                        return Err(RespError::config(format!(
                            "Hostless Valkey URL is invalid: '{trimmed}'"
                        )));
                    }
                    parsed_host = uhost
                        .trim_start_matches('[')
                        .trim_end_matches(']')
                        .to_string();
                    parsed_port = parsed.port().unwrap_or(6379);
                    parsed_unix = None;
                }
                "unix" => {
                    if tls == Some(true) {
                        return Err(RespError::config("unix:// transport does not support TLS"));
                    }
                    parsed_tls = false;
                    let sock_path = parsed.path().trim();
                    if sock_path.is_empty() || sock_path == "/" {
                        return Err(RespError::config(format!(
                            "unix:// URL must specify a socket filesystem path: '{trimmed}'"
                        )));
                    }
                    parsed_unix = Some(sock_path.to_string());
                    parsed_host = "localhost".to_string();
                    parsed_port = 0;
                }
                other => {
                    return Err(RespError::config(format!(
                        "Unsupported Valkey URL scheme '{other}://'; expected 'valkey://', 'valkeys://', or 'unix://'"
                    )));
                }
            }

            if !parsed.username().is_empty() {
                parsed_user = Some(percent_decode(parsed.username()));
            }
            if let Some(p) = parsed.password() {
                parsed_pass = Some(percent_decode(p));
            }

            if parsed.scheme() != "unix" {
                let path_trimmed = parsed.path().trim_matches('/');
                if !path_trimmed.is_empty() {
                    parsed_db = path_trimmed.parse::<u16>().map_err(|_| {
                        RespError::config(format!(
                            "Invalid database index '{path_trimmed}' in Valkey URL"
                        ))
                    })?;
                }
            }

            for (k, v) in parsed.query_pairs() {
                match k.as_ref() {
                    "db" => {
                        parsed_db = v.parse::<u16>().map_err(|_| {
                            RespError::config(format!("Invalid db query value '{v}'"))
                        })?;
                    }
                    "connect_timeout_ms" => {
                        parsed_connect_ms = v.parse::<u64>().map_err(|_| {
                            RespError::config(format!("Invalid connect_timeout_ms '{v}'"))
                        })?;
                    }
                    "command_timeout_ms" | "timeout_ms" => {
                        parsed_command_ms = v.parse::<u64>().map_err(|_| {
                            RespError::config(format!("Invalid command_timeout_ms '{v}'"))
                        })?;
                    }
                    "client_name" if !v.is_empty() => {
                        parsed_client_name = Some(v.into_owned());
                    }
                    "tls_profile" => url_tls_profile = Some(parse_tls_profile(&v)?),
                    _ => {}
                }
            }
        } else if parsed_unix.is_none()
            && sentinel_nodes.is_empty()
            && cluster_nodes.is_empty()
            && parsed_host.trim().is_empty()
        {
            return Err(RespError::config(
                "Valkey host cannot be empty unless unix_socket_path, cluster_nodes, or sentinel_nodes is set",
            ));
        }

        if let Some(ref sock) = parsed_unix {
            if sock.trim().is_empty() {
                return Err(RespError::config("unix_socket_path cannot be empty"));
            }
            if cluster_enabled {
                return Err(RespError::config(
                    "Valkey Cluster mode cannot be combined with unix:// socket transport",
                ));
            }
        } else if sentinel_nodes.is_empty() && parsed_port == 0 && cluster_nodes.is_empty() {
            return Err(RespError::config("Valkey port must be 1..=65535"));
        }

        if !sentinel_nodes.is_empty()
            && sentinel_service_name
                .as_deref()
                .map(str::trim)
                .unwrap_or("")
                .is_empty()
        {
            return Err(RespError::config(
                "sentinel_service_name is required when sentinel_nodes is provided",
            ));
        }
        validate_sentinel_credentials(sentinel_username.as_deref(), sentinel_password.as_deref())?;

        if pool_max_size == 0 {
            return Err(RespError::config("pool_max_size must be at least 1"));
        }
        if pool_min_size > pool_max_size {
            return Err(RespError::config(format!(
                "pool_min_size ({pool_min_size}) cannot exceed pool_max_size ({pool_max_size})"
            )));
        }
        if parsed_connect_ms == 0 || parsed_command_ms == 0 {
            return Err(RespError::config(
                "connect_timeout_ms and command_timeout_ms must be greater than 0",
            ));
        }

        if tls_cert_pem.is_some() ^ tls_key_pem.is_some() {
            return Err(RespError::config(
                "Both tls_cert_pem and tls_key_pem must be provided together for mTLS",
            ));
        }

        let tls_profile = resolve_tls_profile(
            tls_profile,
            url_tls_profile,
            parsed_tls,
            "use a `valkeys://` URL or set `tls=True`",
        )?;

        let tls_config = if parsed_tls {
            Some(build_rustls_client_config(
                tls_profile,
                tls_ca_pem.as_deref(),
                tls_cert_pem.as_deref(),
                tls_key_pem.as_deref(),
                tls_insecure,
            )?)
        } else {
            None
        };

        let effective_gcp = if enable_gcp_memorystore_iam && gcp_auth.is_none() {
            GcpTokenCache::from_options(&HashMap::new(), &[])
                .map(|c| GcpAuthSource::Handle(SharedGcpTokenCacheHandle::from_arc(c)))
        } else {
            gcp_auth
        };

        let target = if let Some(ref sock) = parsed_unix {
            RespTarget::Unix {
                path: PathBuf::from(sock),
            }
        } else {
            RespTarget::Tcp {
                host: parsed_host.clone(),
                port: parsed_port,
            }
        };

        let url_redacted = format_redacted_url(
            &target,
            parsed_tls,
            "valkey",
            parsed_db,
            parsed_user.as_deref(),
            parsed_pass.is_some(),
        );

        Ok(Self {
            url_redacted,
            target,
            host: parsed_host,
            port: parsed_port,
            db: parsed_db,
            username: parsed_user,
            password: parsed_pass,
            tls: parsed_tls,
            tls_ca_pem,
            tls_cert_pem,
            tls_key_pem,
            tls_server_name,
            tls_insecure,
            tls_profile,
            tls_config,
            pool_min_size,
            pool_max_size,
            connect_timeout: Duration::from_millis(parsed_connect_ms),
            command_timeout: Duration::from_millis(parsed_command_ms),
            max_redirections,
            cluster_enabled,
            cluster_nodes,
            read_from_replicas,
            sentinel_service_name,
            sentinel_nodes,
            sentinel_username,
            sentinel_password,
            client_tracking_enabled,
            client_tracking_prefixes,
            client_tracking_capacity: client_tracking_capacity.max(1),
            client_tracking_ttl: client_tracking_ttl_ms.map(Duration::from_millis),
            client_name: parsed_client_name,
            enable_gcp_memorystore_iam,
            gcp_auth: effective_gcp,
            protocol_resp3,
            enable_capa_redirect,
            verify_sentinel_role: true,
            shared_pubsub_socket: false,
        })
    }

    /// Build a validated Redis [`RespConfig`] from Redis client parameters using default options.
    pub fn build_redis(
        raw_url: &str,
        username: Option<String>,
        password: Option<String>,
        client_name: String,
        protocol: u8,
        topology: RedisTopologyMode,
        sentinel_master_name: Option<String>,
        sentinel_nodes: Vec<(String, u16)>,
        cluster_nodes: Vec<(String, u16)>,
        max_redirections: usize,
        enable_client_side_caching: bool,
        client_tracking_prefixes: Vec<String>,
        client_cache_capacity: usize,
        client_cache_ttl_seconds: Option<f64>,
        enable_gcp_iam_auth: bool,
        gcp_auth: Option<GcpAuthSource>,
        max_connections: usize,
        tls_profile: TlsProfile,
    ) -> Result<Self, RespError> {
        Self::build_redis_with_options(
            raw_url,
            username,
            password,
            client_name,
            protocol,
            topology,
            sentinel_master_name,
            sentinel_nodes,
            cluster_nodes,
            max_redirections,
            enable_client_side_caching,
            client_tracking_prefixes,
            client_cache_capacity,
            client_cache_ttl_seconds,
            enable_gcp_iam_auth,
            gcp_auth,
            max_connections,
            tls_profile,
            RedisBuildOptions::default(),
        )
    }

    /// Build a validated Redis [`RespConfig`] with explicit timeout, TLS/mTLS, and Sentinel options.
    pub fn build_redis_with_options(
        raw_url: &str,
        username: Option<String>,
        password: Option<String>,
        client_name: String,
        protocol: u8,
        topology: RedisTopologyMode,
        sentinel_master_name: Option<String>,
        sentinel_nodes: Vec<(String, u16)>,
        cluster_nodes: Vec<(String, u16)>,
        max_redirections: usize,
        enable_client_side_caching: bool,
        client_tracking_prefixes: Vec<String>,
        client_cache_capacity: usize,
        client_cache_ttl_seconds: Option<f64>,
        enable_gcp_iam_auth: bool,
        gcp_auth: Option<GcpAuthSource>,
        max_connections: usize,
        tls_profile: TlsProfile,
        options: RedisBuildOptions,
    ) -> Result<Self, RespError> {
        ensure_rustls_provider();

        let connect_timeout_ms = options.connect_timeout_ms.unwrap_or(1500);
        let command_timeout_ms = options.command_timeout_ms.unwrap_or(2000);
        if connect_timeout_ms == 0 || command_timeout_ms == 0 {
            return Err(RespError::config(
                "connect_timeout_ms and command_timeout_ms must be greater than 0",
            ));
        }
        if options.tls_cert_pem.is_some() ^ options.tls_key_pem.is_some() {
            return Err(RespError::config(
                "Both tls_cert_pem and tls_key_pem must be provided together for mTLS",
            ));
        }
        if options.shared_pubsub_socket && protocol != 3 {
            return Err(RespError::config(
                "shared_pubsub_socket requires RESP3 (protocol=3)",
            ));
        }
        validate_sentinel_credentials(
            options.sentinel_username.as_deref(),
            options.sentinel_password.as_deref(),
        )?;

        let normalized = normalize_redis_url(raw_url)?;
        let is_unix = normalized.starts_with("redis+unix:");

        if is_unix && topology != RedisTopologyMode::Standalone {
            return Err(RespError::config(
                "Unix domain socket URLs cannot be used with cluster or sentinel topology.",
            ));
        }

        if topology == RedisTopologyMode::Sentinel
            && sentinel_master_name
                .as_deref()
                .map(str::trim)
                .unwrap_or("")
                .is_empty()
        {
            return Err(RespError::config(
                "sentinel_master_name is required when topology is 'sentinel'.",
            ));
        }

        let parsed_host: String;
        let parsed_port: u16;
        let mut parsed_db = 0u16;
        let mut url_user: Option<String> = None;
        let mut url_pass: Option<String> = None;
        let mut parsed_tls = false;
        let mut url_tls_profile = None;
        let target: RespTarget;

        if is_unix {
            let trimmed = raw_url.trim();
            let raw_path_and_query = trimmed
                .strip_prefix("redis+unix://")
                .or_else(|| trimmed.strip_prefix("redis+unix:"))
                .or_else(|| trimmed.strip_prefix("unix://"))
                .or_else(|| trimmed.strip_prefix("unix:"))
                .unwrap_or(trimmed);
            let (sock_part, query_part) = raw_path_and_query
                .split_once('?')
                .map_or((raw_path_and_query, ""), |(p, q)| (p, q));
            let sock_path = if sock_part.starts_with("//") {
                format!("/{}", sock_part.trim_start_matches('/'))
            } else if sock_part.starts_with('/') {
                sock_part.to_string()
            } else {
                format!("/{sock_part}")
            };
            if sock_path.trim().is_empty() || sock_path == "/" {
                return Err(RespError::config(format!(
                    "unix:// URL must specify a socket filesystem path: '{trimmed}'"
                )));
            }
            for pair in query_part.split('&') {
                let Some((k, v)) = pair.split_once('=') else {
                    continue;
                };
                if k == "db"
                    && let Ok(db_idx) = v.parse::<u16>()
                {
                    parsed_db = db_idx;
                } else if k == "tls_profile" {
                    url_tls_profile = Some(parse_tls_profile(v)?);
                }
            }
            parsed_host = "localhost".to_string();
            parsed_port = 0;
            target = RespTarget::Unix {
                path: PathBuf::from(sock_path),
            };
        } else {
            let parsed = Url::parse(&normalized)
                .map_err(|e| RespError::config(format!("Invalid Redis URL '{raw_url}': {e}")))?;
            parsed_tls = parsed.scheme() == "rediss";
            let uhost = parsed.host_str().unwrap_or_default().trim();
            if uhost.is_empty() {
                return Err(RespError::config(format!(
                    "Hostless Redis URL is invalid: '{raw_url}'"
                )));
            }
            parsed_host = uhost
                .trim_start_matches('[')
                .trim_end_matches(']')
                .to_string();
            parsed_port = parsed.port().unwrap_or(6379);
            if !parsed.username().is_empty() {
                url_user = Some(percent_decode(parsed.username()));
            }
            if let Some(p) = parsed.password() {
                url_pass = Some(percent_decode(p));
            }
            let path_trimmed = parsed.path().trim_matches('/');
            if !path_trimmed.is_empty() {
                parsed_db = path_trimmed.parse::<u16>().map_err(|_| {
                    RespError::config(format!(
                        "Invalid database index '{path_trimmed}' in Redis URL"
                    ))
                })?;
            }
            for (k, v) in parsed.query_pairs() {
                if k == "db"
                    && let Ok(db_idx) = v.parse::<u16>()
                {
                    parsed_db = db_idx;
                } else if k == "tls_profile" {
                    url_tls_profile = Some(parse_tls_profile(&v)?);
                }
            }
            target = RespTarget::Tcp {
                host: parsed_host.clone(),
                port: parsed_port,
            };
        }

        let effective_user = username.or(url_user);
        let effective_pass = password.or(url_pass);

        let tls_profile = resolve_tls_profile(
            tls_profile,
            url_tls_profile,
            parsed_tls,
            "use a `rediss://` URL",
        )?;

        let tls_config = if parsed_tls {
            Some(build_rustls_client_config(
                tls_profile,
                options.tls_ca_pem.as_deref(),
                options.tls_cert_pem.as_deref(),
                options.tls_key_pem.as_deref(),
                options.tls_insecure,
            )?)
        } else {
            None
        };

        let effective_gcp = if enable_gcp_iam_auth && gcp_auth.is_none() {
            GcpTokenCache::from_options(&HashMap::new(), &[])
                .map(|c| GcpAuthSource::Handle(SharedGcpTokenCacheHandle::from_arc(c)))
        } else {
            gcp_auth
        };

        let format_host_port = |(h, p): &(String, u16)| {
            if h.contains(':') && !h.starts_with('[') {
                format!("[{h}]:{p}")
            } else {
                format!("{h}:{p}")
            }
        };

        let cluster_enabled = topology == RedisTopologyMode::Cluster;
        let cluster_node_specs: Vec<String> = if cluster_enabled {
            if cluster_nodes.is_empty() {
                vec![format_host_port(&(parsed_host.clone(), parsed_port))]
            } else {
                cluster_nodes.iter().map(format_host_port).collect()
            }
        } else {
            Vec::new()
        };

        let sentinel_node_specs: Vec<String> = if topology == RedisTopologyMode::Sentinel {
            if sentinel_nodes.is_empty() {
                vec![format_host_port(&(parsed_host.clone(), parsed_port))]
            } else {
                sentinel_nodes.iter().map(format_host_port).collect()
            }
        } else {
            Vec::new()
        };

        let effective_sentinel_name = if topology == RedisTopologyMode::Sentinel {
            sentinel_master_name
        } else {
            None
        };

        let ttl = client_cache_ttl_seconds
            .filter(|s| s.is_finite() && *s > 0.0)
            .map(Duration::from_secs_f64);

        let url_redacted = format_redacted_url(
            &target,
            parsed_tls,
            "redis",
            parsed_db,
            effective_user.as_deref(),
            effective_pass.is_some(),
        );

        Ok(Self {
            url_redacted,
            target,
            host: parsed_host,
            port: parsed_port,
            db: parsed_db,
            username: effective_user,
            password: effective_pass,
            tls: parsed_tls,
            tls_ca_pem: options.tls_ca_pem,
            tls_cert_pem: options.tls_cert_pem,
            tls_key_pem: options.tls_key_pem,
            tls_server_name: options.tls_server_name,
            tls_insecure: options.tls_insecure,
            tls_profile,
            tls_config,
            pool_min_size: 1,
            pool_max_size: max_connections.max(1),
            connect_timeout: Duration::from_millis(connect_timeout_ms),
            command_timeout: Duration::from_millis(command_timeout_ms),
            max_redirections,
            cluster_enabled,
            cluster_nodes: cluster_node_specs,
            read_from_replicas: options.read_from_replicas,
            sentinel_service_name: effective_sentinel_name,
            sentinel_nodes: sentinel_node_specs,
            sentinel_username: options.sentinel_username,
            sentinel_password: options.sentinel_password,
            client_tracking_enabled: enable_client_side_caching,
            client_tracking_prefixes,
            client_tracking_capacity: client_cache_capacity.max(1),
            client_tracking_ttl: ttl,
            client_name: if client_name.is_empty() {
                None
            } else {
                Some(client_name)
            },
            enable_gcp_memorystore_iam: enable_gcp_iam_auth,
            gcp_auth: effective_gcp,
            protocol_resp3: protocol == 3,
            enable_capa_redirect: options.enable_capa_redirect,
            verify_sentinel_role: options.verify_sentinel_role,
            shared_pubsub_socket: options.shared_pubsub_socket,
        })
    }

    /// Enable or disable RESP3 shared-socket Pub/Sub multiplexing on this configuration.
    pub fn with_shared_pubsub_socket(mut self, enabled: bool) -> Result<Self, RespError> {
        if enabled && !self.protocol_resp3 {
            return Err(RespError::config(
                "shared_pubsub_socket requires RESP3 (protocol_resp3=true)",
            ));
        }
        self.shared_pubsub_socket = enabled;
        Ok(self)
    }

    /// Resolve `(username, password, token_generation)` for an outgoing `HELLO`/`AUTH`.
    pub async fn resolve_auth(
        &self,
        invalidate_generation: Option<u64>,
    ) -> Result<(Option<String>, Option<String>, Option<u64>), RespError> {
        if !self.enable_gcp_memorystore_iam {
            return Ok((self.username.clone(), self.password.clone(), None));
        }

        let auth_source = self.gcp_auth.as_ref().ok_or_else(|| {
            RespError::gcp_auth(
                "enable_gcp_memorystore_iam is enabled without a GCP IAM token provider",
                false,
            )
        })?;

        let effective_user = self
            .username
            .clone()
            .unwrap_or_else(|| "default".to_string());

        match auth_source {
            GcpAuthSource::Handle(handle) => {
                if let Some(gen_id) = invalidate_generation {
                    handle.invalidate(gen_id);
                }
                let snap = handle
                    .get_or_refresh_with_force(invalidate_generation.is_some())
                    .await
                    .map_err(|e| {
                        RespError::gcp_auth(format!("GCP Memorystore IAM token error: {e}"), true)
                    })?;
                Ok((
                    Some(effective_user),
                    Some(snap.access_token.clone()),
                    Some(snap.generation),
                ))
            }
            #[cfg(feature = "pyo3")]
            GcpAuthSource::PythonCallable(provider) => {
                let (token, gen_id) = provider.resolve_cached(invalidate_generation)?;
                Ok((Some(effective_user), Some(token), Some(gen_id)))
            }
        }
    }

    /// Ensure any Python `token_provider` is resolved on the caller's Python thread before `py.detach`.
    #[cfg(feature = "pyo3")]
    pub fn ensure_python_token_sync(
        &self,
        py: Python<'_>,
        force_refresh: bool,
    ) -> Result<(), RespError> {
        if !self.enable_gcp_memorystore_iam {
            return Ok(());
        }
        if let Some(GcpAuthSource::PythonCallable(ref provider)) = self.gcp_auth {
            provider.ensure_token_sync(py, force_refresh)?;
        }
        Ok(())
    }

    /// Prime or schedule any Python `token_provider` on the caller's Python thread before spawning a Tokio task.
    #[cfg(feature = "pyo3")]
    pub fn prepare_python_token_async(
        &self,
        py: Python<'_>,
        force_refresh: bool,
    ) -> Result<Option<PendingPythonTokenRx>, RespError> {
        if !self.enable_gcp_memorystore_iam {
            return Ok(None);
        }
        match self.gcp_auth {
            Some(GcpAuthSource::PythonCallable(ref provider)) => {
                provider.prepare_token_async(py, force_refresh)
            }
            _ => Ok(None),
        }
    }
}

fn percent_decode(input: &str) -> String {
    percent_decode_bytes(input.as_bytes())
}

fn percent_decode_bytes(bytes: &[u8]) -> String {
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(hi), Some(lo)) = (hex_val(bytes[i + 1]), hex_val(bytes[i + 2]))
        {
            out.push((hi << 4) | lo);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

fn hex_val(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

fn format_redacted_url(
    target: &RespTarget,
    tls: bool,
    scheme_base: &str,
    db: u16,
    username: Option<&str>,
    has_password: bool,
) -> String {
    match target {
        RespTarget::Unix { path } => format!("unix://{}?db={db}", path.display()),
        RespTarget::Tcp { host, port } => {
            let scheme = if tls {
                format!("{scheme_base}s")
            } else {
                scheme_base.to_string()
            };
            let auth = match (username, has_password) {
                (Some(u), true) => format!("{u}:***@"),
                (None, true) => ":***@".to_string(),
                (Some(u), false) => format!("{u}@"),
                (None, false) => String::new(),
            };
            format!("{scheme}://{auth}{host}:{port}/{db}")
        }
    }
}

/// Build a Rustls `ClientConfig` with WebPKI roots, optional custom CA bundle, and optional mTLS identity.
///
/// `profile` selects the protocol versions and key exchange groups for both the verified and
/// the `insecure` configuration.
pub fn build_rustls_client_config(
    profile: TlsProfile,
    ca_pem: Option<&str>,
    client_cert_pem: Option<&str>,
    client_key_pem: Option<&str>,
    insecure: bool,
) -> Result<Arc<ClientConfig>, RespError> {
    ensure_rustls_provider();

    let cert_pair = match (client_cert_pem, client_key_pem) {
        (Some(cert_str), Some(key_str)) => {
            let mut cert_reader = Cursor::new(cert_str.as_bytes());
            let certs: Vec<CertificateDer<'static>> = rustls_pemfile::certs(&mut cert_reader)
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| {
                    RespError::config(format!("Invalid mTLS client certificate PEM: {e}"))
                })?;
            if certs.is_empty() {
                return Err(RespError::config(
                    "mTLS tls_cert_pem contained no certificates",
                ));
            }
            let mut key_reader = Cursor::new(key_str.as_bytes());
            let key: PrivateKeyDer<'static> = rustls_pemfile::private_key(&mut key_reader)
                .map_err(|e| {
                    RespError::config(format!("Invalid mTLS client private key PEM: {e}"))
                })?
                .ok_or_else(|| RespError::config("mTLS tls_key_pem contained no private key"))?;
            Some((certs, key))
        }
        (None, None) => None,
        _ => {
            return Err(RespError::config(
                "Both tls_cert_pem and tls_key_pem are required for mTLS",
            ));
        }
    };

    let provider = Arc::new(profile.crypto_provider());
    let builder = ClientConfig::builder_with_provider(Arc::clone(&provider))
        .with_protocol_versions(profile.protocol_versions())
        .map_err(|e| RespError::config(format!("Invalid TLS profile configuration: {e}")))?;

    if insecure {
        let builder = builder
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(InsecureServerCertVerifier(provider)));
        let cfg = match cert_pair {
            Some((certs, key)) => builder
                .with_client_auth_cert(certs, key)
                .map_err(|e| RespError::config(format!("Invalid mTLS client credentials: {e}")))?,
            None => builder.with_no_client_auth(),
        };
        return Ok(Arc::new(cfg));
    }

    let mut roots = RootCertStore::empty();
    let _ =
        roots.add_parsable_certificates(webpki_root_certs::TLS_SERVER_ROOT_CERTS.iter().cloned());
    if let Some(ca_str) = ca_pem {
        let mut ca_reader = Cursor::new(ca_str.as_bytes());
        let custom_certs: Vec<CertificateDer<'static>> = rustls_pemfile::certs(&mut ca_reader)
            .collect::<Result<Vec<_>, _>>()
            .map_err(|e| RespError::config(format!("Invalid tls_ca_pem certificate: {e}")))?;
        if custom_certs.is_empty() {
            return Err(RespError::config("tls_ca_pem contained no certificates"));
        }
        for cert in custom_certs {
            roots
                .add(cert)
                .map_err(|e| RespError::config(format!("Invalid CA certificate: {e}")))?;
        }
    }

    let builder = builder.with_root_certificates(roots);
    let cfg = match cert_pair {
        Some((certs, key)) => builder
            .with_client_auth_cert(certs, key)
            .map_err(|e| RespError::config(format!("Invalid mTLS client credentials: {e}")))?,
        None => builder.with_no_client_auth(),
    };
    Ok(Arc::new(cfg))
}

/// Extract a [`GcpAuthSource`] from a `GcpTokenCache`, `PyCapsule`, or Python callable.
#[cfg(feature = "pyo3")]
pub fn extract_gcp_auth_source(
    py: Python<'_>,
    provider_obj: &Bound<'_, PyAny>,
) -> Result<GcpAuthSource, RespError> {
    if let Ok(capsule) = provider_obj.cast::<PyCapsule>() {
        return extract_capsule(capsule);
    }
    if provider_obj.hasattr("_capsule").unwrap_or(false) {
        let cap_obj = provider_obj.call_method0("_capsule").map_err(|e| {
            RespError::config(format!(
                "Failed to inspect _capsule() on token_provider: {e}"
            ))
        })?;
        let capsule = cap_obj.cast::<PyCapsule>().map_err(|_| {
            RespError::config("token_provider._capsule() did not return a PyCapsule")
        })?;
        return extract_capsule(capsule);
    }
    if provider_obj.is_callable() {
        return Ok(GcpAuthSource::PythonCallable(PythonTokenProvider::new(
            provider_obj.clone().unbind(),
        )));
    }
    let _ = py;
    Err(RespError::config(
        "token_provider must be a GcpTokenCache, GcpTokenCacheCapsule PyCapsule, or callable",
    ))
}

/// Extract a [`GcpAuthSource::Handle`] strictly from a `GcpTokenCache` `PyCapsule`.
#[cfg(feature = "pyo3")]
pub fn extract_token_cache_capsule(
    capsule_any: &Bound<'_, PyAny>,
) -> Result<GcpAuthSource, RespError> {
    let capsule = capsule_any.cast::<PyCapsule>().map_err(|_| {
        RespError::config("token_cache_capsule must be a valid GcpTokenCache PyCapsule")
    })?;
    extract_capsule(capsule)
}

#[cfg(feature = "pyo3")]
fn extract_capsule(capsule: &Bound<'_, PyCapsule>) -> Result<GcpAuthSource, RespError> {
    let expected_name = GCP_TOKEN_CACHE_CAPSULE_NAME;
    let ptr = capsule
        .pointer_checked(Some(expected_name))
        .map_err(|e| RespError::config(format!("Invalid GcpTokenCacheCapsule: {e}")))?;
    // SAFETY: `ptr` was validated against `GCP_TOKEN_CACHE_CAPSULE_NAME` and points to a
    // `#[repr(C)] GcpTokenCacheCapsule` owned by the Python capsule.
    let handle = unsafe {
        SharedGcpTokenCacheHandle::from_capsule_ptr(ptr.as_ptr().cast::<GcpTokenCacheCapsule>())
    }
    .map_err(|e| RespError::config(format!("Invalid GcpTokenCacheCapsule: {e}")))?;
    Ok(GcpAuthSource::Handle(handle))
}

#[cfg(test)]
mod tests {
    use rcgen::{CertificateParams, KeyPair};
    use rustls::crypto::aws_lc_rs::{default_provider, kx_group};
    use rustls::{
        ClientConnection, ConnectionCommon, NamedGroup, ProtocolVersion, ServerConfig,
        ServerConnection, SideData,
    };

    use super::*;

    struct TestServer {
        ca_pem: String,
        certs: Vec<CertificateDer<'static>>,
        key_pem: String,
    }

    impl TestServer {
        fn generate() -> Self {
            let params = CertificateParams::new(vec!["localhost".to_string()]).unwrap();
            let key = KeyPair::generate().unwrap();
            let cert = params.self_signed(&key).unwrap();
            Self {
                ca_pem: cert.pem(),
                certs: vec![cert.der().clone()],
                key_pem: key.serialize_pem(),
            }
        }

        fn config(
            &self,
            versions: &[&'static rustls::SupportedProtocolVersion],
            kx_groups: Vec<&'static dyn rustls::crypto::SupportedKxGroup>,
        ) -> Arc<ServerConfig> {
            let mut provider = default_provider();
            provider.kx_groups = kx_groups;
            let key = rustls_pemfile::private_key(&mut Cursor::new(self.key_pem.as_bytes()))
                .unwrap()
                .unwrap();
            Arc::new(
                ServerConfig::builder_with_provider(Arc::new(provider))
                    .with_protocol_versions(versions)
                    .unwrap()
                    .with_no_client_auth()
                    .with_single_cert(self.certs.clone(), key)
                    .unwrap(),
            )
        }

        fn default_config(&self) -> Arc<ServerConfig> {
            self.config(rustls::DEFAULT_VERSIONS, default_provider().kx_groups)
        }
    }

    fn pump<A: SideData, B: SideData>(
        from: &mut ConnectionCommon<A>,
        to: &mut ConnectionCommon<B>,
    ) -> Result<(), rustls::Error> {
        let mut wire = Vec::new();
        while from.wants_write() {
            from.write_tls(&mut wire).unwrap();
        }
        let mut remaining = wire.as_slice();
        while !remaining.is_empty() {
            to.read_tls(&mut remaining).unwrap();
            to.process_new_packets()?;
        }
        Ok(())
    }

    fn handshake(
        client_cfg: Arc<ClientConfig>,
        server_cfg: Arc<ServerConfig>,
    ) -> Result<(Option<ProtocolVersion>, Option<NamedGroup>), rustls::Error> {
        let mut client =
            ClientConnection::new(client_cfg, ServerName::try_from("localhost").unwrap())?;
        let mut server = ServerConnection::new(server_cfg)?;
        for _ in 0..8 {
            if !client.is_handshaking() && !server.is_handshaking() {
                break;
            }
            pump(&mut client, &mut server)?;
            pump(&mut server, &mut client)?;
        }
        assert!(!client.is_handshaking() && !server.is_handshaking());
        Ok((
            client.protocol_version(),
            client
                .negotiated_key_exchange_group()
                .map(|group| group.name()),
        ))
    }

    fn client_config(
        profile: TlsProfile,
        server: &TestServer,
        insecure: bool,
    ) -> Arc<ClientConfig> {
        let ca_pem = (!insecure).then_some(server.ca_pem.as_str());
        build_rustls_client_config(profile, ca_pem, None, None, insecure).unwrap()
    }

    fn group_names(cfg: &ClientConfig) -> Vec<NamedGroup> {
        cfg.crypto_provider()
            .kx_groups
            .iter()
            .map(|group| group.name())
            .collect()
    }

    #[test]
    fn strict_profile_limits_verified_and_insecure_configs_to_tls13_hybrid_then_p384() {
        let server = TestServer::generate();
        for insecure in [false, true] {
            let cfg = client_config(TlsProfile::Strict, &server, insecure);
            assert_eq!(
                group_names(&cfg),
                [
                    NamedGroup::X25519MLKEM768,
                    NamedGroup::secp384r1MLKEM1024,
                    NamedGroup::secp384r1,
                ],
                "insecure={insecure}"
            );
            assert_eq!(
                handshake(Arc::clone(&cfg), server.default_config()).unwrap(),
                (
                    Some(ProtocolVersion::TLSv1_3),
                    Some(NamedGroup::X25519MLKEM768)
                ),
                "insecure={insecure}"
            );
            assert_eq!(
                handshake(
                    Arc::clone(&cfg),
                    server.config(
                        &[&rustls::version::TLS13],
                        vec![kx_group::SECP384R1MLKEM1024],
                    ),
                )
                .unwrap(),
                (
                    Some(ProtocolVersion::TLSv1_3),
                    Some(NamedGroup::secp384r1MLKEM1024),
                ),
                "insecure={insecure}"
            );
            assert_eq!(
                handshake(
                    Arc::clone(&cfg),
                    server.config(&[&rustls::version::TLS13], vec![kx_group::SECP384R1]),
                )
                .unwrap(),
                (Some(ProtocolVersion::TLSv1_3), Some(NamedGroup::secp384r1)),
                "insecure={insecure}"
            );
            assert!(
                handshake(
                    Arc::clone(&cfg),
                    server.config(&[&rustls::version::TLS12], default_provider().kx_groups),
                )
                .is_err(),
                "insecure={insecure}"
            );
            assert!(
                handshake(
                    cfg,
                    server.config(&[&rustls::version::TLS13], vec![kx_group::X25519]),
                )
                .is_err(),
                "insecure={insecure}"
            );
        }
    }

    #[test]
    fn compatible_profile_keeps_library_defaults_in_verified_and_insecure_configs() {
        let server = TestServer::generate();
        let default_groups: Vec<NamedGroup> = default_provider()
            .kx_groups
            .iter()
            .map(|group| group.name())
            .collect();
        for insecure in [false, true] {
            let cfg = client_config(TlsProfile::Compatible, &server, insecure);
            assert_eq!(group_names(&cfg), default_groups, "insecure={insecure}");
            let (version, _) = handshake(
                Arc::clone(&cfg),
                server.config(&[&rustls::version::TLS12], default_provider().kx_groups),
            )
            .unwrap();
            assert_eq!(
                version,
                Some(ProtocolVersion::TLSv1_2),
                "insecure={insecure}"
            );
            assert_eq!(
                handshake(
                    cfg,
                    server.config(&[&rustls::version::TLS13], vec![kx_group::X25519]),
                )
                .unwrap(),
                (Some(ProtocolVersion::TLSv1_3), Some(NamedGroup::X25519)),
                "insecure={insecure}"
            );
        }
    }

    fn build_valkey(
        url: &str,
        tls: Option<bool>,
        profile: TlsProfile,
    ) -> Result<RespConfig, RespError> {
        RespConfig::build(
            Some(url.to_string()),
            "127.0.0.1".to_string(),
            6379,
            0,
            None,
            None,
            tls,
            None,
            None,
            None,
            None,
            false,
            profile,
            None,
            1,
            16,
            5000,
            5000,
            8,
            false,
            Vec::new(),
            false,
            None,
            Vec::new(),
            None,
            None,
            false,
            Vec::new(),
            4096,
            None,
            None,
            false,
            None,
            true,
            true,
        )
    }

    fn build_redis(url: &str, profile: TlsProfile) -> Result<RespConfig, RespError> {
        RespConfig::build_redis(
            url,
            None,
            None,
            "vertebra-test".to_string(),
            3,
            RedisTopologyMode::Standalone,
            None,
            Vec::new(),
            Vec::new(),
            8,
            false,
            Vec::new(),
            4096,
            None,
            false,
            None,
            4,
            profile,
        )
    }

    #[test]
    fn valkey_config_carries_the_profile_and_rejects_strict_without_tls() {
        let default_cfg = RespConfig::from_url_str("valkeys://cache.internal/0").unwrap();
        assert_eq!(default_cfg.tls_profile, TlsProfile::Compatible);

        for cfg in [
            build_valkey("valkeys://cache.internal/0", None, TlsProfile::Strict).unwrap(),
            build_valkey("valkey://cache.internal/0", Some(true), TlsProfile::Strict).unwrap(),
            build_valkey(
                "valkeys://cache.internal/0?tls_profile=strict",
                None,
                TlsProfile::Compatible,
            )
            .unwrap(),
            RespConfig::from_url_str("valkeys://cache.internal/0?tls_profile=Strict").unwrap(),
        ] {
            assert_eq!(cfg.tls_profile, TlsProfile::Strict);
            assert_eq!(
                group_names(cfg.tls_config.as_deref().unwrap()),
                [
                    NamedGroup::X25519MLKEM768,
                    NamedGroup::secp384r1MLKEM1024,
                    NamedGroup::secp384r1,
                ]
            );
        }

        let kept_strict = build_valkey(
            "valkeys://cache.internal/0?tls_profile=compatible",
            None,
            TlsProfile::Strict,
        )
        .unwrap();
        assert_eq!(kept_strict.tls_profile, TlsProfile::Strict);

        for (url, tls, profile) in [
            ("valkey://cache.internal/0", None, TlsProfile::Strict),
            ("valkey://cache.internal/0", Some(false), TlsProfile::Strict),
            ("unix:///var/run/valkey.sock", None, TlsProfile::Strict),
            (
                "valkey://cache.internal/0?tls_profile=strict",
                None,
                TlsProfile::Compatible,
            ),
        ] {
            let message = build_valkey(url, tls, profile).unwrap_err().to_string();
            assert!(message.contains("tls_profile `strict`"), "{message}");
            assert!(message.contains("valkeys://"), "{message}");
            assert!(message.contains("tls=True"), "{message}");
        }

        let message = RespConfig::from_url_str("valkeys://cache.internal/0?tls_profile=modern")
            .unwrap_err()
            .to_string();
        assert!(message.contains("`compatible`"), "{message}");
        assert!(message.contains("`strict`"), "{message}");
    }

    #[test]
    fn redis_config_carries_the_profile_and_rejects_strict_without_tls() {
        let default_cfg = build_redis("rediss://cache.internal/0", TlsProfile::Compatible).unwrap();
        assert_eq!(default_cfg.tls_profile, TlsProfile::Compatible);

        for cfg in [
            build_redis("rediss://cache.internal/0", TlsProfile::Strict).unwrap(),
            build_redis(
                "rediss://cache.internal/0?tls_profile=strict",
                TlsProfile::Compatible,
            )
            .unwrap(),
        ] {
            assert_eq!(cfg.tls_profile, TlsProfile::Strict);
            assert_eq!(
                group_names(cfg.tls_config.as_deref().unwrap()),
                [
                    NamedGroup::X25519MLKEM768,
                    NamedGroup::secp384r1MLKEM1024,
                    NamedGroup::secp384r1,
                ]
            );
        }

        for (url, profile) in [
            ("redis://cache.internal/0", TlsProfile::Strict),
            ("unix:///var/run/redis.sock", TlsProfile::Strict),
            (
                "redis://cache.internal/0?tls_profile=strict",
                TlsProfile::Compatible,
            ),
            (
                "unix:///var/run/redis.sock?tls_profile=strict",
                TlsProfile::Compatible,
            ),
        ] {
            let message = build_redis(url, profile).unwrap_err().to_string();
            assert!(message.contains("tls_profile `strict`"), "{message}");
            assert!(message.contains("rediss://"), "{message}");
        }

        let message = build_redis(
            "rediss://cache.internal/0?tls_profile=modern",
            TlsProfile::Compatible,
        )
        .unwrap_err()
        .to_string();
        assert!(message.contains("`compatible`"), "{message}");
        assert!(message.contains("`strict`"), "{message}");

        assert_eq!(parse_tls_profile(" STRICT ").unwrap(), TlsProfile::Strict);
    }

    #[test]
    fn insecure_verifier_delegates_handshake_signature_verification() {
        let server = TestServer::generate();
        let key = rustls_pemfile::private_key(&mut Cursor::new(server.key_pem.as_bytes()))
            .unwrap()
            .unwrap();
        let provider = Arc::new(TlsProfile::Compatible.crypto_provider());
        let signing_key = provider.key_provider.load_private_key(key).unwrap();
        let verifier = InsecureServerCertVerifier(Arc::clone(&provider));
        let signer = signing_key
            .choose_scheme(&verifier.supported_verify_schemes())
            .expect("compatible signature scheme");
        let sig = signer.sign(b"handshake-transcript").unwrap();
        let mut encoded = Vec::with_capacity(4 + sig.len());
        encoded.extend_from_slice(&u16::from(signer.scheme()).to_be_bytes());
        encoded.extend_from_slice(&(sig.len() as u16).to_be_bytes());
        encoded.extend_from_slice(&sig);
        let mut reader = rustls::internal::msgs::codec::Reader::init(&encoded);
        let dss =
            <DigitallySignedStruct as rustls::internal::msgs::codec::Codec<'_>>::read(&mut reader)
                .unwrap();

        assert!(
            verifier
                .verify_server_cert(
                    &server.certs[0],
                    &[],
                    &ServerName::try_from("wrong-host.invalid").unwrap(),
                    &[],
                    UnixTime::now(),
                )
                .is_ok()
        );
        assert!(
            verifier
                .verify_tls12_signature(b"handshake-transcript", &server.certs[0], &dss)
                .is_ok()
        );
        assert!(matches!(
            verifier.verify_tls12_signature(b"tampered", &server.certs[0], &dss),
            Err(rustls::Error::InvalidCertificate(
                rustls::CertificateError::BadSignature
            ))
        ));
        assert!(
            verifier
                .verify_tls13_signature(b"handshake-transcript", &server.certs[0], &dss)
                .is_ok()
        );
        assert!(matches!(
            verifier.verify_tls13_signature(b"tampered", &server.certs[0], &dss),
            Err(rustls::Error::InvalidCertificate(
                rustls::CertificateError::BadSignature
            ))
        ));
    }

    #[test]
    fn build_redis_with_options_forwards_all_options_and_validates_inputs() {
        let server = TestServer::generate();
        let cfg = RespConfig::build_redis_with_options(
            "rediss://cache.internal:6380/2",
            Some("app".to_string()),
            Some("secret".to_string()),
            "vertebra-test".to_string(),
            3,
            RedisTopologyMode::Sentinel,
            Some("mymaster".to_string()),
            vec![("127.0.0.1".to_string(), 26379)],
            Vec::new(),
            5,
            false,
            Vec::new(),
            1024,
            None,
            false,
            None,
            8,
            TlsProfile::Compatible,
            RedisBuildOptions {
                connect_timeout_ms: Some(250),
                command_timeout_ms: Some(750),
                tls_ca_pem: Some(server.ca_pem.clone()),
                tls_cert_pem: Some(server.ca_pem.clone()),
                tls_key_pem: Some(server.key_pem.clone()),
                tls_server_name: Some("override.internal".to_string()),
                tls_insecure: true,
                sentinel_username: Some("suser".to_string()),
                sentinel_password: Some("spass".to_string()),
                verify_sentinel_role: true,
                shared_pubsub_socket: true,
                read_from_replicas: true,
                enable_capa_redirect: true,
            },
        )
        .unwrap();

        assert_eq!(cfg.connect_timeout, Duration::from_millis(250));
        assert_eq!(cfg.command_timeout, Duration::from_millis(750));
        assert_eq!(cfg.tls_ca_pem.as_deref(), Some(server.ca_pem.as_str()));
        assert_eq!(cfg.tls_cert_pem.as_deref(), Some(server.ca_pem.as_str()));
        assert_eq!(cfg.tls_key_pem.as_deref(), Some(server.key_pem.as_str()));
        assert_eq!(cfg.tls_server_name.as_deref(), Some("override.internal"));
        assert!(cfg.tls_insecure);
        assert!(cfg.tls_config.is_some());
        assert_eq!(cfg.sentinel_username.as_deref(), Some("suser"));
        assert_eq!(cfg.sentinel_password.as_deref(), Some("spass"));
        assert!(cfg.verify_sentinel_role);
        assert!(cfg.shared_pubsub_socket);
        assert!(cfg.read_from_replicas);
        assert!(cfg.enable_capa_redirect);

        let resp2_shared_err = RespConfig::build_redis_with_options(
            "redis://127.0.0.1:6379/0",
            None,
            None,
            "vertebra-test".to_string(),
            2,
            RedisTopologyMode::Standalone,
            None,
            Vec::new(),
            Vec::new(),
            5,
            false,
            Vec::new(),
            1024,
            None,
            false,
            None,
            4,
            TlsProfile::Compatible,
            RedisBuildOptions {
                shared_pubsub_socket: true,
                ..RedisBuildOptions::default()
            },
        )
        .unwrap_err();
        assert_eq!(
            resp2_shared_err.kind,
            crate::error::RespErrorKind::ImproperConfiguration
        );

        let zero_timeout_err = RespConfig::build_redis_with_options(
            "redis://127.0.0.1:6379/0",
            None,
            None,
            "vertebra-test".to_string(),
            3,
            RedisTopologyMode::Standalone,
            None,
            Vec::new(),
            Vec::new(),
            5,
            false,
            Vec::new(),
            1024,
            None,
            false,
            None,
            4,
            TlsProfile::Compatible,
            RedisBuildOptions {
                connect_timeout_ms: Some(0),
                ..RedisBuildOptions::default()
            },
        )
        .unwrap_err();
        assert_eq!(
            zero_timeout_err.kind,
            crate::error::RespErrorKind::ImproperConfiguration
        );

        let mismatched_mtls_err = RespConfig::build_redis_with_options(
            "rediss://127.0.0.1:6380/0",
            None,
            None,
            "vertebra-test".to_string(),
            3,
            RedisTopologyMode::Standalone,
            None,
            Vec::new(),
            Vec::new(),
            5,
            false,
            Vec::new(),
            1024,
            None,
            false,
            None,
            4,
            TlsProfile::Compatible,
            RedisBuildOptions {
                tls_cert_pem: Some(server.ca_pem),
                ..RedisBuildOptions::default()
            },
        )
        .unwrap_err();
        assert_eq!(
            mismatched_mtls_err.kind,
            crate::error::RespErrorKind::ImproperConfiguration
        );
    }

    #[test]
    fn sentinel_username_requires_non_empty_sentinel_password() {
        for bad_password in [None, Some("")] {
            let valkey_err = RespConfig::build(
                None,
                "127.0.0.1".to_string(),
                6379,
                0,
                None,
                None,
                None,
                None,
                None,
                None,
                None,
                false,
                TlsProfile::Compatible,
                None,
                1,
                16,
                5000,
                5000,
                8,
                false,
                Vec::new(),
                false,
                None,
                Vec::new(),
                Some("sentinel-user".to_string()),
                bad_password.map(str::to_string),
                false,
                Vec::new(),
                4096,
                None,
                None,
                false,
                None,
                true,
                true,
            )
            .unwrap_err();
            assert_eq!(
                valkey_err.kind,
                crate::error::RespErrorKind::ImproperConfiguration
            );
            assert!(
                valkey_err
                    .message
                    .contains("sentinel_username requires sentinel_password"),
                "{}",
                valkey_err.message
            );

            let redis_err = RespConfig::build_redis_with_options(
                "redis://127.0.0.1:6379/0",
                None,
                None,
                "vertebra-test".to_string(),
                3,
                RedisTopologyMode::Standalone,
                None,
                Vec::new(),
                Vec::new(),
                5,
                false,
                Vec::new(),
                1024,
                None,
                false,
                None,
                4,
                TlsProfile::Compatible,
                RedisBuildOptions {
                    sentinel_username: Some("sentinel-user".to_string()),
                    sentinel_password: bad_password.map(str::to_string),
                    ..RedisBuildOptions::default()
                },
            )
            .unwrap_err();
            assert_eq!(
                redis_err.kind,
                crate::error::RespErrorKind::ImproperConfiguration
            );
            assert!(
                redis_err
                    .message
                    .contains("sentinel_username requires sentinel_password"),
                "{}",
                redis_err.message
            );
        }

        for (user, pass) in [
            (None, Some("spass")),
            (Some(""), None),
            (Some("sentinel-user"), Some("spass")),
        ] {
            let cfg = RespConfig::build_redis_with_options(
                "redis://127.0.0.1:6379/0",
                None,
                None,
                "vertebra-test".to_string(),
                3,
                RedisTopologyMode::Standalone,
                None,
                Vec::new(),
                Vec::new(),
                5,
                false,
                Vec::new(),
                1024,
                None,
                false,
                None,
                4,
                TlsProfile::Compatible,
                RedisBuildOptions {
                    sentinel_username: user.map(str::to_string),
                    sentinel_password: pass.map(str::to_string),
                    ..RedisBuildOptions::default()
                },
            )
            .unwrap();
            assert_eq!(cfg.sentinel_username.as_deref(), user);
            assert_eq!(cfg.sentinel_password.as_deref(), pass);
        }
    }

    #[test]
    fn build_redis_with_options_forwards_replica_and_capa_redirect_independently() {
        let default_cfg = RespConfig::build_redis(
            "redis://127.0.0.1:6379/0",
            None,
            None,
            "vertebra-test".to_string(),
            3,
            RedisTopologyMode::Cluster,
            None,
            Vec::new(),
            vec![("127.0.0.1".to_string(), 6379)],
            7,
            false,
            Vec::new(),
            1024,
            None,
            false,
            None,
            4,
            TlsProfile::Compatible,
        )
        .unwrap();
        assert!(!default_cfg.read_from_replicas);
        assert!(!default_cfg.enable_capa_redirect);
        assert_eq!(default_cfg.max_redirections, 7);

        for (read_from_replicas, enable_capa_redirect) in
            [(false, false), (true, false), (false, true), (true, true)]
        {
            let cfg = RespConfig::build_redis_with_options(
                "redis://127.0.0.1:6379/0",
                None,
                None,
                "vertebra-test".to_string(),
                3,
                RedisTopologyMode::Cluster,
                None,
                Vec::new(),
                vec![("127.0.0.1".to_string(), 6379)],
                9,
                false,
                Vec::new(),
                1024,
                None,
                false,
                None,
                4,
                TlsProfile::Compatible,
                RedisBuildOptions {
                    read_from_replicas,
                    enable_capa_redirect,
                    ..RedisBuildOptions::default()
                },
            )
            .unwrap();
            assert_eq!(cfg.read_from_replicas, read_from_replicas);
            assert_eq!(cfg.enable_capa_redirect, enable_capa_redirect);
            assert_eq!(cfg.max_redirections, 9);
        }

        let valkey_cfg = RespConfig::from_url_str("valkey://127.0.0.1:6379/0").unwrap();
        assert!(!valkey_cfg.read_from_replicas);
        assert!(valkey_cfg.enable_capa_redirect);
    }
}
