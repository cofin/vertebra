//! Bearer token source with Rust-side TTL caching for Python refresh callbacks.

use std::fmt;
use std::sync::Arc;
#[cfg(feature = "pyo3")]
use std::sync::{Mutex, PoisonError};
#[cfg(feature = "pyo3")]
use std::time::{Duration, Instant};

#[cfg(feature = "pyo3")]
use pyo3::prelude::*;

use crate::errors::DatabricksError;
#[cfg(feature = "pyo3")]
use crate::errors::sanitize_secret_text;

/// Default TTL for tokens cached from a Python callback.
#[cfg(feature = "pyo3")]
pub const DEFAULT_CALLBACK_CACHE_TTL: Duration = Duration::from_secs(60);

/// Default pre-expiry safety margin triggering a callback refresh before TTL elapses.
#[cfg(feature = "pyo3")]
pub const DEFAULT_CALLBACK_EXPIRY_MARGIN: Duration = Duration::from_secs(10);

#[cfg(feature = "pyo3")]
struct CachedToken {
    token: Arc<str>,
    expires_at: Instant,
}

/// Rust-side cache wrapping a Python bearer-token refresh callback.
#[cfg(feature = "pyo3")]
pub struct CallbackTokenSource {
    callback: Arc<Py<PyAny>>,
    cache: Mutex<Option<CachedToken>>,
    ttl: Duration,
    margin: Duration,
}

/// Source of Databricks bearer tokens for REST and Thrift HTTP transports.
#[derive(Clone)]
pub enum TokenSource {
    Static(Arc<str>),
    #[cfg(feature = "pyo3")]
    Callback(Arc<CallbackTokenSource>),
    Custom(Arc<dyn Fn(bool) -> Result<String, DatabricksError> + Send + Sync>),
}

impl fmt::Debug for TokenSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Static(_) => f.write_str("TokenSource::Static([REDACTED])"),
            #[cfg(feature = "pyo3")]
            Self::Callback(_) => f.write_str("TokenSource::Callback"),
            Self::Custom(_) => f.write_str("TokenSource::Custom"),
        }
    }
}

fn validate_token(raw: &str) -> Result<String, DatabricksError> {
    if raw.contains(['\r', '\n']) {
        return Err(DatabricksError::Auth(
            "bearer token must not contain CR or LF characters".to_string(),
        ));
    }
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(DatabricksError::Auth(
            "bearer token must not be empty".to_string(),
        ));
    }
    Ok(trimmed.to_string())
}

impl TokenSource {
    /// Construct a static bearer token source, rejecting blank or CRLF-tainted tokens.
    pub fn from_static(token: String) -> Result<Self, DatabricksError> {
        let validated = validate_token(&token)?;
        Ok(Self::Static(Arc::from(validated)))
    }

    /// Construct a callback token source cached in Rust with default TTL and expiry margin.
    #[cfg(feature = "pyo3")]
    pub fn from_py_callback(callback: Py<PyAny>) -> Self {
        Self::from_py_callback_with_ttl(
            callback,
            DEFAULT_CALLBACK_CACHE_TTL,
            DEFAULT_CALLBACK_EXPIRY_MARGIN,
        )
    }

    #[cfg(feature = "pyo3")]
    pub(crate) fn from_py_callback_with_ttl(
        callback: Py<PyAny>,
        ttl: Duration,
        margin: Duration,
    ) -> Self {
        Self::Callback(Arc::new(CallbackTokenSource {
            callback: Arc::new(callback),
            cache: Mutex::new(None),
            ttl,
            margin,
        }))
    }

    /// Return `true` when this source can refresh credentials on a `401` challenge.
    pub fn is_refreshable(&self) -> bool {
        !matches!(self, Self::Static(_))
    }

    /// Return a validated bearer token, invoking the Python callback only on cache miss,
    /// near-expiry, or `force_refresh == true`.
    pub async fn get_token(&self, force_refresh: bool) -> Result<String, DatabricksError> {
        match self {
            Self::Static(token) => validate_token(token),
            Self::Custom(provider) => {
                let token = provider(force_refresh)?;
                validate_token(&token)
            }
            #[cfg(feature = "pyo3")]
            Self::Callback(cb) => {
                if !force_refresh {
                    let cached = {
                        let guard = cb.cache.lock().unwrap_or_else(PoisonError::into_inner);
                        guard.as_ref().and_then(|entry| {
                            let now = Instant::now();
                            now.checked_add(cb.margin)
                                .filter(|threshold| *threshold < entry.expires_at)
                                .map(|_| Arc::clone(&entry.token))
                        })
                    };
                    if let Some(token) = cached {
                        return validate_token(&token);
                    }
                }

                let py_callback = Arc::clone(&cb.callback);
                let raw = tokio::task::spawn_blocking(move || {
                    Python::attach(|py| {
                        let value = py_callback.call1(py, (force_refresh,)).map_err(|err| {
                            DatabricksError::Auth(sanitize_secret_text(&err.to_string()))
                        })?;
                        value.extract::<String>(py).map_err(|err| {
                            DatabricksError::Auth(sanitize_secret_text(&err.to_string()))
                        })
                    })
                })
                .await
                .map_err(|err| {
                    DatabricksError::Auth(format!("token callback task failed: {err}"))
                })??;

                let validated = validate_token(&raw)?;
                let expires_at = Instant::now() + cb.ttl;
                {
                    let mut guard = cb.cache.lock().unwrap_or_else(PoisonError::into_inner);
                    *guard = Some(CachedToken {
                        token: Arc::from(validated.as_str()),
                        expires_at,
                    });
                }
                Ok(validated)
            }
        }
    }
}

#[cfg(test)]
mod tests {
    #[cfg(feature = "pyo3")]
    use std::ffi::CString;
    use std::sync::Arc;
    #[cfg(feature = "pyo3")]
    use std::time::Duration;

    #[cfg(feature = "pyo3")]
    use pyo3::prelude::*;
    #[cfg(feature = "pyo3")]
    use pyo3::types::PyModule;

    use super::TokenSource;
    use crate::errors::DatabricksError;

    #[cfg(feature = "pyo3")]
    fn make_py_callback(code: &str, attr: &str) -> Py<PyAny> {
        Python::initialize();
        Python::attach(|py| {
            let c_code = CString::new(code).expect("valid C string");
            let module =
                PyModule::from_code(py, c_code.as_c_str(), c"token_test.py", c"token_test")
                    .expect("compile python callback module");
            module.getattr(attr).expect("callback attr").unbind()
        })
    }

    #[test]
    fn from_static_rejects_blank_and_debug_redacts() {
        assert!(matches!(
            TokenSource::from_static("   ".to_string()),
            Err(DatabricksError::Auth(_))
        ));
        let src = TokenSource::from_static("dapi_super_secret".to_string()).expect("valid token");
        assert!(!src.is_refreshable());
        let dbg = format!("{src:?}");
        assert!(dbg.contains("[REDACTED]"));
        assert!(!dbg.contains("dapi_super_secret"));
    }

    #[tokio::test]
    async fn static_token_with_newline_rejected_by_get_token() {
        let src = TokenSource::Static(Arc::from("tok\nHeader: evil"));
        let err = src
            .get_token(false)
            .await
            .expect_err("newline must be rejected");
        assert!(matches!(err, DatabricksError::Auth(_)));
    }

    #[cfg(feature = "pyo3")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn callback_caches_in_rust_and_refreshes_on_force_or_expiry() {
        let cb = make_py_callback(
            "calls = 0\ndef get_tok(force):\n    global calls\n    calls += 1\n    return f'tok-{calls}-{force}'\n",
            "get_tok",
        );
        let src = TokenSource::from_py_callback_with_ttl(
            cb,
            Duration::from_millis(80),
            Duration::from_millis(20),
        );
        assert!(src.is_refreshable());
        assert_eq!(format!("{src:?}"), "TokenSource::Callback");

        let first = src.get_token(false).await.expect("first token");
        let second = src.get_token(false).await.expect("cached token");
        assert_eq!(first, "tok-1-False");
        assert_eq!(second, "tok-1-False");

        let forced = src.get_token(true).await.expect("forced refresh");
        assert_eq!(forced, "tok-2-True");

        let cached_after_force = src.get_token(false).await.expect("cached after force");
        assert_eq!(cached_after_force, "tok-2-True");

        tokio::time::sleep(Duration::from_millis(75)).await;
        let expired = src.get_token(false).await.expect("post-expiry refresh");
        assert_eq!(expired, "tok-3-False");
    }

    #[cfg(feature = "pyo3")]
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn callback_rejects_empty_and_sanitizes_python_errors() {
        let empty_cb = make_py_callback("def get_tok(_force):\n    return ''\n", "get_tok");
        let empty_src = TokenSource::from_py_callback(empty_cb);
        let empty_err = empty_src
            .get_token(false)
            .await
            .expect_err("empty token must fail");
        assert!(matches!(empty_err, DatabricksError::Auth(_)));

        let err_cb = make_py_callback(
            "def get_tok(_force):\n    raise RuntimeError('Bearer abc123secret')\n",
            "get_tok",
        );
        let err_src = TokenSource::from_py_callback(err_cb);
        let err = err_src
            .get_token(false)
            .await
            .expect_err("raising callback must fail");
        match err {
            DatabricksError::Auth(msg) => {
                assert!(!msg.contains("abc123secret"));
                assert!(msg.contains("Bearer [REDACTED]"));
            }
            other => panic!("expected Auth error, got {other:?}"),
        }
    }
}
