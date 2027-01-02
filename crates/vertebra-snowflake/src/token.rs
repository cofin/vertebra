//! Snowflake authorization token types and refreshable token sources.

use std::fmt;
use std::sync::Arc;
#[cfg(feature = "pyo3")]
use std::sync::{Mutex, PoisonError};
#[cfg(feature = "pyo3")]
use std::time::{Duration, Instant};

use pkcs8::der::zeroize::Zeroizing;
#[cfg(feature = "pyo3")]
use pyo3::prelude::*;

use crate::auth::{KeyPairJwtSigner, PasswordSessionAuthenticator};
use crate::errors::SnowflakeError;
#[cfg(feature = "pyo3")]
use crate::errors::sanitize_secret_text;

/// Default TTL for tokens cached from a Python callback.
#[cfg(feature = "pyo3")]
pub const DEFAULT_CALLBACK_CACHE_TTL: Duration = Duration::from_secs(60);

/// Default pre-expiry safety margin triggering a callback refresh before TTL elapses.
#[cfg(feature = "pyo3")]
pub const DEFAULT_CALLBACK_EXPIRY_MARGIN: Duration = Duration::from_secs(10);

/// Value sent in Snowflake's `X-Snowflake-Authorization-Token-Type` header.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SnowflakeTokenType {
    KeyPairJwt,
    OAuth,
    ProgrammaticAccessToken,
    SnowflakeSession,
}

impl SnowflakeTokenType {
    /// Parse a token type string (`"keypair_jwt"`, `"oauth"`, `"pat"`, `"programmatic_access_token"`, `"snowflake_token"`).
    pub fn parse(raw: &str) -> Result<Self, SnowflakeError> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "keypair_jwt" | "keypair" | "jwt" => Ok(Self::KeyPairJwt),
            "oauth" => Ok(Self::OAuth),
            "pat" | "programmatic_access_token" => Ok(Self::ProgrammaticAccessToken),
            "snowflake_token" | "password" | "session" => Ok(Self::SnowflakeSession),
            other => Err(SnowflakeError::InvalidArgument(format!(
                "unsupported Snowflake token_type `{other}`"
            ))),
        }
    }

    /// Return the exact `X-Snowflake-Authorization-Token-Type` header value.
    #[must_use]
    pub const fn header_value(self) -> &'static str {
        match self {
            Self::KeyPairJwt => "KEYPAIR_JWT",
            Self::OAuth => "OAUTH",
            Self::ProgrammaticAccessToken => "PROGRAMMATIC_ACCESS_TOKEN",
            Self::SnowflakeSession => "SNOWFLAKE_TOKEN",
        }
    }

    /// Format the `Authorization` header value for this token type.
    #[must_use]
    pub fn format_authorization_header(self, token: &str) -> String {
        match self {
            Self::SnowflakeSession => format!("Snowflake Token=\"{token}\""),
            Self::KeyPairJwt | Self::OAuth | Self::ProgrammaticAccessToken => {
                format!("Bearer {token}")
            }
        }
    }
}

/// Validated token string paired with its Snowflake token type.
#[derive(Clone)]
pub struct ResolvedToken {
    pub token: Zeroizing<String>,
    pub token_type: SnowflakeTokenType,
}

impl fmt::Debug for ResolvedToken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ResolvedToken")
            .field("token", &"[REDACTED]")
            .field("token_type", &self.token_type)
            .finish()
    }
}

#[cfg(feature = "pyo3")]
struct CachedCallbackToken {
    token: Arc<Zeroizing<String>>,
    expires_at: Instant,
}

/// Rust-side cache wrapping a Python bearer-token refresh callback.
#[cfg(feature = "pyo3")]
pub struct CallbackTokenSource {
    callback: Arc<Py<PyAny>>,
    token_type: SnowflakeTokenType,
    cache: Mutex<Option<CachedCallbackToken>>,
    ttl: Duration,
    margin: Duration,
}

/// Source of Snowflake authorization credentials across JWT, OAuth/PAT, callback, custom, and password/MFA modes.
#[derive(Clone)]
pub enum SnowflakeTokenSource {
    KeyPairJwt(Arc<KeyPairJwtSigner>),
    StaticBearer {
        token: Arc<Zeroizing<String>>,
        token_type: SnowflakeTokenType,
    },
    #[cfg(feature = "pyo3")]
    CallbackBearer(Arc<CallbackTokenSource>),
    CustomBearer {
        provider: Arc<dyn Fn(bool) -> Result<String, SnowflakeError> + Send + Sync>,
        token_type: SnowflakeTokenType,
    },
    PasswordMfa(Arc<PasswordSessionAuthenticator>),
}

impl fmt::Debug for SnowflakeTokenSource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::KeyPairJwt(signer) => f
                .debug_tuple("SnowflakeTokenSource::KeyPairJwt")
                .field(signer)
                .finish(),
            Self::StaticBearer { token_type, .. } => f
                .debug_struct("SnowflakeTokenSource::StaticBearer")
                .field("token", &"[REDACTED]")
                .field("token_type", token_type)
                .finish(),
            #[cfg(feature = "pyo3")]
            Self::CallbackBearer(cb) => f
                .debug_struct("SnowflakeTokenSource::CallbackBearer")
                .field("token_type", &cb.token_type)
                .finish(),
            Self::CustomBearer { token_type, .. } => f
                .debug_struct("SnowflakeTokenSource::CustomBearer")
                .field("token_type", token_type)
                .finish(),
            Self::PasswordMfa(auth) => f
                .debug_tuple("SnowflakeTokenSource::PasswordMfa")
                .field(auth)
                .finish(),
        }
    }
}

fn validate_token(raw: &str) -> Result<Zeroizing<String>, SnowflakeError> {
    if raw.contains(['\r', '\n', '\0']) {
        return Err(SnowflakeError::Auth(
            "Snowflake authorization token must not contain CR, LF, or NUL characters".to_string(),
        ));
    }
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(SnowflakeError::Auth(
            "Snowflake authorization token must not be empty".to_string(),
        ));
    }
    Ok(Zeroizing::new(trimmed.to_string()))
}

impl SnowflakeTokenSource {
    /// Construct a static bearer token source (`OAUTH`, `PROGRAMMATIC_ACCESS_TOKEN`, or `SNOWFLAKE_TOKEN`).
    pub fn from_static(
        token: String,
        token_type: SnowflakeTokenType,
    ) -> Result<Self, SnowflakeError> {
        let token = Zeroizing::new(token);
        let validated = validate_token(&token)?;
        Ok(Self::StaticBearer {
            token: Arc::new(validated),
            token_type,
        })
    }

    /// Construct a pure-Rust custom bearer token provider (for workload identity / external tokens).
    #[must_use]
    pub fn from_custom(
        provider: Arc<dyn Fn(bool) -> Result<String, SnowflakeError> + Send + Sync>,
        token_type: SnowflakeTokenType,
    ) -> Self {
        Self::CustomBearer {
            provider,
            token_type,
        }
    }

    /// Construct a callback token source cached in Rust with default TTL and expiry margin.
    #[cfg(feature = "pyo3")]
    #[must_use]
    pub fn from_py_callback(callback: Py<PyAny>, token_type: SnowflakeTokenType) -> Self {
        Self::from_py_callback_with_ttl(
            callback,
            token_type,
            DEFAULT_CALLBACK_CACHE_TTL,
            DEFAULT_CALLBACK_EXPIRY_MARGIN,
        )
    }

    #[cfg(feature = "pyo3")]
    pub(crate) fn from_py_callback_with_ttl(
        callback: Py<PyAny>,
        token_type: SnowflakeTokenType,
        ttl: Duration,
        margin: Duration,
    ) -> Self {
        Self::CallbackBearer(Arc::new(CallbackTokenSource {
            callback: Arc::new(callback),
            token_type,
            cache: Mutex::new(None),
            ttl,
            margin,
        }))
    }

    /// Return `true` when this source can refresh credentials on HTTP `401` or code `390112`.
    #[must_use]
    pub fn is_refreshable(&self) -> bool {
        !matches!(self, Self::StaticBearer { .. })
    }

    /// Return a validated token and token type, refreshing on miss, near-expiry, or `force_refresh`.
    pub async fn get_token(&self, force_refresh: bool) -> Result<ResolvedToken, SnowflakeError> {
        match self {
            Self::KeyPairJwt(signer) => {
                let token = signer.get_token(force_refresh)?;
                Ok(ResolvedToken {
                    token,
                    token_type: SnowflakeTokenType::KeyPairJwt,
                })
            }
            Self::StaticBearer { token, token_type } => Ok(ResolvedToken {
                token: validate_token(token)?,
                token_type: *token_type,
            }),
            Self::CustomBearer {
                provider,
                token_type,
            } => {
                let raw = provider(force_refresh)?;
                Ok(ResolvedToken {
                    token: validate_token(&raw)?,
                    token_type: *token_type,
                })
            }
            Self::PasswordMfa(auth) => {
                let token = auth.get_session_token(force_refresh).await?;
                Ok(ResolvedToken {
                    token: validate_token(&token)?,
                    token_type: SnowflakeTokenType::SnowflakeSession,
                })
            }
            #[cfg(feature = "pyo3")]
            Self::CallbackBearer(cb) => {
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
                        return Ok(ResolvedToken {
                            token: validate_token(&token)?,
                            token_type: cb.token_type,
                        });
                    }
                }

                let py_callback = Arc::clone(&cb.callback);
                let raw = tokio::task::spawn_blocking(move || {
                    Python::attach(|py| {
                        let value = py_callback.call1(py, (force_refresh,)).map_err(|err| {
                            SnowflakeError::Auth(sanitize_secret_text(&err.to_string()))
                        })?;
                        value.extract::<String>(py).map_err(|err| {
                            SnowflakeError::Auth(sanitize_secret_text(&err.to_string()))
                        })
                    })
                })
                .await
                .map_err(|err| {
                    SnowflakeError::Auth(format!("token callback task failed: {err}"))
                })??;

                let validated = validate_token(&raw)?;
                let expires_at = Instant::now() + cb.ttl;
                {
                    let mut guard = cb.cache.lock().unwrap_or_else(PoisonError::into_inner);
                    *guard = Some(CachedCallbackToken {
                        token: Arc::new(validated.clone()),
                        expires_at,
                    });
                }
                Ok(ResolvedToken {
                    token: validated,
                    token_type: cb.token_type,
                })
            }
        }
    }

    /// Release any remote session owned by this token source (e.g., password/MFA session logout).
    pub async fn close(&self) {
        if let Self::PasswordMfa(auth) = self {
            auth.logout().await;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn static_token_validates_and_redacts_in_debug() {
        assert!(matches!(
            SnowflakeTokenSource::from_static("   ".to_string(), SnowflakeTokenType::OAuth),
            Err(SnowflakeError::Auth(_))
        ));
        assert!(matches!(
            SnowflakeTokenSource::from_static("bad\ntoken".to_string(), SnowflakeTokenType::OAuth),
            Err(SnowflakeError::Auth(_))
        ));
        let src = SnowflakeTokenSource::from_static(
            "pat_secret_123".to_string(),
            SnowflakeTokenType::ProgrammaticAccessToken,
        )
        .expect("valid static");
        assert!(!src.is_refreshable());
        let dbg = format!("{src:?}");
        assert!(dbg.contains("[REDACTED]"));
        assert!(!dbg.contains("pat_secret_123"));
        assert_eq!(
            SnowflakeTokenType::ProgrammaticAccessToken.header_value(),
            "PROGRAMMATIC_ACCESS_TOKEN"
        );
        assert_eq!(
            SnowflakeTokenType::SnowflakeSession.format_authorization_header("abc"),
            "Snowflake Token=\"abc\""
        );
    }

    #[tokio::test]
    async fn custom_bearer_is_refreshable_and_returns_token() {
        let calls = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let calls_ref = Arc::clone(&calls);
        let src = SnowflakeTokenSource::from_custom(
            Arc::new(move |force| {
                let n = calls_ref.fetch_add(1, std::sync::atomic::Ordering::SeqCst) + 1;
                Ok(format!("wi-token-{n}-{force}"))
            }),
            SnowflakeTokenType::OAuth,
        );
        assert!(src.is_refreshable());
        let t1 = src.get_token(false).await.expect("first");
        assert_eq!(t1.token.as_str(), "wi-token-1-false");
        assert_eq!(t1.token_type, SnowflakeTokenType::OAuth);
        let t2 = src.get_token(true).await.expect("second");
        assert_eq!(t2.token.as_str(), "wi-token-2-true");
    }
}
