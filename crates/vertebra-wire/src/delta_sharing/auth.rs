//! Fail-closed authentication providers for Delta Sharing (`JwksVerifier`, constant-time
//! static Bearer tokens, `.share` profile credentials, and custom async authenticators).

use std::fmt;
use std::sync::Arc;

use async_trait::async_trait;
use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use chrono::{DateTime, Utc};
use http::HeaderMap;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;
use vertebra_http::jwks::{JwksVerifier, extract_bearer_token};

use super::protocol::DeltaSharingError;

/// Delta Sharing `.share` credential profile (version 1).
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ShareProfile {
    pub share_credentials_version: u32,
    pub endpoint: String,
    pub bearer_token: String,
    #[serde(default)]
    pub expiration_time: Option<String>,
}

impl fmt::Debug for ShareProfile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ShareProfile")
            .field("share_credentials_version", &self.share_credentials_version)
            .field("endpoint", &self.endpoint)
            .field("bearer_token", &"<redacted>")
            .field("expiration_time", &self.expiration_time)
            .finish()
    }
}

impl ShareProfile {
    /// Parse and validate a `.share` JSON profile at the current UTC time.
    pub fn from_json(raw: &str) -> Result<Self, DeltaSharingError> {
        Self::from_json_at(raw, Utc::now())
    }

    /// Parse and validate a `.share` JSON profile against an explicit UTC timestamp.
    pub fn from_json_at(raw: &str, now: DateTime<Utc>) -> Result<Self, DeltaSharingError> {
        let profile: Self = serde_json::from_str(raw).map_err(|err| {
            DeltaSharingError::bad_request(
                "INVALID_SHARE_PROFILE",
                format!("invalid Delta Sharing profile JSON: {err}"),
            )
        })?;
        profile.validate_at(now)?;
        Ok(profile)
    }

    /// Validate version, non-empty endpoint/token, and RFC 3339 syntax of optional `expirationTime`.
    pub fn validate_structure(&self) -> Result<(), DeltaSharingError> {
        if self.share_credentials_version != 1 {
            return Err(DeltaSharingError::bad_request(
                "INVALID_SHARE_PROFILE",
                format!(
                    "unsupported shareCredentialsVersion {}; expected 1",
                    self.share_credentials_version
                ),
            ));
        }
        if self.endpoint.trim().is_empty() {
            return Err(DeltaSharingError::bad_request(
                "INVALID_SHARE_PROFILE",
                "Delta Sharing profile endpoint must not be empty",
            ));
        }
        if self.bearer_token.trim().is_empty() {
            return Err(DeltaSharingError::bad_request(
                "INVALID_SHARE_PROFILE",
                "Delta Sharing profile bearerToken must not be empty",
            ));
        }
        if let Some(exp_raw) = self
            .expiration_time
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let _ = DateTime::parse_from_rfc3339(exp_raw).map_err(|_| {
                DeltaSharingError::bad_request(
                    "INVALID_SHARE_PROFILE",
                    "Delta Sharing profile expirationTime must be valid RFC 3339",
                )
            })?;
        }
        Ok(())
    }

    /// Validate version, non-empty endpoint/token, and optional RFC 3339 `expirationTime`.
    pub fn validate_at(&self, now: DateTime<Utc>) -> Result<(), DeltaSharingError> {
        self.validate_structure()?;
        if let Some(exp_raw) = self
            .expiration_time
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
        {
            let exp_dt = DateTime::parse_from_rfc3339(exp_raw)
                .map_err(|_| {
                    DeltaSharingError::bad_request(
                        "INVALID_SHARE_PROFILE",
                        "Delta Sharing profile expirationTime must be valid RFC 3339",
                    )
                })?
                .with_timezone(&Utc);
            if now >= exp_dt {
                return Err(DeltaSharingError::Unauthenticated(
                    "Delta Sharing profile token has expired".to_string(),
                ));
            }
        }
        Ok(())
    }
}

/// Static Bearer token credential entry with optional subject, token identifier, and expiry.
#[derive(Clone, PartialEq, Eq)]
pub struct BearerTokenEntry {
    pub token: String,
    pub token_id: Option<String>,
    pub subject: Option<String>,
    pub expiration_time: Option<DateTime<Utc>>,
}

impl fmt::Debug for BearerTokenEntry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("BearerTokenEntry")
            .field("token", &"<redacted>")
            .field("token_id", &self.token_id)
            .field("subject", &self.subject)
            .field("expiration_time", &self.expiration_time)
            .finish()
    }
}

/// Authenticated caller identity passed to [`crate::delta_sharing::ShareTableProvider`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct DeltaSharingPrincipal {
    pub subject: Option<String>,
    pub claims_json: Option<String>,
    pub token_id: Option<String>,
}

/// Custom async authenticator trait for Delta Sharing requests.
#[async_trait]
pub trait DeltaSharingAuthenticator: Send + Sync {
    async fn authenticate(
        &self,
        headers: &HeaderMap,
    ) -> Result<DeltaSharingPrincipal, DeltaSharingError>;
}

/// Fail-closed authentication mode for [`crate::delta_sharing::DeltaSharingServer`].
#[derive(Clone)]
pub enum DeltaSharingAuth {
    /// Verify `Authorization: Bearer <jwt>` using `vertebra-http`'s [`JwksVerifier`].
    Jwks(Arc<JwksVerifier>),
    /// Constant-time match against a list of static Bearer tokens.
    StaticTokens(Vec<BearerTokenEntry>),
    /// Constant-time match against a Delta Sharing `.share` profile (enforcing `expirationTime`).
    Profile(ShareProfile),
    /// Delegate authentication to a custom async [`DeltaSharingAuthenticator`].
    Custom(Arc<dyn DeltaSharingAuthenticator>),
}

impl fmt::Debug for DeltaSharingAuth {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Jwks(_) => f.write_str("DeltaSharingAuth::Jwks(..)"),
            Self::StaticTokens(entries) => f
                .debug_struct("DeltaSharingAuth::StaticTokens")
                .field("count", &entries.len())
                .finish(),
            Self::Profile(profile) => f
                .debug_tuple("DeltaSharingAuth::Profile")
                .field(profile)
                .finish(),
            Self::Custom(_) => f.write_str("DeltaSharingAuth::Custom(..)"),
        }
    }
}

fn constant_time_token_eq(a: &str, b: &str) -> bool {
    let ha = Sha256::digest(a.as_bytes());
    let hb = Sha256::digest(b.as_bytes());
    bool::from(ha.ct_eq(&hb))
}

impl DeltaSharingAuth {
    /// Authenticate an inbound HTTP request header map, failing closed on missing or invalid tokens.
    pub async fn authenticate(
        &self,
        headers: &HeaderMap,
    ) -> Result<DeltaSharingPrincipal, DeltaSharingError> {
        self.authenticate_at(headers, Utc::now()).await
    }

    /// Authenticate an inbound HTTP request header map at an explicit UTC timestamp.
    pub async fn authenticate_at(
        &self,
        headers: &HeaderMap,
        now: DateTime<Utc>,
    ) -> Result<DeltaSharingPrincipal, DeltaSharingError> {
        match self {
            Self::Jwks(verifier) => match verifier.verify_headers_for_ingress(headers).await {
                Ok(Some(verified)) => {
                    let claims_bytes = URL_SAFE_NO_PAD
                        .decode(verified.claims_header_value.as_bytes())
                        .map_err(|_| {
                            DeltaSharingError::Unauthenticated(
                                "invalid JWT claims encoding".to_string(),
                            )
                        })?;
                    let claims_json = String::from_utf8(claims_bytes).map_err(|_| {
                        DeltaSharingError::Unauthenticated("invalid JWT claims UTF-8".to_string())
                    })?;
                    Ok(DeltaSharingPrincipal {
                        subject: verified.subject,
                        claims_json: Some(claims_json),
                        token_id: None,
                    })
                }
                Ok(None) => Err(DeltaSharingError::Unauthenticated(
                    "missing bearer token".to_string(),
                )),
                Err(_) => Err(DeltaSharingError::Unauthenticated(
                    "invalid or expired bearer token".to_string(),
                )),
            },
            Self::StaticTokens(entries) => {
                let token = extract_required_bearer(headers)?;
                let mut matched: Option<&BearerTokenEntry> = None;
                for entry in entries {
                    if !entry.token.is_empty() && constant_time_token_eq(token, &entry.token) {
                        matched = Some(entry);
                    }
                }
                let Some(entry) = matched else {
                    return Err(DeltaSharingError::Unauthenticated(
                        "invalid bearer token".to_string(),
                    ));
                };
                if let Some(exp) = entry.expiration_time
                    && now >= exp
                {
                    return Err(DeltaSharingError::Unauthenticated(
                        "bearer token has expired".to_string(),
                    ));
                }
                Ok(DeltaSharingPrincipal {
                    subject: entry.subject.clone(),
                    claims_json: None,
                    token_id: entry.token_id.clone(),
                })
            }
            Self::Profile(profile) => {
                let token = extract_required_bearer(headers)?;
                if profile.bearer_token.trim().is_empty()
                    || !constant_time_token_eq(token, &profile.bearer_token)
                {
                    return Err(DeltaSharingError::Unauthenticated(
                        "invalid bearer token".to_string(),
                    ));
                }
                profile.validate_at(now)?;
                Ok(DeltaSharingPrincipal {
                    subject: Some("share-profile".to_string()),
                    claims_json: None,
                    token_id: Some("profile-v1".to_string()),
                })
            }
            Self::Custom(authenticator) => authenticator.authenticate(headers).await,
        }
    }
}

fn extract_required_bearer(headers: &HeaderMap) -> Result<&str, DeltaSharingError> {
    match extract_bearer_token(headers) {
        Ok(Some(token)) => Ok(token),
        Ok(None) => Err(DeltaSharingError::Unauthenticated(
            "missing bearer token".to_string(),
        )),
        Err(_) => Err(DeltaSharingError::Unauthenticated(
            "malformed authorization header".to_string(),
        )),
    }
}

#[cfg(test)]
mod tests {
    use std::time::{SystemTime, UNIX_EPOCH};

    use http::HeaderValue;
    use jsonwebtoken::{Algorithm, EncodingKey, Header, encode};
    use rcgen::{KeyPair, PKCS_ECDSA_P256_SHA256};
    use vertebra_http::jwks::JwksConfig;

    use super::*;

    fn bearer_headers(token: &str) -> HeaderMap {
        let mut h = HeaderMap::new();
        h.insert(
            http::header::AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {token}")).unwrap(),
        );
        h
    }

    #[test]
    fn share_profile_parsing_version_and_expiry_checks() {
        let now = DateTime::parse_from_rfc3339("2027-06-01T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let valid_json = r#"{
            "shareCredentialsVersion": 1,
            "endpoint": "https://sharing.example.com/delta",
            "bearerToken": "tok-secret-123",
            "expirationTime": "2027-12-31T23:59:59Z"
        }"#;
        let profile = ShareProfile::from_json_at(valid_json, now).unwrap();
        assert_eq!(profile.endpoint, "https://sharing.example.com/delta");
        let dbg = format!("{profile:?}");
        assert!(!dbg.contains("tok-secret-123"));
        assert!(dbg.contains("<redacted>"));

        let bad_version = r#"{
            "shareCredentialsVersion": 2,
            "endpoint": "https://sharing.example.com",
            "bearerToken": "tok"
        }"#;
        assert!(ShareProfile::from_json_at(bad_version, now).is_err());

        let expired = r#"{
            "shareCredentialsVersion": 1,
            "endpoint": "https://sharing.example.com",
            "bearerToken": "tok",
            "expirationTime": "2027-05-01T00:00:00Z"
        }"#;
        let err = ShareProfile::from_json_at(expired, now).unwrap_err();
        assert_eq!(err.status_code(), http::StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn static_tokens_and_profile_auth_enforce_constant_time_and_expiry() {
        let now = DateTime::parse_from_rfc3339("2027-06-01T00:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        let auth = DeltaSharingAuth::StaticTokens(vec![
            BearerTokenEntry {
                token: "active-token".to_string(),
                token_id: Some("k1".to_string()),
                subject: Some("analyst".to_string()),
                expiration_time: Some(
                    DateTime::parse_from_rfc3339("2027-07-01T00:00:00Z")
                        .unwrap()
                        .with_timezone(&Utc),
                ),
            },
            BearerTokenEntry {
                token: "expired-token".to_string(),
                token_id: Some("k2".to_string()),
                subject: Some("old".to_string()),
                expiration_time: Some(
                    DateTime::parse_from_rfc3339("2027-05-01T00:00:00Z")
                        .unwrap()
                        .with_timezone(&Utc),
                ),
            },
        ]);

        let principal = auth
            .authenticate_at(&bearer_headers("active-token"), now)
            .await
            .unwrap();
        assert_eq!(principal.subject.as_deref(), Some("analyst"));
        assert_eq!(principal.token_id.as_deref(), Some("k1"));

        assert_eq!(
            auth.authenticate_at(&bearer_headers("expired-token"), now)
                .await
                .unwrap_err()
                .status_code(),
            http::StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            auth.authenticate_at(&bearer_headers("wrong-token"), now)
                .await
                .unwrap_err()
                .status_code(),
            http::StatusCode::UNAUTHORIZED
        );
        assert_eq!(
            auth.authenticate_at(&HeaderMap::new(), now)
                .await
                .unwrap_err()
                .status_code(),
            http::StatusCode::UNAUTHORIZED
        );

        let expired_profile = DeltaSharingAuth::Profile(ShareProfile {
            share_credentials_version: 1,
            endpoint: "https://sharing.example.com".to_string(),
            bearer_token: "profile-secret".to_string(),
            expiration_time: Some("2027-05-01T00:00:00Z".to_string()),
        });
        let missing_err = expired_profile
            .authenticate_at(&HeaderMap::new(), now)
            .await
            .unwrap_err();
        assert_eq!(missing_err.status_code(), http::StatusCode::UNAUTHORIZED);
        assert!(missing_err.client_message().contains("missing"));

        let wrong_err = expired_profile
            .authenticate_at(&bearer_headers("wrong-secret"), now)
            .await
            .unwrap_err();
        assert_eq!(wrong_err.status_code(), http::StatusCode::UNAUTHORIZED);
        assert!(wrong_err.client_message().contains("invalid"));

        let expired_err = expired_profile
            .authenticate_at(&bearer_headers("profile-secret"), now)
            .await
            .unwrap_err();
        assert_eq!(expired_err.status_code(), http::StatusCode::UNAUTHORIZED);
        assert!(expired_err.client_message().contains("expired"));
    }

    #[tokio::test]
    async fn jwks_auth_accepts_es256_and_fails_closed_on_missing_or_invalid_token() {
        let key_pair = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256).unwrap();
        let pkcs8 = key_pair.serialize_der();
        let encoding_key = EncodingKey::from_ec_der(&pkcs8);
        let raw = key_pair.public_key_raw();
        let point = &raw[raw.len() - 65..];
        let x = URL_SAFE_NO_PAD.encode(&point[1..33]);
        let y = URL_SAFE_NO_PAD.encode(&point[33..65]);
        let jwks_json = serde_json::json!({
            "keys": [{
                "kty": "EC",
                "crv": "P-256",
                "alg": "ES256",
                "use": "sig",
                "kid": "es-key-1",
                "x": x,
                "y": y
            }]
        })
        .to_string();

        let verifier = JwksVerifier::from_config(JwksConfig {
            static_jwks_json: Some(jwks_json),
            algorithms: vec!["ES256".to_string()],
            ..JwksConfig::default()
        })
        .unwrap();
        let auth = DeltaSharingAuth::Jwks(Arc::new(verifier));

        let now_secs = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs();
        let mut header = Header::new(Algorithm::ES256);
        header.kid = Some("es-key-1".to_string());
        let claims = serde_json::json!({
            "sub": "delta-reader",
            "role": "analytics",
            "exp": now_secs + 3600
        });
        let jwt = encode(&header, &claims, &encoding_key).unwrap();

        let principal = auth.authenticate(&bearer_headers(&jwt)).await.unwrap();
        assert_eq!(principal.subject.as_deref(), Some("delta-reader"));
        let decoded_claims: serde_json::Value =
            serde_json::from_str(principal.claims_json.as_deref().unwrap()).unwrap();
        assert_eq!(decoded_claims["role"], "analytics");

        let missing_err = auth.authenticate(&HeaderMap::new()).await.unwrap_err();
        assert_eq!(missing_err.status_code(), http::StatusCode::UNAUTHORIZED);

        let invalid_err = auth
            .authenticate(&bearer_headers("not.a.jwt"))
            .await
            .unwrap_err();
        assert_eq!(invalid_err.status_code(), http::StatusCode::UNAUTHORIZED);
    }
}
