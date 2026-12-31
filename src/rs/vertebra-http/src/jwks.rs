//! Native inbound Bearer JWKS token verification for `vertebra-http`.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use http::{HeaderMap, HeaderName, HeaderValue};
use jsonwebtoken::jwk::{JwkSet, KeyOperations, PublicKeyUse};
use jsonwebtoken::{Algorithm, DecodingKey, Validation, decode, decode_header};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::sync::{Mutex, RwLock};

use crate::access_log::CompiledPathMatcher;

pub const DEFAULT_JWKS_CACHE_TTL_SECS: u64 = 300;
pub const DEFAULT_JWKS_REFRESH_COOLDOWN_SECS: u64 = 10;
pub const DEFAULT_JWKS_LEEWAY_SECS: u64 = 60;
pub const DEFAULT_JWKS_CLAIMS_HEADER: &str = "x-vertebra-jwt-claims";
pub const DEFAULT_JWKS_SUBJECT_HEADER: &str = "x-vertebra-jwt-sub";
pub const MAX_JWKS_RESPONSE_BYTES: usize = 1_048_576;
pub const JWKS_FETCH_TIMEOUT: Duration = Duration::from_secs(10);

pub const DEFAULT_JWKS_ALGORITHMS: &[&str] = &["RS256", "ES256", "EdDSA"];
pub const DEFAULT_JWKS_EXCLUDE_PATHS: &[&str] = &[
    "/healthz",
    "/readyz",
    "/livez",
    "/__vertebra/health",
    "/statusz",
    "/varz",
    "/rpcz",
    "/taskz",
    "/brokerz",
];

/// Inbound Bearer JWKS verification configuration for `vertebra-http`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(default)]
pub struct JwksConfig {
    /// Remote HTTP/HTTPS JWKS endpoint URI.
    pub jwks_uri: Option<String>,
    /// Inline JWKS JSON document for hermetic/offline setups.
    pub static_jwks_json: Option<String>,
    /// Accepted `iss` claim values (empty disables issuer check).
    pub issuers: Vec<String>,
    /// Accepted `aud` claim values (empty disables audience check).
    pub audiences: Vec<String>,
    /// Allowed JWS signing algorithms (defaults to `RS256`, `ES256`, `EdDSA`).
    pub algorithms: Vec<String>,
    /// Lifetime in seconds for cached remote JWKS documents.
    pub cache_ttl_secs: u64,
    /// Minimum cooldown in seconds between on-demand JWKS refreshes on unknown `kid`.
    pub refresh_cooldown_secs: u64,
    /// Clock skew leeway in seconds for `exp` and `nbf` checks.
    pub leeway_secs: u64,
    /// Path prefixes requiring Bearer verification (empty covers all non-excluded paths).
    pub protected_prefixes: Vec<String>,
    /// Paths excluded from Bearer verification.
    pub exclude_paths: Vec<String>,
    /// Header name populated with base64url-encoded (no-pad) verified claims JSON.
    pub claims_header: String,
    /// Header name populated with the verified `sub` claim when present.
    pub subject_header: String,
    /// When `true`, missing or invalid Bearer tokens return `401 Unauthorized`.
    pub required: bool,
}

impl Default for JwksConfig {
    fn default() -> Self {
        Self {
            jwks_uri: None,
            static_jwks_json: None,
            issuers: Vec::new(),
            audiences: Vec::new(),
            algorithms: DEFAULT_JWKS_ALGORITHMS
                .iter()
                .map(|alg| (*alg).to_owned())
                .collect(),
            cache_ttl_secs: DEFAULT_JWKS_CACHE_TTL_SECS,
            refresh_cooldown_secs: DEFAULT_JWKS_REFRESH_COOLDOWN_SECS,
            leeway_secs: DEFAULT_JWKS_LEEWAY_SECS,
            protected_prefixes: Vec::new(),
            exclude_paths: DEFAULT_JWKS_EXCLUDE_PATHS
                .iter()
                .map(|path| (*path).to_owned())
                .collect(),
            claims_header: DEFAULT_JWKS_CLAIMS_HEADER.to_owned(),
            subject_header: DEFAULT_JWKS_SUBJECT_HEADER.to_owned(),
            required: true,
        }
    }
}

impl JwksConfig {
    /// Return `true` when either `jwks_uri` or `static_jwks_json` is non-empty.
    pub fn is_configured(&self) -> bool {
        self.jwks_uri
            .as_deref()
            .is_some_and(|uri| !uri.trim().is_empty())
            || self
                .static_jwks_json
                .as_deref()
                .is_some_and(|raw| !raw.trim().is_empty())
    }
}

/// Errors produced during JWKS configuration, fetching, or JWT verification.
#[derive(Debug, Error)]
pub enum JwksError {
    #[error("invalid JWKS configuration: {0}")]
    InvalidConfig(String),
    #[error("missing bearer token")]
    MissingToken,
    #[error("malformed authorization header")]
    MalformedAuthHeader,
    #[error("disallowed JWT algorithm: {0}")]
    DisallowedAlgorithm(String),
    #[error("unknown signing key id: {0:?}")]
    UnknownKey(Option<String>),
    #[error("invalid JWT: {0}")]
    InvalidToken(String),
    #[error("failed to fetch JWKS: {0}")]
    FetchFailed(String),
    #[error("JWKS response exceeded {MAX_JWKS_RESPONSE_BYTES} byte limit")]
    ResponseTooLarge,
    #[error("invalid JWKS payload: {0}")]
    InvalidJwks(String),
}

impl JwksError {
    /// Return a safe, client-facing error message without leaking key material or internal URLs.
    pub fn client_message(&self) -> &'static str {
        match self {
            Self::MissingToken => "Missing bearer token",
            Self::MalformedAuthHeader => "Malformed authorization header",
            Self::DisallowedAlgorithm(_) => "Unsupported token signing algorithm",
            Self::UnknownKey(_) => "Unrecognized token signing key",
            Self::InvalidToken(_) => "Invalid or expired bearer token",
            Self::FetchFailed(_) | Self::ResponseTooLarge | Self::InvalidJwks(_) => {
                "Unable to verify bearer token"
            }
            Self::InvalidConfig(_) => "Authentication service misconfigured",
        }
    }
}

/// Verified JWT ingress identity metadata extracted without building a full JSON claim tree.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedJwtIngress {
    pub subject: Option<String>,
    pub claims_header_value: String,
}

#[derive(Deserialize)]
#[serde(field_identifier)]
enum IngressClaimKey {
    #[serde(rename = "sub")]
    Sub,
    #[serde(other)]
    Other,
}

struct IngressJwtClaims {
    subject: Option<String>,
}

impl<'de> Deserialize<'de> for IngressJwtClaims {
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct IngressClaimsVisitor;

        impl<'de> serde::de::Visitor<'de> for IngressClaimsVisitor {
            type Value = IngressJwtClaims;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a JSON object of JWT claims")
            }

            fn visit_map<A>(self, mut map: A) -> Result<Self::Value, A::Error>
            where
                A: serde::de::MapAccess<'de>,
            {
                let mut subject = None;
                while let Some(key) = map.next_key::<IngressClaimKey>()? {
                    match key {
                        IngressClaimKey::Sub => {
                            let raw = map.next_value::<&'de serde_json::value::RawValue>()?;
                            subject = parse_subject_raw(raw.get());
                        }
                        IngressClaimKey::Other => {
                            let _ = map.next_value::<serde::de::IgnoredAny>()?;
                        }
                    }
                }
                Ok(IngressJwtClaims { subject })
            }
        }

        // Use `deserialize_map` instead of `#[derive(Deserialize)]` so JSON arrays
        // such as `[]` or `["user"]` are rejected rather than mapped positionally.
        deserializer.deserialize_map(IngressClaimsVisitor)
    }
}

fn parse_subject_raw(raw: &str) -> Option<String> {
    if !raw.starts_with('"') {
        return None;
    }
    let decoded: String = serde_json::from_str(raw).ok()?;
    let trimmed = decoded.trim();
    if trimmed.is_empty() {
        None
    } else if trimmed.len() == decoded.len() {
        Some(decoded)
    } else {
        Some(trimmed.to_owned())
    }
}

#[derive(Clone)]
struct CachedJwk {
    key: Arc<DecodingKey>,
    alg: Option<Algorithm>,
}

#[derive(Default)]
struct JwksCache {
    keys_by_kid: HashMap<String, CachedJwk>,
    all_keys: Vec<CachedJwk>,
    fetched_at: Option<Instant>,
    last_refresh_attempt: Option<Instant>,
}

impl JwksCache {
    fn from_jwk_set_json(raw: &str, fetched_at: Option<Instant>) -> Result<Self, JwksError> {
        let jwk_set: JwkSet =
            serde_json::from_str(raw).map_err(|e| JwksError::InvalidJwks(e.to_string()))?;
        let mut keys_by_kid = HashMap::new();
        let mut all_keys = Vec::new();
        for jwk in &jwk_set.keys {
            if let Some(ref key_use) = jwk.common.public_key_use
                && *key_use != PublicKeyUse::Signature
            {
                continue;
            }
            if let Some(ref ops) = jwk.common.key_operations
                && !ops.contains(&KeyOperations::Verify)
            {
                continue;
            }
            let key_alg = match jwk.common.key_algorithm {
                Some(ka) => match Algorithm::try_from(ka) {
                    Ok(alg) => Some(alg),
                    Err(_) => continue,
                },
                None => None,
            };
            let Ok(decoding_key) = DecodingKey::from_jwk(jwk) else {
                continue;
            };
            let cached = CachedJwk {
                key: Arc::new(decoding_key),
                alg: key_alg,
            };
            if let Some(ref kid) = jwk.common.key_id
                && !kid.is_empty()
            {
                keys_by_kid.insert(kid.clone(), cached.clone());
            }
            all_keys.push(cached);
        }
        if all_keys.is_empty() {
            return Err(JwksError::InvalidJwks(
                "JWKS document contains no usable signing keys".to_owned(),
            ));
        }
        Ok(Self {
            keys_by_kid,
            all_keys,
            fetched_at,
            last_refresh_attempt: fetched_at,
        })
    }

    fn lookup(&self, kid: Option<&str>) -> Option<&CachedJwk> {
        if let Some(kid) = kid {
            return self.keys_by_kid.get(kid);
        }
        (self.all_keys.len() == 1).then(|| &self.all_keys[0])
    }
}

fn validate_jwks_uri(uri: &str) -> Result<(), JwksError> {
    let parsed: http::Uri = uri
        .parse()
        .map_err(|_| JwksError::InvalidConfig(format!("invalid jwks_uri {uri:?}")))?;
    let Some(host) = parsed.host() else {
        return Err(JwksError::InvalidConfig(format!(
            "jwks_uri must include a host, got {uri:?}"
        )));
    };
    match parsed.scheme_str() {
        Some(scheme) if scheme.eq_ignore_ascii_case("https") => Ok(()),
        Some(scheme) if scheme.eq_ignore_ascii_case("http") => {
            let unbracketed = host
                .strip_prefix('[')
                .and_then(|h| h.strip_suffix(']'))
                .unwrap_or(host);
            let is_loopback = unbracketed.eq_ignore_ascii_case("localhost")
                || unbracketed
                    .parse::<std::net::IpAddr>()
                    .is_ok_and(|ip| ip.is_loopback());
            if is_loopback {
                Ok(())
            } else {
                Err(JwksError::InvalidConfig(format!(
                    "remote jwks_uri must use https:// (http:// is only allowed for loopback hosts), got {uri:?}"
                )))
            }
        }
        _ => Err(JwksError::InvalidConfig(format!(
            "jwks_uri must use https:// (or http:// for loopback), got {uri:?}"
        ))),
    }
}

/// Concurrent, cache-backed JWKS token verifier used by the Rust HTTP ingress.
pub struct JwksVerifier {
    config: JwksConfig,
    validations: Vec<(Algorithm, Validation)>,
    claims_header: HeaderName,
    subject_header: HeaderName,
    exclude_matcher: CompiledPathMatcher,
    protected_prefixes: Vec<String>,
    http_client: reqwest::Client,
    cache: Arc<RwLock<JwksCache>>,
    refresh_mutex: Mutex<()>,
    static_only: bool,
    startup_error: Option<String>,
}

impl JwksVerifier {
    /// Construct a [`JwksVerifier`] from [`JwksConfig`], failing loudly on invalid settings.
    pub fn from_config(config: JwksConfig) -> Result<Self, JwksError> {
        if !config.is_configured() {
            return Err(JwksError::InvalidConfig(
                "either jwks_uri or static_jwks_json must be set".to_owned(),
            ));
        }

        let claims_header = parse_header_name(&config.claims_header, "claims_header")?;
        let subject_header = parse_header_name(&config.subject_header, "subject_header")?;
        let allowed_algorithms = parse_allowed_algorithms(&config.algorithms)?;

        let normalized_uri = config
            .jwks_uri
            .as_deref()
            .map(str::trim)
            .filter(|uri| !uri.is_empty())
            .map(str::to_owned);
        if let Some(ref uri) = normalized_uri {
            validate_jwks_uri(uri)?;
        }

        let normalized_static = config
            .static_jwks_json
            .as_deref()
            .map(str::trim)
            .filter(|raw| !raw.is_empty())
            .map(str::to_owned);
        let static_only = normalized_uri.is_none();
        let initial_cache = if let Some(ref raw_json) = normalized_static {
            JwksCache::from_jwk_set_json(raw_json, Some(Instant::now()))?
        } else {
            JwksCache::default()
        };

        let http_client = reqwest::Client::builder()
            .timeout(JWKS_FETCH_TIMEOUT)
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .build()
            .map_err(|e| {
                JwksError::InvalidConfig(format!("failed to construct HTTP client: {e}"))
            })?;

        let exclude_matcher = CompiledPathMatcher::compile(&config.exclude_paths);
        let protected_prefixes = config
            .protected_prefixes
            .iter()
            .map(|p| p.trim())
            .filter(|p| !p.is_empty())
            .map(str::to_owned)
            .collect();

        let mut normalized_config = config;
        normalized_config.jwks_uri = normalized_uri;
        normalized_config.static_jwks_json = normalized_static;
        let validations = allowed_algorithms
            .into_iter()
            .map(|alg| (alg, build_validation(alg, &normalized_config)))
            .collect();

        Ok(Self {
            config: normalized_config,
            validations,
            claims_header,
            subject_header,
            exclude_matcher,
            protected_prefixes,
            http_client,
            cache: Arc::new(RwLock::new(initial_cache)),
            refresh_mutex: Mutex::new(()),
            static_only,
            startup_error: None,
        })
    }

    /// Construct a [`JwksVerifier`], falling back to a fail-closed verifier if config is invalid.
    pub(crate) fn from_config_or_fail_closed(config: JwksConfig) -> Self {
        let fallback_required = config.required;
        let fallback_excludes = config.exclude_paths.clone();
        let fallback_prefixes = config.protected_prefixes.clone();
        let claims_header = parse_header_name(&config.claims_header, "claims_header")
            .unwrap_or_else(|_| HeaderName::from_static(DEFAULT_JWKS_CLAIMS_HEADER));
        let subject_header = parse_header_name(&config.subject_header, "subject_header")
            .unwrap_or_else(|_| HeaderName::from_static(DEFAULT_JWKS_SUBJECT_HEADER));

        match Self::from_config(config) {
            Ok(verifier) => verifier,
            Err(err) => {
                tracing::error!(error = %err, "invalid JWKS configuration; failing closed");
                Self {
                    config: JwksConfig {
                        required: fallback_required,
                        exclude_paths: fallback_excludes.clone(),
                        protected_prefixes: fallback_prefixes.clone(),
                        ..JwksConfig::default()
                    },
                    validations: Vec::new(),
                    claims_header,
                    subject_header,
                    exclude_matcher: CompiledPathMatcher::compile(&fallback_excludes),
                    protected_prefixes: fallback_prefixes,
                    http_client: reqwest::Client::new(),
                    cache: Arc::new(RwLock::new(JwksCache::default())),
                    refresh_mutex: Mutex::new(()),
                    static_only: true,
                    startup_error: Some(err.to_string()),
                }
            }
        }
    }

    /// Return whether authentication is mandatory (`401` on missing/invalid token).
    #[inline]
    pub fn is_required(&self) -> bool {
        self.config.required
    }

    /// Return the configured claims injection header name.
    #[inline]
    pub fn claims_header(&self) -> &HeaderName {
        &self.claims_header
    }

    /// Return the configured subject injection header name.
    #[inline]
    pub fn subject_header(&self) -> &HeaderName {
        &self.subject_header
    }

    /// Remove client-supplied claims and subject headers so callers cannot spoof verified identity.
    #[inline]
    pub fn strip_identity_headers(&self, headers: &mut HeaderMap) {
        headers.remove(&self.claims_header);
        headers.remove(&self.subject_header);
    }

    /// Inject verified ingress claims (base64url no-pad JSON) and optional `sub` into request headers.
    pub fn inject_ingress_identity_headers(
        &self,
        headers: &mut HeaderMap,
        verified: &VerifiedJwtIngress,
    ) {
        if let Ok(claims_val) = HeaderValue::from_str(&verified.claims_header_value) {
            headers.insert(self.claims_header.clone(), claims_val);
        }
        if let Some(sub) = verified.subject.as_deref()
            && let Ok(sub_val) = HeaderValue::from_str(sub)
        {
            headers.insert(self.subject_header.clone(), sub_val);
        }
    }

    /// Return `true` when `req_path` is subject to JWKS Bearer verification.
    pub fn should_verify_path(&self, req_path: &str) -> bool {
        let norm = vertebra_core::router::collapse_repeated_slashes(req_path);
        let p = norm.as_ref();
        if self.exclude_matcher.matches(p) {
            return false;
        }
        if self.protected_prefixes.is_empty() {
            return true;
        }
        self.protected_prefixes
            .iter()
            .any(|prefix| path_matches_prefix(p, prefix))
    }

    /// Verify an `Authorization: Bearer <token>` header for HTTP ingress without building a
    /// `serde_json::Value` tree or re-encoding the verified claims payload.
    ///
    /// Returns `Ok(None)` when no `Bearer` token is present.
    pub async fn verify_headers_for_ingress(
        &self,
        headers: &HeaderMap,
    ) -> Result<Option<VerifiedJwtIngress>, JwksError> {
        let Some(token) = extract_bearer_token(headers)? else {
            return Ok(None);
        };
        self.verify_token_for_ingress(token).await.map(Some)
    }

    fn validation_for(&self, alg: Algorithm) -> Option<&Validation> {
        self.validations
            .iter()
            .find_map(|(allowed, validation)| (*allowed == alg).then_some(validation))
    }

    async fn prepare_verification<'a>(
        &'a self,
        token: &'a str,
    ) -> Result<(&'a str, Arc<DecodingKey>, &'a Validation), JwksError> {
        if let Some(ref err) = self.startup_error {
            return Err(JwksError::InvalidConfig(err.clone()));
        }
        let token = token.trim();
        if token.is_empty() {
            return Err(JwksError::MissingToken);
        }

        let header =
            decode_header(token).map_err(|e| JwksError::InvalidToken(format!("header: {e}")))?;
        let Some(validation) = self.validation_for(header.alg) else {
            return Err(JwksError::DisallowedAlgorithm(format!("{:?}", header.alg)));
        };

        let cached = self.resolve_decoding_key(header.kid.as_deref()).await?;
        if let Some(key_alg) = cached.alg
            && key_alg != header.alg
        {
            return Err(JwksError::DisallowedAlgorithm(format!(
                "token alg {:?} does not match JWK alg {:?}",
                header.alg, key_alg
            )));
        }
        Ok((token, cached.key, validation))
    }

    /// Verify a raw JWT string for HTTP ingress without allocating a `serde_json::Value` tree
    /// or re-encoding the verified claims segment.
    pub async fn verify_token_for_ingress(
        &self,
        token: &str,
    ) -> Result<VerifiedJwtIngress, JwksError> {
        let (token, decoding_key, validation) = self.prepare_verification(token).await?;
        let token_data = decode::<IngressJwtClaims>(token, &decoding_key, validation)
            .map_err(|e| JwksError::InvalidToken(e.to_string()))?;
        let claims_header_value = extract_payload_segment(token)?;

        Ok(VerifiedJwtIngress {
            subject: token_data.claims.subject,
            claims_header_value,
        })
    }

    async fn resolve_decoding_key(&self, kid: Option<&str>) -> Result<CachedJwk, JwksError> {
        let cache_ttl = Duration::from_secs(self.config.cache_ttl_secs);
        {
            let guard = self.cache.read().await;
            let cache_valid =
                self.static_only || guard.fetched_at.is_some_and(|t| t.elapsed() < cache_ttl);
            if cache_valid && let Some(key) = guard.lookup(kid) {
                return Ok(key.clone());
            }
        }

        if self.static_only {
            return Err(JwksError::UnknownKey(kid.map(str::to_owned)));
        }

        let _refresh_guard = self.refresh_mutex.lock().await;
        let cooldown = Duration::from_secs(self.config.refresh_cooldown_secs);
        let (cache_valid, cooldown_ok) = {
            let guard = self.cache.read().await;
            let cache_valid = guard.fetched_at.is_some_and(|t| t.elapsed() < cache_ttl);
            if cache_valid && let Some(key) = guard.lookup(kid) {
                return Ok(key.clone());
            }
            let cooldown_ok = guard
                .last_refresh_attempt
                .is_none_or(|t| t.elapsed() >= cooldown);
            (cache_valid, cooldown_ok)
        };

        if !cooldown_ok {
            if cache_valid {
                return Err(JwksError::UnknownKey(kid.map(str::to_owned)));
            }
            return Err(JwksError::FetchFailed(
                "JWKS refresh throttled by cooldown".to_owned(),
            ));
        }

        self.refresh_remote_jwks().await?;

        let guard = self.cache.read().await;
        guard
            .lookup(kid)
            .cloned()
            .ok_or_else(|| JwksError::UnknownKey(kid.map(str::to_owned)))
    }

    async fn refresh_remote_jwks(&self) -> Result<(), JwksError> {
        let uri = self
            .config
            .jwks_uri
            .as_deref()
            .ok_or_else(|| JwksError::InvalidConfig("missing jwks_uri".to_owned()))?;

        let attempt_time = Instant::now();
        {
            let mut guard = self.cache.write().await;
            guard.last_refresh_attempt = Some(attempt_time);
        }

        let mut resp = self
            .http_client
            .get(uri)
            .header(http::header::ACCEPT, "application/json")
            .send()
            .await
            .map_err(|e| JwksError::FetchFailed(e.to_string()))?;

        if !resp.status().is_success() {
            return Err(JwksError::FetchFailed(format!(
                "JWKS endpoint returned HTTP {}",
                resp.status()
            )));
        }

        if let Some(len) = resp.content_length()
            && len > MAX_JWKS_RESPONSE_BYTES as u64
        {
            return Err(JwksError::ResponseTooLarge);
        }

        let mut buf = Vec::new();
        while let Some(chunk) = resp
            .chunk()
            .await
            .map_err(|e| JwksError::FetchFailed(e.to_string()))?
        {
            if buf.len() + chunk.len() > MAX_JWKS_RESPONSE_BYTES {
                return Err(JwksError::ResponseTooLarge);
            }
            buf.extend_from_slice(&chunk);
        }

        let body_str =
            std::str::from_utf8(&buf).map_err(|e| JwksError::InvalidJwks(e.to_string()))?;
        let mut fresh = JwksCache::from_jwk_set_json(body_str, Some(Instant::now()))?;
        fresh.last_refresh_attempt = Some(attempt_time);

        let mut guard = self.cache.write().await;
        *guard = fresh;
        Ok(())
    }
}

/// Extract a Bearer token from `Authorization`, returning `Ok(None)` when absent or non-Bearer.
///
/// Rejects requests carrying duplicate `Authorization` headers to avoid proxy/downstream
/// credential ambiguity.
pub fn extract_bearer_token(headers: &HeaderMap) -> Result<Option<&str>, JwksError> {
    let mut auth_values = headers.get_all(http::header::AUTHORIZATION).iter();
    let Some(raw) = auth_values.next() else {
        return Ok(None);
    };
    if auth_values.next().is_some() {
        return Err(JwksError::MalformedAuthHeader);
    }
    let Ok(text) = raw.to_str() else {
        return Err(JwksError::MalformedAuthHeader);
    };
    let trimmed = text.trim();
    if trimmed.is_empty() {
        return Err(JwksError::MalformedAuthHeader);
    }
    if let Some((scheme, rest)) = trimmed.split_once(char::is_whitespace) {
        if !scheme.eq_ignore_ascii_case("bearer") {
            return Ok(None);
        }
        let token = rest.trim();
        if token.is_empty() {
            return Err(JwksError::MalformedAuthHeader);
        }
        return Ok(Some(token));
    }
    if trimmed.eq_ignore_ascii_case("bearer") {
        return Err(JwksError::MalformedAuthHeader);
    }
    Ok(None)
}

fn build_validation(alg: Algorithm, config: &JwksConfig) -> Validation {
    let mut validation = Validation::new(alg);
    validation.algorithms = vec![alg];
    validation.leeway = config.leeway_secs;
    validation.validate_exp = true;
    validation.validate_nbf = true;

    if !config.issuers.is_empty() {
        validation.set_issuer(&config.issuers);
        validation.required_spec_claims.insert("iss".to_owned());
    }
    if !config.audiences.is_empty() {
        validation.set_audience(&config.audiences);
        validation.required_spec_claims.insert("aud".to_owned());
    } else {
        validation.validate_aud = false;
    }
    validation
}

fn extract_payload_segment(token: &str) -> Result<String, JwksError> {
    let payload = token
        .split('.')
        .nth(1)
        .ok_or_else(|| JwksError::InvalidToken("malformed JWT structure".to_owned()))?;
    Ok(payload.trim_end_matches('=').to_owned())
}

fn parse_header_name(raw: &str, field: &str) -> Result<HeaderName, JwksError> {
    let trimmed = raw.trim().to_ascii_lowercase();
    if trimmed.is_empty() {
        return Err(JwksError::InvalidConfig(format!(
            "{field} must not be empty"
        )));
    }
    HeaderName::from_bytes(trimmed.as_bytes())
        .map_err(|e| JwksError::InvalidConfig(format!("invalid {field} {raw:?}: {e}")))
}

fn parse_allowed_algorithms(raw: &[String]) -> Result<Vec<Algorithm>, JwksError> {
    let mut parsed = Vec::with_capacity(raw.len());
    for entry in raw {
        let alg_name = entry.trim();
        if alg_name.is_empty() {
            continue;
        }
        if alg_name.eq_ignore_ascii_case("none") {
            return Err(JwksError::InvalidConfig(
                "algorithm 'none' is not permitted".to_owned(),
            ));
        }
        let alg = match alg_name {
            "RS256" => Algorithm::RS256,
            "RS384" => Algorithm::RS384,
            "RS512" => Algorithm::RS512,
            "ES256" => Algorithm::ES256,
            "ES384" => Algorithm::ES384,
            "PS256" => Algorithm::PS256,
            "PS384" => Algorithm::PS384,
            "PS512" => Algorithm::PS512,
            "EdDSA" => Algorithm::EdDSA,
            "HS256" => Algorithm::HS256,
            "HS384" => Algorithm::HS384,
            "HS512" => Algorithm::HS512,
            other => {
                return Err(JwksError::InvalidConfig(format!(
                    "unsupported JWS algorithm {other:?}"
                )));
            }
        };
        if !parsed.contains(&alg) {
            parsed.push(alg);
        }
    }
    if parsed.is_empty() {
        return Err(JwksError::InvalidConfig(
            "at least one JWS algorithm must be configured".to_owned(),
        ));
    }
    Ok(parsed)
}

fn path_matches_prefix(req_path: &str, prefix: &str) -> bool {
    if prefix == "/" || prefix == "*" {
        return true;
    }
    let req_norm = vertebra_core::router::normalize_request_path(req_path);
    let req = req_norm.as_ref();
    if let Some(raw_prefix) = prefix.strip_suffix('*') {
        let pref_collapsed = vertebra_core::router::collapse_repeated_slashes(raw_prefix);
        let pref = pref_collapsed.as_ref();
        if pref.is_empty() || pref == "/" {
            return true;
        }
        if let Some(trimmed) = pref.strip_suffix('/') {
            return req == trimmed
                || req
                    .strip_prefix(trimmed)
                    .is_some_and(|rest| rest.starts_with('/'));
        }
        return req.starts_with(pref);
    }
    let pref_norm = vertebra_core::router::normalize_request_path(prefix);
    let pref = pref_norm.as_ref();
    if pref == "/" {
        return true;
    }
    req == pref
        || req
            .strip_prefix(pref)
            .is_some_and(|rest| rest.starts_with('/'))
}

#[cfg(test)]
mod tests {
    use super::*;
    use base64::Engine as _;
    use jsonwebtoken::{EncodingKey, Header, encode};
    use rcgen::{KeyPair, PKCS_ECDSA_P256_SHA256};
    use std::time::{SystemTime, UNIX_EPOCH};

    fn now_secs() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs()
    }

    #[derive(Serialize)]
    struct TestClaims<'a> {
        sub: Option<&'a str>,
        iss: Option<&'a str>,
        aud: Option<&'a str>,
        exp: u64,
        #[serde(skip_serializing_if = "Option::is_none")]
        nbf: Option<u64>,
        role: &'a str,
    }

    fn make_ec_keypair_jwk(kid: Option<&str>) -> (EncodingKey, serde_json::Value) {
        let key_pair = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256).unwrap();
        let pkcs8 = key_pair.serialize_der();
        let encoding_key = EncodingKey::from_ec_der(&pkcs8);

        let raw = key_pair.public_key_raw();
        let point = &raw[raw.len() - 65..];
        assert_eq!(point[0], 0x04);
        let x = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(&point[1..33]);
        let y = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(&point[33..65]);
        let mut jwk = serde_json::json!({
            "kty": "EC",
            "crv": "P-256",
            "alg": "ES256",
            "use": "sig",
            "x": x,
            "y": y,
        });
        if let Some(kid) = kid {
            jwk["kid"] = serde_json::Value::String(kid.to_owned());
        }
        (encoding_key, jwk)
    }

    fn make_hs256_jwk(secret: &[u8], kid: &str) -> serde_json::Value {
        serde_json::json!({
            "kty": "oct",
            "k": base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(secret),
            "alg": "HS256",
            "use": "sig",
            "kid": kid,
        })
    }

    fn bearer_headers(token: &str) -> HeaderMap {
        let mut headers = HeaderMap::new();
        headers.insert(
            http::header::AUTHORIZATION,
            HeaderValue::from_str(&format!("Bearer {token}")).unwrap(),
        );
        headers
    }

    #[test]
    fn config_rejects_none_and_empty_algorithms() {
        let none_cfg = JwksConfig {
            static_jwks_json: Some(r#"{"keys":[]}"#.to_owned()),
            algorithms: vec!["RS256".to_owned(), "none".to_owned()],
            ..JwksConfig::default()
        };
        assert!(JwksVerifier::from_config(none_cfg).is_err());

        let empty_cfg = JwksConfig {
            static_jwks_json: Some(r#"{"keys":[]}"#.to_owned()),
            algorithms: Vec::new(),
            ..JwksConfig::default()
        };
        assert!(JwksVerifier::from_config(empty_cfg).is_err());
    }

    #[tokio::test]
    async fn verifies_ec_jwt_validates_claims_and_handles_single_key_fallback() {
        let (enc_key, jwk) = make_ec_keypair_jwk(Some("ec-1"));
        let jwks_json = serde_json::json!({ "keys": [jwk] }).to_string();

        let verifier = JwksVerifier::from_config(JwksConfig {
            static_jwks_json: Some(jwks_json),
            issuers: vec!["https://issuer.test".to_owned()],
            audiences: vec!["api.test".to_owned()],
            ..JwksConfig::default()
        })
        .expect("valid static JWKS");

        let mut header = Header::new(Algorithm::ES256);
        header.kid = Some("ec-1".to_owned());
        let claims = TestClaims {
            sub: Some("user-42"),
            iss: Some("https://issuer.test"),
            aud: Some("api.test"),
            exp: now_secs() + 300,
            nbf: None,
            role: "admin",
        };
        let token = encode(&header, &claims, &enc_key).unwrap();

        let verified = verifier
            .verify_headers_for_ingress(&bearer_headers(&token))
            .await
            .expect("valid token")
            .expect("bearer present");
        assert_eq!(verified.subject.as_deref(), Some("user-42"));
        let decoded_bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
            .decode(&verified.claims_header_value)
            .unwrap();
        let decoded: serde_json::Value = serde_json::from_slice(&decoded_bytes).unwrap();
        assert_eq!(decoded["sub"], "user-42");
        assert_eq!(decoded["role"], "admin");

        // Single-key fallback when token omits kid
        let no_kid_header = Header::new(Algorithm::ES256);
        let no_kid_token = encode(&no_kid_header, &claims, &enc_key).unwrap();
        let fallback_verified = verifier
            .verify_headers_for_ingress(&bearer_headers(&no_kid_token))
            .await
            .expect("single-key fallback")
            .expect("bearer present");
        assert_eq!(fallback_verified.subject.as_deref(), Some("user-42"));
    }

    #[tokio::test]
    async fn rejects_hs256_by_default_expired_wrong_issuer_audience_and_ambiguous_kid() {
        let (enc_key_1, jwk_1) = make_ec_keypair_jwk(Some("k1"));
        let (_enc_key_2, jwk_2) = make_ec_keypair_jwk(Some("k2"));
        let hs_jwk = make_hs256_jwk(b"super-secret-key-bytes-for-test-only", "hs1");
        let jwks_json = serde_json::json!({ "keys": [jwk_1, jwk_2, hs_jwk] }).to_string();

        let verifier = JwksVerifier::from_config(JwksConfig {
            static_jwks_json: Some(jwks_json),
            issuers: vec!["https://issuer.test".to_owned()],
            audiences: vec!["api.test".to_owned()],
            leeway_secs: 5,
            ..JwksConfig::default()
        })
        .unwrap();

        // HS256 rejected by default
        let mut hs_header = Header::new(Algorithm::HS256);
        hs_header.kid = Some("hs1".to_owned());
        let valid_claims = TestClaims {
            sub: Some("u1"),
            iss: Some("https://issuer.test"),
            aud: Some("api.test"),
            exp: now_secs() + 120,
            nbf: None,
            role: "user",
        };
        let hs_token = encode(
            &hs_header,
            &valid_claims,
            &EncodingKey::from_secret(b"super-secret-key-bytes-for-test-only").unwrap(),
        )
        .unwrap();
        assert!(matches!(
            verifier
                .verify_headers_for_ingress(&bearer_headers(&hs_token))
                .await,
            Err(JwksError::DisallowedAlgorithm(_))
        ));

        // Missing kid rejected when multiple keys exist
        let no_kid_token =
            encode(&Header::new(Algorithm::ES256), &valid_claims, &enc_key_1).unwrap();
        assert!(matches!(
            verifier
                .verify_headers_for_ingress(&bearer_headers(&no_kid_token))
                .await,
            Err(JwksError::UnknownKey(None))
        ));

        let mut ec_header = Header::new(Algorithm::ES256);
        ec_header.kid = Some("k1".to_owned());

        // Expired token rejected
        let expired_claims = TestClaims {
            exp: now_secs() - 60,
            ..valid_claims
        };
        let expired_token = encode(&ec_header, &expired_claims, &enc_key_1).unwrap();
        assert!(matches!(
            verifier
                .verify_headers_for_ingress(&bearer_headers(&expired_token))
                .await,
            Err(JwksError::InvalidToken(_))
        ));

        // Future nbf rejected
        let future_nbf = TestClaims {
            nbf: Some(now_secs() + 120),
            ..valid_claims
        };
        let nbf_token = encode(&ec_header, &future_nbf, &enc_key_1).unwrap();
        assert!(matches!(
            verifier
                .verify_headers_for_ingress(&bearer_headers(&nbf_token))
                .await,
            Err(JwksError::InvalidToken(_))
        ));

        // Wrong issuer rejected
        let wrong_iss = TestClaims {
            iss: Some("https://evil.test"),
            ..valid_claims
        };
        let iss_token = encode(&ec_header, &wrong_iss, &enc_key_1).unwrap();
        assert!(matches!(
            verifier
                .verify_headers_for_ingress(&bearer_headers(&iss_token))
                .await,
            Err(JwksError::InvalidToken(_))
        ));

        // Missing issuer rejected when issuers configured
        let missing_iss = TestClaims {
            iss: None,
            ..valid_claims
        };
        let missing_iss_token = encode(&ec_header, &missing_iss, &enc_key_1).unwrap();
        assert!(matches!(
            verifier
                .verify_headers_for_ingress(&bearer_headers(&missing_iss_token))
                .await,
            Err(JwksError::InvalidToken(_))
        ));

        // Wrong audience rejected
        let wrong_aud = TestClaims {
            aud: Some("other.test"),
            ..valid_claims
        };
        let aud_token = encode(&ec_header, &wrong_aud, &enc_key_1).unwrap();
        assert!(matches!(
            verifier
                .verify_headers_for_ingress(&bearer_headers(&aud_token))
                .await,
            Err(JwksError::InvalidToken(_))
        ));

        // Missing audience rejected when audiences configured
        let missing_aud = TestClaims {
            aud: None,
            ..valid_claims
        };
        let missing_aud_token = encode(&ec_header, &missing_aud, &enc_key_1).unwrap();
        assert!(matches!(
            verifier
                .verify_headers_for_ingress(&bearer_headers(&missing_aud_token))
                .await,
            Err(JwksError::InvalidToken(_))
        ));
    }

    #[test]
    fn path_matching_and_bearer_extraction_work_as_expected() {
        let verifier = JwksVerifier::from_config(JwksConfig {
            static_jwks_json: Some(
                serde_json::json!({ "keys": [make_ec_keypair_jwk(Some("k1")).1] }).to_string(),
            ),
            protected_prefixes: vec!["/api".to_owned(), "/admin/*".to_owned()],
            exclude_paths: vec!["/healthz".to_owned(), "/api/public/*".to_owned()],
            ..JwksConfig::default()
        })
        .unwrap();

        assert!(!verifier.should_verify_path("/healthz"));
        assert!(!verifier.should_verify_path("/api/public/info"));
        assert!(!verifier.should_verify_path("/apiv2/users"));
        assert!(!verifier.should_verify_path("/static/app.js"));
        assert!(verifier.should_verify_path("/api"));
        assert!(verifier.should_verify_path("/api/users"));
        assert!(verifier.should_verify_path("/admin/panel"));

        let mut hdrs = HeaderMap::new();
        assert!(matches!(extract_bearer_token(&hdrs), Ok(None)));

        hdrs.insert(
            http::header::AUTHORIZATION,
            HeaderValue::from_static("Basic abc"),
        );
        assert!(matches!(extract_bearer_token(&hdrs), Ok(None)));

        hdrs.insert(
            http::header::AUTHORIZATION,
            HeaderValue::from_static("Bearer"),
        );
        assert!(matches!(
            extract_bearer_token(&hdrs),
            Err(JwksError::MalformedAuthHeader)
        ));

        hdrs.insert(
            http::header::AUTHORIZATION,
            HeaderValue::from_static("bearer  tok.en.sig "),
        );
        assert_eq!(extract_bearer_token(&hdrs).unwrap(), Some("tok.en.sig"));
    }

    #[tokio::test]
    async fn verify_headers_for_ingress_handles_subject_and_payload_edge_cases() {
        let secret = b"ingress-parity-test-secret-bytes-32";
        let hs_jwk = make_hs256_jwk(secret, "hs-parity");
        let jwks_json = serde_json::json!({ "keys": [hs_jwk] }).to_string();
        let verifier = JwksVerifier::from_config(JwksConfig {
            static_jwks_json: Some(jwks_json),
            algorithms: vec!["HS256".to_owned()],
            issuers: vec!["https://issuer.test".to_owned()],
            audiences: vec!["api.test".to_owned()],
            leeway_secs: 5,
            ..JwksConfig::default()
        })
        .unwrap();

        let enc_key = EncodingKey::from_secret(secret).unwrap();
        let mut header = Header::new(Algorithm::HS256);
        header.kid = Some("hs-parity".to_owned());

        // Missing Authorization header returns Ok(None).
        assert_eq!(
            verifier
                .verify_headers_for_ingress(&HeaderMap::new())
                .await
                .unwrap(),
            None
        );

        // Valid token trims subject and preserves the raw unpadded payload segment.
        let valid_claims = TestClaims {
            sub: Some("  user-99  "),
            iss: Some("https://issuer.test"),
            aud: Some("api.test"),
            exp: now_secs() + 120,
            nbf: None,
            role: "editor",
        };
        let valid_token = encode(&header, &valid_claims, &enc_key).unwrap();
        let expected_segment = valid_token.split('.').nth(1).unwrap();
        let ingress = verifier
            .verify_headers_for_ingress(&bearer_headers(&valid_token))
            .await
            .unwrap()
            .expect("verified ingress");
        assert_eq!(ingress.subject.as_deref(), Some("user-99"));
        assert!(!ingress.claims_header_value.contains('='));
        assert_eq!(ingress.claims_header_value, expected_segment);

        let mut h_ingress = HeaderMap::new();
        verifier.inject_ingress_identity_headers(&mut h_ingress, &ingress);
        assert_eq!(h_ingress[DEFAULT_JWKS_CLAIMS_HEADER], expected_segment);
        assert_eq!(h_ingress[DEFAULT_JWKS_SUBJECT_HEADER], "user-99");

        // Scalar non-string and blank sub claims yield subject = None without erroring.
        for sub_val in [
            serde_json::json!(12345),
            serde_json::json!(null),
            serde_json::json!(true),
            serde_json::json!("   "),
        ] {
            let claims = serde_json::json!({
                "sub": sub_val,
                "iss": "https://issuer.test",
                "aud": "api.test",
                "exp": now_secs() + 120,
            });
            let token = encode(&header, &claims, &enc_key).unwrap();
            let verified = verifier
                .verify_headers_for_ingress(&bearer_headers(&token))
                .await
                .unwrap()
                .expect("verified ingress");
            assert_eq!(verified.subject, None);
            assert_eq!(
                verified.claims_header_value,
                token.split('.').nth(1).unwrap()
            );
            let mut injected = HeaderMap::new();
            verifier.inject_ingress_identity_headers(&mut injected, &verified);
            assert!(!injected.contains_key(DEFAULT_JWKS_SUBJECT_HEADER));
        }

        // Container sub values and escaped keys/values are handled by IngressJwtClaims directly
        // (jsonwebtoken's internal ClaimsForValidation rejects container-valued `sub` claims).
        for raw in [r#"{"sub":["a"],"x":1}"#, r#"{"sub":{"id":"a"},"x":1}"#] {
            let parsed: IngressJwtClaims = serde_json::from_str(raw).unwrap();
            assert_eq!(parsed.subject, None);
        }
        let escaped: IngressJwtClaims =
            serde_json::from_str(r#"{"\u0073ub":"  u\u0031  ","extra":{"k":[1,2]}}"#).unwrap();
        assert_eq!(escaped.subject.as_deref(), Some("u1"));

        // Non-object JSON payloads (including 0- and 1-element arrays) are rejected.
        let non_obj_verifier = JwksVerifier::from_config(JwksConfig {
            static_jwks_json: Some(
                serde_json::json!({ "keys": [make_hs256_jwk(secret, "hs-parity")] }).to_string(),
            ),
            algorithms: vec!["HS256".to_owned()],
            ..JwksConfig::default()
        })
        .unwrap();
        for payload in [
            serde_json::json!([]),
            serde_json::json!(["user"]),
            serde_json::json!([1, 2, 3]),
        ] {
            let array_token = encode(&header, &payload, &enc_key).unwrap();
            assert!(matches!(
                non_obj_verifier
                    .verify_token_for_ingress(&array_token)
                    .await,
                Err(JwksError::InvalidToken(_))
            ));
        }

        // Expired, wrong-iss, wrong-aud are rejected by the ingress path.
        for bad_claims in [
            TestClaims {
                exp: now_secs() - 60,
                ..valid_claims
            },
            TestClaims {
                iss: Some("https://evil.test"),
                ..valid_claims
            },
            TestClaims {
                aud: Some("wrong.test"),
                ..valid_claims
            },
        ] {
            let bad_token = encode(&header, &bad_claims, &enc_key).unwrap();
            assert!(matches!(
                verifier.verify_token_for_ingress(&bad_token).await,
                Err(JwksError::InvalidToken(_))
            ));
        }

        // Padded base64url payload segment is trimmed of trailing '='
        assert_eq!(
            extract_payload_segment("hdr.eyJzdWIiOiJhIn0==.sig").unwrap(),
            "eyJzdWIiOiJhIn0"
        );
    }

    #[tokio::test]
    async fn enforces_https_remote_uri_single_auth_header_key_ops_alg_and_normalized_paths() {
        // Remote plain HTTP JWKS URI is rejected while loopback HTTP and remote HTTPS succeed.
        assert!(
            JwksVerifier::from_config(JwksConfig {
                jwks_uri: Some("http://auth.example.com/.well-known/jwks.json".to_owned()),
                ..JwksConfig::default()
            })
            .is_err()
        );
        assert!(
            JwksVerifier::from_config(JwksConfig {
                jwks_uri: Some("http://127.0.0.1:8080/.well-known/jwks.json".to_owned()),
                ..JwksConfig::default()
            })
            .is_ok()
        );
        assert!(
            JwksVerifier::from_config(JwksConfig {
                jwks_uri: Some("https://auth.example.com/.well-known/jwks.json".to_owned()),
                ..JwksConfig::default()
            })
            .is_ok()
        );

        // Duplicate Authorization headers are rejected as malformed.
        let mut dup_auth = HeaderMap::new();
        dup_auth.append(
            http::header::AUTHORIZATION,
            HeaderValue::from_static("Bearer tok.one.sig"),
        );
        dup_auth.append(
            http::header::AUTHORIZATION,
            HeaderValue::from_static("Bearer tok.two.sig"),
        );
        assert!(matches!(
            extract_bearer_token(&dup_auth),
            Err(JwksError::MalformedAuthHeader)
        ));

        // Keys without `verify` in `key_ops` are skipped, and JWK `alg` mismatches are rejected.
        let (enc_key, mut jwk_sign_only) = make_ec_keypair_jwk(Some("sign-only"));
        jwk_sign_only["key_ops"] = serde_json::json!(["sign"]);
        let (_, mut jwk_verify) = make_ec_keypair_jwk(Some("verify-es256"));
        jwk_verify["key_ops"] = serde_json::json!(["verify"]);
        let hs_secret = b"key-alg-mismatch-secret-bytes-0123456";
        let mut hs_jwk = make_hs256_jwk(hs_secret, "hs-256-only");
        hs_jwk["key_ops"] = serde_json::json!(["verify"]);

        let verifier = JwksVerifier::from_config(JwksConfig {
            static_jwks_json: Some(
                serde_json::json!({ "keys": [jwk_sign_only, jwk_verify, hs_jwk] }).to_string(),
            ),
            algorithms: vec!["ES256".to_owned(), "HS256".to_owned(), "HS384".to_owned()],
            protected_prefixes: vec!["/api/".to_owned()],
            ..JwksConfig::default()
        })
        .unwrap();

        let claims = TestClaims {
            sub: Some("u1"),
            iss: None,
            aud: None,
            exp: now_secs() + 120,
            nbf: None,
            role: "user",
        };
        let mut sign_only_hdr = Header::new(Algorithm::ES256);
        sign_only_hdr.kid = Some("sign-only".to_owned());
        let sign_only_tok = encode(&sign_only_hdr, &claims, &enc_key).unwrap();
        assert!(matches!(
            verifier.verify_token_for_ingress(&sign_only_tok).await,
            Err(JwksError::UnknownKey(_))
        ));

        let mut mismatch_hdr = Header::new(Algorithm::HS384);
        mismatch_hdr.kid = Some("hs-256-only".to_owned());
        let mismatch_tok = encode(
            &mismatch_hdr,
            &claims,
            &EncodingKey::from_secret(hs_secret).unwrap(),
        )
        .unwrap();
        assert!(matches!(
            verifier.verify_token_for_ingress(&mismatch_tok).await,
            Err(JwksError::DisallowedAlgorithm(_))
        ));

        // Path normalization collapses `//` and folds trailing `/` consistently, and excludes
        // `/__vertebra/health` by default.
        assert!(!verifier.should_verify_path("/__vertebra/health"));
        assert!(!verifier.should_verify_path("//__vertebra/health"));
        assert!(verifier.should_verify_path("//api/users"));
        assert!(verifier.should_verify_path("/api"));
        assert!(verifier.should_verify_path("//api/"));
    }
}
