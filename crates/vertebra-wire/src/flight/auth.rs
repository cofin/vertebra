//! Authentication providers and principal extraction for Arrow Flight and Flight SQL.

use std::sync::Arc;

use base64::Engine as _;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use tonic::Status;
use tonic::metadata::MetadataMap;
use vertebra_db::BoxFuture;
use vertebra_http::jwks::JwksVerifier;
use vertebra_http::server::StreamingRequestContext;
use vertebra_http::tls::ClientIdentity;

/// Verified caller identity propagated to [`super::FlightBackend`] and
/// [`super::sql::FlightSqlService`] RPC handlers.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct FlightPrincipal {
    /// Verified JWT `sub` claim or custom authentication subject, if present.
    pub subject: Option<String>,
    /// Decoded UTF-8 JSON string of verified JWT claims, if authenticated via JWKS.
    pub claims_json: Option<String>,
    /// Verified peer X.509 certificate identity extracted from mTLS, if present.
    pub mtls_identity: Option<ClientIdentity>,
}

impl FlightPrincipal {
    /// Derive an unambiguous, length-prefixed ownership key used to isolate prepared-statement
    /// handles per principal (incorporating JWT `iss` when present, `sub`, and mTLS fingerprint).
    #[must_use]
    pub fn owner_key(&self) -> String {
        fn push_tagged(out: &mut String, tag: &str, value: Option<&str>) {
            use std::fmt::Write as _;
            match value {
                Some(v) => {
                    let _ = write!(out, "{tag}:{}:{v};", v.len());
                }
                None => {
                    let _ = write!(out, "{tag}:-;");
                }
            }
        }

        let issuer = self.claims_json.as_deref().and_then(|raw| {
            serde_json::from_str::<serde_json::Value>(raw)
                .ok()
                .and_then(|v| v.get("iss").and_then(|iss| iss.as_str()).map(str::to_owned))
        });
        let mtls_fp = self
            .mtls_identity
            .as_ref()
            .map(|id| id.sha256_fingerprint.as_str());

        let mut key = String::with_capacity(64);
        push_tagged(&mut key, "iss", issuer.as_deref());
        push_tagged(&mut key, "sub", self.subject.as_deref());
        push_tagged(&mut key, "mtls", mtls_fp);
        if issuer.is_none() && self.subject.is_none() && mtls_fp.is_none() {
            push_tagged(&mut key, "claims", self.claims_json.as_deref());
        }
        key
    }
}

/// Pluggable authentication provider for Arrow Flight and Flight SQL RPCs.
pub trait FlightAuthProvider: Send + Sync {
    /// Authenticate incoming gRPC metadata and optional verified mTLS peer identity.
    fn authenticate<'a>(
        &'a self,
        metadata: &'a MetadataMap,
        peer_identity: Option<&'a ClientIdentity>,
    ) -> BoxFuture<'a, Result<FlightPrincipal, Status>>;
}

/// Permissive authenticator allowing anonymous requests while forwarding mTLS peer identity.
#[derive(Debug, Default, Clone, Copy)]
pub struct AllowAnonymousFlightAuth;

impl FlightAuthProvider for AllowAnonymousFlightAuth {
    fn authenticate<'a>(
        &'a self,
        _metadata: &'a MetadataMap,
        peer_identity: Option<&'a ClientIdentity>,
    ) -> BoxFuture<'a, Result<FlightPrincipal, Status>> {
        let mtls_identity = peer_identity.cloned();
        Box::pin(async move {
            Ok(FlightPrincipal {
                subject: None,
                claims_json: None,
                mtls_identity,
            })
        })
    }
}

/// Fail-closed Bearer JWT authenticator backed by `vertebra-http`'s [`JwksVerifier`].
///
/// Decodes the base64url (no-pad) `VerifiedJwtIngress.claims_header_value` into UTF-8 JSON for
/// [`FlightPrincipal::claims_json`], returning `Status::unauthenticated` on missing, malformed,
/// duplicate, expired, invalid, or undecodable tokens.
#[derive(Clone)]
pub struct JwksFlightAuth(pub Arc<JwksVerifier>);

impl std::fmt::Debug for JwksFlightAuth {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("JwksFlightAuth").finish_non_exhaustive()
    }
}

impl JwksFlightAuth {
    /// Wrap an `Arc<JwksVerifier>` as a fail-closed Arrow Flight authenticator.
    #[must_use]
    pub fn new(verifier: Arc<JwksVerifier>) -> Self {
        Self(verifier)
    }
}

fn extract_bearer_from_metadata(metadata: &MetadataMap) -> Result<&str, Status> {
    let mut values = metadata.get_all("authorization").iter();
    let Some(first) = values.next() else {
        return Err(Status::unauthenticated("Missing bearer token"));
    };
    if values.next().is_some() {
        return Err(Status::unauthenticated("Malformed authorization header"));
    }
    let raw = first
        .to_str()
        .map_err(|_| Status::unauthenticated("Malformed authorization header"))?;
    let trimmed = raw.trim();
    let Some((scheme, rest)) = trimmed.split_once(char::is_whitespace) else {
        return Err(Status::unauthenticated("Malformed authorization header"));
    };
    if !scheme.eq_ignore_ascii_case("bearer") {
        return Err(Status::unauthenticated("Missing bearer token"));
    }
    let token = rest.trim();
    if token.is_empty() {
        return Err(Status::unauthenticated("Malformed authorization header"));
    }
    Ok(token)
}

/// Decode base64url (no-pad) JWT claims into a UTF-8 JSON string, failing closed on error.
pub(crate) fn decode_claims_b64url_json(encoded: &str) -> Result<String, Status> {
    let bytes = URL_SAFE_NO_PAD
        .decode(encoded.as_bytes())
        .map_err(|_| Status::unauthenticated("Invalid bearer token claims encoding"))?;
    String::from_utf8(bytes)
        .map_err(|_| Status::unauthenticated("Invalid bearer token claims UTF-8"))
}

impl FlightAuthProvider for JwksFlightAuth {
    fn authenticate<'a>(
        &'a self,
        metadata: &'a MetadataMap,
        peer_identity: Option<&'a ClientIdentity>,
    ) -> BoxFuture<'a, Result<FlightPrincipal, Status>> {
        let mtls_identity = peer_identity.cloned();
        Box::pin(async move {
            let token = extract_bearer_from_metadata(metadata)?;
            let verified = self
                .0
                .verify_token_for_ingress(token)
                .await
                .map_err(|err| Status::unauthenticated(err.client_message()))?;
            let claims_json = decode_claims_b64url_json(&verified.claims_header_value)?;
            Ok(FlightPrincipal {
                subject: verified.subject,
                claims_json: Some(claims_json),
                mtls_identity,
            })
        })
    }
}

/// Extract verified mTLS [`ClientIdentity`] from a `tonic::Request`'s extensions propagated by
/// `vertebra-http`'s streaming pass-through layer.
pub(crate) fn extract_peer_identity<T>(request: &tonic::Request<T>) -> Option<&ClientIdentity> {
    request
        .extensions()
        .get::<Arc<ClientIdentity>>()
        .map(Arc::as_ref)
        .or_else(|| {
            request
                .extensions()
                .get::<StreamingRequestContext>()
                .and_then(|ctx| ctx.peer_identity.as_deref())
        })
}

#[cfg(test)]
mod tests {
    use std::net::{IpAddr, Ipv4Addr, SocketAddr};
    use std::time::{SystemTime, UNIX_EPOCH};

    use jsonwebtoken::{Algorithm, EncodingKey, Header, encode};
    use rcgen::{KeyPair, PKCS_ECDSA_P256_SHA256};
    use serde_json::json;
    use tonic::Code;
    use tonic::metadata::MetadataValue;
    use vertebra_http::jwks::JwksConfig;

    use super::*;

    fn es256_key_and_jwks(kid: &str) -> (EncodingKey, String) {
        let key_pair = KeyPair::generate_for(&PKCS_ECDSA_P256_SHA256).expect("generate P-256 key");
        let pkcs8 = key_pair.serialize_der();
        let raw = key_pair.public_key_raw();
        let point = &raw[raw.len() - 65..];
        assert_eq!(point[0], 0x04);
        let x = URL_SAFE_NO_PAD.encode(&point[1..33]);
        let y = URL_SAFE_NO_PAD.encode(&point[33..65]);
        let jwks = json!({
            "keys": [{
                "kty": "EC",
                "crv": "P-256",
                "use": "sig",
                "alg": "ES256",
                "kid": kid,
                "x": x,
                "y": y
            }]
        })
        .to_string();
        let enc = EncodingKey::from_ec_der(&pkcs8);
        (enc, jwks)
    }

    fn sign_es256(enc: &EncodingKey, kid: &str, claims: &serde_json::Value) -> String {
        let mut header = Header::new(Algorithm::ES256);
        header.kid = Some(kid.to_owned());
        encode(&header, claims, enc).expect("sign JWT")
    }

    fn now_secs() -> u64 {
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_secs()
    }

    #[tokio::test]
    async fn jwks_flight_auth_decodes_json_claims_and_propagates_mtls() {
        let (enc, jwks_json) = es256_key_and_jwks("flight-k1");
        let verifier = Arc::new(
            JwksVerifier::from_config(JwksConfig {
                static_jwks_json: Some(jwks_json),
                algorithms: vec!["ES256".to_owned()],
                ..JwksConfig::default()
            })
            .expect("jwks verifier"),
        );
        let auth = JwksFlightAuth::new(verifier);

        let token = sign_es256(
            &enc,
            "flight-k1",
            &json!({
                "sub": "analyst@example.com",
                "role": "reader",
                "exp": now_secs() + 600,
            }),
        );

        let mut metadata = MetadataMap::new();
        metadata.insert(
            "authorization",
            MetadataValue::try_from(format!("Bearer {token}")).unwrap(),
        );
        let peer = ClientIdentity {
            subject_cn: Some("client.internal".to_owned()),
            subject_alt_names: vec!["spiffe://cluster/ns/data/sa/reader".to_owned()],
            sha256_fingerprint: "abc123".to_owned(),
        };

        let principal = auth
            .authenticate(&metadata, Some(&peer))
            .await
            .expect("valid token must authenticate");
        assert_eq!(principal.subject.as_deref(), Some("analyst@example.com"));
        assert_eq!(principal.mtls_identity.as_ref(), Some(&peer));

        let claims_raw = principal.claims_json.as_deref().expect("claims_json");
        let parsed: serde_json::Value =
            serde_json::from_str(claims_raw).expect("claims_json must be decoded UTF-8 JSON");
        assert_eq!(parsed["sub"], "analyst@example.com");
        assert_eq!(parsed["role"], "reader");
    }

    #[tokio::test]
    async fn jwks_flight_auth_rejects_missing_expired_tampered_and_duplicate_headers() {
        let (enc, jwks_json) = es256_key_and_jwks("flight-k2");
        let verifier = Arc::new(
            JwksVerifier::from_config(JwksConfig {
                static_jwks_json: Some(jwks_json),
                algorithms: vec!["ES256".to_owned()],
                leeway_secs: 0,
                ..JwksConfig::default()
            })
            .expect("jwks verifier"),
        );
        let auth = JwksFlightAuth::new(verifier);

        // Missing header
        let empty = MetadataMap::new();
        let err = auth.authenticate(&empty, None).await.unwrap_err();
        assert_eq!(err.code(), Code::Unauthenticated);

        // Expired token
        let expired = sign_es256(
            &enc,
            "flight-k2",
            &json!({
                "sub": "old",
                "exp": now_secs().saturating_sub(120),
            }),
        );
        let mut md_exp = MetadataMap::new();
        md_exp.insert(
            "authorization",
            MetadataValue::try_from(format!("Bearer {expired}")).unwrap(),
        );
        let err = auth.authenticate(&md_exp, None).await.unwrap_err();
        assert_eq!(err.code(), Code::Unauthenticated);

        // Tampered token
        let valid = sign_es256(
            &enc,
            "flight-k2",
            &json!({
                "sub": "ok",
                "exp": now_secs() + 600,
            }),
        );
        let mut tampered = valid.clone();
        tampered.push('x');
        let mut md_tampered = MetadataMap::new();
        md_tampered.insert(
            "authorization",
            MetadataValue::try_from(format!("Bearer {tampered}")).unwrap(),
        );
        let err = auth.authenticate(&md_tampered, None).await.unwrap_err();
        assert_eq!(err.code(), Code::Unauthenticated);

        // Duplicate authorization headers
        let mut md_dup = MetadataMap::new();
        md_dup.append(
            "authorization",
            MetadataValue::try_from(format!("Bearer {valid}")).unwrap(),
        );
        md_dup.append(
            "authorization",
            MetadataValue::try_from(format!("Bearer {valid}")).unwrap(),
        );
        let err = auth.authenticate(&md_dup, None).await.unwrap_err();
        assert_eq!(err.code(), Code::Unauthenticated);
    }

    #[test]
    fn decode_claims_b64url_json_fails_closed_on_bad_base64_or_utf8() {
        let bad_b64 = decode_claims_b64url_json("%%%not-base64%%%").unwrap_err();
        assert_eq!(bad_b64.code(), Code::Unauthenticated);

        let non_utf8_b64 = URL_SAFE_NO_PAD.encode([0xFF, 0xFE, 0xFD]);
        let bad_utf8 = decode_claims_b64url_json(&non_utf8_b64).unwrap_err();
        assert_eq!(bad_utf8.code(), Code::Unauthenticated);
    }

    #[test]
    fn extract_peer_identity_reads_from_streaming_request_context() {
        let identity = Arc::new(ClientIdentity {
            subject_cn: Some("mtls-user".to_owned()),
            subject_alt_names: Vec::new(),
            sha256_fingerprint: "deadbeef".to_owned(),
        });
        let mut req = tonic::Request::new(());
        req.extensions_mut().insert(StreamingRequestContext {
            peer_addr: SocketAddr::new(IpAddr::V4(Ipv4Addr::LOCALHOST), 4321),
            secure: true,
            peer_identity: Some(Arc::clone(&identity)),
            trace_context: None,
            grpc_timeout: None,
        });
        assert_eq!(extract_peer_identity(&req), Some(identity.as_ref()));
    }
}
