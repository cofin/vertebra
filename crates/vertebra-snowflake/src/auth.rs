//! Pure-Rust Snowflake key-pair RS256 JWT signing and password/MFA session authentication.

use std::fmt;
use std::sync::{Mutex, PoisonError};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use aws_lc_rs::rsa::KeyPair as RsaKeyPair;
use aws_lc_rs::signature::KeyPair as _;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STD;
use jsonwebtoken::{Algorithm, EncodingKey, Header, encode};
use pkcs8::der::asn1::{BitStringRef, ObjectIdentifier};
use pkcs8::der::pem::PemLabel as _;
use pkcs8::der::zeroize::Zeroizing;
use pkcs8::der::{AnyRef, Encode as _};
use pkcs8::spki::{AlgorithmIdentifierRef, SubjectPublicKeyInfoRef};
use pkcs8::{EncryptedPrivateKeyInfoRef, LineEnding, PrivateKeyInfoRef, SecretDocument};
use reqwest::header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE, USER_AGENT};
use serde::{Deserialize, Serialize};
use sha2::{Digest as _, Sha256};
use url::Url;
use uuid::Uuid;

use crate::config::{normalize_account_for_jwt, validate_identifier_no_ctl};
use crate::errors::{SnowflakeError, sanitize_secret_text};

/// RSA encryption OID (`1.2.840.113549.1.1.1`) used for SPKI public key encoding.
const RSA_ENCRYPTION_OID: ObjectIdentifier = ObjectIdentifier::new_unwrap("1.2.840.113549.1.1.1");

/// Lifetime of generated Snowflake key-pair JWTs (`59` minutes, matching Snowflake's 1-hour cap).
pub const JWT_LIFETIME_SECS: u64 = 3540;

/// Pre-expiry refresh margin triggering a fresh JWT before `exp` (`60` seconds).
pub const JWT_REFRESH_MARGIN_SECS: u64 = 60;

#[derive(Debug, Serialize, Deserialize)]
struct SnowflakeJwtClaims {
    iss: String,
    sub: String,
    iat: u64,
    exp: u64,
}

struct CachedJwt {
    token: Zeroizing<String>,
    expires_at: Instant,
    exp_unix: u64,
}

/// Pure-Rust Snowflake key-pair RS256 JWT signer with SPKI SHA-256 fingerprint and caching.
pub struct KeyPairJwtSigner {
    qualified_user: String,
    issuer: String,
    fingerprint: String,
    encoding_key: EncodingKey,
    cache: Mutex<Option<CachedJwt>>,
}

impl fmt::Debug for KeyPairJwtSigner {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("KeyPairJwtSigner")
            .field("qualified_user", &self.qualified_user)
            .field("fingerprint", &self.fingerprint)
            .field("encoding_key", &"[REDACTED]")
            .finish()
    }
}

fn encode_rsa_spki_der(pkcs1_public_key_der: &[u8]) -> Result<Vec<u8>, SnowflakeError> {
    let algorithm = AlgorithmIdentifierRef {
        oid: RSA_ENCRYPTION_OID,
        parameters: Some(AnyRef::NULL),
    };
    let subject_public_key = BitStringRef::from_bytes(pkcs1_public_key_der).map_err(|err| {
        SnowflakeError::Auth(format!("failed encoding RSA public key bit string: {err}"))
    })?;
    let spki = SubjectPublicKeyInfoRef {
        algorithm,
        subject_public_key,
    };
    spki.to_der()
        .map_err(|err| SnowflakeError::Auth(format!("failed encoding RSA SPKI DER: {err}")))
}

fn decode_pkcs8_pem(
    private_key_pem: &[u8],
    passphrase: Option<&str>,
) -> Result<(SecretDocument, Zeroizing<String>), SnowflakeError> {
    let pem_text = std::str::from_utf8(private_key_pem).map_err(|_| {
        SnowflakeError::Auth("Snowflake private key PEM must be valid UTF-8".to_string())
    })?;
    let trimmed = pem_text.trim();
    if trimmed.is_empty() {
        return Err(SnowflakeError::Auth(
            "Snowflake private key PEM must not be empty".to_string(),
        ));
    }

    let (label, doc) = SecretDocument::from_pem(trimmed).map_err(|_| {
        SnowflakeError::Auth("failed to parse Snowflake private key PEM".to_string())
    })?;

    if label == EncryptedPrivateKeyInfoRef::PEM_LABEL {
        let Some(pass) = passphrase.filter(|p| !p.is_empty()) else {
            return Err(SnowflakeError::Auth(
                "encrypted PKCS#8 private key requires a passphrase".to_string(),
            ));
        };
        let enc_info = EncryptedPrivateKeyInfoRef::try_from(doc.as_bytes()).map_err(|_| {
            SnowflakeError::Auth("invalid encrypted PKCS#8 private key structure".to_string())
        })?;
        let decrypted = enc_info.decrypt(pass.as_bytes()).map_err(|_| {
            SnowflakeError::Auth(
                "failed to decrypt PKCS#8 private key (invalid passphrase or unsupported cipher)"
                    .to_string(),
            )
        })?;
        let plain_pem = decrypted
            .to_pem(PrivateKeyInfoRef::PEM_LABEL, LineEnding::LF)
            .map_err(|_| {
                SnowflakeError::Auth("failed to re-encode decrypted PKCS#8 private key".to_string())
            })?;
        return Ok((decrypted, plain_pem));
    }

    if label == PrivateKeyInfoRef::PEM_LABEL {
        let plain_pem = doc
            .to_pem(PrivateKeyInfoRef::PEM_LABEL, LineEnding::LF)
            .map_err(|_| {
                SnowflakeError::Auth("failed to normalize PKCS#8 private key PEM".to_string())
            })?;
        return Ok((doc, plain_pem));
    }

    Err(SnowflakeError::Auth(format!(
        "unsupported private key PEM label `{label}` (expected PKCS#8 PRIVATE KEY or ENCRYPTED PRIVATE KEY)"
    )))
}

impl KeyPairJwtSigner {
    /// Construct a [`KeyPairJwtSigner`] from a PKCS#8 RSA PEM (plaintext or PBES2 encrypted).
    pub fn from_pem(
        account: &str,
        user: &str,
        private_key_pem: &[u8],
        passphrase: Option<&str>,
    ) -> Result<Self, SnowflakeError> {
        let normalized_account = normalize_account_for_jwt(account)?;
        let normalized_user = validate_identifier_no_ctl(user, "user")?.to_ascii_uppercase();
        let qualified_user = format!("{normalized_account}.{normalized_user}");

        let (pkcs8_doc, plain_pem) = decode_pkcs8_pem(private_key_pem, passphrase)?;
        let rsa_keypair = RsaKeyPair::from_pkcs8(pkcs8_doc.as_bytes()).map_err(|_| {
            SnowflakeError::Auth(
                "Snowflake private key must be a valid PKCS#8 RSA private key".to_string(),
            )
        })?;
        let spki_der = encode_rsa_spki_der(rsa_keypair.public_key().as_ref())?;
        let digest = Sha256::digest(&spki_der);
        let fingerprint = format!("SHA256:{}", BASE64_STD.encode(digest));
        let issuer = format!("{qualified_user}.{fingerprint}");

        let encoding_key = EncodingKey::from_rsa_pem(plain_pem.as_bytes()).map_err(|_| {
            SnowflakeError::Auth("failed to load RSA private key for JWT signing".to_string())
        })?;

        Ok(Self {
            qualified_user,
            issuer,
            fingerprint,
            encoding_key,
            cache: Mutex::new(None),
        })
    }

    /// Return the computed `SHA256:<base64>` SPKI public key fingerprint.
    #[must_use]
    pub fn fingerprint(&self) -> &str {
        &self.fingerprint
    }

    /// Return the normalized `<ACCOUNT>.<USER>` JWT subject.
    #[must_use]
    pub fn qualified_user(&self) -> &str {
        &self.qualified_user
    }

    /// Return the full `<ACCOUNT>.<USER>.SHA256:<fp>` JWT issuer.
    #[must_use]
    pub fn issuer(&self) -> &str {
        &self.issuer
    }

    /// Return a cached RS256 JWT, minting a fresh token on cache miss, near-expiry, or `force_refresh`.
    pub fn get_token(&self, force_refresh: bool) -> Result<Zeroizing<String>, SnowflakeError> {
        let now_instant = Instant::now();
        let now_unix = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map_err(|err| SnowflakeError::Auth(format!("system clock error: {err}")))?
            .as_secs();
        let margin = Duration::from_secs(JWT_REFRESH_MARGIN_SECS);
        if !force_refresh {
            let guard = self.cache.lock().unwrap_or_else(PoisonError::into_inner);
            if let Some(entry) = guard.as_ref()
                && now_instant
                    .checked_add(margin)
                    .is_some_and(|threshold| threshold < entry.expires_at)
                && now_unix.saturating_add(JWT_REFRESH_MARGIN_SECS) < entry.exp_unix
            {
                return Ok(entry.token.clone());
            }
        }

        let iat = now_unix;
        let exp = iat.saturating_add(JWT_LIFETIME_SECS);
        let claims = SnowflakeJwtClaims {
            iss: self.issuer.clone(),
            sub: self.qualified_user.clone(),
            iat,
            exp,
        };
        let header = Header::new(Algorithm::RS256);
        let token =
            Zeroizing::new(encode(&header, &claims, &self.encoding_key).map_err(|err| {
                SnowflakeError::Auth(format!("failed to sign Snowflake JWT: {err}"))
            })?);

        let expires_at = now_instant + Duration::from_secs(JWT_LIFETIME_SECS);
        {
            let mut guard = self.cache.lock().unwrap_or_else(PoisonError::into_inner);
            *guard = Some(CachedJwt {
                token: token.clone(),
                expires_at,
                exp_unix: exp,
            });
        }
        Ok(token)
    }
}

struct CachedSession {
    session_token: Zeroizing<String>,
    master_token: Option<Zeroizing<String>>,
    expires_at: Instant,
}

#[derive(Serialize)]
struct LoginRequestEnvelope<'a> {
    data: LoginRequestData<'a>,
}

#[derive(Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
struct LoginRequestData<'a> {
    account_name: &'a str,
    login_name: &'a str,
    password: &'a str,
    client_app_id: &'static str,
    client_app_version: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    passcode: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    authenticator: Option<&'a str>,
}

#[derive(Deserialize)]
struct LoginResponseEnvelope {
    success: bool,
    message: Option<String>,
    code: Option<String>,
    data: Option<LoginResponseData>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct LoginResponseData {
    token: Option<String>,
    session_token: Option<String>,
    master_token: Option<String>,
    #[serde(alias = "validityInSecondsST")]
    validity_in_seconds: Option<u64>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct TokenRenewRequest<'a> {
    old_session_token: &'a str,
    request_type: &'static str,
}

/// Password and MFA session authenticator targeting `/session/v1/login-request` and `/session/token-request`.
pub struct PasswordSessionAuthenticator {
    account: String,
    user: String,
    password: Zeroizing<String>,
    passcode: Option<Zeroizing<String>>,
    authenticator: Option<String>,
    base_url: Url,
    api_http: reqwest::Client,
    user_agent: String,
    cache: Mutex<Option<CachedSession>>,
}

impl fmt::Debug for PasswordSessionAuthenticator {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("PasswordSessionAuthenticator")
            .field("account", &self.account)
            .field("user", &self.user)
            .field("password", &"[REDACTED]")
            .field("passcode", &self.passcode.as_ref().map(|_| "[REDACTED]"))
            .field("authenticator", &self.authenticator)
            .field("base_url", &self.base_url.as_str())
            .finish()
    }
}

impl PasswordSessionAuthenticator {
    /// Construct a password/MFA session authenticator sharing the validated workspace `reqwest::Client`.
    pub fn new(
        account: String,
        user: String,
        password: String,
        passcode: Option<String>,
        authenticator: Option<String>,
        base_url: Url,
        api_http: reqwest::Client,
        user_agent: String,
    ) -> Result<Self, SnowflakeError> {
        let account = validate_identifier_no_ctl(&account, "account")?;
        let user = validate_identifier_no_ctl(&user, "user")?;
        if password.is_empty() {
            return Err(SnowflakeError::Auth(
                "Snowflake password must not be empty".to_string(),
            ));
        }
        Ok(Self {
            account,
            user,
            password: Zeroizing::new(password),
            passcode: passcode.filter(|s| !s.is_empty()).map(Zeroizing::new),
            authenticator: authenticator.filter(|s| !s.trim().is_empty()),
            base_url,
            api_http,
            user_agent,
            cache: Mutex::new(None),
        })
    }

    /// Return an active session token, logging in or renewing via `/session/token-request` as needed.
    pub async fn get_session_token(
        &self,
        force_refresh: bool,
    ) -> Result<Zeroizing<String>, SnowflakeError> {
        let (cached_valid, old_session, master) = {
            let guard = self.cache.lock().unwrap_or_else(PoisonError::into_inner);
            match guard.as_ref() {
                Some(entry) => {
                    let valid = !force_refresh
                        && Instant::now()
                            .checked_add(Duration::from_secs(30))
                            .is_some_and(|t| t < entry.expires_at);
                    (
                        valid.then(|| entry.session_token.clone()),
                        Some(entry.session_token.clone()),
                        entry.master_token.clone(),
                    )
                }
                None => (None, None, None),
            }
        };

        if let Some(token) = cached_valid {
            return Ok(token);
        }

        if let (Some(old_tok), Some(master_tok)) = (old_session, master)
            && let Ok(renewed) = self.renew(&old_tok, &master_tok).await
        {
            return Ok(renewed);
        }

        self.login().await
    }

    async fn login(&self) -> Result<Zeroizing<String>, SnowflakeError> {
        let path = format!("/session/v1/login-request?requestId={}", Uuid::new_v4());
        let url = self.base_url.join(&path).map_err(|err| {
            SnowflakeError::Config(format!("invalid Snowflake login URL `{path}`: {err}"))
        })?;
        let payload = LoginRequestEnvelope {
            data: LoginRequestData {
                account_name: &self.account,
                login_name: &self.user,
                password: self.password.as_str(),
                client_app_id: "Vertebra",
                client_app_version: env!("CARGO_PKG_VERSION"),
                passcode: self.passcode.as_deref().map(String::as_str),
                authenticator: self.authenticator.as_deref(),
            },
        };
        let body_bytes = serde_json::to_vec(&payload).map_err(|err| {
            SnowflakeError::Codec(format!("failed serializing login body: {err}"))
        })?;

        let mut req = self
            .api_http
            .post(url)
            .header(ACCEPT, "application/json")
            .header(CONTENT_TYPE, "application/json")
            .body(body_bytes);
        if !self.user_agent.trim().is_empty() {
            req = req.header(USER_AGENT, self.user_agent.trim());
        }

        let resp = req.send().await.map_err(|err| {
            SnowflakeError::Http(sanitize_secret_text(&format!(
                "Snowflake login request failed: {err}"
            )))
        })?;
        let status = resp.status().as_u16();
        let resp_bytes = resp.bytes().await.map_err(|err| {
            SnowflakeError::Http(sanitize_secret_text(&format!(
                "failed reading Snowflake login response: {err}"
            )))
        })?;

        if !(200..300).contains(&status) {
            return Err(SnowflakeError::Auth(sanitize_secret_text(&format!(
                "Snowflake login failed with HTTP {status}"
            ))));
        }

        let env: LoginResponseEnvelope = serde_json::from_slice(&resp_bytes).map_err(|err| {
            SnowflakeError::Codec(format!("failed decoding Snowflake login response: {err}"))
        })?;
        if !env.success {
            let detail = env
                .message
                .as_deref()
                .map(sanitize_secret_text)
                .unwrap_or_else(|| "Snowflake login rejected".to_string());
            let code_suffix = env
                .code
                .as_deref()
                .map(|c| format!(" (code {c})"))
                .unwrap_or_default();
            return Err(SnowflakeError::Auth(format!("{detail}{code_suffix}")));
        }

        let data = env.data.ok_or_else(|| {
            SnowflakeError::Auth("Snowflake login response missing data payload".to_string())
        })?;
        let session_token = Zeroizing::new(
            data.token
                .or(data.session_token)
                .filter(|s| !s.trim().is_empty())
                .ok_or_else(|| {
                    SnowflakeError::Auth(
                        "Snowflake login response missing session token".to_string(),
                    )
                })?,
        );
        let validity = data.validity_in_seconds.unwrap_or(3600).max(60);
        let expires_at = Instant::now() + Duration::from_secs(validity);
        {
            let mut guard = self.cache.lock().unwrap_or_else(PoisonError::into_inner);
            *guard = Some(CachedSession {
                session_token: session_token.clone(),
                master_token: data.master_token.map(Zeroizing::new),
                expires_at,
            });
        }
        Ok(session_token)
    }

    async fn renew(
        &self,
        old_session_token: &str,
        master_token: &str,
    ) -> Result<Zeroizing<String>, SnowflakeError> {
        let path = format!("/session/token-request?requestId={}", Uuid::new_v4());
        let url = self.base_url.join(&path).map_err(|err| {
            SnowflakeError::Config(format!("invalid Snowflake renew URL `{path}`: {err}"))
        })?;
        let payload = TokenRenewRequest {
            old_session_token,
            request_type: "RENEW",
        };
        let body_bytes = serde_json::to_vec(&payload).map_err(|err| {
            SnowflakeError::Codec(format!("failed serializing renew body: {err}"))
        })?;

        let mut req = self
            .api_http
            .post(url)
            .header(ACCEPT, "application/json")
            .header(CONTENT_TYPE, "application/json")
            .header(AUTHORIZATION, format!("Snowflake Token=\"{master_token}\""))
            .body(body_bytes);
        if !self.user_agent.trim().is_empty() {
            req = req.header(USER_AGENT, self.user_agent.trim());
        }

        let resp = req.send().await.map_err(|err| {
            SnowflakeError::Http(sanitize_secret_text(&format!(
                "Snowflake token renewal failed: {err}"
            )))
        })?;
        let status = resp.status().as_u16();
        let resp_bytes = resp.bytes().await.map_err(|err| {
            SnowflakeError::Http(sanitize_secret_text(&format!(
                "failed reading Snowflake renew response: {err}"
            )))
        })?;
        if !(200..300).contains(&status) {
            return Err(SnowflakeError::Auth(format!(
                "Snowflake session renewal failed with HTTP {status}"
            )));
        }

        let env: LoginResponseEnvelope = serde_json::from_slice(&resp_bytes).map_err(|err| {
            SnowflakeError::Codec(format!("failed decoding Snowflake renew response: {err}"))
        })?;
        if !env.success {
            return Err(SnowflakeError::Auth(
                env.message
                    .as_deref()
                    .map(sanitize_secret_text)
                    .unwrap_or_else(|| "Snowflake session renewal rejected".to_string()),
            ));
        }

        let data = env.data.ok_or_else(|| {
            SnowflakeError::Auth("Snowflake renew response missing data payload".to_string())
        })?;
        let session_token = Zeroizing::new(
            data.session_token
                .or(data.token)
                .filter(|s| !s.trim().is_empty())
                .ok_or_else(|| {
                    SnowflakeError::Auth(
                        "Snowflake renew response missing session token".to_string(),
                    )
                })?,
        );
        let validity = data.validity_in_seconds.unwrap_or(3600).max(60);
        let expires_at = Instant::now() + Duration::from_secs(validity);
        {
            let mut guard = self.cache.lock().unwrap_or_else(PoisonError::into_inner);
            *guard = Some(CachedSession {
                session_token: session_token.clone(),
                master_token: data
                    .master_token
                    .map(Zeroizing::new)
                    .or_else(|| Some(Zeroizing::new(master_token.to_string()))),
                expires_at,
            });
        }
        Ok(session_token)
    }

    /// Best-effort session logout clearing the cached session token.
    pub async fn logout(&self) {
        let token = {
            let mut guard = self.cache.lock().unwrap_or_else(PoisonError::into_inner);
            guard.take().map(|entry| entry.session_token)
        };
        let Some(session_token) = token else {
            return;
        };
        let logout_path = format!("/session?delete=true&requestId={}", Uuid::new_v4());
        if let Ok(url) = self.base_url.join(&logout_path) {
            let mut req = self
                .api_http
                .post(url)
                .header(ACCEPT, "application/json")
                .header(
                    AUTHORIZATION,
                    format!("Snowflake Token=\"{}\"", session_token.as_str()),
                )
                .timeout(Duration::from_secs(5));
            if !self.user_agent.trim().is_empty() {
                req = req.header(USER_AGENT, self.user_agent.trim());
            }
            let _ = req.send().await;
        }
    }
}

#[cfg(test)]
mod tests {
    use aws_lc_rs::encoding::{AsDer, Pkcs8V1Der};
    use aws_lc_rs::rsa::{KeyPair as RsaKeyPair, KeySize};
    use jsonwebtoken::{DecodingKey, Validation, decode};
    use pkcs8::{LineEnding, PrivateKeyInfoRef, SecretDocument};

    use super::*;

    fn generate_test_rsa_pkcs8() -> (RsaKeyPair, Vec<u8>, String) {
        let key_pair = RsaKeyPair::generate(KeySize::Rsa2048).expect("generate RSA 2048");
        let der: Pkcs8V1Der<'static> = key_pair.as_der().expect("encode pkcs8 der");
        let doc = SecretDocument::try_from(der.as_ref()).expect("secret doc");
        let pem = doc
            .to_pem(PrivateKeyInfoRef::PEM_LABEL, LineEnding::LF)
            .expect("encode pem")
            .to_string();
        (key_pair, der.as_ref().to_vec(), pem)
    }

    fn encrypt_test_pkcs8_pem(pkcs8_der: &[u8], passphrase: &str) -> String {
        let salt = [0x11_u8; 16];
        let iv = [0x22_u8; 16];
        let params =
            pkcs8::pkcs5::pbes2::Parameters::generate_pbkdf2_sha256_aes256cbc(10_000, &salt, iv)
                .expect("pbes2 params");
        let pki = PrivateKeyInfoRef::try_from(pkcs8_der).expect("parse pki");
        let secret_doc = pki
            .encrypt_with_params(params, passphrase.as_bytes())
            .expect("encrypt pkcs8");
        secret_doc
            .to_pem(EncryptedPrivateKeyInfoRef::PEM_LABEL, LineEnding::LF)
            .expect("encode encrypted pem")
            .to_string()
    }

    #[test]
    fn keypair_jwt_signer_computes_spki_fingerprint_signs_caches_and_rotates() {
        let (key_pair, _der, pem) = generate_test_rsa_pkcs8();
        let signer =
            KeyPairJwtSigner::from_pem("xy12345.us-east-1.aws", "alice", pem.as_bytes(), None)
                .expect("build signer");

        let expected_spki = encode_rsa_spki_der(key_pair.public_key().as_ref()).expect("spki");
        let expected_fp = format!(
            "SHA256:{}",
            BASE64_STD.encode(Sha256::digest(&expected_spki))
        );
        assert_eq!(signer.fingerprint(), expected_fp);
        assert_eq!(signer.qualified_user(), "XY12345.ALICE");
        assert_eq!(signer.issuer(), format!("XY12345.ALICE.{expected_fp}"));

        let jwt1 = signer.get_token(false).expect("mint jwt 1");
        let jwt2 = signer.get_token(false).expect("cached jwt");
        assert_eq!(jwt1, jwt2);

        let decoding_key = DecodingKey::from_rsa_der(key_pair.public_key().as_ref());
        let mut validation = Validation::new(Algorithm::RS256);
        validation.validate_aud = false;
        let decoded =
            decode::<SnowflakeJwtClaims>(&jwt1, &decoding_key, &validation).expect("verify rs256");
        assert_eq!(decoded.claims.iss, signer.issuer());
        assert_eq!(decoded.claims.sub, "XY12345.ALICE");
        assert_eq!(decoded.claims.exp, decoded.claims.iat + JWT_LIFETIME_SECS);

        // Force refresh produces a valid signed JWT (may share same second iat, so still verifiable).
        let jwt3 = signer.get_token(true).expect("force refresh");
        let decoded3 = decode::<SnowflakeJwtClaims>(&jwt3, &decoding_key, &validation)
            .expect("verify refreshed rs256");
        assert_eq!(decoded3.claims.iss, signer.issuer());

        let dbg = format!("{signer:?}");
        assert!(dbg.contains("[REDACTED]"));
        assert!(!dbg.contains("BEGIN PRIVATE KEY"));
    }

    #[test]
    fn keypair_jwt_signer_decrypts_pbes2_encrypted_pem_and_rejects_bad_passphrase() {
        let (_key_pair, der, plain_pem) = generate_test_rsa_pkcs8();
        let encrypted_pem = encrypt_test_pkcs8_pem(&der, "correct-horse-battery");

        let missing_err =
            KeyPairJwtSigner::from_pem("myorg-myacct", "svc_user", encrypted_pem.as_bytes(), None)
                .expect_err("missing passphrase must fail");
        assert!(matches!(missing_err, SnowflakeError::Auth(_)));

        let wrong_err = KeyPairJwtSigner::from_pem(
            "myorg-myacct",
            "svc_user",
            encrypted_pem.as_bytes(),
            Some("wrong-passphrase"),
        )
        .expect_err("wrong passphrase must fail");
        assert!(matches!(wrong_err, SnowflakeError::Auth(_)));
        assert!(!wrong_err.to_string().contains("ENCRYPTED PRIVATE KEY"));

        let plain_signer =
            KeyPairJwtSigner::from_pem("myorg-myacct", "svc_user", plain_pem.as_bytes(), None)
                .expect("plain signer");
        let enc_signer = KeyPairJwtSigner::from_pem(
            "myorg-myacct",
            "svc_user",
            encrypted_pem.as_bytes(),
            Some("correct-horse-battery"),
        )
        .expect("encrypted signer");

        assert_eq!(enc_signer.fingerprint(), plain_signer.fingerprint());
        assert_eq!(enc_signer.issuer(), plain_signer.issuer());
        let jwt = enc_signer
            .get_token(false)
            .expect("mint jwt from encrypted key");
        assert_eq!(jwt.split('.').count(), 3);
    }

    #[test]
    fn password_authenticator_debug_redacts_secrets_and_rejects_empty_password() {
        let client = reqwest::Client::new();
        let url = Url::parse("https://acct.snowflakecomputing.com").unwrap();
        assert!(matches!(
            PasswordSessionAuthenticator::new(
                "acct".into(),
                "alice".into(),
                String::new(),
                None,
                None,
                url.clone(),
                client.clone(),
                "test".into(),
            ),
            Err(SnowflakeError::Auth(_))
        ));

        let auth = PasswordSessionAuthenticator::new(
            "acct".into(),
            "alice".into(),
            "super-secret-pw".into(),
            Some("654321".into()),
            Some("username_password_mfa".into()),
            url,
            client,
            "test".into(),
        )
        .expect("valid password auth");
        let dbg = format!("{auth:?}");
        assert!(!dbg.contains("super-secret-pw"));
        assert!(!dbg.contains("654321"));
        assert!(dbg.contains("[REDACTED]"));

        let login_body = serde_json::to_value(LoginRequestEnvelope {
            data: LoginRequestData {
                account_name: "acct",
                login_name: "alice",
                password: "pw",
                client_app_id: "Vertebra",
                client_app_version: env!("CARGO_PKG_VERSION"),
                passcode: Some("654321"),
                authenticator: Some("username_password_mfa"),
            },
        })
        .expect("serialize login payload");
        assert_eq!(login_body["data"]["ACCOUNT_NAME"], "acct");
        assert_eq!(login_body["data"]["LOGIN_NAME"], "alice");
        assert_eq!(login_body["data"]["PASSCODE"], "654321");
        assert_eq!(login_body["data"]["AUTHENTICATOR"], "username_password_mfa");

        let renew_body = serde_json::to_value(TokenRenewRequest {
            old_session_token: "old-tok",
            request_type: "RENEW",
        })
        .expect("serialize renew payload");
        assert_eq!(renew_body["oldSessionToken"], "old-tok");
        assert_eq!(renew_body["requestType"], "RENEW");
    }
}
