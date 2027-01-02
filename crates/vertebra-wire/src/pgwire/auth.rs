//! PostgreSQL authentication providers and non-panicking RFC 5802 / 7677 `SCRAM-SHA-256`
//! server state machine.

use std::collections::HashMap;
use std::fmt;
use std::num::NonZeroU32;
use std::sync::OnceLock;

use aws_lc_rs::pbkdf2;
use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use hmac::{Hmac, KeyInit, Mac};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

use super::error::PgWireError;

/// Minimum allowed SCRAM-SHA-256 PBKDF2 iteration count (`4_096`, per RFC 7677 / PostgreSQL).
pub const MIN_SCRAM_ITERATIONS: u32 = 4_096;
/// Maximum allowed SCRAM-SHA-256 PBKDF2 iteration count (`1_000_000`).
pub const MAX_SCRAM_ITERATIONS: u32 = 1_000_000;
/// Default SCRAM-SHA-256 PBKDF2 iteration count (`4_096`).
pub const DEFAULT_SCRAM_ITERATIONS: u32 = 4_096;

const MAX_CLIENT_NONCE_BYTES: usize = 256;

type HmacSha256 = Hmac<Sha256>;

static MOCK_SCRAM_KEY: OnceLock<[u8; 32]> = OnceLock::new();

fn mock_scram_key() -> &'static [u8; 32] {
    MOCK_SCRAM_KEY.get_or_init(|| {
        let mut key = [0u8; 32];
        if getrandom::fill(&mut key).is_err() {
            key = Sha256::digest(b"vertebra-pgwire-mock-scram-fallback").into();
        }
        key
    })
}

/// Generate deterministic per-process mock SCRAM-SHA-256 credentials for unknown users
/// so missing usernames undergo the same SASL round-trip as existing users without revealing existence.
#[must_use]
pub fn mock_scram_credentials(user: &str) -> StoredScramCredentials {
    let key = mock_scram_key();
    let mut salt_input = Vec::with_capacity(5 + user.len());
    salt_input.extend_from_slice(b"salt\0");
    salt_input.extend_from_slice(user.as_bytes());
    let salt_digest = hmac_sha256(key, &salt_input);

    let mut stored_input = Vec::with_capacity(7 + user.len());
    stored_input.extend_from_slice(b"stored\0");
    stored_input.extend_from_slice(user.as_bytes());
    let stored_key = hmac_sha256(key, &stored_input);

    let mut server_input = Vec::with_capacity(7 + user.len());
    server_input.extend_from_slice(b"server\0");
    server_input.extend_from_slice(user.as_bytes());
    let server_key = hmac_sha256(key, &server_input);

    StoredScramCredentials {
        salt: salt_digest[..16].to_vec(),
        iterations: DEFAULT_SCRAM_ITERATIONS,
        stored_key,
        server_key,
    }
}

/// Authentication challenge method selected for a PGWire startup session.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum AuthMethod {
    /// Accept the connection without requesting a password (loopback / testing only).
    Trust,
    /// Request a cleartext password (`AuthenticationCleartextPassword`).
    CleartextPassword,
    /// Challenge with RFC 7677 `SCRAM-SHA-256` (`AuthenticationSASL`).
    ScramSha256,
}

/// Stored SCRAM-SHA-256 verifier material (`salt`, `iterations`, `StoredKey`, `ServerKey`).
#[derive(Clone, PartialEq, Eq)]
pub struct StoredScramCredentials {
    pub salt: Vec<u8>,
    pub iterations: u32,
    pub stored_key: [u8; 32],
    pub server_key: [u8; 32],
}

impl fmt::Debug for StoredScramCredentials {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StoredScramCredentials")
            .field("salt_len", &self.salt.len())
            .field("iterations", &self.iterations)
            .field("stored_key", &"<redacted>")
            .field("server_key", &"<redacted>")
            .finish()
    }
}

impl StoredScramCredentials {
    /// Derive SCRAM-SHA-256 verifier material from `password` using a fresh 16-byte CSPRNG salt.
    pub fn from_password(password: &str, iterations: u32) -> Result<Self, PgWireError> {
        let mut salt = vec![0u8; 16];
        getrandom::fill(&mut salt).map_err(|err| {
            PgWireError::auth(
                "XX000",
                format!("failed to generate CSPRNG SCRAM salt: {err}"),
            )
        })?;
        Self::from_password_with_salt(password, salt, iterations)
    }

    /// Derive SCRAM-SHA-256 verifier material from `password`, explicit `salt`, and `iterations`.
    pub fn from_password_with_salt(
        password: &str,
        salt: Vec<u8>,
        iterations: u32,
    ) -> Result<Self, PgWireError> {
        validate_scram_iterations(iterations)?;
        if salt.is_empty() {
            return Err(PgWireError::Config(
                "SCRAM-SHA-256 salt must not be empty".to_string(),
            ));
        }
        let non_zero_iters = NonZeroU32::new(iterations).ok_or_else(|| {
            PgWireError::Config("SCRAM-SHA-256 iterations must be >= 4096".to_string())
        })?;
        let mut salted_password = [0u8; 32];
        pbkdf2::derive(
            pbkdf2::PBKDF2_HMAC_SHA256,
            non_zero_iters,
            &salt,
            password.as_bytes(),
            &mut salted_password,
        );
        let client_key = hmac_sha256(&salted_password, b"Client Key");
        let stored_key: [u8; 32] = Sha256::digest(client_key).into();
        let server_key = hmac_sha256(&salted_password, b"Server Key");
        Ok(Self {
            salt,
            iterations,
            stored_key,
            server_key,
        })
    }
}

fn validate_scram_iterations(iterations: u32) -> Result<(), PgWireError> {
    if !(MIN_SCRAM_ITERATIONS..=MAX_SCRAM_ITERATIONS).contains(&iterations) {
        return Err(PgWireError::auth(
            "28P01",
            format!(
                "SCRAM-SHA-256 iteration count {iterations} is outside permitted range \
                 {MIN_SCRAM_ITERATIONS}..={MAX_SCRAM_ITERATIONS}"
            ),
        ));
    }
    Ok(())
}

fn hmac_sha256(key: &[u8], data: &[u8]) -> [u8; 32] {
    let mut mac =
        <HmacSha256 as KeyInit>::new_from_slice(key).expect("HMAC-SHA256 accepts any key length");
    mac.update(data);
    mac.finalize().into_bytes().into()
}

fn constant_time_str_eq(a: &str, b: &str) -> bool {
    let ha = Sha256::digest(a.as_bytes());
    let hb = Sha256::digest(b.as_bytes());
    bool::from(ha.ct_eq(&hb))
}

#[derive(Debug)]
enum ScramPhase {
    Initial,
    WaitingClientFinal {
        client_first_bare: String,
        server_first: String,
        combined_nonce: String,
        expected_cbind_b64: &'static str,
    },
    Authenticated,
    Failed,
}

/// Non-panicking server-side RFC 5802 / RFC 7677 `SCRAM-SHA-256` handshake state machine.
pub struct ScramSha256Server {
    creds: StoredScramCredentials,
    phase: ScramPhase,
}

impl fmt::Debug for ScramSha256Server {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ScramSha256Server")
            .field("creds", &self.creds)
            .field("phase", &self.phase)
            .finish()
    }
}

impl ScramSha256Server {
    /// Create a new `SCRAM-SHA-256` server state machine bound to `creds`.
    pub fn new(creds: StoredScramCredentials) -> Result<Self, PgWireError> {
        validate_scram_iterations(creds.iterations)?;
        if creds.salt.is_empty() {
            return Err(PgWireError::auth(
                "28P01",
                "SCRAM-SHA-256 salt must not be empty",
            ));
        }
        Ok(Self {
            creds,
            phase: ScramPhase::Initial,
        })
    }

    /// Process `client-first-message` and generate a 24-byte CSPRNG server nonce suffix,
    /// returning `server-first-message`.
    pub fn process_client_first(&mut self, msg: &[u8]) -> Result<String, PgWireError> {
        let mut raw_nonce = [0u8; 24];
        getrandom::fill(&mut raw_nonce).map_err(|err| {
            PgWireError::auth(
                "XX000",
                format!("failed to generate CSPRNG SCRAM server nonce: {err}"),
            )
        })?;
        let server_nonce = BASE64_STANDARD.encode(raw_nonce);
        self.process_client_first_with_nonce(msg, &server_nonce)
    }

    /// Process `client-first-message` with an explicit `server_nonce` suffix (used by RFC 7677 vector tests).
    pub fn process_client_first_with_nonce(
        &mut self,
        msg: &[u8],
        server_nonce: &str,
    ) -> Result<String, PgWireError> {
        if !matches!(self.phase, ScramPhase::Initial) {
            self.phase = ScramPhase::Failed;
            return Err(PgWireError::protocol(
                "08P01",
                "unexpected SCRAM client-first-message",
            ));
        }
        self.phase = ScramPhase::Failed;
        let text = std::str::from_utf8(msg).map_err(|_| {
            PgWireError::auth("28P01", "SCRAM client-first-message is not valid UTF-8")
        })?;
        let (expected_cbind_b64, bare) = if let Some(rest) = text.strip_prefix("n,,") {
            ("biws", rest)
        } else if let Some(rest) = text.strip_prefix("y,,") {
            ("eSws", rest)
        } else if text.starts_with("p=") {
            return Err(PgWireError::auth(
                "28P01",
                "channel binding p= is not supported by unbound SCRAM-SHA-256",
            ));
        } else {
            return Err(PgWireError::auth(
                "28P01",
                "invalid SCRAM GS2 header in client-first-message",
            ));
        };

        let mut saw_user = false;
        let mut client_nonce: Option<&str> = None;
        for part in bare.split(',') {
            if part.starts_with("m=") {
                return Err(PgWireError::auth(
                    "28P01",
                    "unsupported mandatory SCRAM extension in client-first-message",
                ));
            } else if let Some(user_val) = part.strip_prefix("n=") {
                if saw_user {
                    return Err(PgWireError::auth(
                        "28P01",
                        "duplicate n= attribute in SCRAM client-first-message",
                    ));
                }
                if user_val.contains('\0') {
                    return Err(PgWireError::auth(
                        "28P01",
                        "invalid NUL byte in SCRAM username attribute",
                    ));
                }
                saw_user = true;
            } else if let Some(nonce_val) = part.strip_prefix("r=") {
                if client_nonce.replace(nonce_val).is_some() {
                    return Err(PgWireError::auth(
                        "28P01",
                        "duplicate r= attribute in SCRAM client-first-message",
                    ));
                }
            } else {
                return Err(PgWireError::auth(
                    "28P01",
                    "malformed attribute in SCRAM client-first-message",
                ));
            }
        }

        if !saw_user {
            return Err(PgWireError::auth(
                "28P01",
                "missing n= attribute in SCRAM client-first-message",
            ));
        }
        let client_nonce = client_nonce.ok_or_else(|| {
            PgWireError::auth("28P01", "missing r= nonce in SCRAM client-first-message")
        })?;
        if client_nonce.is_empty()
            || client_nonce.len() > MAX_CLIENT_NONCE_BYTES
            || !client_nonce
                .bytes()
                .all(|b| (0x21..=0x7E).contains(&b) && b != b',')
        {
            return Err(PgWireError::auth(
                "28P01",
                "invalid SCRAM client nonce (must be non-empty printable ASCII without commas)",
            ));
        }
        if server_nonce.is_empty()
            || !server_nonce
                .bytes()
                .all(|b| (0x21..=0x7E).contains(&b) && b != b',')
        {
            return Err(PgWireError::auth("XX000", "invalid SCRAM server nonce"));
        }

        let combined_nonce = format!("{client_nonce}{server_nonce}");
        let salt_b64 = BASE64_STANDARD.encode(&self.creds.salt);
        let server_first = format!(
            "r={combined_nonce},s={salt_b64},i={}",
            self.creds.iterations
        );
        self.phase = ScramPhase::WaitingClientFinal {
            client_first_bare: bare.to_string(),
            server_first: server_first.clone(),
            combined_nonce,
            expected_cbind_b64,
        };
        Ok(server_first)
    }

    /// Process `client-final-message`, verify `ClientProof` in constant time via
    /// [`subtle::ConstantTimeEq`], and return `server-final-message` (`v=<base64 ServerSignature>`).
    pub fn process_client_final(&mut self, msg: &[u8]) -> Result<String, PgWireError> {
        let ScramPhase::WaitingClientFinal {
            client_first_bare,
            server_first,
            combined_nonce,
            expected_cbind_b64,
        } = std::mem::replace(&mut self.phase, ScramPhase::Failed)
        else {
            return Err(PgWireError::protocol(
                "08P01",
                "unexpected SCRAM client-final-message",
            ));
        };

        let text = std::str::from_utf8(msg).map_err(|_| {
            PgWireError::auth("28P01", "SCRAM client-final-message is not valid UTF-8")
        })?;
        let Some((without_proof, proof_b64)) = text.rsplit_once(",p=") else {
            return Err(PgWireError::auth(
                "28P01",
                "missing p= proof attribute in SCRAM client-final-message",
            ));
        };

        let mut cbind_val: Option<&str> = None;
        let mut nonce_val: Option<&str> = None;
        for part in without_proof.split(',') {
            if part.starts_with("m=") {
                return Err(PgWireError::auth(
                    "28P01",
                    "unsupported mandatory SCRAM extension in client-final-message",
                ));
            } else if let Some(val) = part.strip_prefix("c=") {
                if cbind_val.replace(val).is_some() {
                    return Err(PgWireError::auth(
                        "28P01",
                        "duplicate c= attribute in SCRAM client-final-message",
                    ));
                }
            } else if let Some(val) = part.strip_prefix("r=") {
                if nonce_val.replace(val).is_some() {
                    return Err(PgWireError::auth(
                        "28P01",
                        "duplicate r= attribute in SCRAM client-final-message",
                    ));
                }
            } else {
                return Err(PgWireError::auth(
                    "28P01",
                    "malformed attribute in SCRAM client-final-message",
                ));
            }
        }

        let cbind = cbind_val.ok_or_else(|| {
            PgWireError::auth(
                "28P01",
                "missing c= channel-binding attribute in SCRAM client-final-message",
            )
        })?;
        if cbind != expected_cbind_b64 {
            return Err(PgWireError::auth(
                "28P01",
                "SCRAM channel-binding attribute c= does not match GS2 header",
            ));
        }

        let nonce = nonce_val.ok_or_else(|| {
            PgWireError::auth("28P01", "missing r= nonce in SCRAM client-final-message")
        })?;
        if nonce != combined_nonce {
            return Err(PgWireError::auth(
                "28P01",
                "SCRAM nonce mismatch in client-final-message",
            ));
        }

        let proof_bytes = BASE64_STANDARD.decode(proof_b64.as_bytes()).map_err(|_| {
            PgWireError::auth(
                "28P01",
                "invalid base64 proof in SCRAM client-final-message",
            )
        })?;
        if proof_bytes.len() != 32 {
            return Err(PgWireError::auth(
                "28P01",
                "invalid SCRAM client proof length",
            ));
        }

        let auth_message = format!("{client_first_bare},{server_first},{without_proof}");
        let client_sig = hmac_sha256(&self.creds.stored_key, auth_message.as_bytes());
        let mut recovered_client_key = [0u8; 32];
        for i in 0..32 {
            recovered_client_key[i] = client_sig[i] ^ proof_bytes[i];
        }
        let computed_stored_key: [u8; 32] = Sha256::digest(recovered_client_key).into();
        if !bool::from(computed_stored_key.ct_eq(&self.creds.stored_key)) {
            return Err(PgWireError::auth("28P01", "password authentication failed"));
        }

        let server_sig = hmac_sha256(&self.creds.server_key, auth_message.as_bytes());
        self.phase = ScramPhase::Authenticated;
        Ok(format!("v={}", BASE64_STANDARD.encode(server_sig)))
    }
}

/// Pluggable authentication provider invoked during PGWire startup.
pub trait AuthProvider: Send + Sync {
    /// Select the authentication method for `(user, database)`.
    fn auth_method(&self, user: &str, database: &str) -> AuthMethod;

    /// Verify a cleartext password when [`AuthMethod::CleartextPassword`] was selected.
    fn verify_cleartext(
        &self,
        user: &str,
        database: &str,
        password: &str,
    ) -> Result<bool, PgWireError>;

    /// Look up stored SCRAM-SHA-256 credentials for `user` when [`AuthMethod::ScramSha256`] was selected.
    fn scram_credentials(&self, user: &str) -> Result<Option<StoredScramCredentials>, PgWireError>;
}

/// Trust authentication provider accepting all users (intended for loopback and local tests).
#[derive(Clone, Copy, Debug, Default)]
pub struct TrustAuthProvider;

impl AuthProvider for TrustAuthProvider {
    fn auth_method(&self, _user: &str, _database: &str) -> AuthMethod {
        AuthMethod::Trust
    }

    fn verify_cleartext(
        &self,
        _user: &str,
        _database: &str,
        _password: &str,
    ) -> Result<bool, PgWireError> {
        Ok(true)
    }

    fn scram_credentials(
        &self,
        _user: &str,
    ) -> Result<Option<StoredScramCredentials>, PgWireError> {
        Ok(None)
    }
}

/// Static user credential store supporting `SCRAM-SHA-256` or cleartext password verification.
#[derive(Clone)]
pub struct StaticAuthProvider {
    method: AuthMethod,
    scram_users: HashMap<String, StoredScramCredentials>,
    cleartext_users: HashMap<String, String>,
}

impl fmt::Debug for StaticAuthProvider {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("StaticAuthProvider")
            .field("method", &self.method)
            .field("scram_user_count", &self.scram_users.len())
            .field("cleartext_user_count", &self.cleartext_users.len())
            .finish()
    }
}

impl StaticAuthProvider {
    /// Construct a `SCRAM-SHA-256` static provider with pre-derived user credentials.
    #[must_use]
    pub fn scram(users: HashMap<String, StoredScramCredentials>) -> Self {
        Self {
            method: AuthMethod::ScramSha256,
            scram_users: users,
            cleartext_users: HashMap::new(),
        }
    }

    /// Construct a `SCRAM-SHA-256` static provider from `(username, password)` pairs.
    pub fn scram_from_passwords<I, U, P>(users: I, iterations: u32) -> Result<Self, PgWireError>
    where
        I: IntoIterator<Item = (U, P)>,
        U: Into<String>,
        P: AsRef<str>,
    {
        let mut map = HashMap::new();
        for (user, password) in users {
            let creds = StoredScramCredentials::from_password(password.as_ref(), iterations)?;
            map.insert(user.into(), creds);
        }
        Ok(Self::scram(map))
    }

    /// Construct a cleartext-password static provider using constant-time verification.
    #[must_use]
    pub fn cleartext(users: HashMap<String, String>) -> Self {
        Self {
            method: AuthMethod::CleartextPassword,
            scram_users: HashMap::new(),
            cleartext_users: users,
        }
    }
}

impl AuthProvider for StaticAuthProvider {
    fn auth_method(&self, _user: &str, _database: &str) -> AuthMethod {
        self.method
    }

    fn verify_cleartext(
        &self,
        user: &str,
        _database: &str,
        password: &str,
    ) -> Result<bool, PgWireError> {
        let (found, expected) = match self.cleartext_users.get(user) {
            Some(pw) => (true, pw.as_str()),
            None => (false, ""),
        };
        let eq = constant_time_str_eq(password, expected);
        Ok(found && eq)
    }

    fn scram_credentials(&self, user: &str) -> Result<Option<StoredScramCredentials>, PgWireError> {
        Ok(self.scram_users.get(user).cloned())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rfc7677_scram_sha256_vector_passes() {
        let salt = BASE64_STANDARD.decode("W22ZaJ0SNY7soEsUEjb6gQ==").unwrap();
        let creds = StoredScramCredentials::from_password_with_salt("pencil", salt, 4096).unwrap();
        let mut server = ScramSha256Server::new(creds).unwrap();

        let client_first = b"n,,n=user,r=rOprNGfwEbeRWgbNEkqO";
        let server_first = server
            .process_client_first_with_nonce(client_first, "%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0")
            .unwrap();
        assert_eq!(
            server_first,
            "r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096"
        );

        let client_final = b"c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ=";
        let server_final = server.process_client_final(client_final).unwrap();
        assert_eq!(
            server_final,
            "v=6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4="
        );
    }

    #[test]
    fn scram_rejects_bad_password_wrong_nonce_and_channel_binding() {
        let salt = BASE64_STANDARD.decode("W22ZaJ0SNY7soEsUEjb6gQ==").unwrap();
        let creds =
            StoredScramCredentials::from_password_with_salt("wrong-password", salt.clone(), 4096)
                .unwrap();
        let mut server = ScramSha256Server::new(creds).unwrap();
        let _ = server
            .process_client_first_with_nonce(
                b"n,,n=user,r=rOprNGfwEbeRWgbNEkqO",
                "%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0",
            )
            .unwrap();
        let err = server
            .process_client_final(b"c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ=")
            .unwrap_err();
        assert_eq!(err.sqlstate(), "28P01");

        let creds_ok =
            StoredScramCredentials::from_password_with_salt("pencil", salt, 4096).unwrap();
        let mut server2 = ScramSha256Server::new(creds_ok.clone()).unwrap();
        let _ = server2
            .process_client_first_with_nonce(b"n,,n=user,r=abc", "def")
            .unwrap();
        assert_eq!(
            server2
                .process_client_final(
                    b"c=biws,r=wrong,p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ="
                )
                .unwrap_err()
                .sqlstate(),
            "28P01"
        );

        let mut server3 = ScramSha256Server::new(creds_ok).unwrap();
        assert_eq!(
            server3
                .process_client_first(b"p=tls-server-end-point,,n=user,r=abc")
                .unwrap_err()
                .sqlstate(),
            "28P01"
        );
    }

    #[test]
    fn scram_iteration_bounds_and_malformed_inputs_never_panic() {
        assert!(StoredScramCredentials::from_password("pw", 4095).is_err());
        assert!(StoredScramCredentials::from_password("pw", 1_000_001).is_err());

        let creds = StoredScramCredentials::from_password("secret", 4096).unwrap();
        let bad_first_inputs: &[&[u8]] = &[
            b"",
            b"\xff\xfe\xfd",
            b"n,,",
            b"n,,n=user",
            b"n,,n=user,r=",
            b"n,,n=user,r=bad\x01nonce",
            b"n,,n=user,r=abc,r=def",
            b"n,a=other,n=user,r=abc",
            b"n,,m=mandatory,n=user,r=abc",
            b"x,,n=user,r=abc",
        ];
        for input in bad_first_inputs {
            let mut server = ScramSha256Server::new(creds.clone()).unwrap();
            assert!(server.process_client_first(input).is_err());
        }

        let bad_final_inputs: &[&[u8]] = &[
            b"",
            b"\xff\xfe",
            b"c=biws,r=abc",
            b"c=biws,r=abc,p=not-valid-base64!!!",
            b"c=biws,r=abc,p=AAAA",
            b"c=eSws,r=abc,p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ=",
            b"c=biws,c=biws,r=abc,p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ=",
        ];
        for input in bad_final_inputs {
            let mut server = ScramSha256Server::new(creds.clone()).unwrap();
            let _ = server
                .process_client_first_with_nonce(b"n,,n=user,r=a", "bc")
                .unwrap();
            assert!(server.process_client_final(input).is_err());
        }

        let debug_str = format!("{creds:?}");
        assert!(debug_str.contains("<redacted>"));
    }

    #[test]
    fn scram_failed_phase_is_terminal_and_mock_creds_are_deterministic() {
        let creds = StoredScramCredentials::from_password("secret", 4096).unwrap();
        let mut server = ScramSha256Server::new(creds).unwrap();
        let _ = server
            .process_client_first_with_nonce(b"n,,n=user,r=a", "bc")
            .unwrap();
        assert!(
            server
                .process_client_final(b"c=biws,r=wrong,p=AAAA")
                .is_err()
        );
        assert!(server.process_client_first(b"n,,n=user,r=a").is_err());
        assert!(server.process_client_final(b"c=biws,r=abc,p=AAAA").is_err());

        let m1 = mock_scram_credentials("ghost");
        let m2 = mock_scram_credentials("ghost");
        let m3 = mock_scram_credentials("other");
        assert_eq!(m1.salt, m2.salt);
        assert_eq!(m1.iterations, DEFAULT_SCRAM_ITERATIONS);
        assert_ne!(m1.salt, m3.salt);
    }
}
