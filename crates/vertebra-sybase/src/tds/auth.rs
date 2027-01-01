//! Sybase TDS 5.0 ENCRYPT4 RSA-OAEP-SHA1 password encryption exchange.

use rsa::PublicKey;
use rsa::pkcs1::DecodeRsaPublicKey;
use sha1::Sha1;

use crate::codecs::SybaseCellValue;
use crate::errors::SybaseError;
use crate::tds::requests::TDS_TOKEN_PARAMS;

/// Token byte for `TDS_MSG`.
pub const TDS_TOKEN_MSG: u8 = 0x65;
/// `TDS_MSG` status flag indicating parameter tokens follow the message.
pub const TDS_MSG_HASARGS: u8 = 0x01;

/// Legacy ENCRYPT message id (unsupported).
pub const TDS_MSG_SEC_ENCRYPT: u16 = 1;
/// Legacy ENCRYPT2 message id (unsupported).
pub const TDS_MSG_SEC_ENCRYPT2: u16 = 14;
/// Legacy ENCRYPT3 message id (unsupported).
pub const TDS_MSG_SEC_ENCRYPT3: u16 = 30;
/// Client encrypted login password reply (`LOGPWD3`).
pub const TDS_MSG_SEC_LOGPWD3: u16 = 31;
/// Client encrypted remote-server password reply (`REMPWD3`).
pub const TDS_MSG_SEC_REMPWD3: u16 = 32;
/// Client encrypted symmetric session key reply (`SYMKEY`).
pub const TDS_MSG_SEC_SYMKEY: u16 = 34;
/// Server ENCRYPT4 negotiation challenge (`ENCRYPT4`).
pub const TDS_MSG_SEC_ENCRYPT4: u16 = 35;

/// Only accepted ENCRYPT4 cipher suite (RSA-OAEP-SHA1).
pub const CIPHER_RSA_OAEP_SHA1: i64 = 1;

const SESSION_KEY_LEN: usize = 32;

/// Parsed ENCRYPT4 challenge parameters sent by Sybase ASE.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Encrypt4Challenge {
    pub public_key_pem: Vec<u8>,
    pub nonce: Vec<u8>,
}

/// Verify that the server offered RSA-OAEP-SHA1 password encryption (`ENCRYPT3` = `30` or
/// `ENCRYPT4` = `35`); reject older encryption levels (`ENCRYPT`, `ENCRYPT2`).
///
/// Returns `Ok(true)` for `ENCRYPT4` (client appends `SYMKEY`) and `Ok(false)` for `ENCRYPT3`
/// (client sends `LOGPWD3` + `REMPWD3` only).
pub fn check_negotiation_msg(msg_id: u16) -> Result<bool, SybaseError> {
    match msg_id {
        TDS_MSG_SEC_ENCRYPT4 => Ok(true),
        TDS_MSG_SEC_ENCRYPT3 => Ok(false),
        TDS_MSG_SEC_ENCRYPT => Err(SybaseError::auth(
            "unsupported Sybase password encryption level ENCRYPT (msg_id 1); ENCRYPT3 (30) or ENCRYPT4 (35) is required",
        )),
        TDS_MSG_SEC_ENCRYPT2 => Err(SybaseError::auth(
            "unsupported Sybase password encryption level ENCRYPT2 (msg_id 14); ENCRYPT3 (30) or ENCRYPT4 (35) is required",
        )),
        other => Err(SybaseError::auth(format!(
            "unsupported Sybase password encryption negotiation msg_id {other}; expected ENCRYPT3 (30) or ENCRYPT4 (35)"
        ))),
    }
}

/// Parse the three ENCRYPT4 challenge parameters (`[cipher_suite: INT4, pubkey: LONGBINARY, nonce: LONGBINARY]`).
pub fn parse_encrypt4_params(values: &[SybaseCellValue]) -> Result<Encrypt4Challenge, SybaseError> {
    if values.len() != 3 {
        return Err(SybaseError::auth(format!(
            "invalid ENCRYPT4 challenge parameter count {}: expected 3",
            values.len()
        )));
    }
    let suite = match values[0] {
        SybaseCellValue::Int64(v) => v,
        _ => {
            return Err(SybaseError::auth(
                "invalid ENCRYPT4 challenge: cipher suite must be INT4",
            ));
        }
    };
    if suite != CIPHER_RSA_OAEP_SHA1 {
        return Err(SybaseError::auth(format!(
            "unsupported ENCRYPT4 cipher suite {suite}; only cipher suite {CIPHER_RSA_OAEP_SHA1} (RSA-OAEP-SHA1) is supported"
        )));
    }
    let public_key_pem = match &values[1] {
        SybaseCellValue::Bytes(b) if !b.is_empty() => b.clone(),
        _ => {
            return Err(SybaseError::auth(
                "invalid ENCRYPT4 challenge: missing RSA public key bytes",
            ));
        }
    };
    let nonce = match &values[2] {
        SybaseCellValue::Bytes(b) if !b.is_empty() => b.clone(),
        _ => {
            return Err(SybaseError::auth(
                "invalid ENCRYPT4 challenge: missing encryption nonce bytes",
            ));
        }
    };
    Ok(Encrypt4Challenge {
        public_key_pem,
        nonce,
    })
}

/// Parse a PKCS#1 RSA public key PEM (`-----BEGIN RSA PUBLIC KEY-----`), trimming trailing NULs
/// and whitespace. PKCS#8 keys are rejected with [`SybaseError::auth`].
///
/// Uses the `rsa` crate because SAP ASE 16.0 negotiates 1024-bit PKCS#1 RSA keys (see
/// `tests/fixtures/login_encrypt_server.bin`), whereas `aws-lc-rs` 1.20 rejects keys below 2048
/// bits in `validate_rsa_key` and lacks direct PKCS#1 DER decoding.
pub fn parse_rsa_public_key(pem: &[u8]) -> Result<PublicKey, SybaseError> {
    let trimmed_bytes = pem.trim_ascii_end();
    let without_nuls = match trimmed_bytes
        .iter()
        .rposition(|&b| b != 0 && !b.is_ascii_whitespace())
    {
        Some(last) => &trimmed_bytes[..=last],
        None => &[],
    };
    let pem_str = std::str::from_utf8(without_nuls)
        .map_err(|e| SybaseError::auth(format!("invalid UTF-8 in Sybase RSA public key PEM: {e}")))?
        .trim();
    PublicKey::from_pkcs1_pem(pem_str).map_err(|e| {
        SybaseError::auth(format!(
            "invalid Sybase PKCS#1 RSA public key PEM (PKCS#1 required): {e}"
        ))
    })
}

/// Encrypt `nonce || secret` with RSA-OAEP-SHA1 (empty label) and zero the temporary plaintext
/// buffer before dropping it.
pub fn rsa_encrypt(key: &PublicKey, nonce: &[u8], secret: &[u8]) -> Result<Vec<u8>, SybaseError> {
    let mut plaintext = Vec::with_capacity(nonce.len() + secret.len());
    plaintext.extend_from_slice(nonce);
    plaintext.extend_from_slice(secret);

    let encrypted = key
        .oaep_encrypt::<Sha1>(&plaintext)
        .map_err(|e| SybaseError::auth(format!("Sybase RSA-OAEP-SHA1 encryption failed: {e}")));

    plaintext.fill(0);
    std::hint::black_box(&plaintext);

    encrypted
}

fn push_tds_msg(out: &mut Vec<u8>, msg_id: u16) {
    out.push(TDS_TOKEN_MSG);
    out.push(3);
    out.push(TDS_MSG_HASARGS);
    out.extend_from_slice(&msg_id.to_le_bytes());
}

const PARAMFMT_SINGLE_LONGBINARY: &[u8] = &[
    0xEC, 0x0E, 0x00, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xE1, 0xFF, 0xFF, 0xFF, 0x7F,
    0x00,
];

const PARAMFMT_REMPWD3: &[u8] = &[
    0xEC, 0x17, 0x00, 0x02, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x27, 0xFF, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x00, 0xE1, 0xFF, 0xFF, 0xFF, 0x7F, 0x00,
];

fn push_longbinary_param(out: &mut Vec<u8>, bytes: &[u8]) {
    out.extend_from_slice(PARAMFMT_SINGLE_LONGBINARY);
    out.push(TDS_TOKEN_PARAMS);
    out.extend_from_slice(&(bytes.len() as u32).to_le_bytes());
    out.extend_from_slice(bytes);
}

/// Encode the RSA-OAEP-SHA1 client reply sequence: `LOGPWD3` (`31`), `REMPWD3` (`32`), and
/// (when `include_symkey` is `true` for `ENCRYPT4`) `SYMKEY` (`34`).
pub fn encode_encrypt_reply(
    challenge: &Encrypt4Challenge,
    password: &str,
    include_symkey: bool,
) -> Result<Vec<u8>, SybaseError> {
    let key = parse_rsa_public_key(&challenge.public_key_pem)?;

    let enc_login_pwd = rsa_encrypt(&key, &challenge.nonce, password.as_bytes())?;
    let enc_remote_pwd = rsa_encrypt(&key, &challenge.nonce, password.as_bytes())?;

    let mut out = Vec::with_capacity(1024);

    // 1. LOGPWD3 (31): one LONGBINARY holding RSA-OAEP-SHA1(nonce || password)
    push_tds_msg(&mut out, TDS_MSG_SEC_LOGPWD3);
    push_longbinary_param(&mut out, &enc_login_pwd);

    // 2. REMPWD3 (32): empty VARCHAR(255) server name + LONGBINARY RSA-OAEP-SHA1(nonce || password)
    push_tds_msg(&mut out, TDS_MSG_SEC_REMPWD3);
    out.extend_from_slice(PARAMFMT_REMPWD3);
    out.push(TDS_TOKEN_PARAMS);
    out.push(0);
    out.extend_from_slice(&(enc_remote_pwd.len() as u32).to_le_bytes());
    out.extend_from_slice(&enc_remote_pwd);

    if include_symkey {
        let mut session_key = [0u8; SESSION_KEY_LEN];
        getrandom::fill(&mut session_key).map_err(|e| {
            SybaseError::auth(format!("failed to generate ENCRYPT4 session key: {e}"))
        })?;
        let enc_symkey = rsa_encrypt(&key, &challenge.nonce, &session_key);
        session_key.fill(0);
        std::hint::black_box(&session_key);
        let enc_symkey = enc_symkey?;

        // 3. SYMKEY (34): one LONGBINARY holding RSA-OAEP-SHA1(nonce || 32-byte session key)
        push_tds_msg(&mut out, TDS_MSG_SEC_SYMKEY);
        push_longbinary_param(&mut out, &enc_symkey);
    }

    Ok(out)
}

/// Encode the ENCRYPT4 client reply sequence: `LOGPWD3` (`31`), `REMPWD3` (`32`), `SYMKEY` (`34`).
pub fn encode_encrypt4_reply(
    challenge: &Encrypt4Challenge,
    password: &str,
) -> Result<Vec<u8>, SybaseError> {
    encode_encrypt_reply(challenge, password, true)
}

#[cfg(test)]
mod tests {
    use rsa::PrivateKey;
    use rsa::pkcs1::EncodeRsaPublicKey;
    use rsa::pkcs8::EncodePublicKey;

    use super::*;
    use crate::errors::SybaseErrorKind;
    use crate::tds::packet::{PacketType, write_tds_message};
    use crate::tds::tokens::{TdsToken, TokenStreamReader};

    fn ephemeral_keypair() -> (PrivateKey, PublicKey, String) {
        let mut rng = getrandom::SysRng;
        let priv_key = PrivateKey::new(&mut rng, 2048).expect("2048-bit RSA key");
        let pub_key = PublicKey::from(&priv_key);
        let pem = pub_key
            .to_pkcs1_pem(rsa::pkcs1::LineEnding::LF)
            .expect("PKCS#1 PEM");
        (priv_key, pub_key, pem)
    }

    #[tokio::test]
    async fn encrypt4_reply_round_trips_logpwd3_rempwd3_and_symkey() {
        let (priv_key, _pub_key, pkcs1_pem) = ephemeral_keypair();
        let nonce = b"0123456789abcdef".to_vec();
        let challenge = parse_encrypt4_params(&[
            SybaseCellValue::Int64(CIPHER_RSA_OAEP_SHA1),
            SybaseCellValue::Bytes(pkcs1_pem.into_bytes()),
            SybaseCellValue::Bytes(nonce.clone()),
        ])
        .unwrap();

        let reply = encode_encrypt4_reply(&challenge, "SybSecret!42").unwrap();
        let mut wire = Vec::new();
        write_tds_message(&mut wire, PacketType::Normal, &reply, 4096)
            .await
            .unwrap();

        let mut slice = &wire[..];
        let mut reader = TokenStreamReader::new();

        // Block 1: LOGPWD3 (31)
        assert_eq!(
            reader.next_token(&mut slice).await.unwrap(),
            TdsToken::Msg {
                status: TDS_MSG_HASARGS,
                msg_id: TDS_MSG_SEC_LOGPWD3,
            }
        );
        assert!(matches!(
            reader.next_token(&mut slice).await.unwrap(),
            TdsToken::ParamFmt(_)
        ));
        let TdsToken::Params(p1) = reader.next_token(&mut slice).await.unwrap() else {
            panic!("expected LOGPWD3 params");
        };
        let SybaseCellValue::Bytes(ct1) = &p1[0] else {
            panic!("expected ciphertext bytes");
        };
        let pt1 = priv_key.oaep_decrypt::<Sha1>(ct1).unwrap();
        let mut expected_pwd = nonce.clone();
        expected_pwd.extend_from_slice(b"SybSecret!42");
        assert_eq!(pt1, expected_pwd);

        // Block 2: REMPWD3 (32)
        assert_eq!(
            reader.next_token(&mut slice).await.unwrap(),
            TdsToken::Msg {
                status: TDS_MSG_HASARGS,
                msg_id: TDS_MSG_SEC_REMPWD3,
            }
        );
        assert!(matches!(
            reader.next_token(&mut slice).await.unwrap(),
            TdsToken::ParamFmt(_)
        ));
        let TdsToken::Params(p2) = reader.next_token(&mut slice).await.unwrap() else {
            panic!("expected REMPWD3 params");
        };
        assert_eq!(p2[0], SybaseCellValue::Null);
        let SybaseCellValue::Bytes(ct2) = &p2[1] else {
            panic!("expected remote ciphertext bytes");
        };
        let pt2 = priv_key.oaep_decrypt::<Sha1>(ct2).unwrap();
        assert_eq!(pt2, expected_pwd);

        // Block 3: SYMKEY (34)
        assert_eq!(
            reader.next_token(&mut slice).await.unwrap(),
            TdsToken::Msg {
                status: TDS_MSG_HASARGS,
                msg_id: TDS_MSG_SEC_SYMKEY,
            }
        );
        assert!(matches!(
            reader.next_token(&mut slice).await.unwrap(),
            TdsToken::ParamFmt(_)
        ));
        let TdsToken::Params(p3) = reader.next_token(&mut slice).await.unwrap() else {
            panic!("expected SYMKEY params");
        };
        let SybaseCellValue::Bytes(ct3) = &p3[0] else {
            panic!("expected symkey ciphertext bytes");
        };
        let pt3 = priv_key.oaep_decrypt::<Sha1>(ct3).unwrap();
        assert_eq!(pt3.len(), nonce.len() + SESSION_KEY_LEN);
        assert_eq!(&pt3[..nonce.len()], nonce.as_slice());
    }

    #[test]
    fn pkcs1_with_trailing_nul_parses_and_pkcs8_is_rejected() {
        let (_priv_key, pub_key, pkcs1_pem) = ephemeral_keypair();
        let mut with_nul = pkcs1_pem.into_bytes();
        with_nul.push(0x00);
        with_nul.push(0x00);
        assert!(parse_rsa_public_key(&with_nul).is_ok());

        let pkcs8_pem = pub_key
            .to_public_key_pem(rsa::pkcs8::LineEnding::LF)
            .expect("PKCS#8 PEM");
        let err = parse_rsa_public_key(pkcs8_pem.as_bytes()).unwrap_err();
        assert_eq!(err.kind, SybaseErrorKind::Operational);
    }

    #[test]
    fn older_encryption_levels_and_unknown_cipher_suite_are_rejected() {
        assert!(check_negotiation_msg(TDS_MSG_SEC_ENCRYPT4).unwrap());
        assert!(!check_negotiation_msg(TDS_MSG_SEC_ENCRYPT3).unwrap());
        for old_id in [TDS_MSG_SEC_ENCRYPT, TDS_MSG_SEC_ENCRYPT2] {
            let err = check_negotiation_msg(old_id).unwrap_err();
            assert_eq!(err.kind, SybaseErrorKind::Operational);
        }

        let err = parse_encrypt4_params(&[
            SybaseCellValue::Int64(2),
            SybaseCellValue::Bytes(b"k".to_vec()),
            SybaseCellValue::Bytes(b"n".to_vec()),
        ])
        .unwrap_err();
        assert_eq!(err.kind, SybaseErrorKind::Operational);
    }
}
