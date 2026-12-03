//! Pure-Rust Oracle Secure External Password Store (SEPS) parser for `cwallet.sso` and `ewallet.p12`.

use std::collections::BTreeMap;
use std::fmt;
use std::io::{Cursor, Read};
use std::path::Path;

use cbc::cipher::block_padding::Pkcs7;
use cbc::cipher::{BlockModeDecrypt, KeyIvInit};
use pbkdf2::pbkdf2_hmac;
use sha1::Sha1;
use sha2::{Sha256, Sha384, Sha512};

use crate::config::NativeOracleConfig;
use crate::errors::OracleError;

const ORACLE_SSO_MAGIC_BE: [u8; 4] = [0xA1, 0xF8, 0x4E, 0x37];
const ORACLE_SSO_MAGIC_LE: [u8; 4] = [0x37, 0x4E, 0xF8, 0xA1];
const ORACLE_SSO_HEADER_LEN: usize = 12;

const OID_PKCS7_DATA: &str = "1.2.840.113549.1.7.1";
const OID_PKCS7_ENCRYPTED_DATA: &str = "1.2.840.113549.1.7.6";
const OID_PKCS9_FRIENDLY_NAME: &str = "1.2.840.113549.1.9.20";
const OID_PKCS12_SECRET_BAG: &str = "1.2.840.113549.1.12.10.1.5";
const OID_PKCS12_SAFE_CONTENTS_BAG: &str = "1.2.840.113549.1.12.10.1.6";
const OID_PBES2: &str = "1.2.840.113549.1.5.13";
const OID_PBKDF2: &str = "1.2.840.113549.1.5.12";
const OID_HMAC_SHA1: &str = "1.2.840.113549.2.7";
const OID_HMAC_SHA256: &str = "1.2.840.113549.2.9";
const OID_HMAC_SHA384: &str = "1.2.840.113549.2.10";
const OID_HMAC_SHA512: &str = "1.2.840.113549.2.11";
const OID_AES128_CBC: &str = "2.16.840.1.101.3.4.1.2";
const OID_AES192_CBC: &str = "2.16.840.1.101.3.4.1.22";
const OID_AES256_CBC: &str = "2.16.840.1.101.3.4.1.42";

const SEPS_PREFIX: &str = "oracle.security.client.";
const SEPS_CONNECT_STRING_PREFIX: &str = "oracle.security.client.connect_string";
const SEPS_USERNAME_PREFIX: &str = "oracle.security.client.username";
const SEPS_PASSWORD_PREFIX: &str = "oracle.security.client.password";
const SEPS_DEFAULT_USERNAME: &str = "oracle.security.client.default_username";
const SEPS_DEFAULT_PASSWORD: &str = "oracle.security.client.default_password";

const MAX_PBKDF2_ITERATIONS: u32 = 10_000_000;
const MAX_ASN1_DEPTH: usize = 32;

/// Resolved Oracle SEPS credential pair with secret-redacted `Debug` formatting.
#[derive(Clone, PartialEq, Eq)]
pub struct SepsCredential {
    pub user: String,
    pub password: String,
}

impl fmt::Debug for SepsCredential {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SepsCredential")
            .field("user", &self.user)
            .field("password", &"<redacted>")
            .finish()
    }
}

#[derive(Clone)]
struct SepsIndexedEntry {
    connect_string: String,
    user: String,
    password: String,
}

/// Parsed in-memory Oracle SEPS credential store with secret-redacted `Debug` output.
#[derive(Clone, Default)]
pub struct SepsCredentialStore {
    entries: Vec<SepsIndexedEntry>,
    default_credential: Option<SepsCredential>,
}

impl fmt::Debug for SepsCredentialStore {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let targets: Vec<&str> = self
            .entries
            .iter()
            .map(|e| e.connect_string.as_str())
            .collect();
        f.debug_struct("SepsCredentialStore")
            .field("targets", &targets)
            .field("has_default", &self.default_credential.is_some())
            .finish()
    }
}

#[derive(Clone, Copy, Debug)]
struct Asn1Tlv<'a> {
    tag: u8,
    value: &'a [u8],
}

fn read_tlv(input: &[u8], depth: usize) -> Result<(Asn1Tlv<'_>, &[u8]), OracleError> {
    if depth > MAX_ASN1_DEPTH {
        return Err(OracleError::Auth(
            "Oracle SEPS wallet ASN.1 nesting exceeds maximum supported depth".to_owned(),
        ));
    }
    if input.len() < 2 {
        return Err(OracleError::Auth(
            "truncated ASN.1 element in Oracle SEPS wallet".to_owned(),
        ));
    }
    let tag = input[0];
    if (tag & 0x1F) == 0x1F {
        return Err(OracleError::Auth(
            "unsupported high-tag-number ASN.1 encoding in Oracle SEPS wallet".to_owned(),
        ));
    }
    let len_byte = input[1];
    if len_byte == 0x80 {
        if (tag & 0x20) == 0 {
            return Err(OracleError::Auth(
                "invalid indefinite-length primitive ASN.1 element in Oracle SEPS wallet"
                    .to_owned(),
            ));
        }
        let body = &input[2..];
        let mut cursor = body;
        while !(cursor.len() >= 2 && cursor[0] == 0x00 && cursor[1] == 0x00) {
            if cursor.is_empty() {
                return Err(OracleError::Auth(
                    "unterminated indefinite-length ASN.1 element in Oracle SEPS wallet".to_owned(),
                ));
            }
            let (_, next) = read_tlv(cursor, depth + 1)?;
            cursor = next;
        }
        let value_len = body.len() - cursor.len();
        let value = &body[..value_len];
        let rest = &cursor[2..];
        return Ok((Asn1Tlv { tag, value }, rest));
    }

    let (header_len, value_len) = if (len_byte & 0x80) == 0 {
        (2usize, usize::from(len_byte))
    } else {
        let count = usize::from(len_byte & 0x7F);
        if count == 0 || count > std::mem::size_of::<usize>() || input.len() < 2 + count {
            return Err(OracleError::Auth(
                "invalid ASN.1 length encoding in Oracle SEPS wallet".to_owned(),
            ));
        }
        let mut len = 0usize;
        for &b in &input[2..2 + count] {
            len = (len << 8) | usize::from(b);
        }
        (2 + count, len)
    };

    let end = header_len.checked_add(value_len).ok_or_else(|| {
        OracleError::Auth("ASN.1 length overflow in Oracle SEPS wallet".to_owned())
    })?;
    if end > input.len() {
        return Err(OracleError::Auth(
            "truncated ASN.1 payload in Oracle SEPS wallet".to_owned(),
        ));
    }
    Ok((
        Asn1Tlv {
            tag,
            value: &input[header_len..end],
        },
        &input[end..],
    ))
}

fn read_all_children(mut input: &[u8], depth: usize) -> Result<Vec<Asn1Tlv<'_>>, OracleError> {
    let mut items = Vec::new();
    while !input.is_empty() {
        let (tlv, rest) = read_tlv(input, depth + 1)?;
        items.push(tlv);
        input = rest;
    }
    Ok(items)
}

fn decode_oid(bytes: &[u8]) -> Result<String, OracleError> {
    if bytes.is_empty() {
        return Err(OracleError::Auth(
            "empty ASN.1 OBJECT IDENTIFIER in Oracle SEPS wallet".to_owned(),
        ));
    }
    let first = u64::from(bytes[0]);
    let (arc0, arc1) = if first < 40 {
        (0u64, first)
    } else if first < 80 {
        (1u64, first - 40)
    } else {
        (2u64, first - 80)
    };
    let mut parts = vec![arc0.to_string(), arc1.to_string()];
    let mut acc = 0u64;
    let mut in_arc = false;
    for &b in &bytes[1..] {
        in_arc = true;
        acc = acc
            .checked_shl(7)
            .ok_or_else(|| OracleError::Auth("ASN.1 OID arc overflow".to_owned()))?
            | u64::from(b & 0x7F);
        if (b & 0x80) == 0 {
            parts.push(acc.to_string());
            acc = 0;
            in_arc = false;
        }
    }
    if in_arc {
        return Err(OracleError::Auth(
            "truncated ASN.1 OID arc in Oracle SEPS wallet".to_owned(),
        ));
    }
    Ok(parts.join("."))
}

fn decode_u64_integer(bytes: &[u8]) -> Result<u64, OracleError> {
    if bytes.is_empty() {
        return Err(OracleError::Auth(
            "empty ASN.1 INTEGER in Oracle SEPS wallet".to_owned(),
        ));
    }
    if (bytes[0] & 0x80) != 0 {
        return Err(OracleError::Auth(
            "negative ASN.1 INTEGER unsupported in Oracle SEPS wallet".to_owned(),
        ));
    }
    let trimmed = if bytes.len() > 1 && bytes[0] == 0x00 {
        &bytes[1..]
    } else {
        bytes
    };
    if trimmed.len() > 8 {
        return Err(OracleError::Auth(
            "ASN.1 INTEGER exceeds u64 range in Oracle SEPS wallet".to_owned(),
        ));
    }
    let mut out = 0u64;
    for &b in trimmed {
        out = (out << 8) | u64::from(b);
    }
    Ok(out)
}

fn extract_octet_bytes(tlv: Asn1Tlv<'_>, depth: usize) -> Result<Vec<u8>, OracleError> {
    if depth > MAX_ASN1_DEPTH {
        return Err(OracleError::Auth(
            "constructed OCTET STRING nesting exceeds limit in Oracle SEPS wallet".to_owned(),
        ));
    }
    match tlv.tag {
        0x04 | 0x80 => Ok(tlv.value.to_vec()),
        0x24 | 0xA0 => {
            let children = read_all_children(tlv.value, depth + 1)?;
            let mut out = Vec::new();
            for child in children {
                out.extend_from_slice(&extract_octet_bytes(child, depth + 1)?);
            }
            Ok(out)
        }
        other => Err(OracleError::Auth(format!(
            "expected OCTET STRING in Oracle SEPS wallet, got tag 0x{other:02x}"
        ))),
    }
}

fn decode_asn1_string(tlv: Asn1Tlv<'_>, depth: usize) -> Result<String, OracleError> {
    if depth > MAX_ASN1_DEPTH {
        return Err(OracleError::Auth(
            "ASN.1 string nesting exceeds limit in Oracle SEPS wallet".to_owned(),
        ));
    }
    let raw = match tlv.tag {
        0x1E => {
            if !tlv.value.len().is_multiple_of(2) {
                return Err(OracleError::Auth(
                    "odd-length BMPString in Oracle SEPS wallet".to_owned(),
                ));
            }
            let units: Vec<u16> = tlv
                .value
                .as_chunks::<2>()
                .0
                .iter()
                .map(|pair| u16::from_be_bytes(*pair))
                .collect();
            String::from_utf16(&units).map_err(|_| {
                OracleError::Auth("invalid UTF-16 BMPString in Oracle SEPS wallet".to_owned())
            })?
        }
        0x0C | 0x13 | 0x16 | 0x1A | 0x04 => String::from_utf8(tlv.value.to_vec())
            .map_err(|_| OracleError::Auth("non-UTF-8 string in Oracle SEPS wallet".to_owned()))?,
        0x24 => {
            let bytes = extract_octet_bytes(tlv, depth + 1)?;
            String::from_utf8(bytes).map_err(|_| {
                OracleError::Auth("non-UTF-8 constructed string in Oracle SEPS wallet".to_owned())
            })?
        }
        0xA0 => {
            let (inner, _) = read_tlv(tlv.value, depth + 1)?;
            decode_asn1_string(inner, depth + 1)?
        }
        other => {
            return Err(OracleError::Auth(format!(
                "unsupported ASN.1 string tag 0x{other:02x} in Oracle SEPS wallet"
            )));
        }
    };
    Ok(raw.trim_end_matches('\0').to_owned())
}

#[derive(Clone, Copy)]
enum Pbkdf2Prf {
    HmacSha1,
    HmacSha256,
    HmacSha384,
    HmacSha512,
}

#[derive(Clone, Copy)]
enum AesCbcCipher {
    Aes128,
    Aes192,
    Aes256,
}

impl AesCbcCipher {
    const fn key_len(self) -> usize {
        match self {
            Self::Aes128 => 16,
            Self::Aes192 => 24,
            Self::Aes256 => 32,
        }
    }
}

fn decrypt_pbes2(
    alg_params: Asn1Tlv<'_>,
    ciphertext: &[u8],
    password: &[u8],
) -> Result<Vec<u8>, OracleError> {
    if alg_params.tag != 0x30 {
        return Err(OracleError::Auth(
            "expected PBES2-params SEQUENCE in Oracle SEPS wallet".to_owned(),
        ));
    }
    let pbes2_items = read_all_children(alg_params.value, 0)?;
    if pbes2_items.len() != 2 || pbes2_items[0].tag != 0x30 || pbes2_items[1].tag != 0x30 {
        return Err(OracleError::Auth(
            "malformed PBES2-params in Oracle SEPS wallet".to_owned(),
        ));
    }

    let kdf_items = read_all_children(pbes2_items[0].value, 0)?;
    if kdf_items.len() < 2 || kdf_items[0].tag != 0x06 {
        return Err(OracleError::Auth(
            "malformed PBES2 keyDerivationFunc in Oracle SEPS wallet".to_owned(),
        ));
    }
    let kdf_oid = decode_oid(kdf_items[0].value)?;
    if kdf_oid != OID_PBKDF2 {
        return Err(OracleError::Auth(format!(
            "unsupported PBES2 KDF OID `{kdf_oid}` in Oracle SEPS wallet"
        )));
    }
    if kdf_items[1].tag != 0x30 {
        return Err(OracleError::Auth(
            "expected PBKDF2-params SEQUENCE in Oracle SEPS wallet".to_owned(),
        ));
    }
    let pbkdf2_items = read_all_children(kdf_items[1].value, 0)?;
    if pbkdf2_items.len() < 2 || pbkdf2_items[0].tag != 0x04 || pbkdf2_items[1].tag != 0x02 {
        return Err(OracleError::Auth(
            "malformed PBKDF2-params in Oracle SEPS wallet".to_owned(),
        ));
    }
    let salt = pbkdf2_items[0].value;
    let iter_u64 = decode_u64_integer(pbkdf2_items[1].value)?;
    let iterations = u32::try_from(iter_u64)
        .ok()
        .filter(|&n| (1..=MAX_PBKDF2_ITERATIONS).contains(&n))
        .ok_or_else(|| {
            OracleError::Auth(format!(
                "invalid PBKDF2 iteration count {iter_u64} in Oracle SEPS wallet"
            ))
        })?;

    let mut explicit_key_len: Option<usize> = None;
    let mut prf = Pbkdf2Prf::HmacSha1;
    for item in &pbkdf2_items[2..] {
        match item.tag {
            0x02 => {
                let klen = decode_u64_integer(item.value)?;
                explicit_key_len = usize::try_from(klen).ok();
            }
            0x30 => {
                let prf_items = read_all_children(item.value, 0)?;
                if prf_items.is_empty() || prf_items[0].tag != 0x06 {
                    return Err(OracleError::Auth(
                        "malformed PBKDF2 PRF AlgorithmIdentifier in Oracle SEPS wallet".to_owned(),
                    ));
                }
                let prf_oid = decode_oid(prf_items[0].value)?;
                prf = match prf_oid.as_str() {
                    OID_HMAC_SHA1 => Pbkdf2Prf::HmacSha1,
                    OID_HMAC_SHA256 => Pbkdf2Prf::HmacSha256,
                    OID_HMAC_SHA384 => Pbkdf2Prf::HmacSha384,
                    OID_HMAC_SHA512 => Pbkdf2Prf::HmacSha512,
                    other => {
                        return Err(OracleError::Auth(format!(
                            "unsupported PBKDF2 PRF OID `{other}` in Oracle SEPS wallet"
                        )));
                    }
                };
            }
            _ => {}
        }
    }

    let enc_items = read_all_children(pbes2_items[1].value, 0)?;
    if enc_items.len() < 2 || enc_items[0].tag != 0x06 || enc_items[1].tag != 0x04 {
        return Err(OracleError::Auth(
            "malformed PBES2 encryptionScheme in Oracle SEPS wallet".to_owned(),
        ));
    }
    let enc_oid = decode_oid(enc_items[0].value)?;
    let cipher = match enc_oid.as_str() {
        OID_AES128_CBC => AesCbcCipher::Aes128,
        OID_AES192_CBC => AesCbcCipher::Aes192,
        OID_AES256_CBC => AesCbcCipher::Aes256,
        other => {
            return Err(OracleError::Auth(format!(
                "unsupported PBES2 cipher OID `{other}` in Oracle SEPS wallet"
            )));
        }
    };
    let iv: [u8; 16] = enc_items[1].value.try_into().map_err(|_| {
        OracleError::Auth("invalid AES-CBC IV length in Oracle SEPS wallet".to_owned())
    })?;
    let key_len = cipher.key_len();
    if let Some(expected) = explicit_key_len
        && expected != key_len
    {
        return Err(OracleError::Auth(
            "PBKDF2 keyLength does not match AES-CBC cipher key size in Oracle SEPS wallet"
                .to_owned(),
        ));
    }

    let mut derived = vec![0u8; key_len];
    match prf {
        Pbkdf2Prf::HmacSha1 => pbkdf2_hmac::<Sha1>(password, salt, iterations, &mut derived),
        Pbkdf2Prf::HmacSha256 => pbkdf2_hmac::<Sha256>(password, salt, iterations, &mut derived),
        Pbkdf2Prf::HmacSha384 => pbkdf2_hmac::<Sha384>(password, salt, iterations, &mut derived),
        Pbkdf2Prf::HmacSha512 => pbkdf2_hmac::<Sha512>(password, salt, iterations, &mut derived),
    }

    if ciphertext.is_empty() || !ciphertext.len().is_multiple_of(16) {
        return Err(OracleError::Auth(
            "invalid AES-CBC ciphertext block alignment in Oracle SEPS wallet".to_owned(),
        ));
    }
    let mut buf = ciphertext.to_vec();
    let decrypted_len = match cipher {
        AesCbcCipher::Aes128 => {
            let key: [u8; 16] = derived.as_slice().try_into().map_err(|_| {
                OracleError::Auth("AES-128 key derivation length mismatch".to_owned())
            })?;
            cbc::Decryptor::<aes::Aes128>::new(&key.into(), &iv.into())
                .decrypt_padded::<Pkcs7>(&mut buf)
                .map_err(|_| {
                    OracleError::Auth(
                        "failed to decrypt Oracle SEPS wallet (invalid wallet_password or corrupted cipher payload)".to_owned(),
                    )
                })?
                .len()
        }
        AesCbcCipher::Aes192 => {
            let key: [u8; 24] = derived.as_slice().try_into().map_err(|_| {
                OracleError::Auth("AES-192 key derivation length mismatch".to_owned())
            })?;
            cbc::Decryptor::<aes::Aes192>::new(&key.into(), &iv.into())
                .decrypt_padded::<Pkcs7>(&mut buf)
                .map_err(|_| {
                    OracleError::Auth(
                        "failed to decrypt Oracle SEPS wallet (invalid wallet_password or corrupted cipher payload)".to_owned(),
                    )
                })?
                .len()
        }
        AesCbcCipher::Aes256 => {
            let key: [u8; 32] = derived.as_slice().try_into().map_err(|_| {
                OracleError::Auth("AES-256 key derivation length mismatch".to_owned())
            })?;
            cbc::Decryptor::<aes::Aes256>::new(&key.into(), &iv.into())
                .decrypt_padded::<Pkcs7>(&mut buf)
                .map_err(|_| {
                    OracleError::Auth(
                        "failed to decrypt Oracle SEPS wallet (invalid wallet_password or corrupted cipher payload)".to_owned(),
                    )
                })?
                .len()
        }
    };
    buf.truncate(decrypted_len);
    Ok(buf)
}

fn extract_friendly_name(attrs_tlv: Asn1Tlv<'_>) -> Result<Option<String>, OracleError> {
    if attrs_tlv.tag != 0x31 {
        return Ok(None);
    }
    for attr in read_all_children(attrs_tlv.value, 0)? {
        if attr.tag != 0x30 {
            continue;
        }
        let parts = read_all_children(attr.value, 0)?;
        if parts.len() < 2 || parts[0].tag != 0x06 || parts[1].tag != 0x31 {
            continue;
        }
        if decode_oid(parts[0].value)? == OID_PKCS9_FRIENDLY_NAME {
            let values = read_all_children(parts[1].value, 0)?;
            if let Some(first) = values.first() {
                return Ok(Some(decode_asn1_string(*first, 0)?));
            }
        }
    }
    Ok(None)
}

fn parse_safe_contents(
    bytes: &[u8],
    secrets: &mut BTreeMap<String, String>,
    depth: usize,
) -> Result<(), OracleError> {
    if depth > MAX_ASN1_DEPTH {
        return Err(OracleError::Auth(
            "Oracle SEPS SafeContents nesting exceeds limit".to_owned(),
        ));
    }
    let (seq, _) = read_tlv(bytes, depth)?;
    if seq.tag != 0x30 {
        return Err(OracleError::Auth(
            "expected SafeContents SEQUENCE in Oracle SEPS wallet".to_owned(),
        ));
    }
    for bag in read_all_children(seq.value, depth + 1)? {
        if bag.tag != 0x30 {
            continue;
        }
        let fields = read_all_children(bag.value, depth + 1)?;
        if fields.len() < 2 || fields[0].tag != 0x06 || fields[1].tag != 0xA0 {
            continue;
        }
        let bag_oid = decode_oid(fields[0].value)?;
        if bag_oid == OID_PKCS12_SAFE_CONTENTS_BAG {
            parse_safe_contents(fields[1].value, secrets, depth + 1)?;
            continue;
        }
        if bag_oid != OID_PKCS12_SECRET_BAG {
            continue;
        }
        let friendly_name = if let Some(&attrs_tlv) = fields.get(2) {
            extract_friendly_name(attrs_tlv)?
        } else {
            None
        };
        let Some(name) = friendly_name else {
            continue;
        };
        let (secret_bag_seq, _) = read_tlv(fields[1].value, depth + 1)?;
        if secret_bag_seq.tag != 0x30 {
            continue;
        }
        let sb_fields = read_all_children(secret_bag_seq.value, depth + 1)?;
        if sb_fields.len() < 2 || sb_fields[1].tag != 0xA0 {
            continue;
        }
        let secret_val = decode_asn1_string(sb_fields[1], depth + 1)?;
        secrets.insert(name.trim().to_ascii_lowercase(), secret_val);
    }
    Ok(())
}

fn parse_encrypted_data_content(
    content_bytes: &[u8],
    password: &[u8],
    secrets: &mut BTreeMap<String, String>,
) -> Result<(), OracleError> {
    let (enc_data_seq, _) = read_tlv(content_bytes, 0)?;
    if enc_data_seq.tag != 0x30 {
        return Err(OracleError::Auth(
            "expected EncryptedData SEQUENCE in Oracle SEPS wallet".to_owned(),
        ));
    }
    let fields = read_all_children(enc_data_seq.value, 0)?;
    if fields.len() < 2 || fields[1].tag != 0x30 {
        return Err(OracleError::Auth(
            "malformed EncryptedData in Oracle SEPS wallet".to_owned(),
        ));
    }
    let eci_fields = read_all_children(fields[1].value, 0)?;
    if eci_fields.len() < 3 || eci_fields[1].tag != 0x30 {
        return Err(OracleError::Auth(
            "malformed EncryptedContentInfo in Oracle SEPS wallet".to_owned(),
        ));
    }
    let alg_fields = read_all_children(eci_fields[1].value, 0)?;
    if alg_fields.len() < 2 || alg_fields[0].tag != 0x06 {
        return Err(OracleError::Auth(
            "malformed contentEncryptionAlgorithm in Oracle SEPS wallet".to_owned(),
        ));
    }
    let alg_oid = decode_oid(alg_fields[0].value)?;
    if alg_oid != OID_PBES2 {
        return Err(OracleError::Auth(format!(
            "unsupported PKCS#12 encryption algorithm OID `{alg_oid}` in Oracle SEPS wallet"
        )));
    }
    let ciphertext = extract_octet_bytes(eci_fields[2], 0)?;
    let plaintext = decrypt_pbes2(alg_fields[1], &ciphertext, password)?;
    parse_safe_contents(&plaintext, secrets, 0)
}

fn strip_optional_sso_header(raw: &[u8]) -> Result<&[u8], OracleError> {
    if raw.is_empty() {
        return Err(OracleError::Auth(
            "Oracle SEPS wallet payload is empty".to_owned(),
        ));
    }
    if raw.len() > ORACLE_SSO_HEADER_LEN
        && (raw[..4] == ORACLE_SSO_MAGIC_BE || raw[..4] == ORACLE_SSO_MAGIC_LE)
    {
        return Ok(&raw[ORACLE_SSO_HEADER_LEN..]);
    }
    if raw[0] == 0x30 {
        return Ok(raw);
    }
    Err(OracleError::Auth(
        "unrecognized Oracle SEPS wallet header; expected DER PKCS#12 PFX or Oracle SSO header"
            .to_owned(),
    ))
}

fn normalize_target_key(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.starts_with('(') {
        trimmed
            .chars()
            .filter(|c| !c.is_ascii_whitespace())
            .map(|c| c.to_ascii_lowercase())
            .collect()
    } else {
        trimmed.to_ascii_lowercase()
    }
}

impl SepsCredentialStore {
    /// Parse an Oracle `cwallet.sso` or `ewallet.p12` PKCS#12 credential store in memory.
    pub fn parse(raw_bytes: &[u8], wallet_password: Option<&str>) -> Result<Self, OracleError> {
        let pfx_bytes = strip_optional_sso_header(raw_bytes)?;
        let (pfx_seq, _) = read_tlv(pfx_bytes, 0)?;
        if pfx_seq.tag != 0x30 {
            return Err(OracleError::Auth(
                "expected PKCS#12 PFX SEQUENCE in Oracle SEPS wallet".to_owned(),
            ));
        }
        let pfx_fields = read_all_children(pfx_seq.value, 0)?;
        if pfx_fields.len() < 2 || pfx_fields[1].tag != 0x30 {
            return Err(OracleError::Auth(
                "malformed PKCS#12 PFX authSafe in Oracle SEPS wallet".to_owned(),
            ));
        }
        let auth_safe_fields = read_all_children(pfx_fields[1].value, 0)?;
        if auth_safe_fields.len() < 2
            || auth_safe_fields[0].tag != 0x06
            || auth_safe_fields[1].tag != 0xA0
        {
            return Err(OracleError::Auth(
                "malformed authSafe ContentInfo in Oracle SEPS wallet".to_owned(),
            ));
        }
        let auth_safe_oid = decode_oid(auth_safe_fields[0].value)?;
        if auth_safe_oid != OID_PKCS7_DATA {
            return Err(OracleError::Auth(format!(
                "unsupported PKCS#12 authSafe contentType `{auth_safe_oid}` in Oracle SEPS wallet"
            )));
        }
        let (auth_safe_octets_tlv, _) = read_tlv(auth_safe_fields[1].value, 0)?;
        let auth_safe_payload = extract_octet_bytes(auth_safe_octets_tlv, 0)?;
        let (safe_list_seq, _) = read_tlv(&auth_safe_payload, 0)?;
        if safe_list_seq.tag != 0x30 {
            return Err(OracleError::Auth(
                "expected AuthenticatedSafe SEQUENCE in Oracle SEPS wallet".to_owned(),
            ));
        }

        let password_bytes = wallet_password.unwrap_or("").as_bytes();
        let mut secrets: BTreeMap<String, String> = BTreeMap::new();
        let mut last_decrypt_err: Option<OracleError> = None;

        for ci in read_all_children(safe_list_seq.value, 0)? {
            if ci.tag != 0x30 {
                continue;
            }
            let ci_fields = read_all_children(ci.value, 0)?;
            if ci_fields.len() < 2 || ci_fields[0].tag != 0x06 || ci_fields[1].tag != 0xA0 {
                continue;
            }
            let ci_oid = decode_oid(ci_fields[0].value)?;
            match ci_oid.as_str() {
                OID_PKCS7_DATA => {
                    let (octets_tlv, _) = read_tlv(ci_fields[1].value, 0)?;
                    let data = extract_octet_bytes(octets_tlv, 0)?;
                    parse_safe_contents(&data, &mut secrets, 0)?;
                }
                OID_PKCS7_ENCRYPTED_DATA => {
                    if let Err(err) = parse_encrypted_data_content(
                        ci_fields[1].value,
                        password_bytes,
                        &mut secrets,
                    ) {
                        last_decrypt_err = Some(err);
                    }
                }
                _ => {}
            }
        }

        if secrets.is_empty()
            && let Some(err) = last_decrypt_err
        {
            return Err(err);
        }

        Ok(Self::from_secret_map(&secrets))
    }

    fn from_secret_map(secrets: &BTreeMap<String, String>) -> Self {
        let mut connect_strings: BTreeMap<String, String> = BTreeMap::new();
        let mut usernames: BTreeMap<String, String> = BTreeMap::new();
        let mut passwords: BTreeMap<String, String> = BTreeMap::new();

        for (key, value) in secrets {
            if !key.starts_with(SEPS_PREFIX) {
                continue;
            }
            if let Some(idx) = key.strip_prefix(SEPS_CONNECT_STRING_PREFIX)
                && !idx.is_empty()
                && idx.bytes().all(|b| b.is_ascii_digit())
            {
                connect_strings.insert(idx.to_owned(), value.clone());
            } else if let Some(idx) = key.strip_prefix(SEPS_USERNAME_PREFIX)
                && !idx.is_empty()
                && idx.bytes().all(|b| b.is_ascii_digit())
            {
                usernames.insert(idx.to_owned(), value.clone());
            } else if let Some(idx) = key.strip_prefix(SEPS_PASSWORD_PREFIX)
                && !idx.is_empty()
                && idx.bytes().all(|b| b.is_ascii_digit())
            {
                passwords.insert(idx.to_owned(), value.clone());
            }
        }

        let mut entries = Vec::with_capacity(connect_strings.len());
        for (idx, connect_string) in connect_strings {
            if let Some(user) = usernames.get(&idx) {
                let password = passwords.get(&idx).cloned().unwrap_or_default();
                entries.push(SepsIndexedEntry {
                    connect_string,
                    user: user.clone(),
                    password,
                });
            }
        }

        let default_credential = secrets.get(SEPS_DEFAULT_USERNAME).map(|user| {
            let password = secrets
                .get(SEPS_DEFAULT_PASSWORD)
                .cloned()
                .unwrap_or_default();
            SepsCredential {
                user: user.clone(),
                password,
            }
        });

        Self {
            entries,
            default_credential,
        }
    }

    /// Resolve a credential matching any candidate target (case-insensitive) or the wallet default.
    #[must_use]
    pub fn resolve(&self, candidates: &[&str]) -> Option<SepsCredential> {
        for candidate in candidates {
            let norm_candidate = normalize_target_key(candidate);
            if norm_candidate.is_empty() {
                continue;
            }
            if let Some(entry) = self
                .entries
                .iter()
                .find(|e| normalize_target_key(&e.connect_string) == norm_candidate)
            {
                return Some(SepsCredential {
                    user: entry.user.clone(),
                    password: entry.password.clone(),
                });
            }
        }
        self.default_credential.clone()
    }
}

fn read_seps_bytes_from_zip(zip_bytes: &[u8]) -> Result<Option<Vec<u8>>, OracleError> {
    let cursor = Cursor::new(zip_bytes);
    let mut archive = zip::ZipArchive::new(cursor)
        .map_err(|e| OracleError::Auth(format!("invalid Oracle SEPS wallet .zip archive: {e}")))?;
    let mut sso_bytes = Vec::new();
    let mut p12_bytes = Vec::new();
    for idx in 0..archive.len() {
        let mut file = archive.by_index(idx).map_err(|e| {
            OracleError::Auth(format!("failed reading Oracle SEPS wallet zip entry: {e}"))
        })?;
        let name = Path::new(file.name())
            .file_name()
            .and_then(|s| s.to_str())
            .unwrap_or("")
            .to_ascii_lowercase();
        if name == "cwallet.sso" {
            file.read_to_end(&mut sso_bytes).map_err(|e| {
                OracleError::Auth(format!("failed reading cwallet.sso from wallet zip: {e}"))
            })?;
        } else if name == "ewallet.p12" {
            file.read_to_end(&mut p12_bytes).map_err(|e| {
                OracleError::Auth(format!("failed reading ewallet.p12 from wallet zip: {e}"))
            })?;
        }
    }
    if !sso_bytes.is_empty() {
        Ok(Some(sso_bytes))
    } else if !p12_bytes.is_empty() {
        Ok(Some(p12_bytes))
    } else {
        Ok(None)
    }
}

fn read_seps_bytes_from_dir(dir: &Path) -> Result<Option<Vec<u8>>, OracleError> {
    for filename in ["cwallet.sso", "ewallet.p12"] {
        let candidate = dir.join(filename);
        if candidate.is_file() {
            let bytes = std::fs::read(&candidate).map_err(|e| {
                OracleError::Auth(format!(
                    "failed to read Oracle SEPS wallet file {}: {e}",
                    candidate.display()
                ))
            })?;
            return Ok(Some(bytes));
        }
    }
    Ok(None)
}

fn discover_seps_wallet_bytes(cfg: &NativeOracleConfig) -> Result<Vec<u8>, OracleError> {
    if let Some(ref raw) = cfg.cwallet_sso_data
        && !raw.is_empty()
    {
        return Ok(raw.clone());
    }

    if let Some(ref loc) = cfg.wallet_location {
        let path = Path::new(loc);
        if !path.exists() {
            return Err(OracleError::Auth(format!(
                "Oracle externalauth wallet_location does not exist: {}",
                path.display()
            )));
        }
        if path.is_file() {
            let bytes = std::fs::read(path).map_err(|e| {
                OracleError::Auth(format!(
                    "failed to read Oracle SEPS wallet file {}: {e}",
                    path.display()
                ))
            })?;
            if bytes.starts_with(b"PK") {
                if let Some(extracted) = read_seps_bytes_from_zip(&bytes)? {
                    return Ok(extracted);
                }
                return Err(OracleError::Auth(format!(
                    "Oracle wallet zip {} does not contain cwallet.sso or ewallet.p12",
                    path.display()
                )));
            }
            return Ok(bytes);
        }
        if let Some(bytes) = read_seps_bytes_from_dir(path)? {
            return Ok(bytes);
        }
    }

    if let Some(ref tns_admin) = cfg.tns_admin
        && let Some(bytes) = read_seps_bytes_from_dir(Path::new(tns_admin))?
    {
        return Ok(bytes);
    }

    if let Ok(env_tns_admin) = std::env::var("TNS_ADMIN")
        && !env_tns_admin.trim().is_empty()
        && let Some(bytes) = read_seps_bytes_from_dir(Path::new(env_tns_admin.trim()))?
    {
        return Ok(bytes);
    }

    Err(OracleError::Auth(
        "Oracle externalauth requires a SEPS wallet (cwallet.sso or ewallet.p12) in wallet_location, tns_admin, or TNS_ADMIN".to_owned(),
    ))
}

/// Resolve Oracle SEPS `(user, password)` credentials for `cfg` and `resolved_connect_string`.
pub fn resolve_seps_credentials(
    cfg: &NativeOracleConfig,
    resolved_connect_string: &str,
) -> Result<SepsCredential, OracleError> {
    let wallet_bytes = discover_seps_wallet_bytes(cfg)?;
    let store = SepsCredentialStore::parse(&wallet_bytes, cfg.wallet_password.as_deref())?;
    let host_port_service = format!("{}:{}/{}", cfg.host, cfg.port, cfg.service_name);
    let mut candidates: Vec<&str> = Vec::with_capacity(6);
    if let Some(ref dsn) = cfg.dsn {
        candidates.push(dsn.as_str());
    }
    if let Some(ref desc) = cfg.connect_descriptor {
        candidates.push(desc.as_str());
    }
    candidates.push(resolved_connect_string);
    candidates.push(&host_port_service);
    candidates.push(cfg.service_name.as_str());
    if let Some(ref sid) = cfg.sid {
        candidates.push(sid.as_str());
    }
    store.resolve(&candidates).ok_or_else(|| {
        let target = cfg
            .dsn
            .as_deref()
            .or(cfg.connect_descriptor.as_deref())
            .unwrap_or(resolved_connect_string);
        OracleError::Auth(format!(
            "Oracle SEPS wallet does not contain credentials matching `{target}` and has no default credential"
        ))
    })
}

#[cfg(test)]
mod tests {
    use cbc::cipher::block_padding::Pkcs7;
    use cbc::cipher::{BlockModeEncrypt, KeyIvInit};
    use pbkdf2::pbkdf2_hmac;
    use sha1::Sha1;
    use sha2::Sha256;

    use super::{
        ORACLE_SSO_MAGIC_BE, SepsCredential, SepsCredentialStore, resolve_seps_credentials,
    };
    use crate::config::{NativeOracleConfig, RawOracleOptions};
    use crate::errors::OracleError;

    fn der_tlv(tag: u8, body: &[u8]) -> Vec<u8> {
        let mut out = vec![tag];
        let len = body.len();
        if len < 0x80 {
            out.push(len as u8);
        } else if len <= 0xFF {
            out.push(0x81);
            out.push(len as u8);
        } else {
            out.push(0x82);
            out.push((len >> 8) as u8);
            out.push((len & 0xFF) as u8);
        }
        out.extend_from_slice(body);
        out
    }

    fn der_seq(items: &[Vec<u8>]) -> Vec<u8> {
        let mut body = Vec::new();
        for item in items {
            body.extend_from_slice(item);
        }
        der_tlv(0x30, &body)
    }

    fn der_set(items: &[Vec<u8>]) -> Vec<u8> {
        let mut body = Vec::new();
        for item in items {
            body.extend_from_slice(item);
        }
        der_tlv(0x31, &body)
    }

    fn der_int(val: u64) -> Vec<u8> {
        if val == 0 {
            return der_tlv(0x02, &[0]);
        }
        let mut bytes = val.to_be_bytes().to_vec();
        while bytes.len() > 1 && bytes[0] == 0 {
            bytes.remove(0);
        }
        if (bytes[0] & 0x80) != 0 {
            bytes.insert(0, 0);
        }
        der_tlv(0x02, &bytes)
    }

    fn der_oid(dotted: &str) -> Vec<u8> {
        let arcs: Vec<u64> = dotted
            .split('.')
            .map(|p| p.parse::<u64>().expect("numeric arc"))
            .collect();
        let mut body = vec![(arcs[0] * 40 + arcs[1]) as u8];
        for &arc in &arcs[2..] {
            if arc == 0 {
                body.push(0);
                continue;
            }
            let mut chunks = Vec::new();
            let mut rem = arc;
            while rem > 0 {
                chunks.push((rem & 0x7F) as u8);
                rem >>= 7;
            }
            chunks.reverse();
            for (i, chunk) in chunks.iter().enumerate() {
                if i + 1 < chunks.len() {
                    body.push(chunk | 0x80);
                } else {
                    body.push(*chunk);
                }
            }
        }
        der_tlv(0x06, &body)
    }

    fn der_bmp_string(s: &str) -> Vec<u8> {
        let mut body = Vec::with_capacity(s.len() * 2);
        for unit in s.encode_utf16() {
            body.extend_from_slice(&unit.to_be_bytes());
        }
        der_tlv(0x1E, &body)
    }

    fn build_secret_bag(friendly_name: &str, secret_value: &str) -> Vec<u8> {
        let secret_bag_seq = der_seq(&[
            der_oid("1.2.840.113549.1.12.10.1.5"),
            der_tlv(0xA0, &der_tlv(0x04, secret_value.as_bytes())),
        ]);
        let attr = der_seq(&[
            der_oid("1.2.840.113549.1.9.20"),
            der_set(&[der_bmp_string(friendly_name)]),
        ]);
        der_seq(&[
            der_oid("1.2.840.113549.1.12.10.1.5"),
            der_tlv(0xA0, &secret_bag_seq),
            der_set(&[attr]),
        ])
    }

    fn build_plain_pfx(entries: &[(&str, &str)]) -> Vec<u8> {
        let bags: Vec<Vec<u8>> = entries
            .iter()
            .map(|(k, v)| build_secret_bag(k, v))
            .collect();
        let safe_contents = der_seq(&bags);
        let content_info = der_seq(&[
            der_oid("1.2.840.113549.1.7.1"),
            der_tlv(0xA0, &der_tlv(0x04, &safe_contents)),
        ]);
        let auth_safe_list = der_seq(&[content_info]);
        let auth_safe = der_seq(&[
            der_oid("1.2.840.113549.1.7.1"),
            der_tlv(0xA0, &der_tlv(0x04, &auth_safe_list)),
        ]);
        der_seq(&[der_int(3), auth_safe])
    }

    fn build_pbes2_encrypted_pfx(
        entries: &[(&str, &str)],
        password: &str,
        use_aes256_sha256: bool,
    ) -> Vec<u8> {
        let bags: Vec<Vec<u8>> = entries
            .iter()
            .map(|(k, v)| build_secret_bag(k, v))
            .collect();
        let safe_contents = der_seq(&bags);
        let salt = b"0123456789abcdef";
        let iv: [u8; 16] = *b"fedcba9876543210";
        let iterations = 100u32;

        let padded_len = (safe_contents.len() / 16 + 1) * 16;
        let mut buf = vec![0u8; padded_len];
        buf[..safe_contents.len()].copy_from_slice(&safe_contents);

        let (ciphertext, pbkdf2_params, enc_alg) = if use_aes256_sha256 {
            let mut key = [0u8; 32];
            pbkdf2_hmac::<Sha256>(password.as_bytes(), salt, iterations, &mut key);
            let ct = cbc::Encryptor::<aes::Aes256>::new(&key.into(), &iv.into())
                .encrypt_padded::<Pkcs7>(&mut buf, safe_contents.len())
                .expect("aes256 encrypt")
                .to_vec();
            let prf_alg = der_seq(&[der_oid("1.2.840.113549.2.9"), der_tlv(0x05, &[])]);
            let kdf_params =
                der_seq(&[der_tlv(0x04, salt), der_int(u64::from(iterations)), prf_alg]);
            let enc = der_seq(&[der_oid("2.16.840.1.101.3.4.1.42"), der_tlv(0x04, &iv)]);
            (ct, kdf_params, enc)
        } else {
            let mut key = [0u8; 16];
            pbkdf2_hmac::<Sha1>(password.as_bytes(), salt, iterations, &mut key);
            let ct = cbc::Encryptor::<aes::Aes128>::new(&key.into(), &iv.into())
                .encrypt_padded::<Pkcs7>(&mut buf, safe_contents.len())
                .expect("aes128 encrypt")
                .to_vec();
            let kdf_params = der_seq(&[der_tlv(0x04, salt), der_int(u64::from(iterations))]);
            let enc = der_seq(&[der_oid("2.16.840.1.101.3.4.1.2"), der_tlv(0x04, &iv)]);
            (ct, kdf_params, enc)
        };

        let kdf_alg = der_seq(&[der_oid("1.2.840.113549.1.5.12"), pbkdf2_params]);
        let pbes2_params = der_seq(&[kdf_alg, enc_alg]);
        let content_enc_alg = der_seq(&[der_oid("1.2.840.113549.1.5.13"), pbes2_params]);
        let enc_content_info = der_seq(&[
            der_oid("1.2.840.113549.1.7.1"),
            content_enc_alg,
            der_tlv(0x80, &ciphertext),
        ]);
        let encrypted_data = der_seq(&[der_int(0), enc_content_info]);
        let content_info = der_seq(&[
            der_oid("1.2.840.113549.1.7.6"),
            der_tlv(0xA0, &encrypted_data),
        ]);
        let auth_safe_list = der_seq(&[content_info]);
        let auth_safe = der_seq(&[
            der_oid("1.2.840.113549.1.7.1"),
            der_tlv(0xA0, &der_tlv(0x04, &auth_safe_list)),
        ]);
        der_seq(&[der_int(3), auth_safe])
    }

    #[test]
    fn parses_plain_and_sso_prefixed_cwallet_and_resolves_alias_and_default() {
        let pfx = build_plain_pfx(&[
            ("oracle.security.client.connect_string1", "MYDB_HIGH"),
            ("oracle.security.client.username1", "app_user"),
            ("oracle.security.client.password1", "top-secret-1"),
            ("oracle.security.client.default_username", "default_user"),
            ("oracle.security.client.default_password", "default-secret"),
        ]);

        let mut sso = Vec::with_capacity(12 + pfx.len());
        sso.extend_from_slice(&ORACLE_SSO_MAGIC_BE);
        sso.extend_from_slice(&[0x00; 8]);
        sso.extend_from_slice(&pfx);

        for bytes in [&pfx, &sso] {
            let store = SepsCredentialStore::parse(bytes, None).expect("parse SEPS");
            let matched = store
                .resolve(&["mydb_high"])
                .expect("case-insensitive alias");
            assert_eq!(matched.user, "app_user");
            assert_eq!(matched.password, "top-secret-1");

            let fallback = store.resolve(&["other_alias"]).expect("default fallback");
            assert_eq!(fallback.user, "default_user");
            assert_eq!(fallback.password, "default-secret");

            let debug_store = format!("{store:?}");
            assert!(!debug_store.contains("top-secret-1"));
            assert!(!debug_store.contains("default-secret"));
            let debug_cred = format!("{matched:?}");
            assert!(debug_cred.contains("<redacted>"));
            assert!(!debug_cred.contains("top-secret-1"));
        }
    }

    #[test]
    fn parses_pbes2_aes128_sha1_and_aes256_sha256_encrypted_wallets() {
        let entries = [
            ("oracle.security.client.connect_string1", "prod_db"),
            ("oracle.security.client.username1", "prod_svc"),
            ("oracle.security.client.password1", "prod-pw-999"),
        ];

        for use_aes256 in [false, true] {
            let pfx = build_pbes2_encrypted_pfx(&entries, "wallet-pass-123", use_aes256);
            let store = SepsCredentialStore::parse(&pfx, Some("wallet-pass-123"))
                .expect("decrypt PBES2 wallet");
            let cred = store.resolve(&["PROD_DB"]).expect("match alias");
            assert_eq!(
                cred,
                SepsCredential {
                    user: "prod_svc".to_owned(),
                    password: "prod-pw-999".to_owned(),
                }
            );

            let bad_pw_err = SepsCredentialStore::parse(&pfx, Some("wrong-password"))
                .expect_err("wrong wallet password must fail");
            assert!(matches!(bad_pw_err, OracleError::Auth(_)));
            assert!(!bad_pw_err.to_string().contains("wrong-password"));
            assert!(!bad_pw_err.to_string().contains("prod-pw-999"));
        }
    }

    #[test]
    fn missing_alias_without_default_returns_auth_error_without_secret_leak() {
        let pfx = build_plain_pfx(&[
            ("oracle.security.client.connect_string1", "only_alias"),
            ("oracle.security.client.username1", "svc_user"),
            ("oracle.security.client.password1", "super-secret-pw"),
        ]);
        let cfg = NativeOracleConfig::validate(RawOracleOptions {
            dsn: Some("unknown_alias".to_owned()),
            cwallet_sso_data: Some(pfx),
            externalauth: true,
            ..Default::default()
        })
        .expect("valid cfg");

        let err = resolve_seps_credentials(&cfg, "unknown_alias")
            .expect_err("missing alias without default must fail");
        assert!(matches!(err, OracleError::Auth(_)));
        let msg = err.to_string();
        assert!(msg.contains("unknown_alias"));
        assert!(!msg.contains("super-secret-pw"));
    }

    #[test]
    fn missing_wallet_returns_auth_error_never_system_fallback() {
        let cfg = NativeOracleConfig::validate(RawOracleOptions {
            dsn: Some("mydb".to_owned()),
            wallet_location: Some("/nonexistent/vtb-seps-wallet-dir".to_owned()),
            externalauth: true,
            ..Default::default()
        })
        .expect("valid cfg");
        let err = resolve_seps_credentials(&cfg, "mydb").expect_err("missing wallet must fail");
        assert!(matches!(err, OracleError::Auth(_)));
    }
}
