//! Pure-Rust Oracle Secure External Password Store (SEPS) parser for `ewallet.p12` and SSO-prefixed PKCS#12 wallets.
//!
//! Supported formats:
//! - Standard DER/BER PKCS#12 PFX containers (`ewallet.p12`, including `.zip` wallet bundles) using
//!   PBES2 + PBKDF2 (`HMAC-SHA1`/`SHA256`/`SHA384`/`SHA512`) + AES-CBC (`128`/`192`/`256`) or legacy
//!   PKCS#12 PBE (`pbeWithSHAAnd3-KeyTripleDES-CBC` / `pbeWithSHAAnd2-KeyTripleDES-CBC`), with
//!   RFC 7292 `MacData` HMAC verification when present.
//! - Auto-login `cwallet.sso` payloads carrying the 12-byte Oracle SSO header prefix followed by a
//!   PKCS#12 PFX container using an empty password. Proprietary obfuscated SSO password headers are
//!   not supported.

use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::io::{Cursor, Read};
use std::path::{Path, PathBuf};
use std::sync::{LazyLock, Mutex};
use std::time::UNIX_EPOCH;

use cbc::cipher::block_padding::Pkcs7;
use cbc::cipher::{BlockModeDecrypt, KeyIvInit};
use des::cipher::consts::U8;
use des::cipher::{BlockCipherDecrypt, BlockSizeUser};
use des::{TdesEde2, TdesEde3};
use hmac::{Hmac, KeyInit, Mac};
use pbkdf2::pbkdf2_hmac;
use sha1::Sha1;
use sha2::{Digest, Sha256, Sha384, Sha512};
use zeroize::{Zeroize, Zeroizing};

use crate::config::OracleClientConfig;
use crate::errors::OracleError;

const ORACLE_SSO_MAGIC_BE: [u8; 4] = [0xA1, 0xF8, 0x4E, 0x37];
const ORACLE_SSO_MAGIC_LE: [u8; 4] = [0x37, 0x4E, 0xF8, 0xA1];
const ORACLE_SSO_HEADER_LEN: usize = 12;

const OID_SHA1: &str = "1.3.14.3.2.26";
const OID_SHA256: &str = "2.16.840.1.101.3.4.2.1";
const OID_SHA384: &str = "2.16.840.1.101.3.4.2.2";
const OID_SHA512: &str = "2.16.840.1.101.3.4.2.3";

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
const OID_PBE_SHA1_3DES_CBC: &str = "1.2.840.113549.1.12.1.3";
const OID_PBE_SHA1_2DES_CBC: &str = "1.2.840.113549.1.12.1.4";

const SEPS_PREFIX: &str = "oracle.security.client.";
const SEPS_CONNECT_STRING_PREFIX: &str = "oracle.security.client.connect_string";
const SEPS_USERNAME_PREFIX: &str = "oracle.security.client.username";
const SEPS_PASSWORD_PREFIX: &str = "oracle.security.client.password";
const SEPS_DEFAULT_USERNAME: &str = "oracle.security.client.default_username";
const SEPS_DEFAULT_PASSWORD: &str = "oracle.security.client.default_password";

const MAX_PBKDF2_ITERATIONS: u32 = 1_000_000;
const MAX_WALLET_TOTAL_ITERATIONS: u64 = 2_000_000;
const MAX_ENCRYPTED_BLOBS: usize = 16;
const MAX_WALLET_FILE_BYTES: usize = 4 * 1024 * 1024;
const MAX_WALLET_ZIP_ENTRIES: usize = 64;
const MAX_ASN1_DEPTH: usize = 32;
const MAX_CACHED_WALLETS: usize = 64;

const DECRYPT_FAILURE_MSG: &str =
    "failed to decrypt Oracle SEPS wallet (invalid wallet_password or corrupted cipher payload)";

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
    password: Zeroizing<String>,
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

#[derive(Clone, Hash, PartialEq, Eq)]
enum SepsWalletCacheSource {
    File {
        path: PathBuf,
        len: u64,
        mtime_ns: u128,
        #[cfg(unix)]
        dev: u64,
        #[cfg(unix)]
        ino: u64,
    },
    Inline {
        digest: [u8; 32],
    },
}

#[derive(Clone, Hash, PartialEq, Eq)]
struct SepsWalletCacheKey {
    source: SepsWalletCacheSource,
    password_present: bool,
    password_digest: [u8; 32],
}

static SEPS_WALLET_CACHE: LazyLock<Mutex<HashMap<SepsWalletCacheKey, SepsCredentialStore>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

struct WorkBudget {
    total_iterations: u64,
    encrypted_blobs: usize,
}

impl WorkBudget {
    const fn new() -> Self {
        Self {
            total_iterations: 0,
            encrypted_blobs: 0,
        }
    }

    fn charge_iterations(&mut self, iterations: u32) -> Result<(), OracleError> {
        if iterations == 0 || iterations > MAX_PBKDF2_ITERATIONS {
            return Err(OracleError::Auth(format!(
                "invalid KDF iteration count {iterations} in Oracle SEPS wallet"
            )));
        }
        let next = self.total_iterations.saturating_add(u64::from(iterations));
        if next > MAX_WALLET_TOTAL_ITERATIONS {
            return Err(OracleError::Auth(
                "Oracle SEPS wallet cumulative KDF iteration budget exceeded".to_owned(),
            ));
        }
        self.total_iterations = next;
        Ok(())
    }

    fn charge_encrypted_blob(&mut self) -> Result<(), OracleError> {
        self.encrypted_blobs += 1;
        if self.encrypted_blobs > MAX_ENCRYPTED_BLOBS {
            return Err(OracleError::Auth(
                "Oracle SEPS wallet exceeds maximum supported encrypted content parts".to_owned(),
            ));
        }
        Ok(())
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
        if acc > (u64::MAX >> 7) {
            return Err(OracleError::Auth("ASN.1 OID arc overflow".to_owned()));
        }
        acc = (acc << 7) | u64::from(b & 0x7F);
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

fn decode_asn1_string(tlv: Asn1Tlv<'_>, depth: usize) -> Result<Zeroizing<String>, OracleError> {
    if depth > MAX_ASN1_DEPTH {
        return Err(OracleError::Auth(
            "ASN.1 string nesting exceeds limit in Oracle SEPS wallet".to_owned(),
        ));
    }
    let mut raw = match tlv.tag {
        0x1E => {
            if !tlv.value.len().is_multiple_of(2) {
                return Err(OracleError::Auth(
                    "odd-length BMPString in Oracle SEPS wallet".to_owned(),
                ));
            }
            let units: Zeroizing<Vec<u16>> = Zeroizing::new(
                tlv.value
                    .as_chunks::<2>()
                    .0
                    .iter()
                    .map(|pair| u16::from_be_bytes(*pair))
                    .collect(),
            );
            String::from_utf16(&units).map_err(|_| {
                OracleError::Auth("invalid UTF-16 BMPString in Oracle SEPS wallet".to_owned())
            })?
        }
        0x0C | 0x13 | 0x16 | 0x1A | 0x04 => String::from_utf8(tlv.value.to_vec())
            .map_err(|_| OracleError::Auth("non-UTF-8 string in Oracle SEPS wallet".to_owned()))?,
        0x24 => {
            let bytes = Zeroizing::new(extract_octet_bytes(tlv, depth + 1)?);
            String::from_utf8(bytes.to_vec()).map_err(|_| {
                OracleError::Auth("non-UTF-8 constructed string in Oracle SEPS wallet".to_owned())
            })?
        }
        0xA0 => {
            let (inner, _) = read_tlv(tlv.value, depth + 1)?;
            return decode_asn1_string(inner, depth + 1);
        }
        other => {
            return Err(OracleError::Auth(format!(
                "unsupported ASN.1 string tag 0x{other:02x} in Oracle SEPS wallet"
            )));
        }
    };
    let trimmed = Zeroizing::new(raw.trim_end_matches('\0').to_owned());
    raw.zeroize();
    Ok(trimmed)
}

#[derive(Clone, Copy)]
enum Pbkdf2Prf {
    HmacSha1,
    HmacSha256,
    HmacSha384,
    HmacSha512,
}

#[derive(Clone, Copy)]
enum Pkcs12MacHash {
    Sha1,
    Sha256,
    Sha384,
    Sha512,
}

impl Pkcs12MacHash {
    const fn block_len(self) -> usize {
        match self {
            Self::Sha1 | Self::Sha256 => 64,
            Self::Sha384 | Self::Sha512 => 128,
        }
    }

    const fn digest_len(self) -> usize {
        match self {
            Self::Sha1 => 20,
            Self::Sha256 => 32,
            Self::Sha384 => 48,
            Self::Sha512 => 64,
        }
    }

    fn hash_once(self, data: &[u8]) -> Vec<u8> {
        match self {
            Self::Sha1 => Sha1::digest(data).to_vec(),
            Self::Sha256 => Sha256::digest(data).to_vec(),
            Self::Sha384 => Sha384::digest(data).to_vec(),
            Self::Sha512 => Sha512::digest(data).to_vec(),
        }
    }
}

fn encode_pkcs12_bmp_password(password: &str) -> Zeroizing<Vec<u8>> {
    if password.is_empty() {
        return Zeroizing::new(vec![0x00, 0x00]);
    }
    let mut out = Vec::with_capacity((password.len() + 1) * 2);
    for unit in password.encode_utf16() {
        out.extend_from_slice(&unit.to_be_bytes());
    }
    out.extend_from_slice(&[0x00, 0x00]);
    Zeroizing::new(out)
}

/// RFC 7292 Appendix B.2 PKCS#12 key derivation (`id = 3` for integrity MAC keys).
fn pkcs12_kdf(
    hash: Pkcs12MacHash,
    id: u8,
    password_bmp: &[u8],
    salt: &[u8],
    iterations: u32,
    out_len: usize,
) -> Zeroizing<Vec<u8>> {
    let v = hash.block_len();
    let u = hash.digest_len();
    let d = vec![id; v];

    let s_len = if salt.is_empty() {
        0
    } else {
        v * salt.len().div_ceil(v)
    };
    let mut s = Vec::with_capacity(s_len);
    for idx in 0..s_len {
        s.push(salt[idx % salt.len()]);
    }

    let p_len = if password_bmp.is_empty() {
        0
    } else {
        v * password_bmp.len().div_ceil(v)
    };
    let mut p = Zeroizing::new(Vec::with_capacity(p_len));
    for idx in 0..p_len {
        p.push(password_bmp[idx % password_bmp.len()]);
    }

    let mut i_buf = Zeroizing::new(Vec::with_capacity(s.len() + p.len()));
    i_buf.extend_from_slice(&s);
    i_buf.extend_from_slice(&p);

    let c = out_len.div_ceil(u);
    let mut derived = Zeroizing::new(Vec::with_capacity(c * u));
    for block_idx in 0..c {
        let mut input = Zeroizing::new(Vec::with_capacity(d.len() + i_buf.len()));
        input.extend_from_slice(&d);
        input.extend_from_slice(&i_buf);
        let mut a = Zeroizing::new(hash.hash_once(&input));
        for _ in 1..iterations {
            a = Zeroizing::new(hash.hash_once(&a));
        }
        derived.extend_from_slice(&a);
        if block_idx + 1 < c {
            let mut b = Zeroizing::new(Vec::with_capacity(v));
            for idx in 0..v {
                b.push(a[idx % a.len()]);
            }
            for chunk in i_buf.chunks_exact_mut(v) {
                let mut carry = 1u16;
                for idx in (0..v).rev() {
                    let sum = u16::from(chunk[idx]) + u16::from(b[idx]) + carry;
                    chunk[idx] = (sum & 0xFF) as u8;
                    carry = sum >> 8;
                }
            }
        }
    }
    derived.truncate(out_len);
    derived
}

fn verify_hmac(hash: Pkcs12MacHash, key: &[u8], data: &[u8], expected: &[u8]) -> bool {
    match hash {
        Pkcs12MacHash::Sha1 => Hmac::<Sha1>::new_from_slice(key)
            .map(|mut m| {
                m.update(data);
                m.verify_slice(expected).is_ok()
            })
            .unwrap_or(false),
        Pkcs12MacHash::Sha256 => Hmac::<Sha256>::new_from_slice(key)
            .map(|mut m| {
                m.update(data);
                m.verify_slice(expected).is_ok()
            })
            .unwrap_or(false),
        Pkcs12MacHash::Sha384 => Hmac::<Sha384>::new_from_slice(key)
            .map(|mut m| {
                m.update(data);
                m.verify_slice(expected).is_ok()
            })
            .unwrap_or(false),
        Pkcs12MacHash::Sha512 => Hmac::<Sha512>::new_from_slice(key)
            .map(|mut m| {
                m.update(data);
                m.verify_slice(expected).is_ok()
            })
            .unwrap_or(false),
    }
}

fn verify_pfx_mac(
    mac_data_tlv: Asn1Tlv<'_>,
    auth_safe_payload: &[u8],
    password: &str,
    budget: &mut WorkBudget,
) -> Result<(), OracleError> {
    if mac_data_tlv.tag != 0x30 {
        return Err(OracleError::Auth(
            "malformed PKCS#12 MacData in Oracle SEPS wallet".to_owned(),
        ));
    }
    let fields = read_all_children(mac_data_tlv.value, 0)?;
    if fields.len() < 2 || fields[0].tag != 0x30 || fields[1].tag != 0x04 {
        return Err(OracleError::Auth(
            "malformed PKCS#12 MacData fields in Oracle SEPS wallet".to_owned(),
        ));
    }
    let digest_info = read_all_children(fields[0].value, 0)?;
    if digest_info.len() < 2 || digest_info[0].tag != 0x30 || digest_info[1].tag != 0x04 {
        return Err(OracleError::Auth(
            "malformed PKCS#12 DigestInfo in Oracle SEPS wallet".to_owned(),
        ));
    }
    let alg_items = read_all_children(digest_info[0].value, 0)?;
    if alg_items.is_empty() || alg_items[0].tag != 0x06 {
        return Err(OracleError::Auth(
            "malformed PKCS#12 MAC AlgorithmIdentifier in Oracle SEPS wallet".to_owned(),
        ));
    }
    let hash = match decode_oid(alg_items[0].value)?.as_str() {
        OID_SHA1 => Pkcs12MacHash::Sha1,
        OID_SHA256 => Pkcs12MacHash::Sha256,
        OID_SHA384 => Pkcs12MacHash::Sha384,
        OID_SHA512 => Pkcs12MacHash::Sha512,
        other => {
            return Err(OracleError::Auth(format!(
                "unsupported PKCS#12 MAC digest OID `{other}` in Oracle SEPS wallet"
            )));
        }
    };
    let expected_mac = digest_info[1].value;
    let salt = fields[1].value;
    let iterations = if let Some(&iter_tlv) = fields.get(2) {
        if iter_tlv.tag != 0x02 {
            return Err(OracleError::Auth(
                "malformed PKCS#12 MAC iteration count in Oracle SEPS wallet".to_owned(),
            ));
        }
        let iter_u64 = decode_u64_integer(iter_tlv.value)?;
        u32::try_from(iter_u64).map_err(|_| {
            OracleError::Auth(format!(
                "invalid KDF iteration count {iter_u64} in Oracle SEPS wallet"
            ))
        })?
    } else {
        1
    };
    budget.charge_iterations(iterations)?;

    let bmp_pw = encode_pkcs12_bmp_password(password);
    let key = pkcs12_kdf(hash, 3, &bmp_pw, salt, iterations, hash.digest_len());
    if verify_hmac(hash, &key, auth_safe_payload, expected_mac) {
        return Ok(());
    }
    if password.is_empty() {
        // Some toolkits encode an empty PKCS#12 password as 0 bytes rather than 2 NUL bytes.
        let empty_key = pkcs12_kdf(hash, 3, &[], salt, iterations, hash.digest_len());
        if verify_hmac(hash, &empty_key, auth_safe_payload, expected_mac) {
            return Ok(());
        }
    }
    Err(OracleError::Auth(DECRYPT_FAILURE_MSG.to_owned()))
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
    budget: &mut WorkBudget,
) -> Result<Zeroizing<Vec<u8>>, OracleError> {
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
    let iterations = u32::try_from(iter_u64).map_err(|_| {
        OracleError::Auth(format!(
            "invalid PBKDF2 iteration count {iter_u64} in Oracle SEPS wallet"
        ))
    })?;
    budget.charge_iterations(iterations)?;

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

    let mut derived = Zeroizing::new(vec![0u8; key_len]);
    match prf {
        Pbkdf2Prf::HmacSha1 => pbkdf2_hmac::<Sha1>(password, salt, iterations, &mut derived),
        Pbkdf2Prf::HmacSha256 => pbkdf2_hmac::<Sha256>(password, salt, iterations, &mut derived),
        Pbkdf2Prf::HmacSha384 => pbkdf2_hmac::<Sha384>(password, salt, iterations, &mut derived),
        Pbkdf2Prf::HmacSha512 => pbkdf2_hmac::<Sha512>(password, salt, iterations, &mut derived),
    }

    if ciphertext.is_empty() || !ciphertext.len().is_multiple_of(16) {
        return Err(OracleError::Auth(DECRYPT_FAILURE_MSG.to_owned()));
    }
    let mut buf = Zeroizing::new(ciphertext.to_vec());
    let decrypted_len = match cipher {
        AesCbcCipher::Aes128 => {
            let mut key: [u8; 16] = derived.as_slice().try_into().map_err(|_| {
                OracleError::Auth("AES-128 key derivation length mismatch".to_owned())
            })?;
            let res = cbc::Decryptor::<aes::Aes128>::new(&key.into(), &iv.into())
                .decrypt_padded::<Pkcs7>(&mut buf)
                .map(|plain| plain.len())
                .map_err(|_| OracleError::Auth(DECRYPT_FAILURE_MSG.to_owned()));
            key.zeroize();
            res?
        }
        AesCbcCipher::Aes192 => {
            let mut key: [u8; 24] = derived.as_slice().try_into().map_err(|_| {
                OracleError::Auth("AES-192 key derivation length mismatch".to_owned())
            })?;
            let res = cbc::Decryptor::<aes::Aes192>::new(&key.into(), &iv.into())
                .decrypt_padded::<Pkcs7>(&mut buf)
                .map(|plain| plain.len())
                .map_err(|_| OracleError::Auth(DECRYPT_FAILURE_MSG.to_owned()));
            key.zeroize();
            res?
        }
        AesCbcCipher::Aes256 => {
            let mut key: [u8; 32] = derived.as_slice().try_into().map_err(|_| {
                OracleError::Auth("AES-256 key derivation length mismatch".to_owned())
            })?;
            let res = cbc::Decryptor::<aes::Aes256>::new(&key.into(), &iv.into())
                .decrypt_padded::<Pkcs7>(&mut buf)
                .map(|plain| plain.len())
                .map_err(|_| OracleError::Auth(DECRYPT_FAILURE_MSG.to_owned()));
            key.zeroize();
            res?
        }
    };
    buf.truncate(decrypted_len);
    Ok(buf)
}

#[derive(Clone, Copy)]
enum Pkcs12PbeCipher {
    TripleDes3Key,
    TripleDes2Key,
}

impl Pkcs12PbeCipher {
    const fn key_len(self) -> usize {
        match self {
            Self::TripleDes3Key => 24,
            Self::TripleDes2Key => 16,
        }
    }
}

fn unpad_pkcs7_8byte_ct(buf: &mut Zeroizing<Vec<u8>>) -> Result<(), OracleError> {
    if buf.is_empty() || !buf.len().is_multiple_of(8) {
        return Err(OracleError::Auth(DECRYPT_FAILURE_MSG.to_owned()));
    }
    let len = buf.len();
    let pad = buf[len - 1];
    let mut bad = u8::from(pad == 0) | u8::from(pad > 8);
    let pad_usize = usize::from(pad);
    let last_block_start = len - 8;
    for offset in 0..8 {
        let idx = last_block_start + offset;
        let mask = 0u8.wrapping_sub(u8::from(offset >= 8usize.saturating_sub(pad_usize)));
        bad |= mask & (buf[idx] ^ pad);
    }
    if bad != 0 {
        return Err(OracleError::Auth(DECRYPT_FAILURE_MSG.to_owned()));
    }
    buf[len - pad_usize..].zeroize();
    buf.truncate(len - pad_usize);
    Ok(())
}

fn decrypt_des_cbc<C>(
    cipher: &C,
    iv: [u8; 8],
    ciphertext: &[u8],
) -> Result<Zeroizing<Vec<u8>>, OracleError>
where
    C: BlockCipherDecrypt + BlockSizeUser<BlockSize = U8>,
{
    if ciphertext.is_empty() || !ciphertext.len().is_multiple_of(8) {
        return Err(OracleError::Auth(DECRYPT_FAILURE_MSG.to_owned()));
    }
    let mut buf = Zeroizing::new(ciphertext.to_vec());
    let mut prev = Zeroizing::new(iv);
    for chunk in buf.as_chunks_mut::<8>().0 {
        let next_prev = *chunk;
        cipher.decrypt_block(chunk.into());
        for (b, p) in chunk.iter_mut().zip(prev.iter()) {
            *b ^= *p;
        }
        *prev = next_prev;
    }
    unpad_pkcs7_8byte_ct(&mut buf)?;
    Ok(buf)
}

fn decrypt_pkcs12_pbe(
    alg_params: Asn1Tlv<'_>,
    ciphertext: &[u8],
    password: &str,
    cipher_kind: Pkcs12PbeCipher,
    budget: &mut WorkBudget,
) -> Result<Zeroizing<Vec<u8>>, OracleError> {
    if alg_params.tag != 0x30 {
        return Err(OracleError::Auth(
            "expected pkcs-12PbeParams SEQUENCE in Oracle SEPS wallet".to_owned(),
        ));
    }
    let params = read_all_children(alg_params.value, 0)?;
    if params.len() != 2 || params[0].tag != 0x04 || params[1].tag != 0x02 {
        return Err(OracleError::Auth(
            "malformed pkcs-12PbeParams in Oracle SEPS wallet".to_owned(),
        ));
    }
    let salt = params[0].value;
    let iter_u64 = decode_u64_integer(params[1].value)?;
    let iterations = u32::try_from(iter_u64).map_err(|_| {
        OracleError::Auth(format!(
            "invalid KDF iteration count {iter_u64} in Oracle SEPS wallet"
        ))
    })?;
    budget.charge_iterations(iterations)?;

    if ciphertext.is_empty() || !ciphertext.len().is_multiple_of(8) {
        return Err(OracleError::Auth(DECRYPT_FAILURE_MSG.to_owned()));
    }

    let bmp_pw = encode_pkcs12_bmp_password(password);
    let key_bytes = pkcs12_kdf(
        Pkcs12MacHash::Sha1,
        1,
        &bmp_pw,
        salt,
        iterations,
        cipher_kind.key_len(),
    );
    let iv_bytes = pkcs12_kdf(Pkcs12MacHash::Sha1, 2, &bmp_pw, salt, iterations, 8);
    let mut iv = Zeroizing::new([0u8; 8]);
    iv.copy_from_slice(&iv_bytes);

    match cipher_kind {
        Pkcs12PbeCipher::TripleDes3Key => {
            let mut key = Zeroizing::new([0u8; 24]);
            key.copy_from_slice(&key_bytes);
            let cipher = TdesEde3::new(&(*key).into());
            decrypt_des_cbc(&cipher, *iv, ciphertext)
        }
        Pkcs12PbeCipher::TripleDes2Key => {
            let mut key = Zeroizing::new([0u8; 16]);
            key.copy_from_slice(&key_bytes);
            let cipher = TdesEde2::new(&(*key).into());
            decrypt_des_cbc(&cipher, *iv, ciphertext)
        }
    }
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
                let name = decode_asn1_string(*first, 0)?;
                return Ok(Some(name.as_str().to_owned()));
            }
        }
    }
    Ok(None)
}

fn parse_safe_contents(
    bytes: &[u8],
    secrets: &mut BTreeMap<String, Zeroizing<String>>,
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
    password: &str,
    secrets: &mut BTreeMap<String, Zeroizing<String>>,
    budget: &mut WorkBudget,
) -> Result<(), OracleError> {
    budget.charge_encrypted_blob()?;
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
    let plaintext = match alg_oid.as_str() {
        OID_PBES2 => {
            let ciphertext = extract_octet_bytes(eci_fields[2], 0)?;
            decrypt_pbes2(alg_fields[1], &ciphertext, password.as_bytes(), budget)?
        }
        OID_PBE_SHA1_3DES_CBC => {
            let ciphertext = extract_octet_bytes(eci_fields[2], 0)?;
            decrypt_pkcs12_pbe(
                alg_fields[1],
                &ciphertext,
                password,
                Pkcs12PbeCipher::TripleDes3Key,
                budget,
            )?
        }
        OID_PBE_SHA1_2DES_CBC => {
            let ciphertext = extract_octet_bytes(eci_fields[2], 0)?;
            decrypt_pkcs12_pbe(
                alg_fields[1],
                &ciphertext,
                password,
                Pkcs12PbeCipher::TripleDes2Key,
                budget,
            )?
        }
        other => {
            return Err(OracleError::Auth(format!(
                "unsupported PKCS#12 encryption algorithm OID `{other}` in Oracle SEPS wallet"
            )));
        }
    };
    parse_safe_contents(&plaintext, secrets, 0)
        .map_err(|_| OracleError::Auth(DECRYPT_FAILURE_MSG.to_owned()))
}

fn strip_optional_sso_header(raw: &[u8]) -> Result<&[u8], OracleError> {
    if raw.is_empty() {
        return Err(OracleError::Auth(
            "Oracle SEPS wallet payload is empty".to_owned(),
        ));
    }
    if raw.len() > MAX_WALLET_FILE_BYTES {
        return Err(OracleError::Auth(format!(
            "Oracle SEPS wallet exceeds maximum size of {MAX_WALLET_FILE_BYTES} bytes"
        )));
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
    /// Parse an Oracle `ewallet.p12` or SSO-prefixed PKCS#12 credential store in memory.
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

        let mut budget = WorkBudget::new();
        let password_str = wallet_password.unwrap_or("");
        if let Some(&mac_data_tlv) = pfx_fields.get(2) {
            verify_pfx_mac(mac_data_tlv, &auth_safe_payload, password_str, &mut budget)?;
        }

        let (safe_list_seq, _) = read_tlv(&auth_safe_payload, 0)?;
        if safe_list_seq.tag != 0x30 {
            return Err(OracleError::Auth(
                "expected AuthenticatedSafe SEQUENCE in Oracle SEPS wallet".to_owned(),
            ));
        }

        let mut plaintext_secrets: BTreeMap<String, Zeroizing<String>> = BTreeMap::new();
        let mut encrypted_secrets: BTreeMap<String, Zeroizing<String>> = BTreeMap::new();
        let mut has_encrypted_parts = false;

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
                    let data = Zeroizing::new(extract_octet_bytes(octets_tlv, 0)?);
                    parse_safe_contents(&data, &mut plaintext_secrets, 0)?;
                }
                OID_PKCS7_ENCRYPTED_DATA => {
                    has_encrypted_parts = true;
                    parse_encrypted_data_content(
                        ci_fields[1].value,
                        password_str,
                        &mut encrypted_secrets,
                        &mut budget,
                    )?;
                }
                _ => {}
            }
        }

        if !plaintext_secrets.is_empty() && (wallet_password.is_some() || has_encrypted_parts) {
            return Err(OracleError::Auth(
                "Oracle SEPS wallet contains unencrypted SecretBag entries alongside encrypted content or wallet_password".to_owned(),
            ));
        }

        let secrets = if has_encrypted_parts {
            encrypted_secrets
        } else {
            plaintext_secrets
        };
        Self::from_secret_map(&secrets)
    }

    fn from_secret_map(secrets: &BTreeMap<String, Zeroizing<String>>) -> Result<Self, OracleError> {
        let mut connect_strings: BTreeMap<String, String> = BTreeMap::new();
        let mut usernames: BTreeMap<String, String> = BTreeMap::new();
        let mut passwords: BTreeMap<String, Zeroizing<String>> = BTreeMap::new();

        for (key, value) in secrets {
            if !key.starts_with(SEPS_PREFIX) {
                continue;
            }
            if let Some(idx) = key.strip_prefix(SEPS_CONNECT_STRING_PREFIX)
                && !idx.is_empty()
                && idx.bytes().all(|b| b.is_ascii_digit())
            {
                connect_strings.insert(idx.to_owned(), value.as_str().to_owned());
            } else if let Some(idx) = key.strip_prefix(SEPS_USERNAME_PREFIX)
                && !idx.is_empty()
                && idx.bytes().all(|b| b.is_ascii_digit())
            {
                usernames.insert(idx.to_owned(), value.as_str().to_owned());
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
                let Some(password) = passwords.get(&idx) else {
                    return Err(OracleError::Auth(format!(
                        "Oracle SEPS wallet entry `{connect_string}` has a username without a password"
                    )));
                };
                entries.push(SepsIndexedEntry {
                    connect_string,
                    user: user.clone(),
                    password: password.clone(),
                });
            }
        }

        let default_credential = if let Some(user) = secrets.get(SEPS_DEFAULT_USERNAME) {
            let Some(password) = secrets.get(SEPS_DEFAULT_PASSWORD) else {
                return Err(OracleError::Auth(
                    "Oracle SEPS wallet default_username entry has no matching default_password"
                        .to_owned(),
                ));
            };
            Some(SepsCredential {
                user: user.as_str().to_owned(),
                password: password.as_str().to_owned(),
            })
        } else {
            None
        };

        Ok(Self {
            entries,
            default_credential,
        })
    }

    /// Resolve a credential matching any candidate target (case-insensitive).
    ///
    /// Does not silently fall back to the wallet default credential; use
    /// [`Self::resolve_with_default`] when opt-in default fallback is requested.
    #[must_use]
    pub fn resolve(&self, candidates: &[&str]) -> Option<SepsCredential> {
        self.resolve_with_default(candidates, false)
    }

    /// Resolve a credential matching any candidate target, optionally falling back to the wallet default.
    #[must_use]
    pub fn resolve_with_default(
        &self,
        candidates: &[&str],
        allow_default: bool,
    ) -> Option<SepsCredential> {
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
                    password: entry.password.as_str().to_owned(),
                });
            }
        }
        if allow_default {
            self.default_credential.clone()
        } else {
            None
        }
    }
}

fn read_bounded_reader<R: Read>(reader: R, label: &str) -> Result<Vec<u8>, OracleError> {
    let mut limited = reader.take((MAX_WALLET_FILE_BYTES as u64) + 1);
    let mut buf = Vec::new();
    limited.read_to_end(&mut buf).map_err(|e| {
        OracleError::Auth(format!("failed reading Oracle SEPS wallet {label}: {e}"))
    })?;
    if buf.len() > MAX_WALLET_FILE_BYTES {
        return Err(OracleError::Auth(format!(
            "Oracle SEPS wallet {label} exceeds maximum size of {MAX_WALLET_FILE_BYTES} bytes"
        )));
    }
    Ok(buf)
}

fn read_bounded_file(path: &Path) -> Result<(Vec<u8>, SepsWalletCacheSource), OracleError> {
    let file = std::fs::File::open(path).map_err(|e| {
        OracleError::Auth(format!(
            "failed to read Oracle SEPS wallet file {}: {e}",
            path.display()
        ))
    })?;
    let meta = file.metadata().map_err(|e| {
        OracleError::Auth(format!(
            "failed to stat Oracle SEPS wallet file {}: {e}",
            path.display()
        ))
    })?;
    let len = meta.len();
    if len > MAX_WALLET_FILE_BYTES as u64 {
        return Err(OracleError::Auth(format!(
            "Oracle SEPS wallet file {} exceeds maximum size of {MAX_WALLET_FILE_BYTES} bytes",
            path.display()
        )));
    }
    let mtime_ns = meta
        .modified()
        .ok()
        .and_then(|t| t.duration_since(UNIX_EPOCH).ok())
        .map_or(0, |d| d.as_nanos());
    #[cfg(unix)]
    let (dev, ino) = {
        use std::os::unix::fs::MetadataExt;
        (meta.dev(), meta.ino())
    };
    let bytes = read_bounded_reader(file, &path.display().to_string())?;
    let source = SepsWalletCacheSource::File {
        path: path.to_path_buf(),
        len,
        mtime_ns,
        #[cfg(unix)]
        dev,
        #[cfg(unix)]
        ino,
    };
    Ok((bytes, source))
}

fn read_seps_bytes_from_zip(zip_bytes: &[u8]) -> Result<Option<Vec<u8>>, OracleError> {
    let cursor = Cursor::new(zip_bytes);
    let mut archive = zip::ZipArchive::new(cursor)
        .map_err(|e| OracleError::Auth(format!("invalid Oracle SEPS wallet .zip archive: {e}")))?;
    if archive.len() > MAX_WALLET_ZIP_ENTRIES {
        return Err(OracleError::Auth(format!(
            "Oracle SEPS wallet zip archive exceeds maximum entry count ({} > {MAX_WALLET_ZIP_ENTRIES})",
            archive.len()
        )));
    }
    let mut sso_bytes: Option<Vec<u8>> = None;
    let mut p12_bytes: Option<Vec<u8>> = None;
    let mut total_bytes: usize = 0;

    for idx in 0..archive.len() {
        let file = archive.by_index(idx).map_err(|e| {
            OracleError::Auth(format!("failed reading Oracle SEPS wallet zip entry: {e}"))
        })?;
        let name = {
            let raw_name = file.name().map_err(|e| {
                OracleError::Auth(format!("invalid Oracle SEPS wallet zip entry name: {e}"))
            })?;
            let raw_str = raw_name.as_ref();
            if raw_str.contains("..")
                || raw_str.contains('\\')
                || raw_str.contains('\0')
                || file.enclosed_name().is_none()
            {
                return Err(OracleError::Auth(format!(
                    "unsafe Oracle SEPS wallet zip entry path: {raw_str:?}"
                )));
            }
            Path::new(raw_str)
                .file_name()
                .and_then(|s| s.to_str())
                .unwrap_or("")
                .to_ascii_lowercase()
        };
        if file.is_dir() {
            continue;
        }
        let remaining = MAX_WALLET_FILE_BYTES.saturating_sub(total_bytes);
        if name == "cwallet.sso" {
            if sso_bytes.is_some() {
                return Err(OracleError::Auth(
                    "duplicate Oracle SEPS wallet zip entry: cwallet.sso".to_owned(),
                ));
            }
            if file.size() > remaining as u64 {
                return Err(OracleError::Auth(format!(
                    "Oracle SEPS wallet zip entry cwallet.sso exceeds maximum size of {MAX_WALLET_FILE_BYTES} bytes"
                )));
            }
            let mut buf = Vec::new();
            file.take((remaining + 1) as u64)
                .read_to_end(&mut buf)
                .map_err(|e| {
                    OracleError::Auth(format!(
                        "failed reading Oracle SEPS wallet zip entry cwallet.sso: {e}"
                    ))
                })?;
            let next_total = total_bytes.saturating_add(buf.len());
            if next_total > MAX_WALLET_FILE_BYTES {
                return Err(OracleError::Auth(format!(
                    "Oracle SEPS wallet zip archive exceeds maximum total uncompressed size of {MAX_WALLET_FILE_BYTES} bytes"
                )));
            }
            total_bytes = next_total;
            sso_bytes = Some(buf);
        } else if name == "ewallet.p12" {
            if p12_bytes.is_some() {
                return Err(OracleError::Auth(
                    "duplicate Oracle SEPS wallet zip entry: ewallet.p12".to_owned(),
                ));
            }
            if file.size() > remaining as u64 {
                return Err(OracleError::Auth(format!(
                    "Oracle SEPS wallet zip entry ewallet.p12 exceeds maximum size of {MAX_WALLET_FILE_BYTES} bytes"
                )));
            }
            let mut buf = Vec::new();
            file.take((remaining + 1) as u64)
                .read_to_end(&mut buf)
                .map_err(|e| {
                    OracleError::Auth(format!(
                        "failed reading Oracle SEPS wallet zip entry ewallet.p12: {e}"
                    ))
                })?;
            let next_total = total_bytes.saturating_add(buf.len());
            if next_total > MAX_WALLET_FILE_BYTES {
                return Err(OracleError::Auth(format!(
                    "Oracle SEPS wallet zip archive exceeds maximum total uncompressed size of {MAX_WALLET_FILE_BYTES} bytes"
                )));
            }
            total_bytes = next_total;
            p12_bytes = Some(buf);
        } else {
            let copied =
                std::io::copy(&mut file.take((remaining + 1) as u64), &mut std::io::sink())
                    .map_err(|e| {
                        OracleError::Auth(format!(
                            "failed reading Oracle SEPS wallet zip entry: {e}"
                        ))
                    })?;
            let next_total = total_bytes.saturating_add(copied as usize);
            if next_total > MAX_WALLET_FILE_BYTES {
                return Err(OracleError::Auth(format!(
                    "Oracle SEPS wallet zip archive exceeds maximum total uncompressed size of {MAX_WALLET_FILE_BYTES} bytes"
                )));
            }
            total_bytes = next_total;
        }
    }
    if let Some(bytes) = sso_bytes.filter(|b| !b.is_empty()) {
        Ok(Some(bytes))
    } else if let Some(bytes) = p12_bytes.filter(|b| !b.is_empty()) {
        Ok(Some(bytes))
    } else {
        Ok(None)
    }
}

fn read_seps_from_dir(dir: &Path) -> Result<Option<(Vec<u8>, SepsWalletCacheSource)>, OracleError> {
    for filename in ["cwallet.sso", "ewallet.p12"] {
        let candidate = dir.join(filename);
        if candidate.is_file() {
            let (bytes, source) = read_bounded_file(&candidate)?;
            return Ok(Some((bytes, source)));
        }
    }
    Ok(None)
}

fn discover_seps_wallet(
    cfg: &OracleClientConfig,
) -> Result<(Vec<u8>, SepsWalletCacheSource), OracleError> {
    if let Some(ref raw) = cfg.cwallet_sso_data
        && !raw.is_empty()
    {
        if raw.len() > MAX_WALLET_FILE_BYTES {
            return Err(OracleError::Auth(format!(
                "Oracle SEPS wallet exceeds maximum size of {MAX_WALLET_FILE_BYTES} bytes"
            )));
        }
        let digest: [u8; 32] = Sha256::digest(raw).into();
        if raw.starts_with(b"PK") {
            if let Some(extracted) = read_seps_bytes_from_zip(raw)? {
                return Ok((extracted, SepsWalletCacheSource::Inline { digest }));
            }
            return Err(OracleError::Auth(
                "Oracle in-memory wallet zip does not contain cwallet.sso or ewallet.p12"
                    .to_owned(),
            ));
        }
        return Ok((raw.clone(), SepsWalletCacheSource::Inline { digest }));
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
            let (bytes, source) = read_bounded_file(path)?;
            if bytes.starts_with(b"PK") {
                if let Some(extracted) = read_seps_bytes_from_zip(&bytes)? {
                    return Ok((extracted, source));
                }
                return Err(OracleError::Auth(format!(
                    "Oracle wallet zip {} does not contain cwallet.sso or ewallet.p12",
                    path.display()
                )));
            }
            return Ok((bytes, source));
        }
        if let Some(found) = read_seps_from_dir(path)? {
            return Ok(found);
        }
    }

    if let Some(ref tns_admin) = cfg.tns_admin
        && let Some(found) = read_seps_from_dir(Path::new(tns_admin))?
    {
        return Ok(found);
    }

    if let Ok(env_tns_admin) = std::env::var("TNS_ADMIN")
        && !env_tns_admin.trim().is_empty()
        && let Some(found) = read_seps_from_dir(Path::new(env_tns_admin.trim()))?
    {
        return Ok(found);
    }

    Err(OracleError::Auth(
        "Oracle externalauth requires a SEPS wallet (cwallet.sso or ewallet.p12) in wallet_location, tns_admin, or TNS_ADMIN".to_owned(),
    ))
}

fn load_cached_seps_store(cfg: &OracleClientConfig) -> Result<SepsCredentialStore, OracleError> {
    let (wallet_bytes, source) = discover_seps_wallet(cfg)?;
    let password = cfg.wallet_password.as_deref();
    let password_digest: [u8; 32] = Sha256::digest(password.unwrap_or("").as_bytes()).into();
    let cache_key = SepsWalletCacheKey {
        source,
        password_present: password.is_some(),
        password_digest,
    };
    if let Ok(guard) = SEPS_WALLET_CACHE.lock()
        && let Some(cached) = guard.get(&cache_key)
    {
        return Ok(cached.clone());
    }
    let parsed = SepsCredentialStore::parse(&wallet_bytes, password)?;
    if let Ok(mut guard) = SEPS_WALLET_CACHE.lock() {
        if guard.len() >= MAX_CACHED_WALLETS {
            guard.clear();
        }
        guard.insert(cache_key, parsed.clone());
    }
    Ok(parsed)
}

/// Resolve Oracle SEPS `(user, password)` credentials for `cfg` and `resolved_connect_string`.
pub fn resolve_seps_credentials(
    cfg: &OracleClientConfig,
    resolved_connect_string: &str,
) -> Result<SepsCredential, OracleError> {
    let store = load_cached_seps_store(cfg)?;
    let host_port_service = format!("{}:{}/{}", cfg.host, cfg.port, cfg.service_name);
    let mut candidates: Vec<&str> = Vec::with_capacity(5);
    if let Some(ref dsn) = cfg.dsn {
        candidates.push(dsn.as_str());
    }
    if let Some(ref desc) = cfg.connect_descriptor {
        candidates.push(desc.as_str());
    }
    candidates.push(resolved_connect_string);
    candidates.push(&host_port_service);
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
            "Oracle SEPS wallet does not contain credentials matching `{target}`"
        ))
    })
}

#[cfg(test)]
mod tests {
    use cbc::cipher::block_padding::Pkcs7;
    use cbc::cipher::{BlockModeEncrypt, KeyIvInit};
    use des::cipher::consts::U8;
    use des::cipher::{BlockCipherEncrypt, BlockSizeUser};
    use des::{TdesEde2, TdesEde3};
    use hmac::{Hmac, KeyInit, Mac};
    use pbkdf2::pbkdf2_hmac;
    use sha1::Sha1;
    use sha2::Sha256;

    use crate::config::{OracleClientConfig, RawOracleOptions};
    use crate::errors::OracleError;

    use super::{
        DECRYPT_FAILURE_MSG, MAX_PBKDF2_ITERATIONS, MAX_WALLET_FILE_BYTES, OID_PBE_SHA1_2DES_CBC,
        OID_PBE_SHA1_3DES_CBC, ORACLE_SSO_MAGIC_BE, Pkcs12MacHash, Pkcs12PbeCipher, SepsCredential,
        SepsCredentialStore, decode_oid, encode_pkcs12_bmp_password, pkcs12_kdf,
        resolve_seps_credentials, unpad_pkcs7_8byte_ct,
    };

    fn der_tlv(tag: u8, value: &[u8]) -> Vec<u8> {
        let mut out = vec![tag];
        let len = value.len();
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
        out.extend_from_slice(value);
        out
    }

    fn der_indefinite(tag: u8, value: &[u8]) -> Vec<u8> {
        let mut out = vec![tag, 0x80];
        out.extend_from_slice(value);
        out.extend_from_slice(&[0x00, 0x00]);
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
        let bytes = val.to_be_bytes();
        let first_nz = bytes.iter().position(|&b| b != 0).unwrap_or(7);
        let mut slice = bytes[first_nz..].to_vec();
        if (slice[0] & 0x80) != 0 {
            slice.insert(0, 0x00);
        }
        der_tlv(0x02, &slice)
    }

    fn der_oid(oid: &str) -> Vec<u8> {
        let arcs: Vec<u64> = oid
            .split('.')
            .map(|p| p.parse::<u64>().expect("valid arc"))
            .collect();
        let mut body = vec![(arcs[0] * 40 + arcs[1]) as u8];
        for &arc in &arcs[2..] {
            let mut tmp = Vec::new();
            let mut n = arc;
            tmp.push((n & 0x7F) as u8);
            n >>= 7;
            while n > 0 {
                tmp.push(((n & 0x7F) as u8) | 0x80);
                n >>= 7;
            }
            tmp.reverse();
            body.extend_from_slice(&tmp);
        }
        der_tlv(0x06, &body)
    }

    fn der_bmp_string(s: &str) -> Vec<u8> {
        let mut bytes = Vec::with_capacity(s.len() * 2);
        for unit in s.encode_utf16() {
            bytes.extend_from_slice(&unit.to_be_bytes());
        }
        der_tlv(0x1E, &bytes)
    }

    fn build_secret_bag(name: &str, value: &str) -> Vec<u8> {
        let secret_bag = der_seq(&[
            der_oid("2.16.840.1.113894.1.2.1"),
            der_tlv(0xA0, &der_tlv(0x04, value.as_bytes())),
        ]);
        let friendly_attr = der_seq(&[
            der_oid("1.2.840.113549.1.9.20"),
            der_set(&[der_bmp_string(name)]),
        ]);
        der_seq(&[
            der_oid("1.2.840.113549.1.12.10.1.5"),
            der_tlv(0xA0, &secret_bag),
            der_set(&[friendly_attr]),
        ])
    }

    fn build_mac_data(
        auth_safe_payload: &[u8],
        password: &str,
        hash: Pkcs12MacHash,
        iterations: u32,
    ) -> Vec<u8> {
        let salt = b"0123456789abcdef";
        let bmp_pw = encode_pkcs12_bmp_password(password);
        let key = pkcs12_kdf(hash, 3, &bmp_pw, salt, iterations, hash.digest_len());
        let (alg_oid, digest) = match hash {
            Pkcs12MacHash::Sha1 => {
                let mut m = Hmac::<Sha1>::new_from_slice(&key).expect("hmac sha1");
                m.update(auth_safe_payload);
                ("1.3.14.3.2.26", m.finalize().into_bytes().to_vec())
            }
            Pkcs12MacHash::Sha256 => {
                let mut m = Hmac::<Sha256>::new_from_slice(&key).expect("hmac sha256");
                m.update(auth_safe_payload);
                ("2.16.840.1.101.3.4.2.1", m.finalize().into_bytes().to_vec())
            }
            _ => unreachable!(),
        };
        let digest_info = der_seq(&[der_seq(&[der_oid(alg_oid)]), der_tlv(0x04, &digest)]);
        der_seq(&[
            digest_info,
            der_tlv(0x04, salt),
            der_int(u64::from(iterations)),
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

    fn build_encrypted_content_info(
        plaintext: &[u8],
        password: &str,
        use_aes256: bool,
        iterations: u32,
    ) -> Vec<u8> {
        let salt = b"0123456789abcdef";
        let iv = [0x11u8; 16];

        let mut buf = vec![0u8; plaintext.len() + 16];
        buf[..plaintext.len()].copy_from_slice(plaintext);
        let (ciphertext, prf_oid, enc_oid) = if use_aes256 {
            let mut key = [0u8; 32];
            pbkdf2_hmac::<Sha256>(password.as_bytes(), salt, iterations, &mut key);
            let ct = cbc::Encryptor::<aes::Aes256>::new(&key.into(), &iv.into())
                .encrypt_padded::<Pkcs7>(&mut buf, plaintext.len())
                .expect("encrypt aes256")
                .to_vec();
            (ct, "1.2.840.113549.2.9", "2.16.840.1.101.3.4.1.42")
        } else {
            let mut key = [0u8; 16];
            pbkdf2_hmac::<Sha1>(password.as_bytes(), salt, iterations, &mut key);
            let ct = cbc::Encryptor::<aes::Aes128>::new(&key.into(), &iv.into())
                .encrypt_padded::<Pkcs7>(&mut buf, plaintext.len())
                .expect("encrypt aes128")
                .to_vec();
            (ct, "1.2.840.113549.2.7", "2.16.840.1.101.3.4.1.2")
        };

        let pbkdf2_params = der_seq(&[
            der_tlv(0x04, salt),
            der_int(u64::from(iterations)),
            der_seq(&[der_oid(prf_oid)]),
        ]);
        let kdf_alg = der_seq(&[der_oid("1.2.840.113549.1.5.12"), pbkdf2_params]);
        let enc_alg = der_seq(&[der_oid(enc_oid), der_tlv(0x04, &iv)]);
        let pbes2_params = der_seq(&[kdf_alg, enc_alg]);
        let content_enc_alg = der_seq(&[der_oid("1.2.840.113549.1.5.13"), pbes2_params]);
        let enc_content_info = der_seq(&[
            der_oid("1.2.840.113549.1.7.1"),
            content_enc_alg,
            der_tlv(0x80, &ciphertext),
        ]);
        let encrypted_data = der_seq(&[der_int(0), enc_content_info]);
        der_seq(&[
            der_oid("1.2.840.113549.1.7.6"),
            der_tlv(0xA0, &encrypted_data),
        ])
    }

    fn build_pbes2_encrypted_pfx(
        entries: &[(&str, &str)],
        password: &str,
        use_aes256: bool,
        mac_hash: Option<Pkcs12MacHash>,
    ) -> Vec<u8> {
        let bags: Vec<Vec<u8>> = entries
            .iter()
            .map(|(k, v)| build_secret_bag(k, v))
            .collect();
        let safe_contents = der_seq(&bags);
        let content_info = build_encrypted_content_info(&safe_contents, password, use_aes256, 2048);
        let auth_safe_list = der_seq(&[content_info]);
        let auth_safe = der_seq(&[
            der_oid("1.2.840.113549.1.7.1"),
            der_tlv(0xA0, &der_tlv(0x04, &auth_safe_list)),
        ]);
        if let Some(hash) = mac_hash {
            let mac_data = build_mac_data(&auth_safe_list, password, hash, 1024);
            der_seq(&[der_int(3), auth_safe, mac_data])
        } else {
            der_seq(&[der_int(3), auth_safe])
        }
    }

    #[test]
    fn parses_plain_and_sso_prefixed_cwallet_and_requires_opt_in_for_default() {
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

            assert!(store.resolve(&["other_alias"]).is_none());
            let fallback = store
                .resolve_with_default(&["other_alias"], true)
                .expect("explicit default fallback");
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
    fn parses_pbes2_aes128_sha1_and_aes256_sha256_with_mac_verification() {
        let entries = [
            ("oracle.security.client.connect_string1", "prod_db"),
            ("oracle.security.client.username1", "prod_svc"),
            ("oracle.security.client.password1", "prod-pw-999"),
        ];

        for (use_aes256, mac_hash) in [(false, Pkcs12MacHash::Sha1), (true, Pkcs12MacHash::Sha256)]
        {
            let pfx =
                build_pbes2_encrypted_pfx(&entries, "wallet-pass-123", use_aes256, Some(mac_hash));
            let store = SepsCredentialStore::parse(&pfx, Some("wallet-pass-123"))
                .expect("decrypt PBES2 wallet with valid MAC");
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
            assert!(bad_pw_err.to_string().contains(DECRYPT_FAILURE_MSG));
            assert!(!bad_pw_err.to_string().contains("wrong-password"));
            assert!(!bad_pw_err.to_string().contains("prod-pw-999"));

            let mut tampered = pfx;
            let last = tampered.len() - 1;
            tampered[last] ^= 0xFF;
            let mac_err = SepsCredentialStore::parse(&tampered, Some("wallet-pass-123"))
                .expect_err("tampered MAC must fail");
            assert!(matches!(mac_err, OracleError::Auth(_)));
        }
    }

    #[test]
    fn rejects_plaintext_secret_bags_when_password_or_encrypted_parts_exist() {
        let plain_pfx = build_plain_pfx(&[
            ("oracle.security.client.connect_string1", "mydb"),
            ("oracle.security.client.username1", "u"),
            ("oracle.security.client.password1", "p"),
        ]);
        let err = SepsCredentialStore::parse(&plain_pfx, Some("pw"))
            .expect_err("plaintext SecretBags must be rejected when password is supplied");
        assert!(matches!(err, OracleError::Auth(_)));

        let enc_bags = der_seq(&[
            build_secret_bag("oracle.security.client.connect_string1", "mydb"),
            build_secret_bag("oracle.security.client.username1", "real_user"),
            build_secret_bag("oracle.security.client.password1", "real_pw"),
        ]);
        let enc_ci = build_encrypted_content_info(&enc_bags, "pw", true, 1024);
        let plain_bags = der_seq(&[
            build_secret_bag("oracle.security.client.connect_string1", "mydb"),
            build_secret_bag("oracle.security.client.username1", "override_user"),
            build_secret_bag("oracle.security.client.password1", "override_pw"),
        ]);
        let plain_ci = der_seq(&[
            der_oid("1.2.840.113549.1.7.1"),
            der_tlv(0xA0, &der_tlv(0x04, &plain_bags)),
        ]);
        let auth_safe_list = der_seq(&[enc_ci, plain_ci]);
        let auth_safe = der_seq(&[
            der_oid("1.2.840.113549.1.7.1"),
            der_tlv(0xA0, &der_tlv(0x04, &auth_safe_list)),
        ]);
        let mixed_pfx = der_seq(&[der_int(3), auth_safe]);
        let mixed_err = SepsCredentialStore::parse(&mixed_pfx, Some("pw"))
            .expect_err("plaintext SecretBag alongside encrypted part must be rejected");
        assert!(matches!(mixed_err, OracleError::Auth(_)));
    }

    #[test]
    fn uniform_error_for_bad_padding_and_invalid_decrypted_asn1() {
        let valid_garbage_plaintext = b"not valid asn1 payload at all!!!";
        let ci_bad_asn1 = build_encrypted_content_info(valid_garbage_plaintext, "pw", true, 1024);
        let auth_safe_list = der_seq(&[ci_bad_asn1]);
        let auth_safe = der_seq(&[
            der_oid("1.2.840.113549.1.7.1"),
            der_tlv(0xA0, &der_tlv(0x04, &auth_safe_list)),
        ]);
        let pfx_bad_asn1 = der_seq(&[der_int(3), auth_safe]);

        let err_bad_asn1 =
            SepsCredentialStore::parse(&pfx_bad_asn1, Some("pw")).expect_err("invalid inner ASN.1");
        let err_bad_pad =
            SepsCredentialStore::parse(&pfx_bad_asn1, Some("wrong")).expect_err("wrong password");
        assert_eq!(err_bad_asn1.to_string(), err_bad_pad.to_string());
    }

    #[test]
    fn enforces_iteration_budget_file_size_oid_overflow_and_password_presence() {
        let bags = der_seq(&[build_secret_bag(
            "oracle.security.client.connect_string1",
            "db",
        )]);
        let over_iter_ci =
            build_encrypted_content_info(&bags, "pw", true, MAX_PBKDF2_ITERATIONS + 1);
        let auth_safe_list = der_seq(&[over_iter_ci]);
        let auth_safe = der_seq(&[
            der_oid("1.2.840.113549.1.7.1"),
            der_tlv(0xA0, &der_tlv(0x04, &auth_safe_list)),
        ]);
        let over_iter_pfx = der_seq(&[der_int(3), auth_safe]);
        assert!(SepsCredentialStore::parse(&over_iter_pfx, Some("pw")).is_err());

        let oversized = vec![0x30u8; MAX_WALLET_FILE_BYTES + 1];
        assert!(SepsCredentialStore::parse(&oversized, None).is_err());

        let overflow_oid = [
            0x2Au8, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0xFF, 0x01,
        ];
        assert!(decode_oid(&overflow_oid).is_err());

        let missing_pw_pfx = build_plain_pfx(&[
            ("oracle.security.client.connect_string1", "db1"),
            ("oracle.security.client.username1", "svc_user"),
        ]);
        let missing_pw_err = SepsCredentialStore::parse(&missing_pw_pfx, None)
            .expect_err("username without password must fail");
        assert!(missing_pw_err.to_string().contains("without a password"));
    }

    #[test]
    fn parses_indefinite_length_der_and_does_not_match_default_service_name_or_default_cred() {
        let bags = der_indefinite(
            0x30,
            &[
                build_secret_bag("oracle.security.client.connect_string1", "freepdb1"),
                build_secret_bag("oracle.security.client.username1", "wrong_db_user"),
                build_secret_bag("oracle.security.client.password1", "wrong_db_pw"),
                build_secret_bag("oracle.security.client.default_username", "def_user"),
                build_secret_bag("oracle.security.client.default_password", "def_pw"),
            ]
            .concat(),
        );
        let content_info = der_indefinite(
            0x30,
            &[
                der_oid("1.2.840.113549.1.7.1"),
                der_indefinite(0xA0, &der_tlv(0x04, &bags)),
            ]
            .concat(),
        );
        let auth_safe_list = der_indefinite(0x30, &content_info);
        let auth_safe = der_indefinite(
            0x30,
            &[
                der_oid("1.2.840.113549.1.7.1"),
                der_indefinite(0xA0, &der_tlv(0x04, &auth_safe_list)),
            ]
            .concat(),
        );
        let pfx = der_indefinite(0x30, &[der_int(3), auth_safe].concat());

        let cfg = OracleClientConfig::validate(RawOracleOptions {
            dsn: Some("unknown_alias".to_owned()),
            cwallet_sso_data: Some(pfx),
            externalauth: true,
            ..Default::default()
        })
        .expect("valid cfg");

        let err = resolve_seps_credentials(&cfg, "unknown_alias")
            .expect_err("must not match default FREEPDB1 or wallet default credential");
        let msg = err.to_string();
        assert!(msg.contains("unknown_alias"));
        assert!(!msg.contains("wrong_db_pw"));
        assert!(!msg.contains("def_pw"));
    }

    #[test]
    fn missing_wallet_returns_auth_error_never_system_fallback() {
        let cfg = OracleClientConfig::validate(RawOracleOptions {
            dsn: Some("mydb".to_owned()),
            wallet_location: Some("/nonexistent/vtb-seps-wallet-dir".to_owned()),
            externalauth: true,
            ..Default::default()
        })
        .expect("valid cfg");
        let err = resolve_seps_credentials(&cfg, "mydb").expect_err("missing wallet must fail");
        assert!(matches!(err, OracleError::Auth(_)));
    }

    fn encrypt_des_cbc<C>(cipher: &C, iv: [u8; 8], plaintext: &[u8]) -> Vec<u8>
    where
        C: BlockCipherEncrypt + BlockSizeUser<BlockSize = U8>,
    {
        let pad_len = 8 - (plaintext.len() % 8);
        let mut out = Vec::with_capacity(plaintext.len() + pad_len);
        out.extend_from_slice(plaintext);
        out.resize(plaintext.len() + pad_len, pad_len as u8);
        let mut prev = iv;
        for chunk in out.as_chunks_mut::<8>().0 {
            for (b, p) in chunk.iter_mut().zip(prev.iter()) {
                *b ^= *p;
            }
            cipher.encrypt_block(chunk.into());
            prev = *chunk;
        }
        out
    }

    fn build_pkcs12_pbe_encrypted_content_info_raw(
        ciphertext: &[u8],
        salt: &[u8],
        cipher_kind: Pkcs12PbeCipher,
        iterations: u32,
    ) -> Vec<u8> {
        let pbe_oid = match cipher_kind {
            Pkcs12PbeCipher::TripleDes3Key => OID_PBE_SHA1_3DES_CBC,
            Pkcs12PbeCipher::TripleDes2Key => OID_PBE_SHA1_2DES_CBC,
        };
        let pbe_params = der_seq(&[der_tlv(0x04, salt), der_int(u64::from(iterations))]);
        let content_enc_alg = der_seq(&[der_oid(pbe_oid), pbe_params]);
        let enc_content_info = der_seq(&[
            der_oid("1.2.840.113549.1.7.1"),
            content_enc_alg,
            der_tlv(0x80, ciphertext),
        ]);
        let encrypted_data = der_seq(&[der_int(0), enc_content_info]);
        der_seq(&[
            der_oid("1.2.840.113549.1.7.6"),
            der_tlv(0xA0, &encrypted_data),
        ])
    }

    fn encrypt_pkcs12_pbe_payload(
        plaintext: &[u8],
        password: &str,
        salt: &[u8],
        cipher_kind: Pkcs12PbeCipher,
        iterations: u32,
    ) -> Vec<u8> {
        let bmp_pw = encode_pkcs12_bmp_password(password);
        let key_bytes = pkcs12_kdf(
            Pkcs12MacHash::Sha1,
            1,
            &bmp_pw,
            salt,
            iterations,
            cipher_kind.key_len(),
        );
        let iv_bytes = pkcs12_kdf(Pkcs12MacHash::Sha1, 2, &bmp_pw, salt, iterations, 8);
        let iv: [u8; 8] = iv_bytes.as_slice().try_into().expect("8-byte IV");
        match cipher_kind {
            Pkcs12PbeCipher::TripleDes3Key => {
                let key: [u8; 24] = key_bytes.as_slice().try_into().expect("24-byte key");
                let cipher = TdesEde3::new(&key.into());
                encrypt_des_cbc(&cipher, iv, plaintext)
            }
            Pkcs12PbeCipher::TripleDes2Key => {
                let key: [u8; 16] = key_bytes.as_slice().try_into().expect("16-byte key");
                let cipher = TdesEde2::new(&key.into());
                encrypt_des_cbc(&cipher, iv, plaintext)
            }
        }
    }

    fn build_pkcs12_pbe_encrypted_pfx(
        entries: &[(&str, &str)],
        password: &str,
        cipher_kind: Pkcs12PbeCipher,
        iterations: u32,
        mac_hash: Option<Pkcs12MacHash>,
    ) -> Vec<u8> {
        let bags: Vec<Vec<u8>> = entries
            .iter()
            .map(|(k, v)| build_secret_bag(k, v))
            .collect();
        let safe_contents = der_seq(&bags);
        let salt = b"3desSalt";
        let ciphertext =
            encrypt_pkcs12_pbe_payload(&safe_contents, password, salt, cipher_kind, iterations);
        let content_info =
            build_pkcs12_pbe_encrypted_content_info_raw(&ciphertext, salt, cipher_kind, iterations);
        let auth_safe_list = der_seq(&[content_info]);
        let auth_safe = der_seq(&[
            der_oid("1.2.840.113549.1.7.1"),
            der_tlv(0xA0, &der_tlv(0x04, &auth_safe_list)),
        ]);
        if let Some(hash) = mac_hash {
            let mac_data = build_mac_data(&auth_safe_list, password, hash, iterations);
            der_seq(&[der_int(3), auth_safe, mac_data])
        } else {
            der_seq(&[der_int(3), auth_safe])
        }
    }

    #[test]
    fn parses_pkcs12_3des_3key_and_2key_ewallet_and_cwallet_sso() {
        let entries = [
            ("oracle.security.client.connect_string1", "legacy_prod"),
            ("oracle.security.client.username1", "legacy_svc"),
            ("oracle.security.client.password1", "legacy-secret-pw"),
        ];

        for (cipher_kind, mac_hash) in [
            (Pkcs12PbeCipher::TripleDes3Key, Some(Pkcs12MacHash::Sha1)),
            (Pkcs12PbeCipher::TripleDes2Key, Some(Pkcs12MacHash::Sha256)),
            (Pkcs12PbeCipher::TripleDes3Key, None),
            (Pkcs12PbeCipher::TripleDes2Key, None),
        ] {
            let pfx = build_pkcs12_pbe_encrypted_pfx(
                &entries,
                "legacy-wallet-pw",
                cipher_kind,
                2048,
                mac_hash,
            );
            let store = SepsCredentialStore::parse(&pfx, Some("legacy-wallet-pw"))
                .expect("decrypt 3DES ewallet.p12");
            assert_eq!(
                store.resolve(&["LEGACY_PROD"]),
                Some(SepsCredential {
                    user: "legacy_svc".to_owned(),
                    password: "legacy-secret-pw".to_owned(),
                })
            );

            let bad_pw_err = SepsCredentialStore::parse(&pfx, Some("wrong-pw"))
                .expect_err("wrong password must fail");
            assert!(matches!(bad_pw_err, OracleError::Auth(_)));
            assert_eq!(bad_pw_err.to_string(), DECRYPT_FAILURE_MSG);
            assert!(!bad_pw_err.to_string().contains("legacy-secret-pw"));

            if mac_hash.is_some() {
                let mut tampered = pfx;
                let last = tampered.len() - 1;
                tampered[last] ^= 0xFF;
                let mac_err = SepsCredentialStore::parse(&tampered, Some("legacy-wallet-pw"))
                    .expect_err("tampered MAC must fail");
                assert!(matches!(mac_err, OracleError::Auth(_)));
            }

            let sso_pfx = build_pkcs12_pbe_encrypted_pfx(&entries, "", cipher_kind, 2048, mac_hash);
            let mut sso = Vec::with_capacity(12 + sso_pfx.len());
            sso.extend_from_slice(&ORACLE_SSO_MAGIC_BE);
            sso.extend_from_slice(&[0x00; 8]);
            sso.extend_from_slice(&sso_pfx);

            let sso_store = SepsCredentialStore::parse(&sso, None)
                .expect("decrypt 3DES SSO-prefixed cwallet.sso");
            assert_eq!(
                sso_store.resolve(&["legacy_prod"]),
                Some(SepsCredential {
                    user: "legacy_svc".to_owned(),
                    password: "legacy-secret-pw".to_owned(),
                })
            );
        }
    }

    #[test]
    fn rejects_truncated_unaligned_bad_padding_and_over_budget_pkcs12_3des() {
        let wrap_ci = |ci: Vec<u8>| {
            let auth_safe_list = der_seq(&[ci]);
            let auth_safe = der_seq(&[
                der_oid("1.2.840.113549.1.7.1"),
                der_tlv(0xA0, &der_tlv(0x04, &auth_safe_list)),
            ]);
            der_seq(&[der_int(3), auth_safe])
        };

        for cipher_kind in [
            Pkcs12PbeCipher::TripleDes3Key,
            Pkcs12PbeCipher::TripleDes2Key,
        ] {
            for bad_ct in [vec![], vec![0xAA; 7], vec![0xAA; 13]] {
                let ci = build_pkcs12_pbe_encrypted_content_info_raw(
                    &bad_ct,
                    b"3desSalt",
                    cipher_kind,
                    1024,
                );
                let err = SepsCredentialStore::parse(&wrap_ci(ci), Some("pw"))
                    .expect_err("truncated or non-8-byte-aligned 3DES ciphertext must fail");
                assert!(matches!(err, OracleError::Auth(_)));
                assert_eq!(err.to_string(), DECRYPT_FAILURE_MSG);
            }

            let bags = der_seq(&[build_secret_bag(
                "oracle.security.client.connect_string1",
                "db",
            )]);
            let over_iter_ct =
                encrypt_pkcs12_pbe_payload(&bags, "pw", b"3desSalt", cipher_kind, 1024);
            let over_iter_ci = build_pkcs12_pbe_encrypted_content_info_raw(
                &over_iter_ct,
                b"3desSalt",
                cipher_kind,
                MAX_PBKDF2_ITERATIONS + 1,
            );
            let over_err = SepsCredentialStore::parse(&wrap_ci(over_iter_ci), Some("pw"))
                .expect_err("over-budget 3DES iteration count must fail");
            assert!(matches!(over_err, OracleError::Auth(_)));

            let zero_iter_ci = build_pkcs12_pbe_encrypted_content_info_raw(
                &over_iter_ct,
                b"3desSalt",
                cipher_kind,
                0,
            );
            let zero_err = SepsCredentialStore::parse(&wrap_ci(zero_iter_ci), Some("pw"))
                .expect_err("zero 3DES iteration count must fail");
            assert!(matches!(zero_err, OracleError::Auth(_)));
        }

        let mut valid_pad =
            zeroize::Zeroizing::new(vec![0x11, 0x22, 0x33, 0x44, 0x55, 0x03, 0x03, 0x03]);
        unpad_pkcs7_8byte_ct(&mut valid_pad).expect("valid PKCS#7 padding");
        assert_eq!(valid_pad.as_slice(), &[0x11, 0x22, 0x33, 0x44, 0x55]);

        for bad_block in [
            vec![0x00; 8],
            vec![0x09; 8],
            vec![0x11, 0x22, 0x33, 0x44, 0x55, 0x02, 0x03, 0x03],
        ] {
            let mut buf = zeroize::Zeroizing::new(bad_block);
            let err = unpad_pkcs7_8byte_ct(&mut buf).expect_err("invalid PKCS#7 padding must fail");
            assert!(matches!(err, OracleError::Auth(_)));
            assert_eq!(err.to_string(), DECRYPT_FAILURE_MSG);
        }
    }

    #[cfg(unix)]
    #[test]
    fn wallet_cache_invalidates_on_atomic_inode_replacement_with_same_size_and_mtime() {
        let dir = std::env::temp_dir().join(format!(
            "vtb-seps-inode-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .expect("unix epoch")
                .as_nanos()
        ));
        std::fs::create_dir_all(&dir).expect("create temp dir");
        let wallet_path = dir.join("ewallet.p12");
        let staged_path = dir.join("ewallet.p12.new");

        let pfx_v1 = build_pkcs12_pbe_encrypted_pfx(
            &[
                ("oracle.security.client.connect_string1", "prod_alias"),
                ("oracle.security.client.username1", "svc_user_a"),
                ("oracle.security.client.password1", "secret_pw_1111"),
            ],
            "wallet-pw",
            Pkcs12PbeCipher::TripleDes3Key,
            1024,
            Some(Pkcs12MacHash::Sha256),
        );
        let pfx_v2 = build_pkcs12_pbe_encrypted_pfx(
            &[
                ("oracle.security.client.connect_string1", "prod_alias"),
                ("oracle.security.client.username1", "svc_user_b"),
                ("oracle.security.client.password1", "secret_pw_2222"),
            ],
            "wallet-pw",
            Pkcs12PbeCipher::TripleDes3Key,
            1024,
            Some(Pkcs12MacHash::Sha256),
        );
        assert_eq!(
            pfx_v1.len(),
            pfx_v2.len(),
            "test wallets must have identical byte length"
        );

        std::fs::write(&wallet_path, &pfx_v1).expect("write wallet v1");
        let v1_mtime = std::fs::metadata(&wallet_path)
            .expect("stat v1")
            .modified()
            .expect("v1 mtime");

        let cfg = OracleClientConfig::validate(RawOracleOptions {
            dsn: Some("prod_alias".to_owned()),
            wallet_location: Some(wallet_path.to_string_lossy().into_owned()),
            wallet_password: Some("wallet-pw".to_owned()),
            externalauth: true,
            ..Default::default()
        })
        .expect("valid cfg");

        let store_1 = super::load_cached_seps_store(&cfg).expect("load wallet v1");
        assert_eq!(
            store_1.resolve(&["prod_alias"]),
            Some(SepsCredential {
                user: "svc_user_a".to_owned(),
                password: "secret_pw_1111".to_owned(),
            })
        );

        // Write v2 to a new inode, pin its mtime to match v1 exactly, and atomically rename over v1.
        let staged = std::fs::File::create(&staged_path).expect("create staged wallet");
        std::io::Write::write_all(&mut &staged, &pfx_v2).expect("write wallet v2");
        staged.set_modified(v1_mtime).expect("pin identical mtime");
        drop(staged);
        std::fs::rename(&staged_path, &wallet_path).expect("atomic rename wallet");

        let store_2 = super::load_cached_seps_store(&cfg).expect("load wallet v2");
        assert_eq!(
            store_2.resolve(&["prod_alias"]),
            Some(SepsCredential {
                user: "svc_user_b".to_owned(),
                password: "secret_pw_2222".to_owned(),
            })
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn discover_seps_wallet_extracts_cwallet_from_in_memory_zip_and_rejects_missing_seps() {
        use std::io::{Cursor, Write};
        use zip::write::SimpleFileOptions;

        let pfx = build_plain_pfx(&[
            ("oracle.security.client.connect_string1", "zip_mem_alias"),
            ("oracle.security.client.username1", "zip_seps_user"),
            ("oracle.security.client.password1", "zip_seps_pw"),
        ]);
        let mut sso = Vec::with_capacity(12 + pfx.len());
        sso.extend_from_slice(&ORACLE_SSO_MAGIC_BE);
        sso.extend_from_slice(&[0x00; 8]);
        sso.extend_from_slice(&pfx);

        let mut zip_buf = Cursor::new(Vec::new());
        {
            let mut z = zip::ZipWriter::new(&mut zip_buf);
            let opts = SimpleFileOptions::default();
            z.start_file("cwallet.sso", opts).expect("start cwallet");
            z.write_all(&sso).expect("write cwallet");
            z.finish().expect("finish zip");
        }

        let cfg = OracleClientConfig::validate(RawOracleOptions {
            dsn: Some("zip_mem_alias".to_owned()),
            cwallet_sso_data: Some(zip_buf.into_inner()),
            auth_mode: "external".to_owned(),
            externalauth: true,
            ..Default::default()
        })
        .expect("valid cfg");

        let cred = resolve_seps_credentials(&cfg, "zip_mem_alias")
            .expect("in-memory zip with cwallet.sso must resolve SEPS credentials");
        assert_eq!(cred.user, "zip_seps_user");
        assert_eq!(cred.password, "zip_seps_pw");

        let mut empty_zip_buf = Cursor::new(Vec::new());
        {
            let mut z = zip::ZipWriter::new(&mut empty_zip_buf);
            let opts = SimpleFileOptions::default();
            z.start_file("tnsnames.ora", opts).expect("start tns");
            z.write_all(b"zip_mem_alias = (DESCRIPTION=(ADDRESS=(PROTOCOL=TCPS)(HOST=h)(PORT=1522))(CONNECT_DATA=(SERVICE_NAME=s)))\n")
                .expect("write tns");
            z.finish().expect("finish empty zip");
        }
        let missing_cfg = OracleClientConfig::validate(RawOracleOptions {
            dsn: Some("zip_mem_alias".to_owned()),
            cwallet_sso_data: Some(empty_zip_buf.into_inner()),
            auth_mode: "external".to_owned(),
            externalauth: true,
            ..Default::default()
        })
        .expect("valid missing cfg");
        assert!(matches!(
            resolve_seps_credentials(&missing_cfg, "zip_mem_alias"),
            Err(OracleError::Auth(_))
        ));
    }

    #[test]
    fn seps_zip_enforces_entry_cap_decompressed_cap_duplicates_and_path_traversal() {
        use std::io::{Cursor, Write};
        use zip::write::SimpleFileOptions;

        let mut too_many = Cursor::new(Vec::new());
        {
            let mut z = zip::ZipWriter::new(&mut too_many);
            let opts = SimpleFileOptions::default();
            for idx in 0..=super::MAX_WALLET_ZIP_ENTRIES {
                z.start_file(format!("f_{idx}.txt"), opts).expect("start");
                z.write_all(b"x").expect("write");
            }
            z.finish().expect("finish");
        }
        assert!(matches!(
            super::read_seps_bytes_from_zip(&too_many.into_inner()),
            Err(OracleError::Auth(_))
        ));

        let mut bomb = Cursor::new(Vec::new());
        {
            let mut z = zip::ZipWriter::new(&mut bomb);
            let opts =
                SimpleFileOptions::default().compression_method(zip::CompressionMethod::Deflated);
            z.start_file("cwallet.sso", opts).expect("start sso");
            z.write_all(&vec![b'A'; MAX_WALLET_FILE_BYTES + 1])
                .expect("write bomb");
            z.finish().expect("finish");
        }
        assert!(matches!(
            super::read_seps_bytes_from_zip(&bomb.into_inner()),
            Err(OracleError::Auth(_))
        ));

        let mut cumulative_bomb = Cursor::new(Vec::new());
        {
            let mut z = zip::ZipWriter::new(&mut cumulative_bomb);
            let opts =
                SimpleFileOptions::default().compression_method(zip::CompressionMethod::Deflated);
            z.start_file("cwallet.sso", opts).expect("start sso");
            z.write_all(&vec![b'A'; (MAX_WALLET_FILE_BYTES / 2) + 1024])
                .expect("write sso");
            z.start_file("ewallet.p12", opts).expect("start p12");
            z.write_all(&vec![b'B'; (MAX_WALLET_FILE_BYTES / 2) + 1024])
                .expect("write p12");
            z.finish().expect("finish");
        }
        assert!(matches!(
            super::read_seps_bytes_from_zip(&cumulative_bomb.into_inner()),
            Err(OracleError::Auth(_))
        ));

        for dup_name in ["cwallet.sso", "ewallet.p12"] {
            let mut dup = Cursor::new(Vec::new());
            {
                let mut z = zip::ZipWriter::new(&mut dup);
                let opts = SimpleFileOptions::default();
                z.start_file(dup_name, opts).expect("start 1");
                z.write_all(b"first").expect("write 1");
                z.start_file(format!("sub/{dup_name}"), opts)
                    .expect("start 2");
                z.write_all(b"second").expect("write 2");
                z.finish().expect("finish");
            }
            assert!(
                matches!(
                    super::read_seps_bytes_from_zip(&dup.into_inner()),
                    Err(OracleError::Auth(_))
                ),
                "expected duplicate rejection for {dup_name}"
            );
        }

        for bad_path in ["../cwallet.sso", "a/../../ewallet.p12", r"sub\cwallet.sso"] {
            let mut trav = Cursor::new(Vec::new());
            {
                let mut z = zip::ZipWriter::new(&mut trav);
                let opts = SimpleFileOptions::default();
                z.start_file(bad_path, opts).expect("start bad");
                z.write_all(b"evil").expect("write bad");
                z.finish().expect("finish");
            }
            assert!(
                matches!(
                    super::read_seps_bytes_from_zip(&trav.into_inner()),
                    Err(OracleError::Auth(_))
                ),
                "expected traversal rejection for {bad_path:?}"
            );
        }
    }
}
