//! Shared cryptographic comparison, digest, clock, percent-decoding, and loopback URL helpers.

use std::borrow::Cow;
use std::time::{SystemTime, UNIX_EPOCH};

use hmac::{Hmac, KeyInit, Mac};
use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

/// 64-bit FNV-1a offset basis.
pub const FNV_OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;

/// 64-bit FNV-1a prime.
pub const FNV_PRIME: u64 = 0x0100_0000_01b3;

/// Extend a running 64-bit FNV-1a digest with `bytes`.
#[inline]
pub const fn fnv1a_64_extend(mut hash: u64, bytes: &[u8]) -> u64 {
    let mut i = 0;
    while i < bytes.len() {
        hash ^= bytes[i] as u64;
        hash = hash.wrapping_mul(FNV_PRIME);
        i += 1;
    }
    hash
}

/// Compute the 64-bit FNV-1a digest of `bytes`.
#[inline]
pub const fn fnv1a_64(bytes: &[u8]) -> u64 {
    fnv1a_64_extend(FNV_OFFSET_BASIS, bytes)
}

/// Read a little-endian `u16` starting at `offset`, returning `None` if out of bounds.
#[inline]
pub fn read_u16_le(data: &[u8], offset: usize) -> Option<u16> {
    let end = offset.checked_add(2)?;
    let bytes: [u8; 2] = data.get(offset..end)?.try_into().ok()?;
    Some(u16::from_le_bytes(bytes))
}

/// Read a little-endian `u32` starting at `offset`, returning `None` if out of bounds.
#[inline]
pub fn read_u32_le(data: &[u8], offset: usize) -> Option<u32> {
    let end = offset.checked_add(4)?;
    let bytes: [u8; 4] = data.get(offset..end)?.try_into().ok()?;
    Some(u32::from_le_bytes(bytes))
}

/// Read a little-endian `u64` starting at `offset`, returning `None` if out of bounds.
#[inline]
pub fn read_u64_le(data: &[u8], offset: usize) -> Option<u64> {
    let end = offset.checked_add(8)?;
    let bytes: [u8; 8] = data.get(offset..end)?.try_into().ok()?;
    Some(u64::from_le_bytes(bytes))
}

/// Decode a single ASCII hexadecimal nibble (`0-9`, `a-f`, `A-F`).
#[inline]
pub const fn decode_hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b - b'0'),
        b'a'..=b'f' => Some(b - b'a' + 10),
        b'A'..=b'F' => Some(b - b'A' + 10),
        _ => None,
    }
}

/// Percent-decode bytes lossily, borrowing without allocating when no `%` is present.
///
/// Incomplete or non-hex `%` sequences are preserved verbatim.
#[inline]
pub fn percent_decode_bytes_lossy(input: &[u8]) -> Cow<'_, [u8]> {
    let Some(first_pct) = input.iter().position(|&b| b == b'%') else {
        return Cow::Borrowed(input);
    };
    let mut out = Vec::with_capacity(input.len());
    out.extend_from_slice(&input[..first_pct]);
    let mut i = first_pct;
    while i < input.len() {
        if input[i] == b'%'
            && i + 2 < input.len()
            && let (Some(hi), Some(lo)) = (
                decode_hex_nibble(input[i + 1]),
                decode_hex_nibble(input[i + 2]),
            )
        {
            out.push((hi << 4) | lo);
            i += 3;
            continue;
        }
        out.push(input[i]);
        i += 1;
    }
    Cow::Owned(out)
}

/// Percent-decode a UTF-8 string lossily without allocating when no `%` is present.
///
/// Incomplete or non-hex `%` sequences are preserved verbatim; invalid UTF-8 byte runs
/// are replaced with `U+FFFD`.
#[inline]
pub fn percent_decode_lossy(input: &str) -> Cow<'_, str> {
    match percent_decode_bytes_lossy(input.as_bytes()) {
        Cow::Borrowed(_) => Cow::Borrowed(input),
        Cow::Owned(bytes) => match String::from_utf8(bytes) {
            Ok(decoded) => Cow::Owned(decoded),
            Err(err) => Cow::Owned(String::from_utf8_lossy(err.as_bytes()).into_owned()),
        },
    }
}

/// Errors returned by [`percent_decode_strict`].
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum PercentDecodeError {
    #[error("incomplete percent-encoding")]
    IncompleteEscape,
    #[error("invalid hexadecimal percent-encoding")]
    InvalidHex,
    #[error("decoded bytes are not valid UTF-8: {0}")]
    InvalidUtf8(#[from] std::str::Utf8Error),
}

/// Percent-decode a UTF-8 string strictly without allocating when no `%` is present.
///
/// Rejects truncated `%` escapes, non-hex `%` sequences, and invalid UTF-8 byte sequences.
#[inline]
pub fn percent_decode_strict(input: &str) -> Result<Cow<'_, str>, PercentDecodeError> {
    let bytes = input.as_bytes();
    let Some(first_pct) = bytes.iter().position(|&b| b == b'%') else {
        return Ok(Cow::Borrowed(input));
    };
    let mut out = Vec::with_capacity(bytes.len());
    out.extend_from_slice(&bytes[..first_pct]);
    let mut i = first_pct;
    while i < bytes.len() {
        if bytes[i] == b'%' {
            if i + 2 >= bytes.len() {
                return Err(PercentDecodeError::IncompleteEscape);
            }
            let (Some(hi), Some(lo)) = (
                decode_hex_nibble(bytes[i + 1]),
                decode_hex_nibble(bytes[i + 2]),
            ) else {
                return Err(PercentDecodeError::InvalidHex);
            };
            out.push((hi << 4) | lo);
            i += 3;
        } else {
            out.push(bytes[i]);
            i += 1;
        }
    }
    let decoded =
        String::from_utf8(out).map_err(|e| PercentDecodeError::InvalidUtf8(e.utf8_error()))?;
    Ok(Cow::Owned(decoded))
}

/// Parse common ASCII boolean query/config flags (`1`/`true`/`yes`/`on` vs `0`/`false`/`no`/`off`).
#[inline]
pub fn parse_bool_flag(raw: &str) -> Option<bool> {
    let trimmed = raw.trim();
    if trimmed.eq_ignore_ascii_case("true")
        || trimmed == "1"
        || trimmed.eq_ignore_ascii_case("yes")
        || trimmed.eq_ignore_ascii_case("on")
    {
        Some(true)
    } else if trimmed.eq_ignore_ascii_case("false")
        || trimmed == "0"
        || trimmed.eq_ignore_ascii_case("no")
        || trimmed.eq_ignore_ascii_case("off")
    {
        Some(false)
    } else {
        None
    }
}

/// Compare two byte slices in constant time with respect to their contents when lengths match.
///
/// Slice length mismatches return `false` immediately; callers comparing variable-length secrets
/// should hash both inputs with a fixed-length digest (for example SHA-256 or HMAC) first.
#[inline]
pub fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    bool::from(a.ct_eq(b))
}

/// Compute the lowercase hexadecimal SHA-256 digest of `data`.
pub fn sha256_hex(data: &[u8]) -> String {
    let mut hasher = Sha256::new();
    hasher.update(data);
    hex::encode(hasher.finalize())
}

/// Compute the HMAC-SHA256 authentication tag for `message` under `key`.
pub fn hmac_sha256(key: &[u8], message: &[u8]) -> [u8; 32] {
    let mut mac =
        Hmac::<Sha256>::new_from_slice(key).expect("HMAC-SHA256 accepts keys of any length");
    mac.update(message);
    mac.finalize().into_bytes().into()
}

/// Current Unix time in milliseconds.
pub fn unix_now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|elapsed| elapsed.as_millis() as u64)
        .unwrap_or(0)
}

#[cfg(any(feature = "gcp-auth", feature = "outbound-http"))]
fn is_loopback_host(host: &str) -> bool {
    matches!(host, "127.0.0.1" | "localhost" | "::1" | "[::1]")
}

#[cfg(any(feature = "gcp-auth", feature = "outbound-http"))]
fn url_host_matches(raw_url: &str, predicate: impl FnOnce(&str) -> bool) -> bool {
    url::Url::parse(raw_url.trim())
        .ok()
        .and_then(|parsed| parsed.host_str().map(predicate))
        .unwrap_or(false)
}

/// Return `true` when `raw_url` parses with a literal loopback host (`127.0.0.1`, `localhost`,
/// `::1`, or `[::1]`).
#[cfg(any(feature = "gcp-auth", feature = "outbound-http"))]
pub fn url_is_loopback(raw_url: &str) -> bool {
    url_host_matches(raw_url, is_loopback_host)
}

/// Return `true` when `raw_url` parses with a literal loopback host or a `.localhost` subdomain.
#[cfg(any(feature = "gcp-auth", feature = "outbound-http"))]
pub fn url_is_local_endpoint(raw_url: &str) -> bool {
    url_host_matches(raw_url, |host| {
        is_loopback_host(host) || host.ends_with(".localhost")
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn constant_time_eq_compares_bytes_accurately() {
        assert!(constant_time_eq(b"vertebra-secret", b"vertebra-secret"));
        assert!(!constant_time_eq(b"vertebra-secret", b"vertebra-secrex"));
        assert!(!constant_time_eq(b"short", b"longer"));
    }

    #[test]
    fn sha256_hex_matches_known_digest() {
        assert_eq!(
            sha256_hex(b""),
            "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"
        );
    }

    #[test]
    fn hmac_sha256_matches_rfc4231_case_2() {
        assert_eq!(
            hex::encode(hmac_sha256(b"Jefe", b"what do ya want for nothing?")),
            "5bdcc146bf60754e6a042426089575c75a003f089d2739839dec58b964ec3843"
        );
    }

    #[test]
    fn unix_now_ms_returns_nonzero_epoch_ms() {
        assert!(unix_now_ms() > 0);
    }

    #[cfg(any(feature = "gcp-auth", feature = "outbound-http"))]
    #[test]
    fn url_loopback_and_local_endpoint_checks() {
        assert!(url_is_loopback("http://127.0.0.1:1/"));
        assert!(url_is_loopback("http://localhost:8080/"));
        assert!(url_is_loopback("http://[::1]:8080/"));
        assert!(!url_is_loopback("http://a.localhost/"));
        assert!(!url_is_loopback("https://example.com/"));
        assert!(!url_is_loopback("not-a-url"));

        assert!(url_is_local_endpoint("http://127.0.0.1:1/"));
        assert!(url_is_local_endpoint("http://a.localhost/"));
        assert!(!url_is_local_endpoint("https://example.com/"));
        assert!(!url_is_local_endpoint("not-a-url"));
    }

    #[test]
    fn percent_decode_strict_and_lossy_preserve_semantics() {
        assert!(matches!(
            percent_decode_lossy("plain"),
            Cow::Borrowed("plain")
        ));
        assert_eq!(percent_decode_lossy("a%20b%ZZ%2"), "a b%ZZ%2");
        assert_eq!(percent_decode_lossy("%FF"), "\u{FFFD}");

        assert!(matches!(
            percent_decode_strict("plain").unwrap(),
            Cow::Borrowed("plain")
        ));
        assert_eq!(percent_decode_strict("a%20b%2Fc").unwrap(), "a b/c");
        assert_eq!(
            percent_decode_strict("bad%2"),
            Err(PercentDecodeError::IncompleteEscape)
        );
        assert_eq!(
            percent_decode_strict("bad%ZZ"),
            Err(PercentDecodeError::InvalidHex)
        );
        assert!(matches!(
            percent_decode_strict("%FF"),
            Err(PercentDecodeError::InvalidUtf8(_))
        ));

        assert_eq!(parse_bool_flag(" True "), Some(true));
        assert_eq!(parse_bool_flag("0"), Some(false));
        assert_eq!(parse_bool_flag("maybe"), None);
    }
}
