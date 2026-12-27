//! Shared cryptographic comparison, digest, clock, and loopback URL helpers.

use std::time::{SystemTime, UNIX_EPOCH};

use hmac::{Hmac, KeyInit, Mac};
use sha2::{Digest, Sha256};

/// Compare two byte slices in constant time with respect to their contents when lengths match.
#[inline]
pub fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut diff = 0u8;
    for (&x, &y) in a.iter().zip(b.iter()) {
        diff |= x ^ y;
    }
    diff == 0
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
}
