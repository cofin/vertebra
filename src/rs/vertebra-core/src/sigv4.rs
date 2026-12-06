//! Shared AWS Signature Version 4 primitives.
//!
//! This module is ungated and avoids calendar/URL dependencies by accepting
//! preformatted `amz_date` (`YYYYMMDDTHHMMSSZ`) and `date_stamp` (`YYYYMMDD`)
//! strings.

use std::fmt::Write as _;

use crate::util::{hmac_sha256, sha256_hex};

/// Credentials and scope for one SigV4 signature.
#[derive(Clone, PartialEq, Eq)]
pub struct SigV4Credentials {
    pub service: String,
    pub region: String,
    pub access_key_id: String,
    pub secret_access_key: String,
    pub session_token: Option<String>,
}

impl std::fmt::Debug for SigV4Credentials {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SigV4Credentials")
            .field("service", &self.service)
            .field("region", &self.region)
            .field("access_key_id", &self.access_key_id)
            .field("secret_access_key", &"<redacted>")
            .field(
                "session_token",
                &self.session_token.as_ref().map(|_| "<redacted>"),
            )
            .finish()
    }
}

/// Percent-encode raw bytes per RFC 3986, appending uppercase hex escapes into `out`.
pub fn encode_rfc3986(input: &[u8], out: &mut String) {
    for &byte in input {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'.' | b'_' | b'~') {
            out.push(byte as char);
        } else {
            let _ = write!(out, "%{byte:02X}");
        }
    }
}

fn percent_decode(input: &str) -> Vec<u8> {
    let bytes = input.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%'
            && i + 2 < bytes.len()
            && let (Some(hi), Some(lo)) = (
                (bytes[i + 1] as char).to_digit(16),
                (bytes[i + 2] as char).to_digit(16),
            )
        {
            out.push((hi * 16 + lo) as u8);
            i += 3;
            continue;
        }
        out.push(bytes[i]);
        i += 1;
    }
    out
}

/// Build the SigV4 canonical URI path, encoding each path segment once (S3) or twice (other AWS services).
pub fn canonical_uri(path: &str, double_encode: bool) -> String {
    if path.is_empty() || path == "/" {
        return "/".to_string();
    }
    let mut out = String::with_capacity(path.len() + 16);
    for (index, segment) in path.split('/').enumerate() {
        if index > 0 {
            out.push('/');
        }
        let mut once = String::with_capacity(segment.len());
        encode_rfc3986(&percent_decode(segment), &mut once);
        if double_encode {
            encode_rfc3986(once.as_bytes(), &mut out);
        } else {
            out.push_str(&once);
        }
    }
    out
}

/// Build the sorted, RFC 3986-encoded SigV4 canonical query string.
pub fn canonical_query(query: Option<&str>) -> String {
    let Some(query) = query.filter(|q| !q.is_empty()) else {
        return String::new();
    };
    let mut pairs: Vec<(String, String)> = query
        .split('&')
        .filter(|pair| !pair.is_empty())
        .map(|pair| {
            let (name, value) = pair.split_once('=').unwrap_or((pair, ""));
            let mut encoded_name = String::new();
            let mut encoded_value = String::new();
            encode_rfc3986(&percent_decode(&name.replace('+', " ")), &mut encoded_name);
            encode_rfc3986(
                &percent_decode(&value.replace('+', " ")),
                &mut encoded_value,
            );
            (encoded_name, encoded_value)
        })
        .collect();
    pairs.sort();
    pairs
        .iter()
        .map(|(name, value)| format!("{name}={value}"))
        .collect::<Vec<_>>()
        .join("&")
}

/// Assemble the `AWS4-HMAC-SHA256` string-to-sign from a preformatted `amz_date` (`YYYYMMDDTHHMMSSZ`),
/// `credential_scope`, and `canonical_request`.
pub fn string_to_sign(amz_date: &str, credential_scope: &str, canonical_request: &str) -> String {
    format!(
        "AWS4-HMAC-SHA256\n{amz_date}\n{credential_scope}\n{}",
        sha256_hex(canonical_request.as_bytes())
    )
}

/// Derive the SigV4 signing key (`kSigning`) for a secret key, preformatted `date_stamp` (`YYYYMMDD`),
/// AWS region, and service name.
pub fn derive_signing_key(
    secret_access_key: &str,
    date_stamp: &str,
    region: &str,
    service: &str,
) -> [u8; 32] {
    let mut secret_key = Vec::with_capacity(4 + secret_access_key.len());
    secret_key.extend_from_slice(b"AWS4");
    secret_key.extend_from_slice(secret_access_key.as_bytes());
    let k_date = hmac_sha256(&secret_key, date_stamp.as_bytes());
    let k_region = hmac_sha256(&k_date, region.as_bytes());
    let k_service = hmac_sha256(&k_region, service.as_bytes());
    hmac_sha256(&k_service, b"aws4_request")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn derive_signing_key_matches_aws_docs_vector() {
        let key = derive_signing_key(
            "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY",
            "20120215",
            "us-east-1",
            "iam",
        );
        assert_eq!(
            hex::encode(key),
            "f4780e2d9f65fa895f9c67b32ce1baf0b0d8a43505a000a1a9e090d414db404d"
        );
    }

    #[test]
    fn encode_rfc3986_preserves_unreserved_and_escapes_rest() {
        let mut out = String::new();
        encode_rfc3986(b"Az09-._~ /:+%", &mut out);
        assert_eq!(out, "Az09-._~%20%2F%3A%2B%25");
    }

    #[test]
    fn canonical_uri_handles_root_single_and_double_encoding() {
        assert_eq!(canonical_uri("", true), "/");
        assert_eq!(canonical_uri("/", false), "/");
        assert_eq!(canonical_uri("/bucket/a%3Ab", false), "/bucket/a%3Ab");
        assert_eq!(canonical_uri("/bucket/a%3Ab", true), "/bucket/a%253Ab");
    }

    #[test]
    fn canonical_query_sorts_and_encodes() {
        assert_eq!(canonical_query(None), "");
        assert_eq!(canonical_query(Some("")), "");
        assert_eq!(canonical_query(Some("b=2&a=1&a=%20")), "a=%20&a=1&b=2");
        assert_eq!(canonical_query(Some("k=a+b")), "k=a%20b");
    }

    #[test]
    fn string_to_sign_hashes_canonical_request() {
        let sts = string_to_sign(
            "20231114T221320Z",
            "20231114/us-east-1/s3/aws4_request",
            "GET\n/\n\nhost:example.com\n\nhost\nUNSIGNED-PAYLOAD",
        );
        assert!(sts.starts_with(
            "AWS4-HMAC-SHA256\n20231114T221320Z\n20231114/us-east-1/s3/aws4_request\n"
        ));
        assert_eq!(sts.lines().count(), 4);
    }

    #[test]
    fn debug_redacts_secrets() {
        let creds = SigV4Credentials {
            service: "s3".into(),
            region: "us-east-1".into(),
            access_key_id: "AKID".into(),
            secret_access_key: "super-secret".into(),
            session_token: Some("token-value".into()),
        };
        let text = format!("{creds:?}");
        assert!(text.contains("AKID"));
        assert!(!text.contains("super-secret"));
        assert!(!text.contains("token-value"));
    }
}
