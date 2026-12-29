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

/// Sign one request and return the headers to send, with lowercase names.
///
/// Returns `authorization`, `content-type`, `host`, `x-amz-date`, `x-amz-content-sha256`, and
/// `x-amz-security-token` when a session token is set.
#[cfg(feature = "outbound-http")]
pub fn sign_headers(
    credentials: &SigV4Credentials,
    method: &str,
    url: &str,
    payload: &[u8],
    content_type: &str,
    now_unix: i64,
) -> Result<Vec<(String, String)>, String> {
    use chrono::{TimeZone, Utc};

    let parsed = url::Url::parse(url).map_err(|e| format!("invalid URL: {e}"))?;
    let host = parsed
        .host_str()
        .ok_or_else(|| "missing host in url".to_string())?;
    let host_header = match parsed.port() {
        Some(port) => format!("{host}:{port}"),
        None => host.to_string(),
    };
    let timestamp = Utc
        .timestamp_opt(now_unix, 0)
        .single()
        .ok_or_else(|| "invalid unix timestamp".to_string())?;
    let amz_date = timestamp.format("%Y%m%dT%H%M%SZ").to_string();
    let datestamp = timestamp.format("%Y%m%d").to_string();
    let payload_hash = sha256_hex(payload);

    let mut headers: Vec<(String, String)> = vec![
        ("content-type".into(), content_type.trim().to_string()),
        ("host".into(), host_header),
        ("x-amz-content-sha256".into(), payload_hash.clone()),
        ("x-amz-date".into(), amz_date.clone()),
    ];
    if let Some(token) = &credentials.session_token {
        headers.push(("x-amz-security-token".into(), token.trim().to_string()));
    }
    headers.sort();
    let mut canonical_headers = String::new();
    for (name, value) in &headers {
        let _ = writeln!(canonical_headers, "{name}:{value}");
    }
    let signed_headers = headers
        .iter()
        .map(|(name, _)| name.as_str())
        .collect::<Vec<_>>()
        .join(";");

    let canonical_request = format!(
        "{}\n{}\n{}\n{}\n{}\n{}",
        method.to_ascii_uppercase(),
        canonical_uri(parsed.path(), credentials.service != "s3"),
        canonical_query(parsed.query()),
        canonical_headers,
        signed_headers,
        payload_hash
    );
    let scope = format!(
        "{datestamp}/{}/{}/aws4_request",
        credentials.region, credentials.service
    );
    let sts = string_to_sign(&amz_date, &scope, &canonical_request);
    let k_signing = derive_signing_key(
        &credentials.secret_access_key,
        &datestamp,
        &credentials.region,
        &credentials.service,
    );
    let signature = hex::encode(hmac_sha256(&k_signing, sts.as_bytes()));
    headers.push((
        "authorization".into(),
        format!(
            "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed_headers}, Signature={signature}",
            credentials.access_key_id
        ),
    ));
    Ok(headers)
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

    #[cfg(feature = "outbound-http")]
    mod outbound_tests {
        use super::*;
        use crate::outbound::testing::{Step, ok, serve};
        use crate::outbound::{OutboundClient, OutboundClientConfig, OutboundRequest};

        const NOW: i64 = 1_700_000_000;

        fn credentials(
            service: &str,
            key: &str,
            secret: &str,
            token: Option<&str>,
        ) -> SigV4Credentials {
            SigV4Credentials {
                service: service.into(),
                region: "us-east-1".into(),
                access_key_id: key.into(),
                secret_access_key: secret.into(),
                session_token: token.map(str::to_owned),
            }
        }

        fn header<'a>(headers: &'a [(String, String)], name: &str) -> &'a str {
            headers
                .iter()
                .find(|(k, _)| k == name)
                .map(|(_, v)| v.as_str())
                .expect("header")
        }

        #[test]
        fn ses_v2_vector_matches_storage() {
            let creds = credentials(
                "ses",
                "AKIAIOSFODNN7EXAMPLE",
                "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",
                Some("session-token-test"),
            );
            let headers = sign_headers(
                &creds,
                "POST",
                "https://email.us-east-1.amazonaws.com/v2/email/outbound-emails",
                br#"{"FromEmailAddress":"sender@example.com"}"#,
                "application/json",
                NOW,
            )
            .unwrap();
            assert_eq!(
                header(&headers, "authorization"),
                "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20231114/us-east-1/ses/aws4_request, SignedHeaders=content-type;host;x-amz-content-sha256;x-amz-date;x-amz-security-token, Signature=b942fe705c72ba2256d03ed11e5e30b4a40778bd9c187ec872e41c940c5c45ac"
            );
        }

        #[test]
        fn bedrock_model_id_with_colon() {
            let creds = credentials(
                "bedrock",
                "AKIDEXAMPLE",
                "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY",
                None,
            );
            let url = "https://bedrock-runtime.us-east-1.amazonaws.com/model/anthropic.claude-3-5-sonnet-20240620-v1%3A0/converse-stream";
            assert!(canonical_uri(url::Url::parse(url).unwrap().path(), true).contains("%253A"));
            let headers = sign_headers(
                &creds,
                "POST",
                url,
                br#"{"messages":[]}"#,
                "application/json",
                NOW,
            )
            .unwrap();
            assert!(header(&headers, "authorization").ends_with(
                "Signature=547e19b3bb01140e363ea0c81842408577054d9287c7a5a75ad6de33f1c067e3"
            ));
        }

        #[test]
        fn inference_profile_arn_is_one_segment() {
            let creds = credentials("bedrock", "AKIDEXAMPLE", "secret", None);
            let url = "https://bedrock-runtime.us-east-1.amazonaws.com/model/arn%3Aaws%3Abedrock%3Aus-east-1%3A123%3Ainference-profile%2Fus.anthropic.claude/converse-stream";
            let uri = canonical_uri(url::Url::parse(url).unwrap().path(), true);
            assert_eq!(
                uri,
                "/model/arn%253Aaws%253Abedrock%253Aus-east-1%253A123%253Ainference-profile%252Fus.anthropic.claude/converse-stream"
            );
            let headers =
                sign_headers(&creds, "POST", url, b"{}", "application/json", NOW).unwrap();
            assert!(header(&headers, "authorization").ends_with(
                "Signature=74e134f3d9783a4f674a927d5175ada15c39a844a5ee9584942e61e14937f1c0"
            ));
        }

        #[test]
        fn session_token_is_signed() {
            let creds = credentials("bedrock", "AK", "SK", Some("tok"));
            let headers = sign_headers(
                &creds,
                "POST",
                "https://example.com/x",
                b"",
                "application/json",
                NOW,
            )
            .unwrap();
            assert_eq!(header(&headers, "x-amz-security-token"), "tok");
            assert!(header(&headers, "authorization").contains(";x-amz-security-token,"));
        }

        #[test]
        fn invalid_inputs_are_errors() {
            let creds = credentials("bedrock", "AK", "SK", None);
            assert!(sign_headers(&creds, "GET", "not a url", b"", "x", NOW).is_err());
            assert!(sign_headers(&creds, "GET", "https://x/", b"", "x", i64::MAX).is_err());
        }

        #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
        async fn client_signs_at_send() {
            let server = serve(vec![Step::Respond(ok(b"{}"))]).await;
            let client = OutboundClient::new(OutboundClientConfig {
                trust_env: false,
                ..OutboundClientConfig::default()
            })
            .unwrap();
            let mut request =
                OutboundRequest::new(http::Method::POST, server.url("/model/m/converse-stream"));
            request.body = Some(bytes::Bytes::from_static(b"{}"));
            request.sigv4 = Some(credentials("bedrock", "AKIDEXAMPLE", "secret", None));
            client.request(request).await.unwrap();
            let seen = String::from_utf8(server.requests.lock().unwrap()[0].clone())
                .unwrap()
                .to_ascii_lowercase();
            assert!(seen.contains("authorization: aws4-hmac-sha256 credential=akidexample/"));
            assert!(seen.contains("x-amz-date: "));
        }
    }
}
