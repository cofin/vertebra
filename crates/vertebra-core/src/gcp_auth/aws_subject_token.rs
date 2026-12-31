use serde::{Deserialize, Serialize};

use crate::sigv4::{canonical_query, canonical_uri, derive_signing_key, string_to_sign};
use crate::util::{hmac_sha256, sha256_hex};

#[derive(Deserialize)]
pub(super) struct AwsImdsCredentials {
    #[serde(rename = "AccessKeyId")]
    pub(super) access_key_id: String,
    #[serde(rename = "SecretAccessKey")]
    pub(super) secret_access_key: String,
    #[serde(rename = "Token", default)]
    pub(super) token: Option<String>,
}

#[derive(Serialize)]
struct AwsSignedHeader {
    key: String,
    value: String,
}

#[derive(Serialize)]
struct AwsSignedRequestPayload {
    url: String,
    method: String,
    headers: Vec<AwsSignedHeader>,
}

pub(super) fn parse_aws_region_from_az(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err("AWS region_url returned empty region".to_string());
    }
    let bytes = trimmed.as_bytes();
    let region = if bytes.len() >= 2
        && bytes[bytes.len() - 1].is_ascii_lowercase()
        && bytes[bytes.len() - 2].is_ascii_digit()
    {
        &trimmed[..trimmed.len() - 1]
    } else {
        trimmed
    };
    Ok(region.to_string())
}

pub(super) fn build_aws_sigv4_subject_token(
    regional_cred_verification_url: &str,
    region: &str,
    audience: &str,
    access_key_id: &str,
    secret_access_key: &str,
    session_token: Option<&str>,
    now_unix_ms: u64,
) -> Result<String, String> {
    let target_url = regional_cred_verification_url.replace("{region}", region);
    let parsed = url::Url::parse(&target_url)
        .map_err(|e| format!("invalid AWS regional_cred_verification_url '{target_url}': {e}"))?;
    let host = parsed
        .host_str()
        .ok_or_else(|| "missing host in AWS regional_cred_verification_url".to_string())?;
    let host_header = match parsed.port() {
        Some(port)
            if (parsed.scheme() == "http" && port != 80)
                || (parsed.scheme() == "https" && port != 443) =>
        {
            format!("{host}:{port}")
        }
        _ => host.to_string(),
    };

    let now_secs = i64::try_from(now_unix_ms / 1_000)
        .map_err(|_| "timestamp overflow during AWS SigV4 signing".to_string())?;
    let dt = chrono::DateTime::from_timestamp(now_secs, 0)
        .ok_or_else(|| "invalid timestamp for AWS SigV4 signing".to_string())?;
    let amz_date = dt.format("%Y%m%dT%H%M%SZ").to_string();
    let datestamp = dt.format("%Y%m%d").to_string();

    let canonical_uri = canonical_uri(parsed.path(), false);
    let canonical_querystring = canonical_query(parsed.query());

    let mut signed_header_map = std::collections::BTreeMap::new();
    signed_header_map.insert("host", host_header);
    signed_header_map.insert("x-amz-date", amz_date.clone());
    if let Some(tok) = session_token.map(str::trim).filter(|s| !s.is_empty()) {
        signed_header_map.insert("x-amz-security-token", tok.to_string());
    }
    signed_header_map.insert("x-goog-cloud-target-resource", audience.to_string());

    let mut canonical_headers = String::new();
    let mut signed_header_names = Vec::with_capacity(signed_header_map.len());
    for (k, v) in &signed_header_map {
        use std::fmt::Write;
        let _ = writeln!(&mut canonical_headers, "{k}:{}", v.trim());
        signed_header_names.push(*k);
    }
    let signed_headers = signed_header_names.join(";");
    let payload_hash = sha256_hex(b"");
    let canonical_request = format!(
        "POST\n{canonical_uri}\n{canonical_querystring}\n{canonical_headers}\n{signed_headers}\n{payload_hash}"
    );

    let credential_scope = format!("{datestamp}/{region}/sts/aws4_request");
    let sts = string_to_sign(&amz_date, &credential_scope, &canonical_request);
    let k_signing = derive_signing_key(secret_access_key, &datestamp, region, "sts");
    let signature = hex::encode(hmac_sha256(&k_signing, sts.as_bytes()));
    let auth_header = format!(
        "AWS4-HMAC-SHA256 Credential={access_key_id}/{credential_scope}, SignedHeaders={signed_headers}, Signature={signature}"
    );

    let mut headers = Vec::with_capacity(signed_header_map.len() + 1);
    headers.push(AwsSignedHeader {
        key: "Authorization".to_string(),
        value: auth_header,
    });
    for (k, v) in signed_header_map {
        headers.push(AwsSignedHeader {
            key: k.to_string(),
            value: v,
        });
    }

    let payload = AwsSignedRequestPayload {
        url: target_url,
        method: "POST".to_string(),
        headers,
    };
    serde_json::to_string(&payload)
        .map_err(|e| format!("failed to serialize AWS SigV4 subject_token: {e}"))
}
