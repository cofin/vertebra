use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::time::Duration;

use serde::Deserialize;

use super::{DEFAULT_OAUTH_TOKEN_URI, DEFAULT_UNIVERSE_DOMAIN};
use crate::util::url_is_loopback;

/// How token and IAM HTTP requests reach the network; metadata requests never use a proxy.
#[allow(
    clippy::large_enum_variant,
    reason = "ProxyPolicy is stored once per client config rather than in hot collections"
)]
#[derive(Clone, Debug, Default)]
pub enum ProxyPolicy {
    #[default]
    Environment,
    Direct,
    Explicit(reqwest::Proxy),
}

pub fn default_gcloud_binary() -> PathBuf {
    std::env::var("GCLOUD_BIN")
        .ok()
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .map(PathBuf::from)
        .unwrap_or_else(|| PathBuf::from("gcloud"))
}

pub(super) fn url_is_link_local_metadata(raw_url: &str) -> bool {
    url::Url::parse(raw_url)
        .ok()
        .and_then(|u| {
            u.host_str()
                .map(|h| matches!(h, "169.254.169.254" | "metadata.google.internal"))
        })
        .unwrap_or(false)
}

pub(super) fn source_uses_loopback_endpoint(source: &GcpAuthSource) -> bool {
    match source {
        GcpAuthSource::AuthorizedUser { token_uri, .. } => url_is_loopback(token_uri),
        GcpAuthSource::ServiceAccount { key, .. } => url_is_loopback(&key.token_uri),
        GcpAuthSource::ImpersonatedServiceAccount {
            base,
            iam_endpoint,
            impersonation_url,
            ..
        } => {
            url_is_loopback(iam_endpoint)
                || impersonation_url.as_deref().is_some_and(url_is_loopback)
                || source_uses_loopback_endpoint(base)
        }
        GcpAuthSource::MetadataServer { endpoint, .. } => url_is_loopback(endpoint),
        GcpAuthSource::ExternalAccount {
            token_url,
            service_account_impersonation_url,
            token_info_url,
            credential_source,
            ..
        } => {
            url_is_loopback(token_url)
                || service_account_impersonation_url
                    .as_deref()
                    .is_some_and(url_is_loopback)
                || token_info_url.as_deref().is_some_and(url_is_loopback)
                || match credential_source {
                    ExternalSubjectTokenSource::File { .. }
                    | ExternalSubjectTokenSource::Certificate { .. } => false,
                    ExternalSubjectTokenSource::Url { url, .. } => url_is_loopback(url),
                    ExternalSubjectTokenSource::Aws {
                        region_url,
                        url,
                        regional_cred_verification_url,
                        imdsv2_session_token_url,
                        ..
                    } => {
                        region_url.as_deref().is_some_and(url_is_loopback)
                            || url.as_deref().is_some_and(url_is_loopback)
                            || imdsv2_session_token_url
                                .as_deref()
                                .is_some_and(url_is_loopback)
                            || url_is_loopback(regional_cred_verification_url)
                    }
                }
        }
        GcpAuthSource::Static { .. } | GcpAuthSource::GcloudCli { .. } => false,
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ExternalCredentialFormat {
    Text,
    Json { subject_token_field_name: String },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ExternalSubjectTokenSource {
    File {
        path: PathBuf,
        format: ExternalCredentialFormat,
    },
    Url {
        url: String,
        headers: HashMap<String, String>,
        format: ExternalCredentialFormat,
    },
    Aws {
        environment_id: String,
        region_url: Option<String>,
        url: Option<String>,
        regional_cred_verification_url: String,
        imdsv2_session_token_url: Option<String>,
    },
    Certificate {
        cert_path: PathBuf,
        key_path: PathBuf,
        trust_chain_path: Option<PathBuf>,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct GcpTokenSnapshot {
    pub access_token: String,
    pub expires_at_unix_ms: u64,
    pub generation: u64,
    pub quota_project_id: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ServiceAccountKey {
    pub client_email: String,
    pub private_key_pem: String,
    pub token_uri: String,
    pub project_id: Option<String>,
    pub quota_project_id: Option<String>,
}

#[derive(Clone, Debug)]
pub enum GcpAuthSource {
    Static {
        access_token: String,
        expires_at_unix_ms: Option<u64>,
        quota_project_id: Option<String>,
    },
    AuthorizedUser {
        client_id: String,
        client_secret: String,
        refresh_token: String,
        quota_project_id: Option<String>,
        token_uri: String,
    },
    ServiceAccount {
        key: ServiceAccountKey,
        scopes: Vec<String>,
    },
    MetadataServer {
        service_account: String,
        quota_project_id: Option<String>,
        endpoint: String,
        scopes: Vec<String>,
    },
    ImpersonatedServiceAccount {
        base: Box<GcpAuthSource>,
        target_service_account: String,
        iam_endpoint: String,
        impersonation_url: Option<String>,
        scopes: Vec<String>,
        delegates: Vec<String>,
        quota_project_id: Option<String>,
        project_id: Option<String>,
    },
    GcloudCli {
        binary: PathBuf,
        timeout: Duration,
        quota_project_id: Option<String>,
        impersonate_service_account: Option<String>,
    },
    ExternalAccount {
        audience: String,
        subject_token_type: String,
        token_url: String,
        credential_source: ExternalSubjectTokenSource,
        service_account_impersonation_url: Option<String>,
        quota_project_id: Option<String>,
        project_id: Option<String>,
        scopes: Vec<String>,
        token_info_url: Option<String>,
        client_id: Option<String>,
        client_secret: Option<String>,
    },
}

#[derive(Deserialize)]
struct ExternalCredentialFormatFile {
    #[serde(rename = "type", default)]
    format_type: String,
    #[serde(default)]
    subject_token_field_name: Option<String>,
}

#[derive(Deserialize)]
struct CertificateSourceFile {
    #[serde(default)]
    certificate_config_location: Option<String>,
    #[serde(default)]
    use_default_certificate_config: Option<bool>,
    #[serde(default)]
    trust_chain_path: Option<String>,
}

#[derive(Deserialize)]
struct CertificateConfigFile {
    #[serde(default)]
    cert_configs: Option<CertificateConfigEntries>,
}

#[derive(Deserialize)]
struct CertificateConfigEntries {
    #[serde(default)]
    workload: Option<WorkloadCertificateConfig>,
}

#[derive(Deserialize)]
struct WorkloadCertificateConfig {
    #[serde(default)]
    cert_path: Option<String>,
    #[serde(default)]
    key_path: Option<String>,
}

#[derive(Deserialize)]
struct ExternalAccountCredentialSourceFile {
    #[serde(default)]
    file: Option<String>,
    #[serde(default)]
    url: Option<String>,
    #[serde(default)]
    headers: Option<HashMap<String, String>>,
    #[serde(default)]
    format: Option<ExternalCredentialFormatFile>,
    #[serde(default)]
    environment_id: Option<String>,
    #[serde(default)]
    region_url: Option<String>,
    #[serde(default)]
    regional_cred_verification_url: Option<String>,
    #[serde(default)]
    imdsv2_session_token_url: Option<String>,
    #[serde(default)]
    certificate: Option<CertificateSourceFile>,
    #[serde(default)]
    executable: Option<serde_json::Value>,
}

#[derive(Deserialize)]
struct ExternalAccountCredentialFile {
    #[serde(rename = "type", default)]
    cred_type: String,
    #[serde(default)]
    audience: Option<String>,
    #[serde(default)]
    subject_token_type: Option<String>,
    #[serde(default)]
    token_url: Option<String>,
    #[serde(default)]
    credential_source: Option<ExternalAccountCredentialSourceFile>,
    #[serde(default)]
    service_account_impersonation_url: Option<String>,
    #[serde(default)]
    quota_project_id: Option<String>,
    #[serde(default)]
    project_id: Option<String>,
    #[serde(default)]
    token_info_url: Option<String>,
    #[serde(default)]
    client_id: Option<String>,
    #[serde(default)]
    client_secret: Option<String>,
    #[serde(default)]
    universe_domain: Option<String>,
}

#[derive(Deserialize)]
pub(super) struct AdcCredentialFile {
    #[serde(rename = "type", default)]
    pub(super) cred_type: String,
    #[serde(default)]
    client_id: Option<String>,
    #[serde(default)]
    client_secret: Option<String>,
    #[serde(default)]
    refresh_token: Option<String>,
    #[serde(default)]
    client_email: Option<String>,
    #[serde(default)]
    private_key: Option<String>,
    #[serde(default)]
    project_id: Option<String>,
    #[serde(default)]
    quota_project_id: Option<String>,
    #[serde(default)]
    token_uri: Option<String>,
    #[serde(default)]
    source_credentials: Option<serde_json::Value>,
    #[serde(default)]
    service_account_impersonation_url: Option<String>,
    #[serde(default)]
    delegates: Option<Vec<String>>,
    #[serde(default)]
    lifetime: Option<String>,
    #[serde(default)]
    universe_domain: Option<String>,
}

pub fn discover_adc_file_path(explicit_path: Option<&str>, allow_ambient: bool) -> Option<PathBuf> {
    if let Some(explicit) = explicit_path {
        let trimmed = explicit.trim();
        if !trimmed.is_empty() {
            let p = Path::new(trimmed);
            if p.is_file() {
                return Some(p.to_path_buf());
            }
        }
    }
    if !allow_ambient {
        return None;
    }
    if let Ok(env_p) = std::env::var("GOOGLE_APPLICATION_CREDENTIALS") {
        let trimmed = env_p.trim();
        if !trimmed.is_empty() && Path::new(trimmed).is_file() {
            return Some(PathBuf::from(trimmed));
        }
    }
    if let Ok(cfg_dir) = std::env::var("CLOUDSDK_CONFIG") {
        let trimmed = cfg_dir.trim();
        if !trimmed.is_empty() {
            let p = Path::new(trimmed).join("application_default_credentials.json");
            if p.is_file() {
                return Some(p);
            }
        }
    }
    if let Ok(home) = std::env::var("HOME") {
        let trimmed = home.trim();
        if !trimmed.is_empty() {
            let p = Path::new(trimmed)
                .join(".config")
                .join("gcloud")
                .join("application_default_credentials.json");
            if p.is_file() {
                return Some(p);
            }
        }
    }
    if let Ok(appdata) = std::env::var("APPDATA") {
        let trimmed = appdata.trim();
        if !trimmed.is_empty() {
            let p = Path::new(trimmed)
                .join("gcloud")
                .join("application_default_credentials.json");
            if p.is_file() {
                return Some(p);
            }
        }
    }
    None
}

pub fn parse_service_account_key_json(
    raw_json: &str,
    quota_project_override: Option<&str>,
    token_uri_override: Option<&str>,
) -> Option<ServiceAccountKey> {
    let parsed: AdcCredentialFile = serde_json::from_str(raw_json).ok()?;
    if parsed.cred_type != "service_account" {
        return None;
    }
    let client_email = parsed
        .client_email
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())?;
    let private_key_pem = parsed
        .private_key
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())?;
    let token_uri = token_uri_override
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .or_else(|| parsed.token_uri.filter(|s| !s.trim().is_empty()))
        .unwrap_or_else(|| DEFAULT_OAUTH_TOKEN_URI.to_string());
    let project_id = parsed.project_id.filter(|s| !s.trim().is_empty());
    let quota_project_id = quota_project_override
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .or_else(|| parsed.quota_project_id.filter(|s| !s.trim().is_empty()));

    Some(ServiceAccountKey {
        client_email,
        private_key_pem,
        token_uri,
        project_id,
        quota_project_id,
    })
}

fn validate_https_or_loopback_url(raw: &str, field_name: &str) -> Result<String, String> {
    let validated = validate_http_url(raw, field_name)?;
    let parsed = url::Url::parse(&validated)
        .map_err(|e| format!("invalid external_account {field_name} '{validated}': {e}"))?;
    if parsed.scheme() != "https" && !url_host_is_loopback(&parsed) {
        return Err(format!(
            "external_account {field_name} requires https for non-loopback host '{}'",
            parsed.host_str().unwrap_or_default()
        ));
    }
    Ok(validated)
}

fn is_supported_aws_environment_id(env_id: &str) -> bool {
    let Some(suffix) = env_id.strip_prefix("aws") else {
        return false;
    };
    let mut bytes = suffix.bytes();
    let Some(first) = bytes.next() else {
        return false;
    };
    matches!(first, b'1'..=b'9') && bytes.all(|b| b.is_ascii_digit())
}

fn validate_der_cert_base64(b64: &str, path: &Path) -> Result<(), String> {
    if b64.is_empty() || !b64.len().is_multiple_of(4) {
        return Err(format!(
            "invalid base64 certificate block in external_account PEM '{}'",
            path.display()
        ));
    }
    let bytes = b64.as_bytes();
    let pad_start = bytes.iter().position(|&b| b == b'=').unwrap_or(bytes.len());
    if bytes.len() - pad_start > 2 {
        return Err(format!(
            "invalid base64 padding in external_account PEM '{}'",
            path.display()
        ));
    }
    for (idx, &b) in bytes.iter().enumerate() {
        if idx >= pad_start {
            if b != b'=' {
                return Err(format!(
                    "invalid base64 padding in external_account PEM '{}'",
                    path.display()
                ));
            }
        } else if !matches!(b, b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'+' | b'/') {
            return Err(format!(
                "invalid base64 character in external_account PEM '{}'",
                path.display()
            ));
        }
    }
    let b64_val = |b: u8| -> u8 {
        match b {
            b'A'..=b'Z' => b - b'A',
            b'a'..=b'z' => b - b'a' + 26,
            b'0'..=b'9' => b - b'0' + 52,
            b'+' => 62,
            b'/' => 63,
            _ => 0,
        }
    };
    let first_byte = (b64_val(bytes[0]) << 2) | (b64_val(bytes[1]) >> 4);
    if first_byte != 0x30 {
        return Err(format!(
            "external_account PEM '{}' certificate block is not an ASN.1 DER X.509 certificate",
            path.display()
        ));
    }
    Ok(())
}

pub(super) fn extract_pem_certificates_base64(
    pem: &str,
    path: &Path,
) -> Result<Vec<String>, String> {
    let mut certs = Vec::new();
    let mut in_cert_block = false;
    let mut current_b64 = String::new();
    for line in pem.lines() {
        let trimmed = line.trim();
        if trimmed == "-----BEGIN CERTIFICATE-----" {
            if in_cert_block {
                return Err(format!(
                    "malformed external_account PEM '{}': nested BEGIN CERTIFICATE",
                    path.display()
                ));
            }
            in_cert_block = true;
            current_b64.clear();
        } else if trimmed == "-----END CERTIFICATE-----" {
            if !in_cert_block {
                return Err(format!(
                    "malformed external_account PEM '{}': unexpected END CERTIFICATE",
                    path.display()
                ));
            }
            in_cert_block = false;
            validate_der_cert_base64(&current_b64, path)?;
            certs.push(std::mem::take(&mut current_b64));
        } else if in_cert_block {
            current_b64.push_str(trimmed);
        }
    }
    if in_cert_block {
        return Err(format!(
            "malformed external_account PEM '{}': unterminated CERTIFICATE block",
            path.display()
        ));
    }
    if certs.is_empty() {
        return Err(format!(
            "external_account PEM '{}' contains no CERTIFICATE blocks",
            path.display()
        ));
    }
    Ok(certs)
}

pub(super) struct LoadedCertificateMaterial {
    pub(super) identity: reqwest::Identity,
    pub(super) subject_token: String,
}

pub(super) fn load_certificate_material(
    cert_path: &Path,
    key_path: &Path,
    trust_chain_path: Option<&Path>,
) -> Result<LoadedCertificateMaterial, String> {
    let cert_pem = std::fs::read_to_string(cert_path).map_err(|e| {
        format!(
            "failed to read external_account certificate PEM '{}': {e}",
            cert_path.display()
        )
    })?;
    let mut cert_b64_chain = extract_pem_certificates_base64(&cert_pem, cert_path)?;

    let key_pem = std::fs::read_to_string(key_path).map_err(|e| {
        format!(
            "failed to read external_account private key PEM '{}': {e}",
            key_path.display()
        )
    })?;
    if key_pem.trim().is_empty() {
        return Err(format!(
            "external_account private key PEM '{}' is empty",
            key_path.display()
        ));
    }

    let mut combined_identity_pem = String::with_capacity(cert_pem.len() + key_pem.len() + 256);
    combined_identity_pem.push_str(&cert_pem);
    if !combined_identity_pem.ends_with('\n') {
        combined_identity_pem.push('\n');
    }

    if let Some(tc_path) = trust_chain_path {
        let tc_pem = std::fs::read_to_string(tc_path).map_err(|e| {
            format!(
                "failed to read external_account trust_chain_path '{}': {e}",
                tc_path.display()
            )
        })?;
        let tc_b64_certs = extract_pem_certificates_base64(&tc_pem, tc_path)?;
        for cert_b64 in tc_b64_certs {
            if !cert_b64_chain.contains(&cert_b64) {
                cert_b64_chain.push(cert_b64);
            }
        }
        combined_identity_pem.push_str(&tc_pem);
        if !combined_identity_pem.ends_with('\n') {
            combined_identity_pem.push('\n');
        }
    }

    combined_identity_pem.push_str(&key_pem);
    let identity = reqwest::Identity::from_pem(combined_identity_pem.as_bytes()).map_err(|e| {
        format!(
            "invalid external_account mTLS certificate/key PEM ('{}', '{}'): {e}",
            cert_path.display(),
            key_path.display()
        )
    })?;
    let subject_token = serde_json::to_string(&cert_b64_chain)
        .map_err(|e| format!("failed to serialize external_account X.509 subject_token: {e}"))?;
    Ok(LoadedCertificateMaterial {
        identity,
        subject_token,
    })
}

fn resolve_certificate_config_path(cert_src: &CertificateSourceFile) -> Result<PathBuf, String> {
    let explicit_location = cert_src
        .certificate_config_location
        .as_deref()
        .map(str::trim);
    let use_default = cert_src.use_default_certificate_config.unwrap_or(false);

    if let Some(loc) = explicit_location {
        if use_default {
            return Err(
                "external_account credential_source.certificate cannot specify both certificate_config_location and use_default_certificate_config=true"
                    .to_string(),
            );
        }
        if loc.is_empty() {
            return Err(
                "external_account credential_source.certificate.certificate_config_location must not be empty"
                    .to_string(),
            );
        }
        return Ok(PathBuf::from(loc));
    }

    if !use_default {
        return Err(
            "external_account credential_source.certificate requires certificate_config_location or use_default_certificate_config=true"
                .to_string(),
        );
    }

    if let Ok(env_path) = std::env::var("GOOGLE_API_CERTIFICATE_CONFIG") {
        let trimmed = env_path.trim();
        if !trimmed.is_empty() {
            return Ok(PathBuf::from(trimmed));
        }
    }
    if let Ok(cfg_dir) = std::env::var("CLOUDSDK_CONFIG") {
        let trimmed = cfg_dir.trim();
        if !trimmed.is_empty() {
            let candidate = Path::new(trimmed).join("certificate_config.json");
            if candidate.is_file() {
                return Ok(candidate);
            }
        }
    }
    if let Ok(home) = std::env::var("HOME") {
        let trimmed = home.trim();
        if !trimmed.is_empty() {
            let candidate = Path::new(trimmed)
                .join(".config")
                .join("gcloud")
                .join("certificate_config.json");
            if candidate.is_file() {
                return Ok(candidate);
            }
        }
    }
    if let Ok(appdata) = std::env::var("APPDATA") {
        let trimmed = appdata.trim();
        if !trimmed.is_empty() {
            let candidate = Path::new(trimmed)
                .join("gcloud")
                .join("certificate_config.json");
            if candidate.is_file() {
                return Ok(candidate);
            }
        }
    }
    Err(
        "external_account credential_source.certificate default certificate_config.json not found"
            .to_string(),
    )
}

fn parse_certificate_credential_source(
    cert_src: &CertificateSourceFile,
) -> Result<ExternalSubjectTokenSource, String> {
    let cfg_path = resolve_certificate_config_path(cert_src)?;
    let raw_cfg = std::fs::read_to_string(&cfg_path).map_err(|e| {
        format!(
            "failed to read external_account certificate_config.json '{}': {e}",
            cfg_path.display()
        )
    })?;
    let parsed_cfg: CertificateConfigFile = serde_json::from_str(&raw_cfg).map_err(|e| {
        format!(
            "invalid external_account certificate_config.json '{}': {e}",
            cfg_path.display()
        )
    })?;
    let workload = parsed_cfg
        .cert_configs
        .and_then(|c| c.workload)
        .ok_or_else(|| {
            format!(
                "external_account certificate_config.json '{}' requires cert_configs.workload",
                cfg_path.display()
            )
        })?;
    let cert_path_str = workload
        .cert_path
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            format!(
                "external_account certificate_config.json '{}' cert_configs.workload requires non-empty cert_path",
                cfg_path.display()
            )
        })?;
    let key_path_str = workload
        .key_path
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| {
            format!(
                "external_account certificate_config.json '{}' cert_configs.workload requires non-empty key_path",
                cfg_path.display()
            )
        })?;

    let trust_chain_path = match cert_src.trust_chain_path.as_deref() {
        Some(raw) => {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                return Err(
                    "external_account credential_source.certificate.trust_chain_path must not be empty"
                        .to_string(),
                );
            }
            Some(PathBuf::from(trimmed))
        }
        None => None,
    };

    let cert_path = PathBuf::from(cert_path_str);
    let key_path = PathBuf::from(key_path_str);
    let material = load_certificate_material(&cert_path, &key_path, trust_chain_path.as_deref())?;
    reqwest::Client::builder()
        .identity(material.identity)
        .build()
        .map_err(|e| {
            format!(
                "invalid external_account mTLS certificate/key configuration ('{}', '{}'): {e}",
                cert_path.display(),
                key_path.display()
            )
        })?;

    Ok(ExternalSubjectTokenSource::Certificate {
        cert_path,
        key_path,
        trust_chain_path,
    })
}

fn validate_http_url(raw: &str, field_name: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(format!("external_account {field_name} must not be empty"));
    }
    let parsed = url::Url::parse(trimmed)
        .map_err(|e| format!("invalid external_account {field_name} '{trimmed}': {e}"))?;
    if !matches!(parsed.scheme(), "http" | "https") || parsed.host_str().is_none() {
        return Err(format!(
            "external_account {field_name} must be an http or https URL with a host: '{trimmed}'"
        ));
    }
    Ok(trimmed.to_string())
}

fn parse_external_credential_format(
    raw_format: Option<ExternalCredentialFormatFile>,
) -> Result<ExternalCredentialFormat, String> {
    let Some(fmt) = raw_format else {
        return Ok(ExternalCredentialFormat::Text);
    };
    let kind = fmt.format_type.trim().to_ascii_lowercase();
    match kind.as_str() {
        "" | "text" => Ok(ExternalCredentialFormat::Text),
        "json" => {
            let field_name = fmt
                .subject_token_field_name
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    "external_account credential_source.format 'json' requires a non-empty subject_token_field_name".to_string()
                })?;
            Ok(ExternalCredentialFormat::Json {
                subject_token_field_name: field_name,
            })
        }
        other => Err(format!(
            "unsupported external_account credential_source.format.type '{other}'"
        )),
    }
}

pub fn parse_external_account_json(
    raw_json: &str,
    quota_project_override: Option<&str>,
    token_uri_override: Option<&str>,
    universe_domain_override: Option<&str>,
    scopes: Vec<String>,
) -> Result<GcpAuthSource, String> {
    let parsed: ExternalAccountCredentialFile = serde_json::from_str(raw_json)
        .map_err(|e| format!("invalid external_account JSON: {e}"))?;
    if parsed.cred_type != "external_account" {
        return Err(format!(
            "expected credential type 'external_account', found '{}'",
            parsed.cred_type
        ));
    }

    if let Some(ref raw_ud) = parsed.universe_domain
        && raw_ud.trim().is_empty()
    {
        return Err("external_account universe_domain must not be empty".to_string());
    }
    let cred_universe_domain = parsed
        .universe_domain
        .as_deref()
        .map(str::trim)
        .unwrap_or(DEFAULT_UNIVERSE_DOMAIN);
    let expected_universe_domain = universe_domain_override
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .unwrap_or(DEFAULT_UNIVERSE_DOMAIN);
    if cred_universe_domain != expected_universe_domain {
        return Err(format!(
            "external_account universe_domain '{cred_universe_domain}' does not match configured universe_domain '{expected_universe_domain}'"
        ));
    }

    let audience = parsed
        .audience
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "external_account requires a non-empty audience".to_string())?;
    let subject_token_type = parsed
        .subject_token_type
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty())
        .ok_or_else(|| "external_account requires a non-empty subject_token_type".to_string())?;
    let raw_token_url = token_uri_override
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .or(parsed.token_url)
        .ok_or_else(|| "external_account requires a non-empty token_url".to_string())?;
    let token_url = validate_https_or_loopback_url(&raw_token_url, "token_url")?;

    let service_account_impersonation_url = match parsed.service_account_impersonation_url {
        Some(raw) => Some(validate_impersonation_url_raw(
            &raw,
            expected_universe_domain,
            None,
            "external_account service_account_impersonation_url",
        )?),
        None => None,
    };
    let token_info_url = match parsed.token_info_url {
        Some(raw) if !raw.trim().is_empty() => Some(validate_http_url(&raw, "token_info_url")?),
        _ => None,
    };
    let client_id = parsed
        .client_id
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let client_secret = parsed
        .client_secret
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());
    let quota_project_id = quota_project_override
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .or_else(|| parsed.quota_project_id.filter(|s| !s.trim().is_empty()));

    let project_id = parsed
        .project_id
        .map(|s| s.trim().to_string())
        .filter(|s| !s.is_empty());

    let cs = parsed
        .credential_source
        .ok_or_else(|| "external_account requires credential_source".to_string())?;
    if cs.executable.is_some() {
        return Err(
            "external_account executable credential_source is not supported for security reasons"
                .to_string(),
        );
    }

    let credential_source = if let Some(raw_env_id) = cs.environment_id {
        if cs.certificate.is_some() {
            return Err(
                "external_account credential_source cannot specify both environment_id and certificate"
                    .to_string(),
            );
        }
        let env_id = raw_env_id.trim().to_string();
        if !is_supported_aws_environment_id(&env_id) {
            return Err(format!(
                "unsupported external_account environment_id '{env_id}'"
            ));
        }
        let raw_regional_url = cs
            .regional_cred_verification_url
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .ok_or_else(|| {
                format!(
                    "external_account {env_id} credential_source requires regional_cred_verification_url"
                )
            })?;
        let probe_url = raw_regional_url.replace("{region}", "us-east-1");
        validate_http_url(
            &probe_url,
            "credential_source.regional_cred_verification_url",
        )?;
        let region_url = match cs.region_url {
            Some(raw) if !raw.trim().is_empty() => {
                Some(validate_http_url(&raw, "credential_source.region_url")?)
            }
            _ => None,
        };
        let url = match cs.url {
            Some(raw) if !raw.trim().is_empty() => {
                Some(validate_http_url(&raw, "credential_source.url")?)
            }
            _ => None,
        };
        let imdsv2_session_token_url = match cs.imdsv2_session_token_url {
            Some(raw) if !raw.trim().is_empty() => Some(validate_http_url(
                &raw,
                "credential_source.imdsv2_session_token_url",
            )?),
            _ => None,
        };
        ExternalSubjectTokenSource::Aws {
            environment_id: env_id,
            region_url,
            url,
            regional_cred_verification_url: raw_regional_url,
            imdsv2_session_token_url,
        }
    } else if let Some(raw_file) = cs.file {
        if cs.certificate.is_some() {
            return Err(
                "external_account credential_source cannot specify both file and certificate"
                    .to_string(),
            );
        }
        if cs.url.is_some() {
            return Err(
                "external_account credential_source cannot specify both file and url".to_string(),
            );
        }
        let trimmed = raw_file.trim();
        if trimmed.is_empty() {
            return Err("external_account credential_source.file must not be empty".to_string());
        }
        let format = parse_external_credential_format(cs.format)?;
        ExternalSubjectTokenSource::File {
            path: PathBuf::from(trimmed),
            format,
        }
    } else if let Some(raw_url) = cs.url {
        if cs.certificate.is_some() {
            return Err(
                "external_account credential_source cannot specify both url and certificate"
                    .to_string(),
            );
        }
        let url = validate_http_url(&raw_url, "credential_source.url")?;
        let format = parse_external_credential_format(cs.format)?;
        let mut headers = HashMap::new();
        if let Some(raw_headers) = cs.headers {
            for (k, v) in raw_headers {
                let key = k.trim();
                if key.is_empty() {
                    return Err(
                        "external_account credential_source.headers contains an empty header name"
                            .to_string(),
                    );
                }
                headers.insert(key.to_string(), v);
            }
        }
        ExternalSubjectTokenSource::Url {
            url,
            headers,
            format,
        }
    } else if let Some(cert_src) = cs.certificate {
        parse_certificate_credential_source(&cert_src)?
    } else {
        return Err(
            "external_account credential_source must specify file, url, certificate, or aws environment_id"
                .to_string(),
        );
    };

    Ok(GcpAuthSource::ExternalAccount {
        audience,
        subject_token_type,
        token_url,
        credential_source,
        service_account_impersonation_url,
        quota_project_id,
        project_id,
        scopes,
        token_info_url,
        client_id,
        client_secret,
    })
}

const MAX_ADC_IMPERSONATION_DEPTH: usize = 8;

fn percent_decode_path_segment(raw: &str) -> String {
    let bytes = raw.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut idx = 0;
    while idx < bytes.len() {
        if bytes[idx] == b'%'
            && idx + 2 < bytes.len()
            && let (Some(hi), Some(lo)) = (
                (bytes[idx + 1] as char).to_digit(16),
                (bytes[idx + 2] as char).to_digit(16),
            )
        {
            out.push(((hi << 4) | lo) as u8);
            idx += 3;
            continue;
        }
        out.push(bytes[idx]);
        idx += 1;
    }
    String::from_utf8(out).unwrap_or_else(|_| raw.to_string())
}

pub(super) fn extract_impersonation_url_sa_slice(raw_url: &str) -> Option<&str> {
    let parsed = url::Url::parse(raw_url.trim()).ok()?;
    let path = parsed.path();
    let marker = "/serviceAccounts/";
    let marker_pos = path.find(marker)?;
    let after = &path[marker_pos + marker.len()..];
    let raw_sa = after.split(':').next()?.trim();
    if raw_sa.is_empty() || raw_sa.contains('/') || raw_sa.contains('%') {
        return None;
    }
    let start = raw_url.find(raw_sa)?;
    Some(&raw_url[start..start + raw_sa.len()])
}

fn url_host_is_loopback(parsed: &url::Url) -> bool {
    match parsed.host() {
        Some(url::Host::Ipv4(ip)) => ip.is_loopback(),
        Some(url::Host::Ipv6(ip)) => ip.is_loopback(),
        Some(url::Host::Domain(domain)) => domain.eq_ignore_ascii_case("localhost"),
        None => false,
    }
}

fn same_origin(a: &url::Url, b: &url::Url) -> bool {
    a.scheme().eq_ignore_ascii_case(b.scheme())
        && a.host_str()
            .zip(b.host_str())
            .is_some_and(|(ha, hb)| ha.eq_ignore_ascii_case(hb))
        && a.port_or_known_default() == b.port_or_known_default()
}

fn validate_impersonation_url_origin(
    parsed: &url::Url,
    universe_domain: &str,
    explicit_iam_endpoint: Option<&str>,
    field_name: &str,
) -> Result<(), String> {
    if !matches!(parsed.scheme(), "http" | "https") || parsed.host_str().is_none() {
        return Err(format!(
            "{field_name} must be an http or https URL with a host: '{}'",
            parsed.as_str()
        ));
    }
    if !parsed.username().is_empty() || parsed.password().is_some() {
        return Err(format!("{field_name} must not include userinfo"));
    }
    if parsed.query().is_some() || parsed.fragment().is_some() {
        return Err(format!(
            "{field_name} must not include query parameters or a fragment"
        ));
    }
    let is_loopback = url_host_is_loopback(parsed);
    if parsed.scheme() != "https" && !is_loopback {
        return Err(format!(
            "{field_name} requires https for non-loopback host '{}'",
            parsed.host_str().unwrap_or_default()
        ));
    }
    if is_loopback {
        return Ok(());
    }
    let expected_host = format!("iamcredentials.{universe_domain}");
    let matches_universe = parsed
        .host_str()
        .is_some_and(|h| h.eq_ignore_ascii_case(&expected_host))
        && parsed.port_or_known_default() == Some(443);
    if matches_universe {
        return Ok(());
    }
    if let Some(ep) = explicit_iam_endpoint
        && let Ok(ep_url) = url::Url::parse(ep.trim())
        && same_origin(parsed, &ep_url)
    {
        return Ok(());
    }
    Err(format!(
        "{field_name} host '{}' is not '{expected_host}' and does not match an explicit iam_endpoint override",
        parsed.host_str().unwrap_or_default()
    ))
}

fn validate_impersonation_url_raw(
    raw: &str,
    universe_domain: &str,
    explicit_iam_endpoint: Option<&str>,
    field_name: &str,
) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(format!("{field_name} must not be empty"));
    }
    let parsed =
        url::Url::parse(trimmed).map_err(|e| format!("invalid {field_name} '{trimmed}': {e}"))?;
    validate_impersonation_url_origin(&parsed, universe_domain, explicit_iam_endpoint, field_name)?;
    Ok(trimmed.to_string())
}

pub(super) fn check_not_self_impersonation(
    base: &GcpAuthSource,
    target_sa: &str,
) -> Result<(), String> {
    if let GcpAuthSource::ServiceAccount { key, .. } = base
        && key.client_email.eq_ignore_ascii_case(target_sa.trim())
    {
        return Err(format!(
            "service account '{}' cannot impersonate itself",
            key.client_email
        ));
    }
    Ok(())
}

pub(crate) fn parse_impersonation_url_for_universe(
    raw: &str,
    universe_domain: &str,
    explicit_iam_endpoint: Option<&str>,
) -> Result<(String, String), String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(
            "impersonated_service_account service_account_impersonation_url must not be empty"
                .to_string(),
        );
    }
    let parsed = url::Url::parse(trimmed).map_err(|e| {
        format!(
            "invalid impersonated_service_account service_account_impersonation_url '{trimmed}': {e}"
        )
    })?;
    validate_impersonation_url_origin(
        &parsed,
        universe_domain,
        explicit_iam_endpoint,
        "impersonated_service_account service_account_impersonation_url",
    )?;
    let path = parsed.path();
    let marker = "/serviceAccounts/";
    let marker_pos = path.find(marker).ok_or_else(|| {
        format!(
            "impersonated_service_account service_account_impersonation_url missing '/serviceAccounts/<email>:generateAccessToken': '{trimmed}'"
        )
    })?;
    let after_marker = &path[marker_pos + marker.len()..];
    let raw_sa = after_marker
        .strip_suffix(":generateAccessToken")
        .ok_or_else(|| {
            format!(
                "impersonated_service_account service_account_impersonation_url must end with ':generateAccessToken': '{trimmed}'"
            )
        })?;
    let decoded_sa = percent_decode_path_segment(raw_sa);
    let target_sa = decoded_sa.trim();
    if target_sa.is_empty() || target_sa.contains('/') || target_sa.chars().any(char::is_whitespace)
    {
        return Err(format!(
            "impersonated_service_account service_account_impersonation_url contains invalid target service account: '{trimmed}'"
        ));
    }
    let host = parsed.host_str().unwrap_or_default();
    let origin = match parsed.port() {
        Some(port) => format!("{}://{host}:{port}", parsed.scheme()),
        None => format!("{}://{host}", parsed.scheme()),
    };
    let prefix = if let Some(v1_pos) = path.find("/v1/") {
        path[..v1_pos].trim_end_matches('/')
    } else if let Some(projects_pos) = path.find("/projects/") {
        path[..projects_pos].trim_end_matches('/')
    } else {
        ""
    };
    let iam_endpoint = if prefix.is_empty() {
        origin
    } else {
        format!("{origin}{prefix}")
    };
    Ok((iam_endpoint, target_sa.to_string()))
}

fn normalize_delegate(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.chars().any(|c| c.is_whitespace() || c.is_control()) {
        return Err(format!(
            "invalid impersonation delegate '{raw}': must be a non-empty service account email or resource name"
        ));
    }
    if let Some(rest) = trimmed.strip_prefix("projects/") {
        if let Some((_, account)) = rest.split_once("/serviceAccounts/")
            && is_service_account_identifier(account)
        {
            return Ok(trimmed.to_string());
        }
        return Err(format!(
            "invalid impersonation delegate resource '{trimmed}': expected 'projects/-/serviceAccounts/<email or unique id>'"
        ));
    }
    if trimmed.contains('/') {
        return Err(format!(
            "invalid impersonation delegate '{trimmed}': unexpected '/' in service account email"
        ));
    }
    if !is_service_account_identifier(trimmed) {
        return Err(format!(
            "invalid impersonation delegate '{trimmed}': expected a service account email or numeric unique id"
        ));
    }
    Ok(format!("projects/-/serviceAccounts/{trimmed}"))
}

/// Whether `account` is a service account email (`name@domain`) or a numeric unique id.
fn is_service_account_identifier(account: &str) -> bool {
    if account.is_empty() || account.contains('/') {
        return false;
    }
    if account.bytes().all(|b| b.is_ascii_digit()) {
        return true;
    }
    matches!(
        account.split_once('@'),
        Some((local, domain)) if !local.is_empty() && !domain.is_empty() && !domain.contains('@')
    )
}

/// Reject a delegation chain that lists the impersonation target as one of its own delegates.
pub(super) fn check_delegates_exclude_target(
    delegates: &[String],
    target_sa: &str,
) -> Result<(), String> {
    let target = target_sa.trim();
    for delegate in delegates {
        let account = delegate
            .rsplit_once("/serviceAccounts/")
            .map_or(delegate.as_str(), |(_, account)| account);
        if account.eq_ignore_ascii_case(target) {
            return Err(format!(
                "impersonation delegates must not include the target service account '{target}'"
            ));
        }
    }
    Ok(())
}

fn normalize_delegates(raw: Option<Vec<String>>) -> Result<Vec<String>, String> {
    let Some(entries) = raw else {
        return Ok(Vec::new());
    };
    let mut normalized = Vec::with_capacity(entries.len());
    for entry in entries {
        let item = normalize_delegate(&entry)?;
        if !normalized.contains(&item) {
            normalized.push(item);
        }
    }
    Ok(normalized)
}

pub(super) fn parse_delegates_option(
    opts: &HashMap<String, String>,
) -> Result<Vec<String>, String> {
    let Some(raw) = opts.get("delegates") else {
        return Ok(Vec::new());
    };
    let items: Vec<String> = raw
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect();
    normalize_delegates(Some(items))
}

pub(super) struct ParsedAdcSource {
    pub(super) source: GcpAuthSource,
    pub(super) project_id: Option<String>,
}

pub(super) fn parse_adc_source_value(
    value: &serde_json::Value,
    depth: usize,
    quota_project_override: Option<&str>,
    token_uri_override: Option<&str>,
    universe_domain_override: Option<&str>,
    explicit_iam_endpoint: Option<&str>,
    scopes: &[String],
) -> Result<ParsedAdcSource, String> {
    if depth > MAX_ADC_IMPERSONATION_DEPTH {
        return Err(format!(
            "impersonated_service_account source_credentials nesting exceeds maximum depth of {MAX_ADC_IMPERSONATION_DEPTH}"
        ));
    }
    if !value.is_object() {
        return Err("invalid ADC credentials JSON: expected a JSON object".to_string());
    }
    let parsed: AdcCredentialFile = serde_json::from_value(value.clone())
        .map_err(|e| format!("invalid ADC credentials JSON: {e}"))?;
    match parsed.cred_type.as_str() {
        "service_account" => {
            let raw = serde_json::to_string(value)
                .map_err(|e| format!("failed to serialize service_account ADC JSON: {e}"))?;
            let sa_key =
                parse_service_account_key_json(&raw, quota_project_override, token_uri_override)
                    .ok_or_else(|| {
                        "service_account ADC JSON missing client_email or private_key".to_string()
                    })?;
            let project_id = sa_key.project_id.clone();
            Ok(ParsedAdcSource {
                source: GcpAuthSource::ServiceAccount {
                    key: sa_key,
                    scopes: scopes.to_vec(),
                },
                project_id,
            })
        }
        "authorized_user" => {
            let (Some(cid), Some(csec), Some(rtok)) = (
                parsed
                    .client_id
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty()),
                parsed
                    .client_secret
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty()),
                parsed
                    .refresh_token
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty()),
            ) else {
                return Err(
                    "authorized_user ADC JSON missing client_id, client_secret, or refresh_token"
                        .to_string(),
                );
            };
            let project_id = parsed
                .project_id
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty());
            let quota_project_id = quota_project_override
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .or_else(|| {
                    parsed
                        .quota_project_id
                        .map(|s| s.trim().to_string())
                        .filter(|s| !s.is_empty())
                });
            let token_uri = token_uri_override
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .or_else(|| {
                    parsed
                        .token_uri
                        .map(|s| s.trim().to_string())
                        .filter(|s| !s.is_empty())
                })
                .unwrap_or_else(|| DEFAULT_OAUTH_TOKEN_URI.to_string());
            Ok(ParsedAdcSource {
                source: GcpAuthSource::AuthorizedUser {
                    client_id: cid,
                    client_secret: csec,
                    refresh_token: rtok,
                    quota_project_id,
                    token_uri,
                },
                project_id,
            })
        }
        "external_account" => {
            let raw = serde_json::to_string(value)
                .map_err(|e| format!("failed to serialize external_account ADC JSON: {e}"))?;
            let source = parse_external_account_json(
                &raw,
                quota_project_override,
                token_uri_override,
                universe_domain_override,
                scopes.to_vec(),
            )?;
            let project_id = match &source {
                GcpAuthSource::ExternalAccount { project_id, .. } => project_id.clone(),
                _ => None,
            };
            Ok(ParsedAdcSource { source, project_id })
        }
        "impersonated_service_account" => {
            if let Some(ref raw_ud) = parsed.universe_domain
                && raw_ud.trim().is_empty()
            {
                return Err(
                    "impersonated_service_account universe_domain must not be empty".to_string(),
                );
            }
            let cred_universe_domain = parsed
                .universe_domain
                .as_deref()
                .map(str::trim)
                .unwrap_or(DEFAULT_UNIVERSE_DOMAIN);
            let expected_universe_domain = universe_domain_override
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .unwrap_or(DEFAULT_UNIVERSE_DOMAIN);
            if cred_universe_domain != expected_universe_domain {
                return Err(format!(
                    "impersonated_service_account universe_domain '{cred_universe_domain}' does not match configured universe_domain '{expected_universe_domain}'"
                ));
            }
            if let Some(ref raw_lifetime) = parsed.lifetime
                && raw_lifetime.trim().is_empty()
            {
                return Err("impersonated_service_account lifetime must not be empty".to_string());
            }
            let raw_url = parsed
                .service_account_impersonation_url
                .as_deref()
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    "impersonated_service_account ADC JSON requires service_account_impersonation_url"
                        .to_string()
                })?;
            let (iam_endpoint, target_service_account) = parse_impersonation_url_for_universe(
                raw_url,
                expected_universe_domain,
                explicit_iam_endpoint,
            )?;
            let source_value = parsed.source_credentials.ok_or_else(|| {
                "impersonated_service_account ADC JSON requires source_credentials".to_string()
            })?;
            let inner = parse_adc_source_value(
                &source_value,
                depth + 1,
                None,
                token_uri_override,
                universe_domain_override,
                explicit_iam_endpoint,
                scopes,
            )?;
            check_not_self_impersonation(&inner.source, &target_service_account)?;
            let delegates = normalize_delegates(parsed.delegates)?;
            check_delegates_exclude_target(&delegates, &target_service_account)?;
            let quota_project_id = quota_project_override
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .or_else(|| {
                    parsed
                        .quota_project_id
                        .map(|s| s.trim().to_string())
                        .filter(|s| !s.is_empty())
                });
            let project_id = parsed
                .project_id
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .or(inner.project_id);
            Ok(ParsedAdcSource {
                source: GcpAuthSource::ImpersonatedServiceAccount {
                    base: Box::new(inner.source),
                    target_service_account,
                    iam_endpoint,
                    impersonation_url: Some(raw_url.to_string()),
                    scopes: scopes.to_vec(),
                    delegates,
                    quota_project_id,
                    project_id: project_id.clone(),
                },
                project_id,
            })
        }
        other => Err(format!("unsupported ADC credential type '{other}'")),
    }
}

pub(super) fn extract_subject_token(
    raw: &str,
    format: &ExternalCredentialFormat,
) -> Result<String, String> {
    match format {
        ExternalCredentialFormat::Text => {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                return Err("external_account subject token payload is empty".to_string());
            }
            Ok(trimmed.to_string())
        }
        ExternalCredentialFormat::Json {
            subject_token_field_name,
        } => {
            let parsed: serde_json::Value = serde_json::from_str(raw)
                .map_err(|e| format!("invalid external_account JSON subject token payload: {e}"))?;
            let token = parsed
                .get(subject_token_field_name)
                .and_then(|v| v.as_str())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| {
                    format!(
                        "external_account JSON subject token missing non-empty string field '{subject_token_field_name}'"
                    )
                })?;
            Ok(token.to_string())
        }
    }
}

pub(crate) fn normalize_gcp_options(raw_opts: &HashMap<String, String>) -> HashMap<String, String> {
    let mut opts = HashMap::with_capacity(raw_opts.len());
    for (k, v) in raw_opts {
        let normalized = k
            .strip_prefix("google_")
            .or_else(|| k.strip_prefix("gcs_"))
            .unwrap_or(k.as_str());
        opts.insert(normalized.to_string(), v.clone());
    }
    opts
}

pub(super) fn parse_scopes_option(opts: &HashMap<String, String>) -> Option<Vec<String>> {
    let raw = opts.get("scopes")?;
    let parsed: Vec<String> = raw
        .split(|c: char| c == ',' || c.is_whitespace())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
        .collect();
    if parsed.is_empty() {
        None
    } else {
        Some(parsed)
    }
}

pub fn discover_ambient_quota_project(allow_ambient: bool) -> Option<String> {
    if !allow_ambient {
        return None;
    }
    for env_key in [
        "GOOGLE_CLOUD_QUOTA_PROJECT",
        "CLOUDSDK_BILLING_QUOTA_PROJECT",
    ] {
        if let Ok(val) = std::env::var(env_key) {
            let trimmed = val.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_string());
            }
        }
    }
    let config_dir = std::env::var("CLOUDSDK_CONFIG")
        .ok()
        .map(PathBuf::from)
        .or_else(|| {
            std::env::var("HOME")
                .ok()
                .map(|h| Path::new(h.trim()).join(".config").join("gcloud"))
        })?;
    let default_cfg = config_dir.join("configurations").join("config_default");
    let raw = std::fs::read_to_string(default_cfg).ok()?;
    for line in raw.lines() {
        let trimmed = line.trim();
        if let Some(rest) = trimmed.strip_prefix("quota_project") {
            let val = rest.trim_start().strip_prefix('=')?.trim();
            if !val.is_empty() {
                return Some(val.to_string());
            }
        }
    }
    None
}

pub fn discover_ambient_impersonated_service_account(allow_ambient: bool) -> Option<String> {
    if !allow_ambient {
        return None;
    }
    for env_key in [
        "GOOGLE_IMPERSONATE_SERVICE_ACCOUNT",
        "CLOUDSDK_AUTH_IMPERSONATE_SERVICE_ACCOUNT",
    ] {
        if let Ok(val) = std::env::var(env_key) {
            let trimmed = val.trim();
            if !trimmed.is_empty() {
                return Some(trimmed.to_string());
            }
        }
    }
    None
}

pub fn extract_adc_service_account_key(
    raw_opts: &HashMap<String, String>,
    allow_ambient: bool,
) -> Option<ServiceAccountKey> {
    let opts = normalize_gcp_options(raw_opts);
    if opts
        .get("target_service_account")
        .is_some_and(|v| !v.trim().is_empty())
    {
        return None;
    }
    let quota_override = opts.get("quota_project_id").map(String::as_str);
    let token_uri_override = opts.get("token_uri").map(String::as_str);

    if let Some(inline_json) = opts.get("service_account_key")
        && let Some(key) =
            parse_service_account_key_json(inline_json, quota_override, token_uri_override)
    {
        return Some(key);
    }

    if let Some(sa_path_or_json) = opts
        .get("service_account_path")
        .or_else(|| opts.get("service_account"))
    {
        let trimmed = sa_path_or_json.trim();
        if trimmed.starts_with('{') {
            if let Some(key) =
                parse_service_account_key_json(trimmed, quota_override, token_uri_override)
            {
                return Some(key);
            }
        } else if let Ok(raw) = std::fs::read_to_string(trimmed)
            && let Some(key) =
                parse_service_account_key_json(&raw, quota_override, token_uri_override)
        {
            return Some(key);
        }
    }

    let effective_ambient = allow_ambient
        && opts
            .get("allow_ambient_adc")
            .is_none_or(|v| v != "false" && v != "0");
    let explicit_adc = opts
        .get("application_credentials_path")
        .or_else(|| opts.get("application_credentials"))
        .map(String::as_str);
    let adc_path = discover_adc_file_path(explicit_adc, effective_ambient)?;
    let raw = std::fs::read_to_string(adc_path).ok()?;
    parse_service_account_key_json(&raw, quota_override, token_uri_override)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::gcp_auth::GcpTokenCache;

    #[test]
    fn impersonation_url_validates_origin_scheme_userinfo_and_self_impersonation() {
        let base_sa = serde_json::json!({
            "type": "service_account",
            "client_email": "src@proj.iam.gserviceaccount.com",
            "private_key": "-----BEGIN PRIVATE KEY-----\ntest\n-----END PRIVATE KEY-----",
            "token_uri": "https://oauth2.googleapis.com/token"
        });
        let write_temp_json = |payload: String| {
            let mut file = tempfile::NamedTempFile::new().expect("temp adc file");
            std::io::Write::write_all(&mut file, payload.as_bytes()).expect("write adc");
            file
        };
        let make_adc = |url: &str| {
            serde_json::json!({
                "type": "impersonated_service_account",
                "service_account_impersonation_url": url,
                "source_credentials": base_sa,
            })
            .to_string()
        };

        for bad_url in [
            "https://evil.example/v1/projects/-/serviceAccounts/target@proj.iam.gserviceaccount.com:generateAccessToken",
            "http://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/target@proj.iam.gserviceaccount.com:generateAccessToken",
            "https://iamcredentials.googleapis.com@evil.example/v1/projects/-/serviceAccounts/target@proj.iam.gserviceaccount.com:generateAccessToken",
            "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/target@proj.iam.gserviceaccount.com:generateAccessToken?foo=1",
            "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/target@proj.iam.gserviceaccount.com:generateAccessToken#frag",
            "https://169.254.169.254/v1/projects/-/serviceAccounts/target@proj.iam.gserviceaccount.com:generateAccessToken",
        ] {
            let adc_file = write_temp_json(make_adc(bad_url));
            let mut opts = HashMap::new();
            opts.insert(
                "application_credentials".to_string(),
                adc_file.path().to_string_lossy().into_owned(),
            );
            opts.insert("use_metadata_server".to_string(), "false".to_string());
            let err = GcpTokenCache::from_options_result(
                &opts,
                &["https://www.googleapis.com/auth/devstorage.read_write"],
            )
            .expect_err("expected rejection for untrusted impersonation URL");
            assert!(
                !err.is_empty(),
                "expected descriptive rejection for {bad_url}"
            );
        }

        // Self-impersonation via ADC file must be rejected.
        let self_adc_file = write_temp_json(make_adc(
            "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/src@proj.iam.gserviceaccount.com:generateAccessToken",
        ));
        let mut self_adc_opts = HashMap::new();
        self_adc_opts.insert(
            "application_credentials".to_string(),
            self_adc_file.path().to_string_lossy().into_owned(),
        );
        self_adc_opts.insert("use_metadata_server".to_string(), "false".to_string());
        let self_err = GcpTokenCache::from_options_result(
            &self_adc_opts,
            &["https://www.googleapis.com/auth/devstorage.read_write"],
        )
        .expect_err("self-impersonation ADC must fail");
        assert!(self_err.contains("cannot impersonate itself"));

        // Self-impersonation via explicit target_service_account option must be rejected.
        let base_sa_file = write_temp_json(base_sa.to_string());
        let mut self_opt_opts = HashMap::new();
        self_opt_opts.insert(
            "application_credentials".to_string(),
            base_sa_file.path().to_string_lossy().into_owned(),
        );
        self_opt_opts.insert(
            "target_service_account".to_string(),
            "SRC@proj.iam.gserviceaccount.com".to_string(),
        );
        self_opt_opts.insert("use_metadata_server".to_string(), "false".to_string());
        let self_opt_err = GcpTokenCache::from_options_result(
            &self_opt_opts,
            &["https://www.googleapis.com/auth/devstorage.read_write"],
        )
        .expect_err("self-impersonation option must fail");
        assert!(self_opt_err.contains("cannot impersonate itself"));

        // Explicit iam_endpoint override must apply even when target_service_account is omitted.
        let override_adc_file = write_temp_json(make_adc(
            "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/target@proj.iam.gserviceaccount.com:generateAccessToken",
        ));
        let mut override_opts = HashMap::new();
        override_opts.insert(
            "application_credentials".to_string(),
            override_adc_file.path().to_string_lossy().into_owned(),
        );
        override_opts.insert(
            "iam_endpoint".to_string(),
            "https://private-iam.example:8443".to_string(),
        );
        override_opts.insert("use_metadata_server".to_string(), "false".to_string());
        let overridden = GcpTokenCache::from_options_result(
            &override_opts,
            &["https://www.googleapis.com/auth/devstorage.read_write"],
        )
        .expect("override iam_endpoint without target_service_account");
        match &overridden.source {
            GcpAuthSource::ImpersonatedServiceAccount {
                iam_endpoint,
                impersonation_url,
                ..
            } => {
                assert_eq!(iam_endpoint, "https://private-iam.example:8443");
                assert!(impersonation_url.is_none());
            }
            other => panic!("expected ImpersonatedServiceAccount, got {other:?}"),
        }
    }

    #[test]
    fn impersonation_delegates_require_account_identifiers_and_exclude_target() {
        for (raw, expected) in [
            (
                "hop@proj.iam.gserviceaccount.com",
                "projects/-/serviceAccounts/hop@proj.iam.gserviceaccount.com",
            ),
            (
                "projects/-/serviceAccounts/hop@proj.iam.gserviceaccount.com",
                "projects/-/serviceAccounts/hop@proj.iam.gserviceaccount.com",
            ),
            (
                "103456789012345678901",
                "projects/-/serviceAccounts/103456789012345678901",
            ),
        ] {
            assert_eq!(normalize_delegate(raw).as_deref(), Ok(expected));
        }
        for raw in [
            "not-a-valid-delegate",
            "@proj.iam.gserviceaccount.com",
            "hop@",
            "hop@a@b",
            "projects/-/serviceAccounts/not-a-valid-delegate",
            "projects/-/serviceAccounts/",
        ] {
            assert!(
                normalize_delegate(raw).is_err(),
                "expected rejection for delegate {raw}"
            );
        }

        let target_url = "https://iamcredentials.googleapis.com/v1/projects/-/serviceAccounts/target@proj.iam.gserviceaccount.com:generateAccessToken";
        let adc = |delegates: serde_json::Value| {
            serde_json::json!({
                "type": "impersonated_service_account",
                "service_account_impersonation_url": target_url,
                "delegates": delegates,
                "source_credentials": {
                    "type": "service_account",
                    "client_email": "src@proj.iam.gserviceaccount.com",
                    "private_key": "-----BEGIN PRIVATE KEY-----\ntest\n-----END PRIVATE KEY-----",
                    "token_uri": "https://oauth2.googleapis.com/token"
                },
            })
            .to_string()
        };
        let build = |payload: String, extra: &[(&str, &str)]| {
            let mut file = tempfile::NamedTempFile::new().expect("temp adc file");
            std::io::Write::write_all(&mut file, payload.as_bytes()).expect("write adc");
            let mut opts = HashMap::new();
            opts.insert(
                "application_credentials".to_string(),
                file.path().to_string_lossy().into_owned(),
            );
            opts.insert("use_metadata_server".to_string(), "false".to_string());
            for (key, value) in extra {
                opts.insert((*key).to_string(), (*value).to_string());
            }
            GcpTokenCache::from_options_result(
                &opts,
                &["https://www.googleapis.com/auth/devstorage.read_write"],
            )
            .map(|_| ())
        };

        let adc_self = build(
            adc(serde_json::json!([
                "projects/-/serviceAccounts/Target@proj.iam.gserviceaccount.com"
            ])),
            &[],
        )
        .expect_err("ADC delegates naming the target must fail");
        assert!(adc_self.contains("must not include the target service account"));

        let option_self = build(
            adc(serde_json::json!(["hop@proj.iam.gserviceaccount.com"])),
            &[("delegates", "target@proj.iam.gserviceaccount.com")],
        )
        .expect_err("option delegates naming the target must fail");
        assert!(option_self.contains("must not include the target service account"));

        let malformed = build(adc(serde_json::json!(["not-a-valid-delegate"])), &[])
            .expect_err("malformed ADC delegate must fail");
        assert!(malformed.contains("invalid impersonation delegate"));

        build(
            adc(serde_json::json!(["hop@proj.iam.gserviceaccount.com"])),
            &[],
        )
        .expect("a delegate distinct from the target is accepted");
    }
}
