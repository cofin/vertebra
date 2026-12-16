use std::collections::HashMap;
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, PoisonError, RwLock};
use std::time::{Duration, Instant};

use jsonwebtoken::{Algorithm, EncodingKey, Header, encode};
use serde::Serialize;

use super::source::{
    AdcCredentialFile, ParsedAdcSource, check_delegates_exclude_target,
    check_not_self_impersonation, extract_impersonation_url_sa_slice, normalize_gcp_options,
    parse_adc_source_value, parse_delegates_option, parse_scopes_option,
    source_uses_loopback_endpoint,
};
use super::{
    DEFAULT_GCP_SCOPES, DEFAULT_IAM_ENDPOINT, DEFAULT_OAUTH_TOKEN_URI, DEFAULT_REFRESH_SKEW_MS,
    GCLOUD_CLI_TIMEOUT, GcpAuthSource, GcpTokenSnapshot, ProxyPolicy, ServiceAccountKey,
    default_gcloud_binary, discover_adc_file_path, discover_ambient_impersonated_service_account,
    discover_ambient_quota_project, parse_external_account_json, parse_service_account_key_json,
};
use crate::util::unix_now_ms;

#[derive(Serialize)]
pub(super) struct ServiceAccountJwtClaims<'a> {
    pub(super) iss: &'a str,
    pub(super) sub: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) scope: Option<String>,
    pub(super) aud: &'a str,
    pub(super) iat: u64,
    pub(super) exp: u64,
}

struct CachedToken {
    snapshot: Arc<GcpTokenSnapshot>,
    monotonic_expires_at: Instant,
}

fn monotonic_deadline_from_unix(
    now_instant: Instant,
    now_unix_ms: u64,
    expires_at_unix_ms: u64,
) -> Instant {
    const MAX_MONOTONIC_TTL: Duration = Duration::from_secs(100 * 365 * 86_400);
    let remaining = Duration::from_millis(expires_at_unix_ms.saturating_sub(now_unix_ms));
    let bounded = remaining.min(MAX_MONOTONIC_TTL);
    now_instant.checked_add(bounded).unwrap_or(now_instant)
}

pub struct GcpTokenCache {
    pub(super) source: GcpAuthSource,
    refresh_skew_ms: u64,
    snapshot: RwLock<Option<CachedToken>>,
    refresh_lock: tokio::sync::Mutex<()>,
    generation: AtomicU64,
    pub(super) client: reqwest::Client,
    pub(super) metadata_client: reqwest::Client,
    pub(super) requested_scopes: Vec<String>,
    project_id: Option<String>,
}

impl std::fmt::Debug for GcpTokenCache {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("GcpTokenCache")
            .field("refresh_skew_ms", &self.refresh_skew_ms)
            .field("generation", &self.generation.load(Ordering::Acquire))
            .finish()
    }
}

impl GcpTokenCache {
    pub fn new(source: GcpAuthSource, refresh_skew_ms: u64) -> Self {
        Self::with_proxy_policy(source, refresh_skew_ms, ProxyPolicy::Environment)
    }

    pub fn with_proxy_policy(
        source: GcpAuthSource,
        refresh_skew_ms: u64,
        policy: ProxyPolicy,
    ) -> Self {
        let builder = reqwest::Client::builder().timeout(Duration::from_secs(5));
        let builder = match policy {
            ProxyPolicy::Environment if source_uses_loopback_endpoint(&source) => {
                builder.no_proxy()
            }
            ProxyPolicy::Environment => builder,
            ProxyPolicy::Direct => builder.no_proxy(),
            ProxyPolicy::Explicit(proxy) => builder.no_proxy().proxy(proxy),
        };
        let client = builder.build().unwrap_or_else(|_| reqwest::Client::new());
        let metadata_client = reqwest::Client::builder()
            .no_proxy()
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap_or_else(|_| reqwest::Client::new());
        Self {
            source,
            refresh_skew_ms,
            snapshot: RwLock::new(None),
            refresh_lock: tokio::sync::Mutex::new(()),
            generation: AtomicU64::new(0),
            client,
            metadata_client,
            requested_scopes: Vec::new(),
            project_id: None,
        }
    }

    pub fn with_requested_scopes(mut self, scopes: Vec<String>) -> Self {
        self.requested_scopes = scopes;
        self
    }

    fn with_project_id(mut self, project_id: Option<String>) -> Self {
        self.project_id = project_id;
        self
    }

    pub fn from_scoped_options(
        raw_opts: Option<&HashMap<String, String>>,
        default_scopes: &[String],
    ) -> Result<Arc<Self>, String> {
        let empty = HashMap::new();
        let raw = raw_opts.unwrap_or(&empty);
        let normalized = normalize_gcp_options(raw);
        let custom_scopes = parse_scopes_option(&normalized);
        let effective_scopes: Vec<String> = custom_scopes.unwrap_or_else(|| {
            default_scopes
                .iter()
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect()
        });

        let mut merged = raw.clone();
        if !effective_scopes.is_empty() && !merged.contains_key("scopes") {
            merged.insert("scopes".to_string(), effective_scopes.join(","));
        }

        let scope_refs: Vec<&str> = effective_scopes.iter().map(String::as_str).collect();
        let cache = Self::from_options_result(&merged, &scope_refs)?;
        if matches!(cache.source, GcpAuthSource::Static { .. }) && !effective_scopes.is_empty() {
            return Err(
                "static access token cannot satisfy explicit non-empty OAuth scopes; configure a refreshable credential source (service_account, authorized_user, external_account, metadata_server, impersonated_service_account, or gcloud_cli)".to_string(),
            );
        }
        let mut inner = Arc::try_unwrap(cache).unwrap_or_else(|arc| Self {
            source: arc.source.clone(),
            refresh_skew_ms: arc.refresh_skew_ms,
            snapshot: RwLock::new(None),
            refresh_lock: tokio::sync::Mutex::new(()),
            generation: AtomicU64::new(0),
            client: arc.client.clone(),
            metadata_client: arc.metadata_client.clone(),
            requested_scopes: Vec::new(),
            project_id: arc.project_id.clone(),
        });
        inner.requested_scopes = effective_scopes;
        Ok(Arc::new(inner))
    }

    pub fn from_options(
        raw_opts: &HashMap<String, String>,
        default_scopes: &[&str],
    ) -> Option<Arc<Self>> {
        Self::from_options_result(raw_opts, default_scopes).ok()
    }

    pub fn from_options_result(
        raw_opts: &HashMap<String, String>,
        default_scopes: &[&str],
    ) -> Result<Arc<Self>, String> {
        let opts = normalize_gcp_options(raw_opts);
        let skew_ms = opts
            .get("refresh_skew_ms")
            .and_then(|v| v.parse::<u64>().ok())
            .unwrap_or(DEFAULT_REFRESH_SKEW_MS);
        let proxy_policy = match opts
            .get("proxy_policy")
            .map(|v| v.trim().to_ascii_lowercase())
            .as_deref()
        {
            Some("direct") => ProxyPolicy::Direct,
            _ => ProxyPolicy::Environment,
        };
        let allow_ambient = opts
            .get("allow_ambient_adc")
            .is_none_or(|v| v != "false" && v != "0");
        let quota_project_id = opts
            .get("quota_project_id")
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .or_else(|| discover_ambient_quota_project(allow_ambient));
        let target_service_account = opts
            .get("target_service_account")
            .or_else(|| opts.get("impersonate_service_account"))
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .or_else(|| discover_ambient_impersonated_service_account(allow_ambient));
        let universe_domain_override = opts
            .get("universe_domain")
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty())
            .or_else(|| {
                if allow_ambient {
                    std::env::var("GOOGLE_CLOUD_UNIVERSE_DOMAIN")
                        .ok()
                        .map(|s| s.trim().to_string())
                        .filter(|s| !s.is_empty())
                } else {
                    None
                }
            });
        let custom_scopes = parse_scopes_option(&opts);
        let fallback_scopes = || -> Vec<String> {
            let base = if default_scopes.is_empty() {
                DEFAULT_GCP_SCOPES
            } else {
                default_scopes
            };
            base.iter().map(|s| (*s).to_string()).collect()
        };
        let default_sa_scopes =
            || -> Vec<String> { custom_scopes.clone().unwrap_or_else(&fallback_scopes) };

        let explicit_adc = opts
            .get("application_credentials_path")
            .or_else(|| opts.get("application_credentials"))
            .map(String::as_str);
        let explicit_adc_candidate = discover_adc_file_path(explicit_adc, false);
        let ambient_adc_candidate = if explicit_adc.is_none() {
            discover_adc_file_path(None, allow_ambient)
        } else {
            None
        };
        let token_uri_override = opts.get("token_uri").map(String::as_str);
        let explicit_non_default_iam_endpoint = opts
            .get("iam_endpoint")
            .map(|s| s.trim())
            .filter(|s| !s.is_empty() && *s != DEFAULT_IAM_ENDPOINT)
            .map(str::to_string);
        let option_delegates = parse_delegates_option(&opts)?;

        let mut base_source: Option<GcpAuthSource> = None;
        let mut resolved_project_id: Option<String> = opts
            .get("project_id")
            .map(|s| s.trim().to_string())
            .filter(|s| !s.is_empty());
        let mut explicit_credential_requested = false;

        let parse_adc_source_str = |raw: &str| -> Result<ParsedAdcSource, String> {
            let value: serde_json::Value = serde_json::from_str(raw)
                .map_err(|e| format!("invalid ADC credentials JSON: {e}"))?;
            let scopes = default_sa_scopes();
            parse_adc_source_value(
                &value,
                0,
                quota_project_id.as_deref(),
                token_uri_override,
                universe_domain_override.as_deref(),
                explicit_non_default_iam_endpoint.as_deref(),
                &scopes,
            )
        };

        let parse_adc_source = |adc_path: &Path| -> Result<ParsedAdcSource, String> {
            let raw = std::fs::read_to_string(adc_path).map_err(|e| {
                format!(
                    "failed to read ADC credentials file '{}': {e}",
                    adc_path.display()
                )
            })?;
            parse_adc_source_str(&raw)
        };

        let build_metadata_source = || -> GcpAuthSource {
            let host = opts
                .get("metadata_host")
                .cloned()
                .or_else(|| std::env::var("GCE_METADATA_HOST").ok())
                .unwrap_or_else(|| "metadata.google.internal".to_string());
            let endpoint = if host.starts_with("http://") || host.starts_with("https://") {
                host
            } else {
                format!("http://{host}")
            };
            GcpAuthSource::MetadataServer {
                service_account: opts
                    .get("metadata_service_account")
                    .cloned()
                    .unwrap_or_else(|| "default".to_string()),
                quota_project_id: quota_project_id.clone(),
                endpoint,
                scopes: custom_scopes.clone().unwrap_or_default(),
            }
        };

        if let Some(inline_json) = opts
            .get("service_account_key")
            .filter(|v| !v.trim().is_empty())
        {
            explicit_credential_requested = true;
            let sa_key = parse_service_account_key_json(
                inline_json,
                quota_project_id.as_deref(),
                token_uri_override,
            )
            .ok_or_else(|| "invalid service_account_key JSON".to_string())?;
            base_source = Some(GcpAuthSource::ServiceAccount {
                key: sa_key,
                scopes: default_sa_scopes(),
            });
        } else if let Some(sa_path_or_json) = opts
            .get("service_account_path")
            .or_else(|| opts.get("service_account"))
            .filter(|v| !v.trim().is_empty())
        {
            explicit_credential_requested = true;
            let trimmed = sa_path_or_json.trim();
            let sa_key = if trimmed.starts_with('{') {
                parse_service_account_key_json(
                    trimmed,
                    quota_project_id.as_deref(),
                    token_uri_override,
                )
            } else {
                std::fs::read_to_string(trimmed).ok().and_then(|raw| {
                    parse_service_account_key_json(
                        &raw,
                        quota_project_id.as_deref(),
                        token_uri_override,
                    )
                })
            }
            .ok_or_else(|| "invalid service_account_path or service_account JSON".to_string())?;
            base_source = Some(GcpAuthSource::ServiceAccount {
                key: sa_key,
                scopes: default_sa_scopes(),
            });
        } else if let Some(ext_json) = opts
            .get("external_account_json")
            .filter(|v| !v.trim().is_empty())
        {
            explicit_credential_requested = true;
            base_source = Some(parse_external_account_json(
                ext_json,
                quota_project_id.as_deref(),
                token_uri_override,
                universe_domain_override.as_deref(),
                default_sa_scopes(),
            )?);
        } else if let Some(cred_json) = opts
            .get("credentials_json")
            .filter(|v| !v.trim().is_empty())
        {
            explicit_credential_requested = true;
            let parsed_adc = parse_adc_source_str(cred_json)?;
            if resolved_project_id.is_none() {
                resolved_project_id = parsed_adc.project_id;
            }
            base_source = Some(parsed_adc.source);
        } else if opts.contains_key("client_id")
            || opts.contains_key("client_secret")
            || opts.contains_key("refresh_token")
        {
            explicit_credential_requested = true;
            let (Some(cid), Some(csec), Some(rtok)) = (
                opts.get("client_id").filter(|v| !v.trim().is_empty()),
                opts.get("client_secret").filter(|v| !v.trim().is_empty()),
                opts.get("refresh_token").filter(|v| !v.trim().is_empty()),
            ) else {
                return Err(
                    "authorized_user options require non-empty client_id, client_secret, and refresh_token".to_string(),
                );
            };
            let token_uri = opts
                .get("token_uri")
                .cloned()
                .unwrap_or_else(|| DEFAULT_OAUTH_TOKEN_URI.to_string());
            base_source = Some(GcpAuthSource::AuthorizedUser {
                client_id: cid.clone(),
                client_secret: csec.clone(),
                refresh_token: rtok.clone(),
                quota_project_id: quota_project_id.clone(),
                token_uri,
            });
        } else if explicit_adc.is_some_and(|v| !v.trim().is_empty()) {
            explicit_credential_requested = true;
            let adc_path = explicit_adc_candidate.as_ref().ok_or_else(|| {
                "explicit application_credentials path does not exist".to_string()
            })?;
            let parsed_adc = parse_adc_source(adc_path)?;
            if resolved_project_id.is_none() {
                resolved_project_id = parsed_adc.project_id;
            }
            base_source = Some(parsed_adc.source);
        } else if let Some(tok) = opts
            .get("access_token")
            .or_else(|| opts.get("bearer_token"))
            .filter(|s| !s.trim().is_empty())
        {
            explicit_credential_requested = true;
            base_source = Some(GcpAuthSource::Static {
                access_token: tok.clone(),
                expires_at_unix_ms: None,
                quota_project_id: quota_project_id.clone(),
            });
        } else if opts
            .get("use_metadata_server")
            .is_some_and(|v| v == "true" || v == "1")
        {
            explicit_credential_requested = true;
            base_source = Some(build_metadata_source());
        } else if opts
            .get("use_gcloud_cli")
            .is_some_and(|v| v == "true" || v == "1")
        {
            explicit_credential_requested = true;
            base_source = Some(GcpAuthSource::GcloudCli {
                binary: default_gcloud_binary(),
                timeout: GCLOUD_CLI_TIMEOUT,
                quota_project_id: quota_project_id.clone(),
                impersonate_service_account: None,
            });
        }

        if !explicit_credential_requested && base_source.is_none() && allow_ambient {
            if let Some(ref adc_path) = ambient_adc_candidate {
                match parse_adc_source(adc_path) {
                    Ok(parsed_adc) => {
                        if resolved_project_id.is_none() {
                            resolved_project_id = parsed_adc.project_id;
                        }
                        base_source = Some(parsed_adc.source);
                    }
                    Err(err) => {
                        if let Ok(raw) = std::fs::read_to_string(adc_path)
                            && let Ok(parsed) = serde_json::from_str::<AdcCredentialFile>(&raw)
                            && matches!(
                                parsed.cred_type.as_str(),
                                "external_account" | "impersonated_service_account"
                            )
                        {
                            return Err(err);
                        }
                    }
                }
            }
            if base_source.is_none() && target_service_account.is_none() {
                for env_var in ["GOOGLE_OAUTH_ACCESS_TOKEN", "CLOUDSDK_AUTH_ACCESS_TOKEN"] {
                    if let Ok(tok) = std::env::var(env_var) {
                        let trimmed = tok.trim();
                        if !trimmed.is_empty() {
                            base_source = Some(GcpAuthSource::Static {
                                access_token: trimmed.to_string(),
                                expires_at_unix_ms: None,
                                quota_project_id: quota_project_id.clone(),
                            });
                            break;
                        }
                    }
                }
            }
            let allow_metadata_fallback = !opts
                .get("use_metadata_server")
                .is_some_and(|v| v == "false" || v == "0");
            if base_source.is_none() && target_service_account.is_none() && allow_metadata_fallback
            {
                base_source = Some(build_metadata_source());
            }
        }

        let source = if let Some(target_sa) = target_service_account {
            match base_source {
                Some(GcpAuthSource::ImpersonatedServiceAccount {
                    base,
                    target_service_account: adc_target_sa,
                    iam_endpoint: adc_iam_endpoint,
                    impersonation_url: adc_impersonation_url,
                    scopes: adc_scopes,
                    delegates: mut adc_delegates,
                    quota_project_id: adc_qp,
                    project_id: adc_project_id,
                }) => {
                    if !target_sa.eq_ignore_ascii_case(&adc_target_sa) {
                        return Err(format!(
                            "conflicting impersonation target_service_account '{target_sa}' does not match impersonated_service_account ADC target '{adc_target_sa}'"
                        ));
                    }
                    for delegate in option_delegates {
                        if !adc_delegates.contains(&delegate) {
                            adc_delegates.push(delegate);
                        }
                    }
                    check_delegates_exclude_target(&adc_delegates, &adc_target_sa)?;
                    let (iam_endpoint, impersonation_url) =
                        if let Some(override_ep) = explicit_non_default_iam_endpoint {
                            (override_ep, None)
                        } else {
                            (adc_iam_endpoint, adc_impersonation_url)
                        };
                    let merged_project_id = resolved_project_id.clone().or(adc_project_id);
                    if resolved_project_id.is_none() {
                        resolved_project_id = merged_project_id.clone();
                    }
                    GcpAuthSource::ImpersonatedServiceAccount {
                        base,
                        target_service_account: adc_target_sa,
                        iam_endpoint,
                        impersonation_url,
                        scopes: custom_scopes.unwrap_or(adc_scopes),
                        delegates: adc_delegates,
                        quota_project_id: quota_project_id.or(adc_qp),
                        project_id: merged_project_id,
                    }
                }
                other_base => {
                    let resolved_base = other_base.unwrap_or_else(&build_metadata_source);
                    check_not_self_impersonation(&resolved_base, &target_sa)?;
                    check_delegates_exclude_target(&option_delegates, &target_sa)?;
                    let iam_endpoint = opts
                        .get("iam_endpoint")
                        .cloned()
                        .unwrap_or_else(|| DEFAULT_IAM_ENDPOINT.to_string());
                    let impersonation_scopes = custom_scopes.unwrap_or_else(&fallback_scopes);
                    let inherited_project = resolved_project_id
                        .clone()
                        .or_else(|| Self::source_project_id(&resolved_base).map(str::to_string));
                    GcpAuthSource::ImpersonatedServiceAccount {
                        base: Box::new(resolved_base),
                        target_service_account: target_sa,
                        iam_endpoint,
                        impersonation_url: None,
                        scopes: impersonation_scopes,
                        delegates: option_delegates,
                        quota_project_id,
                        project_id: inherited_project,
                    }
                }
            }
        } else {
            let resolved = base_source.ok_or_else(|| {
                "unable to discover GCP credentials (checked gcp_options, GOOGLE_APPLICATION_CREDENTIALS, and ambient ADC)".to_string()
            })?;
            if (!option_delegates.is_empty() || explicit_non_default_iam_endpoint.is_some())
                && let GcpAuthSource::ImpersonatedServiceAccount {
                    base,
                    target_service_account,
                    iam_endpoint: adc_iam_endpoint,
                    impersonation_url: adc_impersonation_url,
                    scopes,
                    mut delegates,
                    quota_project_id: adc_qp,
                    project_id,
                } = resolved
            {
                for delegate in option_delegates {
                    if !delegates.contains(&delegate) {
                        delegates.push(delegate);
                    }
                }
                check_delegates_exclude_target(&delegates, &target_service_account)?;
                let (iam_endpoint, impersonation_url) =
                    if let Some(override_ep) = explicit_non_default_iam_endpoint {
                        (override_ep, None)
                    } else {
                        (adc_iam_endpoint, adc_impersonation_url)
                    };
                GcpAuthSource::ImpersonatedServiceAccount {
                    base,
                    target_service_account,
                    iam_endpoint,
                    impersonation_url,
                    scopes,
                    delegates,
                    quota_project_id: quota_project_id.or(adc_qp),
                    project_id,
                }
            } else {
                resolved
            }
        };

        Ok(Arc::new(
            Self::with_proxy_policy(source, skew_ms, proxy_policy)
                .with_project_id(resolved_project_id),
        ))
    }

    pub fn service_account_key(&self) -> Option<&ServiceAccountKey> {
        match &self.source {
            GcpAuthSource::ServiceAccount { key, .. } => Some(key),
            _ => None,
        }
    }

    pub fn auth_source(&self) -> &GcpAuthSource {
        &self.source
    }

    pub(crate) fn http_client(&self) -> &reqwest::Client {
        &self.client
    }

    pub(crate) fn metadata_http_client(&self) -> &reqwest::Client {
        &self.metadata_client
    }

    pub(crate) async fn fetch_source_access_token(
        &self,
        source: &GcpAuthSource,
    ) -> Result<String, String> {
        let (token, _, _) = self.fetch_from_source(source, unix_now_ms()).await?;
        Ok(token)
    }

    pub fn quota_project_id(&self) -> Option<&str> {
        Self::source_quota_project_id(&self.source)
    }

    pub fn project_id(&self) -> Option<&str> {
        self.project_id
            .as_deref()
            .or_else(|| Self::source_project_id(&self.source))
    }

    pub fn target_service_account(&self) -> Option<&str> {
        match &self.source {
            GcpAuthSource::ImpersonatedServiceAccount {
                target_service_account,
                ..
            } => Some(target_service_account.as_str()),
            GcpAuthSource::GcloudCli {
                impersonate_service_account,
                ..
            } => impersonate_service_account.as_deref(),
            GcpAuthSource::ExternalAccount {
                service_account_impersonation_url: Some(url),
                ..
            } => extract_impersonation_url_sa_slice(url),
            _ => None,
        }
    }

    pub fn effective_service_account_email(&self) -> Option<&str> {
        match &self.source {
            GcpAuthSource::ServiceAccount { key, .. } => Some(key.client_email.as_str()),
            GcpAuthSource::ImpersonatedServiceAccount {
                target_service_account,
                ..
            } => Some(target_service_account.as_str()),
            GcpAuthSource::GcloudCli {
                impersonate_service_account,
                ..
            } => impersonate_service_account.as_deref(),
            GcpAuthSource::ExternalAccount {
                service_account_impersonation_url: Some(url),
                ..
            } => extract_impersonation_url_sa_slice(url),
            _ => None,
        }
    }

    pub fn principal(&self) -> Option<&str> {
        match &self.source {
            GcpAuthSource::ServiceAccount { key, .. } => Some(key.client_email.as_str()),
            GcpAuthSource::ImpersonatedServiceAccount {
                target_service_account,
                ..
            } => Some(target_service_account.as_str()),
            GcpAuthSource::MetadataServer {
                service_account, ..
            } => {
                let trimmed = service_account.trim();
                if trimmed.is_empty() {
                    None
                } else {
                    Some(trimmed)
                }
            }
            GcpAuthSource::GcloudCli {
                impersonate_service_account,
                ..
            } => impersonate_service_account.as_deref(),
            GcpAuthSource::ExternalAccount {
                audience,
                service_account_impersonation_url,
                ..
            } => service_account_impersonation_url
                .as_deref()
                .and_then(extract_impersonation_url_sa_slice)
                .or(Some(audience.as_str())),
            GcpAuthSource::Static { .. } | GcpAuthSource::AuthorizedUser { .. } => None,
        }
    }

    fn source_project_id(source: &GcpAuthSource) -> Option<&str> {
        match source {
            GcpAuthSource::ServiceAccount { key, .. } => key.project_id.as_deref(),
            GcpAuthSource::ExternalAccount { project_id, .. } => project_id.as_deref(),
            GcpAuthSource::ImpersonatedServiceAccount {
                project_id, base, ..
            } => project_id
                .as_deref()
                .or_else(|| Self::source_project_id(base)),
            GcpAuthSource::Static { .. }
            | GcpAuthSource::AuthorizedUser { .. }
            | GcpAuthSource::MetadataServer { .. }
            | GcpAuthSource::GcloudCli { .. } => None,
        }
    }

    fn source_quota_project_id(source: &GcpAuthSource) -> Option<&str> {
        match source {
            GcpAuthSource::Static {
                quota_project_id, ..
            }
            | GcpAuthSource::AuthorizedUser {
                quota_project_id, ..
            }
            | GcpAuthSource::MetadataServer {
                quota_project_id, ..
            }
            | GcpAuthSource::GcloudCli {
                quota_project_id, ..
            }
            | GcpAuthSource::ExternalAccount {
                quota_project_id, ..
            } => quota_project_id.as_deref(),
            GcpAuthSource::ServiceAccount { key, .. } => key.quota_project_id.as_deref(),
            GcpAuthSource::ImpersonatedServiceAccount {
                base,
                quota_project_id,
                ..
            } => quota_project_id
                .as_deref()
                .or_else(|| Self::source_quota_project_id(base)),
        }
    }

    pub fn sign_jwt_for_audience(&self, audience: &str) -> Result<String, String> {
        let key = self.service_account_key().ok_or_else(|| {
            "sign_jwt_for_audience requires ServiceAccount credentials".to_string()
        })?;
        let trimmed_aud = audience.trim();
        if trimmed_aud.is_empty() {
            return Err("audience must not be empty".to_string());
        }
        let now_secs = unix_now_ms() / 1_000;
        let claims = ServiceAccountJwtClaims {
            iss: &key.client_email,
            sub: &key.client_email,
            scope: None,
            aud: trimmed_aud,
            iat: now_secs,
            exp: now_secs + 3600,
        };
        let encoding_key = EncodingKey::from_rsa_pem(key.private_key_pem.as_bytes())
            .map_err(|e| format!("invalid service account RSA private key PEM: {e}"))?;
        let header = Header::new(Algorithm::RS256);
        encode(&header, &claims, &encoding_key)
            .map_err(|e| format!("failed to encode audience JWT: {e}"))
    }

    pub fn generation(&self) -> u64 {
        self.generation.load(Ordering::Acquire)
    }

    pub fn refresh_skew_ms(&self) -> u64 {
        self.refresh_skew_ms
    }

    pub fn get_cached(&self, now_unix_ms: u64) -> Option<Arc<GcpTokenSnapshot>> {
        self.get_cached_at(now_unix_ms, Instant::now())
    }

    pub fn get_cached_at(
        &self,
        now_unix_ms: u64,
        now_instant: Instant,
    ) -> Option<Arc<GcpTokenSnapshot>> {
        let guard = self.snapshot.read().unwrap_or_else(PoisonError::into_inner);
        let cached = guard.as_ref()?;
        let wall_fresh =
            now_unix_ms.saturating_add(self.refresh_skew_ms) < cached.snapshot.expires_at_unix_ms;
        let monotonic_fresh = now_instant
            .checked_add(Duration::from_millis(self.refresh_skew_ms))
            .is_some_and(|effective| effective < cached.monotonic_expires_at);
        if wall_fresh && monotonic_fresh {
            Some(cached.snapshot.clone())
        } else {
            None
        }
    }

    pub fn monotonic_deadline_for_generation(&self, generation: u64) -> Option<Instant> {
        let guard = self.snapshot.read().unwrap_or_else(PoisonError::into_inner);
        guard
            .as_ref()
            .filter(|cached| cached.snapshot.generation == generation)
            .map(|cached| cached.monotonic_expires_at)
    }

    pub fn needs_refresh(&self, now_unix_ms: u64) -> bool {
        self.get_cached(now_unix_ms).is_none()
    }

    pub fn needs_refresh_at(&self, now_unix_ms: u64, now_instant: Instant) -> bool {
        self.get_cached_at(now_unix_ms, now_instant).is_none()
    }

    pub fn invalidate(&self, failed_generation: u64) {
        let mut guard = self
            .snapshot
            .write()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(current) = guard.as_ref()
            && current.snapshot.generation == failed_generation
        {
            *guard = None;
        }
    }

    pub async fn get_or_refresh_with_force(
        &self,
        force_refresh: bool,
    ) -> Result<Arc<GcpTokenSnapshot>, String> {
        let now = unix_now_ms();
        let now_instant = Instant::now();
        if !force_refresh && let Some(snap) = self.get_cached_at(now, now_instant) {
            return Ok(snap);
        }

        let _flight = self.refresh_lock.lock().await;
        let now_after_lock = unix_now_ms();
        let now_instant_after_lock = Instant::now();
        if !force_refresh
            && let Some(snap) = self.get_cached_at(now_after_lock, now_instant_after_lock)
        {
            return Ok(snap);
        }

        let (token, expires_at_unix_ms, quota_project_id) =
            self.fetch_from_source(&self.source, now_after_lock).await?;
        let next_gen = self.generation.fetch_add(1, Ordering::AcqRel) + 1;
        let new_snapshot = Arc::new(GcpTokenSnapshot {
            access_token: token,
            expires_at_unix_ms,
            generation: next_gen,
            quota_project_id,
        });
        let monotonic_expires_at = monotonic_deadline_from_unix(
            now_instant_after_lock,
            now_after_lock,
            expires_at_unix_ms,
        );
        {
            let mut guard = self
                .snapshot
                .write()
                .unwrap_or_else(PoisonError::into_inner);
            *guard = Some(CachedToken {
                snapshot: new_snapshot.clone(),
                monotonic_expires_at,
            });
        }
        Ok(new_snapshot)
    }

    pub async fn get_or_refresh(&self) -> Result<Arc<GcpTokenSnapshot>, String> {
        self.get_or_refresh_with_force(false).await
    }
}
