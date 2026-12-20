use std::collections::HashMap;
use std::path::Path;
use std::time::Duration;

use serde::{Deserialize, Serialize};

use super::aws_subject_token::{
    AwsImdsCredentials, build_aws_sigv4_subject_token, parse_aws_region_from_az,
};
use super::cache::sign_service_account_jwt;
use super::source::{
    env_non_empty, extract_subject_token, first_env_non_empty, load_certificate_material,
    url_is_link_local_metadata,
};
use super::{
    AWS_IMDSV2_TTL_SECONDS, DEFAULT_GCP_SCOPES, DEFAULT_OAUTH_TOKEN_URI, DEFAULT_TOKEN_TTL_MS,
    ExternalSubjectTokenSource, GCLOUD_CLI_TIMEOUT, GcpAuthSource, GcpTokenCache,
    STS_GRANT_TYPE_TOKEN_EXCHANGE, STS_REQUESTED_TOKEN_TYPE_ACCESS, default_gcloud_binary,
};
use crate::util::{unix_now_ms, url_is_loopback};

fn slice_is_empty<T>(values: &[T]) -> bool {
    values.is_empty()
}

#[derive(Deserialize)]
struct OAuthTokenResponse {
    access_token: String,
    #[serde(default)]
    expires_in: Option<u64>,
    #[serde(default)]
    scope: Option<String>,
}

#[derive(Serialize)]
struct IamGenerateTokenRequest<'a> {
    scope: &'a [String],
    #[serde(skip_serializing_if = "slice_is_empty")]
    delegates: &'a [String],
}

#[derive(Deserialize)]
struct IamGenerateTokenResponse {
    #[serde(rename = "accessToken")]
    access_token: String,
    #[serde(rename = "expireTime", default)]
    expire_time: Option<String>,
}

pub(crate) struct ExternalAccountStsRequest<'a> {
    pub(crate) audience: &'a str,
    pub(crate) subject_token_type: &'a str,
    pub(crate) token_url: &'a str,
    pub(crate) credential_source: &'a ExternalSubjectTokenSource,
    pub(crate) scopes: &'a [String],
    pub(crate) client_id: Option<&'a str>,
    pub(crate) client_secret: Option<&'a str>,
}

type TokenFetchResult = Result<(String, u64, Option<String>), String>;
type TokenFetchFuture<'a> =
    std::pin::Pin<Box<dyn std::future::Future<Output = TokenFetchResult> + Send + 'a>>;

fn oauth_expires_at(expires_in: Option<u64>, now_unix_ms: u64) -> u64 {
    let ttl_ms = expires_in
        .map(|s| s.saturating_mul(1_000))
        .unwrap_or(DEFAULT_TOKEN_TTL_MS);
    now_unix_ms.saturating_add(ttl_ms)
}

async fn send_checked_text(
    req: reqwest::RequestBuilder,
    req_label: &str,
    status_label: &str,
    body_label: &str,
) -> Result<String, String> {
    let resp = req
        .send()
        .await
        .map_err(|e| format!("{req_label} failed: {e}"))?;
    if !resp.status().is_success() {
        return Err(format!("{status_label} returned HTTP {}", resp.status()));
    }
    resp.text()
        .await
        .map_err(|e| format!("failed to read {body_label}: {e}"))
}

async fn send_checked_json<T: serde::de::DeserializeOwned>(
    req: reqwest::RequestBuilder,
    req_label: &str,
    json_label: &str,
) -> Result<T, String> {
    let resp = req
        .send()
        .await
        .map_err(|e| format!("{req_label} failed: {e}"))?;
    if !resp.status().is_success() {
        return Err(format!("{req_label} returned HTTP {}", resp.status()));
    }
    resp.json()
        .await
        .map_err(|e| format!("invalid {json_label}: {e}"))
}

async fn fetch_token_from_gcloud_cli(
    binary: &Path,
    timeout: Duration,
    impersonate_sa: Option<&str>,
    requested_scopes: &[String],
) -> Result<String, String> {
    let subcommands: &[&[&str]] = if requested_scopes.is_empty() {
        &[
            &["auth", "application-default", "print-access-token"],
            &["auth", "print-access-token"],
        ]
    } else {
        &[&["auth", "application-default", "print-access-token"]]
    };
    let mut last_err = String::new();
    for args in subcommands {
        let mut cmd = tokio::process::Command::new(binary);
        cmd.args(*args);
        cmd.arg("--quiet");
        if !requested_scopes.is_empty() {
            cmd.arg(format!("--scopes={}", requested_scopes.join(",")));
        }
        if let Some(sa) = impersonate_sa.filter(|s| !s.trim().is_empty()) {
            cmd.arg(format!("--impersonate-service-account={sa}"));
        }
        cmd.kill_on_drop(true);
        match tokio::time::timeout(timeout, cmd.output()).await {
            Ok(Ok(out)) if out.status.success() => {
                let tok = String::from_utf8_lossy(&out.stdout).trim().to_string();
                if !tok.is_empty() {
                    return Ok(tok);
                }
            }
            Ok(Ok(out)) => {
                last_err = String::from_utf8_lossy(&out.stderr).trim().to_string();
            }
            Ok(Err(e)) => {
                return Err(format!("failed to execute `{}` CLI: {e}", binary.display()));
            }
            Err(_) => {
                return Err(format!(
                    "`{}` print-access-token timed out after {} ms",
                    binary.display(),
                    timeout.as_millis()
                ));
            }
        }
    }
    Err(format!(
        "`{}` print-access-token failed: {last_err}",
        binary.display()
    ))
}

impl GcpTokenCache {
    pub(super) fn fetch_from_source<'a>(
        &'a self,
        source: &'a GcpAuthSource,
        now_unix_ms: u64,
    ) -> TokenFetchFuture<'a> {
        Box::pin(async move {
            match source {
                GcpAuthSource::Static {
                    access_token,
                    expires_at_unix_ms,
                    quota_project_id,
                } => Ok((
                    access_token.clone(),
                    expires_at_unix_ms.unwrap_or(u64::MAX / 2),
                    quota_project_id.clone(),
                )),
                GcpAuthSource::AuthorizedUser {
                    client_id,
                    client_secret,
                    refresh_token,
                    quota_project_id,
                    token_uri,
                } => {
                    let form_body = {
                        let mut form_ser = url::form_urlencoded::Serializer::new(String::new());
                        form_ser
                            .append_pair("client_id", client_id.as_str())
                            .append_pair("client_secret", client_secret.as_str())
                            .append_pair("refresh_token", refresh_token.as_str())
                            .append_pair("grant_type", "refresh_token");
                        if !self.requested_scopes.is_empty() {
                            form_ser.append_pair("scope", &self.requested_scopes.join(" "));
                        }
                        form_ser.finish()
                    };
                    let mut req = self
                        .client
                        .post(token_uri)
                        .header("Content-Type", "application/x-www-form-urlencoded")
                        .body(form_body);
                    if let Some(qp) = quota_project_id {
                        req = req.header("x-goog-user-project", qp);
                    }
                    let resp = req
                        .send()
                        .await
                        .map_err(|e| format!("OAuth2 refresh request failed: {e}"))?;
                    if !resp.status().is_success() {
                        let status = resp.status();
                        if self.requested_scopes.is_empty()
                            && token_uri == DEFAULT_OAUTH_TOKEN_URI
                            && let Ok(cli_tok) = fetch_token_from_gcloud_cli(
                                &default_gcloud_binary(),
                                GCLOUD_CLI_TIMEOUT,
                                None,
                                &[],
                            )
                            .await
                        {
                            return Ok((
                                cli_tok,
                                now_unix_ms.saturating_add(DEFAULT_TOKEN_TTL_MS),
                                quota_project_id.clone(),
                            ));
                        }
                        return Err(format!("OAuth2 refresh returned HTTP {status}"));
                    }
                    let parsed: OAuthTokenResponse = resp
                        .json()
                        .await
                        .map_err(|e| format!("invalid OAuth2 token JSON: {e}"))?;
                    if !self.requested_scopes.is_empty()
                        && let Some(ref returned_scope) = parsed.scope
                    {
                        let granted: Vec<&str> = returned_scope.split_whitespace().collect();
                        for req_scope in &self.requested_scopes {
                            if !granted.contains(&req_scope.as_str()) {
                                return Err(format!(
                                    "OAuth2 refresh response omitted requested scope '{req_scope}' (granted: '{returned_scope}')"
                                ));
                            }
                        }
                    }
                    Ok((
                        parsed.access_token,
                        oauth_expires_at(parsed.expires_in, now_unix_ms),
                        quota_project_id.clone(),
                    ))
                }
                GcpAuthSource::ServiceAccount { key, scopes } => {
                    let scope_str = if scopes.is_empty() {
                        DEFAULT_GCP_SCOPES.join(" ")
                    } else {
                        scopes.join(" ")
                    };
                    let assertion = sign_service_account_jwt(
                        key,
                        &key.token_uri,
                        Some(scope_str),
                        now_unix_ms / 1_000,
                        "service account JWT",
                    )?;
                    let form_body = url::form_urlencoded::Serializer::new(String::new())
                        .append_pair("grant_type", "urn:ietf:params:oauth:grant-type:jwt-bearer")
                        .append_pair("assertion", &assertion)
                        .finish();
                    let mut req = self
                        .client
                        .post(&key.token_uri)
                        .header("Content-Type", "application/x-www-form-urlencoded")
                        .body(form_body);
                    if let Some(ref qp) = key.quota_project_id {
                        req = req.header("x-goog-user-project", qp);
                    }
                    let parsed: OAuthTokenResponse = send_checked_json(
                        req,
                        "Service account OAuth2 token request",
                        "OAuth2 token JSON",
                    )
                    .await?;
                    Ok((
                        parsed.access_token,
                        oauth_expires_at(parsed.expires_in, now_unix_ms),
                        key.quota_project_id.clone(),
                    ))
                }
                GcpAuthSource::MetadataServer {
                    service_account,
                    quota_project_id,
                    endpoint,
                    scopes,
                } => {
                    let base = endpoint.trim_end_matches('/');
                    let url = if scopes.is_empty() {
                        format!(
                            "{base}/computeMetadata/v1/instance/service-accounts/{service_account}/token"
                        )
                    } else {
                        format!(
                            "{base}/computeMetadata/v1/instance/service-accounts/{service_account}/token?scopes={}",
                            scopes.join(",")
                        )
                    };
                    let req = self
                        .metadata_client
                        .get(&url)
                        .header("Metadata-Flavor", "Google");
                    let resp = req
                        .send()
                        .await
                        .map_err(|e| format!("metadata server request failed: {e}"))?;
                    if !resp.status().is_success() {
                        return Err(format!("metadata server returned HTTP {}", resp.status()));
                    }
                    let parsed: OAuthTokenResponse = resp
                        .json()
                        .await
                        .map_err(|e| format!("invalid metadata token JSON: {e}"))?;
                    Ok((
                        parsed.access_token,
                        oauth_expires_at(parsed.expires_in, now_unix_ms),
                        quota_project_id.clone(),
                    ))
                }
                GcpAuthSource::ImpersonatedServiceAccount {
                    base,
                    target_service_account,
                    iam_endpoint,
                    impersonation_url,
                    scopes,
                    delegates,
                    quota_project_id,
                    ..
                } => {
                    let (source_token, _, base_qp) =
                        self.fetch_from_source(base, now_unix_ms).await?;
                    let url = impersonation_url.clone().unwrap_or_else(|| {
                        format!(
                            "{}/v1/projects/-/serviceAccounts/{}:generateAccessToken",
                            iam_endpoint.trim_end_matches('/'),
                            target_service_account
                        )
                    });
                    let effective_qp = quota_project_id.clone().or(base_qp);
                    let (token, expires_at_unix_ms) = self
                        .exchange_iam_generate_access_token(
                            &url,
                            &source_token,
                            scopes,
                            delegates,
                            effective_qp.as_deref(),
                            now_unix_ms,
                            false,
                        )
                        .await?;
                    Ok((token, expires_at_unix_ms, effective_qp))
                }
                GcpAuthSource::GcloudCli {
                    binary,
                    timeout,
                    quota_project_id,
                    impersonate_service_account,
                } => {
                    let tok = fetch_token_from_gcloud_cli(
                        binary,
                        *timeout,
                        impersonate_service_account.as_deref(),
                        &self.requested_scopes,
                    )
                    .await?;
                    Ok((
                        tok,
                        now_unix_ms.saturating_add(DEFAULT_TOKEN_TTL_MS),
                        quota_project_id.clone(),
                    ))
                }
                GcpAuthSource::ExternalAccount {
                    audience,
                    subject_token_type,
                    token_url,
                    credential_source,
                    service_account_impersonation_url,
                    quota_project_id,
                    scopes,
                    client_id,
                    client_secret,
                    ..
                } => {
                    let sts_req = ExternalAccountStsRequest {
                        audience,
                        subject_token_type,
                        token_url,
                        credential_source,
                        scopes,
                        client_id: client_id.as_deref(),
                        client_secret: client_secret.as_deref(),
                    };
                    let (sts_token, sts_expires_at_unix_ms) = self
                        .exchange_external_account_sts_token(
                            sts_req,
                            service_account_impersonation_url.is_some(),
                            now_unix_ms,
                        )
                        .await?;
                    let Some(imp_url) = service_account_impersonation_url else {
                        return Ok((sts_token, sts_expires_at_unix_ms, quota_project_id.clone()));
                    };
                    let (token, expires_at_unix_ms) = self
                        .exchange_iam_generate_access_token(
                            imp_url,
                            &sts_token,
                            scopes,
                            &[],
                            quota_project_id.as_deref(),
                            now_unix_ms,
                            true,
                        )
                        .await?;
                    Ok((token, expires_at_unix_ms, quota_project_id.clone()))
                }
            }
        })
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "internal IAM generateAccessToken helper unifying impersonated and external-account flows"
    )]
    async fn exchange_iam_generate_access_token(
        &self,
        url: &str,
        bearer_token: &str,
        scopes: &[String],
        delegates: &[String],
        quota_project_id: Option<&str>,
        now_unix_ms: u64,
        require_non_empty: bool,
    ) -> Result<(String, u64), String> {
        let default_scopes_owned: Vec<String>;
        let effective_scopes: &[String] = if !self.requested_scopes.is_empty() {
            &self.requested_scopes
        } else if !scopes.is_empty() {
            scopes
        } else {
            default_scopes_owned = DEFAULT_GCP_SCOPES
                .iter()
                .map(|s| (*s).to_string())
                .collect();
            &default_scopes_owned
        };
        let mut req =
            self.client
                .post(url)
                .bearer_auth(bearer_token)
                .json(&IamGenerateTokenRequest {
                    scope: effective_scopes,
                    delegates,
                });
        if let Some(qp) = quota_project_id.map(str::trim).filter(|s| !s.is_empty()) {
            req = req.header("x-goog-user-project", qp);
        }
        let parsed: IamGenerateTokenResponse = send_checked_json(
            req,
            "IAM generateAccessToken",
            "IAM generateAccessToken JSON",
        )
        .await?;
        let token = if require_non_empty {
            let trimmed = parsed.access_token.trim().to_string();
            if trimmed.is_empty() {
                return Err("IAM generateAccessToken returned empty accessToken".to_string());
            }
            trimmed
        } else {
            parsed.access_token
        };
        let expires_at_unix_ms = parsed
            .expire_time
            .as_deref()
            .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
            .map(|dt| dt.timestamp_millis().max(0) as u64)
            .unwrap_or_else(|| now_unix_ms.saturating_add(DEFAULT_TOKEN_TTL_MS));
        Ok((token, expires_at_unix_ms))
    }

    pub(crate) async fn fetch_external_sts_token(
        &self,
        sts_req: ExternalAccountStsRequest<'_>,
    ) -> Result<String, String> {
        let (tok, _) = self
            .exchange_external_account_sts_token(sts_req, true, unix_now_ms())
            .await?;
        Ok(tok)
    }

    async fn exchange_external_account_sts_token(
        &self,
        sts_req: ExternalAccountStsRequest<'_>,
        for_impersonation: bool,
        now_unix_ms: u64,
    ) -> Result<(String, u64), String> {
        let ExternalAccountStsRequest {
            audience,
            subject_token_type,
            token_url,
            credential_source,
            scopes,
            client_id,
            client_secret,
        } = sts_req;
        let (subject_token, mtls_client) = match credential_source {
            ExternalSubjectTokenSource::Certificate {
                cert_path,
                key_path,
                trust_chain_path,
            } => {
                let parsed_url = url::Url::parse(token_url).map_err(|e| {
                    format!("invalid external_account token_url '{token_url}': {e}")
                })?;
                if parsed_url.scheme() != "https" {
                    return Err(format!(
                        "external_account certificate credential_source requires https token_url, got '{token_url}'"
                    ));
                }
                let material =
                    load_certificate_material(cert_path, key_path, trust_chain_path.as_deref())?;
                let client = build_certificate_mtls_client(material.identity, token_url)?;
                (material.subject_token, Some(client))
            }
            other => (
                self.fetch_external_subject_token(other, audience, now_unix_ms)
                    .await?,
                None,
            ),
        };

        let sts_scope = if for_impersonation {
            DEFAULT_GCP_SCOPES.join(" ")
        } else if !self.requested_scopes.is_empty() {
            self.requested_scopes.join(" ")
        } else if !scopes.is_empty() {
            scopes.join(" ")
        } else {
            DEFAULT_GCP_SCOPES.join(" ")
        };

        let form_body = {
            let mut form_ser = url::form_urlencoded::Serializer::new(String::new());
            form_ser
                .append_pair("grant_type", STS_GRANT_TYPE_TOKEN_EXCHANGE)
                .append_pair("audience", audience)
                .append_pair("scope", &sts_scope)
                .append_pair("requested_token_type", STS_REQUESTED_TOKEN_TYPE_ACCESS)
                .append_pair("subject_token", &subject_token)
                .append_pair("subject_token_type", subject_token_type);
            if let Some(cid) = client_id.map(str::trim).filter(|s| !s.is_empty())
                && client_secret.map(str::trim).is_none_or(str::is_empty)
            {
                form_ser.append_pair("client_id", cid);
            }
            form_ser.finish()
        };

        let http_client = mtls_client.as_ref().unwrap_or(&self.client);
        let mut req = http_client
            .post(token_url)
            .header("Content-Type", "application/x-www-form-urlencoded")
            .body(form_body);
        if let (Some(cid), Some(csec)) = (
            client_id.map(str::trim).filter(|s| !s.is_empty()),
            client_secret.map(str::trim).filter(|s| !s.is_empty()),
        ) {
            req = req.basic_auth(cid, Some(csec));
        }

        let resp = req
            .send()
            .await
            .map_err(|e| format!("GCP STS token exchange request failed: {e}"))?;
        if !resp.status().is_success() {
            return Err(format!(
                "GCP STS token exchange returned HTTP {}",
                resp.status()
            ));
        }
        let parsed: OAuthTokenResponse = resp
            .json()
            .await
            .map_err(|e| format!("invalid GCP STS token JSON: {e}"))?;
        let token = parsed.access_token.trim().to_string();
        if token.is_empty() {
            return Err("GCP STS token exchange returned empty access_token".to_string());
        }
        Ok((token, oauth_expires_at(parsed.expires_in, now_unix_ms)))
    }

    async fn imds_get_text(
        &self,
        url: &str,
        imds_token: Option<&str>,
        req_label: &str,
        status_label: &str,
        body_label: &str,
    ) -> Result<String, String> {
        let mut req = self.metadata_client.get(url);
        if let Some(tok) = imds_token {
            req = req.header("X-aws-ec2-metadata-token", tok);
        }
        send_checked_text(req, req_label, status_label, body_label).await
    }

    async fn fetch_external_subject_token(
        &self,
        credential_source: &ExternalSubjectTokenSource,
        audience: &str,
        now_unix_ms: u64,
    ) -> Result<String, String> {
        match credential_source {
            ExternalSubjectTokenSource::File { path, format } => {
                let raw = std::fs::read_to_string(path).map_err(|e| {
                    format!(
                        "failed to read external_account subject token file '{}': {e}",
                        path.display()
                    )
                })?;
                extract_subject_token(&raw, format)
            }
            ExternalSubjectTokenSource::Url {
                url,
                headers,
                format,
            } => {
                let client = if url_is_link_local_metadata(url) {
                    &self.metadata_client
                } else {
                    &self.client
                };
                let mut req = client.get(url);
                for (k, v) in headers {
                    req = req.header(k.as_str(), v.as_str());
                }
                let raw = send_checked_text(
                    req,
                    "external_account URL subject token request",
                    "external_account URL subject token request",
                    "external_account URL subject token body",
                )
                .await?;
                extract_subject_token(&raw, format)
            }
            ExternalSubjectTokenSource::Aws {
                region_url,
                url,
                regional_cred_verification_url,
                imdsv2_session_token_url,
                ..
            } => {
                let env_region = first_env_non_empty(&["AWS_REGION", "AWS_DEFAULT_REGION"]);
                let env_ak = env_non_empty("AWS_ACCESS_KEY_ID");
                let env_sk = env_non_empty("AWS_SECRET_ACCESS_KEY");
                let env_tok = env_non_empty("AWS_SESSION_TOKEN");

                let need_imds = env_region.is_none() || env_ak.is_none() || env_sk.is_none();
                let imds_token = if need_imds && let Some(token_url) = imdsv2_session_token_url {
                    let ttl_secs = AWS_IMDSV2_TTL_SECONDS.clamp(1, 21_600);
                    let req = self
                        .metadata_client
                        .put(token_url)
                        .header("X-aws-ec2-metadata-token-ttl-seconds", ttl_secs.to_string());
                    let tok = send_checked_text(
                        req,
                        "AWS IMDSv2 session token request",
                        "AWS IMDSv2 session token request",
                        "AWS IMDSv2 session token",
                    )
                    .await?;
                    let trimmed = tok.trim().to_string();
                    if trimmed.is_empty() {
                        return Err("AWS IMDSv2 session token response was empty".to_string());
                    }
                    Some(trimmed)
                } else {
                    None
                };

                let region = match env_region {
                    Some(r) => r,
                    None => {
                        let r_url = region_url.as_deref().ok_or_else(|| {
                            "AWS region not set in AWS_REGION/AWS_DEFAULT_REGION and no region_url configured".to_string()
                        })?;
                        let body = self
                            .imds_get_text(
                                r_url,
                                imds_token.as_deref(),
                                "AWS region_url request",
                                "AWS region_url",
                                "AWS region_url response",
                            )
                            .await?;
                        parse_aws_region_from_az(&body)?
                    }
                };

                let (access_key_id, secret_access_key, session_token) = if let (
                    Some(ak),
                    Some(sk),
                ) = (env_ak, env_sk)
                {
                    (ak, sk, env_tok)
                } else {
                    let creds_url = url.as_deref().ok_or_else(|| {
                            "AWS credentials not set in AWS_ACCESS_KEY_ID/AWS_SECRET_ACCESS_KEY and no IMDS url configured".to_string()
                        })?;
                    let first_body = self
                        .imds_get_text(
                            creds_url,
                            imds_token.as_deref(),
                            "AWS IMDS credentials request",
                            "AWS IMDS credentials request",
                            "AWS IMDS response",
                        )
                        .await?;
                    let cred_json = if first_body.trim_start().starts_with('{') {
                        first_body
                    } else {
                        let role_name = first_body
                            .lines()
                            .next()
                            .map(str::trim)
                            .filter(|s| !s.is_empty())
                            .ok_or_else(|| {
                                "AWS IMDS role discovery returned empty role name".to_string()
                            })?;
                        let role_url = format!("{}/{}", creds_url.trim_end_matches('/'), role_name);
                        self.imds_get_text(
                            &role_url,
                            imds_token.as_deref(),
                            "AWS IMDS role credentials",
                            "AWS IMDS role credentials",
                            "AWS IMDS role credentials",
                        )
                        .await?
                    };
                    let parsed: AwsImdsCredentials = serde_json::from_str(&cred_json)
                        .map_err(|e| format!("invalid AWS IMDS credentials JSON: {e}"))?;
                    if parsed.access_key_id.trim().is_empty()
                        || parsed.secret_access_key.trim().is_empty()
                    {
                        return Err(
                            "AWS IMDS credentials contained empty AccessKeyId or SecretAccessKey"
                                .to_string(),
                        );
                    }
                    (
                        parsed.access_key_id,
                        parsed.secret_access_key,
                        parsed.token.filter(|s| !s.trim().is_empty()),
                    )
                };

                build_aws_sigv4_subject_token(
                    regional_cred_verification_url,
                    &region,
                    audience,
                    &access_key_id,
                    &secret_access_key,
                    session_token.as_deref(),
                    now_unix_ms,
                )
            }
            ExternalSubjectTokenSource::Certificate {
                cert_path,
                key_path,
                trust_chain_path,
            } => load_certificate_material(cert_path, key_path, trust_chain_path.as_deref())
                .map(|mat| mat.subject_token),
        }
    }
}

fn build_certificate_mtls_client(
    identity: reqwest::Identity,
    token_url: &str,
) -> Result<reqwest::Client, String> {
    let mut builder = reqwest::Client::builder()
        .timeout(Duration::from_secs(5))
        .identity(identity);
    if url_is_loopback(token_url) {
        builder = builder.no_proxy();
        if let Ok(ca_path) = std::env::var("VERTEBRA_GCP_STS_TEST_CA_PEM_PATH") {
            let trimmed = ca_path.trim();
            if !trimmed.is_empty() {
                let ca_pem = std::fs::read(trimmed)
                    .map_err(|e| format!("failed to read test STS CA PEM '{trimmed}': {e}"))?;
                let certs = reqwest::Certificate::from_pem_bundle(&ca_pem)
                    .map_err(|e| format!("invalid test STS CA PEM '{trimmed}': {e}"))?;
                for cert in certs {
                    builder = builder.add_root_certificate(cert);
                }
            }
        }
    }
    builder
        .build()
        .map_err(|e| format!("failed to build external_account mTLS HTTP client: {e}"))
}

static GCP_HTTP2_CLIENT: std::sync::OnceLock<reqwest::Client> = std::sync::OnceLock::new();
static GCP_HTTP2_DIRECT_CLIENT: std::sync::OnceLock<reqwest::Client> = std::sync::OnceLock::new();

fn build_shared_gcp_http_client(no_proxy: bool) -> reqwest::Client {
    let mut builder = reqwest::Client::builder()
        .pool_idle_timeout(Duration::from_secs(90))
        .tcp_nodelay(true);
    if no_proxy {
        builder = builder.no_proxy();
    }
    builder.build().unwrap_or_else(|_| reqwest::Client::new())
}

fn shared_gcp_http_client() -> &'static reqwest::Client {
    GCP_HTTP2_CLIENT.get_or_init(|| build_shared_gcp_http_client(false))
}

fn shared_gcp_direct_http_client() -> &'static reqwest::Client {
    GCP_HTTP2_DIRECT_CLIENT.get_or_init(|| build_shared_gcp_http_client(true))
}

fn parse_gcp_http_method(method: &str) -> Result<reqwest::Method, String> {
    if method.eq_ignore_ascii_case("GET") {
        Ok(reqwest::Method::GET)
    } else if method.eq_ignore_ascii_case("POST") {
        Ok(reqwest::Method::POST)
    } else if method.eq_ignore_ascii_case("PATCH") {
        Ok(reqwest::Method::PATCH)
    } else if method.eq_ignore_ascii_case("PUT") {
        Ok(reqwest::Method::PUT)
    } else if method.eq_ignore_ascii_case("DELETE") {
        Ok(reqwest::Method::DELETE)
    } else {
        Err(format!(
            "unsupported HTTP method `{method}`; expected GET, POST, PATCH, PUT, or DELETE"
        ))
    }
}

/// Validate and normalize an HTTP method supported by [`gcp_http2_request`].
pub fn validate_gcp_http_method(method: &str) -> Result<&'static str, String> {
    match parse_gcp_http_method(method)? {
        reqwest::Method::GET => Ok("GET"),
        reqwest::Method::POST => Ok("POST"),
        reqwest::Method::PATCH => Ok("PATCH"),
        reqwest::Method::PUT => Ok("PUT"),
        reqwest::Method::DELETE => Ok("DELETE"),
        other => Err(format!("unsupported HTTP method `{other}`")),
    }
}

async fn send_request_with_client(
    client: &reqwest::Client,
    method: reqwest::Method,
    url: &str,
    headers: &HashMap<String, String>,
    body: Option<bytes::Bytes>,
    timeout: Duration,
) -> Result<reqwest::Response, reqwest::Error> {
    let mut req = client.request(method, url).timeout(timeout);
    if let Some(payload) = body {
        req = req.body(payload);
    }
    for (k, v) in headers {
        req = req.header(k.as_str(), v.as_str());
    }
    req.send().await
}

/// Execute a connection-pooled HTTP/2 or HTTP/1.1 request and return `(status, lowercase_headers, body)`.
pub async fn gcp_http2_request(
    method: &str,
    url: &str,
    headers: &HashMap<String, String>,
    body: Option<Vec<u8>>,
    timeout_ms: u64,
) -> Result<(u16, HashMap<String, String>, Vec<u8>), String> {
    let parsed_method = parse_gcp_http_method(method)?;
    let method_name = parsed_method.as_str().to_owned();
    let timeout = Duration::from_millis(timeout_ms.max(1));
    let payload = body.map(bytes::Bytes::from);
    let client = if url_is_loopback(url) {
        shared_gcp_direct_http_client()
    } else {
        shared_gcp_http_client()
    };

    let resp = send_request_with_client(client, parsed_method, url, headers, payload, timeout)
        .await
        .map_err(|e| format!("GCP HTTP/2 {method_name} to `{url}` failed: {e}"))?;

    let (parts, body) = http::Response::<reqwest::Body>::from(resp).into_parts();
    let status = parts.status.as_u16();
    let mut out_headers = HashMap::with_capacity(parts.headers.len() + 4);
    for (name, val) in &parts.headers {
        if let Ok(val_str) = val.to_str() {
            out_headers.insert(name.as_str().to_ascii_lowercase(), val_str.to_string());
        }
    }
    let collected = http_body_util::BodyExt::collect(body)
        .await
        .map_err(|e| format!("failed to read GCP HTTP/2 response body from `{url}`: {e}"))?;
    if let Some(trailers) = collected.trailers() {
        for (name, val) in trailers {
            if let Ok(val_str) = val.to_str() {
                out_headers.insert(name.as_str().to_ascii_lowercase(), val_str.to_string());
            }
        }
    }
    Ok((status, out_headers, collected.to_bytes().to_vec()))
}

/// Execute a connection-pooled HTTP/2 or HTTP/1.1 unary POST request and return `(status, lowercase_headers, body)`.
pub async fn gcp_http2_post(
    url: &str,
    headers: &HashMap<String, String>,
    body: Vec<u8>,
    timeout_ms: u64,
) -> Result<(u16, HashMap<String, String>, Vec<u8>), String> {
    gcp_http2_request("POST", url, headers, Some(body), timeout_ms).await
}
