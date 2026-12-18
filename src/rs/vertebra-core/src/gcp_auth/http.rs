use std::collections::HashMap;
use std::path::Path;
use std::time::Duration;

use jsonwebtoken::{Algorithm, EncodingKey, Header, encode};
use serde::{Deserialize, Serialize};

use super::aws_subject_token::{
    AwsImdsCredentials, build_aws_sigv4_subject_token, parse_aws_region_from_az,
};
use super::cache::ServiceAccountJwtClaims;
use super::source::{extract_subject_token, load_certificate_material, url_is_link_local_metadata};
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
                    let ttl_ms = parsed
                        .expires_in
                        .map(|s| s.saturating_mul(1_000))
                        .unwrap_or(DEFAULT_TOKEN_TTL_MS);
                    Ok((
                        parsed.access_token,
                        now_unix_ms.saturating_add(ttl_ms),
                        quota_project_id.clone(),
                    ))
                }
                GcpAuthSource::ServiceAccount { key, scopes } => {
                    let now_secs = now_unix_ms / 1_000;
                    let scope_str = if scopes.is_empty() {
                        DEFAULT_GCP_SCOPES.join(" ")
                    } else {
                        scopes.join(" ")
                    };
                    let claims = ServiceAccountJwtClaims {
                        iss: &key.client_email,
                        sub: &key.client_email,
                        scope: Some(scope_str),
                        aud: &key.token_uri,
                        iat: now_secs,
                        exp: now_secs + 3600,
                    };
                    let encoding_key = EncodingKey::from_rsa_pem(key.private_key_pem.as_bytes())
                        .map_err(|e| format!("invalid service account RSA private key PEM: {e}"))?;
                    let header = Header::new(Algorithm::RS256);
                    let assertion = encode(&header, &claims, &encoding_key)
                        .map_err(|e| format!("failed to encode service account JWT: {e}"))?;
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
                    let resp = req
                        .send()
                        .await
                        .map_err(|e| format!("Service account OAuth2 token request failed: {e}"))?;
                    if !resp.status().is_success() {
                        return Err(format!(
                            "Service account OAuth2 token request returned HTTP {}",
                            resp.status()
                        ));
                    }
                    let parsed: OAuthTokenResponse = resp
                        .json()
                        .await
                        .map_err(|e| format!("invalid OAuth2 token JSON: {e}"))?;
                    let ttl_ms = parsed
                        .expires_in
                        .map(|s| s.saturating_mul(1_000))
                        .unwrap_or(DEFAULT_TOKEN_TTL_MS);
                    Ok((
                        parsed.access_token,
                        now_unix_ms.saturating_add(ttl_ms),
                        key.quota_project_id.clone(),
                    ))
                }
                GcpAuthSource::MetadataServer {
                    service_account,
                    quota_project_id,
                    endpoint,
                    scopes,
                } => {
                    let url = if scopes.is_empty() {
                        format!(
                            "{}/computeMetadata/v1/instance/service-accounts/{}/token",
                            endpoint.trim_end_matches('/'),
                            service_account
                        )
                    } else {
                        format!(
                            "{}/computeMetadata/v1/instance/service-accounts/{}/token?scopes={}",
                            endpoint.trim_end_matches('/'),
                            service_account,
                            scopes.join(",")
                        )
                    };
                    let resp = self
                        .metadata_client
                        .get(&url)
                        .header("Metadata-Flavor", "Google")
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
                    let ttl_ms = parsed
                        .expires_in
                        .map(|s| s.saturating_mul(1_000))
                        .unwrap_or(DEFAULT_TOKEN_TTL_MS);
                    Ok((
                        parsed.access_token,
                        now_unix_ms.saturating_add(ttl_ms),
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
                    let effective_qp = quota_project_id.clone().or(base_qp);
                    let mut req = self.client.post(&url).bearer_auth(&source_token).json(
                        &IamGenerateTokenRequest {
                            scope: effective_scopes,
                            delegates,
                        },
                    );
                    if let Some(qp) = effective_qp
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    {
                        req = req.header("x-goog-user-project", qp);
                    }
                    let resp = req
                        .send()
                        .await
                        .map_err(|e| format!("IAM generateAccessToken failed: {e}"))?;
                    if !resp.status().is_success() {
                        return Err(format!(
                            "IAM generateAccessToken returned HTTP {}",
                            resp.status()
                        ));
                    }
                    let parsed: IamGenerateTokenResponse = resp
                        .json()
                        .await
                        .map_err(|e| format!("invalid IAM generateAccessToken JSON: {e}"))?;
                    let expires_at_unix_ms = parsed
                        .expire_time
                        .as_deref()
                        .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
                        .map(|dt| dt.timestamp_millis().max(0) as u64)
                        .unwrap_or_else(|| now_unix_ms.saturating_add(DEFAULT_TOKEN_TTL_MS));
                    Ok((parsed.access_token, expires_at_unix_ms, effective_qp))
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
                    let mut req = self.client.post(imp_url).bearer_auth(&sts_token).json(
                        &IamGenerateTokenRequest {
                            scope: effective_scopes,
                            delegates: &[],
                        },
                    );
                    if let Some(qp) = quota_project_id
                        .as_deref()
                        .map(str::trim)
                        .filter(|s| !s.is_empty())
                    {
                        req = req.header("x-goog-user-project", qp);
                    }
                    let resp = req
                        .send()
                        .await
                        .map_err(|e| format!("IAM generateAccessToken failed: {e}"))?;
                    if !resp.status().is_success() {
                        return Err(format!(
                            "IAM generateAccessToken returned HTTP {}",
                            resp.status()
                        ));
                    }
                    let parsed: IamGenerateTokenResponse = resp
                        .json()
                        .await
                        .map_err(|e| format!("invalid IAM generateAccessToken JSON: {e}"))?;
                    let token = parsed.access_token.trim().to_string();
                    if token.is_empty() {
                        return Err(
                            "IAM generateAccessToken returned empty accessToken".to_string()
                        );
                    }
                    let expires_at_unix_ms = parsed
                        .expire_time
                        .as_deref()
                        .and_then(|s| chrono::DateTime::parse_from_rfc3339(s).ok())
                        .map(|dt| dt.timestamp_millis().max(0) as u64)
                        .unwrap_or_else(|| now_unix_ms.saturating_add(DEFAULT_TOKEN_TTL_MS));
                    Ok((token, expires_at_unix_ms, quota_project_id.clone()))
                }
            }
        })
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
        let ttl_ms = parsed
            .expires_in
            .map(|s| s.saturating_mul(1_000))
            .unwrap_or(DEFAULT_TOKEN_TTL_MS);
        Ok((token, now_unix_ms.saturating_add(ttl_ms)))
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
                let resp = req.send().await.map_err(|e| {
                    format!("external_account URL subject token request failed: {e}")
                })?;
                if !resp.status().is_success() {
                    return Err(format!(
                        "external_account URL subject token request returned HTTP {}",
                        resp.status()
                    ));
                }
                let raw = resp.text().await.map_err(|e| {
                    format!("failed to read external_account URL subject token body: {e}")
                })?;
                extract_subject_token(&raw, format)
            }
            ExternalSubjectTokenSource::Aws {
                region_url,
                url,
                regional_cred_verification_url,
                imdsv2_session_token_url,
                ..
            } => {
                let env_region = std::env::var("AWS_REGION")
                    .ok()
                    .or_else(|| std::env::var("AWS_DEFAULT_REGION").ok())
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty());
                let env_ak = std::env::var("AWS_ACCESS_KEY_ID")
                    .ok()
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty());
                let env_sk = std::env::var("AWS_SECRET_ACCESS_KEY")
                    .ok()
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty());
                let env_tok = std::env::var("AWS_SESSION_TOKEN")
                    .ok()
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty());

                let need_imds = env_region.is_none() || env_ak.is_none() || env_sk.is_none();
                let imds_token = if need_imds && let Some(token_url) = imdsv2_session_token_url {
                    let ttl_secs = AWS_IMDSV2_TTL_SECONDS.clamp(1, 21_600);
                    let resp = self
                        .metadata_client
                        .put(token_url)
                        .header("X-aws-ec2-metadata-token-ttl-seconds", ttl_secs.to_string())
                        .send()
                        .await
                        .map_err(|e| format!("AWS IMDSv2 session token request failed: {e}"))?;
                    if !resp.status().is_success() {
                        return Err(format!(
                            "AWS IMDSv2 session token request returned HTTP {}",
                            resp.status()
                        ));
                    }
                    let tok = resp
                        .text()
                        .await
                        .map_err(|e| format!("failed to read AWS IMDSv2 session token: {e}"))?;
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
                        let mut req = self.metadata_client.get(r_url);
                        if let Some(ref tok) = imds_token {
                            req = req.header("X-aws-ec2-metadata-token", tok);
                        }
                        let resp = req
                            .send()
                            .await
                            .map_err(|e| format!("AWS region_url request failed: {e}"))?;
                        if !resp.status().is_success() {
                            return Err(format!("AWS region_url returned HTTP {}", resp.status()));
                        }
                        let body = resp
                            .text()
                            .await
                            .map_err(|e| format!("failed to read AWS region_url response: {e}"))?;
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
                    let mut req = self.metadata_client.get(creds_url);
                    if let Some(ref tok) = imds_token {
                        req = req.header("X-aws-ec2-metadata-token", tok);
                    }
                    let resp = req
                        .send()
                        .await
                        .map_err(|e| format!("AWS IMDS credentials request failed: {e}"))?;
                    if !resp.status().is_success() {
                        return Err(format!(
                            "AWS IMDS credentials request returned HTTP {}",
                            resp.status()
                        ));
                    }
                    let first_body = resp
                        .text()
                        .await
                        .map_err(|e| format!("failed to read AWS IMDS response: {e}"))?;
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
                        let mut role_req = self.metadata_client.get(&role_url);
                        if let Some(ref tok) = imds_token {
                            role_req = role_req.header("X-aws-ec2-metadata-token", tok);
                        }
                        let role_resp = role_req
                            .send()
                            .await
                            .map_err(|e| format!("AWS IMDS role credentials failed: {e}"))?;
                        if !role_resp.status().is_success() {
                            return Err(format!(
                                "AWS IMDS role credentials returned HTTP {}",
                                role_resp.status()
                            ));
                        }
                        role_resp
                            .text()
                            .await
                            .map_err(|e| format!("failed to read AWS IMDS role credentials: {e}"))?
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

fn shared_gcp_http_client() -> &'static reqwest::Client {
    GCP_HTTP2_CLIENT.get_or_init(|| {
        reqwest::Client::builder()
            .pool_idle_timeout(Duration::from_secs(90))
            .tcp_nodelay(true)
            .build()
            .unwrap_or_else(|_| reqwest::Client::new())
    })
}

fn shared_gcp_direct_http_client() -> &'static reqwest::Client {
    GCP_HTTP2_DIRECT_CLIENT.get_or_init(|| {
        reqwest::Client::builder()
            .no_proxy()
            .pool_idle_timeout(Duration::from_secs(90))
            .tcp_nodelay(true)
            .build()
            .unwrap_or_else(|_| reqwest::Client::new())
    })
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
