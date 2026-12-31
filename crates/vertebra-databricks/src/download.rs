//! Pooled unauthenticated downloader for Databricks presigned cloud-storage result links.

use std::collections::HashMap;
use std::sync::Arc;

use bytes::Bytes;
use reqwest::header::{HeaderName, HeaderValue, LOCATION};
use url::Url;

use crate::errors::{DatabricksError, sanitize_secret_text};

/// Maximum number of presigned result chunks downloaded concurrently.
pub const PRESIGNED_PREFETCH_CONCURRENCY: usize = 4;

/// Maximum number of manual redirect hops followed when downloading a presigned link.
pub const MAX_PRESIGNED_REDIRECTS: usize = 5;

/// Failure returned by [`PresignedDownloader::download`], distinguishing expired links (`403`/`404`).
#[derive(Debug)]
pub enum DownloadError {
    Expired { status: u16, message: String },
    Other(DatabricksError),
}

impl DownloadError {
    /// Convert this download error into a [`DatabricksError`].
    pub fn into_databricks_error(self) -> DatabricksError {
        match self {
            Self::Expired { status, message } => DatabricksError::Api {
                status,
                error_code: Some("PRESIGNED_LINK_EXPIRED".to_string()),
                message,
                sqlstate: None,
                statement_id: None,
            },
            Self::Other(err) => err,
        }
    }
}

pub(crate) fn add_ca_pem(
    mut builder: reqwest::ClientBuilder,
    ca_pem: Option<&[u8]>,
) -> Result<reqwest::ClientBuilder, DatabricksError> {
    if let Some(pem) = ca_pem
        && !pem.is_empty()
    {
        let certs = reqwest::Certificate::from_pem_bundle(pem).map_err(|err| {
            DatabricksError::InvalidArgument(format!("invalid CA PEM bundle: {err}"))
        })?;
        if certs.is_empty() {
            return Err(DatabricksError::InvalidArgument(
                "invalid CA PEM bundle: no PEM certificate blocks found".to_string(),
            ));
        }
        for cert in certs {
            builder = builder.add_root_certificate(cert);
        }
    }
    Ok(builder)
}

/// Pooled HTTP client for downloading presigned S3, ADLS, and GCS result chunks.
///
/// Never sends `Authorization` headers on either the initial request or any redirect hop.
#[derive(Clone, Debug)]
pub struct PresignedDownloader {
    client: reqwest::Client,
    user_agent: Arc<str>,
}

impl PresignedDownloader {
    /// Construct a pooled unauthenticated downloader with manual redirect handling and optional custom CA PEM.
    pub fn new(ca_pem: Option<&[u8]>, user_agent: &str) -> Result<Self, DatabricksError> {
        Self::new_inner(ca_pem, user_agent, false)
    }

    pub(crate) fn new_for_endpoint(
        ca_pem: Option<&[u8]>,
        user_agent: &str,
        no_proxy: bool,
    ) -> Result<Self, DatabricksError> {
        Self::new_inner(ca_pem, user_agent, no_proxy)
    }

    fn new_inner(
        ca_pem: Option<&[u8]>,
        user_agent: &str,
        no_proxy: bool,
    ) -> Result<Self, DatabricksError> {
        vertebra_db::install_rustls_provider();
        let mut builder = reqwest::Client::builder().redirect(reqwest::redirect::Policy::none());
        if no_proxy {
            builder = builder.no_proxy();
        }
        let builder = add_ca_pem(builder, ca_pem)?;
        let client = builder.build().map_err(|err| {
            DatabricksError::Http(format!("failed to construct presigned HTTP client: {err}"))
        })?;
        Ok(Self {
            client,
            user_agent: Arc::from(user_agent.trim()),
        })
    }

    /// Download a presigned result chunk without attaching `Authorization`, dropping any
    /// `authorization` entry from `headers` and following up to 5 redirect hops manually.
    pub async fn download(
        &self,
        url: &str,
        headers: Option<&HashMap<String, String>>,
    ) -> Result<Bytes, DownloadError> {
        let mut current_url = Url::parse(url).map_err(|err| {
            DownloadError::Other(DatabricksError::InvalidArgument(format!(
                "invalid presigned URL `{}`: {err}",
                sanitize_secret_text(url)
            )))
        })?;

        let mut filtered_headers: Vec<(HeaderName, HeaderValue)> = Vec::new();
        if let Some(raw_headers) = headers {
            for (k, v) in raw_headers {
                if k.eq_ignore_ascii_case("authorization") {
                    continue;
                }
                let name = HeaderName::from_bytes(k.as_bytes()).map_err(|err| {
                    DownloadError::Other(DatabricksError::InvalidArgument(format!(
                        "invalid presigned link header name `{k}`: {err}"
                    )))
                })?;
                let val = HeaderValue::from_str(v).map_err(|err| {
                    DownloadError::Other(DatabricksError::InvalidArgument(format!(
                        "invalid presigned link header value for `{k}`: {err}"
                    )))
                })?;
                filtered_headers.push((name, val));
            }
        }

        for hop in 0..=MAX_PRESIGNED_REDIRECTS {
            let mut req = self.client.get(current_url.clone());
            if !self.user_agent.is_empty() {
                req = req.header(reqwest::header::USER_AGENT, self.user_agent.as_ref());
            }
            for (name, val) in &filtered_headers {
                req = req.header(name, val);
            }

            let resp = req.send().await.map_err(|err| {
                DownloadError::Other(DatabricksError::Http(sanitize_secret_text(&format!(
                    "presigned download failed for {}: {err}",
                    current_url
                ))))
            })?;

            let status = resp.status();
            if status.is_redirection() {
                if hop == MAX_PRESIGNED_REDIRECTS {
                    return Err(DownloadError::Other(DatabricksError::Http(
                        sanitize_secret_text(&format!(
                            "presigned download exceeded maximum of {MAX_PRESIGNED_REDIRECTS} redirects at {current_url}"
                        )),
                    )));
                }
                let location = resp
                    .headers()
                    .get(LOCATION)
                    .and_then(|v| v.to_str().ok())
                    .ok_or_else(|| {
                        DownloadError::Other(DatabricksError::Http(sanitize_secret_text(&format!(
                            "presigned redirect ({status}) missing Location header at {current_url}"
                        ))))
                    })?;
                current_url = current_url.join(location).map_err(|err| {
                    DownloadError::Other(DatabricksError::Http(sanitize_secret_text(&format!(
                        "invalid presigned redirect Location `{location}`: {err}"
                    ))))
                })?;
                continue;
            }

            if status.is_success() {
                return resp.bytes().await.map_err(|err| {
                    DownloadError::Other(DatabricksError::Http(sanitize_secret_text(&format!(
                        "failed reading presigned chunk body from {current_url}: {err}"
                    ))))
                });
            }

            let code = status.as_u16();
            let body_text = resp.text().await.unwrap_or_default();
            let message = sanitize_secret_text(&format!(
                "presigned download HTTP {code} for {current_url}: {}",
                body_text.trim()
            ));
            if code == 403 || code == 404 {
                return Err(DownloadError::Expired {
                    status: code,
                    message,
                });
            }
            return Err(DownloadError::Other(DatabricksError::Api {
                status: code,
                error_code: None,
                message,
                sqlstate: None,
                statement_id: None,
            }));
        }

        Err(DownloadError::Other(DatabricksError::Http(
            "presigned download exceeded redirect limit".to_string(),
        )))
    }
}
