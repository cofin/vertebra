//! Pooled unauthenticated downloader for Snowflake presigned cloud-storage result chunks.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use reqwest::header::{HeaderName, HeaderValue, LOCATION};
use url::Url;
use vertebra_core::TlsProfile;

use crate::arrow_ipc::DEFAULT_MAX_DECOMPRESSED_CHUNK_BYTES;
use crate::errors::{SnowflakeError, sanitize_secret_text};

/// Maximum number of presigned result partitions downloaded concurrently.
pub const PRESIGNED_PREFETCH_CONCURRENCY: usize = 4;

/// Maximum number of manual redirect hops followed when downloading a presigned chunk.
pub const MAX_PRESIGNED_REDIRECTS: usize = 5;

const PRESIGNED_CONNECT_TIMEOUT: Duration = Duration::from_secs(30);
const PRESIGNED_READ_TIMEOUT: Duration = Duration::from_secs(60);
const PRESIGNED_REQUEST_TIMEOUT: Duration = Duration::from_secs(300);
const MAX_PRESIGNED_ERROR_BODY_BYTES: usize = 16 * 1024;
const SSE_C_KEY_HEADER_PREFIXES: &[&str] = &[
    "x-amz-server-side-encryption-customer-key",
    "x-ms-encryption-key",
    "x-goog-encryption-key",
];

fn is_cross_origin_stripped_key_header(name: &str) -> bool {
    SSE_C_KEY_HEADER_PREFIXES
        .iter()
        .any(|prefix| name.starts_with(prefix))
}

/// Failure returned by [`PresignedDownloader::download`], distinguishing expired links (`403`/`404`).
#[derive(Debug)]
pub enum DownloadError {
    Expired { status: u16, message: String },
    Other(SnowflakeError),
}

impl DownloadError {
    /// Convert this download error into a [`SnowflakeError`].
    #[must_use]
    pub fn into_snowflake_error(self) -> SnowflakeError {
        match self {
            Self::Expired { status, message } => SnowflakeError::Api {
                status,
                code: Some("PRESIGNED_LINK_EXPIRED".to_string()),
                sqlstate: None,
                message,
                statement_handle: None,
            },
            Self::Other(err) => err,
        }
    }
}

pub(crate) fn add_ca_pem(
    mut builder: reqwest::ClientBuilder,
    ca_pem: Option<&[u8]>,
) -> Result<reqwest::ClientBuilder, SnowflakeError> {
    if let Some(pem) = ca_pem
        && !pem.is_empty()
    {
        let certs = reqwest::Certificate::from_pem_bundle(pem).map_err(|err| {
            SnowflakeError::InvalidArgument(format!("invalid CA PEM bundle: {err}"))
        })?;
        if certs.is_empty() {
            return Err(SnowflakeError::InvalidArgument(
                "invalid CA PEM bundle: no PEM certificate blocks found".to_string(),
            ));
        }
        for cert in certs {
            builder = builder.add_root_certificate(cert);
        }
    }
    Ok(builder)
}

fn is_forbidden_presigned_header(name: &str) -> bool {
    name.eq_ignore_ascii_case("authorization")
        || name.eq_ignore_ascii_case("x-snowflake-authorization-token-type")
        || name.eq_ignore_ascii_case("proxy-authorization")
        || name.eq_ignore_ascii_case("cookie")
}

/// Resolve and validate a presigned redirect target against scheme, host, TLS profile, and HTTPS downgrade rules.
pub fn validate_redirect_target(
    current_url: &Url,
    location: &str,
    tls_profile: TlsProfile,
) -> Result<Url, DownloadError> {
    let next_url = current_url.join(location).map_err(|err| {
        DownloadError::Other(SnowflakeError::Http(sanitize_secret_text(&format!(
            "invalid presigned redirect Location `{location}`: {err}"
        ))))
    })?;
    validate_presigned_url(&next_url, tls_profile)?;
    if current_url.scheme() == "https" && next_url.scheme() == "http" {
        return Err(DownloadError::Other(SnowflakeError::Http(
            sanitize_secret_text(&format!(
                "presigned redirect downgraded from https:// to http:// at {next_url}"
            )),
        )));
    }
    Ok(next_url)
}

fn validate_presigned_url(url: &Url, tls_profile: TlsProfile) -> Result<(), DownloadError> {
    let scheme = url.scheme();
    if !matches!(scheme, "http" | "https") {
        return Err(DownloadError::Other(SnowflakeError::InvalidArgument(
            format!(
                "unsupported presigned URL scheme `{scheme}` for `{}`",
                sanitize_secret_text(url.as_str())
            ),
        )));
    }
    if tls_profile == TlsProfile::Strict && scheme != "https" {
        return Err(DownloadError::Other(SnowflakeError::InvalidArgument(
            format!(
                "presigned download under tls_profile='strict' requires https:// URL, got `{}`",
                sanitize_secret_text(url.as_str())
            ),
        )));
    }
    if url.host_str().is_none_or(str::is_empty) {
        return Err(DownloadError::Other(SnowflakeError::InvalidArgument(
            format!(
                "presigned URL `{}` is missing a hostname",
                sanitize_secret_text(url.as_str())
            ),
        )));
    }
    Ok(())
}

async fn read_bounded_body(
    mut resp: reqwest::Response,
    max_bytes: usize,
    url: &Url,
    truncate_on_limit: bool,
) -> Result<Bytes, DownloadError> {
    let mut buf = Vec::new();
    while let Some(chunk) = resp.chunk().await.map_err(|err| {
        DownloadError::Other(SnowflakeError::Http(sanitize_secret_text(&format!(
            "failed reading presigned response body from {url}: {err}"
        ))))
    })? {
        if buf.len().saturating_add(chunk.len()) > max_bytes {
            if truncate_on_limit {
                let remaining = max_bytes.saturating_sub(buf.len());
                buf.extend_from_slice(&chunk[..remaining]);
                break;
            }
            return Err(DownloadError::Other(SnowflakeError::Codec(
                sanitize_secret_text(&format!(
                    "presigned chunk body from {url} exceeded maximum size of {max_bytes} bytes"
                )),
            )));
        }
        buf.extend_from_slice(&chunk);
    }
    Ok(Bytes::from(buf))
}

/// Pooled HTTP client for downloading presigned S3, Azure Blob, and GCS Arrow result chunks.
///
/// Never sends `Authorization`, `X-Snowflake-Authorization-Token-Type`, `Proxy-Authorization`, or
/// `Cookie` headers on initial or redirected requests, strips SSE-C customer key headers across
/// cross-origin redirects, and forbids `https://` to `http://` redirect downgrades.
#[derive(Clone, Debug)]
pub struct PresignedDownloader {
    client: reqwest::Client,
    user_agent: Arc<str>,
    tls_profile: TlsProfile,
    max_response_bytes: usize,
}

impl PresignedDownloader {
    /// Construct a pooled unauthenticated downloader with manual redirect handling and optional CA PEM.
    pub fn new(ca_pem: Option<&[u8]>, user_agent: &str) -> Result<Self, SnowflakeError> {
        Self::new_inner(
            ca_pem,
            user_agent,
            TlsProfile::Compatible,
            false,
            DEFAULT_MAX_DECOMPRESSED_CHUNK_BYTES,
        )
    }

    /// Construct a pooled unauthenticated downloader configured with an explicit [`TlsProfile`] and byte cap.
    pub fn new_with_tls(
        ca_pem: Option<&[u8]>,
        user_agent: &str,
        tls_profile: TlsProfile,
        max_response_bytes: usize,
    ) -> Result<Self, SnowflakeError> {
        Self::new_inner(ca_pem, user_agent, tls_profile, false, max_response_bytes)
    }

    pub(crate) fn new_for_endpoint(
        ca_pem: Option<&[u8]>,
        user_agent: &str,
        tls_profile: TlsProfile,
        no_proxy: bool,
        max_response_bytes: usize,
    ) -> Result<Self, SnowflakeError> {
        Self::new_inner(
            ca_pem,
            user_agent,
            tls_profile,
            no_proxy,
            max_response_bytes,
        )
    }

    fn new_inner(
        ca_pem: Option<&[u8]>,
        user_agent: &str,
        tls_profile: TlsProfile,
        no_proxy: bool,
        max_response_bytes: usize,
    ) -> Result<Self, SnowflakeError> {
        if max_response_bytes == 0 {
            return Err(SnowflakeError::Config(
                "presigned downloader max_response_bytes must be greater than zero".to_string(),
            ));
        }
        vertebra_db::install_rustls_provider();
        let mut builder = reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .connect_timeout(PRESIGNED_CONNECT_TIMEOUT)
            .read_timeout(PRESIGNED_READ_TIMEOUT)
            .timeout(PRESIGNED_REQUEST_TIMEOUT);
        if no_proxy {
            builder = builder.no_proxy();
        }
        if tls_profile == TlsProfile::Strict {
            let options = vertebra_core::tls::TlsClientConfigOptions {
                profile: TlsProfile::Strict,
                ca_pem: ca_pem.filter(|pem| !pem.is_empty()),
                ca_root_mode: vertebra_core::tls::CaRootMode::Extend,
                strict_ca_pem: true,
                extra_der_roots: &[],
                client_certs: None,
                alpn_protocols: Vec::new(),
            };
            let tls_config =
                vertebra_core::tls::build_rustls_client_config(&options).map_err(|err| {
                    SnowflakeError::Config(format!(
                        "invalid strict TLS config for presigned downloader: {err}"
                    ))
                })?;
            builder = builder.tls_backend_preconfigured(tls_config);
        } else {
            builder = add_ca_pem(builder, ca_pem)?;
        }
        let client = builder.build().map_err(|err| {
            SnowflakeError::Http(format!("failed to construct presigned HTTP client: {err}"))
        })?;
        Ok(Self {
            client,
            user_agent: Arc::from(user_agent.trim()),
            tls_profile,
            max_response_bytes,
        })
    }

    /// Download a presigned result chunk without attaching `Authorization`, stripping sensitive
    /// auth/cookie headers on all hops, stripping SSE-C encryption key headers on cross-origin
    /// redirects, rejecting `https://` -> `http://` downgrades, and enforcing bounded body sizes.
    pub async fn download(
        &self,
        url: &str,
        headers: Option<&HashMap<String, String>>,
    ) -> Result<Bytes, DownloadError> {
        let mut current_url = Url::parse(url).map_err(|err| {
            DownloadError::Other(SnowflakeError::InvalidArgument(format!(
                "invalid presigned URL `{}`: {err}",
                sanitize_secret_text(url)
            )))
        })?;
        validate_presigned_url(&current_url, self.tls_profile)?;
        let initial_origin = current_url.origin();

        let mut filtered_headers: Vec<(HeaderName, HeaderValue)> = Vec::new();
        if let Some(raw_headers) = headers {
            for (k, v) in raw_headers {
                if is_forbidden_presigned_header(k) {
                    continue;
                }
                let name = HeaderName::from_bytes(k.as_bytes()).map_err(|err| {
                    DownloadError::Other(SnowflakeError::InvalidArgument(format!(
                        "invalid presigned link header name `{k}`: {err}"
                    )))
                })?;
                let val = HeaderValue::from_str(v).map_err(|err| {
                    DownloadError::Other(SnowflakeError::InvalidArgument(format!(
                        "invalid presigned link header value for `{k}`: {err}"
                    )))
                })?;
                filtered_headers.push((name, val));
            }
        }

        for hop in 0..=MAX_PRESIGNED_REDIRECTS {
            let same_origin = current_url.origin() == initial_origin;
            let mut req = self.client.get(current_url.clone());
            if !self.user_agent.is_empty() {
                req = req.header(reqwest::header::USER_AGENT, self.user_agent.as_ref());
            }
            for (name, val) in &filtered_headers {
                if !same_origin && is_cross_origin_stripped_key_header(name.as_str()) {
                    continue;
                }
                req = req.header(name, val);
            }

            let resp = req.send().await.map_err(|err| {
                DownloadError::Other(SnowflakeError::Http(sanitize_secret_text(&format!(
                    "presigned download failed for {current_url}: {err}"
                ))))
            })?;

            let status = resp.status();
            if status.is_redirection() {
                if hop == MAX_PRESIGNED_REDIRECTS {
                    return Err(DownloadError::Other(SnowflakeError::Http(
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
                        DownloadError::Other(SnowflakeError::Http(sanitize_secret_text(&format!(
                            "presigned redirect ({status}) missing Location header at {current_url}"
                        ))))
                    })?;
                let next_url = validate_redirect_target(&current_url, location, self.tls_profile)?;
                current_url = next_url;
                continue;
            }

            if status.is_success() {
                return read_bounded_body(resp, self.max_response_bytes, &current_url, false).await;
            }

            let code = status.as_u16();
            let err_bytes =
                read_bounded_body(resp, MAX_PRESIGNED_ERROR_BODY_BYTES, &current_url, true)
                    .await
                    .unwrap_or_default();
            let body_text = String::from_utf8_lossy(&err_bytes);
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
            return Err(DownloadError::Other(SnowflakeError::Api {
                status: code,
                code: None,
                sqlstate: None,
                message,
                statement_handle: None,
            }));
        }

        Err(DownloadError::Other(SnowflakeError::Http(
            "presigned download exceeded redirect limit".to_string(),
        )))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rejects_invalid_ca_pem_invalid_url_and_strict_http() {
        assert!(matches!(
            PresignedDownloader::new(Some(b"not-a-cert"), "test"),
            Err(SnowflakeError::InvalidArgument(_))
        ));
        let dl = PresignedDownloader::new(None, "test").expect("downloader");
        let strict_dl = PresignedDownloader::new_with_tls(
            None,
            "test",
            TlsProfile::Strict,
            DEFAULT_MAX_DECOMPRESSED_CHUNK_BYTES,
        )
        .expect("strict downloader");
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let err = rt
            .block_on(dl.download("://not-a-url", None))
            .expect_err("invalid url");
        assert!(matches!(
            err,
            DownloadError::Other(SnowflakeError::InvalidArgument(_))
        ));
        let scheme_err = rt
            .block_on(dl.download("file:///etc/passwd", None))
            .expect_err("non-http scheme");
        assert!(matches!(
            scheme_err,
            DownloadError::Other(SnowflakeError::InvalidArgument(_))
        ));
        let strict_err = rt
            .block_on(strict_dl.download("http://127.0.0.1:8080/chunk", None))
            .expect_err("strict rejects http");
        assert!(matches!(
            strict_err,
            DownloadError::Other(SnowflakeError::InvalidArgument(_))
        ));
    }
}
