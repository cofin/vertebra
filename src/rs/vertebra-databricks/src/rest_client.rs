//! Databricks Statement Execution REST API v2.0 submit, poll, cancel, and chunk helpers.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use bytes::Bytes;
use reqwest::Method;
use reqwest::header::{AUTHORIZATION, CONTENT_TYPE, USER_AGENT};
use serde_json::Value;
use tokio::time::Instant;
use url::Url;

use crate::client::WorkspaceTls;
use crate::codec::{DatabricksQueryOptions, ResultDisposition, rewrite_positional_params_for_rest};
use crate::download::{PresignedDownloader, add_ca_pem};
use crate::errors::{DatabricksError, sanitize_secret_text};
use crate::rest_models::{
    MAX_INLINE_BYTES, StatementRequest, StatementResponse, StatementResultData, StatementState,
    format_wait_timeout,
};
use crate::token::TokenSource;

const INITIAL_POLL_BACKOFF: Duration = Duration::from_millis(100);
const MAX_POLL_BACKOFF: Duration = Duration::from_millis(2000);
const CANCEL_TIMEOUT: Duration = Duration::from_secs(5);

/// Configuration for [`RestStatementClient`].
#[derive(Clone, Debug)]
pub struct RestClientConfig {
    pub base_url: Url,
    pub warehouse_id: String,
    pub default_catalog: Option<String>,
    pub default_schema: Option<String>,
    pub default_wait_timeout_secs: u64,
    pub default_query_timeout_ms: Option<u64>,
    pub default_disposition: ResultDisposition,
    pub ca_pem: Option<Vec<u8>>,
    pub user_agent: String,
}

struct ActiveStatementGuard {
    slot: Arc<Mutex<Option<String>>>,
}

impl ActiveStatementGuard {
    fn set(slot: &Arc<Mutex<Option<String>>>, statement_id: &str) -> Self {
        {
            let mut guard = slot.lock().unwrap_or_else(PoisonError::into_inner);
            *guard = Some(statement_id.to_string());
        }
        Self {
            slot: Arc::clone(slot),
        }
    }
}

impl Drop for ActiveStatementGuard {
    fn drop(&mut self) {
        let mut guard = self.slot.lock().unwrap_or_else(PoisonError::into_inner);
        *guard = None;
    }
}

/// Pure-Rust client for Databricks Statement Execution REST API v2.0.
pub struct RestStatementClient {
    api_http: reqwest::Client,
    downloader: PresignedDownloader,
    token_source: TokenSource,
    config: RestClientConfig,
    send_compression: AtomicBool,
}

impl RestStatementClient {
    /// Construct a Statement Execution REST API v2.0 client with a single pooled `PresignedDownloader`.
    pub fn new(
        config: RestClientConfig,
        token_source: TokenSource,
    ) -> Result<Self, DatabricksError> {
        Self::new_with_tls(config, token_source, WorkspaceTls::compatible())
    }

    /// Construct a Statement Execution REST API v2.0 client with an explicit workspace TLS policy.
    pub(crate) fn new_with_tls(
        config: RestClientConfig,
        token_source: TokenSource,
        tls: WorkspaceTls,
    ) -> Result<Self, DatabricksError> {
        vertebra_db::install_rustls_provider();
        tls.validate_scheme(&config.base_url)?;
        let is_cleartext = config.base_url.scheme() == "http";
        let mut builder = reqwest::Client::builder().redirect(reqwest::redirect::Policy::none());
        if is_cleartext {
            builder = builder.no_proxy();
        }
        let builder = add_ca_pem(builder, config.ca_pem.as_deref())?;
        let builder = tls.apply_to_workspace_builder(&config.base_url, builder)?;
        let api_http = builder.build().map_err(|err| {
            DatabricksError::Http(format!(
                "failed to build Databricks REST HTTP client: {err}"
            ))
        })?;
        let downloader = PresignedDownloader::new_for_endpoint(
            config.ca_pem.as_deref(),
            &config.user_agent,
            is_cleartext,
        )?;
        Ok(Self {
            api_http,
            downloader,
            token_source,
            config,
            send_compression: AtomicBool::new(true),
        })
    }

    /// Borrow the warehouse API `reqwest::Client`.
    pub fn api_http(&self) -> &reqwest::Client {
        &self.api_http
    }

    /// Borrow optional custom CA PEM bytes configured for this client.
    pub fn ca_pem(&self) -> Option<&[u8]> {
        self.config.ca_pem.as_deref()
    }

    /// Borrow the client configuration.
    pub fn config(&self) -> &RestClientConfig {
        &self.config
    }

    pub(crate) fn downloader(&self) -> &PresignedDownloader {
        &self.downloader
    }

    fn endpoint_url(&self, path: &str) -> Result<Url, DatabricksError> {
        self.config.base_url.join(path).map_err(|err| {
            DatabricksError::InvalidArgument(format!("invalid Databricks REST URL `{path}`: {err}"))
        })
    }

    async fn send_authed(
        &self,
        method: Method,
        url: Url,
        json_body: Option<Bytes>,
        per_request_timeout: Option<Duration>,
    ) -> Result<(u16, Bytes), DatabricksError> {
        let mut token = self.token_source.get_token(false).await?;
        let mut retried_401 = false;

        loop {
            let mut req = self.api_http.request(method.clone(), url.clone());
            req = req.header(AUTHORIZATION, format!("Bearer {token}"));
            if !self.config.user_agent.trim().is_empty() {
                req = req.header(USER_AGENT, self.config.user_agent.trim());
            }
            if let Some(ref body) = json_body {
                req = req
                    .header(CONTENT_TYPE, "application/json")
                    .body(body.clone());
            }
            if let Some(timeout) = per_request_timeout {
                req = req.timeout(timeout);
            }

            let resp = req.send().await.map_err(|err| {
                DatabricksError::Http(sanitize_secret_text(&format!(
                    "Databricks REST request failed: {err}"
                )))
            })?;
            let status = resp.status().as_u16();
            let body = resp.bytes().await.map_err(|err| {
                DatabricksError::Http(sanitize_secret_text(&format!(
                    "failed reading Databricks REST response body: {err}"
                )))
            })?;

            if status == 401 && !retried_401 && self.token_source.is_refreshable() {
                retried_401 = true;
                token = self.token_source.get_token(true).await?;
                continue;
            }

            return Ok((status, body));
        }
    }

    fn parse_api_error(status: u16, body: &[u8], statement_id: Option<String>) -> DatabricksError {
        if let Ok(val) = serde_json::from_slice::<Value>(body) {
            let error_code = val
                .get("error_code")
                .or_else(|| val.get("code"))
                .and_then(Value::as_str)
                .map(str::to_string);
            let message = val
                .get("message")
                .and_then(Value::as_str)
                .map(sanitize_secret_text)
                .unwrap_or_else(|| sanitize_secret_text(&String::from_utf8_lossy(body)));
            let sqlstate = val
                .get("sql_state")
                .or_else(|| val.get("sqlstate"))
                .and_then(Value::as_str)
                .map(str::to_string);
            return DatabricksError::Api {
                status,
                error_code,
                message,
                sqlstate,
                statement_id,
            };
        }
        let text = sanitize_secret_text(String::from_utf8_lossy(body).trim());
        DatabricksError::Api {
            status,
            error_code: None,
            message: if text.is_empty() {
                format!("HTTP {status} from Databricks Statement Execution API")
            } else {
                text
            },
            sqlstate: None,
            statement_id,
        }
    }

    async fn best_effort_cancel(&self, statement_id: &str) {
        if let Ok(url) =
            self.endpoint_url(&format!("/api/2.0/sql/statements/{statement_id}/cancel"))
        {
            let _ = self
                .send_authed(Method::POST, url, None, Some(CANCEL_TIMEOUT))
                .await;
        }
    }

    /// Submit a SQL statement and poll until `SUCCEEDED`, handling `result_compression` and
    /// disposition fallbacks, `401` token refresh, and query timeout cancellation.
    pub async fn submit_and_wait(
        &self,
        sql: &str,
        opts: &DatabricksQueryOptions,
        active_id: &Arc<Mutex<Option<String>>>,
    ) -> Result<StatementResponse, DatabricksError> {
        let (rewritten_sql, rewritten_params) =
            rewrite_positional_params_for_rest(sql, &opts.parameters)?;
        let wait_secs = opts
            .wait_timeout_secs
            .unwrap_or(self.config.default_wait_timeout_secs);
        let wait_timeout = format_wait_timeout(wait_secs)?;
        let query_timeout_ms = opts
            .query_timeout_ms
            .or(self.config.default_query_timeout_ms);
        let deadline = query_timeout_ms.map(|ms| Instant::now() + Duration::from_millis(ms));

        let submit_url = self.endpoint_url("/api/2.0/sql/statements")?;
        let mut disposition = opts.disposition.unwrap_or(self.config.default_disposition);
        let mut use_compression = disposition == ResultDisposition::ExternalLinks
            && self.send_compression.load(Ordering::Relaxed);
        let mut retried_compression = false;
        let mut retried_disposition = false;

        let mut resp: StatementResponse = loop {
            let format = match disposition {
                ResultDisposition::ExternalLinks => "ARROW_STREAM",
                ResultDisposition::Inline => "JSON_ARRAY",
            };
            let request_payload = StatementRequest {
                statement: rewritten_sql.clone(),
                warehouse_id: self.config.warehouse_id.clone(),
                catalog: opts
                    .catalog
                    .clone()
                    .or_else(|| self.config.default_catalog.clone()),
                schema: opts
                    .schema
                    .clone()
                    .or_else(|| self.config.default_schema.clone()),
                parameters: if rewritten_params.is_empty() {
                    None
                } else {
                    Some(rewritten_params.clone())
                },
                disposition: Some(disposition.as_api_str().to_string()),
                format: Some(format.to_string()),
                wait_timeout: Some(wait_timeout.clone()),
                on_wait_timeout: Some("CONTINUE".to_string()),
                byte_limit: opts.byte_limit,
                row_limit: opts.row_limit,
                result_compression: if disposition == ResultDisposition::ExternalLinks
                    && use_compression
                {
                    Some("LZ4_FRAME".to_string())
                } else {
                    None
                },
            };
            let body_bytes = Bytes::from(serde_json::to_vec(&request_payload).map_err(|err| {
                DatabricksError::Codec(format!("failed to serialize statement request: {err}"))
            })?);

            let send_fut =
                self.send_authed(Method::POST, submit_url.clone(), Some(body_bytes), None);
            let (status, resp_bytes) = if let Some(dl) = deadline {
                match tokio::time::timeout_at(dl, send_fut).await {
                    Ok(res) => res?,
                    Err(_) => {
                        return Err(DatabricksError::Timeout(
                            "Databricks statement submission timed out".to_string(),
                        ));
                    }
                }
            } else {
                send_fut.await?
            };

            if (200..300).contains(&status) {
                break serde_json::from_slice::<StatementResponse>(&resp_bytes).map_err(|err| {
                    DatabricksError::Codec(format!(
                        "failed to decode StatementResponse JSON: {err}"
                    ))
                })?;
            }

            let api_err = Self::parse_api_error(status, &resp_bytes, None);
            if let DatabricksError::Api {
                status: err_status,
                ref message,
                ..
            } = api_err
            {
                let lower = message.to_ascii_lowercase();
                if err_status == 400
                    && use_compression
                    && !retried_compression
                    && lower.contains("result_compression")
                {
                    self.send_compression.store(false, Ordering::Relaxed);
                    use_compression = false;
                    retried_compression = true;
                    continue;
                }
                if (err_status == 400 || err_status == 501)
                    && disposition == ResultDisposition::ExternalLinks
                    && !retried_disposition
                    && lower.contains("disposition")
                    && opts.byte_limit.is_none_or(|b| b <= MAX_INLINE_BYTES)
                {
                    disposition = ResultDisposition::Inline;
                    use_compression = false;
                    retried_disposition = true;
                    continue;
                }
            }
            return Err(api_err);
        };

        let _active_guard = ActiveStatementGuard::set(active_id, &resp.statement_id);
        let mut backoff = INITIAL_POLL_BACKOFF;

        loop {
            match resp.status.state {
                StatementState::Succeeded => return Ok(resp),
                StatementState::Failed => {
                    let err_info = resp.status.error.unwrap_or_default();
                    let status_code = if err_info
                        .error_code
                        .as_deref()
                        .is_some_and(|c| c.eq_ignore_ascii_case("INTERNAL_ERROR"))
                    {
                        500
                    } else {
                        400
                    };
                    let msg = err_info
                        .message
                        .as_deref()
                        .map(sanitize_secret_text)
                        .unwrap_or_else(|| "Databricks statement execution failed".to_string());
                    return Err(DatabricksError::Api {
                        status: status_code,
                        error_code: err_info.error_code,
                        message: msg,
                        sqlstate: err_info.sql_state,
                        statement_id: Some(resp.statement_id),
                    });
                }
                StatementState::Canceled => {
                    let msg = resp
                        .status
                        .error
                        .and_then(|e| e.message)
                        .map(|m| sanitize_secret_text(&m))
                        .unwrap_or_else(|| {
                            format!("Databricks statement `{}` was canceled", resp.statement_id)
                        });
                    return Err(DatabricksError::Cancelled(msg));
                }
                StatementState::Closed => {
                    let msg = resp
                        .status
                        .error
                        .and_then(|e| e.message)
                        .map(|m| sanitize_secret_text(&m))
                        .unwrap_or_else(|| {
                            format!("Databricks statement `{}` is closed", resp.statement_id)
                        });
                    return Err(DatabricksError::Api {
                        status: 410,
                        error_code: Some("STATEMENT_CLOSED".to_string()),
                        message: msg,
                        sqlstate: None,
                        statement_id: Some(resp.statement_id),
                    });
                }
                StatementState::Pending | StatementState::Running => {
                    let statement_id = resp.statement_id.clone();
                    if let Some(dl) = deadline {
                        let now = Instant::now();
                        if now >= dl {
                            self.best_effort_cancel(&statement_id).await;
                            return Err(DatabricksError::Timeout(format!(
                                "Databricks statement `{statement_id}` exceeded query timeout"
                            )));
                        }
                        let remaining = dl.saturating_duration_since(now);
                        if remaining <= backoff {
                            tokio::time::sleep(remaining).await;
                            self.best_effort_cancel(&statement_id).await;
                            return Err(DatabricksError::Timeout(format!(
                                "Databricks statement `{statement_id}` exceeded query timeout"
                            )));
                        }
                    }

                    tokio::time::sleep(backoff).await;
                    backoff = (backoff.saturating_mul(2)).min(MAX_POLL_BACKOFF);

                    let poll_url =
                        self.endpoint_url(&format!("/api/2.0/sql/statements/{statement_id}"))?;
                    let poll_fut = self.send_authed(Method::GET, poll_url, None, None);
                    let (status, poll_bytes) = if let Some(dl) = deadline {
                        match tokio::time::timeout_at(dl, poll_fut).await {
                            Ok(res) => res?,
                            Err(_) => {
                                self.best_effort_cancel(&statement_id).await;
                                return Err(DatabricksError::Timeout(format!(
                                    "Databricks statement `{statement_id}` exceeded query timeout"
                                )));
                            }
                        }
                    } else {
                        poll_fut.await?
                    };

                    if !(200..300).contains(&status) {
                        return Err(Self::parse_api_error(
                            status,
                            &poll_bytes,
                            Some(statement_id),
                        ));
                    }
                    resp = serde_json::from_slice::<StatementResponse>(&poll_bytes).map_err(
                        |err| {
                            DatabricksError::Codec(format!(
                                "failed to decode polled StatementResponse JSON: {err}"
                            ))
                        },
                    )?;
                }
            }
        }
    }

    /// Fetch a result chunk by `statement_id` and `chunk_index`.
    pub async fn get_chunk(
        &self,
        statement_id: &str,
        chunk_index: u64,
    ) -> Result<StatementResultData, DatabricksError> {
        let url = self.endpoint_url(&format!(
            "/api/2.0/sql/statements/{statement_id}/result/chunks/{chunk_index}"
        ))?;
        let (status, body) = self.send_authed(Method::GET, url, None, None).await?;
        if !(200..300).contains(&status) {
            return Err(Self::parse_api_error(
                status,
                &body,
                Some(statement_id.to_string()),
            ));
        }
        serde_json::from_slice::<StatementResultData>(&body).map_err(|err| {
            DatabricksError::Codec(format!("failed to decode StatementResultData JSON: {err}"))
        })
    }

    /// Resolve and fetch a `next_chunk_internal_link` relative to `base_url`.
    pub async fn get_internal_link(
        &self,
        path: &str,
    ) -> Result<StatementResultData, DatabricksError> {
        let url = self.endpoint_url(path)?;
        let (status, body) = self.send_authed(Method::GET, url, None, None).await?;
        if !(200..300).contains(&status) {
            return Err(Self::parse_api_error(status, &body, None));
        }
        serde_json::from_slice::<StatementResultData>(&body).map_err(|err| {
            DatabricksError::Codec(format!("failed to decode internal chunk link JSON: {err}"))
        })
    }

    /// Cancel an active or pending Databricks SQL statement.
    pub async fn cancel(&self, statement_id: &str) -> Result<(), DatabricksError> {
        let url = self.endpoint_url(&format!("/api/2.0/sql/statements/{statement_id}/cancel"))?;
        let (status, body) = self.send_authed(Method::POST, url, None, None).await?;
        if !(200..300).contains(&status) {
            return Err(Self::parse_api_error(
                status,
                &body,
                Some(statement_id.to_string()),
            ));
        }
        Ok(())
    }
}
