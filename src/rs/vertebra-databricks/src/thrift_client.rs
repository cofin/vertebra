//! HiveServer2 Thrift over HTTP transport, lazy session reuse, and statement execution lifecycle.

use std::sync::atomic::{AtomicI32, Ordering};
use std::sync::{Arc, Mutex, PoisonError};
use std::time::Duration;

use bytes::Bytes;
use reqwest::header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE, USER_AGENT};
use tokio::sync::Mutex as AsyncMutex;
use tokio::time::Instant;
use url::Url;

use crate::client::WorkspaceTls;
use crate::codec::DatabricksQueryOptions;
use crate::download::{PresignedDownloader, add_ca_pem};
use crate::errors::{DatabricksError, sanitize_secret_text};
use crate::thrift_decode::{
    FetchResultsPage, OperationStatus, ResultSetMetadata, TOperationState,
    decode_execute_statement_resp, decode_open_session_resp, decode_operation_status_resp,
    decode_result_set_metadata_resp, decode_status_only_resp,
};
use crate::thrift_types::{
    TOperationHandle, TSessionHandle, TSparkGetDirectResults, TStatus, encode_cancel_operation_req,
    encode_close_operation_req, encode_close_session_req, encode_execute_statement_req,
    encode_get_operation_status_req, encode_get_result_set_metadata_req, encode_open_session_req,
    is_invalid_handle_error, spark_parameters,
};
use crate::token::TokenSource;

/// Default maximum row count requested per Thrift `FetchResults` or `TSparkGetDirectResults` RPC.
pub const DEFAULT_THRIFT_FETCH_ROWS: i64 = 10_000;

const INITIAL_POLL_BACKOFF: Duration = Duration::from_millis(100);
const MAX_POLL_BACKOFF: Duration = Duration::from_millis(2000);
const CANCEL_CLOSE_TIMEOUT: Duration = Duration::from_secs(5);

/// Configuration for [`ThriftHttpClient`].
#[derive(Clone, Debug)]
pub struct ThriftClientConfig {
    pub endpoint_url: Url,
    pub default_catalog: Option<String>,
    pub default_schema: Option<String>,
    pub default_query_timeout_ms: Option<u64>,
    pub fetch_rows_per_rpc: i64,
    pub ca_pem: Option<Vec<u8>>,
    pub user_agent: String,
}

/// Completed Thrift operation ready for result page consumption.
#[derive(Debug)]
pub struct ThriftOperation {
    pub handle: TOperationHandle,
    pub metadata: Option<ResultSetMetadata>,
    pub first_page: Option<FetchResultsPage>,
    pub closed_by_server: bool,
}

struct ActiveOperationGuard {
    slot: Arc<Mutex<Option<TOperationHandle>>>,
}

impl ActiveOperationGuard {
    fn set(slot: &Arc<Mutex<Option<TOperationHandle>>>, op: TOperationHandle) -> Self {
        {
            let mut guard = slot.lock().unwrap_or_else(PoisonError::into_inner);
            *guard = Some(op);
        }
        Self {
            slot: Arc::clone(slot),
        }
    }
}

impl Drop for ActiveOperationGuard {
    fn drop(&mut self) {
        let mut guard = self.slot.lock().unwrap_or_else(PoisonError::into_inner);
        *guard = None;
    }
}

/// Pure-Rust HiveServer2 Thrift-over-HTTP client with lazy session reuse and a pooled Cloud Fetch downloader.
pub struct ThriftHttpClient {
    api_http: reqwest::Client,
    downloader: PresignedDownloader,
    token_source: TokenSource,
    config: ThriftClientConfig,
    seq: AtomicI32,
    session: AsyncMutex<Option<TSessionHandle>>,
}

impl ThriftHttpClient {
    /// Construct a Thrift-over-HTTP client with a single pooled [`PresignedDownloader`].
    pub fn new(
        config: ThriftClientConfig,
        token_source: TokenSource,
    ) -> Result<Self, DatabricksError> {
        Self::new_with_tls(config, token_source, WorkspaceTls::compatible())
    }

    /// Construct a Thrift-over-HTTP client with an explicit workspace TLS policy.
    pub(crate) fn new_with_tls(
        config: ThriftClientConfig,
        token_source: TokenSource,
        tls: WorkspaceTls,
    ) -> Result<Self, DatabricksError> {
        vertebra_db::install_rustls_provider();
        tls.validate_scheme(&config.endpoint_url)?;
        let is_cleartext = config.endpoint_url.scheme() == "http";
        let mut builder = reqwest::Client::builder().redirect(reqwest::redirect::Policy::none());
        if is_cleartext {
            builder = builder.no_proxy();
        }
        let builder = add_ca_pem(builder, config.ca_pem.as_deref())?;
        let builder = tls.apply_to_workspace_builder(&config.endpoint_url, builder)?;
        let api_http = builder.build().map_err(|err| {
            DatabricksError::Http(format!(
                "failed to build Databricks Thrift HTTP client: {err}"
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
            seq: AtomicI32::new(1),
            session: AsyncMutex::new(None),
        })
    }

    pub(crate) fn downloader(&self) -> &PresignedDownloader {
        &self.downloader
    }

    pub(crate) fn next_seq(&self) -> i32 {
        self.seq.fetch_add(1, Ordering::Relaxed)
    }

    pub(crate) fn config(&self) -> &ThriftClientConfig {
        &self.config
    }

    /// Execute one raw `TBinaryProtocol` RPC over HTTP `POST` with an optional per-request timeout.
    pub async fn call_with_timeout(
        &self,
        body: Vec<u8>,
        timeout: Option<Duration>,
    ) -> Result<Bytes, DatabricksError> {
        let payload = Bytes::from(body);
        let mut token = self.token_source.get_token(false).await?;
        let mut retried_401 = false;

        loop {
            let mut req = self
                .api_http
                .post(self.config.endpoint_url.clone())
                .header(CONTENT_TYPE, "application/x-thrift")
                .header(ACCEPT, "application/x-thrift")
                .header(AUTHORIZATION, format!("Bearer {token}"))
                .body(payload.clone());

            if !self.config.user_agent.trim().is_empty() {
                req = req.header(USER_AGENT, self.config.user_agent.trim());
            }
            if let Some(dur) = timeout {
                req = req.timeout(dur);
            }

            let resp = req
                .send()
                .await
                .map_err(|err| Self::map_reqwest_error("Databricks Thrift HTTP request", err))?;

            let status = resp.status().as_u16();
            let thrift_err_header = resp
                .headers()
                .get("x-thriftserver-error-message")
                .and_then(|v| v.to_str().ok())
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string);

            let resp_bytes = resp.bytes().await.map_err(|err| {
                Self::map_reqwest_error("reading Databricks Thrift HTTP response body", err)
            })?;

            if status == 401 && !retried_401 && self.token_source.is_refreshable() {
                retried_401 = true;
                token = self.token_source.get_token(true).await?;
                continue;
            }

            if !(200..300).contains(&status) {
                let raw_msg = thrift_err_header.unwrap_or_else(|| {
                    let body_text = String::from_utf8_lossy(&resp_bytes);
                    let trimmed = body_text.trim();
                    if trimmed.is_empty() {
                        format!("HTTP {status} from Databricks Thrift endpoint")
                    } else {
                        trimmed.to_string()
                    }
                });
                return Err(DatabricksError::Api {
                    status,
                    error_code: None,
                    message: sanitize_secret_text(&raw_msg),
                    sqlstate: None,
                    statement_id: None,
                });
            }

            return Ok(resp_bytes);
        }
    }

    /// Execute one raw `TBinaryProtocol` RPC over HTTP `POST`, retrying once on HTTP `401`.
    pub(crate) async fn call(&self, body: Vec<u8>) -> Result<Bytes, DatabricksError> {
        self.call_with_timeout(body, None).await
    }

    async fn clear_cached_session(&self) {
        let mut guard = self.session.lock().await;
        *guard = None;
    }

    async fn handle_status_check(&self, status: &TStatus) -> Result<(), DatabricksError> {
        if status.is_invalid_handle() {
            self.clear_cached_session().await;
        }
        status.check()
    }

    async fn ensure_session(
        &self,
        catalog: Option<&str>,
        schema: Option<&str>,
    ) -> Result<TSessionHandle, DatabricksError> {
        let mut guard = self.session.lock().await;
        if let Some(ref existing) = *guard {
            return Ok(existing.clone());
        }

        let req = encode_open_session_req(self.next_seq(), catalog, schema)?;
        let resp_bytes = self.call(req).await?;
        let resp = decode_open_session_resp(&resp_bytes)?;
        resp.status.check()?;
        let handle = resp.session.ok_or_else(|| {
            DatabricksError::Codec("OpenSession reply missing sessionHandle".to_string())
        })?;
        *guard = Some(handle.clone());
        Ok(handle)
    }

    async fn best_effort_cancel(&self, op: &TOperationHandle) {
        if let Ok(req) = encode_cancel_operation_req(self.next_seq(), op) {
            let _ = self
                .call_with_timeout(req, Some(CANCEL_CLOSE_TIMEOUT))
                .await;
        }
    }

    async fn best_effort_close(&self, op: &TOperationHandle, closed_by_server: bool) {
        if closed_by_server {
            return;
        }
        if let Ok(req) = encode_close_operation_req(self.next_seq(), op) {
            let _ = self
                .call_with_timeout(req, Some(CANCEL_CLOSE_TIMEOUT))
                .await;
        }
    }

    fn map_reqwest_error(context: &str, err: reqwest::Error) -> DatabricksError {
        if err.is_timeout() {
            DatabricksError::Timeout(sanitize_secret_text(&format!("{context} timed out: {err}")))
        } else {
            DatabricksError::Http(sanitize_secret_text(&format!("{context} failed: {err}")))
        }
    }

    fn operation_status_message(op_status: &OperationStatus, default_msg: &str) -> String {
        op_status
            .error_message
            .as_deref()
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(sanitize_secret_text)
            .unwrap_or_else(|| default_msg.to_string())
    }

    fn operation_state_error(op_status: &OperationStatus, default_msg: &str) -> DatabricksError {
        DatabricksError::Thrift {
            message: Self::operation_status_message(op_status, default_msg),
            sqlstate: op_status.sql_state.clone(),
            error_code: op_status.error_code,
        }
    }

    fn operation_timeout_error(op_status: &OperationStatus, default_msg: &str) -> DatabricksError {
        DatabricksError::Timeout(Self::operation_status_message(op_status, default_msg))
    }

    /// Execute a SQL statement over Thrift-over-HTTP, handling `directResults`, polling,
    /// `query_timeout_ms` cancellation, and best-effort operation cleanup on errors.
    pub async fn run_statement(
        &self,
        sql: &str,
        opts: &DatabricksQueryOptions,
        active_op: &Arc<Mutex<Option<TOperationHandle>>>,
    ) -> Result<ThriftOperation, DatabricksError> {
        let catalog = opts
            .catalog
            .as_deref()
            .or(self.config.default_catalog.as_deref());
        let schema = opts
            .schema
            .as_deref()
            .or(self.config.default_schema.as_deref());
        let query_timeout_ms = opts
            .query_timeout_ms
            .or(self.config.default_query_timeout_ms);
        let query_timeout_secs = query_timeout_ms
            .map(|ms| i64::try_from(ms.div_ceil(1000)).unwrap_or(i64::MAX))
            .unwrap_or(0);
        let deadline = query_timeout_ms.map(|ms| Instant::now() + Duration::from_millis(ms));

        let session = if let Some(dl) = deadline {
            match tokio::time::timeout_at(dl, self.ensure_session(catalog, schema)).await {
                Ok(res) => res?,
                Err(_) => {
                    return Err(DatabricksError::Timeout(
                        "Databricks Thrift OpenSession timed out".to_string(),
                    ));
                }
            }
        } else {
            self.ensure_session(catalog, schema).await?
        };

        let params = spark_parameters(&opts.parameters);
        let direct = TSparkGetDirectResults {
            max_rows: self.config.fetch_rows_per_rpc.max(1),
            max_bytes: None,
        };
        let exec_req = encode_execute_statement_req(
            self.next_seq(),
            &session,
            sql,
            query_timeout_secs,
            direct,
            &params,
        )?;

        let exec_bytes = if let Some(dl) = deadline {
            match tokio::time::timeout_at(dl, self.call(exec_req)).await {
                Ok(res) => res?,
                Err(_) => {
                    return Err(DatabricksError::Timeout(
                        "Databricks Thrift ExecuteStatement timed out".to_string(),
                    ));
                }
            }
        } else {
            self.call(exec_req).await?
        };

        let exec_resp = decode_execute_statement_resp(&exec_bytes)?;
        let closed_by_server = exec_resp
            .direct_results
            .as_ref()
            .is_some_and(|dr| dr.close_operation.is_some());

        if let Err(err) = self.handle_status_check(&exec_resp.status).await {
            if let Some(ref op) = exec_resp.operation {
                self.best_effort_close(op, closed_by_server).await;
            }
            return Err(err);
        }

        let op_handle = exec_resp.operation.ok_or_else(|| {
            DatabricksError::Codec("ExecuteStatement reply missing operationHandle".to_string())
        })?;
        let _active_guard = ActiveOperationGuard::set(active_op, op_handle.clone());

        if let Some(direct_res) = exec_resp.direct_results {
            let direct_closed = direct_res.close_operation.is_some();
            if let Some(op_status) = direct_res.operation_status {
                if let Err(err) = self.handle_status_check(&op_status.status).await {
                    self.best_effort_close(&op_handle, direct_closed).await;
                    return Err(err);
                }
                match op_status.state {
                    Some(TOperationState::Finished) => {
                        if let Some(ref meta) = direct_res.result_set_metadata
                            && let Err(err) = self.handle_status_check(&meta.status).await
                        {
                            self.best_effort_close(&op_handle, direct_closed).await;
                            return Err(err);
                        }
                        if let Some(ref page) = direct_res.result_set
                            && let Err(err) = self.handle_status_check(&page.status).await
                        {
                            self.best_effort_close(&op_handle, direct_closed).await;
                            return Err(err);
                        }
                        return Ok(ThriftOperation {
                            handle: op_handle,
                            metadata: direct_res.result_set_metadata,
                            first_page: direct_res.result_set,
                            closed_by_server: direct_closed,
                        });
                    }
                    Some(TOperationState::Error) => {
                        self.best_effort_close(&op_handle, direct_closed).await;
                        return Err(Self::operation_state_error(
                            &op_status,
                            "Databricks Thrift statement execution failed",
                        ));
                    }
                    Some(TOperationState::Canceled) => {
                        self.best_effort_close(&op_handle, direct_closed).await;
                        return Err(Self::operation_state_error(
                            &op_status,
                            "Databricks Thrift statement was canceled",
                        ));
                    }
                    Some(TOperationState::TimedOut) => {
                        self.best_effort_close(&op_handle, direct_closed).await;
                        return Err(Self::operation_timeout_error(
                            &op_status,
                            "Databricks Thrift statement timed out",
                        ));
                    }
                    Some(TOperationState::Closed) => {
                        return Err(Self::operation_state_error(
                            &op_status,
                            "Databricks Thrift operation is closed",
                        ));
                    }
                    Some(TOperationState::Running | TOperationState::Unknown) | None => {}
                }
            }
        }

        let mut backoff = INITIAL_POLL_BACKOFF;
        let mut first_poll = true;

        loop {
            if !first_poll {
                if let Some(dl) = deadline {
                    let now = Instant::now();
                    if now >= dl {
                        self.best_effort_cancel(&op_handle).await;
                        self.best_effort_close(&op_handle, closed_by_server).await;
                        return Err(DatabricksError::Timeout(
                            "Databricks Thrift statement exceeded query timeout".to_string(),
                        ));
                    }
                    let remaining = dl.saturating_duration_since(now);
                    if remaining <= backoff {
                        tokio::time::sleep(remaining).await;
                        self.best_effort_cancel(&op_handle).await;
                        self.best_effort_close(&op_handle, closed_by_server).await;
                        return Err(DatabricksError::Timeout(
                            "Databricks Thrift statement exceeded query timeout".to_string(),
                        ));
                    }
                }
                tokio::time::sleep(backoff).await;
                backoff = backoff.saturating_mul(2).min(MAX_POLL_BACKOFF);
            }
            first_poll = false;

            let status_req = encode_get_operation_status_req(self.next_seq(), &op_handle)?;
            let status_bytes = if let Some(dl) = deadline {
                match tokio::time::timeout_at(dl, self.call(status_req)).await {
                    Ok(Ok(bytes)) => bytes,
                    Ok(Err(err)) => {
                        if is_invalid_handle_error(&err) {
                            self.clear_cached_session().await;
                        }
                        self.best_effort_close(&op_handle, closed_by_server).await;
                        return Err(err);
                    }
                    Err(_) => {
                        self.best_effort_cancel(&op_handle).await;
                        self.best_effort_close(&op_handle, closed_by_server).await;
                        return Err(DatabricksError::Timeout(
                            "Databricks Thrift statement exceeded query timeout".to_string(),
                        ));
                    }
                }
            } else {
                match self.call(status_req).await {
                    Ok(bytes) => bytes,
                    Err(err) => {
                        self.best_effort_close(&op_handle, closed_by_server).await;
                        return Err(err);
                    }
                }
            };

            let op_status = match decode_operation_status_resp(&status_bytes) {
                Ok(st) => st,
                Err(err) => {
                    self.best_effort_close(&op_handle, closed_by_server).await;
                    return Err(err);
                }
            };
            if let Err(err) = self.handle_status_check(&op_status.status).await {
                self.best_effort_close(&op_handle, closed_by_server).await;
                return Err(err);
            }

            match op_status.state {
                Some(TOperationState::Finished) => {
                    if !op_handle.has_result_set {
                        return Ok(ThriftOperation {
                            handle: op_handle,
                            metadata: None,
                            first_page: None,
                            closed_by_server,
                        });
                    }
                    let meta_req = encode_get_result_set_metadata_req(self.next_seq(), &op_handle)?;
                    let meta_bytes = if let Some(dl) = deadline {
                        match tokio::time::timeout_at(dl, self.call(meta_req)).await {
                            Ok(Ok(bytes)) => bytes,
                            Ok(Err(err)) => {
                                self.best_effort_close(&op_handle, closed_by_server).await;
                                return Err(err);
                            }
                            Err(_) => {
                                self.best_effort_cancel(&op_handle).await;
                                self.best_effort_close(&op_handle, closed_by_server).await;
                                return Err(DatabricksError::Timeout(
                                    "Databricks Thrift GetResultSetMetadata timed out".to_string(),
                                ));
                            }
                        }
                    } else {
                        match self.call(meta_req).await {
                            Ok(bytes) => bytes,
                            Err(err) => {
                                self.best_effort_close(&op_handle, closed_by_server).await;
                                return Err(err);
                            }
                        }
                    };
                    let meta = match decode_result_set_metadata_resp(&meta_bytes) {
                        Ok(m) => m,
                        Err(err) => {
                            self.best_effort_close(&op_handle, closed_by_server).await;
                            return Err(err);
                        }
                    };
                    if let Err(err) = self.handle_status_check(&meta.status).await {
                        self.best_effort_close(&op_handle, closed_by_server).await;
                        return Err(err);
                    }
                    return Ok(ThriftOperation {
                        handle: op_handle,
                        metadata: Some(meta),
                        first_page: None,
                        closed_by_server,
                    });
                }
                Some(TOperationState::Error) => {
                    self.best_effort_close(&op_handle, closed_by_server).await;
                    return Err(Self::operation_state_error(
                        &op_status,
                        "Databricks Thrift statement execution failed",
                    ));
                }
                Some(TOperationState::Canceled) => {
                    self.best_effort_close(&op_handle, closed_by_server).await;
                    return Err(Self::operation_state_error(
                        &op_status,
                        "Databricks Thrift statement was canceled",
                    ));
                }
                Some(TOperationState::TimedOut) => {
                    self.best_effort_close(&op_handle, closed_by_server).await;
                    return Err(Self::operation_timeout_error(
                        &op_status,
                        "Databricks Thrift statement timed out",
                    ));
                }
                Some(TOperationState::Closed) => {
                    return Err(Self::operation_state_error(
                        &op_status,
                        "Databricks Thrift operation is closed",
                    ));
                }
                Some(TOperationState::Running | TOperationState::Unknown) | None => {}
            }
        }
    }

    /// Send `CancelOperation` for an active Thrift operation handle.
    pub async fn cancel_operation(&self, op: &TOperationHandle) -> Result<(), DatabricksError> {
        let req = encode_cancel_operation_req(self.next_seq(), op)?;
        let resp_bytes = self.call(req).await?;
        let status = decode_status_only_resp(&resp_bytes)?;
        self.handle_status_check(&status).await
    }

    /// Send `CloseOperation` for a Thrift operation handle.
    pub async fn close_operation(&self, op: &TOperationHandle) -> Result<(), DatabricksError> {
        let req = encode_close_operation_req(self.next_seq(), op)?;
        let resp_bytes = self.call(req).await?;
        let status = decode_status_only_resp(&resp_bytes)?;
        self.handle_status_check(&status).await
    }

    /// Close the cached HiveServer2 session once and clear the cached handle.
    pub async fn close_session(&self) -> Result<(), DatabricksError> {
        let handle = {
            let mut guard = self.session.lock().await;
            guard.take()
        };
        if let Some(session_handle) = handle {
            let req = encode_close_session_req(self.next_seq(), &session_handle)?;
            let resp_bytes = self
                .call_with_timeout(req, Some(CANCEL_CLOSE_TIMEOUT))
                .await?;
            let status = decode_status_only_resp(&resp_bytes)?;
            status.check()?;
        }
        Ok(())
    }
}
