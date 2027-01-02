//! Snowflake SQL REST API v2 submit, poll, partition fetch, and cancel HTTP client.

use std::collections::BTreeMap;
use std::future::poll_fn;
use std::sync::{Arc, Mutex, PoisonError};
use std::task::Poll;
use std::time::Duration;

use bytes::Bytes;
use reqwest::Method;
use reqwest::header::{ACCEPT, AUTHORIZATION, CONTENT_TYPE, USER_AGENT};
use serde::Deserialize;
use serde_json::Value;
use tokio::sync::Notify;
use tokio::time::Instant;
use url::Url;
use vertebra_core::TlsProfile;
use vertebra_db::CancelSignal;

use crate::auth::{KeyPairJwtSigner, PasswordSessionAuthenticator};
use crate::codec::SnowflakeBinding;
use crate::config::{
    SnowflakeAuthConfig, SnowflakeClientConfig, SnowflakeRuntimeConfig, SnowflakeSessionContext,
};
use crate::download::add_ca_pem;
use crate::errors::{SnowflakeError, sanitize_secret_text};
use crate::rest_models::{
    SnowflakeExecutionOutcome, SnowflakeStatementRequest, SnowflakeStatementResponse,
};
use crate::token::{SnowflakeTokenSource, SnowflakeTokenType};

const INITIAL_POLL_BACKOFF: Duration = Duration::from_millis(100);
const MAX_POLL_BACKOFF: Duration = Duration::from_millis(2000);
const CANCEL_TIMEOUT: Duration = Duration::from_secs(5);
const TOKEN_TYPE_HEADER: &str = "X-Snowflake-Authorization-Token-Type";
const SNOWFLAKE_EXPIRED_SESSION_CODE: &str = "390112";
const SNOWFLAKE_EXPIRED_SESSION_CODE_NUM: i64 = 390_112;
const SNOWFLAKE_ASYNC_IN_PROGRESS_CODE: &str = "333334";
const EXPIRED_SESSION_PROBE_MAX_BYTES: usize = 4096;

#[derive(Deserialize)]
#[serde(untagged)]
enum ProbeCode {
    Str(String),
    Int(i64),
}

#[derive(Deserialize)]
struct ExpiredSessionCodeProbe {
    code: Option<ProbeCode>,
}

/// Validate a Snowflake statement handle before interpolating it into a REST URL path.
pub fn validate_statement_handle(handle: &str) -> Result<&str, SnowflakeError> {
    if handle.is_empty()
        || handle.contains("..")
        || handle
            .chars()
            .any(|ch| matches!(ch, '/' | '\\' | '?' | '#') || ch.is_whitespace() || ch.is_control())
    {
        return Err(SnowflakeError::InvalidArgument(format!(
            "invalid Snowflake statement handle `{}`",
            sanitize_secret_text(handle)
        )));
    }
    Ok(handle)
}

async fn wait_for_cancel(signal: &CancelSignal, notify: Option<&Notify>) {
    if signal.is_cancelled() {
        return;
    }
    let signal_fut = poll_fn(|cx| {
        if signal.register_and_check(cx) {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    });
    if let Some(n) = notify {
        let notified = n.notified();
        tokio::pin!(notified);
        if signal.is_cancelled() {
            return;
        }
        tokio::select! {
            () = signal_fut => {}
            () = notified => {}
        }
    } else {
        signal_fut.await;
    }
}

struct ActiveHandleGuard {
    client_slot: Option<Arc<Mutex<Option<String>>>>,
    own_handle: String,
}

impl ActiveHandleGuard {
    fn set(
        request_slot: Option<&Arc<Mutex<Option<String>>>>,
        client_slot: Option<&Arc<Mutex<Option<String>>>>,
        handle: &str,
    ) -> Self {
        let own_handle = handle.to_string();
        if let Some(slot) = request_slot {
            let mut guard = slot.lock().unwrap_or_else(PoisonError::into_inner);
            *guard = Some(own_handle.clone());
        }
        if let Some(slot) = client_slot {
            let mut guard = slot.lock().unwrap_or_else(PoisonError::into_inner);
            *guard = Some(own_handle.clone());
        }
        Self {
            client_slot: client_slot.map(Arc::clone),
            own_handle,
        }
    }
}

impl Drop for ActiveHandleGuard {
    fn drop(&mut self) {
        if let Some(ref slot) = self.client_slot {
            let mut guard = slot.lock().unwrap_or_else(PoisonError::into_inner);
            if guard.as_deref() == Some(self.own_handle.as_str()) {
                *guard = None;
            }
        }
    }
}

fn build_workspace_http_client(
    config: &SnowflakeClientConfig,
) -> Result<reqwest::Client, SnowflakeError> {
    vertebra_db::install_rustls_provider();
    let is_cleartext = config.base_url.scheme() == "http";
    let mut builder = reqwest::Client::builder().redirect(reqwest::redirect::Policy::none());
    if is_cleartext {
        builder = builder.no_proxy();
    }
    if config.tls_profile == TlsProfile::Strict {
        let options = vertebra_core::tls::TlsClientConfigOptions {
            profile: TlsProfile::Strict,
            ca_pem: config.ca_pem.as_deref().filter(|pem| !pem.is_empty()),
            ca_root_mode: vertebra_core::tls::CaRootMode::Extend,
            strict_ca_pem: true,
            extra_der_roots: &[],
            client_certs: None,
            alpn_protocols: Vec::new(),
        };
        let tls_config = vertebra_core::tls::build_rustls_client_config(&options)
            .map_err(|err| SnowflakeError::Config(format!("invalid strict TLS config: {err}")))?;
        builder = builder.tls_backend_preconfigured(tls_config);
    } else {
        builder = add_ca_pem(builder, config.ca_pem.as_deref())?;
    }

    builder.build().map_err(|err| {
        SnowflakeError::Http(format!("failed to build Snowflake REST HTTP client: {err}"))
    })
}

fn build_token_source_from_config(
    config: &SnowflakeClientConfig,
    api_http: &reqwest::Client,
) -> Result<SnowflakeTokenSource, SnowflakeError> {
    match &config.auth {
        SnowflakeAuthConfig::KeyPairJwt {
            private_key_pem,
            passphrase,
            user,
        } => {
            let signer = KeyPairJwtSigner::from_pem(
                &config.account,
                user,
                private_key_pem,
                passphrase.as_deref(),
            )?;
            Ok(SnowflakeTokenSource::KeyPairJwt(Arc::new(signer)))
        }
        SnowflakeAuthConfig::OAuth { token } => {
            SnowflakeTokenSource::from_static(token.clone(), SnowflakeTokenType::OAuth)
        }
        SnowflakeAuthConfig::ProgrammaticAccessToken { token } => {
            SnowflakeTokenSource::from_static(
                token.clone(),
                SnowflakeTokenType::ProgrammaticAccessToken,
            )
        }
        SnowflakeAuthConfig::PasswordMfa {
            user,
            password,
            passcode,
            authenticator,
        } => {
            let auth = PasswordSessionAuthenticator::new(
                config.account.clone(),
                user.clone(),
                password.clone(),
                passcode.clone(),
                authenticator.clone(),
                config.base_url.clone(),
                api_http.clone(),
                config.user_agent.clone(),
            )?;
            Ok(SnowflakeTokenSource::PasswordMfa(Arc::new(auth)))
        }
        SnowflakeAuthConfig::ExternalToken { .. } => Err(SnowflakeError::Config(
            "ExternalToken auth requires passing an explicit SnowflakeTokenSource".to_string(),
        )),
    }
}

/// Pure-Rust Snowflake SQL REST API v2 HTTP client.
pub struct SnowflakeRestClient {
    api_http: reqwest::Client,
    token_source: SnowflakeTokenSource,
    config: SnowflakeRuntimeConfig,
    session: Mutex<SnowflakeSessionContext>,
}

impl SnowflakeRestClient {
    /// Construct a [`SnowflakeRestClient`] deriving its token source from `config.auth`.
    pub fn new(config: SnowflakeClientConfig) -> Result<Self, SnowflakeError> {
        config.validate()?;
        let api_http = build_workspace_http_client(&config)?;
        let token_source = build_token_source_from_config(&config, &api_http)?;
        let runtime_config = SnowflakeRuntimeConfig::from(&config);
        let session = Mutex::new(config.session.clone());
        drop(config);
        Ok(Self {
            api_http,
            token_source,
            config: runtime_config,
            session,
        })
    }

    /// Construct a [`SnowflakeRestClient`] with an explicit [`SnowflakeTokenSource`].
    pub fn with_token_source(
        config: SnowflakeClientConfig,
        token_source: SnowflakeTokenSource,
    ) -> Result<Self, SnowflakeError> {
        config.validate()?;
        let api_http = build_workspace_http_client(&config)?;
        let runtime_config = SnowflakeRuntimeConfig::from(&config);
        let session = Mutex::new(config.session.clone());
        drop(config);
        Ok(Self {
            api_http,
            token_source,
            config: runtime_config,
            session,
        })
    }

    /// Borrow the secret-free immutable runtime client configuration.
    #[must_use]
    pub fn config(&self) -> &SnowflakeRuntimeConfig {
        &self.config
    }

    /// Return a snapshot of the active mutable session context.
    #[must_use]
    pub fn session_context(&self) -> SnowflakeSessionContext {
        self.session
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    fn update_session_from_response(&self, resp: &SnowflakeStatementResponse) {
        if resp.database.is_none()
            && resp.schema.is_none()
            && resp.warehouse.is_none()
            && resp.role.is_none()
        {
            return;
        }
        let mut guard = self.session.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(ref db) = resp.database
            && !db.trim().is_empty()
        {
            guard.database = Some(db.clone());
        }
        if let Some(ref schema) = resp.schema
            && !schema.trim().is_empty()
        {
            guard.schema = Some(schema.clone());
        }
        if let Some(ref wh) = resp.warehouse
            && !wh.trim().is_empty()
        {
            guard.warehouse = Some(wh.clone());
        }
        if let Some(ref role) = resp.role
            && !role.trim().is_empty()
        {
            guard.role = Some(role.clone());
        }
    }

    fn endpoint_url(&self, path: &str) -> Result<Url, SnowflakeError> {
        self.config.base_url.join(path).map_err(|err| {
            SnowflakeError::InvalidArgument(format!(
                "invalid Snowflake REST URL `{}`: {err}",
                sanitize_secret_text(path)
            ))
        })
    }

    fn validate_poll_url(&self, poll_path: &str) -> Result<Url, SnowflakeError> {
        let poll_url = self.endpoint_url(poll_path)?;
        if poll_url.origin() != self.config.base_url.origin() {
            return Err(SnowflakeError::InvalidArgument(format!(
                "refusing cross-origin Snowflake statementStatusUrl `{}`",
                sanitize_secret_text(poll_url.as_str())
            )));
        }
        if !poll_url.path().starts_with("/api/v2/statements/") {
            return Err(SnowflakeError::InvalidArgument(format!(
                "refusing unexpected Snowflake statementStatusUrl path `{}`",
                sanitize_secret_text(poll_url.path())
            )));
        }
        Ok(poll_url)
    }

    fn is_expired_session_body(status: u16, body: &[u8]) -> bool {
        if status == 200 && body.len() > EXPIRED_SESSION_PROBE_MAX_BYTES {
            return false;
        }
        serde_json::from_slice::<ExpiredSessionCodeProbe>(body)
            .ok()
            .and_then(|probe| probe.code)
            .is_some_and(|code| match code {
                ProbeCode::Str(s) => s == SNOWFLAKE_EXPIRED_SESSION_CODE,
                ProbeCode::Int(n) => n == SNOWFLAKE_EXPIRED_SESSION_CODE_NUM,
            })
    }

    async fn send_authed(
        &self,
        method: Method,
        url: Url,
        json_body: Option<Bytes>,
        per_request_timeout: Option<Duration>,
    ) -> Result<(u16, Bytes), SnowflakeError> {
        let mut resolved = self.token_source.get_token(false).await?;
        let mut retried_auth = false;

        loop {
            let mut req = self.api_http.request(method.clone(), url.clone());
            req = req
                .header(
                    AUTHORIZATION,
                    resolved
                        .token_type
                        .format_authorization_header(&resolved.token),
                )
                .header(TOKEN_TYPE_HEADER, resolved.token_type.header_value())
                .header(ACCEPT, "application/json");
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
                SnowflakeError::Http(sanitize_secret_text(&format!(
                    "Snowflake REST request failed: {err}"
                )))
            })?;
            let status = resp.status().as_u16();
            let body = resp.bytes().await.map_err(|err| {
                SnowflakeError::Http(sanitize_secret_text(&format!(
                    "failed reading Snowflake REST response body: {err}"
                )))
            })?;

            let needs_refresh = status == 401 || Self::is_expired_session_body(status, &body);
            if needs_refresh && !retried_auth && self.token_source.is_refreshable() {
                retried_auth = true;
                resolved = self.token_source.get_token(true).await?;
                continue;
            }

            if needs_refresh {
                return Err(SnowflakeError::Auth(Self::extract_error_message(
                    status, &body,
                )));
            }

            return Ok((status, body));
        }
    }

    fn extract_error_message(status: u16, body: &[u8]) -> String {
        if let Ok(val) = serde_json::from_slice::<Value>(body)
            && let Some(msg) = val.get("message").and_then(Value::as_str)
            && !msg.trim().is_empty()
        {
            return sanitize_secret_text(msg);
        }
        let text = sanitize_secret_text(String::from_utf8_lossy(body).trim());
        if text.is_empty() {
            format!("HTTP {status} from Snowflake SQL REST API v2")
        } else {
            text
        }
    }

    fn parse_api_error(
        status: u16,
        body: &[u8],
        statement_handle: Option<String>,
    ) -> SnowflakeError {
        if let Ok(val) = serde_json::from_slice::<Value>(body) {
            let code = val.get("code").and_then(|c| {
                c.as_str()
                    .map(str::to_string)
                    .or_else(|| c.as_i64().map(|n| n.to_string()))
            });
            let sqlstate = val
                .get("sqlState")
                .or_else(|| val.get("sql_state"))
                .and_then(Value::as_str)
                .map(str::to_string);
            let message = val
                .get("message")
                .and_then(Value::as_str)
                .map(sanitize_secret_text)
                .unwrap_or_else(|| Self::extract_error_message(status, body));
            let handle = statement_handle.or_else(|| {
                val.get("statementHandle")
                    .and_then(Value::as_str)
                    .map(str::to_string)
            });
            return SnowflakeError::Api {
                status,
                code,
                sqlstate,
                message,
                statement_handle: handle,
            };
        }

        SnowflakeError::Api {
            status,
            code: None,
            sqlstate: None,
            message: Self::extract_error_message(status, body),
            statement_handle,
        }
    }

    async fn best_effort_cancel(&self, statement_handle: &str) {
        let Ok(valid_handle) = validate_statement_handle(statement_handle) else {
            return;
        };
        if let Ok(url) = self.endpoint_url(&format!("/api/v2/statements/{valid_handle}/cancel")) {
            let _ = self
                .send_authed(Method::POST, url, None, Some(CANCEL_TIMEOUT))
                .await;
        }
    }

    /// Submit a SQL statement via `POST /api/v2/statements?async=true` and poll until completion.
    #[allow(
        clippy::too_many_arguments,
        reason = "statement submission threads per-request cancellation, handle slots, and timeouts explicitly"
    )]
    pub async fn submit_statement(
        &self,
        sql: &str,
        bindings: Option<BTreeMap<String, SnowflakeBinding>>,
        context_override: Option<&SnowflakeSessionContext>,
        wait_timeout_secs: Option<u64>,
        query_timeout: Option<Duration>,
        request_handle_slot: Option<&Arc<Mutex<Option<String>>>>,
        client_active_handle: Option<&Arc<Mutex<Option<String>>>>,
        cancel_signal: Option<&Arc<CancelSignal>>,
        cancel_notify: Option<&Arc<Notify>>,
    ) -> Result<SnowflakeExecutionOutcome, SnowflakeError> {
        if let Some(slot) = request_handle_slot {
            let mut guard = slot.lock().unwrap_or_else(PoisonError::into_inner);
            *guard = None;
        }
        if cancel_signal.is_some_and(|sig| sig.is_cancelled()) {
            return Err(SnowflakeError::Cancelled(
                "Snowflake statement cancelled before submission".to_string(),
            ));
        }

        let effective_ctx = self.session_context().merged_with(context_override);
        let timeout_secs = wait_timeout_secs.unwrap_or(self.config.wait_timeout_secs);
        let effective_query_timeout = query_timeout.or(self.config.query_timeout);
        let deadline = effective_query_timeout.map(|dur| Instant::now() + dur);

        let parameters = if effective_ctx.session_parameters.is_empty() {
            None
        } else {
            Some(effective_ctx.session_parameters.clone())
        };
        let req_payload = SnowflakeStatementRequest {
            statement: sql.to_string(),
            timeout: Some(timeout_secs),
            database: effective_ctx.database,
            schema: effective_ctx.schema,
            warehouse: effective_ctx.warehouse,
            role: effective_ctx.role,
            bindings,
            parameters,
            nullable: true,
        };
        let body_bytes = Bytes::from(serde_json::to_vec(&req_payload).map_err(|err| {
            SnowflakeError::Codec(format!(
                "failed serializing Snowflake statement request: {err}"
            ))
        })?);

        let submit_url = self.endpoint_url("/api/v2/statements?async=true")?;
        let send_fut = self.send_authed(Method::POST, submit_url, Some(body_bytes), None);
        let (mut status, mut resp_bytes) = if let Some(sig) = cancel_signal {
            let cancel_fut = wait_for_cancel(sig, cancel_notify.map(Arc::as_ref));
            if let Some(dl) = deadline {
                tokio::select! {
                    biased;
                    () = cancel_fut => {
                        return Err(SnowflakeError::Cancelled(
                            "Snowflake statement cancelled during submission".to_string(),
                        ));
                    }
                    res = tokio::time::timeout_at(dl, send_fut) => {
                        match res {
                            Ok(inner) => inner?,
                            Err(_) => {
                                return Err(SnowflakeError::Timeout(
                                    "Snowflake statement submission timed out".to_string(),
                                ));
                            }
                        }
                    }
                }
            } else {
                tokio::select! {
                    biased;
                    () = cancel_fut => {
                        return Err(SnowflakeError::Cancelled(
                            "Snowflake statement cancelled during submission".to_string(),
                        ));
                    }
                    res = send_fut => res?,
                }
            }
        } else if let Some(dl) = deadline {
            match tokio::time::timeout_at(dl, send_fut).await {
                Ok(res) => res?,
                Err(_) => {
                    return Err(SnowflakeError::Timeout(
                        "Snowflake statement submission timed out".to_string(),
                    ));
                }
            }
        } else {
            send_fut.await?
        };

        if status != 200 && status != 202 {
            return Err(Self::parse_api_error(status, &resp_bytes, None));
        }

        let mut resp: SnowflakeStatementResponse =
            serde_json::from_slice(&resp_bytes).map_err(|err| {
                SnowflakeError::Codec(format!(
                    "failed decoding Snowflake statement response JSON: {err}"
                ))
            })?;

        let handle = resp.statement_handle.clone().unwrap_or_default();
        if !handle.is_empty() {
            validate_statement_handle(&handle)?;
        }
        let _active_guard = if !handle.is_empty() {
            Some(ActiveHandleGuard::set(
                request_handle_slot,
                client_active_handle,
                &handle,
            ))
        } else {
            None
        };

        if cancel_signal.is_some_and(|sig| sig.is_cancelled()) {
            if !handle.is_empty() {
                self.best_effort_cancel(&handle).await;
            }
            return Err(SnowflakeError::Cancelled(format!(
                "Snowflake statement `{handle}` was cancelled"
            )));
        }

        let mut backoff = INITIAL_POLL_BACKOFF;
        loop {
            let still_running =
                status == 202 || resp.code.as_deref() == Some(SNOWFLAKE_ASYNC_IN_PROGRESS_CODE);
            if !still_running {
                self.update_session_from_response(&resp);
                return Ok(SnowflakeExecutionOutcome {
                    statement_handle: handle,
                    response: resp,
                });
            }

            if handle.is_empty() {
                return Err(SnowflakeError::Codec(
                    "Snowflake returned HTTP 202 without a statementHandle".to_string(),
                ));
            }

            let mut sleep_dur = backoff;
            let mut times_out_after_sleep = false;
            if let Some(dl) = deadline {
                let now = Instant::now();
                if now >= dl {
                    self.best_effort_cancel(&handle).await;
                    return Err(SnowflakeError::Timeout(format!(
                        "Snowflake statement `{handle}` exceeded query timeout"
                    )));
                }
                let remaining = dl.saturating_duration_since(now);
                if remaining <= backoff {
                    sleep_dur = remaining;
                    times_out_after_sleep = true;
                }
            }

            if let Some(sig) = cancel_signal {
                tokio::select! {
                    biased;
                    () = wait_for_cancel(sig, cancel_notify.map(Arc::as_ref)) => {
                        self.best_effort_cancel(&handle).await;
                        return Err(SnowflakeError::Cancelled(format!(
                            "Snowflake statement `{handle}` was cancelled"
                        )));
                    }
                    () = tokio::time::sleep(sleep_dur) => {}
                }
            } else {
                tokio::time::sleep(sleep_dur).await;
            }

            if times_out_after_sleep {
                self.best_effort_cancel(&handle).await;
                return Err(SnowflakeError::Timeout(format!(
                    "Snowflake statement `{handle}` exceeded query timeout"
                )));
            }

            backoff = (backoff.saturating_mul(2)).min(MAX_POLL_BACKOFF);

            if cancel_signal.is_some_and(|sig| sig.is_cancelled()) {
                self.best_effort_cancel(&handle).await;
                return Err(SnowflakeError::Cancelled(format!(
                    "Snowflake statement `{handle}` was cancelled"
                )));
            }

            let poll_path = resp
                .statement_status_url
                .clone()
                .unwrap_or_else(|| format!("/api/v2/statements/{handle}"));
            let poll_url = self.validate_poll_url(&poll_path)?;
            let poll_fut = self.send_authed(Method::GET, poll_url, None, None);
            let (poll_status, poll_body) = if let Some(sig) = cancel_signal {
                let cancel_fut = wait_for_cancel(sig, cancel_notify.map(Arc::as_ref));
                if let Some(dl) = deadline {
                    tokio::select! {
                        biased;
                        () = cancel_fut => {
                            self.best_effort_cancel(&handle).await;
                            return Err(SnowflakeError::Cancelled(format!(
                                "Snowflake statement `{handle}` was cancelled"
                            )));
                        }
                        res = tokio::time::timeout_at(dl, poll_fut) => {
                            match res {
                                Ok(inner) => inner?,
                                Err(_) => {
                                    self.best_effort_cancel(&handle).await;
                                    return Err(SnowflakeError::Timeout(format!(
                                        "Snowflake statement `{handle}` exceeded query timeout"
                                    )));
                                }
                            }
                        }
                    }
                } else {
                    tokio::select! {
                        biased;
                        () = cancel_fut => {
                            self.best_effort_cancel(&handle).await;
                            return Err(SnowflakeError::Cancelled(format!(
                                "Snowflake statement `{handle}` was cancelled"
                            )));
                        }
                        res = poll_fut => res?,
                    }
                }
            } else if let Some(dl) = deadline {
                match tokio::time::timeout_at(dl, poll_fut).await {
                    Ok(res) => res?,
                    Err(_) => {
                        self.best_effort_cancel(&handle).await;
                        return Err(SnowflakeError::Timeout(format!(
                            "Snowflake statement `{handle}` exceeded query timeout"
                        )));
                    }
                }
            } else {
                poll_fut.await?
            };

            if poll_status != 200 && poll_status != 202 {
                return Err(Self::parse_api_error(poll_status, &poll_body, Some(handle)));
            }
            status = poll_status;
            resp_bytes = poll_body;
            resp = serde_json::from_slice(&resp_bytes).map_err(|err| {
                SnowflakeError::Codec(format!(
                    "failed decoding polled Snowflake statement response JSON: {err}"
                ))
            })?;
        }
    }

    /// Fetch partition `partition_index` via `GET /api/v2/statements/{handle}?partition={idx}`.
    pub async fn fetch_partition(
        &self,
        statement_handle: &str,
        partition_index: usize,
    ) -> Result<SnowflakeStatementResponse, SnowflakeError> {
        let valid_handle = validate_statement_handle(statement_handle)?;
        let url = self.endpoint_url(&format!(
            "/api/v2/statements/{valid_handle}?partition={partition_index}"
        ))?;
        let (status, body) = self.send_authed(Method::GET, url, None, None).await?;
        if !(200..300).contains(&status) {
            return Err(Self::parse_api_error(
                status,
                &body,
                Some(statement_handle.to_string()),
            ));
        }
        serde_json::from_slice::<SnowflakeStatementResponse>(&body).map_err(|err| {
            SnowflakeError::Codec(format!(
                "failed decoding Snowflake partition {partition_index} JSON: {err}"
            ))
        })
    }

    /// Cancel an active or pending Snowflake statement via `POST /api/v2/statements/{handle}/cancel`.
    pub async fn cancel_statement(&self, statement_handle: &str) -> Result<(), SnowflakeError> {
        let valid_handle = validate_statement_handle(statement_handle)?;
        let url = self.endpoint_url(&format!("/api/v2/statements/{valid_handle}/cancel"))?;
        let (status, body) = self
            .send_authed(Method::POST, url, None, Some(CANCEL_TIMEOUT))
            .await?;
        if !(200..300).contains(&status) {
            return Err(Self::parse_api_error(
                status,
                &body,
                Some(statement_handle.to_string()),
            ));
        }
        Ok(())
    }

    /// Release any remote session held by the token source (e.g., password/MFA logout).
    pub async fn close(&self) {
        self.token_source.close().await;
    }
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;
    use std::net::SocketAddr;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use http_body_util::{BodyExt as _, Full};
    use hyper::body::Incoming;
    use hyper::server::conn::http1;
    use hyper::service::service_fn;
    use hyper::{Request, Response, StatusCode};
    use hyper_util::rt::TokioIo;
    use tokio::net::TcpListener;

    use super::*;
    use crate::config::derive_base_url;

    async fn spawn_mock_server<F, Fut>(handler: F) -> (SocketAddr, tokio::task::JoinHandle<()>)
    where
        F: Fn(Request<Incoming>) -> Fut + Send + Sync + 'static,
        Fut: std::future::Future<Output = Response<Full<Bytes>>> + Send + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
        let addr = listener.local_addr().expect("addr");
        let handler = Arc::new(handler);
        let task = tokio::spawn(async move {
            loop {
                let Ok((stream, _)) = listener.accept().await else {
                    break;
                };
                let io = TokioIo::new(stream);
                let h = Arc::clone(&handler);
                tokio::spawn(async move {
                    let svc = service_fn(move |req| {
                        let h = Arc::clone(&h);
                        async move { Ok::<_, Infallible>(h(req).await) }
                    });
                    let _ = http1::Builder::new().serve_connection(io, svc).await;
                });
            }
        });
        (addr, task)
    }

    #[tokio::test]
    async fn submit_poll_401_retry_session_context_and_cancel() {
        let submit_calls = Arc::new(AtomicUsize::new(0));
        let poll_calls = Arc::new(AtomicUsize::new(0));
        let cancel_calls = Arc::new(AtomicUsize::new(0));

        let submit_c = Arc::clone(&submit_calls);
        let poll_c = Arc::clone(&poll_calls);
        let cancel_c = Arc::clone(&cancel_calls);

        let (addr, server) = spawn_mock_server(move |req: Request<Incoming>| {
            let submit_c = Arc::clone(&submit_c);
            let poll_c = Arc::clone(&poll_c);
            let cancel_c = Arc::clone(&cancel_c);
            async move {
                let path = req.uri().path().to_string();
                let auth = req
                    .headers()
                    .get(AUTHORIZATION)
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("")
                    .to_string();
                let token_type = req
                    .headers()
                    .get(TOKEN_TYPE_HEADER)
                    .and_then(|v| v.to_str().ok())
                    .unwrap_or("")
                    .to_string();
                let body = req.into_body().collect().await.unwrap().to_bytes();

                if path == "/api/v2/statements" {
                    assert_eq!(token_type, "OAUTH");
                    let n = submit_c.fetch_add(1, Ordering::SeqCst);
                    if n == 0 {
                        assert_eq!(auth, "Bearer stale-token");
                        return Response::builder()
                            .status(StatusCode::UNAUTHORIZED)
                            .body(Full::new(Bytes::from(r#"{"message":"expired"}"#)))
                            .unwrap();
                    }
                    assert_eq!(auth, "Bearer fresh-token");
                    let payload: Value = serde_json::from_slice(&body).unwrap();
                    assert_eq!(payload["warehouse"], "WH_MAIN");
                    assert_eq!(payload["role"], "ANALYST");
                    assert_eq!(payload["database"], "DB_A");
                    assert_eq!(payload["schema"], "PUBLIC");
                    return Response::builder()
                        .status(StatusCode::ACCEPTED)
                        .body(Full::new(Bytes::from(
                            r#"{"code":"333334","statementHandle":"h-123","statementStatusUrl":"/api/v2/statements/h-123"}"#,
                        )))
                        .unwrap();
                }

                if path == "/api/v2/statements/h-123" {
                    let n = poll_c.fetch_add(1, Ordering::SeqCst);
                    if n == 0 {
                        return Response::builder()
                            .status(StatusCode::ACCEPTED)
                            .body(Full::new(Bytes::from(
                                r#"{"code":"333334","statementHandle":"h-123"}"#,
                            )))
                            .unwrap();
                    }
                    return Response::builder()
                        .status(StatusCode::OK)
                        .body(Full::new(Bytes::from(
                            r#"{"code":"090001","statementHandle":"h-123","database":"DB_B","schema":"ANALYTICS","resultSetMetaData":{"numRows":1,"format":"jsonv2","rowType":[{"name":"V","type":"fixed","nullable":false}]},"data":[["42"]]}"#,
                        )))
                        .unwrap();
                }

                if path == "/api/v2/statements/h-123/cancel" {
                    cancel_c.fetch_add(1, Ordering::SeqCst);
                    return Response::builder()
                        .status(StatusCode::OK)
                        .body(Full::new(Bytes::from(r#"{"code":"090001"}"#)))
                        .unwrap();
                }

                Response::builder()
                    .status(StatusCode::NOT_FOUND)
                    .body(Full::new(Bytes::new()))
                    .unwrap()
            }
        })
        .await;

        let base_url = derive_base_url("acct", Some(&format!("http://{addr}"))).unwrap();
        let mut cfg = SnowflakeClientConfig::new(
            "acct",
            base_url,
            SnowflakeAuthConfig::ExternalToken {
                token_type: SnowflakeTokenType::OAuth,
            },
        )
        .unwrap();
        cfg.session = SnowflakeSessionContext {
            warehouse: Some("WH_MAIN".into()),
            role: Some("ANALYST".into()),
            database: Some("DB_A".into()),
            schema: Some("PUBLIC".into()),
            session_parameters: BTreeMap::new(),
        };

        let token_source = SnowflakeTokenSource::from_custom(
            Arc::new(|force| {
                Ok(if force {
                    "fresh-token".to_string()
                } else {
                    "stale-token".to_string()
                })
            }),
            SnowflakeTokenType::OAuth,
        );

        let client = SnowflakeRestClient::with_token_source(cfg, token_source).unwrap();
        let outcome = client
            .submit_statement(
                "SELECT 42 AS V",
                None,
                None,
                Some(10),
                None,
                None,
                None,
                None,
                None,
            )
            .await
            .expect("submit and poll");
        assert_eq!(outcome.statement_handle, "h-123");
        assert_eq!(submit_calls.load(Ordering::SeqCst), 2);
        assert_eq!(poll_calls.load(Ordering::SeqCst), 2);
        assert_eq!(client.session_context().database.as_deref(), Some("DB_B"));
        assert_eq!(
            client.session_context().schema.as_deref(),
            Some("ANALYTICS")
        );

        client
            .cancel_statement("h-123")
            .await
            .expect("cancel statement");
        assert_eq!(cancel_calls.load(Ordering::SeqCst), 1);

        server.abort();
    }

    #[test]
    fn validates_statement_handles_poll_urls_and_expired_session_probes() {
        assert_eq!(
            validate_statement_handle("01b2c3d4-1234-5678-9abc-def012345678").unwrap(),
            "01b2c3d4-1234-5678-9abc-def012345678"
        );
        for bad in [
            "",
            "a/b",
            "a\\b",
            "h?partition=0",
            "h#frag",
            "h 1",
            "h\n1",
            "h\x001",
            "..",
            "a..b",
        ] {
            assert!(
                matches!(
                    validate_statement_handle(bad),
                    Err(SnowflakeError::InvalidArgument(_))
                ),
                "expected `{bad:?}` to be rejected"
            );
        }

        let base_url = derive_base_url("acct", None).unwrap();
        let cfg = SnowflakeClientConfig::new(
            "acct",
            base_url,
            SnowflakeAuthConfig::OAuth {
                token: "tok".to_string(),
            },
        )
        .unwrap();
        let rest = SnowflakeRestClient::new(cfg).unwrap();

        assert!(rest.validate_poll_url("/api/v2/statements/h-1").is_ok());
        assert!(
            rest.validate_poll_url("https://acct.snowflakecomputing.com/api/v2/statements/h-1")
                .is_ok()
        );
        for bad_poll in [
            "https://evil.example/api/v2/statements/h-1",
            "//evil.example/api/v2/statements/h-1",
            "http://acct.snowflakecomputing.com/api/v2/statements/h-1",
            "/other/endpoint",
            "/api/v2/statements/../../other",
        ] {
            assert!(
                matches!(
                    rest.validate_poll_url(bad_poll),
                    Err(SnowflakeError::InvalidArgument(_))
                ),
                "expected poll URL `{bad_poll}` to be rejected"
            );
        }

        assert!(SnowflakeRestClient::is_expired_session_body(
            200,
            br#"{"code":"390112","message":"expired"}"#
        ));
        assert!(SnowflakeRestClient::is_expired_session_body(
            401,
            br#"{"code":390112,"message":"expired"}"#
        ));
        assert!(!SnowflakeRestClient::is_expired_session_body(
            200,
            br#"{"code":"090001","data":[["1"]]}"#
        ));
        let large_ok = vec![b' '; EXPIRED_SESSION_PROBE_MAX_BYTES + 16];
        assert!(!SnowflakeRestClient::is_expired_session_body(
            200, &large_ok
        ));
    }
}
