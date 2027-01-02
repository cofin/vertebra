//! Pure-Rust Google Cloud BigQuery REST v2 (`jobs.query` + `jobs.insert`) and Storage Read/Write API v1
//! (`BigQueryRead` -> `VTBARROW` `ShmRegion` & `BigQueryWrite.AppendRows`) client engine.

use std::collections::HashMap;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::Duration;

use arrow_array::RecordBatch;
use arrow_schema::SchemaRef;
use bytes::Bytes;
use google_cloud_bigquery::client::{Read, Write};
use google_cloud_bigquery::error::{AppendError, CommitError, WriterBuilderError};
use google_cloud_bigquery::model as bq_model;
use google_cloud_bigquery::write::retry_policy::RetryableErrors as WriteRetryableErrors;
use google_cloud_bigquery::write::stream_type::{BufferedStream, CommittedStream, PendingStream};
use google_cloud_gax::retry_policy::RetryPolicyExt as _;
use serde_json::{Map, Value, json};
use thiserror::Error;
use tokio::sync::{Notify, mpsc};
use vertebra_core::TlsProfile;
use vertebra_core::gcp_auth::{GcpTokenCache, SharedGcpTokenCacheHandle};
use vertebra_core::id::uuid4_str;
use vertebra_core::shm::ShmRegion;
use vertebra_db::arrow_ffi::ArrowFfiInput;
use vertebra_db::gcp::{gax_error_info, install_rustls_provider, official_credentials};
use vertebra_db::{
    ArrowStreamSource, BoxFuture, CancelHandle, CancelSignal, ChannelArrowStreamSource,
    TransportError, poll_channel_with_cancel,
};

use crate::arrow_ipc::{build_arrow_record_batch, write_read_rows_batches_to_shm};
use crate::codec::{
    check_rest_error, decode_single_query_response, decode_table_row, parse_json_i64,
    rest_error_details,
};
pub use crate::{arrow_ipc::*, codec::*};

/// Default BigQuery REST v2 endpoint.
pub const DEFAULT_BIGQUERY_REST_ENDPOINT: &str = "https://bigquery.googleapis.com";

/// Default BigQuery Storage API v1 gRPC endpoint.
pub const DEFAULT_BIGQUERY_STORAGE_ENDPOINT: &str = "https://bigquerystorage.googleapis.com:443";

/// Default OAuth2 scopes for BigQuery REST v2 and Storage API v1 authentication.
pub const BIGQUERY_OAUTH_SCOPES: &[&str] = &[
    "https://www.googleapis.com/auth/bigquery",
    "https://www.googleapis.com/auth/cloud-platform",
];

const DEFAULT_POLL_INITIAL_DELAY: Duration = Duration::from_millis(50);
const DEFAULT_POLL_MAX_DELAY: Duration = Duration::from_secs(2);
const DEFAULT_MAX_POLL_ITERATIONS: usize = 600;

/// Errors produced by [`BigQueryClient`].
#[derive(Debug, Error)]
pub enum BigQueryError {
    #[error("BigQuery authentication error: {0}")]
    Auth(String),
    #[error("BigQuery HTTP transport error: {0}")]
    Http(String),
    #[error("BigQuery REST API error (HTTP {status}): {message}")]
    Api {
        status: u16,
        message: String,
        reason: Option<String>,
        canonical_status: Option<String>,
    },
    #[error("BigQuery client error: {0}")]
    Client(#[from] google_cloud_bigquery::Error),
    #[error("BigQuery shared-memory Arrow error: {0}")]
    Shm(String),
    #[error("BigQuery Storage Write row errors: {0:?}")]
    RowErrors(Vec<BigQueryRowError>),
    #[error("BigQuery Storage Write verification failed: {0}")]
    AppendVerification(String),
    #[error("BigQuery invalid argument: {0}")]
    InvalidArgument(String),
}

/// Configuration for [`BigQueryClient`].
#[derive(Debug, Clone)]
pub struct BigQueryClientConfig {
    pub project_id: String,
    pub dataset_id: Option<String>,
    pub location: Option<String>,
    pub rest_endpoint: String,
    pub storage_endpoint: String,
    pub maximum_bytes_billed: Option<i64>,
    pub job_timeout_ms: Option<u64>,
    pub priority: Option<String>,
    pub labels: HashMap<String, String>,
    pub auth_options: HashMap<String, String>,
    pub token_cache: Option<SharedGcpTokenCacheHandle>,
    pub pool_size: usize,
    /// PEM roots added to the REST (`jobs.query`/`jobs.insert`) client and Storage Read gRPC client (`Read::builder().with_extension(ClientTlsConfig)`). Storage Write gRPC fails closed on HTTPS endpoints when set because upstream `google-cloud-bigquery 0.21.0` `Write::builder()` omits `with_extension`.
    pub ca_pem: Option<Vec<u8>>,
    /// TLS profile applied to the REST (`jobs.query`/`jobs.insert`) client. Storage Read/Write gRPC clients fail closed under `TlsProfile::Strict` because upstream `google-cloud-gax`/`tonic` omits custom `rustls::ClientConfig` hooks.
    pub tls_profile: TlsProfile,
}

/// Parse a BigQuery `tls_profile` string (`"compatible"` or `"strict"`).
pub fn parse_tls_profile(value: &str) -> Result<TlsProfile, BigQueryError> {
    TlsProfile::parse(value).map_err(|e| BigQueryError::InvalidArgument(e.to_string()))
}

fn canonicalize_http_scheme(trimmed: &str) -> Option<String> {
    if let Some(prefix) = trimmed.get(..7)
        && prefix.eq_ignore_ascii_case("http://")
    {
        return Some(format!("http://{}", &trimmed[7..]));
    }
    if let Some(prefix) = trimmed.get(..8)
        && prefix.eq_ignore_ascii_case("https://")
    {
        return Some(format!("https://{}", &trimmed[8..]));
    }
    None
}

fn is_cleartext_http_url(raw: &str) -> bool {
    let trimmed = raw.trim();
    !trimmed.is_empty()
        && (trimmed
            .get(..7)
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case("http://"))
            || url::Url::parse(trimmed)
                .ok()
                .is_some_and(|u| u.scheme() == "http"))
}

impl BigQueryClientConfig {
    /// Create a new configuration for `project_id` with production defaults.
    pub fn new(project_id: impl Into<String>) -> Self {
        Self {
            project_id: project_id.into(),
            dataset_id: None,
            location: None,
            rest_endpoint: DEFAULT_BIGQUERY_REST_ENDPOINT.to_string(),
            storage_endpoint: DEFAULT_BIGQUERY_STORAGE_ENDPOINT.to_string(),
            maximum_bytes_billed: None,
            job_timeout_ms: None,
            priority: None,
            labels: HashMap::new(),
            auth_options: HashMap::new(),
            token_cache: None,
            pool_size: 4,
            ca_pem: None,
            tls_profile: TlsProfile::Compatible,
        }
    }

    /// Resolve the effective REST base URL.
    pub fn effective_rest_endpoint(&self) -> String {
        let trimmed = self.rest_endpoint.trim().trim_end_matches('/');
        if trimmed.is_empty() {
            return DEFAULT_BIGQUERY_REST_ENDPOINT.to_string();
        }
        canonicalize_http_scheme(trimmed).unwrap_or_else(|| format!("http://{trimmed}"))
    }

    /// Resolve the effective Storage gRPC endpoint URL.
    pub fn effective_storage_endpoint(&self) -> String {
        let trimmed = self.storage_endpoint.trim().trim_end_matches('/');
        if trimmed.is_empty() {
            return DEFAULT_BIGQUERY_STORAGE_ENDPOINT.to_string();
        }
        canonicalize_http_scheme(trimmed).unwrap_or_else(|| format!("http://{trimmed}"))
    }
}

fn build_rest_http_client(
    config: &BigQueryClientConfig,
    no_proxy: bool,
) -> Result<reqwest::Client, BigQueryError> {
    let mut builder = reqwest::Client::builder()
        .pool_max_idle_per_host(config.pool_size.max(1))
        .connect_timeout(Duration::from_secs(10))
        .timeout(Duration::from_secs(120));

    if no_proxy {
        builder = builder.no_proxy();
    }

    match config.tls_profile {
        TlsProfile::Compatible => {
            if let Some(ref pem) = config.ca_pem {
                let certs = reqwest::Certificate::from_pem_bundle(pem).map_err(|e| {
                    BigQueryError::InvalidArgument(format!(
                        "invalid BigQuery ca_pem certificate: {e}"
                    ))
                })?;
                if certs.is_empty() {
                    return Err(BigQueryError::InvalidArgument(
                        "invalid BigQuery ca_pem certificate: no PEM certificate blocks found"
                            .into(),
                    ));
                }
                for cert in certs {
                    builder = builder.add_root_certificate(cert);
                }
            }
        }
        TlsProfile::Strict => {
            let tls_config = vertebra_db::gcp::build_strict_tls_config(config.ca_pem.as_deref())?;
            builder = builder.tls_backend_preconfigured(tls_config);
        }
    }

    builder
        .build()
        .map_err(|e| BigQueryError::Http(e.to_string()))
}

/// Out-of-band cancellation handle for [`BigQueryReadStream`].
#[derive(Debug)]
pub struct BigQueryReadCancelHandle {
    signal: Arc<CancelSignal>,
    stopped: AtomicBool,
    notify: Arc<Notify>,
    abort_handles: Mutex<Vec<tokio::task::AbortHandle>>,
}

impl BigQueryReadCancelHandle {
    fn new(signal: Arc<CancelSignal>) -> Self {
        Self {
            signal,
            stopped: AtomicBool::new(false),
            notify: Arc::new(Notify::new()),
            abort_handles: Mutex::new(Vec::new()),
        }
    }

    #[inline]
    fn is_stopped(&self) -> bool {
        self.signal.is_cancelled() || self.stopped.load(Ordering::Acquire)
    }

    fn register_abort(&self, handle: tokio::task::AbortHandle) {
        if self.is_stopped() {
            handle.abort();
            return;
        }
        let mut guard = self
            .abort_handles
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if self.is_stopped() {
            handle.abort();
        } else {
            guard.push(handle);
        }
    }

    fn abort_all(&self) {
        self.signal.mark_cancelled();
        let handles = {
            let mut guard = self
                .abort_handles
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            self.stopped.store(true, Ordering::Release);
            std::mem::take(&mut *guard)
        };
        self.notify.notify_waiters();
        for handle in handles {
            handle.abort();
        }
    }

    fn abort_siblings_only(&self) {
        let handles = {
            let mut guard = self
                .abort_handles
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            self.stopped.store(true, Ordering::Release);
            std::mem::take(&mut *guard)
        };
        self.notify.notify_waiters();
        for handle in handles {
            handle.abort();
        }
    }
}

impl CancelHandle for BigQueryReadCancelHandle {
    fn cancel(&self) -> BoxFuture<'_, Result<(), TransportError>> {
        self.abort_all();
        Box::pin(async { Ok(()) })
    }
}

/// Backpressured pure-Rust [`ArrowStreamSource`] streaming BigQuery Storage Read API v1
/// `ReadRows` batches across parallel stream workers over a bounded `tokio::sync::mpsc` channel.
///
/// Dropping this stream or invoking [`ArrowStreamSource::cancel_handle`] aborts all spawned
/// `ReadRows` workers immediately so gRPC streams close without leaking tasks.
pub struct BigQueryReadStream {
    schema: SchemaRef,
    channel: ChannelArrowStreamSource,
    cancel_signal: Arc<CancelSignal>,
    cancel_handle: Arc<BigQueryReadCancelHandle>,
    exhausted: bool,
}

const _: fn() = || {
    fn assert_stream<T: ArrowStreamSource + Send + Unpin>() {}
    assert_stream::<BigQueryReadStream>();
};

impl Drop for BigQueryReadStream {
    fn drop(&mut self) {
        self.cancel_handle.abort_all();
    }
}

impl ArrowStreamSource for BigQueryReadStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn poll_next_batch(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<RecordBatch, TransportError>>> {
        let this = self.get_mut();
        if this.exhausted {
            return Poll::Ready(None);
        }
        poll_channel_with_cancel(
            &mut this.channel,
            &this.cancel_signal,
            &mut this.exhausted,
            cx,
        )
    }

    fn cancel_handle(&self) -> Option<Arc<dyn CancelHandle>> {
        Some(Arc::clone(&self.cancel_handle) as Arc<dyn CancelHandle>)
    }
}

fn wkt_timestamp_from_micros(micros: i64) -> Result<google_cloud_wkt::Timestamp, BigQueryError> {
    let secs = micros.div_euclid(1_000_000);
    let nanos = (micros.rem_euclid(1_000_000) * 1_000) as i32;
    google_cloud_wkt::Timestamp::new(secs, nanos).map_err(|e| {
        BigQueryError::InvalidArgument(format!(
            "invalid BigQuery snapshot_time_unix_micros {micros}: {e}"
        ))
    })
}

/// Pure-Rust Google Cloud BigQuery client over REST v2 and Storage Read/Write API v1.
pub struct BigQueryClient {
    config: BigQueryClientConfig,
    rest_endpoint: String,
    storage_endpoint: String,
    queries_url: String,
    jobs_url: String,
    queries_base_url: Option<url::Url>,
    jobs_base_url: Option<url::Url>,
    project_parent: String,
    default_dataset_json: Option<Value>,
    config_labels_json: Option<Value>,
    max_bytes_billed_str: Option<String>,
    job_timeout_ms_str: Option<String>,
    routing_header: Option<reqwest::header::HeaderValue>,
    quota_project_header: Option<reqwest::header::HeaderValue>,
    http_client: reqwest::Client,
    token_cache: Option<SharedGcpTokenCacheHandle>,
    injected_read: Option<Arc<Read>>,
    read_client: tokio::sync::RwLock<Option<Arc<Read>>>,
    write_client: tokio::sync::RwLock<Option<Arc<Write>>>,
    closed: AtomicBool,
}

impl BigQueryClient {
    /// Construct a new [`BigQueryClient`] from `config`.
    pub fn new(config: BigQueryClientConfig) -> Result<Self, BigQueryError> {
        let rest_endpoint = config.effective_rest_endpoint();
        let storage_endpoint = config.effective_storage_endpoint();
        let is_cleartext =
            is_cleartext_http_url(&rest_endpoint) || is_cleartext_http_url(&storage_endpoint);

        if config.tls_profile == TlsProfile::Strict && is_cleartext {
            return Err(BigQueryError::InvalidArgument(
                "BigQuery tls_profile='strict' requires https:// endpoints and cannot be used with cleartext http:// rest_endpoint or storage_endpoint".to_string(),
            ));
        }

        let no_proxy = is_cleartext
            || vertebra_core::util::url_is_loopback(&rest_endpoint)
            || vertebra_core::util::url_is_loopback(&storage_endpoint);
        let http_client = build_rest_http_client(&config, no_proxy)?;

        let mut auth_opts = config.auth_options.clone();
        if is_cleartext {
            auth_opts
                .entry("allow_ambient_adc".to_string())
                .or_insert_with(|| "false".to_string());
        }
        let token_cache = config.token_cache.clone().or_else(|| {
            GcpTokenCache::from_options(&auth_opts, BIGQUERY_OAUTH_SCOPES)
                .map(SharedGcpTokenCacheHandle::from_arc)
        });

        let queries_url = format!(
            "{rest_endpoint}/bigquery/v2/projects/{}/queries",
            config.project_id
        );
        let jobs_url = format!(
            "{rest_endpoint}/bigquery/v2/projects/{}/jobs",
            config.project_id
        );
        let queries_base_url = url::Url::parse(&rest_endpoint).ok().and_then(|mut u| {
            u.path_segments_mut().ok()?.extend([
                "bigquery",
                "v2",
                "projects",
                config.project_id.as_str(),
                "queries",
            ]);
            Some(u)
        });
        let jobs_base_url = url::Url::parse(&rest_endpoint).ok().and_then(|mut u| {
            u.path_segments_mut().ok()?.extend([
                "bigquery",
                "v2",
                "projects",
                config.project_id.as_str(),
                "jobs",
            ]);
            Some(u)
        });
        let project_parent = format!("projects/{}", config.project_id);
        let default_dataset_json = config
            .dataset_id
            .as_deref()
            .filter(|ds| !ds.is_empty())
            .map(|ds| {
                json!({
                    "projectId": config.project_id,
                    "datasetId": ds,
                })
            });
        let config_labels_json = if config.labels.is_empty() {
            None
        } else {
            Some(json!(config.labels))
        };
        let max_bytes_billed_str = config.maximum_bytes_billed.map(|n| n.to_string());
        let job_timeout_ms_str = config.job_timeout_ms.map(|n| n.to_string());
        let routing_header = if config.project_id.trim().is_empty() {
            None
        } else {
            let encoded_proj: String =
                url::form_urlencoded::byte_serialize(config.project_id.trim().as_bytes()).collect();
            reqwest::header::HeaderValue::from_str(&format!("project_id={encoded_proj}")).ok()
        };
        let quota_project_header = config
            .auth_options
            .get("quota_project_id")
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
            .map(str::to_owned)
            .or_else(|| {
                token_cache
                    .as_ref()
                    .and_then(SharedGcpTokenCacheHandle::quota_project_id)
                    .map(|s| s.trim().to_string())
                    .filter(|s| !s.is_empty())
            })
            .and_then(|qp| reqwest::header::HeaderValue::from_str(&qp).ok());

        Ok(Self {
            config,
            rest_endpoint,
            storage_endpoint,
            queries_url,
            jobs_url,
            queries_base_url,
            jobs_base_url,
            project_parent,
            default_dataset_json,
            config_labels_json,
            max_bytes_billed_str,
            job_timeout_ms_str,
            routing_header,
            quota_project_header,
            http_client,
            token_cache,
            injected_read: None,
            read_client: tokio::sync::RwLock::new(None),
            write_client: tokio::sync::RwLock::new(None),
            closed: AtomicBool::new(false),
        })
    }

    /// Construct a [`BigQueryClient`] with an injected Storage [`Read`] client (for stub testing).
    pub fn with_read_client(
        config: BigQueryClientConfig,
        read: Read,
    ) -> Result<Self, BigQueryError> {
        let mut client = Self::new(config)?;
        client.injected_read = Some(Arc::new(read));
        Ok(client)
    }

    /// Close this client idempotently, releasing cached Storage API handles and rejecting further calls.
    pub fn close(&self) {
        self.closed.store(true, Ordering::Release);
        if let Ok(mut guard) = self.read_client.try_write() {
            *guard = None;
        }
        if let Ok(mut guard) = self.write_client.try_write() {
            *guard = None;
        }
    }

    /// Return `true` if [`BigQueryClient::close`] has been called.
    #[inline]
    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    pub(crate) fn ensure_open(&self) -> Result<(), BigQueryError> {
        if self.is_closed() {
            return Err(BigQueryError::InvalidArgument(
                "BigQuery client is closed".to_string(),
            ));
        }
        Ok(())
    }

    fn build_grpc_tls_extension(
        &self,
    ) -> Result<Option<tonic::transport::ClientTlsConfig>, BigQueryError> {
        if self.config.tls_profile == TlsProfile::Strict {
            return Err(BigQueryError::InvalidArgument(
                "BigQuery Storage Read/Write gRPC clients do not yet support tls_profile='strict' because upstream google-cloud-gax/tonic omits custom rustls::ClientConfig; use tls_profile='compatible' for Storage API calls"
                    .to_string(),
            ));
        }
        if let Some(ref pem) = self.config.ca_pem
            && !is_cleartext_http_url(&self.storage_endpoint)
        {
            return Ok(Some(
                tonic::transport::ClientTlsConfig::new()
                    .with_webpki_roots()
                    .ca_certificate(tonic::transport::Certificate::from_pem(pem.clone())),
            ));
        }
        Ok(None)
    }

    async fn storage_read(&self) -> Result<Arc<Read>, BigQueryError> {
        self.ensure_open()?;
        if let Some(ref read) = self.injected_read {
            return Ok(Arc::clone(read));
        }
        if let Some(read) = self.read_client.read().await.as_ref() {
            return Ok(Arc::clone(read));
        }
        let mut guard = self.read_client.write().await;
        self.ensure_open()?;
        if let Some(read) = guard.as_ref() {
            return Ok(Arc::clone(read));
        }
        let tls_ext = self.build_grpc_tls_extension()?;
        install_rustls_provider();
        let mut builder = Read::builder()
            .with_endpoint(self.storage_endpoint.clone())
            .with_credentials(official_credentials(self.token_cache.clone()));
        if let Some(tls_cfg) = tls_ext {
            builder = builder.with_extension(tls_cfg);
        }
        if let Some(ms) = self.config.job_timeout_ms {
            builder = builder.with_retry_policy(
                google_cloud_gax::retry_policy::Aip194Strict
                    .with_time_limit(Duration::from_millis(ms.max(1))),
            );
        }
        let read = Arc::new(builder.build().await.map_err(|e| {
            BigQueryError::Http(format!("failed to build BigQuery Read client: {e}"))
        })?);
        self.ensure_open()?;
        *guard = Some(Arc::clone(&read));
        Ok(read)
    }

    async fn storage_write(&self) -> Result<Arc<Write>, BigQueryError> {
        self.ensure_open()?;
        if let Some(write) = self.write_client.read().await.as_ref() {
            return Ok(Arc::clone(write));
        }
        let mut guard = self.write_client.write().await;
        self.ensure_open()?;
        if let Some(write) = guard.as_ref() {
            return Ok(Arc::clone(write));
        }
        let tls_ext = self.build_grpc_tls_extension()?;
        if tls_ext.is_some() {
            return Err(BigQueryError::InvalidArgument(
                "BigQuery Storage Write gRPC client does not yet support custom ca_pem because upstream google-cloud-bigquery 0.21.0 Write::builder() omits with_extension(ClientTlsConfig); use Storage Read or REST v2 for custom ca_pem"
                    .to_string(),
            ));
        }
        install_rustls_provider();
        let write = Arc::new(
            Write::builder()
                .with_endpoint(self.storage_endpoint.clone())
                .with_credentials(official_credentials(self.token_cache.clone()))
                .build()
                .await
                .map_err(|e| {
                    BigQueryError::Http(format!("failed to build BigQuery Write client: {e}"))
                })?,
        );
        self.ensure_open()?;
        *guard = Some(Arc::clone(&write));
        Ok(write)
    }

    /// Return a reference to the client configuration.
    pub fn config(&self) -> &BigQueryClientConfig {
        &self.config
    }

    /// Precomputed effective BigQuery REST v2 base URL.
    #[inline]
    pub fn rest_endpoint(&self) -> &str {
        &self.rest_endpoint
    }

    /// Precomputed effective BigQuery Storage API gRPC base URL.
    #[inline]
    pub fn storage_endpoint(&self) -> &str {
        &self.storage_endpoint
    }

    /// Precomputed `x-goog-request-params` header value for project routing.
    #[inline]
    pub fn routing_header(&self) -> Option<&reqwest::header::HeaderValue> {
        self.routing_header.as_ref()
    }

    /// Execute a GoogleSQL statement or query over BigQuery REST v2 (`jobs.query` fast-path with
    /// automatic promotion to `jobs.insert`, poll continuation, and `pageToken` drain).
    pub async fn query(
        &self,
        sql: &str,
        params: &[BigQueryQueryParameter],
        session_id: Option<&str>,
    ) -> Result<BigQueryQueryResult, BigQueryError> {
        self.ensure_open()?;
        let opts = BigQueryQueryOptions {
            session_id: session_id.map(str::to_string),
            ..Default::default()
        };
        self.query_with_options(sql, params, &opts).await
    }

    /// Execute a GoogleSQL query with explicit [`BigQueryQueryOptions`].
    pub async fn query_with_options(
        &self,
        sql: &str,
        params: &[BigQueryQueryParameter],
        options: &BigQueryQueryOptions,
    ) -> Result<BigQueryQueryResult, BigQueryError> {
        self.ensure_open()?;
        if options.dry_run
            || options.destination_table.is_some()
            || options.priority.as_deref() == Some("BATCH")
            || requires_jobs_insert_sql(sql)
        {
            return self.execute_jobs_insert_query(sql, params, options).await;
        }
        self.execute_fastpath_query(sql, params, options).await
    }

    /// Execute a `dryRun: true` query via `jobs.insert` to estimate bytes processed and extract output schema.
    pub async fn dry_run(
        &self,
        sql: &str,
        params: &[BigQueryQueryParameter],
    ) -> Result<BigQueryDryRunResult, BigQueryError> {
        self.ensure_open()?;
        let opts = BigQueryQueryOptions {
            dry_run: true,
            ..Default::default()
        };
        let payload = self.build_jobs_insert_payload(sql, params, &opts);
        let resp = self
            .send_rest_json(reqwest::Method::POST, &self.jobs_url, Some(&payload))
            .await?;
        check_rest_error(&resp)?;

        let stats = resp.get("statistics");
        let query_stats = stats.and_then(|s| s.get("query"));
        let total_bytes_processed = query_stats
            .and_then(|q| q.get("totalBytesProcessed"))
            .or_else(|| stats.and_then(|s| s.get("totalBytesProcessed")))
            .and_then(parse_json_i64)
            .unwrap_or(0);
        let total_bytes_billed = query_stats
            .and_then(|q| q.get("totalBytesBilled"))
            .or_else(|| stats.and_then(|s| s.get("totalBytesBilled")))
            .and_then(parse_json_i64)
            .unwrap_or(total_bytes_processed);
        let cache_hit = query_stats
            .and_then(|q| q.get("cacheHit"))
            .and_then(Value::as_bool)
            .unwrap_or(false);

        let referenced_tables = query_stats
            .and_then(|q| q.get("referencedTables"))
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(|t| {
                        let p = t.get("projectId")?.as_str()?;
                        let d = t.get("datasetId")?.as_str()?;
                        let tbl = t.get("tableId")?.as_str()?;
                        Some(format!("{p}.{d}.{tbl}"))
                    })
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();

        let schema = query_stats
            .and_then(|q| q.get("schema"))
            .or_else(|| resp.get("schema"))
            .and_then(|s| s.get("fields"))
            .and_then(Value::as_array)
            .map(|arr| {
                arr.iter()
                    .filter_map(BigQueryFieldSchema::from_rest_json)
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();

        Ok(BigQueryDryRunResult {
            total_bytes_processed,
            total_bytes_billed,
            cache_hit,
            referenced_tables,
            schema,
        })
    }

    /// Submit a BigQuery query job via `jobs.insert` and poll `jobs.get` until `status.state == "DONE"`
    /// without draining REST JSON rows, returning the job's [`DestinationTableRef`].
    pub async fn submit_query_job_and_wait(
        &self,
        sql: &str,
        params: &[BigQueryQueryParameter],
        options: &BigQueryQueryOptions,
    ) -> Result<DestinationTableRef, BigQueryError> {
        self.submit_query_job_and_wait_with_policy(
            sql,
            params,
            options,
            DEFAULT_POLL_INITIAL_DELAY,
            DEFAULT_POLL_MAX_DELAY,
            DEFAULT_MAX_POLL_ITERATIONS,
        )
        .await
    }

    async fn submit_query_job_and_wait_with_policy(
        &self,
        sql: &str,
        params: &[BigQueryQueryParameter],
        options: &BigQueryQueryOptions,
        initial_delay: Duration,
        max_delay: Duration,
        max_polls: usize,
    ) -> Result<DestinationTableRef, BigQueryError> {
        self.ensure_open()?;
        if options.dry_run {
            return Err(BigQueryError::InvalidArgument(
                "submit_query_job_and_wait does not support dry_run=true; use dry_run() instead"
                    .to_string(),
            ));
        }

        let payload = self.build_jobs_insert_payload(sql, params, options);
        let mut current = self
            .send_rest_json(reqwest::Method::POST, &self.jobs_url, Some(&payload))
            .await?;
        check_rest_error(&current)?;

        let job_project_id = current
            .get("jobReference")
            .and_then(|jr| jr.get("projectId"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(self.config.project_id.as_str())
            .to_string();
        let job_id = current
            .get("jobReference")
            .and_then(|jr| jr.get("jobId"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);
        let mut location = current
            .get("jobReference")
            .and_then(|jr| jr.get("location"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .or_else(|| self.config.location.clone());

        let timeout_ms = options.job_timeout_ms.or(self.config.job_timeout_ms);
        let deadline = timeout_ms.map(|ms| tokio::time::Instant::now() + Duration::from_millis(ms));
        let mut delay = initial_delay;
        let mut polls = 0usize;

        while !current
            .get("status")
            .and_then(|s| s.get("state"))
            .and_then(Value::as_str)
            .is_some_and(|st| st.eq_ignore_ascii_case("DONE"))
        {
            let jid = job_id.as_deref().ok_or_else(|| {
                BigQueryError::InvalidArgument(
                    "BigQuery jobs.insert response is not DONE and omits jobReference.jobId"
                        .to_string(),
                )
            })?;
            if polls >= max_polls {
                return Err(BigQueryError::Api {
                    status: 504,
                    message: format!(
                        "BigQuery job '{jid}' did not complete within {max_polls} poll attempts"
                    ),
                    reason: Some("timeout".to_string()),
                    canonical_status: Some("DEADLINE_EXCEEDED".to_string()),
                });
            }
            if let Some(dl) = deadline
                && tokio::time::Instant::now() >= dl
            {
                return Err(BigQueryError::Api {
                    status: 504,
                    message: format!("BigQuery job '{jid}' polling exceeded deadline"),
                    reason: Some("timeout".to_string()),
                    canonical_status: Some("DEADLINE_EXCEEDED".to_string()),
                });
            }
            let sleep_for = match deadline {
                Some(dl) => delay.min(dl.saturating_duration_since(tokio::time::Instant::now())),
                None => delay,
            };
            if !sleep_for.is_zero() {
                tokio::time::sleep(sleep_for).await;
            }
            delay = delay.saturating_mul(2).min(max_delay);
            polls += 1;

            let poll_url = self.build_job_url(&job_project_id, jid, location.as_deref(), None)?;
            current = self
                .send_rest_json_for_project(
                    reqwest::Method::GET,
                    &poll_url,
                    None,
                    Some(&job_project_id),
                )
                .await?;
            check_rest_error(&current)?;
            if location.is_none() {
                location = current
                    .get("jobReference")
                    .and_then(|jr| jr.get("location"))
                    .and_then(Value::as_str)
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string);
            }
        }

        let mut dest = extract_destination_table_ref(&current)?;
        if dest.job_id.is_none() {
            dest.job_id = job_id;
        }
        if dest.location.is_none() {
            dest.location = location;
        }
        Ok(dest)
    }

    /// Request cancellation of a running BigQuery job via `POST .../jobs/{jobId}/cancel`.
    pub async fn cancel_job(
        &self,
        project_id: &str,
        location: Option<&str>,
        job_id: &str,
    ) -> Result<BigQueryCancelJobResult, BigQueryError> {
        self.ensure_open()?;
        let trimmed_job_id = job_id.trim();
        if trimmed_job_id.is_empty() {
            return Err(BigQueryError::InvalidArgument(
                "BigQuery cancel_job requires a non-empty job_id".to_string(),
            ));
        }
        let eff_project = if project_id.trim().is_empty() {
            self.config.project_id.trim()
        } else {
            project_id.trim()
        };
        if eff_project.is_empty() {
            return Err(BigQueryError::InvalidArgument(
                "BigQuery cancel_job requires a non-empty project_id".to_string(),
            ));
        }
        let eff_location = location
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .or_else(|| {
                self.config
                    .location
                    .as_deref()
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
            });
        let url = self.build_job_url(eff_project, trimmed_job_id, eff_location, Some("cancel"))?;
        let resp = self
            .send_rest_json_for_project(reqwest::Method::POST, &url, None, Some(eff_project))
            .await?;
        check_rest_error(&resp)?;

        let job_obj = resp.get("job").unwrap_or(&resp);
        let job_ref = job_obj.get("jobReference");
        let resolved_project = job_ref
            .and_then(|jr| jr.get("projectId"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(eff_project)
            .to_string();
        let resolved_job_id = job_ref
            .and_then(|jr| jr.get("jobId"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or(trimmed_job_id)
            .to_string();
        let resolved_location = job_ref
            .and_then(|jr| jr.get("location"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string)
            .or_else(|| eff_location.map(str::to_string));
        let state = job_obj
            .get("status")
            .and_then(|s| s.get("state"))
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .unwrap_or("UNKNOWN")
            .to_string();

        Ok(BigQueryCancelJobResult {
            project_id: resolved_project,
            job_id: resolved_job_id,
            location: resolved_location,
            state,
        })
    }

    async fn create_read_session(
        &self,
        read: &Read,
        project_id: &str,
        dataset_id: &str,
        table_id: &str,
        selected_fields: &[String],
        row_restriction: Option<&str>,
        max_streams: i32,
        compression: BigQueryArrowCompression,
        snapshot_time_unix_micros: Option<i64>,
    ) -> Result<bq_model::ReadSession, BigQueryError> {
        let eff_project = if project_id.trim().is_empty() {
            &self.config.project_id
        } else {
            project_id.trim()
        };
        let table_resource =
            format!("projects/{eff_project}/datasets/{dataset_id}/tables/{table_id}");
        let parent = if eff_project == self.config.project_id {
            self.project_parent.clone()
        } else {
            format!("projects/{eff_project}")
        };

        let mut read_opts = bq_model::read_session::TableReadOptions::new();
        let mut has_read_opts = false;
        if !selected_fields.is_empty() {
            read_opts = read_opts.set_selected_fields(selected_fields.to_vec());
            has_read_opts = true;
        }
        if let Some(filter) = row_restriction.filter(|s| !s.is_empty()) {
            read_opts = read_opts.set_row_restriction(filter);
            has_read_opts = true;
        }
        let codec = match compression {
            BigQueryArrowCompression::Unspecified => None,
            BigQueryArrowCompression::Lz4Frame => {
                Some(bq_model::arrow_serialization_options::CompressionCodec::Lz4Frame)
            }
            BigQueryArrowCompression::Zstd => {
                Some(bq_model::arrow_serialization_options::CompressionCodec::Zstd)
            }
        };
        if let Some(c) = codec {
            read_opts = read_opts.set_arrow_serialization_options(
                bq_model::ArrowSerializationOptions::new().set_buffer_compression(c),
            );
            has_read_opts = true;
        }

        let mut req_session = bq_model::ReadSession::new()
            .set_table(table_resource)
            .set_data_format(bq_model::DataFormat::Arrow);
        if has_read_opts {
            req_session = req_session.set_read_options(read_opts);
        }
        if let Some(snapshot_micros) = snapshot_time_unix_micros {
            let ts = wkt_timestamp_from_micros(snapshot_micros)?;
            req_session = req_session.set_table_modifiers(
                bq_model::read_session::TableModifiers::new().set_snapshot_time(ts),
            );
        }

        let session = read
            .create_read_session()
            .set_parent(parent)
            .set_read_session(req_session)
            .set_max_stream_count(max_streams.max(1))
            .send()
            .await?;
        Ok(session)
    }

    /// Stream a BigQuery table via Storage Read API v1 (`CreateReadSession` + parallel `ReadRows`)
    /// as a backpressured pure-Rust [`BigQueryReadStream`] implementing [`ArrowStreamSource`].
    ///
    /// Decodes each incoming Arrow IPC frame (including `LZ4_FRAME` and `ZSTD` `BodyCompression`)
    /// once per batch over a bounded `tokio::sync::mpsc` channel, applies `TableModifiers.snapshot_time`
    /// when configured, and resumes individual streams from `cumulative_rows_read` on transient
    /// gRPC errors (`UNAVAILABLE`, `INTERNAL`, `RESOURCE_EXHAUSTED`).
    pub async fn read_table_stream(
        &self,
        project_id: &str,
        dataset_id: &str,
        table_id: &str,
        options: BigQueryReadStreamOptions,
    ) -> Result<BigQueryReadStream, BigQueryError> {
        self.ensure_open()?;
        let read = self.storage_read().await?;
        let session = self
            .create_read_session(
                &read,
                project_id,
                dataset_id,
                table_id,
                &options.selected_fields,
                options.row_restriction.as_deref(),
                options.max_streams,
                options.compression,
                options.snapshot_time_unix_micros,
            )
            .await?;

        let schema_bytes = session
            .arrow_schema()
            .map(|s| s.serialized_schema.clone())
            .filter(|b| !b.is_empty())
            .ok_or_else(|| {
                BigQueryError::InvalidArgument(
                    "CreateReadSession returned no Arrow schema".to_string(),
                )
            })?;
        let schema = decode_storage_read_schema(&schema_bytes)?;

        let capacity = options.channel_capacity.max(1);
        let (tx, rx) = mpsc::channel::<Result<RecordBatch, TransportError>>(capacity);
        let cancel_signal = Arc::new(CancelSignal::new());
        let cancel_handle = Arc::new(BigQueryReadCancelHandle::new(Arc::clone(&cancel_signal)));

        let resume_policy = options.resume_policy;
        for stream in session.streams {
            let read_clone = Arc::clone(&read);
            let schema_clone = Arc::clone(&schema);
            let tx_clone = tx.clone();
            let cancel_handle_clone = Arc::clone(&cancel_handle);
            let policy = resume_policy.clone();
            let stream_name = stream.name;
            let join_handle = tokio::spawn(async move {
                let mut cumulative_rows_read: i64 = 0;
                let mut retries_used: usize = 0;
                let mut backoff = policy.initial_backoff;

                'reconnect: loop {
                    if cancel_handle_clone.is_stopped() || tx_clone.is_closed() {
                        return;
                    }
                    let open_result = read_clone
                        .read_rows()
                        .set_read_stream(stream_name.clone())
                        .set_offset(cumulative_rows_read)
                        .send()
                        .await;
                    let mut response_stream = match open_result {
                        Ok(stream) => stream,
                        Err(err) => {
                            if cancel_handle_clone.is_stopped() {
                                return;
                            }
                            let info = gax_error_info(&err);
                            if matches!(info.code, 14 | 13 | 8)
                                && retries_used < policy.max_retries_per_stream
                            {
                                retries_used += 1;
                                if !backoff.is_zero() {
                                    let notified = cancel_handle_clone.notify.notified();
                                    tokio::pin!(notified);
                                    notified.as_mut().enable();
                                    if cancel_handle_clone.is_stopped() {
                                        return;
                                    }
                                    tokio::select! {
                                        () = tokio::time::sleep(backoff) => {}
                                        () = &mut notified => return,
                                    }
                                }
                                if cancel_handle_clone.is_stopped() {
                                    return;
                                }
                                backoff = backoff.saturating_mul(2).min(policy.max_backoff);
                                continue 'reconnect;
                            }
                            let transport_err =
                                bigquery_error_to_transport(BigQueryError::Client(err));
                            let _ = tx_clone.send(Err(transport_err)).await;
                            cancel_handle_clone.abort_siblings_only();
                            return;
                        }
                    };

                    while let Some(item) = response_stream.next().await {
                        if cancel_handle_clone.is_stopped() {
                            return;
                        }
                        match item {
                            Ok(resp) => {
                                if resp.row_count < 0 {
                                    let _ = tx_clone
                                        .send(Err(TransportError::InvalidConfig(format!(
                                            "BigQuery ReadRows returned negative row_count {}",
                                            resp.row_count
                                        ))))
                                        .await;
                                    cancel_handle_clone.abort_siblings_only();
                                    return;
                                }
                                let next_offset = match cumulative_rows_read
                                    .checked_add(resp.row_count)
                                {
                                    Some(v) => v,
                                    None => {
                                        let _ = tx_clone
                                            .send(Err(TransportError::InvalidConfig(
                                                "BigQuery ReadRows cumulative row offset overflowed i64"
                                                    .to_string(),
                                            )))
                                            .await;
                                        cancel_handle_clone.abort_siblings_only();
                                        return;
                                    }
                                };
                                if let Some(batch_pb) = resp.arrow_record_batch()
                                    && !batch_pb.serialized_record_batch.is_empty()
                                {
                                    let decoded = match decode_storage_read_record_batch(
                                        &schema_clone,
                                        &batch_pb.serialized_record_batch,
                                    ) {
                                        Ok(batch) => batch,
                                        Err(err) => {
                                            let _ = tx_clone
                                                .send(Err(bigquery_error_to_transport(err)))
                                                .await;
                                            cancel_handle_clone.abort_siblings_only();
                                            return;
                                        }
                                    };
                                    cumulative_rows_read = next_offset;
                                    if tx_clone.send(Ok(decoded)).await.is_err() {
                                        return;
                                    }
                                } else {
                                    cumulative_rows_read = next_offset;
                                }
                            }
                            Err(err) => {
                                if cancel_handle_clone.is_stopped() {
                                    return;
                                }
                                let info = gax_error_info(&err);
                                if matches!(info.code, 14 | 13 | 8)
                                    && retries_used < policy.max_retries_per_stream
                                {
                                    retries_used += 1;
                                    if !backoff.is_zero() {
                                        let notified = cancel_handle_clone.notify.notified();
                                        tokio::pin!(notified);
                                        notified.as_mut().enable();
                                        if cancel_handle_clone.is_stopped() {
                                            return;
                                        }
                                        tokio::select! {
                                            () = tokio::time::sleep(backoff) => {}
                                            () = &mut notified => return,
                                        }
                                    }
                                    if cancel_handle_clone.is_stopped() {
                                        return;
                                    }
                                    backoff = backoff.saturating_mul(2).min(policy.max_backoff);
                                    continue 'reconnect;
                                }
                                let transport_err =
                                    bigquery_error_to_transport(BigQueryError::Client(err));
                                let _ = tx_clone.send(Err(transport_err)).await;
                                cancel_handle_clone.abort_siblings_only();
                                return;
                            }
                        }
                    }
                    break 'reconnect;
                }
            });
            cancel_handle.register_abort(join_handle.abort_handle());
        }
        drop(tx);

        Ok(BigQueryReadStream {
            schema: Arc::clone(&schema),
            channel: ChannelArrowStreamSource::new(schema, rx, None),
            cancel_signal,
            cancel_handle,
            exhausted: false,
        })
    }

    /// Read a BigQuery table via Storage Read API v1 (`CreateReadSession` + parallel `ReadRows` streams)
    /// directly into a zero-copy `VTBARROW` shared-memory `ShmRegion`.
    pub async fn read_table_to_shm_arrow(
        &self,
        project_id: &str,
        dataset_id: &str,
        table_id: &str,
        selected_fields: &[String],
        row_restriction: Option<&str>,
        max_streams: i32,
    ) -> Result<(String, usize, usize, Arc<ShmRegion>), BigQueryError> {
        self.read_table_to_shm_arrow_with_options(
            project_id,
            dataset_id,
            table_id,
            selected_fields,
            row_restriction,
            max_streams,
            BigQueryArrowCompression::Lz4Frame,
            None,
        )
        .await
    }

    /// Read a BigQuery table via Storage Read API v1 with an explicit Arrow compression codec.
    pub async fn read_table_to_shm_arrow_with_compression(
        &self,
        project_id: &str,
        dataset_id: &str,
        table_id: &str,
        selected_fields: &[String],
        row_restriction: Option<&str>,
        max_streams: i32,
        compression: BigQueryArrowCompression,
    ) -> Result<(String, usize, usize, Arc<ShmRegion>), BigQueryError> {
        self.read_table_to_shm_arrow_with_options(
            project_id,
            dataset_id,
            table_id,
            selected_fields,
            row_restriction,
            max_streams,
            compression,
            None,
        )
        .await
    }

    /// Read a BigQuery table via Storage Read API v1 with explicit Arrow compression codec and
    /// optional `TableModifiers.snapshot_time` (Unix epoch microseconds).
    pub async fn read_table_to_shm_arrow_with_options(
        &self,
        project_id: &str,
        dataset_id: &str,
        table_id: &str,
        selected_fields: &[String],
        row_restriction: Option<&str>,
        max_streams: i32,
        compression: BigQueryArrowCompression,
        snapshot_time_unix_micros: Option<i64>,
    ) -> Result<(String, usize, usize, Arc<ShmRegion>), BigQueryError> {
        self.ensure_open()?;
        let read = self.storage_read().await?;
        let session = self
            .create_read_session(
                &read,
                project_id,
                dataset_id,
                table_id,
                selected_fields,
                row_restriction,
                max_streams,
                compression,
                snapshot_time_unix_micros,
            )
            .await?;

        let schema_bytes = session
            .arrow_schema()
            .map(|s| s.serialized_schema.clone())
            .filter(|b| !b.is_empty())
            .ok_or_else(|| {
                BigQueryError::InvalidArgument(
                    "CreateReadSession returned no Arrow schema".to_string(),
                )
            })?;

        let mut join_set = tokio::task::JoinSet::new();
        for (stream_idx, stream) in session.streams.into_iter().enumerate() {
            let read_clone = read.clone();
            let stream_name = stream.name;
            join_set.spawn(async move {
                let mut reader = read_clone
                    .read_rows()
                    .set_read_stream(stream_name)
                    .set_offset(0)
                    .into_reader();
                let mut batches = Vec::new();
                while let Some(resp) = reader.next().await {
                    let resp = resp?;
                    if let Some(batch) = resp.arrow_record_batch()
                        && !batch.serialized_record_batch.is_empty()
                    {
                        let rows = resp.row_count.max(0) as usize;
                        batches.push((batch.serialized_record_batch.clone(), rows));
                    }
                }
                Ok::<(usize, Vec<(Bytes, usize)>), BigQueryError>((stream_idx, batches))
            });
        }

        let mut results_by_stream = Vec::with_capacity(join_set.len());
        while let Some(joined) = join_set.join_next().await {
            let pair =
                joined.map_err(|e| BigQueryError::Http(format!("ReadRows task failed: {e}")))??;
            results_by_stream.push(pair);
        }

        write_read_rows_batches_to_shm(&schema_bytes, results_by_stream)
    }

    /// Append an Arrow IPC stream slice to `parent_table` (`projects/{p}/datasets/{d}/tables/{t}`) over
    /// BigQuery Storage Write API v1 (`_default`, `COMMITTED`, `PENDING`, or `BUFFERED`).
    pub async fn append_arrow_stream(
        &self,
        parent_table: &str,
        arrow_ipc_bytes: &[u8],
        mode: &str,
    ) -> Result<BigQueryAppendResult, BigQueryError> {
        self.ensure_open()?;
        let _ = BigQueryWriteMode::from_str_mode(mode)?;
        let table = self.normalize_table_resource(parent_table)?;
        if arrow_ipc_bytes.is_empty() {
            return Ok(BigQueryAppendResult {
                appended_rows: 0,
                write_stream: format!("{table}/streams/_default"),
            });
        }
        self.append_arrow_stream_bytes(&table, Bytes::copy_from_slice(arrow_ipc_bytes), mode)
            .await
    }

    /// Append an owned [`Bytes`] Arrow IPC stream (or `VTBARROW` frame) to `parent_table` with
    /// zero-copy frame slicing and optional column projection.
    pub async fn append_arrow_stream_bytes(
        &self,
        parent_table: &str,
        arrow_ipc_bytes: Bytes,
        mode: &str,
    ) -> Result<BigQueryAppendResult, BigQueryError> {
        self.append_arrow_stream_bytes_with_columns(parent_table, arrow_ipc_bytes, None, mode)
            .await
    }

    /// Append an owned [`Bytes`] Arrow IPC stream (or `VTBARROW` frame) with optional column projection.
    pub async fn append_arrow_stream_bytes_with_columns(
        &self,
        parent_table: &str,
        arrow_ipc_bytes: Bytes,
        columns: Option<&[String]>,
        mode: &str,
    ) -> Result<BigQueryAppendResult, BigQueryError> {
        self.ensure_open()?;
        let write_mode = BigQueryWriteMode::from_str_mode(mode)?;
        let table = self.normalize_table_resource(parent_table)?;
        let plan =
            ArrowAppendPlan::build_from_ipc_with_columns(arrow_ipc_bytes, columns, write_mode)?;
        self.append_arrow_plan(&table, plan, write_mode).await
    }

    /// Append record batches from an Arrow C Data Interface [`ArrowFfiInput`] directly over Storage Write.
    pub async fn append_arrow_ffi(
        &self,
        parent_table: &str,
        input: ArrowFfiInput,
        columns: Option<Vec<String>>,
        mode: &str,
    ) -> Result<BigQueryAppendResult, BigQueryError> {
        self.ensure_open()?;
        let write_mode = BigQueryWriteMode::from_str_mode(mode)?;
        let table = self.normalize_table_resource(parent_table)?;
        let plan = if matches!(input, ArrowFfiInput::Stream(_)) {
            tokio::task::spawn_blocking(move || {
                ArrowAppendPlan::build_from_ffi(input, columns.as_deref(), write_mode)
            })
            .await
            .map_err(|e| BigQueryError::Http(format!("Arrow FFI stream task failed: {e}")))??
        } else {
            ArrowAppendPlan::build_from_ffi(input, columns.as_deref(), write_mode)?
        };
        self.append_arrow_plan(&table, plan, write_mode).await
    }

    async fn append_arrow_plan(
        &self,
        table: &str,
        plan: ArrowAppendPlan,
        write_mode: BigQueryWriteMode,
    ) -> Result<BigQueryAppendResult, BigQueryError> {
        if plan.requests.is_empty() {
            return Ok(BigQueryAppendResult {
                appended_rows: 0,
                write_stream: format!("{table}/streams/_default"),
            });
        }

        let write = self.storage_write().await?;
        let schema = bq_model::ArrowSchema::new().set_serialized_schema(plan.schema.clone());

        match write_mode {
            BigQueryWriteMode::Default => {
                let writer = write
                    .open_default_stream(table)
                    .with_retry_policy(WriteRetryableErrors.with_attempt_limit(3))
                    .build_arrow(schema)
                    .await
                    .map_err(map_writer_builder_error)?;
                let mut pending = Vec::with_capacity(plan.requests.len());
                for req in &plan.requests {
                    pending.push(writer.append(build_arrow_record_batch(req)).send());
                }
                let mut offsets = Vec::with_capacity(pending.len());
                for fut in pending {
                    let resp = fut.await.map_err(map_append_error)?;
                    offsets.push(resp.offset);
                }
                let appended_rows = plan.verify_responses(&offsets)?;
                Ok(BigQueryAppendResult {
                    appended_rows,
                    write_stream: format!("{table}/streams/_default"),
                })
            }
            BigQueryWriteMode::Committed => {
                let writer = write
                    .create_stream::<CommittedStream>(table)
                    .build_arrow(schema)
                    .await
                    .map_err(map_writer_builder_error)?;
                let write_stream = writer.write_stream().to_string();
                let mut pending = Vec::with_capacity(plan.requests.len());
                for req in &plan.requests {
                    pending.push(
                        writer
                            .append(build_arrow_record_batch(req))
                            .set_offset(req.offset.unwrap_or(0))
                            .send(),
                    );
                }
                let mut offsets = Vec::with_capacity(pending.len());
                for fut in pending {
                    let resp = fut.await.map_err(map_append_error)?;
                    offsets.push(resp.offset);
                }
                let appended_rows = plan.verify_responses(&offsets)?;
                Ok(BigQueryAppendResult {
                    appended_rows,
                    write_stream,
                })
            }
            BigQueryWriteMode::Pending => {
                let writer = write
                    .create_stream::<PendingStream>(table)
                    .build_arrow(schema)
                    .await
                    .map_err(map_writer_builder_error)?;
                let write_stream = writer.write_stream().to_string();
                let mut pending = Vec::with_capacity(plan.requests.len());
                for req in &plan.requests {
                    pending.push(
                        writer
                            .append(build_arrow_record_batch(req))
                            .set_offset(req.offset.unwrap_or(0))
                            .send(),
                    );
                }
                let mut offsets = Vec::with_capacity(pending.len());
                for fut in pending {
                    let resp = fut.await.map_err(map_append_error)?;
                    offsets.push(resp.offset);
                }
                let appended_rows = plan.verify_responses(&offsets)?;
                writer.finalize().await?;
                writer.commit().await.map_err(map_commit_error)?;
                Ok(BigQueryAppendResult {
                    appended_rows,
                    write_stream,
                })
            }
            BigQueryWriteMode::Buffered => {
                let writer = write
                    .create_stream::<BufferedStream>(table)
                    .build_arrow(schema)
                    .await
                    .map_err(map_writer_builder_error)?;
                let write_stream = writer.write_stream().to_string();
                let mut pending = Vec::with_capacity(plan.requests.len());
                for req in &plan.requests {
                    pending.push(
                        writer
                            .append(build_arrow_record_batch(req))
                            .set_offset(req.offset.unwrap_or(0))
                            .send(),
                    );
                }
                let mut offsets = Vec::with_capacity(pending.len());
                for fut in pending {
                    let resp = fut.await.map_err(map_append_error)?;
                    offsets.push(resp.offset);
                }
                let appended_rows = plan.verify_responses(&offsets)?;
                if plan.total_rows() > 0 {
                    writer.flush(plan.total_rows() - 1).await?;
                }
                Ok(BigQueryAppendResult {
                    appended_rows,
                    write_stream,
                })
            }
        }
    }

    fn normalize_table_resource(&self, table: &str) -> Result<String, BigQueryError> {
        let trimmed = table.trim();
        if trimmed.starts_with("projects/") {
            return Ok(trimmed.to_string());
        }
        let parts = split_bigquery_table_parts(trimmed);
        match parts.as_slice() {
            [p, d, t] => Ok(format!("projects/{p}/datasets/{d}/tables/{t}")),
            [d, t] => Ok(format!(
                "projects/{}/datasets/{d}/tables/{t}",
                self.config.project_id
            )),
            [t] if !t.is_empty() => {
                let ds = self.config.dataset_id.as_deref().ok_or_else(|| {
                    BigQueryError::InvalidArgument(format!(
                        "unqualified table `{t}` requires dataset_id in BigQueryClientConfig"
                    ))
                })?;
                Ok(format!(
                    "projects/{}/datasets/{ds}/tables/{t}",
                    self.config.project_id
                ))
            }
            _ => Err(BigQueryError::InvalidArgument(format!(
                "invalid BigQuery table identifier: `{table}`"
            ))),
        }
    }

    async fn execute_fastpath_query(
        &self,
        sql: &str,
        params: &[BigQueryQueryParameter],
        options: &BigQueryQueryOptions,
    ) -> Result<BigQueryQueryResult, BigQueryError> {
        let payload = self.build_fastpath_query_payload(sql, params, options);
        let resp = self
            .send_rest_json(reqwest::Method::POST, &self.queries_url, Some(&payload))
            .await?;
        let timeout_ms = options.job_timeout_ms.or(self.config.job_timeout_ms);
        self.collect_query_response_pages(resp, timeout_ms).await
    }

    async fn execute_jobs_insert_query(
        &self,
        sql: &str,
        params: &[BigQueryQueryParameter],
        options: &BigQueryQueryOptions,
    ) -> Result<BigQueryQueryResult, BigQueryError> {
        let payload = self.build_jobs_insert_payload(sql, params, options);
        let resp = self
            .send_rest_json(reqwest::Method::POST, &self.jobs_url, Some(&payload))
            .await?;
        check_rest_error(&resp)?;

        let job_ref = resp.get("jobReference");
        let job_id = job_ref
            .and_then(|jr| jr.get("jobId"))
            .and_then(Value::as_str)
            .map(str::to_string);
        let location = job_ref
            .and_then(|jr| jr.get("location"))
            .and_then(Value::as_str)
            .map(str::to_string)
            .or_else(|| self.config.location.clone());

        let insert_session_id = resp
            .get("sessionInfo")
            .or_else(|| resp.get("statistics").and_then(|s| s.get("sessionInfo")))
            .and_then(|si| si.get("sessionId"))
            .and_then(Value::as_str)
            .map(str::to_string);

        let Some(ref jid) = job_id else {
            return decode_single_query_response(&resp);
        };

        let timeout_ms = options.job_timeout_ms.or(self.config.job_timeout_ms);
        let query_results_url = self.build_get_query_results_url(jid, location.as_deref(), None)?;
        match self
            .send_rest_json(reqwest::Method::GET, &query_results_url, None)
            .await
        {
            Ok(qresp) => {
                let mut result = self.collect_query_response_pages(qresp, timeout_ms).await?;
                if result.session_id.is_none() {
                    result.session_id = insert_session_id;
                }
                Ok(result)
            }
            Err(BigQueryError::Api { status: 404, .. }) => decode_single_query_response(&resp),
            Err(e) => Err(e),
        }
    }

    async fn collect_query_response_pages(
        &self,
        current: Value,
        timeout_ms: Option<u64>,
    ) -> Result<BigQueryQueryResult, BigQueryError> {
        self.collect_query_response_pages_with_policy(
            current,
            timeout_ms,
            DEFAULT_POLL_INITIAL_DELAY,
            DEFAULT_POLL_MAX_DELAY,
            DEFAULT_MAX_POLL_ITERATIONS,
        )
        .await
    }

    async fn collect_query_response_pages_with_policy(
        &self,
        mut current: Value,
        timeout_ms: Option<u64>,
        initial_delay: Duration,
        max_delay: Duration,
        max_polls: usize,
    ) -> Result<BigQueryQueryResult, BigQueryError> {
        check_rest_error(&current)?;

        let mut job_id = current
            .get("jobReference")
            .and_then(|jr| jr.get("jobId"))
            .and_then(Value::as_str)
            .map(str::to_string);
        let mut location = current
            .get("jobReference")
            .and_then(|jr| jr.get("location"))
            .and_then(Value::as_str)
            .map(str::to_string)
            .or_else(|| self.config.location.clone());

        let deadline = timeout_ms.map(|ms| tokio::time::Instant::now() + Duration::from_millis(ms));
        let mut delay = initial_delay;
        let mut polls = 0usize;

        while !current
            .get("jobComplete")
            .and_then(Value::as_bool)
            .unwrap_or(true)
        {
            let jid = job_id.as_deref().ok_or_else(|| {
                BigQueryError::InvalidArgument(
                    "BigQuery response has jobComplete=false without jobReference.jobId"
                        .to_string(),
                )
            })?;
            if polls >= max_polls {
                return Err(BigQueryError::Api {
                    status: 504,
                    message: format!(
                        "BigQuery job '{jid}' did not complete within {max_polls} poll attempts"
                    ),
                    reason: Some("timeout".to_string()),
                    canonical_status: Some("DEADLINE_EXCEEDED".to_string()),
                });
            }
            if let Some(dl) = deadline
                && tokio::time::Instant::now() >= dl
            {
                return Err(BigQueryError::Api {
                    status: 504,
                    message: format!("BigQuery job '{jid}' polling exceeded deadline"),
                    reason: Some("timeout".to_string()),
                    canonical_status: Some("DEADLINE_EXCEEDED".to_string()),
                });
            }
            let sleep_for = match deadline {
                Some(dl) => delay.min(dl.saturating_duration_since(tokio::time::Instant::now())),
                None => delay,
            };
            if !sleep_for.is_zero() {
                tokio::time::sleep(sleep_for).await;
            }
            delay = delay.saturating_mul(2).min(max_delay);
            polls += 1;

            let poll_url = self.build_get_query_results_url(jid, location.as_deref(), None)?;
            current = self
                .send_rest_json(reqwest::Method::GET, &poll_url, None)
                .await?;
            check_rest_error(&current)?;
            if job_id.is_none() {
                job_id = current
                    .get("jobReference")
                    .and_then(|jr| jr.get("jobId"))
                    .and_then(Value::as_str)
                    .map(str::to_string);
            }
            if location.is_none() {
                location = current
                    .get("jobReference")
                    .and_then(|jr| jr.get("location"))
                    .and_then(Value::as_str)
                    .map(str::to_string);
            }
        }

        let mut result = decode_single_query_response(&current)?;
        if result.job_id.is_none() {
            result.job_id = job_id.clone();
        }

        let mut page_token = current
            .get("pageToken")
            .and_then(Value::as_str)
            .filter(|s| !s.is_empty())
            .map(str::to_string);

        while let Some(ref token) = page_token {
            let jid = result
                .job_id
                .as_deref()
                .or(job_id.as_deref())
                .ok_or_else(|| {
                    BigQueryError::InvalidArgument(
                        "BigQuery response returned pageToken without jobReference.jobId"
                            .to_string(),
                    )
                })?;
            let page_url =
                self.build_get_query_results_url(jid, location.as_deref(), Some(token.as_str()))?;
            let page_resp = self
                .send_rest_json(reqwest::Method::GET, &page_url, None)
                .await?;
            check_rest_error(&page_resp)?;
            if result.schema.is_empty()
                && let Some(fields) = page_resp
                    .get("schema")
                    .and_then(|s| s.get("fields"))
                    .and_then(Value::as_array)
            {
                result.schema = fields
                    .iter()
                    .filter_map(BigQueryFieldSchema::from_rest_json)
                    .collect();
                result.columns = result.schema.iter().map(|f| f.name.clone()).collect();
            }
            if let Some(raw_rows) = page_resp.get("rows").and_then(Value::as_array) {
                for raw_row in raw_rows {
                    result.rows.push(decode_table_row(raw_row, &result.schema)?);
                }
            }
            page_token = page_resp
                .get("pageToken")
                .and_then(Value::as_str)
                .filter(|s| !s.is_empty())
                .map(str::to_string);
        }

        if result.total_rows == 0 && !result.rows.is_empty() {
            result.total_rows = result.rows.len() as u64;
        }
        Ok(result)
    }

    fn build_job_url(
        &self,
        project_id: &str,
        job_id: &str,
        location: Option<&str>,
        suffix: Option<&str>,
    ) -> Result<String, BigQueryError> {
        for (name, seg) in [("project_id", project_id), ("job_id", job_id)] {
            if seg.is_empty() || matches!(seg, "." | "..") {
                return Err(BigQueryError::InvalidArgument(format!(
                    "BigQuery {name} must not be empty or a dot path segment: {seg:?}"
                )));
            }
        }
        let mut url = if project_id == self.config.project_id
            && let Some(ref base) = self.jobs_base_url
        {
            base.clone()
        } else {
            let mut u = url::Url::parse(&self.rest_endpoint).map_err(|e| {
                BigQueryError::InvalidArgument(format!("invalid BigQuery REST endpoint: {e}"))
            })?;
            u.path_segments_mut()
                .map_err(|()| {
                    BigQueryError::InvalidArgument("REST endpoint cannot be a base URL".to_string())
                })?
                .extend(["bigquery", "v2", "projects", project_id, "jobs"]);
            u
        };
        {
            let mut segs = url.path_segments_mut().map_err(|()| {
                BigQueryError::InvalidArgument("REST endpoint cannot be a base URL".to_string())
            })?;
            segs.push(job_id);
            if let Some(extra) = suffix {
                segs.push(extra);
            }
        }
        if let Some(loc) = location.filter(|s| !s.is_empty()) {
            url.query_pairs_mut().append_pair("location", loc);
        }
        Ok(url.into())
    }

    fn build_get_query_results_url(
        &self,
        job_id: &str,
        location: Option<&str>,
        page_token: Option<&str>,
    ) -> Result<String, BigQueryError> {
        let mut url = match self.queries_base_url {
            Some(ref base) => base.clone(),
            None => {
                let mut u = url::Url::parse(&self.rest_endpoint).map_err(|e| {
                    BigQueryError::InvalidArgument(format!("invalid BigQuery REST endpoint: {e}"))
                })?;
                u.path_segments_mut()
                    .map_err(|()| {
                        BigQueryError::InvalidArgument(
                            "REST endpoint cannot be a base URL".to_string(),
                        )
                    })?
                    .extend([
                        "bigquery",
                        "v2",
                        "projects",
                        self.config.project_id.as_str(),
                        "queries",
                    ]);
                u
            }
        };
        url.path_segments_mut()
            .map_err(|()| {
                BigQueryError::InvalidArgument("REST endpoint cannot be a base URL".to_string())
            })?
            .push(job_id);
        {
            let mut pairs = url.query_pairs_mut();
            pairs.append_pair("formatOptions.useInt64Timestamp", "true");
            if let Some(loc) = location.filter(|s| !s.is_empty()) {
                pairs.append_pair("location", loc);
            }
            if let Some(tok) = page_token.filter(|s| !s.is_empty()) {
                pairs.append_pair("pageToken", tok);
            }
        }
        Ok(url.into())
    }

    fn build_fastpath_query_payload(
        &self,
        sql: &str,
        params: &[BigQueryQueryParameter],
        options: &BigQueryQueryOptions,
    ) -> Value {
        let mut body = Map::new();
        body.insert("query".to_string(), Value::String(sql.to_string()));
        body.insert("useLegacySql".to_string(), Value::Bool(false));
        body.insert(
            "jobCreationMode".to_string(),
            Value::String("JOB_CREATION_OPTIONAL".to_string()),
        );
        body.insert(
            "formatOptions".to_string(),
            json!({ "useInt64Timestamp": true }),
        );
        body.insert("requestId".to_string(), Value::String(uuid4_str()));

        if let Some(ref ds_json) = self.default_dataset_json {
            body.insert("defaultDataset".to_string(), ds_json.clone());
        }
        if let Some(ref loc) = self.config.location
            && !loc.is_empty()
        {
            body.insert("location".to_string(), Value::String(loc.clone()));
        }
        if let Some(max_bytes) = options.maximum_bytes_billed {
            body.insert(
                "maximumBytesBilled".to_string(),
                Value::String(max_bytes.to_string()),
            );
        } else if let Some(ref max_bytes_str) = self.max_bytes_billed_str {
            body.insert(
                "maximumBytesBilled".to_string(),
                Value::String(max_bytes_str.clone()),
            );
        }
        if let Some(timeout_ms) = options.job_timeout_ms {
            body.insert(
                "timeoutMs".to_string(),
                Value::String(timeout_ms.to_string()),
            );
        } else if let Some(ref timeout_str) = self.job_timeout_ms_str {
            body.insert("timeoutMs".to_string(), Value::String(timeout_str.clone()));
        }
        if let Some(max_res) = options.max_results {
            body.insert("maxResults".to_string(), json!(max_res));
        }

        if options.labels.is_empty() {
            if let Some(ref lbls) = self.config_labels_json {
                body.insert("labels".to_string(), lbls.clone());
            }
        } else {
            let mut merged_labels = self.config.labels.clone();
            for (k, v) in &options.labels {
                merged_labels.insert(k.clone(), v.clone());
            }
            body.insert("labels".to_string(), json!(merged_labels));
        }

        if options.create_session {
            body.insert("createSession".to_string(), Value::Bool(true));
        }
        if let Some(ref sid) = options.session_id
            && !sid.is_empty()
        {
            body.insert(
                "connectionProperties".to_string(),
                json!([{ "key": "session_id", "value": sid }]),
            );
        }

        if !params.is_empty() {
            let mode = if params.iter().any(|p| p.name.is_some()) {
                "NAMED"
            } else {
                "POSITIONAL"
            };
            body.insert("parameterMode".to_string(), Value::String(mode.to_string()));
            body.insert(
                "queryParameters".to_string(),
                Value::Array(
                    params
                        .iter()
                        .map(BigQueryQueryParameter::to_rest_json)
                        .collect(),
                ),
            );
        }

        Value::Object(body)
    }

    fn build_jobs_insert_payload(
        &self,
        sql: &str,
        params: &[BigQueryQueryParameter],
        options: &BigQueryQueryOptions,
    ) -> Value {
        let mut query_cfg = Map::new();
        query_cfg.insert("query".to_string(), Value::String(sql.to_string()));
        query_cfg.insert("useLegacySql".to_string(), Value::Bool(false));

        if let Some(ref ds_json) = self.default_dataset_json {
            query_cfg.insert("defaultDataset".to_string(), ds_json.clone());
        }
        if let Some(max_bytes) = options.maximum_bytes_billed {
            query_cfg.insert(
                "maximumBytesBilled".to_string(),
                Value::String(max_bytes.to_string()),
            );
        } else if let Some(ref max_bytes_str) = self.max_bytes_billed_str {
            query_cfg.insert(
                "maximumBytesBilled".to_string(),
                Value::String(max_bytes_str.clone()),
            );
        }
        if let Some(prio) = options.priority.as_ref().or(self.config.priority.as_ref()) {
            query_cfg.insert("priority".to_string(), Value::String(prio.clone()));
        }
        if options.create_session {
            query_cfg.insert("createSession".to_string(), Value::Bool(true));
        }
        if let Some(ref sid) = options.session_id
            && !sid.is_empty()
        {
            query_cfg.insert(
                "connectionProperties".to_string(),
                json!([{ "key": "session_id", "value": sid }]),
            );
        }
        if let Some(ref dest) = options.destination_table
            && !dest.is_empty()
        {
            let parts = split_bigquery_table_parts(dest);
            let dest_json = match parts.as_slice() {
                [p, d, t] => json!({ "projectId": p, "datasetId": d, "tableId": t }),
                [d, t] => {
                    json!({ "projectId": self.config.project_id, "datasetId": d, "tableId": t })
                }
                _ => json!({
                    "projectId": self.config.project_id,
                    "datasetId": self.config.dataset_id.as_deref().unwrap_or_default(),
                    "tableId": dest.trim().replace('`', ""),
                }),
            };
            query_cfg.insert("destinationTable".to_string(), dest_json);
            if let Some(ref wd) = options.write_disposition
                && !wd.is_empty()
            {
                query_cfg.insert("writeDisposition".to_string(), Value::String(wd.clone()));
            }
        }
        if !params.is_empty() {
            let mode = if params.iter().any(|p| p.name.is_some()) {
                "NAMED"
            } else {
                "POSITIONAL"
            };
            query_cfg.insert("parameterMode".to_string(), Value::String(mode.to_string()));
            query_cfg.insert(
                "queryParameters".to_string(),
                Value::Array(
                    params
                        .iter()
                        .map(BigQueryQueryParameter::to_rest_json)
                        .collect(),
                ),
            );
        }

        let mut configuration = Map::new();
        configuration.insert("query".to_string(), Value::Object(query_cfg));
        if options.dry_run {
            configuration.insert("dryRun".to_string(), Value::Bool(true));
        }
        if let Some(timeout_ms) = options.job_timeout_ms {
            configuration.insert(
                "jobTimeoutMs".to_string(),
                Value::String(timeout_ms.to_string()),
            );
        } else if let Some(ref timeout_str) = self.job_timeout_ms_str {
            configuration.insert(
                "jobTimeoutMs".to_string(),
                Value::String(timeout_str.clone()),
            );
        }
        if options.labels.is_empty() {
            if let Some(ref lbls) = self.config_labels_json {
                configuration.insert("labels".to_string(), lbls.clone());
            }
        } else {
            let mut merged_labels = self.config.labels.clone();
            for (k, v) in &options.labels {
                merged_labels.insert(k.clone(), v.clone());
            }
            configuration.insert("labels".to_string(), json!(merged_labels));
        }

        let mut job_ref = Map::new();
        job_ref.insert(
            "projectId".to_string(),
            Value::String(self.config.project_id.clone()),
        );
        job_ref.insert("jobId".to_string(), Value::String(uuid4_str()));
        if let Some(ref loc) = self.config.location
            && !loc.is_empty()
        {
            job_ref.insert("location".to_string(), Value::String(loc.clone()));
        }

        json!({
            "jobReference": Value::Object(job_ref),
            "configuration": Value::Object(configuration),
        })
    }

    async fn send_rest_json(
        &self,
        method: reqwest::Method,
        url: &str,
        body: Option<&Value>,
    ) -> Result<Value, BigQueryError> {
        self.send_rest_json_for_project(method, url, body, None)
            .await
    }

    async fn send_rest_json_for_project(
        &self,
        method: reqwest::Method,
        url: &str,
        body: Option<&Value>,
        project_id_override: Option<&str>,
    ) -> Result<Value, BigQueryError> {
        let mut snapshot = None;
        if let Some(ref cache) = self.token_cache {
            snapshot = Some(cache.get_or_refresh().await.map_err(BigQueryError::Auth)?);
        }

        let mut resp = self
            .dispatch_http_once(
                method.clone(),
                url,
                body,
                snapshot.as_deref(),
                project_id_override,
            )
            .await?;

        if resp.status() == reqwest::StatusCode::UNAUTHORIZED
            && let (Some(cache), Some(snap)) = (&self.token_cache, &snapshot)
        {
            cache.invalidate(snap.generation);
            let refreshed = cache.get_or_refresh().await.map_err(BigQueryError::Auth)?;
            resp = self
                .dispatch_http_once(method, url, body, Some(&refreshed), project_id_override)
                .await?;
        }

        let status = resp.status();
        let text = resp
            .text()
            .await
            .map_err(|e| BigQueryError::Http(e.to_string()))?;

        if !status.is_success() {
            let parsed = serde_json::from_str::<Value>(&text).ok();
            let err_obj = parsed.as_ref().and_then(|v| v.get("error"));
            let message = err_obj
                .and_then(|e| e.get("message"))
                .and_then(Value::as_str)
                .map(str::to_string)
                .unwrap_or_else(|| text.clone());
            let (canonical_status, reason) =
                err_obj.map(rest_error_details).unwrap_or((None, None));
            return Err(BigQueryError::Api {
                status: status.as_u16(),
                message,
                reason,
                canonical_status,
            });
        }

        if text.trim().is_empty() {
            return Ok(json!({}));
        }
        serde_json::from_str::<Value>(&text)
            .map_err(|e| BigQueryError::Http(format!("invalid JSON from BigQuery REST API: {e}")))
    }

    async fn dispatch_http_once(
        &self,
        method: reqwest::Method,
        url: &str,
        body: Option<&Value>,
        snapshot: Option<&vertebra_core::gcp_auth::GcpTokenSnapshot>,
        project_id_override: Option<&str>,
    ) -> Result<reqwest::Response, BigQueryError> {
        let mut req = self.http_client.request(method, url);
        let override_routing = project_id_override
            .map(str::trim)
            .filter(|p| !p.is_empty() && *p != self.config.project_id.trim())
            .and_then(|p| {
                let encoded: String = url::form_urlencoded::byte_serialize(p.as_bytes()).collect();
                reqwest::header::HeaderValue::from_str(&format!("project_id={encoded}")).ok()
            });
        if let Some(routing_hdr) = override_routing.as_ref().or(self.routing_header.as_ref()) {
            req = req.header("x-goog-request-params", routing_hdr.clone());
        }
        if let Some(snap) = snapshot {
            req = req.header(
                reqwest::header::AUTHORIZATION,
                format!("Bearer {}", snap.access_token),
            );
            if let Some(ref qp) = snap.quota_project_id {
                req = req.header("x-goog-user-project", qp.as_str());
            } else if let Some(ref qp_hdr) = self.quota_project_header {
                req = req.header("x-goog-user-project", qp_hdr.clone());
            }
        } else if let Some(ref qp_hdr) = self.quota_project_header {
            req = req.header("x-goog-user-project", qp_hdr.clone());
        }
        if let Some(json_body) = body {
            req = req.json(json_body);
        }
        req.send()
            .await
            .map_err(|e| BigQueryError::Http(e.to_string()))
    }
}

fn map_writer_builder_error(err: WriterBuilderError) -> BigQueryError {
    BigQueryError::AppendVerification(err.to_string())
}

fn map_append_row_errors(row_errors: Vec<bq_model::RowError>) -> BigQueryError {
    BigQueryError::RowErrors(
        row_errors
            .into_iter()
            .map(|e| BigQueryRowError {
                index: e.index,
                code: e.code.value().unwrap_or(0),
                message: e.message,
            })
            .collect(),
    )
}

fn map_append_error(err: AppendError) -> BigQueryError {
    match err {
        AppendError::RowErrors { row_errors, .. } => map_append_row_errors(row_errors),
        AppendError::Rpc { source, .. } => BigQueryError::Client(source),
        other => BigQueryError::AppendVerification(other.to_string()),
    }
}

fn map_commit_stream_errors(stream_errors: &[bq_model::StorageError]) -> BigQueryError {
    if stream_errors.is_empty() {
        BigQueryError::AppendVerification(
            "BatchCommitWriteStreams rejected transaction".to_string(),
        )
    } else {
        let details = stream_errors
            .iter()
            .map(|e| format!("{}: {}", e.entity, e.error_message))
            .collect::<Vec<_>>()
            .join("\n");
        BigQueryError::AppendVerification(format!(
            "BatchCommitWriteStreams rejected stream {details}"
        ))
    }
}

fn map_commit_error(err: CommitError) -> BigQueryError {
    match err {
        CommitError::Rpc { source, .. } => BigQueryError::Client(source),
        CommitError::FailedTransaction { stream_errors, .. } => {
            map_commit_stream_errors(&stream_errors)
        }
        other => BigQueryError::AppendVerification(other.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn client_close_is_idempotent_and_rejects_operations() {
        let mut config = BigQueryClientConfig::new("test-proj");
        config.rest_endpoint = "http://127.0.0.1:9".to_string();
        config.storage_endpoint = "http://127.0.0.1:9".to_string();
        let client = BigQueryClient::new(config).expect("client");
        assert!(!client.is_closed());

        client.close();
        assert!(client.is_closed());
        client.close();
        assert!(client.is_closed());

        let query_err = client.query("SELECT 1", &[], None).await.unwrap_err();
        assert!(
            matches!(query_err, BigQueryError::InvalidArgument(ref msg) if msg == "BigQuery client is closed")
        );

        let dry_err = client.dry_run("SELECT 1", &[]).await.unwrap_err();
        assert!(
            matches!(dry_err, BigQueryError::InvalidArgument(ref msg) if msg == "BigQuery client is closed")
        );

        let read_err = client
            .read_table_to_shm_arrow("test-proj", "ds", "tbl", &[], None, 1)
            .await
            .unwrap_err();
        assert!(
            matches!(read_err, BigQueryError::InvalidArgument(ref msg) if msg == "BigQuery client is closed")
        );

        let append_err = client
            .append_arrow_stream("projects/test-proj/datasets/ds/tables/tbl", b"", "_default")
            .await
            .unwrap_err();
        assert!(
            matches!(append_err, BigQueryError::InvalidArgument(ref msg) if msg == "BigQuery client is closed")
        );

        let submit_err = client
            .submit_query_job_and_wait("SELECT 1", &[], &BigQueryQueryOptions::default())
            .await
            .unwrap_err();
        assert!(
            matches!(submit_err, BigQueryError::InvalidArgument(ref msg) if msg == "BigQuery client is closed")
        );

        let cancel_err = client
            .cancel_job("test-proj", None, "job-1")
            .await
            .unwrap_err();
        assert!(
            matches!(cancel_err, BigQueryError::InvalidArgument(ref msg) if msg == "BigQuery client is closed")
        );
    }

    #[test]
    fn build_job_url_rejects_empty_and_dot_segments() {
        let mut config = BigQueryClientConfig::new("test-proj");
        config.rest_endpoint = "http://127.0.0.1:9".to_string();
        let client = BigQueryClient::new(config).expect("client");

        for bad in ["", ".", ".."] {
            assert!(matches!(
                client.build_job_url(bad, "job-1", None, None),
                Err(BigQueryError::InvalidArgument(_))
            ));
            assert!(matches!(
                client.build_job_url("test-proj", bad, None, Some("cancel")),
                Err(BigQueryError::InvalidArgument(_))
            ));
        }

        let encoded = client
            .build_job_url(
                "other-proj",
                "job/42",
                Some("asia northeast1"),
                Some("cancel"),
            )
            .expect("valid job url");
        assert_eq!(
            encoded,
            "http://127.0.0.1:9/bigquery/v2/projects/other-proj/jobs/job%2F42/cancel?location=asia+northeast1"
        );
    }

    #[tokio::test]
    async fn shared_token_cache_and_zero_row_ipc_append_noop() {
        use arrow_array::RecordBatch;
        use arrow_ipc::writer::StreamWriter;
        use arrow_schema::{DataType, Field, Schema};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use vertebra_core::gcp_auth::GcpAuthSource;

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("addr");
        let captured = Arc::new(std::sync::Mutex::new(String::new()));
        let captured_srv = Arc::clone(&captured);
        let server = tokio::spawn(async move {
            if let Ok((mut stream, _)) = listener.accept().await {
                let mut buf = vec![0u8; 4096];
                let n = stream.read(&mut buf).await.unwrap_or(0);
                *captured_srv.lock().expect("lock") =
                    String::from_utf8_lossy(&buf[..n]).to_string();
                let body = r#"{"jobComplete":true,"schema":{"fields":[{"name":"v","type":"INT64"}]},"rows":[{"f":[{"v":"1"}]}]}"#;
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                );
                let _ = stream.write_all(resp.as_bytes()).await;
                let _ = stream.shutdown().await;
            }
        });

        let cache = SharedGcpTokenCacheHandle::from_arc(Arc::new(GcpTokenCache::new(
            GcpAuthSource::Static {
                access_token: "shared-bq-token".to_string(),
                expires_at_unix_ms: None,
                quota_project_id: Some("shared-quota-proj".to_string()),
            },
            60_000,
        )));
        let mut config = BigQueryClientConfig::new("test-proj");
        config.rest_endpoint = format!("http://{addr}");
        config.storage_endpoint = "http://127.0.0.1:9".to_string();
        config.token_cache = Some(cache);
        let client = BigQueryClient::new(config).expect("client");

        let res = client.query("SELECT 1", &[], None).await.expect("query");
        assert_eq!(res.rows.len(), 1);
        let raw_req = captured.lock().expect("lock").to_ascii_lowercase();
        assert!(raw_req.contains("authorization: bearer shared-bq-token"));
        assert!(raw_req.contains("x-goog-user-project: shared-quota-proj"));
        server.abort();

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let empty_batch = RecordBatch::new_empty(Arc::clone(&schema));
        let mut ipc_bytes = Vec::new();
        {
            let mut writer = StreamWriter::try_new(&mut ipc_bytes, &schema).expect("writer");
            writer.write(&empty_batch).expect("write");
            writer.finish().expect("finish");
        }
        let append_res = client
            .append_arrow_stream(
                "projects/test-proj/datasets/ds/tables/tbl",
                &ipc_bytes,
                "COMMITTED",
            )
            .await
            .expect("zero-row append must be a no-op without Storage Write RPC");
        assert_eq!(append_res.appended_rows, 0);
    }

    #[tokio::test]
    async fn polling_job_complete_false_backs_off_and_stops_on_budget_or_timeout() {
        use std::sync::atomic::AtomicUsize;
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind");
        let addr = listener.local_addr().expect("addr");
        let poll_count = Arc::new(AtomicUsize::new(0));
        let poll_timestamps = Arc::new(std::sync::Mutex::new(Vec::<std::time::Instant>::new()));
        let poll_count_srv = Arc::clone(&poll_count);
        let poll_ts_srv = Arc::clone(&poll_timestamps);

        let server = tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                let poll_count_srv = Arc::clone(&poll_count_srv);
                let poll_ts_srv = Arc::clone(&poll_ts_srv);
                tokio::spawn(async move {
                    let mut buf = vec![0u8; 4096];
                    let _ = stream.read(&mut buf).await;
                    poll_count_srv.fetch_add(1, Ordering::SeqCst);
                    poll_ts_srv
                        .lock()
                        .expect("lock")
                        .push(std::time::Instant::now());
                    let body = r#"{"jobComplete":false,"jobReference":{"projectId":"test-proj","jobId":"slow-job","location":"US"}}"#;
                    let resp = format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                        body.len()
                    );
                    let _ = stream.write_all(resp.as_bytes()).await;
                    let _ = stream.shutdown().await;
                });
            }
        });

        let mut config = BigQueryClientConfig::new("test-proj");
        config.rest_endpoint = format!("http://{addr}");
        config.storage_endpoint = "http://127.0.0.1:9".to_string();
        let client = BigQueryClient::new(config).expect("client");

        let initial = json!({
            "jobComplete": false,
            "jobReference": { "projectId": "test-proj", "jobId": "slow-job", "location": "US" }
        });

        let err = client
            .collect_query_response_pages_with_policy(
                initial.clone(),
                None,
                Duration::from_millis(5),
                Duration::from_millis(20),
                3,
            )
            .await
            .unwrap_err();
        assert!(matches!(
            err,
            BigQueryError::Api {
                status: 504,
                ref canonical_status,
                ..
            } if canonical_status.as_deref() == Some("DEADLINE_EXCEEDED")
        ));
        assert_eq!(poll_count.load(Ordering::SeqCst), 3);

        let ts = poll_timestamps.lock().expect("lock").clone();
        assert_eq!(ts.len(), 3);
        let gap1 = ts[1].duration_since(ts[0]);
        let gap2 = ts[2].duration_since(ts[1]);
        assert!(
            gap2 >= gap1,
            "expected backoff gap2 ({gap2:?}) >= gap1 ({gap1:?})"
        );

        poll_count.store(0, Ordering::SeqCst);
        let timeout_err = client
            .collect_query_response_pages_with_policy(
                initial,
                Some(12),
                Duration::from_millis(5),
                Duration::from_millis(20),
                100,
            )
            .await
            .unwrap_err();
        assert!(matches!(
            timeout_err,
            BigQueryError::Api {
                status: 504,
                ref canonical_status,
                ..
            } if canonical_status.as_deref() == Some("DEADLINE_EXCEEDED")
        ));
        assert!(poll_count.load(Ordering::SeqCst) < 5);

        server.abort();
    }

    #[test]
    fn map_commit_stream_errors_preserves_all_entries_in_order() {
        let empty = map_commit_stream_errors(&[]);
        assert!(matches!(
            empty,
            BigQueryError::AppendVerification(ref msg)
                if msg == "BatchCommitWriteStreams rejected transaction"
        ));

        let single = map_commit_stream_errors(&[bq_model::StorageError::new()
            .set_entity("streams/s1")
            .set_error_message("schema mismatch")]);
        assert!(matches!(
            single,
            BigQueryError::AppendVerification(ref msg)
                if msg == "BatchCommitWriteStreams rejected stream streams/s1: schema mismatch"
        ));

        let multi = map_commit_stream_errors(&[
            bq_model::StorageError::new()
                .set_entity("streams/s1")
                .set_error_message("schema mismatch"),
            bq_model::StorageError::new()
                .set_entity("streams/s2")
                .set_error_message("stream finalized"),
            bq_model::StorageError::new()
                .set_entity("streams/s1")
                .set_error_message("schema mismatch"),
        ]);
        assert!(matches!(
            multi,
            BigQueryError::AppendVerification(ref msg)
                if msg
                    == "BatchCommitWriteStreams rejected stream streams/s1: schema mismatch\nstreams/s2: stream finalized\nstreams/s1: schema mismatch"
        ));
    }

    #[test]
    fn map_append_row_errors_preserves_multiple_entries() {
        let err = map_append_row_errors(vec![
            bq_model::RowError::new()
                .set_index(0)
                .set_code(bq_model::row_error::RowErrorCode::from(1))
                .set_message("unknown field a"),
            bq_model::RowError::new()
                .set_index(4)
                .set_code(bq_model::row_error::RowErrorCode::from(2))
                .set_message("missing field b"),
        ]);
        match err {
            BigQueryError::RowErrors(rows) => {
                assert_eq!(rows.len(), 2);
                assert_eq!(rows[0].index, 0);
                assert_eq!(rows[0].code, 1);
                assert_eq!(rows[0].message, "unknown field a");
                assert_eq!(rows[1].index, 4);
                assert_eq!(rows[1].code, 2);
                assert_eq!(rows[1].message, "missing field b");
            }
            other => panic!("expected RowErrors, got {other:?}"),
        }
    }
}
