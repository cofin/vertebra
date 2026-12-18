//! Google Cloud Spanner v1 engine (`google.spanner.v1.Spanner` &
//! `google.spanner.admin.database.v1.DatabaseAdmin`) backed by the official
//! `google-cloud-spanner` Rust client.

use std::collections::HashMap;
use std::io::BufReader;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use arrow_array::RecordBatch;
use futures::future::try_join_all;
use google_cloud_longrunning::model::operation::Result as OperationResult;
use google_cloud_spanner::batch::BatchDml;
use google_cloud_spanner::channel_pool::StaticChannelPoolConfig;
use google_cloud_spanner::client::{DatabaseAdmin, DatabaseClient, Spanner, SpannerBuilderExt};
use google_cloud_spanner::model as spanner_model;
use google_cloud_spanner::mutation::{Mutation as OfficialMutation, MutationGroup};
use google_cloud_spanner::omni::TlsConfig;
use google_cloud_spanner::result::ResultSet;
use google_cloud_spanner::statement::Statement;
use google_cloud_spanner::transaction::ReadWriteTransaction;
use tokio::sync::{OnceCell, RwLock};
use tonic::transport::Channel;
use url::Url;
use vertebra_core::TlsProfile;
use vertebra_core::gcp_auth::{GcpTokenCache, SharedGcpTokenCacheHandle};
use vertebra_db::arrow_ffi::{
    ArrowFfiInput, project_record_batch, resolve_column_indices, unpack_dictionary_batch,
};
use vertebra_db::gcp::{GcpErrorInfo, install_rustls_provider, official_credentials};

pub use crate::arrow_ipc::*;
pub use crate::codec::{
    ProtobufValue, SpannerBatchDmlStatement, SpannerBatchWriteResult, SpannerCommitResult,
    SpannerDialect, SpannerMutation, SpannerMutationGroup, SpannerQueryParameter,
    SpannerQueryResult, SpannerStaleness, SpannerStructField, SpannerType, SpannerTypeAnnotation,
    SpannerTypeCode, SpannerValue, parse_batch_dml_statements_json, parse_mutation_groups_json,
    parse_mutation_value, parse_mutations_json, parse_spanner_parameters_json,
    parse_spanner_parameters_value, rewrite_spangres_placeholders,
};
use crate::codec::{
    commit_result, official_mutation_rows, official_mutation_rows_owned, official_type,
    official_value, official_value_owned, protobuf_value, spanner_type, timestamp_bound,
};
pub use crate::rw_tx::{SpannerBeginTransactionOptions, SpannerReadWriteTx};

/// Default Cloud Spanner gRPC endpoint.
pub const DEFAULT_SPANNER_ENDPOINT: &str = "https://spanner.googleapis.com";

/// Default Cloud Spanner DatabaseAdmin REST endpoint.
pub const DEFAULT_SPANNER_ADMIN_ENDPOINT: &str = "https://spanner.googleapis.com";

/// Default OAuth2 scopes for Cloud Spanner data-plane and platform authentication.
pub const SPANNER_OAUTH_SCOPES: &[&str] = &[
    "https://www.googleapis.com/auth/spanner.data",
    "https://www.googleapis.com/auth/cloud-platform",
];

/// Default deadline (`600 s`) for `UpdateDatabaseDdl` long-running operation polling.
pub const DEFAULT_DDL_TIMEOUT: Duration = Duration::from_secs(600);

/// Maximum mutated cells per `BatchWrite` or `Commit` batch (`80,000`, below Spanner's `100,000` limit).
pub const MAX_MUTATION_CELLS_PER_BATCH: usize = 80_000;

/// Configuration for [`SpannerClient`].
#[derive(Clone, Debug)]
pub struct SpannerClientConfig {
    /// Fully-qualified database resource (`projects/{p}/instances/{i}/databases/{d}`).
    pub database: String,
    /// Optional fine-grained access control database role (`Session.creator_role`).
    pub database_role: Option<String>,
    /// Cloud Spanner gRPC endpoint (`https://spanner.googleapis.com` by default).
    pub endpoint: String,
    /// REST endpoint for DDL (`UpdateDatabaseDdl`); derived when absent.
    pub admin_endpoint: Option<String>,
    /// Maximum duration to poll an `UpdateDatabaseDdl` operation before returning [`SpannerError::DdlTimeout`].
    pub ddl_timeout: Duration,
    /// SQL dialect (`GoogleSql` or `Spangres`).
    pub dialect: SpannerDialect,
    /// Number of HTTP/2 gRPC channels in the pool (default `4`).
    pub pool_size: usize,
    /// Whether leader-routing metadata (`x-goog-spanner-route-to-leader: true`) is enabled.
    pub route_to_leader_enabled: bool,
    /// Optional `CommitRequest.max_commit_delay` in milliseconds for write batching throughput.
    pub max_commit_delay_ms: Option<u64>,
    /// Options forwarded to `GcpTokenCache::from_options`.
    pub auth_options: HashMap<String, String>,
    /// Optional shared GCP OAuth2 token cache taking precedence over `auth_options`.
    pub token_cache: Option<SharedGcpTokenCacheHandle>,
    /// Optional custom PEM root certificate bundle for non-googleapis `https://` endpoints.
    pub ca_pem: Option<Vec<u8>>,
    /// TLS profile applied to the DatabaseAdmin REST client (`compatible` or `strict`).
    pub tls_profile: TlsProfile,
}

/// Parse a Spanner `tls_profile` string (`"compatible"` or `"strict"`).
pub fn parse_tls_profile(value: &str) -> Result<TlsProfile, SpannerError> {
    TlsProfile::parse(value).map_err(|e| SpannerError::InvalidArgument(e.to_string()))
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
            || Url::parse(trimmed)
                .ok()
                .is_some_and(|u| u.scheme() == "http"))
}

impl SpannerClientConfig {
    /// Create a new [`SpannerClientConfig`] for `database` (`projects/{p}/instances/{i}/databases/{d}`).
    pub fn new(database: impl Into<String>) -> Self {
        Self {
            database: database.into(),
            database_role: None,
            endpoint: DEFAULT_SPANNER_ENDPOINT.to_string(),
            admin_endpoint: None,
            ddl_timeout: DEFAULT_DDL_TIMEOUT,
            dialect: SpannerDialect::GoogleSql,
            pool_size: 4,
            route_to_leader_enabled: true,
            max_commit_delay_ms: None,
            auth_options: HashMap::new(),
            token_cache: None,
            ca_pem: None,
            tls_profile: TlsProfile::Compatible,
        }
    }

    /// Effective gRPC endpoint URL.
    pub fn effective_endpoint(&self) -> String {
        let trimmed = self.endpoint.trim().trim_end_matches('/');
        if trimmed.is_empty() {
            return DEFAULT_SPANNER_ENDPOINT.to_string();
        }
        canonicalize_http_scheme(trimmed).unwrap_or_else(|| format!("http://{trimmed}"))
    }

    /// Return `true` when targeting a cleartext `http://` endpoint.
    pub fn is_cleartext(&self) -> bool {
        is_cleartext_http_url(&self.effective_endpoint())
    }
}

/// Errors produced by [`SpannerClient`].
#[derive(Debug, thiserror::Error)]
pub enum SpannerError {
    #[error("Spanner invalid argument: {0}")]
    InvalidArgument(String),
    #[error("Spanner auth error: {0}")]
    Auth(String),
    #[error("Spanner client error: {0}")]
    Client(#[from] google_cloud_spanner::Error),
    #[error("{}", .0.message)]
    Gcp(GcpErrorInfo),
    #[error("Spanner protocol error: {0}")]
    Protocol(String),
    #[error("UpdateDatabaseDdl operation {operation} failed with code {code}: {message}")]
    Ddl {
        operation: String,
        code: i32,
        message: String,
    },
    #[error(
        "UpdateDatabaseDdl operation {operation} did not finish within {timeout_ms} ms; it may still be running"
    )]
    DdlTimeout { operation: String, timeout_ms: u64 },
}

fn endpoint_is_googleapis(endpoint: &str) -> bool {
    Url::parse(endpoint)
        .ok()
        .and_then(|u| {
            u.host_str()
                .map(|h| h == "googleapis.com" || h.ends_with(".googleapis.com"))
        })
        .unwrap_or(false)
}

fn parse_ca_pem_bundle(pem: &[u8]) -> Result<Vec<reqwest::Certificate>, SpannerError> {
    let certs = reqwest::Certificate::from_pem_bundle(pem).map_err(|e| {
        SpannerError::InvalidArgument(format!("invalid Spanner ca_pem certificate: {e}"))
    })?;
    if certs.is_empty() {
        return Err(SpannerError::InvalidArgument(
            "invalid Spanner ca_pem certificate: no PEM certificate blocks found".to_string(),
        ));
    }
    Ok(certs)
}

fn build_strict_tls_config(ca_pem: Option<&[u8]>) -> Result<rustls::ClientConfig, SpannerError> {
    install_rustls_provider();
    let mut roots = rustls::RootCertStore::empty();
    roots.add_parsable_certificates(webpki_root_certs::TLS_SERVER_ROOT_CERTS.iter().cloned());
    if let Some(pem) = ca_pem {
        let certs: Vec<rustls::pki_types::CertificateDer<'static>> =
            rustls_pemfile::certs(&mut BufReader::new(pem))
                .collect::<Result<Vec<_>, _>>()
                .map_err(|e| {
                    SpannerError::InvalidArgument(format!(
                        "invalid Spanner ca_pem certificate: {e}"
                    ))
                })?;
        if certs.is_empty() {
            return Err(SpannerError::InvalidArgument(
                "invalid Spanner ca_pem certificate: no PEM certificate blocks found".to_string(),
            ));
        }
        let (added, _) = roots.add_parsable_certificates(certs);
        if added == 0 {
            return Err(SpannerError::InvalidArgument(
                "invalid Spanner ca_pem certificate: no valid X.509 certificates found".to_string(),
            ));
        }
    }
    let provider = Arc::new(TlsProfile::Strict.crypto_provider());
    let tls_config = rustls::ClientConfig::builder_with_provider(provider)
        .with_protocol_versions(TlsProfile::Strict.protocol_versions())
        .map_err(|e| SpannerError::Protocol(format!("invalid Spanner TLS profile config: {e}")))?
        .with_root_certificates(roots)
        .with_no_client_auth();
    Ok(tls_config)
}

fn validate_spanner_config(config: &SpannerClientConfig) -> Result<(), SpannerError> {
    if config.database.trim().is_empty() {
        return Err(SpannerError::InvalidArgument(
            "SpannerClientConfig.database must not be empty".to_string(),
        ));
    }
    let endpoint = config.effective_endpoint();
    if config.tls_profile == TlsProfile::Strict {
        if is_cleartext_http_url(&endpoint) {
            return Err(SpannerError::InvalidArgument(
                "Spanner tls_profile='strict' requires https:// endpoints and cannot be used with cleartext http:// endpoint".to_string(),
            ));
        }
        if let Some(ref admin_ep) = config.admin_endpoint {
            let trimmed = admin_ep.trim().trim_end_matches('/');
            if !trimmed.is_empty()
                && !canonicalize_http_scheme(trimmed)
                    .as_deref()
                    .is_some_and(|u| u.starts_with("https://"))
            {
                return Err(SpannerError::InvalidArgument(
                    "Spanner tls_profile='strict' requires https:// endpoints and cannot be used with cleartext http:// or schemeless admin_endpoint".to_string(),
                ));
            }
        }
    }
    if let Some(ref pem) = config.ca_pem {
        if endpoint_is_googleapis(&endpoint) {
            return Err(SpannerError::InvalidArgument(
                "SpannerClientConfig.ca_pem applies only to non-googleapis endpoints (Spanner Omni or private test servers); Cloud Spanner uses the system trust store".to_string(),
            ));
        }
        if Url::parse(&endpoint)
            .ok()
            .is_some_and(|u| u.scheme() == "http")
        {
            return Err(SpannerError::InvalidArgument(
                "ca_pem requires an https:// endpoint".to_string(),
            ));
        }
        let _ = parse_ca_pem_bundle(pem)?;
    }
    Ok(())
}

async fn collect_query_result(mut rs: ResultSet) -> Result<SpannerQueryResult, SpannerError> {
    let mut raw_rows = Vec::new();
    while let Some(row) = rs.next().await {
        raw_rows.push(row?.into_values());
    }
    let meta = rs.metadata();
    let columns = meta.column_names().to_vec();
    let schema = columns
        .iter()
        .zip(meta.column_types().iter())
        .map(|(name, ty)| SpannerStructField {
            name: name.clone(),
            field_type: spanner_type(ty),
        })
        .collect::<Vec<_>>();
    let default_field_ty = SpannerType::scalar(SpannerTypeCode::String);
    let mut rows = Vec::with_capacity(raw_rows.len());
    for raw_row in raw_rows {
        let mut decoded_row = Vec::with_capacity(raw_row.len());
        for (idx, cell) in raw_row.into_iter().enumerate() {
            let pb = protobuf_value(&cell)?;
            let field_ty = schema
                .get(idx)
                .map(|f| &f.field_type)
                .unwrap_or(&default_field_ty);
            decoded_row.push(SpannerValue::from_protobuf_value_owned(pb, field_ty)?);
        }
        rows.push(decoded_row);
    }
    let row_count_exact = rs.stats().and_then(|s| s.row_count_exact().copied());
    let row_count_lower_bound = rs.stats().and_then(|s| s.row_count_lower_bound().copied());
    Ok(SpannerQueryResult {
        columns,
        schema,
        rows,
        row_count_exact,
        row_count_lower_bound,
    })
}

fn build_routing_header_value(database: &str) -> String {
    let encoded: String =
        url::form_urlencoded::byte_serialize(database.trim().as_bytes()).collect();
    format!("database={encoded}")
}

/// Google Cloud Spanner v1 client.
#[derive(Clone)]
pub struct SpannerClient {
    config: SpannerClientConfig,
    effective_endpoint: String,
    routing_header_value: String,
    token_cache: Option<SharedGcpTokenCacheHandle>,
    injected_spanner: Option<Arc<Spanner>>,
    injected_admin: Option<Arc<DatabaseAdmin>>,
    official: Arc<RwLock<Option<Arc<Spanner>>>>,
    database_client: Arc<RwLock<Option<Arc<DatabaseClient>>>>,
    admin_client: Arc<RwLock<Option<Arc<DatabaseAdmin>>>>,
    admin_http_client: Arc<RwLock<Option<reqwest::Client>>>,
    pub(crate) grpc_channel: Arc<OnceCell<Channel>>,
    pub(crate) mux_session: Arc<OnceCell<String>>,
    closed: Arc<AtomicBool>,
}

impl std::fmt::Debug for SpannerClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SpannerClient")
            .field("database", &self.config.database)
            .field("effective_endpoint", &self.effective_endpoint)
            .field("pool_size", &self.config.pool_size)
            .finish()
    }
}

fn spawn_arrow_stream_producer<I, E>(
    input: I,
) -> (
    tokio::sync::mpsc::Receiver<Result<RecordBatch, String>>,
    tokio::task::JoinHandle<()>,
)
where
    I: Iterator<Item = Result<RecordBatch, E>> + Send + 'static,
    E: std::fmt::Display + Send + 'static,
{
    let (tx, rx) = tokio::sync::mpsc::channel::<Result<RecordBatch, String>>(2);
    let producer = tokio::task::spawn_blocking(move || {
        for item in input {
            let is_err = item.is_err();
            let msg = item.map_err(|e| format!("Arrow C Data Interface stream error: {e}"));
            if tx.blocking_send(msg).is_err() || is_err {
                break;
            }
        }
    });
    (rx, producer)
}

async fn finish_arrow_stream_producer(
    rx: tokio::sync::mpsc::Receiver<Result<RecordBatch, String>>,
    producer: tokio::task::JoinHandle<()>,
    loop_result: Result<(), SpannerError>,
) -> Result<(), SpannerError> {
    drop(rx);
    let producer_result = producer.await.map_err(|e| {
        SpannerError::Protocol(format!("Arrow C Data Interface producer task failed: {e}"))
    });
    loop_result?;
    producer_result
}

impl SpannerClient {
    /// Construct a new [`SpannerClient`].
    pub fn new(config: SpannerClientConfig) -> Result<Self, SpannerError> {
        validate_spanner_config(&config)?;
        let effective_endpoint = config.effective_endpoint();
        let routing_header_value = build_routing_header_value(&config.database);
        let token_cache = config.token_cache.clone().or_else(|| {
            if is_cleartext_http_url(&effective_endpoint) && config.auth_options.is_empty() {
                None
            } else {
                GcpTokenCache::from_options(&config.auth_options, SPANNER_OAUTH_SCOPES)
                    .map(SharedGcpTokenCacheHandle::from_arc)
            }
        });
        Ok(Self {
            config,
            effective_endpoint,
            routing_header_value,
            token_cache,
            injected_spanner: None,
            injected_admin: None,
            official: Arc::new(RwLock::new(None)),
            database_client: Arc::new(RwLock::new(None)),
            admin_client: Arc::new(RwLock::new(None)),
            admin_http_client: Arc::new(RwLock::new(None)),
            grpc_channel: Arc::new(OnceCell::new()),
            mux_session: Arc::new(OnceCell::new()),
            closed: Arc::new(AtomicBool::new(false)),
        })
    }

    /// Construct a [`SpannerClient`] with pre-built [`Spanner`] and optional [`DatabaseAdmin`] handles.
    pub fn with_clients(
        spanner: Spanner,
        admin: Option<DatabaseAdmin>,
        config: SpannerClientConfig,
    ) -> Result<Self, SpannerError> {
        validate_spanner_config(&config)?;
        let effective_endpoint = config.effective_endpoint();
        let routing_header_value = build_routing_header_value(&config.database);
        Ok(Self {
            config,
            effective_endpoint,
            routing_header_value,
            token_cache: None,
            injected_spanner: Some(Arc::new(spanner)),
            injected_admin: admin.map(Arc::new),
            official: Arc::new(RwLock::new(None)),
            database_client: Arc::new(RwLock::new(None)),
            admin_client: Arc::new(RwLock::new(None)),
            admin_http_client: Arc::new(RwLock::new(None)),
            grpc_channel: Arc::new(OnceCell::new()),
            mux_session: Arc::new(OnceCell::new()),
            closed: Arc::new(AtomicBool::new(false)),
        })
    }

    /// Close this client idempotently, releasing cached handles where resettable and rejecting further calls.
    pub fn close(&self) {
        self.closed.store(true, Ordering::Release);
        if let Ok(mut guard) = self.database_client.try_write() {
            *guard = None;
        }
        if let Ok(mut guard) = self.official.try_write() {
            *guard = None;
        }
        if let Ok(mut guard) = self.admin_client.try_write() {
            *guard = None;
        }
        if let Ok(mut guard) = self.admin_http_client.try_write() {
            *guard = None;
        }
    }

    /// Return `true` if [`SpannerClient::close`] has been called.
    #[inline]
    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    pub(crate) fn ensure_open(&self) -> Result<(), SpannerError> {
        if self.is_closed() {
            return Err(SpannerError::Gcp(GcpErrorInfo::new(
                9,
                "Spanner client is closed",
            )));
        }
        Ok(())
    }

    /// Client configuration reference.
    #[inline]
    pub fn config(&self) -> &SpannerClientConfig {
        &self.config
    }

    /// Optional shared OAuth2 token cache for GCP RPC metadata.
    #[inline]
    pub(crate) fn token_cache(&self) -> Option<&SharedGcpTokenCacheHandle> {
        self.token_cache.as_ref()
    }

    /// Precomputed effective gRPC endpoint URL.
    #[inline]
    pub fn effective_endpoint(&self) -> &str {
        &self.effective_endpoint
    }

    /// Precomputed `x-goog-request-params` database routing header value.
    #[inline]
    pub fn routing_header_value(&self) -> &str {
        &self.routing_header_value
    }

    /// Resolve the effective DatabaseAdmin REST endpoint for `UpdateDatabaseDdl`.
    pub fn effective_admin_endpoint(&self) -> Result<String, SpannerError> {
        if let Some(ref explicit) = self.config.admin_endpoint {
            let trimmed = explicit.trim().trim_end_matches('/');
            if !trimmed.is_empty() {
                return Ok(canonicalize_http_scheme(trimmed).unwrap_or_else(|| trimmed.to_string()));
            }
        }
        let endpoint = &self.effective_endpoint;
        if endpoint_is_googleapis(endpoint) {
            return Ok(DEFAULT_SPANNER_ADMIN_ENDPOINT.to_string());
        }
        if let Ok(mut parsed) = Url::parse(endpoint)
            && parsed.scheme() == "http"
            && parsed.port() == Some(9010)
        {
            let _ = parsed.set_port(Some(9020));
            return Ok(parsed.as_str().trim_end_matches('/').to_string());
        }
        Err(SpannerError::InvalidArgument(format!(
            "set SpannerClientConfig.admin_endpoint: the DDL REST endpoint cannot be derived from {endpoint}"
        )))
    }

    async fn official_spanner(&self) -> Result<Arc<Spanner>, SpannerError> {
        self.ensure_open()?;
        if let Some(ref spanner) = self.injected_spanner {
            return Ok(Arc::clone(spanner));
        }
        if let Some(spanner) = self.official.read().await.as_ref() {
            return Ok(Arc::clone(spanner));
        }
        let mut guard = self.official.write().await;
        self.ensure_open()?;
        if let Some(spanner) = guard.as_ref() {
            return Ok(Arc::clone(spanner));
        }
        install_rustls_provider();
        let mut builder = Spanner::builder()
            .with_endpoint(self.effective_endpoint.clone())
            .with_credentials(official_credentials(self.token_cache.clone()))
            .with_channel_pool(StaticChannelPoolConfig::new(self.config.pool_size.max(1)));
        if let Some(ref pem) = self.config.ca_pem {
            builder =
                builder.with_omni_tls(TlsConfig::new().with_root_certificate_pem(pem.clone()));
        }
        let spanner =
            Arc::new(builder.build().await.map_err(|e| {
                SpannerError::Protocol(format!("failed to build Spanner client: {e}"))
            })?);
        self.ensure_open()?;
        *guard = Some(Arc::clone(&spanner));
        Ok(spanner)
    }

    async fn database_client(&self) -> Result<Arc<DatabaseClient>, SpannerError> {
        self.ensure_open()?;
        if let Some(db) = self.database_client.read().await.as_ref() {
            return Ok(Arc::clone(db));
        }
        let mut guard = self.database_client.write().await;
        self.ensure_open()?;
        if let Some(db) = guard.as_ref() {
            return Ok(Arc::clone(db));
        }
        let spanner = self.official_spanner().await?;
        let mut builder = spanner
            .database_client(&self.config.database)
            .with_leader_aware_routing(self.config.route_to_leader_enabled);
        if let Some(ref role) = self.config.database_role
            && !role.is_empty()
        {
            builder = builder.with_database_role(role.clone());
        }
        let db = Arc::new(builder.build().await?);
        self.ensure_open()?;
        *guard = Some(Arc::clone(&db));
        Ok(db)
    }

    async fn database_admin(&self) -> Result<Arc<DatabaseAdmin>, SpannerError> {
        self.ensure_open()?;
        if let Some(ref admin) = self.injected_admin {
            return Ok(Arc::clone(admin));
        }
        if let Some(admin) = self.admin_client.read().await.as_ref() {
            return Ok(Arc::clone(admin));
        }
        let mut guard = self.admin_client.write().await;
        self.ensure_open()?;
        if let Some(admin) = guard.as_ref() {
            return Ok(Arc::clone(admin));
        }
        install_rustls_provider();
        let admin_ep = self.effective_admin_endpoint()?;
        let admin = Arc::new(
            DatabaseAdmin::builder()
                .with_endpoint(admin_ep)
                .with_credentials(official_credentials(self.token_cache.clone()))
                .build()
                .await
                .map_err(|e| {
                    SpannerError::Protocol(format!("failed to build DatabaseAdmin: {e}"))
                })?,
        );
        self.ensure_open()?;
        *guard = Some(Arc::clone(&admin));
        Ok(admin)
    }

    fn statement(&self, sql: &str, params: &[SpannerQueryParameter]) -> Statement {
        self.statement_with_tag(sql, params, None)
    }

    fn statement_with_tag(
        &self,
        sql: &str,
        params: &[SpannerQueryParameter],
        request_tag: Option<&str>,
    ) -> Statement {
        let effective_sql = if self.config.dialect == SpannerDialect::GoogleSql && sql.contains('$')
        {
            rewrite_spangres_placeholders(sql).0
        } else {
            sql.to_string()
        };
        let mut builder = Statement::builder(effective_sql);
        for param in params {
            builder = builder.add_typed_param(
                &param.name,
                official_value(&param.value),
                official_type(&param.param_type),
            );
        }
        if let Some(tag) = request_tag.filter(|t| !t.is_empty()) {
            builder = builder.set_request_tag(tag);
        }
        builder.build()
    }

    fn statement_owned(&self, sql: &str, params: Vec<SpannerQueryParameter>) -> Statement {
        self.statement_owned_with_tag(sql, params, None)
    }

    fn statement_owned_with_tag(
        &self,
        sql: &str,
        params: Vec<SpannerQueryParameter>,
        request_tag: Option<&str>,
    ) -> Statement {
        let mut builder = if self.config.dialect == SpannerDialect::GoogleSql && sql.contains('$') {
            Statement::builder(rewrite_spangres_placeholders(sql).0)
        } else {
            Statement::builder(sql)
        };
        for param in params {
            builder = builder.add_typed_param(
                param.name,
                official_value_owned(param.value),
                official_type(&param.param_type),
            );
        }
        if let Some(tag) = request_tag.filter(|t| !t.is_empty()) {
            builder = builder.set_request_tag(tag);
        }
        builder.build()
    }

    /// Execute a single-use read-only query with the specified [`SpannerStaleness`] bound.
    pub async fn query(
        &self,
        sql: &str,
        params: &[SpannerQueryParameter],
        staleness: SpannerStaleness,
    ) -> Result<SpannerQueryResult, SpannerError> {
        self.ensure_open()?;
        self.execute_statement_query(self.statement(sql, params), staleness)
            .await
    }

    /// Execute a single-use read-only query consuming owned [`SpannerQueryParameter`] items.
    pub async fn query_owned(
        &self,
        sql: &str,
        params: Vec<SpannerQueryParameter>,
        staleness: SpannerStaleness,
    ) -> Result<SpannerQueryResult, SpannerError> {
        self.ensure_open()?;
        self.execute_statement_query(self.statement_owned(sql, params), staleness)
            .await
    }

    async fn execute_statement_query(
        &self,
        stmt: Statement,
        staleness: SpannerStaleness,
    ) -> Result<SpannerQueryResult, SpannerError> {
        let db = self.database_client().await?;
        let bound = timestamp_bound(staleness)?;
        let rs = db
            .single_use()
            .set_timestamp_bound(bound)
            .build()
            .execute_query(stmt)
            .await?;
        collect_query_result(rs).await
    }

    /// Execute a batch read-only `PartitionQuery` and run all partitions concurrently.
    pub async fn partitioned_query(
        &self,
        sql: &str,
        params: &[SpannerQueryParameter],
        max_partitions: i64,
        data_boost_enabled: bool,
        staleness: SpannerStaleness,
    ) -> Result<SpannerQueryResult, SpannerError> {
        self.ensure_open()?;
        self.execute_statement_partitioned_query(
            self.statement(sql, params),
            max_partitions,
            data_boost_enabled,
            staleness,
        )
        .await
    }

    /// Execute a batch read-only `PartitionQuery` consuming owned [`SpannerQueryParameter`] items.
    pub async fn partitioned_query_owned(
        &self,
        sql: &str,
        params: Vec<SpannerQueryParameter>,
        max_partitions: i64,
        data_boost_enabled: bool,
        staleness: SpannerStaleness,
    ) -> Result<SpannerQueryResult, SpannerError> {
        self.ensure_open()?;
        self.execute_statement_partitioned_query(
            self.statement_owned(sql, params),
            max_partitions,
            data_boost_enabled,
            staleness,
        )
        .await
    }

    async fn execute_statement_partitioned_query(
        &self,
        stmt: Statement,
        max_partitions: i64,
        data_boost_enabled: bool,
        staleness: SpannerStaleness,
    ) -> Result<SpannerQueryResult, SpannerError> {
        let db = self.database_client().await?;
        let bound = timestamp_bound(staleness)?;
        let batch_tx = db
            .batch_read_only_transaction()
            .set_timestamp_bound(bound)
            .build()
            .await?;
        let options =
            spanner_model::PartitionOptions::new().set_max_partitions(max_partitions.max(1));
        let partitions = batch_tx.partition_query(stmt, options).await?;
        let part_results = try_join_all(partitions.into_iter().map(|part| {
            let db = Arc::clone(&db);
            async move {
                let rs = part.set_data_boost(data_boost_enabled).execute(&db).await?;
                collect_query_result(rs).await
            }
        }))
        .await?;

        let mut columns = Vec::new();
        let mut schema = Vec::new();
        let mut rows = Vec::new();
        let mut row_count_exact: Option<i64> = None;
        let mut row_count_lower_bound: Option<i64> = None;
        for part in part_results {
            if schema.is_empty() && !part.schema.is_empty() {
                columns = part.columns;
                schema = part.schema;
            }
            rows.extend(part.rows);
            if let Some(exact) = part.row_count_exact {
                row_count_exact = Some(row_count_exact.unwrap_or(0) + exact);
            }
            if let Some(lower) = part.row_count_lower_bound {
                row_count_lower_bound = Some(row_count_lower_bound.unwrap_or(0) + lower);
            }
        }
        Ok(SpannerQueryResult {
            columns,
            schema,
            rows,
            row_count_exact,
            row_count_lower_bound,
        })
    }

    /// Execute a single DML statement inside a read-write transaction and return the modified row count.
    pub async fn execute_dml(
        &self,
        sql: &str,
        params: &[SpannerQueryParameter],
        request_tag: Option<&str>,
        transaction_tag: Option<&str>,
    ) -> Result<i64, SpannerError> {
        self.ensure_open()?;
        self.execute_statement_dml(
            self.statement_with_tag(sql, params, request_tag),
            transaction_tag,
        )
        .await
    }

    /// Execute a single DML statement consuming owned [`SpannerQueryParameter`] items.
    pub async fn execute_dml_owned(
        &self,
        sql: &str,
        params: Vec<SpannerQueryParameter>,
        request_tag: Option<&str>,
        transaction_tag: Option<&str>,
    ) -> Result<i64, SpannerError> {
        self.ensure_open()?;
        self.execute_statement_dml(
            self.statement_owned_with_tag(sql, params, request_tag),
            transaction_tag,
        )
        .await
    }

    async fn execute_statement_dml(
        &self,
        stmt: Statement,
        transaction_tag: Option<&str>,
    ) -> Result<i64, SpannerError> {
        let db = self.database_client().await?;
        let mut runner_builder = db.read_write_transaction();
        if let Some(tag) = transaction_tag.filter(|t| !t.is_empty()) {
            runner_builder = runner_builder.set_transaction_tag(tag);
        }
        if let Some(delay_ms) = self.config.max_commit_delay_ms
            && delay_ms > 0
        {
            runner_builder = runner_builder.set_max_commit_delay(Duration::from_millis(delay_ms));
        }
        let outcome = runner_builder
            .build()
            .run(move |tx: ReadWriteTransaction| {
                let stmt = stmt.clone();
                async move { tx.execute_update(stmt).await }
            })
            .await?;
        let _ = commit_result(&outcome.commit_response)?;
        Ok(outcome.result)
    }

    /// Execute a batch of DML statements inside a read-write transaction and return per-statement row counts.
    pub async fn execute_batch_dml(
        &self,
        statements: &[SpannerBatchDmlStatement],
        request_tag: Option<&str>,
        transaction_tag: Option<&str>,
    ) -> Result<Vec<i64>, SpannerError> {
        self.ensure_open()?;
        if statements.is_empty() {
            return Ok(Vec::new());
        }
        let mut batch_builder = BatchDml::builder();
        for item in statements {
            batch_builder = batch_builder.add_statement(self.statement(&item.sql, &item.params));
        }
        if let Some(tag) = request_tag.filter(|t| !t.is_empty()) {
            batch_builder = batch_builder.set_request_tag(tag);
        }
        self.run_batch_dml(batch_builder.build(), transaction_tag)
            .await
    }

    /// Execute a batch of DML statements consuming owned [`SpannerBatchDmlStatement`] items.
    pub async fn execute_batch_dml_owned(
        &self,
        statements: Vec<SpannerBatchDmlStatement>,
        request_tag: Option<&str>,
        transaction_tag: Option<&str>,
    ) -> Result<Vec<i64>, SpannerError> {
        self.ensure_open()?;
        if statements.is_empty() {
            return Ok(Vec::new());
        }
        let mut batch_builder = BatchDml::builder();
        for item in statements {
            batch_builder =
                batch_builder.add_statement(self.statement_owned(&item.sql, item.params));
        }
        if let Some(tag) = request_tag.filter(|t| !t.is_empty()) {
            batch_builder = batch_builder.set_request_tag(tag);
        }
        self.run_batch_dml(batch_builder.build(), transaction_tag)
            .await
    }

    async fn run_batch_dml(
        &self,
        batch: BatchDml,
        transaction_tag: Option<&str>,
    ) -> Result<Vec<i64>, SpannerError> {
        let db = self.database_client().await?;

        let mut runner_builder = db.read_write_transaction();
        if let Some(tag) = transaction_tag.filter(|t| !t.is_empty()) {
            runner_builder = runner_builder.set_transaction_tag(tag);
        }
        if let Some(delay_ms) = self.config.max_commit_delay_ms
            && delay_ms > 0
        {
            runner_builder = runner_builder.set_max_commit_delay(Duration::from_millis(delay_ms));
        }
        let outcome = runner_builder
            .build()
            .run(move |tx: ReadWriteTransaction| {
                let batch = batch.clone();
                async move { tx.execute_batch_update(batch).await }
            })
            .await?;
        let _ = commit_result(&outcome.commit_response)?;
        Ok(outcome.result)
    }

    /// Execute a Partitioned DML (`PDML`) statement and return the lower-bound modified row count.
    pub async fn execute_partitioned_dml(
        &self,
        sql: &str,
        params: &[SpannerQueryParameter],
        exclude_txn_from_change_streams: bool,
    ) -> Result<i64, SpannerError> {
        self.ensure_open()?;
        self.execute_statement_partitioned_dml(
            self.statement(sql, params),
            exclude_txn_from_change_streams,
        )
        .await
    }

    /// Execute a Partitioned DML (`PDML`) statement consuming owned [`SpannerQueryParameter`] items.
    pub async fn execute_partitioned_dml_owned(
        &self,
        sql: &str,
        params: Vec<SpannerQueryParameter>,
        exclude_txn_from_change_streams: bool,
    ) -> Result<i64, SpannerError> {
        self.ensure_open()?;
        self.execute_statement_partitioned_dml(
            self.statement_owned(sql, params),
            exclude_txn_from_change_streams,
        )
        .await
    }

    async fn execute_statement_partitioned_dml(
        &self,
        stmt: Statement,
        exclude_txn_from_change_streams: bool,
    ) -> Result<i64, SpannerError> {
        let db = self.database_client().await?;
        let count = db
            .partitioned_dml_transaction()
            .set_exclude_txn_from_change_streams(exclude_txn_from_change_streams)
            .build()
            .execute_update(stmt)
            .await?;
        Ok(count)
    }

    /// Commit a list of [`SpannerMutation`] items in a write-only transaction.
    pub async fn apply_mutations(
        &self,
        mutations: &[SpannerMutation],
        transaction_tag: Option<&str>,
        exclude_txn_from_change_streams: bool,
        max_commit_delay_ms: Option<u64>,
    ) -> Result<SpannerCommitResult, SpannerError> {
        self.ensure_open()?;
        if mutations.is_empty() {
            return Ok(SpannerCommitResult {
                commit_timestamp_micros: None,
                mutation_count: Some(0),
                retry_count: 0,
            });
        }
        let official_mutations = mutations
            .iter()
            .flat_map(official_mutation_rows)
            .collect::<Vec<_>>();
        self.commit_official_mutations(
            official_mutations,
            transaction_tag,
            exclude_txn_from_change_streams,
            max_commit_delay_ms,
        )
        .await
    }

    /// Commit owned [`SpannerMutation`] items in a write-only transaction without cloning cell values.
    pub async fn apply_mutations_owned(
        &self,
        mutations: Vec<SpannerMutation>,
        transaction_tag: Option<&str>,
        exclude_txn_from_change_streams: bool,
        max_commit_delay_ms: Option<u64>,
    ) -> Result<SpannerCommitResult, SpannerError> {
        self.ensure_open()?;
        if mutations.is_empty() {
            return Ok(SpannerCommitResult {
                commit_timestamp_micros: None,
                mutation_count: Some(0),
                retry_count: 0,
            });
        }
        let official_mutations = mutations
            .into_iter()
            .flat_map(official_mutation_rows_owned)
            .collect::<Vec<_>>();
        self.commit_official_mutations(
            official_mutations,
            transaction_tag,
            exclude_txn_from_change_streams,
            max_commit_delay_ms,
        )
        .await
    }

    async fn commit_official_mutations(
        &self,
        official_mutations: Vec<google_cloud_spanner::mutation::Mutation>,
        transaction_tag: Option<&str>,
        exclude_txn_from_change_streams: bool,
        max_commit_delay_ms: Option<u64>,
    ) -> Result<SpannerCommitResult, SpannerError> {
        let db = self.database_client().await?;
        let mut tx_builder = db
            .write_only_transaction()
            .set_exclude_txn_from_change_streams(exclude_txn_from_change_streams);
        if let Some(tag) = transaction_tag.filter(|t| !t.is_empty()) {
            tx_builder = tx_builder.set_transaction_tag(tag);
        }
        if let Some(delay_ms) = max_commit_delay_ms.or(self.config.max_commit_delay_ms)
            && delay_ms > 0
        {
            tx_builder = tx_builder.set_max_commit_delay(Duration::from_millis(delay_ms));
        }
        let resp = tx_builder.build().write(official_mutations).await?;
        commit_result(&resp)
    }

    /// Stream Arrow record batches directly from an [`ArrowFfiInput`] into chunked write-only
    /// Cloud Spanner mutation commits without Python dict or JSON intermediates.
    pub async fn load_from_arrow(
        &self,
        table: &str,
        input: ArrowFfiInput,
        columns: Option<Vec<String>>,
        mutation_mode: &str,
        transaction_tag: Option<&str>,
        exclude_txn_from_change_streams: bool,
        max_commit_delay_ms: Option<u64>,
    ) -> Result<u64, SpannerError> {
        self.ensure_open()?;
        let table = table.trim();
        if table.is_empty() {
            return Err(SpannerError::InvalidArgument(
                "table name must not be empty".to_string(),
            ));
        }
        let mode = SpannerMutationMode::from_str_mode(mutation_mode)?;

        let mut col_indices: Option<Vec<usize>> = None;
        let mut target_cols: Vec<String> = Vec::new();
        let mut pending: Vec<OfficialMutation> = Vec::new();
        let mut rows_per_commit: usize = DEFAULT_SPANNER_ARROW_MAX_CELLS_PER_COMMIT;
        let mut total_rows = 0u64;

        let process_batch = |raw_batch: RecordBatch,
                             col_indices: &mut Option<Vec<usize>>,
                             target_cols: &mut Vec<String>,
                             rows_per_commit: &mut usize|
         -> Result<Vec<OfficialMutation>, SpannerError> {
            if target_cols.is_empty() {
                if let Some(ref cols) = columns {
                    let (names, indices) =
                        resolve_column_indices(raw_batch.schema_ref(), Some(cols))
                            .map_err(SpannerError::InvalidArgument)?;
                    *target_cols = names;
                    *col_indices = Some(indices);
                } else {
                    *target_cols = raw_batch
                        .schema_ref()
                        .fields()
                        .iter()
                        .map(|f| f.name().clone())
                        .collect();
                }
                if target_cols.is_empty() {
                    return Err(SpannerError::InvalidArgument(
                        "Arrow input has no columns to load".to_string(),
                    ));
                }
                *rows_per_commit =
                    (DEFAULT_SPANNER_ARROW_MAX_CELLS_PER_COMMIT / target_cols.len()).max(1);
            }
            if raw_batch.num_rows() == 0 {
                return Ok(Vec::new());
            }
            let projected = match col_indices.as_deref() {
                Some(indices) => project_record_batch(&raw_batch, indices)
                    .map_err(|e| SpannerError::InvalidArgument(e.to_string()))?,
                None => raw_batch,
            };
            let batch = unpack_dictionary_batch(&projected)
                .map_err(|e| SpannerError::InvalidArgument(e.to_string()))?;
            let encoders = bind_spanner_batch_encoders(&batch, target_cols)?;
            let mut batch_muts = Vec::with_capacity(batch.num_rows());
            for row_idx in 0..batch.num_rows() {
                batch_muts.push(build_spanner_mutation_row(
                    mode,
                    table,
                    target_cols,
                    &encoders,
                    row_idx,
                )?);
            }
            Ok(batch_muts)
        };

        if matches!(input, ArrowFfiInput::Stream(_)) {
            let (mut rx, producer) = spawn_arrow_stream_producer(input);
            let mut loop_result: Result<(), SpannerError> = Ok(());
            while let Some(item) = rx.recv().await {
                let raw_batch = match item {
                    Ok(batch) => batch,
                    Err(msg) => {
                        loop_result = Err(SpannerError::InvalidArgument(msg));
                        break;
                    }
                };
                let mut batch_muts = match process_batch(
                    raw_batch,
                    &mut col_indices,
                    &mut target_cols,
                    &mut rows_per_commit,
                ) {
                    Ok(muts) => muts,
                    Err(err) => {
                        loop_result = Err(err);
                        break;
                    }
                };
                for mut_item in batch_muts.drain(..) {
                    pending.push(mut_item);
                    if pending.len() >= rows_per_commit {
                        let chunk = std::mem::take(&mut pending);
                        let chunk_rows = chunk.len() as u64;
                        if let Err(err) = self
                            .commit_official_mutations(
                                chunk,
                                transaction_tag,
                                exclude_txn_from_change_streams,
                                max_commit_delay_ms,
                            )
                            .await
                        {
                            loop_result = Err(err);
                            break;
                        }
                        total_rows += chunk_rows;
                    }
                }
                if loop_result.is_err() {
                    break;
                }
            }
            finish_arrow_stream_producer(rx, producer, loop_result).await?;
        } else {
            for item in input {
                let raw_batch = item.map_err(|e| {
                    SpannerError::InvalidArgument(format!(
                        "Arrow C Data Interface batch error: {e}"
                    ))
                })?;
                let mut batch_muts = process_batch(
                    raw_batch,
                    &mut col_indices,
                    &mut target_cols,
                    &mut rows_per_commit,
                )?;
                for mut_item in batch_muts.drain(..) {
                    pending.push(mut_item);
                    if pending.len() >= rows_per_commit {
                        let chunk = std::mem::take(&mut pending);
                        let chunk_rows = chunk.len() as u64;
                        self.commit_official_mutations(
                            chunk,
                            transaction_tag,
                            exclude_txn_from_change_streams,
                            max_commit_delay_ms,
                        )
                        .await?;
                        total_rows += chunk_rows;
                    }
                }
            }
        }

        if !pending.is_empty() {
            let chunk_rows = pending.len() as u64;
            self.commit_official_mutations(
                pending,
                transaction_tag,
                exclude_txn_from_change_streams,
                max_commit_delay_ms,
            )
            .await?;
            total_rows += chunk_rows;
        }

        Ok(total_rows)
    }

    /// Execute `BatchWrite` across `mutation_groups`, chunking batches so each RPC stays at or below
    /// [`MAX_MUTATION_CELLS_PER_BATCH`] (`80,000` cells).
    pub async fn batch_write(
        &self,
        mutation_groups: &[SpannerMutationGroup],
        exclude_txn_from_change_streams: bool,
    ) -> Result<Vec<SpannerBatchWriteResult>, SpannerError> {
        self.ensure_open()?;
        if mutation_groups.is_empty() {
            return Ok(Vec::new());
        }
        let db = self.database_client().await?;
        let mut results = Vec::new();
        let mut chunk: Vec<MutationGroup> = Vec::new();
        let mut chunk_cells: usize = 0;
        let mut chunk_start: i32 = 0;

        for group in mutation_groups {
            let group_cells = group.cell_count();
            if !chunk.is_empty() && chunk_cells + group_cells > MAX_MUTATION_CELLS_PER_BATCH {
                let chunk_len = chunk.len() as i32;
                let mut part = self
                    .batch_write_official_chunk(
                        &db,
                        std::mem::take(&mut chunk),
                        chunk_start,
                        exclude_txn_from_change_streams,
                    )
                    .await?;
                results.append(&mut part);
                chunk_start += chunk_len;
                chunk_cells = 0;
            }
            chunk.push(MutationGroup::new(
                group
                    .mutations
                    .iter()
                    .flat_map(official_mutation_rows)
                    .collect(),
            ));
            chunk_cells += group_cells;
        }
        if !chunk.is_empty() {
            let mut part = self
                .batch_write_official_chunk(
                    &db,
                    chunk,
                    chunk_start,
                    exclude_txn_from_change_streams,
                )
                .await?;
            results.append(&mut part);
        }
        Ok(results)
    }

    /// Execute `BatchWrite` consuming owned [`SpannerMutationGroup`] items without cloning cells.
    pub async fn batch_write_owned(
        &self,
        mutation_groups: Vec<SpannerMutationGroup>,
        exclude_txn_from_change_streams: bool,
    ) -> Result<Vec<SpannerBatchWriteResult>, SpannerError> {
        self.ensure_open()?;
        if mutation_groups.is_empty() {
            return Ok(Vec::new());
        }
        let db = self.database_client().await?;
        let mut results = Vec::new();
        let mut chunk: Vec<MutationGroup> = Vec::new();
        let mut chunk_cells: usize = 0;
        let mut chunk_start: i32 = 0;

        for group in mutation_groups {
            let group_cells = group.cell_count();
            if !chunk.is_empty() && chunk_cells + group_cells > MAX_MUTATION_CELLS_PER_BATCH {
                let chunk_len = chunk.len() as i32;
                let mut part = self
                    .batch_write_official_chunk(
                        &db,
                        std::mem::take(&mut chunk),
                        chunk_start,
                        exclude_txn_from_change_streams,
                    )
                    .await?;
                results.append(&mut part);
                chunk_start += chunk_len;
                chunk_cells = 0;
            }
            chunk.push(MutationGroup::new(
                group
                    .mutations
                    .into_iter()
                    .flat_map(official_mutation_rows_owned)
                    .collect(),
            ));
            chunk_cells += group_cells;
        }
        if !chunk.is_empty() {
            let mut part = self
                .batch_write_official_chunk(
                    &db,
                    chunk,
                    chunk_start,
                    exclude_txn_from_change_streams,
                )
                .await?;
            results.append(&mut part);
        }
        Ok(results)
    }

    async fn batch_write_official_chunk(
        &self,
        db: &DatabaseClient,
        official_groups: Vec<MutationGroup>,
        chunk_start: i32,
        exclude_txn_from_change_streams: bool,
    ) -> Result<Vec<SpannerBatchWriteResult>, SpannerError> {
        let mut stream = db
            .batch_write_transaction()
            .set_exclude_txn_from_change_streams(exclude_txn_from_change_streams)
            .build()
            .execute_streaming(official_groups)
            .await?;
        let mut out = Vec::new();
        while let Some(item) = stream.next().await {
            let resp = item?;
            let (status_code, status_message) = resp
                .status
                .as_ref()
                .map(|st| (st.code, st.message.clone()))
                .unwrap_or((0, String::new()));
            let commit_timestamp_micros = resp.commit_timestamp.as_ref().map(|ts| {
                ts.seconds()
                    .saturating_mul(1_000_000)
                    .saturating_add(i64::from(ts.nanos()) / 1_000)
            });
            out.push(SpannerBatchWriteResult {
                indexes: resp.indexes.into_iter().map(|i| i + chunk_start).collect(),
                status_code,
                status_message,
                commit_timestamp_micros,
            });
        }
        Ok(out)
    }

    async fn admin_http_client(
        &self,
        pem: Option<&[u8]>,
        admin_ep: &str,
    ) -> Result<reqwest::Client, SpannerError> {
        self.ensure_open()?;
        if let Some(client) = self.admin_http_client.read().await.as_ref() {
            return Ok(client.clone());
        }
        let mut guard = self.admin_http_client.write().await;
        self.ensure_open()?;
        if let Some(client) = guard.as_ref() {
            return Ok(client.clone());
        }
        install_rustls_provider();
        let mut builder = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .timeout(Duration::from_secs(120));
        if vertebra_core::util::url_is_loopback(admin_ep) || admin_ep.starts_with("http://") {
            builder = builder.no_proxy();
        }
        match self.config.tls_profile {
            TlsProfile::Compatible => {
                if let Some(pem) = pem {
                    for cert in parse_ca_pem_bundle(pem)? {
                        builder = builder.add_root_certificate(cert);
                    }
                }
            }
            TlsProfile::Strict => {
                let tls_config = build_strict_tls_config(pem)?;
                builder = builder.tls_backend_preconfigured(tls_config);
            }
        }
        let client = builder.build().map_err(|e| {
            if pem.is_some() {
                SpannerError::InvalidArgument(format!("invalid Spanner ca_pem certificate: {e}"))
            } else {
                SpannerError::Protocol(format!(
                    "failed to build Spanner DatabaseAdmin HTTP client: {e}"
                ))
            }
        })?;
        self.ensure_open()?;
        *guard = Some(client.clone());
        Ok(client)
    }

    async fn dispatch_admin_http_once(
        &self,
        http: &reqwest::Client,
        method: reqwest::Method,
        url: &str,
        body: Option<&serde_json::Value>,
        snapshot: Option<&vertebra_core::gcp_auth::GcpTokenSnapshot>,
    ) -> Result<reqwest::Response, reqwest::Error> {
        let mut req = http
            .request(method, url)
            .header("x-goog-request-params", &self.routing_header_value);
        if let Some(snap) = snapshot {
            req = req.bearer_auth(&snap.access_token);
            if let Some(ref qp) = snap.quota_project_id
                && !qp.is_empty()
            {
                req = req.header("x-goog-user-project", qp.as_str());
            } else if let Some(qp) = self
                .config
                .auth_options
                .get("quota_project_id")
                .map(|s| s.trim())
                .filter(|s| !s.is_empty())
            {
                req = req.header("x-goog-user-project", qp);
            }
        } else if let Some(qp) = self
            .config
            .auth_options
            .get("quota_project_id")
            .map(|s| s.trim())
            .filter(|s| !s.is_empty())
        {
            req = req.header("x-goog-user-project", qp);
        }
        if let Some(json_body) = body {
            req = req.json(json_body);
        }
        req.send().await
    }

    async fn send_admin_rest_json(
        &self,
        http: &reqwest::Client,
        method: reqwest::Method,
        url: &str,
        body: Option<&serde_json::Value>,
        op_context: &str,
    ) -> Result<google_cloud_longrunning::model::Operation, SpannerError> {
        let mut snapshot = None;
        if let Some(ref cache) = self.token_cache {
            snapshot = Some(cache.get_or_refresh().await.map_err(SpannerError::Auth)?);
        }
        let mut resp = self
            .dispatch_admin_http_once(http, method.clone(), url, body, snapshot.as_deref())
            .await
            .map_err(|e| SpannerError::Protocol(format!("{op_context} failed: {e}")))?;
        if resp.status() == reqwest::StatusCode::UNAUTHORIZED
            && let (Some(cache), Some(snap)) = (&self.token_cache, &snapshot)
        {
            cache.invalidate(snap.generation);
            let refreshed = cache.get_or_refresh().await.map_err(SpannerError::Auth)?;
            resp = self
                .dispatch_admin_http_once(http, method, url, body, Some(&refreshed))
                .await
                .map_err(|e| SpannerError::Protocol(format!("{op_context} failed: {e}")))?;
        }
        let status = resp.status();
        let text = resp
            .text()
            .await
            .map_err(|e| SpannerError::Protocol(format!("{op_context} failed: {e}")))?;
        if !status.is_success() {
            return Err(SpannerError::Protocol(format!(
                "{op_context} failed: HTTP {} ({text})",
                status.as_u16()
            )));
        }
        serde_json::from_str::<google_cloud_longrunning::model::Operation>(&text).map_err(|e| {
            SpannerError::Protocol(format!("{op_context} failed: invalid operation JSON: {e}"))
        })
    }

    async fn poll_ddl_operation<F, Fut>(
        mut op: google_cloud_longrunning::model::Operation,
        deadline: Instant,
        timeout_ms: u64,
        mut fetch_op: F,
    ) -> Result<String, SpannerError>
    where
        F: FnMut(String) -> Fut,
        Fut: std::future::Future<
                Output = Result<google_cloud_longrunning::model::Operation, SpannerError>,
            >,
    {
        let mut backoff = Duration::from_millis(100);
        loop {
            if op.done {
                if let Some(OperationResult::Error(status)) = op.result {
                    return Err(SpannerError::Ddl {
                        operation: op.name,
                        code: status.code,
                        message: status.message,
                    });
                }
                return Ok(op.name);
            }
            let now = Instant::now();
            if now >= deadline {
                return Err(SpannerError::DdlTimeout {
                    operation: op.name,
                    timeout_ms,
                });
            }
            let sleep_for = backoff.min(deadline.saturating_duration_since(now));
            tokio::time::sleep(sleep_for).await;
            backoff = (backoff * 2).min(Duration::from_secs(5));
            op = fetch_op(op.name).await?;
        }
    }

    /// Execute batched DDL statements via `DatabaseAdmin::update_database_ddl` and poll `get_operation`
    /// until `done == true` or `config.ddl_timeout` elapses.
    pub async fn update_database_ddl(&self, statements: &[String]) -> Result<String, SpannerError> {
        self.ensure_open()?;
        if statements.is_empty() {
            return Ok(String::new());
        }
        let deadline = Instant::now() + self.config.ddl_timeout;
        let timeout_ms = self.config.ddl_timeout.as_millis() as u64;
        if self.injected_admin.is_none()
            && (self.config.ca_pem.is_some() || self.config.tls_profile == TlsProfile::Strict)
        {
            let admin_ep = self.effective_admin_endpoint()?;
            let http = self
                .admin_http_client(self.config.ca_pem.as_deref(), &admin_ep)
                .await?;
            let database = self.config.database.trim_start_matches('/');
            let ddl_url = format!("{admin_ep}/v1/{database}/ddl");
            let payload = serde_json::json!({ "statements": statements });
            let op = self
                .send_admin_rest_json(
                    &http,
                    reqwest::Method::PATCH,
                    &ddl_url,
                    Some(&payload),
                    "UpdateDatabaseDdl",
                )
                .await?;
            return Self::poll_ddl_operation(op, deadline, timeout_ms, |op_name| {
                let op_path = op_name.trim_start_matches('/');
                let op_url = format!("{admin_ep}/v1/{op_path}");
                let http = &http;
                async move {
                    let context = format!("GetOperation({op_name})");
                    self.send_admin_rest_json(http, reqwest::Method::GET, &op_url, None, &context)
                        .await
                }
            })
            .await;
        }
        let admin = self.database_admin().await?;
        let op = admin
            .update_database_ddl()
            .set_database(&self.config.database)
            .set_statements(statements.to_vec())
            .send()
            .await
            .map_err(|e| SpannerError::Protocol(format!("UpdateDatabaseDdl failed: {e}")))?;

        Self::poll_ddl_operation(op, deadline, timeout_ms, |op_name| {
            let admin = &admin;
            async move {
                admin
                    .get_operation()
                    .set_name(&op_name)
                    .send()
                    .await
                    .map_err(|e| {
                        SpannerError::Protocol(format!("GetOperation({op_name}) failed: {e}"))
                    })
            }
        })
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn client_close_is_idempotent_and_rejects_operations() {
        let mut config = SpannerClientConfig::new("projects/p/instances/i/databases/d");
        config.endpoint = "http://127.0.0.1:9".to_string();
        let client = SpannerClient::new(config).expect("client");
        let cloned = client.clone();
        assert!(!client.is_closed());
        assert!(!cloned.is_closed());

        client.close();
        assert!(client.is_closed());
        assert!(cloned.is_closed());
        client.close();
        assert!(client.is_closed());

        assert!(matches!(
            client.query("SELECT 1", &[], SpannerStaleness::Strong).await,
            Err(SpannerError::Gcp(ref info)) if info.code == 9 && info.message == "Spanner client is closed"
        ));
        assert!(matches!(
            client.execute_dml("DELETE FROM t WHERE true", &[], None, None).await,
            Err(SpannerError::Gcp(ref info)) if info.code == 9 && info.message == "Spanner client is closed"
        ));
        assert!(matches!(
            client.execute_batch_dml(&[], None, None).await,
            Err(SpannerError::Gcp(ref info)) if info.code == 9 && info.message == "Spanner client is closed"
        ));
        assert!(matches!(
            client.execute_partitioned_dml("DELETE FROM t WHERE true", &[], false).await,
            Err(SpannerError::Gcp(ref info)) if info.code == 9 && info.message == "Spanner client is closed"
        ));
        assert!(matches!(
            client.apply_mutations(&[], None, false, None).await,
            Err(SpannerError::Gcp(ref info)) if info.code == 9 && info.message == "Spanner client is closed"
        ));
        assert!(matches!(
            client.batch_write(&[], false).await,
            Err(SpannerError::Gcp(ref info)) if info.code == 9 && info.message == "Spanner client is closed"
        ));
        assert!(matches!(
            client.update_database_ddl(&[]).await,
            Err(SpannerError::Gcp(ref info)) if info.code == 9 && info.message == "Spanner client is closed"
        ));
        assert!(matches!(
            client.partitioned_query("SELECT 1", &[], 1, false, SpannerStaleness::Strong).await,
            Err(SpannerError::Gcp(ref info)) if info.code == 9 && info.message == "Spanner client is closed"
        ));
        assert!(matches!(
            cloned.query_owned("SELECT 1", Vec::new(), SpannerStaleness::Strong).await,
            Err(SpannerError::Gcp(ref info)) if info.code == 9 && info.message == "Spanner client is closed"
        ));
    }

    #[tokio::test]
    async fn shared_token_cache_is_retained_and_used_on_cleartext_endpoint() {
        use vertebra_core::gcp_auth::GcpAuthSource;

        let handle = SharedGcpTokenCacheHandle::from_arc(Arc::new(GcpTokenCache::new(
            GcpAuthSource::Static {
                access_token: "shared-spanner-token".to_string(),
                expires_at_unix_ms: None,
                quota_project_id: Some("spanner-quota-proj".to_string()),
            },
            60_000,
        )));
        let mut config = SpannerClientConfig::new("projects/p/instances/i/databases/d");
        config.endpoint = "http://127.0.0.1:9".to_string();
        config.token_cache = Some(handle);
        let client = SpannerClient::new(config).expect("client");
        let cache = client.token_cache().expect("shared token cache retained");
        let snap = cache.get_or_refresh().await.expect("snapshot");
        assert_eq!(snap.access_token, "shared-spanner-token");
        assert_eq!(snap.quota_project_id.as_deref(), Some("spanner-quota-proj"));
    }

    struct FailingBatchReader {
        schema: arrow_schema::SchemaRef,
        yielded: bool,
    }

    impl Iterator for FailingBatchReader {
        type Item = Result<RecordBatch, arrow_schema::ArrowError>;

        fn next(&mut self) -> Option<Self::Item> {
            if self.yielded {
                return None;
            }
            self.yielded = true;
            Some(Err(arrow_schema::ArrowError::ExternalError(Box::new(
                std::io::Error::other("synthetic arrow stream failure"),
            ))))
        }
    }

    impl arrow_array::RecordBatchReader for FailingBatchReader {
        fn schema(&self) -> arrow_schema::SchemaRef {
            Arc::clone(&self.schema)
        }
    }

    #[tokio::test]
    async fn load_from_arrow_stream_propagates_stream_error() {
        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int64,
            false,
        )]));
        let ffi_stream =
            arrow_array::ffi_stream::FFI_ArrowArrayStream::new(Box::new(FailingBatchReader {
                schema,
                yielded: false,
            }));
        let reader =
            arrow_array::ffi_stream::RecordBatchStreamReader::try_new(ffi_stream).expect("reader");
        let input = ArrowFfiInput::from_stream(reader);

        let mut config = SpannerClientConfig::new("projects/p/instances/i/databases/d");
        config.endpoint = "http://127.0.0.1:9".to_string();
        let client = SpannerClient::new(config).expect("client");

        let err = client
            .load_from_arrow("t", input, None, "insert", None, false, None)
            .await
            .expect_err("stream error should propagate");
        assert!(
            matches!(err, SpannerError::InvalidArgument(ref msg) if msg.contains("synthetic arrow stream failure")),
            "unexpected error: {err:?}"
        );
    }

    #[tokio::test]
    async fn arrow_stream_producer_panic_propagates_as_protocol_error() {
        let iter = std::iter::once_with(|| -> Result<RecordBatch, String> {
            panic!("synthetic arrow producer panic");
        });
        let (mut rx, producer) = spawn_arrow_stream_producer(iter);
        assert!(rx.recv().await.is_none());
        let err = finish_arrow_stream_producer(rx, producer, Ok(()))
            .await
            .expect_err("panic should propagate");
        assert!(
            matches!(err, SpannerError::Protocol(ref msg) if msg.contains("Arrow C Data Interface producer task failed")),
            "unexpected error: {err:?}"
        );
    }

    #[tokio::test]
    async fn arrow_stream_producer_handles_early_receiver_exit() {
        let schema = Arc::new(arrow_schema::Schema::new(vec![arrow_schema::Field::new(
            "id",
            arrow_schema::DataType::Int64,
            false,
        )]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(arrow_array::Int64Array::from(vec![1_i64]))],
        )
        .expect("batch");
        let batches: Vec<Result<RecordBatch, String>> =
            (0..16).map(|_| Ok(batch.clone())).collect();
        let (mut rx, producer) = spawn_arrow_stream_producer(batches.into_iter());
        let first = rx.recv().await.expect("first batch").expect("ok");
        assert_eq!(first.num_rows(), 1);
        let err = finish_arrow_stream_producer(
            rx,
            producer,
            Err(SpannerError::InvalidArgument("early consumer abort".into())),
        )
        .await
        .expect_err("early consumer error should propagate");
        assert!(
            matches!(err, SpannerError::InvalidArgument(ref msg) if msg == "early consumer abort"),
            "unexpected error: {err:?}"
        );
    }
}
