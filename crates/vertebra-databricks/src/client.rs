//! Unified `DatabricksClient` routing SQL warehouses to REST v2.0 and clusters to Thrift over HTTP.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

#[cfg(any(feature = "pyo3", test))]
use base64::Engine as _;
#[cfg(feature = "pyo3")]
use pyo3::prelude::*;
use url::Url;
use vertebra_core::shm::ShmRegion;
#[cfg(feature = "pyo3")]
use vertebra_db::{LeaseGuard, LeaseSlot};

use crate::arrow_rows::{arrow_streams_to_rows, write_inline_result_to_shm};
use crate::codec::{
    DatabricksQueryOptions, DatabricksQueryResult, HttpPathTarget, ProtocolMode, ResultDisposition,
    parse_http_path,
};
use crate::download::add_ca_pem;
use crate::errors::DatabricksError;
use crate::rest_client::{RestClientConfig, RestStatementClient};
use crate::rest_models::{DEFAULT_WAIT_TIMEOUT_SECS, extract_dml_rowcount, format_wait_timeout};
use crate::rest_results::{RestArrowShmOutcome, RestExecutionOutcome};
use crate::thrift_client::{DEFAULT_THRIFT_FETCH_ROWS, ThriftClientConfig, ThriftHttpClient};
use crate::thrift_fetch::{ThriftArrowShmOutcome, ThriftExecutionOutcome};
use crate::thrift_types::TOperationHandle;
use crate::token::TokenSource;

/// Configuration for [`DatabricksClient`].
#[derive(Clone, Debug)]
pub struct DatabricksClientConfig {
    pub host: String,
    pub http_path: String,
    pub warehouse_id: Option<String>,
    pub catalog: Option<String>,
    pub schema: Option<String>,
    pub protocol: ProtocolMode,
    pub wait_timeout_secs: u64,
    pub query_timeout_ms: Option<u64>,
    pub disposition: ResultDisposition,
    pub ca_pem: Option<Vec<u8>>,
    pub user_agent: String,
}

impl Default for DatabricksClientConfig {
    fn default() -> Self {
        Self {
            host: String::new(),
            http_path: String::new(),
            warehouse_id: None,
            catalog: None,
            schema: None,
            protocol: ProtocolMode::Auto,
            wait_timeout_secs: DEFAULT_WAIT_TIMEOUT_SECS,
            query_timeout_ms: None,
            disposition: ResultDisposition::ExternalLinks,
            ca_pem: None,
            user_agent: format!("vertebra-databricks/{}", env!("CARGO_PKG_VERSION")),
        }
    }
}

/// Shared-memory Arrow IPC outcome produced by [`DatabricksClient::execute_arrow_shm`].
pub struct ArrowShmOutcome {
    pub shm_name: String,
    pub byte_len: usize,
    pub row_count: usize,
    pub region: Arc<ShmRegion>,
    pub statement_id: Option<String>,
}

/// Crate-private TLS policy and optional mutual-TLS identity for Databricks workspace HTTP clients.
///
/// Intentionally omits [`std::fmt::Debug`] so private key material or identity internals are never formatted.
pub(crate) struct WorkspaceTls {
    identity: Option<reqwest::Identity>,
    client_certs_pem: Option<(Vec<u8>, Vec<u8>)>,
    strict: bool,
}

#[cfg(any(feature = "pyo3", test))]
fn validate_pem_blocks(
    text: &str,
    expected_match: impl Fn(&str) -> bool,
    forbidden_match: impl Fn(&str) -> bool,
    allowed_extra_match: impl Fn(&str) -> bool,
) -> bool {
    let mut found_expected = false;
    let mut in_block = false;
    let mut current_label = "";
    let mut current_is_expected = false;
    let mut body = String::new();

    for raw_line in text.lines() {
        let line = raw_line.trim();
        if line.is_empty() {
            continue;
        }
        if !in_block {
            if let Some(rest) = line.strip_prefix("-----BEGIN ") {
                let Some(label) = rest.strip_suffix("-----").filter(|label| !label.is_empty())
                else {
                    return false;
                };
                if forbidden_match(label) {
                    return false;
                }
                if expected_match(label) {
                    in_block = true;
                    current_label = label;
                    current_is_expected = true;
                    body.clear();
                } else if allowed_extra_match(label) {
                    in_block = true;
                    current_label = label;
                    current_is_expected = false;
                    body.clear();
                } else {
                    return false;
                }
            } else if line.starts_with("-----END ") {
                return false;
            }
        } else if line.starts_with("-----BEGIN ") {
            return false;
        } else if let Some(rest) = line.strip_prefix("-----END ") {
            let Some(label) = rest.strip_suffix("-----") else {
                return false;
            };
            if label != current_label {
                return false;
            }
            let Ok(der) = base64::engine::general_purpose::STANDARD.decode(&body) else {
                return false;
            };
            if current_is_expected {
                if der.len() < 4 || der[0] != 0x30 {
                    return false;
                }
                found_expected = true;
            } else if der.is_empty() || (der[0] != 0x06 && der[0] != 0x30) {
                return false;
            }
            in_block = false;
            current_label = "";
            current_is_expected = false;
            body.clear();
        } else {
            body.push_str(line);
        }
    }

    found_expected && !in_block
}

#[cfg(any(feature = "pyo3", test))]
const INVALID_TLS_IDENTITY_MSG: &str =
    "invalid Databricks client TLS certificate or private key PEM";

impl WorkspaceTls {
    /// Construct the default compatible workspace TLS policy with no client identity.
    #[must_use]
    pub(crate) const fn compatible() -> Self {
        Self {
            identity: None,
            client_certs_pem: None,
            strict: false,
        }
    }

    /// Validate optional PEM client identity material and `tls_profile`.
    #[cfg(any(feature = "pyo3", test))]
    pub(crate) fn from_options(
        client_cert_pem: Option<&[u8]>,
        client_key_pem: Option<&[u8]>,
        tls_profile: &str,
    ) -> Result<Self, DatabricksError> {
        let strict = match tls_profile.trim() {
            "compatible" => false,
            "strict" => true,
            _ => {
                return Err(DatabricksError::InvalidArgument(
                    "tls_profile must be 'compatible' or 'strict'".to_string(),
                ));
            }
        };

        let (identity, client_certs_pem) = match (client_cert_pem, client_key_pem) {
            (None, None) => (None, None),
            (Some(_), None) | (None, Some(_)) => {
                return Err(DatabricksError::InvalidArgument(
                    "client_cert_pem and client_key_pem must both be provided together".to_string(),
                ));
            }
            (Some(cert_pem), Some(key_pem)) => {
                if cert_pem.iter().all(u8::is_ascii_whitespace)
                    || key_pem.iter().all(u8::is_ascii_whitespace)
                {
                    return Err(DatabricksError::InvalidArgument(
                        INVALID_TLS_IDENTITY_MSG.to_string(),
                    ));
                }
                let cert_str = std::str::from_utf8(cert_pem).map_err(|_| {
                    DatabricksError::InvalidArgument(INVALID_TLS_IDENTITY_MSG.to_string())
                })?;
                let key_str = std::str::from_utf8(key_pem).map_err(|_| {
                    DatabricksError::InvalidArgument(INVALID_TLS_IDENTITY_MSG.to_string())
                })?;
                if !validate_pem_blocks(
                    cert_str,
                    |label| label == "CERTIFICATE",
                    |label| label.ends_with("PRIVATE KEY"),
                    |_| false,
                ) || !validate_pem_blocks(
                    key_str,
                    |label| label.ends_with("PRIVATE KEY"),
                    |label| label == "CERTIFICATE",
                    |label| label == "EC PARAMETERS",
                ) {
                    return Err(DatabricksError::InvalidArgument(
                        INVALID_TLS_IDENTITY_MSG.to_string(),
                    ));
                }
                let mut combined = Vec::with_capacity(cert_pem.len() + 1 + key_pem.len());
                combined.extend_from_slice(cert_pem);
                combined.push(b'\n');
                combined.extend_from_slice(key_pem);
                let parsed = reqwest::Identity::from_pem(&combined).map_err(|_| {
                    DatabricksError::InvalidArgument(INVALID_TLS_IDENTITY_MSG.to_string())
                })?;
                (Some(parsed), Some((cert_pem.to_vec(), key_pem.to_vec())))
            }
        };

        Ok(Self {
            identity,
            client_certs_pem,
            strict,
        })
    }

    /// Reject cleartext HTTP when a client TLS identity or `strict` profile is configured.
    pub(crate) fn validate_scheme(&self, url: &Url) -> Result<(), DatabricksError> {
        if (self.identity.is_some() || self.strict) && url.scheme() != "https" {
            return Err(DatabricksError::InvalidArgument(
                "Databricks client TLS identity and strict tls_profile require an https:// workspace URL"
                    .to_string(),
            ));
        }
        Ok(())
    }

    fn build_strict_rustls_options<'a>(
        &'a self,
        ca_pem: Option<&'a [u8]>,
    ) -> vertebra_core::tls::TlsClientConfigOptions<'a> {
        let client_certs =
            self.client_certs_pem
                .as_ref()
                .map(|(cert, key)| vertebra_core::tls::TlsClientCerts {
                    cert_pem: cert.as_slice(),
                    key_pem: key.as_slice(),
                });
        vertebra_core::tls::TlsClientConfigOptions {
            profile: vertebra_core::TlsProfile::Strict,
            ca_pem: ca_pem.filter(|pem| !pem.is_empty()),
            ca_root_mode: vertebra_core::tls::CaRootMode::Extend,
            strict_ca_pem: true,
            extra_der_roots: &[],
            client_certs,
            alpn_protocols: Vec::new(),
        }
    }

    /// Apply workspace TLS policy and optional client identity to a workspace `reqwest::ClientBuilder`.
    pub(crate) fn apply_to_workspace_builder(
        self,
        url: &Url,
        mut builder: reqwest::ClientBuilder,
        ca_pem: Option<&[u8]>,
    ) -> Result<reqwest::ClientBuilder, DatabricksError> {
        self.validate_scheme(url)?;
        if self.strict {
            let options = self.build_strict_rustls_options(ca_pem);
            let tls_config =
                vertebra_core::tls::build_rustls_client_config(&options).map_err(|err| {
                    DatabricksError::InvalidArgument(format!("invalid strict TLS config: {err}"))
                })?;
            builder = builder.tls_backend_preconfigured(tls_config);
        } else {
            builder = add_ca_pem(builder, ca_pem)?;
            if let Some(identity) = self.identity {
                builder = builder.identity(identity);
            }
        }
        Ok(builder)
    }
}

enum Transport {
    Rest(RestStatementClient),
    Thrift(ThriftHttpClient),
}

fn normalize_base_url(raw_host: &str) -> Result<Url, DatabricksError> {
    let trimmed = raw_host.trim();
    if trimmed.is_empty() {
        return Err(DatabricksError::InvalidArgument(
            "Databricks host must not be empty".to_string(),
        ));
    }

    let candidate = if let Some(scheme_sep) = trimmed.find("://") {
        let scheme = &trimmed[..scheme_sep];
        if !scheme.eq_ignore_ascii_case("https") && !scheme.eq_ignore_ascii_case("http") {
            return Err(DatabricksError::InvalidArgument(format!(
                "unsupported Databricks host scheme `{scheme}` (expected https or http)"
            )));
        }
        trimmed.to_string()
    } else {
        format!("https://{trimmed}")
    };

    let url = Url::parse(&candidate).map_err(|err| {
        DatabricksError::InvalidArgument(format!("invalid Databricks host `{trimmed}`: {err}"))
    })?;
    if !matches!(url.scheme(), "https" | "http") {
        return Err(DatabricksError::InvalidArgument(format!(
            "unsupported Databricks host scheme `{}` (expected https or http)",
            url.scheme()
        )));
    }
    if url.host_str().is_none_or(str::is_empty) {
        return Err(DatabricksError::InvalidArgument(format!(
            "Databricks host `{trimmed}` is missing a hostname"
        )));
    }
    Ok(url)
}

/// Unified native Databricks client serving both REST v2.0 SQL warehouses and Thrift clusters.
pub struct DatabricksClient {
    transport: Transport,
    host: String,
    http_path: String,
    warehouse_id: Option<String>,
    closed: AtomicBool,
    active_rest_id: Arc<Mutex<Option<String>>>,
    active_thrift_op: Arc<Mutex<Option<TOperationHandle>>>,
    #[cfg(feature = "pyo3")]
    lease: LeaseSlot,
}

impl DatabricksClient {
    /// Construct a [`DatabricksClient`], routing warehouse paths to REST unless `Thrift` is forced.
    pub fn new(
        config: DatabricksClientConfig,
        token_source: TokenSource,
    ) -> Result<Self, DatabricksError> {
        Self::new_with_tls(config, token_source, WorkspaceTls::compatible())
    }

    /// Construct a [`DatabricksClient`] with an explicit workspace TLS policy and optional mTLS identity.
    pub(crate) fn new_with_tls(
        config: DatabricksClientConfig,
        token_source: TokenSource,
        tls: WorkspaceTls,
    ) -> Result<Self, DatabricksError> {
        vertebra_db::install_rustls_provider();
        let base_url = normalize_base_url(&config.host)?;
        tls.validate_scheme(&base_url)?;
        let target = parse_http_path(
            &config.http_path,
            config.warehouse_id.as_deref(),
            config.protocol,
        )?;

        let (transport, http_path, warehouse_id) = match (target, config.protocol) {
            (
                HttpPathTarget::Warehouse {
                    warehouse_id,
                    http_path,
                },
                ProtocolMode::Auto | ProtocolMode::Rest,
            ) => {
                let _ = format_wait_timeout(config.wait_timeout_secs)?;
                let rest = RestStatementClient::new_with_tls(
                    RestClientConfig {
                        base_url,
                        warehouse_id: warehouse_id.clone(),
                        default_catalog: config.catalog,
                        default_schema: config.schema,
                        default_wait_timeout_secs: config.wait_timeout_secs,
                        default_query_timeout_ms: config.query_timeout_ms,
                        default_disposition: config.disposition,
                        ca_pem: config.ca_pem,
                        user_agent: config.user_agent,
                    },
                    token_source,
                    tls,
                )?;
                (Transport::Rest(rest), http_path, Some(warehouse_id))
            }
            (
                HttpPathTarget::Warehouse {
                    warehouse_id,
                    http_path,
                },
                ProtocolMode::Thrift,
            ) => {
                let endpoint_url = base_url.join(&http_path).map_err(|err| {
                    DatabricksError::InvalidArgument(format!(
                        "invalid Databricks Thrift http_path `{http_path}`: {err}"
                    ))
                })?;
                let thrift = ThriftHttpClient::new_with_tls(
                    ThriftClientConfig {
                        endpoint_url,
                        default_catalog: config.catalog,
                        default_schema: config.schema,
                        default_query_timeout_ms: config.query_timeout_ms,
                        fetch_rows_per_rpc: DEFAULT_THRIFT_FETCH_ROWS,
                        ca_pem: config.ca_pem,
                        user_agent: config.user_agent,
                    },
                    token_source,
                    tls,
                )?;
                (Transport::Thrift(thrift), http_path, Some(warehouse_id))
            }
            (HttpPathTarget::Cluster { http_path, .. }, _)
            | (HttpPathTarget::CustomThrift { http_path }, _) => {
                let endpoint_url = base_url.join(&http_path).map_err(|err| {
                    DatabricksError::InvalidArgument(format!(
                        "invalid Databricks Thrift http_path `{http_path}`: {err}"
                    ))
                })?;
                let thrift = ThriftHttpClient::new_with_tls(
                    ThriftClientConfig {
                        endpoint_url,
                        default_catalog: config.catalog,
                        default_schema: config.schema,
                        default_query_timeout_ms: config.query_timeout_ms,
                        fetch_rows_per_rpc: DEFAULT_THRIFT_FETCH_ROWS,
                        ca_pem: config.ca_pem,
                        user_agent: config.user_agent,
                    },
                    token_source,
                    tls,
                )?;
                (Transport::Thrift(thrift), http_path, None)
            }
        };

        Ok(Self {
            transport,
            host: config.host.trim().to_string(),
            http_path,
            warehouse_id,
            closed: AtomicBool::new(false),
            active_rest_id: Arc::new(Mutex::new(None)),
            active_thrift_op: Arc::new(Mutex::new(None)),
            #[cfg(feature = "pyo3")]
            lease: LeaseSlot::new(),
        })
    }

    /// Return the resolved transport protocol name (`"rest"` or `"thrift"`).
    #[must_use]
    pub fn protocol_name(&self) -> &'static str {
        match self.transport {
            Transport::Rest(_) => "rest",
            Transport::Thrift(_) => "thrift",
        }
    }

    /// Return the configured Databricks host.
    #[must_use]
    pub fn host(&self) -> &str {
        &self.host
    }

    /// Return the normalized Databricks HTTP path.
    #[must_use]
    pub fn http_path(&self) -> &str {
        &self.http_path
    }

    /// Return the resolved SQL warehouse ID, if targeting a warehouse.
    #[must_use]
    pub fn warehouse_id(&self) -> Option<&str> {
        self.warehouse_id.as_deref()
    }

    /// Return `true` after [`Self::close_async`] has been called.
    #[must_use]
    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    /// Return [`DatabricksError::Closed`] when the client has been closed.
    pub fn ensure_open(&self) -> Result<(), DatabricksError> {
        if self.is_closed() {
            Err(DatabricksError::Closed)
        } else {
            Ok(())
        }
    }

    /// Attach a connection-scoped broker [`LeaseGuard`], releasing any previously held lease.
    #[cfg(feature = "pyo3")]
    pub fn attach_lease(&self, py: Python<'_>, guard: LeaseGuard) {
        self.lease.attach(py, guard);
    }

    /// Release any held connection-scoped broker lease outside the internal mutex lock.
    #[cfg(feature = "pyo3")]
    pub fn release_lease(&self, py: Python<'_>) {
        self.lease.release(py);
    }

    /// Return `true` while a broker lease guard is held on this client.
    #[cfg(feature = "pyo3")]
    #[must_use]
    pub fn has_lease(&self) -> bool {
        self.lease.is_held()
    }

    /// Execute one SQL statement through the active transport and decode rows and metadata.
    pub async fn execute_statement(
        &self,
        sql: &str,
        opts: &DatabricksQueryOptions,
    ) -> Result<DatabricksQueryResult, DatabricksError> {
        self.ensure_open()?;
        match &self.transport {
            Transport::Rest(rest) => match rest.execute_raw(sql, opts, &self.active_rest_id).await?
            {
                RestExecutionOutcome::ArrowStreams { metadata, streams } => {
                    let (decoded_schema, rows) = arrow_streams_to_rows(&streams)?;
                    let schema = if !metadata.schema.is_empty() {
                        metadata.schema
                    } else {
                        decoded_schema
                    };
                    let columns = schema.iter().map(|c| c.name.clone()).collect();
                    let num_dml_affected_rows = extract_dml_rowcount(&schema, &rows);
                    let total_rows = if metadata.total_rows > 0 {
                        metadata.total_rows
                    } else {
                        rows.len() as u64
                    };
                    Ok(DatabricksQueryResult {
                        columns,
                        schema,
                        rows,
                        total_rows,
                        total_byte_count: metadata.total_byte_count,
                        truncated: metadata.truncated,
                        statement_id: Some(metadata.statement_id),
                        num_dml_affected_rows,
                        disposition: metadata.disposition,
                        format: metadata.format,
                        compression: metadata.compression,
                    })
                }
                RestExecutionOutcome::InlineRows { metadata, rows } => {
                    let columns = metadata.schema.iter().map(|c| c.name.clone()).collect();
                    let num_dml_affected_rows = extract_dml_rowcount(&metadata.schema, &rows);
                    let total_rows = if metadata.total_rows > 0 {
                        metadata.total_rows
                    } else {
                        rows.len() as u64
                    };
                    Ok(DatabricksQueryResult {
                        columns,
                        schema: metadata.schema,
                        rows,
                        total_rows,
                        total_byte_count: metadata.total_byte_count,
                        truncated: metadata.truncated,
                        statement_id: Some(metadata.statement_id),
                        num_dml_affected_rows,
                        disposition: metadata.disposition,
                        format: metadata.format,
                        compression: metadata.compression,
                    })
                }
            },
            Transport::Thrift(thrift) => {
                match thrift
                    .execute_raw(sql, opts, &self.active_thrift_op)
                    .await?
                {
                    ThriftExecutionOutcome::ArrowStreams {
                        schema,
                        streams,
                        operation_id,
                    } => {
                        let (decoded_schema, rows) = arrow_streams_to_rows(&streams)?;
                        let final_schema = if !schema.is_empty() {
                            schema
                        } else {
                            decoded_schema
                        };
                        let columns = final_schema.iter().map(|c| c.name.clone()).collect();
                        let num_dml_affected_rows = extract_dml_rowcount(&final_schema, &rows);
                        let total_rows = rows.len() as u64;
                        Ok(DatabricksQueryResult {
                            columns,
                            schema: final_schema,
                            rows,
                            total_rows,
                            total_byte_count: None,
                            truncated: false,
                            statement_id: Some(operation_id),
                            num_dml_affected_rows,
                            disposition: "THRIFT".to_string(),
                            format: "ARROW_STREAM".to_string(),
                            compression: None,
                        })
                    }
                    ThriftExecutionOutcome::Rows {
                        schema,
                        rows,
                        operation_id,
                    } => {
                        let columns = schema.iter().map(|c| c.name.clone()).collect();
                        let num_dml_affected_rows = extract_dml_rowcount(&schema, &rows);
                        let total_rows = rows.len() as u64;
                        Ok(DatabricksQueryResult {
                            columns,
                            schema,
                            rows,
                            total_rows,
                            total_byte_count: None,
                            truncated: false,
                            statement_id: Some(operation_id),
                            num_dml_affected_rows,
                            disposition: "THRIFT".to_string(),
                            format: "COLUMNAR".to_string(),
                            compression: None,
                        })
                    }
                }
            }
        }
    }

    /// Execute one SQL statement and stream Arrow batches directly into a `VTBARROW` SHM region,
    /// converting inline or columnar fallback rows via [`write_inline_result_to_shm`].
    pub async fn execute_arrow_shm(
        &self,
        sql: &str,
        opts: &DatabricksQueryOptions,
    ) -> Result<ArrowShmOutcome, DatabricksError> {
        self.ensure_open()?;
        match &self.transport {
            Transport::Rest(rest) => match rest
                .execute_arrow_shm_raw(sql, opts, &self.active_rest_id)
                .await?
            {
                RestArrowShmOutcome::Shm {
                    metadata,
                    shm_name,
                    byte_len,
                    row_count,
                    region,
                } => Ok(ArrowShmOutcome {
                    shm_name,
                    byte_len,
                    row_count,
                    region,
                    statement_id: Some(metadata.statement_id),
                }),
                RestArrowShmOutcome::InlineRows { metadata, rows } => {
                    let (shm_name, byte_len, row_count, region) =
                        write_inline_result_to_shm(&metadata.schema, &rows)?;
                    Ok(ArrowShmOutcome {
                        shm_name,
                        byte_len,
                        row_count,
                        region,
                        statement_id: Some(metadata.statement_id),
                    })
                }
            },
            Transport::Thrift(thrift) => match thrift
                .execute_arrow_shm_raw(sql, opts, &self.active_thrift_op)
                .await?
            {
                ThriftArrowShmOutcome::Shm {
                    shm_name,
                    byte_len,
                    row_count,
                    region,
                    operation_id,
                    ..
                } => Ok(ArrowShmOutcome {
                    shm_name,
                    byte_len,
                    row_count,
                    region,
                    statement_id: Some(operation_id),
                }),
                ThriftArrowShmOutcome::Rows {
                    schema,
                    rows,
                    operation_id,
                } => {
                    let (shm_name, byte_len, row_count, region) =
                        write_inline_result_to_shm(&schema, &rows)?;
                    Ok(ArrowShmOutcome {
                        shm_name,
                        byte_len,
                        row_count,
                        region,
                        statement_id: Some(operation_id),
                    })
                }
            },
        }
    }

    /// Cancel an explicitly specified REST `statement_id`, or the currently executing REST
    /// statement / Thrift operation; no-op when idle.
    pub async fn cancel_active(&self, statement_id: Option<&str>) -> Result<(), DatabricksError> {
        match &self.transport {
            Transport::Rest(rest) => {
                let target_id = statement_id
                    .map(str::trim)
                    .filter(|s| !s.is_empty())
                    .map(str::to_string)
                    .or_else(|| {
                        self.active_rest_id
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner)
                            .clone()
                    });
                if let Some(id) = target_id {
                    rest.cancel(&id).await?;
                }
                Ok(())
            }
            Transport::Thrift(thrift) => {
                let active = self
                    .active_thrift_op
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .clone();
                if let Some(op) = active {
                    thrift.cancel_operation(&op).await?;
                }
                Ok(())
            }
        }
    }

    /// Mark the client closed and close any open Thrift session once; idempotent.
    pub async fn close_async(&self) -> Result<(), DatabricksError> {
        if self.closed.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        match &self.transport {
            Transport::Rest(_) => Ok(()),
            Transport::Thrift(thrift) => thrift.close_session().await,
        }
    }
}

#[cfg(test)]
mod tests {
    #[cfg(feature = "pyo3")]
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[cfg(feature = "pyo3")]
    use pyo3::types::{PyCFunction, PyTuple};

    use super::*;

    fn test_token() -> TokenSource {
        TokenSource::from_static("test-token-placeholder".to_string()).expect("token")
    }

    #[cfg(feature = "pyo3")]
    fn counting_callable(py: Python<'_>, counter: Arc<AtomicUsize>) -> Py<PyAny> {
        PyCFunction::new_closure(py, None, None, move |_args: &Bound<'_, PyTuple>, _| {
            counter.fetch_add(1, Ordering::SeqCst);
            Ok::<(), PyErr>(())
        })
        .expect("counting callable")
        .into_any()
        .unbind()
    }

    #[test]
    fn routes_warehouse_and_cluster_paths_and_rejects_invalid_hosts() {
        let rest_client = DatabricksClient::new(
            DatabricksClientConfig {
                host: "adb-12345.azuredatabricks.net".into(),
                http_path: "/sql/1.0/endpoints/abc".into(),
                protocol: ProtocolMode::Auto,
                ..Default::default()
            },
            test_token(),
        )
        .expect("rest warehouse client");
        assert_eq!(rest_client.protocol_name(), "rest");
        assert_eq!(rest_client.warehouse_id(), Some("abc"));
        assert_eq!(rest_client.http_path(), "/sql/1.0/endpoints/abc");

        let thrift_wh = DatabricksClient::new(
            DatabricksClientConfig {
                host: "adb-12345.azuredatabricks.net".into(),
                http_path: "/sql/1.0/endpoints/abc".into(),
                protocol: ProtocolMode::Thrift,
                ..Default::default()
            },
            test_token(),
        )
        .expect("thrift warehouse client");
        assert_eq!(thrift_wh.protocol_name(), "thrift");
        assert_eq!(thrift_wh.warehouse_id(), Some("abc"));

        let cluster_auto = DatabricksClient::new(
            DatabricksClientConfig {
                host: "https://adb-12345.azuredatabricks.net".into(),
                http_path: "/sql/protocolv1/o/10/c-1".into(),
                protocol: ProtocolMode::Auto,
                ..Default::default()
            },
            test_token(),
        )
        .expect("cluster auto client");
        assert_eq!(cluster_auto.protocol_name(), "thrift");
        assert_eq!(cluster_auto.warehouse_id(), None);

        assert!(matches!(
            DatabricksClient::new(
                DatabricksClientConfig {
                    host: "https://adb-12345.azuredatabricks.net".into(),
                    http_path: "/sql/protocolv1/o/10/c-1".into(),
                    protocol: ProtocolMode::Rest,
                    ..Default::default()
                },
                test_token(),
            ),
            Err(DatabricksError::InvalidArgument(_))
        ));

        assert!(matches!(
            DatabricksClient::new(
                DatabricksClientConfig {
                    host: "   ".into(),
                    http_path: "/sql/1.0/endpoints/abc".into(),
                    ..Default::default()
                },
                test_token(),
            ),
            Err(DatabricksError::InvalidArgument(_))
        ));

        assert!(matches!(
            DatabricksClient::new(
                DatabricksClientConfig {
                    host: "ftp://example.com".into(),
                    http_path: "/sql/1.0/endpoints/abc".into(),
                    ..Default::default()
                },
                test_token(),
            ),
            Err(DatabricksError::InvalidArgument(_))
        ));
    }

    #[tokio::test]
    async fn close_async_is_idempotent_and_ensure_open_returns_closed() {
        let client = DatabricksClient::new(
            DatabricksClientConfig {
                host: "http://127.0.0.1:9".into(),
                http_path: "/sql/1.0/endpoints/abc".into(),
                ..Default::default()
            },
            test_token(),
        )
        .expect("client");
        assert!(!client.is_closed());
        assert!(client.ensure_open().is_ok());

        client.close_async().await.expect("first close");
        assert!(client.is_closed());
        assert!(matches!(client.ensure_open(), Err(DatabricksError::Closed)));
        assert!(matches!(
            client
                .execute_statement("SELECT 1", &DatabricksQueryOptions::default())
                .await,
            Err(DatabricksError::Closed)
        ));
        client.close_async().await.expect("second close idempotent");
    }

    #[cfg(feature = "pyo3")]
    #[test]
    fn attach_lease_delegates_to_lease_slot_on_replace_release_and_drop() {
        Python::initialize();
        let first_calls = Arc::new(AtomicUsize::new(0));
        let second_calls = Arc::new(AtomicUsize::new(0));
        let third_calls = Arc::new(AtomicUsize::new(0));

        Python::attach(|py| {
            let client = DatabricksClient::new(
                DatabricksClientConfig {
                    host: "http://127.0.0.1:9".into(),
                    http_path: "/sql/1.0/endpoints/abc".into(),
                    ..Default::default()
                },
                test_token(),
            )
            .expect("client");
            assert!(!client.has_lease());

            client.attach_lease(
                py,
                LeaseGuard::new(counting_callable(py, Arc::clone(&first_calls))),
            );
            assert!(client.has_lease());
            assert_eq!(first_calls.load(Ordering::SeqCst), 0);

            client.attach_lease(
                py,
                LeaseGuard::new(counting_callable(py, Arc::clone(&second_calls))),
            );
            assert_eq!(first_calls.load(Ordering::SeqCst), 1);
            assert_eq!(second_calls.load(Ordering::SeqCst), 0);

            client.release_lease(py);
            assert!(!client.has_lease());
            assert_eq!(second_calls.load(Ordering::SeqCst), 1);

            client.attach_lease(
                py,
                LeaseGuard::new(counting_callable(py, Arc::clone(&third_calls))),
            );
            assert!(client.has_lease());
            drop(client);
        });

        assert_eq!(first_calls.load(Ordering::SeqCst), 1);
        assert_eq!(second_calls.load(Ordering::SeqCst), 1);
        assert_eq!(third_calls.load(Ordering::SeqCst), 1);
    }

    const TEST_CLIENT_CERT_PEM: &str = "\
-----BEGIN CERTIFICATE-----
MIIBijCCATCgAwIBAgIUOZSID7EJ4YYxP+sl7pMytvEKtwgwCgYIKoZIzj0EAwIw
GTEXMBUGA1UEAwwOVmVydGVicmFUZXN0Q0EwHhcNMjYxMTE2MDAwNjMzWhcNMzYx
MTEzMDAwNjMzWjAYMRYwFAYDVQQDDA12YWxrZXktY2xpZW50MFkwEwYHKoZIzj0C
AQYIKoZIzj0DAQcDQgAEEWAyo9G7sDShUCQCJNfPTbuL/OR5GK6nzKuUSnjxHo0U
iixK62vyZS/UUuHUIma9r1Enp0/0Qou55w/ywyzyjKNXMFUwEwYDVR0lBAwwCgYI
KwYBBQUHAwIwHQYDVR0OBBYEFKfZNLKoj2etsfKEyGgZrLgJ5Sb6MB8GA1UdIwQY
MBaAFE/5PGb3XuMB525fAQpgPC55zINQMAoGCCqGSM49BAMCA0gAMEUCIQDUAxW2
CSFh4v6M3n0IcAR56j6xLLucG0l402VcT7knowIgca1JzunLHdThxgR66IS7VAzF
bBOwQDAiOlWHme1U1Mg=
-----END CERTIFICATE-----";

    const TEST_CLIENT_KEY_PEM: &str = "\
-----BEGIN EC PRIVATE KEY-----
MHcCAQEEID8GDPODELUEH3eKIepeFdWmnHV4OqDuzPw+b2laafB2oAoGCCqGSM49
AwEHoUQDQgAEEWAyo9G7sDShUCQCJNfPTbuL/OR5GK6nzKuUSnjxHo0UiixK62vy
ZS/UUuHUIma9r1Enp0/0Qou55w/ywyzyjA==
-----END EC PRIVATE KEY-----";

    #[test]
    fn workspace_tls_validates_pem_pairs_swapped_inputs_and_https_scheme() {
        let cert = TEST_CLIENT_CERT_PEM.as_bytes();
        let key = TEST_CLIENT_KEY_PEM.as_bytes();

        assert!(WorkspaceTls::from_options(None, None, "compatible").is_ok());
        assert!(WorkspaceTls::from_options(None, None, "strict").is_ok());
        assert!(WorkspaceTls::from_options(Some(cert), Some(key), "compatible").is_ok());
        assert!(WorkspaceTls::from_options(Some(cert), Some(key), "strict").is_ok());

        let cert_with_bag = format!(
            "Bag Attributes\n    friendlyName: client-cert\n    localKeyID: 01 02\nsubject=CN = valkey-client\nissuer=CN = VertebraTestCA\n{TEST_CLIENT_CERT_PEM}\n"
        );
        let key_with_ec_params = format!(
            "Bag Attributes\n    friendlyName: client-key\n-----BEGIN EC PARAMETERS-----\nBggqhkjOPQMBBw==\n-----END EC PARAMETERS-----\n{TEST_CLIENT_KEY_PEM}\n"
        );
        assert!(
            WorkspaceTls::from_options(
                Some(cert_with_bag.as_bytes()),
                Some(key_with_ec_params.as_bytes()),
                "compatible",
            )
            .is_ok()
        );
        assert!(
            WorkspaceTls::from_options(
                Some(cert_with_bag.as_bytes()),
                Some(key_with_ec_params.as_bytes()),
                "strict",
            )
            .is_ok()
        );

        let ec_params_only =
            "-----BEGIN EC PARAMETERS-----\nBggqhkjOPQMBBw==\n-----END EC PARAMETERS-----\n";
        let cert_with_ec_params = format!("{ec_params_only}{TEST_CLIENT_CERT_PEM}\n");
        let unterminated_cert = TEST_CLIENT_CERT_PEM
            .strip_suffix("-----END CERTIFICATE-----")
            .expect("cert suffix");
        let cert_plus_key_in_key = format!("{TEST_CLIENT_CERT_PEM}\n{TEST_CLIENT_KEY_PEM}\n");
        let key_plus_cert_in_cert = format!("{TEST_CLIENT_KEY_PEM}\n{TEST_CLIENT_CERT_PEM}\n");

        for (c, k, profile) in [
            (Some(cert), None, "compatible"),
            (None, Some(key), "compatible"),
            (Some(b"   ".as_slice()), Some(key), "compatible"),
            (Some(cert), Some(b"   ".as_slice()), "compatible"),
            (Some(key), Some(cert), "compatible"),
            (Some(b"not a pem".as_slice()), Some(key), "compatible"),
            (Some(cert), Some(ec_params_only.as_bytes()), "compatible"),
            (
                Some(cert_with_ec_params.as_bytes()),
                Some(key),
                "compatible",
            ),
            (Some(unterminated_cert.as_bytes()), Some(key), "compatible"),
            (
                Some(cert),
                Some(cert_plus_key_in_key.as_bytes()),
                "compatible",
            ),
            (
                Some(key_plus_cert_in_cert.as_bytes()),
                Some(key),
                "compatible",
            ),
            (
                Some(b"-----BEGIN CERTIFICATE-----\n-----END CERTIFICATE-----".as_slice()),
                Some(key),
                "compatible",
            ),
            (
                Some(b"-----BEGIN CERTIFICATE-----\nbad\n-----END CERTIFICATE-----".as_slice()),
                Some(b"-----BEGIN PRIVATE KEY-----\nbad\n-----END PRIVATE KEY-----".as_slice()),
                "compatible",
            ),
            (None, None, "legacy"),
            (None, None, ""),
        ] {
            let err = WorkspaceTls::from_options(c, k, profile)
                .err()
                .expect("invalid TLS options must fail");
            assert!(matches!(err, DatabricksError::InvalidArgument(_)));
            let msg = err.to_string();
            assert!(!msg.contains("BEGIN CERTIFICATE"));
            assert!(!msg.contains("PRIVATE KEY"));
            assert!(!msg.contains("MHcCAQEE"));
        }

        let http_cfg = DatabricksClientConfig {
            host: "http://127.0.0.1:9".into(),
            http_path: "/sql/1.0/warehouses/wh-1".into(),
            ..Default::default()
        };
        let strict_tls = WorkspaceTls::from_options(None, None, "strict").unwrap();
        let strict_http_err =
            DatabricksClient::new_with_tls(http_cfg.clone(), test_token(), strict_tls)
                .err()
                .expect("strict profile on http:// must fail");
        assert!(matches!(
            strict_http_err,
            DatabricksError::InvalidArgument(_)
        ));

        let mtls = WorkspaceTls::from_options(Some(cert), Some(key), "compatible").unwrap();
        let mtls_http_err = DatabricksClient::new_with_tls(http_cfg, test_token(), mtls)
            .err()
            .expect("mTLS identity on http:// must fail");
        assert!(matches!(mtls_http_err, DatabricksError::InvalidArgument(_)));

        for protocol in [ProtocolMode::Rest, ProtocolMode::Thrift] {
            let tls = WorkspaceTls::from_options(Some(cert), Some(key), "strict").unwrap();
            let client = DatabricksClient::new_with_tls(
                DatabricksClientConfig {
                    host: "https://adb-12345.azuredatabricks.net".into(),
                    http_path: "/sql/1.0/warehouses/wh-1".into(),
                    protocol,
                    ..Default::default()
                },
                test_token(),
                tls,
            )
            .expect("https mTLS strict client should build");
            assert_eq!(
                client.protocol_name(),
                if protocol == ProtocolMode::Rest {
                    "rest"
                } else {
                    "thrift"
                }
            );
        }
    }

    #[test]
    fn workspace_tls_strict_configures_pq_groups_and_tls13() {
        let cert = TEST_CLIENT_CERT_PEM.as_bytes();
        let key = TEST_CLIENT_KEY_PEM.as_bytes();
        let tls = WorkspaceTls::from_options(Some(cert), Some(key), "strict").unwrap();
        let options = tls.build_strict_rustls_options(None);
        let versions: Vec<String> = options
            .profile
            .protocol_versions()
            .iter()
            .map(|v| format!("{:?}", v.version))
            .collect();
        assert_eq!(versions, vec!["TLSv1_3"]);

        let cfg = vertebra_core::tls::build_rustls_client_config(&options)
            .expect("strict rustls config builds");
        let groups: Vec<String> = cfg
            .crypto_provider()
            .kx_groups
            .iter()
            .map(|g| format!("{:?}", g.name()))
            .collect();
        assert_eq!(
            groups,
            vec!["X25519MLKEM768", "secp384r1MLKEM1024", "secp384r1"]
        );
    }
}
