//! Unified `DatabricksClient` routing SQL warehouses to REST v2.0 and clusters to Thrift over HTTP.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use pyo3::prelude::*;
use url::Url;
use vertebra_core::shm::ShmRegion;
use vertebra_db::{LeaseGuard, LeaseSlot};

use crate::arrow_rows::{arrow_streams_to_rows, write_inline_result_to_shm};
use crate::codec::{
    DatabricksQueryOptions, DatabricksQueryResult, HttpPathTarget, ProtocolMode, ResultDisposition,
    parse_http_path,
};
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
    lease: LeaseSlot,
}

impl DatabricksClient {
    /// Construct a [`DatabricksClient`], routing warehouse paths to REST unless `Thrift` is forced.
    pub fn new(
        config: DatabricksClientConfig,
        token_source: TokenSource,
    ) -> Result<Self, DatabricksError> {
        vertebra_db::install_rustls_provider();
        let base_url = normalize_base_url(&config.host)?;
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
                let rest = RestStatementClient::new(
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
                let thrift = ThriftHttpClient::new(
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
                let thrift = ThriftHttpClient::new(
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
    pub fn attach_lease(&self, py: Python<'_>, guard: LeaseGuard) {
        self.lease.attach(py, guard);
    }

    /// Release any held connection-scoped broker lease outside the internal mutex lock.
    pub fn release_lease(&self, py: Python<'_>) {
        self.lease.release(py);
    }

    /// Return `true` while a broker lease guard is held on this client.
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
    use std::sync::atomic::{AtomicUsize, Ordering};

    use pyo3::types::{PyCFunction, PyTuple};

    use super::*;

    fn test_token() -> TokenSource {
        TokenSource::from_static("test-token-placeholder".to_string()).expect("token")
    }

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
}
