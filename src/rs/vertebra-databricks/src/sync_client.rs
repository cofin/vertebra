//! Synchronous PyO3 client (`SyncDatabricksClient`) and shared client construction helpers.

use std::sync::Arc;

use pyo3::exceptions::PyTypeError;
use pyo3::prelude::*;
use pyo3::types::{PyList, PyString, PyTuple};
use vertebra_db::LeaseGuard;
use vertebra_db::py_async::{
    WireResult, construct_py_arrow_cursor, raw_status, run_sync_with_completion_queue,
};
use vertebra_db::py_bytes::{copy_bytes_like, copy_contiguous_buffer};
use vertebra_db::wire_encode::{
    RowWireEncoder, WireCell, WireCellSink, WireQuery, encode_wire_result, extract_raw_json_value,
    write_json_cell,
};

use crate::client::{DatabricksClient, DatabricksClientConfig, WorkspaceTls};
use crate::codec::{
    DatabricksCellValue, DatabricksQueryOptions, DatabricksQueryResult, ProtocolMode,
    ResultDisposition, parse_parameters_json,
};
use crate::cursor::{
    SyncDatabricksCursor, cell_to_py, query_result_to_py, rows_to_dicts, rows_to_tuples,
};
use crate::errors::{DatabricksError, databricks_error_to_py};
use crate::token::TokenSource;

/// Shared constructor inputs parsed by both `SyncDatabricksClient` and `AsyncDatabricksClient`.
pub(crate) struct ClientArgs<'py> {
    pub(crate) host: String,
    pub(crate) http_path: String,
    pub(crate) token: Option<String>,
    pub(crate) token_provider: Option<&'py Bound<'py, PyAny>>,
    pub(crate) warehouse_id: Option<String>,
    pub(crate) catalog: Option<String>,
    pub(crate) schema: Option<String>,
    pub(crate) protocol: String,
    pub(crate) wait_timeout_secs: u64,
    pub(crate) query_timeout_ms: Option<u64>,
    pub(crate) disposition: String,
    pub(crate) ca_pem: Option<&'py Bound<'py, PyAny>>,
    pub(crate) user_agent: Option<String>,
    pub(crate) client_cert_pem: Option<&'py Bound<'py, PyAny>>,
    pub(crate) client_key_pem: Option<&'py Bound<'py, PyAny>>,
    pub(crate) tls_profile: String,
}

/// Extract an optional PEM value accepted as `bytes`, `str` (UTF-8), `bytearray`, or contiguous buffer.
pub(crate) fn extract_optional_pem_bytes(
    obj: Option<&Bound<'_, PyAny>>,
    field_name: &str,
) -> PyResult<Option<Vec<u8>>> {
    let Some(val) = obj else {
        return Ok(None);
    };
    if val.is_none() {
        return Ok(None);
    }
    if let Ok(text) = val.cast::<PyString>() {
        return Ok(Some(text.to_str()?.as_bytes().to_vec()));
    }
    if let Some(bytes) = copy_bytes_like(val) {
        return Ok(Some(bytes));
    }
    if let Some(bytes) = copy_contiguous_buffer(val)? {
        return Ok(Some(bytes));
    }
    Err(PyTypeError::new_err(format!(
        "{field_name} must be bytes, str, or None, not '{}'",
        val.get_type().name()?
    )))
}

/// Extract an optional bytes-like object (`bytes`, `bytearray`, or C-contiguous buffer).
pub(crate) fn extract_optional_bytes(obj: Option<&Bound<'_, PyAny>>) -> PyResult<Option<Vec<u8>>> {
    let Some(val) = obj else {
        return Ok(None);
    };
    if val.is_none() {
        return Ok(None);
    }
    if let Some(bytes) = copy_bytes_like(val) {
        return Ok(Some(bytes));
    }
    if let Some(bytes) = copy_contiguous_buffer(val)? {
        return Ok(Some(bytes));
    }
    Err(PyTypeError::new_err(format!(
        "ca_pem must be a bytes-like object, not '{}'",
        val.get_type().name()?
    )))
}

/// Validate client constructor arguments and build a native [`DatabricksClient`].
pub(crate) fn build_client(
    py: Python<'_>,
    args: ClientArgs<'_>,
) -> PyResult<Arc<DatabricksClient>> {
    let token_provider = args.token_provider.filter(|obj| !obj.is_none());
    let token_source = match (args.token, token_provider) {
        (Some(_), Some(_)) => {
            return Err(databricks_error_to_py(
                py,
                DatabricksError::InvalidArgument(
                    "supply exactly one of `token` or `token_provider`, not both".to_string(),
                ),
            ));
        }
        (None, None) => {
            return Err(databricks_error_to_py(
                py,
                DatabricksError::InvalidArgument(
                    "either `token` or `token_provider` is required".to_string(),
                ),
            ));
        }
        (Some(tok), None) => {
            TokenSource::from_static(tok).map_err(|e| databricks_error_to_py(py, e))?
        }
        (None, Some(provider)) => {
            if !provider.is_callable() {
                return Err(PyTypeError::new_err("token_provider must be callable"));
            }
            TokenSource::from_py_callback(provider.clone().unbind())
        }
    };

    let protocol =
        ProtocolMode::parse(&args.protocol).map_err(|e| databricks_error_to_py(py, e))?;
    let disposition =
        ResultDisposition::parse(&args.disposition).map_err(|e| databricks_error_to_py(py, e))?;
    let ca_pem = extract_optional_bytes(args.ca_pem)?;
    let client_cert_pem = extract_optional_pem_bytes(args.client_cert_pem, "client_cert_pem")?;
    let client_key_pem = extract_optional_pem_bytes(args.client_key_pem, "client_key_pem")?;
    let tls_profile = args.tls_profile;
    let default_cfg = DatabricksClientConfig::default();
    let user_agent = args
        .user_agent
        .filter(|s| !s.trim().is_empty())
        .unwrap_or(default_cfg.user_agent);

    let cfg = DatabricksClientConfig {
        host: args.host,
        http_path: args.http_path,
        warehouse_id: args.warehouse_id.filter(|s| !s.trim().is_empty()),
        catalog: args.catalog.filter(|s| !s.trim().is_empty()),
        schema: args.schema.filter(|s| !s.trim().is_empty()),
        protocol,
        wait_timeout_secs: args.wait_timeout_secs,
        query_timeout_ms: args.query_timeout_ms,
        disposition,
        ca_pem,
        user_agent,
    };

    let client = py
        .detach(move || {
            let tls = WorkspaceTls::from_options(
                client_cert_pem.as_deref(),
                client_key_pem.as_deref(),
                &tls_profile,
            )?;
            DatabricksClient::new_with_tls(cfg, token_source, tls)
        })
        .map_err(|e| databricks_error_to_py(py, e))?;
    Ok(Arc::new(client))
}

/// Build per-statement [`DatabricksQueryOptions`] from Python keyword arguments.
#[allow(
    clippy::too_many_arguments,
    reason = "maps all documented query keyword arguments into DatabricksQueryOptions"
)]
pub(crate) fn build_query_options(
    py: Python<'_>,
    parameters_json: Option<&str>,
    catalog: Option<String>,
    schema: Option<String>,
    wait_timeout_secs: Option<u64>,
    query_timeout_ms: Option<u64>,
    disposition: Option<&str>,
    byte_limit: Option<u64>,
    row_limit: Option<u64>,
) -> PyResult<DatabricksQueryOptions> {
    let parameters = match parameters_json {
        Some(raw) => parse_parameters_json(raw).map_err(|e| databricks_error_to_py(py, e))?,
        None => Vec::new(),
    };
    let parsed_disposition = disposition
        .map(ResultDisposition::parse)
        .transpose()
        .map_err(|e| databricks_error_to_py(py, e))?;
    Ok(DatabricksQueryOptions {
        catalog: catalog.filter(|s| !s.trim().is_empty()),
        schema: schema.filter(|s| !s.trim().is_empty()),
        wait_timeout_secs,
        query_timeout_ms,
        disposition: parsed_disposition,
        byte_limit,
        row_limit,
        parameters,
    })
}

/// Build default cursor options and validate the optional `param_encoder` callable.
pub(crate) fn build_cursor_options(
    py: Python<'_>,
    catalog: Option<String>,
    schema: Option<String>,
    wait_timeout_secs: Option<u64>,
    query_timeout_ms: Option<u64>,
    disposition: Option<&str>,
    param_encoder: Option<&Bound<'_, PyAny>>,
) -> PyResult<(DatabricksQueryOptions, Option<Py<PyAny>>)> {
    let parsed_disposition = disposition
        .map(ResultDisposition::parse)
        .transpose()
        .map_err(|e| databricks_error_to_py(py, e))?;
    let encoder = match param_encoder.filter(|obj| !obj.is_none()) {
        Some(obj) => {
            if !obj.is_callable() {
                return Err(PyTypeError::new_err("param_encoder must be callable"));
            }
            Some(obj.clone().unbind())
        }
        None => None,
    };
    let opts = DatabricksQueryOptions {
        catalog: catalog.filter(|s| !s.trim().is_empty()),
        schema: schema.filter(|s| !s.trim().is_empty()),
        wait_timeout_secs,
        query_timeout_ms,
        disposition: parsed_disposition,
        byte_limit: None,
        row_limit: None,
        parameters: Vec::new(),
    };
    Ok((opts, encoder))
}

/// Validate and attach a Python broker lease release callable onto `client`.
pub(crate) fn attach_client_lease(
    py: Python<'_>,
    client: &DatabricksClient,
    release: &Bound<'_, PyAny>,
) -> PyResult<()> {
    if !release.is_callable() {
        return Err(PyTypeError::new_err(
            "lease release callback must be callable",
        ));
    }
    client.attach_lease(py, LeaseGuard::new(release.clone().unbind()));
    Ok(())
}

/// Extract the first column of the first row from `result`, or `None` when empty.
pub(crate) fn extract_first_value(
    py: Python<'_>,
    result: &DatabricksQueryResult,
) -> PyResult<Py<PyAny>> {
    match result.rows.first().and_then(|row| row.first()) {
        Some(cell) => cell_to_py(py, cell),
        None => Ok(py.None()),
    }
}

/// Format a DML execution result as `(num_dml_affected_rows or 0, None)`.
pub(crate) fn extract_dml_outcome(
    py: Python<'_>,
    result: &DatabricksQueryResult,
) -> PyResult<Py<PyAny>> {
    let affected = result.num_dml_affected_rows.unwrap_or(0);
    Ok(PyTuple::new(
        py,
        [affected.into_pyobject(py)?.into_any().unbind(), py.None()],
    )?
    .into_any()
    .unbind())
}

/// Synchronous pure-Rust Databricks SQL client over REST v2.0 and HiveServer2 Thrift.
#[pyclass(
    name = "SyncDatabricksClient",
    frozen,
    immutable_type,
    module = "vertebra.db.adapters.databricks._native"
)]
pub struct SyncDatabricksClient {
    inner: Arc<DatabricksClient>,
}

struct DatabricksResultWireEncoder<'a> {
    result: &'a DatabricksQueryResult,
}

impl RowWireEncoder for DatabricksResultWireEncoder<'_> {
    fn column_names(&self) -> &[String] {
        &self.result.columns
    }

    fn row_count(&self) -> usize {
        self.result.rows.len()
    }

    fn encode_row(&self, row_idx: usize, sink: &mut dyn WireCellSink) -> Result<(), String> {
        for (idx, cell) in self.result.rows[row_idx].iter().enumerate() {
            emit_databricks_cell(cell, |wc| sink.write_cell(idx, wc))?;
        }
        Ok(())
    }
}

fn emit_databricks_cell(
    cell: &DatabricksCellValue,
    write: impl FnOnce(WireCell<'_>) -> Result<(), String>,
) -> Result<(), String> {
    let wc = match cell {
        DatabricksCellValue::Null => WireCell::Null,
        DatabricksCellValue::Bool(b) => WireCell::Bool(*b),
        DatabricksCellValue::Int64(v) => WireCell::I64(*v),
        DatabricksCellValue::Float64(v) => WireCell::F64(*v),
        DatabricksCellValue::String(s) => WireCell::Str(s),
        DatabricksCellValue::Bytes(b) => WireCell::Bytes(b),
        DatabricksCellValue::Json(s) => WireCell::JsonText(s.as_bytes()),
    };
    write(wc)
}

fn extract_databricks_raw_json_value(
    result: &DatabricksQueryResult,
) -> Result<Option<Vec<u8>>, String> {
    extract_raw_json_value(
        result.columns.len(),
        &result.rows,
        |row| row.first(),
        |cell| match cell {
            DatabricksCellValue::Json(s) | DatabricksCellValue::String(s) => Some(s.as_str()),
            _ => None,
        },
        |other, out| emit_databricks_cell(other, |c| write_json_cell(out, c)),
    )
}

pub(crate) fn encode_databricks_wire(
    result: &DatabricksQueryResult,
    query: WireQuery,
) -> WireResult {
    let row_count = if result.columns.is_empty() {
        result
            .num_dml_affected_rows
            .map(|n| n.max(0) as u64)
            .unwrap_or(result.total_rows)
    } else {
        result.rows.len() as u64
    };
    let encoder = DatabricksResultWireEncoder { result };
    encode_wire_result(&encoder, row_count, query, || {
        extract_databricks_raw_json_value(result)
    })
}

macro_rules! impl_databricks_client_pymethods {
    (
        $client:ident,
        cursor = $cursor:ident,
        any_ret = $any_ret:ty,
        list_ret = $list_ret:ty,
        unit_ret = $unit_ret:ty
    ) => {
        #[pymethods]
        impl $client {
            #[new]
            #[pyo3(signature = (
                host,
                http_path="",
                *,
                token=None,
                token_provider=None,
                warehouse_id=None,
                catalog=None,
                schema=None,
                protocol="auto",
                wait_timeout_secs=30,
                query_timeout_ms=None,
                disposition="external_links",
                ca_pem=None,
                user_agent=None,
                client_cert_pem=None,
                client_key_pem=None,
                tls_profile="compatible"
            ))]
            #[allow(
                clippy::too_many_arguments,
                reason = "matches the documented Databricks client constructor in _native.pyi"
            )]
            fn new(
                py: Python<'_>,
                host: String,
                http_path: &str,
                token: Option<String>,
                token_provider: Option<&Bound<'_, PyAny>>,
                warehouse_id: Option<String>,
                catalog: Option<String>,
                schema: Option<String>,
                protocol: &str,
                wait_timeout_secs: u64,
                query_timeout_ms: Option<u64>,
                disposition: &str,
                ca_pem: Option<&Bound<'_, PyAny>>,
                user_agent: Option<String>,
                client_cert_pem: Option<&Bound<'_, PyAny>>,
                client_key_pem: Option<&Bound<'_, PyAny>>,
                tls_profile: &str,
            ) -> PyResult<Self> {
                let inner = $crate::sync_client::build_client(
                    py,
                    $crate::sync_client::ClientArgs {
                        host,
                        http_path: http_path.to_string(),
                        token,
                        token_provider,
                        warehouse_id,
                        catalog,
                        schema,
                        protocol: protocol.to_string(),
                        wait_timeout_secs,
                        query_timeout_ms,
                        disposition: disposition.to_string(),
                        ca_pem,
                        user_agent,
                        client_cert_pem,
                        client_key_pem,
                        tls_profile: tls_profile.to_string(),
                    },
                )?;
                Ok(Self { inner })
            }

            #[getter]
            fn host(&self) -> &str {
                self.inner.host()
            }

            #[getter]
            fn http_path(&self) -> &str {
                self.inner.http_path()
            }

            #[getter]
            fn warehouse_id(&self) -> Option<&str> {
                self.inner.warehouse_id()
            }

            #[getter]
            fn protocol(&self) -> &'static str {
                self.inner.protocol_name()
            }

            #[getter]
            fn closed(&self) -> bool {
                self.inner.is_closed()
            }

            #[pyo3(signature = (
                sql,
                *,
                parameters_json=None,
                catalog=None,
                schema=None,
                wait_timeout_secs=None,
                query_timeout_ms=None,
                disposition=None,
                byte_limit=None,
                row_limit=None
            ))]
            #[allow(
                clippy::too_many_arguments,
                reason = "matches the documented Databricks client query signature in _native.pyi"
            )]
            fn query(
                &self,
                py: Python<'_>,
                sql: String,
                parameters_json: Option<&str>,
                catalog: Option<String>,
                schema: Option<String>,
                wait_timeout_secs: Option<u64>,
                query_timeout_ms: Option<u64>,
                disposition: Option<&str>,
                byte_limit: Option<u64>,
                row_limit: Option<u64>,
            ) -> PyResult<$any_ret> {
                self.inner
                    .ensure_open()
                    .map_err(|e| $crate::errors::databricks_error_to_py(py, e))?;
                let opts = $crate::sync_client::build_query_options(
                    py,
                    parameters_json,
                    catalog,
                    schema,
                    wait_timeout_secs,
                    query_timeout_ms,
                    disposition,
                    byte_limit,
                    row_limit,
                )?;
                self.run_query(py, sql, opts)
            }

            #[pyo3(signature = (
                sql,
                *,
                parameters_json=None,
                catalog=None,
                schema=None,
                wait_timeout_secs=None,
                query_timeout_ms=None,
                disposition=None,
                byte_limit=None,
                row_limit=None
            ))]
            #[allow(
                clippy::too_many_arguments,
                reason = "matches the documented Databricks client query_arrow signature in _native.pyi"
            )]
            fn query_arrow(
                &self,
                py: Python<'_>,
                sql: String,
                parameters_json: Option<&str>,
                catalog: Option<String>,
                schema: Option<String>,
                wait_timeout_secs: Option<u64>,
                query_timeout_ms: Option<u64>,
                disposition: Option<&str>,
                byte_limit: Option<u64>,
                row_limit: Option<u64>,
            ) -> PyResult<$any_ret> {
                self.inner
                    .ensure_open()
                    .map_err(|e| $crate::errors::databricks_error_to_py(py, e))?;
                let opts = $crate::sync_client::build_query_options(
                    py,
                    parameters_json,
                    catalog,
                    schema,
                    wait_timeout_secs,
                    query_timeout_ms,
                    disposition,
                    byte_limit,
                    row_limit,
                )?;
                self.run_query_arrow(py, sql, opts)
            }

            #[pyo3(signature = (
                sql,
                *,
                parameters_json=None,
                catalog=None,
                schema=None,
                query_timeout_ms=None
            ))]
            fn fetch_rows(
                &self,
                py: Python<'_>,
                sql: String,
                parameters_json: Option<&str>,
                catalog: Option<String>,
                schema: Option<String>,
                query_timeout_ms: Option<u64>,
            ) -> PyResult<$list_ret> {
                self.inner
                    .ensure_open()
                    .map_err(|e| $crate::errors::databricks_error_to_py(py, e))?;
                let opts = $crate::sync_client::build_query_options(
                    py,
                    parameters_json,
                    catalog,
                    schema,
                    None,
                    query_timeout_ms,
                    None,
                    None,
                    None,
                )?;
                self.run_fetch_rows(py, sql, opts)
            }

            #[pyo3(signature = (
                sql,
                *,
                parameters_json=None,
                catalog=None,
                schema=None,
                query_timeout_ms=None,
                status=200
            ))]
            fn fetch_json_bytes(
                &self,
                py: Python<'_>,
                sql: String,
                parameters_json: Option<&str>,
                catalog: Option<String>,
                schema: Option<String>,
                query_timeout_ms: Option<u64>,
                status: i64,
            ) -> PyResult<$any_ret> {
                self.fetch_wire(
                    py,
                    sql,
                    parameters_json,
                    catalog,
                    schema,
                    query_timeout_ms,
                    status,
                    vertebra_db::wire_encode::WireQuery::Rows(
                        vertebra_db::wire_encode::WireOutputFormat::JsonBytes,
                    ),
                )
            }

            #[pyo3(signature = (
                sql,
                *,
                parameters_json=None,
                catalog=None,
                schema=None,
                query_timeout_ms=None,
                status=200
            ))]
            fn fetch_msgpack_bytes(
                &self,
                py: Python<'_>,
                sql: String,
                parameters_json: Option<&str>,
                catalog: Option<String>,
                schema: Option<String>,
                query_timeout_ms: Option<u64>,
                status: i64,
            ) -> PyResult<$any_ret> {
                self.fetch_wire(
                    py,
                    sql,
                    parameters_json,
                    catalog,
                    schema,
                    query_timeout_ms,
                    status,
                    vertebra_db::wire_encode::WireQuery::Rows(
                        vertebra_db::wire_encode::WireOutputFormat::MsgPackBytes,
                    ),
                )
            }

            #[pyo3(signature = (
                sql,
                *,
                parameters_json=None,
                catalog=None,
                schema=None,
                query_timeout_ms=None,
                status=200
            ))]
            fn fetch_raw_json_value(
                &self,
                py: Python<'_>,
                sql: String,
                parameters_json: Option<&str>,
                catalog: Option<String>,
                schema: Option<String>,
                query_timeout_ms: Option<u64>,
                status: i64,
            ) -> PyResult<$any_ret> {
                self.fetch_wire(
                    py,
                    sql,
                    parameters_json,
                    catalog,
                    schema,
                    query_timeout_ms,
                    status,
                    vertebra_db::wire_encode::WireQuery::JsonValue,
                )
            }

            #[pyo3(signature = (
                sql,
                *,
                parameters_json=None,
                catalog=None,
                schema=None,
                query_timeout_ms=None
            ))]
            fn fetch_dicts(
                &self,
                py: Python<'_>,
                sql: String,
                parameters_json: Option<&str>,
                catalog: Option<String>,
                schema: Option<String>,
                query_timeout_ms: Option<u64>,
            ) -> PyResult<$list_ret> {
                self.inner
                    .ensure_open()
                    .map_err(|e| $crate::errors::databricks_error_to_py(py, e))?;
                let opts = $crate::sync_client::build_query_options(
                    py,
                    parameters_json,
                    catalog,
                    schema,
                    None,
                    query_timeout_ms,
                    None,
                    None,
                    None,
                )?;
                self.run_fetch_dicts(py, sql, opts)
            }

            #[pyo3(signature = (
                sql,
                *,
                parameters_json=None,
                catalog=None,
                schema=None,
                query_timeout_ms=None
            ))]
            fn fetch_value(
                &self,
                py: Python<'_>,
                sql: String,
                parameters_json: Option<&str>,
                catalog: Option<String>,
                schema: Option<String>,
                query_timeout_ms: Option<u64>,
            ) -> PyResult<$any_ret> {
                self.inner
                    .ensure_open()
                    .map_err(|e| $crate::errors::databricks_error_to_py(py, e))?;
                let opts = $crate::sync_client::build_query_options(
                    py,
                    parameters_json,
                    catalog,
                    schema,
                    None,
                    query_timeout_ms,
                    None,
                    None,
                    None,
                )?;
                self.run_fetch_value(py, sql, opts)
            }

            #[pyo3(signature = (
                sql,
                *,
                parameters_json=None,
                catalog=None,
                schema=None,
                query_timeout_ms=None
            ))]
            fn execute_dml(
                &self,
                py: Python<'_>,
                sql: String,
                parameters_json: Option<&str>,
                catalog: Option<String>,
                schema: Option<String>,
                query_timeout_ms: Option<u64>,
            ) -> PyResult<$any_ret> {
                self.inner
                    .ensure_open()
                    .map_err(|e| $crate::errors::databricks_error_to_py(py, e))?;
                let opts = $crate::sync_client::build_query_options(
                    py,
                    parameters_json,
                    catalog,
                    schema,
                    None,
                    query_timeout_ms,
                    None,
                    None,
                    None,
                )?;
                self.run_execute_dml(py, sql, opts)
            }

            #[pyo3(signature = (statement_id=None))]
            fn cancel(&self, py: Python<'_>, statement_id: Option<String>) -> PyResult<$unit_ret> {
                self.run_cancel(py, statement_id)
            }

            fn attach_lease(&self, py: Python<'_>, release: &Bound<'_, PyAny>) -> PyResult<()> {
                $crate::sync_client::attach_client_lease(py, &self.inner, release)
            }

            fn close(&self, py: Python<'_>) -> PyResult<$unit_ret> {
                self.run_close(py)
            }

            #[pyo3(signature = (
                *,
                catalog=None,
                schema=None,
                wait_timeout_secs=None,
                query_timeout_ms=None,
                disposition=None,
                param_encoder=None,
                lazy_begin=false
            ))]
            #[allow(
                clippy::too_many_arguments,
                reason = "matches the documented Databricks client cursor signature in _native.pyi"
            )]
            fn cursor(
                &self,
                py: Python<'_>,
                catalog: Option<String>,
                schema: Option<String>,
                wait_timeout_secs: Option<u64>,
                query_timeout_ms: Option<u64>,
                disposition: Option<&str>,
                param_encoder: Option<&Bound<'_, PyAny>>,
                lazy_begin: bool,
            ) -> PyResult<$cursor> {
                let _ = lazy_begin;
                self.inner
                    .ensure_open()
                    .map_err(|e| $crate::errors::databricks_error_to_py(py, e))?;
                let (opts, encoder) = $crate::sync_client::build_cursor_options(
                    py,
                    catalog,
                    schema,
                    wait_timeout_secs,
                    query_timeout_ms,
                    disposition,
                    param_encoder,
                )?;
                Ok($cursor::new(Arc::clone(&self.inner), opts, encoder))
            }
        }
    };
}

pub(crate) use impl_databricks_client_pymethods;

impl SyncDatabricksClient {
    fn run_statement<R>(
        &self,
        py: Python<'_>,
        sql: String,
        opts: DatabricksQueryOptions,
        map_ok: impl FnOnce(Python<'_>, &DatabricksQueryResult) -> PyResult<R>,
    ) -> PyResult<R> {
        let client = Arc::clone(&self.inner);
        let result = run_sync_with_completion_queue(py, async move {
            client.execute_statement(&sql, &opts).await
        })
        .map_err(|e| databricks_error_to_py(py, e))?;
        map_ok(py, &result)
    }

    fn run_query(
        &self,
        py: Python<'_>,
        sql: String,
        opts: DatabricksQueryOptions,
    ) -> PyResult<Py<PyAny>> {
        self.run_statement(py, sql, opts, query_result_to_py)
    }

    fn run_query_arrow(
        &self,
        py: Python<'_>,
        sql: String,
        opts: DatabricksQueryOptions,
    ) -> PyResult<Py<PyAny>> {
        let client = Arc::clone(&self.inner);
        let outcome = run_sync_with_completion_queue(py, async move {
            client.execute_arrow_shm(&sql, &opts).await
        })
        .map_err(|e| databricks_error_to_py(py, e))?;
        construct_py_arrow_cursor(
            py,
            &outcome.shm_name,
            outcome.byte_len,
            outcome.row_count,
            outcome.region,
        )
    }

    fn run_fetch_rows(
        &self,
        py: Python<'_>,
        sql: String,
        opts: DatabricksQueryOptions,
    ) -> PyResult<Py<PyList>> {
        self.run_statement(py, sql, opts, |py, result| {
            let tuples = rows_to_tuples(py, result)?;
            Ok(PyList::new(py, tuples)?.unbind())
        })
    }

    fn run_fetch_dicts(
        &self,
        py: Python<'_>,
        sql: String,
        opts: DatabricksQueryOptions,
    ) -> PyResult<Py<PyList>> {
        self.run_statement(py, sql, opts, |py, result| {
            let dicts = rows_to_dicts(py, result)?;
            Ok(PyList::new(py, dicts)?.unbind())
        })
    }

    fn run_fetch_value(
        &self,
        py: Python<'_>,
        sql: String,
        opts: DatabricksQueryOptions,
    ) -> PyResult<Py<PyAny>> {
        self.run_statement(py, sql, opts, extract_first_value)
    }

    fn run_execute_dml(
        &self,
        py: Python<'_>,
        sql: String,
        opts: DatabricksQueryOptions,
    ) -> PyResult<Py<PyAny>> {
        self.run_statement(py, sql, opts, extract_dml_outcome)
    }

    fn run_cancel(&self, py: Python<'_>, statement_id: Option<String>) -> PyResult<()> {
        let client = Arc::clone(&self.inner);
        run_sync_with_completion_queue(py, async move {
            client.cancel_active(statement_id.as_deref()).await
        })
        .map_err(|e| databricks_error_to_py(py, e))
    }

    fn run_close(&self, py: Python<'_>) -> PyResult<()> {
        let client = Arc::clone(&self.inner);
        let res = run_sync_with_completion_queue(py, async move { client.close_async().await });
        self.inner.release_lease(py);
        res.map_err(|e| databricks_error_to_py(py, e))
    }

    fn fetch_wire(
        &self,
        py: Python<'_>,
        sql: String,
        parameters_json: Option<&str>,
        catalog: Option<String>,
        schema: Option<String>,
        query_timeout_ms: Option<u64>,
        status: i64,
        query: WireQuery,
    ) -> PyResult<Py<PyAny>> {
        let status = raw_status(status)?;
        self.inner
            .ensure_open()
            .map_err(|e| databricks_error_to_py(py, e))?;
        let opts = build_query_options(
            py,
            parameters_json,
            catalog,
            schema,
            None,
            query_timeout_ms,
            None,
            None,
            None,
        )?;
        let client = Arc::clone(&self.inner);
        let encoded = run_sync_with_completion_queue(py, async move {
            let result = client.execute_statement(&sql, &opts).await?;
            Ok::<WireResult, DatabricksError>(encode_databricks_wire(&result, query))
        })
        .map_err(|e| databricks_error_to_py(py, e))?;
        encoded.into_response(py, status)
    }
}

impl_databricks_client_pymethods!(
    SyncDatabricksClient,
    cursor = SyncDatabricksCursor,
    any_ret = Py<PyAny>,
    list_ret = Py<PyList>,
    unit_ret = ()
);

/// Register `SyncDatabricksClient` on `vertebra.db.adapters.databricks._native`.
pub(crate) fn register(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<SyncDatabricksClient>()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use pyo3::exceptions::PyTypeError;
    use pyo3::prelude::*;
    use pyo3::types::{PyCFunction, PyTuple};
    use vertebra_db::py_errors::resolve_db_exceptions;

    use crate::codec::{DatabricksCellValue, DatabricksQueryResult};

    use super::{ClientArgs, build_client, extract_dml_outcome, extract_first_value};

    fn base_args<'py>() -> ClientArgs<'py> {
        ClientArgs {
            host: "https://adb-12345.azuredatabricks.net".to_string(),
            http_path: "/sql/1.0/warehouses/wh-1".to_string(),
            token: None,
            token_provider: None,
            warehouse_id: None,
            catalog: None,
            schema: None,
            protocol: "auto".to_string(),
            wait_timeout_secs: 30,
            query_timeout_ms: None,
            disposition: "external_links".to_string(),
            ca_pem: None,
            user_agent: None,
            client_cert_pem: None,
            client_key_pem: None,
            tls_profile: "compatible".to_string(),
        }
    }

    #[test]
    fn build_client_enforces_token_xor_callable_and_cluster_rest_rules() {
        Python::initialize();
        Python::attach(|py| {
            let types = resolve_db_exceptions(py).expect("db exceptions");

            let neither = build_client(py, base_args())
                .err()
                .expect("neither token must fail");
            assert!(neither.is_instance(py, types.interface.bind(py)));

            let provider =
                PyCFunction::new_closure(py, None, None, |_args: &Bound<'_, PyTuple>, _| {
                    Ok::<String, PyErr>("tok".to_string())
                })
                .unwrap()
                .into_any();
            let mut both_args = base_args();
            both_args.token = Some("static-tok".to_string());
            both_args.token_provider = Some(&provider);
            let both = build_client(py, both_args)
                .err()
                .expect("both tokens must fail");
            assert!(both.is_instance(py, types.interface.bind(py)));

            let not_callable = 42_i64.into_pyobject(py).unwrap().into_any();
            let mut bad_provider = base_args();
            bad_provider.token_provider = Some(&not_callable);
            let bad_ty = build_client(py, bad_provider)
                .err()
                .expect("non-callable provider");
            assert!(bad_ty.is_instance_of::<PyTypeError>(py));

            let mut cluster_rest = base_args();
            cluster_rest.http_path = "/sql/protocolv1/o/10/c-1".to_string();
            cluster_rest.token = Some("static-tok".to_string());
            cluster_rest.protocol = "rest".to_string();
            let cluster_err = build_client(py, cluster_rest)
                .err()
                .expect("cluster path with protocol=rest");
            assert!(cluster_err.is_instance(py, types.interface.bind(py)));
        });
    }

    #[test]
    fn fetch_value_and_execute_dml_shaping_over_hand_built_results() {
        Python::initialize();
        Python::attach(|py| {
            let empty_res = DatabricksQueryResult::default();
            assert!(
                extract_first_value(py, &empty_res)
                    .unwrap()
                    .bind(py)
                    .is_none()
            );

            let empty_row_res = DatabricksQueryResult {
                rows: vec![Vec::new()],
                ..Default::default()
            };
            assert!(
                extract_first_value(py, &empty_row_res)
                    .unwrap()
                    .bind(py)
                    .is_none()
            );

            let populated = DatabricksQueryResult {
                rows: vec![vec![
                    DatabricksCellValue::Int64(99),
                    DatabricksCellValue::String("ignored".to_string()),
                ]],
                ..Default::default()
            };
            assert_eq!(
                extract_first_value(py, &populated)
                    .unwrap()
                    .bind(py)
                    .extract::<i64>()
                    .unwrap(),
                99
            );

            let dml_some = DatabricksQueryResult {
                num_dml_affected_rows: Some(5),
                ..Default::default()
            };
            let (count_some, extra_some): (i64, Option<i64>) = extract_dml_outcome(py, &dml_some)
                .unwrap()
                .extract(py)
                .unwrap();
            assert_eq!(count_some, 5);
            assert!(extra_some.is_none());

            let dml_none = DatabricksQueryResult::default();
            let (count_none, extra_none): (i64, Option<i64>) = extract_dml_outcome(py, &dml_none)
                .unwrap()
                .extract(py)
                .unwrap();
            assert_eq!(count_none, 0);
            assert!(extra_none.is_none());
        });
    }

    #[test]
    fn build_client_validates_workspace_tls_options_with_interface_error() {
        use pyo3::types::{PyBytes, PyString};

        Python::initialize();
        Python::attach(|py| {
            let types = resolve_db_exceptions(py).expect("db exceptions");

            let mut default_ok = base_args();
            default_ok.token = Some("static-tok".to_string());
            assert!(build_client(py, default_ok).is_ok());

            let mut bad_profile = base_args();
            bad_profile.token = Some("static-tok".to_string());
            bad_profile.tls_profile = "unknown".to_string();
            let err = build_client(py, bad_profile)
                .err()
                .expect("unknown profile");
            assert!(err.is_instance(py, types.interface.bind(py)));

            let cert_str = PyString::new(
                py,
                "-----BEGIN CERTIFICATE-----\nSECRET_CERT_BODY\n-----END CERTIFICATE-----",
            )
            .into_any();
            let mut unpaired = base_args();
            unpaired.token = Some("static-tok".to_string());
            unpaired.client_cert_pem = Some(&cert_str);
            let unpaired_err = build_client(py, unpaired).err().expect("unpaired cert");
            assert!(unpaired_err.is_instance(py, types.interface.bind(py)));
            assert!(
                !unpaired_err
                    .value(py)
                    .to_string()
                    .contains("SECRET_CERT_BODY")
            );

            let bad_key = PyBytes::new(py, b"not-a-key-secret-value").into_any();
            let mut malformed = base_args();
            malformed.token = Some("static-tok".to_string());
            malformed.client_cert_pem = Some(&cert_str);
            malformed.client_key_pem = Some(&bad_key);
            let malformed_err = build_client(py, malformed).err().expect("malformed pair");
            assert!(malformed_err.is_instance(py, types.interface.bind(py)));
            let msg = malformed_err.value(py).to_string();
            assert!(!msg.contains("SECRET_CERT_BODY"));
            assert!(!msg.contains("not-a-key-secret-value"));

            let mut http_strict = base_args();
            http_strict.host = "http://127.0.0.1:9".to_string();
            http_strict.token = Some("static-tok".to_string());
            http_strict.tls_profile = "strict".to_string();
            let http_err = build_client(py, http_strict).err().expect("strict on http");
            assert!(http_err.is_instance(py, types.interface.bind(py)));

            let bad_type = 123_i64.into_pyobject(py).unwrap().into_any();
            let mut wrong_ty = base_args();
            wrong_ty.token = Some("static-tok".to_string());
            wrong_ty.client_cert_pem = Some(&bad_type);
            let ty_err = build_client(py, wrong_ty)
                .err()
                .expect("int cert must fail");
            assert!(ty_err.is_instance_of::<PyTypeError>(py));
        });
    }
}

#[cfg(test)]
mod wire_encode_tests {
    use vertebra_db::wire_encode::WireOutputFormat;

    use super::*;

    #[test]
    fn encodes_databricks_rows_json_msgpack_and_raw_value() {
        let result = DatabricksQueryResult {
            columns: vec!["id".to_owned(), "payload".to_owned()],
            rows: vec![vec![
                DatabricksCellValue::Int64(19),
                DatabricksCellValue::Json(r#"{"v":2}"#.to_owned()),
            ]],
            total_rows: 1,
            ..Default::default()
        };
        let json = encode_databricks_wire(&result, WireQuery::Rows(WireOutputFormat::JsonBytes));
        assert_eq!(json.row_count, 1);
        assert_eq!(
            String::from_utf8(json.payload.unwrap().unwrap()).unwrap(),
            r#"[{"id":19,"payload":{"v":2}}]"#
        );
        let mp = encode_databricks_wire(&result, WireQuery::Rows(WireOutputFormat::MsgPackBytes));
        assert!(!mp.payload.unwrap().unwrap().is_empty());

        let dml = DatabricksQueryResult {
            num_dml_affected_rows: Some(6),
            ..Default::default()
        };
        let dml_res = encode_databricks_wire(&dml, WireQuery::Rows(WireOutputFormat::JsonBytes));
        assert_eq!(dml_res.row_count, 6);
        assert_eq!(dml_res.payload.unwrap().unwrap(), b"[]");
        assert!(
            encode_databricks_wire(&dml, WireQuery::JsonValue)
                .payload
                .unwrap()
                .is_none()
        );
    }
}
