//! `vertebra-bigquery` crate and `vertebra.db.adapters.bigquery._native` PyO3 extension module.

pub mod arrow_ipc;
pub mod broker;
pub mod client;
pub mod codec;
#[cfg(feature = "pyo3")]
pub mod cursor;
pub mod errors;

pub use crate::arrow_ipc::{
    BigQueryArrowStream, bigquery_error_to_transport, decode_storage_read_record_batch,
    decode_storage_read_schema,
};
pub use crate::broker::BigQueryBrokerBackend;
#[cfg(feature = "pyo3")]
pub use crate::broker::broker_engine_capsule;
pub use crate::client::{BigQueryReadCancelHandle, BigQueryReadStream};
pub use crate::codec::{
    BigQueryCancelJobResult, BigQueryReadResumePolicy, BigQueryReadStreamOptions,
    DestinationTableRef, extract_destination_table_ref,
};

#[cfg(any(feature = "pyo3", test))]
use std::collections::HashMap;
#[cfg(feature = "pyo3")]
use std::sync::Arc;

#[cfg(feature = "pyo3")]
use bytes::Bytes;
#[cfg(feature = "pyo3")]
use pyo3::exceptions::{PyTypeError, PyValueError};
#[cfg(feature = "pyo3")]
use pyo3::prelude::*;
#[cfg(feature = "pyo3")]
use pyo3::pybacked::PyBackedBytes;
#[cfg(feature = "pyo3")]
use pyo3::types::{PyBytes, PyDict, PyList};
#[cfg(feature = "pyo3")]
use vertebra_core::TlsProfile;
#[cfg(feature = "pyo3")]
use vertebra_core::gcp_auth::SharedGcpTokenCacheHandle;
#[cfg(feature = "pyo3")]
use vertebra_db::arrow_ffi::{ArrowFfiInput, try_extract_arrow_ffi};
#[cfg(feature = "pyo3")]
use vertebra_db::gcp::extract_token_cache_handle;
#[cfg(feature = "pyo3")]
use vertebra_db::py_async::{
    TaskAwaitable, block_on_db, construct_py_arrow_cursor, raw_status, spawn_rust_db_task_with_attr,
};
#[cfg(feature = "pyo3")]
use vertebra_db::py_bytes::copy_contiguous_buffer;
#[cfg(any(feature = "pyo3", test))]
use vertebra_db::wire_encode::{
    RowWireEncoder, WireCell, WireCellSink, WireOutputFormat, WireQuery, WireResult, check_mp_len,
    encode_wire_result, extract_raw_json_value, stream_json_to_msgpack, write_json_cell,
    write_mp_array_hdr, write_mp_bin_checked, write_mp_f64, write_mp_i64, write_mp_map_hdr,
    write_mp_str_checked,
};

#[cfg(any(feature = "pyo3", test))]
use crate::client::BigQueryClientConfig;
#[cfg(feature = "pyo3")]
use crate::client::{BigQueryClient as NativeBigQueryClient, parse_tls_profile};
#[cfg(feature = "pyo3")]
use crate::codec::{
    BigQueryAppendResult, BigQueryArrowCompression, BigQueryDryRunResult, BigQueryFieldSchema,
    parse_query_parameters_json,
};
#[cfg(any(feature = "pyo3", test))]
use crate::codec::{BigQueryCellValue, BigQueryQueryOptions, BigQueryQueryResult};
#[cfg(feature = "pyo3")]
use crate::cursor::{
    AsyncBigQueryCursor, CursorQueryOptions, SyncBigQueryCursor, cursor_interface_err,
    cursor_not_supported_err, extract_labels,
};
#[cfg(feature = "pyo3")]
use crate::errors::bigquery_error_to_py;

#[cfg(feature = "pyo3")]
pub(crate) const BIGQUERY_COMPLETION_DRAINER_ATTR: &str = "_vertebra_bigquery_completion_drainer";

#[cfg(feature = "pyo3")]
pub use vertebra_db::py_broker::FREE_THREADED;

#[cfg(feature = "pyo3")]
pub(crate) fn cell_to_py(py: Python<'_>, cell: &BigQueryCellValue) -> PyResult<Py<PyAny>> {
    match cell {
        BigQueryCellValue::Null => Ok(py.None()),
        BigQueryCellValue::Bool(b) => Ok((*b).into_pyobject(py)?.to_owned().into_any().unbind()),
        BigQueryCellValue::Int64(n) => Ok(n.into_pyobject(py)?.into_any().unbind()),
        BigQueryCellValue::Float64(f) => Ok(f.into_pyobject(py)?.into_any().unbind()),
        BigQueryCellValue::String(s) | BigQueryCellValue::Json(s) => {
            Ok(s.into_pyobject(py)?.into_any().unbind())
        }
        BigQueryCellValue::Bytes(b) => Ok(PyBytes::new(py, b).into_any().unbind()),
        BigQueryCellValue::Array(items) => {
            let list = PyList::empty(py);
            for item in items {
                list.append(cell_to_py(py, item)?)?;
            }
            Ok(list.into_any().unbind())
        }
        BigQueryCellValue::Struct(fields) => {
            let dict = PyDict::new(py);
            for (k, v) in fields {
                dict.set_item(k, cell_to_py(py, v)?)?;
            }
            Ok(dict.into_any().unbind())
        }
    }
}

#[cfg(feature = "pyo3")]
fn field_schema_to_py(py: Python<'_>, field: &BigQueryFieldSchema) -> PyResult<Py<PyAny>> {
    let dict = PyDict::new(py);
    dict.set_item("name", &field.name)?;
    dict.set_item("type", &field.field_type)?;
    dict.set_item("mode", &field.mode)?;
    if !field.fields.is_empty() {
        let sub = PyList::empty(py);
        for child in &field.fields {
            sub.append(field_schema_to_py(py, child)?)?;
        }
        dict.set_item("fields", sub)?;
    }
    Ok(dict.into_any().unbind())
}

#[cfg(feature = "pyo3")]
fn query_result_to_py(py: Python<'_>, res: BigQueryQueryResult) -> PyResult<Py<PyAny>> {
    let dict = PyDict::new(py);
    dict.set_item("columns", res.columns)?;

    let schema_list = PyList::empty(py);
    for f in &res.schema {
        schema_list.append(field_schema_to_py(py, f)?)?;
    }
    dict.set_item("schema", schema_list)?;

    let rows_list = PyList::empty(py);
    for row in &res.rows {
        let row_list = PyList::empty(py);
        for cell in row {
            row_list.append(cell_to_py(py, cell)?)?;
        }
        rows_list.append(row_list)?;
    }
    dict.set_item("rows", rows_list)?;
    dict.set_item("total_rows", res.total_rows)?;
    dict.set_item("total_bytes_processed", res.total_bytes_processed)?;
    dict.set_item("total_bytes_billed", res.total_bytes_billed)?;
    dict.set_item("slot_ms", res.slot_ms)?;
    dict.set_item("cache_hit", res.cache_hit)?;
    dict.set_item("job_id", res.job_id)?;
    dict.set_item("session_id", res.session_id)?;
    dict.set_item("num_dml_affected_rows", res.num_dml_affected_rows)?;
    Ok(dict.into_any().unbind())
}

#[cfg(feature = "pyo3")]
fn dry_run_result_to_py(py: Python<'_>, res: BigQueryDryRunResult) -> PyResult<Py<PyAny>> {
    let dict = PyDict::new(py);
    dict.set_item("total_bytes_processed", res.total_bytes_processed)?;
    dict.set_item("total_bytes_billed", res.total_bytes_billed)?;
    dict.set_item("cache_hit", res.cache_hit)?;
    dict.set_item("referenced_tables", res.referenced_tables)?;

    let schema_list = PyList::empty(py);
    for f in &res.schema {
        schema_list.append(field_schema_to_py(py, f)?)?;
    }
    dict.set_item("schema", schema_list)?;
    Ok(dict.into_any().unbind())
}

#[cfg(feature = "pyo3")]
fn append_result_to_py(py: Python<'_>, res: BigQueryAppendResult) -> PyResult<Py<PyAny>> {
    let dict = PyDict::new(py);
    dict.set_item("appended_rows", res.appended_rows)?;
    dict.set_item("write_stream", res.write_stream)?;
    Ok(dict.into_any().unbind())
}

#[cfg(feature = "pyo3")]
fn destination_table_ref_to_py(py: Python<'_>, res: DestinationTableRef) -> PyResult<Py<PyAny>> {
    let dict = PyDict::new(py);
    let table_resource = res.table_resource();
    dict.set_item("project_id", res.project_id)?;
    dict.set_item("dataset_id", res.dataset_id)?;
    dict.set_item("table_id", res.table_id)?;
    dict.set_item("job_id", res.job_id)?;
    dict.set_item("location", res.location)?;
    dict.set_item("table_resource", table_resource)?;
    Ok(dict.into_any().unbind())
}

#[cfg(feature = "pyo3")]
fn cancel_job_result_to_py(py: Python<'_>, res: BigQueryCancelJobResult) -> PyResult<Py<PyAny>> {
    let dict = PyDict::new(py);
    dict.set_item("project_id", res.project_id)?;
    dict.set_item("job_id", res.job_id)?;
    dict.set_item("location", res.location)?;
    dict.set_item("state", res.state)?;
    Ok(dict.into_any().unbind())
}

#[cfg(feature = "pyo3")]
enum BigQueryArrowSource {
    Ffi(ArrowFfiInput),
    IpcBytes(Bytes),
}

#[cfg(feature = "pyo3")]
fn extract_arrow_append_source(
    py: Python<'_>,
    source: &Bound<'_, PyAny>,
) -> PyResult<BigQueryArrowSource> {
    if let Some(ffi) = try_extract_arrow_ffi(py, source)? {
        return Ok(BigQueryArrowSource::Ffi(ffi));
    }
    Ok(BigQueryArrowSource::IpcBytes(extract_arrow_ipc_bytes(
        source,
    )?))
}

#[cfg(feature = "pyo3")]
fn extract_arrow_ipc_bytes(arrow_ipc_bytes: &Bound<'_, PyAny>) -> PyResult<Bytes> {
    if let Ok(backed) = arrow_ipc_bytes.extract::<PyBackedBytes>() {
        return Ok(Bytes::from_owner(backed));
    }
    let py = arrow_ipc_bytes.py();
    let bytes = match copy_contiguous_buffer(arrow_ipc_bytes) {
        Ok(Some(bytes)) => bytes,
        Ok(None) => {
            return Err(PyTypeError::new_err(format!(
                "a bytes-like object is required, not '{}'",
                arrow_ipc_bytes.get_type().name()?
            )));
        }
        Err(err) if err.is_instance_of::<PyValueError>(py) => {
            return Err(PyValueError::new_err(
                "arrow_ipc_bytes buffer must be C-contiguous",
            ));
        }
        Err(err) => return Err(err),
    };
    Ok(Bytes::from(bytes))
}

#[cfg(feature = "pyo3")]
struct BigQueryClientInitArgs {
    project_id: String,
    dataset_id: Option<String>,
    location: Option<String>,
    rest_endpoint: Option<String>,
    storage_endpoint: Option<String>,
    maximum_bytes_billed: Option<i64>,
    job_timeout_ms: Option<u64>,
    priority: Option<String>,
    labels: Option<HashMap<String, String>>,
    auth_options: Option<HashMap<String, String>>,
    pool_size: usize,
    ca_pem: Option<Vec<u8>>,
    token_cache: Option<SharedGcpTokenCacheHandle>,
    tls_profile: TlsProfile,
}

#[cfg(feature = "pyo3")]
fn build_bigquery_config(args: BigQueryClientInitArgs) -> BigQueryClientConfig {
    let mut cfg = BigQueryClientConfig::new(args.project_id);
    cfg.dataset_id = args.dataset_id.filter(|s| !s.trim().is_empty());
    cfg.location = args.location.filter(|s| !s.trim().is_empty());
    if let Some(ep) = args.rest_endpoint.filter(|s| !s.trim().is_empty()) {
        cfg.rest_endpoint = ep;
    }
    if let Some(sep) = args.storage_endpoint.filter(|s| !s.trim().is_empty()) {
        cfg.storage_endpoint = sep;
    }
    cfg.maximum_bytes_billed = args.maximum_bytes_billed;
    cfg.job_timeout_ms = args.job_timeout_ms;
    cfg.priority = args.priority.filter(|s| !s.trim().is_empty());
    if let Some(lbls) = args.labels {
        cfg.labels = lbls;
    }
    if let Some(auth) = args.auth_options {
        cfg.auth_options = auth;
    }
    cfg.token_cache = args.token_cache;
    cfg.pool_size = args.pool_size.max(1);
    cfg.ca_pem = args.ca_pem;
    cfg.tls_profile = args.tls_profile;
    cfg
}

#[cfg(feature = "pyo3")]
macro_rules! impl_bigquery_client_pymethods {
    (
        $client:ident,
        cursor = $cursor:ident,
        wire_ret = $wire_ret:ty,
        extra = { $($extra:tt)* }
    ) => {
        impl $client {
            pub fn inner(&self) -> &Arc<NativeBigQueryClient> {
                &self.inner
            }
        }

        #[pymethods]
        impl $client {
            #[new]
            #[pyo3(signature = (
                project_id,
                dataset_id=None,
                location=None,
                rest_endpoint=None,
                storage_endpoint=None,
                maximum_bytes_billed=None,
                job_timeout_ms=None,
                priority=None,
                labels=None,
                auth_options=None,
                pool_size=4,
                ca_pem=None,
                token_cache=None,
                tls_profile="compatible"
            ))]
            fn new(
                py: Python<'_>,
                project_id: String,
                dataset_id: Option<String>,
                location: Option<String>,
                rest_endpoint: Option<String>,
                storage_endpoint: Option<String>,
                maximum_bytes_billed: Option<i64>,
                job_timeout_ms: Option<u64>,
                priority: Option<String>,
                labels: Option<HashMap<String, String>>,
                auth_options: Option<HashMap<String, String>>,
                pool_size: usize,
                ca_pem: Option<Vec<u8>>,
                token_cache: Option<&Bound<'_, PyAny>>,
                tls_profile: &str,
            ) -> PyResult<Self> {
                let parsed_tls_profile =
                    parse_tls_profile(tls_profile).map_err(|e| bigquery_error_to_py(py, e))?;
                let resolved_cache = token_cache
                    .map(|obj| extract_token_cache_handle(py, obj))
                    .transpose()?;
                let cfg = build_bigquery_config(BigQueryClientInitArgs {
                    project_id,
                    dataset_id,
                    location,
                    rest_endpoint,
                    storage_endpoint,
                    maximum_bytes_billed,
                    job_timeout_ms,
                    priority,
                    labels,
                    auth_options,
                    pool_size,
                    ca_pem,
                    token_cache: resolved_cache,
                    tls_profile: parsed_tls_profile,
                });
                let client = py
                    .detach(|| NativeBigQueryClient::new(cfg))
                    .map_err(|e| bigquery_error_to_py(py, e))?;
                Ok(Self {
                    inner: Arc::new(client),
                })
            }

            #[getter]
            fn project_id(&self) -> &str {
                &self.inner.config().project_id
            }

            #[getter]
            fn dataset_id(&self) -> Option<&str> {
                self.inner.config().dataset_id.as_deref()
            }

            #[getter]
            fn location(&self) -> Option<&str> {
                self.inner.config().location.as_deref()
            }

            #[getter]
            fn rest_endpoint(&self) -> &str {
                self.inner.rest_endpoint()
            }

            #[getter]
            fn storage_endpoint(&self) -> &str {
                self.inner.storage_endpoint()
            }

            #[getter]
            fn maximum_bytes_billed(&self) -> Option<i64> {
                self.inner.config().maximum_bytes_billed
            }

            #[getter]
            fn job_timeout_ms(&self) -> Option<u64> {
                self.inner.config().job_timeout_ms
            }

            #[getter]
            fn priority(&self) -> Option<&str> {
                self.inner.config().priority.as_deref()
            }

            #[getter]
            fn pool_size(&self) -> usize {
                self.inner.config().pool_size
            }

            #[getter]
            fn tls_profile(&self) -> &'static str {
                self.inner.config().tls_profile.as_str()
            }

            fn close(&self) {
                self.inner.close();
            }

            #[pyo3(signature = (
                *,
                session_id=None,
                create_session=false,
                destination_table=None,
                write_disposition=None,
                maximum_bytes_billed=None,
                job_timeout_ms=None,
                priority=None,
                labels=None,
                param_encoder=None,
                lazy_begin=false,
            ))]
            fn cursor(
                &self,
                py: Python<'_>,
                session_id: Option<String>,
                create_session: bool,
                destination_table: Option<String>,
                write_disposition: Option<String>,
                maximum_bytes_billed: Option<i64>,
                job_timeout_ms: Option<u64>,
                priority: Option<String>,
                labels: Option<&Bound<'_, PyAny>>,
                param_encoder: Option<Py<PyAny>>,
                lazy_begin: bool,
            ) -> PyResult<$cursor> {
                if lazy_begin {
                    return Err(cursor_not_supported_err(
                        py,
                        "BigQuery client cursors require autocommit and do not support lazy_begin",
                    ));
                }
                let session_id = session_id.filter(|s| !s.trim().is_empty());
                if create_session && session_id.is_some() {
                    return Err(cursor_interface_err(
                        py,
                        "BigQuery cursor cannot combine session_id and create_session=True",
                    ));
                }
                let options = CursorQueryOptions {
                    create_session,
                    destination_table,
                    write_disposition,
                    maximum_bytes_billed,
                    job_timeout_ms,
                    priority,
                    labels: extract_labels(labels)?,
                };
                Ok($cursor::new(
                    Arc::clone(&self.inner),
                    session_id,
                    options,
                    param_encoder,
                ))
            }

            #[pyo3(signature = (
                sql,
                params_json=None,
                session_id=None,
                *,
                destination_table=None,
                write_disposition=None,
                maximum_bytes_billed=None,
                job_timeout_ms=None,
                priority=None,
                labels=None,
                status=200
            ))]
            fn fetch_json_bytes(
                &self,
                py: Python<'_>,
                sql: &str,
                params_json: Option<&str>,
                session_id: Option<String>,
                destination_table: Option<String>,
                write_disposition: Option<String>,
                maximum_bytes_billed: Option<i64>,
                job_timeout_ms: Option<u64>,
                priority: Option<String>,
                labels: Option<HashMap<String, String>>,
                status: i64,
            ) -> PyResult<$wire_ret> {
                let opts = build_wire_query_options(
                    self.inner.config(),
                    session_id,
                    destination_table,
                    write_disposition,
                    maximum_bytes_billed,
                    job_timeout_ms,
                    priority,
                    labels,
                );
                self.fetch_wire(
                    py,
                    sql,
                    params_json,
                    opts,
                    status,
                    WireQuery::Rows(WireOutputFormat::JsonBytes),
                )
            }

            #[pyo3(signature = (
                sql,
                params_json=None,
                session_id=None,
                *,
                destination_table=None,
                write_disposition=None,
                maximum_bytes_billed=None,
                job_timeout_ms=None,
                priority=None,
                labels=None,
                status=200
            ))]
            fn fetch_msgpack_bytes(
                &self,
                py: Python<'_>,
                sql: &str,
                params_json: Option<&str>,
                session_id: Option<String>,
                destination_table: Option<String>,
                write_disposition: Option<String>,
                maximum_bytes_billed: Option<i64>,
                job_timeout_ms: Option<u64>,
                priority: Option<String>,
                labels: Option<HashMap<String, String>>,
                status: i64,
            ) -> PyResult<$wire_ret> {
                let opts = build_wire_query_options(
                    self.inner.config(),
                    session_id,
                    destination_table,
                    write_disposition,
                    maximum_bytes_billed,
                    job_timeout_ms,
                    priority,
                    labels,
                );
                self.fetch_wire(
                    py,
                    sql,
                    params_json,
                    opts,
                    status,
                    WireQuery::Rows(WireOutputFormat::MsgPackBytes),
                )
            }

            #[pyo3(signature = (
                sql,
                params_json=None,
                session_id=None,
                *,
                destination_table=None,
                write_disposition=None,
                maximum_bytes_billed=None,
                job_timeout_ms=None,
                priority=None,
                labels=None,
                status=200
            ))]
            fn fetch_raw_json_value(
                &self,
                py: Python<'_>,
                sql: &str,
                params_json: Option<&str>,
                session_id: Option<String>,
                destination_table: Option<String>,
                write_disposition: Option<String>,
                maximum_bytes_billed: Option<i64>,
                job_timeout_ms: Option<u64>,
                priority: Option<String>,
                labels: Option<HashMap<String, String>>,
                status: i64,
            ) -> PyResult<$wire_ret> {
                let opts = build_wire_query_options(
                    self.inner.config(),
                    session_id,
                    destination_table,
                    write_disposition,
                    maximum_bytes_billed,
                    job_timeout_ms,
                    priority,
                    labels,
                );
                self.fetch_wire(py, sql, params_json, opts, status, WireQuery::JsonValue)
            }

            $($extra)*
        }
    };
}

/// Synchronous pure-Rust Google Cloud BigQuery client exposed to Python (`vertebra.db.adapters.bigquery._native.SyncBigQueryClient`).
#[cfg(feature = "pyo3")]
#[pyclass(
    name = "SyncBigQueryClient",
    module = "vertebra.db.adapters.bigquery._native",
    frozen,
    immutable_type,
    weakref
)]
pub struct SyncBigQueryClient {
    inner: Arc<NativeBigQueryClient>,
}

#[cfg(any(feature = "pyo3", test))]
struct BigQueryResultWireEncoder<'a> {
    result: &'a BigQueryQueryResult,
}

#[cfg(any(feature = "pyo3", test))]
impl BigQueryResultWireEncoder<'_> {
    fn encode_row_with<S: WireCellSink + ?Sized>(
        &self,
        row_idx: usize,
        sink: &mut S,
    ) -> Result<(), String> {
        for (idx, cell) in self.result.rows[row_idx].iter().enumerate() {
            emit_bigquery_cell(cell, |wc| sink.write_cell(idx, wc))?;
        }
        Ok(())
    }
}

#[cfg(any(feature = "pyo3", test))]
impl RowWireEncoder for BigQueryResultWireEncoder<'_> {
    fn column_names(&self) -> &[String] {
        &self.result.columns
    }

    fn row_count(&self) -> usize {
        self.result.rows.len()
    }

    fn encode_row(&self, row_idx: usize, sink: &mut dyn WireCellSink) -> Result<(), String> {
        self.encode_row_with(row_idx, sink)
    }

    fn encode_row_into<S: WireCellSink>(&self, row_idx: usize, sink: &mut S) -> Result<(), String> {
        self.encode_row_with(row_idx, sink)
    }
}

#[cfg(any(feature = "pyo3", test))]
fn write_bigquery_nested(out: &mut Vec<u8>, cell: &BigQueryCellValue) -> Result<(), String> {
    match cell {
        BigQueryCellValue::Array(items) => {
            out.push(b'[');
            for (idx, item) in items.iter().enumerate() {
                if idx != 0 {
                    out.push(b',');
                }
                write_bigquery_nested(out, item)?;
            }
            out.push(b']');
            Ok(())
        }
        BigQueryCellValue::Struct(fields) => {
            out.push(b'{');
            for (idx, (name, value)) in fields.iter().enumerate() {
                if idx != 0 {
                    out.push(b',');
                }
                write_json_cell(out, WireCell::Str(name))?;
                out.push(b':');
                write_bigquery_nested(out, value)?;
            }
            out.push(b'}');
            Ok(())
        }
        other => emit_bigquery_cell(other, |wc| write_json_cell(out, wc)),
    }
}

#[cfg(any(feature = "pyo3", test))]
fn emit_bigquery_cell(
    cell: &BigQueryCellValue,
    write: impl FnOnce(WireCell<'_>) -> Result<(), String>,
) -> Result<(), String> {
    let nested;
    let wc = match cell {
        BigQueryCellValue::Null => WireCell::Null,
        BigQueryCellValue::Bool(b) => WireCell::Bool(*b),
        BigQueryCellValue::Int64(v) => WireCell::I64(*v),
        BigQueryCellValue::Float64(v) => WireCell::F64(*v),
        BigQueryCellValue::String(s) => WireCell::Str(s),
        BigQueryCellValue::Bytes(b) => WireCell::Bytes(b),
        BigQueryCellValue::Json(s) => WireCell::JsonText(s.as_bytes()),
        BigQueryCellValue::Array(_) | BigQueryCellValue::Struct(_) => {
            let mut buf = Vec::new();
            write_bigquery_nested(&mut buf, cell)?;
            nested = buf;
            WireCell::RawJson(&nested)
        }
    };
    write(wc)
}

#[cfg(any(feature = "pyo3", test))]
fn extract_bigquery_raw_json_value(
    result: &BigQueryQueryResult,
) -> Result<Option<Vec<u8>>, String> {
    extract_raw_json_value(
        result.columns.len(),
        &result.rows,
        |row| row.first(),
        |cell| match cell {
            BigQueryCellValue::Json(s) | BigQueryCellValue::String(s) => Some(s.as_str()),
            _ => None,
        },
        |other, out| emit_bigquery_cell(other, |c| write_json_cell(out, c)),
    )
}

#[cfg(any(feature = "pyo3", test))]
fn write_bigquery_msgpack_cell(out: &mut Vec<u8>, cell: &BigQueryCellValue) -> Result<(), String> {
    match cell {
        BigQueryCellValue::Null => out.push(0xc0),
        BigQueryCellValue::Bool(b) => out.push(if *b { 0xc3 } else { 0xc2 }),
        BigQueryCellValue::Int64(v) => write_mp_i64(out, *v),
        BigQueryCellValue::Float64(v) => write_mp_f64(out, *v),
        BigQueryCellValue::String(s) => write_mp_str_checked(out, s)?,
        BigQueryCellValue::Bytes(b) => write_mp_bin_checked(out, b)?,
        BigQueryCellValue::Json(s) => {
            check_mp_len(s.len())?;
            stream_json_to_msgpack(out, s.as_bytes())?;
        }
        BigQueryCellValue::Array(items) => {
            check_mp_len(items.len())?;
            write_mp_array_hdr(out, items.len());
            for item in items {
                write_bigquery_msgpack_cell(out, item)?;
            }
        }
        BigQueryCellValue::Struct(fields) => {
            check_mp_len(fields.len())?;
            write_mp_map_hdr(out, fields.len());
            for (name, value) in fields {
                write_mp_str_checked(out, name)?;
                write_bigquery_msgpack_cell(out, value)?;
            }
        }
    }
    Ok(())
}

#[cfg(any(feature = "pyo3", test))]
fn encode_bigquery_rows_msgpack(result: &BigQueryQueryResult) -> Result<Vec<u8>, String> {
    let rows = result.rows.len();
    let col_count = result.columns.len();
    check_mp_len(rows)?;
    check_mp_len(col_count)?;
    let mut key_bytes = Vec::with_capacity(col_count.saturating_mul(16));
    let mut key_ranges = Vec::with_capacity(col_count);
    for name in &result.columns {
        let start = key_bytes.len();
        write_mp_str_checked(&mut key_bytes, name)?;
        key_ranges.push((start, key_bytes.len()));
    }
    let mut out = Vec::with_capacity(
        rows.saturating_mul(key_bytes.len().saturating_add(col_count.saturating_mul(8)))
            .saturating_add(5)
            .min(16 * 1024 * 1024),
    );
    write_mp_array_hdr(&mut out, rows);
    for row in &result.rows {
        if row.len() != col_count {
            return Err(format!(
                "Row has {} cells for {col_count} columns",
                row.len()
            ));
        }
        write_mp_map_hdr(&mut out, col_count);
        for (cell, &(start, end)) in row.iter().zip(&key_ranges) {
            out.extend_from_slice(&key_bytes[start..end]);
            write_bigquery_msgpack_cell(&mut out, cell)?;
        }
    }
    Ok(out)
}

#[cfg(any(feature = "pyo3", test))]
fn encode_bigquery_wire(result: &BigQueryQueryResult, query: WireQuery) -> WireResult {
    let row_count = if result.columns.is_empty() {
        result
            .num_dml_affected_rows
            .map(|n| n.max(0) as u64)
            .unwrap_or(result.total_rows)
    } else {
        result.rows.len() as u64
    };
    if matches!(query, WireQuery::Rows(WireOutputFormat::MsgPackBytes))
        && result.rows.iter().any(|row| {
            row.iter().any(|cell| {
                matches!(
                    cell,
                    BigQueryCellValue::Array(_) | BigQueryCellValue::Struct(_)
                )
            })
        })
    {
        return WireResult {
            payload: encode_bigquery_rows_msgpack(result).map(Some),
            format: WireOutputFormat::MsgPackBytes,
            row_count,
        };
    }
    let encoder = BigQueryResultWireEncoder { result };
    encode_wire_result(&encoder, row_count, query, || {
        extract_bigquery_raw_json_value(result)
    })
}

#[cfg(any(feature = "pyo3", test))]
fn build_wire_query_options(
    config: &BigQueryClientConfig,
    session_id: Option<String>,
    destination_table: Option<String>,
    write_disposition: Option<String>,
    maximum_bytes_billed: Option<i64>,
    job_timeout_ms: Option<u64>,
    priority: Option<String>,
    labels: Option<HashMap<String, String>>,
) -> BigQueryQueryOptions {
    BigQueryQueryOptions {
        session_id,
        create_session: false,
        dry_run: false,
        destination_table,
        write_disposition,
        maximum_bytes_billed: maximum_bytes_billed.or(config.maximum_bytes_billed),
        job_timeout_ms: job_timeout_ms.or(config.job_timeout_ms),
        priority: priority.or_else(|| config.priority.clone()),
        labels: labels.unwrap_or_default(),
        max_results: None,
    }
}

#[cfg(feature = "pyo3")]
impl SyncBigQueryClient {
    fn fetch_wire(
        &self,
        py: Python<'_>,
        sql: &str,
        params_json: Option<&str>,
        opts: BigQueryQueryOptions,
        status: i64,
        query: WireQuery,
    ) -> PyResult<Py<PyAny>> {
        let status = raw_status(status)?;
        self.inner
            .ensure_open()
            .map_err(|e| bigquery_error_to_py(py, e))?;
        let params =
            parse_query_parameters_json(params_json).map_err(|e| bigquery_error_to_py(py, e))?;
        let encoded = py
            .detach(|| {
                block_on_db(async {
                    let res = self.inner.query_with_options(sql, &params, &opts).await?;
                    Ok(encode_bigquery_wire(&res, query))
                })
            })
            .map_err(|e| bigquery_error_to_py(py, e))?;
        encoded.into_response(py, status)
    }
}

#[cfg(feature = "pyo3")]
impl_bigquery_client_pymethods!(
    SyncBigQueryClient,
    cursor = SyncBigQueryCursor,
    wire_ret = Py<PyAny>,
    extra = {
        #[pyo3(signature = (
        sql,
        params_json=None,
        session_id=None,
        create_session=false,
        destination_table=None,
        write_disposition=None,
        maximum_bytes_billed=None,
        job_timeout_ms=None,
        priority=None,
        labels=None
    ))]
        fn query(
            &self,
            py: Python<'_>,
            sql: &str,
            params_json: Option<&str>,
            session_id: Option<String>,
            create_session: bool,
            destination_table: Option<String>,
            write_disposition: Option<String>,
            maximum_bytes_billed: Option<i64>,
            job_timeout_ms: Option<u64>,
            priority: Option<String>,
            labels: Option<HashMap<String, String>>,
        ) -> PyResult<Py<PyAny>> {
            self.inner
                .ensure_open()
                .map_err(|e| bigquery_error_to_py(py, e))?;
            let params = parse_query_parameters_json(params_json)
                .map_err(|e| bigquery_error_to_py(py, e))?;
            let opts = BigQueryQueryOptions {
                session_id,
                create_session,
                dry_run: false,
                destination_table,
                write_disposition,
                maximum_bytes_billed,
                job_timeout_ms,
                max_results: None,
                priority,
                labels: labels.unwrap_or_default(),
            };
            let res = py
                .detach(|| block_on_db(self.inner.query_with_options(sql, &params, &opts)))
                .map_err(|e| bigquery_error_to_py(py, e))?;
            query_result_to_py(py, res)
        }

        #[pyo3(signature = (sql, params_json=None))]
        fn dry_run(
            &self,
            py: Python<'_>,
            sql: &str,
            params_json: Option<&str>,
        ) -> PyResult<Py<PyAny>> {
            self.inner
                .ensure_open()
                .map_err(|e| bigquery_error_to_py(py, e))?;
            let params = parse_query_parameters_json(params_json)
                .map_err(|e| bigquery_error_to_py(py, e))?;
            let res = py
                .detach(|| block_on_db(self.inner.dry_run(sql, &params)))
                .map_err(|e| bigquery_error_to_py(py, e))?;
            dry_run_result_to_py(py, res)
        }

        #[pyo3(signature = (
            sql,
            params_json=None,
            session_id=None,
            create_session=false,
            destination_table=None,
            write_disposition=None,
            maximum_bytes_billed=None,
            job_timeout_ms=None,
            priority=None,
            labels=None
        ))]
        fn submit_query_job_and_wait(
            &self,
            py: Python<'_>,
            sql: &str,
            params_json: Option<&str>,
            session_id: Option<String>,
            create_session: bool,
            destination_table: Option<String>,
            write_disposition: Option<String>,
            maximum_bytes_billed: Option<i64>,
            job_timeout_ms: Option<u64>,
            priority: Option<String>,
            labels: Option<HashMap<String, String>>,
        ) -> PyResult<Py<PyAny>> {
            self.inner
                .ensure_open()
                .map_err(|e| bigquery_error_to_py(py, e))?;
            let params = parse_query_parameters_json(params_json)
                .map_err(|e| bigquery_error_to_py(py, e))?;
            let opts = BigQueryQueryOptions {
                session_id,
                create_session,
                dry_run: false,
                destination_table,
                write_disposition,
                maximum_bytes_billed,
                job_timeout_ms,
                max_results: None,
                priority,
                labels: labels.unwrap_or_default(),
            };
            let res = py
                .detach(|| block_on_db(self.inner.submit_query_job_and_wait(sql, &params, &opts)))
                .map_err(|e| bigquery_error_to_py(py, e))?;
            destination_table_ref_to_py(py, res)
        }

        #[pyo3(signature = (job_id, *, project_id=None, location=None))]
        fn cancel_job(
            &self,
            py: Python<'_>,
            job_id: &str,
            project_id: Option<String>,
            location: Option<String>,
        ) -> PyResult<Py<PyAny>> {
            self.inner
                .ensure_open()
                .map_err(|e| bigquery_error_to_py(py, e))?;
            let proj = project_id.as_deref().unwrap_or("");
            let res = py
                .detach(|| block_on_db(self.inner.cancel_job(proj, location.as_deref(), job_id)))
                .map_err(|e| bigquery_error_to_py(py, e))?;
            cancel_job_result_to_py(py, res)
        }

        #[pyo3(signature = (
        project_id,
        dataset_id,
        table_id,
        selected_fields=None,
        row_restriction=None,
        max_streams=4,
        compression="LZ4_FRAME",
        snapshot_time_unix_micros=None
    ))]
        fn read_table_arrow(
            &self,
            py: Python<'_>,
            project_id: &str,
            dataset_id: &str,
            table_id: &str,
            selected_fields: Option<Vec<String>>,
            row_restriction: Option<String>,
            max_streams: i32,
            compression: &str,
            snapshot_time_unix_micros: Option<i64>,
        ) -> PyResult<Py<PyAny>> {
            self.inner
                .ensure_open()
                .map_err(|e| bigquery_error_to_py(py, e))?;
            let codec = BigQueryArrowCompression::from_str_opt(Some(compression))
                .map_err(|e| bigquery_error_to_py(py, e))?;
            let fields = selected_fields.unwrap_or_default();
            let (shm_name, byte_len, row_count, region) = py
                .detach(|| {
                    block_on_db(self.inner.read_table_to_shm_arrow_with_options(
                        project_id,
                        dataset_id,
                        table_id,
                        &fields,
                        row_restriction.as_deref(),
                        max_streams,
                        codec,
                        snapshot_time_unix_micros,
                    ))
                })
                .map_err(|e| bigquery_error_to_py(py, e))?;
            construct_py_arrow_cursor(py, &shm_name, byte_len, row_count, region)
        }

        #[pyo3(signature = (parent_table, arrow_ipc_bytes, mode="_default", *, columns=None))]
        fn append_arrow(
            &self,
            py: Python<'_>,
            parent_table: &str,
            arrow_ipc_bytes: &Bound<'_, PyAny>,
            mode: &str,
            columns: Option<Vec<String>>,
        ) -> PyResult<Py<PyAny>> {
            self.inner
                .ensure_open()
                .map_err(|e| bigquery_error_to_py(py, e))?;
            let source = extract_arrow_append_source(py, arrow_ipc_bytes)?;
            let res = py
                .detach(|| match source {
                    BigQueryArrowSource::Ffi(ffi) => {
                        block_on_db(
                            self.inner
                                .append_arrow_ffi(parent_table, ffi, columns, mode),
                        )
                    }
                    BigQueryArrowSource::IpcBytes(payload) => {
                        block_on_db(self.inner.append_arrow_stream_bytes_with_columns(
                            parent_table,
                            payload,
                            columns.as_deref(),
                            mode,
                        ))
                    }
                })
                .map_err(|e| bigquery_error_to_py(py, e))?;
            append_result_to_py(py, res)
        }
    }
);

/// Asynchronous pure-Rust Google Cloud BigQuery client exposed to Python (`vertebra.db.adapters.bigquery._native.AsyncBigQueryClient`).
#[cfg(feature = "pyo3")]
#[pyclass(
    name = "AsyncBigQueryClient",
    module = "vertebra.db.adapters.bigquery._native",
    frozen,
    immutable_type,
    weakref
)]
pub struct AsyncBigQueryClient {
    inner: Arc<NativeBigQueryClient>,
}

#[cfg(feature = "pyo3")]
impl AsyncBigQueryClient {
    fn fetch_wire(
        &self,
        py: Python<'_>,
        sql: &str,
        params_json: Option<&str>,
        opts: BigQueryQueryOptions,
        status: i64,
        query: WireQuery,
    ) -> PyResult<TaskAwaitable> {
        let status = raw_status(status)?;
        self.inner
            .ensure_open()
            .map_err(|e| bigquery_error_to_py(py, e))?;
        let params =
            parse_query_parameters_json(params_json).map_err(|e| bigquery_error_to_py(py, e))?;
        let sql = sql.to_owned();
        let client = Arc::clone(&self.inner);
        spawn_rust_db_task_with_attr(
            py,
            async move {
                let res = client.query_with_options(&sql, &params, &opts).await?;
                Ok(encode_bigquery_wire(&res, query))
            },
            move |py, encoded| encoded.into_response(py, status),
            bigquery_error_to_py,
            BIGQUERY_COMPLETION_DRAINER_ATTR,
        )
    }
}

#[cfg(feature = "pyo3")]
impl_bigquery_client_pymethods!(
    AsyncBigQueryClient,
    cursor = AsyncBigQueryCursor,
    wire_ret = TaskAwaitable,
    extra = {
        #[pyo3(signature = (
        sql,
        params_json=None,
        session_id=None,
        create_session=false,
        destination_table=None,
        write_disposition=None,
        maximum_bytes_billed=None,
        job_timeout_ms=None,
        priority=None,
        labels=None
    ))]
        fn query(
            &self,
            py: Python<'_>,
            sql: String,
            params_json: Option<String>,
            session_id: Option<String>,
            create_session: bool,
            destination_table: Option<String>,
            write_disposition: Option<String>,
            maximum_bytes_billed: Option<i64>,
            job_timeout_ms: Option<u64>,
            priority: Option<String>,
            labels: Option<HashMap<String, String>>,
        ) -> PyResult<TaskAwaitable> {
            self.inner
                .ensure_open()
                .map_err(|e| bigquery_error_to_py(py, e))?;
            let params = parse_query_parameters_json(params_json.as_deref())
                .map_err(|e| bigquery_error_to_py(py, e))?;
            let opts = BigQueryQueryOptions {
                session_id,
                create_session,
                dry_run: false,
                destination_table,
                write_disposition,
                maximum_bytes_billed,
                job_timeout_ms,
                max_results: None,
                priority,
                labels: labels.unwrap_or_default(),
            };
            let client = Arc::clone(&self.inner);
            spawn_rust_db_task_with_attr(
                py,
                async move { client.query_with_options(&sql, &params, &opts).await },
                query_result_to_py,
                bigquery_error_to_py,
                BIGQUERY_COMPLETION_DRAINER_ATTR,
            )
        }

        #[pyo3(signature = (sql, params_json=None))]
        fn dry_run(
            &self,
            py: Python<'_>,
            sql: String,
            params_json: Option<String>,
        ) -> PyResult<TaskAwaitable> {
            self.inner
                .ensure_open()
                .map_err(|e| bigquery_error_to_py(py, e))?;
            let params = parse_query_parameters_json(params_json.as_deref())
                .map_err(|e| bigquery_error_to_py(py, e))?;
            let client = Arc::clone(&self.inner);
            spawn_rust_db_task_with_attr(
                py,
                async move { client.dry_run(&sql, &params).await },
                dry_run_result_to_py,
                bigquery_error_to_py,
                BIGQUERY_COMPLETION_DRAINER_ATTR,
            )
        }

        #[pyo3(signature = (
            sql,
            params_json=None,
            session_id=None,
            create_session=false,
            destination_table=None,
            write_disposition=None,
            maximum_bytes_billed=None,
            job_timeout_ms=None,
            priority=None,
            labels=None
        ))]
        fn submit_query_job_and_wait(
            &self,
            py: Python<'_>,
            sql: String,
            params_json: Option<String>,
            session_id: Option<String>,
            create_session: bool,
            destination_table: Option<String>,
            write_disposition: Option<String>,
            maximum_bytes_billed: Option<i64>,
            job_timeout_ms: Option<u64>,
            priority: Option<String>,
            labels: Option<HashMap<String, String>>,
        ) -> PyResult<TaskAwaitable> {
            self.inner
                .ensure_open()
                .map_err(|e| bigquery_error_to_py(py, e))?;
            let params = parse_query_parameters_json(params_json.as_deref())
                .map_err(|e| bigquery_error_to_py(py, e))?;
            let opts = BigQueryQueryOptions {
                session_id,
                create_session,
                dry_run: false,
                destination_table,
                write_disposition,
                maximum_bytes_billed,
                job_timeout_ms,
                max_results: None,
                priority,
                labels: labels.unwrap_or_default(),
            };
            let client = Arc::clone(&self.inner);
            spawn_rust_db_task_with_attr(
                py,
                async move { client.submit_query_job_and_wait(&sql, &params, &opts).await },
                destination_table_ref_to_py,
                bigquery_error_to_py,
                BIGQUERY_COMPLETION_DRAINER_ATTR,
            )
        }

        #[pyo3(signature = (job_id, *, project_id=None, location=None))]
        fn cancel_job(
            &self,
            py: Python<'_>,
            job_id: String,
            project_id: Option<String>,
            location: Option<String>,
        ) -> PyResult<TaskAwaitable> {
            self.inner
                .ensure_open()
                .map_err(|e| bigquery_error_to_py(py, e))?;
            let client = Arc::clone(&self.inner);
            spawn_rust_db_task_with_attr(
                py,
                async move {
                    client
                        .cancel_job(
                            project_id.as_deref().unwrap_or(""),
                            location.as_deref(),
                            &job_id,
                        )
                        .await
                },
                cancel_job_result_to_py,
                bigquery_error_to_py,
                BIGQUERY_COMPLETION_DRAINER_ATTR,
            )
        }

        #[pyo3(signature = (
        project_id,
        dataset_id,
        table_id,
        selected_fields=None,
        row_restriction=None,
        max_streams=4,
        compression="LZ4_FRAME",
        snapshot_time_unix_micros=None
    ))]
        fn read_table_arrow(
            &self,
            py: Python<'_>,
            project_id: String,
            dataset_id: String,
            table_id: String,
            selected_fields: Option<Vec<String>>,
            row_restriction: Option<String>,
            max_streams: i32,
            compression: &str,
            snapshot_time_unix_micros: Option<i64>,
        ) -> PyResult<TaskAwaitable> {
            self.inner
                .ensure_open()
                .map_err(|e| bigquery_error_to_py(py, e))?;
            let codec = BigQueryArrowCompression::from_str_opt(Some(compression))
                .map_err(|e| bigquery_error_to_py(py, e))?;
            let fields = selected_fields.unwrap_or_default();
            let client = Arc::clone(&self.inner);
            spawn_rust_db_task_with_attr(
                py,
                async move {
                    client
                        .read_table_to_shm_arrow_with_options(
                            &project_id,
                            &dataset_id,
                            &table_id,
                            &fields,
                            row_restriction.as_deref(),
                            max_streams,
                            codec,
                            snapshot_time_unix_micros,
                        )
                        .await
                },
                |py, (shm_name, byte_len, row_count, region)| {
                    construct_py_arrow_cursor(py, &shm_name, byte_len, row_count, region)
                },
                bigquery_error_to_py,
                BIGQUERY_COMPLETION_DRAINER_ATTR,
            )
        }

        #[pyo3(signature = (parent_table, arrow_ipc_bytes, mode="_default", *, columns=None))]
        fn append_arrow(
            &self,
            py: Python<'_>,
            parent_table: String,
            arrow_ipc_bytes: &Bound<'_, PyAny>,
            mode: &str,
            columns: Option<Vec<String>>,
        ) -> PyResult<TaskAwaitable> {
            self.inner
                .ensure_open()
                .map_err(|e| bigquery_error_to_py(py, e))?;
            let source = extract_arrow_append_source(py, arrow_ipc_bytes)?;
            let client = Arc::clone(&self.inner);
            let mode_owned = mode.to_string();
            spawn_rust_db_task_with_attr(
                py,
                async move {
                    match source {
                        BigQueryArrowSource::Ffi(ffi) => {
                            client
                                .append_arrow_ffi(&parent_table, ffi, columns, &mode_owned)
                                .await
                        }
                        BigQueryArrowSource::IpcBytes(payload) => {
                            client
                                .append_arrow_stream_bytes_with_columns(
                                    &parent_table,
                                    payload,
                                    columns.as_deref(),
                                    &mode_owned,
                                )
                                .await
                        }
                    }
                },
                append_result_to_py,
                bigquery_error_to_py,
                BIGQUERY_COMPLETION_DRAINER_ATTR,
            )
        }
    }
);

#[cfg(feature = "pyo3")]
#[pymodule(name = "_native", gil_used = false)]
pub fn _bigquery(m: &Bound<'_, PyModule>) -> PyResult<()> {
    vertebra_db::py_async::configure_runtime(vertebra_db::py_async::RuntimeConfig {
        label: "bigquery",
        default_workers: None,
        max_blocking_threads: None,
    });
    m.add("__version__", env!("CARGO_PKG_VERSION"))?;
    m.add("FREE_THREADED", FREE_THREADED)?;
    m.add("GIL_USED", false)?;
    m.add_function(wrap_pyfunction!(broker::broker_engine_capsule, m)?)?;
    m.add_class::<SyncBigQueryClient>()?;
    m.add_class::<AsyncBigQueryClient>()?;
    cursor::register(m)?;
    m.add(
        "__all__",
        vec![
            "FREE_THREADED",
            "GIL_USED",
            "AsyncBigQueryClient",
            "AsyncBigQueryCursor",
            "SyncBigQueryClient",
            "SyncBigQueryCursor",
            "__version__",
            "broker_engine_capsule",
        ],
    )?;
    Ok(())
}

#[cfg(test)]
mod wire_encode_tests {
    use super::*;

    #[test]
    fn encodes_bigquery_rows_nested_and_raw_value() {
        let result = BigQueryQueryResult {
            columns: vec!["id".to_owned(), "tags".to_owned(), "doc".to_owned()],
            schema: vec![],
            rows: vec![vec![
                BigQueryCellValue::Int64(3),
                BigQueryCellValue::Array(vec![
                    BigQueryCellValue::String("a".to_owned()),
                    BigQueryCellValue::Null,
                ]),
                BigQueryCellValue::Json(r#"{"k":1}"#.to_owned()),
            ]],
            total_rows: 1,
            total_bytes_processed: 0,
            total_bytes_billed: 0,
            slot_ms: 0,
            cache_hit: false,
            job_id: None,
            session_id: None,
            num_dml_affected_rows: None,
        };
        let json = encode_bigquery_wire(&result, WireQuery::Rows(WireOutputFormat::JsonBytes));
        assert_eq!(json.row_count, 1);
        assert_eq!(
            String::from_utf8(json.payload.unwrap().unwrap()).unwrap(),
            r#"[{"id":3,"tags":["a",null],"doc":{"k":1}}]"#
        );
        let mp = encode_bigquery_wire(&result, WireQuery::Rows(WireOutputFormat::MsgPackBytes));
        assert!(!mp.payload.unwrap().unwrap().is_empty());
    }

    #[test]
    fn encodes_bigquery_nested_bytes_as_msgpack_bin_and_json_base64() {
        let result = BigQueryQueryResult {
            columns: vec!["a".to_owned(), "s".to_owned()],
            schema: vec![],
            rows: vec![vec![
                BigQueryCellValue::Array(vec![BigQueryCellValue::Bytes(vec![0x00, 0x01, 0xff])]),
                BigQueryCellValue::Struct(vec![
                    ("b".to_owned(), BigQueryCellValue::Bytes(b"hi".to_vec())),
                    (
                        "j".to_owned(),
                        BigQueryCellValue::Json(r#"{"k":1}"#.to_owned()),
                    ),
                ]),
            ]],
            total_rows: 1,
            total_bytes_processed: 0,
            total_bytes_billed: 0,
            slot_ms: 0,
            cache_hit: false,
            job_id: None,
            session_id: None,
            num_dml_affected_rows: None,
        };
        let json = encode_bigquery_wire(&result, WireQuery::Rows(WireOutputFormat::JsonBytes));
        assert_eq!(
            String::from_utf8(json.payload.unwrap().unwrap()).unwrap(),
            r#"[{"a":["AAH/"],"s":{"b":"aGk=","j":{"k":1}}}]"#
        );

        let mp = encode_bigquery_wire(&result, WireQuery::Rows(WireOutputFormat::MsgPackBytes))
            .payload
            .unwrap()
            .unwrap();
        let expected: Vec<u8> = vec![
            0x91, // array(1)
            0x82, // map(2)
            0xa1, b'a', // "a"
            0x91, // array(1)
            0xc4, 0x03, 0x00, 0x01, 0xff, // bin8(3)
            0xa1, b's', // "s"
            0x82, // map(2)
            0xa1, b'b', // "b"
            0xc4, 0x02, b'h', b'i', // bin8(2)
            0xa1, b'j', // "j"
            0x81, 0xa1, b'k', 0x01, // {"k": 1}
        ];
        assert_eq!(mp, expected);
    }

    #[test]
    fn build_wire_query_options_inherits_config_defaults_and_applies_overrides() {
        let mut cfg = BigQueryClientConfig::new("proj");
        cfg.maximum_bytes_billed = Some(1_024);
        cfg.job_timeout_ms = Some(5_000);
        cfg.priority = Some("BATCH".to_owned());

        let inherited = build_wire_query_options(&cfg, None, None, None, None, None, None, None);
        assert_eq!(inherited.session_id, None);
        assert!(!inherited.create_session);
        assert!(!inherited.dry_run);
        assert_eq!(inherited.maximum_bytes_billed, Some(1_024));
        assert_eq!(inherited.job_timeout_ms, Some(5_000));
        assert_eq!(inherited.priority.as_deref(), Some("BATCH"));
        assert!(inherited.labels.is_empty());

        let labels = HashMap::from([("env".to_owned(), "test".to_owned())]);
        let overridden = build_wire_query_options(
            &cfg,
            Some("sess-1".to_owned()),
            Some("ds.out".to_owned()),
            Some("WRITE_TRUNCATE".to_owned()),
            Some(2_048),
            Some(9_000),
            Some("INTERACTIVE".to_owned()),
            Some(labels.clone()),
        );
        assert_eq!(overridden.session_id.as_deref(), Some("sess-1"));
        assert_eq!(overridden.destination_table.as_deref(), Some("ds.out"));
        assert_eq!(
            overridden.write_disposition.as_deref(),
            Some("WRITE_TRUNCATE")
        );
        assert_eq!(overridden.maximum_bytes_billed, Some(2_048));
        assert_eq!(overridden.job_timeout_ms, Some(9_000));
        assert_eq!(overridden.priority.as_deref(), Some("INTERACTIVE"));
        assert_eq!(overridden.labels, labels);
    }
}
