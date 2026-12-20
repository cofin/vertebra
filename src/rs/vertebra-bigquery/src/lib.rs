//! `vertebra-bigquery` crate and `vertebra.db.adapters.bigquery._native` PyO3 extension module.

pub mod arrow_ipc;
pub mod client;
pub mod codec;
pub mod cursor;
pub mod errors;

use std::collections::HashMap;
use std::sync::Arc;

use bytes::Bytes;
use pyo3::exceptions::{PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::pybacked::PyBackedBytes;
use pyo3::types::{PyBytes, PyDict, PyList};
use vertebra_core::TlsProfile;
use vertebra_core::gcp_auth::SharedGcpTokenCacheHandle;
use vertebra_db::arrow_ffi::{ArrowFfiInput, try_extract_arrow_ffi};
use vertebra_db::gcp::extract_token_cache_handle;
use vertebra_db::py_async::{
    TaskAwaitable, WireResult, block_on_db, construct_py_arrow_cursor, raw_status,
    spawn_rust_db_task_with_attr,
};
use vertebra_db::py_bytes::copy_contiguous_buffer;
use vertebra_db::wire_encode::{
    RowWireEncoder, WireCell, WireCellSink, WireOutputFormat, WireQuery, encode_rows,
    validate_json, write_json_cell,
};

use crate::client::{
    BigQueryClient as NativeBigQueryClient, BigQueryClientConfig, parse_tls_profile,
};
use crate::codec::{
    BigQueryAppendResult, BigQueryArrowCompression, BigQueryCellValue, BigQueryDryRunResult,
    BigQueryFieldSchema, BigQueryQueryOptions, BigQueryQueryResult, parse_query_parameters_json,
};
use crate::cursor::{
    AsyncBigQueryCursor, CursorQueryOptions, SyncBigQueryCursor, cursor_interface_err,
    cursor_not_supported_err, extract_labels,
};
use crate::errors::bigquery_error_to_py;

pub(crate) const BIGQUERY_COMPLETION_DRAINER_ATTR: &str = "_vertebra_bigquery_completion_drainer";

pub use vertebra_db::py_broker::FREE_THREADED;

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

fn append_result_to_py(py: Python<'_>, res: BigQueryAppendResult) -> PyResult<Py<PyAny>> {
    let dict = PyDict::new(py);
    dict.set_item("appended_rows", res.appended_rows)?;
    dict.set_item("write_stream", res.write_stream)?;
    Ok(dict.into_any().unbind())
}

enum BigQueryArrowSource {
    Ffi(ArrowFfiInput),
    IpcBytes(Bytes),
}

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

macro_rules! impl_bigquery_client_pymethods {
    (
        $client:ident,
        cursor = $cursor:ident,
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

            $($extra)*
        }
    };
}

/// Synchronous pure-Rust Google Cloud BigQuery client exposed to Python (`vertebra.db.adapters.bigquery._native.SyncBigQueryClient`).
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

struct BigQueryResultWireEncoder<'a> {
    result: &'a BigQueryQueryResult,
}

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

fn extract_bigquery_raw_json_value(
    result: &BigQueryQueryResult,
) -> Result<Option<Vec<u8>>, String> {
    if result.rows.is_empty() {
        return Ok(None);
    }
    if result.columns.len() != 1 || result.rows.len() > 1 {
        return Err("Expected one column and at most one row for a JSON value".to_owned());
    }
    let Some(cell) = result.rows[0].first() else {
        return Err("Expected one JSON column".to_owned());
    };
    let data = match cell {
        BigQueryCellValue::Json(s) | BigQueryCellValue::String(s) => {
            validate_json(s.as_bytes())?;
            s.as_bytes().to_vec()
        }
        other => {
            let mut out = Vec::new();
            emit_bigquery_cell(other, |c| write_json_cell(&mut out, c))?;
            out
        }
    };
    Ok(Some(data))
}

fn encode_bigquery_wire(result: &BigQueryQueryResult, query: WireQuery) -> WireResult {
    let row_count = if result.columns.is_empty() {
        result
            .num_dml_affected_rows
            .map(|n| n.max(0) as u64)
            .unwrap_or(result.total_rows)
    } else {
        result.rows.len() as u64
    };
    let encoder = BigQueryResultWireEncoder { result };
    let (format, payload) = match query {
        WireQuery::Rows(format) => (format, encode_rows(&encoder, format).map(Some)),
        WireQuery::JsonValue => (
            WireOutputFormat::JsonBytes,
            extract_bigquery_raw_json_value(result),
        ),
    };
    WireResult {
        payload,
        format,
        row_count,
    }
}

impl SyncBigQueryClient {
    fn fetch_wire(
        &self,
        py: Python<'_>,
        sql: &str,
        params_json: Option<&str>,
        status: i64,
        query: WireQuery,
    ) -> PyResult<Py<PyAny>> {
        let status = raw_status(status)?;
        self.inner
            .ensure_open()
            .map_err(|e| bigquery_error_to_py(py, e))?;
        let params =
            parse_query_parameters_json(params_json).map_err(|e| bigquery_error_to_py(py, e))?;
        let opts = BigQueryQueryOptions::default();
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

impl_bigquery_client_pymethods!(
    SyncBigQueryClient,
    cursor = SyncBigQueryCursor,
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

        #[pyo3(signature = (sql, params_json=None, *, status=200))]
        fn fetch_json_bytes(
            &self,
            py: Python<'_>,
            sql: &str,
            params_json: Option<&str>,
            status: i64,
        ) -> PyResult<Py<PyAny>> {
            self.fetch_wire(
                py,
                sql,
                params_json,
                status,
                WireQuery::Rows(WireOutputFormat::JsonBytes),
            )
        }

        #[pyo3(signature = (sql, params_json=None, *, status=200))]
        fn fetch_msgpack_bytes(
            &self,
            py: Python<'_>,
            sql: &str,
            params_json: Option<&str>,
            status: i64,
        ) -> PyResult<Py<PyAny>> {
            self.fetch_wire(
                py,
                sql,
                params_json,
                status,
                WireQuery::Rows(WireOutputFormat::MsgPackBytes),
            )
        }

        #[pyo3(signature = (sql, params_json=None, *, status=200))]
        fn fetch_raw_json_value(
            &self,
            py: Python<'_>,
            sql: &str,
            params_json: Option<&str>,
            status: i64,
        ) -> PyResult<Py<PyAny>> {
            self.fetch_wire(py, sql, params_json, status, WireQuery::JsonValue)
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
        project_id,
        dataset_id,
        table_id,
        selected_fields=None,
        row_restriction=None,
        max_streams=4,
        compression="LZ4_FRAME"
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
        ) -> PyResult<Py<PyAny>> {
            self.inner
                .ensure_open()
                .map_err(|e| bigquery_error_to_py(py, e))?;
            let codec = BigQueryArrowCompression::from_str_opt(Some(compression))
                .map_err(|e| bigquery_error_to_py(py, e))?;
            let fields = selected_fields.unwrap_or_default();
            let (shm_name, byte_len, row_count, region) = py
                .detach(|| {
                    block_on_db(self.inner.read_table_to_shm_arrow_with_compression(
                        project_id,
                        dataset_id,
                        table_id,
                        &fields,
                        row_restriction.as_deref(),
                        max_streams,
                        codec,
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

impl AsyncBigQueryClient {
    fn fetch_wire(
        &self,
        py: Python<'_>,
        sql: String,
        params_json: Option<String>,
        status: i64,
        query: WireQuery,
    ) -> PyResult<TaskAwaitable> {
        let status = raw_status(status)?;
        self.inner
            .ensure_open()
            .map_err(|e| bigquery_error_to_py(py, e))?;
        let params = parse_query_parameters_json(params_json.as_deref())
            .map_err(|e| bigquery_error_to_py(py, e))?;
        let opts = BigQueryQueryOptions::default();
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

impl_bigquery_client_pymethods!(
    AsyncBigQueryClient,
    cursor = AsyncBigQueryCursor,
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

        #[pyo3(signature = (sql, params_json=None, *, status=200))]
        fn fetch_json_bytes(
            &self,
            py: Python<'_>,
            sql: String,
            params_json: Option<String>,
            status: i64,
        ) -> PyResult<TaskAwaitable> {
            self.fetch_wire(
                py,
                sql,
                params_json,
                status,
                WireQuery::Rows(WireOutputFormat::JsonBytes),
            )
        }

        #[pyo3(signature = (sql, params_json=None, *, status=200))]
        fn fetch_msgpack_bytes(
            &self,
            py: Python<'_>,
            sql: String,
            params_json: Option<String>,
            status: i64,
        ) -> PyResult<TaskAwaitable> {
            self.fetch_wire(
                py,
                sql,
                params_json,
                status,
                WireQuery::Rows(WireOutputFormat::MsgPackBytes),
            )
        }

        #[pyo3(signature = (sql, params_json=None, *, status=200))]
        fn fetch_raw_json_value(
            &self,
            py: Python<'_>,
            sql: String,
            params_json: Option<String>,
            status: i64,
        ) -> PyResult<TaskAwaitable> {
            self.fetch_wire(py, sql, params_json, status, WireQuery::JsonValue)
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
        project_id,
        dataset_id,
        table_id,
        selected_fields=None,
        row_restriction=None,
        max_streams=4,
        compression="LZ4_FRAME"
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
                        .read_table_to_shm_arrow_with_compression(
                            &project_id,
                            &dataset_id,
                            &table_id,
                            &fields,
                            row_restriction.as_deref(),
                            max_streams,
                            codec,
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

#[pymodule(name = "_native", gil_used = false)]
pub fn _bigquery(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add("__version__", env!("CARGO_PKG_VERSION"))?;
    m.add("FREE_THREADED", FREE_THREADED)?;
    m.add("GIL_USED", false)?;
    m.add_class::<SyncBigQueryClient>()?;
    m.add_class::<AsyncBigQueryClient>()?;
    cursor::register(m)?;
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
}
