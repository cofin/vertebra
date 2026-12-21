//! PyO3 client and transaction bindings for `vertebra.db.adapters.spanner._native`.

use std::collections::HashMap;
use std::sync::Arc;

use pyo3::exceptions::{PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::pybacked::PyBackedBytes;
use pyo3::types::{PyBytes, PyDict, PyList};
use vertebra_core::TlsProfile;
use vertebra_core::gcp_auth::SharedGcpTokenCacheHandle;
use vertebra_db::arrow_ffi::{ArrowFfiInput, try_extract_arrow_ffi};
use vertebra_db::gcp::extract_token_cache_handle;
use vertebra_db::py_async::{
    TaskAwaitable, WireResult, block_on_db, raw_status, spawn_rust_db_task_with_attr,
};
use vertebra_db::py_bytes::copy_contiguous_buffer;
use vertebra_db::wire_encode::{
    RowWireEncoder, WireCell, WireCellSink, WireOutputFormat, WireQuery, encode_rows,
    encode_rows_to_msgpack, validate_json, write_json_cell,
};

use crate::SPANNER_COMPLETION_DRAINER_ATTR;
use crate::arrow_ipc::decode_arrow_ipc_to_ffi_input;
use crate::client::{
    SpannerBeginTransactionOptions, SpannerClient as NativeSpannerClient, SpannerClientConfig,
    SpannerReadWriteTx, parse_tls_profile,
};
use crate::codec::{
    SpannerBatchWriteResult, SpannerCommitResult, SpannerDialect, SpannerQueryResult,
    SpannerStaleness, SpannerStructField, SpannerValue, parse_batch_dml_statements_json,
    parse_mutation_groups_json, parse_mutations_json, parse_spanner_parameters_json,
};
use crate::cursor::{
    AsyncSpannerCursor, CursorRpcOptions, CursorSource, SyncSpannerCursor, cursor_not_supported_err,
};
use crate::errors::spanner_error_to_py;

fn extract_spanner_arrow_input(
    py: Python<'_>,
    source: &Bound<'_, PyAny>,
) -> PyResult<ArrowFfiInput> {
    if let Some(ffi) = try_extract_arrow_ffi(py, source)? {
        return Ok(ffi);
    }
    if let Ok(backed) = source.extract::<PyBackedBytes>() {
        return decode_arrow_ipc_to_ffi_input(&backed).map_err(|e| spanner_error_to_py(py, e));
    }
    let bytes = match copy_contiguous_buffer(source) {
        Ok(Some(bytes)) => bytes,
        Ok(None) => {
            return Err(PyTypeError::new_err(format!(
                "a bytes-like object is required, not '{}'",
                source.get_type().name()?
            )));
        }
        Err(err) if err.is_instance_of::<PyValueError>(py) => {
            return Err(PyValueError::new_err(
                "Arrow IPC buffer must be C-contiguous",
            ));
        }
        Err(err) => return Err(err),
    };
    decode_arrow_ipc_to_ffi_input(&bytes).map_err(|e| spanner_error_to_py(py, e))
}

fn parse_staleness(mode: &str, ms_or_micros: i64) -> SpannerStaleness {
    match mode.trim().to_ascii_lowercase().as_str() {
        "exact_staleness" | "exact_staleness_ms" => {
            SpannerStaleness::ExactStalenessMs(ms_or_micros.max(0) as u64)
        }
        "max_staleness" | "max_staleness_ms" => {
            SpannerStaleness::MaxStalenessMs(ms_or_micros.max(0) as u64)
        }
        "read_timestamp" | "read_timestamp_micros" => {
            SpannerStaleness::ReadTimestampUnixMicros(ms_or_micros)
        }
        "min_read_timestamp" | "min_read_timestamp_micros" => {
            SpannerStaleness::MinReadTimestampUnixMicros(ms_or_micros)
        }
        _ => SpannerStaleness::Strong,
    }
}

pub(crate) fn spanner_val_to_py(py: Python<'_>, val: &SpannerValue) -> PyResult<Py<PyAny>> {
    match val {
        SpannerValue::Null => Ok(py.None()),
        SpannerValue::Bool(b) => Ok((*b).into_pyobject(py)?.to_owned().into_any().unbind()),
        SpannerValue::Int64(n) => Ok(n.into_pyobject(py)?.into_any().unbind()),
        SpannerValue::Float64(f) => Ok(f.into_pyobject(py)?.into_any().unbind()),
        SpannerValue::String(s)
        | SpannerValue::Json(s)
        | SpannerValue::Numeric(s)
        | SpannerValue::Timestamp(s)
        | SpannerValue::Date(s)
        | SpannerValue::Uuid(s) => Ok(s.into_pyobject(py)?.into_any().unbind()),
        SpannerValue::Bytes(b) => Ok(PyBytes::new(py, b).into_any().unbind()),
        SpannerValue::Array(items) => {
            let list = PyList::empty(py);
            for item in items {
                list.append(spanner_val_to_py(py, item)?)?;
            }
            Ok(list.into_any().unbind())
        }
        SpannerValue::Struct(fields) => {
            let dict = PyDict::new(py);
            for (k, v) in fields {
                dict.set_item(k, spanner_val_to_py(py, v)?)?;
            }
            Ok(dict.into_any().unbind())
        }
    }
}

fn struct_field_to_py(py: Python<'_>, f: &SpannerStructField) -> PyResult<Py<PyAny>> {
    let dict = PyDict::new(py);
    dict.set_item("name", &f.name)?;
    dict.set_item("type", f.field_type.code.as_str())?;
    Ok(dict.into_any().unbind())
}

fn query_result_to_py(py: Python<'_>, res: SpannerQueryResult) -> PyResult<Py<PyAny>> {
    let dict = PyDict::new(py);
    dict.set_item("columns", res.columns)?;

    let schema_list = PyList::empty(py);
    for f in &res.schema {
        schema_list.append(struct_field_to_py(py, f)?)?;
    }
    dict.set_item("schema", schema_list)?;

    let rows_list = PyList::empty(py);
    for row in &res.rows {
        let row_list = PyList::empty(py);
        for cell in row {
            row_list.append(spanner_val_to_py(py, cell)?)?;
        }
        rows_list.append(row_list)?;
    }
    dict.set_item("rows", rows_list)?;
    dict.set_item("row_count_exact", res.row_count_exact)?;
    dict.set_item("row_count_lower_bound", res.row_count_lower_bound)?;
    Ok(dict.into_any().unbind())
}

fn commit_result_to_py(py: Python<'_>, res: SpannerCommitResult) -> PyResult<Py<PyAny>> {
    let dict = PyDict::new(py);
    dict.set_item("commit_timestamp_micros", res.commit_timestamp_micros)?;
    dict.set_item("mutation_count", res.mutation_count)?;
    dict.set_item("retry_count", res.retry_count)?;
    Ok(dict.into_any().unbind())
}

fn batch_write_results_to_py(
    py: Python<'_>,
    items: Vec<SpannerBatchWriteResult>,
) -> PyResult<Py<PyAny>> {
    let list = PyList::empty(py);
    for item in items {
        let dict = PyDict::new(py);
        dict.set_item("indexes", item.indexes)?;
        dict.set_item("status_code", item.status_code)?;
        dict.set_item("status_message", item.status_message)?;
        dict.set_item("commit_timestamp_micros", item.commit_timestamp_micros)?;
        list.append(dict)?;
    }
    Ok(list.into_any().unbind())
}

struct SpannerClientInitArgs<'a> {
    database: String,
    database_role: Option<String>,
    endpoint: Option<String>,
    dialect: &'a str,
    pool_size: usize,
    route_to_leader_enabled: bool,
    max_commit_delay_ms: Option<u64>,
    auth_options: Option<HashMap<String, String>>,
    admin_endpoint: Option<String>,
    ca_pem: Option<Vec<u8>>,
    token_cache: Option<SharedGcpTokenCacheHandle>,
    tls_profile: TlsProfile,
}

fn build_spanner_config(args: SpannerClientInitArgs<'_>) -> SpannerClientConfig {
    let mut cfg = SpannerClientConfig::new(args.database);
    cfg.database_role = args.database_role.filter(|s| !s.trim().is_empty());
    if let Some(ep) = args.endpoint.filter(|s| !s.trim().is_empty()) {
        cfg.endpoint = ep;
    }
    cfg.dialect = SpannerDialect::from_str_opt(Some(args.dialect));
    cfg.pool_size = args.pool_size.max(1);
    cfg.route_to_leader_enabled = args.route_to_leader_enabled;
    cfg.max_commit_delay_ms = args.max_commit_delay_ms;
    if let Some(auth) = args.auth_options {
        cfg.auth_options = auth;
    }
    cfg.token_cache = args.token_cache;
    cfg.admin_endpoint = args.admin_endpoint.filter(|s| !s.trim().is_empty());
    cfg.ca_pem = args.ca_pem;
    cfg.tls_profile = args.tls_profile;
    cfg
}

fn build_spanner_cursor_options(
    py: Python<'_>,
    staleness_mode: &str,
    staleness_value: i64,
    request_tag: Option<String>,
    transaction_tag: Option<String>,
    lazy_begin: bool,
) -> PyResult<CursorRpcOptions> {
    let staleness = parse_staleness(staleness_mode, staleness_value);
    if lazy_begin && !matches!(staleness, SpannerStaleness::Strong) {
        return Err(cursor_not_supported_err(
            py,
            "Spanner lazy_begin cursors cannot be combined with read-only staleness bounds",
        ));
    }
    Ok(CursorRpcOptions {
        staleness,
        request_tag,
        transaction_tag,
    })
}

macro_rules! impl_spanner_client_pymethods {
    (
        $client:ident,
        cursor = $cursor:ident,
        extra = { $($extra:tt)* }
    ) => {
        impl $client {
            pub fn inner(&self) -> &Arc<NativeSpannerClient> {
                &self.inner
            }
        }

        #[pymethods]
        impl $client {
            #[new]
            #[pyo3(signature = (
                database,
                database_role=None,
                endpoint=None,
                dialect="googlesql",
                pool_size=4,
                route_to_leader_enabled=true,
                max_commit_delay_ms=None,
                auth_options=None,
                admin_endpoint=None,
                ca_pem=None,
                token_cache=None,
                tls_profile="compatible"
            ))]
            fn new(
                py: Python<'_>,
                database: String,
                database_role: Option<String>,
                endpoint: Option<String>,
                dialect: &str,
                pool_size: usize,
                route_to_leader_enabled: bool,
                max_commit_delay_ms: Option<u64>,
                auth_options: Option<HashMap<String, String>>,
                admin_endpoint: Option<String>,
                ca_pem: Option<Vec<u8>>,
                token_cache: Option<&Bound<'_, PyAny>>,
                tls_profile: &str,
            ) -> PyResult<Self> {
                let parsed_tls_profile =
                    parse_tls_profile(tls_profile).map_err(|e| spanner_error_to_py(py, e))?;
                let resolved_cache = token_cache
                    .map(|obj| extract_token_cache_handle(py, obj))
                    .transpose()?;
                let cfg = build_spanner_config(SpannerClientInitArgs {
                    database,
                    database_role,
                    endpoint,
                    dialect,
                    pool_size,
                    route_to_leader_enabled,
                    max_commit_delay_ms,
                    auth_options,
                    admin_endpoint,
                    ca_pem,
                    token_cache: resolved_cache,
                    tls_profile: parsed_tls_profile,
                });
                let client = py
                    .detach(|| NativeSpannerClient::new(cfg))
                    .map_err(|e| spanner_error_to_py(py, e))?;
                Ok(Self {
                    inner: Arc::new(client),
                })
            }

            #[getter]
            fn database(&self) -> &str {
                &self.inner.config().database
            }

            #[getter]
            fn database_role(&self) -> Option<&str> {
                self.inner.config().database_role.as_deref()
            }

            #[getter]
            fn endpoint(&self) -> &str {
                self.inner.effective_endpoint()
            }

            #[getter]
            fn admin_endpoint(&self) -> Option<&str> {
                self.inner.config().admin_endpoint.as_deref()
            }

            #[getter]
            fn dialect(&self) -> &str {
                self.inner.config().dialect.as_str()
            }

            #[getter]
            fn pool_size(&self) -> usize {
                self.inner.config().pool_size
            }

            #[getter]
            fn route_to_leader_enabled(&self) -> bool {
                self.inner.config().route_to_leader_enabled
            }

            #[getter]
            fn max_commit_delay_ms(&self) -> Option<u64> {
                self.inner.config().max_commit_delay_ms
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
                staleness_mode="strong",
                staleness_value=0,
                request_tag=None,
                transaction_tag=None,
                param_encoder=None,
                lazy_begin=false,
            ))]
            fn cursor(
                &self,
                py: Python<'_>,
                staleness_mode: &str,
                staleness_value: i64,
                request_tag: Option<String>,
                transaction_tag: Option<String>,
                param_encoder: Option<Py<PyAny>>,
                lazy_begin: bool,
            ) -> PyResult<$cursor> {
                let options = build_spanner_cursor_options(
                    py,
                    staleness_mode,
                    staleness_value,
                    request_tag,
                    transaction_tag.clone(),
                    lazy_begin,
                )?;
                let (source, owns_tx) = if lazy_begin {
                    self.inner
                        .ensure_open()
                        .map_err(|e| spanner_error_to_py(py, e))?;
                    (
                        CursorSource::ReadWriteTx(Box::new(SpannerReadWriteTx::new_lazy(
                            &self.inner,
                            SpannerBeginTransactionOptions {
                                transaction_tag,
                                ..Default::default()
                            },
                        ))),
                        true,
                    )
                } else {
                    (CursorSource::Client(Arc::clone(&self.inner)), false)
                };
                Ok($cursor::new(
                    source,
                    options,
                    param_encoder,
                    owns_tx,
                ))
            }

            $($extra)*
        }
    };
}

macro_rules! impl_spanner_rw_tx_pymethods {
    (
        $tx:ident,
        cursor = $cursor:ident,
        extra = { $($extra:tt)* }
    ) => {
        #[pymethods]
        impl $tx {
            #[getter]
            fn transaction_id<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes> {
                PyBytes::new(py, self.inner.transaction_id())
            }

            #[pyo3(signature = (*, request_tag=None, param_encoder=None))]
            fn cursor(
                &self,
                request_tag: Option<String>,
                param_encoder: Option<Py<PyAny>>,
            ) -> $cursor {
                let options = CursorRpcOptions {
                    staleness: SpannerStaleness::Strong,
                    request_tag,
                    transaction_tag: None,
                };
                $cursor::new(
                    CursorSource::ReadWriteTx(Box::new(self.inner.clone())),
                    options,
                    param_encoder,
                    false,
                )
            }

            $($extra)*
        }
    };
}

/// Synchronous pure-Rust Google Cloud Spanner v1 client exposed to Python (`vertebra.db.adapters.spanner._native.SyncSpannerClient`).
#[pyclass(
    name = "SyncSpannerClient",
    module = "vertebra.db.adapters.spanner._native",
    frozen,
    immutable_type,
    weakref
)]
pub struct SyncSpannerClient {
    inner: Arc<NativeSpannerClient>,
}

struct SpannerResultWireEncoder<'a> {
    result: &'a SpannerQueryResult,
}

impl SpannerResultWireEncoder<'_> {
    fn encode_row_with<S: WireCellSink + ?Sized>(
        &self,
        row_idx: usize,
        sink: &mut S,
    ) -> Result<(), String> {
        for (idx, cell) in self.result.rows[row_idx].iter().enumerate() {
            emit_spanner_cell(cell, |wc| sink.write_cell(idx, wc))?;
        }
        Ok(())
    }
}

impl RowWireEncoder for SpannerResultWireEncoder<'_> {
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

fn write_spanner_nested(out: &mut Vec<u8>, cell: &SpannerValue) -> Result<(), String> {
    match cell {
        SpannerValue::Array(items) => {
            out.push(b'[');
            for (idx, item) in items.iter().enumerate() {
                if idx != 0 {
                    out.push(b',');
                }
                write_spanner_nested(out, item)?;
            }
            out.push(b']');
            Ok(())
        }
        SpannerValue::Struct(fields) => {
            out.push(b'{');
            for (idx, (name, value)) in fields.iter().enumerate() {
                if idx != 0 {
                    out.push(b',');
                }
                write_json_cell(out, WireCell::Str(name))?;
                out.push(b':');
                write_spanner_nested(out, value)?;
            }
            out.push(b'}');
            Ok(())
        }
        other => emit_spanner_cell(other, |wc| write_json_cell(out, wc)),
    }
}

fn emit_spanner_cell(
    cell: &SpannerValue,
    write: impl FnOnce(WireCell<'_>) -> Result<(), String>,
) -> Result<(), String> {
    let nested;
    let wc = match cell {
        SpannerValue::Null => WireCell::Null,
        SpannerValue::Bool(b) => WireCell::Bool(*b),
        SpannerValue::Int64(v) => WireCell::I64(*v),
        SpannerValue::Float64(v) => WireCell::F64(*v),
        SpannerValue::String(s) | SpannerValue::Uuid(s) => WireCell::Str(s),
        SpannerValue::Bytes(b) => WireCell::Bytes(b),
        SpannerValue::Json(s) => WireCell::JsonText(s.as_bytes()),
        SpannerValue::Numeric(s) => WireCell::DecimalStr(s),
        SpannerValue::Timestamp(s) | SpannerValue::Date(s) => WireCell::DateIso(s),
        SpannerValue::Array(_) | SpannerValue::Struct(_) => {
            let mut buf = Vec::new();
            write_spanner_nested(&mut buf, cell)?;
            nested = buf;
            WireCell::RawJson(&nested)
        }
    };
    write(wc)
}

fn extract_spanner_raw_json_value(result: &SpannerQueryResult) -> Result<Option<Vec<u8>>, String> {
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
        SpannerValue::Json(s) | SpannerValue::String(s) => {
            validate_json(s.as_bytes())?;
            s.as_bytes().to_vec()
        }
        other => {
            let mut out = Vec::new();
            emit_spanner_cell(other, |c| write_json_cell(&mut out, c))?;
            out
        }
    };
    Ok(Some(data))
}

struct SingleJsonCell<'a>(&'a [u8]);

impl RowWireEncoder for SingleJsonCell<'_> {
    fn column_names(&self) -> &[String] {
        &[]
    }

    fn column_count(&self) -> usize {
        1
    }

    fn column_name(&self, _idx: usize) -> &str {
        ""
    }

    fn row_count(&self) -> usize {
        1
    }

    fn encode_row(&self, _row_idx: usize, sink: &mut dyn WireCellSink) -> Result<(), String> {
        sink.write_cell(0, WireCell::JsonText(self.0))
    }
}

fn check_mp_len(len: usize) -> Result<(), String> {
    if len > u32::MAX as usize {
        return Err("MessagePack length exceeds u32::MAX".to_owned());
    }
    Ok(())
}

fn write_mp_container(buf: &mut Vec<u8>, len: usize, fix: u8, tag16: u8, tag32: u8) {
    if len <= 15 {
        buf.push(fix | len as u8);
    } else if let Ok(n) = u16::try_from(len) {
        buf.push(tag16);
        buf.extend_from_slice(&n.to_be_bytes());
    } else {
        buf.push(tag32);
        buf.extend_from_slice(&(len as u32).to_be_bytes());
    }
}

fn write_mp_str(buf: &mut Vec<u8>, s: &str) -> Result<(), String> {
    let bytes = s.as_bytes();
    let len = bytes.len();
    check_mp_len(len)?;
    if len <= 31 {
        buf.push(0xa0 | (len as u8));
    } else if len <= usize::from(u8::MAX) {
        buf.push(0xd9);
        buf.push(len as u8);
    } else if len <= usize::from(u16::MAX) {
        buf.push(0xda);
        buf.extend_from_slice(&(len as u16).to_be_bytes());
    } else {
        buf.push(0xdb);
        buf.extend_from_slice(&(len as u32).to_be_bytes());
    }
    buf.extend_from_slice(bytes);
    Ok(())
}

fn write_mp_bin(buf: &mut Vec<u8>, bytes: &[u8]) -> Result<(), String> {
    let len = bytes.len();
    check_mp_len(len)?;
    if len <= usize::from(u8::MAX) {
        buf.push(0xc4);
        buf.push(len as u8);
    } else if len <= usize::from(u16::MAX) {
        buf.push(0xc5);
        buf.extend_from_slice(&(len as u16).to_be_bytes());
    } else {
        buf.push(0xc6);
        buf.extend_from_slice(&(len as u32).to_be_bytes());
    }
    buf.extend_from_slice(bytes);
    Ok(())
}

fn write_mp_i64(buf: &mut Vec<u8>, v: i64) {
    if v >= 0 {
        let u = v as u64;
        if u <= 0x7f {
            buf.push(u as u8);
        } else if u <= u64::from(u8::MAX) {
            buf.push(0xcc);
            buf.push(u as u8);
        } else if u <= u64::from(u16::MAX) {
            buf.push(0xcd);
            buf.extend_from_slice(&(u as u16).to_be_bytes());
        } else if u <= u64::from(u32::MAX) {
            buf.push(0xce);
            buf.extend_from_slice(&(u as u32).to_be_bytes());
        } else {
            buf.push(0xcf);
            buf.extend_from_slice(&u.to_be_bytes());
        }
    } else if v >= -32 {
        buf.push(v as i8 as u8);
    } else if v >= i64::from(i8::MIN) {
        buf.push(0xd0);
        buf.push(v as i8 as u8);
    } else if v >= i64::from(i16::MIN) {
        buf.push(0xd1);
        buf.extend_from_slice(&(v as i16).to_be_bytes());
    } else if v >= i64::from(i32::MIN) {
        buf.push(0xd2);
        buf.extend_from_slice(&(v as i32).to_be_bytes());
    } else {
        buf.push(0xd3);
        buf.extend_from_slice(&v.to_be_bytes());
    }
}

fn write_spanner_msgpack_cell(out: &mut Vec<u8>, cell: &SpannerValue) -> Result<(), String> {
    match cell {
        SpannerValue::Null => out.push(0xc0),
        SpannerValue::Bool(b) => out.push(if *b { 0xc3 } else { 0xc2 }),
        SpannerValue::Int64(v) => write_mp_i64(out, *v),
        SpannerValue::Float64(v) => {
            out.push(0xcb);
            out.extend_from_slice(&v.to_be_bytes());
        }
        SpannerValue::String(s)
        | SpannerValue::Uuid(s)
        | SpannerValue::Numeric(s)
        | SpannerValue::Timestamp(s)
        | SpannerValue::Date(s) => write_mp_str(out, s)?,
        SpannerValue::Bytes(b) => write_mp_bin(out, b)?,
        SpannerValue::Json(s) => {
            // Reuse vertebra-db's JSON-to-MessagePack encoder to preserve integer-range checks
            // and key ordering; a 1-row, 1-column empty-key frame starts with [0x91, 0x81, 0xa0].
            let framed = encode_rows_to_msgpack(&SingleJsonCell(s.as_bytes()))?;
            let encoded = framed
                .strip_prefix(&[0x91, 0x81, 0xa0])
                .ok_or_else(|| "Unexpected MessagePack JSON frame header".to_owned())?;
            out.extend_from_slice(encoded);
        }
        SpannerValue::Array(items) => {
            check_mp_len(items.len())?;
            write_mp_container(out, items.len(), 0x90, 0xdc, 0xdd);
            for item in items {
                write_spanner_msgpack_cell(out, item)?;
            }
        }
        SpannerValue::Struct(fields) => {
            check_mp_len(fields.len())?;
            write_mp_container(out, fields.len(), 0x80, 0xde, 0xdf);
            for (name, value) in fields {
                write_mp_str(out, name)?;
                write_spanner_msgpack_cell(out, value)?;
            }
        }
    }
    Ok(())
}

fn encode_spanner_rows_msgpack(result: &SpannerQueryResult) -> Result<Vec<u8>, String> {
    let rows = result.rows.len();
    let col_count = result.columns.len();
    check_mp_len(rows)?;
    check_mp_len(col_count)?;
    let mut key_bytes = Vec::with_capacity(col_count.saturating_mul(16));
    let mut key_ranges = Vec::with_capacity(col_count);
    for name in &result.columns {
        let start = key_bytes.len();
        write_mp_str(&mut key_bytes, name)?;
        key_ranges.push((start, key_bytes.len()));
    }
    let mut out = Vec::with_capacity(
        rows.saturating_mul(key_bytes.len().saturating_add(col_count.saturating_mul(8)))
            .saturating_add(5)
            .min(16 * 1024 * 1024),
    );
    write_mp_container(&mut out, rows, 0x90, 0xdc, 0xdd);
    for row in &result.rows {
        if row.len() != col_count {
            return Err(format!(
                "Row has {} cells for {col_count} columns",
                row.len()
            ));
        }
        write_mp_container(&mut out, col_count, 0x80, 0xde, 0xdf);
        for (cell, &(start, end)) in row.iter().zip(&key_ranges) {
            out.extend_from_slice(&key_bytes[start..end]);
            write_spanner_msgpack_cell(&mut out, cell)?;
        }
    }
    Ok(out)
}

fn encode_spanner_wire(result: &SpannerQueryResult, query: WireQuery) -> WireResult {
    let row_count = if result.columns.is_empty() {
        result
            .row_count_exact
            .or(result.row_count_lower_bound)
            .map(|n| n.max(0) as u64)
            .unwrap_or(0)
    } else {
        result.rows.len() as u64
    };
    let encoder = SpannerResultWireEncoder { result };
    let (format, payload) = match query {
        WireQuery::Rows(WireOutputFormat::MsgPackBytes)
            if result.rows.iter().any(|row| {
                row.iter()
                    .any(|cell| matches!(cell, SpannerValue::Array(_) | SpannerValue::Struct(_)))
            }) =>
        {
            (
                WireOutputFormat::MsgPackBytes,
                encode_spanner_rows_msgpack(result).map(Some),
            )
        }
        WireQuery::Rows(format) => (format, encode_rows(&encoder, format).map(Some)),
        WireQuery::JsonValue => (
            WireOutputFormat::JsonBytes,
            extract_spanner_raw_json_value(result),
        ),
    };
    WireResult {
        payload,
        format,
        row_count,
    }
}

impl SyncSpannerClient {
    fn fetch_wire(
        &self,
        py: Python<'_>,
        sql: &str,
        params_json: Option<&str>,
        staleness_mode: &str,
        staleness_ms: i64,
        status: i64,
        query: WireQuery,
    ) -> PyResult<Py<PyAny>> {
        let status = raw_status(status)?;
        self.inner
            .ensure_open()
            .map_err(|e| spanner_error_to_py(py, e))?;
        let params =
            parse_spanner_parameters_json(params_json).map_err(|e| spanner_error_to_py(py, e))?;
        let staleness = parse_staleness(staleness_mode, staleness_ms);
        let encoded = py
            .detach(|| {
                block_on_db(async {
                    let res = self.inner.query_owned(sql, params, staleness).await?;
                    Ok(encode_spanner_wire(&res, query))
                })
            })
            .map_err(|e| spanner_error_to_py(py, e))?;
        encoded.into_response(py, status)
    }
}

impl_spanner_client_pymethods!(
    SyncSpannerClient,
    cursor = SyncSpannerCursor,
    extra = {
        #[pyo3(signature = (sql, params_json=None, staleness_mode="strong", staleness_ms=0))]
        fn query(
            &self,
            py: Python<'_>,
            sql: &str,
            params_json: Option<&str>,
            staleness_mode: &str,
            staleness_ms: i64,
        ) -> PyResult<Py<PyAny>> {
            self.inner
                .ensure_open()
                .map_err(|e| spanner_error_to_py(py, e))?;
            let params = parse_spanner_parameters_json(params_json)
                .map_err(|e| spanner_error_to_py(py, e))?;
            let staleness = parse_staleness(staleness_mode, staleness_ms);
            let res = py
                .detach(|| block_on_db(self.inner.query_owned(sql, params, staleness)))
                .map_err(|e| spanner_error_to_py(py, e))?;
            query_result_to_py(py, res)
        }

        #[pyo3(signature = (sql, params_json=None, staleness_mode="strong", staleness_ms=0, *, status=200))]
        fn fetch_json_bytes(
            &self,
            py: Python<'_>,
            sql: &str,
            params_json: Option<&str>,
            staleness_mode: &str,
            staleness_ms: i64,
            status: i64,
        ) -> PyResult<Py<PyAny>> {
            self.fetch_wire(
                py,
                sql,
                params_json,
                staleness_mode,
                staleness_ms,
                status,
                WireQuery::Rows(WireOutputFormat::JsonBytes),
            )
        }

        #[pyo3(signature = (sql, params_json=None, staleness_mode="strong", staleness_ms=0, *, status=200))]
        fn fetch_msgpack_bytes(
            &self,
            py: Python<'_>,
            sql: &str,
            params_json: Option<&str>,
            staleness_mode: &str,
            staleness_ms: i64,
            status: i64,
        ) -> PyResult<Py<PyAny>> {
            self.fetch_wire(
                py,
                sql,
                params_json,
                staleness_mode,
                staleness_ms,
                status,
                WireQuery::Rows(WireOutputFormat::MsgPackBytes),
            )
        }

        #[pyo3(signature = (sql, params_json=None, staleness_mode="strong", staleness_ms=0, *, status=200))]
        fn fetch_raw_json_value(
            &self,
            py: Python<'_>,
            sql: &str,
            params_json: Option<&str>,
            staleness_mode: &str,
            staleness_ms: i64,
            status: i64,
        ) -> PyResult<Py<PyAny>> {
            self.fetch_wire(
                py,
                sql,
                params_json,
                staleness_mode,
                staleness_ms,
                status,
                WireQuery::JsonValue,
            )
        }

        #[pyo3(signature = (sql, params_json=None, request_tag=None, transaction_tag=None))]
        fn execute_dml(
            &self,
            py: Python<'_>,
            sql: &str,
            params_json: Option<&str>,
            request_tag: Option<String>,
            transaction_tag: Option<String>,
        ) -> PyResult<i64> {
            self.inner
                .ensure_open()
                .map_err(|e| spanner_error_to_py(py, e))?;
            let params = parse_spanner_parameters_json(params_json)
                .map_err(|e| spanner_error_to_py(py, e))?;
            py.detach(|| {
                block_on_db(self.inner.execute_dml_owned(
                    sql,
                    params,
                    request_tag.as_deref(),
                    transaction_tag.as_deref(),
                ))
            })
            .map_err(|e| spanner_error_to_py(py, e))
        }

        #[pyo3(signature = (statements_json, request_tag=None, transaction_tag=None))]
        fn execute_batch_dml(
            &self,
            py: Python<'_>,
            statements_json: &str,
            request_tag: Option<String>,
            transaction_tag: Option<String>,
        ) -> PyResult<Vec<i64>> {
            self.inner
                .ensure_open()
                .map_err(|e| spanner_error_to_py(py, e))?;
            let stmts = parse_batch_dml_statements_json(statements_json)
                .map_err(|e| spanner_error_to_py(py, e))?;
            py.detach(|| {
                block_on_db(self.inner.execute_batch_dml_owned(
                    stmts,
                    request_tag.as_deref(),
                    transaction_tag.as_deref(),
                ))
            })
            .map_err(|e| spanner_error_to_py(py, e))
        }

        #[pyo3(signature = (sql, params_json=None, exclude_txn_from_change_streams=false))]
        fn execute_partitioned_dml(
            &self,
            py: Python<'_>,
            sql: &str,
            params_json: Option<&str>,
            exclude_txn_from_change_streams: bool,
        ) -> PyResult<i64> {
            self.inner
                .ensure_open()
                .map_err(|e| spanner_error_to_py(py, e))?;
            let params = parse_spanner_parameters_json(params_json)
                .map_err(|e| spanner_error_to_py(py, e))?;
            py.detach(|| {
                block_on_db(self.inner.execute_partitioned_dml_owned(
                    sql,
                    params,
                    exclude_txn_from_change_streams,
                ))
            })
            .map_err(|e| spanner_error_to_py(py, e))
        }

        #[pyo3(signature = (
        mutations_json,
        transaction_tag=None,
        exclude_txn_from_change_streams=false,
        max_commit_delay_ms=None
    ))]
        fn apply_mutations(
            &self,
            py: Python<'_>,
            mutations_json: &str,
            transaction_tag: Option<String>,
            exclude_txn_from_change_streams: bool,
            max_commit_delay_ms: Option<u64>,
        ) -> PyResult<Py<PyAny>> {
            self.inner
                .ensure_open()
                .map_err(|e| spanner_error_to_py(py, e))?;
            let mutations =
                parse_mutations_json(mutations_json).map_err(|e| spanner_error_to_py(py, e))?;
            let res = py
                .detach(|| {
                    block_on_db(self.inner.apply_mutations_owned(
                        mutations,
                        transaction_tag.as_deref(),
                        exclude_txn_from_change_streams,
                        max_commit_delay_ms,
                    ))
                })
                .map_err(|e| spanner_error_to_py(py, e))?;
            commit_result_to_py(py, res)
        }

        #[pyo3(signature = (
        table,
        source,
        *,
        columns=None,
        mutation_mode="insert_or_update",
        transaction_tag=None,
        exclude_txn_from_change_streams=false,
        max_commit_delay_ms=None
    ))]
        fn load_from_arrow(
            &self,
            py: Python<'_>,
            table: &str,
            source: &Bound<'_, PyAny>,
            columns: Option<Vec<String>>,
            mutation_mode: &str,
            transaction_tag: Option<String>,
            exclude_txn_from_change_streams: bool,
            max_commit_delay_ms: Option<u64>,
        ) -> PyResult<u64> {
            self.inner
                .ensure_open()
                .map_err(|e| spanner_error_to_py(py, e))?;
            let input = extract_spanner_arrow_input(py, source)?;
            py.detach(|| {
                block_on_db(self.inner.load_from_arrow(
                    table,
                    input,
                    columns,
                    mutation_mode,
                    transaction_tag.as_deref(),
                    exclude_txn_from_change_streams,
                    max_commit_delay_ms,
                ))
            })
            .map_err(|e| spanner_error_to_py(py, e))
        }

        #[pyo3(signature = (mutation_groups_json, exclude_txn_from_change_streams=false))]
        fn batch_write(
            &self,
            py: Python<'_>,
            mutation_groups_json: &str,
            exclude_txn_from_change_streams: bool,
        ) -> PyResult<Py<PyAny>> {
            self.inner
                .ensure_open()
                .map_err(|e| spanner_error_to_py(py, e))?;
            let groups = parse_mutation_groups_json(mutation_groups_json)
                .map_err(|e| spanner_error_to_py(py, e))?;
            let res = py
                .detach(|| {
                    block_on_db(
                        self.inner
                            .batch_write_owned(groups, exclude_txn_from_change_streams),
                    )
                })
                .map_err(|e| spanner_error_to_py(py, e))?;
            batch_write_results_to_py(py, res)
        }

        fn update_ddl(&self, py: Python<'_>, statements: Vec<String>) -> PyResult<String> {
            self.inner
                .ensure_open()
                .map_err(|e| spanner_error_to_py(py, e))?;
            py.detach(|| block_on_db(self.inner.update_database_ddl(&statements)))
                .map_err(|e| spanner_error_to_py(py, e))
        }

        #[pyo3(signature = (
        sql,
        params_json=None,
        max_partitions=4,
        data_boost_enabled=false,
        staleness_mode="strong",
        staleness_ms=0
    ))]
        fn partitioned_query(
            &self,
            py: Python<'_>,
            sql: &str,
            params_json: Option<&str>,
            max_partitions: i64,
            data_boost_enabled: bool,
            staleness_mode: &str,
            staleness_ms: i64,
        ) -> PyResult<Py<PyAny>> {
            self.inner
                .ensure_open()
                .map_err(|e| spanner_error_to_py(py, e))?;
            let params = parse_spanner_parameters_json(params_json)
                .map_err(|e| spanner_error_to_py(py, e))?;
            let staleness = parse_staleness(staleness_mode, staleness_ms);
            let res = py
                .detach(|| {
                    block_on_db(self.inner.partitioned_query_owned(
                        sql,
                        params,
                        max_partitions,
                        data_boost_enabled,
                        staleness,
                    ))
                })
                .map_err(|e| spanner_error_to_py(py, e))?;
            query_result_to_py(py, res)
        }

        #[pyo3(signature = (
        transaction_tag=None,
        previous_transaction_id=None,
        exclude_txn_from_change_streams=false,
        max_commit_delay_ms=None,
        lazy_begin=false
    ))]
        fn begin_read_write_transaction(
            &self,
            py: Python<'_>,
            transaction_tag: Option<String>,
            previous_transaction_id: Option<Vec<u8>>,
            exclude_txn_from_change_streams: bool,
            max_commit_delay_ms: Option<u64>,
            lazy_begin: bool,
        ) -> PyResult<SyncSpannerReadWriteTransaction> {
            self.inner
                .ensure_open()
                .map_err(|e| spanner_error_to_py(py, e))?;
            let options = SpannerBeginTransactionOptions {
                transaction_tag,
                previous_transaction_id,
                exclude_txn_from_change_streams,
                max_commit_delay_ms,
            };
            let tx = if lazy_begin {
                SpannerReadWriteTx::new_lazy(&self.inner, options)
            } else {
                py.detach(|| block_on_db(self.inner.begin_read_write_transaction(options)))
                    .map_err(|e| spanner_error_to_py(py, e))?
            };
            Ok(SyncSpannerReadWriteTransaction { inner: tx })
        }
    }
);

/// Asynchronous pure-Rust Google Cloud Spanner v1 client exposed to Python (`vertebra.db.adapters.spanner._native.AsyncSpannerClient`).
#[pyclass(
    name = "AsyncSpannerClient",
    module = "vertebra.db.adapters.spanner._native",
    frozen,
    immutable_type,
    weakref
)]
pub struct AsyncSpannerClient {
    inner: Arc<NativeSpannerClient>,
}

impl AsyncSpannerClient {
    fn fetch_wire(
        &self,
        py: Python<'_>,
        sql: String,
        params_json: Option<String>,
        staleness_mode: &str,
        staleness_ms: i64,
        status: i64,
        query: WireQuery,
    ) -> PyResult<TaskAwaitable> {
        let status = raw_status(status)?;
        self.inner
            .ensure_open()
            .map_err(|e| spanner_error_to_py(py, e))?;
        let params = parse_spanner_parameters_json(params_json.as_deref())
            .map_err(|e| spanner_error_to_py(py, e))?;
        let staleness = parse_staleness(staleness_mode, staleness_ms);
        let client = Arc::clone(&self.inner);
        spawn_rust_db_task_with_attr(
            py,
            async move {
                let res = client.query_owned(&sql, params, staleness).await?;
                Ok(encode_spanner_wire(&res, query))
            },
            move |py, encoded| encoded.into_response(py, status),
            spanner_error_to_py,
            SPANNER_COMPLETION_DRAINER_ATTR,
        )
    }
}

impl_spanner_client_pymethods!(
    AsyncSpannerClient,
    cursor = AsyncSpannerCursor,
    extra = {
        #[pyo3(signature = (sql, params_json=None, staleness_mode="strong", staleness_ms=0))]
        fn query(
            &self,
            py: Python<'_>,
            sql: String,
            params_json: Option<String>,
            staleness_mode: &str,
            staleness_ms: i64,
        ) -> PyResult<TaskAwaitable> {
            self.inner
                .ensure_open()
                .map_err(|e| spanner_error_to_py(py, e))?;
            let params = parse_spanner_parameters_json(params_json.as_deref())
                .map_err(|e| spanner_error_to_py(py, e))?;
            let staleness = parse_staleness(staleness_mode, staleness_ms);
            let client = Arc::clone(&self.inner);
            spawn_rust_db_task_with_attr(
                py,
                async move { client.query_owned(&sql, params, staleness).await },
                query_result_to_py,
                spanner_error_to_py,
                SPANNER_COMPLETION_DRAINER_ATTR,
            )
        }

        #[pyo3(signature = (sql, params_json=None, staleness_mode="strong", staleness_ms=0, *, status=200))]
        fn fetch_json_bytes(
            &self,
            py: Python<'_>,
            sql: String,
            params_json: Option<String>,
            staleness_mode: &str,
            staleness_ms: i64,
            status: i64,
        ) -> PyResult<TaskAwaitable> {
            self.fetch_wire(
                py,
                sql,
                params_json,
                staleness_mode,
                staleness_ms,
                status,
                WireQuery::Rows(WireOutputFormat::JsonBytes),
            )
        }

        #[pyo3(signature = (sql, params_json=None, staleness_mode="strong", staleness_ms=0, *, status=200))]
        fn fetch_msgpack_bytes(
            &self,
            py: Python<'_>,
            sql: String,
            params_json: Option<String>,
            staleness_mode: &str,
            staleness_ms: i64,
            status: i64,
        ) -> PyResult<TaskAwaitable> {
            self.fetch_wire(
                py,
                sql,
                params_json,
                staleness_mode,
                staleness_ms,
                status,
                WireQuery::Rows(WireOutputFormat::MsgPackBytes),
            )
        }

        #[pyo3(signature = (sql, params_json=None, staleness_mode="strong", staleness_ms=0, *, status=200))]
        fn fetch_raw_json_value(
            &self,
            py: Python<'_>,
            sql: String,
            params_json: Option<String>,
            staleness_mode: &str,
            staleness_ms: i64,
            status: i64,
        ) -> PyResult<TaskAwaitable> {
            self.fetch_wire(
                py,
                sql,
                params_json,
                staleness_mode,
                staleness_ms,
                status,
                WireQuery::JsonValue,
            )
        }

        #[pyo3(signature = (sql, params_json=None, request_tag=None, transaction_tag=None))]
        fn execute_dml(
            &self,
            py: Python<'_>,
            sql: String,
            params_json: Option<String>,
            request_tag: Option<String>,
            transaction_tag: Option<String>,
        ) -> PyResult<TaskAwaitable> {
            self.inner
                .ensure_open()
                .map_err(|e| spanner_error_to_py(py, e))?;
            let params = parse_spanner_parameters_json(params_json.as_deref())
                .map_err(|e| spanner_error_to_py(py, e))?;
            let client = Arc::clone(&self.inner);
            spawn_rust_db_task_with_attr(
                py,
                async move {
                    client
                        .execute_dml_owned(
                            &sql,
                            params,
                            request_tag.as_deref(),
                            transaction_tag.as_deref(),
                        )
                        .await
                },
                |py, count| Ok(count.into_pyobject(py)?.into_any().unbind()),
                spanner_error_to_py,
                SPANNER_COMPLETION_DRAINER_ATTR,
            )
        }

        #[pyo3(signature = (statements_json, request_tag=None, transaction_tag=None))]
        fn execute_batch_dml(
            &self,
            py: Python<'_>,
            statements_json: String,
            request_tag: Option<String>,
            transaction_tag: Option<String>,
        ) -> PyResult<TaskAwaitable> {
            self.inner
                .ensure_open()
                .map_err(|e| spanner_error_to_py(py, e))?;
            let stmts = parse_batch_dml_statements_json(&statements_json)
                .map_err(|e| spanner_error_to_py(py, e))?;
            let client = Arc::clone(&self.inner);
            spawn_rust_db_task_with_attr(
                py,
                async move {
                    client
                        .execute_batch_dml_owned(
                            stmts,
                            request_tag.as_deref(),
                            transaction_tag.as_deref(),
                        )
                        .await
                },
                |py, counts| Ok(counts.into_pyobject(py)?.into_any().unbind()),
                spanner_error_to_py,
                SPANNER_COMPLETION_DRAINER_ATTR,
            )
        }

        #[pyo3(signature = (sql, params_json=None, exclude_txn_from_change_streams=false))]
        fn execute_partitioned_dml(
            &self,
            py: Python<'_>,
            sql: String,
            params_json: Option<String>,
            exclude_txn_from_change_streams: bool,
        ) -> PyResult<TaskAwaitable> {
            self.inner
                .ensure_open()
                .map_err(|e| spanner_error_to_py(py, e))?;
            let params = parse_spanner_parameters_json(params_json.as_deref())
                .map_err(|e| spanner_error_to_py(py, e))?;
            let client = Arc::clone(&self.inner);
            spawn_rust_db_task_with_attr(
                py,
                async move {
                    client
                        .execute_partitioned_dml_owned(
                            &sql,
                            params,
                            exclude_txn_from_change_streams,
                        )
                        .await
                },
                |py, count| Ok(count.into_pyobject(py)?.into_any().unbind()),
                spanner_error_to_py,
                SPANNER_COMPLETION_DRAINER_ATTR,
            )
        }

        #[pyo3(signature = (
        mutations_json,
        transaction_tag=None,
        exclude_txn_from_change_streams=false,
        max_commit_delay_ms=None
    ))]
        fn apply_mutations(
            &self,
            py: Python<'_>,
            mutations_json: String,
            transaction_tag: Option<String>,
            exclude_txn_from_change_streams: bool,
            max_commit_delay_ms: Option<u64>,
        ) -> PyResult<TaskAwaitable> {
            self.inner
                .ensure_open()
                .map_err(|e| spanner_error_to_py(py, e))?;
            let mutations =
                parse_mutations_json(&mutations_json).map_err(|e| spanner_error_to_py(py, e))?;
            let client = Arc::clone(&self.inner);
            spawn_rust_db_task_with_attr(
                py,
                async move {
                    client
                        .apply_mutations_owned(
                            mutations,
                            transaction_tag.as_deref(),
                            exclude_txn_from_change_streams,
                            max_commit_delay_ms,
                        )
                        .await
                },
                commit_result_to_py,
                spanner_error_to_py,
                SPANNER_COMPLETION_DRAINER_ATTR,
            )
        }

        #[pyo3(signature = (
        table,
        source,
        *,
        columns=None,
        mutation_mode="insert_or_update",
        transaction_tag=None,
        exclude_txn_from_change_streams=false,
        max_commit_delay_ms=None
    ))]
        fn load_from_arrow(
            &self,
            py: Python<'_>,
            table: String,
            source: &Bound<'_, PyAny>,
            columns: Option<Vec<String>>,
            mutation_mode: &str,
            transaction_tag: Option<String>,
            exclude_txn_from_change_streams: bool,
            max_commit_delay_ms: Option<u64>,
        ) -> PyResult<TaskAwaitable> {
            self.inner
                .ensure_open()
                .map_err(|e| spanner_error_to_py(py, e))?;
            let input = extract_spanner_arrow_input(py, source)?;
            let client = Arc::clone(&self.inner);
            let mutation_mode = mutation_mode.to_string();
            spawn_rust_db_task_with_attr(
                py,
                async move {
                    client
                        .load_from_arrow(
                            &table,
                            input,
                            columns,
                            &mutation_mode,
                            transaction_tag.as_deref(),
                            exclude_txn_from_change_streams,
                            max_commit_delay_ms,
                        )
                        .await
                },
                |py, rows| Ok(rows.into_pyobject(py)?.into_any().unbind()),
                spanner_error_to_py,
                SPANNER_COMPLETION_DRAINER_ATTR,
            )
        }

        #[pyo3(signature = (mutation_groups_json, exclude_txn_from_change_streams=false))]
        fn batch_write(
            &self,
            py: Python<'_>,
            mutation_groups_json: String,
            exclude_txn_from_change_streams: bool,
        ) -> PyResult<TaskAwaitable> {
            self.inner
                .ensure_open()
                .map_err(|e| spanner_error_to_py(py, e))?;
            let groups = parse_mutation_groups_json(&mutation_groups_json)
                .map_err(|e| spanner_error_to_py(py, e))?;
            let client = Arc::clone(&self.inner);
            spawn_rust_db_task_with_attr(
                py,
                async move {
                    client
                        .batch_write_owned(groups, exclude_txn_from_change_streams)
                        .await
                },
                batch_write_results_to_py,
                spanner_error_to_py,
                SPANNER_COMPLETION_DRAINER_ATTR,
            )
        }

        fn update_ddl(&self, py: Python<'_>, statements: Vec<String>) -> PyResult<TaskAwaitable> {
            self.inner
                .ensure_open()
                .map_err(|e| spanner_error_to_py(py, e))?;
            let client = Arc::clone(&self.inner);
            spawn_rust_db_task_with_attr(
                py,
                async move { client.update_database_ddl(&statements).await },
                |py, op_name| Ok(op_name.into_pyobject(py)?.into_any().unbind()),
                spanner_error_to_py,
                SPANNER_COMPLETION_DRAINER_ATTR,
            )
        }

        #[pyo3(signature = (
        sql,
        params_json=None,
        max_partitions=4,
        data_boost_enabled=false,
        staleness_mode="strong",
        staleness_ms=0
    ))]
        fn partitioned_query(
            &self,
            py: Python<'_>,
            sql: String,
            params_json: Option<String>,
            max_partitions: i64,
            data_boost_enabled: bool,
            staleness_mode: &str,
            staleness_ms: i64,
        ) -> PyResult<TaskAwaitable> {
            self.inner
                .ensure_open()
                .map_err(|e| spanner_error_to_py(py, e))?;
            let params = parse_spanner_parameters_json(params_json.as_deref())
                .map_err(|e| spanner_error_to_py(py, e))?;
            let staleness = parse_staleness(staleness_mode, staleness_ms);
            let client = Arc::clone(&self.inner);
            spawn_rust_db_task_with_attr(
                py,
                async move {
                    client
                        .partitioned_query_owned(
                            &sql,
                            params,
                            max_partitions,
                            data_boost_enabled,
                            staleness,
                        )
                        .await
                },
                query_result_to_py,
                spanner_error_to_py,
                SPANNER_COMPLETION_DRAINER_ATTR,
            )
        }

        #[pyo3(signature = (
        transaction_tag=None,
        previous_transaction_id=None,
        exclude_txn_from_change_streams=false,
        max_commit_delay_ms=None,
        lazy_begin=false
    ))]
        fn begin_read_write_transaction(
            &self,
            py: Python<'_>,
            transaction_tag: Option<String>,
            previous_transaction_id: Option<Vec<u8>>,
            exclude_txn_from_change_streams: bool,
            max_commit_delay_ms: Option<u64>,
            lazy_begin: bool,
        ) -> PyResult<TaskAwaitable> {
            self.inner
                .ensure_open()
                .map_err(|e| spanner_error_to_py(py, e))?;
            let options = SpannerBeginTransactionOptions {
                transaction_tag,
                previous_transaction_id,
                exclude_txn_from_change_streams,
                max_commit_delay_ms,
            };
            let client = Arc::clone(&self.inner);
            spawn_rust_db_task_with_attr(
                py,
                async move {
                    if lazy_begin {
                        Ok(SpannerReadWriteTx::new_lazy(&client, options))
                    } else {
                        client.begin_read_write_transaction(options).await
                    }
                },
                |py, tx| {
                    let handle = Py::new(py, AsyncSpannerReadWriteTransaction { inner: tx })?;
                    Ok(handle.into_any())
                },
                spanner_error_to_py,
                SPANNER_COMPLETION_DRAINER_ATTR,
            )
        }

        #[pyo3(signature = (
        transaction_tag=None,
        previous_transaction_id=None,
        exclude_txn_from_change_streams=false,
        max_commit_delay_ms=None
    ))]
        fn lazy_read_write_transaction(
            &self,
            py: Python<'_>,
            transaction_tag: Option<String>,
            previous_transaction_id: Option<Vec<u8>>,
            exclude_txn_from_change_streams: bool,
            max_commit_delay_ms: Option<u64>,
        ) -> PyResult<AsyncSpannerReadWriteTransaction> {
            self.inner
                .ensure_open()
                .map_err(|e| spanner_error_to_py(py, e))?;
            let options = SpannerBeginTransactionOptions {
                transaction_tag,
                previous_transaction_id,
                exclude_txn_from_change_streams,
                max_commit_delay_ms,
            };
            Ok(AsyncSpannerReadWriteTransaction {
                inner: SpannerReadWriteTx::new_lazy(&self.inner, options),
            })
        }
    }
);

/// Stateful synchronous interactive Cloud Spanner `ReadWrite` transaction handle.
#[pyclass(
    name = "SyncSpannerReadWriteTransaction",
    module = "vertebra.db.adapters.spanner._native",
    frozen,
    immutable_type
)]
pub struct SyncSpannerReadWriteTransaction {
    inner: SpannerReadWriteTx,
}

impl_spanner_rw_tx_pymethods!(
    SyncSpannerReadWriteTransaction,
    cursor = SyncSpannerCursor,
    extra = {
        #[pyo3(signature = (sql, params_json=None, request_tag=None))]
        fn query(
            &self,
            py: Python<'_>,
            sql: &str,
            params_json: Option<&str>,
            request_tag: Option<String>,
        ) -> PyResult<Py<PyAny>> {
            let params = parse_spanner_parameters_json(params_json)
                .map_err(|e| spanner_error_to_py(py, e))?;
            let res = py
                .detach(|| block_on_db(self.inner.query(sql, &params, request_tag.as_deref())))
                .map_err(|e| spanner_error_to_py(py, e))?;
            query_result_to_py(py, res)
        }

        #[pyo3(signature = (sql, params_json=None, request_tag=None))]
        fn execute_dml(
            &self,
            py: Python<'_>,
            sql: &str,
            params_json: Option<&str>,
            request_tag: Option<String>,
        ) -> PyResult<i64> {
            let params = parse_spanner_parameters_json(params_json)
                .map_err(|e| spanner_error_to_py(py, e))?;
            py.detach(|| block_on_db(self.inner.execute_dml(sql, &params, request_tag.as_deref())))
                .map_err(|e| spanner_error_to_py(py, e))
        }

        #[pyo3(signature = (statements_json, request_tag=None))]
        fn execute_batch_dml(
            &self,
            py: Python<'_>,
            statements_json: &str,
            request_tag: Option<String>,
        ) -> PyResult<Vec<i64>> {
            let stmts = parse_batch_dml_statements_json(statements_json)
                .map_err(|e| spanner_error_to_py(py, e))?;
            py.detach(|| block_on_db(self.inner.execute_batch_dml(&stmts, request_tag.as_deref())))
                .map_err(|e| spanner_error_to_py(py, e))
        }

        #[pyo3(signature = (mutations_json=None))]
        fn commit(&self, py: Python<'_>, mutations_json: Option<&str>) -> PyResult<Py<PyAny>> {
            let mutations = match mutations_json {
                Some(json) => parse_mutations_json(json).map_err(|e| spanner_error_to_py(py, e))?,
                None => Vec::new(),
            };
            let res = py
                .detach(|| block_on_db(self.inner.commit(&mutations)))
                .map_err(|e| spanner_error_to_py(py, e))?;
            commit_result_to_py(py, res)
        }

        fn rollback(&self, py: Python<'_>) -> PyResult<()> {
            py.detach(|| block_on_db(self.inner.rollback()))
                .map_err(|e| spanner_error_to_py(py, e))
        }
    }
);

/// Stateful asynchronous interactive Cloud Spanner `ReadWrite` transaction handle.
#[pyclass(
    name = "AsyncSpannerReadWriteTransaction",
    module = "vertebra.db.adapters.spanner._native",
    frozen,
    immutable_type
)]
pub struct AsyncSpannerReadWriteTransaction {
    inner: SpannerReadWriteTx,
}

impl_spanner_rw_tx_pymethods!(
    AsyncSpannerReadWriteTransaction,
    cursor = AsyncSpannerCursor,
    extra = {
        #[pyo3(signature = (sql, params_json=None, request_tag=None))]
        fn query(
            &self,
            py: Python<'_>,
            sql: String,
            params_json: Option<String>,
            request_tag: Option<String>,
        ) -> PyResult<TaskAwaitable> {
            let params = parse_spanner_parameters_json(params_json.as_deref())
                .map_err(|e| spanner_error_to_py(py, e))?;
            let tx = self.inner.clone();
            spawn_rust_db_task_with_attr(
                py,
                async move { tx.query(&sql, &params, request_tag.as_deref()).await },
                query_result_to_py,
                spanner_error_to_py,
                SPANNER_COMPLETION_DRAINER_ATTR,
            )
        }

        #[pyo3(signature = (sql, params_json=None, request_tag=None))]
        fn execute_dml(
            &self,
            py: Python<'_>,
            sql: String,
            params_json: Option<String>,
            request_tag: Option<String>,
        ) -> PyResult<TaskAwaitable> {
            let params = parse_spanner_parameters_json(params_json.as_deref())
                .map_err(|e| spanner_error_to_py(py, e))?;
            let tx = self.inner.clone();
            spawn_rust_db_task_with_attr(
                py,
                async move { tx.execute_dml(&sql, &params, request_tag.as_deref()).await },
                |py, count| Ok(count.into_pyobject(py)?.into_any().unbind()),
                spanner_error_to_py,
                SPANNER_COMPLETION_DRAINER_ATTR,
            )
        }

        #[pyo3(signature = (statements_json, request_tag=None))]
        fn execute_batch_dml(
            &self,
            py: Python<'_>,
            statements_json: String,
            request_tag: Option<String>,
        ) -> PyResult<TaskAwaitable> {
            let stmts = parse_batch_dml_statements_json(&statements_json)
                .map_err(|e| spanner_error_to_py(py, e))?;
            let tx = self.inner.clone();
            spawn_rust_db_task_with_attr(
                py,
                async move { tx.execute_batch_dml(&stmts, request_tag.as_deref()).await },
                |py, counts| Ok(counts.into_pyobject(py)?.into_any().unbind()),
                spanner_error_to_py,
                SPANNER_COMPLETION_DRAINER_ATTR,
            )
        }

        #[pyo3(signature = (mutations_json=None))]
        fn commit(
            &self,
            py: Python<'_>,
            mutations_json: Option<String>,
        ) -> PyResult<TaskAwaitable> {
            let mutations = match mutations_json.as_deref() {
                Some(json) => parse_mutations_json(json).map_err(|e| spanner_error_to_py(py, e))?,
                None => Vec::new(),
            };
            let tx = self.inner.clone();
            spawn_rust_db_task_with_attr(
                py,
                async move { tx.commit(&mutations).await },
                commit_result_to_py,
                spanner_error_to_py,
                SPANNER_COMPLETION_DRAINER_ATTR,
            )
        }

        fn rollback(&self, py: Python<'_>) -> PyResult<TaskAwaitable> {
            let tx = self.inner.clone();
            spawn_rust_db_task_with_attr(
                py,
                async move { tx.rollback().await },
                |py, ()| Ok(py.None()),
                spanner_error_to_py,
                SPANNER_COMPLETION_DRAINER_ATTR,
            )
        }
    }
);

#[cfg(test)]
mod wire_encode_tests {
    use super::*;

    #[test]
    fn encodes_spanner_rows_json_and_msgpack() {
        let result = SpannerQueryResult {
            columns: vec!["id".to_owned(), "amount".to_owned(), "items".to_owned()],
            schema: vec![],
            rows: vec![vec![
                SpannerValue::Int64(5),
                SpannerValue::Numeric("10.00".to_owned()),
                SpannerValue::Array(vec![SpannerValue::Bool(true), SpannerValue::Int64(2)]),
            ]],
            row_count_exact: None,
            row_count_lower_bound: None,
        };
        let json = encode_spanner_wire(&result, WireQuery::Rows(WireOutputFormat::JsonBytes));
        assert_eq!(json.row_count, 1);
        assert_eq!(
            String::from_utf8(json.payload.unwrap().unwrap()).unwrap(),
            r#"[{"id":5,"amount":"10.00","items":[true,2]}]"#
        );
        let mp = encode_spanner_wire(&result, WireQuery::Rows(WireOutputFormat::MsgPackBytes));
        assert!(!mp.payload.unwrap().unwrap().is_empty());
    }

    #[test]
    fn encodes_spanner_nested_bytes_as_msgpack_bin_and_json_base64() {
        let result = SpannerQueryResult {
            columns: vec!["a".to_owned(), "s".to_owned()],
            schema: vec![],
            rows: vec![vec![
                SpannerValue::Array(vec![SpannerValue::Bytes(vec![0x00, 0x01, 0xff])]),
                SpannerValue::Struct(vec![
                    ("b".to_owned(), SpannerValue::Bytes(b"hi".to_vec())),
                    ("j".to_owned(), SpannerValue::Json(r#"{"k":1}"#.to_owned())),
                ]),
            ]],
            row_count_exact: None,
            row_count_lower_bound: None,
        };
        let json = encode_spanner_wire(&result, WireQuery::Rows(WireOutputFormat::JsonBytes));
        assert_eq!(
            String::from_utf8(json.payload.unwrap().unwrap()).unwrap(),
            r#"[{"a":["AAH/"],"s":{"b":"aGk=","j":{"k":1}}}]"#
        );

        let mp = encode_spanner_wire(&result, WireQuery::Rows(WireOutputFormat::MsgPackBytes))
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
}
