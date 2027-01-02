use std::borrow::Cow;
use std::collections::BTreeMap;
use std::fmt::Write as _;
use std::sync::{Arc, Mutex};

use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{PyAny, PyBytes, PyDict, PyList, PyString, PyTuple};
use vertebra_db::arrow_shm::ArrowIpcDelivery;
use vertebra_db::lease_guard::LeaseGuard;
use vertebra_db::oracle::{OracleSessionAttrs, decode_oson_payload};
use vertebra_db::py_async::{
    TaskAwaitable, WireResult, construct_py_arrow_cursor, raw_status, spawn_blocking_completion,
    spawn_rust_db_task_with_attr,
};
use vertebra_db::wire_encode::{
    RowWireEncoder, WireCell, WireCellSink, WireOutputFormat, WireQuery, encode_wire_result,
    extract_raw_json_value, validate_json, write_json_cell,
};

use super::worker::{normalize_transaction_priority, validate_sessionless_txid};
use super::{
    ORACLE_COMPLETION_DRAINER_ATTR, OracleWorkerHandle, WorkerCommand, WorkerPipelineStepOutcome,
    WorkerReply, build_raw_oracle_options, extract_bind_args, extract_bind_seq,
    extract_oracle_arrow_input, extract_out_bind_spec, extract_pipeline_ops,
    validate_savepoint_identifier,
};
use crate::config::OracleClientConfig;
use crate::cursor::{
    AsyncOracleCursor, ReplyShape, SyncOracleCursor, prepare_execute, run_single_call_sync,
    spawn_single_call,
};
use crate::errors::OracleError;
use crate::notify::{
    AsyncOracleListener, SyncOracleListener, enqueue_notification_sync, validate_aq_identifier,
};
use crate::types::{
    OracleCellValue, OracleQueryResult, OracleValueOptions, OracleVectorData, VectorReturnFormat,
};

/// Per-operation outcome returned by [`SyncOracleClient::execute_pipeline_batch`] and [`AsyncOracleClient::execute_pipeline_batch`].
#[pyclass(
    name = "OraclePipelineOutcome",
    module = "vertebra.db.adapters.oracle._native",
    frozen,
    immutable_type
)]
pub struct OraclePipelineOutcome {
    #[pyo3(get)]
    pub status: String,
    #[pyo3(get)]
    pub result: Option<Py<OracleQueryResult>>,
    #[pyo3(get)]
    pub error: Option<Py<PyAny>>,
}

#[pymethods]
impl OraclePipelineOutcome {
    #[new]
    #[pyo3(signature = (status, result=None, error=None))]
    pub fn new(
        status: String,
        result: Option<Py<OracleQueryResult>>,
        error: Option<Py<PyAny>>,
    ) -> Self {
        Self {
            status,
            result,
            error,
        }
    }
}

fn build_py_arrow_cursor(py: Python<'_>, delivery: ArrowIpcDelivery) -> PyResult<Py<PyAny>> {
    static ARROW_CURSOR_CLS: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
    let arrow_cls = ARROW_CURSOR_CLS
        .get_or_try_init(py, || -> PyResult<Py<PyAny>> {
            Ok(py
                .import("vertebra.db.arrow")?
                .getattr("ArrowCursor")?
                .unbind())
        })?
        .bind(py);
    match delivery {
        ArrowIpcDelivery::Shm {
            shm_name,
            byte_len,
            row_count,
            region,
        } => {
            let native_cur = construct_py_arrow_cursor(py, &shm_name, byte_len, row_count, region)?;
            let kwargs = PyDict::new(py);
            kwargs.set_item(pyo3::intern!(py, "used_shm"), true)?;
            kwargs.set_item(pyo3::intern!(py, "shm_cursor"), native_cur.bind(py))?;
            let cur = arrow_cls.call((native_cur.bind(py),), Some(&kwargs))?;
            Ok(cur.unbind())
        }
        ArrowIpcDelivery::Inline { ipc_bytes, .. } => {
            let py_bytes = PyBytes::new(py, &ipc_bytes);
            let kwargs = PyDict::new(py);
            kwargs.set_item(pyo3::intern!(py, "used_shm"), false)?;
            let cur = arrow_cls.call((py_bytes,), Some(&kwargs))?;
            Ok(cur.unbind())
        }
    }
}

struct OracleRowsWireEncoder<'a> {
    columns: Vec<Cow<'a, str>>,
    rows: &'a [Vec<OracleCellValue>],
}

impl OracleRowsWireEncoder<'_> {
    fn encode_row_with<S: WireCellSink + ?Sized>(
        &self,
        row_idx: usize,
        sink: &mut S,
    ) -> Result<(), String> {
        for (idx, value) in self.rows[row_idx].iter().enumerate() {
            emit_oracle_cell(value, |cell| sink.write_cell(idx, cell))?;
        }
        Ok(())
    }
}

impl RowWireEncoder for OracleRowsWireEncoder<'_> {
    fn column_names(&self) -> &[String] {
        &[]
    }

    fn column_count(&self) -> usize {
        self.columns.len()
    }

    fn column_name(&self, idx: usize) -> &str {
        self.columns[idx].as_ref()
    }

    fn row_count(&self) -> usize {
        self.rows.len()
    }

    fn encode_row(&self, row_idx: usize, sink: &mut dyn WireCellSink) -> Result<(), String> {
        self.encode_row_with(row_idx, sink)
    }

    fn encode_row_into<S: WireCellSink>(&self, row_idx: usize, sink: &mut S) -> Result<(), String> {
        self.encode_row_with(row_idx, sink)
    }
}

fn emit_oracle_cell(
    value: &OracleCellValue,
    write: impl FnOnce(WireCell<'_>) -> Result<(), String>,
) -> Result<(), String> {
    let text;
    let json_bytes;
    let cell = match value {
        OracleCellValue::Null => WireCell::Null,
        OracleCellValue::Bool(b) => WireCell::Bool(*b),
        OracleCellValue::Int(v) => WireCell::I64(*v),
        OracleCellValue::Float(f) => WireCell::F64(*f),
        OracleCellValue::DecimalStr(s) => WireCell::DecimalStr(s),
        OracleCellValue::Str(s) => WireCell::Str(s),
        OracleCellValue::Bytes(b) => WireCell::Bytes(b),
        OracleCellValue::Date { year, month, day } => {
            text = format!("{year:04}-{month:02}-{day:02}");
            WireCell::DateIso(&text)
        }
        OracleCellValue::Timestamp {
            year,
            month,
            day,
            hour,
            minute,
            second,
            nanosecond,
            tz_offset_seconds,
        } => {
            let mut buf =
                format!("{year:04}-{month:02}-{day:02}T{hour:02}:{minute:02}:{second:02}");
            let microsecond = nanosecond / 1000;
            if microsecond != 0 {
                let _ = write!(buf, ".{microsecond:06}");
            }
            if let Some(offset) = tz_offset_seconds {
                if *offset == 0 {
                    buf.push('Z');
                } else {
                    let sign = if *offset < 0 { '-' } else { '+' };
                    let abs = offset.unsigned_abs();
                    let _ = write!(buf, "{sign}{:02}:{:02}", abs / 3600, (abs % 3600) / 60);
                }
            }
            text = buf;
            WireCell::DateIso(&text)
        }
        OracleCellValue::Oson(oson_bytes) => {
            if oson_bytes.len() < 8 || oson_bytes[3] != 0x01 {
                return Err("Invalid or unsupported Oracle OSON header version".to_owned());
            }
            let json_slice = decode_oson_payload(oson_bytes)?;
            WireCell::JsonText(json_slice)
        }
        OracleCellValue::Vector(vec_data) => {
            json_bytes = match vec_data {
                OracleVectorData::Float32(v) => {
                    if v.iter().any(|f| !f.is_finite()) {
                        return Err(
                            "Oracle FLOAT32 vector contains non-finite value (NaN or Infinity)"
                                .to_owned(),
                        );
                    }
                    serde_json::to_vec(v)
                }
                OracleVectorData::Float64(v) => {
                    if v.iter().any(|f| !f.is_finite()) {
                        return Err(
                            "Oracle FLOAT64 vector contains non-finite value (NaN or Infinity)"
                                .to_owned(),
                        );
                    }
                    serde_json::to_vec(v)
                }
                OracleVectorData::Int8(v) => serde_json::to_vec(v),
                OracleVectorData::Binary(v) => serde_json::to_vec(v),
            }
            .map_err(|e| e.to_string())?;
            WireCell::RawJson(&json_bytes)
        }
    };
    write(cell)
}

fn extract_oracle_raw_json_value(
    columns_len: usize,
    rows: &[Vec<OracleCellValue>],
) -> Result<Option<Vec<u8>>, String> {
    extract_raw_json_value(
        columns_len,
        rows,
        |row| row.first(),
        |cell| match cell {
            OracleCellValue::Str(s) => Some(s.as_str()),
            _ => None,
        },
        |cell, out| match cell {
            OracleCellValue::Oson(oson_bytes) => {
                if oson_bytes.len() < 8 || oson_bytes[3] != 0x01 {
                    return Err("Invalid or unsupported Oracle OSON header version".to_owned());
                }
                let json_slice = decode_oson_payload(oson_bytes)?;
                out.extend_from_slice(validate_json(json_slice)?);
                Ok(())
            }
            other => emit_oracle_cell(other, |c| write_json_cell(out, c)),
        },
    )
}

pub(crate) fn encode_oracle_wire_reply(
    reply: WorkerReply,
    query: WireQuery,
    lowercase: bool,
) -> WireResult {
    match reply {
        WorkerReply::QueryOutcome(outcome) => {
            let row_count = if outcome.columns.is_empty() {
                outcome.rowcount as u64
            } else {
                outcome.rows.len() as u64
            };
            let columns: Vec<Cow<'_, str>> = outcome
                .columns
                .iter()
                .map(|c| {
                    if lowercase {
                        Cow::Owned(c.name.to_ascii_lowercase())
                    } else {
                        Cow::Borrowed(c.name.as_str())
                    }
                })
                .collect();
            let encoder = OracleRowsWireEncoder {
                columns,
                rows: &outcome.rows,
            };
            encode_wire_result(&encoder, row_count, query, || {
                extract_oracle_raw_json_value(outcome.columns.len(), &outcome.rows)
            })
        }
        other => {
            let row_count = match other {
                WorkerReply::RowCount(n) => n as u64,
                _ => 0,
            };
            let empty = OracleRowsWireEncoder {
                columns: Vec::new(),
                rows: &[],
            };
            encode_wire_result(&empty, row_count, query, || Ok(None))
        }
    }
}

fn session_attrs_to_py_dict(py: Python<'_>, attrs: &OracleSessionAttrs) -> PyResult<Py<PyDict>> {
    let dict = PyDict::new(py);
    dict.set_item("client_identifier", attrs.client_identifier.as_deref())?;
    dict.set_item("module", attrs.module.as_deref())?;
    dict.set_item("action", attrs.action.as_deref())?;
    dict.set_item("ecid", attrs.ecid.as_deref())?;
    Ok(dict.unbind())
}

fn reply_to_query_result(py: Python<'_>, reply: WorkerReply) -> PyResult<OracleQueryResult> {
    match reply {
        WorkerReply::QueryOutcome(outcome) => outcome.into_py_query_result(py),
        WorkerReply::RowCount(n) => Ok(OracleQueryResult::new(
            py,
            Vec::new(),
            Vec::new(),
            n,
            None,
            None,
        )),
        _ => Ok(OracleQueryResult::new(
            py,
            Vec::new(),
            Vec::new(),
            0,
            None,
            None,
        )),
    }
}

fn extract_sessionless_txid(
    py: Python<'_>,
    transaction_id: Option<&Bound<'_, PyAny>>,
    required: bool,
) -> PyResult<Option<Vec<u8>>> {
    let Some(obj) = transaction_id else {
        if required {
            return Err(OracleError::Config(
                "Oracle sessionless transaction_id is required".to_owned(),
            )
            .to_py_err(py));
        }
        return Ok(None);
    };
    if obj.is_none() {
        if required {
            return Err(OracleError::Config(
                "Oracle sessionless transaction_id is required".to_owned(),
            )
            .to_py_err(py));
        }
        return Ok(None);
    }
    let bytes = if obj.is_instance_of::<PyBytes>() {
        obj.extract::<Vec<u8>>()?
    } else if obj.is_instance_of::<PyString>() {
        obj.extract::<String>()?.into_bytes()
    } else {
        return Err(OracleError::Config(
            "Oracle sessionless transaction_id must be a string or bytes".to_owned(),
        )
        .to_py_err(py));
    };
    validate_sessionless_txid(&bytes).map_err(|e| e.to_py_err(py))?;
    Ok(Some(bytes))
}

fn validate_sessionless_timeout(py: Python<'_>, timeout: i64, is_resume: bool) -> PyResult<u32> {
    let min_val = if is_resume { 0 } else { 1 };
    if timeout < min_val {
        return Err(OracleError::Config(
            "Oracle sessionless timeout must be positive (nonnegative on resume)".to_owned(),
        )
        .to_py_err(py));
    }
    u32::try_from(timeout).map_err(|_| {
        OracleError::Config("Oracle sessionless timeout exceeds u32 range".to_owned()).to_py_err(py)
    })
}

fn validate_transaction_priority_arg(
    py: Python<'_>,
    priority: &Bound<'_, PyAny>,
) -> PyResult<String> {
    let raw = if priority.is_instance_of::<PyString>() {
        priority.extract::<String>()?
    } else if let Ok(name_attr) = priority.getattr("name")
        && name_attr.is_instance_of::<PyString>()
    {
        name_attr.extract::<String>()?
    } else {
        return Err(OracleError::Config(
            "Oracle transaction priority must be DEFAULT, LOW, MEDIUM, or HIGH".to_owned(),
        )
        .to_py_err(py));
    };
    normalize_transaction_priority(&raw)
        .map(str::to_owned)
        .map_err(|e| e.to_py_err(py))
}

macro_rules! impl_oracle_client_pymethods {
    (
        $client:ident,
        cursor = $cursor:ident,
        unit_ret = $unit_ret:ty,
        bytes_ret = $bytes_ret:ty,
        single_ret = $single_ret:ty,
        pipeline_ret = $pipeline_ret:ty,
        single_calls = [ $( $sc_name:ident => $sc_shape:path ),* $(,)? ],
        extra = { $($extra:tt)* }
    ) => {
        impl $client {
            /// Construct a client wrapping an existing [`OracleWorkerHandle`].
            #[must_use]
            pub fn from_worker(worker: Arc<OracleWorkerHandle>) -> Self {
                Self {
                    worker,
                    lease: Arc::new(Mutex::new(None)),
                }
            }

            /// Return a reference to the underlying [`OracleWorkerHandle`].
            #[must_use]
            pub fn worker(&self) -> &Arc<OracleWorkerHandle> {
                &self.worker
            }
        }

        #[pymethods]
        impl $client {
            #[new]
            #[pyo3(signature = (
                *,
                user=None,
                password=None,
                proxy_user=None,
                session_timezone=None,
                dsn=None,
                host="localhost",
                port=1521,
                service_name="FREEPDB1",
                sid=None,
                tns_admin=None,
                connect_descriptor=None,
                protocol="tcp",
                ssl_server_dn_match=true,
                ssl_server_cert_dn=None,
                tls_profile="compatible",
                wallet_location=None,
                wallet_password=None,
                pem_cert_data=None,
                cwallet_sso_data=None,
                auth_mode="password",
                externalauth=false,
                access_token=None,
                token_auth_options=None,
                cclass=None,
                purity="SELF",
                connection_tag=None,
                stmtcachesize=64,
                prefetchrows=256,
                arraysize=256,
                call_timeout_ms=None,
                connect_timeout=10.0,
                enable_lowercase_column_names=true,
                client_identifier=None,
                module=None,
                action=None,
                ecid=None,
                enable_reset_relay=true,
            ))]
            pub fn new(
                py: Python<'_>,
                user: Option<String>,
                password: Option<String>,
                proxy_user: Option<String>,
                session_timezone: Option<String>,
                dsn: Option<String>,
                host: &str,
                port: i32,
                service_name: &str,
                sid: Option<String>,
                tns_admin: Option<String>,
                connect_descriptor: Option<String>,
                protocol: &str,
                ssl_server_dn_match: bool,
                ssl_server_cert_dn: Option<String>,
                tls_profile: &str,
                wallet_location: Option<String>,
                wallet_password: Option<String>,
                pem_cert_data: Option<Vec<u8>>,
                cwallet_sso_data: Option<Vec<u8>>,
                auth_mode: &str,
                externalauth: bool,
                access_token: Option<String>,
                token_auth_options: Option<BTreeMap<String, String>>,
                cclass: Option<String>,
                purity: &str,
                connection_tag: Option<String>,
                stmtcachesize: i32,
                prefetchrows: i64,
                arraysize: i64,
                call_timeout_ms: Option<i64>,
                connect_timeout: f64,
                enable_lowercase_column_names: bool,
                client_identifier: Option<String>,
                module: Option<String>,
                action: Option<String>,
                ecid: Option<String>,
                enable_reset_relay: bool,
            ) -> PyResult<Self> {
                let raw = build_raw_oracle_options(
                    user,
                    password,
                    proxy_user,
                    session_timezone,
                    dsn,
                    host.to_owned(),
                    port,
                    service_name.to_owned(),
                    sid,
                    tns_admin,
                    connect_descriptor,
                    protocol.to_owned(),
                    ssl_server_dn_match,
                    ssl_server_cert_dn,
                    tls_profile.to_owned(),
                    wallet_location,
                    wallet_password,
                    pem_cert_data,
                    cwallet_sso_data,
                    auth_mode.to_owned(),
                    externalauth,
                    access_token,
                    token_auth_options,
                    cclass,
                    purity.to_owned(),
                    connection_tag,
                    stmtcachesize,
                    prefetchrows,
                    arraysize,
                    call_timeout_ms,
                    connect_timeout,
                    enable_lowercase_column_names,
                    client_identifier,
                    module,
                    action,
                    ecid,
                );
                let mut cfg = OracleClientConfig::validate(raw).map_err(|e| e.to_py_err(py))?;
                cfg.enable_reset_relay = enable_reset_relay;
                let worker = OracleWorkerHandle::spawn(cfg).map_err(|e| e.to_py_err(py))?;
                Ok(Self {
                    worker: Arc::new(worker),
                    lease: Arc::new(Mutex::new(None)),
                })
            }

            #[getter]
            pub fn closed(&self) -> bool {
                self.worker.is_closed()
            }

            #[getter]
            pub fn in_transaction(&self) -> bool {
                self.worker.is_in_transaction()
            }

            #[getter]
            pub fn cclass(&self) -> Option<String> {
                self.worker.cclass()
            }

            #[getter]
            pub fn purity(&self) -> String {
                self.worker.purity()
            }

            #[getter]
            pub fn connection_tag(&self) -> Option<String> {
                self.worker.connection_tag()
            }

            #[setter]
            pub fn set_connection_tag(&self, tag: Option<String>) {
                self.worker.set_connection_tag(tag);
            }

            #[getter]
            pub fn tag(&self) -> Option<String> {
                self.worker.connection_tag()
            }

            #[setter]
            pub fn set_tag(&self, tag: Option<String>) {
                self.worker.set_connection_tag(tag);
            }

            #[getter]
            pub fn tag_matched(&self) -> bool {
                self.worker.tag_matched()
            }

            #[getter]
            pub fn was_created(&self) -> bool {
                self.worker.was_created()
            }

            #[getter]
            pub fn requested_tag(&self) -> Option<String> {
                self.worker.requested_tag()
            }

            #[getter]
            pub fn pending_session_attrs(&self, py: Python<'_>) -> PyResult<Option<Py<PyDict>>> {
                match self.worker.pending_session_attrs() {
                    Some(attrs) => Ok(Some(session_attrs_to_py_dict(py, &attrs)?)),
                    None => Ok(None),
                }
            }

            #[getter]
            pub fn active_session_attrs(&self, py: Python<'_>) -> PyResult<Py<PyDict>> {
                let attrs = self.worker.active_session_attrs();
                session_attrs_to_py_dict(py, &attrs)
            }

            #[getter]
            pub fn last_piggyback_frame(&self, py: Python<'_>) -> Option<Py<PyBytes>> {
                self.worker
                    .last_piggyback_frame()
                    .map(|bytes| PyBytes::new(py, &bytes).unbind())
            }

            #[pyo3(signature = (
                *,
                client_identifier=None,
                module=None,
                action=None,
                ecid=None,
            ))]
            pub fn set_session_attrs(
                &self,
                client_identifier: Option<String>,
                module: Option<String>,
                action: Option<String>,
                ecid: Option<String>,
            ) {
                self.worker
                    .stage_session_attrs(client_identifier, module, action, ecid);
            }

            pub fn connect(&self, py: Python<'_>) -> PyResult<$unit_ret> {
                self.dispatch_unit(py, WorkerCommand::Connect)
            }

            pub fn attach_lease(&self, py: Python<'_>, release: Py<PyAny>) {
                let previous = {
                    let mut slot = self.lease.lock().unwrap_or_else(|e| e.into_inner());
                    slot.replace(LeaseGuard::new(release))
                };
                if let Some(mut guard) = previous {
                    guard.release(py);
                }
            }

            pub fn release_lease(&self, py: Python<'_>) {
                let previous = {
                    let mut slot = self.lease.lock().unwrap_or_else(|e| e.into_inner());
                    slot.take()
                };
                if let Some(mut guard) = previous {
                    guard.release(py);
                }
            }

            #[pyo3(signature = (
                *,
                enable_uuid_binary = true,
                fetch_decimals = false,
                vector_return_format = "list",
                enable_lowercase_column_names = true,
                lazy_begin = false,
            ))]
            pub fn cursor(
                &self,
                py: Python<'_>,
                enable_uuid_binary: bool,
                fetch_decimals: bool,
                vector_return_format: &str,
                enable_lowercase_column_names: bool,
                lazy_begin: bool,
            ) -> PyResult<$cursor> {
                let parsed_format = VectorReturnFormat::parse(vector_return_format)
                    .map_err(|e| e.to_py_err(py))?;
                let options = OracleValueOptions {
                    enable_uuid_binary,
                    fetch_decimals,
                    vector_return_format: parsed_format,
                };
                Ok($cursor::new(
                    Arc::clone(&self.worker),
                    options,
                    enable_lowercase_column_names,
                    lazy_begin,
                ))
            }

            $(
                #[pyo3(
                    signature = (
                        sql,
                        params = None,
                        *,
                        out_binds = None,
                        enable_uuid_binary = true,
                        fetch_decimals = false,
                        vector_return_format = "list",
                        enable_lowercase_column_names = true,
                    ),
                    text_signature = "($self, sql, params=(), *, out_binds=None, enable_uuid_binary=True, fetch_decimals=False, vector_return_format='list', enable_lowercase_column_names=True)"
                )]
                pub fn $sc_name(
                    &self,
                    py: Python<'_>,
                    sql: &str,
                    params: Option<&Bound<'_, PyAny>>,
                    out_binds: Option<&Bound<'_, PyAny>>,
                    enable_uuid_binary: bool,
                    fetch_decimals: bool,
                    vector_return_format: &str,
                    enable_lowercase_column_names: bool,
                ) -> PyResult<$single_ret> {
                    self.single_call(
                        py,
                        sql,
                        params,
                        out_binds,
                        enable_uuid_binary,
                        fetch_decimals,
                        vector_return_format,
                        enable_lowercase_column_names,
                        $sc_shape,
                    )
                }
            )*

            #[pyo3(
                signature = (
                    sql,
                    params = None,
                    *,
                    out_binds = None,
                    enable_uuid_binary = true,
                    fetch_decimals = false,
                    vector_return_format = "list",
                    enable_lowercase_column_names = true,
                    list_names = false,
                ),
                text_signature = "($self, sql, params=(), *, out_binds=None, enable_uuid_binary=True, fetch_decimals=False, vector_return_format='list', enable_lowercase_column_names=True, list_names=False)"
            )]
            pub fn fetch_rows(
                &self,
                py: Python<'_>,
                sql: &str,
                params: Option<&Bound<'_, PyAny>>,
                out_binds: Option<&Bound<'_, PyAny>>,
                enable_uuid_binary: bool,
                fetch_decimals: bool,
                vector_return_format: &str,
                enable_lowercase_column_names: bool,
                list_names: bool,
            ) -> PyResult<$single_ret> {
                let shape = ReplyShape::RowsAndNames { list_names };
                self.single_call(
                    py,
                    sql,
                    params,
                    out_binds,
                    enable_uuid_binary,
                    fetch_decimals,
                    vector_return_format,
                    enable_lowercase_column_names,
                    shape,
                )
            }

            #[pyo3(signature = (sql, params = None, *, status = 200, enable_lowercase_column_names = true))]
            pub fn fetch_json_bytes(
                &self,
                py: Python<'_>,
                sql: &str,
                params: Option<&Bound<'_, PyAny>>,
                status: i64,
                enable_lowercase_column_names: bool,
            ) -> PyResult<$single_ret> {
                self.fetch_wire(
                    py,
                    sql,
                    params,
                    status,
                    enable_lowercase_column_names,
                    WireQuery::Rows(WireOutputFormat::JsonBytes),
                )
            }

            #[pyo3(signature = (sql, params = None, *, status = 200, enable_lowercase_column_names = true))]
            pub fn fetch_msgpack_bytes(
                &self,
                py: Python<'_>,
                sql: &str,
                params: Option<&Bound<'_, PyAny>>,
                status: i64,
                enable_lowercase_column_names: bool,
            ) -> PyResult<$single_ret> {
                self.fetch_wire(
                    py,
                    sql,
                    params,
                    status,
                    enable_lowercase_column_names,
                    WireQuery::Rows(WireOutputFormat::MsgPackBytes),
                )
            }

            #[pyo3(signature = (sql, params = None, *, status = 200, enable_lowercase_column_names = true))]
            pub fn fetch_raw_json_value(
                &self,
                py: Python<'_>,
                sql: &str,
                params: Option<&Bound<'_, PyAny>>,
                status: i64,
                enable_lowercase_column_names: bool,
            ) -> PyResult<$single_ret> {
                self.fetch_wire(
                    py,
                    sql,
                    params,
                    status,
                    enable_lowercase_column_names,
                    WireQuery::JsonValue,
                )
            }

            pub fn ping(&self, py: Python<'_>) -> PyResult<$unit_ret> {
                self.dispatch_unit(py, WorkerCommand::Ping)
            }

            pub fn cancel(&self) {
                self.worker.cancel();
            }

            pub fn begin(&self, py: Python<'_>) -> PyResult<$unit_ret> {
                self.dispatch_unit(py, WorkerCommand::Begin)
            }

            pub fn commit(&self, py: Python<'_>) -> PyResult<$unit_ret> {
                self.dispatch_unit(py, WorkerCommand::Commit)
            }

            pub fn rollback(&self, py: Python<'_>) -> PyResult<$unit_ret> {
                self.dispatch_unit(py, WorkerCommand::Rollback)
            }

            pub fn savepoint(&self, py: Python<'_>, name: String) -> PyResult<$unit_ret> {
                validate_savepoint_identifier(&name).map_err(|e| e.to_py_err(py))?;
                self.dispatch_unit(py, WorkerCommand::Savepoint(name))
            }

            pub fn rollback_to_savepoint(
                &self,
                py: Python<'_>,
                name: String,
            ) -> PyResult<$unit_ret> {
                validate_savepoint_identifier(&name).map_err(|e| e.to_py_err(py))?;
                self.dispatch_unit(py, WorkerCommand::RollbackToSavepoint(name))
            }

            #[pyo3(signature = (transaction_id=None, *, timeout=60, defer_round_trip=true))]
            pub fn begin_sessionless_transaction(
                &self,
                py: Python<'_>,
                transaction_id: Option<&Bound<'_, PyAny>>,
                timeout: i64,
                defer_round_trip: bool,
            ) -> PyResult<$bytes_ret> {
                let txid = extract_sessionless_txid(py, transaction_id, false)?;
                let resolved_timeout = validate_sessionless_timeout(py, timeout, false)?;
                self.dispatch_bytes(
                    py,
                    WorkerCommand::BeginSessionless {
                        txid,
                        timeout: resolved_timeout,
                        defer_round_trip,
                    },
                )
            }

            #[pyo3(signature = (transaction_id, *, timeout=60, defer_round_trip=true))]
            pub fn resume_sessionless_transaction(
                &self,
                py: Python<'_>,
                transaction_id: &Bound<'_, PyAny>,
                timeout: i64,
                defer_round_trip: bool,
            ) -> PyResult<$bytes_ret> {
                let txid = extract_sessionless_txid(py, Some(transaction_id), true)?
                    .ok_or_else(|| {
                        OracleError::Config(
                            "Oracle sessionless transaction_id is required".to_owned(),
                        )
                        .to_py_err(py)
                    })?;
                let resolved_timeout = validate_sessionless_timeout(py, timeout, true)?;
                self.dispatch_bytes(
                    py,
                    WorkerCommand::ResumeSessionless {
                        txid,
                        timeout: resolved_timeout,
                        defer_round_trip,
                    },
                )
            }

            pub fn suspend_sessionless_transaction(&self, py: Python<'_>) -> PyResult<$unit_ret> {
                self.dispatch_unit(py, WorkerCommand::SuspendSessionless)
            }

            pub fn set_transaction_priority(
                &self,
                py: Python<'_>,
                priority: &Bound<'_, PyAny>,
            ) -> PyResult<$unit_ret> {
                let normalized = validate_transaction_priority_arg(py, priority)?;
                self.dispatch_unit(py, WorkerCommand::SetTransactionPriority(normalized))
            }

            #[pyo3(signature = (operations, *, continue_on_error=false))]
            pub fn run_pipeline(
                &self,
                py: Python<'_>,
                operations: &Bound<'_, PyAny>,
                continue_on_error: bool,
            ) -> PyResult<$pipeline_ret> {
                self.execute_pipeline_batch(py, operations, continue_on_error)
            }

            $($extra)*
        }
    };
}

/// Synchronous physical Oracle session client (`vertebra.db.adapters.oracle._native.SyncOracleClient`).
#[derive(Clone)]
#[pyclass(
    name = "SyncOracleClient",
    module = "vertebra.db.adapters.oracle._native",
    frozen,
    immutable_type,
    weakref
)]
pub struct SyncOracleClient {
    worker: Arc<OracleWorkerHandle>,
    lease: Arc<Mutex<Option<LeaseGuard>>>,
}

impl SyncOracleClient {
    fn dispatch_unit(&self, py: Python<'_>, cmd: WorkerCommand) -> PyResult<()> {
        let worker = Arc::clone(&self.worker);
        py.detach(|| worker.dispatch_sync(cmd))
            .map(|_| ())
            .map_err(|e| e.to_py_err(py))
    }

    fn dispatch_bytes(&self, py: Python<'_>, cmd: WorkerCommand) -> PyResult<Py<PyBytes>> {
        let worker = Arc::clone(&self.worker);
        let reply = py
            .detach(|| worker.dispatch_sync(cmd))
            .map_err(|e| e.to_py_err(py))?;
        match reply {
            WorkerReply::Bytes(bytes) => Ok(PyBytes::new(py, &bytes).unbind()),
            _ => Ok(PyBytes::new(py, &[]).unbind()),
        }
    }

    fn single_call(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        out_binds: Option<&Bound<'_, PyAny>>,
        enable_uuid_binary: bool,
        fetch_decimals: bool,
        vector_return_format: &str,
        enable_lowercase_column_names: bool,
        shape: ReplyShape,
    ) -> PyResult<Py<PyAny>> {
        let parsed_format =
            VectorReturnFormat::parse(vector_return_format).map_err(|e| e.to_py_err(py))?;
        let options = OracleValueOptions {
            enable_uuid_binary,
            fetch_decimals,
            vector_return_format: parsed_format,
        };
        let prepared = prepare_execute(
            py,
            sql,
            params,
            out_binds,
            options,
            enable_lowercase_column_names,
        )?;
        run_single_call_sync(py, &self.worker, prepared, shape)
    }

    fn fetch_wire(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        status: i64,
        enable_lowercase_column_names: bool,
        query: WireQuery,
    ) -> PyResult<Py<PyAny>> {
        let status = raw_status(status)?;
        let options = OracleValueOptions {
            enable_uuid_binary: true,
            fetch_decimals: false,
            vector_return_format: VectorReturnFormat::List,
        };
        let prepared = prepare_execute(
            py,
            sql,
            params,
            None,
            options,
            enable_lowercase_column_names,
        )?;
        let lowercase = prepared.lowercase;
        let encoded = py
            .detach(|| {
                self.worker
                    .dispatch_sync(prepared.cmd)
                    .map(|reply| encode_oracle_wire_reply(reply, query, lowercase))
            })
            .map_err(|e| e.to_py_err(py))?;
        encoded.into_response(py, status)
    }
}

impl_oracle_client_pymethods!(
    SyncOracleClient,
    cursor = SyncOracleCursor,
    unit_ret = (),
    bytes_ret = Py<PyBytes>,
    single_ret = Py<PyAny>,
    pipeline_ret = Vec<OraclePipelineOutcome>,
    single_calls = [
        fetch_dicts => ReplyShape::Dicts,
        fetch_value => ReplyShape::FirstValue,
        execute_dml => ReplyShape::Dml,
    ],
    extra = {
        pub fn close(&self, py: Python<'_>) -> PyResult<()> {
            let worker = Arc::clone(&self.worker);
            let res = py
                .detach(|| worker.close_sync())
                .map_err(|e| e.to_py_err(py));
            self.release_lease(py);
            res
        }

        #[pyo3(signature = (sql, *, enable_lowercase_column_names=None))]
        pub fn describe(
            &self,
            py: Python<'_>,
            sql: String,
            enable_lowercase_column_names: Option<bool>,
        ) -> PyResult<Py<PyTuple>> {
            let lowercase = enable_lowercase_column_names
                .unwrap_or(self.worker.config().enable_lowercase_column_names);
            let worker = Arc::clone(&self.worker);
            let cols = py
                .detach(|| worker.describe_sync(&sql, lowercase))
                .map_err(|e| e.to_py_err(py))?;
            let mut py_cols = Vec::with_capacity(cols.len());
            for col in cols {
                py_cols.push(Py::new(py, col)?);
            }
            Ok(PyTuple::new(py, py_cols)?.unbind())
        }

        #[pyo3(signature = (
            sql,
            params=None,
            *,
            out_binds=None,
            fetch_decimals=false,
            enable_lowercase_column_names=None,
            suspend_on_success=false,
        ))]
        pub fn execute(
            &self,
            py: Python<'_>,
            sql: String,
            params: Option<&Bound<'_, PyAny>>,
            out_binds: Option<&Bound<'_, PyAny>>,
            fetch_decimals: bool,
            enable_lowercase_column_names: Option<bool>,
            suspend_on_success: bool,
        ) -> PyResult<OracleQueryResult> {
            let bind_args = extract_bind_args(params).map_err(|e| e.to_py_err(py))?;
            let out_spec = extract_out_bind_spec(out_binds).map_err(|e| e.to_py_err(py))?;
            let lowercase = enable_lowercase_column_names
                .unwrap_or(self.worker.config().enable_lowercase_column_names);
            let worker = Arc::clone(&self.worker);
            let reply = py
                .detach(|| {
                    worker.dispatch_sync(WorkerCommand::Execute {
                        sql,
                        params: bind_args,
                        out_binds: out_spec,
                        fetch_decimals,
                        lowercase_column_names: lowercase,
                        suspend_on_success,
                    })
                })
                .map_err(|e| e.to_py_err(py))?;
            reply_to_query_result(py, reply)
        }

        pub fn execute_many(
            &self,
            py: Python<'_>,
            sql: String,
            params_seq: &Bound<'_, PyAny>,
        ) -> PyResult<usize> {
            self.worker.ensure_open().map_err(|e| e.to_py_err(py))?;
            let seq = extract_bind_seq(params_seq).map_err(|e| e.to_py_err(py))?;
            if seq.is_empty() {
                return Ok(0);
            }
            let worker = Arc::clone(&self.worker);
            let reply = py
                .detach(|| {
                    worker.dispatch_sync(WorkerCommand::ExecuteMany {
                        sql,
                        params_seq: seq,
                    })
                })
                .map_err(|e| e.to_py_err(py))?;
            match reply {
                WorkerReply::RowCount(n) => Ok(n),
                _ => Ok(0),
            }
        }

        #[pyo3(signature = (
            sql,
            params=None,
            *,
            batch_size=8192,
            force_shm=None,
            enable_lowercase_column_names=None,
        ))]
        pub fn query_arrow(
            &self,
            py: Python<'_>,
            sql: String,
            params: Option<&Bound<'_, PyAny>>,
            batch_size: usize,
            force_shm: Option<bool>,
            enable_lowercase_column_names: Option<bool>,
        ) -> PyResult<Py<PyAny>> {
            let bind_args = extract_bind_args(params).map_err(|e| e.to_py_err(py))?;
            let lowercase = enable_lowercase_column_names
                .unwrap_or(self.worker.config().enable_lowercase_column_names);
            let worker = Arc::clone(&self.worker);
            let reply = py
                .detach(|| {
                    worker.dispatch_sync(WorkerCommand::QueryArrow {
                        sql,
                        params: bind_args,
                        batch_size: batch_size.max(1),
                        lowercase_column_names: lowercase,
                        force_shm,
                    })
                })
                .map_err(|e| e.to_py_err(py))?;
            match reply {
                WorkerReply::ArrowDelivery(delivery) => build_py_arrow_cursor(py, delivery),
                _ => build_py_arrow_cursor(
                    py,
                    ArrowIpcDelivery::Inline {
                        ipc_bytes: Vec::new(),
                        row_count: 0,
                        columns: Vec::new(),
                    },
                ),
            }
        }

        #[pyo3(signature = (
            table_name,
            source,
            *,
            columns=None,
            direct_path=false,
            batch_size=16384,
        ))]
        pub fn load_from_arrow(
            &self,
            py: Python<'_>,
            table_name: String,
            source: &Bound<'_, PyAny>,
            columns: Option<Vec<String>>,
            direct_path: bool,
            batch_size: usize,
        ) -> PyResult<usize> {
            self.worker.ensure_open().map_err(|e| e.to_py_err(py))?;
            crate::arrow::validate_oracle_table_name(&table_name).map_err(|e| e.to_py_err(py))?;
            if let Some(ref cols) = columns {
                for col in cols {
                    crate::arrow::validate_oracle_column_name(col)
                        .map_err(|e| e.to_py_err(py))?;
                }
            }
            let input = extract_oracle_arrow_input(py, source).map_err(|e| e.to_py_err(py))?;
            let worker = Arc::clone(&self.worker);
            let reply = py
                .detach(|| {
                    worker.dispatch_sync(WorkerCommand::LoadArrow {
                        table_name,
                        input,
                        columns,
                        direct_path,
                        batch_size: batch_size.max(1),
                    })
                })
                .map_err(|e| e.to_py_err(py))?;
            match reply {
                WorkerReply::RowCount(n) => Ok(n),
                _ => Ok(0),
            }
        }

        #[pyo3(signature = (operations, *, continue_on_error=false))]
        pub fn execute_pipeline_batch(
            &self,
            py: Python<'_>,
            operations: &Bound<'_, PyAny>,
            continue_on_error: bool,
        ) -> PyResult<Vec<OraclePipelineOutcome>> {
            self.worker.ensure_open().map_err(|e| e.to_py_err(py))?;
            let lowercase = self.worker.config().enable_lowercase_column_names;
            let ops = extract_pipeline_ops(operations, false, lowercase)
                .map_err(|e| e.to_py_err(py))?;
            if ops.is_empty() {
                return Ok(Vec::new());
            }
            let worker = Arc::clone(&self.worker);
            let reply = py
                .detach(|| {
                    worker.dispatch_sync(WorkerCommand::PipelineBatch {
                        ops,
                        continue_on_error,
                    })
                })
                .map_err(|e| e.to_py_err(py))?;
            match reply {
                WorkerReply::PipelineOutcomes(steps) => {
                    let mut py_outcomes = Vec::with_capacity(steps.len());
                    for step in steps {
                        py_outcomes.push(step.into_py_outcome(py)?);
                    }
                    Ok(py_outcomes)
                }
                _ => Ok(Vec::new()),
            }
        }

        #[pyo3(signature = (
            *,
            queue_name,
            payload,
            consumer_name=None,
            correlation_id=None,
        ))]
        pub fn enqueue_notification<'py>(
            &self,
            py: Python<'py>,
            queue_name: String,
            payload: Vec<u8>,
            consumer_name: Option<String>,
            correlation_id: Option<String>,
        ) -> PyResult<Bound<'py, PyBytes>> {
            let worker = Arc::clone(&self.worker);
            let msg_id = py
                .detach(|| {
                    enqueue_notification_sync(
                        &worker,
                        &queue_name,
                        &payload,
                        consumer_name.as_deref(),
                        correlation_id.as_deref(),
                    )
                })
                .map_err(|e| e.to_py_err(py))?;
            Ok(PyBytes::new(py, &msg_id))
        }

        #[pyo3(signature = (
            *,
            queue_name,
            consumer_name=None,
            wait_timeout_seconds=5,
            max_buffered=1024,
        ))]
        pub fn open_listener(
            &self,
            py: Python<'_>,
            queue_name: String,
            consumer_name: Option<String>,
            wait_timeout_seconds: u32,
            max_buffered: usize,
        ) -> PyResult<SyncOracleListener> {
            self.worker.ensure_open().map_err(|e| e.to_py_err(py))?;
            validate_aq_identifier(&queue_name, "queue_name").map_err(|e| e.to_py_err(py))?;
            if let Some(ref c) = consumer_name {
                validate_aq_identifier(c, "consumer_name").map_err(|e| e.to_py_err(py))?;
            }
            if max_buffered == 0 {
                return Err(OracleError::Config(
                    "SyncOracleListener max_buffered must be >= 1".to_owned(),
                )
                .to_py_err(py));
            }
            let cfg = self.worker.config_arc();
            SyncOracleListener::spawn(
                cfg,
                queue_name,
                consumer_name,
                wait_timeout_seconds,
                max_buffered,
            )
            .map_err(|e| e.to_py_err(py))
        }
    }
);

/// Asynchronous physical Oracle session client (`vertebra.db.adapters.oracle._native.AsyncOracleClient`).
#[derive(Clone)]
#[pyclass(
    name = "AsyncOracleClient",
    module = "vertebra.db.adapters.oracle._native",
    frozen,
    immutable_type,
    weakref
)]
pub struct AsyncOracleClient {
    worker: Arc<OracleWorkerHandle>,
    lease: Arc<Mutex<Option<LeaseGuard>>>,
}

impl AsyncOracleClient {
    fn dispatch_unit(&self, py: Python<'_>, cmd: WorkerCommand) -> PyResult<TaskAwaitable> {
        self.worker.dispatch_async(py, cmd, |py, _| Ok(py.None()))
    }

    fn dispatch_bytes(&self, py: Python<'_>, cmd: WorkerCommand) -> PyResult<TaskAwaitable> {
        self.worker
            .dispatch_async(py, cmd, |py, reply| match reply {
                WorkerReply::Bytes(bytes) => Ok(PyBytes::new(py, &bytes).into_any().unbind()),
                _ => Ok(PyBytes::new(py, &[]).into_any().unbind()),
            })
    }

    fn single_call(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        out_binds: Option<&Bound<'_, PyAny>>,
        enable_uuid_binary: bool,
        fetch_decimals: bool,
        vector_return_format: &str,
        enable_lowercase_column_names: bool,
        shape: ReplyShape,
    ) -> PyResult<TaskAwaitable> {
        let parsed_format =
            VectorReturnFormat::parse(vector_return_format).map_err(|e| e.to_py_err(py))?;
        let options = OracleValueOptions {
            enable_uuid_binary,
            fetch_decimals,
            vector_return_format: parsed_format,
        };
        let prepared = prepare_execute(
            py,
            sql,
            params,
            out_binds,
            options,
            enable_lowercase_column_names,
        )?;
        spawn_single_call(py, Arc::clone(&self.worker), prepared, shape)
    }

    fn fetch_wire(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        status: i64,
        enable_lowercase_column_names: bool,
        query: WireQuery,
    ) -> PyResult<TaskAwaitable> {
        let status = raw_status(status)?;
        let options = OracleValueOptions {
            enable_uuid_binary: true,
            fetch_decimals: false,
            vector_return_format: VectorReturnFormat::List,
        };
        let prepared = prepare_execute(
            py,
            sql,
            params,
            None,
            options,
            enable_lowercase_column_names,
        )?;
        let lowercase = prepared.lowercase;
        let worker = Arc::clone(&self.worker);
        spawn_rust_db_task_with_attr(
            py,
            async move {
                let reply = worker.dispatch_async_raw(prepared.cmd).await?;
                Ok::<WireResult, OracleError>(encode_oracle_wire_reply(reply, query, lowercase))
            },
            move |py, encoded| encoded.into_response(py, status),
            |py, err| err.to_py_err(py),
            ORACLE_COMPLETION_DRAINER_ATTR,
        )
    }
}

impl_oracle_client_pymethods!(
    AsyncOracleClient,
    cursor = AsyncOracleCursor,
    unit_ret = TaskAwaitable,
    bytes_ret = TaskAwaitable,
    single_ret = TaskAwaitable,
    pipeline_ret = TaskAwaitable,
    single_calls = [
        fetch_dicts => ReplyShape::Dicts,
        fetch_value => ReplyShape::FirstValue,
        execute_dml => ReplyShape::Dml,
    ],
    extra = {
        pub fn close(&self, py: Python<'_>) -> PyResult<TaskAwaitable> {
            let previous = {
                let mut slot = self.lease.lock().unwrap_or_else(|e| e.into_inner());
                slot.take()
            };
            self.worker
                .dispatch_async(py, WorkerCommand::Close, move |py, _| {
                    if let Some(mut guard) = previous {
                        guard.release(py);
                    }
                    Ok(py.None())
                })
        }

        #[pyo3(signature = (sql, *, enable_lowercase_column_names=None))]
        pub fn describe(
            &self,
            py: Python<'_>,
            sql: String,
            enable_lowercase_column_names: Option<bool>,
        ) -> PyResult<TaskAwaitable> {
            let lowercase = enable_lowercase_column_names
                .unwrap_or(self.worker.config().enable_lowercase_column_names);
            self.worker.dispatch_async(
                py,
                WorkerCommand::Describe {
                    sql,
                    lowercase_column_names: lowercase,
                },
                |py, reply| match reply {
                    WorkerReply::Columns(cols) => {
                        let mut py_cols = Vec::with_capacity(cols.len());
                        for col in cols {
                            py_cols.push(Py::new(py, col)?);
                        }
                        Ok(PyTuple::new(py, py_cols)?.into_any().unbind())
                    }
                    _ => Ok(PyTuple::empty(py).into_any().unbind()),
                },
            )
        }

        #[pyo3(signature = (
            sql,
            params=None,
            *,
            out_binds=None,
            fetch_decimals=false,
            enable_lowercase_column_names=None,
            suspend_on_success=false,
        ))]
        pub fn execute(
            &self,
            py: Python<'_>,
            sql: String,
            params: Option<&Bound<'_, PyAny>>,
            out_binds: Option<&Bound<'_, PyAny>>,
            fetch_decimals: bool,
            enable_lowercase_column_names: Option<bool>,
            suspend_on_success: bool,
        ) -> PyResult<TaskAwaitable> {
            let bind_args = extract_bind_args(params).map_err(|e| e.to_py_err(py))?;
            let out_spec = extract_out_bind_spec(out_binds).map_err(|e| e.to_py_err(py))?;
            let lowercase = enable_lowercase_column_names
                .unwrap_or(self.worker.config().enable_lowercase_column_names);
            self.worker.dispatch_async(
                py,
                WorkerCommand::Execute {
                    sql,
                    params: bind_args,
                    out_binds: out_spec,
                    fetch_decimals,
                    lowercase_column_names: lowercase,
                    suspend_on_success,
                },
                |py, reply| {
                    let qres = reply_to_query_result(py, reply)?;
                    Ok(Py::new(py, qres)?.into_any())
                },
            )
        }

        pub fn execute_many(
            &self,
            py: Python<'_>,
            sql: String,
            params_seq: &Bound<'_, PyAny>,
        ) -> PyResult<TaskAwaitable> {
            self.worker.ensure_open().map_err(|e| e.to_py_err(py))?;
            let seq = extract_bind_seq(params_seq).map_err(|e| e.to_py_err(py))?;
            if seq.is_empty() {
                return spawn_rust_db_task_with_attr(
                    py,
                    async { Ok::<usize, OracleError>(0) },
                    |py, n| Ok(n.into_pyobject(py)?.into_any().unbind()),
                    |py, err| err.to_py_err(py),
                    ORACLE_COMPLETION_DRAINER_ATTR,
                );
            }
            self.worker.dispatch_async(
                py,
                WorkerCommand::ExecuteMany {
                    sql,
                    params_seq: seq,
                },
                |py, reply| match reply {
                    WorkerReply::RowCount(n) => Ok(n.into_pyobject(py)?.into_any().unbind()),
                    _ => Ok(0usize.into_pyobject(py)?.into_any().unbind()),
                },
            )
        }

        #[pyo3(signature = (
            sql,
            params=None,
            *,
            batch_size=8192,
            force_shm=None,
            enable_lowercase_column_names=None,
        ))]
        pub fn query_arrow(
            &self,
            py: Python<'_>,
            sql: String,
            params: Option<&Bound<'_, PyAny>>,
            batch_size: usize,
            force_shm: Option<bool>,
            enable_lowercase_column_names: Option<bool>,
        ) -> PyResult<TaskAwaitable> {
            let bind_args = extract_bind_args(params).map_err(|e| e.to_py_err(py))?;
            let lowercase = enable_lowercase_column_names
                .unwrap_or(self.worker.config().enable_lowercase_column_names);
            self.worker.dispatch_async(
                py,
                WorkerCommand::QueryArrow {
                    sql,
                    params: bind_args,
                    batch_size: batch_size.max(1),
                    lowercase_column_names: lowercase,
                    force_shm,
                },
                move |py, reply| match reply {
                    WorkerReply::ArrowDelivery(delivery) => build_py_arrow_cursor(py, delivery),
                    _ => build_py_arrow_cursor(
                        py,
                        ArrowIpcDelivery::Inline {
                            ipc_bytes: Vec::new(),
                            row_count: 0,
                            columns: Vec::new(),
                        },
                    ),
                },
            )
        }

        #[pyo3(signature = (
            table_name,
            source,
            *,
            columns=None,
            direct_path=false,
            batch_size=16384,
        ))]
        pub fn load_from_arrow(
            &self,
            py: Python<'_>,
            table_name: String,
            source: &Bound<'_, PyAny>,
            columns: Option<Vec<String>>,
            direct_path: bool,
            batch_size: usize,
        ) -> PyResult<TaskAwaitable> {
            self.worker.ensure_open().map_err(|e| e.to_py_err(py))?;
            crate::arrow::validate_oracle_table_name(&table_name).map_err(|e| e.to_py_err(py))?;
            if let Some(ref cols) = columns {
                for col in cols {
                    crate::arrow::validate_oracle_column_name(col)
                        .map_err(|e| e.to_py_err(py))?;
                }
            }
            let input = extract_oracle_arrow_input(py, source).map_err(|e| e.to_py_err(py))?;
            self.worker.dispatch_async(
                py,
                WorkerCommand::LoadArrow {
                    table_name,
                    input,
                    columns,
                    direct_path,
                    batch_size: batch_size.max(1),
                },
                |py, reply| match reply {
                    WorkerReply::RowCount(n) => Ok(n.into_pyobject(py)?.into_any().unbind()),
                    _ => Ok(0usize.into_pyobject(py)?.into_any().unbind()),
                },
            )
        }

        #[pyo3(signature = (operations, *, continue_on_error=false))]
        pub fn execute_pipeline_batch(
            &self,
            py: Python<'_>,
            operations: &Bound<'_, PyAny>,
            continue_on_error: bool,
        ) -> PyResult<TaskAwaitable> {
            self.worker.ensure_open().map_err(|e| e.to_py_err(py))?;
            let lowercase = self.worker.config().enable_lowercase_column_names;
            let ops = extract_pipeline_ops(operations, false, lowercase)
                .map_err(|e| e.to_py_err(py))?;
            if ops.is_empty() {
                return spawn_rust_db_task_with_attr(
                    py,
                    async { Ok::<Vec<WorkerPipelineStepOutcome>, OracleError>(Vec::new()) },
                    |py, _| Ok(PyList::empty(py).into_any().unbind()),
                    |py, err| err.to_py_err(py),
                    ORACLE_COMPLETION_DRAINER_ATTR,
                );
            }
            self.worker.dispatch_async(
                py,
                WorkerCommand::PipelineBatch {
                    ops,
                    continue_on_error,
                },
                |py, reply| match reply {
                    WorkerReply::PipelineOutcomes(steps) => {
                        let mut py_outcomes = Vec::with_capacity(steps.len());
                        for step in steps {
                            let out = step.into_py_outcome(py)?;
                            py_outcomes.push(Py::new(py, out)?);
                        }
                        let list = PyList::new(py, py_outcomes)?;
                        Ok(list.into_any().unbind())
                    }
                    _ => Ok(PyList::empty(py).into_any().unbind()),
                },
            )
        }

        #[pyo3(signature = (
            *,
            queue_name,
            consumer_name=None,
            wait_timeout_seconds=5,
            max_buffered=1024,
        ))]
        pub fn open_listener(
            &self,
            py: Python<'_>,
            queue_name: String,
            consumer_name: Option<String>,
            wait_timeout_seconds: u32,
            max_buffered: usize,
        ) -> PyResult<TaskAwaitable> {
            self.worker.ensure_open().map_err(|e| e.to_py_err(py))?;
            validate_aq_identifier(&queue_name, "queue_name").map_err(|e| e.to_py_err(py))?;
            if let Some(ref c) = consumer_name {
                validate_aq_identifier(c, "consumer_name").map_err(|e| e.to_py_err(py))?;
            }
            if max_buffered == 0 {
                return Err(OracleError::Config(
                    "AsyncOracleListener max_buffered must be >= 1".to_owned(),
                )
                .to_py_err(py));
            }
            let cfg = self.worker.config_arc();
            spawn_rust_db_task_with_attr(
                py,
                async move {
                    AsyncOracleListener::spawn(
                        cfg,
                        queue_name,
                        consumer_name,
                        wait_timeout_seconds,
                        max_buffered,
                    )
                },
                |py, listener| Ok(Py::new(py, listener)?.into_any()),
                |py, err| err.to_py_err(py),
                ORACLE_COMPLETION_DRAINER_ATTR,
            )
        }

        #[pyo3(signature = (
            *,
            queue_name,
            payload,
            consumer_name=None,
            correlation_id=None,
        ))]
        pub fn enqueue_notification(
            &self,
            py: Python<'_>,
            queue_name: String,
            payload: Vec<u8>,
            consumer_name: Option<String>,
            correlation_id: Option<String>,
        ) -> PyResult<TaskAwaitable> {
            self.worker.ensure_open().map_err(|e| e.to_py_err(py))?;
            validate_aq_identifier(&queue_name, "queue_name").map_err(|e| e.to_py_err(py))?;
            if let Some(ref c) = consumer_name {
                validate_aq_identifier(c, "consumer_name").map_err(|e| e.to_py_err(py))?;
            }
            let worker = Arc::clone(&self.worker);
            spawn_blocking_completion(
                py,
                move || {
                    enqueue_notification_sync(
                        &worker,
                        &queue_name,
                        &payload,
                        consumer_name.as_deref(),
                        correlation_id.as_deref(),
                    )
                },
                |py, msg_id| Ok(PyBytes::new(py, &msg_id).into_any().unbind()),
                |py, err| err.to_py_err(py),
                ORACLE_COMPLETION_DRAINER_ATTR,
            )
        }
    }
);

#[cfg(test)]
mod wire_encode_tests {
    use super::*;
    use crate::client::{OutBindsPayload, WorkerQueryOutcome};
    use crate::types::OracleColumn;

    fn col(name: &str) -> OracleColumn {
        OracleColumn::new(
            name.to_owned(),
            "VARCHAR2".to_owned(),
            1,
            None,
            None,
            None,
            true,
        )
    }

    #[test]
    fn encodes_oracle_rows_json_msgpack_and_raw_value() {
        let outcome = WorkerQueryOutcome {
            columns: vec![
                col("ID"),
                col("NAME"),
                col("AMOUNT"),
                col("WHEN"),
                col("RAW"),
            ],
            rows: vec![vec![
                OracleCellValue::Int(42),
                OracleCellValue::Str("alice".to_owned()),
                OracleCellValue::DecimalStr("12.50".to_owned()),
                OracleCellValue::Date {
                    year: 2026,
                    month: 12,
                    day: 20,
                },
                OracleCellValue::Null,
            ]],
            rowcount: 1,
            out_binds: OutBindsPayload::None,
            lastrowid: None,
            fetch_decimals: false,
        };
        let json = encode_oracle_wire_reply(
            WorkerReply::QueryOutcome(outcome.clone()),
            WireQuery::Rows(WireOutputFormat::JsonBytes),
            true,
        );
        assert_eq!(json.row_count, 1);
        let bytes = json.payload.unwrap().unwrap();
        assert_eq!(
            String::from_utf8(bytes).unwrap(),
            r#"[{"id":42,"name":"alice","amount":"12.50","when":"2026-12-20","raw":null}]"#
        );

        let mp = encode_oracle_wire_reply(
            WorkerReply::QueryOutcome(outcome),
            WireQuery::Rows(WireOutputFormat::MsgPackBytes),
            false,
        );
        assert_eq!(mp.row_count, 1);
        assert!(!mp.payload.unwrap().unwrap().is_empty());

        let dml = encode_oracle_wire_reply(
            WorkerReply::RowCount(3),
            WireQuery::Rows(WireOutputFormat::JsonBytes),
            true,
        );
        assert_eq!(dml.row_count, 3);
        assert_eq!(dml.payload.unwrap().unwrap(), b"[]");

        let nan_outcome = WorkerQueryOutcome {
            columns: vec![col("X")],
            rows: vec![vec![OracleCellValue::Float(f64::NAN)]],
            rowcount: 1,
            out_binds: OutBindsPayload::None,
            lastrowid: None,
            fetch_decimals: false,
        };
        assert!(
            encode_oracle_wire_reply(
                WorkerReply::QueryOutcome(nan_outcome.clone()),
                WireQuery::Rows(WireOutputFormat::JsonBytes),
                true,
            )
            .payload
            .is_err()
        );
        assert!(
            encode_oracle_wire_reply(
                WorkerReply::QueryOutcome(nan_outcome),
                WireQuery::Rows(WireOutputFormat::MsgPackBytes),
                true,
            )
            .payload
            .is_ok()
        );

        for vec_data in [
            OracleVectorData::Float32(vec![1.0, f32::NAN]),
            OracleVectorData::Float32(vec![f32::INFINITY]),
            OracleVectorData::Float64(vec![f64::NAN]),
            OracleVectorData::Float64(vec![f64::NEG_INFINITY]),
        ] {
            let vec_outcome = WorkerQueryOutcome {
                columns: vec![col("V")],
                rows: vec![vec![OracleCellValue::Vector(vec_data)]],
                rowcount: 1,
                out_binds: OutBindsPayload::None,
                lastrowid: None,
                fetch_decimals: false,
            };
            assert!(
                encode_oracle_wire_reply(
                    WorkerReply::QueryOutcome(vec_outcome),
                    WireQuery::Rows(WireOutputFormat::JsonBytes),
                    true,
                )
                .payload
                .is_err()
            );
        }
    }
}
