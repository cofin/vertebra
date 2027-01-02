//! PyO3 bridge exposing free-threaded `FlightServerHandle` and `FlightSqlServerHandle`.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use arrow_array::ffi::FFI_ArrowSchema;
use arrow_array::{
    ArrayRef, BinaryArray, BooleanArray, Float64Array, Int32Array, Int64Array, RecordBatch,
    RecordBatchReader, StringArray,
};
use arrow_flight::flight_descriptor::DescriptorType;
use arrow_flight::sql::SqlInfo;
use arrow_flight::sql::metadata::{
    GetCatalogsBuilder, GetDbSchemasBuilder, GetTableTypesBuilder, GetTablesBuilder, SqlInfoData,
    SqlInfoDataBuilder,
};
use arrow_flight::{
    Action, ActionType, Criteria, FlightData, FlightDescriptor, FlightEndpoint, FlightInfo,
    HandshakeRequest, HandshakeResponse, IpcMessage, PutResult, Result as FlightActionResult,
    SchemaAsIpc, SchemaResult, Ticket,
};
use arrow_ipc::writer::IpcWriteOptions;
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use bytes::Bytes;
use dashmap::DashMap;
use futures_util::StreamExt;
use pyo3::exceptions::{PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyAny, PyBytes, PyCapsule, PyDict, PyMapping, PyTuple};
use tokio::sync::mpsc;
use tonic::metadata::{AsciiMetadataKey, MetadataMap, MetadataValue};
use vertebra_db::arrow_ffi::record_batch_logical_memory_size;
use vertebra_db::{
    ARROW_SCHEMA_CAPSULE_NAME, ArrowFfiInput, ArrowStreamSource, BoxFuture, CancelHandle,
    ChannelArrowStreamSource, TransportError, VecArrowStreamSource, encode_batches_to_ipc_bytes,
    try_extract_arrow_ffi,
};
use vertebra_http::jwks::{JwksConfig, JwksVerifier};
use vertebra_http::tls::ClientIdentity;

use super::{
    RunningServer, abort_server_nonblocking, build_tls_acceptor, parse_bind_addr, shutdown_server,
    spawn_server,
};
use crate::flight::{
    AllowAnonymousFlightAuth, DEFAULT_MAX_CONNECTIONS, DEFAULT_MAX_DECODING_MESSAGE_SIZE,
    DEFAULT_MAX_ENCODING_MESSAGE_SIZE, DEFAULT_MAX_PREPARED_STATEMENTS,
    DEFAULT_PREPARED_STATEMENT_TTL_SECS, DEFAULT_STREAM_BUFFER_BATCHES, FlightAuthProvider,
    FlightBackend, FlightError, FlightPrincipal, FlightServer, FlightServerConfig,
    FlightSqlService, GetTablesFilter, HandshakeOutput, JwksFlightAuth, PreparedStatementInfo,
    PreparedStatementRegistry, VertebraFlightSqlAdapter, arrow_stream_to_flight_data,
    build_flight_info_for_schema, decode_flight_data_stream,
};

fn reject_awaitable(
    py: Python<'_>,
    obj: &Bound<'_, PyAny>,
    context: &str,
) -> Result<(), FlightError> {
    if obj.hasattr(pyo3::intern!(py, "__await__")).unwrap_or(false) {
        let close_attr = pyo3::intern!(py, "close");
        if obj.hasattr(close_attr).unwrap_or(false) {
            let _ = obj.call_method0(close_attr);
        }
        return Err(FlightError::InvalidArgument(format!(
            "{context} must be synchronous; async coroutines/awaitables are not supported"
        )));
    }
    Ok(())
}

fn parse_simple_field(name: &str, raw_type: &str) -> Result<Field, FlightError> {
    match raw_type.trim().to_ascii_lowercase().as_str() {
        "bool" | "boolean" => Ok(Field::new(name, DataType::Boolean, true)),
        "int" | "int4" | "int32" | "integer" => Ok(Field::new(name, DataType::Int32, true)),
        "bigint" | "int8" | "int64" => Ok(Field::new(name, DataType::Int64, true)),
        "float" | "float8" | "float64" | "double" => Ok(Field::new(name, DataType::Float64, true)),
        "bytes" | "binary" | "bytea" => Ok(Field::new(name, DataType::Binary, true)),
        "text" | "str" | "string" | "utf8" => Ok(Field::new(name, DataType::Utf8, true)),
        other => Err(FlightError::InvalidArgument(format!(
            "unsupported Arrow Flight Python column type `{other}`"
        ))),
    }
}

fn build_batch_from_tuple(
    py: Python<'_>,
    pair: &Bound<'_, PyTuple>,
) -> Result<(SchemaRef, RecordBatch), FlightError> {
    if pair.len() != 2 {
        return Err(FlightError::InvalidArgument(
            "tuple callback result must have length 2: (columns, rows)".to_owned(),
        ));
    }
    let cols_raw: Vec<(String, String)> = pair
        .get_item(0)
        .and_then(|item| item.extract())
        .map_err(|err| FlightError::InvalidArgument(err.to_string()))?;
    let mut fields = Vec::with_capacity(cols_raw.len());
    for (name, ty) in &cols_raw {
        fields.push(parse_simple_field(name, ty)?);
    }
    let schema = Arc::new(Schema::new(fields));
    let rows_obj = pair
        .get_item(1)
        .map_err(|err| FlightError::InvalidArgument(err.to_string()))?;
    let rows: Vec<Vec<Py<PyAny>>> = rows_obj
        .try_iter()
        .map_err(|err| FlightError::InvalidArgument(err.to_string()))?
        .map(|row_res| {
            let row = row_res.map_err(|err| FlightError::InvalidArgument(err.to_string()))?;
            let cells: Result<Vec<Py<PyAny>>, FlightError> = row
                .try_iter()
                .map_err(|err| FlightError::InvalidArgument(err.to_string()))?
                .map(|cell| {
                    cell.map(Bound::unbind)
                        .map_err(|err| FlightError::InvalidArgument(err.to_string()))
                })
                .collect();
            let cells = cells?;
            if cells.len() != cols_raw.len() {
                return Err(FlightError::InvalidArgument(format!(
                    "row width {} does not match column count {}",
                    cells.len(),
                    cols_raw.len()
                )));
            }
            Ok(cells)
        })
        .collect::<Result<_, _>>()?;

    let mut arrays: Vec<ArrayRef> = Vec::with_capacity(cols_raw.len());
    for (col_idx, (_, raw_ty)) in cols_raw.iter().enumerate() {
        let array: ArrayRef = match raw_ty.trim().to_ascii_lowercase().as_str() {
            "bool" | "boolean" => {
                let mut vals = Vec::with_capacity(rows.len());
                for row in &rows {
                    let cell = row[col_idx].bind(py);
                    if cell.is_none() {
                        vals.push(None);
                    } else {
                        vals.push(Some(
                            cell.extract::<bool>()
                                .map_err(|e| FlightError::InvalidArgument(e.to_string()))?,
                        ));
                    }
                }
                Arc::new(BooleanArray::from(vals))
            }
            "int" | "int4" | "int32" | "integer" => {
                let mut vals = Vec::with_capacity(rows.len());
                for row in &rows {
                    let cell = row[col_idx].bind(py);
                    if cell.is_none() {
                        vals.push(None);
                    } else {
                        vals.push(Some(
                            cell.extract::<i32>()
                                .map_err(|e| FlightError::InvalidArgument(e.to_string()))?,
                        ));
                    }
                }
                Arc::new(Int32Array::from(vals))
            }
            "bigint" | "int8" | "int64" => {
                let mut vals = Vec::with_capacity(rows.len());
                for row in &rows {
                    let cell = row[col_idx].bind(py);
                    if cell.is_none() {
                        vals.push(None);
                    } else {
                        vals.push(Some(
                            cell.extract::<i64>()
                                .map_err(|e| FlightError::InvalidArgument(e.to_string()))?,
                        ));
                    }
                }
                Arc::new(Int64Array::from(vals))
            }
            "float" | "float8" | "float64" | "double" => {
                let mut vals = Vec::with_capacity(rows.len());
                for row in &rows {
                    let cell = row[col_idx].bind(py);
                    if cell.is_none() {
                        vals.push(None);
                    } else {
                        vals.push(Some(
                            cell.extract::<f64>()
                                .map_err(|e| FlightError::InvalidArgument(e.to_string()))?,
                        ));
                    }
                }
                Arc::new(Float64Array::from(vals))
            }
            "bytes" | "binary" | "bytea" => {
                let mut vals: Vec<Option<Vec<u8>>> = Vec::with_capacity(rows.len());
                for row in &rows {
                    let cell = row[col_idx].bind(py);
                    if cell.is_none() {
                        vals.push(None);
                    } else {
                        vals.push(Some(
                            cell.extract::<Vec<u8>>()
                                .map_err(|e| FlightError::InvalidArgument(e.to_string()))?,
                        ));
                    }
                }
                let slices: Vec<Option<&[u8]>> = vals.iter().map(|v| v.as_deref()).collect();
                Arc::new(BinaryArray::from(slices))
            }
            _ => {
                let mut vals: Vec<Option<String>> = Vec::with_capacity(rows.len());
                for row in &rows {
                    let cell = row[col_idx].bind(py);
                    if cell.is_none() {
                        vals.push(None);
                    } else {
                        vals.push(Some(
                            cell.extract::<String>()
                                .map_err(|e| FlightError::InvalidArgument(e.to_string()))?,
                        ));
                    }
                }
                Arc::new(StringArray::from(vals))
            }
        };
        arrays.push(array);
    }
    let batch = RecordBatch::try_new(Arc::clone(&schema), arrays)?;
    Ok((schema, batch))
}

struct AtomicFlagCancelHandle(Arc<AtomicBool>);

impl CancelHandle for AtomicFlagCancelHandle {
    fn cancel(&self) -> BoxFuture<'_, Result<(), TransportError>> {
        self.0.store(true, Ordering::Release);
        Box::pin(async { Ok(()) })
    }
}

/// Unspawned Arrow result source that inspects its schema synchronously without spawning a
/// blocking reader pump until `DoGet` actually begins streaming batches.
enum LazyArrowSource {
    Ffi(ArrowFfiInput),
    Batches {
        schema: SchemaRef,
        batches: Vec<RecordBatch>,
    },
}

impl LazyArrowSource {
    fn schema(&self) -> SchemaRef {
        match self {
            Self::Ffi(input) => input.schema(),
            Self::Batches { schema, .. } => Arc::clone(schema),
        }
    }

    fn into_stream(self, buffer_batches: usize) -> Box<dyn ArrowStreamSource> {
        match self {
            Self::Batches { schema, batches } => {
                Box::new(VecArrowStreamSource::new(schema, batches))
            }
            Self::Ffi(ArrowFfiInput::Single { schema, batch }) => Box::new(
                VecArrowStreamSource::new(schema, batch.into_iter().collect()),
            ),
            Self::Ffi(ArrowFfiInput::Vec { schema, batches }) => {
                Box::new(VecArrowStreamSource::new(schema, batches.collect()))
            }
            Self::Ffi(ArrowFfiInput::Stream(mut reader)) => {
                let schema = reader.schema();
                let (tx, rx) =
                    mpsc::channel::<Result<RecordBatch, TransportError>>(buffer_batches.max(1));
                let cancelled = Arc::new(AtomicBool::new(false));
                let cancel_flag = Arc::clone(&cancelled);
                let cancel: Arc<dyn CancelHandle> = Arc::new(AtomicFlagCancelHandle(cancelled));
                tokio::task::spawn_blocking(move || {
                    for batch_res in &mut reader {
                        if cancel_flag.load(Ordering::Acquire) {
                            let _ = tx.blocking_send(Err(TransportError::Cancelled));
                            break;
                        }
                        let mapped = batch_res.map_err(|err| {
                            TransportError::Io(std::io::Error::other(err.to_string()))
                        });
                        if tx.blocking_send(mapped).is_err() {
                            break;
                        }
                    }
                });
                Box::new(ChannelArrowStreamSource::new(schema, rx, Some(cancel)))
            }
        }
    }
}

fn extract_lazy_arrow_from_py(
    py: Python<'_>,
    obj: &Bound<'_, PyAny>,
    context: &str,
) -> Result<LazyArrowSource, FlightError> {
    reject_awaitable(py, obj, context)?;
    if let Some(ffi_input) = try_extract_arrow_ffi(py, obj)
        .map_err(|err| FlightError::InvalidArgument(err.to_string()))?
    {
        return Ok(LazyArrowSource::Ffi(ffi_input));
    }
    if let Ok(pair) = obj.cast::<PyTuple>() {
        let (schema, batch) = build_batch_from_tuple(py, pair)?;
        return Ok(LazyArrowSource::Batches {
            schema,
            batches: vec![batch],
        });
    }
    Err(FlightError::InvalidArgument(format!(
        "{context} must return an Arrow C Stream (__arrow_c_stream__ / RecordBatchReader / Table / RecordBatch) or (columns, rows) tuple"
    )))
}

fn import_schema_capsule(capsule: &Bound<'_, PyCapsule>) -> Result<SchemaRef, FlightError> {
    let raw = capsule
        .pointer_checked(Some(ARROW_SCHEMA_CAPSULE_NAME))
        .map_err(|err| {
            FlightError::InvalidArgument(format!("invalid arrow_schema capsule: {err}"))
        })?;
    let ptr = raw.as_ptr().cast::<FFI_ArrowSchema>();
    if !ptr.is_aligned() {
        return Err(FlightError::InvalidArgument(
            "arrow_schema PyCapsule pointer is not properly aligned".to_owned(),
        ));
    }
    // SAFETY: `capsule` is verified by name (`"arrow_schema"`), non-null, and aligned.
    // `Schema::try_from(&FFI_ArrowSchema)` borrows the C struct without taking ownership,
    // leaving cleanup to Python's capsule destructor.
    let schema = unsafe {
        let ffi_schema = &*ptr;
        if ffi_schema.release().is_none() {
            return Err(FlightError::InvalidArgument(
                "arrow_schema PyCapsule has already been released".to_owned(),
            ));
        }
        Schema::try_from(ffi_schema)
    }?;
    Ok(Arc::new(schema))
}

fn extract_schema_from_py(
    py: Python<'_>,
    obj: &Bound<'_, PyAny>,
) -> Result<SchemaRef, FlightError> {
    if let Ok(capsule) = obj.cast::<PyCapsule>()
        && capsule.is_valid_checked(Some(ARROW_SCHEMA_CAPSULE_NAME))
    {
        return import_schema_capsule(capsule);
    }
    let schema_attr = pyo3::intern!(py, "__arrow_c_schema__");
    if obj
        .hasattr(schema_attr)
        .map_err(|e| FlightError::InvalidArgument(e.to_string()))?
    {
        let cap_obj = obj
            .call_method0(schema_attr)
            .map_err(|e| FlightError::InvalidArgument(e.to_string()))?;
        let cap = cap_obj.cast::<PyCapsule>().map_err(|_| {
            FlightError::InvalidArgument(
                "__arrow_c_schema__() did not return a PyCapsule".to_owned(),
            )
        })?;
        return import_schema_capsule(cap);
    }
    if let Ok(raw) = obj.extract::<Vec<u8>>() {
        let schema = Schema::try_from(IpcMessage(Bytes::from(raw)))?;
        return Ok(Arc::new(schema));
    }
    if let Some(ffi_input) =
        try_extract_arrow_ffi(py, obj).map_err(|e| FlightError::InvalidArgument(e.to_string()))?
    {
        return Ok(ffi_input.schema());
    }
    if let Ok(cols) = obj.extract::<Vec<(String, String)>>() {
        let mut fields = Vec::with_capacity(cols.len());
        for (name, ty) in &cols {
            fields.push(parse_simple_field(name, ty)?);
        }
        return Ok(Arc::new(Schema::new(fields)));
    }
    Err(FlightError::InvalidArgument(
        "expected an Arrow schema (__arrow_c_schema__), IPC schema bytes, or [(name, type)] list"
            .to_owned(),
    ))
}

fn encode_schema_bytes(schema: &Schema) -> Result<Bytes, FlightError> {
    let options = IpcWriteOptions::default();
    let msg: IpcMessage = SchemaAsIpc::new(schema, &options).try_into()?;
    Ok(msg.0)
}

fn principal_to_py_dict<'py>(
    py: Python<'py>,
    principal: &FlightPrincipal,
) -> Result<Bound<'py, PyDict>, FlightError> {
    let dict = PyDict::new(py);
    dict.set_item(pyo3::intern!(py, "subject"), principal.subject.as_deref())
        .map_err(|e| FlightError::Internal(e.to_string()))?;
    dict.set_item(
        pyo3::intern!(py, "claims_json"),
        principal.claims_json.as_deref(),
    )
    .map_err(|e| FlightError::Internal(e.to_string()))?;
    if let Some(ref mtls) = principal.mtls_identity {
        dict.set_item(
            pyo3::intern!(py, "mtls_subject_cn"),
            mtls.subject_cn.as_deref(),
        )
        .map_err(|e| FlightError::Internal(e.to_string()))?;
        dict.set_item(
            pyo3::intern!(py, "mtls_sha256_fingerprint"),
            &mtls.sha256_fingerprint,
        )
        .map_err(|e| FlightError::Internal(e.to_string()))?;
    } else {
        dict.set_item(pyo3::intern!(py, "mtls_subject_cn"), py.None())
            .map_err(|e| FlightError::Internal(e.to_string()))?;
        dict.set_item(pyo3::intern!(py, "mtls_sha256_fingerprint"), py.None())
            .map_err(|e| FlightError::Internal(e.to_string()))?;
    }
    Ok(dict)
}

fn descriptor_to_py_dict<'py>(
    py: Python<'py>,
    descriptor: &FlightDescriptor,
) -> Result<Bound<'py, PyDict>, FlightError> {
    let dict = PyDict::new(py);
    let kind = match descriptor.r#type() {
        DescriptorType::Path => "path",
        DescriptorType::Cmd => "cmd",
        DescriptorType::Unknown => "unknown",
    };
    dict.set_item(pyo3::intern!(py, "type"), kind)
        .map_err(|e| FlightError::Internal(e.to_string()))?;
    dict.set_item(pyo3::intern!(py, "cmd"), PyBytes::new(py, &descriptor.cmd))
        .map_err(|e| FlightError::Internal(e.to_string()))?;
    dict.set_item(pyo3::intern!(py, "path"), &descriptor.path)
        .map_err(|e| FlightError::Internal(e.to_string()))?;
    Ok(dict)
}

fn flight_info_from_py_dict(
    py: Python<'_>,
    obj: &Bound<'_, PyAny>,
    default_descriptor: Option<FlightDescriptor>,
) -> Result<FlightInfo, FlightError> {
    let dict = obj.cast::<PyDict>().map_err(|_| {
        FlightError::InvalidArgument(
            "FlightInfo callback must return a dict with optional 'schema', 'ticket', 'path', 'cmd', 'total_records', 'total_bytes'"
                .to_owned(),
        )
    })?;
    let schema_bytes = match dict
        .get_item(pyo3::intern!(py, "schema"))
        .map_err(|e| FlightError::InvalidArgument(e.to_string()))?
    {
        Some(schema_obj) if !schema_obj.is_none() => {
            let schema = extract_schema_from_py(py, &schema_obj)?;
            encode_schema_bytes(schema.as_ref())?
        }
        _ => Bytes::new(),
    };
    let descriptor = match (
        dict.get_item(pyo3::intern!(py, "cmd"))
            .map_err(|e| FlightError::InvalidArgument(e.to_string()))?,
        dict.get_item(pyo3::intern!(py, "path"))
            .map_err(|e| FlightError::InvalidArgument(e.to_string()))?,
    ) {
        (Some(cmd_obj), _) if !cmd_obj.is_none() => {
            let cmd = cmd_obj
                .extract::<Vec<u8>>()
                .map_err(|e| FlightError::InvalidArgument(e.to_string()))?;
            Some(FlightDescriptor::new_cmd(cmd))
        }
        (_, Some(path_obj)) if !path_obj.is_none() => {
            let path = path_obj
                .extract::<Vec<String>>()
                .map_err(|e| FlightError::InvalidArgument(e.to_string()))?;
            Some(FlightDescriptor::new_path(path))
        }
        _ => default_descriptor,
    };
    let ticket_bytes = match dict
        .get_item(pyo3::intern!(py, "ticket"))
        .map_err(|e| FlightError::InvalidArgument(e.to_string()))?
    {
        Some(t_obj) if !t_obj.is_none() => {
            let raw = t_obj
                .extract::<Vec<u8>>()
                .map_err(|e| FlightError::InvalidArgument(e.to_string()))?;
            Bytes::from(raw)
        }
        _ => match descriptor.as_ref() {
            Some(d) if !d.cmd.is_empty() => d.cmd.clone(),
            Some(d) if !d.path.is_empty() => Bytes::from(d.path.join("/").into_bytes()),
            _ => Bytes::new(),
        },
    };
    let total_records = match dict
        .get_item(pyo3::intern!(py, "total_records"))
        .map_err(|e| FlightError::InvalidArgument(e.to_string()))?
    {
        Some(v) if !v.is_none() => v
            .extract::<i64>()
            .map_err(|e| FlightError::InvalidArgument(e.to_string()))?,
        _ => -1,
    };
    let total_bytes = match dict
        .get_item(pyo3::intern!(py, "total_bytes"))
        .map_err(|e| FlightError::InvalidArgument(e.to_string()))?
    {
        Some(v) if !v.is_none() => v
            .extract::<i64>()
            .map_err(|e| FlightError::InvalidArgument(e.to_string()))?,
        _ => -1,
    };
    Ok(FlightInfo {
        schema: schema_bytes,
        flight_descriptor: descriptor,
        endpoint: vec![FlightEndpoint {
            ticket: Some(Ticket::new(ticket_bytes)),
            ..FlightEndpoint::default()
        }],
        total_records,
        total_bytes,
        ordered: false,
        app_metadata: Bytes::new(),
    })
}

fn build_flight_auth(
    jwks_uri: Option<String>,
    static_jwks_json: Option<String>,
    jwks_issuers: Option<Vec<String>>,
    jwks_audiences: Option<Vec<String>>,
    jwks_algorithms: Option<Vec<String>>,
) -> PyResult<Arc<dyn FlightAuthProvider>> {
    let has_jwks = jwks_uri.is_some() || static_jwks_json.is_some();
    if !has_jwks {
        return Ok(Arc::new(AllowAnonymousFlightAuth));
    }
    if jwks_uri.as_deref().is_some_and(|u| u.trim().is_empty()) {
        return Err(PyValueError::new_err("jwks_uri must not be empty"));
    }
    if static_jwks_json
        .as_deref()
        .is_some_and(|s| s.trim().is_empty())
    {
        return Err(PyValueError::new_err("static_jwks_json must not be empty"));
    }
    let mut cfg = JwksConfig {
        jwks_uri,
        static_jwks_json,
        ..JwksConfig::default()
    };
    if let Some(issuers) = jwks_issuers {
        cfg.issuers = issuers;
    }
    if let Some(audiences) = jwks_audiences {
        cfg.audiences = audiences;
    }
    if let Some(algorithms) = jwks_algorithms {
        cfg.algorithms = algorithms;
    }
    let verifier =
        JwksVerifier::from_config(cfg).map_err(|err| PyValueError::new_err(err.to_string()))?;
    Ok(Arc::new(JwksFlightAuth::new(Arc::new(verifier))))
}

async fn collect_bounded_batches_to_ipc(
    schema: &SchemaRef,
    mut batches: mpsc::Receiver<Result<RecordBatch, FlightError>>,
    max_bytes: usize,
) -> Result<Bytes, FlightError> {
    let mut collected = Vec::new();
    let mut cumulative_bytes = 0usize;
    while let Some(item) = batches.recv().await {
        let batch = item?;
        let batch_bytes =
            record_batch_logical_memory_size(&batch).map_err(FlightError::InvalidArgument)?;
        cumulative_bytes = cumulative_bytes.saturating_add(batch_bytes);
        if cumulative_bytes > max_bytes {
            return Err(FlightError::ResourceExhausted(format!(
                "buffered Arrow batch payload ({cumulative_bytes} bytes) exceeds max_decoding_message_size ({max_bytes} bytes)"
            )));
        }
        collected.push(batch);
    }
    let ipc_bytes = encode_batches_to_ipc_bytes(schema, &collected)?;
    if ipc_bytes.len() > max_bytes {
        return Err(FlightError::ResourceExhausted(format!(
            "encoded Arrow IPC payload ({} bytes) exceeds max_decoding_message_size ({max_bytes} bytes)",
            ipc_bytes.len()
        )));
    }
    Ok(ipc_bytes)
}

struct PyFlightBackend {
    do_get_callback: Option<Arc<Py<PyAny>>>,
    get_flight_info_callback: Option<Arc<Py<PyAny>>>,
    list_flights_callback: Option<Arc<Py<PyAny>>>,
    do_put_callback: Option<Arc<Py<PyAny>>>,
    do_exchange_callback: Option<Arc<Py<PyAny>>>,
    list_actions_callback: Option<Arc<Py<PyAny>>>,
    do_action_callback: Option<Arc<Py<PyAny>>>,
    handshake_callback: Option<Arc<Py<PyAny>>>,
    stream_buffer_batches: usize,
    max_decoding_message_size: usize,
    max_encoding_message_size: usize,
}

impl FlightBackend for PyFlightBackend {
    fn handshake<'a>(
        &'a self,
        metadata: &'a MetadataMap,
        _peer_identity: Option<&'a ClientIdentity>,
        mut requests: mpsc::Receiver<Result<HandshakeRequest, FlightError>>,
    ) -> BoxFuture<'a, Result<HandshakeOutput, FlightError>> {
        let cb = self.handshake_callback.clone();
        let metadata_pairs: Vec<(String, String)> = metadata
            .iter()
            .filter_map(|kv| match kv {
                tonic::metadata::KeyAndValueRef::Ascii(k, v) => v
                    .to_str()
                    .ok()
                    .map(|s| (k.as_str().to_owned(), s.to_owned())),
                tonic::metadata::KeyAndValueRef::Binary(_, _) => None,
            })
            .collect();
        Box::pin(async move {
            let first = match requests.recv().await {
                Some(Ok(req)) => req,
                Some(Err(err)) => return Err(err),
                None => HandshakeRequest::default(),
            };
            let Some(callback) = cb else {
                return Err(FlightError::Unimplemented(
                    "no handshake_callback registered on FlightServerHandle".to_owned(),
                ));
            };
            let protocol_version = first.protocol_version;
            let payload = first.payload;
            tokio::task::spawn_blocking(move || {
                Python::attach(|py| {
                    let md_dict = PyDict::new(py);
                    for (k, v) in &metadata_pairs {
                        let _ = md_dict.set_item(k, v);
                    }
                    let result = callback
                        .bind(py)
                        .call1((PyBytes::new(py, &payload), md_dict))
                        .map_err(|e| FlightError::Internal(e.to_string()))?;
                    reject_awaitable(py, &result, "FlightServer handshake_callback")?;
                    let mut out_md = MetadataMap::new();
                    let resp_payload = if result.is_none() {
                        Bytes::new()
                    } else if let Ok(pair) = result.cast::<PyTuple>() {
                        if pair.len() != 2 {
                            return Err(FlightError::InvalidArgument(
                                "handshake_callback tuple must be (payload_bytes, headers_dict)"
                                    .to_owned(),
                            ));
                        }
                        let body = pair
                            .get_item(0)
                            .and_then(|item| item.extract::<Vec<u8>>())
                            .map_err(|e| FlightError::InvalidArgument(e.to_string()))?;
                        let hdr_item = pair
                            .get_item(1)
                            .map_err(|e| FlightError::InvalidArgument(e.to_string()))?;
                        if !hdr_item.is_none() {
                            let hdr_dict = hdr_item.cast::<PyDict>().map_err(|_| {
                                FlightError::InvalidArgument(
                                    "handshake_callback second tuple element must be a dict"
                                        .to_owned(),
                                )
                            })?;
                            for (k, v) in hdr_dict.iter() {
                                let ks = k
                                    .extract::<String>()
                                    .map_err(|e| FlightError::InvalidArgument(e.to_string()))?;
                                let vs = v
                                    .extract::<String>()
                                    .map_err(|e| FlightError::InvalidArgument(e.to_string()))?;
                                let key = AsciiMetadataKey::from_bytes(ks.as_bytes())
                                    .map_err(|e| FlightError::InvalidArgument(e.to_string()))?;
                                let val = MetadataValue::try_from(vs)
                                    .map_err(|e| FlightError::InvalidArgument(e.to_string()))?;
                                out_md.insert(key, val);
                            }
                        }
                        Bytes::from(body)
                    } else {
                        let body = result
                            .extract::<Vec<u8>>()
                            .map_err(|e| FlightError::InvalidArgument(e.to_string()))?;
                        Bytes::from(body)
                    };
                    Ok(HandshakeOutput {
                        responses: vec![HandshakeResponse {
                            protocol_version,
                            payload: resp_payload,
                        }],
                        metadata: out_md,
                    })
                })
            })
            .await
            .map_err(|e| FlightError::Internal(e.to_string()))?
        })
    }

    fn list_flights<'a>(
        &'a self,
        principal: &'a FlightPrincipal,
        criteria: Criteria,
    ) -> BoxFuture<'a, Result<Vec<FlightInfo>, FlightError>> {
        let cb = self.list_flights_callback.clone();
        let principal = principal.clone();
        Box::pin(async move {
            let Some(callback) = cb else {
                return Ok(Vec::new());
            };
            tokio::task::spawn_blocking(move || {
                Python::attach(|py| {
                    let py_principal = principal_to_py_dict(py, &principal)?;
                    let result = callback
                        .bind(py)
                        .call1((PyBytes::new(py, &criteria.expression), py_principal))
                        .map_err(|e| FlightError::Internal(e.to_string()))?;
                    reject_awaitable(py, &result, "FlightServer list_flights_callback")?;
                    let mut out = Vec::new();
                    for item_res in result
                        .try_iter()
                        .map_err(|e| FlightError::InvalidArgument(e.to_string()))?
                    {
                        let item =
                            item_res.map_err(|e| FlightError::InvalidArgument(e.to_string()))?;
                        out.push(flight_info_from_py_dict(py, &item, None)?);
                    }
                    Ok(out)
                })
            })
            .await
            .map_err(|e| FlightError::Internal(e.to_string()))?
        })
    }

    fn get_flight_info<'a>(
        &'a self,
        principal: &'a FlightPrincipal,
        descriptor: FlightDescriptor,
    ) -> BoxFuture<'a, Result<FlightInfo, FlightError>> {
        let info_cb = self.get_flight_info_callback.clone();
        let get_cb = self.do_get_callback.clone();
        let principal = principal.clone();
        Box::pin(async move {
            if let Some(callback) = info_cb {
                return tokio::task::spawn_blocking(move || {
                    Python::attach(|py| {
                        let py_desc = descriptor_to_py_dict(py, &descriptor)?;
                        let py_principal = principal_to_py_dict(py, &principal)?;
                        let result = callback
                            .bind(py)
                            .call1((py_desc, py_principal))
                            .map_err(|e| FlightError::Internal(e.to_string()))?;
                        reject_awaitable(py, &result, "FlightServer get_flight_info_callback")?;
                        flight_info_from_py_dict(py, &result, Some(descriptor))
                    })
                })
                .await
                .map_err(|e| FlightError::Internal(e.to_string()))?;
            }
            if let Some(callback) = get_cb {
                let ticket_bytes = if !descriptor.cmd.is_empty() {
                    descriptor.cmd.clone()
                } else {
                    Bytes::from(descriptor.path.join("/").into_bytes())
                };
                let ticket_for_call = ticket_bytes.clone();
                // Inspect schema synchronously without spawning any blocking stream pump.
                let schema = tokio::task::spawn_blocking(move || {
                    Python::attach(|py| {
                        let py_principal = principal_to_py_dict(py, &principal)?;
                        let result = callback
                            .bind(py)
                            .call1((PyBytes::new(py, &ticket_for_call), py_principal))
                            .map_err(|e| FlightError::Internal(e.to_string()))?;
                        let lazy = extract_lazy_arrow_from_py(
                            py,
                            &result,
                            "FlightServer do_get_callback",
                        )?;
                        Ok::<_, FlightError>(lazy.schema())
                    })
                })
                .await
                .map_err(|e| FlightError::Internal(e.to_string()))??;
                return build_flight_info_for_schema(descriptor, schema.as_ref(), ticket_bytes)
                    .map_err(FlightError::from);
            }
            Err(FlightError::Unimplemented(
                "no get_flight_info_callback or do_get_callback registered on FlightServerHandle"
                    .to_owned(),
            ))
        })
    }

    fn get_schema<'a>(
        &'a self,
        principal: &'a FlightPrincipal,
        descriptor: FlightDescriptor,
    ) -> BoxFuture<'a, Result<SchemaResult, FlightError>> {
        Box::pin(async move {
            let info = self.get_flight_info(principal, descriptor).await?;
            Ok(SchemaResult {
                schema: info.schema,
            })
        })
    }

    fn do_get<'a>(
        &'a self,
        principal: &'a FlightPrincipal,
        ticket: Ticket,
    ) -> BoxFuture<'a, Result<Box<dyn ArrowStreamSource>, FlightError>> {
        let cb = self.do_get_callback.clone();
        let principal = principal.clone();
        let buffer_batches = self.stream_buffer_batches;
        Box::pin(async move {
            let Some(callback) = cb else {
                return Err(FlightError::Unimplemented(
                    "no do_get_callback registered on FlightServerHandle".to_owned(),
                ));
            };
            let lazy = tokio::task::spawn_blocking(move || {
                Python::attach(|py| {
                    let py_principal = principal_to_py_dict(py, &principal)?;
                    let result = callback
                        .bind(py)
                        .call1((PyBytes::new(py, &ticket.ticket), py_principal))
                        .map_err(|e| FlightError::Internal(e.to_string()))?;
                    extract_lazy_arrow_from_py(py, &result, "FlightServer do_get_callback")
                })
            })
            .await
            .map_err(|e| FlightError::Internal(e.to_string()))??;
            Ok(lazy.into_stream(buffer_batches))
        })
    }

    fn do_put<'a>(
        &'a self,
        principal: &'a FlightPrincipal,
        descriptor: Option<FlightDescriptor>,
        schema: SchemaRef,
        batches: mpsc::Receiver<Result<RecordBatch, FlightError>>,
    ) -> BoxFuture<'a, Result<Vec<PutResult>, FlightError>> {
        let cb = self.do_put_callback.clone();
        let principal = principal.clone();
        let max_decode = self.max_decoding_message_size;
        Box::pin(async move {
            let Some(callback) = cb else {
                return Err(FlightError::Unimplemented(
                    "no do_put_callback registered on FlightServerHandle".to_owned(),
                ));
            };
            let ipc_bytes = collect_bounded_batches_to_ipc(&schema, batches, max_decode).await?;
            tokio::task::spawn_blocking(move || {
                Python::attach(|py| {
                    let py_desc: Py<PyAny> = match descriptor.as_ref() {
                        Some(d) => descriptor_to_py_dict(py, d)?.into_any().unbind(),
                        None => py.None(),
                    };
                    let py_principal = principal_to_py_dict(py, &principal)?;
                    let result = callback
                        .bind(py)
                        .call1((py_desc, PyBytes::new(py, &ipc_bytes), py_principal))
                        .map_err(|e| FlightError::Internal(e.to_string()))?;
                    reject_awaitable(py, &result, "FlightServer do_put_callback")?;
                    let app_metadata = if result.is_none() {
                        Bytes::new()
                    } else {
                        Bytes::from(
                            result
                                .extract::<Vec<u8>>()
                                .map_err(|e| FlightError::InvalidArgument(e.to_string()))?,
                        )
                    };
                    Ok(vec![PutResult { app_metadata }])
                })
            })
            .await
            .map_err(|e| FlightError::Internal(e.to_string()))?
        })
    }

    fn do_exchange<'a>(
        &'a self,
        principal: &'a FlightPrincipal,
        mut inbound: mpsc::Receiver<Result<FlightData, FlightError>>,
    ) -> BoxFuture<'a, Result<mpsc::Receiver<Result<FlightData, FlightError>>, FlightError>> {
        let cb = self.do_exchange_callback.clone();
        let principal = principal.clone();
        let buffer_batches = self.stream_buffer_batches;
        let max_decode = self.max_decoding_message_size;
        let max_encode = self.max_encoding_message_size;
        Box::pin(async move {
            let Some(callback) = cb else {
                return Err(FlightError::Unimplemented(
                    "no do_exchange_callback registered on FlightServerHandle".to_owned(),
                ));
            };
            let in_stream = futures_util::stream::poll_fn(move |cx| match inbound.poll_recv(cx) {
                std::task::Poll::Ready(Some(Ok(fd))) => std::task::Poll::Ready(Some(Ok(fd))),
                std::task::Poll::Ready(Some(Err(err))) => {
                    std::task::Poll::Ready(Some(Err(tonic::Status::from(err))))
                }
                std::task::Poll::Ready(None) => std::task::Poll::Ready(None),
                std::task::Poll::Pending => std::task::Poll::Pending,
            });
            let (descriptor, schema, batch_rx) =
                decode_flight_data_stream(in_stream, buffer_batches, max_decode).await?;
            let ipc_bytes = collect_bounded_batches_to_ipc(&schema, batch_rx, max_decode).await?;
            let lazy = tokio::task::spawn_blocking(move || {
                Python::attach(|py| {
                    let py_desc: Py<PyAny> = match descriptor.as_ref() {
                        Some(d) => descriptor_to_py_dict(py, d)?.into_any().unbind(),
                        None => py.None(),
                    };
                    let py_principal = principal_to_py_dict(py, &principal)?;
                    let result = callback
                        .bind(py)
                        .call1((py_desc, PyBytes::new(py, &ipc_bytes), py_principal))
                        .map_err(|e| FlightError::Internal(e.to_string()))?;
                    extract_lazy_arrow_from_py(py, &result, "FlightServer do_exchange_callback")
                })
            })
            .await
            .map_err(|e| FlightError::Internal(e.to_string()))??;

            let source = lazy.into_stream(buffer_batches);
            let (out_tx, out_rx) =
                mpsc::channel::<Result<FlightData, FlightError>>(buffer_batches.max(1));
            let mut flight_stream = arrow_stream_to_flight_data(source, buffer_batches, max_encode);
            tokio::spawn(async move {
                loop {
                    let Ok(permit) = out_tx.reserve().await else {
                        break;
                    };
                    let next_item = tokio::select! {
                        biased;
                        () = out_tx.closed() => break,
                        item = flight_stream.next() => item,
                    };
                    match next_item {
                        Some(item) => permit.send(item.map_err(FlightError::from)),
                        None => break,
                    }
                }
            });
            Ok(out_rx)
        })
    }

    fn list_actions<'a>(
        &'a self,
        principal: &'a FlightPrincipal,
    ) -> BoxFuture<'a, Result<Vec<ActionType>, FlightError>> {
        let cb = self.list_actions_callback.clone();
        let principal = principal.clone();
        Box::pin(async move {
            let Some(callback) = cb else {
                return Ok(Vec::new());
            };
            tokio::task::spawn_blocking(move || {
                Python::attach(|py| {
                    let py_principal = principal_to_py_dict(py, &principal)?;
                    let result = callback
                        .bind(py)
                        .call1((py_principal,))
                        .map_err(|e| FlightError::Internal(e.to_string()))?;
                    reject_awaitable(py, &result, "FlightServer list_actions_callback")?;
                    let items = result
                        .extract::<Vec<(String, String)>>()
                        .map_err(|e| FlightError::InvalidArgument(e.to_string()))?;
                    Ok(items
                        .into_iter()
                        .map(|(r#type, description)| ActionType {
                            r#type,
                            description,
                        })
                        .collect())
                })
            })
            .await
            .map_err(|e| FlightError::Internal(e.to_string()))?
        })
    }

    fn do_action<'a>(
        &'a self,
        principal: &'a FlightPrincipal,
        action: Action,
    ) -> BoxFuture<'a, Result<Vec<FlightActionResult>, FlightError>> {
        let cb = self.do_action_callback.clone();
        let principal = principal.clone();
        Box::pin(async move {
            let Some(callback) = cb else {
                return Err(FlightError::Unimplemented(
                    "no do_action_callback registered on FlightServerHandle".to_owned(),
                ));
            };
            tokio::task::spawn_blocking(move || {
                Python::attach(|py| {
                    let py_principal = principal_to_py_dict(py, &principal)?;
                    let result = callback
                        .bind(py)
                        .call1((
                            action.r#type.as_str(),
                            PyBytes::new(py, &action.body),
                            py_principal,
                        ))
                        .map_err(|e| FlightError::Internal(e.to_string()))?;
                    reject_awaitable(py, &result, "FlightServer do_action_callback")?;
                    if result.is_none() {
                        return Ok(Vec::new());
                    }
                    if let Ok(single) = result.extract::<Vec<u8>>() {
                        return Ok(vec![FlightActionResult {
                            body: Bytes::from(single),
                        }]);
                    }
                    let list = result
                        .extract::<Vec<Vec<u8>>>()
                        .map_err(|e| FlightError::InvalidArgument(e.to_string()))?;
                    Ok(list
                        .into_iter()
                        .map(|b| FlightActionResult {
                            body: Bytes::from(b),
                        })
                        .collect())
                })
            })
            .await
            .map_err(|e| FlightError::Internal(e.to_string()))?
        })
    }
}

/// Free-threaded native handle managing an embedded Apache Arrow Flight [`FlightServer`].
#[cfg_attr(
    not(Py_GIL_DISABLED),
    pyclass(
        module = "vertebra.extensions.wire._native",
        name = "FlightServerHandle",
        freelist = 128,
        frozen,
        immutable_type
    )
)]
#[cfg_attr(
    Py_GIL_DISABLED,
    pyclass(
        module = "vertebra.extensions.wire._native",
        name = "FlightServerHandle",
        frozen,
        immutable_type
    )
)]
pub struct FlightServerHandle {
    host: String,
    port: u16,
    config: FlightServerConfig,
    auth: Arc<dyn FlightAuthProvider>,
    backend: Arc<PyFlightBackend>,
    running: std::sync::Mutex<Option<RunningServer>>,
}

impl Drop for FlightServerHandle {
    fn drop(&mut self) {
        abort_server_nonblocking(&self.running);
    }
}

#[pymethods]
impl FlightServerHandle {
    #[new]
    #[pyo3(signature = (
        host = "127.0.0.1",
        port = 8815,
        *,
        enable_h2c = false,
        tls_cert_path = None,
        tls_key_path = None,
        tls_client_ca_path = None,
        jwks_uri = None,
        static_jwks_json = None,
        jwks_issuers = None,
        jwks_audiences = None,
        jwks_algorithms = None,
        max_decoding_message_size = DEFAULT_MAX_DECODING_MESSAGE_SIZE,
        max_encoding_message_size = DEFAULT_MAX_ENCODING_MESSAGE_SIZE,
        stream_buffer_batches = DEFAULT_STREAM_BUFFER_BATCHES,
        max_connections = DEFAULT_MAX_CONNECTIONS,
        do_get_callback = None,
        get_flight_info_callback = None,
        list_flights_callback = None,
        do_put_callback = None,
        do_exchange_callback = None,
        list_actions_callback = None,
        do_action_callback = None,
        handshake_callback = None,
    ))]
    fn new(
        py: Python<'_>,
        host: &str,
        port: u16,
        enable_h2c: bool,
        tls_cert_path: Option<String>,
        tls_key_path: Option<String>,
        tls_client_ca_path: Option<String>,
        jwks_uri: Option<String>,
        static_jwks_json: Option<String>,
        jwks_issuers: Option<Vec<String>>,
        jwks_audiences: Option<Vec<String>>,
        jwks_algorithms: Option<Vec<String>>,
        max_decoding_message_size: usize,
        max_encoding_message_size: usize,
        stream_buffer_batches: usize,
        max_connections: usize,
        do_get_callback: Option<Py<PyAny>>,
        get_flight_info_callback: Option<Py<PyAny>>,
        list_flights_callback: Option<Py<PyAny>>,
        do_put_callback: Option<Py<PyAny>>,
        do_exchange_callback: Option<Py<PyAny>>,
        list_actions_callback: Option<Py<PyAny>>,
        do_action_callback: Option<Py<PyAny>>,
        handshake_callback: Option<Py<PyAny>>,
    ) -> PyResult<Self> {
        let bind = parse_bind_addr(host, port)?;
        let host_owned = host.to_owned();
        let (tls, auth) = py.detach(move || -> PyResult<_> {
            let tls = build_tls_acceptor(
                tls_cert_path,
                tls_key_path,
                tls_client_ca_path,
                Some(vec![b"h2".to_vec()]),
            )?;
            let auth = build_flight_auth(
                jwks_uri,
                static_jwks_json,
                jwks_issuers,
                jwks_audiences,
                jwks_algorithms,
            )?;
            Ok((tls, auth))
        })?;
        let config = FlightServerConfig {
            bind,
            tls,
            enable_h2c,
            max_decoding_message_size,
            max_encoding_message_size,
            stream_buffer_batches,
            max_connections,
        };
        config
            .validate()
            .map_err(|err| PyValueError::new_err(err.to_string()))?;
        let backend = Arc::new(PyFlightBackend {
            do_get_callback: do_get_callback.map(Arc::new),
            get_flight_info_callback: get_flight_info_callback.map(Arc::new),
            list_flights_callback: list_flights_callback.map(Arc::new),
            do_put_callback: do_put_callback.map(Arc::new),
            do_exchange_callback: do_exchange_callback.map(Arc::new),
            list_actions_callback: list_actions_callback.map(Arc::new),
            do_action_callback: do_action_callback.map(Arc::new),
            handshake_callback: handshake_callback.map(Arc::new),
            stream_buffer_batches,
            max_decoding_message_size,
            max_encoding_message_size,
        });
        Ok(Self {
            host: host_owned,
            port,
            config,
            auth,
            backend,
            running: std::sync::Mutex::new(None),
        })
    }

    /// Bind the TCP listener and spawn the Arrow Flight HTTP/2 server, releasing the GIL.
    fn start(&self, py: Python<'_>) -> PyResult<String> {
        py.detach(|| {
            let mut guard = self
                .running
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(existing) = guard.as_ref() {
                return Ok(existing.local_addr.to_string());
            }
            let server = FlightServer::bind_backend(
                self.config.clone(),
                Arc::clone(&self.backend),
                Arc::clone(&self.auth),
            )
            .map_err(|err| PyRuntimeError::new_err(err.to_string()))?;
            let local_addr = server
                .local_addr()
                .map_err(|err| PyRuntimeError::new_err(err.to_string()))?;
            let running = spawn_server(local_addr, move |rx| async move {
                let _ = server.serve(rx).await;
            });
            *guard = Some(running);
            Ok(local_addr.to_string())
        })
    }

    /// Gracefully stop the running Arrow Flight server (idempotent), releasing the GIL.
    fn stop(&self, py: Python<'_>) -> PyResult<()> {
        py.detach(|| {
            shutdown_server(&self.running);
        });
        Ok(())
    }

    #[getter]
    fn local_addr(&self) -> Option<String> {
        let guard = self
            .running
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.as_ref().map(|r| r.local_addr.to_string())
    }

    #[getter]
    fn is_running(&self) -> bool {
        let guard = self
            .running
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.is_some()
    }

    #[getter]
    fn host(&self) -> &str {
        &self.host
    }

    #[getter]
    fn port(&self) -> u16 {
        self.port
    }

    fn __repr__(&self) -> String {
        format!(
            "FlightServerHandle(host={:?}, port={}, tls={}, enable_h2c={}, running={})",
            self.host,
            self.port,
            self.config.tls.is_some(),
            self.config.enable_h2c,
            self.is_running()
        )
    }
}

#[derive(Clone)]
struct StaticSqlTable {
    catalog: String,
    schema: String,
    name: String,
    table_type: String,
    arrow_schema: SchemaRef,
}

struct CachedStatementEntry {
    owner_key: String,
    source: std::sync::Mutex<Option<LazyArrowSource>>,
    expires_at: Instant,
}

struct PyFlightSqlBackend {
    query_callback: Option<Arc<Py<PyAny>>>,
    prepare_callback: Option<Arc<Py<PyAny>>>,
    catalogs: Vec<String>,
    schemas: Vec<(String, String)>,
    tables: Vec<StaticSqlTable>,
    table_types: Vec<String>,
    server_name: String,
    stream_buffer_batches: usize,
    max_statement_tickets: usize,
    statement_ttl: Duration,
    statement_tickets: DashMap<Bytes, CachedStatementEntry>,
    prepared_query_schemas: DashMap<(String, String), SchemaRef>,
    prepared_cached: DashMap<Bytes, CachedStatementEntry>,
}

impl PyFlightSqlBackend {
    fn clear_caches(&self) {
        self.statement_tickets.clear();
        self.prepared_query_schemas.clear();
        self.prepared_cached.clear();
    }

    fn invoke_query_lazy(
        callback: Arc<Py<PyAny>>,
        sql: String,
        params_ipc: Option<Bytes>,
        principal: FlightPrincipal,
    ) -> Result<LazyArrowSource, FlightError> {
        Python::attach(|py| {
            let py_params: Py<PyAny> = match params_ipc.as_deref() {
                Some(bytes) => PyBytes::new(py, bytes).into_any().unbind(),
                None => py.None(),
            };
            let py_principal = principal_to_py_dict(py, &principal)?;
            let result = callback
                .bind(py)
                .call1((sql.as_str(), py_params, py_principal))
                .map_err(|e| FlightError::Internal(e.to_string()))?;
            extract_lazy_arrow_from_py(py, &result, "FlightSqlServer query_callback")
        })
    }

    fn default_query_lazy(sql: &str) -> Result<LazyArrowSource, FlightError> {
        let trimmed = sql.trim().trim_end_matches(';').trim();
        if trimmed.eq_ignore_ascii_case("SELECT 1") {
            let schema = Arc::new(Schema::new(vec![Field::new(
                "?column?",
                DataType::Int64,
                false,
            )]));
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(Int64Array::from(vec![1]))],
            )?;
            return Ok(LazyArrowSource::Batches {
                schema,
                batches: vec![batch],
            });
        }
        Err(FlightError::Unimplemented(
            "no query_callback registered on FlightSqlServerHandle".to_owned(),
        ))
    }

    fn store_ticket(
        &self,
        owner_key: String,
        source: LazyArrowSource,
    ) -> Result<Bytes, FlightError> {
        let now = Instant::now();
        if self.statement_tickets.len() >= self.max_statement_tickets {
            self.statement_tickets.retain(|_, v| v.expires_at > now);
            if self.statement_tickets.len() >= self.max_statement_tickets {
                return Err(FlightError::ResourceExhausted(
                    "maximum in-flight statement tickets exceeded".to_owned(),
                ));
            }
        }
        let mut raw = [0u8; 24];
        getrandom::fill(&mut raw).map_err(|err| {
            FlightError::Internal(format!("failed to generate statement ticket: {err}"))
        })?;
        let ticket = Bytes::copy_from_slice(&raw);
        self.statement_tickets.insert(
            ticket.clone(),
            CachedStatementEntry {
                owner_key,
                source: std::sync::Mutex::new(Some(source)),
                expires_at: now + self.statement_ttl,
            },
        );
        Ok(ticket)
    }

    fn take_cached_entry(
        map: &DashMap<Bytes, CachedStatementEntry>,
        key: &[u8],
        owner_key: &str,
        label: &str,
    ) -> Result<Option<LazyArrowSource>, FlightError> {
        let now = Instant::now();
        let status = match map.get(key) {
            None => return Ok(None),
            Some(entry) if entry.expires_at <= now => 1u8,
            Some(entry) if entry.owner_key != owner_key => 2u8,
            Some(_) => 3u8,
        };
        match status {
            1 => {
                map.remove(key);
                Err(FlightError::NotFound(format!("{label} expired")))
            }
            2 => Err(FlightError::PermissionDenied(format!(
                "{label} belongs to another principal"
            ))),
            _ => Ok(map.remove(key).and_then(|(_, entry)| {
                entry
                    .source
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .take()
            })),
        }
    }

    fn store_prepared_cached(
        &self,
        handle: &[u8],
        owner_key: String,
        source: LazyArrowSource,
    ) -> Result<(), FlightError> {
        let now = Instant::now();
        if self.prepared_cached.len() >= self.max_statement_tickets {
            self.prepared_cached.retain(|_, v| v.expires_at > now);
            if self.prepared_cached.len() >= self.max_statement_tickets {
                return Err(FlightError::ResourceExhausted(
                    "maximum cached prepared executions exceeded".to_owned(),
                ));
            }
        }
        self.prepared_cached.insert(
            Bytes::copy_from_slice(handle),
            CachedStatementEntry {
                owner_key,
                source: std::sync::Mutex::new(Some(source)),
                expires_at: now + self.statement_ttl,
            },
        );
        Ok(())
    }
}

impl FlightSqlService for PyFlightSqlBackend {
    fn execute_statement_info<'a>(
        &'a self,
        principal: &'a FlightPrincipal,
        query: &'a str,
    ) -> BoxFuture<'a, Result<FlightInfo, FlightError>> {
        let cb = self.query_callback.clone();
        let sql = query.to_owned();
        let principal = principal.clone();
        Box::pin(async move {
            let lazy = match cb {
                Some(callback) => {
                    let p = principal.clone();
                    tokio::task::spawn_blocking(move || {
                        Self::invoke_query_lazy(callback, sql, None, p)
                    })
                    .await
                    .map_err(|e| FlightError::Internal(e.to_string()))??
                }
                None => Self::default_query_lazy(&sql)?,
            };
            let schema = lazy.schema();
            let ticket = self.store_ticket(principal.owner_key(), lazy)?;
            build_flight_info_for_schema(FlightDescriptor::default(), schema.as_ref(), ticket)
                .map_err(FlightError::from)
        })
    }

    fn execute_statement_stream<'a>(
        &'a self,
        principal: &'a FlightPrincipal,
        ticket: &'a [u8],
    ) -> BoxFuture<'a, Result<Box<dyn ArrowStreamSource>, FlightError>> {
        let ticket_owned = ticket.to_vec();
        let owner_key = principal.owner_key();
        let buffer_batches = self.stream_buffer_batches;
        Box::pin(async move {
            let Some(lazy) = Self::take_cached_entry(
                &self.statement_tickets,
                &ticket_owned,
                &owner_key,
                "statement ticket",
            )?
            else {
                return Err(FlightError::NotFound(
                    "statement ticket not found".to_owned(),
                ));
            };
            Ok(lazy.into_stream(buffer_batches))
        })
    }

    fn create_prepared_statement<'a>(
        &'a self,
        principal: &'a FlightPrincipal,
        query: &'a str,
    ) -> BoxFuture<'a, Result<PreparedStatementInfo, FlightError>> {
        let cb = self.prepare_callback.clone();
        let sql = query.to_owned();
        let sql_key = sql.clone();
        let principal = principal.clone();
        let owner_key = principal.owner_key();
        Box::pin(async move {
            let Some(callback) = cb else {
                return Ok(PreparedStatementInfo::default());
            };
            let info = tokio::task::spawn_blocking(move || {
                Python::attach(|py| {
                    let py_principal = principal_to_py_dict(py, &principal)?;
                    let result = callback
                        .bind(py)
                        .call1((sql.as_str(), py_principal))
                        .map_err(|e| FlightError::Internal(e.to_string()))?;
                    reject_awaitable(py, &result, "FlightSqlServer prepare_callback")?;
                    if result.is_none() {
                        return Ok(PreparedStatementInfo::default());
                    }
                    let pair = result.cast::<PyTuple>().map_err(|_| {
                        FlightError::InvalidArgument(
                            "prepare_callback must return None or (dataset_schema, parameter_schema)"
                                .to_owned(),
                        )
                    })?;
                    if pair.len() != 2 {
                        return Err(FlightError::InvalidArgument(
                            "prepare_callback tuple must have length 2".to_owned(),
                        ));
                    }
                    let ds_obj = pair
                        .get_item(0)
                        .map_err(|e| FlightError::InvalidArgument(e.to_string()))?;
                    let ps_obj = pair
                        .get_item(1)
                        .map_err(|e| FlightError::InvalidArgument(e.to_string()))?;
                    let dataset_schema = if ds_obj.is_none() {
                        None
                    } else {
                        Some(extract_schema_from_py(py, &ds_obj)?)
                    };
                    let parameter_schema = if ps_obj.is_none() {
                        None
                    } else {
                        Some(extract_schema_from_py(py, &ps_obj)?)
                    };
                    Ok(PreparedStatementInfo {
                        dataset_schema,
                        parameter_schema,
                    })
                })
            })
            .await
            .map_err(|e| FlightError::Internal(e.to_string()))??;
            if let Some(ref ds) = info.dataset_schema
                && self.prepared_query_schemas.len() < self.max_statement_tickets
            {
                self.prepared_query_schemas
                    .insert((owner_key, sql_key), Arc::clone(ds));
            }
            Ok(info)
        })
    }

    fn bind_prepared_statement<'a>(
        &'a self,
        _principal: &'a FlightPrincipal,
        handle: &'a [u8],
        _query: &'a str,
        _params: RecordBatch,
    ) -> BoxFuture<'a, Result<(), FlightError>> {
        self.prepared_cached.remove(handle);
        Box::pin(async { Ok(()) })
    }

    fn execute_prepared_info<'a>(
        &'a self,
        principal: &'a FlightPrincipal,
        handle: &'a [u8],
        query: &'a str,
        params: Option<&'a RecordBatch>,
    ) -> BoxFuture<'a, Result<FlightInfo, FlightError>> {
        let cb = self.query_callback.clone();
        let sql = query.to_owned();
        let principal = principal.clone();
        let owner_key = principal.owner_key();
        let handle_owned = handle.to_vec();
        let params_ipc = params
            .map(|batch| encode_batches_to_ipc_bytes(&batch.schema(), std::slice::from_ref(batch)));
        Box::pin(async move {
            // If prepare_callback already declared dataset_schema, return it directly without
            // eagerly running query_callback before DoGet.
            if let Some(schema) = self
                .prepared_query_schemas
                .get(&(owner_key.clone(), sql.clone()))
                .map(|entry| Arc::clone(entry.value()))
            {
                return build_flight_info_for_schema(
                    FlightDescriptor::default(),
                    schema.as_ref(),
                    Bytes::new(),
                )
                .map_err(FlightError::from);
            }

            let params_bytes = match params_ipc {
                Some(Ok(b)) => Some(b),
                Some(Err(err)) => return Err(FlightError::Transport(err)),
                None => None,
            };
            let lazy = match cb {
                Some(callback) => tokio::task::spawn_blocking(move || {
                    Self::invoke_query_lazy(callback, sql, params_bytes, principal)
                })
                .await
                .map_err(|e| FlightError::Internal(e.to_string()))??,
                None => Self::default_query_lazy(&sql)?,
            };
            let schema = lazy.schema();
            self.store_prepared_cached(&handle_owned, owner_key, lazy)?;
            build_flight_info_for_schema(FlightDescriptor::default(), schema.as_ref(), Bytes::new())
                .map_err(FlightError::from)
        })
    }

    fn execute_prepared_stream<'a>(
        &'a self,
        principal: &'a FlightPrincipal,
        handle: &'a [u8],
        query: &'a str,
        params: Option<&'a RecordBatch>,
    ) -> BoxFuture<'a, Result<Box<dyn ArrowStreamSource>, FlightError>> {
        let cb = self.query_callback.clone();
        let sql = query.to_owned();
        let principal = principal.clone();
        let owner_key = principal.owner_key();
        let handle_owned = handle.to_vec();
        let buffer_batches = self.stream_buffer_batches;
        let params_ipc = params
            .map(|batch| encode_batches_to_ipc_bytes(&batch.schema(), std::slice::from_ref(batch)));
        Box::pin(async move {
            if let Some(lazy) = Self::take_cached_entry(
                &self.prepared_cached,
                &handle_owned,
                &owner_key,
                "prepared statement execution",
            )? {
                return Ok(lazy.into_stream(buffer_batches));
            }
            let params_bytes = match params_ipc {
                Some(Ok(b)) => Some(b),
                Some(Err(err)) => return Err(FlightError::Transport(err)),
                None => None,
            };
            let lazy = match cb {
                Some(callback) => tokio::task::spawn_blocking(move || {
                    Self::invoke_query_lazy(callback, sql, params_bytes, principal)
                })
                .await
                .map_err(|e| FlightError::Internal(e.to_string()))??,
                None => Self::default_query_lazy(&sql)?,
            };
            Ok(lazy.into_stream(buffer_batches))
        })
    }

    fn close_prepared_statement<'a>(
        &'a self,
        _principal: &'a FlightPrincipal,
        handle: &'a [u8],
    ) -> BoxFuture<'a, Result<(), FlightError>> {
        self.prepared_cached.remove(handle);
        Box::pin(async { Ok(()) })
    }

    fn list_catalogs<'a>(
        &'a self,
        _principal: &'a FlightPrincipal,
    ) -> BoxFuture<'a, Result<Box<dyn ArrowStreamSource>, FlightError>> {
        let catalogs = self.catalogs.clone();
        Box::pin(async move {
            let mut builder = GetCatalogsBuilder::new();
            for cat in catalogs {
                builder.append(cat);
            }
            let batch = builder.build()?;
            let schema = batch.schema();
            Ok(Box::new(VecArrowStreamSource::new(schema, vec![batch]))
                as Box<dyn ArrowStreamSource>)
        })
    }

    fn list_db_schemas<'a>(
        &'a self,
        _principal: &'a FlightPrincipal,
        catalog: Option<&'a str>,
        schema_filter: Option<&'a str>,
    ) -> BoxFuture<'a, Result<Box<dyn ArrowStreamSource>, FlightError>> {
        let entries = self.schemas.clone();
        let catalog = catalog.map(str::to_owned);
        let schema_filter = schema_filter.map(str::to_owned);
        Box::pin(async move {
            let mut builder = GetDbSchemasBuilder::new(catalog, schema_filter);
            for (cat, db_schema) in entries {
                builder.append(cat, db_schema);
            }
            let batch = builder.build()?;
            let schema = batch.schema();
            Ok(Box::new(VecArrowStreamSource::new(schema, vec![batch]))
                as Box<dyn ArrowStreamSource>)
        })
    }

    fn list_tables<'a>(
        &'a self,
        _principal: &'a FlightPrincipal,
        filter: GetTablesFilter,
    ) -> BoxFuture<'a, Result<Box<dyn ArrowStreamSource>, FlightError>> {
        let tables = self.tables.clone();
        Box::pin(async move {
            let mut builder = GetTablesBuilder::new(
                filter.catalog,
                filter.db_schema_filter_pattern,
                filter.table_name_filter_pattern,
                filter.table_types,
                filter.include_schema,
            );
            for table in &tables {
                builder.append(
                    &table.catalog,
                    &table.schema,
                    &table.name,
                    &table.table_type,
                    table.arrow_schema.as_ref(),
                )?;
            }
            let batch = builder.build()?;
            let schema = batch.schema();
            Ok(Box::new(VecArrowStreamSource::new(schema, vec![batch]))
                as Box<dyn ArrowStreamSource>)
        })
    }

    fn list_table_types<'a>(
        &'a self,
        _principal: &'a FlightPrincipal,
    ) -> BoxFuture<'a, Result<Box<dyn ArrowStreamSource>, FlightError>> {
        let table_types = self.table_types.clone();
        Box::pin(async move {
            let mut builder = GetTableTypesBuilder::new();
            for tt in table_types {
                builder.append(tt);
            }
            let batch = builder.build()?;
            let schema = batch.schema();
            Ok(Box::new(VecArrowStreamSource::new(schema, vec![batch]))
                as Box<dyn ArrowStreamSource>)
        })
    }

    fn sql_info<'a>(
        &'a self,
        _principal: &'a FlightPrincipal,
        _info_codes: &'a [u32],
    ) -> BoxFuture<'a, Result<SqlInfoData, FlightError>> {
        let server_name = self.server_name.clone();
        Box::pin(async move {
            let mut builder = SqlInfoDataBuilder::new();
            builder.append(SqlInfo::FlightSqlServerName, server_name.as_str());
            builder.append(SqlInfo::FlightSqlServerVersion, env!("CARGO_PKG_VERSION"));
            builder.append(SqlInfo::FlightSqlServerArrowVersion, "60.3.0");
            builder.append(SqlInfo::FlightSqlServerReadOnly, false);
            builder.append(SqlInfo::FlightSqlServerSql, true);
            Ok(builder.build()?)
        })
    }
}

fn mapping_get_optional<'py>(
    mapping: &Bound<'py, PyMapping>,
    key: &Bound<'py, pyo3::types::PyString>,
) -> PyResult<Option<Bound<'py, PyAny>>> {
    if !mapping.contains(key)? {
        return Ok(None);
    }
    let val = mapping.get_item(key)?;
    if val.is_none() {
        Ok(None)
    } else {
        Ok(Some(val))
    }
}

fn parse_static_tables(
    py: Python<'_>,
    tables: Option<Vec<Py<PyAny>>>,
) -> PyResult<Vec<StaticSqlTable>> {
    let Some(items) = tables else {
        return Ok(Vec::new());
    };
    let k_catalog = pyo3::intern!(py, "catalog");
    let k_schema = pyo3::intern!(py, "schema");
    let k_name = pyo3::intern!(py, "name");
    let k_table_type = pyo3::intern!(py, "table_type");
    let k_arrow_schema = pyo3::intern!(py, "arrow_schema");

    let mut out = Vec::with_capacity(items.len());
    for item in items {
        let bound = item.bind(py);
        let mapping = bound.cast::<PyMapping>().map_err(|_| {
            PyValueError::new_err(
                "tables entries must be mappings with keys: catalog, schema, name, table_type, optional arrow_schema",
            )
        })?;
        let catalog: String = mapping_get_optional(mapping, k_catalog)?
            .map(|v| v.extract())
            .transpose()?
            .unwrap_or_default();
        let schema: String = mapping_get_optional(mapping, k_schema)?
            .map(|v| v.extract())
            .transpose()?
            .unwrap_or_default();
        let name: String = mapping_get_optional(mapping, k_name)?
            .ok_or_else(|| PyValueError::new_err("table entry requires non-None 'name'"))?
            .extract()?;
        let table_type: String = mapping_get_optional(mapping, k_table_type)?
            .map(|v| v.extract())
            .transpose()?
            .unwrap_or_else(|| "TABLE".to_owned());
        let arrow_schema = match mapping_get_optional(mapping, k_arrow_schema)? {
            Some(schema_obj) => extract_schema_from_py(py, &schema_obj)
                .map_err(|err| PyValueError::new_err(err.to_string()))?,
            None => Arc::new(Schema::empty()),
        };
        out.push(StaticSqlTable {
            catalog,
            schema,
            name,
            table_type,
            arrow_schema,
        });
    }
    Ok(out)
}

/// Free-threaded native handle managing an embedded Apache Arrow Flight SQL [`FlightServer`].
#[cfg_attr(
    not(Py_GIL_DISABLED),
    pyclass(
        module = "vertebra.extensions.wire._native",
        name = "FlightSqlServerHandle",
        freelist = 128,
        frozen,
        immutable_type
    )
)]
#[cfg_attr(
    Py_GIL_DISABLED,
    pyclass(
        module = "vertebra.extensions.wire._native",
        name = "FlightSqlServerHandle",
        frozen,
        immutable_type
    )
)]
pub struct FlightSqlServerHandle {
    host: String,
    port: u16,
    config: FlightServerConfig,
    auth: Arc<dyn FlightAuthProvider>,
    backend: Arc<PyFlightSqlBackend>,
    prepared_registry: Arc<PreparedStatementRegistry>,
    running: std::sync::Mutex<Option<RunningServer>>,
}

impl Drop for FlightSqlServerHandle {
    fn drop(&mut self) {
        abort_server_nonblocking(&self.running);
        self.backend.clear_caches();
    }
}

#[pymethods]
impl FlightSqlServerHandle {
    #[new]
    #[pyo3(signature = (
        host = "127.0.0.1",
        port = 8815,
        *,
        enable_h2c = false,
        tls_cert_path = None,
        tls_key_path = None,
        tls_client_ca_path = None,
        jwks_uri = None,
        static_jwks_json = None,
        jwks_issuers = None,
        jwks_audiences = None,
        jwks_algorithms = None,
        max_decoding_message_size = DEFAULT_MAX_DECODING_MESSAGE_SIZE,
        max_encoding_message_size = DEFAULT_MAX_ENCODING_MESSAGE_SIZE,
        stream_buffer_batches = DEFAULT_STREAM_BUFFER_BATCHES,
        max_connections = DEFAULT_MAX_CONNECTIONS,
        max_prepared_statements = DEFAULT_MAX_PREPARED_STATEMENTS,
        prepared_statement_ttl_secs = DEFAULT_PREPARED_STATEMENT_TTL_SECS,
        server_name = "Vertebra Flight SQL",
        query_callback = None,
        prepare_callback = None,
        catalogs = None,
        schemas = None,
        tables = None,
        table_types = None,
    ))]
    fn new(
        py: Python<'_>,
        host: &str,
        port: u16,
        enable_h2c: bool,
        tls_cert_path: Option<String>,
        tls_key_path: Option<String>,
        tls_client_ca_path: Option<String>,
        jwks_uri: Option<String>,
        static_jwks_json: Option<String>,
        jwks_issuers: Option<Vec<String>>,
        jwks_audiences: Option<Vec<String>>,
        jwks_algorithms: Option<Vec<String>>,
        max_decoding_message_size: usize,
        max_encoding_message_size: usize,
        stream_buffer_batches: usize,
        max_connections: usize,
        max_prepared_statements: usize,
        prepared_statement_ttl_secs: u64,
        server_name: &str,
        query_callback: Option<Py<PyAny>>,
        prepare_callback: Option<Py<PyAny>>,
        catalogs: Option<Vec<String>>,
        schemas: Option<Vec<(String, String)>>,
        tables: Option<Vec<Py<PyAny>>>,
        table_types: Option<Vec<String>>,
    ) -> PyResult<Self> {
        let bind = parse_bind_addr(host, port)?;
        if max_prepared_statements == 0 {
            return Err(PyValueError::new_err(
                "max_prepared_statements must be >= 1",
            ));
        }
        if prepared_statement_ttl_secs == 0 {
            return Err(PyValueError::new_err(
                "prepared_statement_ttl_secs must be >= 1",
            ));
        }
        let parsed_tables = parse_static_tables(py, tables)?;
        let host_owned = host.to_owned();
        let server_name_owned = server_name.to_owned();
        let (tls, auth) = py.detach(move || -> PyResult<_> {
            let tls = build_tls_acceptor(
                tls_cert_path,
                tls_key_path,
                tls_client_ca_path,
                Some(vec![b"h2".to_vec()]),
            )?;
            let auth = build_flight_auth(
                jwks_uri,
                static_jwks_json,
                jwks_issuers,
                jwks_audiences,
                jwks_algorithms,
            )?;
            Ok((tls, auth))
        })?;
        let config = FlightServerConfig {
            bind,
            tls,
            enable_h2c,
            max_decoding_message_size,
            max_encoding_message_size,
            stream_buffer_batches,
            max_connections,
        };
        config
            .validate()
            .map_err(|err| PyValueError::new_err(err.to_string()))?;
        let ttl = Duration::from_secs(prepared_statement_ttl_secs);
        let prepared_registry =
            Arc::new(PreparedStatementRegistry::new(max_prepared_statements, ttl));
        let backend = Arc::new(PyFlightSqlBackend {
            query_callback: query_callback.map(Arc::new),
            prepare_callback: prepare_callback.map(Arc::new),
            catalogs: catalogs.unwrap_or_else(|| vec!["vertebra".to_owned()]),
            schemas: schemas.unwrap_or_else(|| vec![("vertebra".to_owned(), "public".to_owned())]),
            tables: parsed_tables,
            table_types: table_types.unwrap_or_else(|| vec!["TABLE".to_owned(), "VIEW".to_owned()]),
            server_name: server_name_owned,
            stream_buffer_batches,
            max_statement_tickets: max_prepared_statements,
            statement_ttl: ttl,
            statement_tickets: DashMap::new(),
            prepared_query_schemas: DashMap::new(),
            prepared_cached: DashMap::new(),
        });
        Ok(Self {
            host: host_owned,
            port,
            config,
            auth,
            backend,
            prepared_registry,
            running: std::sync::Mutex::new(None),
        })
    }

    /// Bind the TCP listener and spawn the Arrow Flight SQL HTTP/2 server, releasing the GIL.
    fn start(&self, py: Python<'_>) -> PyResult<String> {
        py.detach(|| {
            let mut guard = self
                .running
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if let Some(existing) = guard.as_ref() {
                return Ok(existing.local_addr.to_string());
            }
            let adapter =
                VertebraFlightSqlAdapter::new(Arc::clone(&self.backend), Arc::clone(&self.auth))
                    .with_prepared_registry(Arc::clone(&self.prepared_registry))
                    .with_limits(
                        self.config.stream_buffer_batches,
                        self.config.max_decoding_message_size,
                        self.config.max_encoding_message_size,
                    );
            let server = FlightServer::bind(self.config.clone(), adapter)
                .map_err(|err| PyRuntimeError::new_err(err.to_string()))?;
            let local_addr = server
                .local_addr()
                .map_err(|err| PyRuntimeError::new_err(err.to_string()))?;
            let running = spawn_server(local_addr, move |rx| async move {
                let _ = server.serve(rx).await;
            });
            *guard = Some(running);
            Ok(local_addr.to_string())
        })
    }

    /// Gracefully stop the running Arrow Flight SQL server (idempotent), releasing the GIL.
    fn stop(&self, py: Python<'_>) -> PyResult<()> {
        py.detach(|| {
            shutdown_server(&self.running);
            self.backend.clear_caches();
        });
        Ok(())
    }

    #[getter]
    fn local_addr(&self) -> Option<String> {
        let guard = self
            .running
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.as_ref().map(|r| r.local_addr.to_string())
    }

    #[getter]
    fn is_running(&self) -> bool {
        let guard = self
            .running
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        guard.is_some()
    }

    #[getter]
    fn host(&self) -> &str {
        &self.host
    }

    #[getter]
    fn port(&self) -> u16 {
        self.port
    }

    fn __repr__(&self) -> String {
        format!(
            "FlightSqlServerHandle(host={:?}, port={}, tls={}, enable_h2c={}, running={})",
            self.host,
            self.port,
            self.config.tls.is_some(),
            self.config.enable_h2c,
            self.is_running()
        )
    }
}
