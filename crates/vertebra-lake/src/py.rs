//! Free-threaded PyO3 native extension (`vertebra.db.lake._native`, `gil_used = false`).

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};

use arrow_array::RecordBatch;
use arrow_array::ffi::FFI_ArrowSchema as FfiImportSchema;
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use async_trait::async_trait;
use parquet::basic::{Compression, GzipLevel, ZstdLevel};
use pyo3::exceptions::{PyNotImplementedError, PyValueError};
use pyo3::prelude::*;
use pyo3::types::{PyBool, PyBytes, PyCapsule, PyDict, PyFloat, PyInt, PyList, PyString, PyTuple};
use tokio::sync::{OnceCell, oneshot};
use vertebra_db::arrow_ffi::{
    ARROW_ARRAY_STREAM_CAPSULE_NAME, ARROW_SCHEMA_CAPSULE_NAME, ArrowFfiInput, ArrowInputPayload,
    try_extract_arrow_payload,
};
use vertebra_db::py_async::{
    RuntimeConfig, TaskAwaitable, block_on_db, configure_runtime, construct_py_arrow_delivery,
    spawn_rust_db_task_with_attr,
};
use vertebra_db::py_broker::FREE_THREADED;
use vertebra_db::py_bytes::{copy_bytes_like, copy_contiguous_buffer};
use vertebra_db::py_errors::resolve_db_exceptions;
use vertebra_db::{
    ArrowStreamSource, ArrowStreamSourceExt, FFI_ArrowSchema, ThresholdArrowBatchWriter,
    export_stream_ffi,
};
use vertebra_storage::signing::AwsSigV4HeaderConfig;
use vertebra_storage::store::{BackendConfig, ObjectStoreEngine};

use crate::catalog::{
    LakeCatalog, LakeTable, PartitionField, PartitionSpec, PartitionTransform, TableIdentifier,
    TableSnapshot,
};
#[cfg(feature = "ducklake")]
use crate::ducklake::{
    DuckLakeCatalog, DuckLakeCatalogConfig, DuckLakeSqlBackend, DuckLakeSqlDialect,
    DuckLakeSqlTransaction, SqlParam, SqlRow, map_sql_error,
};
#[cfg(all(feature = "iceberg", feature = "ducklake"))]
use crate::ducklake::{
    ProjectionResult, project_ducklake_to_iceberg as rs_project_ducklake_to_iceberg,
    project_iceberg_to_ducklake as rs_project_iceberg_to_ducklake,
};
use crate::error::LakeError;
#[cfg(feature = "iceberg")]
use crate::iceberg::{
    IcebergRestAuth, IcebergRestCatalog, IcebergRestCatalogConfig, IcebergStorageCatalog,
    IcebergStorageCatalogConfig, IcebergTable,
};
use crate::parquet_io::ParquetWriteOptions;
use crate::scan::{ScalarValue, ScanFilter, TableScanBuilder};

const LAKE_DRAINER_ATTR: &str = "_vertebra_lake_drainer";
const DEFAULT_SHM_INLINE_THRESHOLD: usize = 256;
const DEFAULT_SHM_CAPACITY: usize = 64 * 1024;

/// Map [`LakeError`] into the canonical Vertebra Python exception hierarchy.
pub fn lake_error_to_py(py: Python<'_>, err: LakeError) -> PyErr {
    let msg = err.to_string();
    let Ok(types) = resolve_db_exceptions(py) else {
        return pyo3::exceptions::PyRuntimeError::new_err(msg);
    };
    match err {
        LakeError::NotFound(_) => PyErr::from_type(types.not_found.bind(py).clone(), msg),
        LakeError::Conflict(_) => {
            PyErr::from_type(types.serialization_failure.bind(py).clone(), msg)
        }
        LakeError::InvalidSchema(_) | LakeError::Parquet(_) | LakeError::Arrow(_) => {
            PyErr::from_type(types.data.bind(py).clone(), msg)
        }
        #[cfg(feature = "iceberg")]
        LakeError::Avro(_) => PyErr::from_type(types.data.bind(py).clone(), msg),
        LakeError::InvalidInput(_) => PyValueError::new_err(msg),
        LakeError::Unsupported(_) => PyErr::from_type(types.not_supported.bind(py).clone(), msg),
        LakeError::Cancelled => PyErr::from_type(types.query_cancelled.bind(py).clone(), msg),
        LakeError::Storage(_) | LakeError::Catalog(_) => {
            PyErr::from_type(types.operational.bind(py).clone(), msg)
        }
    }
}

#[cfg(feature = "ducklake")]
enum SqlActorCmd {
    Begin {
        reply: oneshot::Sender<Result<u64, LakeError>>,
    },
    Query {
        tx_id: u64,
        sql: String,
        params: Vec<SqlParam>,
        reply: oneshot::Sender<Result<Vec<SqlRow>, LakeError>>,
    },
    Execute {
        tx_id: u64,
        sql: String,
        params: Vec<SqlParam>,
        reply: oneshot::Sender<Result<u64, LakeError>>,
    },
    Commit {
        tx_id: u64,
        reply: oneshot::Sender<Result<(), LakeError>>,
    },
    Rollback {
        tx_id: u64,
        reply: Option<oneshot::Sender<Result<(), LakeError>>>,
    },
    Shutdown {
        reply: Option<std::sync::mpsc::SyncSender<()>>,
    },
}

#[cfg(feature = "ducklake")]
#[pyclass(module = "vertebra.db.lake._native", frozen, immutable_type)]
struct SqlActorRunner {
    bridge: Mutex<Option<Py<PyAny>>>,
    rx: Mutex<Option<std::sync::mpsc::Receiver<SqlActorCmd>>>,
}

#[cfg(feature = "ducklake")]
#[pymethods]
impl SqlActorRunner {
    fn run(&self, py: Python<'_>) -> PyResult<()> {
        let rx = {
            self.rx
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take()
        };
        let bridge = {
            self.bridge
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take()
        };
        let (Some(mut rx), Some(bridge)) = (rx, bridge) else {
            return Ok(());
        };

        let contextvars_mod = py.import("contextvars")?;
        let context_cls = contextvars_mod.getattr("Context")?;
        let mut active_tx: Option<(u64, Py<PyAny>, Py<PyAny>)> = None;
        let mut pending_begins: VecDeque<oneshot::Sender<Result<u64, LakeError>>> = VecDeque::new();
        let mut next_tx_id: u64 = 1;

        let start_next_begin = |py: Python<'_>,
                                bridge: &Py<PyAny>,
                                active: &mut Option<(u64, Py<PyAny>, Py<PyAny>)>,
                                pending: &mut VecDeque<oneshot::Sender<Result<u64, LakeError>>>,
                                next_id: &mut u64| {
            while active.is_none() {
                let Some(reply) = pending.pop_front() else {
                    break;
                };
                if reply.is_closed() {
                    continue;
                }
                let ctx_res = context_cls.call0();
                let ctx = match ctx_res {
                    Ok(c) => c,
                    Err(e) => {
                        let _ = reply.send(Err(map_sql_error(e)));
                        continue;
                    }
                };
                let begin_fn = match bridge.bind(py).getattr("begin") {
                    Ok(f) => f,
                    Err(e) => {
                        let _ = reply.send(Err(map_sql_error(e)));
                        continue;
                    }
                };
                match ctx.call_method1("run", (begin_fn,)) {
                    Ok(tx_obj) => {
                        let id = *next_id;
                        *next_id = next_id.saturating_add(1);
                        if reply.send(Ok(id)).is_err() {
                            if let Ok(rb_fn) = tx_obj.getattr("rollback") {
                                let _ = ctx.call_method1("run", (rb_fn,));
                            }
                            continue;
                        }
                        *active = Some((id, tx_obj.unbind(), ctx.unbind()));
                    }
                    Err(e) => {
                        let _ = reply.send(Err(map_sql_error(e)));
                    }
                }
            }
        };

        let mut shutdown_ack: Option<std::sync::mpsc::SyncSender<()>> = None;
        loop {
            let (cmd, rx_back) = py.detach(move || {
                let c = rx.recv();
                (c, rx)
            });
            rx = rx_back;
            match cmd {
                Err(_) => {
                    if let Some((_, tx_obj, ctx)) = active_tx.take()
                        && let Ok(rb_fn) = tx_obj.bind(py).getattr("rollback")
                    {
                        let _ = ctx.bind(py).call_method1("run", (rb_fn,));
                    }
                    while let Some(reply) = pending_begins.pop_front() {
                        let _ = reply.send(Err(LakeError::Catalog(
                            "DuckLake SQL actor has been shut down".to_string(),
                        )));
                    }
                    break;
                }
                Ok(SqlActorCmd::Shutdown { reply }) => {
                    if let Some((_, tx_obj, ctx)) = active_tx.take()
                        && let Ok(rb_fn) = tx_obj.bind(py).getattr("rollback")
                    {
                        let _ = ctx.bind(py).call_method1("run", (rb_fn,));
                    }
                    while let Some(pending_reply) = pending_begins.pop_front() {
                        let _ = pending_reply.send(Err(LakeError::Catalog(
                            "DuckLake SQL actor has been shut down".to_string(),
                        )));
                    }
                    shutdown_ack = reply;
                    break;
                }
                Ok(SqlActorCmd::Begin { reply }) => {
                    pending_begins.push_back(reply);
                    start_next_begin(
                        py,
                        &bridge,
                        &mut active_tx,
                        &mut pending_begins,
                        &mut next_tx_id,
                    );
                }
                Ok(SqlActorCmd::Query {
                    tx_id,
                    sql,
                    params,
                    reply,
                }) => {
                    let result = match active_tx.as_ref() {
                        Some((cur_id, tx_obj, ctx)) if *cur_id == tx_id => {
                            run_py_query(py, tx_obj.bind(py), ctx.bind(py), &sql, &params)
                        }
                        _ => Err(LakeError::Catalog(
                            "DuckLake SQL transaction is no longer active".to_string(),
                        )),
                    };
                    let _ = reply.send(result);
                }
                Ok(SqlActorCmd::Execute {
                    tx_id,
                    sql,
                    params,
                    reply,
                }) => {
                    let result = match active_tx.as_ref() {
                        Some((cur_id, tx_obj, ctx)) if *cur_id == tx_id => {
                            run_py_execute(py, tx_obj.bind(py), ctx.bind(py), &sql, &params)
                        }
                        _ => Err(LakeError::Catalog(
                            "DuckLake SQL transaction is no longer active".to_string(),
                        )),
                    };
                    let _ = reply.send(result);
                }
                Ok(SqlActorCmd::Commit { tx_id, reply }) => {
                    let result = match active_tx.as_ref() {
                        Some((cur_id, _, _)) if *cur_id == tx_id => {
                            let (_, tx_obj, ctx) = active_tx.take().unwrap();
                            tx_obj
                                .bind(py)
                                .getattr("commit")
                                .and_then(|f| ctx.bind(py).call_method1("run", (f,)))
                                .map(|_| ())
                                .map_err(map_sql_error)
                        }
                        _ => Err(LakeError::Catalog(
                            "DuckLake SQL transaction is no longer active".to_string(),
                        )),
                    };
                    let _ = reply.send(result);
                    start_next_begin(
                        py,
                        &bridge,
                        &mut active_tx,
                        &mut pending_begins,
                        &mut next_tx_id,
                    );
                }
                Ok(SqlActorCmd::Rollback { tx_id, reply }) => {
                    let result = match active_tx.as_ref() {
                        Some((cur_id, _, _)) if *cur_id == tx_id => {
                            let (_, tx_obj, ctx) = active_tx.take().unwrap();
                            tx_obj
                                .bind(py)
                                .getattr("rollback")
                                .and_then(|f| ctx.bind(py).call_method1("run", (f,)))
                                .map(|_| ())
                                .map_err(map_sql_error)
                        }
                        _ => Ok(()),
                    };
                    if let Some(r) = reply {
                        let _ = r.send(result);
                    }
                    start_next_begin(
                        py,
                        &bridge,
                        &mut active_tx,
                        &mut pending_begins,
                        &mut next_tx_id,
                    );
                }
            }
        }
        drop(bridge);
        drop(rx);
        if let Some(ack) = shutdown_ack {
            let _ = ack.send(());
        }
        Ok(())
    }
}

#[cfg(feature = "ducklake")]
fn run_py_query(
    py: Python<'_>,
    tx_obj: &Bound<'_, PyAny>,
    ctx: &Bound<'_, PyAny>,
    sql: &str,
    params: &[SqlParam],
) -> Result<Vec<SqlRow>, LakeError> {
    let py_params =
        PyList::new(py, params.iter().map(|p| sql_param_to_py(py, p))).map_err(map_sql_error)?;
    let query_fn = tx_obj.getattr("query").map_err(map_sql_error)?;
    let res = ctx
        .call_method1("run", (query_fn, sql, py_params))
        .map_err(map_sql_error)?;
    let tup = res.cast::<PyTuple>().map_err(map_sql_error)?;
    let cols: Vec<String> = tup
        .get_item(0)
        .map_err(map_sql_error)?
        .extract()
        .map_err(map_sql_error)?;
    let rows_obj = tup.get_item(1).map_err(map_sql_error)?;
    let mut rows = Vec::new();
    for row_item in rows_obj.try_iter().map_err(map_sql_error)? {
        let row_any = row_item.map_err(map_sql_error)?;
        let mut values = Vec::with_capacity(cols.len());
        for cell in row_any.try_iter().map_err(map_sql_error)? {
            let cell_any = cell.map_err(map_sql_error)?;
            values.push(py_to_sql_param(&cell_any));
        }
        rows.push(SqlRow {
            columns: cols.clone(),
            values,
        });
    }
    Ok(rows)
}

#[cfg(feature = "ducklake")]
fn run_py_execute(
    py: Python<'_>,
    tx_obj: &Bound<'_, PyAny>,
    ctx: &Bound<'_, PyAny>,
    sql: &str,
    params: &[SqlParam],
) -> Result<u64, LakeError> {
    let py_params =
        PyList::new(py, params.iter().map(|p| sql_param_to_py(py, p))).map_err(map_sql_error)?;
    let exec_fn = tx_obj.getattr("execute").map_err(map_sql_error)?;
    let res = ctx
        .call_method1("run", (exec_fn, sql, py_params))
        .map_err(map_sql_error)?;
    let affected: i64 = res.extract().unwrap_or(0);
    Ok(affected.max(0) as u64)
}

#[cfg(feature = "ducklake")]
struct PythonDuckLakeSqlBackend {
    dialect: DuckLakeSqlDialect,
    cmd_tx: std::sync::mpsc::Sender<SqlActorCmd>,
}

#[cfg(feature = "ducklake")]
impl PythonDuckLakeSqlBackend {
    fn spawn(py: Python<'_>, dialect: DuckLakeSqlDialect, bridge: Py<PyAny>) -> PyResult<Self> {
        let (cmd_tx, cmd_rx) = std::sync::mpsc::channel();
        let runner = Py::new(
            py,
            SqlActorRunner {
                bridge: Mutex::new(Some(bridge)),
                rx: Mutex::new(Some(cmd_rx)),
            },
        )?;
        let threading = py.import("threading")?;
        let kwargs = PyDict::new(py);
        kwargs.set_item("target", runner.bind(py).getattr("run")?)?;
        kwargs.set_item("name", "vtb-lake-sql")?;
        kwargs.set_item("daemon", true)?;
        let thread = threading.getattr("Thread")?.call((), Some(&kwargs))?;
        thread.call_method0("start")?;
        Ok(Self { dialect, cmd_tx })
    }

    fn shutdown_sync(&self, py: Python<'_>) {
        let (ack_tx, ack_rx) = std::sync::mpsc::sync_channel(1);
        if self
            .cmd_tx
            .send(SqlActorCmd::Shutdown {
                reply: Some(ack_tx),
            })
            .is_ok()
        {
            py.detach(move || {
                let _ = ack_rx.recv();
            });
        }
    }

    fn shutdown_nonblocking(&self) {
        let _ = self.cmd_tx.send(SqlActorCmd::Shutdown { reply: None });
    }
}

#[cfg(feature = "ducklake")]
impl Drop for PythonDuckLakeSqlBackend {
    fn drop(&mut self) {
        self.shutdown_nonblocking();
    }
}

#[cfg(feature = "ducklake")]
struct PythonDuckLakeSqlTx {
    tx_id: u64,
    cmd_tx: std::sync::mpsc::Sender<SqlActorCmd>,
    finished: bool,
}

#[cfg(feature = "ducklake")]
impl Drop for PythonDuckLakeSqlTx {
    fn drop(&mut self) {
        if !self.finished {
            let _ = self.cmd_tx.send(SqlActorCmd::Rollback {
                tx_id: self.tx_id,
                reply: None,
            });
        }
    }
}

#[cfg(feature = "ducklake")]
fn sql_param_to_py(py: Python<'_>, p: &SqlParam) -> Py<PyAny> {
    match p {
        SqlParam::Null => py.None(),
        SqlParam::Bool(b) => PyBool::new(py, *b).to_owned().into_any().unbind(),
        SqlParam::Int64(v) => PyInt::new(py, *v).into_any().unbind(),
        SqlParam::Float64(v) => PyFloat::new(py, *v).into_any().unbind(),
        SqlParam::Text(s) => PyString::new(py, s).into_any().unbind(),
        SqlParam::Bytes(b) => PyBytes::new(py, b).into_any().unbind(),
        SqlParam::TimestampMicros(us) => {
            if let Ok(dt_mod) = py.import("datetime")
                && let Ok(tz) = dt_mod.getattr("timezone").and_then(|t| t.getattr("utc"))
                && let Ok(epoch) = dt_mod.getattr("datetime").and_then(|cls| {
                    let kwargs = PyDict::new(py);
                    let _ = kwargs.set_item("tzinfo", tz);
                    cls.call((1970, 1, 1), Some(&kwargs))
                })
                && let Ok(delta) = dt_mod.getattr("timedelta").and_then(|cls| {
                    let kwargs = PyDict::new(py);
                    let _ = kwargs.set_item("microseconds", *us);
                    cls.call((), Some(&kwargs))
                })
                && let Ok(dt) = epoch.add(delta)
            {
                return dt.unbind();
            }
            let fallback = chrono::DateTime::from_timestamp_micros(*us)
                .map_or_else(|| us.to_string(), |dt| dt.to_rfc3339());
            PyString::new(py, &fallback).into_any().unbind()
        }
    }
}

#[cfg(feature = "ducklake")]
fn py_to_sql_param(obj: &Bound<'_, PyAny>) -> SqlParam {
    if obj.is_none() {
        return SqlParam::Null;
    }
    if let Ok(b) = obj.cast_exact::<PyBool>() {
        return SqlParam::Bool(b.is_true());
    }
    if let Ok(i) = obj.extract::<i64>() {
        return SqlParam::Int64(i);
    }
    if let Ok(f) = obj.extract::<f64>() {
        return SqlParam::Float64(f);
    }
    if let Ok(s) = obj.extract::<String>() {
        return SqlParam::Text(s);
    }
    if let Some(bytes) = copy_bytes_like(obj) {
        return SqlParam::Bytes(bytes);
    }
    if let Ok(Some(bytes)) = copy_contiguous_buffer(obj) {
        return SqlParam::Bytes(bytes);
    }
    if let Ok(ts_fn) = obj.getattr("timestamp")
        && let Ok(ts_obj) = ts_fn.call0()
        && let Ok(secs) = ts_obj.extract::<f64>()
    {
        return SqlParam::TimestampMicros((secs * 1_000_000.0).round() as i64);
    }
    SqlParam::Text(obj.to_string())
}

#[cfg(feature = "ducklake")]
#[async_trait]
impl DuckLakeSqlTransaction for PythonDuckLakeSqlTx {
    async fn query(&mut self, sql: &str, params: &[SqlParam]) -> Result<Vec<SqlRow>, LakeError> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(SqlActorCmd::Query {
                tx_id: self.tx_id,
                sql: sql.to_string(),
                params: params.to_vec(),
                reply: tx,
            })
            .map_err(|_| LakeError::Catalog("DuckLake SQL actor channel closed".to_string()))?;
        rx.await
            .map_err(|_| LakeError::Catalog("DuckLake SQL actor dropped query reply".to_string()))?
    }

    async fn execute(&mut self, sql: &str, params: &[SqlParam]) -> Result<u64, LakeError> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(SqlActorCmd::Execute {
                tx_id: self.tx_id,
                sql: sql.to_string(),
                params: params.to_vec(),
                reply: tx,
            })
            .map_err(|_| LakeError::Catalog("DuckLake SQL actor channel closed".to_string()))?;
        rx.await.map_err(|_| {
            LakeError::Catalog("DuckLake SQL actor dropped execute reply".to_string())
        })?
    }

    async fn commit(mut self: Box<Self>) -> Result<(), LakeError> {
        self.finished = true;
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(SqlActorCmd::Commit {
                tx_id: self.tx_id,
                reply: tx,
            })
            .map_err(|_| LakeError::Catalog("DuckLake SQL actor channel closed".to_string()))?;
        rx.await.map_err(|_| {
            LakeError::Catalog("DuckLake SQL actor dropped commit reply".to_string())
        })?
    }

    async fn rollback(mut self: Box<Self>) -> Result<(), LakeError> {
        self.finished = true;
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(SqlActorCmd::Rollback {
                tx_id: self.tx_id,
                reply: Some(tx),
            })
            .map_err(|_| LakeError::Catalog("DuckLake SQL actor channel closed".to_string()))?;
        rx.await.map_err(|_| {
            LakeError::Catalog("DuckLake SQL actor dropped rollback reply".to_string())
        })?
    }
}

#[cfg(feature = "ducklake")]
struct BeginCancelGuard {
    rx: Option<oneshot::Receiver<Result<u64, LakeError>>>,
    cmd_tx: std::sync::mpsc::Sender<SqlActorCmd>,
}

#[cfg(feature = "ducklake")]
impl Drop for BeginCancelGuard {
    fn drop(&mut self) {
        if let Some(mut rx) = self.rx.take() {
            rx.close();
            if let Ok(Ok(tx_id)) = rx.try_recv() {
                let _ = self
                    .cmd_tx
                    .send(SqlActorCmd::Rollback { tx_id, reply: None });
            }
        }
    }
}

#[cfg(feature = "ducklake")]
#[async_trait]
impl DuckLakeSqlBackend for PythonDuckLakeSqlBackend {
    fn dialect(&self) -> DuckLakeSqlDialect {
        self.dialect
    }

    async fn begin(&self) -> Result<Box<dyn DuckLakeSqlTransaction>, LakeError> {
        let (tx, rx) = oneshot::channel();
        self.cmd_tx
            .send(SqlActorCmd::Begin { reply: tx })
            .map_err(|_| LakeError::Catalog("DuckLake SQL actor channel closed".to_string()))?;
        let mut guard = BeginCancelGuard {
            rx: Some(rx),
            cmd_tx: self.cmd_tx.clone(),
        };
        let recv_res = guard.rx.as_mut().unwrap().await;
        guard.rx = None;
        let tx_id = recv_res.map_err(|_| {
            LakeError::Catalog("DuckLake SQL actor dropped begin reply".to_string())
        })??;
        Ok(Box::new(PythonDuckLakeSqlTx {
            tx_id,
            cmd_tx: self.cmd_tx.clone(),
            finished: false,
        }))
    }
}

#[cfg(feature = "ducklake")]
fn parse_dialect(raw: &str) -> Result<DuckLakeSqlDialect, LakeError> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "sqlite" => Ok(DuckLakeSqlDialect::Sqlite),
        "postgres" | "postgresql" => Ok(DuckLakeSqlDialect::Postgres),
        "duckdb" => Ok(DuckLakeSqlDialect::DuckDb),
        "mysql" | "mariadb" => Ok(DuckLakeSqlDialect::Mysql),
        "oracle" => Ok(DuckLakeSqlDialect::Oracle),
        other => Err(LakeError::InvalidInput(format!(
            "unsupported DuckLake SQL dialect '{other}'"
        ))),
    }
}

fn open_storage_from_uri(
    uri: &str,
    options: HashMap<String, String>,
) -> Result<Arc<ObjectStoreEngine>, LakeError> {
    let trimmed = uri.trim();
    if trimmed == "memory://" || trimmed.starts_with("memory://") {
        return Ok(Arc::new(ObjectStoreEngine::new(BackendConfig::Memory)?));
    }
    let store = ObjectStoreEngine::from_url(
        trimmed,
        if options.is_empty() {
            None
        } else {
            Some(&options)
        },
    )?;
    Ok(Arc::new(store))
}

fn parse_table_identifier(namespace: Vec<String>, name: String) -> PyResult<TableIdentifier> {
    TableIdentifier::new(namespace, name).map_err(|e| PyValueError::new_err(e.to_string()))
}

fn parse_schema_from_tuples(columns: Vec<(String, String, bool)>) -> Result<SchemaRef, LakeError> {
    if columns.is_empty() {
        return Err(LakeError::InvalidSchema(
            "table schema must contain at least one column".to_string(),
        ));
    }
    let mut fields = Vec::with_capacity(columns.len());
    for (name, ty_str, nullable) in columns {
        let (dt, meta) = parse_simple_arrow_type(&ty_str)?;
        fields.push(Field::new(name, dt, nullable).with_metadata(meta));
    }
    Ok(Arc::new(Schema::new(fields)))
}

fn parse_simple_arrow_type(raw: &str) -> Result<(DataType, HashMap<String, String>), LakeError> {
    let lower = raw.trim().to_ascii_lowercase();
    let mut meta = HashMap::new();
    let dt = match lower.as_str() {
        "bool" | "boolean" => DataType::Boolean,
        "int" | "int32" | "integer" => DataType::Int32,
        "long" | "int64" | "bigint" => DataType::Int64,
        "float" | "float32" => DataType::Float32,
        "double" | "float64" => DataType::Float64,
        "string" | "utf8" | "varchar" | "text" => DataType::Utf8,
        "binary" | "blob" | "bytes" => DataType::Binary,
        "date" | "date32" => DataType::Date32,
        "time" | "time64" => DataType::Time64(TimeUnit::Microsecond),
        "timestamp" => DataType::Timestamp(TimeUnit::Microsecond, None),
        "timestamptz" => DataType::Timestamp(TimeUnit::Microsecond, Some(Arc::from("UTC"))),
        "uuid" => {
            meta.insert("ARROW:extension:name".to_string(), "arrow.uuid".to_string());
            DataType::FixedSizeBinary(16)
        }
        _ => {
            if let Some(inner) = lower
                .strip_prefix("decimal(")
                .and_then(|s| s.strip_suffix(')'))
                && let Some((p_str, s_str)) = inner.split_once(',')
            {
                let p = p_str.trim().parse::<u8>().map_err(|_| {
                    LakeError::InvalidSchema(format!("invalid decimal precision in '{raw}'"))
                })?;
                let s = s_str.trim().parse::<i8>().map_err(|_| {
                    LakeError::InvalidSchema(format!("invalid decimal scale in '{raw}'"))
                })?;
                DataType::Decimal128(p, s)
            } else {
                return Err(LakeError::InvalidSchema(format!(
                    "unsupported column type '{raw}'"
                )));
            }
        }
    };
    Ok((dt, meta))
}

fn parse_partition_spec(
    fields: Option<Vec<(i32, i32, String, String)>>,
) -> Result<Option<PartitionSpec>, LakeError> {
    let Some(items) = fields else {
        return Ok(None);
    };
    let mut parsed = Vec::with_capacity(items.len());
    for (source_id, field_id, name, transform) in items {
        parsed.push(PartitionField {
            source_id,
            field_id,
            name,
            transform: PartitionTransform::parse_iceberg_str(&transform)?,
        });
    }
    Ok(Some(PartitionSpec {
        spec_id: 0,
        fields: parsed,
    }))
}

fn parse_write_options(
    compression: Option<&str>,
    max_row_group_size: Option<usize>,
) -> Result<ParquetWriteOptions, LakeError> {
    let mut opts = ParquetWriteOptions::default();
    if let Some(comp) = compression {
        opts.compression = match comp.trim().to_ascii_lowercase().as_str() {
            "zstd" => Compression::ZSTD(ZstdLevel::default()),
            "snappy" => Compression::SNAPPY,
            "lz4" => Compression::LZ4_RAW,
            "gzip" => Compression::GZIP(GzipLevel::default()),
            "uncompressed" | "none" => Compression::UNCOMPRESSED,
            other => {
                return Err(LakeError::InvalidInput(format!(
                    "unsupported Parquet compression '{other}'"
                )));
            }
        };
    }
    if let Some(rgs) = max_row_group_size {
        if rgs == 0 {
            return Err(LakeError::InvalidInput(
                "max_row_group_size must be >= 1".to_string(),
            ));
        }
        opts.max_row_group_size = rgs;
    }
    Ok(opts)
}

fn parse_filter_json(filter_json: Option<&str>) -> Result<Option<ScanFilter>, LakeError> {
    let Some(raw) = filter_json else {
        return Ok(None);
    };
    let val: serde_json::Value = serde_json::from_str(raw)
        .map_err(|e| LakeError::InvalidInput(format!("invalid filter JSON: {e}")))?;
    Ok(Some(parse_filter_value(&val)?))
}

fn parse_filter_value(val: &serde_json::Value) -> Result<ScanFilter, LakeError> {
    let op = val
        .get("op")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| LakeError::InvalidInput("filter JSON missing 'op'".to_string()))?;
    match op {
        "and" => {
            let lhs =
                parse_filter_value(val.get("lhs").ok_or_else(|| {
                    LakeError::InvalidInput("and filter missing 'lhs'".to_string())
                })?)?;
            let rhs =
                parse_filter_value(val.get("rhs").ok_or_else(|| {
                    LakeError::InvalidInput("and filter missing 'rhs'".to_string())
                })?)?;
            Ok(lhs.and(rhs))
        }
        "or" => {
            let lhs =
                parse_filter_value(val.get("lhs").ok_or_else(|| {
                    LakeError::InvalidInput("or filter missing 'lhs'".to_string())
                })?)?;
            let rhs =
                parse_filter_value(val.get("rhs").ok_or_else(|| {
                    LakeError::InvalidInput("or filter missing 'rhs'".to_string())
                })?)?;
            Ok(lhs.or(rhs))
        }
        "not" => {
            let inner = parse_filter_value(val.get("inner").ok_or_else(|| {
                LakeError::InvalidInput("not filter missing 'inner'".to_string())
            })?)?;
            Ok(inner.negate())
        }
        "is_null" | "is_not_null" => {
            let column = val
                .get("column")
                .and_then(serde_json::Value::as_str)
                .ok_or_else(|| LakeError::InvalidInput("filter missing 'column'".to_string()))?
                .to_string();
            if op == "is_null" {
                Ok(ScanFilter::IsNull { column })
            } else {
                Ok(ScanFilter::IsNotNull { column })
            }
        }
        "in" => {
            let column = val
                .get("column")
                .and_then(serde_json::Value::as_str)
                .ok_or_else(|| LakeError::InvalidInput("in filter missing 'column'".to_string()))?
                .to_string();
            let arr = val
                .get("values")
                .and_then(serde_json::Value::as_array)
                .ok_or_else(|| LakeError::InvalidInput("in filter missing 'values'".to_string()))?;
            let mut values = Vec::with_capacity(arr.len());
            for item in arr {
                values.push(json_to_scalar(item)?);
            }
            Ok(ScanFilter::In { column, values })
        }
        "eq" | "ne" | "lt" | "le" | "gt" | "ge" => {
            let column = val
                .get("column")
                .and_then(serde_json::Value::as_str)
                .ok_or_else(|| LakeError::InvalidInput("filter missing 'column'".to_string()))?
                .to_string();
            let scalar =
                json_to_scalar(val.get("value").ok_or_else(|| {
                    LakeError::InvalidInput("filter missing 'value'".to_string())
                })?)?;
            Ok(match op {
                "eq" => ScanFilter::Eq {
                    column,
                    value: scalar,
                },
                "ne" => ScanFilter::Ne {
                    column,
                    value: scalar,
                },
                "lt" => ScanFilter::Lt {
                    column,
                    value: scalar,
                },
                "le" => ScanFilter::Le {
                    column,
                    value: scalar,
                },
                "gt" => ScanFilter::Gt {
                    column,
                    value: scalar,
                },
                _ => ScanFilter::Ge {
                    column,
                    value: scalar,
                },
            })
        }
        other => Err(LakeError::InvalidInput(format!(
            "unsupported filter op '{other}'"
        ))),
    }
}

fn json_to_scalar(val: &serde_json::Value) -> Result<ScalarValue, LakeError> {
    match val {
        serde_json::Value::Bool(b) => Ok(ScalarValue::Bool(*b)),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                Ok(ScalarValue::Int64(i))
            } else if let Some(f) = n.as_f64() {
                Ok(ScalarValue::Float64(f))
            } else {
                Err(LakeError::InvalidInput(format!(
                    "unsupported numeric scalar {n}"
                )))
            }
        }
        serde_json::Value::String(s) => Ok(ScalarValue::String(s.clone())),
        other => Err(LakeError::InvalidInput(format!(
            "unsupported filter scalar value {other}"
        ))),
    }
}

fn ffi_input_to_batches(ffi: ArrowFfiInput) -> Result<Vec<RecordBatch>, LakeError> {
    match ffi {
        ArrowFfiInput::Stream(reader) => {
            let mut out = Vec::new();
            for item in reader {
                out.push(item?);
            }
            Ok(out)
        }
        ArrowFfiInput::Single { batch, .. } => Ok(batch.into_iter().collect()),
        ArrowFfiInput::Vec { batches, .. } => Ok(batches.collect()),
    }
}

fn payload_to_batches(payload: ArrowInputPayload) -> Result<Vec<RecordBatch>, LakeError> {
    let ffi = payload.into_ffi().map_err(LakeError::Arrow)?;
    ffi_input_to_batches(ffi)
}

fn extract_arrow_payload(py: Python<'_>, data: &Bound<'_, PyAny>) -> PyResult<ArrowInputPayload> {
    if let Some(payload) = try_extract_arrow_payload(py, data, true)? {
        return Ok(payload);
    }
    Err(PyValueError::new_err(
        "append() expects an Arrow C Stream (__arrow_c_stream__), Arrow C Array (__arrow_c_array__), ArrowCursor, or Arrow IPC / VTBARROW bytes",
    ))
}

fn extract_requested_schema(obj: &Bound<'_, PyAny>) -> PyResult<Schema> {
    let capsule_any = if obj.is_instance_of::<PyCapsule>() {
        obj.clone()
    } else if let Ok(method) = obj.getattr("__arrow_c_schema__") {
        method.call0()?
    } else {
        return Err(PyValueError::new_err(
            "requested_schema must be an Arrow schema PyCapsule or expose __arrow_c_schema__()",
        ));
    };
    let capsule = capsule_any.cast::<PyCapsule>()?;
    let ptr = capsule
        .pointer_checked(Some(ARROW_SCHEMA_CAPSULE_NAME))
        .map_err(|e| PyValueError::new_err(format!("invalid Arrow schema capsule: {e}")))?;
    let schema_ptr = ptr.as_ptr().cast::<FfiImportSchema>();
    if !schema_ptr.is_aligned() {
        return Err(PyValueError::new_err(
            "requested_schema arrow_schema PyCapsule pointer is not properly aligned",
        ));
    }
    // SAFETY: `pointer_checked(Some(ARROW_SCHEMA_CAPSULE_NAME))` guarantees `ptr` is non-null
    // and valid for the lifetime of `capsule`, and we checked alignment above. We also verify the
    // Arrow C Data Interface `release` callback is non-null before borrowing the struct.
    let ffi_schema = unsafe { &*schema_ptr };
    if ffi_schema.release().is_none() {
        return Err(PyValueError::new_err(
            "requested_schema arrow_schema PyCapsule has already been released",
        ));
    }
    Schema::try_from(ffi_schema)
        .map_err(|e| PyValueError::new_err(format!("failed to import requested Arrow schema: {e}")))
}

fn schemas_structurally_equal(actual: &Schema, requested: &Schema) -> bool {
    if actual.fields().len() != requested.fields().len() {
        return false;
    }
    actual
        .fields()
        .iter()
        .zip(requested.fields().iter())
        .all(|(a, r)| {
            a.name() == r.name()
                && a.data_type() == r.data_type()
                && a.is_nullable() == r.is_nullable()
        })
}

fn build_scan_builder(
    table: Arc<dyn LakeTable>,
    columns: Option<Vec<String>>,
    filter_json: Option<&str>,
    snapshot_id: Option<i64>,
    as_of_timestamp_ms: Option<i64>,
    batch_size: Option<usize>,
    limit: Option<usize>,
) -> Result<TableScanBuilder, LakeError> {
    let mut builder = TableScanBuilder::new(table);
    if let Some(cols) = columns {
        builder = builder.select_columns(cols);
    }
    if let Some(filter) = parse_filter_json(filter_json)? {
        builder = builder.filter(filter);
    }
    if let Some(sid) = snapshot_id {
        builder = builder.snapshot_id(sid);
    }
    if let Some(ts) = as_of_timestamp_ms {
        builder = builder.as_of_timestamp_ms(ts);
    }
    if let Some(bs) = batch_size {
        builder = builder.batch_size(bs);
    }
    if let Some(lim) = limit {
        builder = builder.limit(lim);
    }
    Ok(builder)
}

/// Immutable snapshot metadata object returned by sync and async lakehouse tables.
#[cfg_attr(
    not(Py_GIL_DISABLED),
    pyclass(
        module = "vertebra.db.lake._native",
        frozen,
        immutable_type,
        freelist = 128
    )
)]
#[cfg_attr(
    Py_GIL_DISABLED,
    pyclass(module = "vertebra.db.lake._native", frozen, immutable_type)
)]
#[derive(Clone, Debug)]
pub struct LakeSnapshot {
    inner: TableSnapshot,
}

impl LakeSnapshot {
    fn from_snapshot(inner: TableSnapshot) -> Self {
        Self { inner }
    }
}

#[pymethods]
impl LakeSnapshot {
    #[getter]
    pub fn snapshot_id(&self) -> i64 {
        self.inner.snapshot_id
    }

    #[getter]
    pub fn parent_snapshot_id(&self) -> Option<i64> {
        self.inner.parent_snapshot_id
    }

    #[getter]
    pub fn sequence_number(&self) -> i64 {
        self.inner.sequence_number
    }

    #[getter]
    pub fn timestamp_ms(&self) -> i64 {
        self.inner.timestamp_ms
    }

    #[getter]
    pub fn manifest_list(&self) -> Option<String> {
        self.inner.manifest_list.clone()
    }

    #[getter]
    pub fn summary(&self) -> HashMap<String, String> {
        self.inner.summary.clone()
    }

    pub fn __repr__(&self) -> String {
        format!(
            "LakeSnapshot(snapshot_id={}, sequence_number={}, timestamp_ms={})",
            self.inner.snapshot_id, self.inner.sequence_number, self.inner.timestamp_ms
        )
    }
}

/// Streaming Arrow scan handle exporting Arrow PyCapsules (`__arrow_c_schema__`, `__arrow_c_stream__`)
/// and `VTBARROW` shared-memory cursors (`to_shm_cursor()`).
#[cfg_attr(
    not(Py_GIL_DISABLED),
    pyclass(
        module = "vertebra.db.lake._native",
        frozen,
        immutable_type,
        freelist = 128
    )
)]
#[cfg_attr(
    Py_GIL_DISABLED,
    pyclass(module = "vertebra.db.lake._native", frozen, immutable_type)
)]
pub struct LakeArrowStream {
    schema: SchemaRef,
    source: Mutex<Option<Box<dyn ArrowStreamSource>>>,
}

impl LakeArrowStream {
    fn new(source: Box<dyn ArrowStreamSource>) -> Self {
        let schema = source.schema();
        Self {
            schema,
            source: Mutex::new(Some(source)),
        }
    }

    fn take_source(&self) -> Result<Box<dyn ArrowStreamSource>, LakeError> {
        self.source
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
            .ok_or_else(|| {
                LakeError::InvalidInput("LakeArrowStream has already been consumed".to_string())
            })
    }
}

#[pymethods]
impl LakeArrowStream {
    #[getter]
    pub fn columns(&self) -> Vec<String> {
        self.schema
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect()
    }

    pub fn __arrow_c_schema__<'py>(
        &self,
        py: Python<'py>,
    ) -> PyResult<Bound<'py, pyo3::types::PyCapsule>> {
        let ffi_schema = FFI_ArrowSchema::try_from(self.schema.as_ref())
            .map_err(|e| PyValueError::new_err(format!("failed to export Arrow C schema: {e}")))?;
        pyo3::types::PyCapsule::new_with_value(py, ffi_schema, ARROW_SCHEMA_CAPSULE_NAME)
    }

    #[pyo3(signature = (requested_schema=None))]
    pub fn __arrow_c_stream__<'py>(
        &self,
        py: Python<'py>,
        requested_schema: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, pyo3::types::PyCapsule>> {
        if let Some(req_obj) = requested_schema {
            let req_schema = extract_requested_schema(req_obj)?;
            if !schemas_structurally_equal(self.schema.as_ref(), &req_schema) {
                return Err(PyNotImplementedError::new_err(
                    "requested_schema casting is not supported by LakeArrowStream",
                ));
            }
        }
        let source = self.take_source().map_err(|e| lake_error_to_py(py, e))?;
        let ffi_stream = export_stream_ffi(source);
        pyo3::types::PyCapsule::new_with_value(py, ffi_stream, ARROW_ARRAY_STREAM_CAPSULE_NAME)
    }

    #[pyo3(signature = (shm_name_hint=None, inline_threshold_rows=None))]
    pub fn to_shm_cursor(
        &self,
        py: Python<'_>,
        shm_name_hint: Option<String>,
        inline_threshold_rows: Option<usize>,
    ) -> PyResult<Py<PyAny>> {
        let mut source = self.take_source().map_err(|e| lake_error_to_py(py, e))?;
        let threshold = inline_threshold_rows.unwrap_or(DEFAULT_SHM_INLINE_THRESHOLD);
        let delivery = py
            .detach(move || {
                block_on_db(async move {
                    let schema = source.schema();
                    let shm_name = shm_name_hint.as_deref().map_or_else(
                        || vertebra_db::arrow_shm::next_shm_name("vtblake", '-'),
                        vertebra_db::normalize_shm_name,
                    );
                    let mut writer = ThresholdArrowBatchWriter::create(
                        &shm_name,
                        DEFAULT_SHM_CAPACITY,
                        &schema,
                        threshold,
                    )
                    .map_err(LakeError::Arrow)?;
                    while let Some(batch_res) = source.next_batch().await {
                        let batch = batch_res.map_err(LakeError::from)?;
                        writer.write(&batch).map_err(LakeError::Arrow)?;
                    }
                    writer.finish().map_err(LakeError::Arrow)
                })
            })
            .map_err(|e| lake_error_to_py(py, e))?;
        construct_py_arrow_delivery(py, delivery)
    }
}

/// Synchronous frozen handle to an Iceberg or DuckLake catalog.
#[cfg_attr(
    not(Py_GIL_DISABLED),
    pyclass(
        module = "vertebra.db.lake._native",
        frozen,
        immutable_type,
        freelist = 128
    )
)]
#[cfg_attr(
    Py_GIL_DISABLED,
    pyclass(module = "vertebra.db.lake._native", frozen, immutable_type)
)]
pub struct SyncLakeCatalog {
    inner: Arc<dyn LakeCatalog>,
    #[cfg(feature = "ducklake")]
    ducklake: Option<Arc<DuckLakeCatalog>>,
    #[cfg(feature = "ducklake")]
    sql_actor: Option<Arc<PythonDuckLakeSqlBackend>>,
}

impl SyncLakeCatalog {
    fn catalog_arc(&self) -> Arc<dyn LakeCatalog> {
        Arc::clone(&self.inner)
    }
}

#[pymethods]
impl SyncLakeCatalog {
    /// Open an Apache Iceberg object-store / Hadoop catalog.
    #[cfg(feature = "iceberg")]
    #[staticmethod]
    #[pyo3(signature = (warehouse_uri, storage_options=None))]
    pub fn iceberg_storage(
        py: Python<'_>,
        warehouse_uri: String,
        storage_options: Option<HashMap<String, String>>,
    ) -> PyResult<Self> {
        let opts = storage_options.unwrap_or_default();
        let cat = py
            .detach(move || {
                if warehouse_uri.starts_with("memory://") {
                    let store = Arc::new(ObjectStoreEngine::new(BackendConfig::Memory)?);
                    Ok(Arc::new(IcebergStorageCatalog::from_store(
                        warehouse_uri,
                        store,
                    )))
                } else {
                    IcebergStorageCatalog::open(IcebergStorageCatalogConfig {
                        warehouse_uri,
                        storage_options: opts,
                    })
                    .map(Arc::new)
                }
            })
            .map_err(|e| lake_error_to_py(py, e))?;
        Ok(Self {
            inner: cat,
            #[cfg(feature = "ducklake")]
            ducklake: None,
            #[cfg(feature = "ducklake")]
            sql_actor: None,
        })
    }

    /// Open an Apache Iceberg REST Catalog.
    #[cfg(feature = "iceberg")]
    #[staticmethod]
    #[pyo3(signature = (
        uri,
        warehouse=None,
        prefix=None,
        bearer_token=None,
        oauth2_client_id=None,
        oauth2_client_secret=None,
        oauth2_scope=None,
        oauth2_token_url=None,
        sigv4_service=None,
        sigv4_region=None,
        sigv4_access_key_id=None,
        sigv4_secret_access_key=None,
        sigv4_session_token=None,
        storage_options=None,
        headers=None,
        timeout_secs=None
    ))]
    pub fn iceberg_rest(
        py: Python<'_>,
        uri: String,
        warehouse: Option<String>,
        prefix: Option<String>,
        bearer_token: Option<String>,
        oauth2_client_id: Option<String>,
        oauth2_client_secret: Option<String>,
        oauth2_scope: Option<String>,
        oauth2_token_url: Option<String>,
        sigv4_service: Option<String>,
        sigv4_region: Option<String>,
        sigv4_access_key_id: Option<String>,
        sigv4_secret_access_key: Option<String>,
        sigv4_session_token: Option<String>,
        storage_options: Option<HashMap<String, String>>,
        headers: Option<HashMap<String, String>>,
        timeout_secs: Option<u64>,
    ) -> PyResult<Self> {
        let auth = resolve_rest_auth(
            bearer_token,
            oauth2_client_id,
            oauth2_client_secret,
            oauth2_scope,
            oauth2_token_url,
            sigv4_service,
            sigv4_region,
            sigv4_access_key_id,
            sigv4_secret_access_key,
            sigv4_session_token,
        )
        .map_err(|e| lake_error_to_py(py, e))?;
        let cfg = IcebergRestCatalogConfig {
            uri,
            warehouse,
            prefix,
            auth,
            storage_options: storage_options.unwrap_or_default(),
            headers: headers.unwrap_or_default(),
            timeout_secs,
        };
        let cat = py
            .detach(move || IcebergRestCatalog::new(cfg).map(Arc::new))
            .map_err(|e| lake_error_to_py(py, e))?;
        Ok(Self {
            inner: cat,
            #[cfg(feature = "ducklake")]
            ducklake: None,
            #[cfg(feature = "ducklake")]
            sql_actor: None,
        })
    }

    /// Open a DuckLake catalog backed by a dedicated Python SQL actor thread and `vertebra-storage`.
    #[cfg(feature = "ducklake")]
    #[staticmethod]
    #[pyo3(signature = (sql_bridge, dialect, data_path, storage_options=None, data_inlining_row_limit=0))]
    pub fn ducklake(
        py: Python<'_>,
        sql_bridge: Py<PyAny>,
        dialect: String,
        data_path: String,
        storage_options: Option<HashMap<String, String>>,
        data_inlining_row_limit: u64,
    ) -> PyResult<Self> {
        let parsed_dialect = parse_dialect(&dialect).map_err(|e| lake_error_to_py(py, e))?;
        let opts = storage_options.unwrap_or_default();
        let actor = Arc::new(PythonDuckLakeSqlBackend::spawn(
            py,
            parsed_dialect,
            sql_bridge,
        )?);
        let backend: Arc<dyn DuckLakeSqlBackend> =
            Arc::clone(&actor) as Arc<dyn DuckLakeSqlBackend>;
        let init_res = py.detach(move || {
            let store = open_storage_from_uri(&data_path, opts)?;
            let cfg = DuckLakeCatalogConfig {
                data_path,
                data_inlining_row_limit,
            };
            block_on_db(DuckLakeCatalog::new(backend, store, cfg)).map(Arc::new)
        });
        let cat = match init_res {
            Ok(c) => c,
            Err(err) => {
                actor.shutdown_sync(py);
                return Err(lake_error_to_py(py, err));
            }
        };
        Ok(Self {
            inner: Arc::clone(&cat) as Arc<dyn LakeCatalog>,
            ducklake: Some(cat),
            sql_actor: Some(actor),
        })
    }

    pub fn close(&self, py: Python<'_>) {
        #[cfg(feature = "ducklake")]
        if let Some(actor) = &self.sql_actor {
            actor.shutdown_sync(py);
        }
        #[cfg(not(feature = "ducklake"))]
        let _ = py;
    }

    #[pyo3(signature = (parent=None))]
    pub fn list_namespaces(
        &self,
        py: Python<'_>,
        parent: Option<Vec<String>>,
    ) -> PyResult<Vec<Vec<String>>> {
        let cat = Arc::clone(&self.inner);
        py.detach(move || block_on_db(async move { cat.list_namespaces(parent.as_deref()).await }))
            .map_err(|e| lake_error_to_py(py, e))
    }

    #[pyo3(signature = (namespace, properties=None))]
    pub fn create_namespace(
        &self,
        py: Python<'_>,
        namespace: Vec<String>,
        properties: Option<HashMap<String, String>>,
    ) -> PyResult<()> {
        let cat = Arc::clone(&self.inner);
        let props = properties.unwrap_or_default();
        py.detach(move || block_on_db(async move { cat.create_namespace(&namespace, props).await }))
            .map_err(|e| lake_error_to_py(py, e))
    }

    pub fn list_tables(
        &self,
        py: Python<'_>,
        namespace: Vec<String>,
    ) -> PyResult<Vec<(Vec<String>, String)>> {
        let cat = Arc::clone(&self.inner);
        let ids = py
            .detach(move || block_on_db(async move { cat.list_tables(&namespace).await }))
            .map_err(|e| lake_error_to_py(py, e))?;
        Ok(ids.into_iter().map(|i| (i.namespace, i.name)).collect())
    }

    pub fn load_table(
        &self,
        py: Python<'_>,
        namespace: Vec<String>,
        name: String,
    ) -> PyResult<SyncLakeTable> {
        let id = parse_table_identifier(namespace, name)?;
        let cat = Arc::clone(&self.inner);
        let table = py
            .detach(move || block_on_db(async move { cat.load_table(&id).await }))
            .map_err(|e| lake_error_to_py(py, e))?;
        Ok(SyncLakeTable { inner: table })
    }

    #[pyo3(signature = (namespace, name, columns, partition_fields=None, properties=None))]
    pub fn create_table(
        &self,
        py: Python<'_>,
        namespace: Vec<String>,
        name: String,
        columns: Vec<(String, String, bool)>,
        partition_fields: Option<Vec<(i32, i32, String, String)>>,
        properties: Option<HashMap<String, String>>,
    ) -> PyResult<SyncLakeTable> {
        let id = parse_table_identifier(namespace, name)?;
        let schema = parse_schema_from_tuples(columns).map_err(|e| lake_error_to_py(py, e))?;
        let spec = parse_partition_spec(partition_fields).map_err(|e| lake_error_to_py(py, e))?;
        let props = properties.unwrap_or_default();
        let cat = Arc::clone(&self.inner);
        let table = py
            .detach(move || {
                block_on_db(async move { cat.create_table(&id, schema, spec, props).await })
            })
            .map_err(|e| lake_error_to_py(py, e))?;
        Ok(SyncLakeTable { inner: table })
    }

    pub fn drop_table(&self, py: Python<'_>, namespace: Vec<String>, name: String) -> PyResult<()> {
        let id = parse_table_identifier(namespace, name)?;
        let cat = Arc::clone(&self.inner);
        py.detach(move || block_on_db(async move { cat.drop_table(&id).await }))
            .map_err(|e| lake_error_to_py(py, e))
    }
}

#[cfg(feature = "ducklake")]
struct DeferredDuckLakeCatalog {
    backend: Arc<PythonDuckLakeSqlBackend>,
    store: Arc<ObjectStoreEngine>,
    config: DuckLakeCatalogConfig,
    initialized: OnceCell<Arc<DuckLakeCatalog>>,
}

#[cfg(feature = "ducklake")]
impl DeferredDuckLakeCatalog {
    async fn get_or_init(&self) -> Result<Arc<dyn LakeCatalog>, LakeError> {
        let cat = self
            .initialized
            .get_or_try_init(|| async {
                let backend: Arc<dyn DuckLakeSqlBackend> =
                    Arc::clone(&self.backend) as Arc<dyn DuckLakeSqlBackend>;
                DuckLakeCatalog::new(backend, Arc::clone(&self.store), self.config.clone())
                    .await
                    .map(Arc::new)
            })
            .await?;
        Ok(Arc::clone(cat) as Arc<dyn LakeCatalog>)
    }
}

#[derive(Clone)]
enum AsyncCatalogBacking {
    Ready(Arc<dyn LakeCatalog>),
    #[cfg(feature = "ducklake")]
    DeferredDuckLake(Arc<DeferredDuckLakeCatalog>),
}

impl AsyncCatalogBacking {
    async fn resolve(&self) -> Result<Arc<dyn LakeCatalog>, LakeError> {
        match self {
            Self::Ready(cat) => Ok(Arc::clone(cat)),
            #[cfg(feature = "ducklake")]
            Self::DeferredDuckLake(deferred) => deferred.get_or_init().await,
        }
    }

    fn shutdown_sync(&self, py: Python<'_>) {
        #[cfg(feature = "ducklake")]
        if let Self::DeferredDuckLake(deferred) = self {
            deferred.backend.shutdown_sync(py);
        }
        #[cfg(not(feature = "ducklake"))]
        let _ = py;
    }
}

/// Asynchronous frozen handle to an Iceberg or DuckLake catalog.
#[cfg_attr(
    not(Py_GIL_DISABLED),
    pyclass(
        module = "vertebra.db.lake._native",
        frozen,
        immutable_type,
        freelist = 128
    )
)]
#[cfg_attr(
    Py_GIL_DISABLED,
    pyclass(module = "vertebra.db.lake._native", frozen, immutable_type)
)]
pub struct AsyncLakeCatalog {
    backing: AsyncCatalogBacking,
}

#[pymethods]
impl AsyncLakeCatalog {
    #[cfg(feature = "iceberg")]
    #[staticmethod]
    #[pyo3(signature = (warehouse_uri, storage_options=None))]
    pub fn iceberg_storage(
        py: Python<'_>,
        warehouse_uri: String,
        storage_options: Option<HashMap<String, String>>,
    ) -> PyResult<Self> {
        let sync = SyncLakeCatalog::iceberg_storage(py, warehouse_uri, storage_options)?;
        Ok(Self {
            backing: AsyncCatalogBacking::Ready(sync.inner),
        })
    }

    #[cfg(feature = "iceberg")]
    #[staticmethod]
    #[pyo3(signature = (
        uri,
        warehouse=None,
        prefix=None,
        bearer_token=None,
        oauth2_client_id=None,
        oauth2_client_secret=None,
        oauth2_scope=None,
        oauth2_token_url=None,
        sigv4_service=None,
        sigv4_region=None,
        sigv4_access_key_id=None,
        sigv4_secret_access_key=None,
        sigv4_session_token=None,
        storage_options=None,
        headers=None,
        timeout_secs=None
    ))]
    pub fn iceberg_rest(
        py: Python<'_>,
        uri: String,
        warehouse: Option<String>,
        prefix: Option<String>,
        bearer_token: Option<String>,
        oauth2_client_id: Option<String>,
        oauth2_client_secret: Option<String>,
        oauth2_scope: Option<String>,
        oauth2_token_url: Option<String>,
        sigv4_service: Option<String>,
        sigv4_region: Option<String>,
        sigv4_access_key_id: Option<String>,
        sigv4_secret_access_key: Option<String>,
        sigv4_session_token: Option<String>,
        storage_options: Option<HashMap<String, String>>,
        headers: Option<HashMap<String, String>>,
        timeout_secs: Option<u64>,
    ) -> PyResult<Self> {
        let sync = SyncLakeCatalog::iceberg_rest(
            py,
            uri,
            warehouse,
            prefix,
            bearer_token,
            oauth2_client_id,
            oauth2_client_secret,
            oauth2_scope,
            oauth2_token_url,
            sigv4_service,
            sigv4_region,
            sigv4_access_key_id,
            sigv4_secret_access_key,
            sigv4_session_token,
            storage_options,
            headers,
            timeout_secs,
        )?;
        Ok(Self {
            backing: AsyncCatalogBacking::Ready(sync.inner),
        })
    }

    #[cfg(feature = "ducklake")]
    #[staticmethod]
    #[pyo3(signature = (sql_bridge, dialect, data_path, storage_options=None, data_inlining_row_limit=0))]
    pub fn ducklake(
        py: Python<'_>,
        sql_bridge: Py<PyAny>,
        dialect: String,
        data_path: String,
        storage_options: Option<HashMap<String, String>>,
        data_inlining_row_limit: u64,
    ) -> PyResult<Self> {
        let parsed_dialect = parse_dialect(&dialect).map_err(|e| lake_error_to_py(py, e))?;
        let opts = storage_options.unwrap_or_default();
        let data_path_for_store = data_path.clone();
        let store = py
            .detach(move || open_storage_from_uri(&data_path_for_store, opts))
            .map_err(|e| lake_error_to_py(py, e))?;
        let actor = Arc::new(PythonDuckLakeSqlBackend::spawn(
            py,
            parsed_dialect,
            sql_bridge,
        )?);
        let deferred = Arc::new(DeferredDuckLakeCatalog {
            backend: actor,
            store,
            config: DuckLakeCatalogConfig {
                data_path,
                data_inlining_row_limit,
            },
            initialized: OnceCell::new(),
        });
        Ok(Self {
            backing: AsyncCatalogBacking::DeferredDuckLake(deferred),
        })
    }

    pub fn close(&self, py: Python<'_>) {
        self.backing.shutdown_sync(py);
    }

    #[pyo3(signature = (parent=None))]
    pub fn list_namespaces(
        &self,
        py: Python<'_>,
        parent: Option<Vec<String>>,
    ) -> PyResult<TaskAwaitable> {
        let backing = self.backing.clone();
        spawn_rust_db_task_with_attr(
            py,
            async move {
                let cat = backing.resolve().await?;
                cat.list_namespaces(parent.as_deref()).await
            },
            |py, ns| ns.into_pyobject(py).map(|b| b.into_any().unbind()),
            lake_error_to_py,
            LAKE_DRAINER_ATTR,
        )
    }

    #[pyo3(signature = (namespace, properties=None))]
    pub fn create_namespace(
        &self,
        py: Python<'_>,
        namespace: Vec<String>,
        properties: Option<HashMap<String, String>>,
    ) -> PyResult<TaskAwaitable> {
        let backing = self.backing.clone();
        let props = properties.unwrap_or_default();
        spawn_rust_db_task_with_attr(
            py,
            async move {
                let cat = backing.resolve().await?;
                cat.create_namespace(&namespace, props).await
            },
            |py, ()| Ok(py.None()),
            lake_error_to_py,
            LAKE_DRAINER_ATTR,
        )
    }

    pub fn list_tables(&self, py: Python<'_>, namespace: Vec<String>) -> PyResult<TaskAwaitable> {
        let backing = self.backing.clone();
        spawn_rust_db_task_with_attr(
            py,
            async move {
                let cat = backing.resolve().await?;
                cat.list_tables(&namespace).await
            },
            |py, ids| {
                let pairs: Vec<(Vec<String>, String)> =
                    ids.into_iter().map(|i| (i.namespace, i.name)).collect();
                pairs.into_pyobject(py).map(|b| b.into_any().unbind())
            },
            lake_error_to_py,
            LAKE_DRAINER_ATTR,
        )
    }

    pub fn load_table(
        &self,
        py: Python<'_>,
        namespace: Vec<String>,
        name: String,
    ) -> PyResult<TaskAwaitable> {
        let id = parse_table_identifier(namespace, name)?;
        let backing = self.backing.clone();
        spawn_rust_db_task_with_attr(
            py,
            async move {
                let cat = backing.resolve().await?;
                cat.load_table(&id).await
            },
            |py, table| Py::new(py, AsyncLakeTable { inner: table }).map(Py::into_any),
            lake_error_to_py,
            LAKE_DRAINER_ATTR,
        )
    }

    #[pyo3(signature = (namespace, name, columns, partition_fields=None, properties=None))]
    pub fn create_table(
        &self,
        py: Python<'_>,
        namespace: Vec<String>,
        name: String,
        columns: Vec<(String, String, bool)>,
        partition_fields: Option<Vec<(i32, i32, String, String)>>,
        properties: Option<HashMap<String, String>>,
    ) -> PyResult<TaskAwaitable> {
        let id = parse_table_identifier(namespace, name)?;
        let schema = parse_schema_from_tuples(columns).map_err(|e| lake_error_to_py(py, e))?;
        let spec = parse_partition_spec(partition_fields).map_err(|e| lake_error_to_py(py, e))?;
        let props = properties.unwrap_or_default();
        let backing = self.backing.clone();
        spawn_rust_db_task_with_attr(
            py,
            async move {
                let cat = backing.resolve().await?;
                cat.create_table(&id, schema, spec, props).await
            },
            |py, table| Py::new(py, AsyncLakeTable { inner: table }).map(Py::into_any),
            lake_error_to_py,
            LAKE_DRAINER_ATTR,
        )
    }

    pub fn drop_table(
        &self,
        py: Python<'_>,
        namespace: Vec<String>,
        name: String,
    ) -> PyResult<TaskAwaitable> {
        let id = parse_table_identifier(namespace, name)?;
        let backing = self.backing.clone();
        spawn_rust_db_task_with_attr(
            py,
            async move {
                let cat = backing.resolve().await?;
                cat.drop_table(&id).await
            },
            |py, ()| Ok(py.None()),
            lake_error_to_py,
            LAKE_DRAINER_ATTR,
        )
    }
}

/// Synchronous frozen handle to an Apache Iceberg or DuckLake table.
#[cfg_attr(
    not(Py_GIL_DISABLED),
    pyclass(
        module = "vertebra.db.lake._native",
        frozen,
        immutable_type,
        freelist = 128
    )
)]
#[cfg_attr(
    Py_GIL_DISABLED,
    pyclass(module = "vertebra.db.lake._native", frozen, immutable_type)
)]
pub struct SyncLakeTable {
    inner: Arc<dyn LakeTable>,
}

#[pymethods]
impl SyncLakeTable {
    #[getter]
    pub fn namespace(&self) -> Vec<String> {
        self.inner.identifier().namespace.clone()
    }

    #[getter]
    pub fn name(&self) -> String {
        self.inner.identifier().name.clone()
    }

    #[getter]
    pub fn columns(&self) -> Vec<String> {
        self.inner
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect()
    }

    pub fn current_snapshot(&self) -> Option<LakeSnapshot> {
        self.inner
            .current_snapshot()
            .map(LakeSnapshot::from_snapshot)
    }

    pub fn snapshots(&self) -> Vec<LakeSnapshot> {
        self.inner
            .snapshots()
            .into_iter()
            .map(LakeSnapshot::from_snapshot)
            .collect()
    }

    #[pyo3(signature = (columns=None, filter_json=None, snapshot_id=None, as_of_timestamp_ms=None, batch_size=None, limit=None))]
    pub fn scan(
        &self,
        py: Python<'_>,
        columns: Option<Vec<String>>,
        filter_json: Option<String>,
        snapshot_id: Option<i64>,
        as_of_timestamp_ms: Option<i64>,
        batch_size: Option<usize>,
        limit: Option<usize>,
    ) -> PyResult<LakeArrowStream> {
        let table = Arc::clone(&self.inner);
        let stream = py
            .detach(move || {
                let builder = build_scan_builder(
                    table,
                    columns,
                    filter_json.as_deref(),
                    snapshot_id,
                    as_of_timestamp_ms,
                    batch_size,
                    limit,
                )?;
                block_on_db(builder.to_arrow_stream())
            })
            .map_err(|e| lake_error_to_py(py, e))?;
        Ok(LakeArrowStream::new(stream))
    }

    #[pyo3(signature = (data, compression=None, max_row_group_size=None))]
    pub fn append(
        &self,
        py: Python<'_>,
        data: &Bound<'_, PyAny>,
        compression: Option<String>,
        max_row_group_size: Option<usize>,
    ) -> PyResult<LakeSnapshot> {
        let write_opts = parse_write_options(compression.as_deref(), max_row_group_size)
            .map_err(|e| lake_error_to_py(py, e))?;
        let payload = extract_arrow_payload(py, data)?;
        let table = Arc::clone(&self.inner);
        let snap = py
            .detach(move || {
                let batches = payload_to_batches(payload)?;
                block_on_db(
                    async move { table.append_batches_with_options(batches, write_opts).await },
                )
            })
            .map_err(|e| lake_error_to_py(py, e))?;
        Ok(LakeSnapshot::from_snapshot(snap))
    }

    #[cfg(feature = "ducklake")]
    pub fn flush_inlined_data(&self, py: Python<'_>) -> PyResult<Option<LakeSnapshot>> {
        let table = Arc::clone(&self.inner);
        let res = py
            .detach(move || {
                let dl = table
                    .as_any()
                    .downcast_ref::<crate::ducklake::DuckLakeTable>()
                    .ok_or_else(|| {
                        LakeError::Unsupported(
                            "flush_inlined_data is only supported on DuckLake tables".to_string(),
                        )
                    })?;
                block_on_db(dl.flush_inlined_data())
            })
            .map_err(|e| lake_error_to_py(py, e))?;
        Ok(res.map(LakeSnapshot::from_snapshot))
    }
}

/// Asynchronous frozen handle to an Apache Iceberg or DuckLake table.
#[cfg_attr(
    not(Py_GIL_DISABLED),
    pyclass(
        module = "vertebra.db.lake._native",
        frozen,
        immutable_type,
        freelist = 128
    )
)]
#[cfg_attr(
    Py_GIL_DISABLED,
    pyclass(module = "vertebra.db.lake._native", frozen, immutable_type)
)]
pub struct AsyncLakeTable {
    inner: Arc<dyn LakeTable>,
}

#[pymethods]
impl AsyncLakeTable {
    #[getter]
    pub fn namespace(&self) -> Vec<String> {
        self.inner.identifier().namespace.clone()
    }

    #[getter]
    pub fn name(&self) -> String {
        self.inner.identifier().name.clone()
    }

    #[getter]
    pub fn columns(&self) -> Vec<String> {
        self.inner
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect()
    }

    pub fn current_snapshot(&self) -> Option<LakeSnapshot> {
        self.inner
            .current_snapshot()
            .map(LakeSnapshot::from_snapshot)
    }

    pub fn snapshots(&self) -> Vec<LakeSnapshot> {
        self.inner
            .snapshots()
            .into_iter()
            .map(LakeSnapshot::from_snapshot)
            .collect()
    }

    #[pyo3(signature = (columns=None, filter_json=None, snapshot_id=None, as_of_timestamp_ms=None, batch_size=None, limit=None))]
    pub fn scan(
        &self,
        py: Python<'_>,
        columns: Option<Vec<String>>,
        filter_json: Option<String>,
        snapshot_id: Option<i64>,
        as_of_timestamp_ms: Option<i64>,
        batch_size: Option<usize>,
        limit: Option<usize>,
    ) -> PyResult<TaskAwaitable> {
        let table = Arc::clone(&self.inner);
        spawn_rust_db_task_with_attr(
            py,
            async move {
                let builder = build_scan_builder(
                    table,
                    columns,
                    filter_json.as_deref(),
                    snapshot_id,
                    as_of_timestamp_ms,
                    batch_size,
                    limit,
                )?;
                builder.to_arrow_stream().await
            },
            |py, stream| Py::new(py, LakeArrowStream::new(stream)).map(Py::into_any),
            lake_error_to_py,
            LAKE_DRAINER_ATTR,
        )
    }

    #[pyo3(signature = (data, compression=None, max_row_group_size=None))]
    pub fn append(
        &self,
        py: Python<'_>,
        data: &Bound<'_, PyAny>,
        compression: Option<String>,
        max_row_group_size: Option<usize>,
    ) -> PyResult<TaskAwaitable> {
        let write_opts = parse_write_options(compression.as_deref(), max_row_group_size)
            .map_err(|e| lake_error_to_py(py, e))?;
        let payload = extract_arrow_payload(py, data)?;
        let table = Arc::clone(&self.inner);
        spawn_rust_db_task_with_attr(
            py,
            async move {
                let batches = tokio::task::spawn_blocking(move || payload_to_batches(payload))
                    .await
                    .map_err(|e| LakeError::Arrow(format!("Arrow decode task failed: {e}")))??;
                table.append_batches_with_options(batches, write_opts).await
            },
            |py, snap| Py::new(py, LakeSnapshot::from_snapshot(snap)).map(Py::into_any),
            lake_error_to_py,
            LAKE_DRAINER_ATTR,
        )
    }

    #[cfg(feature = "ducklake")]
    pub fn flush_inlined_data(&self, py: Python<'_>) -> PyResult<TaskAwaitable> {
        let table = Arc::clone(&self.inner);
        spawn_rust_db_task_with_attr(
            py,
            async move {
                match table
                    .as_any()
                    .downcast_ref::<crate::ducklake::DuckLakeTable>()
                {
                    Some(dl) => dl.flush_inlined_data().await,
                    None => Err(LakeError::Unsupported(
                        "flush_inlined_data is only supported on DuckLake tables".to_string(),
                    )),
                }
            },
            |py, snap_opt| match snap_opt {
                Some(snap) => Py::new(py, LakeSnapshot::from_snapshot(snap)).map(Py::into_any),
                None => Ok(py.None()),
            },
            lake_error_to_py,
            LAKE_DRAINER_ATTR,
        )
    }
}

#[cfg(feature = "iceberg")]
fn resolve_rest_auth(
    bearer_token: Option<String>,
    oauth2_client_id: Option<String>,
    oauth2_client_secret: Option<String>,
    oauth2_scope: Option<String>,
    oauth2_token_url: Option<String>,
    sigv4_service: Option<String>,
    sigv4_region: Option<String>,
    sigv4_access_key_id: Option<String>,
    sigv4_secret_access_key: Option<String>,
    sigv4_session_token: Option<String>,
) -> Result<IcebergRestAuth, LakeError> {
    let has_bearer = bearer_token.is_some();
    if let Some(tok) = &bearer_token
        && tok.trim().is_empty()
    {
        return Err(LakeError::InvalidInput(
            "bearer_token must not be empty".to_string(),
        ));
    }

    let has_oauth2_id = oauth2_client_id.is_some();
    let has_oauth2_sec = oauth2_client_secret.is_some();
    if has_oauth2_id != has_oauth2_sec {
        return Err(LakeError::InvalidInput(
            "oauth2_client_id and oauth2_client_secret must both be set together".to_string(),
        ));
    }
    let has_oauth2 = has_oauth2_id && has_oauth2_sec;
    if !has_oauth2 && (oauth2_scope.is_some() || oauth2_token_url.is_some()) {
        return Err(LakeError::InvalidInput(
            "oauth2_scope and oauth2_token_url require oauth2_client_id and oauth2_client_secret"
                .to_string(),
        ));
    }

    let sigv4_present = [
        sigv4_service.is_some(),
        sigv4_region.is_some(),
        sigv4_access_key_id.is_some(),
        sigv4_secret_access_key.is_some(),
    ];
    let has_sigv4 = sigv4_present.iter().all(|&b| b);
    if !has_sigv4 && (sigv4_present.iter().any(|&b| b) || sigv4_session_token.is_some()) {
        return Err(LakeError::InvalidInput(
            "sigv4_service, sigv4_region, sigv4_access_key_id, and sigv4_secret_access_key must all be provided together"
                .to_string(),
        ));
    }

    let active_modes = usize::from(has_bearer) + usize::from(has_oauth2) + usize::from(has_sigv4);
    if active_modes > 1 {
        return Err(LakeError::InvalidInput(
            "configure at most one Iceberg REST authentication mode (bearer, oauth2, or sigv4)"
                .to_string(),
        ));
    }

    if let Some(tok) = bearer_token {
        return Ok(IcebergRestAuth::Bearer(tok));
    }
    if let (Some(cid), Some(csec)) = (oauth2_client_id, oauth2_client_secret) {
        return Ok(IcebergRestAuth::OAuth2ClientCredentials {
            client_id: cid,
            client_secret: csec,
            scope: oauth2_scope,
            token_url: oauth2_token_url,
        });
    }
    if let (Some(service), Some(region), Some(ak), Some(sk)) = (
        sigv4_service,
        sigv4_region,
        sigv4_access_key_id,
        sigv4_secret_access_key,
    ) {
        return Ok(IcebergRestAuth::SigV4(AwsSigV4HeaderConfig {
            service,
            region,
            access_key_id: ak,
            secret_access_key: sk,
            session_token: sigv4_session_token,
        }));
    }
    Ok(IcebergRestAuth::None)
}

#[cfg(all(feature = "iceberg", feature = "ducklake"))]
fn projection_result_to_py(py: Python<'_>, res: ProjectionResult) -> PyResult<Py<PyAny>> {
    let dict = PyDict::new(py);
    dict.set_item(
        "snapshot",
        Py::new(py, LakeSnapshot::from_snapshot(res.target_snapshot))?,
    )?;
    dict.set_item("referenced_data_files", res.referenced_data_files)?;
    dict.set_item("referenced_delete_files", res.referenced_delete_files)?;
    dict.set_item("bytes_copied", res.bytes_copied)?;
    Ok(dict.into_any().unbind())
}

#[cfg(all(feature = "iceberg", feature = "ducklake"))]
#[pyfunction]
#[pyo3(signature = (iceberg_table, ducklake_catalog, target_namespace, target_name, snapshot_id=None))]
pub fn project_iceberg_to_ducklake(
    py: Python<'_>,
    iceberg_table: &SyncLakeTable,
    ducklake_catalog: &SyncLakeCatalog,
    target_namespace: Vec<String>,
    target_name: String,
    snapshot_id: Option<i64>,
) -> PyResult<Py<PyAny>> {
    let target = parse_table_identifier(target_namespace, target_name)?;
    let table_arc = Arc::clone(&iceberg_table.inner);
    let dl_cat = ducklake_catalog
        .ducklake
        .as_ref()
        .map(Arc::clone)
        .ok_or_else(|| PyValueError::new_err("target catalog is not a DuckLake catalog"))?;
    let result = py
        .detach(move || {
            let ib = table_arc
                .as_any()
                .downcast_ref::<IcebergTable>()
                .ok_or_else(|| {
                    LakeError::InvalidInput("source table is not an Iceberg table".to_string())
                })?;
            block_on_db(rs_project_iceberg_to_ducklake(
                ib,
                &dl_cat,
                &target,
                snapshot_id,
            ))
        })
        .map_err(|e| lake_error_to_py(py, e))?;
    projection_result_to_py(py, result)
}

#[cfg(all(feature = "iceberg", feature = "ducklake"))]
#[pyfunction]
#[pyo3(signature = (ducklake_table, iceberg_catalog, target_namespace, target_name, snapshot_id=None, flush_inlined=false))]
pub fn project_ducklake_to_iceberg(
    py: Python<'_>,
    ducklake_table: &SyncLakeTable,
    iceberg_catalog: &SyncLakeCatalog,
    target_namespace: Vec<String>,
    target_name: String,
    snapshot_id: Option<i64>,
    flush_inlined: bool,
) -> PyResult<Py<PyAny>> {
    if iceberg_catalog.ducklake.is_some() {
        return Err(PyValueError::new_err(
            "target catalog is not an Iceberg catalog",
        ));
    }
    let target = parse_table_identifier(target_namespace, target_name)?;
    let table_arc = Arc::clone(&ducklake_table.inner);
    let ib_cat = iceberg_catalog.catalog_arc();
    let result = py
        .detach(move || {
            let dl = table_arc
                .as_any()
                .downcast_ref::<crate::ducklake::DuckLakeTable>()
                .ok_or_else(|| {
                    LakeError::InvalidInput("source table is not a DuckLake table".to_string())
                })?;
            block_on_db(rs_project_ducklake_to_iceberg(
                dl,
                ib_cat.as_ref(),
                &target,
                snapshot_id,
                flush_inlined,
            ))
        })
        .map_err(|e| lake_error_to_py(py, e))?;
    projection_result_to_py(py, result)
}

/// Free-threaded PyO3 extension module (`vertebra.db.lake._native`, `gil_used = false`).
#[pymodule(name = "_native", gil_used = false)]
pub fn _lake(m: &Bound<'_, PyModule>) -> PyResult<()> {
    configure_runtime(RuntimeConfig {
        label: "lake",
        default_workers: None,
        max_blocking_threads: None,
    });
    m.add("__version__", env!("CARGO_PKG_VERSION"))?;
    m.add("FREE_THREADED", FREE_THREADED)?;
    m.add("GIL_USED", false)?;
    m.add_class::<SyncLakeCatalog>()?;
    m.add_class::<AsyncLakeCatalog>()?;
    m.add_class::<SyncLakeTable>()?;
    m.add_class::<AsyncLakeTable>()?;
    m.add_class::<LakeSnapshot>()?;
    m.add_class::<LakeArrowStream>()?;
    let mut exports = vec![
        "AsyncLakeCatalog",
        "AsyncLakeTable",
        "FREE_THREADED",
        "GIL_USED",
        "LakeArrowStream",
        "LakeSnapshot",
        "SyncLakeCatalog",
        "SyncLakeTable",
        "__version__",
    ];
    #[cfg(all(feature = "iceberg", feature = "ducklake"))]
    {
        m.add_function(wrap_pyfunction!(project_iceberg_to_ducklake, m)?)?;
        m.add_function(wrap_pyfunction!(project_ducklake_to_iceberg, m)?)?;
        exports.push("project_ducklake_to_iceberg");
        exports.push("project_iceberg_to_ducklake");
    }
    exports.sort_unstable();
    m.add("__all__", exports)?;
    Ok(())
}
