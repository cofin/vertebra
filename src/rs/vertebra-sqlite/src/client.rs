//! PyO3 client bindings for `SyncSQLiteClient` and `AsyncSQLiteClient`.

use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};

use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyDict, PyList, PySequence, PyString, PyTuple};
use vertebra_db::arrow_ffi::{ArrowFfiInput, try_extract_arrow_ffi};
use vertebra_db::arrow_shm::write_shm_arrow_region_unregistered;
use vertebra_db::py_async::{
    TaskAwaitable, construct_py_arrow_cursor, raw_status, spawn_rust_db_task_with_attr_and_cancel,
    vec_to_raw_response,
};
use vertebra_db::py_broker::next_shm_name;
use vertebra_db::py_bytes::{copy_bytes_like, copy_contiguous_buffer};
use vertebra_db::wire_encode::{RowWireEncoder, WireOutputFormat, encode_rows};

use crate::arrow_bridge::{ArrowResultPayload, decode_arrow_ipc_or_vtbarrow};
use crate::config::{SqliteClientConfig, SqliteSynchronous};
use crate::cursor::{AsyncSQLiteCursor, SyncSQLiteCursor, rows_to_py_list};
use crate::errors::SqliteClientError;
use crate::value::{BoundParams, SqliteRowsWireEncoder, StatementOutcome};
use crate::worker::SqlitePool;

pub(crate) const SQLITE_COMPLETION_DRAINER_ATTR: &str = "_vertebra_sqlite_completion_drainer";

fn extract_sqlite_arrow_input(
    py: Python<'_>,
    source: &Bound<'_, PyAny>,
) -> Result<ArrowFfiInput, SqliteClientError> {
    if let Some(ffi_input) =
        try_extract_arrow_ffi(py, source).map_err(|e| SqliteClientError::data(e.to_string()))?
    {
        return Ok(ffi_input);
    }
    if let Some(bytes) = copy_bytes_like(source) {
        return decode_arrow_ipc_or_vtbarrow(&bytes);
    }
    if source.hasattr("read_bytes").unwrap_or(false) {
        let raw: Vec<u8> = source
            .call_method0("read_bytes")
            .and_then(|b| b.extract::<Vec<u8>>())
            .map_err(|e: PyErr| SqliteClientError::data(e.to_string()))?;
        return decode_arrow_ipc_or_vtbarrow(&raw);
    }
    if let Some(bytes) =
        copy_contiguous_buffer(source).map_err(|e| SqliteClientError::data(e.to_string()))?
    {
        return decode_arrow_ipc_or_vtbarrow(&bytes);
    }
    Err(SqliteClientError::programming(
        "SQLite load_from_arrow source must implement __arrow_c_stream__ / __arrow_c_array__, be a PyCapsule, or provide Arrow IPC / VTBARROW bytes",
    ))
}

fn parse_config(
    path: &str,
    wal_mode: bool,
    synchronous: &str,
    mmap_size: u64,
    busy_timeout_ms: u32,
    max_readers: usize,
    foreign_keys: bool,
    enable_jsonb: bool,
) -> Result<SqliteClientConfig, SqliteClientError> {
    let sync_parsed: SqliteSynchronous = synchronous.parse()?;
    Ok(SqliteClientConfig {
        path: path.to_string(),
        wal_mode,
        synchronous: sync_parsed,
        mmap_size,
        busy_timeout_ms,
        max_readers,
        foreign_keys,
        enable_jsonb,
    })
}

fn extract_operations(
    operations: &Bound<'_, PyAny>,
) -> Result<Vec<(bool, String, BoundParams)>, SqliteClientError> {
    let seq = operations.clone().cast_into::<PySequence>().map_err(|_| {
        SqliteClientError::InvalidInput("operations must be a sequence of tuples".to_string())
    })?;
    let len = seq.len().map_err(|e| {
        SqliteClientError::InvalidInput(format!("failed to get operations len: {e}"))
    })?;
    let mut out = Vec::with_capacity(len);
    for i in 0..len {
        let item = seq.get_item(i).map_err(|e| {
            SqliteClientError::InvalidInput(format!("failed to get operation {i}: {e}"))
        })?;
        let tuple = item.cast_into::<PyTuple>().map_err(|_| {
            SqliteClientError::InvalidInput(format!("operation {i} must be a tuple"))
        })?;
        if tuple.len() != 3 {
            return Err(SqliteClientError::InvalidInput(format!(
                "operation {i} must be a 3-tuple (is_query, sql, params)"
            )));
        }
        let is_query: bool = tuple
            .get_item(0)
            .and_then(|v| v.extract())
            .map_err(|e| SqliteClientError::InvalidInput(format!("operation {i} is_query: {e}")))?;
        let sql: String = tuple
            .get_item(1)
            .and_then(|v| v.extract())
            .map_err(|e| SqliteClientError::InvalidInput(format!("operation {i} sql: {e}")))?;
        let params_obj = tuple.get_item(2).ok();
        let params = BoundParams::from_py(params_obj.as_ref())?;
        out.push((is_query, sql, params));
    }
    Ok(out)
}

pub(crate) fn extract_params_sequence(
    params_seq: &Bound<'_, PyAny>,
) -> Result<Vec<BoundParams>, SqliteClientError> {
    let seq = params_seq.clone().cast_into::<PySequence>().map_err(|_| {
        SqliteClientError::InvalidInput("params_seq must be a sequence".to_string())
    })?;
    let len = seq.len().map_err(|e| {
        SqliteClientError::InvalidInput(format!("failed to get params_seq len: {e}"))
    })?;
    let mut out = Vec::with_capacity(len);
    for i in 0..len {
        let item = seq.get_item(i).map_err(|e| {
            SqliteClientError::InvalidInput(format!("failed to get param item {i}: {e}"))
        })?;
        out.push(BoundParams::from_py(Some(&item))?);
    }
    Ok(out)
}

fn arrow_payload_to_py_cursor(py: Python<'_>, payload: ArrowResultPayload) -> PyResult<Py<PyAny>> {
    match payload {
        ArrowResultPayload::Shm {
            shm_name,
            byte_len,
            row_count,
            region,
        } => construct_py_arrow_cursor(py, &shm_name, byte_len, row_count, region),
        ArrowResultPayload::Inline {
            ipc_bytes,
            row_count,
            ..
        } => {
            let shm_name = next_shm_name("/vtb_sqlite_inline", '_');
            let (name, len, region) = write_shm_arrow_region_unregistered(&shm_name, &ipc_bytes)
                .map_err(SqliteClientError::ShmArrow)
                .map_err(|e| e.into_py_err(py))?;
            construct_py_arrow_cursor(py, &name, len, row_count, region)
        }
    }
}

fn names_to_py_tuple<'py>(py: Python<'py>, columns: &[String]) -> PyResult<Bound<'py, PyTuple>> {
    PyTuple::new(
        py,
        columns
            .iter()
            .map(|name| PyString::intern(py, name.as_str())),
    )
}

fn raw_json_mode(mode: &str) -> PyResult<bool> {
    match mode {
        "decode" => Ok(false),
        "raw" => Ok(true),
        _ => Err(PyValueError::new_err(
            "json_decode_mode must be 'decode' or 'raw'",
        )),
    }
}

fn outcome_to_rows<'py>(
    py: Python<'py>,
    result: SqliteRowsWireEncoder,
) -> PyResult<(Bound<'py, PyList>, Bound<'py, PyTuple>)> {
    let names = names_to_py_tuple(py, result.column_names())?;
    let rows = if result.json_columns.is_empty() {
        rows_to_py_list(py, result.outcome.rows)?
    } else {
        result.to_raw_rows(py)?
    };
    Ok((rows, names))
}

/// Project the result after releasing the SQLite connection, while Python is detached.
fn query_projected<T>(
    pool: &SqlitePool,
    op_id: u64,
    sql: &str,
    params: BoundParams,
    track_json: bool,
    project: impl FnOnce(SqliteRowsWireEncoder) -> T,
) -> Result<(i64, T), SqliteClientError> {
    let mut json_columns = Vec::new();
    let outcome =
        pool.run_with_json_columns(op_id, sql, params, track_json.then_some(&mut json_columns))?;
    let rowid = outcome.lastrowid.unwrap_or(0);
    Ok((
        rowid,
        project(SqliteRowsWireEncoder {
            outcome,
            json_columns,
        }),
    ))
}

#[derive(Clone, Copy)]
enum WireQuery {
    Rows(WireOutputFormat),
    JsonValue,
}

impl WireQuery {
    fn encode(self, rows: SqliteRowsWireEncoder) -> Result<Option<Vec<u8>>, String> {
        match self {
            Self::Rows(format) => encode_rows(&rows, format).map(Some),
            Self::JsonValue => rows.into_raw_json_value(),
        }
    }

    fn response(
        self,
        py: Python<'_>,
        encoded: Result<Option<Vec<u8>>, String>,
        status: u16,
    ) -> PyResult<Py<PyAny>> {
        let Some(data) = encoded.map_err(PyValueError::new_err)? else {
            return Ok(py.None());
        };
        let format = match self {
            Self::Rows(format) => format,
            Self::JsonValue => WireOutputFormat::JsonBytes,
        };
        Ok(vec_to_raw_response(py, data, format, status)?.unbind())
    }
}

fn outcome_to_dicts<'py>(
    py: Python<'py>,
    outcome: StatementOutcome,
) -> PyResult<Bound<'py, PyList>> {
    let Some(columns) = outcome.columns else {
        return Ok(PyList::empty(py));
    };
    let keys = names_to_py_tuple(py, &columns)?;
    let mut dicts = Vec::with_capacity(outcome.rows.len());
    for row in outcome.rows {
        let dict = PyDict::new(py);
        for (key, value) in keys.iter_borrowed().zip(row) {
            dict.set_item(key, value.into_py(py))?;
        }
        dicts.push(dict);
    }
    PyList::new(py, dicts)
}

fn outcome_to_value(
    py: Python<'_>,
    outcome: StatementOutcome,
) -> Result<Py<PyAny>, SqliteClientError> {
    if outcome.columns.is_none() {
        return Err(SqliteClientError::NotFound(
            "Query returned no rows".to_string(),
        ));
    }
    let Some(first_row) = outcome.rows.into_iter().next() else {
        return Err(SqliteClientError::NotFound(
            "Query returned no rows".to_string(),
        ));
    };
    Ok(first_row
        .into_iter()
        .next()
        .map_or_else(|| py.None(), |value| value.into_py(py)))
}

const fn outcome_to_dml(outcome: &StatementOutcome) -> (i64, Option<i64>) {
    let changes = if outcome.rowcount < 0 {
        0
    } else {
        outcome.rowcount
    };
    (changes, outcome.lastrowid)
}

/// Synchronous native SQLite 3.45+ client bridged via dedicated worker threads.
#[pyclass(name = "SyncSQLiteClient", frozen, immutable_type, weakref)]
pub struct SyncSQLiteClient {
    pool: Arc<SqlitePool>,
    last_statement_rowid: AtomicI64,
}

impl SyncSQLiteClient {
    fn run_once(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<StatementOutcome> {
        self.run_projected(py, sql, params, false, |rows| rows.outcome)
    }

    fn run_projected<T: Send>(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        track_json: bool,
        project: impl FnOnce(SqliteRowsWireEncoder) -> T + Send,
    ) -> PyResult<T> {
        let bound = BoundParams::from_py(params).map_err(|e| e.into_py_err(py))?;
        let pool = &self.pool;
        let (rowid, value) = py
            .detach(|| query_projected(pool, pool.next_op_id(), sql, bound, track_json, project))
            .map_err(|e| e.into_py_err(py))?;
        self.last_statement_rowid.store(rowid, Ordering::Release);
        Ok(value)
    }

    fn fetch_response(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        status: i64,
        query: WireQuery,
    ) -> PyResult<Py<PyAny>> {
        let status = raw_status(status)?;
        let encoded = self.run_projected(
            py,
            sql,
            params,
            matches!(query, WireQuery::Rows(_)),
            |rows| query.encode(rows),
        )?;
        query.response(py, encoded, status)
    }
}

#[pymethods]
impl SyncSQLiteClient {
    #[new]
    #[pyo3(signature = (
        path = ":memory:",
        *,
        wal_mode = true,
        synchronous = "NORMAL",
        mmap_size = 268435456,
        busy_timeout_ms = 5000,
        max_readers = 8,
        foreign_keys = true,
        enable_jsonb = true
    ))]
    pub fn new(
        py: Python<'_>,
        path: &str,
        wal_mode: bool,
        synchronous: &str,
        mmap_size: u64,
        busy_timeout_ms: u32,
        max_readers: usize,
        foreign_keys: bool,
        enable_jsonb: bool,
    ) -> PyResult<Self> {
        let config = parse_config(
            path,
            wal_mode,
            synchronous,
            mmap_size,
            busy_timeout_ms,
            max_readers,
            foreign_keys,
            enable_jsonb,
        )
        .map_err(|e| e.into_py_err(py))?;

        let pool = py
            .detach(|| SqlitePool::open(config))
            .map_err(|e| e.into_py_err(py))?;
        Ok(Self {
            pool,
            last_statement_rowid: AtomicI64::new(0),
        })
    }

    #[getter]
    pub fn path(&self) -> String {
        self.pool.path().to_string()
    }

    #[getter]
    pub fn in_transaction(&self) -> bool {
        self.pool.in_transaction()
    }

    #[getter]
    pub fn closed(&self) -> bool {
        self.pool.is_closed()
    }

    #[getter]
    pub fn last_insert_rowid(&self) -> i64 {
        self.pool.last_insert_rowid()
    }

    #[getter]
    pub fn last_statement_rowid(&self) -> Option<i64> {
        match self.last_statement_rowid.load(Ordering::Acquire) {
            0 => None,
            rowid => Some(rowid),
        }
    }

    #[pyo3(signature = (sql, params = None))]
    pub fn execute(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<usize> {
        let bound = BoundParams::from_py(params).map_err(|e| e.into_py_err(py))?;
        let pool = Arc::clone(&self.pool);
        let sql_owned = sql.to_string();
        py.detach(move || pool.execute(sql_owned, bound))
            .map_err(|e| e.into_py_err(py))
    }

    pub fn execute_many(
        &self,
        py: Python<'_>,
        sql: &str,
        params_seq: &Bound<'_, PyAny>,
    ) -> PyResult<usize> {
        let seq = extract_params_sequence(params_seq).map_err(|e| e.into_py_err(py))?;
        let pool = Arc::clone(&self.pool);
        let sql_owned = sql.to_string();
        py.detach(move || pool.execute_many(sql_owned, seq))
            .map_err(|e| e.into_py_err(py))
    }

    pub fn execute_script(&self, py: Python<'_>, sql_script: &str) -> PyResult<()> {
        let pool = Arc::clone(&self.pool);
        let script_owned = sql_script.to_string();
        py.detach(move || pool.execute_script(script_owned))
            .map_err(|e| e.into_py_err(py))
    }

    #[pyo3(signature = (operations, *, use_savepoint = false))]
    pub fn execute_pipeline(
        &self,
        py: Python<'_>,
        operations: &Bound<'_, PyAny>,
        use_savepoint: bool,
    ) -> PyResult<Py<PyList>> {
        let ops = extract_operations(operations).map_err(|e| e.into_py_err(py))?;
        let pool = Arc::clone(&self.pool);
        let results = py
            .detach(move || pool.execute_pipeline(ops, use_savepoint))
            .map_err(|e| e.into_py_err(py))?;

        let py_list = PyList::empty(py);
        for item in results {
            py_list.append(item.into_py(py)?)?;
        }
        Ok(py_list.unbind())
    }

    #[pyo3(signature = (sql, params = None, *, batch_size = 8192))]
    pub fn select_to_arrow(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        batch_size: usize,
    ) -> PyResult<Py<PyAny>> {
        let bound = BoundParams::from_py(params).map_err(|e| e.into_py_err(py))?;
        let pool = Arc::clone(&self.pool);
        let sql_owned = sql.to_string();
        let payload = py
            .detach(move || pool.select_to_arrow(sql_owned, bound, batch_size))
            .map_err(|e| e.into_py_err(py))?;
        arrow_payload_to_py_cursor(py, payload)
    }

    #[pyo3(signature = (table_name, source, *, columns = None))]
    pub fn load_from_arrow(
        &self,
        py: Python<'_>,
        table_name: &str,
        source: &Bound<'_, PyAny>,
        columns: Option<Vec<String>>,
    ) -> PyResult<usize> {
        let input = extract_sqlite_arrow_input(py, source).map_err(|e| e.into_py_err(py))?;
        let pool = Arc::clone(&self.pool);
        let tbl_owned = table_name.to_string();
        py.detach(move || pool.load_from_arrow_input(tbl_owned, input, columns))
            .map_err(|e| e.into_py_err(py))
    }

    #[pyo3(signature = (target_path, *, pages_per_step = 256, sleep_ms = 0))]
    pub fn backup_to(
        &self,
        py: Python<'_>,
        target_path: &str,
        pages_per_step: i32,
        sleep_ms: u64,
    ) -> PyResult<()> {
        let pool = Arc::clone(&self.pool);
        let target_owned = target_path.to_string();
        py.detach(move || pool.backup_to(target_owned, pages_per_step, sleep_ms))
            .map_err(|e| e.into_py_err(py))
    }

    #[pyo3(signature = (source_path, *, pages_per_step = 256, sleep_ms = 0))]
    pub fn restore_from(
        &self,
        py: Python<'_>,
        source_path: &str,
        pages_per_step: i32,
        sleep_ms: u64,
    ) -> PyResult<()> {
        let pool = Arc::clone(&self.pool);
        let source_owned = source_path.to_string();
        py.detach(move || pool.restore_from(source_owned, pages_per_step, sleep_ms))
            .map_err(|e| e.into_py_err(py))
    }

    #[pyo3(signature = (mode = "IMMEDIATE"))]
    pub fn begin(&self, py: Python<'_>, mode: &str) -> PyResult<()> {
        let pool = Arc::clone(&self.pool);
        let mode_owned = mode.to_string();
        py.detach(move || pool.begin(mode_owned))
            .map_err(|e| e.into_py_err(py))
    }

    pub fn commit(&self, py: Python<'_>) -> PyResult<()> {
        let pool = Arc::clone(&self.pool);
        py.detach(move || pool.commit())
            .map_err(|e| e.into_py_err(py))
    }

    pub fn rollback(&self, py: Python<'_>) -> PyResult<()> {
        let pool = Arc::clone(&self.pool);
        py.detach(move || pool.rollback())
            .map_err(|e| e.into_py_err(py))
    }

    pub fn cancel(&self) -> PyResult<()> {
        self.pool.cancel();
        Ok(())
    }

    pub fn close(&self, py: Python<'_>) -> PyResult<()> {
        let pool = Arc::clone(&self.pool);
        py.detach(move || pool.close());
        Ok(())
    }

    pub fn to_async(&self) -> AsyncSQLiteClient {
        AsyncSQLiteClient {
            pool: Arc::clone(&self.pool),
            last_statement_rowid: Arc::new(AtomicI64::new(0)),
        }
    }

    #[pyo3(signature = (*, lazy_begin = false))]
    pub fn cursor(&self, lazy_begin: bool) -> SyncSQLiteCursor {
        SyncSQLiteCursor::new(Arc::clone(&self.pool), lazy_begin)
    }

    #[pyo3(signature = (sql, params = None, *, json_decode_mode="decode"), text_signature = "($self, sql, params=(), *, json_decode_mode='decode')")]
    pub fn fetch_rows<'py>(
        &self,
        py: Python<'py>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        json_decode_mode: &str,
    ) -> PyResult<(Bound<'py, PyList>, Bound<'py, PyTuple>)> {
        let raw = raw_json_mode(json_decode_mode)?;
        let rows = self.run_projected(py, sql, params, raw, std::convert::identity)?;
        outcome_to_rows(py, rows)
    }

    #[pyo3(signature = (sql, params, schema_type, *, json_decode_mode="decode"))]
    pub fn fetch_structs<'py>(
        &self,
        py: Python<'py>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        schema_type: &Bound<'py, PyAny>,
        json_decode_mode: &str,
    ) -> PyResult<Bound<'py, PyList>> {
        let raw = raw_json_mode(json_decode_mode)?;
        let rows = self.run_projected(py, sql, params, raw, std::convert::identity)?;
        rows.to_structs(py, schema_type)
    }

    #[pyo3(signature = (sql, params=None, *, status=200))]
    pub fn fetch_json_bytes<'py>(
        &self,
        py: Python<'py>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        status: i64,
    ) -> PyResult<Py<PyAny>> {
        self.fetch_response(
            py,
            sql,
            params,
            status,
            WireQuery::Rows(WireOutputFormat::JsonBytes),
        )
    }

    #[pyo3(signature = (sql, params=None, *, status=200))]
    pub fn fetch_msgpack_bytes<'py>(
        &self,
        py: Python<'py>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        status: i64,
    ) -> PyResult<Py<PyAny>> {
        self.fetch_response(
            py,
            sql,
            params,
            status,
            WireQuery::Rows(WireOutputFormat::MsgPackBytes),
        )
    }

    #[pyo3(signature = (sql, params=None, *, status=200))]
    pub fn fetch_raw_json_value<'py>(
        &self,
        py: Python<'py>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        status: i64,
    ) -> PyResult<Py<PyAny>> {
        self.fetch_response(py, sql, params, status, WireQuery::JsonValue)
    }

    #[pyo3(signature = (sql, params = None), text_signature = "($self, sql, params=())")]
    pub fn fetch_dicts<'py>(
        &self,
        py: Python<'py>,
        sql: &str,
        params: Option<&Bound<'py, PyAny>>,
    ) -> PyResult<Bound<'py, PyList>> {
        let outcome = self.run_once(py, sql, params)?;
        outcome_to_dicts(py, outcome)
    }

    #[pyo3(signature = (sql, params = None), text_signature = "($self, sql, params=())")]
    pub fn fetch_value(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        let outcome = self.run_once(py, sql, params)?;
        outcome_to_value(py, outcome).map_err(|e| e.into_py_err(py))
    }

    #[pyo3(signature = (sql, params = None), text_signature = "($self, sql, params=())")]
    pub fn execute_dml(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<(i64, Option<i64>)> {
        let outcome = self.run_once(py, sql, params)?;
        Ok(outcome_to_dml(&outcome))
    }
}

/// Asynchronous native SQLite 3.45+ client bridged via Tokio and completion drainer.
#[pyclass(name = "AsyncSQLiteClient", frozen, immutable_type, weakref)]
pub struct AsyncSQLiteClient {
    pool: Arc<SqlitePool>,
    last_statement_rowid: Arc<AtomicI64>,
}

impl AsyncSQLiteClient {
    fn spawn_single_call<'py, M>(
        &self,
        py: Python<'py>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        map_ok: M,
    ) -> PyResult<Bound<'py, TaskAwaitable>>
    where
        M: FnOnce(Python<'_>, StatementOutcome) -> PyResult<Py<PyAny>> + Send + 'static,
    {
        self.spawn_projected(py, sql, params, false, |rows| rows.outcome, map_ok)
    }

    fn fetch_response<'py>(
        &self,
        py: Python<'py>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        status: i64,
        query: WireQuery,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        let status = raw_status(status)?;
        self.spawn_projected(
            py,
            sql,
            params,
            matches!(query, WireQuery::Rows(_)),
            move |rows| query.encode(rows),
            move |py, encoded| query.response(py, encoded, status),
        )
    }

    fn spawn_projected<'py, T: Send + 'static, M>(
        &self,
        py: Python<'py>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        track_json: bool,
        project: impl FnOnce(SqliteRowsWireEncoder) -> T + Send + 'static,
        map_ok: M,
    ) -> PyResult<Bound<'py, TaskAwaitable>>
    where
        M: FnOnce(Python<'_>, T) -> PyResult<Py<PyAny>> + Send + 'static,
    {
        let bound = BoundParams::from_py(params).map_err(|e| e.into_py_err(py))?;
        let pool = Arc::clone(&self.pool);
        let sql_owned = sql.to_string();
        let op_id = pool.next_op_id();
        let cancel_pool = Arc::clone(&pool);
        let last_rowid = Arc::clone(&self.last_statement_rowid);

        spawn_rust_db_task_with_attr_and_cancel(
            py,
            async move {
                tokio::task::spawn_blocking(move || {
                    query_projected(&pool, op_id, &sql_owned, bound, track_json, project)
                })
                .await
                .map_err(|e| SqliteClientError::operational(e.to_string()))?
            },
            move |py, (rowid, value)| {
                last_rowid.store(rowid, Ordering::Release);
                map_ok(py, value)
            },
            |py, err| err.into_py_err(py),
            move || {
                cancel_pool.cancel_operation(op_id);
            },
            SQLITE_COMPLETION_DRAINER_ATTR,
        )
    }
}

#[pymethods]
impl AsyncSQLiteClient {
    #[new]
    #[pyo3(signature = (
        path = ":memory:",
        *,
        wal_mode = true,
        synchronous = "NORMAL",
        mmap_size = 268435456,
        busy_timeout_ms = 5000,
        max_readers = 8,
        foreign_keys = true,
        enable_jsonb = true
    ))]
    pub fn new(
        py: Python<'_>,
        path: &str,
        wal_mode: bool,
        synchronous: &str,
        mmap_size: u64,
        busy_timeout_ms: u32,
        max_readers: usize,
        foreign_keys: bool,
        enable_jsonb: bool,
    ) -> PyResult<Self> {
        let config = parse_config(
            path,
            wal_mode,
            synchronous,
            mmap_size,
            busy_timeout_ms,
            max_readers,
            foreign_keys,
            enable_jsonb,
        )
        .map_err(|e| e.into_py_err(py))?;

        let pool = py
            .detach(|| SqlitePool::open(config))
            .map_err(|e| e.into_py_err(py))?;
        Ok(Self {
            pool,
            last_statement_rowid: Arc::new(AtomicI64::new(0)),
        })
    }

    #[getter]
    pub fn path(&self) -> String {
        self.pool.path().to_string()
    }

    #[getter]
    pub fn in_transaction(&self) -> bool {
        self.pool.in_transaction()
    }

    #[getter]
    pub fn closed(&self) -> bool {
        self.pool.is_closed()
    }

    #[getter]
    pub fn last_insert_rowid(&self) -> i64 {
        self.pool.last_insert_rowid()
    }

    #[getter]
    pub fn last_statement_rowid(&self) -> Option<i64> {
        match self.last_statement_rowid.load(Ordering::Acquire) {
            0 => None,
            rowid => Some(rowid),
        }
    }

    pub fn cancel(&self) -> PyResult<()> {
        self.pool.cancel();
        Ok(())
    }

    #[pyo3(signature = (sql, params = None))]
    pub fn execute<'py>(
        &self,
        py: Python<'py>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        let bound = BoundParams::from_py(params).map_err(|e| e.into_py_err(py))?;
        let pool = Arc::clone(&self.pool);
        let sql_owned = sql.to_string();
        let op_id = pool.next_op_id();
        let cancel_pool = Arc::clone(&pool);

        spawn_rust_db_task_with_attr_and_cancel(
            py,
            async move {
                tokio::task::spawn_blocking(move || {
                    pool.execute_with_op_id(op_id, sql_owned, bound)
                })
                .await
                .map_err(|e| SqliteClientError::operational(e.to_string()))?
            },
            |py, count| Ok(count.into_pyobject(py)?.into_any().unbind()),
            |py, err| err.into_py_err(py),
            move || {
                cancel_pool.cancel_operation(op_id);
            },
            SQLITE_COMPLETION_DRAINER_ATTR,
        )
    }

    pub fn execute_many<'py>(
        &self,
        py: Python<'py>,
        sql: &str,
        params_seq: &Bound<'_, PyAny>,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        let seq = extract_params_sequence(params_seq).map_err(|e| e.into_py_err(py))?;
        let pool = Arc::clone(&self.pool);
        let sql_owned = sql.to_string();
        let op_id = pool.next_op_id();
        let cancel_pool = Arc::clone(&pool);

        spawn_rust_db_task_with_attr_and_cancel(
            py,
            async move {
                tokio::task::spawn_blocking(move || {
                    pool.execute_many_with_op_id(op_id, sql_owned, seq)
                })
                .await
                .map_err(|e| SqliteClientError::operational(e.to_string()))?
            },
            |py, count| Ok(count.into_pyobject(py)?.into_any().unbind()),
            |py, err| err.into_py_err(py),
            move || {
                cancel_pool.cancel_operation(op_id);
            },
            SQLITE_COMPLETION_DRAINER_ATTR,
        )
    }

    pub fn execute_script<'py>(
        &self,
        py: Python<'py>,
        sql_script: &str,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        let pool = Arc::clone(&self.pool);
        let script_owned = sql_script.to_string();
        let op_id = pool.next_op_id();
        let cancel_pool = Arc::clone(&pool);

        spawn_rust_db_task_with_attr_and_cancel(
            py,
            async move {
                tokio::task::spawn_blocking(move || {
                    pool.execute_script_with_op_id(op_id, script_owned)
                })
                .await
                .map_err(|e| SqliteClientError::operational(e.to_string()))?
            },
            |py, ()| Ok(py.None()),
            |py, err| err.into_py_err(py),
            move || {
                cancel_pool.cancel_operation(op_id);
            },
            SQLITE_COMPLETION_DRAINER_ATTR,
        )
    }

    #[pyo3(signature = (operations, *, use_savepoint = false))]
    pub fn execute_pipeline<'py>(
        &self,
        py: Python<'py>,
        operations: &Bound<'_, PyAny>,
        use_savepoint: bool,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        let ops = extract_operations(operations).map_err(|e| e.into_py_err(py))?;
        let pool = Arc::clone(&self.pool);
        let op_id = pool.next_op_id();
        let cancel_pool = Arc::clone(&pool);

        spawn_rust_db_task_with_attr_and_cancel(
            py,
            async move {
                tokio::task::spawn_blocking(move || {
                    pool.execute_pipeline_with_op_id(op_id, ops, use_savepoint)
                })
                .await
                .map_err(|e| SqliteClientError::operational(e.to_string()))?
            },
            |py, results| {
                let py_list = PyList::empty(py);
                for item in results {
                    py_list.append(item.into_py(py)?)?;
                }
                Ok(py_list.unbind().into_any())
            },
            |py, err| err.into_py_err(py),
            move || {
                cancel_pool.cancel_operation(op_id);
            },
            SQLITE_COMPLETION_DRAINER_ATTR,
        )
    }

    #[pyo3(signature = (sql, params = None, *, batch_size = 8192))]
    pub fn select_to_arrow<'py>(
        &self,
        py: Python<'py>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        batch_size: usize,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        let bound = BoundParams::from_py(params).map_err(|e| e.into_py_err(py))?;
        let pool = Arc::clone(&self.pool);
        let sql_owned = sql.to_string();
        let op_id = pool.next_op_id();
        let cancel_pool = Arc::clone(&pool);

        spawn_rust_db_task_with_attr_and_cancel(
            py,
            async move {
                tokio::task::spawn_blocking(move || {
                    pool.select_to_arrow_with_op_id(op_id, sql_owned, bound, batch_size)
                })
                .await
                .map_err(|e| SqliteClientError::operational(e.to_string()))?
            },
            arrow_payload_to_py_cursor,
            |py, err| err.into_py_err(py),
            move || {
                cancel_pool.cancel_operation(op_id);
            },
            SQLITE_COMPLETION_DRAINER_ATTR,
        )
    }

    #[pyo3(signature = (table_name, source, *, columns = None))]
    pub fn load_from_arrow<'py>(
        &self,
        py: Python<'py>,
        table_name: &str,
        source: &Bound<'_, PyAny>,
        columns: Option<Vec<String>>,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        let input = extract_sqlite_arrow_input(py, source).map_err(|e| e.into_py_err(py))?;
        let pool = Arc::clone(&self.pool);
        let tbl_owned = table_name.to_string();
        let op_id = pool.next_op_id();
        let cancel_pool = Arc::clone(&pool);

        spawn_rust_db_task_with_attr_and_cancel(
            py,
            async move {
                tokio::task::spawn_blocking(move || {
                    pool.load_from_arrow_input_with_op_id(op_id, tbl_owned, input, columns)
                })
                .await
                .map_err(|e| SqliteClientError::operational(e.to_string()))?
            },
            |py, count| Ok(count.into_pyobject(py)?.into_any().unbind()),
            |py, err| err.into_py_err(py),
            move || {
                cancel_pool.cancel_operation(op_id);
            },
            SQLITE_COMPLETION_DRAINER_ATTR,
        )
    }

    #[pyo3(signature = (target_path, *, pages_per_step = 256, sleep_ms = 0))]
    pub fn backup_to<'py>(
        &self,
        py: Python<'py>,
        target_path: &str,
        pages_per_step: i32,
        sleep_ms: u64,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        let pool = Arc::clone(&self.pool);
        let target_owned = target_path.to_string();
        let op_id = pool.next_op_id();
        let cancel_pool = Arc::clone(&pool);

        spawn_rust_db_task_with_attr_and_cancel(
            py,
            async move {
                tokio::task::spawn_blocking(move || {
                    pool.backup_to_with_op_id(op_id, target_owned, pages_per_step, sleep_ms)
                })
                .await
                .map_err(|e| SqliteClientError::operational(e.to_string()))?
            },
            |py, ()| Ok(py.None()),
            |py, err| err.into_py_err(py),
            move || {
                cancel_pool.cancel_operation(op_id);
            },
            SQLITE_COMPLETION_DRAINER_ATTR,
        )
    }

    #[pyo3(signature = (source_path, *, pages_per_step = 256, sleep_ms = 0))]
    pub fn restore_from<'py>(
        &self,
        py: Python<'py>,
        source_path: &str,
        pages_per_step: i32,
        sleep_ms: u64,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        let pool = Arc::clone(&self.pool);
        let source_owned = source_path.to_string();
        let op_id = pool.next_op_id();
        let cancel_pool = Arc::clone(&pool);

        spawn_rust_db_task_with_attr_and_cancel(
            py,
            async move {
                tokio::task::spawn_blocking(move || {
                    pool.restore_from_with_op_id(op_id, source_owned, pages_per_step, sleep_ms)
                })
                .await
                .map_err(|e| SqliteClientError::operational(e.to_string()))?
            },
            |py, ()| Ok(py.None()),
            |py, err| err.into_py_err(py),
            move || {
                cancel_pool.cancel_operation(op_id);
            },
            SQLITE_COMPLETION_DRAINER_ATTR,
        )
    }

    #[pyo3(signature = (mode = "IMMEDIATE"))]
    pub fn begin<'py>(&self, py: Python<'py>, mode: &str) -> PyResult<Bound<'py, TaskAwaitable>> {
        let pool = Arc::clone(&self.pool);
        let mode_owned = mode.to_string();
        let op_id = pool.next_op_id();
        let cancel_pool = Arc::clone(&pool);

        spawn_rust_db_task_with_attr_and_cancel(
            py,
            async move {
                tokio::task::spawn_blocking(move || pool.begin_with_op_id(op_id, mode_owned))
                    .await
                    .map_err(|e| SqliteClientError::operational(e.to_string()))?
            },
            |py, ()| Ok(py.None()),
            |py, err| err.into_py_err(py),
            move || {
                cancel_pool.cancel_operation(op_id);
            },
            SQLITE_COMPLETION_DRAINER_ATTR,
        )
    }

    pub fn commit<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, TaskAwaitable>> {
        let pool = Arc::clone(&self.pool);
        let op_id = pool.next_op_id();
        let cancel_pool = Arc::clone(&pool);

        spawn_rust_db_task_with_attr_and_cancel(
            py,
            async move {
                tokio::task::spawn_blocking(move || pool.commit_with_op_id(op_id))
                    .await
                    .map_err(|e| SqliteClientError::operational(e.to_string()))?
            },
            |py, ()| Ok(py.None()),
            |py, err| err.into_py_err(py),
            move || {
                cancel_pool.cancel_operation(op_id);
            },
            SQLITE_COMPLETION_DRAINER_ATTR,
        )
    }

    pub fn rollback<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, TaskAwaitable>> {
        let pool = Arc::clone(&self.pool);
        let op_id = pool.next_op_id();
        let cancel_pool = Arc::clone(&pool);

        spawn_rust_db_task_with_attr_and_cancel(
            py,
            async move {
                tokio::task::spawn_blocking(move || pool.rollback_with_op_id(op_id))
                    .await
                    .map_err(|e| SqliteClientError::operational(e.to_string()))?
            },
            |py, ()| Ok(py.None()),
            |py, err| err.into_py_err(py),
            move || {
                cancel_pool.cancel_operation(op_id);
            },
            SQLITE_COMPLETION_DRAINER_ATTR,
        )
    }

    pub fn close<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, TaskAwaitable>> {
        let pool = Arc::clone(&self.pool);
        let op_id = pool.next_op_id();
        let cancel_pool = Arc::clone(&pool);

        spawn_rust_db_task_with_attr_and_cancel(
            py,
            async move {
                tokio::task::spawn_blocking(move || {
                    pool.close();
                    Ok::<(), SqliteClientError>(())
                })
                .await
                .map_err(|e| SqliteClientError::operational(e.to_string()))?
            },
            |py, ()| Ok(py.None()),
            |py, err| err.into_py_err(py),
            move || {
                cancel_pool.cancel_operation(op_id);
            },
            SQLITE_COMPLETION_DRAINER_ATTR,
        )
    }

    pub fn to_sync(&self) -> SyncSQLiteClient {
        SyncSQLiteClient {
            pool: Arc::clone(&self.pool),
            last_statement_rowid: AtomicI64::new(0),
        }
    }

    #[pyo3(signature = (*, lazy_begin = false))]
    pub fn cursor(&self, lazy_begin: bool) -> AsyncSQLiteCursor {
        AsyncSQLiteCursor::new(Arc::clone(&self.pool), lazy_begin)
    }

    #[pyo3(signature = (sql, params = None, *, json_decode_mode="decode"), text_signature = "($self, sql, params=(), *, json_decode_mode='decode')")]
    pub fn fetch_rows<'py>(
        &self,
        py: Python<'py>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        json_decode_mode: &str,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        let raw = raw_json_mode(json_decode_mode)?;
        self.spawn_projected(py, sql, params, raw, std::convert::identity, |py, rows| {
            Ok(outcome_to_rows(py, rows)?
                .into_pyobject(py)?
                .into_any()
                .unbind())
        })
    }

    #[pyo3(signature = (sql, params, schema_type, *, json_decode_mode="decode"))]
    pub fn fetch_structs<'py>(
        &self,
        py: Python<'py>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        schema_type: Py<PyAny>,
        json_decode_mode: &str,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        let raw = raw_json_mode(json_decode_mode)?;
        self.spawn_projected(
            py,
            sql,
            params,
            raw,
            std::convert::identity,
            move |py, rows| {
                Ok(rows
                    .to_structs(py, schema_type.bind(py))?
                    .into_any()
                    .unbind())
            },
        )
    }

    #[pyo3(signature = (sql, params=None, *, status=200))]
    pub fn fetch_json_bytes<'py>(
        &self,
        py: Python<'py>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        status: i64,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        self.fetch_response(
            py,
            sql,
            params,
            status,
            WireQuery::Rows(WireOutputFormat::JsonBytes),
        )
    }

    #[pyo3(signature = (sql, params=None, *, status=200))]
    pub fn fetch_msgpack_bytes<'py>(
        &self,
        py: Python<'py>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        status: i64,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        self.fetch_response(
            py,
            sql,
            params,
            status,
            WireQuery::Rows(WireOutputFormat::MsgPackBytes),
        )
    }

    #[pyo3(signature = (sql, params=None, *, status=200))]
    pub fn fetch_raw_json_value<'py>(
        &self,
        py: Python<'py>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        status: i64,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        self.fetch_response(py, sql, params, status, WireQuery::JsonValue)
    }

    #[pyo3(signature = (sql, params = None), text_signature = "($self, sql, params=())")]
    pub fn fetch_dicts<'py>(
        &self,
        py: Python<'py>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        self.spawn_single_call(py, sql, params, |py, outcome| {
            Ok(outcome_to_dicts(py, outcome)?.into_any().unbind())
        })
    }

    #[pyo3(signature = (sql, params = None), text_signature = "($self, sql, params=())")]
    pub fn fetch_value<'py>(
        &self,
        py: Python<'py>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        self.spawn_single_call(py, sql, params, |py, outcome| {
            outcome_to_value(py, outcome).map_err(|e| e.into_py_err(py))
        })
    }

    #[pyo3(signature = (sql, params = None), text_signature = "($self, sql, params=())")]
    pub fn execute_dml<'py>(
        &self,
        py: Python<'py>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Bound<'py, TaskAwaitable>> {
        self.spawn_single_call(py, sql, params, |py, outcome| {
            Ok(outcome_to_dml(&outcome)
                .into_pyobject(py)?
                .into_any()
                .unbind())
        })
    }
}
