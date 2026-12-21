//! Synchronous PyO3 `SyncDB2Client`, `SyncDB2LobReader`, and `SyncDB2ArrowStream` backed by
//! `vertebra_db::py_async::run_sync_with_completion_queue` and `vertebra_db::lease_guard::LeaseSlot`.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict};
use vertebra_db::py_async::{WireResult, db_runtime_handle};
use vertebra_db::wire_encode::{WireOutputFormat, WireQuery};

use crate::cursor::SyncDB2Cursor;
use crate::errors::{Db2Error, db2_error_to_py};
use crate::py_codecs::{extract_py_param_sets, extract_py_params};
use crate::py_common::{
    Db2ClientCore, LeaseGuard, arrow_part_to_py_cursor, build_config_from_kwargs, dml_pair_to_py,
    encode_db2_wire, finish_stream_owner, finish_stream_owner_on_drop, lease_stats_to_py,
    outcome_to_dicts, outcome_to_first_scalar, outcome_to_rows_and_names, raw_status,
    redacted_repr, run_sync_with_completion_queue, stmt_cache_stats_to_py,
};
use crate::streaming::{Db2ArrowBatchChannel, Db2LobChannel, Db2LobChunkSource};

struct SyncLobInner {
    channel: Option<Db2LobChannel>,
    leftover: Vec<u8>,
    owner: Option<Arc<Db2ClientCore>>,
}

/// Synchronous progressive LOB chunk reader (`vertebra.db.adapters.db2._native.SyncDB2LobReader`).
#[pyclass(module = "vertebra.db.adapters.db2._native", frozen, immutable_type)]
pub struct SyncDB2LobReader {
    is_binary: bool,
    total_length: u64,
    closed: Arc<AtomicBool>,
    state: Arc<tokio::sync::Mutex<SyncLobInner>>,
}

impl SyncDB2LobReader {
    pub(crate) fn new(channel: Db2LobChannel, owner: Option<Arc<Db2ClientCore>>) -> Self {
        let is_binary = channel.is_binary();
        let total_length = channel.byte_length();
        Self {
            is_binary,
            total_length,
            closed: Arc::new(AtomicBool::new(false)),
            state: Arc::new(tokio::sync::Mutex::new(SyncLobInner {
                channel: Some(channel),
                leftover: Vec::new(),
                owner,
            })),
        }
    }

    async fn read_chunk_async(
        state: Arc<tokio::sync::Mutex<SyncLobInner>>,
        size: Option<usize>,
    ) -> Result<Vec<u8>, Db2Error> {
        let mut guard = state.lock().await;
        match size {
            None => {
                if !guard.leftover.is_empty() {
                    return Ok(std::mem::take(&mut guard.leftover));
                }
                let next = match guard.channel.as_mut() {
                    Some(chan) => chan.next_chunk().await,
                    None => return Ok(Vec::new()),
                };
                match next {
                    Ok(Some(chunk)) => Ok(chunk),
                    Ok(None) => {
                        let owner = guard.owner.take();
                        let conn = match guard.channel.take() {
                            Some(mut chan) => chan.close_async().await,
                            None => None,
                        };
                        drop(guard);
                        finish_stream_owner(owner, conn).await;
                        Ok(Vec::new())
                    }
                    Err(err) => {
                        let owner = guard.owner.take();
                        let conn = match guard.channel.take() {
                            Some(mut chan) => chan.close_async().await,
                            None => None,
                        };
                        drop(guard);
                        finish_stream_owner(owner, conn).await;
                        Err(err)
                    }
                }
            }
            Some(target) => {
                let mut out = Vec::with_capacity(target.min(65_536));
                if !guard.leftover.is_empty() {
                    if guard.leftover.len() <= target {
                        out.extend_from_slice(&guard.leftover);
                        guard.leftover.clear();
                    } else {
                        out.extend_from_slice(&guard.leftover[..target]);
                        guard.leftover.drain(..target);
                        return Ok(out);
                    }
                }
                while out.len() < target {
                    let next = match guard.channel.as_mut() {
                        Some(chan) => chan.next_chunk().await,
                        None => break,
                    };
                    match next {
                        Ok(Some(chunk)) => {
                            let need = target - out.len();
                            if chunk.len() <= need {
                                out.extend_from_slice(&chunk);
                            } else {
                                out.extend_from_slice(&chunk[..need]);
                                guard.leftover.extend_from_slice(&chunk[need..]);
                                break;
                            }
                        }
                        Ok(None) => {
                            let owner = guard.owner.take();
                            let conn = match guard.channel.take() {
                                Some(mut chan) => chan.close_async().await,
                                None => None,
                            };
                            drop(guard);
                            finish_stream_owner(owner, conn).await;
                            break;
                        }
                        Err(err) => {
                            let owner = guard.owner.take();
                            let conn = match guard.channel.take() {
                                Some(mut chan) => chan.close_async().await,
                                None => None,
                            };
                            drop(guard);
                            finish_stream_owner(owner, conn).await;
                            return Err(err);
                        }
                    }
                }
                Ok(out)
            }
        }
    }

    async fn close_inner_async(state: Arc<tokio::sync::Mutex<SyncLobInner>>) {
        let mut guard = state.lock().await;
        guard.leftover.clear();
        let owner = guard.owner.take();
        let conn = match guard.channel.take() {
            Some(mut chan) => chan.close_async().await,
            None => None,
        };
        drop(guard);
        finish_stream_owner(owner, conn).await;
    }
}

impl Drop for SyncDB2LobReader {
    fn drop(&mut self) {
        self.closed.store(true, Ordering::Release);
        if let Ok(mut guard) = self.state.try_lock() {
            guard.leftover.clear();
            let owner = guard.owner.take();
            let conn = guard.channel.take().and_then(|mut chan| chan.close());
            drop(guard);
            finish_stream_owner_on_drop(owner, conn);
        } else {
            let state = Arc::clone(&self.state);
            db_runtime_handle().spawn(async move {
                Self::close_inner_async(state).await;
            });
        }
    }
}

#[pymethods]
impl SyncDB2LobReader {
    #[getter]
    fn is_binary(&self) -> bool {
        self.is_binary
    }

    #[getter]
    fn total_length(&self) -> Option<u64> {
        Some(self.total_length)
    }

    #[getter]
    fn closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    #[pyo3(signature = (size = None))]
    fn read(&self, py: Python<'_>, size: Option<i64>) -> PyResult<Py<PyBytes>> {
        if self.closed.load(Ordering::Acquire) {
            return Err(db2_error_to_py(
                py,
                Db2Error::config("LOB reader is closed"),
            ));
        }
        let target = match size {
            None => None,
            Some(n) if n <= 0 => {
                return Err(db2_error_to_py(
                    py,
                    Db2Error::programming("read size must be a positive integer"),
                ));
            }
            Some(n) => Some(usize::try_from(n).unwrap_or(usize::MAX)),
        };
        let state = Arc::clone(&self.state);
        let bytes = run_sync_with_completion_queue(py, Self::read_chunk_async(state, target))
            .map_err(|err| db2_error_to_py(py, err))?;
        Ok(PyBytes::new(py, &bytes).unbind())
    }

    fn close(&self, py: Python<'_>) -> PyResult<()> {
        if self.closed.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        let state = Arc::clone(&self.state);
        run_sync_with_completion_queue(py, Self::close_inner_async(state));
        Ok(())
    }

    fn __iter__(slf: Py<Self>) -> Py<Self> {
        slf
    }

    fn __next__(&self, py: Python<'_>) -> PyResult<Option<Py<PyBytes>>> {
        if self.closed.load(Ordering::Acquire) {
            return Ok(None);
        }
        let chunk = self.read(py, None)?;
        if chunk.as_bytes(py).is_empty() {
            self.close(py)?;
            Ok(None)
        } else {
            Ok(Some(chunk))
        }
    }

    fn __enter__(slf: Py<Self>, py: Python<'_>) -> PyResult<Py<Self>> {
        if slf.get().closed.load(Ordering::Acquire) {
            return Err(db2_error_to_py(
                py,
                Db2Error::config("LOB reader is closed"),
            ));
        }
        Ok(slf)
    }

    #[pyo3(signature = (exc_type = None, exc_val = None, exc_tb = None))]
    fn __exit__(
        &self,
        py: Python<'_>,
        exc_type: Option<&Bound<'_, PyAny>>,
        exc_val: Option<&Bound<'_, PyAny>>,
        exc_tb: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<bool> {
        let _ = (exc_type, exc_val, exc_tb);
        self.close(py)?;
        Ok(false)
    }
}

struct SyncArrowInner {
    channel: Option<Db2ArrowBatchChannel>,
    owner: Option<Arc<Db2ClientCore>>,
}

/// Lazy synchronous Arrow IPC batch stream (`vertebra.db.adapters.db2._native.SyncDB2ArrowStream`).
#[pyclass(module = "vertebra.db.adapters.db2._native", frozen, immutable_type)]
pub struct SyncDB2ArrowStream {
    closed: Arc<AtomicBool>,
    state: Arc<tokio::sync::Mutex<SyncArrowInner>>,
}

impl SyncDB2ArrowStream {
    pub(crate) fn new(channel: Db2ArrowBatchChannel, owner: Option<Arc<Db2ClientCore>>) -> Self {
        Self {
            closed: Arc::new(AtomicBool::new(false)),
            state: Arc::new(tokio::sync::Mutex::new(SyncArrowInner {
                channel: Some(channel),
                owner,
            })),
        }
    }

    async fn close_inner_async(state: Arc<tokio::sync::Mutex<SyncArrowInner>>) {
        let mut guard = state.lock().await;
        let owner = guard.owner.take();
        let conn = match guard.channel.take() {
            Some(mut chan) => chan.close_async().await,
            None => None,
        };
        drop(guard);
        finish_stream_owner(owner, conn).await;
    }
}

impl Drop for SyncDB2ArrowStream {
    fn drop(&mut self) {
        self.closed.store(true, Ordering::Release);
        if let Ok(mut guard) = self.state.try_lock() {
            let owner = guard.owner.take();
            let conn = guard.channel.take().and_then(|mut chan| chan.close());
            drop(guard);
            finish_stream_owner_on_drop(owner, conn);
        } else {
            let state = Arc::clone(&self.state);
            db_runtime_handle().spawn(async move {
                Self::close_inner_async(state).await;
            });
        }
    }
}

#[pymethods]
impl SyncDB2ArrowStream {
    #[getter]
    fn closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    fn close(&self, py: Python<'_>) -> PyResult<()> {
        if self.closed.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        let state = Arc::clone(&self.state);
        run_sync_with_completion_queue(py, Self::close_inner_async(state));
        Ok(())
    }

    fn __iter__(slf: Py<Self>) -> Py<Self> {
        slf
    }

    fn __next__(&self, py: Python<'_>) -> PyResult<Option<Py<PyAny>>> {
        if self.closed.load(Ordering::Acquire) {
            return Ok(None);
        }
        let state = Arc::clone(&self.state);
        let closed = Arc::clone(&self.closed);
        let res = run_sync_with_completion_queue(py, async move {
            let mut guard = state.lock().await;
            let next = match guard.channel.as_mut() {
                Some(chan) => chan.next_batch().await,
                None => Ok(None),
            };
            match next {
                Ok(Some(part)) => Ok(Some(part)),
                Ok(None) => {
                    closed.store(true, Ordering::Release);
                    let owner = guard.owner.take();
                    let conn = match guard.channel.take() {
                        Some(mut chan) => chan.close_async().await,
                        None => None,
                    };
                    drop(guard);
                    finish_stream_owner(owner, conn).await;
                    Ok(None)
                }
                Err(err) => {
                    closed.store(true, Ordering::Release);
                    let owner = guard.owner.take();
                    let conn = match guard.channel.take() {
                        Some(mut chan) => chan.close_async().await,
                        None => None,
                    };
                    drop(guard);
                    finish_stream_owner(owner, conn).await;
                    Err(err)
                }
            }
        });
        match res {
            Ok(Some(part)) => Ok(Some(arrow_part_to_py_cursor(py, part)?)),
            Ok(None) => Ok(None),
            Err(err) => Err(db2_error_to_py(py, err)),
        }
    }

    fn __enter__(slf: Py<Self>, py: Python<'_>) -> PyResult<Py<Self>> {
        if slf.get().closed.load(Ordering::Acquire) {
            return Err(db2_error_to_py(
                py,
                Db2Error::config("Arrow stream is closed"),
            ));
        }
        Ok(slf)
    }

    #[pyo3(signature = (exc_type = None, exc_val = None, exc_tb = None))]
    fn __exit__(
        &self,
        py: Python<'_>,
        exc_type: Option<&Bound<'_, PyAny>>,
        exc_val: Option<&Bound<'_, PyAny>>,
        exc_tb: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<bool> {
        let _ = (exc_type, exc_val, exc_tb);
        self.close(py)?;
        Ok(false)
    }
}

/// Synchronous pure-Rust IBM Db2 LUW (DRDA) client (`vertebra.db.adapters.db2._native.SyncDB2Client`).
#[pyclass(module = "vertebra.db.adapters.db2._native", frozen, immutable_type)]
pub struct SyncDB2Client {
    core: Arc<Db2ClientCore>,
}

impl SyncDB2Client {
    pub(crate) fn from_core(core: Arc<Db2ClientCore>) -> Self {
        Self { core }
    }

    pub(crate) fn core(&self) -> &Arc<Db2ClientCore> {
        &self.core
    }

    fn fetch_wire(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        status: i64,
        query: WireQuery,
    ) -> PyResult<Py<PyAny>> {
        let status = raw_status(status)?;
        self.core
            .check_usable()
            .map_err(|err| db2_error_to_py(py, err))?;
        let bound = extract_py_params(py, params).map_err(|err| db2_error_to_py(py, err))?;
        let core = Arc::clone(&self.core);
        let sql_owned = sql.to_string();
        let encoded = run_sync_with_completion_queue(py, async move {
            let outcome = core
                .run_statement_materializing_lobs_async(sql_owned, bound)
                .await?;
            Ok::<WireResult, Db2Error>(encode_db2_wire(&outcome, query))
        })
        .map_err(|err| db2_error_to_py(py, err))?;
        encoded.into_response(py, status)
    }
}

#[pymethods]
impl SyncDB2Client {
    #[new]
    #[pyo3(
        signature = (dsn = None, **kwargs),
        text_signature = "(dsn=None, *, host=None, port=None, database=None, user=None, password=None, application_name=None, current_schema=None, security=None, secmec=None, tls_enabled=None, tls_profile=None, trust_server_certificate=None, ca_pem=None, server_name=None, krb_token=None, krb_principal=None, token_provider=None, connect_timeout_ms=None, query_timeout_ms=None, pool_min_size=None, pool_max_size=None, statement_cache_capacity=None, fetch_batch_size=None, lob_chunk_size=None, enable_lowercase_column_names=None)"
    )]
    fn new(
        py: Python<'_>,
        dsn: Option<&str>,
        kwargs: Option<&Bound<'_, PyDict>>,
    ) -> PyResult<Self> {
        let cfg = build_config_from_kwargs(dsn, kwargs).map_err(|e| db2_error_to_py(py, e))?;
        let core = Db2ClientCore::new_standalone(cfg).map_err(|e| db2_error_to_py(py, e))?;
        Ok(Self { core })
    }

    #[getter]
    fn dsn(&self) -> &str {
        &self.core.config.dsn
    }

    #[getter]
    fn host(&self) -> &str {
        &self.core.config.host
    }

    #[getter]
    fn port(&self) -> u16 {
        self.core.config.port
    }

    #[getter]
    fn database(&self) -> &str {
        &self.core.config.database
    }

    #[getter]
    fn application_name(&self) -> &str {
        &self.core.config.application_name
    }

    #[getter]
    fn security(&self) -> &str {
        self.core.config.security.as_str()
    }

    #[getter]
    fn tls_enabled(&self) -> bool {
        self.core.config.tls_enabled
    }

    #[getter]
    fn tls_profile(&self) -> &str {
        self.core.config.tls_profile.as_str()
    }

    #[getter]
    fn in_transaction(&self) -> bool {
        self.core.in_transaction.load(Ordering::Acquire)
    }

    #[getter]
    fn closed(&self) -> bool {
        self.core.closed.load(Ordering::Acquire)
    }

    #[getter]
    fn cancel_supported(&self) -> bool {
        self.core.cancel_supported()
    }

    #[getter]
    fn enable_lowercase_column_names(&self) -> bool {
        self.core.config.enable_lowercase_column_names
    }

    fn __repr__(&self) -> String {
        redacted_repr("SyncDB2Client", &self.core.config)
    }

    fn connect(&self, py: Python<'_>) -> PyResult<()> {
        let core = Arc::clone(&self.core);
        run_sync_with_completion_queue(py, core.connect_async())
            .map_err(|err| db2_error_to_py(py, err))
    }

    fn ping(&self, py: Python<'_>) -> PyResult<bool> {
        let core = Arc::clone(&self.core);
        run_sync_with_completion_queue(py, core.ping_async())
            .map_err(|err| db2_error_to_py(py, err))
    }

    fn close(&self, py: Python<'_>) -> PyResult<()> {
        self.core.lease.release(py);
        let core = Arc::clone(&self.core);
        run_sync_with_completion_queue(py, core.close_async())
            .map_err(|err| db2_error_to_py(py, err))
    }

    fn attach_lease(&self, py: Python<'_>, release: Py<PyAny>) -> PyResult<()> {
        if !release.bind(py).is_callable() {
            return Err(db2_error_to_py(
                py,
                Db2Error::programming("lease release callback must be callable"),
            ));
        }
        self.core.lease.attach(py, LeaseGuard::new(release));
        Ok(())
    }

    fn release_lease(&self, py: Python<'_>) {
        self.core.lease.release(py);
    }

    fn cancel(&self, py: Python<'_>) -> PyResult<()> {
        self.core.cancel().map_err(|err| db2_error_to_py(py, err))
    }

    #[pyo3(signature = (*, lazy_begin = false))]
    fn cursor(&self, py: Python<'_>, lazy_begin: bool) -> PyResult<SyncDB2Cursor> {
        self.core
            .check_usable()
            .map_err(|err| db2_error_to_py(py, err))?;
        Ok(SyncDB2Cursor::new(
            Arc::clone(&self.core.conn),
            Arc::clone(&self.core.config),
            Arc::clone(&self.core.secrets),
            Arc::clone(&self.core.cancel_slot),
            Arc::clone(&self.core.in_transaction),
            Arc::clone(&self.core.closed),
            Arc::clone(&self.core.stream_active),
            self.core.is_pooled,
            lazy_begin,
        ))
    }

    #[pyo3(signature = (sql, params = None, *, list_names = false))]
    fn fetch_rows(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        list_names: bool,
    ) -> PyResult<Py<PyAny>> {
        self.core
            .check_usable()
            .map_err(|err| db2_error_to_py(py, err))?;
        let bound = extract_py_params(py, params).map_err(|err| db2_error_to_py(py, err))?;
        let core = Arc::clone(&self.core);
        let outcome =
            run_sync_with_completion_queue(py, core.run_statement_async(sql.to_string(), bound))
                .map_err(|err| db2_error_to_py(py, err))?;
        outcome_to_rows_and_names(py, &outcome, list_names)
    }

    #[pyo3(signature = (sql, params = None, *, status = 200))]
    fn fetch_json_bytes(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        status: i64,
    ) -> PyResult<Py<PyAny>> {
        self.fetch_wire(
            py,
            sql,
            params,
            status,
            WireQuery::Rows(WireOutputFormat::JsonBytes),
        )
    }

    #[pyo3(signature = (sql, params = None, *, status = 200))]
    fn fetch_msgpack_bytes(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        status: i64,
    ) -> PyResult<Py<PyAny>> {
        self.fetch_wire(
            py,
            sql,
            params,
            status,
            WireQuery::Rows(WireOutputFormat::MsgPackBytes),
        )
    }

    #[pyo3(signature = (sql, params = None, *, status = 200))]
    fn fetch_raw_json_value(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
        status: i64,
    ) -> PyResult<Py<PyAny>> {
        self.fetch_wire(py, sql, params, status, WireQuery::JsonValue)
    }

    #[pyo3(signature = (sql, params = None))]
    fn fetch_dicts(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        self.core
            .check_usable()
            .map_err(|err| db2_error_to_py(py, err))?;
        let bound = extract_py_params(py, params).map_err(|err| db2_error_to_py(py, err))?;
        let core = Arc::clone(&self.core);
        let outcome =
            run_sync_with_completion_queue(py, core.run_statement_async(sql.to_string(), bound))
                .map_err(|err| db2_error_to_py(py, err))?;
        outcome_to_dicts(py, &outcome)
    }

    #[pyo3(signature = (sql, params = None))]
    fn fetch_value(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        self.core
            .check_usable()
            .map_err(|err| db2_error_to_py(py, err))?;
        let bound = extract_py_params(py, params).map_err(|err| db2_error_to_py(py, err))?;
        let core = Arc::clone(&self.core);
        let outcome =
            run_sync_with_completion_queue(py, core.run_statement_async(sql.to_string(), bound))
                .map_err(|err| db2_error_to_py(py, err))?;
        outcome_to_first_scalar(py, outcome)
    }

    #[pyo3(signature = (sql, params = None))]
    fn execute_dml(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        self.core
            .check_usable()
            .map_err(|err| db2_error_to_py(py, err))?;
        let bound = extract_py_params(py, params).map_err(|err| db2_error_to_py(py, err))?;
        let core = Arc::clone(&self.core);
        let (rowcount, lastrowid) =
            run_sync_with_completion_queue(py, core.run_dml_async(sql.to_string(), bound))
                .map_err(|err| db2_error_to_py(py, err))?;
        dml_pair_to_py(py, rowcount, lastrowid)
    }

    #[pyo3(signature = (sql, parameters = None))]
    fn execute(
        &self,
        py: Python<'_>,
        sql: &str,
        parameters: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<i64> {
        self.core
            .check_usable()
            .map_err(|err| db2_error_to_py(py, err))?;
        let bound = extract_py_params(py, parameters).map_err(|err| db2_error_to_py(py, err))?;
        let core = Arc::clone(&self.core);
        let outcome =
            run_sync_with_completion_queue(py, core.run_statement_async(sql.to_string(), bound))
                .map_err(|err| db2_error_to_py(py, err))?;
        Ok(outcome.rowcount)
    }

    fn execute_many(
        &self,
        py: Python<'_>,
        sql: &str,
        parameter_sets: &Bound<'_, PyAny>,
    ) -> PyResult<i64> {
        self.core
            .check_usable()
            .map_err(|err| db2_error_to_py(py, err))?;
        let sets =
            extract_py_param_sets(py, parameter_sets).map_err(|err| db2_error_to_py(py, err))?;
        let core = Arc::clone(&self.core);
        run_sync_with_completion_queue(py, core.run_many_async(sql.to_string(), sets))
            .map_err(|err| db2_error_to_py(py, err))
    }

    #[pyo3(signature = (isolation_level = None))]
    fn begin(&self, py: Python<'_>, isolation_level: Option<&str>) -> PyResult<()> {
        let core = Arc::clone(&self.core);
        let iso = isolation_level.map(str::to_string);
        run_sync_with_completion_queue(py, core.begin_async(iso))
            .map_err(|err| db2_error_to_py(py, err))
    }

    fn commit(&self, py: Python<'_>) -> PyResult<()> {
        let core = Arc::clone(&self.core);
        run_sync_with_completion_queue(py, core.commit_async())
            .map_err(|err| db2_error_to_py(py, err))
    }

    fn rollback(&self, py: Python<'_>) -> PyResult<()> {
        let core = Arc::clone(&self.core);
        run_sync_with_completion_queue(py, core.rollback_async())
            .map_err(|err| db2_error_to_py(py, err))
    }

    fn savepoint(&self, py: Python<'_>, name: &str) -> PyResult<()> {
        let core = Arc::clone(&self.core);
        run_sync_with_completion_queue(py, core.savepoint_async(name.to_string()))
            .map_err(|err| db2_error_to_py(py, err))
    }

    fn rollback_to_savepoint(&self, py: Python<'_>, name: &str) -> PyResult<()> {
        let core = Arc::clone(&self.core);
        run_sync_with_completion_queue(py, core.rollback_to_savepoint_async(name.to_string()))
            .map_err(|err| db2_error_to_py(py, err))
    }

    fn release_savepoint(&self, py: Python<'_>, name: &str) -> PyResult<()> {
        let core = Arc::clone(&self.core);
        run_sync_with_completion_queue(py, core.release_savepoint_async(name.to_string()))
            .map_err(|err| db2_error_to_py(py, err))
    }

    #[pyo3(signature = (sql, parameters = None))]
    fn select_to_arrow(
        &self,
        py: Python<'_>,
        sql: &str,
        parameters: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        self.core
            .check_usable()
            .map_err(|err| db2_error_to_py(py, err))?;
        let bound = extract_py_params(py, parameters).map_err(|err| db2_error_to_py(py, err))?;
        let core = Arc::clone(&self.core);
        let part =
            run_sync_with_completion_queue(py, core.select_to_arrow_async(sql.to_string(), bound))
                .map_err(|err| db2_error_to_py(py, err))?;
        arrow_part_to_py_cursor(py, part)
    }

    #[pyo3(signature = (sql, parameters = None, batch_size = 1024))]
    fn stream_arrow_batches(
        &self,
        py: Python<'_>,
        sql: &str,
        parameters: Option<&Bound<'_, PyAny>>,
        batch_size: usize,
    ) -> PyResult<SyncDB2ArrowStream> {
        self.core
            .check_usable()
            .map_err(|err| db2_error_to_py(py, err))?;
        let bound = extract_py_params(py, parameters).map_err(|err| db2_error_to_py(py, err))?;
        let core = Arc::clone(&self.core);
        let owner = Arc::clone(&self.core);
        let channel = run_sync_with_completion_queue(
            py,
            core.open_arrow_stream_async(sql.to_string(), bound, batch_size.max(1)),
        )
        .map_err(|err| db2_error_to_py(py, err))?;
        Ok(SyncDB2ArrowStream::new(channel, Some(owner)))
    }

    #[pyo3(signature = (sql, parameters = None, column_index = 0))]
    fn stream_lob(
        &self,
        py: Python<'_>,
        sql: &str,
        parameters: Option<&Bound<'_, PyAny>>,
        column_index: usize,
    ) -> PyResult<SyncDB2LobReader> {
        self.core
            .check_usable()
            .map_err(|err| db2_error_to_py(py, err))?;
        let bound = extract_py_params(py, parameters).map_err(|err| db2_error_to_py(py, err))?;
        let core = Arc::clone(&self.core);
        let owner = Arc::clone(&self.core);
        let channel = run_sync_with_completion_queue(
            py,
            core.open_lob_stream_async(sql.to_string(), bound, column_index),
        )
        .map_err(|err| db2_error_to_py(py, err))?;
        Ok(SyncDB2LobReader::new(channel, Some(owner)))
    }

    fn lease_stats(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        lease_stats_to_py(py, &self.core.broker)
    }

    fn statement_cache_stats(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        stmt_cache_stats_to_py(py, &self.core.broker)
    }

    fn __enter__(slf: Py<Self>, py: Python<'_>) -> PyResult<Py<Self>> {
        slf.get()
            .core
            .check_usable()
            .map_err(|err| db2_error_to_py(py, err))?;
        Ok(slf)
    }

    #[pyo3(signature = (exc_type = None, exc_val = None, exc_tb = None))]
    fn __exit__(
        &self,
        py: Python<'_>,
        exc_type: Option<&Bound<'_, PyAny>>,
        exc_val: Option<&Bound<'_, PyAny>>,
        exc_tb: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<bool> {
        let _ = (exc_type, exc_val, exc_tb);
        self.close(py)?;
        Ok(false)
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use pyo3::types::{PyCFunction, PyDict, PyTuple};
    use tokio::sync::{mpsc, oneshot};

    use super::*;
    use crate::config::parse_db2_dsn;
    use crate::pool::test_support::ReplayOpener;
    use crate::pool::{Db2PoolCore, Db2PoolSettings};
    use crate::secrets::Db2StagedSecrets;
    use crate::streaming::{Db2OwnedConn, open_arrow_batch_stream};

    fn make_test_pool(max_size: u32) -> Db2PoolCore {
        let cfg = parse_db2_dsn("db2://db2inst1:password@127.0.0.1:50000/TESTDB").expect("parse");
        let secrets = Db2StagedSecrets::stage(&cfg).expect("stage");
        let opener = ReplayOpener {
            config: Arc::new(cfg.clone()),
            secrets,
            opens: Arc::new(AtomicUsize::new(0)),
        };
        let settings = Db2PoolSettings {
            min_size: 0,
            max_size,
            acquire_timeout: Duration::from_secs(2),
            statement_cache_capacity: 16,
        };
        Db2PoolCore::with_opener(cfg, settings, opener).expect("create pool")
    }

    #[test]
    fn test_sync_client_repr_redacts_password_and_token() {
        Python::initialize();
        Python::attach(|py| {
            let client = SyncDB2Client::new(
                py,
                Some("db2://alice:my_secret_pw@db2.local:50000/SAMPLE"),
                None,
            )
            .expect("client");
            let r = client.__repr__();
            assert!(r.starts_with("SyncDB2Client("));
            assert!(!r.contains("my_secret_pw"));
            assert!(r.contains("db2.local"));

            let kwargs = PyDict::new(py);
            kwargs
                .set_item("krb_token", b"secret_krb_bytes".as_slice())
                .expect("tok");
            let tok_client =
                SyncDB2Client::new(py, Some("db2://db2.local:50000/SAMPLE"), Some(&kwargs))
                    .expect("tok client");
            let r2 = tok_client.__repr__();
            assert!(r2.starts_with("SyncDB2Client("));
            assert!(!r2.contains("secret_krb_bytes"));
        });
    }

    #[test]
    fn test_sync_client_close_releases_lease_once() {
        Python::initialize();
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_cb = Arc::clone(&calls);
        Python::attach(|py| {
            let client =
                SyncDB2Client::new(py, Some("db2://alice:pw@127.0.0.1:50000/SAMPLE"), None)
                    .expect("client");
            let cb =
                PyCFunction::new_closure(py, None, None, move |_args: &Bound<'_, PyTuple>, _| {
                    calls_cb.fetch_add(1, Ordering::SeqCst);
                    Ok::<(), PyErr>(())
                })
                .expect("cb")
                .into_any()
                .unbind();
            client.attach_lease(py, cb).expect("attach");
            client.close(py).expect("close 1");
            client.close(py).expect("close 2");
            client.release_lease(py);
        });
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn test_sync_client_closed_guard_raises_interface_error() {
        Python::initialize();
        Python::attach(|py| {
            let client =
                SyncDB2Client::new(py, Some("db2://alice:pw@127.0.0.1:50000/SAMPLE"), None)
                    .expect("client");
            client.close(py).expect("close");
            assert!(client.closed());
            let err = client
                .fetch_value(py, "SELECT 1 FROM SYSIBM.SYSDUMMY1", None)
                .expect_err("closed guard");
            assert_eq!(
                err.value(py).get_type().name().expect("name").to_string(),
                "InterfaceError"
            );
        });
    }

    #[test]
    fn test_sync_lob_reader_reads_chunks_eof_and_close() {
        Python::initialize();
        Python::attach(|py| {
            let (tx, rx) = mpsc::channel(4);
            let (_, conn_rx) = oneshot::channel();
            tx.try_send(Ok(b"hello ".to_vec())).expect("send 1");
            tx.try_send(Ok(b"world".to_vec())).expect("send 2");
            drop(tx);

            let chan = Db2LobChannel::from_channels(rx, 11, true, conn_rx);
            let reader = SyncDB2LobReader::new(chan, None);
            assert!(reader.is_binary());
            assert_eq!(reader.total_length(), Some(11));
            assert!(!reader.closed());

            assert_eq!(reader.read(py, Some(4)).expect("r1").as_bytes(py), b"hell");
            assert_eq!(reader.read(py, None).expect("r2").as_bytes(py), b"o ");
            assert_eq!(reader.read(py, None).expect("r3").as_bytes(py), b"world");
            assert_eq!(reader.read(py, None).expect("eof").as_bytes(py), b"");
            assert!(reader.read(py, Some(0)).is_err());

            reader.close(py).expect("close");
            assert!(reader.closed());
            assert!(reader.read(py, None).is_err());

            let pool = make_test_pool(1);
            let pooled = run_sync_with_completion_queue(py, {
                let p = pool.clone();
                async move { p.acquire().await.expect("acquire") }
            });
            assert_eq!(pool.metrics().borrowed_size, 1);
            let mut owned = Db2OwnedConn::Pooled(pooled);
            let (ptx, prx) = mpsc::channel::<Result<Vec<u8>, Db2Error>>(1);
            let (_, pconn_rx) = oneshot::channel();
            db_runtime_handle().spawn(async move {
                for i in 0..8u8 {
                    if ptx.send(Ok(vec![i; 32])).await.is_err() {
                        owned.mark_broken();
                        drop(owned);
                        return;
                    }
                }
            });
            let early_reader =
                SyncDB2LobReader::new(Db2LobChannel::from_channels(prx, 256, true, pconn_rx), None);
            let first = early_reader.read(py, None).expect("first chunk");
            assert_eq!(first.as_bytes(py).len(), 32);
            drop(early_reader);

            run_sync_with_completion_queue(py, {
                let p = pool.clone();
                async move {
                    for _ in 0..50 {
                        if p.metrics().borrowed_size == 0 {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                }
            });
            assert_eq!(pool.metrics().borrowed_size, 0);
            run_sync_with_completion_queue(py, async move { pool.close().await });
        });
    }

    #[test]
    fn test_sync_arrow_stream_yields_lazy_batches_and_releases_on_early_close() {
        Python::initialize();
        Python::attach(|py| {
            let pool = make_test_pool(1);
            let channel = run_sync_with_completion_queue(py, {
                let p = pool.clone();
                async move {
                    let pooled = p.acquire().await.expect("acquire");
                    open_arrow_batch_stream(
                        Db2OwnedConn::Pooled(pooled),
                        "SELECT * FROM REPLAY_WIDE".to_string(),
                        Vec::new(),
                        1,
                    )
                    .await
                    .expect("open stream")
                }
            });
            assert_eq!(pool.metrics().borrowed_size, 1);
            let stream = SyncDB2ArrowStream::new(channel, None);
            assert!(!stream.closed());

            stream.close(py).expect("early close");
            assert!(stream.closed());

            run_sync_with_completion_queue(py, {
                let p = pool.clone();
                async move {
                    for _ in 0..50 {
                        if p.metrics().borrowed_size == 0 {
                            break;
                        }
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                }
            });
            assert_eq!(pool.metrics().borrowed_size, 0);
            run_sync_with_completion_queue(py, async move { pool.close().await });
        });
    }

    #[test]
    fn test_sync_client_cancel_without_token_raises_not_supported() {
        Python::initialize();
        Python::attach(|py| {
            let client =
                SyncDB2Client::new(py, Some("db2://alice:pw@127.0.0.1:50000/SAMPLE"), None)
                    .expect("client");
            assert!(!client.cancel_supported());
            let err = client.cancel(py).expect_err("no interrupt token");
            assert_eq!(
                err.value(py).get_type().name().expect("name").to_string(),
                "NotSupportedError"
            );
        });
    }
}
