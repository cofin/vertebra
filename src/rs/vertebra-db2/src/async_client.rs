//! Asynchronous PyO3 `AsyncDB2Client`, `AsyncDB2LobReader`, and `AsyncDB2ArrowStream` wired to
//! the `vertebra.db.adapters.db2._native` completion drainer with non-blocking DRDA interrupt cancellation.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use pyo3::exceptions::PyStopAsyncIteration;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict};
use vertebra_db::py_async::{
    ReadyAwaitable, WireResult, db_runtime_handle, ready_err, ready_ok,
    spawn_rust_db_task_with_attr, spawn_rust_db_task_with_attr_and_cancel,
};
use vertebra_db::wire_encode::{WireOutputFormat, WireQuery};

use crate::cursor::{AsyncDB2Cursor, DB2_COMPLETION_DRAINER_ATTR};
use crate::errors::{Db2Error, db2_error_to_py};
use crate::py_codecs::{extract_py_param_sets, extract_py_params};
use crate::py_common::{
    Db2ClientCore, LeaseGuard, arrow_part_to_py_cursor, build_config_from_kwargs, dml_pair_to_py,
    encode_db2_wire, finish_stream_owner, finish_stream_owner_on_drop, lease_stats_to_py,
    outcome_to_dicts, outcome_to_first_scalar, outcome_to_rows_and_names, raw_status,
    redacted_repr, stmt_cache_stats_to_py,
};
use crate::streaming::{Db2ArrowBatchChannel, Db2LobChannel, Db2LobChunkSource};

struct AsyncLobInner {
    channel: Option<Db2LobChannel>,
    leftover: Vec<u8>,
    owner: Option<Arc<Db2ClientCore>>,
}

/// Asynchronous progressive LOB chunk reader (`vertebra.db.adapters.db2._native.AsyncDB2LobReader`).
#[pyclass(module = "vertebra.db.adapters.db2._native", frozen, immutable_type)]
pub struct AsyncDB2LobReader {
    is_binary: bool,
    total_length: u64,
    closed: Arc<AtomicBool>,
    state: Arc<tokio::sync::Mutex<AsyncLobInner>>,
}

impl AsyncDB2LobReader {
    pub(crate) fn new(channel: Db2LobChannel, owner: Option<Arc<Db2ClientCore>>) -> Self {
        let is_binary = channel.is_binary();
        let total_length = channel.byte_length();
        Self {
            is_binary,
            total_length,
            closed: Arc::new(AtomicBool::new(false)),
            state: Arc::new(tokio::sync::Mutex::new(AsyncLobInner {
                channel: Some(channel),
                leftover: Vec::new(),
                owner,
            })),
        }
    }

    async fn read_chunk_async(
        state: Arc<tokio::sync::Mutex<AsyncLobInner>>,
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

    async fn close_inner_async(state: Arc<tokio::sync::Mutex<AsyncLobInner>>) {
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

impl Drop for AsyncDB2LobReader {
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
impl AsyncDB2LobReader {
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
    fn read(&self, py: Python<'_>, size: Option<i64>) -> PyResult<Py<PyAny>> {
        if self.closed.load(Ordering::Acquire) {
            return ready_err(
                py,
                db2_error_to_py(py, Db2Error::config("LOB reader is closed")),
            )
            .map(Py::into_any);
        }
        let target = match size {
            None => None,
            Some(n) if n <= 0 => {
                return ready_err(
                    py,
                    db2_error_to_py(
                        py,
                        Db2Error::programming("read size must be a positive integer"),
                    ),
                )
                .map(Py::into_any);
            }
            Some(n) => Some(usize::try_from(n).unwrap_or(usize::MAX)),
        };
        let state = Arc::clone(&self.state);
        let aw = spawn_rust_db_task_with_attr(
            py,
            Self::read_chunk_async(state, target),
            |py, bytes| Ok(PyBytes::new(py, &bytes).into_any().unbind()),
            db2_error_to_py,
            DB2_COMPLETION_DRAINER_ATTR,
        )?;
        Ok(Py::new(py, aw)?.into_any())
    }

    fn close(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        if self.closed.swap(true, Ordering::AcqRel) {
            return ready_ok(py, py.None()).map(Py::into_any);
        }
        let state = Arc::clone(&self.state);
        let aw = spawn_rust_db_task_with_attr(
            py,
            async move {
                Self::close_inner_async(state).await;
                Ok::<(), Db2Error>(())
            },
            |py, ()| Ok(py.None()),
            db2_error_to_py,
            DB2_COMPLETION_DRAINER_ATTR,
        )?;
        Ok(Py::new(py, aw)?.into_any())
    }

    fn __aiter__(slf: Py<Self>) -> Py<Self> {
        slf
    }

    fn __anext__(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        if self.closed.load(Ordering::Acquire) {
            return ready_err(py, PyStopAsyncIteration::new_err(())).map(Py::into_any);
        }
        let state = Arc::clone(&self.state);
        let closed = Arc::clone(&self.closed);
        let aw = spawn_rust_db_task_with_attr(
            py,
            async move {
                let bytes = Self::read_chunk_async(state, None).await?;
                if bytes.is_empty() {
                    closed.store(true, Ordering::Release);
                    Ok(None)
                } else {
                    Ok(Some(bytes))
                }
            },
            |py, opt| match opt {
                Some(bytes) => Ok(PyBytes::new(py, &bytes).into_any().unbind()),
                None => Err(PyStopAsyncIteration::new_err(())),
            },
            db2_error_to_py,
            DB2_COMPLETION_DRAINER_ATTR,
        )?;
        Ok(Py::new(py, aw)?.into_any())
    }

    fn __aenter__(slf: Py<Self>, py: Python<'_>) -> PyResult<Py<ReadyAwaitable>> {
        if slf.get().closed.load(Ordering::Acquire) {
            return ready_err(
                py,
                db2_error_to_py(py, Db2Error::config("LOB reader is closed")),
            );
        }
        ready_ok(py, slf.into_any())
    }

    #[pyo3(signature = (exc_type = None, exc_val = None, exc_tb = None))]
    fn __aexit__(
        &self,
        py: Python<'_>,
        exc_type: Option<&Bound<'_, PyAny>>,
        exc_val: Option<&Bound<'_, PyAny>>,
        exc_tb: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        let _ = (exc_type, exc_val, exc_tb);
        if self.closed.swap(true, Ordering::AcqRel) {
            let ret = false.into_pyobject(py)?.to_owned().into_any().unbind();
            return ready_ok(py, ret).map(Py::into_any);
        }
        let state = Arc::clone(&self.state);
        let aw = spawn_rust_db_task_with_attr(
            py,
            async move {
                Self::close_inner_async(state).await;
                Ok::<bool, Db2Error>(false)
            },
            |py, flag| Ok(flag.into_pyobject(py)?.to_owned().into_any().unbind()),
            db2_error_to_py,
            DB2_COMPLETION_DRAINER_ATTR,
        )?;
        Ok(Py::new(py, aw)?.into_any())
    }
}

struct AsyncArrowInner {
    channel: Option<Db2ArrowBatchChannel>,
    owner: Option<Arc<Db2ClientCore>>,
}

/// Lazy asynchronous Arrow IPC batch stream (`vertebra.db.adapters.db2._native.AsyncDB2ArrowStream`).
#[pyclass(module = "vertebra.db.adapters.db2._native", frozen, immutable_type)]
pub struct AsyncDB2ArrowStream {
    closed: Arc<AtomicBool>,
    state: Arc<tokio::sync::Mutex<AsyncArrowInner>>,
}

impl AsyncDB2ArrowStream {
    pub(crate) fn new(channel: Db2ArrowBatchChannel, owner: Option<Arc<Db2ClientCore>>) -> Self {
        Self {
            closed: Arc::new(AtomicBool::new(false)),
            state: Arc::new(tokio::sync::Mutex::new(AsyncArrowInner {
                channel: Some(channel),
                owner,
            })),
        }
    }

    async fn close_inner_async(state: Arc<tokio::sync::Mutex<AsyncArrowInner>>) {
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

impl Drop for AsyncDB2ArrowStream {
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
impl AsyncDB2ArrowStream {
    #[getter]
    fn closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    fn close(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        if self.closed.swap(true, Ordering::AcqRel) {
            return ready_ok(py, py.None()).map(Py::into_any);
        }
        let state = Arc::clone(&self.state);
        let aw = spawn_rust_db_task_with_attr(
            py,
            async move {
                Self::close_inner_async(state).await;
                Ok::<(), Db2Error>(())
            },
            |py, ()| Ok(py.None()),
            db2_error_to_py,
            DB2_COMPLETION_DRAINER_ATTR,
        )?;
        Ok(Py::new(py, aw)?.into_any())
    }

    fn __aiter__(slf: Py<Self>) -> Py<Self> {
        slf
    }

    fn __anext__(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        if self.closed.load(Ordering::Acquire) {
            return ready_err(py, PyStopAsyncIteration::new_err(())).map(Py::into_any);
        }
        let state = Arc::clone(&self.state);
        let closed = Arc::clone(&self.closed);
        let aw = spawn_rust_db_task_with_attr(
            py,
            async move {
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
            },
            |py, opt| match opt {
                Some(part) => arrow_part_to_py_cursor(py, part),
                None => Err(PyStopAsyncIteration::new_err(())),
            },
            db2_error_to_py,
            DB2_COMPLETION_DRAINER_ATTR,
        )?;
        Ok(Py::new(py, aw)?.into_any())
    }

    fn __aenter__(slf: Py<Self>, py: Python<'_>) -> PyResult<Py<ReadyAwaitable>> {
        if slf.get().closed.load(Ordering::Acquire) {
            return ready_err(
                py,
                db2_error_to_py(py, Db2Error::config("Arrow stream is closed")),
            );
        }
        ready_ok(py, slf.into_any())
    }

    #[pyo3(signature = (exc_type = None, exc_val = None, exc_tb = None))]
    fn __aexit__(
        &self,
        py: Python<'_>,
        exc_type: Option<&Bound<'_, PyAny>>,
        exc_val: Option<&Bound<'_, PyAny>>,
        exc_tb: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        let _ = (exc_type, exc_val, exc_tb);
        if self.closed.swap(true, Ordering::AcqRel) {
            let ret = false.into_pyobject(py)?.to_owned().into_any().unbind();
            return ready_ok(py, ret).map(Py::into_any);
        }
        let state = Arc::clone(&self.state);
        let aw = spawn_rust_db_task_with_attr(
            py,
            async move {
                Self::close_inner_async(state).await;
                Ok::<bool, Db2Error>(false)
            },
            |py, flag| Ok(flag.into_pyobject(py)?.to_owned().into_any().unbind()),
            db2_error_to_py,
            DB2_COMPLETION_DRAINER_ATTR,
        )?;
        Ok(Py::new(py, aw)?.into_any())
    }
}

/// Asynchronous pure-Rust IBM Db2 LUW (DRDA) client (`vertebra.db.adapters.db2._native.AsyncDB2Client`).
#[pyclass(module = "vertebra.db.adapters.db2._native", frozen, immutable_type)]
pub struct AsyncDB2Client {
    core: Arc<Db2ClientCore>,
}

impl AsyncDB2Client {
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
        let status = match raw_status(status) {
            Ok(status) => status,
            Err(err) => return ready_err(py, err).map(Py::into_any),
        };
        if let Err(err) = self.core.check_usable() {
            return ready_err(py, db2_error_to_py(py, err)).map(Py::into_any);
        }
        let bound = match extract_py_params(py, params) {
            Ok(p) => p,
            Err(err) => return ready_err(py, db2_error_to_py(py, err)).map(Py::into_any),
        };
        let core = Arc::clone(&self.core);
        let sql_owned = sql.to_string();
        spawn_rust_db_task_with_attr_and_cancel(
            py,
            async move {
                let outcome = core
                    .run_statement_materializing_lobs_async(sql_owned, bound)
                    .await?;
                Ok::<WireResult, Db2Error>(encode_db2_wire(&outcome, query))
            },
            move |py, encoded| encoded.into_response(py, status),
            db2_error_to_py,
            self.core.cancel_callback(),
            DB2_COMPLETION_DRAINER_ATTR,
        )
        .map(|b| b.into_any().unbind())
    }
}

#[pymethods]
impl AsyncDB2Client {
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
        redacted_repr("AsyncDB2Client", &self.core.config)
    }

    fn connect(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        if let Err(err) = self.core.check_usable() {
            return ready_err(py, db2_error_to_py(py, err)).map(Py::into_any);
        }
        let core = Arc::clone(&self.core);
        spawn_rust_db_task_with_attr_and_cancel(
            py,
            core.connect_async(),
            |py, ()| Ok(py.None()),
            db2_error_to_py,
            self.core.cancel_callback(),
            DB2_COMPLETION_DRAINER_ATTR,
        )
        .map(|b| b.into_any().unbind())
    }

    fn ping(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        if let Err(err) = self.core.check_usable() {
            return ready_err(py, db2_error_to_py(py, err)).map(Py::into_any);
        }
        let core = Arc::clone(&self.core);
        spawn_rust_db_task_with_attr_and_cancel(
            py,
            core.ping_async(),
            |py, ok| Ok(ok.into_pyobject(py)?.to_owned().into_any().unbind()),
            db2_error_to_py,
            self.core.cancel_callback(),
            DB2_COMPLETION_DRAINER_ATTR,
        )
        .map(|b| b.into_any().unbind())
    }

    fn close(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        self.core.lease.release(py);
        if self.core.closed.swap(true, Ordering::AcqRel) {
            return ready_ok(py, py.None()).map(Py::into_any);
        }
        let core = Arc::clone(&self.core);
        let aw = spawn_rust_db_task_with_attr(
            py,
            core.close_async(),
            |py, ()| Ok(py.None()),
            db2_error_to_py,
            DB2_COMPLETION_DRAINER_ATTR,
        )?;
        Ok(Py::new(py, aw)?.into_any())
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
    fn cursor(&self, py: Python<'_>, lazy_begin: bool) -> PyResult<AsyncDB2Cursor> {
        self.core
            .check_usable()
            .map_err(|err| db2_error_to_py(py, err))?;
        Ok(AsyncDB2Cursor::new(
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
        if let Err(err) = self.core.check_usable() {
            return ready_err(py, db2_error_to_py(py, err)).map(Py::into_any);
        }
        let bound = match extract_py_params(py, params) {
            Ok(p) => p,
            Err(err) => return ready_err(py, db2_error_to_py(py, err)).map(Py::into_any),
        };
        let core = Arc::clone(&self.core);
        spawn_rust_db_task_with_attr_and_cancel(
            py,
            core.run_statement_async(sql.to_string(), bound),
            move |py, outcome| outcome_to_rows_and_names(py, &outcome, list_names),
            db2_error_to_py,
            self.core.cancel_callback(),
            DB2_COMPLETION_DRAINER_ATTR,
        )
        .map(|b| b.into_any().unbind())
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
        if let Err(err) = self.core.check_usable() {
            return ready_err(py, db2_error_to_py(py, err)).map(Py::into_any);
        }
        let bound = match extract_py_params(py, params) {
            Ok(p) => p,
            Err(err) => return ready_err(py, db2_error_to_py(py, err)).map(Py::into_any),
        };
        let core = Arc::clone(&self.core);
        spawn_rust_db_task_with_attr_and_cancel(
            py,
            core.run_statement_async(sql.to_string(), bound),
            |py, outcome| outcome_to_dicts(py, &outcome),
            db2_error_to_py,
            self.core.cancel_callback(),
            DB2_COMPLETION_DRAINER_ATTR,
        )
        .map(|b| b.into_any().unbind())
    }

    #[pyo3(signature = (sql, params = None))]
    fn fetch_value(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        if let Err(err) = self.core.check_usable() {
            return ready_err(py, db2_error_to_py(py, err)).map(Py::into_any);
        }
        let bound = match extract_py_params(py, params) {
            Ok(p) => p,
            Err(err) => return ready_err(py, db2_error_to_py(py, err)).map(Py::into_any),
        };
        let core = Arc::clone(&self.core);
        spawn_rust_db_task_with_attr_and_cancel(
            py,
            core.run_statement_async(sql.to_string(), bound),
            outcome_to_first_scalar,
            db2_error_to_py,
            self.core.cancel_callback(),
            DB2_COMPLETION_DRAINER_ATTR,
        )
        .map(|b| b.into_any().unbind())
    }

    #[pyo3(signature = (sql, params = None))]
    fn execute_dml(
        &self,
        py: Python<'_>,
        sql: &str,
        params: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        if let Err(err) = self.core.check_usable() {
            return ready_err(py, db2_error_to_py(py, err)).map(Py::into_any);
        }
        let bound = match extract_py_params(py, params) {
            Ok(p) => p,
            Err(err) => return ready_err(py, db2_error_to_py(py, err)).map(Py::into_any),
        };
        let core = Arc::clone(&self.core);
        spawn_rust_db_task_with_attr_and_cancel(
            py,
            core.run_dml_async(sql.to_string(), bound),
            |py, (rc, id)| dml_pair_to_py(py, rc, id),
            db2_error_to_py,
            self.core.cancel_callback(),
            DB2_COMPLETION_DRAINER_ATTR,
        )
        .map(|b| b.into_any().unbind())
    }

    #[pyo3(signature = (sql, parameters = None))]
    fn execute(
        &self,
        py: Python<'_>,
        sql: &str,
        parameters: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        if let Err(err) = self.core.check_usable() {
            return ready_err(py, db2_error_to_py(py, err)).map(Py::into_any);
        }
        let bound = match extract_py_params(py, parameters) {
            Ok(p) => p,
            Err(err) => return ready_err(py, db2_error_to_py(py, err)).map(Py::into_any),
        };
        let core = Arc::clone(&self.core);
        spawn_rust_db_task_with_attr_and_cancel(
            py,
            core.run_statement_async(sql.to_string(), bound),
            |py, outcome| Ok(outcome.rowcount.into_pyobject(py)?.into_any().unbind()),
            db2_error_to_py,
            self.core.cancel_callback(),
            DB2_COMPLETION_DRAINER_ATTR,
        )
        .map(|b| b.into_any().unbind())
    }

    fn execute_many(
        &self,
        py: Python<'_>,
        sql: &str,
        parameter_sets: &Bound<'_, PyAny>,
    ) -> PyResult<Py<PyAny>> {
        if let Err(err) = self.core.check_usable() {
            return ready_err(py, db2_error_to_py(py, err)).map(Py::into_any);
        }
        let sets = match extract_py_param_sets(py, parameter_sets) {
            Ok(s) => s,
            Err(err) => return ready_err(py, db2_error_to_py(py, err)).map(Py::into_any),
        };
        let core = Arc::clone(&self.core);
        spawn_rust_db_task_with_attr_and_cancel(
            py,
            core.run_many_async(sql.to_string(), sets),
            |py, affected| Ok(affected.into_pyobject(py)?.into_any().unbind()),
            db2_error_to_py,
            self.core.cancel_callback(),
            DB2_COMPLETION_DRAINER_ATTR,
        )
        .map(|b| b.into_any().unbind())
    }

    #[pyo3(signature = (isolation_level = None))]
    fn begin(&self, py: Python<'_>, isolation_level: Option<&str>) -> PyResult<Py<PyAny>> {
        if let Err(err) = self.core.check_usable() {
            return ready_err(py, db2_error_to_py(py, err)).map(Py::into_any);
        }
        let core = Arc::clone(&self.core);
        let iso = isolation_level.map(str::to_string);
        spawn_rust_db_task_with_attr_and_cancel(
            py,
            core.begin_async(iso),
            |py, ()| Ok(py.None()),
            db2_error_to_py,
            self.core.cancel_callback(),
            DB2_COMPLETION_DRAINER_ATTR,
        )
        .map(|b| b.into_any().unbind())
    }

    fn commit(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        if let Err(err) = self.core.check_usable() {
            return ready_err(py, db2_error_to_py(py, err)).map(Py::into_any);
        }
        let core = Arc::clone(&self.core);
        spawn_rust_db_task_with_attr_and_cancel(
            py,
            core.commit_async(),
            |py, ()| Ok(py.None()),
            db2_error_to_py,
            self.core.cancel_callback(),
            DB2_COMPLETION_DRAINER_ATTR,
        )
        .map(|b| b.into_any().unbind())
    }

    fn rollback(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        if let Err(err) = self.core.check_usable() {
            return ready_err(py, db2_error_to_py(py, err)).map(Py::into_any);
        }
        let core = Arc::clone(&self.core);
        spawn_rust_db_task_with_attr_and_cancel(
            py,
            core.rollback_async(),
            |py, ()| Ok(py.None()),
            db2_error_to_py,
            self.core.cancel_callback(),
            DB2_COMPLETION_DRAINER_ATTR,
        )
        .map(|b| b.into_any().unbind())
    }

    fn savepoint(&self, py: Python<'_>, name: &str) -> PyResult<Py<PyAny>> {
        if let Err(err) = self.core.check_usable() {
            return ready_err(py, db2_error_to_py(py, err)).map(Py::into_any);
        }
        let core = Arc::clone(&self.core);
        spawn_rust_db_task_with_attr_and_cancel(
            py,
            core.savepoint_async(name.to_string()),
            |py, ()| Ok(py.None()),
            db2_error_to_py,
            self.core.cancel_callback(),
            DB2_COMPLETION_DRAINER_ATTR,
        )
        .map(|b| b.into_any().unbind())
    }

    fn rollback_to_savepoint(&self, py: Python<'_>, name: &str) -> PyResult<Py<PyAny>> {
        if let Err(err) = self.core.check_usable() {
            return ready_err(py, db2_error_to_py(py, err)).map(Py::into_any);
        }
        let core = Arc::clone(&self.core);
        spawn_rust_db_task_with_attr_and_cancel(
            py,
            core.rollback_to_savepoint_async(name.to_string()),
            |py, ()| Ok(py.None()),
            db2_error_to_py,
            self.core.cancel_callback(),
            DB2_COMPLETION_DRAINER_ATTR,
        )
        .map(|b| b.into_any().unbind())
    }

    fn release_savepoint(&self, py: Python<'_>, name: &str) -> PyResult<Py<PyAny>> {
        if let Err(err) = self.core.check_usable() {
            return ready_err(py, db2_error_to_py(py, err)).map(Py::into_any);
        }
        let core = Arc::clone(&self.core);
        spawn_rust_db_task_with_attr_and_cancel(
            py,
            core.release_savepoint_async(name.to_string()),
            |py, ()| Ok(py.None()),
            db2_error_to_py,
            self.core.cancel_callback(),
            DB2_COMPLETION_DRAINER_ATTR,
        )
        .map(|b| b.into_any().unbind())
    }

    #[pyo3(signature = (sql, parameters = None))]
    fn select_to_arrow(
        &self,
        py: Python<'_>,
        sql: &str,
        parameters: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        if let Err(err) = self.core.check_usable() {
            return ready_err(py, db2_error_to_py(py, err)).map(Py::into_any);
        }
        let bound = match extract_py_params(py, parameters) {
            Ok(p) => p,
            Err(err) => return ready_err(py, db2_error_to_py(py, err)).map(Py::into_any),
        };
        let core = Arc::clone(&self.core);
        spawn_rust_db_task_with_attr_and_cancel(
            py,
            core.select_to_arrow_async(sql.to_string(), bound),
            arrow_part_to_py_cursor,
            db2_error_to_py,
            self.core.cancel_callback(),
            DB2_COMPLETION_DRAINER_ATTR,
        )
        .map(|b| b.into_any().unbind())
    }

    #[pyo3(signature = (sql, parameters = None, batch_size = 1024))]
    fn stream_arrow_batches(
        &self,
        py: Python<'_>,
        sql: &str,
        parameters: Option<&Bound<'_, PyAny>>,
        batch_size: usize,
    ) -> PyResult<Py<PyAny>> {
        if let Err(err) = self.core.check_usable() {
            return ready_err(py, db2_error_to_py(py, err)).map(Py::into_any);
        }
        let bound = match extract_py_params(py, parameters) {
            Ok(p) => p,
            Err(err) => return ready_err(py, db2_error_to_py(py, err)).map(Py::into_any),
        };
        let core = Arc::clone(&self.core);
        let owner = Arc::clone(&self.core);
        let eff_batch = batch_size.max(1);
        spawn_rust_db_task_with_attr_and_cancel(
            py,
            core.open_arrow_stream_async(sql.to_string(), bound, eff_batch),
            move |py, chan| {
                let stream = AsyncDB2ArrowStream::new(chan, Some(owner));
                Ok(Py::new(py, stream)?.into_any())
            },
            db2_error_to_py,
            self.core.cancel_callback(),
            DB2_COMPLETION_DRAINER_ATTR,
        )
        .map(|b| b.into_any().unbind())
    }

    #[pyo3(signature = (sql, parameters = None, column_index = 0))]
    fn stream_lob(
        &self,
        py: Python<'_>,
        sql: &str,
        parameters: Option<&Bound<'_, PyAny>>,
        column_index: usize,
    ) -> PyResult<Py<PyAny>> {
        if let Err(err) = self.core.check_usable() {
            return ready_err(py, db2_error_to_py(py, err)).map(Py::into_any);
        }
        let bound = match extract_py_params(py, parameters) {
            Ok(p) => p,
            Err(err) => return ready_err(py, db2_error_to_py(py, err)).map(Py::into_any),
        };
        let core = Arc::clone(&self.core);
        let owner = Arc::clone(&self.core);
        spawn_rust_db_task_with_attr_and_cancel(
            py,
            core.open_lob_stream_async(sql.to_string(), bound, column_index),
            move |py, chan| {
                let reader = AsyncDB2LobReader::new(chan, Some(owner));
                Ok(Py::new(py, reader)?.into_any())
            },
            db2_error_to_py,
            self.core.cancel_callback(),
            DB2_COMPLETION_DRAINER_ATTR,
        )
        .map(|b| b.into_any().unbind())
    }

    fn lease_stats(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        lease_stats_to_py(py, &self.core.broker)
    }

    fn statement_cache_stats(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        stmt_cache_stats_to_py(py, &self.core.broker)
    }

    fn __aenter__(slf: Py<Self>, py: Python<'_>) -> PyResult<Py<ReadyAwaitable>> {
        match slf.get().core.check_usable() {
            Ok(()) => ready_ok(py, slf.into_any()),
            Err(err) => ready_err(py, db2_error_to_py(py, err)),
        }
    }

    #[pyo3(signature = (exc_type = None, exc_val = None, exc_tb = None))]
    fn __aexit__(
        &self,
        py: Python<'_>,
        exc_type: Option<&Bound<'_, PyAny>>,
        exc_val: Option<&Bound<'_, PyAny>>,
        exc_tb: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        let _ = (exc_type, exc_val, exc_tb);
        self.core.lease.release(py);
        if self.core.closed.swap(true, Ordering::AcqRel) {
            let ret = false.into_pyobject(py)?.to_owned().into_any().unbind();
            return ready_ok(py, ret).map(Py::into_any);
        }
        let core = Arc::clone(&self.core);
        let aw = spawn_rust_db_task_with_attr(
            py,
            async move {
                let _ = core.close_async().await;
                Ok::<bool, Db2Error>(false)
            },
            |py, flag| Ok(flag.into_pyobject(py)?.to_owned().into_any().unbind()),
            db2_error_to_py,
            DB2_COMPLETION_DRAINER_ATTR,
        )?;
        Ok(Py::new(py, aw)?.into_any())
    }
}

#[cfg(test)]
mod tests {
    use std::ffi::CString;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::Duration;

    use pyo3::types::{PyCFunction, PyDict, PyTuple};
    use tokio::sync::{mpsc, oneshot};

    use super::*;
    use crate::config::parse_db2_dsn;
    use crate::pool::test_support::ReplayOpener;
    use crate::pool::{Db2PoolCore, Db2PoolSettings};
    use crate::py_common::run_sync_with_completion_queue;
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
    fn test_drainer_attr_is_unique_to_db2() {
        assert_eq!(
            DB2_COMPLETION_DRAINER_ATTR,
            "_vertebra_db2_completion_drainer"
        );
        assert!(DB2_COMPLETION_DRAINER_ATTR.contains("db2"));
    }

    #[test]
    fn test_async_client_repr_redacts_secrets() {
        Python::initialize();
        Python::attach(|py| {
            let client = AsyncDB2Client::new(
                py,
                Some("db2://alice:s3cr3t_async_pw@db2.local:50000/SAMPLE"),
                None,
            )
            .expect("client");
            let r = client.__repr__();
            assert!(r.starts_with("AsyncDB2Client("));
            assert!(!r.contains("s3cr3t_async_pw"));
            assert!(r.contains("db2.local"));
        });
    }

    #[test]
    fn test_async_client_close_releases_lease_once() {
        Python::initialize();
        let calls = Arc::new(AtomicUsize::new(0));
        let calls_cb = Arc::clone(&calls);
        Python::attach(|py| {
            let client = Py::new(
                py,
                AsyncDB2Client::new(py, Some("db2://alice:pw@127.0.0.1:50000/SAMPLE"), None)
                    .expect("client"),
            )
            .expect("py client");
            let cb =
                PyCFunction::new_closure(py, None, None, move |_args: &Bound<'_, PyTuple>, _| {
                    calls_cb.fetch_add(1, Ordering::SeqCst);
                    Ok::<(), PyErr>(())
                })
                .expect("cb")
                .into_any()
                .unbind();
            client.get().attach_lease(py, cb).expect("attach");

            let globals = PyDict::new(py);
            globals.set_item("client", client).expect("set client");
            let script = CString::new(concat!(
                "import asyncio\n",
                "async def main():\n",
                "    await client.close()\n",
                "    await client.close()\n",
                "    client.release_lease()\n",
                "    try:\n",
                "        await client.fetch_value('SELECT 1 FROM SYSIBM.SYSDUMMY1')\n",
                "        raise AssertionError('expected InterfaceError')\n",
                "    except Exception as exc:\n",
                "        assert type(exc).__name__ == 'InterfaceError', type(exc)\n",
                "asyncio.run(main())\n",
            ))
            .expect("cstr");
            py.run(&script, Some(&globals), None)
                .expect("run async close");
        });
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn test_async_lob_reader_tracks_closed_length_and_early_drop_pool_return() {
        Python::initialize();
        Python::attach(|py| {
            let pool = make_test_pool(1);
            let pooled = run_sync_with_completion_queue(py, {
                let p = pool.clone();
                async move { p.acquire().await.expect("acquire") }
            });
            assert_eq!(pool.metrics().borrowed_size, 1);

            let mut owned = Db2OwnedConn::Pooled(pooled);
            let (tx, rx) = mpsc::channel::<Result<Vec<u8>, Db2Error>>(1);
            let (_, conn_rx) = oneshot::channel();
            db_runtime_handle().spawn(async move {
                for i in 0..8u8 {
                    if tx.send(Ok(vec![i; 16])).await.is_err() {
                        owned.mark_broken();
                        drop(owned);
                        return;
                    }
                }
            });

            let reader =
                AsyncDB2LobReader::new(Db2LobChannel::from_channels(rx, 128, true, conn_rx), None);
            assert!(reader.is_binary());
            assert_eq!(reader.total_length(), Some(128));
            assert!(!reader.closed());

            drop(reader);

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
    fn test_async_arrow_stream_tracks_closed_and_early_drop_cleanup() {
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
            let stream = AsyncDB2ArrowStream::new(channel, None);
            assert!(!stream.closed());

            drop(stream);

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
}
