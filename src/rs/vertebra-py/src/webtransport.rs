//! PyO3 bindings for embedded HTTP/3 WebTransport sessions and bidirectional streams.

use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex as StdMutex, MutexGuard, PoisonError, RwLock, Weak};

use bytes::{Bytes, BytesMut};
use pyo3::exceptions::{PyConnectionResetError, PyRuntimeError, PyTypeError};
use pyo3::prelude::*;
use pyo3::sync::PyOnceLock;
use pyo3::types::{PyBytes, PyList, PyWeakref, PyWeakrefMethods, PyWeakrefReference};
use tokio::sync::{Mutex as AsyncMutex, Notify, mpsc, oneshot};

use vertebra_core::bridge::{
    BatchBridge, ResponseStreamFrame, StreamDelivery, WebTransportBridgeError, WebTransportFuture,
    WebTransportRecvStreamHandle, WebTransportRecvStreamOps, WebTransportSendStreamHandle,
    WebTransportSendStreamOps, WebTransportSessionHandle, WebTransportSessionOps, WebTransportSink,
    WebTransportStreamHandle, WebTransportStreamOps,
};
use vertebra_core::ipc::{FLAG_FINAL, FLAG_HEADERS_SENT, FLAG_STREAMING};
use vertebra_core::py_async::{runtime_handle, spawn_rust_task_with_attr};
use vertebra_core::transport::iter_raw_headers;
use vertebra_core::webtransport_ipc::{
    WT_OUT_OPEN_BI, WT_OUT_OPEN_UNI, WT_OUT_STREAM_RESET, WT_OUT_STREAM_STOP_SENDING, WtInboundOp,
    decode_wt_in_op, encode_wt_out_close, encode_wt_out_datagram, encode_wt_out_open_stream,
    encode_wt_out_stream_control, encode_wt_out_stream_data,
};

use crate::request::Request;
use crate::transport::{
    ResponseSubmitter, StreamFramePart, shm_transport_initialized,
    submit_shm_stream_frames_detached,
};
use crate::{CORE_COMPLETION_DRAINER_ATTR, TaskAwaitable};

const WT_OUT_CHUNK_BYTES: usize = 32 * 1024;
const DATAGRAM_CHANNEL_CAPACITY: usize = 256;

static SHM_WT_SINK: RwLock<Option<WebTransportSink>> = RwLock::new(None);
static SHM_WT_SESSIONS: LazyLock<RwLock<HashMap<u64, Arc<ShmWebTransportSession>>>> =
    LazyLock::new(|| RwLock::new(HashMap::new()));
static INSPECT_IS_AWAITABLE: PyOnceLock<Py<PyAny>> = PyOnceLock::new();
static ASYNCIO_ENSURE_FUTURE: PyOnceLock<Py<PyAny>> = PyOnceLock::new();

fn map_wt_err(_py: Python<'_>, err: WebTransportBridgeError) -> PyErr {
    match err {
        WebTransportBridgeError::SessionClosed(id) => {
            PyConnectionResetError::new_err(format!("WebTransport session {id} is closed"))
        }
        WebTransportBridgeError::Stream(msg) => {
            if msg.contains("closed") || msg.contains("finished") || msg.contains("reset") {
                PyConnectionResetError::new_err(msg)
            } else {
                PyRuntimeError::new_err(msg)
            }
        }
        WebTransportBridgeError::Datagram(msg) | WebTransportBridgeError::Protocol(msg) => {
            PyRuntimeError::new_err(msg)
        }
    }
}

#[inline]
fn lock_unpoison<T>(mutex: &StdMutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

#[inline]
fn read_unpoison<T>(lock: &RwLock<T>) -> std::sync::RwLockReadGuard<'_, T> {
    lock.read().unwrap_or_else(PoisonError::into_inner)
}

#[inline]
fn write_unpoison<T>(lock: &RwLock<T>) -> std::sync::RwLockWriteGuard<'_, T> {
    lock.write().unwrap_or_else(PoisonError::into_inner)
}

#[inline]
fn take_channel_slot<T>(slot: &StdMutex<Option<T>>) {
    drop(lock_unpoison(slot).take());
}

struct InboundQueueState {
    chunks: VecDeque<Bytes>,
    buffered_bytes: usize,
    err: Option<String>,
}

struct BufferedStreamQueue {
    stream_id: u64,
    inbound: StdMutex<InboundQueueState>,
    inbound_eof: AtomicBool,
    inbound_notify: Notify,
    outbound_finished: AtomicBool,
    session_closed: Arc<AtomicBool>,
}

impl BufferedStreamQueue {
    fn new(stream_id: u64, session_closed: Arc<AtomicBool>) -> Self {
        Self {
            stream_id,
            inbound: StdMutex::new(InboundQueueState {
                chunks: VecDeque::new(),
                buffered_bytes: 0,
                err: None,
            }),
            inbound_eof: AtomicBool::new(false),
            inbound_notify: Notify::new(),
            outbound_finished: AtomicBool::new(false),
            session_closed,
        }
    }

    fn push_data(&self, data: &[u8], fin: bool) {
        if !data.is_empty() {
            let mut guard = lock_unpoison(&self.inbound);
            guard.buffered_bytes = guard.buffered_bytes.saturating_add(data.len());
            guard.chunks.push_back(Bytes::copy_from_slice(data));
        }
        if fin {
            self.inbound_eof.store(true, Ordering::Release);
        }
        self.inbound_notify.notify_waiters();
    }

    fn push_reset(&self, error_code: u64) {
        {
            let mut guard = lock_unpoison(&self.inbound);
            if guard.err.is_none() {
                guard.err = Some(format!("stream reset by peer ({error_code})"));
            }
        }
        self.inbound_notify.notify_waiters();
    }

    async fn recv(&self, max_bytes: usize) -> Result<Bytes, WebTransportBridgeError> {
        if max_bytes == 0 {
            return Ok(Bytes::new());
        }
        loop {
            let notified = self.inbound_notify.notified();
            tokio::pin!(notified);
            notified.as_mut().enable();
            {
                let mut guard = lock_unpoison(&self.inbound);
                if guard.buffered_bytes > 0 {
                    let take_len = max_bytes.min(guard.buffered_bytes);
                    guard.buffered_bytes -= take_len;
                    if let Some(exact) = guard.chunks.pop_front_if(|front| front.len() == take_len)
                    {
                        return Ok(exact);
                    }
                    if let Some(front) = guard.chunks.front_mut()
                        && front.len() > take_len
                    {
                        return Ok(front.split_to(take_len));
                    }
                    let mut out = BytesMut::with_capacity(take_len);
                    let mut remaining = take_len;
                    while remaining > 0 {
                        let Some(front) = guard.chunks.front_mut() else {
                            break;
                        };
                        if front.len() <= remaining {
                            remaining -= front.len();
                            out.extend_from_slice(front);
                            guard.chunks.pop_front();
                        } else {
                            out.extend_from_slice(&front.split_to(remaining));
                            remaining = 0;
                        }
                    }
                    return Ok(out.freeze());
                }
                if let Some(ref msg) = guard.err {
                    return Err(WebTransportBridgeError::Stream(msg.clone()));
                }
                if self.inbound_eof.load(Ordering::Acquire) {
                    return Ok(Bytes::new());
                }
                if self.session_closed.load(Ordering::Acquire) {
                    return Err(WebTransportBridgeError::Stream(
                        "stream closed by peer".to_string(),
                    ));
                }
            }
            notified.await;
        }
    }
}

macro_rules! accept_channel_future {
    ($self:ident, $rx:ident) => {
        Box::pin(async move {
            let mut guard = $self.$rx.lock().await;
            guard
                .recv()
                .await
                .ok_or(WebTransportBridgeError::SessionClosed($self.session_id))
        })
    };
}

macro_rules! impl_wt_recv_ops {
    ($ty:ty, |$s:ident| $queue:expr, |$rs:ident, $code:ident| $stop:expr) => {
        impl WebTransportRecvStreamOps for $ty {
            fn stream_id(&self) -> u64 {
                let $s = self;
                ($queue).stream_id
            }

            fn recv(
                self: Arc<Self>,
                max_bytes: usize,
            ) -> WebTransportFuture<Result<Bytes, WebTransportBridgeError>> {
                Box::pin(async move {
                    let $s = &*self;
                    ($queue).recv(max_bytes).await
                })
            }

            fn stop_sending(
                self: Arc<Self>,
                $code: u64,
            ) -> WebTransportFuture<Result<(), WebTransportBridgeError>> {
                let $rs = self;
                Box::pin(async move { $stop })
            }
        }
    };
}

macro_rules! impl_wt_send_ops {
    ($ty:ty, |$s:ident| $queue:expr, send: |$ss:ident, $data:ident| $send:expr, finish: |$fs:ident| $finish:expr, reset: |$xs:ident, $code:ident| $reset:expr) => {
        impl WebTransportSendStreamOps for $ty {
            fn stream_id(&self) -> u64 {
                let $s = self;
                ($queue).stream_id
            }

            fn send(
                self: Arc<Self>,
                $data: Bytes,
            ) -> WebTransportFuture<Result<(), WebTransportBridgeError>> {
                let $ss = self;
                Box::pin(async move { $send })
            }

            fn finish(self: Arc<Self>) -> WebTransportFuture<Result<(), WebTransportBridgeError>> {
                let $fs = self;
                Box::pin(async move { $finish })
            }

            fn reset(
                self: Arc<Self>,
                $code: u64,
            ) -> WebTransportFuture<Result<(), WebTransportBridgeError>> {
                let $xs = self;
                Box::pin(async move { $reset })
            }
        }
    };
}

macro_rules! impl_wt_bidi_ops {
    ($ty:ty, |$s:ident| $queue:expr, send: |$ss:ident, $data:ident| $send:expr, finish: |$fs:ident| $finish:expr) => {
        impl WebTransportStreamOps for $ty {
            fn stream_id(&self) -> u64 {
                let $s = self;
                ($queue).stream_id
            }

            fn recv(
                self: Arc<Self>,
                max_bytes: usize,
            ) -> WebTransportFuture<Result<Bytes, WebTransportBridgeError>> {
                Box::pin(async move {
                    let $s = &*self;
                    ($queue).recv(max_bytes).await
                })
            }

            fn send(
                self: Arc<Self>,
                $data: Bytes,
            ) -> WebTransportFuture<Result<(), WebTransportBridgeError>> {
                let $ss = self;
                Box::pin(async move { $send })
            }

            fn finish(self: Arc<Self>) -> WebTransportFuture<Result<(), WebTransportBridgeError>> {
                let $fs = self;
                Box::pin(async move { $finish })
            }
        }
    };
}

fn extract_buffer_bytes(py: Python<'_>, data: &Bound<'_, PyAny>) -> PyResult<Bytes> {
    if let Ok(py_bytes) = data.cast::<PyBytes>() {
        return Ok(Bytes::copy_from_slice(py_bytes.as_bytes()));
    }
    crate::response::extract_byte_buffer(py, data)
}

fn spawn_wt_task<T, F, M>(py: Python<'_>, fut: F, map_ok: M) -> PyResult<TaskAwaitable>
where
    T: Send + 'static,
    F: Future<Output = Result<T, WebTransportBridgeError>> + Send + 'static,
    M: FnOnce(Python<'_>, T) -> PyResult<Py<PyAny>> + Send + 'static,
{
    spawn_rust_task_with_attr(py, fut, map_ok, map_wt_err, CORE_COMPLETION_DRAINER_ATTR)
}

fn spawn_wt_unit_task<F>(py: Python<'_>, fut: F) -> PyResult<TaskAwaitable>
where
    F: Future<Output = Result<(), WebTransportBridgeError>> + Send + 'static,
{
    spawn_wt_task(py, fut, |py, ()| Ok(py.None()))
}

fn spawn_wt_bytes_task<F>(py: Python<'_>, fut: F) -> PyResult<TaskAwaitable>
where
    F: Future<Output = Result<Bytes, WebTransportBridgeError>> + Send + 'static,
{
    spawn_wt_task(py, fut, |py, bytes| {
        Ok(PyBytes::new(py, &bytes).into_any().unbind())
    })
}

/// Bidirectional WebTransport stream exposed to Python `asyncio` handlers.
#[pyclass(
    name = "WebTransportStream",
    module = "vertebra._vertebra",
    frozen,
    immutable_type
)]
pub struct WebTransportStream {
    inner: WebTransportStreamHandle,
}

#[pymethods]
impl WebTransportStream {
    #[getter]
    fn stream_id(&self) -> u64 {
        self.inner.stream_id()
    }

    #[pyo3(signature = (max_bytes=65536))]
    fn recv<'py>(&self, py: Python<'py>, max_bytes: usize) -> PyResult<TaskAwaitable> {
        let stream = Arc::clone(&self.inner);
        spawn_wt_bytes_task(py, async move { stream.recv(max_bytes).await })
    }

    fn send<'py>(&self, py: Python<'py>, data: &Bound<'_, PyAny>) -> PyResult<TaskAwaitable> {
        let payload = extract_buffer_bytes(py, data)?;
        let stream = Arc::clone(&self.inner);
        spawn_wt_unit_task(py, async move { stream.send(payload).await })
    }

    fn finish<'py>(&self, py: Python<'py>) -> PyResult<TaskAwaitable> {
        let stream = Arc::clone(&self.inner);
        spawn_wt_unit_task(py, async move { stream.finish().await })
    }
}

/// Incoming client-initiated unidirectional WebTransport stream exposed to Python `asyncio` handlers.
#[pyclass(
    name = "WebTransportRecvStream",
    module = "vertebra._vertebra",
    frozen,
    immutable_type
)]
pub struct WebTransportRecvStream {
    inner: WebTransportRecvStreamHandle,
}

#[pymethods]
impl WebTransportRecvStream {
    #[getter]
    fn stream_id(&self) -> u64 {
        self.inner.stream_id()
    }

    #[pyo3(signature = (max_bytes=65536))]
    fn recv<'py>(&self, py: Python<'py>, max_bytes: usize) -> PyResult<TaskAwaitable> {
        let stream = Arc::clone(&self.inner);
        spawn_wt_bytes_task(py, async move { stream.recv(max_bytes).await })
    }

    #[pyo3(signature = (error_code=0))]
    fn stop_sending<'py>(&self, py: Python<'py>, error_code: u64) -> PyResult<TaskAwaitable> {
        let stream = Arc::clone(&self.inner);
        spawn_wt_unit_task(py, async move { stream.stop_sending(error_code).await })
    }
}

/// Outgoing server-initiated unidirectional WebTransport stream exposed to Python `asyncio` handlers.
#[pyclass(
    name = "WebTransportSendStream",
    module = "vertebra._vertebra",
    frozen,
    immutable_type
)]
pub struct WebTransportSendStream {
    inner: WebTransportSendStreamHandle,
}

#[pymethods]
impl WebTransportSendStream {
    #[getter]
    fn stream_id(&self) -> u64 {
        self.inner.stream_id()
    }

    fn send<'py>(&self, py: Python<'py>, data: &Bound<'_, PyAny>) -> PyResult<TaskAwaitable> {
        let payload = extract_buffer_bytes(py, data)?;
        let stream = Arc::clone(&self.inner);
        spawn_wt_unit_task(py, async move { stream.send(payload).await })
    }

    fn finish<'py>(&self, py: Python<'py>) -> PyResult<TaskAwaitable> {
        let stream = Arc::clone(&self.inner);
        spawn_wt_unit_task(py, async move { stream.finish().await })
    }

    #[pyo3(signature = (error_code=0))]
    fn reset<'py>(&self, py: Python<'py>, error_code: u64) -> PyResult<TaskAwaitable> {
        let stream = Arc::clone(&self.inner);
        spawn_wt_unit_task(py, async move { stream.reset(error_code).await })
    }
}

/// Accepted HTTP/3 WebTransport session exposed to Python `asyncio` handlers.
#[pyclass(
    name = "WebTransportSession",
    module = "vertebra._vertebra",
    frozen,
    immutable_type
)]
pub struct WebTransportSession {
    inner: WebTransportSessionHandle,
}

#[pymethods]
impl WebTransportSession {
    #[getter]
    fn session_id(&self) -> u64 {
        self.inner.session_id()
    }

    #[getter]
    fn path(&self) -> &str {
        self.inner.path()
    }

    #[getter]
    fn headers<'py>(&self, py: Python<'py>) -> PyResult<Py<PyAny>> {
        let pairs: Vec<(Bound<'py, PyBytes>, Bound<'py, PyBytes>)> = self
            .inner
            .headers()
            .iter()
            .map(|(k, v)| (PyBytes::new(py, k), PyBytes::new(py, v)))
            .collect();
        Ok(PyList::new(py, pairs)?.into_any().unbind())
    }

    fn accept_bi<'py>(&self, py: Python<'py>) -> PyResult<TaskAwaitable> {
        let session = Arc::clone(&self.inner);
        spawn_wt_task(py, async move { session.accept_bi().await }, |py, inner| {
            Ok(Py::new(py, WebTransportStream { inner })?.into_any())
        })
    }

    fn open_bi<'py>(&self, py: Python<'py>) -> PyResult<TaskAwaitable> {
        let session = Arc::clone(&self.inner);
        spawn_wt_task(py, async move { session.open_bi().await }, |py, inner| {
            Ok(Py::new(py, WebTransportStream { inner })?.into_any())
        })
    }

    fn accept_uni<'py>(&self, py: Python<'py>) -> PyResult<TaskAwaitable> {
        let session = Arc::clone(&self.inner);
        spawn_wt_task(
            py,
            async move { session.accept_uni().await },
            |py, inner| Ok(Py::new(py, WebTransportRecvStream { inner })?.into_any()),
        )
    }

    fn open_uni<'py>(&self, py: Python<'py>) -> PyResult<TaskAwaitable> {
        let session = Arc::clone(&self.inner);
        spawn_wt_task(py, async move { session.open_uni().await }, |py, inner| {
            Ok(Py::new(py, WebTransportSendStream { inner })?.into_any())
        })
    }

    fn recv_datagram<'py>(&self, py: Python<'py>) -> PyResult<TaskAwaitable> {
        let session = Arc::clone(&self.inner);
        spawn_wt_bytes_task(py, async move { session.recv_datagram().await })
    }

    fn send_datagram(&self, py: Python<'_>, data: &Bound<'_, PyAny>) -> PyResult<()> {
        let payload = extract_buffer_bytes(py, data)?;
        let session = Arc::clone(&self.inner);
        py.detach(move || session.send_datagram(&payload))
            .map_err(|err| map_wt_err(py, err))
    }

    #[pyo3(signature = (error_code=0, reason=""))]
    fn close<'py>(
        &self,
        py: Python<'py>,
        error_code: u32,
        reason: &str,
    ) -> PyResult<TaskAwaitable> {
        let session = Arc::clone(&self.inner);
        let owned_reason = reason.to_string();
        spawn_wt_unit_task(
            py,
            async move { session.close(error_code, owned_reason).await },
        )
    }
}

struct WebTransportTrampolineState {
    handler: Py<PyAny>,
    session: Py<WebTransportSession>,
    weak_loop: Py<PyWeakref>,
}

#[pyclass(
    name = "_WebTransportSessionTrampoline",
    module = "vertebra._vertebra",
    frozen,
    immutable_type
)]
struct WebTransportSessionTrampoline {
    state: StdMutex<Option<WebTransportTrampolineState>>,
}

#[pymethods]
impl WebTransportSessionTrampoline {
    fn __call__(&self, py: Python<'_>) -> PyResult<()> {
        let Some(st) = lock_unpoison(&self.state).take() else {
            return Ok(());
        };
        let result = st.handler.bind(py).call1((st.session.bind(py),))?;
        let is_awaitable_fn =
            INSPECT_IS_AWAITABLE.get_or_try_init(py, || -> PyResult<Py<PyAny>> {
                let inspect = py.import(pyo3::intern!(py, "inspect"))?;
                Ok(inspect.getattr(pyo3::intern!(py, "isawaitable"))?.unbind())
            })?;
        let is_awaitable: bool = is_awaitable_fn.bind(py).call1((&result,))?.extract()?;
        if is_awaitable {
            let loop_open = st.weak_loop.bind(py).upgrade().is_some_and(|loop_bound| {
                !loop_bound
                    .call_method0(pyo3::intern!(py, "is_closed"))
                    .and_then(|v| v.extract::<bool>())
                    .unwrap_or(true)
            });
            if loop_open {
                let ensure_future =
                    ASYNCIO_ENSURE_FUTURE.get_or_try_init(py, || -> PyResult<Py<PyAny>> {
                        let asyncio = py.import(pyo3::intern!(py, "asyncio"))?;
                        Ok(asyncio
                            .getattr(pyo3::intern!(py, "ensure_future"))?
                            .unbind())
                    })?;
                let _ = ensure_future.bind(py).call1((&result,))?;
            } else if let Ok(close_fn) = result.getattr(pyo3::intern!(py, "close")) {
                let _ = close_fn.call0();
            }
        }
        Ok(())
    }

    fn __traverse__(
        &self,
        visit: pyo3::pyclass::PyVisit<'_>,
    ) -> Result<(), pyo3::pyclass::PyTraverseError> {
        if let Ok(guard) = self.state.try_lock()
            && let Some(ref st) = *guard
        {
            visit.call(&st.handler)?;
            visit.call(&st.session)?;
            visit.call(&st.weak_loop)?;
        }
        Ok(())
    }

    fn __clear__(&self) {
        let st = lock_unpoison(&self.state).take();
        drop(st);
    }
}

/// Register or clear the Python WebTransport session handler for `BatchBridge` or SHM workers.
#[pyfunction]
#[pyo3(name = "register_webtransport_handler", signature = (handler=None, r#loop=None))]
pub fn register_webtransport_handler(
    py: Python<'_>,
    handler: Option<Py<PyAny>>,
    r#loop: Option<Bound<'_, PyAny>>,
) -> PyResult<()> {
    let is_shm = shm_transport_initialized();
    let bridge = if is_shm { None } else { BatchBridge::get() };
    if !is_shm && bridge.is_none() {
        return Err(PyRuntimeError::new_err(
            "transport not initialized; call init_transport() first",
        ));
    }
    let Some(handler_cb) = handler else {
        if is_shm {
            clear_shm_webtransport_sink();
        }
        if let Some(bridge) = bridge {
            bridge.clear_webtransport_sink();
        }
        return Ok(());
    };
    if !handler_cb.bind(py).is_callable() {
        return Err(PyTypeError::new_err(
            "webtransport handler must be callable",
        ));
    }

    let loop_bound = match r#loop {
        Some(obj) if !obj.is_none() => obj,
        _ => crate::asgi::batch::asyncio_get_running_loop(py)?,
    };
    let weak_loop = PyWeakrefReference::new(&loop_bound)?
        .into_any()
        .cast_into::<PyWeakref>()?
        .unbind();

    let sink: WebTransportSink = Arc::new(move |session_handle: WebTransportSessionHandle| {
        let _ = Python::try_attach(|py| {
            let Some(loop_bound) = weak_loop.bind(py).upgrade() else {
                return;
            };
            let is_closed = loop_bound
                .call_method0("is_closed")
                .and_then(|v| v.extract::<bool>())
                .unwrap_or(true);
            if is_closed {
                return;
            }
            let Ok(py_session) = Py::new(
                py,
                WebTransportSession {
                    inner: session_handle,
                },
            ) else {
                return;
            };
            let Ok(trampoline) = Py::new(
                py,
                WebTransportSessionTrampoline {
                    state: StdMutex::new(Some(WebTransportTrampolineState {
                        handler: handler_cb.clone_ref(py),
                        session: py_session,
                        weak_loop: weak_loop.clone_ref(py),
                    })),
                },
            ) else {
                return;
            };
            let _ = loop_bound.call_method1("call_soon_threadsafe", (trampoline,));
        });
    });

    if is_shm {
        set_shm_webtransport_sink(sink);
    } else if let Some(bridge) = bridge {
        bridge.set_webtransport_sink(sink);
    }

    Ok(())
}

#[pyfunction]
#[pyo3(name = "has_webtransport_handler")]
fn has_webtransport_handler_py() -> bool {
    if shm_transport_initialized() {
        return has_shm_webtransport_sink();
    }
    has_shm_webtransport_sink()
        || BatchBridge::get().is_some_and(BatchBridge::has_webtransport_sink)
}

#[pyfunction]
#[pyo3(name = "handle_webtransport_request")]
fn handle_webtransport_request_py(py: Python<'_>, req: &Bound<'_, Request>) -> PyResult<()> {
    handle_webtransport_request(py, req)
}

#[pyfunction]
#[pyo3(name = "close_webtransport_sessions")]
fn close_webtransport_sessions_py(py: Python<'_>) {
    py.detach(close_all_shm_sessions);
}

struct SyntheticStreamState {
    queue: BufferedStreamQueue,
    outbound: StdMutex<Vec<u8>>,
    stop_error: StdMutex<Option<u64>>,
    reset_error: StdMutex<Option<u64>>,
}

impl SyntheticStreamState {
    fn new(stream_id: u64, session_closed: Arc<AtomicBool>) -> Self {
        Self {
            queue: BufferedStreamQueue::new(stream_id, session_closed),
            outbound: StdMutex::new(Vec::new()),
            stop_error: StdMutex::new(None),
            reset_error: StdMutex::new(None),
        }
    }

    fn send_bytes(&self, data: Bytes) -> Result<(), WebTransportBridgeError> {
        if self.queue.session_closed.load(Ordering::Acquire) {
            return Err(WebTransportBridgeError::Stream(
                "stream closed by peer".to_string(),
            ));
        }
        if self.queue.outbound_finished.load(Ordering::Acquire) {
            return Err(WebTransportBridgeError::Stream(
                "stream already finished".to_string(),
            ));
        }
        lock_unpoison(&self.outbound).extend_from_slice(&data);
        Ok(())
    }

    fn finish_outbound(&self) -> Result<(), WebTransportBridgeError> {
        if self.queue.session_closed.load(Ordering::Acquire) {
            return Err(WebTransportBridgeError::Stream(
                "stream closed by peer".to_string(),
            ));
        }
        self.queue.outbound_finished.store(true, Ordering::Release);
        Ok(())
    }
}

impl_wt_recv_ops!(SyntheticStreamState, |s| &s.queue, |this, error_code| {
    *lock_unpoison(&this.stop_error) = Some(error_code);
    Ok(())
});

impl_wt_send_ops!(
    SyntheticStreamState,
    |s| &s.queue,
    send: |this, data| this.send_bytes(data),
    finish: |this| this.finish_outbound(),
    reset: |this, error_code| {
        this.queue.outbound_finished.store(true, Ordering::Release);
        *lock_unpoison(&this.reset_error) = Some(error_code);
        Ok(())
    }
);

impl_wt_bidi_ops!(
    SyntheticStreamState,
    |s| &s.queue,
    send: |this, data| this.send_bytes(data),
    finish: |this| this.finish_outbound()
);

struct SyntheticSessionState {
    session_id: u64,
    path: String,
    headers: Vec<(Vec<u8>, Vec<u8>)>,
    closed: Arc<AtomicBool>,
    close_info: StdMutex<Option<(u32, String)>>,
    bidi_in_tx: StdMutex<Option<mpsc::UnboundedSender<WebTransportStreamHandle>>>,
    bidi_in_rx: AsyncMutex<mpsc::UnboundedReceiver<WebTransportStreamHandle>>,
    bidi_out_tx: StdMutex<Option<mpsc::UnboundedSender<Arc<SyntheticStreamState>>>>,
    bidi_out_rx: StdMutex<mpsc::UnboundedReceiver<Arc<SyntheticStreamState>>>,
    uni_in_tx: StdMutex<Option<mpsc::UnboundedSender<WebTransportRecvStreamHandle>>>,
    uni_in_rx: AsyncMutex<mpsc::UnboundedReceiver<WebTransportRecvStreamHandle>>,
    uni_out_tx: StdMutex<Option<mpsc::UnboundedSender<Arc<SyntheticStreamState>>>>,
    uni_out_rx: StdMutex<mpsc::UnboundedReceiver<Arc<SyntheticStreamState>>>,
    dgram_in_tx: StdMutex<Option<mpsc::UnboundedSender<Bytes>>>,
    dgram_in_rx: AsyncMutex<mpsc::UnboundedReceiver<Bytes>>,
    dgram_out: StdMutex<VecDeque<Bytes>>,
    next_server_stream_id: AtomicU64,
    next_server_uni_stream_id: AtomicU64,
    streams: StdMutex<Vec<Arc<SyntheticStreamState>>>,
}

impl SyntheticSessionState {
    fn new(session_id: u64, path: String, headers: Vec<(Vec<u8>, Vec<u8>)>) -> Arc<Self> {
        let (bidi_in_tx, bidi_in_rx) = mpsc::unbounded_channel();
        let (bidi_out_tx, bidi_out_rx) = mpsc::unbounded_channel();
        let (uni_in_tx, uni_in_rx) = mpsc::unbounded_channel();
        let (uni_out_tx, uni_out_rx) = mpsc::unbounded_channel();
        let (dgram_in_tx, dgram_in_rx) = mpsc::unbounded_channel();
        Arc::new(Self {
            session_id,
            path,
            headers,
            closed: Arc::new(AtomicBool::new(false)),
            close_info: StdMutex::new(None),
            bidi_in_tx: StdMutex::new(Some(bidi_in_tx)),
            bidi_in_rx: AsyncMutex::new(bidi_in_rx),
            bidi_out_tx: StdMutex::new(Some(bidi_out_tx)),
            bidi_out_rx: StdMutex::new(bidi_out_rx),
            uni_in_tx: StdMutex::new(Some(uni_in_tx)),
            uni_in_rx: AsyncMutex::new(uni_in_rx),
            uni_out_tx: StdMutex::new(Some(uni_out_tx)),
            uni_out_rx: StdMutex::new(uni_out_rx),
            dgram_in_tx: StdMutex::new(Some(dgram_in_tx)),
            dgram_in_rx: AsyncMutex::new(dgram_in_rx),
            dgram_out: StdMutex::new(VecDeque::new()),
            next_server_stream_id: AtomicU64::new(1),
            next_server_uni_stream_id: AtomicU64::new(3),
            streams: StdMutex::new(Vec::new()),
        })
    }

    fn mark_closed(&self) {
        self.closed.store(true, Ordering::Release);
        take_channel_slot(&self.bidi_in_tx);
        take_channel_slot(&self.bidi_out_tx);
        take_channel_slot(&self.uni_in_tx);
        take_channel_slot(&self.uni_out_tx);
        take_channel_slot(&self.dgram_in_tx);
        for stream in lock_unpoison(&self.streams).iter() {
            stream.queue.inbound_notify.notify_waiters();
        }
    }

    fn open_server_stream(
        &self,
        next_id: &AtomicU64,
        tx_slot: &StdMutex<Option<mpsc::UnboundedSender<Arc<SyntheticStreamState>>>>,
    ) -> Result<Arc<SyntheticStreamState>, WebTransportBridgeError> {
        if self.closed.load(Ordering::Acquire) {
            return Err(WebTransportBridgeError::SessionClosed(self.session_id));
        }
        let stream_id = next_id.fetch_add(4, Ordering::Relaxed);
        let stream = Arc::new(SyntheticStreamState::new(
            stream_id,
            Arc::clone(&self.closed),
        ));
        lock_unpoison(&self.streams).push(Arc::clone(&stream));
        let sent = lock_unpoison(tx_slot)
            .as_ref()
            .is_some_and(|tx| tx.send(Arc::clone(&stream)).is_ok());
        if !sent {
            return Err(WebTransportBridgeError::SessionClosed(self.session_id));
        }
        Ok(stream)
    }
}

impl WebTransportSessionOps for SyntheticSessionState {
    fn session_id(&self) -> u64 {
        self.session_id
    }

    fn path(&self) -> &str {
        &self.path
    }

    fn headers(&self) -> &[(Vec<u8>, Vec<u8>)] {
        &self.headers
    }

    fn accept_bi(
        self: Arc<Self>,
    ) -> WebTransportFuture<Result<WebTransportStreamHandle, WebTransportBridgeError>> {
        accept_channel_future!(self, bidi_in_rx)
    }

    fn open_bi(
        self: Arc<Self>,
    ) -> WebTransportFuture<Result<WebTransportStreamHandle, WebTransportBridgeError>> {
        Box::pin(async move {
            self.open_server_stream(&self.next_server_stream_id, &self.bidi_out_tx)
                .map(|s| s as WebTransportStreamHandle)
        })
    }

    fn accept_uni(
        self: Arc<Self>,
    ) -> WebTransportFuture<Result<WebTransportRecvStreamHandle, WebTransportBridgeError>> {
        accept_channel_future!(self, uni_in_rx)
    }

    fn open_uni(
        self: Arc<Self>,
    ) -> WebTransportFuture<Result<WebTransportSendStreamHandle, WebTransportBridgeError>> {
        Box::pin(async move {
            self.open_server_stream(&self.next_server_uni_stream_id, &self.uni_out_tx)
                .map(|s| s as WebTransportSendStreamHandle)
        })
    }

    fn recv_datagram(
        self: Arc<Self>,
    ) -> WebTransportFuture<Result<Bytes, WebTransportBridgeError>> {
        accept_channel_future!(self, dgram_in_rx)
    }

    fn send_datagram(&self, data: &[u8]) -> Result<(), WebTransportBridgeError> {
        if self.closed.load(Ordering::Acquire) {
            return Err(WebTransportBridgeError::SessionClosed(self.session_id));
        }
        let mut guard = self.dgram_out.lock().unwrap_or_else(|e| e.into_inner());
        guard.push_back(Bytes::copy_from_slice(data));
        Ok(())
    }

    fn close(
        self: Arc<Self>,
        error_code: u32,
        reason: String,
    ) -> WebTransportFuture<Result<(), WebTransportBridgeError>> {
        Box::pin(async move {
            {
                let mut info = self.close_info.lock().unwrap_or_else(|e| e.into_inner());
                if info.is_none() {
                    *info = Some((error_code, reason));
                }
            }
            self.mark_closed();
            Ok(())
        })
    }
}

#[pyclass(
    name = "SyntheticWebTransportStreamPeer",
    module = "vertebra._vertebra._testing",
    frozen,
    immutable_type
)]
struct SyntheticWebTransportStreamPeer {
    inner: Arc<SyntheticStreamState>,
}

#[pymethods]
impl SyntheticWebTransportStreamPeer {
    #[getter]
    fn stream_id(&self) -> u64 {
        self.inner.queue.stream_id
    }

    fn push_data(&self, py: Python<'_>, data: &Bound<'_, PyAny>) -> PyResult<()> {
        let payload = extract_buffer_bytes(py, data)?;
        self.inner.queue.push_data(&payload, false);
        Ok(())
    }

    fn finish_input(&self) {
        self.inner.queue.push_data(&[], true);
    }

    fn take_written<'py>(&self, py: Python<'py>) -> Py<PyBytes> {
        let mut guard = self
            .inner
            .outbound
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        let out = PyBytes::new(py, &guard);
        guard.clear();
        out.unbind()
    }

    fn is_finished(&self) -> bool {
        self.inner.queue.outbound_finished.load(Ordering::Acquire)
    }

    fn stop_error(&self) -> Option<u64> {
        *self
            .inner
            .stop_error
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }

    fn reset_error(&self) -> Option<u64> {
        *self
            .inner
            .reset_error
            .lock()
            .unwrap_or_else(|e| e.into_inner())
    }
}

#[pyclass(
    name = "SyntheticWebTransportPeer",
    module = "vertebra._vertebra._testing",
    frozen,
    immutable_type
)]
struct SyntheticWebTransportPeer {
    inner: Arc<SyntheticSessionState>,
}

#[pymethods]
impl SyntheticWebTransportPeer {
    #[pyo3(signature = (stream_id=8))]
    fn push_client_stream(&self, stream_id: u64) -> PyResult<SyntheticWebTransportStreamPeer> {
        let stream = Arc::new(SyntheticStreamState::new(
            stream_id,
            Arc::clone(&self.inner.closed),
        ));
        self.inner
            .streams
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(Arc::clone(&stream));
        let sent = {
            let guard = self
                .inner
                .bidi_in_tx
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            guard.as_ref().is_some_and(|tx| {
                tx.send(Arc::clone(&stream) as WebTransportStreamHandle)
                    .is_ok()
            })
        };
        if !sent {
            return Err(PyConnectionResetError::new_err(
                "synthetic WebTransport session is closed",
            ));
        }
        Ok(SyntheticWebTransportStreamPeer { inner: stream })
    }

    fn pop_server_stream(&self) -> Option<SyntheticWebTransportStreamPeer> {
        let mut guard = self
            .inner
            .bidi_out_rx
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        guard
            .try_recv()
            .ok()
            .map(|inner| SyntheticWebTransportStreamPeer { inner })
    }

    #[pyo3(signature = (stream_id=10))]
    fn push_client_uni_stream(&self, stream_id: u64) -> PyResult<SyntheticWebTransportStreamPeer> {
        let stream = Arc::new(SyntheticStreamState::new(
            stream_id,
            Arc::clone(&self.inner.closed),
        ));
        self.inner
            .streams
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .push(Arc::clone(&stream));
        let sent = {
            let guard = self
                .inner
                .uni_in_tx
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            guard.as_ref().is_some_and(|tx| {
                tx.send(Arc::clone(&stream) as WebTransportRecvStreamHandle)
                    .is_ok()
            })
        };
        if !sent {
            return Err(PyConnectionResetError::new_err(
                "synthetic WebTransport session is closed",
            ));
        }
        Ok(SyntheticWebTransportStreamPeer { inner: stream })
    }

    fn pop_server_uni_stream(&self) -> Option<SyntheticWebTransportStreamPeer> {
        let mut guard = self
            .inner
            .uni_out_rx
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        guard
            .try_recv()
            .ok()
            .map(|inner| SyntheticWebTransportStreamPeer { inner })
    }

    fn push_datagram(&self, py: Python<'_>, data: &Bound<'_, PyAny>) -> PyResult<()> {
        let payload = extract_buffer_bytes(py, data)?;
        let sent = {
            let guard = self
                .inner
                .dgram_in_tx
                .lock()
                .unwrap_or_else(|e| e.into_inner());
            guard.as_ref().is_some_and(|tx| tx.send(payload).is_ok())
        };
        if !sent {
            return Err(PyConnectionResetError::new_err(
                "synthetic WebTransport session is closed",
            ));
        }
        Ok(())
    }

    fn pop_sent_datagram<'py>(&self, py: Python<'py>) -> Option<Py<PyBytes>> {
        let mut guard = self
            .inner
            .dgram_out
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        guard.pop_front().map(|b| PyBytes::new(py, &b).unbind())
    }

    fn closed_info(&self) -> (bool, Option<u32>, Option<String>) {
        let is_closed = self.inner.closed.load(Ordering::Acquire);
        let info = self
            .inner
            .close_info
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone();
        match info {
            Some((code, reason)) => (is_closed, Some(code), Some(reason)),
            None => (is_closed, None, None),
        }
    }

    fn close_from_peer(&self) {
        self.inner.mark_closed();
    }
}

#[pyfunction]
#[pyo3(
    name = "synthetic_webtransport_pair",
    signature = (session_id=4, path="/wt", headers=None, submit_to_bridge=false)
)]
fn synthetic_webtransport_pair(
    py: Python<'_>,
    session_id: u64,
    path: &str,
    headers: Option<Vec<(Vec<u8>, Vec<u8>)>>,
    submit_to_bridge: bool,
) -> PyResult<(Py<PyAny>, SyntheticWebTransportPeer)> {
    let state =
        SyntheticSessionState::new(session_id, path.to_string(), headers.unwrap_or_default());
    let peer = SyntheticWebTransportPeer {
        inner: Arc::clone(&state),
    };
    if submit_to_bridge {
        let bridge = BatchBridge::get().ok_or_else(|| {
            PyRuntimeError::new_err("transport not initialized; call init_transport() first")
        })?;
        let submitted = bridge.submit_webtransport_session(state as WebTransportSessionHandle);
        let submitted_py = submitted.into_pyobject(py)?.to_owned().into_any().unbind();
        Ok((submitted_py, peer))
    } else {
        let session = Py::new(
            py,
            WebTransportSession {
                inner: state as WebTransportSessionHandle,
            },
        )?;
        Ok((session.into_any(), peer))
    }
}

pub fn register(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<WebTransportStream>()?;
    m.add_class::<WebTransportRecvStream>()?;
    m.add_class::<WebTransportSendStream>()?;
    m.add_class::<WebTransportSession>()?;
    m.add_function(wrap_pyfunction!(register_webtransport_handler, m)?)?;
    m.add_function(wrap_pyfunction!(has_webtransport_handler_py, m)?)?;
    m.add_function(wrap_pyfunction!(handle_webtransport_request_py, m)?)?;
    m.add_function(wrap_pyfunction!(close_webtransport_sessions_py, m)?)?;
    Ok(())
}

pub fn register_testing(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<SyntheticWebTransportPeer>()?;
    m.add_class::<SyntheticWebTransportStreamPeer>()?;
    m.add_function(wrap_pyfunction!(synthetic_webtransport_pair, m)?)?;
    Ok(())
}

pub(crate) fn set_shm_webtransport_sink(sink: WebTransportSink) {
    *write_unpoison(&SHM_WT_SINK) = Some(sink);
}

pub(crate) fn clear_shm_webtransport_sink() {
    *write_unpoison(&SHM_WT_SINK) = None;
}

pub(crate) fn has_shm_webtransport_sink() -> bool {
    read_unpoison(&SHM_WT_SINK).is_some()
}

fn active_wt_sink() -> Option<WebTransportSink> {
    read_unpoison(&SHM_WT_SINK).clone()
}

fn send_wt_out_record_blocking(
    open_request_id: u64,
    record: Bytes,
    final_frame: bool,
) -> Result<StreamDelivery, WebTransportBridgeError> {
    let flags = if final_frame {
        FLAG_STREAMING | FLAG_FINAL
    } else {
        FLAG_STREAMING
    };
    if shm_transport_initialized() {
        let part = StreamFramePart {
            flags,
            headers_raw: &[],
            body: &record,
        };
        return submit_shm_stream_frames_detached(open_request_id, 0, &[part])
            .map_err(|(_, err)| WebTransportBridgeError::Stream(err.to_string()));
    }
    if let Some(bridge) = BatchBridge::get() {
        return bridge
            .submit_stream_frame(ResponseStreamFrame {
                request_id: open_request_id,
                status: 0,
                flags,
                headers_raw: Bytes::new(),
                body: record,
            })
            .map_err(|err| WebTransportBridgeError::Stream(err.to_string()));
    }
    Err(WebTransportBridgeError::Stream(
        "transport disconnected".to_string(),
    ))
}

async fn send_wt_out_record(
    open_request_id: u64,
    record: Bytes,
    final_frame: bool,
) -> Result<StreamDelivery, WebTransportBridgeError> {
    tokio::task::spawn_blocking(move || {
        send_wt_out_record_blocking(open_request_id, record, final_frame)
    })
    .await
    .map_err(|err| WebTransportBridgeError::Stream(err.to_string()))?
}

struct ShmStreamBuffer {
    queue: BufferedStreamQueue,
    open_request_id: u64,
    session_id: u64,
}

impl ShmStreamBuffer {
    fn new(
        stream_id: u64,
        open_request_id: u64,
        session_id: u64,
        session_closed: Arc<AtomicBool>,
    ) -> Self {
        Self {
            queue: BufferedStreamQueue::new(stream_id, session_closed),
            open_request_id,
            session_id,
        }
    }

    async fn send_data(&self, data: Bytes) -> Result<(), WebTransportBridgeError> {
        if self.queue.session_closed.load(Ordering::Acquire) {
            return Err(WebTransportBridgeError::SessionClosed(self.session_id));
        }
        if self.queue.outbound_finished.load(Ordering::Acquire) {
            return Err(WebTransportBridgeError::Stream(
                "stream already finished".to_string(),
            ));
        }
        let mut offset = 0usize;
        while offset < data.len() {
            let end = (offset + WT_OUT_CHUNK_BYTES).min(data.len());
            let record = encode_wt_out_stream_data(self.queue.stream_id, false, &data[offset..end]);
            let delivery = send_wt_out_record(self.open_request_id, record, false).await?;
            if delivery == StreamDelivery::Closed {
                return Err(WebTransportBridgeError::Stream(
                    "stream closed by peer".to_string(),
                ));
            }
            offset = end;
        }
        Ok(())
    }

    async fn finish_send(&self) -> Result<(), WebTransportBridgeError> {
        if self.queue.session_closed.load(Ordering::Acquire) {
            return Err(WebTransportBridgeError::SessionClosed(self.session_id));
        }
        if self.queue.outbound_finished.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        let record = encode_wt_out_stream_data(self.queue.stream_id, true, &[]);
        let delivery = send_wt_out_record(self.open_request_id, record, false).await?;
        if delivery == StreamDelivery::Closed {
            return Err(WebTransportBridgeError::Stream(
                "stream closed by peer".to_string(),
            ));
        }
        Ok(())
    }

    async fn send_control(&self, op: u8, error_code: u64) -> Result<(), WebTransportBridgeError> {
        if self.queue.session_closed.load(Ordering::Acquire) {
            return Err(WebTransportBridgeError::SessionClosed(self.session_id));
        }
        let record = encode_wt_out_stream_control(op, self.queue.stream_id, error_code);
        let _ = send_wt_out_record(self.open_request_id, record, false).await?;
        Ok(())
    }
}

struct ShmWebTransportStream {
    inner: ShmStreamBuffer,
    session: Weak<ShmWebTransportSession>,
}

impl Drop for ShmWebTransportStream {
    fn drop(&mut self) {
        if let Some(session) = self.session.upgrade() {
            let mut map = lock_unpoison(&session.streams);
            if map
                .get(&self.inner.queue.stream_id)
                .is_some_and(|w| std::ptr::eq(w.as_ptr(), self))
            {
                map.remove(&self.inner.queue.stream_id);
            }
        }
    }
}

impl_wt_bidi_ops!(
    ShmWebTransportStream,
    |s| &s.inner.queue,
    send: |this, data| this.inner.send_data(data).await,
    finish: |this| this.inner.finish_send().await
);

struct ShmWebTransportRecvStream {
    inner: ShmStreamBuffer,
    session: Weak<ShmWebTransportSession>,
}

impl Drop for ShmWebTransportRecvStream {
    fn drop(&mut self) {
        if let Some(session) = self.session.upgrade() {
            let mut map = lock_unpoison(&session.recv_streams);
            if map
                .get(&self.inner.queue.stream_id)
                .is_some_and(|w| std::ptr::eq(w.as_ptr(), self))
            {
                map.remove(&self.inner.queue.stream_id);
            }
        }
    }
}

impl_wt_recv_ops!(
    ShmWebTransportRecvStream,
    |s| &s.inner.queue,
    |this, error_code| this
        .inner
        .send_control(WT_OUT_STREAM_STOP_SENDING, error_code)
        .await
);

struct ShmWebTransportSendStream {
    inner: ShmStreamBuffer,
}

impl_wt_send_ops!(
    ShmWebTransportSendStream,
    |s| &s.inner.queue,
    send: |this, data| this.inner.send_data(data).await,
    finish: |this| this.inner.finish_send().await,
    reset: |this, error_code| {
        if this.inner.queue.session_closed.load(Ordering::Acquire) {
            return Err(WebTransportBridgeError::SessionClosed(
                this.inner.session_id,
            ));
        }
        this.inner.queue.outbound_finished.store(true, Ordering::Release);
        this.inner.send_control(WT_OUT_STREAM_RESET, error_code).await
    }
);

type PendingOpenBiMap = StdMutex<
    HashMap<u64, oneshot::Sender<Result<WebTransportStreamHandle, WebTransportBridgeError>>>,
>;
type PendingOpenUniMap = StdMutex<
    HashMap<u64, oneshot::Sender<Result<WebTransportSendStreamHandle, WebTransportBridgeError>>>,
>;

pub(crate) struct ShmWebTransportSession {
    wt_conn_id: u64,
    open_request_id: u64,
    session_id: u64,
    path: String,
    headers: Vec<(Vec<u8>, Vec<u8>)>,
    closed: Arc<AtomicBool>,
    close_sent: AtomicBool,
    bidi_in_tx: StdMutex<Option<mpsc::UnboundedSender<WebTransportStreamHandle>>>,
    bidi_in_rx: AsyncMutex<mpsc::UnboundedReceiver<WebTransportStreamHandle>>,
    uni_in_tx: StdMutex<Option<mpsc::UnboundedSender<WebTransportRecvStreamHandle>>>,
    uni_in_rx: AsyncMutex<mpsc::UnboundedReceiver<WebTransportRecvStreamHandle>>,
    dgram_in_tx: StdMutex<Option<mpsc::Sender<Bytes>>>,
    dgram_in_rx: AsyncMutex<mpsc::Receiver<Bytes>>,
    next_req_seq: AtomicU64,
    pending_open_bi: PendingOpenBiMap,
    pending_open_uni: PendingOpenUniMap,
    streams: StdMutex<HashMap<u64, Weak<ShmWebTransportStream>>>,
    recv_streams: StdMutex<HashMap<u64, Weak<ShmWebTransportRecvStream>>>,
}

impl ShmWebTransportSession {
    fn new(
        wt_conn_id: u64,
        open_request_id: u64,
        session_id: u64,
        path: String,
        headers: Vec<(Vec<u8>, Vec<u8>)>,
    ) -> Arc<Self> {
        let (bidi_in_tx, bidi_in_rx) = mpsc::unbounded_channel();
        let (uni_in_tx, uni_in_rx) = mpsc::unbounded_channel();
        let (dgram_in_tx, dgram_in_rx) = mpsc::channel(DATAGRAM_CHANNEL_CAPACITY);
        Arc::new(Self {
            wt_conn_id,
            open_request_id,
            session_id,
            path,
            headers,
            closed: Arc::new(AtomicBool::new(false)),
            close_sent: AtomicBool::new(false),
            bidi_in_tx: StdMutex::new(Some(bidi_in_tx)),
            bidi_in_rx: AsyncMutex::new(bidi_in_rx),
            uni_in_tx: StdMutex::new(Some(uni_in_tx)),
            uni_in_rx: AsyncMutex::new(uni_in_rx),
            dgram_in_tx: StdMutex::new(Some(dgram_in_tx)),
            dgram_in_rx: AsyncMutex::new(dgram_in_rx),
            next_req_seq: AtomicU64::new(1),
            pending_open_bi: StdMutex::new(HashMap::new()),
            pending_open_uni: StdMutex::new(HashMap::new()),
            streams: StdMutex::new(HashMap::new()),
            recv_streams: StdMutex::new(HashMap::new()),
        })
    }

    fn mark_closed_locally(&self, peer_initiated: bool) {
        self.closed.store(true, Ordering::Release);
        if peer_initiated {
            self.close_sent.store(true, Ordering::Release);
        }
        take_channel_slot(&self.bidi_in_tx);
        take_channel_slot(&self.uni_in_tx);
        take_channel_slot(&self.dgram_in_tx);
        for (_, tx) in lock_unpoison(&self.pending_open_bi).drain() {
            let _ = tx.send(Err(WebTransportBridgeError::SessionClosed(self.session_id)));
        }
        for (_, tx) in lock_unpoison(&self.pending_open_uni).drain() {
            let _ = tx.send(Err(WebTransportBridgeError::SessionClosed(self.session_id)));
        }
        for (_, weak) in lock_unpoison(&self.streams).drain() {
            if let Some(stream) = weak.upgrade() {
                stream.inner.queue.inbound_notify.notify_waiters();
            }
        }
        for (_, weak) in lock_unpoison(&self.recv_streams).drain() {
            if let Some(stream) = weak.upgrade() {
                stream.inner.queue.inbound_notify.notify_waiters();
            }
        }
    }

    async fn open_server_stream<T>(
        &self,
        pending_map: &StdMutex<HashMap<u64, oneshot::Sender<Result<T, WebTransportBridgeError>>>>,
        op_code: u8,
    ) -> Result<T, WebTransportBridgeError> {
        if self.closed.load(Ordering::Acquire) {
            return Err(WebTransportBridgeError::SessionClosed(self.session_id));
        }
        let req_seq_id = self.next_req_seq.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        {
            let mut pending = lock_unpoison(pending_map);
            if self.closed.load(Ordering::Acquire) {
                return Err(WebTransportBridgeError::SessionClosed(self.session_id));
            }
            pending.insert(req_seq_id, tx);
        }
        let record = encode_wt_out_open_stream(op_code, req_seq_id);
        if let Err(err) = send_wt_out_record(self.open_request_id, record, false).await {
            lock_unpoison(pending_map).remove(&req_seq_id);
            return Err(err);
        }
        rx.await
            .unwrap_or_else(|_| Err(WebTransportBridgeError::SessionClosed(self.session_id)))
    }
}

impl Drop for ShmWebTransportSession {
    fn drop(&mut self) {
        self.mark_closed_locally(false);
        // `SHM_WT_SESSIONS` stores strong `Arc`s, so reaching `Drop` guarantees this
        // session is already absent and any entry for `wt_conn_id` is a newer session.
        if !self.close_sent.swap(true, Ordering::AcqRel) {
            let open_request_id = self.open_request_id;
            let record = encode_wt_out_close(0, "");
            runtime_handle().spawn_blocking(move || {
                let _ = send_wt_out_record_blocking(open_request_id, record, true);
            });
        }
    }
}

impl WebTransportSessionOps for ShmWebTransportSession {
    fn session_id(&self) -> u64 {
        self.session_id
    }

    fn path(&self) -> &str {
        &self.path
    }

    fn headers(&self) -> &[(Vec<u8>, Vec<u8>)] {
        &self.headers
    }

    fn accept_bi(
        self: Arc<Self>,
    ) -> WebTransportFuture<Result<WebTransportStreamHandle, WebTransportBridgeError>> {
        accept_channel_future!(self, bidi_in_rx)
    }

    fn open_bi(
        self: Arc<Self>,
    ) -> WebTransportFuture<Result<WebTransportStreamHandle, WebTransportBridgeError>> {
        Box::pin(async move {
            self.open_server_stream(&self.pending_open_bi, WT_OUT_OPEN_BI)
                .await
        })
    }

    fn accept_uni(
        self: Arc<Self>,
    ) -> WebTransportFuture<Result<WebTransportRecvStreamHandle, WebTransportBridgeError>> {
        accept_channel_future!(self, uni_in_rx)
    }

    fn open_uni(
        self: Arc<Self>,
    ) -> WebTransportFuture<Result<WebTransportSendStreamHandle, WebTransportBridgeError>> {
        Box::pin(async move {
            self.open_server_stream(&self.pending_open_uni, WT_OUT_OPEN_UNI)
                .await
        })
    }

    fn recv_datagram(
        self: Arc<Self>,
    ) -> WebTransportFuture<Result<Bytes, WebTransportBridgeError>> {
        accept_channel_future!(self, dgram_in_rx)
    }

    fn send_datagram(&self, data: &[u8]) -> Result<(), WebTransportBridgeError> {
        if self.closed.load(Ordering::Acquire) {
            return Err(WebTransportBridgeError::SessionClosed(self.session_id));
        }
        let record = encode_wt_out_datagram(data);
        let delivery = send_wt_out_record_blocking(self.open_request_id, record, false)
            .map_err(|err| WebTransportBridgeError::Datagram(err.to_string()))?;
        if delivery == StreamDelivery::Closed {
            self.mark_closed_locally(true);
            return Err(WebTransportBridgeError::SessionClosed(self.session_id));
        }
        Ok(())
    }

    fn close(
        self: Arc<Self>,
        error_code: u32,
        reason: String,
    ) -> WebTransportFuture<Result<(), WebTransportBridgeError>> {
        Box::pin(async move {
            self.mark_closed_locally(false);
            remove_shm_session_if_same(&self);
            if !self.close_sent.swap(true, Ordering::AcqRel) {
                let record = encode_wt_out_close(error_code, &reason);
                let _ = send_wt_out_record(self.open_request_id, record, true).await;
            }
            Ok(())
        })
    }
}

pub(crate) fn close_all_shm_sessions() {
    let sessions: Vec<Arc<ShmWebTransportSession>> = write_unpoison(&SHM_WT_SESSIONS)
        .drain()
        .map(|(_, s)| s)
        .collect();
    for session in sessions {
        session.mark_closed_locally(false);
        if !session.close_sent.swap(true, Ordering::AcqRel) {
            let record = encode_wt_out_close(1001, "Server shutting down");
            let _ = send_wt_out_record_blocking(session.open_request_id, record, true);
        }
    }
}

fn get_shm_session(wt_conn_id: u64) -> Option<Arc<ShmWebTransportSession>> {
    read_unpoison(&SHM_WT_SESSIONS).get(&wt_conn_id).cloned()
}

fn remove_shm_session_if_same(session: &Arc<ShmWebTransportSession>) {
    let removed = {
        let mut map = write_unpoison(&SHM_WT_SESSIONS);
        if map
            .get(&session.wt_conn_id)
            .is_some_and(|cur| Arc::ptr_eq(cur, session))
        {
            map.remove(&session.wt_conn_id)
        } else {
            None
        }
    };
    drop(removed);
}

#[inline]
fn submit_wt_status(py: Python<'_>, request_id: u64, status: u16) -> PyResult<()> {
    ResponseSubmitter::submit_raw_inner(py, request_id, status, b"", b"")
}

#[inline]
fn with_session_stream(
    session: &ShmWebTransportSession,
    stream_id: u64,
    evict: bool,
    f: impl FnOnce(&BufferedStreamQueue),
) -> bool {
    let bi_stream = {
        let mut map = lock_unpoison(&session.streams);
        let entry = if evict {
            map.remove(&stream_id)
        } else {
            map.get(&stream_id).cloned()
        };
        entry.and_then(|w| w.upgrade())
    };
    if let Some(stream) = bi_stream {
        f(&stream.inner.queue);
        return true;
    }
    let recv_stream = {
        let mut map = lock_unpoison(&session.recv_streams);
        let entry = if evict {
            map.remove(&stream_id)
        } else {
            map.get(&stream_id).cloned()
        };
        entry.and_then(|w| w.upgrade())
    };
    if let Some(stream) = recv_stream {
        f(&stream.inner.queue);
        return true;
    }
    false
}

pub(crate) fn handle_webtransport_request(
    py: Python<'_>,
    req: &Bound<'_, Request>,
) -> PyResult<()> {
    let req_ref = req.borrow();
    let batch = &req_ref.batch;
    let index = req_ref.index;
    let request_id = batch.node(index).correlation_id;
    let body = batch.body(index);

    match decode_wt_in_op(body) {
        Some(WtInboundOp::Open {
            wt_conn_id,
            session_id,
        }) => {
            let Some(sink) = active_wt_sink() else {
                return ResponseSubmitter::submit_raw_inner(
                    py,
                    request_id,
                    501,
                    b"",
                    b"Not Implemented",
                );
            };
            let path = match batch.query(index) {
                Some(q) if !q.is_empty() => format!("{}?{q}", batch.path(index)),
                _ => batch.path(index).to_string(),
            };
            let headers: Vec<(Vec<u8>, Vec<u8>)> = iter_raw_headers(batch.headers_raw(index))
                .map(|(k, v)| (k.to_vec(), v.to_vec()))
                .collect();
            let session =
                ShmWebTransportSession::new(wt_conn_id, request_id, session_id, path, headers);
            let prev = write_unpoison(&SHM_WT_SESSIONS).insert(wt_conn_id, Arc::clone(&session));
            drop(prev);
            if let Err(err) = ResponseSubmitter::submit_stream_frame_inner(
                py,
                request_id,
                200,
                FLAG_HEADERS_SENT | FLAG_STREAMING,
                b"",
                b"",
            ) {
                remove_shm_session_if_same(&session);
                return Err(err);
            }
            sink(session as WebTransportSessionHandle);
            Ok(())
        }
        Some(WtInboundOp::BiOpen {
            wt_conn_id,
            stream_id,
        }) => {
            let Some(session) = get_shm_session(wt_conn_id) else {
                return submit_wt_status(py, request_id, 410);
            };
            let stream = Arc::new(ShmWebTransportStream {
                inner: ShmStreamBuffer::new(
                    stream_id,
                    session.open_request_id,
                    session.session_id,
                    Arc::clone(&session.closed),
                ),
                session: Arc::downgrade(&session),
            });
            lock_unpoison(&session.streams).insert(stream_id, Arc::downgrade(&stream));
            let sent = lock_unpoison(&session.bidi_in_tx)
                .as_ref()
                .is_some_and(|tx| tx.send(stream as WebTransportStreamHandle).is_ok());
            submit_wt_status(py, request_id, if sent { 204 } else { 410 })
        }
        Some(WtInboundOp::UniOpen {
            wt_conn_id,
            stream_id,
        }) => {
            let Some(session) = get_shm_session(wt_conn_id) else {
                return submit_wt_status(py, request_id, 410);
            };
            let stream = Arc::new(ShmWebTransportRecvStream {
                inner: ShmStreamBuffer::new(
                    stream_id,
                    session.open_request_id,
                    session.session_id,
                    Arc::clone(&session.closed),
                ),
                session: Arc::downgrade(&session),
            });
            lock_unpoison(&session.recv_streams).insert(stream_id, Arc::downgrade(&stream));
            let sent = lock_unpoison(&session.uni_in_tx)
                .as_ref()
                .is_some_and(|tx| tx.send(stream as WebTransportRecvStreamHandle).is_ok());
            submit_wt_status(py, request_id, if sent { 204 } else { 410 })
        }
        Some(WtInboundOp::StreamData {
            wt_conn_id,
            stream_id,
            fin,
            data,
        }) => {
            let Some(session) = get_shm_session(wt_conn_id) else {
                return submit_wt_status(py, request_id, 410);
            };
            let found = with_session_stream(&session, stream_id, fin, |buf| {
                buf.push_data(data, fin);
            });
            submit_wt_status(py, request_id, if found { 204 } else { 410 })
        }
        Some(WtInboundOp::StreamReset {
            wt_conn_id,
            stream_id,
            error_code,
        }) => {
            let Some(session) = get_shm_session(wt_conn_id) else {
                return submit_wt_status(py, request_id, 410);
            };
            let _ = with_session_stream(&session, stream_id, true, |buf| {
                buf.push_reset(error_code);
            });
            submit_wt_status(py, request_id, 204)
        }
        Some(WtInboundOp::ServerBiOpened {
            wt_conn_id,
            req_seq_id,
            stream_id,
            ok,
            error,
        }) => {
            let Some(session) = get_shm_session(wt_conn_id) else {
                return submit_wt_status(py, request_id, 410);
            };
            let pending_tx = lock_unpoison(&session.pending_open_bi).remove(&req_seq_id);
            if let Some(tx) = pending_tx {
                let res = if ok {
                    let stream = Arc::new(ShmWebTransportStream {
                        inner: ShmStreamBuffer::new(
                            stream_id,
                            session.open_request_id,
                            session.session_id,
                            Arc::clone(&session.closed),
                        ),
                        session: Arc::downgrade(&session),
                    });
                    lock_unpoison(&session.streams).insert(stream_id, Arc::downgrade(&stream));
                    Ok(stream as WebTransportStreamHandle)
                } else {
                    Err(WebTransportBridgeError::Stream(
                        String::from_utf8_lossy(error).into_owned(),
                    ))
                };
                let _ = tx.send(res);
            }
            submit_wt_status(py, request_id, 204)
        }
        Some(WtInboundOp::ServerUniOpened {
            wt_conn_id,
            req_seq_id,
            stream_id,
            ok,
            error,
        }) => {
            let Some(session) = get_shm_session(wt_conn_id) else {
                return submit_wt_status(py, request_id, 410);
            };
            let pending_tx = lock_unpoison(&session.pending_open_uni).remove(&req_seq_id);
            if let Some(tx) = pending_tx {
                let res = if ok {
                    let stream = Arc::new(ShmWebTransportSendStream {
                        inner: ShmStreamBuffer::new(
                            stream_id,
                            session.open_request_id,
                            session.session_id,
                            Arc::clone(&session.closed),
                        ),
                    });
                    Ok(stream as WebTransportSendStreamHandle)
                } else {
                    Err(WebTransportBridgeError::Stream(
                        String::from_utf8_lossy(error).into_owned(),
                    ))
                };
                let _ = tx.send(res);
            }
            submit_wt_status(py, request_id, 204)
        }
        Some(WtInboundOp::Datagram {
            wt_conn_id,
            payload,
        }) => {
            let Some(session) = get_shm_session(wt_conn_id) else {
                return submit_wt_status(py, request_id, 410);
            };
            if let Some(tx) = lock_unpoison(&session.dgram_in_tx).as_ref() {
                let _ = tx.try_send(Bytes::copy_from_slice(payload));
            }
            submit_wt_status(py, request_id, 204)
        }
        Some(WtInboundOp::Close { wt_conn_id, .. }) => {
            let session = write_unpoison(&SHM_WT_SESSIONS).remove(&wt_conn_id);
            if let Some(session) = session {
                session.mark_closed_locally(true);
            }
            submit_wt_status(py, request_id, 204)
        }
        None => ResponseSubmitter::submit_raw_inner(
            py,
            request_id,
            400,
            b"",
            b"malformed webtransport op",
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_session(wt_conn_id: u64, session_id: u64) -> Arc<ShmWebTransportSession> {
        let session = ShmWebTransportSession::new(
            wt_conn_id,
            session_id,
            session_id,
            "/wt".to_string(),
            Vec::new(),
        );
        // Avoid touching process-global transport state when closing or dropping in unit tests.
        session.close_sent.store(true, Ordering::Release);
        session
    }

    #[tokio::test]
    async fn superseded_session_drop_close_and_rollback_keep_newer_entry() {
        let wt_conn_id = 0x7fff_5754_0000_0001;
        let first = make_session(wt_conn_id, 1);
        let weak_first = Arc::downgrade(&first);
        let _ = write_unpoison(&SHM_WT_SESSIONS).insert(wt_conn_id, first);

        let second = make_session(wt_conn_id, 2);
        let prev = write_unpoison(&SHM_WT_SESSIONS).insert(wt_conn_id, Arc::clone(&second));
        drop(prev);
        assert!(weak_first.upgrade().is_none());
        assert!(
            get_shm_session(wt_conn_id).is_some_and(|cur| Arc::ptr_eq(&cur, &second)),
            "dropping superseded session must not evict replacement"
        );

        let third = make_session(wt_conn_id, 3);
        let prev = write_unpoison(&SHM_WT_SESSIONS).insert(wt_conn_id, Arc::clone(&third));
        drop(prev);

        remove_shm_session_if_same(&second);
        assert!(
            get_shm_session(wt_conn_id).is_some_and(|cur| Arc::ptr_eq(&cur, &third)),
            "error rollback of superseded session must not evict replacement"
        );

        second.close(0, "superseded".to_string()).await.unwrap();
        assert!(
            get_shm_session(wt_conn_id).is_some_and(|cur| Arc::ptr_eq(&cur, &third)),
            "closing superseded session must not evict replacement"
        );

        third.close(0, "done".to_string()).await.unwrap();
        assert!(get_shm_session(wt_conn_id).is_none());

        let fourth = make_session(wt_conn_id, 4);
        let _ = write_unpoison(&SHM_WT_SESSIONS).insert(wt_conn_id, Arc::clone(&fourth));
        remove_shm_session_if_same(&fourth);
        assert!(get_shm_session(wt_conn_id).is_none());
    }

    #[tokio::test]
    async fn buffered_stream_queue_recv_does_not_miss_concurrent_wakeup() {
        for iter in 0..200u32 {
            let closed = Arc::new(AtomicBool::new(false));
            let queue = Arc::new(BufferedStreamQueue::new(
                u64::from(iter),
                Arc::clone(&closed),
            ));
            let reader_queue = Arc::clone(&queue);
            let reader = tokio::spawn(async move { reader_queue.recv(16).await });
            tokio::task::yield_now().await;
            queue.push_data(b"hi", true);
            let received = tokio::time::timeout(std::time::Duration::from_secs(2), reader)
                .await
                .expect("recv must not hang after concurrent push_data")
                .expect("reader task panicked")
                .expect("recv returned error");
            assert_eq!(received.as_ref(), b"hi");
        }
    }

    #[tokio::test]
    async fn shm_stream_evicts_on_eof_reset_and_drop() {
        let session = make_session(0x7fff_5754_0000_0099, 99);
        let s_eof = Arc::new(ShmWebTransportStream {
            inner: ShmStreamBuffer::new(4, 99, 99, Arc::clone(&session.closed)),
            session: Arc::downgrade(&session),
        });
        let s_reset = Arc::new(ShmWebTransportRecvStream {
            inner: ShmStreamBuffer::new(6, 99, 99, Arc::clone(&session.closed)),
            session: Arc::downgrade(&session),
        });
        let s_drop = Arc::new(ShmWebTransportStream {
            inner: ShmStreamBuffer::new(8, 99, 99, Arc::clone(&session.closed)),
            session: Arc::downgrade(&session),
        });
        lock_unpoison(&session.streams).insert(4, Arc::downgrade(&s_eof));
        lock_unpoison(&session.recv_streams).insert(6, Arc::downgrade(&s_reset));
        lock_unpoison(&session.streams).insert(8, Arc::downgrade(&s_drop));

        assert!(with_session_stream(&session, 4, true, |buf| buf.push_data(b"done", true)));
        assert!(!lock_unpoison(&session.streams).contains_key(&4));
        assert_eq!(s_eof.inner.queue.recv(16).await.unwrap().as_ref(), b"done");

        assert!(with_session_stream(&session, 6, true, |buf| buf.push_reset(7)));
        assert!(!lock_unpoison(&session.recv_streams).contains_key(&6));
        assert!(s_reset.inner.queue.recv(16).await.is_err());

        drop(s_drop);
        assert!(!lock_unpoison(&session.streams).contains_key(&8));
    }
}
