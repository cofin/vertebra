//! Bounded, event-loop-local channels for protocol mounts and ASGI sessions.
use std::collections::VecDeque;
use std::sync::{Mutex, MutexGuard};

use pyo3::exceptions::{PyConnectionResetError, PyStopIteration};
use pyo3::prelude::*;
use pyo3::pyclass::{PyTraverseError, PyVisit};
use pyo3::types::{PyBytes, PyDict};
use vertebra_core::py_async::ready_ok;

use super::get_empty_awaitable;

type Object = Py<PyAny>;

pub(crate) fn new_future(py: Python<'_>) -> PyResult<Object> {
    Ok(py
        .import(pyo3::intern!(py, "asyncio"))?
        .call_method0(pyo3::intern!(py, "get_running_loop"))?
        .call_method0(pyo3::intern!(py, "create_future"))?
        .unbind())
}

pub(crate) fn pending(py: Python<'_>, future: &Object) -> PyResult<bool> {
    Ok(!future
        .call_method0(py, pyo3::intern!(py, "done"))?
        .is_truthy(py)?)
}

fn resolve(py: Python<'_>, future: Object, value: &Object) -> PyResult<()> {
    future.call_method1(py, pyo3::intern!(py, "set_result"), (value,))?;
    Ok(())
}

#[derive(Default)]
struct State {
    items: VecDeque<Object>,
    head: Option<Object>,
    readers: Vec<Object>,
    writers: VecDeque<(Object, Object)>,
    resume: Vec<Object>,
    paused: bool,
    terminal: Option<Object>,
}

/// Both ends run on one asyncio loop. Release the mutex before calling Python,
/// including future creation and wakeups, which can invoke custom loop code.
#[pyclass(frozen, immutable_type)]
pub(crate) struct EventQueue {
    state: Mutex<State>,
    capacity: usize,
    high: usize,
    low: usize,
}

#[pymethods]
impl EventQueue {
    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        if let Ok(state) = self.state.try_lock() {
            visit.call(&state.head)?;
            visit.call(&state.terminal)?;
            for item in state
                .items
                .iter()
                .chain(&state.readers)
                .chain(&state.resume)
            {
                visit.call(item)?;
            }
            for (writer, item) in &state.writers {
                visit.call(writer)?;
                visit.call(item)?;
            }
        }
        Ok(())
    }

    fn __clear__(&self) {
        let state = std::mem::take(&mut *self.lock());
        drop(state);
    }
}

impl EventQueue {
    pub(crate) fn new(capacity: usize, high: usize, low: usize) -> Self {
        let capacity = capacity.max(1);
        let high = high.clamp(1, capacity);
        Self {
            state: Mutex::default(),
            capacity,
            high,
            low: low.min(high - 1),
        }
    }

    fn lock(&self) -> MutexGuard<'_, State> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn wake_readers(py: Python<'_>, readers: Vec<Object>) -> PyResult<()> {
        for reader in readers {
            if pending(py, &reader)? {
                resolve(py, reader, &py.None())?;
            }
        }
        Ok(())
    }

    /// Reserve a response head outside the bounded RSGI body queue.
    pub(crate) fn publish_head(&self, py: Python<'_>, head: Object) -> PyResult<()> {
        let mut state = self.lock();
        if state.terminal.is_some() || state.head.is_some() {
            return Err(PyConnectionResetError::new_err("stream closed by peer"));
        }
        state.head = Some(head);
        let readers = std::mem::take(&mut state.readers);
        drop(state);
        Self::wake_readers(py, readers)
    }

    pub(crate) fn push(
        &self,
        py: Python<'_>,
        item: Object,
        nowait: bool,
    ) -> PyResult<Option<Object>> {
        let mut state = self.lock();
        if state.terminal.is_some() {
            return Err(PyConnectionResetError::new_err("stream closed by peer"));
        }
        if state.items.len() < self.capacity {
            state.items.push_back(item);
            state.paused |= state.items.len() >= self.high;
            let readers = std::mem::take(&mut state.readers);
            drop(state);
            Self::wake_readers(py, readers)?;
            return Ok(None);
        }
        drop(state);
        if nowait {
            let full = py
                .import(pyo3::intern!(py, "asyncio"))?
                .getattr(pyo3::intern!(py, "QueueFull"))?;
            return Err(PyErr::from_value(full.call0()?));
        }
        let future = new_future(py)?;
        self.lock().writers.push_back((future.clone_ref(py), item));
        Ok(Some(future))
    }

    pub(crate) fn pop(queue: &Py<Self>, py: Python<'_>) -> PyResult<Object> {
        if let Some(item) = queue.get().try_pop(py)? {
            return Ok(ready_ok(py, item)?.into_any());
        }
        Ok(Py::new(
            py,
            PendingRead {
                queue: queue.clone_ref(py),
                signal: Mutex::new(None),
            },
        )?
        .into_any())
    }

    fn try_pop(&self, py: Python<'_>) -> PyResult<Option<Object>> {
        let mut state = self.lock();
        if let Some(head) = state.head.take() {
            return Ok(Some(head));
        }
        let Some(item) = state.items.pop_front() else {
            return Ok(state.terminal.as_ref().map(|end| end.clone_ref(py)));
        };
        while let Some((writer, next)) = state.writers.pop_front() {
            drop(state);
            if pending(py, &writer)? {
                self.lock().items.push_back(next);
                resolve(py, writer, &py.None())?;
                state = self.lock();
                break;
            }
            state = self.lock();
        }
        if state.paused && state.items.len() <= self.low {
            state.paused = false;
            let waiters = std::mem::take(&mut state.resume);
            drop(state);
            for waiter in waiters {
                if pending(py, &waiter)? {
                    resolve(py, waiter, &py.None())?;
                }
            }
        } else {
            drop(state);
        }
        Ok(Some(item))
    }

    pub(crate) fn finish(&self, py: Python<'_>, terminal: Object) -> PyResult<()> {
        let mut state = self.lock();
        if state.terminal.is_some() {
            return Ok(());
        }
        state.terminal = Some(terminal.clone_ref(py));
        let readers = std::mem::take(&mut state.readers);
        let writers = std::mem::take(&mut state.writers);
        drop(state);
        Self::wake_readers(py, readers)?;
        for (writer, _) in writers {
            if pending(py, &writer)? {
                let error = PyConnectionResetError::new_err("stream closed by peer");
                writer.call_method1(py, pyo3::intern!(py, "set_exception"), (error.value(py),))?;
            }
        }
        Ok(())
    }
}

/// A signal only announces readiness. The consumer removes the item when its task
/// actually resumes, so cancellation between notification and polling loses no data.
#[pyclass(frozen, immutable_type)]
struct PendingRead {
    queue: Py<EventQueue>,
    signal: Mutex<Option<Object>>,
}

impl PendingRead {
    fn unlink_signal(&self) {
        // A cancelled or cleared reader may never receive another notification. Unlink it
        // now, keeping the future alive until after the queue lock is released.
        let signal = self
            .signal
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        if let Some(signal) = signal {
            self.queue
                .get()
                .lock()
                .readers
                .retain(|waiter| !waiter.is(&signal));
        }
    }
}

impl Drop for PendingRead {
    fn drop(&mut self) {
        self.unlink_signal();
    }
}

#[pymethods]
impl PendingRead {
    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        if let Ok(signal) = self.signal.try_lock() {
            visit.call(&*signal)?;
        }
        visit.call(&self.queue)
    }

    fn __clear__(&self) {
        self.unlink_signal();
    }

    fn __await__(slf: Bound<'_, Self>) -> Bound<'_, Self> {
        slf
    }

    fn __iter__(slf: Bound<'_, Self>) -> Bound<'_, Self> {
        slf
    }

    fn __next__(&self, py: Python<'_>) -> PyResult<Object> {
        let prev = self
            .signal
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        drop(prev);
        if let Some(item) = self.queue.get().try_pop(py)? {
            return Err(PyStopIteration::new_err((item,)));
        }
        let signal = new_future(py)?;
        let yielded = signal
            .call_method0(py, pyo3::intern!(py, "__await__"))?
            .call_method0(py, pyo3::intern!(py, "__next__"))?;
        self.queue.get().lock().readers.push(signal.clone_ref(py));
        let prev = self
            .signal
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .replace(signal);
        drop(prev);
        Ok(yielded)
    }
}

fn sent(py: Python<'_>, waiter: Option<Object>) -> PyResult<Object> {
    match waiter {
        Some(future) => Ok(future),
        None => Ok(get_empty_awaitable(py)?.into_any()),
    }
}

/// A pair of bounded FIFO queues sharing a single event loop.
#[pyclass(module = "vertebra._vertebra", frozen, immutable_type)]
pub struct AsgiStreamChannel {
    inbound: Py<EventQueue>,
    outbound: Py<EventQueue>,
}

#[pymethods]
impl AsgiStreamChannel {
    #[new]
    #[pyo3(signature = (maxsize=256, *, high_watermark=192, low_watermark=64))]
    fn new(
        py: Python<'_>,
        maxsize: isize,
        high_watermark: isize,
        low_watermark: isize,
    ) -> PyResult<Self> {
        let capacity = maxsize.max(1) as usize;
        Ok(Self {
            inbound: Py::new(py, EventQueue::new(capacity, capacity, 0))?,
            outbound: Py::new(
                py,
                EventQueue::new(
                    capacity,
                    high_watermark.max(1) as usize,
                    low_watermark.max(0) as usize,
                ),
            )?,
        })
    }

    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        visit.call(&self.inbound)?;
        visit.call(&self.outbound)
    }

    #[getter]
    fn maxsize(&self) -> usize {
        self.outbound.get().capacity
    }

    #[getter]
    fn inbound_size(&self) -> usize {
        self.inbound.get().lock().items.len()
    }

    #[getter]
    fn outbound_size(&self) -> usize {
        self.outbound.get().lock().items.len()
    }

    #[getter]
    fn is_send_paused(&self) -> bool {
        self.outbound.get().lock().paused
    }

    #[getter]
    fn closed(&self) -> bool {
        self.inbound.get().lock().terminal.is_some()
    }

    fn push_inbound(&self, py: Python<'_>, message: Object) -> PyResult<Object> {
        sent(py, self.inbound.get().push(py, message, false)?)
    }

    fn push_inbound_nowait(&self, py: Python<'_>, message: Object) -> PyResult<()> {
        self.inbound.get().push(py, message, true)?;
        Ok(())
    }

    fn receive(&self, py: Python<'_>) -> PyResult<Object> {
        EventQueue::pop(&self.inbound, py)
    }

    fn send(&self, py: Python<'_>, message: Object) -> PyResult<Object> {
        sent(py, self.outbound.get().push(py, message, false)?)
    }

    fn pop_outbound(&self, py: Python<'_>) -> PyResult<Object> {
        EventQueue::pop(&self.outbound, py)
    }

    fn wait_until_send_resumed(&self, py: Python<'_>) -> PyResult<Object> {
        if !self.is_send_paused() {
            return Ok(get_empty_awaitable(py)?.into_any());
        }
        let waiter = new_future(py)?;
        self.outbound.get().lock().resume.push(waiter.clone_ref(py));
        Ok(waiter)
    }

    fn close_inbound(&self, py: Python<'_>) -> PyResult<()> {
        let event = PyDict::new(py);
        event.set_item(
            pyo3::intern!(py, "type"),
            pyo3::intern!(py, "http.disconnect"),
        )?;
        self.inbound.get().finish(py, event.into_any().unbind())
    }
}

/// Split an SSE field value on CRLF, LF, or standalone CR, preserving trailing empty lines.
fn for_each_sse_line(text: &str, mut emit: impl FnMut(&str)) {
    let bytes = text.as_bytes();
    let mut start = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        match bytes[i] {
            b'\r' => {
                emit(&text[start..i]);
                if i + 1 < bytes.len() && bytes[i + 1] == b'\n' {
                    i += 2;
                } else {
                    i += 1;
                }
                start = i;
            }
            b'\n' => {
                emit(&text[start..i]);
                i += 1;
                start = i;
            }
            _ => {
                i += 1;
            }
        }
    }
    emit(&text[start..]);
}

fn write_sse_field_clean(
    out: &mut Vec<u8>,
    prefix: &[u8],
    value: &Bound<'_, PyAny>,
) -> PyResult<()> {
    let text_obj = value.str()?;
    let bytes = text_obj.to_str()?.as_bytes();
    let mut wrote_prefix = false;
    let mut start = 0usize;
    for (idx, &b) in bytes.iter().enumerate() {
        if matches!(b, b'\r' | b'\n' | b'\0') {
            if idx > start {
                if !wrote_prefix {
                    out.extend_from_slice(prefix);
                    wrote_prefix = true;
                }
                out.extend_from_slice(&bytes[start..idx]);
            }
            start = idx + 1;
        }
    }
    if start < bytes.len() {
        if !wrote_prefix {
            out.extend_from_slice(prefix);
            wrote_prefix = true;
        }
        out.extend_from_slice(&bytes[start..]);
    }
    if wrote_prefix {
        out.extend_from_slice(b"\r\n");
    }
    Ok(())
}

fn write_u64_decimal(out: &mut Vec<u8>, mut value: u64) {
    if value == 0 {
        out.push(b'0');
        return;
    }
    let mut buf = [0u8; 20];
    let mut pos = buf.len();
    while value > 0 {
        pos -= 1;
        buf[pos] = b'0' + (value % 10) as u8;
        value /= 10;
    }
    out.extend_from_slice(&buf[pos..]);
}

/// Encode an SSE event dict directly into `out` using CR/LF-only SSE line splitting.
pub(crate) fn encode_sse_message_into(
    message: &Bound<'_, PyDict>,
    out: &mut Vec<u8>,
) -> PyResult<()> {
    let py = message.py();
    let data_opt = message.get_item(pyo3::intern!(py, "data"))?;
    let event_opt = message
        .get_item(pyo3::intern!(py, "event"))?
        .filter(|v| !v.is_none());
    let id_opt = message
        .get_item(pyo3::intern!(py, "id"))?
        .filter(|v| !v.is_none());
    let retry_opt = message
        .get_item(pyo3::intern!(py, "retry"))?
        .filter(|v| !v.is_none());
    let comment_opt = message
        .get_item(pyo3::intern!(py, "comment"))?
        .filter(|v| !v.is_none());

    let data_py_str = data_opt
        .filter(|v| !v.is_none())
        .map(|v| v.str())
        .transpose()?;
    let data_str = data_py_str.as_ref().map(|s| s.to_str()).transpose()?;

    if data_str.unwrap_or("").is_empty()
        && event_opt.is_none()
        && id_opt.is_none()
        && retry_opt.is_none()
        && comment_opt.is_none()
    {
        return Ok(());
    }

    if let Some(ref c) = comment_opt {
        let c_str = c.str()?;
        for_each_sse_line(c_str.to_str()?, |line| {
            out.extend_from_slice(b": ");
            out.extend_from_slice(line.as_bytes());
            out.extend_from_slice(b"\r\n");
        });
    }
    if let Some(ref id_v) = id_opt {
        write_sse_field_clean(out, b"id: ", id_v)?;
    }
    if let Some(ref ev_v) = event_opt {
        write_sse_field_clean(out, b"event: ", ev_v)?;
    }
    if let Some(ref r_v) = retry_opt
        && let Ok(retry_num) = r_v.extract::<i64>()
        && retry_num >= 0
    {
        out.extend_from_slice(b"retry: ");
        write_u64_decimal(out, retry_num as u64);
        out.extend_from_slice(b"\r\n");
    }
    if let Some(d) = data_str {
        for_each_sse_line(d, |line| {
            out.extend_from_slice(b"data: ");
            out.extend_from_slice(line.as_bytes());
            out.extend_from_slice(b"\r\n");
        });
    }
    out.extend_from_slice(b"\r\n");
    Ok(())
}

#[pyfunction]
pub fn encode_sse_message<'py>(
    py: Python<'py>,
    message: &Bound<'py, PyDict>,
) -> PyResult<Bound<'py, PyBytes>> {
    let mut out = Vec::new();
    encode_sse_message_into(message, &mut out)?;
    Ok(PyBytes::new(py, &out))
}
