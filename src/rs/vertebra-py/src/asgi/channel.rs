//! Bounded, event-loop-local channels for protocol mounts and ASGI sessions.
use std::collections::VecDeque;
use std::sync::{Mutex, MutexGuard};

use pyo3::exceptions::{PyConnectionResetError, PyStopIteration};
use pyo3::prelude::*;
use pyo3::pyclass::{PyTraverseError, PyVisit};
use pyo3::types::{PyBytes, PyDict, PyInt};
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

impl Drop for PendingRead {
    fn drop(&mut self) {
        // A cancelled reader may never receive another notification. Unlink it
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

#[pymethods]
impl PendingRead {
    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        if let Ok(signal) = self.signal.try_lock() {
            visit.call(&*signal)?;
        }
        visit.call(&self.queue)
    }

    fn __clear__(&self) {
        let signal = self
            .signal
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        drop(signal);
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
        *self
            .signal
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(signal);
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

fn write_lines(out: &mut String, prefix: &str, value: &str) {
    // Match str.splitlines(), including lone CR and Unicode line separators.
    let mut rest = value;
    loop {
        out.push_str(prefix);
        let Some(index) = rest.find([
            '\n', '\r', '\x0b', '\x0c', '\x1c', '\x1d', '\x1e', '\u{85}', '\u{2028}', '\u{2029}',
        ]) else {
            out.push_str(rest);
            out.push_str("\r\n");
            break;
        };
        out.push_str(&rest[..index]);
        out.push_str("\r\n");
        rest = &rest[index..];
        rest = rest
            .strip_prefix("\r\n")
            .unwrap_or_else(|| &rest[rest.chars().next().unwrap().len_utf8()..]);
        if rest.is_empty() {
            break;
        }
    }
}

#[pyfunction]
pub fn encode_sse_message<'py>(
    py: Python<'py>,
    message: &Bound<'py, PyDict>,
) -> PyResult<Bound<'py, PyBytes>> {
    let data = message
        .get_item(pyo3::intern!(py, "data"))?
        .map(|v| v.str())
        .transpose()?;
    let text = data.as_ref().map(|s| s.to_str()).transpose()?.unwrap_or("");
    let comment = message
        .get_item(pyo3::intern!(py, "comment"))?
        .filter(|v| !v.is_none());
    let id = message
        .get_item(pyo3::intern!(py, "id"))?
        .filter(|v| !v.is_none());
    let event = message
        .get_item(pyo3::intern!(py, "event"))?
        .filter(|v| !v.is_none());
    let retry = message
        .get_item(pyo3::intern!(py, "retry"))?
        .filter(|v| !v.is_none());
    if text.is_empty() && comment.is_none() && id.is_none() && event.is_none() && retry.is_none() {
        return Ok(PyBytes::new(py, b""));
    }
    let mut out = String::with_capacity(text.len() + 64);
    if let Some(comment) = comment {
        write_lines(&mut out, ": ", comment.str()?.to_str()?);
    }
    for (prefix, field) in [("id: ", id), ("event: ", event)] {
        if let Some(value) = field {
            let value = value.str()?;
            let clean = value
                .to_str()?
                .chars()
                .filter(|c| !matches!(c, '\r' | '\n' | '\0'));
            let mut clean = clean.peekable();
            if clean.peek().is_some() {
                out.push_str(prefix);
                out.extend(clean);
                out.push_str("\r\n");
            }
        }
    }
    if let Some(retry) = retry
        && retry.is_instance_of::<PyInt>()
        && retry.ge(0)?
    {
        out.push_str("retry: ");
        out.push_str(retry.str()?.to_str()?);
        out.push_str("\r\n");
    }
    write_lines(&mut out, "data: ", text);
    out.push_str("\r\n");
    Ok(PyBytes::new(py, out.as_bytes()))
}
