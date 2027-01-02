//! Capture an RSGI 2.0 response pending root middleware approval.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use bytes::Bytes;
use pyo3::exceptions::{PyConnectionResetError, PyIOError, PyTypeError, PyValueError};
use pyo3::prelude::*;
use pyo3::pyclass::{PyTraverseError, PyVisit};
use pyo3::types::{PyBytes, PyString};

use crate::asgi::awaitables::{EmptyAwaitable, ValueAwaitable, get_empty_awaitable};
use crate::asgi::channel::EventQueue;
use crate::response::{Response, extract_buffer_bytes, read_file_range_sync};
use crate::rsgi::http::{RsgiCancelHandle, RsgiWriteDoneCallback};
use crate::rsgi::{RSGIProtocolClosed, RSGIProtocolError, RSGIReadError};

type Object = Py<PyAny>;
type DisconnectCallbacks = Option<Vec<(Arc<AtomicBool>, Object)>>;

fn event(py: Python<'_>, kind: &str, value: Object) -> PyResult<Object> {
    Ok((kind, value).into_pyobject(py)?.into_any().unbind())
}

#[pyclass(frozen, immutable_type)]
struct Stream {
    events: Py<EventQueue>,
    disconnect: Py<EventQueue>,
    disconnect_callbacks: Mutex<DisconnectCallbacks>,
    closed: AtomicBool,
    aborted: AtomicBool,
}

#[pymethods]
impl Stream {
    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        visit.call(&self.events)?;
        visit.call(&self.disconnect)?;
        if let Ok(guard) = self.disconnect_callbacks.try_lock()
            && let Some(ref cbs) = *guard
        {
            for (_, cb) in cbs {
                visit.call(cb)?;
            }
        }
        Ok(())
    }

    fn __clear__(&self) {
        let cbs = self
            .disconnect_callbacks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        drop(cbs);
    }
}

impl Stream {
    fn notify_disconnect(&self, py: Python<'_>) -> PyResult<()> {
        let callbacks = self
            .disconnect_callbacks
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        self.disconnect.get().finish(py, py.None())?;
        if let Some(callbacks) = callbacks {
            for (cancelled, cb) in callbacks {
                if !cancelled.swap(true, Ordering::AcqRel) {
                    let _ = cb.bind(py).call0();
                }
            }
        }
        Ok(())
    }

    fn close(&self, py: Python<'_>) -> PyResult<()> {
        self.closed.store(true, Ordering::Release);
        self.notify_disconnect(py)?;
        self.events.get().finish(py, event(py, "end", py.None())?)
    }

    fn abort(&self, py: Python<'_>) -> PyResult<bool> {
        if self.closed.swap(true, Ordering::AcqRel) {
            return Ok(false);
        }
        self.aborted.store(true, Ordering::Release);
        self.notify_disconnect(py)?;
        let err = RSGIProtocolClosed::new_err("RSGI response stream aborted")
            .into_value(py)
            .into_any();
        self.events.get().finish(py, event(py, "error", err)?)?;
        Ok(true)
    }
}

/// Request body chunk reader returned by `RsgiMountProtocol.reader()`.
#[pyclass(
    name = "RsgiMountReader",
    module = "vertebra._vertebra",
    frozen,
    immutable_type
)]
pub struct RsgiMountReader {
    body: Py<PyBytes>,
    eof: AtomicBool,
    iter_yielded_eof: AtomicBool,
}

#[pymethods]
impl RsgiMountReader {
    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        visit.call(&self.body)
    }

    #[pyo3(signature = (on_data=None, on_error=None))]
    fn read(
        &self,
        py: Python<'_>,
        on_data: Option<&Bound<'_, PyAny>>,
        on_error: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Object> {
        match (on_data, on_error) {
            (Some(ok_cb), Some(err_cb)) => {
                if self.eof.swap(true, Ordering::AcqRel) {
                    err_cb.call0()?;
                } else {
                    ok_cb.call1((self.body.bind(py), true))?;
                }
                RsgiCancelHandle::noop(py)
            }
            (None, None) => {
                if self.eof.swap(true, Ordering::AcqRel) {
                    return Err(RSGIReadError::new_err("request body stream ended"));
                }
                let pair = (self.body.clone_ref(py), true)
                    .into_pyobject(py)?
                    .into_any()
                    .unbind();
                Ok(ValueAwaitable::with_value(py, pair)?.into_any())
            }
            _ => Err(PyTypeError::new_err(
                "read() accepts either no arguments or both on_data and on_error callbacks",
            )),
        }
    }

    fn __aiter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __anext__(&self, py: Python<'_>) -> PyResult<Option<Py<ValueAwaitable>>> {
        if !self.eof.swap(true, Ordering::AcqRel) {
            self.iter_yielded_eof.store(true, Ordering::Release);
            return ValueAwaitable::with_value(py, self.body.clone_ref(py).into_any()).map(Some);
        }
        if self.iter_yielded_eof.load(Ordering::Acquire) {
            return Ok(None);
        }
        Err(RSGIReadError::new_err("request body stream ended"))
    }
}

/// Streaming response writer returned by `RsgiMountProtocol.writer(status, headers)`.
#[pyclass(
    name = "RsgiMountWriter",
    module = "vertebra._vertebra",
    frozen,
    immutable_type
)]
pub struct RsgiMountWriter {
    stream: Py<Stream>,
}

impl RsgiMountWriter {
    fn send(
        &self,
        py: Python<'_>,
        chunk: Bound<'_, PyBytes>,
        on_done: Option<&Bound<'_, PyAny>>,
        on_error: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Object> {
        match (on_done, on_error) {
            (Some(done_cb), Some(err_cb)) => {
                if self.stream.get().closed.load(Ordering::Acquire) {
                    err_cb.call0()?;
                    return RsgiCancelHandle::noop(py);
                }
                if !chunk.as_bytes().is_empty() {
                    let item = event(py, "chunk", chunk.into_any().unbind())?;
                    match self.stream.get().events.get().push(py, item, false) {
                        Ok(Some(waiter)) => {
                            return RsgiWriteDoneCallback::attach(
                                py,
                                waiter.bind(py),
                                done_cb,
                                err_cb,
                            );
                        }
                        Ok(None) => {}
                        Err(err) if err.is_instance_of::<PyConnectionResetError>(py) => {
                            err_cb.call0()?;
                            return RsgiCancelHandle::noop(py);
                        }
                        Err(err) => return Err(err),
                    }
                }
                done_cb.call0()?;
                RsgiCancelHandle::noop(py)
            }
            (None, None) => {
                if self.stream.get().closed.load(Ordering::Acquire) {
                    return Err(RSGIProtocolClosed::new_err(
                        "RSGI response stream is closed",
                    ));
                }
                if !chunk.as_bytes().is_empty() {
                    let item = event(py, "chunk", chunk.into_any().unbind())?;
                    match self.stream.get().events.get().push(py, item, false) {
                        Ok(Some(writer)) => return Ok(writer),
                        Ok(None) => {}
                        Err(err) if err.is_instance_of::<PyConnectionResetError>(py) => {
                            return Err(RSGIProtocolClosed::new_err(
                                "RSGI response stream is closed",
                            ));
                        }
                        Err(err) => return Err(err),
                    }
                }
                Ok(get_empty_awaitable(py)?.into_any())
            }
            _ => Err(PyTypeError::new_err(
                "write_*() accepts either no callbacks or both on_done and on_error",
            )),
        }
    }
}

#[pymethods]
impl RsgiMountWriter {
    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        visit.call(&self.stream)
    }

    #[pyo3(signature = (data, on_done=None, on_error=None))]
    fn write_bytes(
        &self,
        py: Python<'_>,
        data: &Bound<'_, PyAny>,
        on_done: Option<&Bound<'_, PyAny>>,
        on_error: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Object> {
        let chunk = match data.cast::<PyBytes>() {
            Ok(bytes) => bytes.clone(),
            Err(_) => PyBytes::new(py, &extract_buffer_bytes(py, data)?),
        };
        self.send(py, chunk, on_done, on_error)
    }

    #[pyo3(signature = (data, on_done=None, on_error=None))]
    fn write_str(
        &self,
        py: Python<'_>,
        data: &str,
        on_done: Option<&Bound<'_, PyAny>>,
        on_error: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Object> {
        self.send(py, PyBytes::new(py, data.as_bytes()), on_done, on_error)
    }

    fn abort(&self, py: Python<'_>) -> PyResult<bool> {
        self.stream.get().abort(py)
    }

    fn close(&self, py: Python<'_>) -> PyResult<()> {
        self.stream.get().close(py)
    }

    fn aclose(&self, py: Python<'_>) -> PyResult<Py<EmptyAwaitable>> {
        self.close(py)?;
        get_empty_awaitable(py)
    }
}

/// RSGI 2.0 mount protocol enforcing first-response-wins and single body consumption.
#[pyclass(
    name = "RsgiMountProtocol",
    module = "vertebra._vertebra",
    frozen,
    immutable_type
)]
pub struct RsgiMountProtocol {
    body: Py<PyBytes>,
    body_consumed: AtomicBool,
    responded: AtomicBool,
    response: Mutex<Option<Response>>,
    streaming: AtomicBool,
    stream: Py<Stream>,
}

impl RsgiMountProtocol {
    fn try_record_unary(&self, response: Response) -> PyResult<()> {
        if !(100..=599).contains(&response.status) {
            return Err(PyValueError::new_err(format!(
                "RSGI response status out of range: {}",
                response.status
            )));
        }
        if self.responded.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        *self
            .response
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(response);
        Ok(())
    }

    fn take_response(&self) -> Option<Response> {
        self.response
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
    }
}

#[pymethods]
impl RsgiMountProtocol {
    #[new]
    #[pyo3(signature = (body, *, capacity=192))]
    fn new(py: Python<'_>, body: Py<PyBytes>, capacity: usize) -> PyResult<Self> {
        Ok(Self {
            body,
            body_consumed: AtomicBool::new(false),
            responded: AtomicBool::new(false),
            response: Mutex::default(),
            streaming: AtomicBool::new(false),
            stream: Py::new(
                py,
                Stream {
                    events: Py::new(py, EventQueue::new(capacity, capacity, 0))?,
                    disconnect: Py::new(py, EventQueue::new(1, 1, 0))?,
                    disconnect_callbacks: Mutex::new(Some(Vec::new())),
                    closed: AtomicBool::new(false),
                    aborted: AtomicBool::new(false),
                },
            )?,
        })
    }

    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        visit.call(&self.body)?;
        visit.call(&self.stream)
    }

    #[pyo3(signature = (on_data=None, on_error=None))]
    fn read(
        &self,
        py: Python<'_>,
        on_data: Option<&Bound<'_, PyAny>>,
        on_error: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<Object> {
        match (on_data, on_error) {
            (Some(ok_cb), Some(_err_cb)) => {
                if self.body_consumed.swap(true, Ordering::AcqRel) {
                    return Ok(py.None());
                }
                ok_cb.call1((self.body.bind(py),))?;
                RsgiCancelHandle::noop(py)
            }
            (None, None) => {
                if self.body_consumed.swap(true, Ordering::AcqRel) {
                    return Err(RSGIProtocolError::new_err("request body already consumed"));
                }
                Ok(ValueAwaitable::with_value(py, self.body.clone_ref(py).into_any())?.into_any())
            }
            _ => Err(PyTypeError::new_err(
                "read() accepts either no arguments or both on_data and on_error callbacks",
            )),
        }
    }

    fn reader(&self, py: Python<'_>) -> PyResult<RsgiMountReader> {
        if self.body_consumed.swap(true, Ordering::AcqRel) {
            return Err(RSGIProtocolError::new_err("request body already consumed"));
        }
        Ok(RsgiMountReader {
            body: self.body.clone_ref(py),
            eof: AtomicBool::new(false),
            iter_yielded_eof: AtomicBool::new(false),
        })
    }

    #[pyo3(signature = (on_disconnect=None))]
    fn watch(&self, py: Python<'_>, on_disconnect: Option<&Bound<'_, PyAny>>) -> PyResult<Object> {
        if let Some(cb) = on_disconnect {
            let cancelled = Arc::new(AtomicBool::new(false));
            let registered = {
                let mut guard = self
                    .stream
                    .get()
                    .disconnect_callbacks
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                if let Some(ref mut cbs) = *guard {
                    cbs.push((Arc::clone(&cancelled), cb.clone().unbind()));
                    true
                } else {
                    false
                }
            };
            if !registered {
                return Ok(py.None());
            }
            return RsgiCancelHandle::with_flag(py, cancelled);
        }
        EventQueue::pop(&self.stream.get().disconnect, py)
    }

    fn write(&self, py: Python<'_>, status: u16, headers: Bound<'_, PyAny>) -> PyResult<()> {
        if self.responded.load(Ordering::Acquire) {
            return Ok(());
        }
        self.try_record_unary(Response::new(py, status, None, Some(headers), 0)?)
    }

    fn write_str(
        &self,
        py: Python<'_>,
        status: u16,
        headers: Bound<'_, PyAny>,
        body: Bound<'_, PyString>,
    ) -> PyResult<()> {
        if self.responded.load(Ordering::Acquire) {
            return Ok(());
        }
        self.write_bytes(py, status, headers, body.into_any())
    }

    fn write_bytes(
        &self,
        py: Python<'_>,
        status: u16,
        headers: Bound<'_, PyAny>,
        body: Bound<'_, PyAny>,
    ) -> PyResult<()> {
        if self.responded.load(Ordering::Acquire) {
            return Ok(());
        }
        self.try_record_unary(Response::new(py, status, Some(body), Some(headers), 0)?)
    }

    fn write_file(
        &self,
        py: Python<'_>,
        status: u16,
        headers: Bound<'_, PyAny>,
        file: &str,
    ) -> PyResult<()> {
        if self.responded.load(Ordering::Acquire) {
            return Ok(());
        }
        let mut response = Response::new(py, status, None, Some(headers), 0)?;
        response.body = py
            .detach(|| read_file_range_sync(file, None, None))
            .map_err(|e| PyIOError::new_err(format!("failed to read file {file}: {e}")))?;
        self.try_record_unary(response)
    }

    fn write_file_range(
        &self,
        py: Python<'_>,
        status: u16,
        headers: Bound<'_, PyAny>,
        file: &str,
        start: u64,
        end: u64,
    ) -> PyResult<()> {
        if self.responded.load(Ordering::Acquire) {
            return Ok(());
        }
        if start >= end {
            return Err(PyValueError::new_err(
                "Invalid file range: start must be less than end",
            ));
        }
        let mut response = Response::new(py, status, None, Some(headers), 0)?;
        response.body = py
            .detach(|| read_file_range_sync(file, Some(start), Some(end)))
            .map_err(|e| PyIOError::new_err(format!("failed to read range from {file}: {e}")))?;
        self.try_record_unary(response)
    }

    fn writer(
        &self,
        py: Python<'_>,
        status: u16,
        headers: Bound<'_, PyAny>,
    ) -> PyResult<RsgiMountWriter> {
        if !(100..=599).contains(&status) {
            return Err(PyValueError::new_err(format!(
                "RSGI response status out of range: {status}"
            )));
        }
        if self.responded.load(Ordering::Acquire) {
            return Err(RSGIProtocolError::new_err("RSGI response already started"));
        }
        let response = Response::new(py, status, None, Some(headers), 0)?;
        let head_event = event(py, "stream", Py::new(py, response)?.into_any())?;
        if self.responded.swap(true, Ordering::AcqRel) {
            return Err(RSGIProtocolError::new_err("RSGI response already started"));
        }
        self.streaming.store(true, Ordering::Release);
        self.stream
            .get()
            .events
            .get()
            .publish_head(py, head_event)?;
        Ok(RsgiMountWriter {
            stream: self.stream.clone_ref(py),
        })
    }

    fn next_event(&self, py: Python<'_>) -> PyResult<Object> {
        EventQueue::pop(&self.stream.get().events, py)
    }

    #[pyo3(signature = (exc=None))]
    fn signal_exit(&self, py: Python<'_>, exc: Option<Object>) -> PyResult<()> {
        self.stream.get().closed.store(true, Ordering::Release);
        let streaming = self.streaming.load(Ordering::Acquire);
        let terminal = if let Some(error) = exc {
            event(py, "error", error)?
        } else if streaming {
            event(py, "end", py.None())?
        } else if let Some(response) = self.take_response() {
            event(py, "unary", Py::new(py, response)?.into_any())?
        } else {
            let empty_500 = Response {
                status: 500,
                body: Bytes::new(),
                headers: Vec::new(),
                request_id: 0,
                arrow_shm_handoff: None,
            };
            event(py, "unary", Py::new(py, empty_500)?.into_any())?
        };
        self.stream.get().events.get().finish(py, terminal)
    }

    fn close(&self, py: Python<'_>) -> PyResult<()> {
        self.stream.get().close(py)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn first_response_wins_and_writer_after_response_raises_protocol_error() {
        Python::attach(|py| {
            let protocol =
                RsgiMountProtocol::new(py, PyBytes::new(py, b"req").unbind(), 1).unwrap();
            let headers = pyo3::types::PyList::empty(py).into_any();
            protocol.write(py, 204, headers.clone()).unwrap();
            protocol
                .write_str(py, 201, headers.clone(), PyString::new(py, "ignored"))
                .unwrap();
            let err = protocol.writer(py, 200, headers.clone()).err().unwrap();
            assert!(err.is_instance_of::<RSGIProtocolError>(py));
            let response = protocol.take_response().unwrap();
            assert_eq!(
                (response.status, response.body.as_ref()),
                (204, b"".as_slice())
            );

            let stream_proto =
                RsgiMountProtocol::new(py, PyBytes::new(py, b"").unbind(), 1).unwrap();
            let writer = stream_proto.writer(py, 200, headers.clone()).unwrap();
            stream_proto.write(py, 204, headers).unwrap();
            writer.write_str(py, "first", None, None).unwrap();
            assert!(writer.abort(py).unwrap());
            assert!(!writer.abort(py).unwrap());
            let late_err = writer.write_str(py, "late", None, None).err().unwrap();
            assert!(late_err.is_instance_of::<RSGIProtocolClosed>(py));
        });
    }

    #[test]
    fn mount_writer_validation_failure_does_not_poison_protocol() {
        Python::attach(|py| {
            let protocol = RsgiMountProtocol::new(py, PyBytes::new(py, b"").unbind(), 1).unwrap();
            let bad_headers = pyo3::types::PyList::new(
                py,
                [pyo3::types::PyTuple::new(py, ["only-key"]).unwrap()],
            )
            .unwrap()
            .into_any();
            assert!(protocol.writer(py, 200, bad_headers).is_err());
            let empty_headers = pyo3::types::PyList::empty(py).into_any();
            protocol
                .write_str(py, 500, empty_headers, PyString::new(py, "recovered"))
                .unwrap();
            let response = protocol.take_response().unwrap();
            assert_eq!(
                (response.status, response.body.as_ref()),
                (500, b"recovered".as_slice())
            );
        });
    }
}
