//! Capture an RSGI response pending root middleware approval.
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, Ordering};

use pyo3::exceptions::{PyConnectionResetError, PyIOError, PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::pyclass::{PyTraverseError, PyVisit};
use pyo3::types::{PyBytes, PyString};

use crate::asgi::awaitables::{EmptyAwaitable, ValueAwaitable, get_empty_awaitable};
use crate::asgi::channel::EventQueue;
use crate::response::read_file_range_sync;
use crate::response::{Response, extract_buffer_bytes};

type Object = Py<PyAny>;

fn event(py: Python<'_>, kind: &str, value: Object) -> PyResult<Object> {
    Ok((kind, value).into_pyobject(py)?.into_any().unbind())
}

#[pyclass(frozen, immutable_type)]
struct Stream {
    events: Py<EventQueue>,
    disconnect: Py<EventQueue>,
    closed: AtomicBool,
}

#[pymethods]
impl Stream {
    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        visit.call(&self.events)?;
        visit.call(&self.disconnect)
    }
}

impl Stream {
    fn close(&self, py: Python<'_>) -> PyResult<()> {
        self.closed.store(true, Ordering::Release);
        self.disconnect.get().finish(py, py.None())?;
        self.events.get().finish(py, event(py, "end", py.None())?)
    }
}

#[pyclass(module = "vertebra._vertebra", frozen, immutable_type)]
pub struct RsgiMountTransport {
    stream: Py<Stream>,
}

impl RsgiMountTransport {
    fn send(&self, py: Python<'_>, chunk: Bound<'_, PyBytes>) -> PyResult<Object> {
        if self.stream.get().closed.load(Ordering::Acquire) {
            return Err(PyConnectionResetError::new_err("stream closed by peer"));
        }
        if !chunk.as_bytes().is_empty() {
            let item = event(py, "chunk", chunk.into_any().unbind())?;
            if let Some(writer) = self.stream.get().events.get().push(py, item, false)? {
                return Ok(writer);
            }
        }
        Ok(get_empty_awaitable(py)?.into_any())
    }
}

#[pymethods]
impl RsgiMountTransport {
    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        visit.call(&self.stream)
    }

    fn send_bytes(&self, py: Python<'_>, data: &Bound<'_, PyAny>) -> PyResult<Object> {
        let chunk = match data.cast::<PyBytes>() {
            Ok(bytes) => bytes.clone(),
            Err(_) => PyBytes::new(py, &extract_buffer_bytes(py, data)?),
        };
        self.send(py, chunk)
    }

    fn send_str(&self, py: Python<'_>, data: &str) -> PyResult<Object> {
        self.send(py, PyBytes::new(py, data.as_bytes()))
    }

    fn close(&self, py: Python<'_>) -> PyResult<()> {
        self.stream.get().close(py)
    }

    fn aclose(&self, py: Python<'_>) -> PyResult<Py<EmptyAwaitable>> {
        self.close(py)?;
        get_empty_awaitable(py)
    }
}

/// Unary responses remain replaceable until app exit. Streaming commits the
/// response head immediately without consuming a slot in the bounded body queue.
#[pyclass(module = "vertebra._vertebra", frozen, immutable_type)]
pub struct RsgiMountProtocol {
    body: Py<PyBytes>,
    read: AtomicBool,
    response: Mutex<Option<Response>>,
    streaming: AtomicBool,
    stream: Py<Stream>,
}

impl RsgiMountProtocol {
    fn record(&self, response: Response) -> PyResult<()> {
        if self.streaming.load(Ordering::Acquire) {
            return Err(PyRuntimeError::new_err(
                "RSGI response stream already started",
            ));
        }
        if !(100..=599).contains(&response.status) {
            return Err(PyValueError::new_err(format!(
                "RSGI response status out of range: {}",
                response.status
            )));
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
            read: AtomicBool::new(false),
            response: Mutex::default(),
            streaming: AtomicBool::new(false),
            stream: Py::new(
                py,
                Stream {
                    events: Py::new(py, EventQueue::new(capacity, capacity, 0))?,
                    disconnect: Py::new(py, EventQueue::new(1, 1, 0))?,
                    closed: AtomicBool::new(false),
                },
            )?,
        })
    }

    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        visit.call(&self.body)?;
        visit.call(&self.stream)
    }

    fn __call__(&self, py: Python<'_>) -> PyResult<Py<ValueAwaitable>> {
        ValueAwaitable::with_value(py, self.body.clone_ref(py).into_any())
    }

    fn __aiter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        slf
    }

    fn __anext__(&self, py: Python<'_>) -> PyResult<Option<Py<ValueAwaitable>>> {
        if self.read.swap(true, Ordering::AcqRel) {
            Ok(None)
        } else {
            self.__call__(py).map(Some)
        }
    }

    fn client_disconnect(&self, py: Python<'_>) -> PyResult<Object> {
        EventQueue::pop(&self.stream.get().disconnect, py)
    }

    fn response_empty(
        &self,
        py: Python<'_>,
        status: u16,
        headers: Bound<'_, PyAny>,
    ) -> PyResult<()> {
        self.record(Response::new(py, status, None, Some(headers), 0)?)
    }

    fn response_str(
        &self,
        py: Python<'_>,
        status: u16,
        headers: Bound<'_, PyAny>,
        body: Bound<'_, PyString>,
    ) -> PyResult<()> {
        self.response_bytes(py, status, headers, body.into_any())
    }

    fn response_bytes(
        &self,
        py: Python<'_>,
        status: u16,
        headers: Bound<'_, PyAny>,
        body: Bound<'_, PyAny>,
    ) -> PyResult<()> {
        self.record(Response::new(py, status, Some(body), Some(headers), 0)?)
    }

    fn response_file(
        &self,
        py: Python<'_>,
        status: u16,
        headers: Bound<'_, PyAny>,
        file: &str,
    ) -> PyResult<()> {
        self.record(Response::from_file(
            py,
            file,
            status,
            Some(headers),
            0,
            None,
            None,
        )?)
    }

    fn response_file_range(
        &self,
        py: Python<'_>,
        status: u16,
        headers: Bound<'_, PyAny>,
        file: &str,
        start: u64,
        end: u64,
    ) -> PyResult<()> {
        if start >= end {
            return Err(PyValueError::new_err(
                "Invalid file range: start must be less than end",
            ));
        }
        let mut response = Response::new(py, status, None, Some(headers), 0)?;
        response.body = py
            .detach(|| read_file_range_sync(file, Some(start), Some(end)))
            .map_err(|e| PyIOError::new_err(format!("failed to read range from {file}: {e}")))?;
        response.set_header_if_absent("content-length", &response.body.len().to_string())?;
        self.record(response)
    }

    fn response_stream(
        &self,
        py: Python<'_>,
        status: u16,
        headers: Bound<'_, PyAny>,
    ) -> PyResult<RsgiMountTransport> {
        self.response_empty(py, status, headers)?;
        self.streaming.store(true, Ordering::Release);
        let response = self
            .take_response()
            .ok_or_else(|| PyRuntimeError::new_err("RSGI response already consumed"))?;
        self.stream
            .get()
            .events
            .get()
            .publish_head(py, event(py, "stream", Py::new(py, response)?.into_any())?)?;
        Ok(RsgiMountTransport {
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
            let error =
                PyRuntimeError::new_err("RSGI application returned without sending a response");
            event(py, "error", error.into_value(py).into_any())?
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
    fn last_unary_response_wins_until_stream_start() {
        Python::attach(|py| {
            let protocol = RsgiMountProtocol::new(py, PyBytes::new(py, b"").unbind(), 1).unwrap();
            let headers = pyo3::types::PyList::empty(py).into_any();
            protocol.response_empty(py, 204, headers.clone()).unwrap();
            protocol
                .response_str(py, 201, headers.clone(), PyString::new(py, "ok"))
                .unwrap();
            let response = protocol.take_response().unwrap();
            assert_eq!(
                (response.status, response.body.as_ref()),
                (201, b"ok".as_slice())
            );
            let transport = protocol.response_stream(py, 200, headers.clone()).unwrap();
            assert!(protocol.response_empty(py, 204, headers).is_err());
            transport.send_str(py, "first").unwrap();
            protocol.close(py).unwrap();
            assert!(transport.send_str(py, "late").is_err());
        });
    }
}
