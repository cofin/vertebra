//! Bridge one WSGI producer thread to one asyncio mount consumer.
use std::collections::VecDeque;
use std::sync::{Condvar, Mutex, MutexGuard};

use pyo3::exceptions::{PyConnectionResetError, PyException, PyRuntimeError};
use pyo3::prelude::*;
use pyo3::pyclass::{PyTraverseError, PyVisit};
use pyo3::types::{PyBytes, PyList, PyTuple};
use vertebra_core::py_async::ready_ok;
use vertebra_core::transport::decode_headers_raw;

use super::{WsgiFileWrapper, WsgiStartResponse, append_chunk_bytes, extract_buffer_bytes};
use crate::asgi::channel::{new_future, pending};

enum Event {
    Chunk(Py<PyBytes>),
    Unary(Py<PyBytes>),
    File(String),
    Error(Py<PyAny>),
    End,
}

impl Event {
    fn into_object(self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let pair = match self {
            Self::Chunk(chunk) => ("chunk", chunk.into_any()),
            Self::Unary(body) => ("unary", body.into_any()),
            Self::File(path) => ("file", path.into_pyobject(py)?.into_any().unbind()),
            Self::Error(error) => ("error", error),
            Self::End => ("end", py.None()),
        };
        Ok(pair.into_pyobject(py)?.into_any().unbind())
    }
}

#[derive(Default)]
struct Queue {
    events: VecDeque<Event>,
    waiter: Option<Py<PyAny>>,
    closed: bool,
}

fn wsgi_error(py: Python<'_>, message: &str) -> PyErr {
    let error = py
        .import(pyo3::intern!(py, "vertebra.server.protocols.wsgi.adapter"))
        .and_then(|module| module.getattr(pyo3::intern!(py, "WsgiError")))
        .and_then(|class| class.call1((message,)));
    match error {
        Ok(value) => PyErr::from_value(value),
        Err(error) => error,
    }
}

#[pyclass(module = "vertebra._vertebra", frozen, immutable_type)]
pub struct WsgiMountCapture {
    capacity: usize,
    queue: Mutex<Queue>,
    space: Condvar,
    start: WsgiStartResponse,
}

impl WsgiMountCapture {
    fn lock(&self) -> MutexGuard<'_, Queue> {
        self.queue
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn put(slf: &Bound<'_, Self>, event: Event) -> PyResult<()> {
        let py = slf.py();
        let this = slf.get();
        let mut queue = this.lock();
        if queue.events.len() == this.capacity && !queue.closed {
            drop(queue);
            py.detach(|| {
                let guard = this
                    .space
                    .wait_while(this.lock(), |q| {
                        !q.closed && q.events.len() == this.capacity
                    })
                    .unwrap_or_else(std::sync::PoisonError::into_inner);
                drop(guard);
            });
            queue = this.lock();
        }
        if queue.closed {
            return Err(PyConnectionResetError::new_err("stream closed by peer"));
        }
        queue.events.push_back(event);
        let waiter = queue.waiter.take();
        drop(queue);
        if let Some(waiter) = waiter {
            let loop_obj = waiter.call_method0(py, pyo3::intern!(py, "get_loop"))?;
            loop_obj.call_method1(
                py,
                pyo3::intern!(py, "call_soon_threadsafe"),
                (slf.getattr(pyo3::intern!(py, "_wake"))?, waiter),
            )?;
        }
        Ok(())
    }

    fn pop(&self, queue: &mut Queue) -> Option<Event> {
        let event = queue.events.pop_front();
        if event.is_some() && queue.events.len() + 1 == self.capacity {
            self.space.notify_one();
        }
        event.or_else(|| queue.closed.then_some(Event::End))
    }

    fn produce(slf: &Bound<'_, Self>, result: &Bound<'_, PyAny>) -> PyResult<Event> {
        let py = slf.py();
        let this = slf.get();
        if result.is_instance_of::<PyList>() || result.is_instance_of::<PyTuple>() {
            if this.status() == 0 {
                return Err(wsgi_error(
                    py,
                    "WSGI application returned without calling start_response",
                ));
            }
            let mut body = Vec::new();
            for chunk in result.try_iter()? {
                append_chunk_bytes(py, &chunk?, &mut body)?;
            }
            let sent = this
                .start
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .headers_sent;
            let data = PyBytes::new(py, &body).unbind();
            if !sent {
                return Ok(Event::Unary(data));
            }
            if !body.is_empty() {
                Self::put(slf, Event::Chunk(data))?;
            }
            return Ok(Event::End);
        }
        if let Ok(wrapper) = result.cast::<WsgiFileWrapper>()
            && let Some(path) = wrapper.borrow().path()
            && this.status() != 0
            && !this
                .start
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .headers_sent
        {
            return Ok(Event::File(path));
        }
        for chunk in result.try_iter()? {
            let chunk = chunk?;
            if this.lock().closed {
                break;
            }
            Self::write(slf, &chunk)?;
        }
        if this.status() == 0 {
            return Err(wsgi_error(
                py,
                "WSGI application returned without calling start_response",
            ));
        }
        Ok(Event::End)
    }
}

#[pymethods]
impl WsgiMountCapture {
    #[new]
    #[pyo3(signature = (capacity=64))]
    fn new(capacity: usize) -> Self {
        Self {
            capacity: capacity.max(1),
            queue: Mutex::default(),
            space: Condvar::new(),
            start: WsgiStartResponse::default(),
        }
    }

    #[getter]
    fn status(&self) -> u16 {
        self.start
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .status
    }

    #[getter]
    fn headers(&self) -> Vec<(Vec<u8>, Vec<u8>)> {
        let state = self
            .start
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        let mut headers = decode_headers_raw(&state.headers_raw);
        for (name, _) in &mut headers {
            name.make_ascii_lowercase();
        }
        headers
    }

    #[pyo3(signature = (status, headers, exc_info=None))]
    fn __call__(
        slf: &Bound<'_, Self>,
        status: &Bound<'_, PyAny>,
        headers: &Bound<'_, PyAny>,
        exc_info: Option<Bound<'_, PyAny>>,
    ) -> PyResult<Py<PyAny>> {
        let py = slf.py();
        let this = slf.get();
        let reraising = exc_info.is_some()
            && this
                .start
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .headers_sent;
        this.start
            .start(py, status, headers, exc_info, 599)
            .map_err(|error| {
                if !reraising && error.is_instance_of::<PyRuntimeError>(py) {
                    wsgi_error(py, &error.to_string())
                } else {
                    error
                }
            })?;
        Ok(slf.getattr(pyo3::intern!(py, "write"))?.unbind())
    }

    fn write(slf: &Bound<'_, Self>, data: &Bound<'_, PyAny>) -> PyResult<()> {
        let py = slf.py();
        let bytes = match data.cast::<PyBytes>() {
            Ok(bytes) => bytes.clone(),
            Err(_) => PyBytes::new(py, &extract_buffer_bytes(py, data)?),
        };
        if bytes.as_bytes().is_empty() {
            return Ok(());
        }
        let mut state = slf
            .get()
            .start
            .state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if !state.called {
            drop(state);
            return Err(wsgi_error(
                py,
                "WSGI application yielded body bytes before calling start_response",
            ));
        }
        state.headers_sent = true;
        drop(state);
        Self::put(slf, Event::Chunk(bytes.unbind()))
    }

    fn run(
        slf: &Bound<'_, Self>,
        app: &Bound<'_, PyAny>,
        environ: &Bound<'_, PyAny>,
    ) -> PyResult<()> {
        let py = slf.py();
        if slf.get().lock().closed {
            return Ok(());
        }
        let outcome = app.call1((environ, slf)).and_then(|result| {
            let event = Self::produce(slf, &result);
            if let Some(close) = result.getattr_opt(pyo3::intern!(py, "close"))?
                && close.is_callable()
            {
                close.call0()?;
            }
            event
        });
        let end = match outcome {
            Ok(event) => event,
            Err(error) if error.is_instance_of::<PyException>(py) => {
                Event::Error(error.into_value(py).into_any())
            }
            Err(error) => {
                let name = error.get_type(py).name()?;
                let wrapped = wsgi_error(py, &format!("WSGI application raised {name}"));
                wrapped.set_cause(py, Some(error));
                Event::Error(wrapped.into_value(py).into_any())
            }
        };
        match Self::put(slf, end) {
            Err(error) if error.is_instance_of::<PyConnectionResetError>(py) => Ok(()),
            result => result,
        }
    }

    fn next_event(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        let mut queue = self.lock();
        if let Some(event) = self.pop(&mut queue) {
            drop(queue);
            return Ok(ready_ok(py, event.into_object(py)?)?.into_any());
        }
        let previous = queue.waiter.as_ref().map(|waiter| waiter.clone_ref(py));
        drop(queue);
        if let Some(previous) = previous {
            if pending(py, &previous)? {
                return Err(PyRuntimeError::new_err("WSGI capture already has a reader"));
            }
            // A producer may have taken the waiter while Python checked its status.
            let mut queue = self.lock();
            if queue
                .waiter
                .as_ref()
                .is_some_and(|waiter| waiter.is(&previous))
            {
                queue.waiter = None;
            }
        }
        let future = new_future(py)?;
        let mut queue = self.lock();
        if let Some(event) = self.pop(&mut queue) {
            drop(queue);
            return Ok(ready_ok(py, event.into_object(py)?)?.into_any());
        }
        if queue.waiter.is_some() {
            return Err(PyRuntimeError::new_err("WSGI capture already has a reader"));
        }
        queue.waiter = Some(future.clone_ref(py));
        Ok(future)
    }

    fn _wake(&self, py: Python<'_>, waiter: Py<PyAny>) -> PyResult<()> {
        if pending(py, &waiter)? {
            let event = self.pop(&mut self.lock()).unwrap_or(Event::End);
            waiter.call_method1(
                py,
                pyo3::intern!(py, "set_result"),
                (event.into_object(py)?,),
            )?;
        }
        Ok(())
    }

    fn cancel(&self, py: Python<'_>) -> PyResult<()> {
        let mut queue = self.lock();
        queue.closed = true;
        let events = std::mem::take(&mut queue.events);
        let waiter = queue.waiter.take();
        drop(queue);
        self.space.notify_all();
        drop(events);
        if let Some(waiter) = waiter {
            self._wake(py, waiter)?;
        }
        Ok(())
    }

    fn __traverse__(&self, visit: PyVisit<'_>) -> Result<(), PyTraverseError> {
        if let Ok(queue) = self.queue.try_lock() {
            visit.call(&queue.waiter)?;
            for event in &queue.events {
                match event {
                    Event::Chunk(bytes) | Event::Unary(bytes) => visit.call(bytes)?,
                    Event::Error(exc) => visit.call(exc)?,
                    Event::File(_) | Event::End => {}
                }
            }
        }
        Ok(())
    }

    fn __clear__(&self) {
        let (events, waiter) = {
            let mut queue = self.lock();
            queue.closed = true;
            (std::mem::take(&mut queue.events), queue.waiter.take())
        };
        self.space.notify_all();
        drop((events, waiter));
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cancellation_releases_blocked_producer() {
        Python::attach(|py| {
            let capture = Bound::new(py, WsgiMountCapture::new(1)).unwrap();
            WsgiMountCapture::put(&capture, Event::End).unwrap();
            let producer = capture.clone().unbind();
            let thread = std::thread::spawn(move || {
                Python::attach(|py| WsgiMountCapture::put(producer.bind(py), Event::End).is_err())
            });
            capture.get().cancel(py).unwrap();
            assert!(py.detach(|| thread.join().unwrap()));
        });
    }
}
