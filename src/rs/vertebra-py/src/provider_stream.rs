//! `ProviderStream`, `ProviderDeltaBatch`, `ProviderStreamSummary`, and `ProviderToolCall`.
//!
//! `next_batch` returns a ready awaitable when deltas are already queued and spawns one waiter
//! otherwise. Batches are built on the event-loop thread.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use pyo3::exceptions::PyRuntimeError;
use pyo3::intern;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyList, PyString, PyTuple};
use vertebra_core::outbound::provider::{
    Batch, DeltaKind, ProviderError, ProviderStreamHandle, Summary, ToolCall,
};
use vertebra_core::outbound::{FrameError, OutboundError};

use crate::async_bridge::{ready_err, ready_ok, spawn_rust_db_task};
use crate::errors::http_exception_types;
use crate::http_client::outbound_error_to_py;

/// Map a [`ProviderError`] to its Python exception.
pub fn provider_error_to_py(py: Python<'_>, err: ProviderError) -> PyErr {
    let types = match http_exception_types(py) {
        Ok(types) => types,
        Err(err) => return err,
    };
    let stream_error = |message: &str| {
        PyErr::from_type(
            types.provider_stream.bind(py).clone(),
            (message.to_owned(),),
        )
    };
    match err {
        ProviderError::Status(code) => {
            PyErr::from_type(types.provider_http.bind(py).clone(), (code,))
        }
        ProviderError::Stream(message) => stream_error(message),
        ProviderError::Frame(FrameError::LineTooLarge) => {
            stream_error("Model provider stream line exceeds the size limit")
        }
        ProviderError::Frame(FrameError::EventTooLarge) => {
            stream_error("Model provider SSE event exceeds the size limit")
        }
        ProviderError::Frame(_) => stream_error("Model provider stream framing is invalid"),
        ProviderError::Transport(OutboundError::Closed) => PyErr::from_type(
            types.client.bind(py).clone(),
            ("Provider stream is closed".to_owned(),),
        ),
        ProviderError::Transport(other) => outbound_error_to_py(py, other),
    }
}

/// One completed tool call.
#[pyclass(
    name = "ProviderToolCall",
    module = "vertebra._vertebra",
    frozen,
    immutable_type
)]
pub struct PyProviderToolCall {
    call: ToolCall,
}

#[pymethods]
impl PyProviderToolCall {
    #[getter]
    fn call_id(&self) -> &str {
        &self.call.call_id
    }

    #[getter]
    fn name(&self) -> &str {
        &self.call.name
    }

    #[getter]
    fn arguments<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes> {
        PyBytes::new(py, &self.call.arguments)
    }

    fn __repr__(&self) -> String {
        format!(
            "ProviderToolCall(call_id={:?}, name={:?})",
            self.call.call_id, self.call.name
        )
    }
}

/// Terminal result of a provider stream.
#[pyclass(
    name = "ProviderStreamSummary",
    module = "vertebra._vertebra",
    frozen,
    immutable_type
)]
pub struct PyProviderStreamSummary {
    summary: Summary,
}

#[pymethods]
impl PyProviderStreamSummary {
    #[getter]
    fn finish_reason(&self) -> Option<&str> {
        self.summary.finish_reason.as_deref()
    }

    #[getter]
    fn response_model(&self) -> Option<&str> {
        self.summary.response_model.as_deref()
    }

    #[getter]
    fn usage(&self) -> Option<(u64, u64, u64, u64, Option<u64>)> {
        self.summary.usage.map(|u| {
            (
                u.input_tokens,
                u.output_tokens,
                u.thought_tokens,
                u.cached_input_tokens,
                u.cache_write_input_tokens,
            )
        })
    }

    #[getter]
    fn cost_usd(&self) -> Option<f64> {
        self.summary.cost_usd
    }

    #[getter]
    fn complete(&self) -> bool {
        self.summary.complete
    }

    #[getter]
    fn tool_calls<'py>(&self, py: Python<'py>) -> PyResult<Bound<'py, PyList>> {
        let calls = self
            .summary
            .tool_calls
            .iter()
            .map(|call| Py::new(py, PyProviderToolCall { call: call.clone() }))
            .collect::<PyResult<Vec<_>>>()?;
        PyList::new(py, calls)
    }

    #[getter]
    fn continuation_token(&self) -> Option<&str> {
        self.summary.continuation_token.as_deref()
    }

    #[getter]
    fn replay<'py>(&self, py: Python<'py>) -> Option<Bound<'py, PyBytes>> {
        self.summary.replay.as_deref().map(|r| PyBytes::new(py, r))
    }

    fn __repr__(&self) -> String {
        format!(
            "ProviderStreamSummary(finish_reason={:?}, complete={})",
            self.summary.finish_reason, self.summary.complete
        )
    }
}

/// Every delta ready at one wake, and the summary once the stream ends.
#[pyclass(
    name = "ProviderDeltaBatch",
    module = "vertebra._vertebra",
    frozen,
    immutable_type
)]
pub struct PyProviderDeltaBatch {
    deltas: Py<PyList>,
    len: usize,
    first: bool,
    summary: Option<Py<PyProviderStreamSummary>>,
}

#[pymethods]
impl PyProviderDeltaBatch {
    #[getter]
    fn deltas(&self, py: Python<'_>) -> Py<PyList> {
        self.deltas.clone_ref(py)
    }

    #[getter]
    fn first(&self) -> bool {
        self.first
    }

    #[getter]
    fn summary(&self, py: Python<'_>) -> Option<Py<PyProviderStreamSummary>> {
        self.summary.as_ref().map(|s| s.clone_ref(py))
    }

    fn __len__(&self) -> usize {
        self.len
    }
}

fn build_batch(py: Python<'_>, batch: Batch) -> PyResult<Py<PyAny>> {
    let summary = match batch.outcome {
        Some(Err(err)) => return Err(provider_error_to_py(py, err)),
        Some(Ok(summary)) => Some(Py::new(py, PyProviderStreamSummary { summary })?),
        None => None,
    };
    let delta = intern!(py, "delta");
    let thought = intern!(py, "thought");
    let len = batch.deltas.len();
    let items = batch
        .deltas
        .into_iter()
        .map(|d| {
            let kind = match d.kind {
                DeltaKind::Text => delta,
                DeltaKind::Thought => thought,
            };
            PyTuple::new(
                py,
                [
                    kind.clone().into_any(),
                    PyString::new(py, &d.text).into_any(),
                ],
            )
        })
        .collect::<PyResult<Vec<_>>>()?;
    let batch = PyProviderDeltaBatch {
        deltas: PyList::new(py, items)?.unbind(),
        len,
        first: batch.first,
        summary,
    };
    Ok(Py::new(py, batch)?.into_any())
}

struct ProviderShared {
    handle: ProviderStreamHandle,
    waiting: AtomicBool,
}

struct WaitGuard(Arc<ProviderShared>);

impl Drop for WaitGuard {
    fn drop(&mut self) {
        self.0.waiting.store(false, Ordering::Release);
    }
}

/// Single-consumer native model provider stream.
#[pyclass(
    name = "ProviderStream",
    module = "vertebra._vertebra",
    frozen,
    immutable_type
)]
pub struct PyProviderStream {
    shared: Arc<ProviderShared>,
}

impl PyProviderStream {
    pub(crate) fn new(handle: ProviderStreamHandle) -> Self {
        Self {
            shared: Arc::new(ProviderShared {
                handle,
                waiting: AtomicBool::new(false),
            }),
        }
    }
}

#[pymethods]
impl PyProviderStream {
    fn next_batch(&self, py: Python<'_>) -> PyResult<Py<PyAny>> {
        if self.shared.waiting.swap(true, Ordering::AcqRel) {
            return Err(PyRuntimeError::new_err(
                "Provider stream is already awaited",
            ));
        }
        let guard = WaitGuard(Arc::clone(&self.shared));
        if let Some(batch) = self.shared.handle.try_take() {
            drop(guard);
            return match build_batch(py, batch) {
                Ok(value) => Ok(ready_ok(py, value)?.into_any()),
                Err(err) => Ok(ready_err(py, err)?.into_any()),
            };
        }
        let shared = Arc::clone(&self.shared);
        let awaitable = spawn_rust_db_task(
            py,
            async move {
                let _guard = guard;
                Ok::<Batch, ProviderError>(shared.handle.wait().await)
            },
            build_batch,
            provider_error_to_py,
        )?;
        Ok(Py::new(py, awaitable)?.into_any())
    }

    fn close(&self) {
        self.shared.handle.close();
    }

    #[getter]
    fn closed(&self) -> bool {
        self.shared.handle.is_closed()
    }
}

impl Drop for PyProviderStream {
    fn drop(&mut self) {
        self.shared.handle.close();
    }
}

pub fn register(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<PyProviderStream>()?;
    m.add_class::<PyProviderDeltaBatch>()?;
    m.add_class::<PyProviderStreamSummary>()?;
    m.add_class::<PyProviderToolCall>()?;
    Ok(())
}
