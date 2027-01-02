//! Process-wide response capture for dispatch tests, including worker threads.
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard};

use pyo3::prelude::*;
use pyo3::types::PyBytes;
use vertebra_core::bridge::{BridgeResponse, ResponseStreamFrame};
use vertebra_core::transport::{decode_headers_raw, iter_raw_headers};

use crate::response::Response;

type Headers = Vec<(String, String)>;
type RawResponse = (u64, u16, Headers, Py<PyBytes>);
type StreamFrame = (u64, u16, u16, Headers, Py<PyBytes>);

#[derive(Default)]
pub(super) struct Buffer {
    pub responses: Vec<BridgeResponse>,
    pub frames: Vec<ResponseStreamFrame>,
}

#[derive(Default)]
pub(super) struct Receiver {
    records: Mutex<Buffer>,
    changed: Condvar,
}

impl Receiver {
    pub(super) fn record(&self, responses: impl IntoIterator<Item = BridgeResponse>) {
        self.records
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .responses
            .extend(responses);
        self.changed.notify_all();
    }
}

type Sink = Arc<Receiver>;
static STACK: Mutex<Vec<Sink>> = Mutex::new(Vec::new());
static TEST_SINK_DEPTH: AtomicUsize = AtomicUsize::new(0);

fn stack() -> MutexGuard<'static, Vec<Sink>> {
    STACK
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

#[inline]
pub(super) fn active() -> Option<Sink> {
    if TEST_SINK_DEPTH.load(Ordering::Acquire) > 0 {
        current()
    } else {
        None
    }
}

#[cold]
#[inline(never)]
fn current() -> Option<Sink> {
    stack().last().cloned()
}

pub(super) fn lock(sink: &Sink) -> MutexGuard<'_, Buffer> {
    sink.records
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn headers(raw: &[u8]) -> Headers {
    iter_raw_headers(raw)
        .map(|(key, value)| {
            (
                String::from_utf8_lossy(key).into_owned(),
                String::from_utf8_lossy(value).into_owned(),
            )
        })
        .collect()
}

/// Intercept native response submissions on all worker threads until context exit.
#[pyclass(module = "vertebra._testing", frozen, immutable_type)]
#[derive(Default)]
pub struct TestResponseSink {
    buffer: Sink,
}

#[pymethods]
impl TestResponseSink {
    #[new]
    fn new() -> Self {
        Self::default()
    }

    fn __enter__(slf: PyRef<'_, Self>) -> PyRef<'_, Self> {
        let mut sinks = stack();
        sinks.push(Arc::clone(&slf.buffer));
        TEST_SINK_DEPTH.fetch_add(1, Ordering::Release);
        slf
    }

    fn __exit__(
        &self,
        _exc_type: &Bound<'_, PyAny>,
        _exc_val: &Bound<'_, PyAny>,
        _exc_tb: &Bound<'_, PyAny>,
    ) -> bool {
        let mut sinks = stack();
        if let Some(index) = sinks
            .iter()
            .rposition(|entry| Arc::ptr_eq(entry, &self.buffer))
        {
            sinks.remove(index);
            TEST_SINK_DEPTH.fetch_sub(1, Ordering::Release);
        }
        false
    }

    #[getter]
    fn responses(&self, py: Python<'_>) -> PyResult<Vec<Py<Response>>> {
        let records = lock(&self.buffer).responses.clone();
        response_objects(py, records)
    }

    #[pyo3(signature = (count, timeout=2.0))]
    fn wait_for(&self, py: Python<'_>, count: usize, timeout: f64) -> PyResult<Vec<Py<Response>>> {
        let duration = std::time::Duration::try_from_secs_f64(timeout).map_err(|_| {
            pyo3::exceptions::PyValueError::new_err("timeout must be finite and nonnegative")
        })?;
        let records = py.detach(|| {
            let (records, _) = self
                .buffer
                .changed
                .wait_timeout_while(lock(&self.buffer), duration, |buffer| {
                    buffer.responses.len() < count
                })
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            if records.responses.len() < count {
                Err(pyo3::exceptions::PyTimeoutError::new_err(format!(
                    "expected {count} responses, captured {}",
                    records.responses.len()
                )))
            } else {
                Ok(records.responses.clone())
            }
        })?;
        response_objects(py, records)
    }

    #[getter]
    fn raw_responses(&self, py: Python<'_>) -> Vec<RawResponse> {
        let records = lock(&self.buffer).responses.clone();
        records
            .into_iter()
            .map(|record| {
                (
                    record.request_id,
                    record.status,
                    headers(&record.headers_raw),
                    PyBytes::new(py, &record.body).unbind(),
                )
            })
            .collect()
    }

    #[getter]
    fn stream_frames(&self, py: Python<'_>) -> Vec<StreamFrame> {
        let records = lock(&self.buffer).frames.clone();
        records
            .into_iter()
            .map(|frame| {
                (
                    frame.request_id,
                    frame.status,
                    frame.flags,
                    headers(&frame.headers_raw),
                    PyBytes::new(py, &frame.body).unbind(),
                )
            })
            .collect()
    }

    fn clear(&self) {
        let records = std::mem::take(&mut *lock(&self.buffer));
        drop(records);
    }
}

fn response_objects(py: Python<'_>, records: Vec<BridgeResponse>) -> PyResult<Vec<Py<Response>>> {
    records
        .into_iter()
        .map(|record| {
            Py::new(
                py,
                Response {
                    request_id: record.request_id,
                    status: record.status,
                    headers: decode_headers_raw(&record.headers_raw),
                    body: record.body,
                    arrow_shm_handoff: None,
                },
            )
        })
        .collect()
}
