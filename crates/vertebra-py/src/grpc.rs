//! gRPC response streams for native routes: Rust frames each message, sends the
//! response headers once, and ends the call with HTTP/2 trailers in both runtime
//! topologies.

use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU64, Ordering};
use std::sync::{Mutex, MutexGuard, PoisonError};

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD_NO_PAD;
use pyo3::exceptions::{PyConnectionResetError, PyRuntimeError, PyValueError};
use pyo3::prelude::*;
use pyo3::sync::MutexExt;
use pyo3::types::PyBool;
use vertebra_core::bridge::StreamDelivery;
use vertebra_core::grpc::{
    DEFAULT_MAX_GRPC_MESSAGE_SIZE, GrpcStatus, encode_grpc_frame, parse_grpc_timeout,
    percent_encode_grpc_message,
};
use vertebra_core::ipc::{FLAG_FINAL, FLAG_HEADERS_SENT, FLAG_STREAMING, FLAG_TRAILERS};

use crate::transport::{ResponseSubmitter, StreamFramePart, closed_streams, with_buffer_slice};
use vertebra_core::transport::push_compact_pair;

const STATE_OPEN: u8 = 0;
const STATE_HEADERS_SENT: u8 = 1;
const STATE_FINISHED: u8 = 2;
const STATE_PEER_CLOSED: u8 = 3;

const HTTP_OK: u16 = 200;
const MESSAGE_FLAGS: u16 = FLAG_STREAMING;
const FIRST_MESSAGE_FLAGS: u16 = FLAG_STREAMING | FLAG_HEADERS_SENT;
const TRAILER_FLAGS: u16 = FLAG_STREAMING | FLAG_TRAILERS | FLAG_FINAL;

/// `#[pyo3(signature)]` defaults must be literals, so `GrpcResponseStream::new` spells the
/// `max_message_bytes` default as `4_194_304`; this assert fails the build if the core default
/// drifts from that literal (and from the matching `_vertebra.pyi` default).
const _: () = assert!(DEFAULT_MAX_GRPC_MESSAGE_SIZE == 4_194_304);

const MAX_MESSAGE_BYTES_ERR: &str = "max_message_bytes must be a positive integer or None";

#[derive(Clone, Copy)]
struct MaxMessageBytesArg(Option<usize>);

impl<'a, 'py> FromPyObject<'a, 'py> for MaxMessageBytesArg {
    type Error = PyErr;

    fn extract(ob: Borrowed<'a, 'py, PyAny>) -> PyResult<Self> {
        if ob.is_none() {
            return Ok(Self(None));
        }
        if ob.is_instance_of::<PyBool>() {
            return Err(PyValueError::new_err(MAX_MESSAGE_BYTES_ERR));
        }
        let limit: isize = ob.extract()?;
        if limit > 0 {
            Ok(Self(Some(limit as usize)))
        } else {
            Err(PyValueError::new_err(MAX_MESSAGE_BYTES_ERR))
        }
    }
}

/// Encode `grpc-status`, `grpc-message`, and `grpc-status-details-bin` as compact headers.
fn encode_trailers(status: GrpcStatus, message: &str, details: Option<&[u8]>) -> PyResult<Vec<u8>> {
    let mut trailers = Vec::with_capacity(32 + message.len() + details.map_or(0, <[u8]>::len));
    if !push_compact_pair(
        &mut trailers,
        b"grpc-status",
        status.as_code_str().as_bytes(),
    ) {
        return Err(PyValueError::new_err(
            "gRPC status trailer exceeds compact wire limits",
        ));
    }
    if !message.is_empty()
        && !push_compact_pair(
            &mut trailers,
            b"grpc-message",
            percent_encode_grpc_message(message).as_bytes(),
        )
    {
        return Err(PyValueError::new_err(
            "gRPC message trailer exceeds compact wire limits",
        ));
    }
    if let Some(details) = details
        && !push_compact_pair(
            &mut trailers,
            b"grpc-status-details-bin",
            STANDARD_NO_PAD.encode(details).as_bytes(),
        )
    {
        return Err(PyValueError::new_err(
            "gRPC details trailer exceeds compact wire limits",
        ));
    }
    Ok(trailers)
}

/// One gRPC call's response: messages, headers, and trailers, framed and sent in Rust.
#[pyclass(name = "GrpcResponseStream", module = "vertebra._vertebra", frozen)]
pub struct GrpcResponseStream {
    request_id: u64,
    content_type_header: Vec<u8>,
    max_message_bytes: Option<usize>,
    state: AtomicU8,
    messages_sent: AtomicU64,
    /// Held by the first submit until its headers frame is submitted, so a concurrent
    /// send or finish cannot submit a frame ahead of the headers.
    first_submit: Mutex<()>,
    headers_submitted: AtomicBool,
}

impl Drop for GrpcResponseStream {
    fn drop(&mut self) {
        if !matches!(*self.state.get_mut(), STATE_FINISHED | STATE_PEER_CLOSED) {
            closed_streams::forget_stream(self.request_id);
        }
    }
}

impl GrpcResponseStream {
    /// Hold the first-submit lock until the headers frame has been submitted.
    ///
    /// Returns `None` once headers went out. Waiting detaches from the interpreter.
    fn first_submit_guard(&self, py: Python<'_>) -> Option<MutexGuard<'_, ()>> {
        if self.headers_submitted.load(Ordering::Acquire) {
            return None;
        }
        Some(
            self.first_submit
                .lock_py_attached(py)
                .unwrap_or_else(PoisonError::into_inner),
        )
    }

    fn check_sendable(&self, len: usize) -> PyResult<()> {
        match self.state.load(Ordering::Acquire) {
            STATE_FINISHED => {
                return Err(PyRuntimeError::new_err("gRPC response stream is finished"));
            }
            STATE_PEER_CLOSED => {
                return Err(PyConnectionResetError::new_err("stream closed by peer"));
            }
            _ => {}
        }
        if let Some(limit) = self.max_message_bytes
            && len > limit
        {
            return Err(PyValueError::new_err(format!(
                "gRPC message of {len} bytes exceeds max_message_bytes {limit}"
            )));
        }
        Ok(())
    }

    /// End a stream a native route returned without finishing, with status `13`.
    ///
    /// A finished or peer-closed stream submits nothing.
    pub(crate) fn finish_unfinished(&self, py: Python<'_>) -> PyResult<()> {
        if matches!(
            self.state.load(Ordering::Acquire),
            STATE_FINISHED | STATE_PEER_CLOSED
        ) {
            closed_streams::forget_stream_with_py(py, self.request_id);
            return Ok(());
        }
        self.finish(
            py,
            GrpcStatus::Internal.as_u8(),
            "handler returned an unfinished stream",
            None,
        )
    }

    fn mark_peer_closed(&self, py: Python<'_>) {
        self.state.store(STATE_PEER_CLOSED, Ordering::Release);
        closed_streams::forget_stream_with_py(py, self.request_id);
    }

    /// Send one message, and the OK trailers after it when `finish` is set.
    fn submit_message(&self, py: Python<'_>, payload: &[u8], finish: bool) -> PyResult<()> {
        self.check_sendable(payload.len())?;
        let _first_submit = self.first_submit_guard(py);
        let first = self
            .state
            .compare_exchange(
                STATE_OPEN,
                STATE_HEADERS_SENT,
                Ordering::AcqRel,
                Ordering::Acquire,
            )
            .is_ok();
        if finish
            && self
                .state
                .compare_exchange(
                    STATE_HEADERS_SENT,
                    STATE_FINISHED,
                    Ordering::AcqRel,
                    Ordering::Acquire,
                )
                .is_err()
        {
            self.check_sendable(payload.len())?;
            return Err(PyRuntimeError::new_err("gRPC response stream is finished"));
        }
        let mut frame = bytes::BytesMut::new();
        encode_grpc_frame(payload, false, &mut frame);
        let trailers = if finish {
            encode_trailers(GrpcStatus::Ok, "", None)?
        } else {
            Vec::new()
        };
        let message = StreamFramePart {
            flags: if first {
                FIRST_MESSAGE_FLAGS
            } else {
                MESSAGE_FLAGS
            },
            headers_raw: if first {
                &self.content_type_header
            } else {
                &[]
            },
            body: &frame,
        };
        let end = StreamFramePart {
            flags: TRAILER_FLAGS,
            headers_raw: &trailers,
            body: &[],
        };
        let frames = [message, end];
        let parts = if finish { &frames[..] } else { &frames[..1] };
        let delivery =
            ResponseSubmitter::submit_stream_frames_inner(py, self.request_id, HTTP_OK, parts);
        if first {
            self.headers_submitted.store(true, Ordering::Release);
        }
        if finish {
            closed_streams::forget_stream_with_py(py, self.request_id);
        }
        if delivery? == StreamDelivery::Closed {
            self.mark_peer_closed(py);
            return Err(PyConnectionResetError::new_err("stream closed by peer"));
        }
        self.messages_sent.fetch_add(1, Ordering::Relaxed);
        Ok(())
    }
}

#[pymethods]
impl GrpcResponseStream {
    #[new]
    #[pyo3(signature = (request_id, content_type="application/grpc+proto", max_message_bytes=MaxMessageBytesArg(Some(4_194_304))))]
    fn new(
        request_id: u64,
        content_type: &str,
        max_message_bytes: MaxMessageBytesArg,
    ) -> PyResult<Self> {
        let mut content_type_header = Vec::with_capacity(16 + content_type.len());
        if !push_compact_pair(
            &mut content_type_header,
            b"content-type",
            content_type.as_bytes(),
        ) {
            return Err(PyValueError::new_err(
                "content_type exceeds compact wire limits",
            ));
        }
        closed_streams::register_stream(request_id);
        Ok(Self {
            request_id,
            content_type_header,
            max_message_bytes: max_message_bytes.0,
            state: AtomicU8::new(STATE_OPEN),
            messages_sent: AtomicU64::new(0),
            first_submit: Mutex::new(()),
            headers_submitted: AtomicBool::new(false),
        })
    }

    /// Frame and send one serialized message; the first call also sends response headers.
    ///
    /// A call racing the first one waits until the headers frame is submitted.
    ///
    /// Raises:
    ///     ValueError: The message exceeds ``max_message_bytes``.
    ///     ConnectionResetError: The client closed the stream.
    ///     RuntimeError: The stream is finished.
    #[pyo3(signature = (payload, /))]
    fn send(&self, py: Python<'_>, payload: &Bound<'_, PyAny>) -> PyResult<()> {
        with_buffer_slice(py, payload, |data| self.submit_message(py, data, false))
    }

    /// Send one message followed by OK trailers in a single GIL-detached submit.
    #[pyo3(signature = (payload, /))]
    fn reply(&self, py: Python<'_>, payload: &Bound<'_, PyAny>) -> PyResult<()> {
        with_buffer_slice(py, payload, |data| self.submit_message(py, data, true))
    }

    /// End the call with trailers, sending response headers first when no message went out.
    ///
    /// Raises:
    ///     ValueError: ``status`` is outside ``0`` through ``16``.
    ///     RuntimeError: The stream is already finished.
    #[pyo3(signature = (status=0, message="", details=None))]
    fn finish(
        &self,
        py: Python<'_>,
        status: u8,
        message: &str,
        details: Option<&Bound<'_, PyAny>>,
    ) -> PyResult<()> {
        let Some(status) = GrpcStatus::from_u8(status) else {
            return Err(PyValueError::new_err(format!(
                "gRPC status {status} is outside 0 through 16"
            )));
        };
        let trailers = match details {
            Some(details) if !details.is_none() => with_buffer_slice(py, details, |bytes| {
                encode_trailers(status, message, Some(bytes))
            })?,
            _ => encode_trailers(status, message, None)?,
        };
        let _first_submit = self.first_submit_guard(py);
        let previous = loop {
            let current = self.state.load(Ordering::Acquire);
            match current {
                STATE_FINISHED => {
                    return Err(PyRuntimeError::new_err(
                        "gRPC response stream is already finished",
                    ));
                }
                STATE_PEER_CLOSED => {
                    closed_streams::forget_stream_with_py(py, self.request_id);
                    return Ok(());
                }
                _ => {}
            }
            if self
                .state
                .compare_exchange(current, STATE_FINISHED, Ordering::AcqRel, Ordering::Acquire)
                .is_ok()
            {
                break current;
            }
        };
        let headers = StreamFramePart {
            flags: FIRST_MESSAGE_FLAGS,
            headers_raw: &self.content_type_header,
            body: &[],
        };
        let end = StreamFramePart {
            flags: TRAILER_FLAGS,
            headers_raw: &trailers,
            body: &[],
        };
        let frames = [headers, end];
        let parts = if previous == STATE_OPEN {
            &frames[..]
        } else {
            &frames[1..]
        };
        let result =
            ResponseSubmitter::submit_stream_frames_inner(py, self.request_id, HTTP_OK, parts);
        if previous == STATE_OPEN {
            self.headers_submitted.store(true, Ordering::Release);
        }
        closed_streams::forget_stream_with_py(py, self.request_id);
        result.map(|_| ())
    }

    #[getter]
    fn request_id(&self) -> u64 {
        self.request_id
    }

    #[getter]
    fn messages_sent(&self) -> u64 {
        self.messages_sent.load(Ordering::Relaxed)
    }

    #[getter]
    fn finished(&self) -> bool {
        self.state.load(Ordering::Acquire) == STATE_FINISHED
    }

    /// Whether the client closed the stream; checked in both open and streaming states.
    #[getter]
    fn closed(&self, py: Python<'_>) -> bool {
        let state = self.state.load(Ordering::Acquire);
        match state {
            STATE_PEER_CLOSED => true,
            STATE_OPEN | STATE_HEADERS_SENT => {
                let request_id = self.request_id;
                let closed = closed_streams::stream_closed(Some(py), request_id);
                if !closed {
                    return false;
                }
                let mut current = state;
                while matches!(current, STATE_OPEN | STATE_HEADERS_SENT) {
                    match self.state.compare_exchange(
                        current,
                        STATE_PEER_CLOSED,
                        Ordering::AcqRel,
                        Ordering::Acquire,
                    ) {
                        Ok(_) => {
                            closed_streams::forget_stream_with_py(py, request_id);
                            return true;
                        }
                        Err(next) => current = next,
                    }
                }
                current == STATE_PEER_CLOSED
            }
            _ => false,
        }
    }
}

/// Convert a ``grpc-timeout`` header value into seconds.
///
/// Raises:
///     ValueError: The value is not ``<1-8 digits><H|M|S|m|u|n>``.
#[pyfunction]
#[pyo3(name = "grpc_timeout_seconds")]
pub fn grpc_timeout_seconds(value: &str) -> PyResult<f64> {
    parse_grpc_timeout(value)
        .map(|duration| duration.as_secs_f64())
        .map_err(|err| PyValueError::new_err(err.to_string()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use vertebra_core::transport::iter_raw_headers;

    fn decoded(raw: &[u8]) -> Vec<(String, String)> {
        iter_raw_headers(raw)
            .map(|(k, v)| {
                (
                    String::from_utf8(k.to_vec()).unwrap(),
                    String::from_utf8(v.to_vec()).unwrap(),
                )
            })
            .collect()
    }

    #[test]
    fn trailers_encode_status_message_and_details() {
        assert_eq!(
            decoded(&encode_trailers(GrpcStatus::Ok, "", None).unwrap()),
            vec![("grpc-status".into(), "0".into())]
        );
        let trailers = decoded(
            &encode_trailers(GrpcStatus::NotFound, "missing task", Some(b"\x08\x05")).unwrap(),
        );
        assert_eq!(
            trailers,
            vec![
                ("grpc-status".into(), "5".into()),
                ("grpc-message".into(), "missing%20task".into()),
                ("grpc-status-details-bin".into(), "CAU".into()),
            ]
        );
    }

    #[test]
    fn max_message_bytes_allows_none_and_rejects_nonpositive_and_bool() {
        Python::initialize();
        Python::attach(|py| {
            let none_arg: MaxMessageBytesArg = py.None().bind(py).extract().expect("None allowed");
            let unbounded = GrpcResponseStream::new(100, "application/grpc+proto", none_arg)
                .expect("None disables max_message_bytes");
            assert!(unbounded.check_sendable(8 * 1024 * 1024).is_ok());

            let bounded_arg: MaxMessageBytesArg = 8_isize
                .into_pyobject(py)
                .unwrap()
                .extract()
                .expect("positive cap accepted");
            let bounded = GrpcResponseStream::new(101, "application/grpc+proto", bounded_arg)
                .expect("positive cap accepted");
            assert!(bounded.check_sendable(8).is_ok());
            assert!(bounded.check_sendable(9).is_err());

            for bad_int in [0_isize, -1_isize] {
                let obj = bad_int.into_pyobject(py).unwrap();
                let err = obj
                    .extract::<MaxMessageBytesArg>()
                    .err()
                    .expect("nonpositive must fail");
                assert!(err.is_instance_of::<PyValueError>(py));
            }

            for bad_bool in [true, false] {
                let obj = PyBool::new(py, bad_bool);
                let err = obj
                    .extract::<MaxMessageBytesArg>()
                    .err()
                    .expect("bool must fail");
                assert!(err.is_instance_of::<PyValueError>(py));
            }
        });
    }
}
