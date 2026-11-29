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
use vertebra_core::bridge::StreamDelivery;
use vertebra_core::grpc::{
    DEFAULT_MAX_GRPC_MESSAGE_SIZE, GRPC_HEADER_LEN, GrpcStatus, parse_grpc_timeout,
    percent_encode_grpc_message,
};
use vertebra_core::ipc::{FLAG_FINAL, FLAG_HEADERS_SENT, FLAG_STREAMING, FLAG_TRAILERS};

use crate::asgi::push_compact_header;
use crate::transport::{
    ResponseSubmitter, StreamFramePart, closed_streams, shm_transport_initialized,
    with_buffer_slice,
};

const STATE_OPEN: u8 = 0;
const STATE_HEADERS_SENT: u8 = 1;
const STATE_FINISHED: u8 = 2;
const STATE_PEER_CLOSED: u8 = 3;

const HTTP_OK: u16 = 200;
const MESSAGE_FLAGS: u16 = FLAG_STREAMING;
const FIRST_MESSAGE_FLAGS: u16 = FLAG_STREAMING | FLAG_HEADERS_SENT;
const TRAILER_FLAGS: u16 = FLAG_STREAMING | FLAG_TRAILERS | FLAG_FINAL;

const _: () = assert!(DEFAULT_MAX_GRPC_MESSAGE_SIZE == 4_194_304);

/// Encode `grpc-status`, `grpc-message`, and `grpc-status-details-bin` as compact headers.
fn encode_trailers(status: GrpcStatus, message: &str, details: Option<&[u8]>) -> Vec<u8> {
    let mut trailers = Vec::with_capacity(32 + message.len() + details.map_or(0, <[u8]>::len));
    push_compact_header(
        &mut trailers,
        b"grpc-status",
        status.as_code_str().as_bytes(),
    );
    if !message.is_empty() {
        push_compact_header(
            &mut trailers,
            b"grpc-message",
            percent_encode_grpc_message(message).as_bytes(),
        );
    }
    if let Some(details) = details {
        push_compact_header(
            &mut trailers,
            b"grpc-status-details-bin",
            STANDARD_NO_PAD.encode(details).as_bytes(),
        );
    }
    trailers
}

/// Write one uncompressed Length-Prefixed Message frame for `payload`.
fn lpm_frame(payload: &[u8]) -> Vec<u8> {
    let mut frame = Vec::with_capacity(GRPC_HEADER_LEN + payload.len());
    frame.push(0);
    frame.extend_from_slice(&(payload.len() as u32).to_be_bytes());
    frame.extend_from_slice(payload);
    frame
}

/// One gRPC call's response: messages, headers, and trailers, framed and sent in Rust.
#[pyclass(name = "GrpcResponseStream", module = "vertebra._vertebra", frozen)]
pub struct GrpcResponseStream {
    request_id: u64,
    content_type_header: Vec<u8>,
    max_message_bytes: usize,
    state: AtomicU8,
    messages_sent: AtomicU64,
    /// Held by the first submit until its headers frame is submitted, so a concurrent
    /// send or finish cannot submit a frame ahead of the headers.
    first_submit: Mutex<()>,
    headers_submitted: AtomicBool,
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
        if len > self.max_message_bytes {
            return Err(PyValueError::new_err(format!(
                "gRPC message of {len} bytes exceeds max_message_bytes {}",
                self.max_message_bytes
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
            closed_streams::forget_stream(self.request_id);
            return Ok(());
        }
        self.finish(
            py,
            GrpcStatus::Internal.as_u8(),
            "handler returned an unfinished stream",
            None,
        )
    }

    fn mark_peer_closed(&self) {
        self.state.store(STATE_PEER_CLOSED, Ordering::Release);
        closed_streams::forget_stream(self.request_id);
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
        if first && !finish {
            closed_streams::register_stream(self.request_id);
        }
        let frame = lpm_frame(payload);
        let trailers = if finish {
            encode_trailers(GrpcStatus::Ok, "", None)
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
        if delivery? == StreamDelivery::Closed {
            self.mark_peer_closed();
            return Err(PyConnectionResetError::new_err("stream closed by peer"));
        }
        self.messages_sent.fetch_add(1, Ordering::Relaxed);
        if finish {
            closed_streams::forget_stream(self.request_id);
        }
        Ok(())
    }
}

#[pymethods]
impl GrpcResponseStream {
    #[new]
    #[pyo3(signature = (request_id, content_type="application/grpc+proto", max_message_bytes=4_194_304))]
    fn new(request_id: u64, content_type: &str, max_message_bytes: usize) -> Self {
        let mut content_type_header = Vec::with_capacity(16 + content_type.len());
        push_compact_header(
            &mut content_type_header,
            b"content-type",
            content_type.as_bytes(),
        );
        Self {
            request_id,
            content_type_header,
            max_message_bytes,
            state: AtomicU8::new(STATE_OPEN),
            messages_sent: AtomicU64::new(0),
            first_submit: Mutex::new(()),
            headers_submitted: AtomicBool::new(false),
        }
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
                    closed_streams::forget_stream(self.request_id);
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
        let trailers = match details {
            Some(details) if !details.is_none() => with_buffer_slice(py, details, |bytes| {
                Ok(encode_trailers(status, message, Some(bytes)))
            })?,
            _ => encode_trailers(status, message, None),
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
        closed_streams::forget_stream(self.request_id);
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

    /// Whether the client closed the stream; checked only after response headers went out.
    #[getter]
    fn closed(&self, py: Python<'_>) -> bool {
        match self.state.load(Ordering::Acquire) {
            STATE_PEER_CLOSED => true,
            STATE_HEADERS_SENT => {
                let request_id = self.request_id;
                let closed = if shm_transport_initialized() {
                    closed_streams::stream_closed(request_id)
                } else {
                    py.detach(|| closed_streams::stream_closed(request_id))
                };
                if closed
                    && self
                        .state
                        .compare_exchange(
                            STATE_HEADERS_SENT,
                            STATE_PEER_CLOSED,
                            Ordering::AcqRel,
                            Ordering::Acquire,
                        )
                        .is_ok()
                {
                    closed_streams::forget_stream(request_id);
                }
                closed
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
            decoded(&encode_trailers(GrpcStatus::Ok, "", None)),
            vec![("grpc-status".into(), "0".into())]
        );
        let trailers = decoded(&encode_trailers(
            GrpcStatus::NotFound,
            "missing task",
            Some(b"\x08\x05"),
        ));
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
    fn lpm_frame_prefixes_length_big_endian() {
        assert_eq!(lpm_frame(b""), vec![0, 0, 0, 0, 0]);
        assert_eq!(lpm_frame(b"ab"), vec![0, 0, 0, 0, 2, b'a', b'b']);
    }
}
