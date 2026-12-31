//! Python binding for the ingress SSE hub.
//!
//! Workers publish each event once with `sse_publish` and hand a connection to the
//! hub by returning a [`TopicSubscription`]. Embedded workers send flagged
//! stream frames directly to the bridge. SHM workers encode them as `VRE2`
//! frames on the same tier to preserve submission order.

use std::cell::RefCell;
use std::sync::{Arc, Mutex};

use pyo3::exceptions::PyValueError;
use pyo3::prelude::*;
use pyo3::types::{PyBytes, PyDict, PyString};

use vertebra_core::bridge::{BatchBridge, ResponseStreamFrame, StreamDelivery};
use vertebra_core::ipc::{
    FLAG_FINAL, FLAG_HEADERS_SENT, FLAG_SSE_ATTACH, FLAG_SSE_PUBLISH, FLAG_STREAMING,
};
use vertebra_core::sse_control::{
    AttachRequest, ReplayMode, SSE_DETACH_CHANNEL_PREFIX, SSE_DETACH_EMBEDDED, SseControlError,
    TopicOp, TopicOpKind, decode_attach_request, decode_topic_op, encode_attach_request,
    encode_topic_op,
};

use vertebra_core::transport::{encode_headers_compact, iter_raw_headers};

use crate::asgi::encode_py_headers_into;
use crate::transport::{
    ResponseSubmitter, max_stream_frame_payload, shm_transport_initialized, with_buffer_slice,
};

thread_local! {
    static CONTROL: RefCell<Vec<u8>> = RefCell::new(Vec::with_capacity(256));
}

fn control_error(err: SseControlError) -> PyErr {
    PyValueError::new_err(err.to_string())
}

fn check_frame_size(control: usize, payload: usize) -> PyResult<()> {
    let limit = max_stream_frame_payload();
    if control.saturating_add(payload) > limit {
        return Err(PyValueError::new_err(format!(
            "SSE hub frame of {} bytes exceeds max_stream_frame_payload ({limit})",
            control + payload
        )));
    }
    Ok(())
}

fn submit_op(py: Python<'_>, op: &TopicOp<'_>, data: &[u8]) -> PyResult<()> {
    CONTROL.with(|cell| {
        let mut control = cell.borrow_mut();
        control.clear();
        encode_topic_op(op, &mut control).map_err(control_error)?;
        if !shm_transport_initialized()
            && let Some(bridge) = BatchBridge::get()
        {
            return submit_embedded_op(bridge, &control, data);
        }
        check_frame_size(control.len(), data.len())?;
        ResponseSubmitter::submit_stream_frame_inner(
            py,
            0,
            0,
            FLAG_STREAMING | FLAG_SSE_PUBLISH,
            &control,
            data,
        )
    })
}

/// Hand a publish frame to the embedded stream sink with the GIL held.
///
/// The sink routes publish frames to `SseHub::apply`, which appends and broadcasts
/// without waiting on any client, so the GIL release that data frames need for
/// backpressure is skipped. Embedded frames are not limited to one ring slot.
fn submit_embedded_op(bridge: &BatchBridge, control: &[u8], data: &[u8]) -> PyResult<()> {
    let frame = ResponseStreamFrame {
        request_id: 0,
        status: 0,
        flags: FLAG_STREAMING | FLAG_SSE_PUBLISH,
        headers_raw: bytes::Bytes::copy_from_slice(control),
        body: bytes::Bytes::copy_from_slice(data),
    };
    bridge.submit_stream_frame(frame).map(|_| ()).map_err(|_| {
        pyo3::exceptions::PyRuntimeError::new_err(
            "SSE hub publish has no stream sink; the embedded server is not running",
        )
    })
}

/// Publish one event to a scoped hub topic.
///
/// `data` is the payload encoded once by the caller; `str` is sent as UTF-8.
/// An empty `id` with `assign_id` set makes the hub use the entry's sequence as its id.
#[pyfunction]
#[pyo3(signature = (topic, id, event, data, *, terminal=false, pause=false, seq=0, assign_id=false))]
pub fn sse_publish(
    py: Python<'_>,
    topic: &str,
    id: &str,
    event: &str,
    data: &Bound<'_, PyAny>,
    terminal: bool,
    pause: bool,
    seq: u64,
    assign_id: bool,
) -> PyResult<()> {
    let op = TopicOp {
        kind: if terminal {
            TopicOpKind::Terminal
        } else {
            TopicOpKind::Event
        },
        topic,
        id,
        event,
        seq,
        pause,
        assign_id,
        replay_capacity: 0,
        idle_ttl_ms: 0,
        owner: "",
    };
    if let Ok(text) = data.cast::<PyString>() {
        return submit_op(py, &op, text.to_str()?.as_bytes());
    }
    with_buffer_slice(py, data, |slice| submit_op(py, &op, slice))
}

/// Create a scoped topic with its owner, replay capacity, and idle TTL.
#[pyfunction]
#[pyo3(signature = (topic, *, owner="", replay_capacity=0, idle_ttl_ms=0))]
pub fn sse_open_topic(
    py: Python<'_>,
    topic: &str,
    owner: &str,
    replay_capacity: u32,
    idle_ttl_ms: u32,
) -> PyResult<()> {
    let mut op = TopicOp::new(TopicOpKind::Configure, topic);
    op.owner = owner;
    op.replay_capacity = replay_capacity;
    op.idle_ttl_ms = idle_ttl_ms;
    submit_op(py, &op, b"")
}

/// End every subscriber of a scoped topic and keep its replay ring.
#[pyfunction]
pub fn sse_end_topic(py: Python<'_>, topic: &str) -> PyResult<()> {
    submit_op(py, &TopicOp::new(TopicOpKind::End, topic), b"")
}

/// End every subscriber of a scoped topic and drop it.
#[pyfunction]
pub fn sse_close_topic(py: Python<'_>, topic: &str) -> PyResult<()> {
    submit_op(py, &TopicOp::new(TopicOpKind::Close, topic), b"")
}

/// Whether stream frames have a delivery path: an SHM transport, or a bridge with a stream sink.
#[pyfunction]
pub fn sse_hub_ready() -> bool {
    shm_transport_initialized() || BatchBridge::get().is_some_and(BatchBridge::has_stream_sink)
}

/// Take the topics of hub subscriptions that ended since the last call.
#[pyfunction]
pub fn sse_drain_detached(py: Python<'_>) -> PyResult<Vec<String>> {
    if !shm_transport_initialized() {
        return Ok(BatchBridge::get()
            .map(BatchBridge::drain_sse_detached)
            .unwrap_or_default());
    }
    drain_shm_detached(py)
}

#[cfg(any(unix, windows))]
fn drain_shm_detached(py: Python<'_>) -> PyResult<Vec<String>> {
    let Some(table) = crate::broker::resolve_env_lease_table()? else {
        return Ok(Vec::new());
    };
    let channel = detach_channel();
    let frames = py.detach(|| table.drain_channel(channel.as_bytes()));
    Ok(frames
        .into_iter()
        .filter_map(|frame| String::from_utf8(frame.payload).ok())
        .collect())
}

#[cfg(not(any(unix, windows)))]
fn drain_shm_detached(_py: Python<'_>) -> PyResult<Vec<String>> {
    Ok(Vec::new())
}

fn detach_channel() -> String {
    if shm_transport_initialized() {
        format!("{SSE_DETACH_CHANNEL_PREFIX}{}", std::process::id())
    } else {
        SSE_DETACH_EMBEDDED.to_owned()
    }
}

fn parse_replay(replay: &str) -> PyResult<ReplayMode> {
    match replay {
        "live" => Ok(ReplayMode::Live),
        "cursor" => Ok(ReplayMode::Cursor),
        "retained" => Ok(ReplayMode::Retained),
        other => Err(PyValueError::new_err(format!(
            "replay must be 'live', 'cursor', or 'retained', not {other:?}"
        ))),
    }
}

fn copy_buffer(py: Python<'_>, obj: &Bound<'_, PyAny>) -> PyResult<Vec<u8>> {
    with_buffer_slice(py, obj, |slice| Ok(slice.to_vec()))
}

/// Handler return value that hands the connection to a scoped hub topic.
///
/// Native routes return it alone or as the body of a `(status, headers, body)`
/// tuple. Buffers are copied at construction.
#[cfg_attr(
    not(Py_GIL_DISABLED),
    pyclass(module = "vertebra._vertebra", frozen, freelist = 128, immutable_type)
)]
#[cfg_attr(
    Py_GIL_DISABLED,
    pyclass(module = "vertebra._vertebra", frozen, immutable_type)
)]
pub struct TopicSubscription {
    topic: String,
    replay: ReplayMode,
    cursor: String,
    resume_seq: u64,
    owner: String,
    max_owner_streams: u16,
    reject_status: u16,
    reject_body: Vec<u8>,
    exceeded_frame: Vec<u8>,
    prelude: Vec<u8>,
    data_prefix: Vec<u8>,
    data_suffix: Vec<u8>,
    headers: Vec<(String, String)>,
    detach_channel: String,
    evict_on_detach: bool,
    end_on_pause: bool,
}

#[pymethods]
impl TopicSubscription {
    #[new]
    #[pyo3(signature = (
        topic,
        *,
        replay="live",
        cursor="",
        resume_seq=0,
        owner="",
        max_owner_streams=0,
        rejection=None,
        exceeded_frame=None,
        prelude=None,
        data_prefix=None,
        data_suffix=None,
        headers=None,
        notify_detach=false,
        evict_on_detach=false,
        end_on_pause=false,
    ))]
    fn new(
        py: Python<'_>,
        topic: &str,
        replay: &str,
        cursor: &str,
        resume_seq: u64,
        owner: &str,
        max_owner_streams: u16,
        rejection: Option<(u16, Bound<'_, PyAny>)>,
        exceeded_frame: Option<Bound<'_, PyAny>>,
        prelude: Option<Bound<'_, PyAny>>,
        data_prefix: Option<Bound<'_, PyAny>>,
        data_suffix: Option<Bound<'_, PyAny>>,
        headers: Option<Vec<(String, String)>>,
        notify_detach: bool,
        evict_on_detach: bool,
        end_on_pause: bool,
    ) -> PyResult<Self> {
        let replay = parse_replay(replay)?;
        let copy = |value: Option<Bound<'_, PyAny>>| -> PyResult<Vec<u8>> {
            value.map_or_else(|| Ok(Vec::new()), |v| copy_buffer(py, &v))
        };
        let (reject_status, reject_body) = match rejection {
            Some((status, body)) => (status, copy_buffer(py, &body)?),
            None => (0, Vec::new()),
        };
        let subscription = Self {
            topic: topic.to_owned(),
            replay,
            cursor: cursor.to_owned(),
            resume_seq,
            owner: owner.to_owned(),
            max_owner_streams,
            reject_status,
            reject_body,
            exceeded_frame: copy(exceeded_frame)?,
            prelude: copy(prelude)?,
            data_prefix: copy(data_prefix)?,
            data_suffix: copy(data_suffix)?,
            headers: headers.unwrap_or_default(),
            detach_channel: if notify_detach {
                detach_channel()
            } else {
                String::new()
            },
            evict_on_detach,
            end_on_pause,
        };
        subscription.encode(&mut Vec::new())?;
        Ok(subscription)
    }

    /// Scoped topic the connection attaches to.
    #[getter]
    fn topic(&self) -> &str {
        &self.topic
    }

    /// Replay mode: `"live"`, `"cursor"`, or `"retained"`.
    #[getter]
    fn replay(&self) -> &'static str {
        match self.replay {
            ReplayMode::Live => "live",
            ReplayMode::Cursor => "cursor",
            ReplayMode::Retained => "retained",
        }
    }

    /// Event id after which cursor replay starts.
    #[getter]
    fn cursor(&self) -> &str {
        &self.cursor
    }

    /// Bytes sent before replay and live frames.
    #[getter]
    fn prelude<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes> {
        PyBytes::new(py, &self.prelude)
    }

    /// Sequence above which replay starts, or `0`.
    #[getter]
    fn resume_seq(&self) -> u64 {
        self.resume_seq
    }

    fn __repr__(&self) -> String {
        format!(
            "TopicSubscription(topic={:?}, replay={:?}, cursor={:?})",
            self.topic,
            self.replay(),
            self.cursor
        )
    }
}

impl TopicSubscription {
    fn encode(&self, dst: &mut Vec<u8>) -> PyResult<()> {
        let request = AttachRequest {
            topic: &self.topic,
            replay: self.replay,
            cursor: &self.cursor,
            resume_seq: self.resume_seq,
            owner: &self.owner,
            max_owner_streams: self.max_owner_streams,
            reject_status: self.reject_status,
            reject_body: &self.reject_body,
            exceeded_frame: &self.exceeded_frame,
            prelude: &self.prelude,
            data_prefix: &self.data_prefix,
            data_suffix: &self.data_suffix,
            detach_channel: &self.detach_channel,
            evict_on_detach: self.evict_on_detach,
            end_on_pause: self.end_on_pause,
        };
        encode_attach_request(&request, dst).map_err(control_error)
    }
}

/// Complete `request_id` by attaching its connection to the subscription's hub topic.
///
/// `headers` entries override the subscription's headers of the same name.
#[pyfunction]
#[pyo3(signature = (request_id, subscription, status=200, headers=None))]
pub fn submit_topic_subscription(
    py: Python<'_>,
    request_id: u64,
    subscription: &Bound<'_, TopicSubscription>,
    status: u16,
    headers: Option<&Bound<'_, PyAny>>,
) -> PyResult<()> {
    let subscription = subscription.get();
    let mut extra_raw = Vec::new();
    if let Some(extra) = headers
        && !extra.is_none()
    {
        let mut has_content_length = false;
        encode_py_headers_into(py, extra, &mut extra_raw, &mut has_content_length)?;
    }
    let extra: Vec<(Vec<u8>, Vec<u8>)> = iter_raw_headers(&extra_raw)
        .map(|(name, value)| (name.to_vec(), value.to_vec()))
        .collect();
    let mut pairs: Vec<(Vec<u8>, Vec<u8>)> = subscription
        .headers
        .iter()
        .filter(|(name, _)| {
            !extra
                .iter()
                .any(|(other, _)| other.eq_ignore_ascii_case(name.as_bytes()))
        })
        .map(|(name, value)| (name.as_bytes().to_vec(), value.as_bytes().to_vec()))
        .collect();
    pairs.extend(extra);
    let headers_raw = encode_headers_compact(&pairs);
    let mut body = Vec::new();
    subscription.encode(&mut body)?;
    check_frame_size(headers_raw.len(), body.len())?;
    ResponseSubmitter::submit_stream_frame_inner(
        py,
        request_id,
        status,
        FLAG_STREAMING | FLAG_HEADERS_SENT | FLAG_FINAL | FLAG_SSE_ATTACH,
        &headers_raw,
        &body,
    )
}

static CAPTURED: Mutex<Vec<ResponseStreamFrame>> = Mutex::new(Vec::new());

/// Install (or remove) an embedded stream sink that records every frame for tests.
///
/// With `record=False` the sink accepts frames without keeping them, for benchmarks.
#[pyfunction]
#[pyo3(name = "sse_capture", signature = (enabled=true, *, record=true))]
pub fn sse_capture(enabled: bool, record: bool) -> PyResult<()> {
    let bridge = BatchBridge::get().ok_or_else(|| {
        pyo3::exceptions::PyRuntimeError::new_err(
            "transport not initialized; call init_transport() first",
        )
    })?;
    if let Ok(mut captured) = CAPTURED.lock() {
        captured.clear();
    }
    if enabled && !record {
        bridge.set_stream_sink(Arc::new(|_: ResponseStreamFrame| StreamDelivery::Accepted));
    } else if enabled {
        bridge.set_stream_sink(Arc::new(|frame: ResponseStreamFrame| {
            if let Ok(mut captured) = CAPTURED.lock() {
                captured.push(frame);
            }
            StreamDelivery::Accepted
        }));
    } else {
        bridge.clear_stream_sink();
    }
    Ok(())
}

fn replay_name(mode: ReplayMode) -> &'static str {
    match mode {
        ReplayMode::Live => "live",
        ReplayMode::Cursor => "cursor",
        ReplayMode::Retained => "retained",
    }
}

fn describe_frame<'py>(
    py: Python<'py>,
    frame: &ResponseStreamFrame,
) -> PyResult<Bound<'py, PyDict>> {
    let out = PyDict::new(py);
    out.set_item("request_id", frame.request_id)?;
    out.set_item("status", frame.status)?;
    out.set_item("flags", frame.flags)?;
    if frame.is_sse_publish() {
        let op = decode_topic_op(&frame.headers_raw)
            .ok_or_else(|| PyValueError::new_err("undecodable topic operation"))?;
        let kind = match op.kind {
            TopicOpKind::Event => "event",
            TopicOpKind::Terminal => "terminal",
            TopicOpKind::End => "end",
            TopicOpKind::Close => "close",
            TopicOpKind::Configure => "configure",
        };
        out.set_item("op", kind)?;
        out.set_item("topic", op.topic)?;
        out.set_item("id", op.id)?;
        out.set_item("event", op.event)?;
        out.set_item("seq", op.seq)?;
        out.set_item("pause", op.pause)?;
        out.set_item("assign_id", op.assign_id)?;
        out.set_item("owner", op.owner)?;
        out.set_item("replay_capacity", op.replay_capacity)?;
        out.set_item("idle_ttl_ms", op.idle_ttl_ms)?;
        out.set_item("data", PyBytes::new(py, &frame.body))?;
    } else if frame.is_sse_attach() {
        let req = decode_attach_request(&frame.body)
            .ok_or_else(|| PyValueError::new_err("undecodable attach request"))?;
        out.set_item("op", "attach")?;
        let headers: Vec<(Bound<'py, PyBytes>, Bound<'py, PyBytes>)> = frame
            .iter_headers()
            .map(|(k, v)| (PyBytes::new(py, k), PyBytes::new(py, v)))
            .collect();
        out.set_item("headers", headers)?;
        out.set_item("topic", req.topic)?;
        out.set_item("replay", replay_name(req.replay))?;
        out.set_item("cursor", req.cursor)?;
        out.set_item("resume_seq", req.resume_seq)?;
        out.set_item("owner", req.owner)?;
        out.set_item("max_owner_streams", req.max_owner_streams)?;
        out.set_item("reject_status", req.reject_status)?;
        out.set_item("reject_body", PyBytes::new(py, req.reject_body))?;
        out.set_item("exceeded_frame", PyBytes::new(py, req.exceeded_frame))?;
        out.set_item("prelude", PyBytes::new(py, req.prelude))?;
        out.set_item("data_prefix", PyBytes::new(py, req.data_prefix))?;
        out.set_item("data_suffix", PyBytes::new(py, req.data_suffix))?;
        out.set_item("detach_channel", req.detach_channel)?;
        out.set_item("evict_on_detach", req.evict_on_detach)?;
        out.set_item("end_on_pause", req.end_on_pause)?;
    } else {
        out.set_item("op", "stream")?;
        out.set_item("data", PyBytes::new(py, &frame.body))?;
    }
    Ok(out)
}

/// Take the frames recorded since `sse_capture`, decoded into dictionaries.
#[pyfunction]
#[pyo3(name = "sse_captured")]
pub fn sse_captured(py: Python<'_>) -> PyResult<Vec<Bound<'_, PyDict>>> {
    let frames: Vec<ResponseStreamFrame> = CAPTURED
        .lock()
        .map(|mut captured| captured.drain(..).collect())
        .unwrap_or_default();
    frames
        .iter()
        .map(|frame| describe_frame(py, frame))
        .collect()
}

/// Queue an embedded detach notice for `topic`, as the ingress does when a subscriber leaves.
#[pyfunction]
#[pyo3(name = "sse_push_detached")]
pub fn sse_push_detached(topic: &str) -> PyResult<()> {
    let bridge = BatchBridge::get().ok_or_else(|| {
        pyo3::exceptions::PyRuntimeError::new_err(
            "transport not initialized; call init_transport() first",
        )
    })?;
    bridge.push_sse_detached(topic);
    Ok(())
}

/// Register the SSE hub functions and `TopicSubscription` on the module.
pub fn register(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<TopicSubscription>()?;
    m.add_function(wrap_pyfunction!(sse_publish, m)?)?;
    m.add_function(wrap_pyfunction!(sse_open_topic, m)?)?;
    m.add_function(wrap_pyfunction!(sse_end_topic, m)?)?;
    m.add_function(wrap_pyfunction!(sse_close_topic, m)?)?;
    m.add_function(wrap_pyfunction!(sse_hub_ready, m)?)?;
    m.add_function(wrap_pyfunction!(sse_drain_detached, m)?)?;
    m.add_function(wrap_pyfunction!(submit_topic_subscription, m)?)?;
    m.add_function(wrap_pyfunction!(sse_push_detached, m)?)?;
    Ok(())
}

/// Register internal SSE capture helpers on the `_testing` submodule.
pub fn register_testing(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_function(wrap_pyfunction!(sse_capture, m)?)?;
    m.add_function(wrap_pyfunction!(sse_captured, m)?)?;
    Ok(())
}
