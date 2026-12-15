//! Worker-side SHM WebTransport session and stream bridge for `Topology::Shm`.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex as StdMutex, PoisonError, RwLock};

use bytes::Bytes;
use pyo3::prelude::*;
use tokio::sync::{Mutex as AsyncMutex, Notify, mpsc, oneshot};
use vertebra_core::bridge::{
    BatchBridge, ResponseStreamFrame, StreamDelivery, WebTransportBridgeError, WebTransportFuture,
    WebTransportRecvStreamHandle, WebTransportRecvStreamOps, WebTransportSendStreamHandle,
    WebTransportSendStreamOps, WebTransportSessionHandle, WebTransportSessionOps, WebTransportSink,
    WebTransportStreamHandle, WebTransportStreamOps,
};
use vertebra_core::ipc::{FLAG_FINAL, FLAG_HEADERS_SENT, FLAG_STREAMING};
use vertebra_core::py_async::runtime_handle;
use vertebra_core::transport::iter_raw_headers;
use vertebra_core::webtransport_ipc::{
    WT_OUT_OPEN_BI, WT_OUT_OPEN_UNI, WT_OUT_STREAM_RESET, WT_OUT_STREAM_STOP_SENDING, WtInboundOp,
    decode_wt_in_op, encode_wt_out_close, encode_wt_out_datagram, encode_wt_out_open_stream,
    encode_wt_out_stream_control, encode_wt_out_stream_data,
};

use crate::request::Request;
use crate::transport::{
    ResponseSubmitter, StreamFramePart, shm_transport_initialized,
    submit_shm_stream_frames_detached,
};

const WT_OUT_CHUNK_BYTES: usize = 32 * 1024;
const DATAGRAM_CHANNEL_CAPACITY: usize = 256;

static SHM_WT_SINK: RwLock<Option<WebTransportSink>> = RwLock::new(None);
static SHM_WT_SESSIONS: LazyLock<StdMutex<HashMap<u64, Arc<ShmWebTransportSession>>>> =
    LazyLock::new(|| StdMutex::new(HashMap::new()));

pub(crate) fn set_shm_webtransport_sink(sink: WebTransportSink) {
    if let Ok(mut guard) = SHM_WT_SINK.write() {
        *guard = Some(sink);
    }
}

pub(crate) fn clear_shm_webtransport_sink() {
    if let Ok(mut guard) = SHM_WT_SINK.write() {
        *guard = None;
    }
}

pub(crate) fn has_shm_webtransport_sink() -> bool {
    SHM_WT_SINK.read().ok().is_some_and(|guard| guard.is_some())
}

fn active_wt_sink() -> Option<WebTransportSink> {
    if shm_transport_initialized() {
        return SHM_WT_SINK.read().ok().and_then(|guard| guard.clone());
    }
    if let Some(sink) = SHM_WT_SINK.read().ok().and_then(|guard| guard.clone()) {
        return Some(sink);
    }
    None
}

fn send_wt_out_record_blocking(
    open_request_id: u64,
    record: Bytes,
    final_frame: bool,
) -> Result<StreamDelivery, WebTransportBridgeError> {
    let flags = if final_frame {
        FLAG_STREAMING | FLAG_FINAL
    } else {
        FLAG_STREAMING
    };
    if shm_transport_initialized() {
        let part = StreamFramePart {
            flags,
            headers_raw: &[],
            body: &record,
        };
        return submit_shm_stream_frames_detached(open_request_id, 0, &[part])
            .map_err(|(_, err)| WebTransportBridgeError::Stream(err.to_string()));
    }
    if let Some(bridge) = BatchBridge::get() {
        return bridge
            .submit_stream_frame(ResponseStreamFrame {
                request_id: open_request_id,
                status: 0,
                flags,
                headers_raw: Bytes::new(),
                body: record,
            })
            .map_err(|err| WebTransportBridgeError::Stream(err.to_string()));
    }
    Err(WebTransportBridgeError::Stream(
        "transport disconnected".to_string(),
    ))
}

async fn send_wt_out_record(
    open_request_id: u64,
    record: Bytes,
    final_frame: bool,
) -> Result<StreamDelivery, WebTransportBridgeError> {
    tokio::task::spawn_blocking(move || {
        send_wt_out_record_blocking(open_request_id, record, final_frame)
    })
    .await
    .map_err(|err| WebTransportBridgeError::Stream(err.to_string()))?
}

struct InboundBuffer {
    stream_id: u64,
    open_request_id: u64,
    session_id: u64,
    inbound: StdMutex<VecDeque<u8>>,
    inbound_eof: AtomicBool,
    inbound_err: StdMutex<Option<String>>,
    inbound_notify: Notify,
    outbound_finished: AtomicBool,
    session_closed: Arc<AtomicBool>,
}

impl InboundBuffer {
    fn new(
        stream_id: u64,
        open_request_id: u64,
        session_id: u64,
        session_closed: Arc<AtomicBool>,
    ) -> Self {
        Self {
            stream_id,
            open_request_id,
            session_id,
            inbound: StdMutex::new(VecDeque::new()),
            inbound_eof: AtomicBool::new(false),
            inbound_err: StdMutex::new(None),
            inbound_notify: Notify::new(),
            outbound_finished: AtomicBool::new(false),
            session_closed,
        }
    }

    fn push_data(&self, data: &[u8], fin: bool) {
        if !data.is_empty() {
            let mut guard = self.inbound.lock().unwrap_or_else(PoisonError::into_inner);
            guard.extend(data);
        }
        if fin {
            self.inbound_eof.store(true, Ordering::Release);
        }
        self.inbound_notify.notify_waiters();
    }

    fn push_reset(&self, error_code: u64) {
        let mut guard = self
            .inbound_err
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if guard.is_none() {
            *guard = Some(format!("stream reset by peer ({error_code})"));
        }
        self.inbound_notify.notify_waiters();
    }

    async fn recv(&self, max_bytes: usize) -> Result<Bytes, WebTransportBridgeError> {
        if max_bytes == 0 {
            return Ok(Bytes::new());
        }
        loop {
            {
                let mut guard = self.inbound.lock().unwrap_or_else(PoisonError::into_inner);
                if !guard.is_empty() {
                    let count = max_bytes.min(guard.len());
                    let out: Vec<u8> = guard.drain(..count).collect();
                    return Ok(Bytes::from(out));
                }
                if let Some(ref msg) = *self
                    .inbound_err
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                {
                    return Err(WebTransportBridgeError::Stream(msg.clone()));
                }
                if self.inbound_eof.load(Ordering::Acquire) {
                    return Ok(Bytes::new());
                }
                if self.session_closed.load(Ordering::Acquire) {
                    return Err(WebTransportBridgeError::Stream(
                        "stream closed by peer".to_string(),
                    ));
                }
            }
            self.inbound_notify.notified().await;
        }
    }

    async fn send_data(&self, data: Bytes) -> Result<(), WebTransportBridgeError> {
        if self.session_closed.load(Ordering::Acquire) {
            return Err(WebTransportBridgeError::SessionClosed(self.session_id));
        }
        if self.outbound_finished.load(Ordering::Acquire) {
            return Err(WebTransportBridgeError::Stream(
                "stream already finished".to_string(),
            ));
        }
        let mut offset = 0usize;
        while offset < data.len() {
            let end = (offset + WT_OUT_CHUNK_BYTES).min(data.len());
            let record = encode_wt_out_stream_data(self.stream_id, false, &data[offset..end]);
            let delivery = send_wt_out_record(self.open_request_id, record, false).await?;
            if delivery == StreamDelivery::Closed {
                return Err(WebTransportBridgeError::Stream(
                    "stream closed by peer".to_string(),
                ));
            }
            offset = end;
        }
        Ok(())
    }

    async fn finish_send(&self) -> Result<(), WebTransportBridgeError> {
        if self.session_closed.load(Ordering::Acquire) {
            return Err(WebTransportBridgeError::SessionClosed(self.session_id));
        }
        if self.outbound_finished.swap(true, Ordering::AcqRel) {
            return Ok(());
        }
        let record = encode_wt_out_stream_data(self.stream_id, true, &[]);
        let delivery = send_wt_out_record(self.open_request_id, record, false).await?;
        if delivery == StreamDelivery::Closed {
            return Err(WebTransportBridgeError::Stream(
                "stream closed by peer".to_string(),
            ));
        }
        Ok(())
    }
}

struct ShmWebTransportStream {
    inner: InboundBuffer,
}

impl WebTransportStreamOps for ShmWebTransportStream {
    fn stream_id(&self) -> u64 {
        self.inner.stream_id
    }

    fn recv(
        self: Arc<Self>,
        max_bytes: usize,
    ) -> WebTransportFuture<Result<Bytes, WebTransportBridgeError>> {
        Box::pin(async move { self.inner.recv(max_bytes).await })
    }

    fn send(
        self: Arc<Self>,
        data: Bytes,
    ) -> WebTransportFuture<Result<(), WebTransportBridgeError>> {
        Box::pin(async move { self.inner.send_data(data).await })
    }

    fn finish(self: Arc<Self>) -> WebTransportFuture<Result<(), WebTransportBridgeError>> {
        Box::pin(async move { self.inner.finish_send().await })
    }
}

struct ShmWebTransportRecvStream {
    inner: InboundBuffer,
}

impl WebTransportRecvStreamOps for ShmWebTransportRecvStream {
    fn stream_id(&self) -> u64 {
        self.inner.stream_id
    }

    fn recv(
        self: Arc<Self>,
        max_bytes: usize,
    ) -> WebTransportFuture<Result<Bytes, WebTransportBridgeError>> {
        Box::pin(async move { self.inner.recv(max_bytes).await })
    }

    fn stop_sending(
        self: Arc<Self>,
        error_code: u64,
    ) -> WebTransportFuture<Result<(), WebTransportBridgeError>> {
        Box::pin(async move {
            if self.inner.session_closed.load(Ordering::Acquire) {
                return Err(WebTransportBridgeError::SessionClosed(
                    self.inner.session_id,
                ));
            }
            let record = encode_wt_out_stream_control(
                WT_OUT_STREAM_STOP_SENDING,
                self.inner.stream_id,
                error_code,
            );
            let _ = send_wt_out_record(self.inner.open_request_id, record, false).await?;
            Ok(())
        })
    }
}

struct ShmWebTransportSendStream {
    inner: InboundBuffer,
}

impl WebTransportSendStreamOps for ShmWebTransportSendStream {
    fn stream_id(&self) -> u64 {
        self.inner.stream_id
    }

    fn send(
        self: Arc<Self>,
        data: Bytes,
    ) -> WebTransportFuture<Result<(), WebTransportBridgeError>> {
        Box::pin(async move { self.inner.send_data(data).await })
    }

    fn finish(self: Arc<Self>) -> WebTransportFuture<Result<(), WebTransportBridgeError>> {
        Box::pin(async move { self.inner.finish_send().await })
    }

    fn reset(
        self: Arc<Self>,
        error_code: u64,
    ) -> WebTransportFuture<Result<(), WebTransportBridgeError>> {
        Box::pin(async move {
            if self.inner.session_closed.load(Ordering::Acquire) {
                return Err(WebTransportBridgeError::SessionClosed(
                    self.inner.session_id,
                ));
            }
            self.inner.outbound_finished.store(true, Ordering::Release);
            let record =
                encode_wt_out_stream_control(WT_OUT_STREAM_RESET, self.inner.stream_id, error_code);
            let _ = send_wt_out_record(self.inner.open_request_id, record, false).await?;
            Ok(())
        })
    }
}

type PendingOpenBiMap = StdMutex<
    HashMap<u64, oneshot::Sender<Result<WebTransportStreamHandle, WebTransportBridgeError>>>,
>;
type PendingOpenUniMap = StdMutex<
    HashMap<u64, oneshot::Sender<Result<WebTransportSendStreamHandle, WebTransportBridgeError>>>,
>;

pub(crate) struct ShmWebTransportSession {
    wt_conn_id: u64,
    open_request_id: u64,
    session_id: u64,
    path: String,
    headers: Vec<(Vec<u8>, Vec<u8>)>,
    closed: Arc<AtomicBool>,
    close_sent: AtomicBool,
    bidi_in_tx: StdMutex<Option<mpsc::UnboundedSender<WebTransportStreamHandle>>>,
    bidi_in_rx: AsyncMutex<mpsc::UnboundedReceiver<WebTransportStreamHandle>>,
    uni_in_tx: StdMutex<Option<mpsc::UnboundedSender<WebTransportRecvStreamHandle>>>,
    uni_in_rx: AsyncMutex<mpsc::UnboundedReceiver<WebTransportRecvStreamHandle>>,
    dgram_in_tx: StdMutex<Option<mpsc::Sender<Bytes>>>,
    dgram_in_rx: AsyncMutex<mpsc::Receiver<Bytes>>,
    next_req_seq: AtomicU64,
    pending_open_bi: PendingOpenBiMap,
    pending_open_uni: PendingOpenUniMap,
    streams: StdMutex<HashMap<u64, Arc<ShmWebTransportStream>>>,
    recv_streams: StdMutex<HashMap<u64, Arc<ShmWebTransportRecvStream>>>,
}

impl ShmWebTransportSession {
    fn new(
        wt_conn_id: u64,
        open_request_id: u64,
        session_id: u64,
        path: String,
        headers: Vec<(Vec<u8>, Vec<u8>)>,
    ) -> Arc<Self> {
        let (bidi_in_tx, bidi_in_rx) = mpsc::unbounded_channel();
        let (uni_in_tx, uni_in_rx) = mpsc::unbounded_channel();
        let (dgram_in_tx, dgram_in_rx) = mpsc::channel(DATAGRAM_CHANNEL_CAPACITY);
        Arc::new(Self {
            wt_conn_id,
            open_request_id,
            session_id,
            path,
            headers,
            closed: Arc::new(AtomicBool::new(false)),
            close_sent: AtomicBool::new(false),
            bidi_in_tx: StdMutex::new(Some(bidi_in_tx)),
            bidi_in_rx: AsyncMutex::new(bidi_in_rx),
            uni_in_tx: StdMutex::new(Some(uni_in_tx)),
            uni_in_rx: AsyncMutex::new(uni_in_rx),
            dgram_in_tx: StdMutex::new(Some(dgram_in_tx)),
            dgram_in_rx: AsyncMutex::new(dgram_in_rx),
            next_req_seq: AtomicU64::new(1),
            pending_open_bi: StdMutex::new(HashMap::new()),
            pending_open_uni: StdMutex::new(HashMap::new()),
            streams: StdMutex::new(HashMap::new()),
            recv_streams: StdMutex::new(HashMap::new()),
        })
    }

    fn mark_closed_locally(&self, peer_initiated: bool) {
        self.closed.store(true, Ordering::Release);
        if peer_initiated {
            self.close_sent.store(true, Ordering::Release);
        }
        drop(
            self.bidi_in_tx
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take(),
        );
        drop(
            self.uni_in_tx
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take(),
        );
        drop(
            self.dgram_in_tx
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take(),
        );
        for (_, tx) in self
            .pending_open_bi
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .drain()
        {
            let _ = tx.send(Err(WebTransportBridgeError::SessionClosed(self.session_id)));
        }
        for (_, tx) in self
            .pending_open_uni
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .drain()
        {
            let _ = tx.send(Err(WebTransportBridgeError::SessionClosed(self.session_id)));
        }
        for stream in self
            .streams
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .values()
        {
            stream.inner.inbound_notify.notify_waiters();
        }
        for stream in self
            .recv_streams
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .values()
        {
            stream.inner.inbound_notify.notify_waiters();
        }
    }
}

impl Drop for ShmWebTransportSession {
    fn drop(&mut self) {
        self.mark_closed_locally(false);
        SHM_WT_SESSIONS
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&self.wt_conn_id);
        if !self.close_sent.swap(true, Ordering::AcqRel) {
            let open_request_id = self.open_request_id;
            let record = encode_wt_out_close(0, "");
            let _join = runtime_handle().spawn_blocking(move || {
                let _ = send_wt_out_record_blocking(open_request_id, record, true);
            });
        }
    }
}

impl WebTransportSessionOps for ShmWebTransportSession {
    fn session_id(&self) -> u64 {
        self.session_id
    }

    fn path(&self) -> &str {
        &self.path
    }

    fn headers(&self) -> &[(Vec<u8>, Vec<u8>)] {
        &self.headers
    }

    fn accept_bi(
        self: Arc<Self>,
    ) -> WebTransportFuture<Result<WebTransportStreamHandle, WebTransportBridgeError>> {
        Box::pin(async move {
            let mut guard = self.bidi_in_rx.lock().await;
            guard
                .recv()
                .await
                .ok_or(WebTransportBridgeError::SessionClosed(self.session_id))
        })
    }

    fn open_bi(
        self: Arc<Self>,
    ) -> WebTransportFuture<Result<WebTransportStreamHandle, WebTransportBridgeError>> {
        Box::pin(async move {
            if self.closed.load(Ordering::Acquire) {
                return Err(WebTransportBridgeError::SessionClosed(self.session_id));
            }
            let req_seq_id = self.next_req_seq.fetch_add(1, Ordering::Relaxed);
            let (tx, rx) = oneshot::channel();
            {
                let mut pending = self
                    .pending_open_bi
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                if self.closed.load(Ordering::Acquire) {
                    return Err(WebTransportBridgeError::SessionClosed(self.session_id));
                }
                pending.insert(req_seq_id, tx);
            }
            let record = encode_wt_out_open_stream(WT_OUT_OPEN_BI, req_seq_id);
            if let Err(err) = send_wt_out_record(self.open_request_id, record, false).await {
                self.pending_open_bi
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .remove(&req_seq_id);
                return Err(err);
            }
            match rx.await {
                Ok(res) => res,
                Err(_) => Err(WebTransportBridgeError::SessionClosed(self.session_id)),
            }
        })
    }

    fn accept_uni(
        self: Arc<Self>,
    ) -> WebTransportFuture<Result<WebTransportRecvStreamHandle, WebTransportBridgeError>> {
        Box::pin(async move {
            let mut guard = self.uni_in_rx.lock().await;
            guard
                .recv()
                .await
                .ok_or(WebTransportBridgeError::SessionClosed(self.session_id))
        })
    }

    fn open_uni(
        self: Arc<Self>,
    ) -> WebTransportFuture<Result<WebTransportSendStreamHandle, WebTransportBridgeError>> {
        Box::pin(async move {
            if self.closed.load(Ordering::Acquire) {
                return Err(WebTransportBridgeError::SessionClosed(self.session_id));
            }
            let req_seq_id = self.next_req_seq.fetch_add(1, Ordering::Relaxed);
            let (tx, rx) = oneshot::channel();
            {
                let mut pending = self
                    .pending_open_uni
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                if self.closed.load(Ordering::Acquire) {
                    return Err(WebTransportBridgeError::SessionClosed(self.session_id));
                }
                pending.insert(req_seq_id, tx);
            }
            let record = encode_wt_out_open_stream(WT_OUT_OPEN_UNI, req_seq_id);
            if let Err(err) = send_wt_out_record(self.open_request_id, record, false).await {
                self.pending_open_uni
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .remove(&req_seq_id);
                return Err(err);
            }
            match rx.await {
                Ok(res) => res,
                Err(_) => Err(WebTransportBridgeError::SessionClosed(self.session_id)),
            }
        })
    }

    fn recv_datagram(
        self: Arc<Self>,
    ) -> WebTransportFuture<Result<Bytes, WebTransportBridgeError>> {
        Box::pin(async move {
            let mut guard = self.dgram_in_rx.lock().await;
            guard
                .recv()
                .await
                .ok_or(WebTransportBridgeError::SessionClosed(self.session_id))
        })
    }

    fn send_datagram(&self, data: &[u8]) -> Result<(), WebTransportBridgeError> {
        if self.closed.load(Ordering::Acquire) {
            return Err(WebTransportBridgeError::SessionClosed(self.session_id));
        }
        let record = encode_wt_out_datagram(data);
        let delivery = send_wt_out_record_blocking(self.open_request_id, record, false)
            .map_err(|err| WebTransportBridgeError::Datagram(err.to_string()))?;
        if delivery == StreamDelivery::Closed {
            self.mark_closed_locally(true);
            return Err(WebTransportBridgeError::SessionClosed(self.session_id));
        }
        Ok(())
    }

    fn close(
        self: Arc<Self>,
        error_code: u32,
        reason: String,
    ) -> WebTransportFuture<Result<(), WebTransportBridgeError>> {
        Box::pin(async move {
            self.mark_closed_locally(false);
            SHM_WT_SESSIONS
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .remove(&self.wt_conn_id);
            if !self.close_sent.swap(true, Ordering::AcqRel) {
                let record = encode_wt_out_close(error_code, &reason);
                let _ = send_wt_out_record(self.open_request_id, record, true).await;
            }
            Ok(())
        })
    }
}

pub(crate) fn close_all_shm_sessions() {
    let sessions: Vec<Arc<ShmWebTransportSession>> = {
        let mut guard = SHM_WT_SESSIONS
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        guard.drain().map(|(_, s)| s).collect()
    };
    for session in sessions {
        session.mark_closed_locally(false);
        if !session.close_sent.swap(true, Ordering::AcqRel) {
            let record = encode_wt_out_close(1001, "Server shutting down");
            let _ = send_wt_out_record_blocking(session.open_request_id, record, true);
        }
    }
}

fn get_shm_session(wt_conn_id: u64) -> Option<Arc<ShmWebTransportSession>> {
    SHM_WT_SESSIONS
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .get(&wt_conn_id)
        .cloned()
}

pub(crate) fn handle_webtransport_request(
    py: Python<'_>,
    req: &Bound<'_, Request>,
) -> PyResult<()> {
    let req_ref = req.borrow();
    let batch = &req_ref.batch;
    let index = req_ref.index;
    let request_id = batch.node(index).correlation_id;
    let body = batch.body(index);

    match decode_wt_in_op(body) {
        Some(WtInboundOp::Open {
            wt_conn_id,
            session_id,
        }) => {
            let Some(sink) = active_wt_sink() else {
                return ResponseSubmitter::submit_raw_inner(
                    py,
                    request_id,
                    501,
                    b"",
                    b"Not Implemented",
                );
            };
            let path = match batch.query(index) {
                Some(q) if !q.is_empty() => format!("{}?{q}", batch.path(index)),
                _ => batch.path(index).to_string(),
            };
            let headers: Vec<(Vec<u8>, Vec<u8>)> = iter_raw_headers(batch.headers_raw(index))
                .map(|(k, v)| (k.to_vec(), v.to_vec()))
                .collect();
            let session =
                ShmWebTransportSession::new(wt_conn_id, request_id, session_id, path, headers);
            SHM_WT_SESSIONS
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(wt_conn_id, Arc::clone(&session));
            if let Err(err) = ResponseSubmitter::submit_stream_frame_inner(
                py,
                request_id,
                200,
                FLAG_HEADERS_SENT | FLAG_STREAMING,
                b"",
                b"",
            ) {
                SHM_WT_SESSIONS
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner)
                    .remove(&wt_conn_id);
                return Err(err);
            }
            sink(session as WebTransportSessionHandle);
            Ok(())
        }
        Some(WtInboundOp::BiOpen {
            wt_conn_id,
            stream_id,
        }) => {
            let Some(session) = get_shm_session(wt_conn_id) else {
                return ResponseSubmitter::submit_raw_inner(py, request_id, 410, b"", b"");
            };
            let stream = Arc::new(ShmWebTransportStream {
                inner: InboundBuffer::new(
                    stream_id,
                    session.open_request_id,
                    session.session_id,
                    Arc::clone(&session.closed),
                ),
            });
            session
                .streams
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(stream_id, Arc::clone(&stream));
            let sent = session
                .bidi_in_tx
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .as_ref()
                .is_some_and(|tx| tx.send(stream as WebTransportStreamHandle).is_ok());
            let status = if sent { 204 } else { 410 };
            ResponseSubmitter::submit_raw_inner(py, request_id, status, b"", b"")
        }
        Some(WtInboundOp::UniOpen {
            wt_conn_id,
            stream_id,
        }) => {
            let Some(session) = get_shm_session(wt_conn_id) else {
                return ResponseSubmitter::submit_raw_inner(py, request_id, 410, b"", b"");
            };
            let stream = Arc::new(ShmWebTransportRecvStream {
                inner: InboundBuffer::new(
                    stream_id,
                    session.open_request_id,
                    session.session_id,
                    Arc::clone(&session.closed),
                ),
            });
            session
                .recv_streams
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(stream_id, Arc::clone(&stream));
            let sent = session
                .uni_in_tx
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .as_ref()
                .is_some_and(|tx| tx.send(stream as WebTransportRecvStreamHandle).is_ok());
            let status = if sent { 204 } else { 410 };
            ResponseSubmitter::submit_raw_inner(py, request_id, status, b"", b"")
        }
        Some(WtInboundOp::StreamData {
            wt_conn_id,
            stream_id,
            fin,
            data,
        }) => {
            let Some(session) = get_shm_session(wt_conn_id) else {
                return ResponseSubmitter::submit_raw_inner(py, request_id, 410, b"", b"");
            };
            let bidi = session
                .streams
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .get(&stream_id)
                .cloned();
            if let Some(stream) = bidi {
                stream.inner.push_data(data, fin);
                return ResponseSubmitter::submit_raw_inner(py, request_id, 204, b"", b"");
            }
            let uni = session
                .recv_streams
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .get(&stream_id)
                .cloned();
            if let Some(stream) = uni {
                stream.inner.push_data(data, fin);
                return ResponseSubmitter::submit_raw_inner(py, request_id, 204, b"", b"");
            }
            ResponseSubmitter::submit_raw_inner(py, request_id, 410, b"", b"")
        }
        Some(WtInboundOp::StreamReset {
            wt_conn_id,
            stream_id,
            error_code,
        }) => {
            let Some(session) = get_shm_session(wt_conn_id) else {
                return ResponseSubmitter::submit_raw_inner(py, request_id, 410, b"", b"");
            };
            if let Some(stream) = session
                .streams
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .get(&stream_id)
                .cloned()
            {
                stream.inner.push_reset(error_code);
            } else if let Some(stream) = session
                .recv_streams
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .get(&stream_id)
                .cloned()
            {
                stream.inner.push_reset(error_code);
            }
            ResponseSubmitter::submit_raw_inner(py, request_id, 204, b"", b"")
        }
        Some(WtInboundOp::ServerBiOpened {
            wt_conn_id,
            req_seq_id,
            stream_id,
            ok,
            error,
        }) => {
            let Some(session) = get_shm_session(wt_conn_id) else {
                return ResponseSubmitter::submit_raw_inner(py, request_id, 410, b"", b"");
            };
            let waiter = session
                .pending_open_bi
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .remove(&req_seq_id);
            if let Some(tx) = waiter {
                if ok {
                    let stream = Arc::new(ShmWebTransportStream {
                        inner: InboundBuffer::new(
                            stream_id,
                            session.open_request_id,
                            session.session_id,
                            Arc::clone(&session.closed),
                        ),
                    });
                    session
                        .streams
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .insert(stream_id, Arc::clone(&stream));
                    let _ = tx.send(Ok(stream as WebTransportStreamHandle));
                } else {
                    let msg = String::from_utf8_lossy(error).into_owned();
                    let _ = tx.send(Err(WebTransportBridgeError::Stream(msg)));
                }
            }
            ResponseSubmitter::submit_raw_inner(py, request_id, 204, b"", b"")
        }
        Some(WtInboundOp::ServerUniOpened {
            wt_conn_id,
            req_seq_id,
            stream_id,
            ok,
            error,
        }) => {
            let Some(session) = get_shm_session(wt_conn_id) else {
                return ResponseSubmitter::submit_raw_inner(py, request_id, 410, b"", b"");
            };
            let waiter = session
                .pending_open_uni
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .remove(&req_seq_id);
            if let Some(tx) = waiter {
                if ok {
                    let stream = Arc::new(ShmWebTransportSendStream {
                        inner: InboundBuffer::new(
                            stream_id,
                            session.open_request_id,
                            session.session_id,
                            Arc::clone(&session.closed),
                        ),
                    });
                    let _ = tx.send(Ok(stream as WebTransportSendStreamHandle));
                } else {
                    let msg = String::from_utf8_lossy(error).into_owned();
                    let _ = tx.send(Err(WebTransportBridgeError::Stream(msg)));
                }
            }
            ResponseSubmitter::submit_raw_inner(py, request_id, 204, b"", b"")
        }
        Some(WtInboundOp::Datagram {
            wt_conn_id,
            payload,
        }) => {
            let Some(session) = get_shm_session(wt_conn_id) else {
                return ResponseSubmitter::submit_raw_inner(py, request_id, 410, b"", b"");
            };
            if let Some(tx) = session
                .dgram_in_tx
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .as_ref()
            {
                let _ = tx.try_send(Bytes::copy_from_slice(payload));
            }
            ResponseSubmitter::submit_raw_inner(py, request_id, 204, b"", b"")
        }
        Some(WtInboundOp::Close { wt_conn_id, .. }) => {
            if let Some(session) = SHM_WT_SESSIONS
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .remove(&wt_conn_id)
            {
                session.mark_closed_locally(true);
            }
            ResponseSubmitter::submit_raw_inner(py, request_id, 204, b"", b"")
        }
        None => ResponseSubmitter::submit_raw_inner(
            py,
            request_id,
            400,
            b"",
            b"malformed webtransport op",
        ),
    }
}
