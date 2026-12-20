//! Worker-side SHM WebTransport session and stream bridge for `Topology::Shm`.

use std::collections::{HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, LazyLock, Mutex as StdMutex, RwLock};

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
use crate::webtransport::{lock_unpoison, take_channel_slot};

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
            lock_unpoison(&self.inbound).extend(data);
        }
        if fin {
            self.inbound_eof.store(true, Ordering::Release);
        }
        self.inbound_notify.notify_waiters();
    }

    fn push_reset(&self, error_code: u64) {
        let mut guard = lock_unpoison(&self.inbound_err);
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
                let mut guard = lock_unpoison(&self.inbound);
                if !guard.is_empty() {
                    let count = max_bytes.min(guard.len());
                    let out: Vec<u8> = guard.drain(..count).collect();
                    return Ok(Bytes::from(out));
                }
                if let Some(ref msg) = *lock_unpoison(&self.inbound_err) {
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
        take_channel_slot(&self.bidi_in_tx);
        take_channel_slot(&self.uni_in_tx);
        take_channel_slot(&self.dgram_in_tx);
        for (_, tx) in lock_unpoison(&self.pending_open_bi).drain() {
            let _ = tx.send(Err(WebTransportBridgeError::SessionClosed(self.session_id)));
        }
        for (_, tx) in lock_unpoison(&self.pending_open_uni).drain() {
            let _ = tx.send(Err(WebTransportBridgeError::SessionClosed(self.session_id)));
        }
        for stream in lock_unpoison(&self.streams).values() {
            stream.inner.inbound_notify.notify_waiters();
        }
        for stream in lock_unpoison(&self.recv_streams).values() {
            stream.inner.inbound_notify.notify_waiters();
        }
    }

    async fn open_server_stream<T>(
        &self,
        pending_map: &StdMutex<HashMap<u64, oneshot::Sender<Result<T, WebTransportBridgeError>>>>,
        op_code: u8,
    ) -> Result<T, WebTransportBridgeError> {
        if self.closed.load(Ordering::Acquire) {
            return Err(WebTransportBridgeError::SessionClosed(self.session_id));
        }
        let req_seq_id = self.next_req_seq.fetch_add(1, Ordering::Relaxed);
        let (tx, rx) = oneshot::channel();
        {
            let mut pending = lock_unpoison(pending_map);
            if self.closed.load(Ordering::Acquire) {
                return Err(WebTransportBridgeError::SessionClosed(self.session_id));
            }
            pending.insert(req_seq_id, tx);
        }
        let record = encode_wt_out_open_stream(op_code, req_seq_id);
        if let Err(err) = send_wt_out_record(self.open_request_id, record, false).await {
            lock_unpoison(pending_map).remove(&req_seq_id);
            return Err(err);
        }
        rx.await
            .unwrap_or_else(|_| Err(WebTransportBridgeError::SessionClosed(self.session_id)))
    }
}

impl Drop for ShmWebTransportSession {
    fn drop(&mut self) {
        self.mark_closed_locally(false);
        // `SHM_WT_SESSIONS` stores strong `Arc`s, so reaching `Drop` guarantees this
        // session is already absent and any entry for `wt_conn_id` is a newer session.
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
            self.open_server_stream(&self.pending_open_bi, WT_OUT_OPEN_BI)
                .await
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
            self.open_server_stream(&self.pending_open_uni, WT_OUT_OPEN_UNI)
                .await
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
            remove_shm_session_if_same(&self);
            if !self.close_sent.swap(true, Ordering::AcqRel) {
                let record = encode_wt_out_close(error_code, &reason);
                let _ = send_wt_out_record(self.open_request_id, record, true).await;
            }
            Ok(())
        })
    }
}

pub(crate) fn close_all_shm_sessions() {
    let sessions: Vec<Arc<ShmWebTransportSession>> = lock_unpoison(&SHM_WT_SESSIONS)
        .drain()
        .map(|(_, s)| s)
        .collect();
    for session in sessions {
        session.mark_closed_locally(false);
        if !session.close_sent.swap(true, Ordering::AcqRel) {
            let record = encode_wt_out_close(1001, "Server shutting down");
            let _ = send_wt_out_record_blocking(session.open_request_id, record, true);
        }
    }
}

fn get_shm_session(wt_conn_id: u64) -> Option<Arc<ShmWebTransportSession>> {
    lock_unpoison(&SHM_WT_SESSIONS).get(&wt_conn_id).cloned()
}

fn remove_shm_session_if_same(session: &Arc<ShmWebTransportSession>) {
    let removed = {
        let mut map = lock_unpoison(&SHM_WT_SESSIONS);
        if map
            .get(&session.wt_conn_id)
            .is_some_and(|cur| Arc::ptr_eq(cur, session))
        {
            map.remove(&session.wt_conn_id)
        } else {
            None
        }
    };
    drop(removed);
}

#[inline]
fn submit_wt_status(py: Python<'_>, request_id: u64, status: u16) -> PyResult<()> {
    ResponseSubmitter::submit_raw_inner(py, request_id, status, b"", b"")
}

#[inline]
fn with_session_stream(
    session: &ShmWebTransportSession,
    stream_id: u64,
    f: impl FnOnce(&InboundBuffer),
) -> bool {
    let bi_stream = lock_unpoison(&session.streams).get(&stream_id).cloned();
    if let Some(stream) = bi_stream {
        f(&stream.inner);
        return true;
    }
    let recv_stream = lock_unpoison(&session.recv_streams)
        .get(&stream_id)
        .cloned();
    if let Some(stream) = recv_stream {
        f(&stream.inner);
        return true;
    }
    false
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
            let prev = lock_unpoison(&SHM_WT_SESSIONS).insert(wt_conn_id, Arc::clone(&session));
            drop(prev);
            if let Err(err) = ResponseSubmitter::submit_stream_frame_inner(
                py,
                request_id,
                200,
                FLAG_HEADERS_SENT | FLAG_STREAMING,
                b"",
                b"",
            ) {
                remove_shm_session_if_same(&session);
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
                return submit_wt_status(py, request_id, 410);
            };
            let stream = Arc::new(ShmWebTransportStream {
                inner: InboundBuffer::new(
                    stream_id,
                    session.open_request_id,
                    session.session_id,
                    Arc::clone(&session.closed),
                ),
            });
            lock_unpoison(&session.streams).insert(stream_id, Arc::clone(&stream));
            let sent = lock_unpoison(&session.bidi_in_tx)
                .as_ref()
                .is_some_and(|tx| tx.send(stream as WebTransportStreamHandle).is_ok());
            submit_wt_status(py, request_id, if sent { 204 } else { 410 })
        }
        Some(WtInboundOp::UniOpen {
            wt_conn_id,
            stream_id,
        }) => {
            let Some(session) = get_shm_session(wt_conn_id) else {
                return submit_wt_status(py, request_id, 410);
            };
            let stream = Arc::new(ShmWebTransportRecvStream {
                inner: InboundBuffer::new(
                    stream_id,
                    session.open_request_id,
                    session.session_id,
                    Arc::clone(&session.closed),
                ),
            });
            lock_unpoison(&session.recv_streams).insert(stream_id, Arc::clone(&stream));
            let sent = lock_unpoison(&session.uni_in_tx)
                .as_ref()
                .is_some_and(|tx| tx.send(stream as WebTransportRecvStreamHandle).is_ok());
            submit_wt_status(py, request_id, if sent { 204 } else { 410 })
        }
        Some(WtInboundOp::StreamData {
            wt_conn_id,
            stream_id,
            fin,
            data,
        }) => {
            let Some(session) = get_shm_session(wt_conn_id) else {
                return submit_wt_status(py, request_id, 410);
            };
            let found = with_session_stream(&session, stream_id, |buf| buf.push_data(data, fin));
            submit_wt_status(py, request_id, if found { 204 } else { 410 })
        }
        Some(WtInboundOp::StreamReset {
            wt_conn_id,
            stream_id,
            error_code,
        }) => {
            let Some(session) = get_shm_session(wt_conn_id) else {
                return submit_wt_status(py, request_id, 410);
            };
            let _ = with_session_stream(&session, stream_id, |buf| buf.push_reset(error_code));
            submit_wt_status(py, request_id, 204)
        }
        Some(WtInboundOp::ServerBiOpened {
            wt_conn_id,
            req_seq_id,
            stream_id,
            ok,
            error,
        }) => {
            let Some(session) = get_shm_session(wt_conn_id) else {
                return submit_wt_status(py, request_id, 410);
            };
            let pending_tx = lock_unpoison(&session.pending_open_bi).remove(&req_seq_id);
            if let Some(tx) = pending_tx {
                let res = if ok {
                    let stream = Arc::new(ShmWebTransportStream {
                        inner: InboundBuffer::new(
                            stream_id,
                            session.open_request_id,
                            session.session_id,
                            Arc::clone(&session.closed),
                        ),
                    });
                    lock_unpoison(&session.streams).insert(stream_id, Arc::clone(&stream));
                    Ok(stream as WebTransportStreamHandle)
                } else {
                    Err(WebTransportBridgeError::Stream(
                        String::from_utf8_lossy(error).into_owned(),
                    ))
                };
                let _ = tx.send(res);
            }
            submit_wt_status(py, request_id, 204)
        }
        Some(WtInboundOp::ServerUniOpened {
            wt_conn_id,
            req_seq_id,
            stream_id,
            ok,
            error,
        }) => {
            let Some(session) = get_shm_session(wt_conn_id) else {
                return submit_wt_status(py, request_id, 410);
            };
            let pending_tx = lock_unpoison(&session.pending_open_uni).remove(&req_seq_id);
            if let Some(tx) = pending_tx {
                let res = if ok {
                    let stream = Arc::new(ShmWebTransportSendStream {
                        inner: InboundBuffer::new(
                            stream_id,
                            session.open_request_id,
                            session.session_id,
                            Arc::clone(&session.closed),
                        ),
                    });
                    Ok(stream as WebTransportSendStreamHandle)
                } else {
                    Err(WebTransportBridgeError::Stream(
                        String::from_utf8_lossy(error).into_owned(),
                    ))
                };
                let _ = tx.send(res);
            }
            submit_wt_status(py, request_id, 204)
        }
        Some(WtInboundOp::Datagram {
            wt_conn_id,
            payload,
        }) => {
            let Some(session) = get_shm_session(wt_conn_id) else {
                return submit_wt_status(py, request_id, 410);
            };
            if let Some(tx) = lock_unpoison(&session.dgram_in_tx).as_ref() {
                let _ = tx.try_send(Bytes::copy_from_slice(payload));
            }
            submit_wt_status(py, request_id, 204)
        }
        Some(WtInboundOp::Close { wt_conn_id, .. }) => {
            let session = lock_unpoison(&SHM_WT_SESSIONS).remove(&wt_conn_id);
            if let Some(session) = session {
                session.mark_closed_locally(true);
            }
            submit_wt_status(py, request_id, 204)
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

#[cfg(test)]
mod tests {
    use super::*;

    fn make_session(wt_conn_id: u64, session_id: u64) -> Arc<ShmWebTransportSession> {
        let session = ShmWebTransportSession::new(
            wt_conn_id,
            session_id,
            session_id,
            "/wt".to_string(),
            Vec::new(),
        );
        // Avoid touching process-global transport state when closing or dropping in unit tests.
        session.close_sent.store(true, Ordering::Release);
        session
    }

    #[tokio::test]
    async fn superseded_session_drop_close_and_rollback_keep_newer_entry() {
        let wt_conn_id = 0x7fff_5754_0000_0001;
        let first = make_session(wt_conn_id, 1);
        let weak_first = Arc::downgrade(&first);
        let _ = lock_unpoison(&SHM_WT_SESSIONS).insert(wt_conn_id, first);

        let second = make_session(wt_conn_id, 2);
        let prev = lock_unpoison(&SHM_WT_SESSIONS).insert(wt_conn_id, Arc::clone(&second));
        drop(prev);
        assert!(weak_first.upgrade().is_none());
        assert!(
            get_shm_session(wt_conn_id).is_some_and(|cur| Arc::ptr_eq(&cur, &second)),
            "dropping superseded session must not evict replacement"
        );

        let third = make_session(wt_conn_id, 3);
        let prev = lock_unpoison(&SHM_WT_SESSIONS).insert(wt_conn_id, Arc::clone(&third));
        drop(prev);

        remove_shm_session_if_same(&second);
        assert!(
            get_shm_session(wt_conn_id).is_some_and(|cur| Arc::ptr_eq(&cur, &third)),
            "error rollback of superseded session must not evict replacement"
        );

        second.close(0, "superseded".to_string()).await.unwrap();
        assert!(
            get_shm_session(wt_conn_id).is_some_and(|cur| Arc::ptr_eq(&cur, &third)),
            "closing superseded session must not evict replacement"
        );

        third.close(0, "done".to_string()).await.unwrap();
        assert!(get_shm_session(wt_conn_id).is_none());

        let fourth = make_session(wt_conn_id, 4);
        let _ = lock_unpoison(&SHM_WT_SESSIONS).insert(wt_conn_id, Arc::clone(&fourth));
        remove_shm_session_if_same(&fourth);
        assert!(get_shm_session(wt_conn_id).is_none());
    }
}
