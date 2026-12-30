//! WebTransport over HTTP/3 session, bidirectional stream multiplexing, and
//! quarter-stream-ID datagram framing (`draft-ietf-webtrans-http3` / RFC 9297).

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use bytes::{Buf, BufMut, Bytes, BytesMut};
use h3::quic::{
    BidiStream as H3BidiStream, OpenStreams as H3OpenStreams, RecvStream as H3RecvStream,
    SendStream as H3SendStream,
};
use h3::stream::BufRecvStream;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::{Mutex as AsyncMutex, Notify, mpsc, oneshot};

/// HTTP/3 frame type for a WebTransport bidirectional stream (`0x41`).
pub const WEBTRANSPORT_BI_STREAM_TYPE: u64 = 0x41;

/// HTTP/3 unidirectional stream type for a WebTransport unidirectional stream (`0x54`).
pub const WEBTRANSPORT_UNI_STREAM_TYPE: u64 = 0x54;

/// Maximum queued incoming bidirectional streams per WebTransport session.
pub const DEFAULT_BIDI_CHANNEL_CAPACITY: usize = 64;

/// Maximum queued incoming unidirectional streams per WebTransport session.
pub const DEFAULT_UNI_CHANNEL_CAPACITY: usize = 64;

/// Maximum queued incoming datagrams per WebTransport session.
pub const DEFAULT_DATAGRAM_CHANNEL_CAPACITY: usize = 256;

const QUIC_VARINT_MAX: u64 = (1u64 << 62) - 1;
const NO_PENDING_CODE: u64 = u64::MAX;

type WtBidiStream = h3_quinn::BidiStream<Bytes>;
type WtBidiSendStream = BufRecvStream<<WtBidiStream as H3BidiStream<Bytes>>::SendStream, Bytes>;
type WtBidiRecvStream = BufRecvStream<<WtBidiStream as H3BidiStream<Bytes>>::RecvStream, Bytes>;
pub(crate) type WtUniRecvStream = BufRecvStream<h3_quinn::RecvStream, Bytes>;
pub(crate) type WtUniSendStream = BufRecvStream<h3_quinn::SendStream<Bytes>, Bytes>;
pub(crate) type CloseCommand = (u32, String, oneshot::Sender<()>);

pub(crate) enum WtSendInner {
    Bidi(WtBidiSendStream),
    Uni(WtUniSendStream),
}

pub(crate) enum WtRecvInner {
    Bidi(WtBidiRecvStream),
    Uni(WtUniRecvStream),
}

pub(crate) trait WtResettable {
    fn reset_stream(&mut self, error_code: u64);
}

pub(crate) trait WtStoppable {
    fn stop_sending_stream(&mut self, error_code: u64);
}

impl WtResettable for WtSendInner {
    fn reset_stream(&mut self, error_code: u64) {
        match self {
            WtSendInner::Bidi(s) => H3SendStream::reset(s, error_code),
            WtSendInner::Uni(s) => H3SendStream::reset(s, error_code),
        }
    }
}

impl WtStoppable for WtRecvInner {
    fn stop_sending_stream(&mut self, error_code: u64) {
        match self {
            WtRecvInner::Bidi(r) => H3RecvStream::stop_sending(r, error_code),
            WtRecvInner::Uni(r) => H3RecvStream::stop_sending(r, error_code),
        }
    }
}

pub(crate) struct WtSendHalf<S = WtSendInner> {
    inner: AsyncMutex<S>,
    pending_reset: AtomicU64,
    reset_notify: Notify,
}

impl<S: WtResettable> WtSendHalf<S> {
    fn new(inner: S) -> Self {
        Self {
            inner: AsyncMutex::new(inner),
            pending_reset: AtomicU64::new(NO_PENDING_CODE),
            reset_notify: Notify::new(),
        }
    }

    fn take_pending_reset(&self) -> Option<u64> {
        let code = self.pending_reset.swap(NO_PENDING_CODE, Ordering::AcqRel);
        (code != NO_PENDING_CODE).then_some(code)
    }

    pub(crate) async fn reset(&self, error_code: u64) {
        let mut guard = self.inner.lock().await;
        let code = self.take_pending_reset().unwrap_or(error_code);
        guard.reset_stream(code);
    }

    fn try_reset(&self, error_code: u64) {
        let code = error_code.min(QUIC_VARINT_MAX);
        let _ = self.pending_reset.compare_exchange(
            NO_PENDING_CODE,
            code,
            Ordering::AcqRel,
            Ordering::Relaxed,
        );
        self.reset_notify.notify_waiters();
        if let Ok(mut guard) = self.inner.try_lock()
            && let Some(pending) = self.take_pending_reset()
        {
            guard.reset_stream(pending);
        }
    }

    #[cfg(test)]
    async fn flush_pending_reset(&self) {
        let mut guard = self.inner.lock().await;
        if let Some(pending) = self.take_pending_reset() {
            guard.reset_stream(pending);
        }
    }
}

impl WtSendHalf<WtSendInner> {
    fn bidi(inner: WtBidiSendStream) -> Self {
        Self::new(WtSendInner::Bidi(inner))
    }

    fn uni(inner: WtUniSendStream) -> Self {
        Self::new(WtSendInner::Uni(inner))
    }

    pub(crate) async fn send(&self, data: &[u8]) -> Result<(), WebTransportError> {
        let mut guard = self.inner.lock().await;
        if let Some(code) = self.take_pending_reset() {
            guard.reset_stream(code);
            return Err(WebTransportError::Stream(format!(
                "stream reset with code {code}"
            )));
        }
        let notified = self.reset_notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if let Some(code) = self.take_pending_reset() {
            guard.reset_stream(code);
            return Err(WebTransportError::Stream(format!(
                "stream reset with code {code}"
            )));
        }
        let res = tokio::select! {
            biased;
            _ = &mut notified => {
                if let Some(code) = self.take_pending_reset() {
                    guard.reset_stream(code);
                    return Err(WebTransportError::Stream(format!(
                        "stream reset with code {code}"
                    )));
                }
                Ok(())
            }
            res = async {
                match &mut *guard {
                    WtSendInner::Bidi(s) => s.write_all(data).await,
                    WtSendInner::Uni(s) => s.write_all(data).await,
                }
            } => res.map_err(|e| WebTransportError::Stream(e.to_string())),
        };
        if let Some(code) = self.take_pending_reset() {
            guard.reset_stream(code);
            return Err(WebTransportError::Stream(format!(
                "stream reset with code {code}"
            )));
        }
        res
    }

    pub(crate) async fn finish(&self) -> Result<(), WebTransportError> {
        let mut guard = self.inner.lock().await;
        if let Some(code) = self.take_pending_reset() {
            guard.reset_stream(code);
            return Err(WebTransportError::Stream(format!(
                "stream reset with code {code}"
            )));
        }
        let notified = self.reset_notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if let Some(code) = self.take_pending_reset() {
            guard.reset_stream(code);
            return Err(WebTransportError::Stream(format!(
                "stream reset with code {code}"
            )));
        }
        let res = tokio::select! {
            biased;
            _ = &mut notified => {
                if let Some(code) = self.take_pending_reset() {
                    guard.reset_stream(code);
                    return Err(WebTransportError::Stream(format!(
                        "stream reset with code {code}"
                    )));
                }
                Ok(())
            }
            res = async {
                match &mut *guard {
                    WtSendInner::Bidi(s) => s.shutdown().await,
                    WtSendInner::Uni(s) => s.shutdown().await,
                }
            } => res.map_err(|e| WebTransportError::Stream(e.to_string())),
        };
        if let Some(code) = self.take_pending_reset() {
            guard.reset_stream(code);
            return Err(WebTransportError::Stream(format!(
                "stream reset with code {code}"
            )));
        }
        res
    }
}

pub(crate) struct WtRecvHalf<R = WtRecvInner> {
    inner: AsyncMutex<R>,
    pending_stop: AtomicU64,
    stop_notify: Notify,
}

impl<R: WtStoppable> WtRecvHalf<R> {
    fn new(inner: R) -> Self {
        Self {
            inner: AsyncMutex::new(inner),
            pending_stop: AtomicU64::new(NO_PENDING_CODE),
            stop_notify: Notify::new(),
        }
    }

    fn take_pending_stop(&self) -> Option<u64> {
        let code = self.pending_stop.swap(NO_PENDING_CODE, Ordering::AcqRel);
        (code != NO_PENDING_CODE).then_some(code)
    }

    pub(crate) async fn stop_sending(&self, error_code: u64) {
        let mut guard = self.inner.lock().await;
        let code = self.take_pending_stop().unwrap_or(error_code);
        guard.stop_sending_stream(code);
    }

    fn try_stop_sending(&self, error_code: u64) {
        let code = error_code.min(QUIC_VARINT_MAX);
        let _ = self.pending_stop.compare_exchange(
            NO_PENDING_CODE,
            code,
            Ordering::AcqRel,
            Ordering::Relaxed,
        );
        self.stop_notify.notify_waiters();
        if let Ok(mut guard) = self.inner.try_lock()
            && let Some(pending) = self.take_pending_stop()
        {
            guard.stop_sending_stream(pending);
        }
    }

    #[cfg(test)]
    async fn flush_pending_stop(&self) {
        let mut guard = self.inner.lock().await;
        if let Some(pending) = self.take_pending_stop() {
            guard.stop_sending_stream(pending);
        }
    }
}

impl WtRecvHalf<WtRecvInner> {
    fn bidi(inner: WtBidiRecvStream) -> Self {
        Self::new(WtRecvInner::Bidi(inner))
    }

    fn uni(inner: WtUniRecvStream) -> Self {
        Self::new(WtRecvInner::Uni(inner))
    }

    pub(crate) async fn recv(&self, max_bytes: usize) -> Result<Bytes, WebTransportError> {
        if max_bytes == 0 {
            return Ok(Bytes::new());
        }
        let mut guard = self.inner.lock().await;
        if let Some(code) = self.take_pending_stop() {
            guard.stop_sending_stream(code);
            return Ok(Bytes::new());
        }
        let notified = self.stop_notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if let Some(code) = self.take_pending_stop() {
            guard.stop_sending_stream(code);
            return Ok(Bytes::new());
        }
        let res = tokio::select! {
            biased;
            _ = &mut notified => {
                if let Some(code) = self.take_pending_stop() {
                    guard.stop_sending_stream(code);
                    return Ok(Bytes::new());
                }
                Ok(Bytes::new())
            }
            res = async {
                match &mut *guard {
                    WtRecvInner::Bidi(r) => recv_bounded(r, max_bytes).await,
                    WtRecvInner::Uni(r) => recv_bounded(r, max_bytes).await,
                }
            } => res,
        };
        if let Some(code) = self.take_pending_stop() {
            guard.stop_sending_stream(code);
            return Ok(Bytes::new());
        }
        res
    }
}

/// Errors returned by WebTransport session and stream operations.
#[derive(Debug, thiserror::Error)]
pub enum WebTransportError {
    #[error("WebTransport session {0} is closed")]
    SessionClosed(u64),
    #[error("QUIC stream error: {0}")]
    Stream(String),
    #[error("QUIC datagram error: {0}")]
    Datagram(String),
    #[error("invalid QUIC varint or WebTransport frame: {0}")]
    Protocol(String),
}

/// Encode a 62-bit QUIC variable-length integer (RFC 9000 §16).
pub fn encode_varint(value: u64, buf: &mut BytesMut) -> Result<(), WebTransportError> {
    if value < (1 << 6) {
        buf.put_u8(value as u8);
    } else if value < (1 << 14) {
        buf.put_u16((0b01u16 << 14) | value as u16);
    } else if value < (1 << 30) {
        buf.put_u32((0b10u32 << 30) | value as u32);
    } else if value <= QUIC_VARINT_MAX {
        buf.put_u64((0b11u64 << 62) | value);
    } else {
        return Err(WebTransportError::Protocol(format!(
            "QUIC varint overflow: {value}"
        )));
    }
    Ok(())
}

/// Decode a 62-bit QUIC variable-length integer (RFC 9000 §16).
pub fn decode_varint(buf: &mut impl Buf) -> Result<u64, WebTransportError> {
    if !buf.has_remaining() {
        return Err(WebTransportError::Protocol(
            "unexpected end of QUIC varint".to_string(),
        ));
    }
    let first = buf.get_u8();
    let len = 1usize << (first >> 6);
    if buf.remaining() < len - 1 {
        return Err(WebTransportError::Protocol(format!(
            "truncated QUIC varint: expected {len} bytes"
        )));
    }
    let mut acc = u64::from(first & 0x3f);
    for _ in 1..len {
        acc = (acc << 8) | u64::from(buf.get_u8());
    }
    Ok(acc)
}

fn encode_stream_header(stream_type: u64, session_id: u64) -> Result<Bytes, WebTransportError> {
    let mut buf = BytesMut::with_capacity(16);
    encode_varint(stream_type, &mut buf)?;
    encode_varint(session_id, &mut buf)?;
    Ok(buf.freeze())
}

/// Encode the `0x41 + SessionId` header prefix for a WebTransport bidirectional stream.
pub fn encode_bidi_stream_header(session_id: u64) -> Result<Bytes, WebTransportError> {
    encode_stream_header(WEBTRANSPORT_BI_STREAM_TYPE, session_id)
}

/// Encode the `0x54 + SessionId` header prefix for a WebTransport unidirectional stream.
pub fn encode_uni_stream_header(session_id: u64) -> Result<Bytes, WebTransportError> {
    encode_stream_header(WEBTRANSPORT_UNI_STREAM_TYPE, session_id)
}

/// Encode an HTTP/3 datagram frame prefixed with `quarter_stream_id = session_id >> 2` (RFC 9297).
pub fn encode_quarter_stream_datagram(
    session_id: u64,
    payload: &[u8],
) -> Result<Bytes, WebTransportError> {
    let quarter_stream_id = session_id >> 2;
    let mut buf = BytesMut::with_capacity(8 + payload.len());
    encode_varint(quarter_stream_id, &mut buf)?;
    buf.extend_from_slice(payload);
    Ok(buf.freeze())
}

/// Decode an HTTP/3 datagram frame into `(session_id, payload)` where `session_id = quarter_stream_id << 2`.
pub fn decode_quarter_stream_datagram(mut raw: Bytes) -> Result<(u64, Bytes), WebTransportError> {
    let quarter_stream_id = decode_varint(&mut raw)?;
    if quarter_stream_id > (QUIC_VARINT_MAX >> 2) {
        return Err(WebTransportError::Protocol(format!(
            "quarter_stream_id overflow: {quarter_stream_id}"
        )));
    }
    Ok((quarter_stream_id << 2, raw))
}

async fn recv_bounded<R: tokio::io::AsyncRead + Unpin>(
    reader: &mut R,
    max_bytes: usize,
) -> Result<Bytes, WebTransportError> {
    if max_bytes == 0 {
        return Ok(Bytes::new());
    }
    let mut buf = BytesMut::with_capacity(max_bytes.min(65_536));
    reader
        .take(max_bytes as u64)
        .read_buf(&mut buf)
        .await
        .map_err(|e| WebTransportError::Stream(e.to_string()))?;
    Ok(buf.freeze())
}

/// Bidirectional WebTransport stream backed by split buffered QUIC stream halves.
pub struct WebTransportStream {
    stream_id: u64,
    send: Arc<WtSendHalf>,
    recv: Arc<WtRecvHalf>,
}

impl WebTransportStream {
    pub(crate) fn from_buf_stream(stream: BufRecvStream<WtBidiStream, Bytes>) -> Self {
        let stream_id = H3SendStream::send_id(&stream).into_inner();
        let (send, recv) = H3BidiStream::split(stream);
        Self {
            stream_id,
            send: Arc::new(WtSendHalf::bidi(send)),
            recv: Arc::new(WtRecvHalf::bidi(recv)),
        }
    }

    pub(crate) fn send_half(&self) -> Arc<WtSendHalf> {
        Arc::clone(&self.send)
    }

    pub(crate) fn recv_half(&self) -> Arc<WtRecvHalf> {
        Arc::clone(&self.recv)
    }

    /// Return the underlying QUIC stream ID.
    pub fn stream_id(&self) -> u64 {
        self.stream_id
    }

    /// Read up to `max_bytes` from the receive half of this stream. Returns empty `Bytes` on EOF.
    pub async fn recv(&self, max_bytes: usize) -> Result<Bytes, WebTransportError> {
        self.recv.recv(max_bytes).await
    }

    /// Write all bytes in `data` onto the send half of this stream.
    pub async fn send(&self, data: &[u8]) -> Result<(), WebTransportError> {
        self.send.send(data).await
    }

    /// Finish the send half of this stream (sending QUIC FIN).
    pub async fn finish(&self) -> Result<(), WebTransportError> {
        self.send.finish().await
    }

    /// Abruptly reset the send half with `error_code`.
    pub async fn reset(&self, error_code: u64) {
        self.send.reset(error_code).await;
    }

    /// Send `STOP_SENDING` on the receive half with `error_code`.
    pub async fn stop_sending(&self, error_code: u64) {
        self.recv.stop_sending(error_code).await;
    }
}

/// Incoming client-initiated unidirectional WebTransport stream.
pub struct WebTransportRecvStream {
    stream_id: u64,
    recv: Arc<WtRecvHalf>,
}

impl WebTransportRecvStream {
    pub(crate) fn from_buf_stream(stream: WtUniRecvStream) -> Self {
        let stream_id = H3RecvStream::recv_id(&stream).into_inner();
        Self {
            stream_id,
            recv: Arc::new(WtRecvHalf::uni(stream)),
        }
    }

    pub(crate) fn recv_half(&self) -> Arc<WtRecvHalf> {
        Arc::clone(&self.recv)
    }

    /// Return the underlying QUIC stream ID.
    pub fn stream_id(&self) -> u64 {
        self.stream_id
    }

    /// Read up to `max_bytes` from this receive stream. Returns empty `Bytes` on EOF.
    pub async fn recv(&self, max_bytes: usize) -> Result<Bytes, WebTransportError> {
        self.recv.recv(max_bytes).await
    }

    /// Send `STOP_SENDING` on this receive stream with `error_code`.
    pub async fn stop_sending(&self, error_code: u64) {
        self.recv.stop_sending(error_code).await;
    }
}

/// Outgoing server-initiated unidirectional WebTransport stream.
pub struct WebTransportSendStream {
    stream_id: u64,
    send: Arc<WtSendHalf>,
}

impl WebTransportSendStream {
    pub(crate) fn from_buf_stream(stream: WtUniSendStream) -> Self {
        let stream_id = H3SendStream::send_id(&stream).into_inner();
        Self {
            stream_id,
            send: Arc::new(WtSendHalf::uni(stream)),
        }
    }

    pub(crate) fn send_half(&self) -> Arc<WtSendHalf> {
        Arc::clone(&self.send)
    }

    /// Return the underlying QUIC stream ID.
    pub fn stream_id(&self) -> u64 {
        self.stream_id
    }

    /// Write all bytes in `data` onto this send stream.
    pub async fn send(&self, data: &[u8]) -> Result<(), WebTransportError> {
        self.send.send(data).await
    }

    /// Finish this send stream (sending QUIC FIN).
    pub async fn finish(&self) -> Result<(), WebTransportError> {
        self.send.finish().await
    }

    /// Abruptly reset this send stream with `error_code`.
    pub async fn reset(&self, error_code: u64) {
        self.send.reset(error_code).await;
    }
}

struct SessionEntry {
    bidi_tx: mpsc::Sender<WebTransportStream>,
    uni_tx: mpsc::Sender<WebTransportRecvStream>,
    datagram_tx: mpsc::Sender<Bytes>,
    closed: Arc<AtomicBool>,
}

pub(crate) struct SessionRegistration {
    pub bidi_rx: mpsc::Receiver<WebTransportStream>,
    pub uni_rx: mpsc::Receiver<WebTransportRecvStream>,
    pub datagram_rx: mpsc::Receiver<Bytes>,
    pub closed: Arc<AtomicBool>,
}

/// Per-connection registry routing WebTransport bidirectional streams and datagrams
/// to active sessions by `session_id` while enforcing `max_sessions`.
pub(crate) struct WebTransportRegistry {
    max_sessions: u64,
    sessions: Mutex<HashMap<u64, SessionEntry>>,
}

impl WebTransportRegistry {
    pub(crate) fn new(max_sessions: u64) -> Self {
        Self {
            max_sessions,
            sessions: Mutex::new(HashMap::new()),
        }
    }

    pub(crate) fn register(&self, session_id: u64) -> Option<SessionRegistration> {
        let mut guard = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
        if (guard.len() as u64) >= self.max_sessions || guard.contains_key(&session_id) {
            return None;
        }
        let (bidi_tx, bidi_rx) = mpsc::channel(DEFAULT_BIDI_CHANNEL_CAPACITY);
        let (uni_tx, uni_rx) = mpsc::channel(DEFAULT_UNI_CHANNEL_CAPACITY);
        let (datagram_tx, datagram_rx) = mpsc::channel(DEFAULT_DATAGRAM_CHANNEL_CAPACITY);
        let closed = Arc::new(AtomicBool::new(false));
        guard.insert(
            session_id,
            SessionEntry {
                bidi_tx,
                uni_tx,
                datagram_tx,
                closed: Arc::clone(&closed),
            },
        );
        Some(SessionRegistration {
            bidi_rx,
            uni_rx,
            datagram_rx,
            closed,
        })
    }

    pub(crate) fn deregister(&self, session_id: u64) {
        let mut guard = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(entry) = guard.remove(&session_id) {
            entry.closed.store(true, Ordering::Release);
        }
    }

    pub(crate) fn clear(&self) {
        let mut guard = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
        for (_, entry) in guard.drain() {
            entry.closed.store(true, Ordering::Release);
        }
    }

    #[cfg(test)]
    pub(crate) fn active_count(&self) -> usize {
        let guard = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
        guard.len()
    }

    pub(crate) fn dispatch_bidi_stream(
        &self,
        session_id: u64,
        mut stream: BufRecvStream<WtBidiStream, Bytes>,
    ) -> bool {
        let tx = {
            let guard = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
            guard.get(&session_id).map(|entry| entry.bidi_tx.clone())
        };
        let Some(tx) = tx else {
            H3RecvStream::stop_sending(&mut stream, h3::error::Code::H3_REQUEST_REJECTED.value());
            H3SendStream::reset(&mut stream, h3::error::Code::H3_REQUEST_REJECTED.value());
            return false;
        };
        let wt_stream = WebTransportStream::from_buf_stream(stream);
        match tx.try_send(wt_stream) {
            Ok(()) => true,
            Err(mpsc::error::TrySendError::Full(rejected))
            | Err(mpsc::error::TrySendError::Closed(rejected)) => {
                let code = h3::error::Code::H3_REQUEST_REJECTED.value();
                rejected.send.try_reset(code);
                rejected.recv.try_stop_sending(code);
                false
            }
        }
    }

    pub(crate) fn dispatch_uni_stream(&self, session_id: u64, mut stream: WtUniRecvStream) -> bool {
        let tx = {
            let guard = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
            guard.get(&session_id).map(|entry| entry.uni_tx.clone())
        };
        let Some(tx) = tx else {
            H3RecvStream::stop_sending(&mut stream, h3::error::Code::H3_REQUEST_REJECTED.value());
            return false;
        };
        let wt_stream = WebTransportRecvStream::from_buf_stream(stream);
        match tx.try_send(wt_stream) {
            Ok(()) => true,
            Err(mpsc::error::TrySendError::Full(rejected))
            | Err(mpsc::error::TrySendError::Closed(rejected)) => {
                rejected
                    .recv
                    .try_stop_sending(h3::error::Code::H3_REQUEST_REJECTED.value());
                false
            }
        }
    }

    pub(crate) fn dispatch_datagram(&self, raw: Bytes) -> bool {
        let Ok((session_id, payload)) = decode_quarter_stream_datagram(raw) else {
            return false;
        };
        let tx = {
            let guard = self.sessions.lock().unwrap_or_else(|e| e.into_inner());
            guard
                .get(&session_id)
                .map(|entry| entry.datagram_tx.clone())
        };
        let Some(tx) = tx else {
            return false;
        };
        tx.try_send(payload).is_ok()
    }
}

/// Active WebTransport session accepted via HTTP/3 extended `CONNECT`.
pub struct WebTransportSession {
    session_id: u64,
    path: String,
    headers: Vec<(Vec<u8>, Vec<u8>)>,
    bidi_rx: AsyncMutex<mpsc::Receiver<WebTransportStream>>,
    uni_rx: AsyncMutex<mpsc::Receiver<WebTransportRecvStream>>,
    datagram_rx: AsyncMutex<mpsc::Receiver<Bytes>>,
    quic_conn: quinn::Connection,
    opener: h3_quinn::OpenStreams,
    registry: Arc<WebTransportRegistry>,
    closed: Arc<AtomicBool>,
    close_tx: AsyncMutex<Option<oneshot::Sender<CloseCommand>>>,
}

impl WebTransportSession {
    #[allow(
        clippy::too_many_arguments,
        reason = "internal constructor wires session registration, connection handles, and close notifier"
    )]
    pub(crate) fn new(
        session_id: u64,
        path: String,
        headers: Vec<(Vec<u8>, Vec<u8>)>,
        registration: SessionRegistration,
        quic_conn: quinn::Connection,
        opener: h3_quinn::OpenStreams,
        registry: Arc<WebTransportRegistry>,
        close_tx: oneshot::Sender<CloseCommand>,
    ) -> Self {
        Self {
            session_id,
            path,
            headers,
            bidi_rx: AsyncMutex::new(registration.bidi_rx),
            uni_rx: AsyncMutex::new(registration.uni_rx),
            datagram_rx: AsyncMutex::new(registration.datagram_rx),
            quic_conn,
            opener,
            registry,
            closed: registration.closed,
            close_tx: AsyncMutex::new(Some(close_tx)),
        }
    }

    /// Return the WebTransport session ID (the QUIC stream ID of the CONNECT request).
    pub fn session_id(&self) -> u64 {
        self.session_id
    }

    /// Return the request path and query from the extended `CONNECT` request.
    pub fn path(&self) -> &str {
        &self.path
    }

    /// Return the request headers from the extended `CONNECT` request.
    pub fn headers(&self) -> &[(Vec<u8>, Vec<u8>)] {
        &self.headers
    }

    /// Return `true` if this session has been closed or deregistered.
    pub fn is_closed(&self) -> bool {
        self.closed.load(Ordering::Acquire)
    }

    /// Accept the next client-initiated bidirectional stream for this session.
    pub async fn accept_bi(&self) -> Result<WebTransportStream, WebTransportError> {
        let mut guard = self.bidi_rx.lock().await;
        guard
            .recv()
            .await
            .ok_or(WebTransportError::SessionClosed(self.session_id))
    }

    /// Open a new server-initiated bidirectional stream prefixed with `0x41 + SessionId`.
    pub async fn open_bi(&self) -> Result<WebTransportStream, WebTransportError> {
        if self.is_closed() {
            return Err(WebTransportError::SessionClosed(self.session_id));
        }
        let mut opener = self.opener.clone();
        let stream = futures_util::future::poll_fn(|cx| opener.poll_open_bidi(cx))
            .await
            .map_err(|e| WebTransportError::Stream(e.to_string()))?;
        let wt_stream = WebTransportStream::from_buf_stream(BufRecvStream::new(stream));
        let header = encode_bidi_stream_header(self.session_id)?;
        wt_stream.send(&header).await?;
        Ok(wt_stream)
    }

    /// Accept the next client-initiated unidirectional stream for this session.
    pub async fn accept_uni(&self) -> Result<WebTransportRecvStream, WebTransportError> {
        let mut guard = self.uni_rx.lock().await;
        guard
            .recv()
            .await
            .ok_or(WebTransportError::SessionClosed(self.session_id))
    }

    /// Open a new server-initiated unidirectional stream prefixed with `0x54 + SessionId`.
    pub async fn open_uni(&self) -> Result<WebTransportSendStream, WebTransportError> {
        if self.is_closed() {
            return Err(WebTransportError::SessionClosed(self.session_id));
        }
        let mut opener = self.opener.clone();
        let stream = futures_util::future::poll_fn(|cx| opener.poll_open_send(cx))
            .await
            .map_err(|e| WebTransportError::Stream(e.to_string()))?;
        let wt_stream = WebTransportSendStream::from_buf_stream(BufRecvStream::new(stream));
        let header = encode_uni_stream_header(self.session_id)?;
        wt_stream.send(&header).await?;
        Ok(wt_stream)
    }

    /// Receive the next incoming QUIC datagram routed to this session.
    pub async fn recv_datagram(&self) -> Result<Bytes, WebTransportError> {
        let mut guard = self.datagram_rx.lock().await;
        guard
            .recv()
            .await
            .ok_or(WebTransportError::SessionClosed(self.session_id))
    }

    /// Send a QUIC datagram prefixed with `quarter_stream_id = session_id >> 2`.
    pub fn send_datagram(&self, data: &[u8]) -> Result<(), WebTransportError> {
        if self.is_closed() {
            return Err(WebTransportError::SessionClosed(self.session_id));
        }
        let frame = encode_quarter_stream_datagram(self.session_id, data)?;
        self.quic_conn
            .send_datagram(frame)
            .map_err(|e| WebTransportError::Datagram(e.to_string()))
    }

    /// Close this WebTransport session and finish its underlying CONNECT stream.
    pub async fn close(&self, error_code: u32, reason: &str) -> Result<(), WebTransportError> {
        self.closed.store(true, Ordering::Release);
        self.registry.deregister(self.session_id);
        let tx = self.close_tx.lock().await.take();
        if let Some(tx) = tx {
            let (ack_tx, ack_rx) = oneshot::channel();
            if tx.send((error_code, reason.to_string(), ack_tx)).is_ok() {
                let _ = ack_rx.await;
            }
        }
        Ok(())
    }
}

impl Drop for WebTransportSession {
    fn drop(&mut self) {
        self.closed.store(true, Ordering::Release);
        self.registry.deregister(self.session_id);
        drop(self.close_tx.get_mut().take());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_varint_roundtrip_all_widths_and_errors() {
        let values = [
            0u64,
            1,
            63,
            64,
            16_383,
            16_384,
            1_073_741_823,
            1_073_741_824,
            QUIC_VARINT_MAX,
        ];
        for &val in &values {
            let mut buf = BytesMut::new();
            encode_varint(val, &mut buf).unwrap();
            let mut reader = buf.freeze();
            let decoded = decode_varint(&mut reader).unwrap();
            assert_eq!(decoded, val);
            assert!(!reader.has_remaining());
        }

        let mut overflow_buf = BytesMut::new();
        assert!(encode_varint(QUIC_VARINT_MAX + 1, &mut overflow_buf).is_err());

        let mut empty = Bytes::new();
        assert!(decode_varint(&mut empty).is_err());

        let mut truncated = Bytes::from_static(&[0x40]);
        assert!(decode_varint(&mut truncated).is_err());
    }

    #[test]
    fn test_bidi_header_and_quarter_stream_datagram_framing() {
        let mut hdr = encode_bidi_stream_header(0).unwrap();
        assert_eq!(decode_varint(&mut hdr).unwrap(), 0x41);
        assert_eq!(decode_varint(&mut hdr).unwrap(), 0);

        let mut hdr4 = encode_bidi_stream_header(64).unwrap();
        assert_eq!(decode_varint(&mut hdr4).unwrap(), 0x41);
        assert_eq!(decode_varint(&mut hdr4).unwrap(), 64);

        let mut uni_hdr = encode_uni_stream_header(0).unwrap();
        assert_eq!(decode_varint(&mut uni_hdr).unwrap(), 0x54);
        assert_eq!(decode_varint(&mut uni_hdr).unwrap(), 0);

        let mut uni_hdr4 = encode_uni_stream_header(64).unwrap();
        assert_eq!(decode_varint(&mut uni_hdr4).unwrap(), 0x54);
        assert_eq!(decode_varint(&mut uni_hdr4).unwrap(), 64);

        let dgram = encode_quarter_stream_datagram(16, b"hello-wt").unwrap();
        let mut raw_check = dgram.clone();
        assert_eq!(decode_varint(&mut raw_check).unwrap(), 4);
        assert_eq!(raw_check.as_ref(), b"hello-wt");

        let (sid, payload) = decode_quarter_stream_datagram(dgram).unwrap();
        assert_eq!(sid, 16);
        assert_eq!(payload.as_ref(), b"hello-wt");
    }

    #[test]
    fn test_registry_capacity_deregister_and_bounded_datagram_drop() {
        let registry = WebTransportRegistry::new(1);
        let mut reg0 = registry.register(0).expect("first session must register");
        assert!(
            registry.register(4).is_none(),
            "second session must fail when max_sessions=1"
        );
        assert!(
            registry.register(0).is_none(),
            "duplicate session_id must fail"
        );
        assert_eq!(registry.active_count(), 1);

        for i in 0..(DEFAULT_DATAGRAM_CHANNEL_CAPACITY + 10) {
            let dgram = encode_quarter_stream_datagram(0, &[i as u8]).unwrap();
            let accepted = registry.dispatch_datagram(dgram);
            if i < DEFAULT_DATAGRAM_CHANNEL_CAPACITY {
                assert!(accepted);
            } else {
                assert!(!accepted, "datagram past capacity 256 must drop");
            }
        }
        assert!(reg0.datagram_rx.try_recv().is_ok());

        let unknown = encode_quarter_stream_datagram(12, b"stale").unwrap();
        assert!(!registry.dispatch_datagram(unknown));

        registry.deregister(0);
        assert_eq!(registry.active_count(), 0);
        assert!(reg0.closed.load(Ordering::Acquire));

        let stale = encode_quarter_stream_datagram(0, b"after-close").unwrap();
        assert!(!registry.dispatch_datagram(stale));
    }

    #[tokio::test]
    async fn test_recv_bounded_short_eof_and_large_cap() {
        let mut slice: &[u8] = b"hello world";
        assert_eq!(recv_bounded(&mut slice, 0).await.unwrap(), Bytes::new());
        assert_eq!(
            recv_bounded(&mut slice, 5).await.unwrap(),
            Bytes::from_static(b"hello")
        );
        assert_eq!(
            recv_bounded(&mut slice, 1024).await.unwrap(),
            Bytes::from_static(b" world")
        );
        assert_eq!(recv_bounded(&mut slice, 16).await.unwrap(), Bytes::new());

        let big = vec![0xab; 100_000];
        let mut reader = big.as_slice();
        let first = recv_bounded(&mut reader, 128 * 1024).await.unwrap();
        assert_eq!(first.len(), 65_536);
        assert!(first.iter().all(|&b| b == 0xab));
        let rest = recv_bounded(&mut reader, 128 * 1024).await.unwrap();
        assert_eq!(rest.len(), 100_000 - 65_536);
        assert_eq!(
            recv_bounded(&mut reader, 128 * 1024).await.unwrap(),
            Bytes::new()
        );
    }

    #[derive(Default)]
    struct MockControl {
        codes: Vec<u64>,
    }

    impl WtResettable for MockControl {
        fn reset_stream(&mut self, error_code: u64) {
            self.codes.push(error_code);
        }
    }

    impl WtStoppable for MockControl {
        fn stop_sending_stream(&mut self, error_code: u64) {
            self.codes.push(error_code);
        }
    }

    #[tokio::test]
    async fn contested_try_reset_and_try_stop_sending_are_not_dropped() {
        let send = WtSendHalf::new(MockControl::default());
        let guard = send.inner.lock().await;
        send.try_reset(42);
        send.try_reset(99);
        assert!(guard.codes.is_empty());
        drop(guard);

        send.flush_pending_reset().await;
        assert_eq!(send.inner.lock().await.codes, vec![42]);

        send.try_reset(7);
        assert_eq!(send.inner.lock().await.codes, vec![42, 7]);

        let recv = WtRecvHalf::new(MockControl::default());
        let guard = recv.inner.lock().await;
        recv.try_stop_sending(11);
        recv.try_stop_sending(22);
        assert!(guard.codes.is_empty());
        drop(guard);

        recv.flush_pending_stop().await;
        assert_eq!(recv.inner.lock().await.codes, vec![11]);

        recv.try_stop_sending(5);
        assert_eq!(recv.inner.lock().await.codes, vec![11, 5]);
    }
}
