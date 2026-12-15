//! HTTP/3 WebTransport ingress bridge for multi-worker `Topology::Shm`.

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex as StdMutex, PoisonError};
use std::time::Duration;

use bytes::Bytes;
use http::uri::PathAndQuery;
use tokio::sync::{mpsc, oneshot};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use tracing::debug;
use vertebra_core::protocol::flags;
use vertebra_core::router::WEBTRANSPORT_HANDLER_ID;
use vertebra_core::transport::TransportNode;
use vertebra_core::webtransport_ipc::{
    WT_IN_BI_OPEN, WT_IN_SERVER_BI_OPENED, WT_IN_SERVER_UNI_OPENED, WT_IN_UNI_OPEN, WtOutDecode,
    WtOutFrameDecoder, WtOutboundRecord, encode_wt_in_close, encode_wt_in_datagram,
    encode_wt_in_open, encode_wt_in_server_stream_opened, encode_wt_in_stream_data,
    encode_wt_in_stream_open, encode_wt_in_stream_reset,
};

use crate::batcher::PendingRequest;
use crate::body::{FrameReceiver, PendingResponse};
use crate::dispatcher::ShmDispatcher;
use crate::response::{CorrelationCancelGuard, encode_response_headers};
use crate::webtransport::{
    WebTransportRecvStream, WebTransportSendStream, WebTransportSession, WebTransportStream,
};

const OPEN_TIMEOUT: Duration = Duration::from_secs(10);
const OP_TIMEOUT: Duration = Duration::from_secs(30);
const CLOSE_TIMEOUT: Duration = Duration::from_secs(2);
const DEFAULT_CHUNK_LIMIT: usize = 32 * 1024;
const MIN_CHUNK_LIMIT: usize = 1024;
const DATAGRAM_QUEUE_CAPACITY: usize = 256;

static NEXT_WT_CONN_ID: AtomicU64 = AtomicU64::new(1);
static NEXT_SHM_WORKER: AtomicUsize = AtomicUsize::new(0);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum WtDispatchErr {
    Unavailable,
    Timeout,
}

pub(crate) fn select_wt_home_worker(shm: &ShmDispatcher) -> Option<usize> {
    let count = shm.worker_count();
    if count == 0 {
        return None;
    }
    let start = NEXT_SHM_WORKER.fetch_add(1, Ordering::Relaxed) % count;
    for offset in 0..count {
        let candidate = (start + offset) % count;
        if shm.is_worker_healthy(candidate) {
            return Some(candidate);
        }
    }
    None
}

fn wt_chunk_limit(shm: &ShmDispatcher, home_worker: usize, path_and_query: &PathAndQuery) -> usize {
    let cap = shm
        .worker_request_payload_capacity(home_worker)
        .unwrap_or(DEFAULT_CHUNK_LIMIT);
    let overhead = 16 + std::mem::size_of::<TransportNode>() + path_and_query.as_str().len() + 64;
    cap.saturating_sub(overhead)
        .clamp(MIN_CHUNK_LIMIT, DEFAULT_CHUNK_LIMIT)
}

#[allow(
    clippy::too_many_arguments,
    reason = "single-op helper passes pre-encoded metadata without allocating a wrapper struct"
)]
async fn dispatch_wt_op(
    shm: &Arc<ShmDispatcher>,
    home_worker: usize,
    path_and_query: &PathAndQuery,
    headers_mp: Bytes,
    body: Bytes,
    peer_addr: Option<SocketAddr>,
    timeout: Duration,
) -> Result<PendingResponse, WtDispatchErr> {
    let (reply, reply_rx) = oneshot::channel();
    let pending = PendingRequest {
        handler_id: WEBTRANSPORT_HANDLER_ID,
        method_tag: 8,
        http_version_tag: 3,
        flags: flags::TLS,
        path_and_query: path_and_query.clone(),
        headers_mp,
        body,
        path_params: Bytes::new(),
        peer_addr,
        custom_method: Bytes::new(),
        reply,
    };
    let cid = shm
        .dispatch_to_worker(home_worker, pending)
        .map_err(|_| WtDispatchErr::Unavailable)?;
    let mut guard = CorrelationCancelGuard::shm(shm, cid);
    match tokio::time::timeout(timeout, reply_rx).await {
        Ok(Ok(response)) => {
            guard.disarm();
            Ok(response)
        }
        Ok(Err(_)) => Err(WtDispatchErr::Unavailable),
        Err(_) => Err(WtDispatchErr::Timeout),
    }
}

pub(crate) async fn dispatch_wt_open(
    shm: &Arc<ShmDispatcher>,
    home_worker: usize,
    path_and_query: &PathAndQuery,
    headers: &[(Vec<u8>, Vec<u8>)],
    session_id: u64,
    peer_addr: SocketAddr,
) -> Result<(u64, PendingResponse), WtDispatchErr> {
    let wt_conn_id = NEXT_WT_CONN_ID.fetch_add(1, Ordering::Relaxed);
    let headers_mp = encode_response_headers(headers);
    let body = encode_wt_in_open(wt_conn_id, session_id);
    let resp = dispatch_wt_op(
        shm,
        home_worker,
        path_and_query,
        headers_mp,
        body,
        Some(peer_addr),
        OPEN_TIMEOUT,
    )
    .await?;
    Ok((wt_conn_id, resp))
}

enum StreamWriteCmd {
    Data { data: Bytes, fin: bool },
    Reset(u64),
}

type WriterMap = Arc<StdMutex<HashMap<u64, mpsc::UnboundedSender<StreamWriteCmd>>>>;
type RecvMap = Arc<StdMutex<HashMap<u64, Arc<WebTransportRecvStream>>>>;
type BidiRecvMap = Arc<StdMutex<HashMap<u64, Arc<WebTransportStream>>>>;

fn spawn_bidi_writer(
    stream_id: u64,
    stream: Arc<WebTransportStream>,
    writers: &WriterMap,
    cancel: CancellationToken,
    tasks: &mut JoinSet<()>,
) {
    let (tx, mut rx) = mpsc::unbounded_channel();
    writers
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .insert(stream_id, tx);
    let writers = Arc::clone(writers);
    tasks.spawn(async move {
        loop {
            let cmd = tokio::select! {
                biased;
                _ = cancel.cancelled() => break,
                next = rx.recv() => match next {
                    Some(cmd) => cmd,
                    None => break,
                }
            };
            match cmd {
                StreamWriteCmd::Data { data, fin } => {
                    if !data.is_empty() && stream.send(&data).await.is_err() {
                        break;
                    }
                    if fin {
                        let _ = stream.finish().await;
                        break;
                    }
                }
                StreamWriteCmd::Reset(error_code) => {
                    stream.reset(error_code).await;
                    break;
                }
            }
        }
        writers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&stream_id);
    });
}

fn spawn_uni_writer(
    stream_id: u64,
    stream: Arc<WebTransportSendStream>,
    writers: &WriterMap,
    cancel: CancellationToken,
    tasks: &mut JoinSet<()>,
) {
    let (tx, mut rx) = mpsc::unbounded_channel();
    writers
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .insert(stream_id, tx);
    let writers = Arc::clone(writers);
    tasks.spawn(async move {
        loop {
            let cmd = tokio::select! {
                biased;
                _ = cancel.cancelled() => break,
                next = rx.recv() => match next {
                    Some(cmd) => cmd,
                    None => break,
                }
            };
            match cmd {
                StreamWriteCmd::Data { data, fin } => {
                    if !data.is_empty() && stream.send(&data).await.is_err() {
                        break;
                    }
                    if fin {
                        let _ = stream.finish().await;
                        break;
                    }
                }
                StreamWriteCmd::Reset(error_code) => {
                    stream.reset(error_code).await;
                    break;
                }
            }
        }
        writers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&stream_id);
    });
}

#[allow(
    clippy::too_many_arguments,
    reason = "reader loop requires session coordinates, cancellation token, and stream handle"
)]
fn spawn_bidi_reader(
    stream_id: u64,
    wt_conn_id: u64,
    home_worker: usize,
    chunk_limit: usize,
    path_and_query: PathAndQuery,
    shm: Arc<ShmDispatcher>,
    stream: Arc<WebTransportStream>,
    bidi_recvs: BidiRecvMap,
    cancel: CancellationToken,
    tasks: &mut JoinSet<()>,
) {
    tasks.spawn(async move {
        loop {
            let read_res = tokio::select! {
                biased;
                _ = cancel.cancelled() => break,
                res = stream.recv(chunk_limit) => res,
            };
            match read_res {
                Ok(data) if data.is_empty() => {
                    let body = encode_wt_in_stream_data(wt_conn_id, stream_id, true, &[]);
                    let _ = dispatch_wt_op(
                        &shm,
                        home_worker,
                        &path_and_query,
                        Bytes::new(),
                        body,
                        None,
                        OP_TIMEOUT,
                    )
                    .await;
                    break;
                }
                Ok(data) => {
                    let body = encode_wt_in_stream_data(wt_conn_id, stream_id, false, &data);
                    match dispatch_wt_op(
                        &shm,
                        home_worker,
                        &path_and_query,
                        Bytes::new(),
                        body,
                        None,
                        OP_TIMEOUT,
                    )
                    .await
                    {
                        Ok(resp) if resp.status < 400 => {}
                        _ => break,
                    }
                }
                Err(_) => {
                    let body = encode_wt_in_stream_reset(wt_conn_id, stream_id, 0);
                    let _ = dispatch_wt_op(
                        &shm,
                        home_worker,
                        &path_and_query,
                        Bytes::new(),
                        body,
                        None,
                        OP_TIMEOUT,
                    )
                    .await;
                    break;
                }
            }
        }
        bidi_recvs
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&stream_id);
    });
}

#[allow(
    clippy::too_many_arguments,
    reason = "reader loop requires session coordinates, cancellation token, and stream handle"
)]
fn spawn_uni_reader(
    stream_id: u64,
    wt_conn_id: u64,
    home_worker: usize,
    chunk_limit: usize,
    path_and_query: PathAndQuery,
    shm: Arc<ShmDispatcher>,
    stream: Arc<WebTransportRecvStream>,
    uni_recvs: RecvMap,
    cancel: CancellationToken,
    tasks: &mut JoinSet<()>,
) {
    tasks.spawn(async move {
        loop {
            let read_res = tokio::select! {
                biased;
                _ = cancel.cancelled() => break,
                res = stream.recv(chunk_limit) => res,
            };
            match read_res {
                Ok(data) if data.is_empty() => {
                    let body = encode_wt_in_stream_data(wt_conn_id, stream_id, true, &[]);
                    let _ = dispatch_wt_op(
                        &shm,
                        home_worker,
                        &path_and_query,
                        Bytes::new(),
                        body,
                        None,
                        OP_TIMEOUT,
                    )
                    .await;
                    break;
                }
                Ok(data) => {
                    let body = encode_wt_in_stream_data(wt_conn_id, stream_id, false, &data);
                    match dispatch_wt_op(
                        &shm,
                        home_worker,
                        &path_and_query,
                        Bytes::new(),
                        body,
                        None,
                        OP_TIMEOUT,
                    )
                    .await
                    {
                        Ok(resp) if resp.status < 400 => {}
                        _ => break,
                    }
                }
                Err(_) => {
                    let body = encode_wt_in_stream_reset(wt_conn_id, stream_id, 0);
                    let _ = dispatch_wt_op(
                        &shm,
                        home_worker,
                        &path_and_query,
                        Bytes::new(),
                        body,
                        None,
                        OP_TIMEOUT,
                    )
                    .await;
                    break;
                }
            }
        }
        uni_recvs
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(&stream_id);
    });
}

#[allow(
    clippy::too_many_arguments,
    reason = "session bridge coordinates inbound QUIC streams, datagrams, and SHM worker control frames"
)]
pub(crate) async fn run_shm_webtransport_session(
    session: Arc<WebTransportSession>,
    wt_conn_id: u64,
    home_worker: usize,
    path_and_query: PathAndQuery,
    shm: Arc<ShmDispatcher>,
    frame_receiver: FrameReceiver,
) {
    let chunk_limit = wt_chunk_limit(&shm, home_worker, &path_and_query);
    let session_cancel = CancellationToken::new();
    let closed_by_worker = Arc::new(AtomicBool::new(false));
    let bidi_writers: WriterMap = Arc::new(StdMutex::new(HashMap::new()));
    let uni_writers: WriterMap = Arc::new(StdMutex::new(HashMap::new()));
    let recv_streams: RecvMap = Arc::new(StdMutex::new(HashMap::new()));
    let bidi_recvs: BidiRecvMap = Arc::new(StdMutex::new(HashMap::new()));
    let mut bg_tasks = JoinSet::new();

    let mut frame_rx = frame_receiver.into_inner();
    let (dgram_tx, mut dgram_rx) = mpsc::channel::<Bytes>(DATAGRAM_QUEUE_CAPACITY);

    let dg_shm = Arc::clone(&shm);
    let dg_pq = path_and_query.clone();
    let dg_cancel = session_cancel.clone();
    bg_tasks.spawn(async move {
        loop {
            let payload = tokio::select! {
                biased;
                _ = dg_cancel.cancelled() => break,
                next = dgram_rx.recv() => match next {
                    Some(p) => p,
                    None => break,
                }
            };
            let body = encode_wt_in_datagram(wt_conn_id, &payload);
            let _ = dispatch_wt_op(
                &dg_shm,
                home_worker,
                &dg_pq,
                Bytes::new(),
                body,
                None,
                OP_TIMEOUT,
            )
            .await;
        }
    });

    let dgram_in_session = Arc::clone(&session);
    let dgram_in_cancel = session_cancel.clone();
    bg_tasks.spawn(async move {
        loop {
            let dgram = tokio::select! {
                biased;
                _ = dgram_in_cancel.cancelled() => break,
                res = dgram_in_session.recv_datagram() => match res {
                    Ok(d) => d,
                    Err(_) => break,
                }
            };
            let _ = dgram_tx.try_send(dgram);
        }
    });

    let bi_session = Arc::clone(&session);
    let bi_shm = Arc::clone(&shm);
    let bi_pq = path_and_query.clone();
    let bi_writers = Arc::clone(&bidi_writers);
    let bi_recvs = Arc::clone(&bidi_recvs);
    let bi_cancel = session_cancel.clone();
    let bi_handle = tokio::spawn(async move {
        let mut reader_tasks = JoinSet::new();
        loop {
            let wt_stream = tokio::select! {
                biased;
                _ = bi_cancel.cancelled() => break,
                res = bi_session.accept_bi() => match res {
                    Ok(s) => s,
                    Err(_) => break,
                }
            };
            let stream_id = wt_stream.stream_id();
            let wt_stream = Arc::new(wt_stream);
            bi_recvs
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(stream_id, Arc::clone(&wt_stream));
            spawn_bidi_writer(
                stream_id,
                Arc::clone(&wt_stream),
                &bi_writers,
                bi_cancel.clone(),
                &mut reader_tasks,
            );
            let body = encode_wt_in_stream_open(WT_IN_BI_OPEN, wt_conn_id, stream_id);
            match dispatch_wt_op(
                &bi_shm,
                home_worker,
                &bi_pq,
                Bytes::new(),
                body,
                None,
                OP_TIMEOUT,
            )
            .await
            {
                Ok(resp) if resp.status < 400 => {
                    spawn_bidi_reader(
                        stream_id,
                        wt_conn_id,
                        home_worker,
                        chunk_limit,
                        bi_pq.clone(),
                        Arc::clone(&bi_shm),
                        wt_stream,
                        Arc::clone(&bi_recvs),
                        bi_cancel.clone(),
                        &mut reader_tasks,
                    );
                }
                _ => {
                    bi_recvs
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .remove(&stream_id);
                    break;
                }
            }
        }
        while reader_tasks.join_next().await.is_some() {}
    });

    let uni_session = Arc::clone(&session);
    let uni_shm = Arc::clone(&shm);
    let uni_pq = path_and_query.clone();
    let uni_recvs = Arc::clone(&recv_streams);
    let uni_cancel = session_cancel.clone();
    let uni_handle = tokio::spawn(async move {
        let mut reader_tasks = JoinSet::new();
        loop {
            let recv_stream = tokio::select! {
                biased;
                _ = uni_cancel.cancelled() => break,
                res = uni_session.accept_uni() => match res {
                    Ok(s) => s,
                    Err(_) => break,
                }
            };
            let stream_id = recv_stream.stream_id();
            let recv_stream = Arc::new(recv_stream);
            uni_recvs
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .insert(stream_id, Arc::clone(&recv_stream));
            let body = encode_wt_in_stream_open(WT_IN_UNI_OPEN, wt_conn_id, stream_id);
            match dispatch_wt_op(
                &uni_shm,
                home_worker,
                &uni_pq,
                Bytes::new(),
                body,
                None,
                OP_TIMEOUT,
            )
            .await
            {
                Ok(resp) if resp.status < 400 => {
                    spawn_uni_reader(
                        stream_id,
                        wt_conn_id,
                        home_worker,
                        chunk_limit,
                        uni_pq.clone(),
                        Arc::clone(&uni_shm),
                        recv_stream,
                        Arc::clone(&uni_recvs),
                        uni_cancel.clone(),
                        &mut reader_tasks,
                    );
                }
                _ => {
                    uni_recvs
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .remove(&stream_id);
                    break;
                }
            }
        }
        while reader_tasks.join_next().await.is_some() {}
    });

    let mut decoder = WtOutFrameDecoder::default();
    let mut out_tasks = JoinSet::new();
    loop {
        let next = tokio::select! {
            biased;
            _ = session_cancel.cancelled() => None,
            frame = frame_rx.recv() => frame,
        };
        let Some(Ok(frame)) = next else {
            break;
        };
        let Some(data) = frame.data_ref() else {
            continue;
        };
        if data.is_empty() {
            continue;
        }
        decoder.push(data);
        loop {
            match decoder.next_record() {
                WtOutDecode::NeedMore => break,
                WtOutDecode::Malformed => {
                    debug!(
                        wt_conn_id,
                        "malformed outbound WebTransport record from SHM worker"
                    );
                    session_cancel.cancel();
                    break;
                }
                WtOutDecode::Record(WtOutboundRecord::OpenBi { req_seq_id }) => {
                    let s = Arc::clone(&session);
                    let shm = Arc::clone(&shm);
                    let pq = path_and_query.clone();
                    let writers = Arc::clone(&bidi_writers);
                    let recvs = Arc::clone(&bidi_recvs);
                    let cancel = session_cancel.clone();
                    out_tasks.spawn(async move {
                        let mut stream_tasks = JoinSet::new();
                        match s.open_bi().await {
                            Ok(wt_stream) => {
                                let stream_id = wt_stream.stream_id();
                                let wt_stream = Arc::new(wt_stream);
                                recvs
                                    .lock()
                                    .unwrap_or_else(PoisonError::into_inner)
                                    .insert(stream_id, Arc::clone(&wt_stream));
                                spawn_bidi_writer(
                                    stream_id,
                                    Arc::clone(&wt_stream),
                                    &writers,
                                    cancel.clone(),
                                    &mut stream_tasks,
                                );
                                let body = encode_wt_in_server_stream_opened(
                                    WT_IN_SERVER_BI_OPENED,
                                    wt_conn_id,
                                    req_seq_id,
                                    stream_id,
                                    true,
                                    b"",
                                );
                                if matches!(
                                    dispatch_wt_op(&shm, home_worker, &pq, Bytes::new(), body, None, OP_TIMEOUT).await,
                                    Ok(resp) if resp.status < 400
                                ) {
                                    spawn_bidi_reader(
                                        stream_id,
                                        wt_conn_id,
                                        home_worker,
                                        chunk_limit,
                                        pq,
                                        shm,
                                        wt_stream,
                                        recvs,
                                        cancel,
                                        &mut stream_tasks,
                                    );
                                }
                            }
                            Err(err) => {
                                let msg = err.to_string();
                                let body = encode_wt_in_server_stream_opened(
                                    WT_IN_SERVER_BI_OPENED,
                                    wt_conn_id,
                                    req_seq_id,
                                    0,
                                    false,
                                    msg.as_bytes(),
                                );
                                let _ = dispatch_wt_op(
                                    &shm,
                                    home_worker,
                                    &pq,
                                    Bytes::new(),
                                    body,
                                    None,
                                    OP_TIMEOUT,
                                )
                                .await;
                            }
                        }
                        while stream_tasks.join_next().await.is_some() {}
                    });
                }
                WtOutDecode::Record(WtOutboundRecord::OpenUni { req_seq_id }) => {
                    let s = Arc::clone(&session);
                    let shm = Arc::clone(&shm);
                    let pq = path_and_query.clone();
                    let writers = Arc::clone(&uni_writers);
                    let cancel = session_cancel.clone();
                    out_tasks.spawn(async move {
                        let mut stream_tasks = JoinSet::new();
                        match s.open_uni().await {
                            Ok(send_stream) => {
                                let stream_id = send_stream.stream_id();
                                let send_stream = Arc::new(send_stream);
                                spawn_uni_writer(
                                    stream_id,
                                    send_stream,
                                    &writers,
                                    cancel,
                                    &mut stream_tasks,
                                );
                                let body = encode_wt_in_server_stream_opened(
                                    WT_IN_SERVER_UNI_OPENED,
                                    wt_conn_id,
                                    req_seq_id,
                                    stream_id,
                                    true,
                                    b"",
                                );
                                let _ = dispatch_wt_op(
                                    &shm,
                                    home_worker,
                                    &pq,
                                    Bytes::new(),
                                    body,
                                    None,
                                    OP_TIMEOUT,
                                )
                                .await;
                            }
                            Err(err) => {
                                let msg = err.to_string();
                                let body = encode_wt_in_server_stream_opened(
                                    WT_IN_SERVER_UNI_OPENED,
                                    wt_conn_id,
                                    req_seq_id,
                                    0,
                                    false,
                                    msg.as_bytes(),
                                );
                                let _ = dispatch_wt_op(
                                    &shm,
                                    home_worker,
                                    &pq,
                                    Bytes::new(),
                                    body,
                                    None,
                                    OP_TIMEOUT,
                                )
                                .await;
                            }
                        }
                        while stream_tasks.join_next().await.is_some() {}
                    });
                }
                WtOutDecode::Record(WtOutboundRecord::StreamData {
                    stream_id,
                    fin,
                    data,
                }) => {
                    let tx = bidi_writers
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .get(&stream_id)
                        .cloned()
                        .or_else(|| {
                            uni_writers
                                .lock()
                                .unwrap_or_else(PoisonError::into_inner)
                                .get(&stream_id)
                                .cloned()
                        });
                    if let Some(tx) = tx {
                        let _ = tx.send(StreamWriteCmd::Data { data, fin });
                    }
                }
                WtOutDecode::Record(WtOutboundRecord::StreamReset {
                    stream_id,
                    error_code,
                }) => {
                    let tx = bidi_writers
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .get(&stream_id)
                        .cloned()
                        .or_else(|| {
                            uni_writers
                                .lock()
                                .unwrap_or_else(PoisonError::into_inner)
                                .get(&stream_id)
                                .cloned()
                        });
                    if let Some(tx) = tx {
                        let _ = tx.send(StreamWriteCmd::Reset(error_code));
                    }
                }
                WtOutDecode::Record(WtOutboundRecord::StreamStopSending {
                    stream_id,
                    error_code,
                }) => {
                    if let Some(recv_stream) = recv_streams
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .get(&stream_id)
                        .cloned()
                    {
                        out_tasks.spawn(async move {
                            recv_stream.stop_sending(error_code).await;
                        });
                    } else if let Some(bidi_stream) = bidi_recvs
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner)
                        .get(&stream_id)
                        .cloned()
                    {
                        out_tasks.spawn(async move {
                            bidi_stream.stop_sending(error_code).await;
                        });
                    }
                }
                WtOutDecode::Record(WtOutboundRecord::Datagram(data)) => {
                    let _ = session.send_datagram(&data);
                }
                WtOutDecode::Record(WtOutboundRecord::Close { error_code, reason }) => {
                    closed_by_worker.store(true, Ordering::Release);
                    let _ = session.close(error_code, &reason).await;
                    session_cancel.cancel();
                    break;
                }
            }
        }
        if session_cancel.is_cancelled() {
            break;
        }
    }

    session_cancel.cancel();
    if !closed_by_worker.load(Ordering::Acquire) {
        let body = encode_wt_in_close(wt_conn_id, 0, b"");
        let _ = dispatch_wt_op(
            &shm,
            home_worker,
            &path_and_query,
            Bytes::new(),
            body,
            None,
            CLOSE_TIMEOUT,
        )
        .await;
    }

    let _ = tokio::join!(bi_handle, uni_handle);
    bg_tasks.abort_all();
    while bg_tasks.join_next().await.is_some() {}
    out_tasks.abort_all();
    while out_tasks.join_next().await.is_some() {}
}
