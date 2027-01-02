//! Async response reader for SharedMemory workers.
//!
//! Registers each worker's response notification eventfd/pipe with Tokio's reactor
//! via `AsyncFd`, achieving zero-poll wakeup — the kernel notifies Tokio directly
//! when a worker writes a response and signals the eventfd.
//!
//! On each wakeup, drains all available responses from the tiered response rings
//! and completes the corresponding correlations in the dispatcher.

use std::collections::VecDeque;
use std::sync::{Arc, Mutex, PoisonError};

use rustc_hash::FxHashMap;

#[cfg(unix)]
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, RawFd};

use bytes::{Bytes, BytesMut};
use hyper::body::Frame;
use tokio::sync::{Notify, mpsc};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, warn};

#[cfg(unix)]
use tokio::io::unix::AsyncFd;

use vertebra_core::bridge::{ResponseStreamFrame, StreamDelivery};
use vertebra_core::shm::ShmRegion;
use vertebra_core::transport::ring_pair::RingPair;

use super::streams::{FrameSender, ResponseStreamRegistry};
use crate::body::{PendingResponse, shm_region_chunks};
use crate::dispatcher::Dispatcher;

pub use vertebra_core::ipc::{
    FLAG_ARROW_SHM_REF, FLAG_ERROR, FLAG_FINAL, FLAG_HEADERS_SENT, FLAG_STREAMING, FLAG_TRAILERS,
};
use vertebra_core::ipc::{
    MAX_PUBSUB_MESSAGE_BYTES, PUBSUB_STREAM_ID, decode_arrow_shm_ref, decode_pubsub_message,
};

const VTBARROW_MAGIC: &[u8; 8] = b"VTBARROW";
const VTBARROW_HEADER_SIZE: usize = 16;
const ERROR_500_HEADERS: &[u8] = b"\x0ccontent-type\x0a\x00text/plain";
const ERROR_500_BODY: &[u8] = b"Internal Server Error";

enum OpenedArrowShmRef {
    Empty,
    Mapped {
        region: Arc<ShmRegion>,
        start: usize,
        end: usize,
        unlink_on_drop: Option<String>,
    },
}

fn has_vtbarrow_magic(region: &ShmRegion) -> bool {
    if region.len() < VTBARROW_HEADER_SIZE {
        return false;
    }
    // SAFETY: `region` is freshly opened, immutable, and at least 16 bytes long.
    let slice = unsafe { region.as_slice() };
    &slice[..8] == VTBARROW_MAGIC
}

fn validate_vtbarrow_bounds(region: &ShmRegion, start: usize, end: usize) -> Result<(), String> {
    if start < VTBARROW_HEADER_SIZE {
        return Err("VASR payload_offset overlaps VTBARROW header".to_owned());
    }
    // SAFETY: caller verified `has_vtbarrow_magic(region)` (`region.len() >= VTBARROW_HEADER_SIZE`).
    let slice = unsafe { region.as_slice() };
    let declared_len = u64::from_le_bytes([
        slice[8], slice[9], slice[10], slice[11], slice[12], slice[13], slice[14], slice[15],
    ]);
    let declared_usize = usize::try_from(declared_len)
        .map_err(|_| "VASR VTBARROW declared length overflows usize".to_owned())?;
    let frame_end = VTBARROW_HEADER_SIZE
        .checked_add(declared_usize)
        .ok_or_else(|| "VASR VTBARROW frame end overflow".to_owned())?;
    if end > region.len() || end > frame_end {
        return Err("VASR payload range exceeds VTBARROW frame bounds".to_owned());
    }
    Ok(())
}

fn open_arrow_shm_ref(raw_body: &[u8]) -> Result<OpenedArrowShmRef, String> {
    let desc =
        decode_arrow_shm_ref(raw_body).map_err(|e| format!("invalid VASR descriptor: {e}"))?;
    let end_u64 = desc
        .payload_offset
        .checked_add(desc.payload_len)
        .ok_or_else(|| "VASR payload_offset + payload_len overflow".to_owned())?;
    let start = usize::try_from(desc.payload_offset)
        .map_err(|_| "VASR payload_offset overflows usize".to_owned())?;
    let end =
        usize::try_from(end_u64).map_err(|_| "VASR payload end overflows usize".to_owned())?;

    #[cfg(unix)]
    {
        let region = ShmRegion::open_named_full(&desc.shm_name)
            .map_err(|e| format!("failed to open VASR SHM `{}`: {e}", desc.shm_name))?;
        if !has_vtbarrow_magic(&region) {
            drop(region);
            return Err("VASR segment missing VTBARROW header".to_owned());
        }
        if desc.unlink_on_open {
            let _ = vertebra_core::shm::shm_unlink_named(&desc.shm_name);
        }
        validate_vtbarrow_bounds(&region, start, end)?;
        if desc.payload_len == 0 {
            return Ok(OpenedArrowShmRef::Empty);
        }
        Ok(OpenedArrowShmRef::Mapped {
            region: Arc::new(region),
            start,
            end,
            unlink_on_drop: None,
        })
    }
    #[cfg(windows)]
    {
        let open_len = end.max(VTBARROW_HEADER_SIZE);
        let region = match ShmRegion::open_named(&desc.shm_name, open_len) {
            Ok(region) => region,
            Err(vertebra_core::shm::ShmError::InvalidSize) if open_len > VTBARROW_HEADER_SIZE => {
                ShmRegion::open_named(&desc.shm_name, VTBARROW_HEADER_SIZE)
                    .map_err(|e| format!("failed to open VASR SHM `{}`: {e}", desc.shm_name))?
            }
            Err(e) => return Err(format!("failed to open VASR SHM `{}`: {e}", desc.shm_name)),
        };
        if !has_vtbarrow_magic(&region) {
            drop(region);
            return Err("VASR segment missing VTBARROW header".to_owned());
        }
        if let Err(err) = validate_vtbarrow_bounds(&region, start, end) {
            drop(region);
            if desc.unlink_on_open {
                let _ = vertebra_core::shm::shm_unlink_named(&desc.shm_name);
            }
            return Err(err);
        }
        if desc.payload_len == 0 {
            drop(region);
            if desc.unlink_on_open {
                let _ = vertebra_core::shm::shm_unlink_named(&desc.shm_name);
            }
            return Ok(OpenedArrowShmRef::Empty);
        }
        Ok(OpenedArrowShmRef::Mapped {
            region: Arc::new(region),
            start,
            end,
            unlink_on_drop: desc.unlink_on_open.then_some(desc.shm_name),
        })
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = (start, end, desc);
        Err("VASR SHM handoff is unsupported on this platform".to_owned())
    }
}

fn cleanup_dropped_vasr_frame(frame: &ResponseStreamFrame) {
    if !frame.is_arrow_shm_ref() {
        return;
    }
    let Ok(desc) = decode_arrow_shm_ref(&frame.body) else {
        return;
    };
    if !desc.unlink_on_open {
        return;
    }
    #[cfg(unix)]
    {
        let Ok(region) = ShmRegion::open_named_full(&desc.shm_name) else {
            return;
        };
        let is_vtbarrow = has_vtbarrow_magic(&region);
        drop(region);
        if is_vtbarrow {
            let _ = vertebra_core::shm::shm_unlink_named(&desc.shm_name);
        }
    }
    #[cfg(windows)]
    {
        let Ok(region) = ShmRegion::open_named(&desc.shm_name, VTBARROW_HEADER_SIZE) else {
            return;
        };
        let is_vtbarrow = has_vtbarrow_magic(&region);
        drop(region);
        if is_vtbarrow {
            let _ = vertebra_core::shm::shm_unlink_named(&desc.shm_name);
        }
    }
}

fn error_500_pending() -> PendingResponse {
    PendingResponse::unary(
        500,
        Bytes::from_static(ERROR_500_HEADERS),
        Bytes::from_static(ERROR_500_BODY),
    )
}

const DRAIN_SLAB_DEFAULT_CAPACITY: usize = 64 * 1024;
const EMPTY_SLEEP_RETRY_YIELD_THRESHOLD: u32 = 4;

#[inline]
fn copy_into_slab(slab: &mut BytesMut, src: &[u8]) -> Bytes {
    if src.is_empty() {
        return Bytes::new();
    }
    if src.len() >= DRAIN_SLAB_DEFAULT_CAPACITY {
        return Bytes::copy_from_slice(src);
    }
    if slab.capacity() < src.len() {
        slab.reserve(DRAIN_SLAB_DEFAULT_CAPACITY);
    }
    slab.extend_from_slice(src);
    slab.split().freeze()
}

/// Reusable per-reader drain scratch buffers and shared backing slab.
pub(super) struct DrainScratch {
    completions: Vec<(u64, PendingResponse)>,
    stream_frames: Vec<ResponseStreamFrame>,
    messages: Vec<Bytes>,
    slab: BytesMut,
}

#[cfg(test)]
impl DrainScratch {
    pub(super) fn completions_capacity(&self) -> usize {
        self.completions.capacity()
    }
}

impl Default for DrainScratch {
    fn default() -> Self {
        Self {
            completions: Vec::new(),
            stream_frames: Vec::new(),
            messages: Vec::new(),
            slab: BytesMut::with_capacity(DRAIN_SLAB_DEFAULT_CAPACITY),
        }
    }
}

/// Reassembles one worker's `PUBSUB_STREAM_ID` chunks into whole publications.
#[derive(Default)]
pub(super) struct PubSubAssembler {
    buffer: Vec<u8>,
    skipping: bool,
}

impl PubSubAssembler {
    /// Append one chunk and return the whole message when `flags` carries `FLAG_FINAL`.
    fn push(&mut self, flags: u16, chunk: &[u8]) -> Option<Bytes> {
        let is_final = flags & FLAG_FINAL != 0;
        if self.skipping {
            self.skipping = !is_final;
            return None;
        }
        let total = self.buffer.len() + chunk.len();
        if total > MAX_PUBSUB_MESSAGE_BYTES {
            warn!(
                bytes = total,
                limit = MAX_PUBSUB_MESSAGE_BYTES,
                "dropping oversized worker pubsub message"
            );
            self.buffer = Vec::new();
            self.skipping = !is_final;
            return None;
        }
        if is_final && self.buffer.is_empty() {
            // Allocate an exact-sized buffer so long-lived SSE/pubsub replay entries
            // do not pin the 64 KiB unary drain slab.
            return Some(Bytes::copy_from_slice(chunk));
        }
        self.buffer.extend_from_slice(chunk);
        is_final.then(|| Bytes::from(std::mem::take(&mut self.buffer)))
    }
}

/// Decode reassembled publications and hand each to the dispatcher's pub/sub sink.
fn deliver_publications(dispatcher: &Dispatcher, messages: &mut Vec<Bytes>) {
    let Some(sink) = dispatcher
        .shm_dispatcher()
        .and_then(|shm| shm.pubsub_sink())
    else {
        debug!(
            messages = messages.len(),
            "dropping worker pubsub messages; no sink registered"
        );
        messages.clear();
        return;
    };
    for message in messages.drain(..) {
        match decode_pubsub_message(&message) {
            Some((topic, payload, idempotency_key)) => {
                sink(topic, message.slice_ref(payload), idempotency_key);
            }
            None => warn!(
                bytes = message.len(),
                "dropping malformed worker pubsub message"
            ),
        }
    }
}

/// Wrapper around a raw FD for `AsyncFd` registration.
#[cfg(unix)]
struct NotifierFd {
    fd: RawFd,
}

#[cfg(unix)]
impl AsRawFd for NotifierFd {
    fn as_raw_fd(&self) -> RawFd {
        self.fd
    }
}

#[cfg(unix)]
impl AsFd for NotifierFd {
    fn as_fd(&self) -> BorrowedFd<'_> {
        // SAFETY: `self.fd` is borrowed from `worker.response_notifier`, and `worker: Arc<RingPair>`
        // keeps that `Notifier` FD open for the entire lifetime of `AsyncFd<NotifierFd>`.
        unsafe { BorrowedFd::borrow_raw(self.fd) }
    }
}

struct ReaderHandle {
    shutdown: CancellationToken,
    handle: JoinHandle<()>,
}

/// Manages per-worker SHM response reader lifecycles for safe ring reclamation and respawn.
#[derive(Default)]
pub struct ResponseReaderRegistry {
    readers: Mutex<FxHashMap<usize, ReaderHandle>>,
}

impl ResponseReaderRegistry {
    /// Create an empty reader registry.
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Spawn one response reader task per worker ring pair.
    pub fn spawn_all(
        workers: Vec<Arc<RingPair>>,
        dispatcher: Arc<Dispatcher>,
        shutdown: CancellationToken,
    ) -> Arc<Self> {
        Self::spawn_all_with_ready(workers, dispatcher, shutdown, None)
    }

    /// Spawn one response reader task per worker, notifying `ready` as each enters its wait loop.
    pub fn spawn_all_with_ready(
        workers: Vec<Arc<RingPair>>,
        dispatcher: Arc<Dispatcher>,
        shutdown: CancellationToken,
        ready: Option<Arc<Notify>>,
    ) -> Arc<Self> {
        let registry = Self::new();
        for (worker_id, worker) in workers.into_iter().enumerate() {
            registry.spawn_worker_reader_with_ready(
                worker_id,
                worker,
                Arc::clone(&dispatcher),
                shutdown.clone(),
                ready.clone(),
            );
        }
        registry
    }

    /// Spawn (or respawn) the response reader task for `worker_id`.
    pub fn spawn_worker_reader(
        &self,
        worker_id: usize,
        worker: Arc<RingPair>,
        dispatcher: Arc<Dispatcher>,
        shutdown: CancellationToken,
    ) {
        self.spawn_worker_reader_with_ready(worker_id, worker, dispatcher, shutdown, None);
    }

    /// Spawn the response reader task for `worker_id`, notifying `ready` when armed.
    pub fn spawn_worker_reader_with_ready(
        &self,
        worker_id: usize,
        worker: Arc<RingPair>,
        dispatcher: Arc<Dispatcher>,
        shutdown: CancellationToken,
        ready: Option<Arc<Notify>>,
    ) {
        let worker_shutdown = shutdown.child_token();
        let task_shutdown = worker_shutdown.clone();
        let handle = tokio::spawn(async move {
            run_worker_reader(worker_id, worker, dispatcher, task_shutdown, ready).await;
        });

        let previous = {
            let mut guard = self.readers.lock().unwrap_or_else(PoisonError::into_inner);
            guard.insert(
                worker_id,
                ReaderHandle {
                    shutdown: worker_shutdown,
                    handle,
                },
            )
        };
        if let Some(prev) = previous {
            warn!(
                worker_id,
                "replacing active response reader without prior stop"
            );
            prev.shutdown.cancel();
        }
    }

    /// Cancel and await termination of `worker_id`'s response reader before ring reclamation.
    pub async fn stop_and_join_worker(&self, worker_id: usize) {
        let entry = {
            let mut guard = self.readers.lock().unwrap_or_else(PoisonError::into_inner);
            guard.remove(&worker_id)
        };
        if let Some(entry) = entry {
            entry.shutdown.cancel();
            if let Err(err) = entry.handle.await {
                error!(worker_id, error = %err, "worker response reader task failed");
            }
        }
    }

    /// Cancel and await termination of every registered response reader task.
    pub async fn stop_and_join_all(&self) {
        let entries: Vec<(usize, ReaderHandle)> = {
            let mut guard = self.readers.lock().unwrap_or_else(PoisonError::into_inner);
            guard.drain().collect()
        };
        for (_, entry) in &entries {
            entry.shutdown.cancel();
        }
        for (worker_id, entry) in entries {
            if let Err(err) = entry.handle.await {
                error!(worker_id, error = %err, "worker response reader task failed");
            }
        }
    }

    /// Await all currently registered response reader tasks without cancelling them.
    pub async fn join_all(&self) {
        let entries: Vec<(usize, ReaderHandle)> = {
            let mut guard = self.readers.lock().unwrap_or_else(PoisonError::into_inner);
            guard.drain().collect()
        };
        for (worker_id, entry) in entries {
            if let Err(err) = entry.handle.await {
                error!(worker_id, error = %err, "worker response reader task failed");
            }
        }
    }

    /// Return the number of registered worker reader handles.
    pub fn active_readers(&self) -> usize {
        self.readers
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .len()
    }
}

/// Spawn response reader tasks, returning a JoinHandle.
pub fn spawn_response_readers(
    workers: Vec<Arc<RingPair>>,
    dispatcher: Arc<Dispatcher>,
    shutdown: CancellationToken,
) -> JoinHandle<()> {
    tokio::spawn(run_response_reader(workers, dispatcher, shutdown))
}

/// Spawn response reader tasks and signal `ready` once each worker reader enters its wait loop.
pub fn spawn_response_readers_with_ready(
    workers: Vec<Arc<RingPair>>,
    dispatcher: Arc<Dispatcher>,
    shutdown: CancellationToken,
    ready: Arc<Notify>,
) -> JoinHandle<()> {
    tokio::spawn(run_response_reader_with_ready(
        workers,
        dispatcher,
        shutdown,
        Some(ready),
    ))
}

/// Run the response reader system by spawning a per-worker reader task.
pub async fn run_response_reader(
    workers: Vec<Arc<RingPair>>,
    dispatcher: Arc<Dispatcher>,
    shutdown: CancellationToken,
) {
    run_response_reader_with_ready(workers, dispatcher, shutdown, None).await;
}

async fn run_response_reader_with_ready(
    workers: Vec<Arc<RingPair>>,
    dispatcher: Arc<Dispatcher>,
    shutdown: CancellationToken,
    ready: Option<Arc<Notify>>,
) {
    if workers.is_empty() {
        if let Some(signal) = ready {
            signal.notify_one();
        }
        return;
    }

    debug!(workers = workers.len(), "response reader started");
    let registry =
        ResponseReaderRegistry::spawn_all_with_ready(workers, dispatcher, shutdown, ready);
    registry.join_all().await;
    debug!("response reader stopped");
}

struct StreamPump {
    tx: mpsc::UnboundedSender<ResponseStreamFrame>,
    handle: JoinHandle<()>,
}

struct QueuedFrame {
    frame: Frame<Bytes>,
    counts_credit: bool,
    terminal_after: bool,
}

fn push_response_frame(
    frame: ResponseStreamFrame,
    pending: &mut VecDeque<QueuedFrame>,
    received: &mut u64,
    queued_data: &mut u64,
) -> Result<bool, String> {
    let terminal = frame.is_terminal();
    let has_trailers = frame.has_trailers();
    let trailers = has_trailers.then(|| ResponseStreamRegistry::decode_trailers(&frame));
    let mut emitted_data = false;

    if frame.is_arrow_shm_ref() {
        match open_arrow_shm_ref(&frame.body)? {
            OpenedArrowShmRef::Empty => {}
            OpenedArrowShmRef::Mapped {
                region,
                start,
                end,
                unlink_on_drop,
            } => {
                let mut chunks = shm_region_chunks(region, start, end, unlink_on_drop).peekable();
                if chunks.peek().is_some() {
                    emitted_data = true;
                    *received = received.saturating_add(1);
                    *queued_data = queued_data.saturating_add(1);
                    while let Some(chunk) = chunks.next() {
                        let is_last_chunk = chunks.peek().is_none();
                        pending.push_back(QueuedFrame {
                            frame: Frame::data(chunk),
                            counts_credit: is_last_chunk,
                            terminal_after: is_last_chunk && terminal && trailers.is_none(),
                        });
                    }
                }
            }
        }
    } else if !frame.body.is_empty() {
        emitted_data = true;
        *received = received.saturating_add(1);
        *queued_data = queued_data.saturating_add(1);
        pending.push_back(QueuedFrame {
            frame: Frame::data(frame.body),
            counts_credit: true,
            terminal_after: terminal && trailers.is_none(),
        });
    }
    if let Some(trailers) = trailers {
        pending.push_back(QueuedFrame {
            frame: Frame::trailers(trailers),
            counts_credit: false,
            terminal_after: terminal,
        });
    }
    Ok(!emitted_data && !has_trailers && terminal)
}

fn spawn_shm_stream_pump(
    request_id: u64,
    first_had_body: bool,
    registry: ResponseStreamRegistry,
    sender: FrameSender,
    cancelled: CancellationToken,
    shutdown: CancellationToken,
    mut rx: mpsc::UnboundedReceiver<ResponseStreamFrame>,
) -> JoinHandle<()> {
    tokio::spawn(async move {
        let capacity = registry.capacity() as u64;
        let mut credited = capacity;
        let mut received = u64::from(first_had_body);
        let mut queued_data: u64 = 0;
        let mut pending: VecDeque<QueuedFrame> = VecDeque::new();
        let mut saw_terminal = false;

        let issue_credits =
            |credited: &mut u64, received: u64, queued_data: u64, saw_terminal: bool| {
                if saw_terminal {
                    return;
                }
                let in_sender = capacity.saturating_sub(sender.capacity() as u64);
                let in_flight = credited.saturating_sub(received);
                let occupied = in_flight
                    .saturating_add(queued_data)
                    .saturating_add(in_sender);
                let grant = capacity.saturating_sub(occupied);
                if grant > 0 {
                    *credited = credited.saturating_add(grant);
                    registry.return_credit(request_id, grant);
                }
            };

        let ingest_frame = |frame: ResponseStreamFrame,
                            pending: &mut VecDeque<QueuedFrame>,
                            received: &mut u64,
                            queued_data: &mut u64,
                            saw_terminal: &mut bool|
         -> bool {
            if frame.is_error() {
                cleanup_dropped_vasr_frame(&frame);
                let _ = registry.handle_error_frame(&frame);
                return false;
            }
            let terminal = frame.is_terminal();
            let empty_terminal = match push_response_frame(frame, pending, received, queued_data) {
                Ok(empty_terminal) => empty_terminal,
                Err(err) => {
                    warn!(
                        request_id,
                        error = %err,
                        "aborting stream after invalid FLAG_ARROW_SHM_REF frame"
                    );
                    let err_frame = ResponseStreamFrame {
                        request_id,
                        status: 500,
                        flags: FLAG_STREAMING | FLAG_ERROR,
                        headers_raw: Bytes::new(),
                        body: Bytes::new(),
                    };
                    let _ = registry.handle_error_frame(&err_frame);
                    return false;
                }
            };
            if terminal {
                *saw_terminal = true;
            }
            if empty_terminal && pending.is_empty() {
                let _ = registry.complete_continuation(request_id, true, true);
                return false;
            }
            true
        };

        'pump: loop {
            while !saw_terminal {
                match rx.try_recv() {
                    Ok(frame) => {
                        if !ingest_frame(
                            frame,
                            &mut pending,
                            &mut received,
                            &mut queued_data,
                            &mut saw_terminal,
                        ) {
                            break 'pump;
                        }
                    }
                    Err(mpsc::error::TryRecvError::Empty) => break,
                    Err(mpsc::error::TryRecvError::Disconnected) => {
                        if pending.is_empty() {
                            break 'pump;
                        }
                        break;
                    }
                }
            }

            issue_credits(&mut credited, received, queued_data, saw_terminal);

            if !pending.is_empty() {
                tokio::select! {
                    biased;
                    _ = shutdown.cancelled() => break,
                    _ = cancelled.cancelled() => break,
                    _ = sender.closed() => {
                        let _ = registry.close_stream_on_disconnect(request_id);
                        break;
                    }
                    permit = sender.reserve() => {
                        let Ok(permit) = permit else {
                            let _ = registry.close_stream_on_disconnect(request_id);
                            break;
                        };
                        let item = pending.pop_front().expect("pending checked non-empty");
                        if item.counts_credit {
                            queued_data = queued_data.saturating_sub(1);
                        }
                        permit.send(Ok(item.frame));
                        if item.terminal_after {
                            let _ = registry.complete_continuation(request_id, true, true);
                            break;
                        }
                    }
                    maybe_frame = rx.recv(), if !saw_terminal => {
                        let Some(frame) = maybe_frame else { continue };
                        if !ingest_frame(
                            frame,
                            &mut pending,
                            &mut received,
                            &mut queued_data,
                            &mut saw_terminal,
                        ) {
                            break;
                        }
                    }
                }
            } else if saw_terminal {
                let _ = registry.complete_continuation(request_id, true, true);
                break;
            } else if sender.capacity() == 0 {
                tokio::select! {
                    biased;
                    _ = shutdown.cancelled() => break,
                    _ = cancelled.cancelled() => break,
                    _ = sender.closed() => {
                        let _ = registry.close_stream_on_disconnect(request_id);
                        break;
                    }
                    permit = sender.reserve() => {
                        let Ok(permit) = permit else {
                            let _ = registry.close_stream_on_disconnect(request_id);
                            break;
                        };
                        drop(permit);
                    }
                    maybe_frame = rx.recv() => {
                        let Some(frame) = maybe_frame else { break };
                        if !ingest_frame(
                            frame,
                            &mut pending,
                            &mut received,
                            &mut queued_data,
                            &mut saw_terminal,
                        ) {
                            break;
                        }
                    }
                }
            } else {
                tokio::select! {
                    biased;
                    _ = shutdown.cancelled() => break,
                    _ = cancelled.cancelled() => break,
                    _ = sender.closed() => {
                        let _ = registry.close_stream_on_disconnect(request_id);
                        break;
                    }
                    maybe_frame = rx.recv() => {
                        let Some(frame) = maybe_frame else { break };
                        if !ingest_frame(
                            frame,
                            &mut pending,
                            &mut received,
                            &mut queued_data,
                            &mut saw_terminal,
                        ) {
                            break;
                        }
                    }
                }
            }
        }

        rx.close();
        while let Ok(frame) = rx.try_recv() {
            cleanup_dropped_vasr_frame(&frame);
        }
    })
}

#[derive(Default)]
pub(super) struct StreamPumpTable {
    streams: FxHashMap<u64, Option<StreamPump>>,
    finishing: Vec<JoinHandle<()>>,
}

impl StreamPumpTable {
    fn prune_finished(&mut self) {
        self.streams
            .retain(|_, pump| !matches!(pump, Some(entry) if entry.tx.is_closed()));
        self.finishing.retain(|handle| !handle.is_finished());
    }

    async fn dispatch(
        &mut self,
        frame: ResponseStreamFrame,
        dispatcher: &Arc<Dispatcher>,
        shutdown: &CancellationToken,
    ) {
        if frame.is_sse_publish() {
            let _ = dispatcher.deliver_stream_frame(frame).await;
            return;
        }
        if frame.is_first() {
            let request_id = frame.request_id;
            let terminal = frame.is_terminal();
            if frame.is_arrow_shm_ref() {
                if terminal {
                    let response = match open_arrow_shm_ref(&frame.body) {
                        Ok(OpenedArrowShmRef::Empty) => {
                            PendingResponse::unary(frame.status, frame.headers_raw, Bytes::new())
                        }
                        Ok(OpenedArrowShmRef::Mapped {
                            region,
                            start,
                            end,
                            unlink_on_drop,
                        }) => PendingResponse::from_shm_region(
                            frame.status,
                            frame.headers_raw,
                            region,
                            start,
                            end,
                            unlink_on_drop,
                        ),
                        Err(err) => {
                            warn!(
                                request_id,
                                error = %err,
                                "rejecting invalid terminal streaming FLAG_ARROW_SHM_REF frame"
                            );
                            error_500_pending()
                        }
                    };
                    dispatcher.complete(request_id, response);
                    return;
                }

                // Non-terminal first frame carrying VASR: register stream first, then pump VASR
                // chunks through the bounded per-stream pump.
                let first_open = ResponseStreamFrame {
                    request_id,
                    status: frame.status,
                    flags: frame.flags & !FLAG_ARROW_SHM_REF,
                    headers_raw: frame.headers_raw,
                    body: Bytes::new(),
                };
                let vasr_continuation = ResponseStreamFrame {
                    request_id,
                    status: frame.status,
                    flags: (frame.flags & !FLAG_HEADERS_SENT) | FLAG_STREAMING | FLAG_ARROW_SHM_REF,
                    headers_raw: Bytes::new(),
                    body: frame.body,
                };
                let delivery = dispatcher.deliver_stream_frame(first_open).await;
                if delivery == StreamDelivery::Accepted {
                    if let Some(shm) = dispatcher.shm_dispatcher() {
                        let registry = shm.stream_registry().clone();
                        if let Some((sender, cancelled)) = registry.stream_handles(request_id) {
                            let (tx, rx) = mpsc::unbounded_channel();
                            if let Err(err) = tx.send(vasr_continuation) {
                                cleanup_dropped_vasr_frame(&err.0);
                            }
                            let handle = spawn_shm_stream_pump(
                                request_id,
                                false,
                                registry,
                                sender,
                                cancelled,
                                shutdown.clone(),
                                rx,
                            );
                            self.streams
                                .insert(request_id, Some(StreamPump { tx, handle }));
                        } else {
                            cleanup_dropped_vasr_frame(&vasr_continuation);
                            let _ = registry.close_stream_on_disconnect(request_id);
                        }
                    } else {
                        cleanup_dropped_vasr_frame(&vasr_continuation);
                        self.streams.insert(request_id, None);
                    }
                } else {
                    cleanup_dropped_vasr_frame(&vasr_continuation);
                }
                return;
            }
            let first_had_body = !frame.body.is_empty();
            let delivery = dispatcher.deliver_stream_frame(frame).await;
            if !terminal && delivery == StreamDelivery::Accepted {
                if let Some(shm) = dispatcher.shm_dispatcher() {
                    let registry = shm.stream_registry().clone();
                    if let Some((sender, cancelled)) = registry.stream_handles(request_id) {
                        let (tx, rx) = mpsc::unbounded_channel();
                        let handle = spawn_shm_stream_pump(
                            request_id,
                            first_had_body,
                            registry,
                            sender,
                            cancelled,
                            shutdown.clone(),
                            rx,
                        );
                        self.streams
                            .insert(request_id, Some(StreamPump { tx, handle }));
                    } else {
                        let _ = registry.close_stream_on_disconnect(request_id);
                    }
                } else {
                    self.streams.insert(request_id, None);
                }
            }
            return;
        }

        let request_id = frame.request_id;
        let terminal_or_error = frame.is_terminal() || frame.is_error();
        let Some(slot) = self.streams.get_mut(&request_id) else {
            cleanup_dropped_vasr_frame(&frame);
            return;
        };

        if let Some(pump) = slot {
            if let Err(err) = pump.tx.send(frame) {
                cleanup_dropped_vasr_frame(&err.0);
                self.streams.remove(&request_id);
            } else if terminal_or_error && let Some(Some(pump)) = self.streams.remove(&request_id) {
                drop(pump.tx);
                self.finishing.push(pump.handle);
            }
            return;
        }

        if frame.is_error() {
            cleanup_dropped_vasr_frame(&frame);
            self.streams.remove(&request_id);
            let _ = dispatcher.deliver_stream_frame(frame).await;
            return;
        }

        let (tx, mut rx) = mpsc::unbounded_channel();
        let task_dispatcher = Arc::clone(dispatcher);
        let task_shutdown = shutdown.clone();
        let handle = tokio::spawn(async move {
            let mut next = Some(frame);
            loop {
                let current = match next.take() {
                    Some(frame) => frame,
                    None => tokio::select! {
                        biased;
                        _ = task_shutdown.cancelled() => break,
                        maybe_frame = rx.recv() => {
                            let Some(frame) = maybe_frame else { break };
                            frame
                        }
                    },
                };
                if task_shutdown.is_cancelled() {
                    cleanup_dropped_vasr_frame(&current);
                    break;
                }
                let closed = tokio::select! {
                    biased;
                    _ = task_shutdown.cancelled() => true,
                    delivery = task_dispatcher.deliver_stream_frame(current) => {
                        delivery == StreamDelivery::Closed
                    }
                };
                if closed {
                    break;
                }
            }
            rx.close();
            while let Ok(dropped) = rx.try_recv() {
                cleanup_dropped_vasr_frame(&dropped);
            }
        });

        if terminal_or_error {
            self.streams.remove(&request_id);
            drop(tx);
            self.finishing.push(handle);
        } else {
            *slot = Some(StreamPump { tx, handle });
        }
    }

    async fn shutdown(&mut self) {
        for (_, entry) in self.streams.drain() {
            if let Some(pump) = entry {
                drop(pump.tx);
                let _ = pump.handle.await;
            }
        }
        for handle in self.finishing.drain(..) {
            let _ = handle.await;
        }
    }
}

/// Internal loop for a single worker's response ring.
async fn run_worker_reader(
    worker_id: usize,
    worker: Arc<RingPair>,
    dispatcher: Arc<Dispatcher>,
    shutdown: CancellationToken,
    ready: Option<Arc<Notify>>,
) {
    #[cfg(unix)]
    {
        let fd = worker.response_notifier.as_raw_fd();
        // SAFETY: `worker: Arc<RingPair>` owns `response_notifier` and outlives the `AsyncFd`
        // passed to `run_worker_reader_async` (parameters drop in reverse order, so `async_fd`
        // drops before `worker`), keeping `fd` open across reactor registration.
        match unsafe { AsyncFd::register(NotifierFd { fd }) } {
            Ok(async_fd) => {
                run_worker_reader_async(worker_id, worker, dispatcher, shutdown, async_fd, ready)
                    .await;
            }
            Err(e) => {
                error!(worker_id, error = %e, "failed to register response notifier with Tokio; falling back to polling");
                run_worker_reader_polling(worker_id, worker, dispatcher, shutdown, ready).await;
            }
        }
    }

    #[cfg(windows)]
    {
        run_worker_reader_windows(worker_id, worker, dispatcher, shutdown, ready).await;
    }

    #[cfg(not(any(unix, windows)))]
    {
        run_worker_reader_polling(worker_id, worker, dispatcher, shutdown, ready).await;
    }
}

/// Linux/Unix: Optimized loop using AsyncFd with Dekker `consumer_sleeping` and cancellation select.
#[cfg(unix)]
async fn run_worker_reader_async(
    worker_id: usize,
    worker: Arc<RingPair>,
    dispatcher: Arc<Dispatcher>,
    shutdown: CancellationToken,
    async_fd: AsyncFd<NotifierFd>,
    mut ready: Option<Arc<Notify>>,
) {
    let mut streams = StreamPumpTable::default();
    let mut publications = PubSubAssembler::default();
    let mut scratch = DrainScratch::default();
    let mut empty_sleep_retries = 0u32;

    loop {
        let mut drained_any = false;
        while drain_worker(
            &worker,
            &dispatcher,
            &shutdown,
            &mut streams,
            &mut publications,
            &mut scratch,
        )
        .await
        {
            drained_any = true;
        }

        if drained_any {
            empty_sleep_retries = 0;
            if shutdown.is_cancelled() {
                break;
            }
            tokio::task::yield_now().await;
            if drain_worker(
                &worker,
                &dispatcher,
                &shutdown,
                &mut streams,
                &mut publications,
                &mut scratch,
            )
            .await
            {
                if shutdown.is_cancelled() {
                    break;
                }
                continue;
            }
        }

        if !worker.prepare_response_sleep() {
            if shutdown.is_cancelled() {
                break;
            }
            if !drained_any {
                empty_sleep_retries = empty_sleep_retries.saturating_add(1);
                if empty_sleep_retries >= EMPTY_SLEEP_RETRY_YIELD_THRESHOLD {
                    tokio::task::yield_now().await;
                }
            }
            continue;
        }
        empty_sleep_retries = 0;

        if let Some(signal) = ready.take() {
            signal.notify_one();
        }

        tokio::select! {
            biased;
            _ = shutdown.cancelled() => {
                worker.cancel_response_sleep();
                break;
            }
            res = async_fd.readable() => {
                worker.cancel_response_sleep();
                match res {
                    Ok(mut guard) => {
                        let _ = guard.try_io(|inner| {
                            let mut buf = [0u8; 8];
                            loop {
                                // SAFETY: `inner.get_ref().as_raw_fd()` is the open notifier FD
                                // owned by `worker`, and `buf` is a stack `[u8; 8]` writable for
                                // `buf.len()` (8 bytes, matching an eventfd counter or pipe drain).
                                let rc = unsafe {
                                    libc::read(
                                        inner.get_ref().as_raw_fd(),
                                        buf.as_mut_ptr().cast::<libc::c_void>(),
                                        buf.len(),
                                    )
                                };
                                if rc < 0 {
                                    return Err(std::io::Error::last_os_error());
                                }
                                if rc == 0 {
                                    return Ok(());
                                }
                            }
                        });
                    }
                    Err(e) => {
                        error!(worker_id, error = %e, "AsyncFd readable error; stopping worker reader");
                        break;
                    }
                }
            }
        }
    }

    if let Some(signal) = ready.take() {
        signal.notify_one();
    }

    // Final drain after shutdown
    while drain_worker(
        &worker,
        &dispatcher,
        &shutdown,
        &mut streams,
        &mut publications,
        &mut scratch,
    )
    .await
    {}
    streams.shutdown().await;
    if let Some(shm) = dispatcher.shm_dispatcher() {
        shm.sweep_worker(worker_id as u32);
    }
}

/// Windows: Event-driven loop using a single dedicated waiter thread per worker reader
/// signaling a `Notify` with Dekker `consumer_sleeping` and cancellation wakeup.
#[cfg(windows)]
async fn run_worker_reader_windows(
    worker_id: usize,
    worker: Arc<RingPair>,
    dispatcher: Arc<Dispatcher>,
    shutdown: CancellationToken,
    mut ready: Option<Arc<Notify>>,
) {
    use std::sync::atomic::{AtomicBool, Ordering};

    let notify = Arc::new(Notify::new());
    let stop = Arc::new(AtomicBool::new(false));
    let thread_worker = Arc::clone(&worker);
    let thread_notify = Arc::clone(&notify);
    let thread_stop = Arc::clone(&stop);
    let waiter = match std::thread::Builder::new()
        .name(format!("vtb-resp-wait-{worker_id}"))
        .spawn(move || {
            while !thread_stop.load(Ordering::Acquire) {
                match thread_worker.response_notifier.wait(50) {
                    Ok(true) => thread_notify.notify_one(),
                    Ok(false) => {}
                    Err(e) => {
                        error!(worker_id, error = %e, "Windows response notifier wait error; stopping worker reader");
                        thread_stop.store(true, Ordering::Release);
                        thread_notify.notify_one();
                        break;
                    }
                }
            }
        }) {
        Ok(handle) => handle,
        Err(e) => {
            error!(worker_id, error = %e, "failed to spawn Windows response notifier waiter thread");
            if let Some(signal) = ready.take() {
                signal.notify_one();
            }
            if let Some(shm) = dispatcher.shm_dispatcher() {
                shm.sweep_worker(worker_id as u32);
            }
            return;
        }
    };

    let mut streams = StreamPumpTable::default();
    let mut publications = PubSubAssembler::default();
    let mut scratch = DrainScratch::default();
    let mut empty_sleep_retries = 0u32;

    loop {
        let mut drained_any = false;
        while drain_worker(
            &worker,
            &dispatcher,
            &shutdown,
            &mut streams,
            &mut publications,
            &mut scratch,
        )
        .await
        {
            drained_any = true;
        }

        if drained_any {
            empty_sleep_retries = 0;
            if shutdown.is_cancelled() {
                break;
            }
            tokio::task::yield_now().await;
            if drain_worker(
                &worker,
                &dispatcher,
                &shutdown,
                &mut streams,
                &mut publications,
                &mut scratch,
            )
            .await
            {
                if shutdown.is_cancelled() {
                    break;
                }
                continue;
            }
        }

        let notified = notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();

        if !worker.prepare_response_sleep() {
            if shutdown.is_cancelled() {
                break;
            }
            if !drained_any {
                empty_sleep_retries = empty_sleep_retries.saturating_add(1);
                if empty_sleep_retries >= EMPTY_SLEEP_RETRY_YIELD_THRESHOLD {
                    tokio::task::yield_now().await;
                }
            }
            continue;
        }
        empty_sleep_retries = 0;

        if let Some(signal) = ready.take() {
            signal.notify_one();
        }

        if shutdown.is_cancelled() || stop.load(Ordering::Acquire) {
            worker.cancel_response_sleep();
            break;
        }

        tokio::select! {
            biased;
            _ = shutdown.cancelled() => {
                worker.cancel_response_sleep();
                break;
            }
            _ = &mut notified => {
                worker.cancel_response_sleep();
                if stop.load(Ordering::Acquire) {
                    break;
                }
            }
        }
    }

    stop.store(true, Ordering::Release);
    let _ = worker.response_notifier.notify();
    let _ = waiter.join();

    if let Some(signal) = ready.take() {
        signal.notify_one();
    }

    while drain_worker(
        &worker,
        &dispatcher,
        &shutdown,
        &mut streams,
        &mut publications,
        &mut scratch,
    )
    .await
    {}
    streams.shutdown().await;
    if let Some(shm) = dispatcher.shm_dispatcher() {
        shm.sweep_worker(worker_id as u32);
    }
}

/// Fallback: Periodic polling of the response rings with cancellation select.
#[cfg(not(windows))]
async fn run_worker_reader_polling(
    worker_id: usize,
    worker: Arc<RingPair>,
    dispatcher: Arc<Dispatcher>,
    shutdown: CancellationToken,
    mut ready: Option<Arc<Notify>>,
) {
    use std::time::Duration;
    let poll_interval = Duration::from_micros(100);
    let mut streams = StreamPumpTable::default();
    let mut publications = PubSubAssembler::default();
    let mut scratch = DrainScratch::default();

    if let Some(signal) = ready.take() {
        signal.notify_one();
    }

    loop {
        tokio::select! {
            biased;
            _ = shutdown.cancelled() => break,
            _ = tokio::time::sleep(poll_interval) => {
                while drain_worker(&worker, &dispatcher, &shutdown, &mut streams, &mut publications, &mut scratch).await {}
            }
        }
    }

    while drain_worker(
        &worker,
        &dispatcher,
        &shutdown,
        &mut streams,
        &mut publications,
        &mut scratch,
    )
    .await
    {}
    streams.shutdown().await;
    if let Some(shm) = dispatcher.shm_dispatcher() {
        shm.sweep_worker(worker_id as u32);
    }
}

/// Drain unary completions, reassemble pub/sub publications, and route stream frames through
/// per-stream bounded pumps.
pub(super) async fn drain_worker(
    worker: &Arc<RingPair>,
    dispatcher: &Arc<Dispatcher>,
    shutdown: &CancellationToken,
    streams: &mut StreamPumpTable,
    publications: &mut PubSubAssembler,
    scratch: &mut DrainScratch,
) -> bool {
    scratch.completions.clear();
    scratch.stream_frames.clear();
    scratch.messages.clear();
    let mut publication_chunks = false;
    match worker.drain_frames_with(1024, |frame| {
        if frame.flags & FLAG_STREAMING != 0 && frame.correlation_id == PUBSUB_STREAM_ID {
            publication_chunks = true;
            if let Some(message) = publications.push(frame.flags, frame.body) {
                scratch.messages.push(message);
            }
            return;
        }
        if frame.flags & FLAG_STREAMING != 0 {
            // Copy streaming frames independently so a slow consumer cannot pin the unary slab.
            scratch.stream_frames.push(ResponseStreamFrame {
                request_id: frame.correlation_id,
                status: frame.status,
                flags: frame.flags,
                headers_raw: Bytes::copy_from_slice(frame.headers_raw),
                body: Bytes::copy_from_slice(frame.body),
            });
        } else if frame.flags & FLAG_ARROW_SHM_REF != 0 {
            let response = match open_arrow_shm_ref(frame.body) {
                Ok(OpenedArrowShmRef::Empty) => {
                    let headers = copy_into_slab(&mut scratch.slab, frame.headers_raw);
                    PendingResponse::unary(frame.status, headers, Bytes::new())
                }
                Ok(OpenedArrowShmRef::Mapped {
                    region,
                    start,
                    end,
                    unlink_on_drop,
                }) => {
                    let headers = copy_into_slab(&mut scratch.slab, frame.headers_raw);
                    PendingResponse::from_shm_region(
                        frame.status,
                        headers,
                        region,
                        start,
                        end,
                        unlink_on_drop,
                    )
                }
                Err(err) => {
                    warn!(
                        request_id = frame.correlation_id,
                        error = %err,
                        "rejecting invalid FLAG_ARROW_SHM_REF unary frame"
                    );
                    error_500_pending()
                }
            };
            scratch.completions.push((frame.correlation_id, response));
        } else {
            let headers = copy_into_slab(&mut scratch.slab, frame.headers_raw);
            let body = copy_into_slab(&mut scratch.slab, frame.body);
            scratch.completions.push((
                frame.correlation_id,
                PendingResponse::unary(frame.status, headers, body),
            ));
        }
    }) {
        Ok(_) => {}
        Err(error) => warn!(error = %error, "error reading response ring"),
    }
    if !scratch.messages.is_empty() {
        deliver_publications(dispatcher, &mut scratch.messages);
    }
    let had_completions = !scratch.completions.is_empty();
    let had_stream_frames = !scratch.stream_frames.is_empty();
    let any_received = had_completions || publication_chunks || had_stream_frames;
    if scratch.completions.len() == 1 {
        if let Some((id, response)) = scratch.completions.pop() {
            dispatcher.complete(id, response);
        }
    } else if had_completions {
        dispatcher.complete_many(&mut scratch.completions);
    }
    if shutdown.is_cancelled() {
        for frame in scratch.stream_frames.drain(..) {
            cleanup_dropped_vasr_frame(&frame);
        }
        return (had_completions || publication_chunks) && !had_stream_frames;
    }
    if had_stream_frames {
        streams.prune_finished();
        for frame in scratch.stream_frames.drain(..) {
            streams.dispatch(frame, dispatcher, shutdown).await;
        }
    }
    any_received
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn copy_into_slab_bypasses_large_payloads_without_growing_slab() {
        let mut slab = BytesMut::with_capacity(DRAIN_SLAB_DEFAULT_CAPACITY);
        let small = copy_into_slab(&mut slab, b"ok");
        assert_eq!(small.as_ref(), b"ok");
        let remaining = slab.capacity();
        assert_eq!(remaining, DRAIN_SLAB_DEFAULT_CAPACITY - 2);

        let large_src = vec![b'z'; DRAIN_SLAB_DEFAULT_CAPACITY];
        let large = copy_into_slab(&mut slab, &large_src);
        assert_eq!(large.len(), DRAIN_SLAB_DEFAULT_CAPACITY);
        assert_eq!(slab.capacity(), remaining);
        assert!(large.try_into_mut().is_ok());

        let mut assembler = PubSubAssembler::default();
        let msg = assembler.push(FLAG_FINAL, b"tiny").expect("final message");
        assert_eq!(msg.try_into_mut().unwrap().capacity(), 4);
    }
}
