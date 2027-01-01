//! Shared-memory dispatcher: serializes whole batches directly into per-worker
//! MPMC rings with warm-worker affinity, Dekker sleep notifications, and sharded
//! O(1) correlation releasing shard locks before `oneshot::send`.

use std::collections::VecDeque;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, PoisonError, RwLock, Weak};
use std::time::Duration;

use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};

use vertebra_core::buffer::CacheLine;
use vertebra_core::transport::ring_pair::RingPair;
use vertebra_core::transport::{
    MAX_CUSTOM_METHOD_LEN, METHOD_TAG_CUSTOM, ShmBatchWriter, TransportNode,
};

use super::streams::ResponseStreamRegistry;
use super::types::{
    TransportRequestView, WorkerState, batch_snapshot_serialized_size, request_slab_size,
    service_unavailable_response, worker_ring_has_capacity,
};
use crate::body::PendingResponse;
#[cfg(test)]
use crate::dispatcher::correlation::CorrelationId;
use crate::dispatcher::correlation::{
    CORRELATION_SHARD_MASK, CORRELATION_SHARDS, CorrelationTable, InFlightRequests,
};
use vertebra_core::bridge::{ResponseStreamFrame, StreamDelivery};

/// Closed-stream notices kept for retry while a worker's closed-stream ring is full.
///
/// Past this bound the oldest notice is dropped. A worker drains its ring only while a
/// producer polls for close, so a full ring means no live producer is waiting on the
/// oldest ids.
pub(crate) const CLOSED_STREAM_PENDING_LIMIT: usize = 4096;

type ClosedStreamBacklog = Arc<Mutex<VecDeque<(u32, u64)>>>;
type StreamCreditBacklog = Arc<Mutex<VecDeque<(u32, u64, u64)>>>;

#[inline]
fn push_bounded<T>(backlog: &mut VecDeque<T>, item: T) {
    if backlog.len() >= CLOSED_STREAM_PENDING_LIMIT {
        backlog.pop_front();
    }
    backlog.push_back(item);
}

fn push_closed_stream(
    rings: &[Arc<RingPair>],
    backlog: &mut VecDeque<(u32, u64)>,
    worker: u32,
    request_id: u64,
) {
    let Some(ring_pair) = rings.get(worker as usize) else {
        return;
    };
    if !ring_pair.push_closed_stream(request_id) {
        push_bounded(backlog, (worker, request_id));
    }
}

fn push_stream_credit(
    rings: &[Arc<RingPair>],
    backlog: &mut VecDeque<(u32, u64, u64)>,
    worker: u32,
    request_id: u64,
    credits: u64,
) {
    if credits == 0 {
        return;
    }
    let Some(ring_pair) = rings.get(worker as usize) else {
        return;
    };
    if !ring_pair.push_stream_credit(request_id, credits) {
        push_bounded(backlog, (worker, request_id, credits));
    }
}

const BATCH_HEADER_SIZE: usize = 16;

fn serialize_single_request_into(
    out: &mut [u8],
    flags: u32,
    mut node: TransportNode,
    components: &[&[u8]],
) -> usize {
    let slab_len: usize = components.iter().map(|c| c.len()).sum();

    let mut offset = 0;
    out[offset..offset + 4].copy_from_slice(&flags.to_le_bytes());
    offset += 4;
    out[offset..offset + 4].copy_from_slice(&1u32.to_le_bytes());
    offset += 4;
    out[offset..offset + 4].copy_from_slice(&(slab_len as u32).to_le_bytes());
    offset += 4;
    out[offset..offset + 4].fill(0);
    offset += 4;
    debug_assert_eq!(offset, BATCH_HEADER_SIZE);

    let mut slab_offset = 0usize;
    node.path_offset = slab_offset as u32;
    slab_offset += node.path_len as usize;
    if node.query_len > 0 {
        node.query_offset = slab_offset as u32;
        slab_offset += node.query_len as usize;
    }
    node.headers_offset = slab_offset as u32;
    slab_offset += node.headers_len as usize;
    node.body_offset = slab_offset as u32;

    let node_size = std::mem::size_of::<TransportNode>();
    // SAFETY: `TransportNode` is `#[repr(C)]`, `Copy`, and contains only primitive integers.
    let node_bytes = unsafe {
        std::slice::from_raw_parts((&node as *const TransportNode).cast::<u8>(), node_size)
    };
    out[offset..offset + node_size].copy_from_slice(node_bytes);
    offset += node_size;

    for comp in components {
        out[offset..offset + comp.len()].copy_from_slice(comp);
        offset += comp.len();
    }
    offset
}

/// Failure reason when dispatching a targeted single request to a specific SHM worker.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ShmTargetError {
    /// `worker_id` is out of range (`worker_id >= worker_count`).
    NotFound,
    /// Target worker is currently marked unhealthy.
    Unhealthy,
    /// Target worker request ring has no available entry.
    RingFull,
    /// All correlation shards are at capacity.
    CorrelationFull,
    /// Serialized request exceeds ring payload capacity or failed ring transmission.
    SendFailed,
}

struct StagedShmRequest {
    node: TransportNode,
    flags: u32,
    slab_bytes: usize,
    path_and_query: http::uri::PathAndQuery,
    headers_mp: bytes::Bytes,
    body: bytes::Bytes,
    path_params: bytes::Bytes,
    peer_addr_raw: [u8; vertebra_core::transport::PEER_ADDR_V6_LEN],
    custom_method: bytes::Bytes,
}

/// Reusable per-batcher scratch storage for `ShmDispatcher` to avoid per-batch heap allocations.
#[derive(Default)]
pub(crate) struct ShmDispatchScratch {
    staged: Vec<StagedShmRequest>,
    nodes: Vec<TransportNode>,
    components: Vec<&'static [u8]>,
    rejected_replies: Vec<oneshot::Sender<PendingResponse>>,
}

impl ShmDispatchScratch {
    #[inline]
    fn reclaim_writer(
        nodes_slot: &mut Vec<TransportNode>,
        components_slot: &mut Vec<&'static [u8]>,
        writer: ShmBatchWriter<'_>,
    ) {
        let ShmBatchWriter {
            mut nodes,
            components,
            ..
        } = writer;
        nodes.clear();
        *nodes_slot = nodes;
        *components_slot = recycle_slice_vec(components);
    }
}

/// Reclaim the heap allocation of an empty `Vec<&'a [u8]>` as `Vec<&'b [u8]>`,
/// preserving its pointer and capacity without reallocating.
#[inline]
fn recycle_slice_vec<'a, 'b>(mut v: Vec<&'a [u8]>) -> Vec<&'b [u8]> {
    v.clear();
    let mut v = std::mem::ManuallyDrop::new(v);
    let ptr: *mut &'b [u8] = v.as_mut_ptr().cast();
    let cap = v.capacity();
    // SAFETY: `v.clear()` guarantees `len == 0` so no `&'a [u8]` elements remain
    // initialized; `&'a [u8]` and `&'b [u8]` have identical size and alignment;
    // and `ManuallyDrop` transfers backing buffer ownership (including the
    // dangling aligned pointer when `cap == 0`) without double-free.
    unsafe { Vec::from_raw_parts(ptr, 0, cap) }
}

/// Receiver of worker pub/sub publications as `(topic, payload, idempotency_key)`.
pub type PubSubMessageSink = Arc<dyn Fn(&str, bytes::Bytes, Option<&str>) + Send + Sync>;

/// SharedMemory dispatcher with whole-batch routing, warm-worker affinity, and sharded O(1) correlation.
pub struct ShmDispatcher {
    workers: Vec<WorkerState>,
    last_worker: CacheLine<AtomicUsize>,
    next_worker: CacheLine<AtomicUsize>,
    table: CorrelationTable,
    streams: ResponseStreamRegistry,
    closed_backlog: ClosedStreamBacklog,
    credit_backlog: StreamCreditBacklog,
    lease_table: Mutex<Option<Arc<vertebra_core::broker::ShmLeaseTable>>>,
    pubsub_sink: RwLock<Option<PubSubMessageSink>>,
}

impl ShmDispatcher {
    /// Create a new SHM dispatcher with a configured per-stream frame queue depth.
    pub fn new(
        ring_pairs: Vec<Arc<RingPair>>,
        max_inflight: usize,
        stream_queue_depth: usize,
    ) -> Arc<Self> {
        let queue_depth = stream_queue_depth.max(1);
        for rp in &ring_pairs {
            rp.set_stream_queue_depth(queue_depth);
        }
        let workers: Vec<WorkerState> = ring_pairs
            .into_iter()
            .map(|rp| WorkerState {
                ring_pair: rp,
                healthy: std::sync::atomic::AtomicBool::new(true),
                in_flight: vertebra_core::buffer::CacheLine(AtomicUsize::new(0)),
            })
            .collect();

        let streams = ResponseStreamRegistry::with_capacity(queue_depth);
        let closed_backlog: ClosedStreamBacklog = Arc::new(Mutex::new(VecDeque::new()));
        let credit_backlog: StreamCreditBacklog = Arc::new(Mutex::new(VecDeque::new()));
        let rings: Vec<Arc<RingPair>> = workers
            .iter()
            .map(|worker| Arc::clone(&worker.ring_pair))
            .collect();
        let close_rings = Arc::new(rings);
        let close_rings_cb = Arc::clone(&close_rings);
        let backlog = Arc::clone(&closed_backlog);
        streams.set_close_sink(Arc::new(move |worker, request_id| {
            if let Ok(mut backlog) = backlog.lock() {
                push_closed_stream(&close_rings_cb, &mut backlog, worker, request_id);
            }
        }));
        let credit_rings_cb = Arc::clone(&close_rings);
        let c_backlog = Arc::clone(&credit_backlog);
        streams.set_credit_sink(Arc::new(move |worker, request_id, credits| {
            if let Ok(mut backlog) = c_backlog.lock() {
                push_stream_credit(&credit_rings_cb, &mut backlog, worker, request_id, credits);
            }
        }));

        let shard_capacity = if max_inflight == 0 {
            0
        } else {
            max_inflight.div_ceil(CORRELATION_SHARDS)
        };

        Arc::new(Self {
            workers,
            last_worker: CacheLine::new(AtomicUsize::new(0)),
            next_worker: CacheLine::new(AtomicUsize::new(1)),
            table: CorrelationTable::new(shard_capacity),
            streams,
            closed_backlog,
            credit_backlog,
            lease_table: Mutex::new(None),
            pubsub_sink: RwLock::new(None),
        })
    }

    /// Update the dispatch health status of `worker_id`.
    ///
    /// Unhealthy workers are skipped by least-loaded worker selection until
    /// their replacement process finishes respawning.
    pub fn set_worker_healthy(&self, worker_id: usize, healthy: bool) {
        if let Some(worker) = self.workers.get(worker_id) {
            worker.healthy.store(healthy, Ordering::Release);
        }
    }

    /// Return whether `worker_id` is currently marked healthy for dispatch.
    pub fn is_worker_healthy(&self, worker_id: usize) -> bool {
        self.workers
            .get(worker_id)
            .is_some_and(|w| w.healthy.load(Ordering::Acquire))
    }

    /// Return the total number of configured SHM workers.
    #[inline]
    pub fn worker_count(&self) -> usize {
        self.workers.len()
    }

    /// Return the request ring slot payload capacity in bytes for `worker_id`.
    #[inline]
    pub fn worker_request_payload_capacity(&self, worker_id: usize) -> Option<usize> {
        self.workers
            .get(worker_id)
            .map(|w| w.ring_pair.request_ring.payload_capacity())
    }

    /// Return the IDs of all SHM workers currently marked healthy, in ascending order.
    pub fn healthy_worker_ids(&self) -> Vec<usize> {
        (0..self.workers.len())
            .filter(|&id| self.is_worker_healthy(id))
            .collect()
    }

    /// Dispatch a single request directly to a specific SHM worker without mutating
    /// warm-worker affinity (`last_worker` / `next_worker`).
    pub fn dispatch_to_worker(
        &self,
        worker_id: usize,
        req: crate::batcher::PendingRequest,
    ) -> Result<u64, ShmTargetError> {
        use vertebra_core::protocol::flags;

        let Some(worker) = self.workers.get(worker_id) else {
            return Err(ShmTargetError::NotFound);
        };
        if !worker.healthy.load(Ordering::Acquire) {
            return Err(ShmTargetError::Unhealthy);
        }
        if !worker.ring_pair.request_ring.has_capacity() {
            return Err(ShmTargetError::RingFull);
        }

        let crate::batcher::PendingRequest {
            handler_id,
            method_tag,
            http_version_tag,
            flags: req_flags,
            path_and_query,
            headers_mp,
            body,
            path_params,
            peer_addr,
            custom_method,
            reply,
        } = req;

        let (peer_addr_raw, peer_addr_len) = vertebra_core::transport::encode_peer_addr(peer_addr);
        let custom_method_len = if method_tag == METHOD_TAG_CUSTOM {
            custom_method.len().min(MAX_CUSTOM_METHOD_LEN)
        } else {
            0
        };
        let path_str = path_and_query.path();
        let query_str = path_and_query.query();
        let req_slab_bytes = request_slab_size(&TransportRequestView {
            path: path_str,
            query: query_str,
            headers_mp: &headers_mp,
            body: &body,
            path_params: &path_params,
            peer_addr_len: peer_addr_len as usize,
            custom_method_len,
        });
        let max_payload = worker.ring_pair.request_ring.payload_capacity();
        if batch_snapshot_serialized_size(1, req_slab_bytes) > max_payload {
            return Err(ShmTargetError::SendFailed);
        }

        let is_fnf = (req_flags & flags::FIRE_AND_FORGET) != 0;
        let correlation_id = if is_fnf {
            0
        } else {
            self.register_pending(worker_id, reply)
                .ok_or(ShmTargetError::CorrelationFull)?
        };

        let node = TransportNode {
            method_tag,
            http_version_tag,
            request_flags: vertebra_core::transport::node_request_flags(req_flags),
            peer_addr_len,
            path_params_len: path_params.len() as u32,
            handler_id,
            correlation_id,
            path_offset: 0,
            path_len: path_str.len() as u32,
            query_offset: 0,
            query_len: query_str.map_or(0, |q| q.len() as u32),
            headers_offset: 0,
            headers_len: headers_mp.len() as u32,
            body_offset: 0,
            body_len: body.len() as u32,
            custom_method_len: custom_method_len as u8,
            _reserved: [0; 7],
        };

        let mut components: [&[u8]; 7] = [&[]; 7];
        let mut component_count = 0usize;
        components[component_count] = path_str.as_bytes();
        component_count += 1;
        if let Some(q) = query_str {
            components[component_count] = q.as_bytes();
            component_count += 1;
        }
        components[component_count] = headers_mp.as_ref();
        component_count += 1;
        components[component_count] = body.as_ref();
        component_count += 1;
        if !path_params.is_empty() {
            components[component_count] = path_params.as_ref();
            component_count += 1;
        }
        if peer_addr_len > 0 {
            components[component_count] = &peer_addr_raw[..peer_addr_len as usize];
            component_count += 1;
        }
        if custom_method_len > 0 {
            components[component_count] = &custom_method[..custom_method_len];
            component_count += 1;
        }

        match worker
            .ring_pair
            .request_ring
            .try_send_with(req_flags, |slot| {
                serialize_single_request_into(slot, req_flags, node, &components[..component_count])
            }) {
            Ok(()) => {
                let _ = worker.ring_pair.notify_request_if_sleeping();
                Ok(correlation_id)
            }
            Err(_) => {
                if !is_fnf {
                    let _ = self.cancel_correlation(correlation_id);
                }
                Err(ShmTargetError::RingFull)
            }
        }
    }

    /// Cancel a pending correlation ID without sending a response on its reply channel.
    ///
    /// Returns `true` if the correlation entry was present and removed, or `false` if it
    /// had already been completed or cancelled.
    #[inline]
    pub fn cancel_correlation(&self, correlation_id: u64) -> bool {
        if let Some(worker_id) = self.table.cancel_correlation(correlation_id) {
            self.decrement_worker_active(worker_id as usize, 1);
            true
        } else {
            false
        }
    }

    #[inline]
    fn decrement_worker_active(&self, worker_idx: usize, count: usize) {
        if count == 0 {
            return;
        }
        if let Some(worker) = self.workers.get(worker_idx) {
            let prev = worker.in_flight.0.fetch_sub(count, Ordering::Release);
            debug_assert!(
                prev >= count,
                "worker {worker_idx} in_flight underflow: prev={prev}, count={count}"
            );
        }
    }

    /// Return the current number of in-flight requests assigned to `worker_id`.
    #[inline]
    pub fn worker_in_flight(&self, worker_id: usize) -> usize {
        self.workers
            .get(worker_id)
            .map_or(0, |w| w.in_flight.0.load(Ordering::Acquire))
    }

    /// Return the total number of in-flight requests across all SHM workers.
    #[inline]
    pub fn in_flight(&self) -> usize {
        self.table.in_flight(Ordering::Relaxed)
    }

    /// Register the receiver of publications that workers send on `PUBSUB_STREAM_ID`.
    pub fn set_pubsub_sink(&self, sink: PubSubMessageSink) {
        *self
            .pubsub_sink
            .write()
            .unwrap_or_else(PoisonError::into_inner) = Some(sink);
    }

    /// Return the registered publication receiver, if any.
    pub(crate) fn pubsub_sink(&self) -> Option<PubSubMessageSink> {
        self.pubsub_sink
            .read()
            .unwrap_or_else(PoisonError::into_inner)
            .clone()
    }

    /// Attach a shared-memory lease table for dead-worker lease reclamation.
    pub fn set_lease_table(&self, lease_table: Arc<vertebra_core::broker::ShmLeaseTable>) {
        *self
            .lease_table
            .lock()
            .unwrap_or_else(PoisonError::into_inner) = Some(lease_table);
    }

    /// Builder-style attachment of a shared-memory lease table.
    pub fn with_lease_table(
        self: Arc<Self>,
        lease_table: Arc<vertebra_core::broker::ShmLeaseTable>,
    ) -> Arc<Self> {
        self.set_lease_table(lease_table);
        self
    }

    /// Reclaim active connection leases held by an exited worker PID.
    pub fn reclaim_worker_leases(&self, worker_pid: u32) -> u32 {
        if let Some(ref table) = *self
            .lease_table
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
        {
            table.reclaim_worker(worker_pid)
        } else {
            0
        }
    }

    /// Spawn periodic correlation sweeper task holding a Weak reference.
    pub fn spawn_sweeper(
        self: &Arc<Self>,
        shutdown: CancellationToken,
    ) -> tokio::task::JoinHandle<()> {
        let weak: Weak<Self> = Arc::downgrade(self);
        tokio::spawn(async move {
            info!("SHM correlation sweep task started");
            let mut interval = tokio::time::interval(Duration::from_secs(1));
            let timeout = Duration::from_secs(30);
            loop {
                tokio::select! {
                    biased;
                    _ = shutdown.cancelled() => {
                        debug!("SHM correlation sweep task cancelled");
                        break;
                    }
                    _ = interval.tick() => {
                        if let Some(this) = weak.upgrade() {
                            this.sweep_expired(timeout);
                        } else {
                            debug!("SHM dispatcher dropped, exiting sweep task");
                            break;
                        }
                    }
                }
            }
        })
    }

    #[inline]
    fn select_worker(&self, batcher_shard: Option<usize>, prev_active: usize) -> Option<usize> {
        let worker_count = self.workers.len();
        if worker_count == 0 {
            return None;
        }
        if worker_count == 1 {
            return worker_ring_has_capacity(&self.workers[0]).then_some(0);
        }

        if let Some(shard) = batcher_shard {
            if prev_active == 0 {
                let last = self.last_worker.load(Ordering::Relaxed) % worker_count;
                if worker_ring_has_capacity(&self.workers[last]) {
                    return Some(last);
                }
            }

            let home = shard % worker_count;
            let home_worker = &self.workers[home];
            if worker_ring_has_capacity(home_worker)
                && home_worker.in_flight.0.load(Ordering::Relaxed) <= 64
            {
                return Some(home);
            }

            return (0..worker_count)
                .map(|attempt| (home + attempt) % worker_count)
                .filter(|&idx| worker_ring_has_capacity(&self.workers[idx]))
                .min_by_key(|&idx| self.workers[idx].in_flight.0.load(Ordering::Relaxed));
        }

        let preferred_worker = if prev_active == 0 {
            self.last_worker.load(Ordering::Relaxed) % worker_count
        } else {
            self.next_worker.fetch_add(1, Ordering::Relaxed) % worker_count
        };

        (0..worker_count)
            .map(|attempt| (preferred_worker + attempt) % worker_count)
            .find(|&idx| worker_ring_has_capacity(&self.workers[idx]))
    }

    /// Dispatch requests from an optional batcher shard using caller-owned reusable scratch buffers.
    pub(crate) fn dispatch_shm_vec_from_shard_with_scratch(
        &self,
        batcher_shard: Option<usize>,
        requests: &mut Vec<crate::batcher::PendingRequest>,
        scratch: &mut ShmDispatchScratch,
    ) -> usize {
        use vertebra_core::protocol::flags;

        if requests.is_empty() {
            return 0;
        }

        let worker_count = self.workers.len();
        if worker_count == 0 {
            for req in requests.drain(..) {
                if (req.flags & flags::FIRE_AND_FORGET) == 0 {
                    let _ = req.reply.send(service_unavailable_response());
                }
            }
            error!("no SHM workers configured, dropping batch");
            return 0;
        }

        let prev_active = self.table.in_flight(Ordering::Relaxed);
        let worker_idx = self.select_worker(batcher_shard, prev_active);

        let Some(worker_idx) = worker_idx else {
            warn!("all worker rings full, responding with 503");
            for req in requests.drain(..) {
                if (req.flags & flags::FIRE_AND_FORGET) == 0 {
                    let _ = req.reply.send(service_unavailable_response());
                }
            }
            return 0;
        };

        if batcher_shard.is_none() && prev_active == 0 {
            self.next_worker
                .store(worker_idx.wrapping_add(1), Ordering::Relaxed);
        }
        self.last_worker.store(worker_idx, Ordering::Relaxed);

        let max_payload = self.workers[worker_idx]
            .ring_pair
            .request_ring
            .payload_capacity();

        let batch_len = requests.len();
        scratch.staged.clear();
        scratch.staged.reserve(batch_len);
        scratch.rejected_replies.clear();
        let mut allocated_non_fnf = 0usize;

        let mut shard_idx = if batcher_shard.is_some() {
            worker_idx & CORRELATION_SHARD_MASK
        } else {
            self.table.next_batch.fetch_add(1, Ordering::Relaxed) & CORRELATION_SHARD_MASK
        };

        let now = std::time::Instant::now();
        {
            let mut shard_guard = self.table.shards[shard_idx]
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            for req in requests.drain(..) {
                let crate::batcher::PendingRequest {
                    handler_id,
                    method_tag,
                    http_version_tag,
                    flags: req_flags,
                    path_and_query,
                    headers_mp,
                    body,
                    path_params,
                    peer_addr,
                    custom_method,
                    reply,
                } = req;

                let (peer_addr_raw, peer_addr_len) =
                    vertebra_core::transport::encode_peer_addr(peer_addr);
                let custom_method_len = if method_tag == METHOD_TAG_CUSTOM {
                    custom_method.len().min(MAX_CUSTOM_METHOD_LEN)
                } else {
                    0
                };
                let path_str = path_and_query.path();
                let query_str = path_and_query.query();
                let req_slab_bytes = request_slab_size(&TransportRequestView {
                    path: path_str,
                    query: query_str,
                    headers_mp: &headers_mp,
                    body: &body,
                    path_params: &path_params,
                    peer_addr_len: peer_addr_len as usize,
                    custom_method_len,
                });

                let is_fnf = (req_flags & flags::FIRE_AND_FORGET) != 0;
                #[cfg(not(any(unix, windows)))]
                if batch_snapshot_serialized_size(1, req_slab_bytes) > max_payload {
                    if !is_fnf {
                        scratch.rejected_replies.push(reply);
                    }
                    continue;
                }

                let correlation_id = if is_fnf {
                    0
                } else {
                    let mut reply_opt = Some(reply);
                    if shard_guard.in_flight() >= shard_guard.capacity() {
                        if allocated_non_fnf > 0 {
                            self.table.add_active(allocated_non_fnf, Ordering::AcqRel);
                            self.workers[worker_idx]
                                .in_flight
                                .0
                                .fetch_add(allocated_non_fnf, Ordering::AcqRel);
                            allocated_non_fnf = 0;
                        }
                        drop(shard_guard);
                        let mut found = None;
                        for attempt in 1..CORRELATION_SHARDS {
                            let alt_idx = (shard_idx + attempt) & CORRELATION_SHARD_MASK;
                            let alt_guard = self.table.shards[alt_idx]
                                .lock()
                                .unwrap_or_else(PoisonError::into_inner);
                            if alt_guard.in_flight() < alt_guard.capacity() {
                                found = Some((alt_idx, alt_guard));
                                break;
                            }
                        }
                        if let Some((new_idx, new_guard)) = found {
                            shard_idx = new_idx;
                            shard_guard = new_guard;
                        } else {
                            shard_guard = self.table.shards[shard_idx]
                                .lock()
                                .unwrap_or_else(PoisonError::into_inner);
                            if let Some(tx) = reply_opt.take() {
                                scratch.rejected_replies.push(tx);
                            }
                            continue;
                        }
                    }
                    let cid = shard_guard
                        .insert_with_now(
                            shard_idx as u8,
                            reply_opt.take().unwrap(),
                            worker_idx as u32,
                            now,
                        )
                        .expect("correlation slot should be available after capacity check");
                    allocated_non_fnf += 1;
                    cid.raw()
                };

                let node = TransportNode {
                    method_tag,
                    http_version_tag,
                    request_flags: vertebra_core::transport::node_request_flags(req_flags),
                    peer_addr_len,
                    path_params_len: path_params.len() as u32,
                    handler_id,
                    correlation_id,
                    path_offset: 0,
                    path_len: path_str.len() as u32,
                    query_offset: 0,
                    query_len: query_str.map_or(0, |q| q.len() as u32),
                    headers_offset: 0,
                    headers_len: headers_mp.len() as u32,
                    body_offset: 0,
                    body_len: body.len() as u32,
                    custom_method_len: custom_method_len as u8,
                    _reserved: [0; 7],
                };
                scratch.staged.push(StagedShmRequest {
                    node,
                    flags: req_flags,
                    slab_bytes: req_slab_bytes,
                    path_and_query,
                    headers_mp,
                    body,
                    path_params,
                    peer_addr_raw,
                    custom_method,
                });
            }
            if allocated_non_fnf > 0 {
                self.table.add_active(allocated_non_fnf, Ordering::AcqRel);
                self.workers[worker_idx]
                    .in_flight
                    .0
                    .fetch_add(allocated_non_fnf, Ordering::AcqRel);
            }
        }

        if !scratch.rejected_replies.is_empty() {
            warn!(
                worker = worker_idx,
                rejected = scratch.rejected_replies.len(),
                "rejecting SHM requests exceeding slot or correlation capacity with 503"
            );
            for tx in scratch.rejected_replies.drain(..) {
                let _ = tx.send(service_unavailable_response());
            }
        }

        if scratch.staged.is_empty() {
            return 0;
        }

        let worker = &self.workers[worker_idx];
        let mut dispatched_count = 0usize;
        let mut start = 0usize;
        let staged_len = scratch.staged.len();
        while start < staged_len {
            let sub_flags = scratch.staged[start].flags;
            let mut end = start + 1;
            let mut sub_slab = scratch.staged[start].slab_bytes;

            while end < staged_len && scratch.staged[end].flags == sub_flags {
                let next_slab = sub_slab + scratch.staged[end].slab_bytes;
                if batch_snapshot_serialized_size((end - start) + 1, next_slab) > max_payload {
                    break;
                }
                sub_slab = next_slab;
                end += 1;
            }

            let slice = &scratch.staged[start..end];
            let mut nodes = std::mem::take(&mut scratch.nodes);
            nodes.clear();
            nodes.reserve(slice.len());
            let mut components = recycle_slice_vec(std::mem::take(&mut scratch.components));
            components.reserve(slice.len() * 4);
            for item in slice {
                nodes.push(item.node);
                components.push(item.path_and_query.path().as_bytes());
                if let Some(q) = item.path_and_query.query() {
                    components.push(q.as_bytes());
                }
                components.push(item.headers_mp.as_ref());
                components.push(item.body.as_ref());
                if !item.path_params.is_empty() {
                    components.push(item.path_params.as_ref());
                }
                if item.node.peer_addr_len > 0 {
                    components.push(&item.peer_addr_raw[..item.node.peer_addr_len as usize]);
                }
                if item.node.custom_method_len > 0 {
                    components.push(&item.custom_method[..item.node.custom_method_len as usize]);
                }
            }
            let mut writer = ShmBatchWriter {
                nodes,
                components,
                flags: sub_flags,
            };

            #[cfg(any(unix, windows))]
            if writer.serialized_size() > max_payload {
                match writer.write_overflow_envelope() {
                    Ok((overflow_name, envelope)) => {
                        match worker.ring_pair.request_ring.try_send_with(
                            sub_flags | flags::SHM_OVERFLOW,
                            |slot| {
                                slot[..envelope.len()].copy_from_slice(&envelope);
                                envelope.len()
                            },
                        ) {
                            Ok(()) => {
                                dispatched_count += slice.len();
                            }
                            Err(e) => {
                                let _ = vertebra_core::shm::shm_unlink_named(&overflow_name);
                                debug!(
                                    worker = worker_idx,
                                    error = %e,
                                    "request ring send failed during overflow sub-batch flush"
                                );
                                self.fail_staged_slice(slice);
                            }
                        }
                    }
                    Err(e) => {
                        error!(
                            worker = worker_idx,
                            error = %e,
                            "failed to allocate SHM overflow region for oversized request"
                        );
                        self.fail_staged_slice(slice);
                    }
                }
                ShmDispatchScratch::reclaim_writer(
                    &mut scratch.nodes,
                    &mut scratch.components,
                    writer,
                );
                start = end;
                continue;
            }

            match worker
                .ring_pair
                .request_ring
                .try_send_with(sub_flags, |slot| writer.serialize_into(slot))
            {
                Ok(()) => {
                    dispatched_count += slice.len();
                }
                Err(e) => {
                    debug!(
                        worker = worker_idx,
                        error = %e,
                        "request ring send failed during sub-batch flush"
                    );
                    self.fail_staged_slice(slice);
                }
            }
            ShmDispatchScratch::reclaim_writer(&mut scratch.nodes, &mut scratch.components, writer);
            start = end;
        }

        scratch.staged.clear();

        if dispatched_count > 0 {
            let _ = worker.ring_pair.notify_request_if_sleeping();
        }

        dispatched_count
    }

    /// Allocate a correlation slot targeting `worker_id` while updating active counters under the shard lock.
    #[doc(hidden)]
    pub fn register_pending(
        &self,
        worker_id: usize,
        reply: oneshot::Sender<PendingResponse>,
    ) -> Option<u64> {
        let worker = self.workers.get(worker_id)?;
        let start_shard = worker_id & CORRELATION_SHARD_MASK;
        let mut reply_opt = Some(reply);
        for attempt in 0..CORRELATION_SHARDS {
            let shard_idx = (start_shard + attempt) & CORRELATION_SHARD_MASK;
            let mut shard_guard = self.table.shards[shard_idx]
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if shard_guard.in_flight() < shard_guard.capacity() {
                let cid = shard_guard
                    .insert(shard_idx as u8, reply_opt.take().unwrap(), worker_id as u32)
                    .expect("correlation slot should be available after capacity check");
                self.table.add_active(1, Ordering::AcqRel);
                worker.in_flight.0.fetch_add(1, Ordering::AcqRel);
                return Some(cid.raw());
            }
        }
        None
    }

    /// Access a specific correlation shard.
    pub fn correlation_shard(&self, shard_idx: usize) -> &Mutex<InFlightRequests> {
        &self.table.shards[shard_idx]
    }

    /// Get the number of correlation shards.
    pub const fn shard_count(&self) -> usize {
        CORRELATION_SHARDS
    }

    /// Sweep for closed-receiver and expired entries across all shards in one pass,
    /// sending `504` responses outside shard locks.
    pub fn sweep_expired(&self, timeout: Duration) -> usize {
        self.streams.sweep_closed();
        let expired_count = self
            .table
            .sweep_closed_and_expired(timeout, |closed, expired| {
                if !closed.is_empty() {
                    let mut backlog = self
                        .closed_backlog
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner);
                    for (cid, worker_id) in closed {
                        self.decrement_worker_active(worker_id as usize, 1);
                        if let Some(state) = self.workers.get(worker_id as usize)
                            && !state.ring_pair.push_closed_stream(cid.raw())
                        {
                            push_bounded(&mut backlog, (worker_id, cid.raw()));
                        }
                    }
                }
                for (reply, worker_id) in expired {
                    self.decrement_worker_active(worker_id as usize, 1);
                    let _ = reply.send(PendingResponse {
                        status: 504,
                        headers_mp: bytes::Bytes::new(),
                        body: bytes::Bytes::from_static(b"Gateway Timeout"),
                        stream_rx: None,
                    });
                }
            });
        self.retry_closed_streams();
        self.retry_stream_credits();
        expired_count
    }

    /// Retry closed-stream notices that found their worker's ring full.
    fn retry_closed_streams(&self) {
        let Ok(mut backlog) = self.closed_backlog.lock() else {
            return;
        };
        backlog.retain(|&(worker, request_id)| {
            self.workers
                .get(worker as usize)
                .is_some_and(|state| !state.ring_pair.push_closed_stream(request_id))
        });
    }

    /// Count closed-stream notices waiting for room in a worker's ring.
    pub fn closed_stream_backlog(&self) -> usize {
        self.closed_backlog
            .lock()
            .map_or(0, |backlog| backlog.len())
    }

    /// Retry credit grants that found their worker's credit ring full.
    fn retry_stream_credits(&self) {
        let Ok(mut backlog) = self.credit_backlog.lock() else {
            return;
        };
        backlog.retain(|&(worker, request_id, credits)| {
            self.workers
                .get(worker as usize)
                .is_some_and(|state| !state.ring_pair.push_stream_credit(request_id, credits))
        });
    }

    /// Sweep for entries targeting a specific dead worker, sending `502` outside shard locks.
    pub fn sweep_worker(&self, worker_id: u32) -> usize {
        let mut total = 0;
        for shard in &self.table.shards {
            let targets = {
                let mut slab = shard.lock().unwrap_or_else(PoisonError::into_inner);
                slab.take_for_worker(worker_id)
            };
            if !targets.is_empty() {
                total += targets.len();
                self.table.sub_active(targets.len());
                self.decrement_worker_active(worker_id as usize, targets.len());
                for reply in targets {
                    let _ = reply.send(PendingResponse {
                        status: 502,
                        headers_mp: bytes::Bytes::new(),
                        body: bytes::Bytes::from_static(b"Bad Gateway"),
                        stream_rx: None,
                    });
                }
            }
        }
        total + self.streams.close_worker(worker_id)
    }

    /// Complete a single correlation ID, releasing the shard lock before `oneshot::send`.
    #[inline]
    pub fn complete_one(&self, correlation_id: u64, response: PendingResponse) -> bool {
        let has_stream = response.stream_rx.is_some();
        let completed = self
            .table
            .take_completed_with_hook(correlation_id, |worker_id| {
                if has_stream {
                    self.streams.set_worker(correlation_id, worker_id);
                }
            });
        if let Some((tx, worker_id)) = completed {
            self.decrement_worker_active(worker_id as usize, 1);
            let _ = tx.send(response);
            true
        } else {
            false
        }
    }

    #[inline]
    fn flush_completed_ready(
        &self,
        ready: &mut Vec<(oneshot::Sender<PendingResponse>, PendingResponse, u32)>,
    ) {
        if ready.is_empty() {
            return;
        }
        let mut batch_worker = u32::MAX;
        let mut batch_worker_count = 0usize;
        for (tx, response, worker_id) in ready.drain(..) {
            if worker_id == batch_worker {
                batch_worker_count += 1;
            } else {
                if batch_worker_count > 0 {
                    self.decrement_worker_active(batch_worker as usize, batch_worker_count);
                }
                batch_worker = worker_id;
                batch_worker_count = 1;
            }
            let _ = tx.send(response);
        }
        if batch_worker_count > 0 {
            self.decrement_worker_active(batch_worker as usize, batch_worker_count);
        }
    }

    /// Complete multiple requests with single-shard fast path or grouped per-shard locks,
    /// draining `responses` while preserving its allocation and sending outside locks.
    pub fn complete_many(&self, responses: &mut Vec<(u64, PendingResponse)>) {
        self.table.complete_many_inner(
            responses,
            |r| r.0,
            |r| r.1,
            |tx, resp, worker_id| {
                self.decrement_worker_active(worker_id as usize, 1);
                let _ = tx.send(resp);
            },
            |ready| {
                self.flush_completed_ready(ready);
            },
        );
    }

    /// Iterate over all ring pairs without allocating a `Vec`.
    pub fn iter_ring_pairs(&self) -> impl ExactSizeIterator<Item = &Arc<RingPair>> {
        self.workers.iter().map(|w| &w.ring_pair)
    }

    /// Borrow the ring pair for `worker_id`.
    pub fn ring_pair(&self, worker_id: usize) -> Option<&Arc<RingPair>> {
        self.workers.get(worker_id).map(|w| &w.ring_pair)
    }

    /// Get all ring pairs (for the response reader).
    #[deprecated(note = "use iter_ring_pairs() or ring_pair() to avoid allocating a Vec")]
    pub fn ring_pairs(&self) -> Vec<Arc<RingPair>> {
        self.iter_ring_pairs().map(Arc::clone).collect()
    }

    /// Deliver an ordered frame to a live streaming response.
    pub async fn deliver_stream_frame(&self, frame: ResponseStreamFrame) -> StreamDelivery {
        self.streams
            .deliver(frame, |id, response| self.complete_one(id, response))
            .await
    }

    pub fn active_streams(&self) -> usize {
        self.streams.active_streams()
    }

    /// Return the configured per-stream staging queue depth.
    pub fn stream_queue_depth(&self) -> usize {
        self.streams.capacity()
    }

    /// Access the underlying `ResponseStreamRegistry`.
    pub fn stream_registry(&self) -> &ResponseStreamRegistry {
        &self.streams
    }

    /// Immediately close `request_id` on client disconnect and notify its owning worker.
    pub fn close_stream_on_disconnect(&self, request_id: u64) -> bool {
        self.streams.close_stream_on_disconnect(request_id)
    }

    /// Route SSE hub control frames from worker response rings to `hub`.
    pub fn bind_sse_hub(&self, hub: Arc<crate::sse::SseHub>) -> bool {
        self.streams.bind_hub(hub)
    }

    fn fail_staged_slice(&self, slice: &[StagedShmRequest]) {
        use vertebra_core::protocol::flags;
        for item in slice {
            if (item.flags & flags::FIRE_AND_FORGET) == 0 {
                let _ = self.complete_one(item.node.correlation_id, service_unavailable_response());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::super::streams::DEFAULT_STREAM_QUEUE_DEPTH;
    use super::*;
    use bytes::Bytes;
    use http::uri::PathAndQuery;
    use vertebra_core::transport::BatchSnapshot;
    use vertebra_core::transport::ring_pair::{RingPair, RingPairConfig};

    fn make_pending(
        path: &'static str,
    ) -> (
        crate::batcher::PendingRequest,
        oneshot::Receiver<PendingResponse>,
    ) {
        let (tx, rx) = oneshot::channel();
        (
            crate::batcher::PendingRequest {
                handler_id: 1,
                method_tag: 0,
                http_version_tag: 1,
                flags: 0,
                path_and_query: PathAndQuery::from_static(path),
                headers_mp: Bytes::new(),
                body: Bytes::from_static(b"payload"),
                path_params: bytes::Bytes::new(),
                peer_addr: None,
                custom_method: Bytes::new(),
                reply: tx,
            },
            rx,
        )
    }

    #[test]
    fn recycle_slice_vec_preserves_pointer_and_capacity_across_lifetimes() {
        let empty: Vec<&'static [u8]> = recycle_slice_vec(Vec::new());
        assert_eq!(empty.len(), 0);
        assert_eq!(empty.capacity(), 0);

        let local_a = vec![b'a'; 16];
        let mut buf: Vec<&[u8]> = Vec::with_capacity(64);
        for _ in 0..64 {
            buf.push(local_a.as_slice());
        }
        let orig_ptr = buf.as_ptr() as usize;
        let orig_cap = buf.capacity();
        assert!(orig_cap >= 64);

        let stored: Vec<&'static [u8]> = recycle_slice_vec(buf);
        drop(local_a);
        assert_eq!(stored.len(), 0);
        assert_eq!(stored.capacity(), orig_cap);
        assert_eq!(stored.as_ptr() as usize, orig_ptr);

        let local_b = vec![b'b'; 8];
        let mut reused: Vec<&[u8]> = recycle_slice_vec(stored);
        assert_eq!(reused.len(), 0);
        assert_eq!(reused.capacity(), orig_cap);
        assert_eq!(reused.as_ptr() as usize, orig_ptr);
        reused.push(local_b.as_slice());
        assert_eq!(reused.len(), 1);
        assert_eq!(reused[0], local_b.as_slice());
        assert_eq!(reused.as_ptr() as usize, orig_ptr);
    }

    #[test]
    fn serialize_single_request_into_matches_batch_writer() {
        let path = b"/items/42";
        let query = b"a=1&b=2";
        let headers = b"\x04host\x04\x00test";
        let body = b"hello";
        let path_params = b"\x02id\x02\x0042";
        let peer_addr = b"\x04\x7f\x00\x00\x01\x1f\x90";
        let custom = b"PURGE";

        let make_node = |with_opts: bool| TransportNode {
            method_tag: if with_opts { METHOD_TAG_CUSTOM } else { 0 },
            http_version_tag: 1,
            request_flags: 3,
            peer_addr_len: if with_opts { peer_addr.len() as u8 } else { 0 },
            path_params_len: if with_opts {
                path_params.len() as u32
            } else {
                0
            },
            handler_id: 7,
            correlation_id: 99,
            path_offset: 0,
            path_len: path.len() as u32,
            query_offset: 0,
            query_len: if with_opts { query.len() as u32 } else { 0 },
            headers_offset: 0,
            headers_len: headers.len() as u32,
            body_offset: 0,
            body_len: body.len() as u32,
            custom_method_len: if with_opts { custom.len() as u8 } else { 0 },
            _reserved: [0; 7],
        };

        for with_opts in [false, true] {
            let node = make_node(with_opts);
            let comps: Vec<&[u8]> = if with_opts {
                vec![path, query, headers, body, path_params, peer_addr, custom]
            } else {
                vec![path, headers, body]
            };
            let mut writer = ShmBatchWriter {
                nodes: vec![node],
                components: comps.clone(),
                flags: 5,
            };
            let expected_len = writer.serialized_size();
            let mut expected = vec![0xaa; expected_len];
            let mut actual = vec![0xaa; expected_len];
            let w_len = writer.serialize_into(&mut expected);
            let a_len = serialize_single_request_into(&mut actual, 5, node, &comps);
            assert_eq!(a_len, w_len);
            assert_eq!(actual, expected);
        }
    }

    #[test]
    fn dispatch_with_scratch_reuses_buffers_and_completes_single_and_mixed_shards() {
        let rp = Arc::new(RingPair::create(RingPairConfig::default()).expect("ring pair"));
        let shm = ShmDispatcher::new(vec![Arc::clone(&rp)], 64, DEFAULT_STREAM_QUEUE_DEPTH);
        let mut scratch = ShmDispatchScratch::default();

        // Batch 1: single-shard dispatch + complete_many single-shard fast path.
        let (r1, mut rx1) = make_pending("/one");
        let (r2, mut rx2) = make_pending("/two?k=v");
        let mut batch = vec![r1, r2];
        assert_eq!(
            shm.dispatch_shm_vec_from_shard_with_scratch(Some(0), &mut batch, &mut scratch),
            2
        );
        assert!(scratch.staged.is_empty(), "staged cleared after dispatch");
        assert!(scratch.nodes.capacity() >= 2, "nodes capacity retained");
        assert!(
            scratch.components.capacity() >= 4,
            "components capacity retained"
        );

        let view1 = rp.request_ring.try_recv_view().expect("batch 1 view");
        let snap1 = BatchSnapshot::from_mpmc_slot(view1).expect("batch 1 snap");
        assert_eq!(snap1.len(), 2);
        let cid1 = snap1.node(0).correlation_id;
        let cid2 = snap1.node(1).correlation_id;
        assert_eq!(
            CorrelationId::from_raw(cid1).shard(),
            CorrelationId::from_raw(cid2).shard()
        );
        shm.complete_many(&mut vec![
            (
                cid1,
                PendingResponse {
                    status: 200,
                    headers_mp: Bytes::new(),
                    body: Bytes::from_static(b"r1"),
                    stream_rx: None,
                },
            ),
            (
                cid2,
                PendingResponse {
                    status: 201,
                    headers_mp: Bytes::new(),
                    body: Bytes::from_static(b"r2"),
                    stream_rx: None,
                },
            ),
        ]);
        assert_eq!(rx1.try_recv().unwrap().body.as_ref(), b"r1");
        assert_eq!(rx2.try_recv().unwrap().body.as_ref(), b"r2");
        assert_eq!(shm.in_flight(), 0);

        // Batch 2 & 3 on different shards to exercise mixed-shard complete_many fallback.
        let (r3, mut rx3) = make_pending("/three");
        let (r4, mut rx4) = make_pending("/four");
        let mut b2 = vec![r3];
        let mut b3 = vec![r4];
        assert_eq!(
            shm.dispatch_shm_vec_from_shard_with_scratch(None, &mut b2, &mut scratch),
            1
        );
        assert_eq!(
            shm.dispatch_shm_vec_from_shard_with_scratch(None, &mut b3, &mut scratch),
            1
        );
        let snap2 =
            BatchSnapshot::from_mpmc_slot(rp.request_ring.try_recv_view().unwrap()).unwrap();
        let snap3 =
            BatchSnapshot::from_mpmc_slot(rp.request_ring.try_recv_view().unwrap()).unwrap();
        let cid3 = snap2.node(0).correlation_id;
        let cid4 = snap3.node(0).correlation_id;
        assert_ne!(
            CorrelationId::from_raw(cid3).shard(),
            CorrelationId::from_raw(cid4).shard()
        );
        shm.complete_many(&mut vec![
            (
                cid3,
                PendingResponse {
                    status: 200,
                    headers_mp: Bytes::new(),
                    body: Bytes::from_static(b"r3"),
                    stream_rx: None,
                },
            ),
            (
                cid4,
                PendingResponse {
                    status: 200,
                    headers_mp: Bytes::new(),
                    body: Bytes::from_static(b"r4"),
                    stream_rx: None,
                },
            ),
        ]);
        assert_eq!(rx3.try_recv().unwrap().body.as_ref(), b"r3");
        assert_eq!(rx4.try_recv().unwrap().body.as_ref(), b"r4");
        assert_eq!(shm.in_flight(), 0);
        assert_eq!(shm.worker_in_flight(0), 0);
    }

    #[test]
    fn scratch_handles_mixed_flag_sub_batches_overflow_and_stale_single_shard_ids() {
        let rp = Arc::new(RingPair::create(RingPairConfig::default()).expect("ring pair"));
        let shm = ShmDispatcher::new(vec![Arc::clone(&rp)], 64, DEFAULT_STREAM_QUEUE_DEPTH);
        let mut scratch = ShmDispatchScratch::default();

        let (mut r_a, mut rx_a) = make_pending("/flag-a");
        r_a.flags = 0;
        let (mut r_b, mut rx_b) = make_pending("/flag-b");
        r_b.flags = 1;
        let mut batch = vec![r_a, r_b];
        assert_eq!(
            shm.dispatch_shm_vec_from_shard_with_scratch(Some(0), &mut batch, &mut scratch),
            2
        );
        let s1 = BatchSnapshot::from_mpmc_slot(rp.request_ring.try_recv_view().unwrap()).unwrap();
        let s2 = BatchSnapshot::from_mpmc_slot(rp.request_ring.try_recv_view().unwrap()).unwrap();
        assert_eq!(s1.flags(), 0);
        assert_eq!(s2.flags(), 1);
        let cid_a = s1.node(0).correlation_id;
        let cid_b = s2.node(0).correlation_id;
        let stale_same_shard =
            CorrelationId::encode(CorrelationId::from_raw(cid_a).shard() as u8, 0, 999).raw();
        shm.complete_many(&mut vec![
            (
                cid_a,
                PendingResponse {
                    status: 200,
                    headers_mp: Bytes::new(),
                    body: Bytes::from_static(b"a"),
                    stream_rx: None,
                },
            ),
            (
                stale_same_shard,
                PendingResponse {
                    status: 200,
                    headers_mp: Bytes::new(),
                    body: Bytes::from_static(b"stale"),
                    stream_rx: None,
                },
            ),
            (
                cid_b,
                PendingResponse {
                    status: 200,
                    headers_mp: Bytes::new(),
                    body: Bytes::from_static(b"b"),
                    stream_rx: None,
                },
            ),
        ]);
        assert_eq!(rx_a.try_recv().unwrap().body.as_ref(), b"a");
        assert_eq!(rx_b.try_recv().unwrap().body.as_ref(), b"b");
        assert_eq!(shm.in_flight(), 0);

        #[cfg(any(unix, windows))]
        {
            let big_body = Bytes::from(vec![b'z'; rp.request_ring.payload_capacity() + 2048]);
            let (mut r_big, mut rx_big) = make_pending("/overflow");
            r_big.body = big_body.clone();
            let mut overflow_batch = vec![r_big];
            assert_eq!(
                shm.dispatch_shm_vec_from_shard_with_scratch(
                    Some(0),
                    &mut overflow_batch,
                    &mut scratch
                ),
                1
            );
            assert!(scratch.nodes.capacity() >= 1);
            let view = rp.request_ring.try_recv_view().expect("overflow view");
            let snap = BatchSnapshot::from_mpmc_slot(view).expect("overflow snap");
            assert_eq!(snap.body(0), big_body.as_ref());
            assert!(shm.complete_one(
                snap.node(0).correlation_id,
                PendingResponse {
                    status: 200,
                    headers_mp: Bytes::new(),
                    body: Bytes::from_static(b"ok"),
                    stream_rx: None,
                },
            ));
            assert_eq!(rx_big.try_recv().unwrap().status, 200);
            assert_eq!(shm.in_flight(), 0);
        }
    }

    #[test]
    fn sweep_closed_pending_notifies_worker_ring_and_decrements_inflight_counts() {
        let rp = Arc::new(RingPair::create(RingPairConfig::default()).expect("ring pair"));
        let shm = ShmDispatcher::new(vec![Arc::clone(&rp)], 64, DEFAULT_STREAM_QUEUE_DEPTH);
        let mut scratch = ShmDispatchScratch::default();

        let (r_open, mut rx_open) = make_pending("/open");
        let (r_closed, rx_closed) = make_pending("/closed-before-first");
        let mut batch = vec![r_open, r_closed];
        assert_eq!(
            shm.dispatch_shm_vec_from_shard_with_scratch(Some(0), &mut batch, &mut scratch),
            2
        );
        assert_eq!(shm.in_flight(), 2);
        assert_eq!(shm.worker_in_flight(0), 2);

        let view = rp.request_ring.try_recv_view().expect("batch view");
        let snap = BatchSnapshot::from_mpmc_slot(view).expect("batch snap");
        let cid_open = snap.node(0).correlation_id;
        let cid_closed = snap.node(1).correlation_id;

        drop(rx_closed);
        assert_eq!(shm.sweep_expired(Duration::from_secs(60)), 0);

        assert_eq!(shm.in_flight(), 1);
        assert_eq!(shm.worker_in_flight(0), 1);
        let mut closed_ids = Vec::new();
        rp.drain_closed_streams(&mut closed_ids);
        assert_eq!(closed_ids, vec![cid_closed]);

        assert_eq!(shm.sweep_expired(Duration::from_secs(60)), 0);
        closed_ids.clear();
        rp.drain_closed_streams(&mut closed_ids);
        assert!(closed_ids.is_empty());
        assert_eq!(shm.in_flight(), 1);
        assert_eq!(shm.worker_in_flight(0), 1);

        assert!(shm.complete_one(
            cid_open,
            PendingResponse {
                status: 200,
                headers_mp: Bytes::new(),
                body: Bytes::from_static(b"alive"),
                stream_rx: None,
            },
        ));
        assert_eq!(rx_open.try_recv().unwrap().body.as_ref(), b"alive");
        assert_eq!(shm.in_flight(), 0);
        assert_eq!(shm.worker_in_flight(0), 0);
    }
}
