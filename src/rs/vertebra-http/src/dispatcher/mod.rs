//! Dispatcher: routes filled batches to workers.
//!
//! Three dispatch backends:
//! - **Direct** (`direct.rs`): batch sent via `tokio::sync::mpsc`, responses
//!   via oneshot on each `PendingRequest`.
//! - **Bridge** (`bridge.rs`): zero-copy `InProcessRequest` batches submitted
//!   to `BatchBridge` with 8-shard O(1) `InFlightRequests` correlation and
//!   direct `ResponseSink` completion.
//! - **Shm** (`shm.rs`): whole batches serialized directly into per-worker MPMC
//!   rings with warm-worker affinity and sharded O(1) `InFlightRequests`.

mod bridge;
pub mod correlation;
mod direct;
mod shm;
pub mod shm_reader;
pub mod streams;
#[cfg(test)]
mod tests;
pub mod types;

pub use self::bridge::BridgeCorrelation;
pub use self::correlation::{CorrelationId, InFlightRequests};
pub(crate) use self::shm::ShmDispatchScratch;
pub use self::shm::{ShmDispatcher, ShmTargetError};
pub use self::streams::{
    DEFAULT_STREAM_QUEUE_DEPTH, ResponseStreamRegistry, StreamCloseSink, StreamCreditSink,
};

use std::sync::Arc;

use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;
use tracing::debug;

use crate::backpressure::{BackpressureConfig, BackpressureController};
use crate::batcher::{Batch, PendingRequest};
use crate::body::PendingResponse;

/// Active dispatch backend variant.
pub enum DispatchBackend {
    Direct(mpsc::Sender<Batch>),
    Bridge(Arc<BridgeCorrelation>),
    Shm(Arc<ShmDispatcher>),
}

/// Manages in-flight request tracking and dispatches batches to workers.
pub struct Dispatcher {
    backend: DispatchBackend,
    backpressure: Option<Arc<BackpressureController>>,
}

impl Dispatcher {
    /// Create a new dispatcher in bridge mode with a configured per-stream frame queue depth.
    pub fn new(stream_queue_depth: usize) -> Self {
        let corr = Arc::new(BridgeCorrelation::with_capacity_and_queue_depth(
            bridge::DEFAULT_BRIDGE_MAX_INFLIGHT,
            stream_queue_depth,
        ));
        if let Some(bridge) = vertebra_core::bridge::BatchBridge::get() {
            corr.ensure_sink_registered(bridge);
        }
        Self {
            backend: DispatchBackend::Bridge(corr),
            backpressure: None,
        }
    }

    /// Create a new dispatcher in direct mode.
    pub fn new_direct(channel_capacity: usize) -> (Self, mpsc::Receiver<Batch>) {
        let (tx, rx) = mpsc::channel(channel_capacity);
        let dispatcher = Self {
            backend: DispatchBackend::Direct(tx),
            backpressure: None,
        };
        (dispatcher, rx)
    }

    /// Create a new dispatcher in SharedMemory mode with a configured per-stream frame queue depth.
    pub fn new_shm(
        ring_pairs: Vec<Arc<vertebra_core::transport::ring_pair::RingPair>>,
        max_inflight: usize,
        stream_queue_depth: usize,
    ) -> Self {
        let shm = ShmDispatcher::new(ring_pairs, max_inflight, stream_queue_depth);
        Self {
            backend: DispatchBackend::Shm(shm),
            backpressure: None,
        }
    }

    /// Create a dispatcher from an existing `Arc<ShmDispatcher>`.
    pub fn from_shm(shm: Arc<ShmDispatcher>) -> Self {
        Self {
            backend: DispatchBackend::Shm(shm),
            backpressure: None,
        }
    }

    /// Spawn a background correlation timeout sweeper when running in `Bridge` mode.
    pub fn spawn_bridge_sweeper(
        &self,
        shutdown: CancellationToken,
    ) -> Option<tokio::task::JoinHandle<()>> {
        match &self.backend {
            DispatchBackend::Bridge(corr) => Some(corr.spawn_sweeper(shutdown)),
            _ => None,
        }
    }

    /// Access the backend variant.
    pub fn backend(&self) -> &DispatchBackend {
        &self.backend
    }

    /// Attach a backpressure controller.
    #[must_use]
    pub fn with_backpressure(mut self, config: BackpressureConfig) -> Self {
        self.backpressure = Some(Arc::new(BackpressureController::new(config)));
        self
    }

    /// Access the backpressure controller, if attached.
    pub fn backpressure(&self) -> Option<&Arc<BackpressureController>> {
        self.backpressure.as_ref()
    }

    /// Route SSE hub control frames to `hub` on the active backend.
    ///
    /// Returns `false` for the `Direct` backend or when a hub is already bound.
    pub fn bind_sse_hub(&self, hub: Arc<crate::sse::SseHub>) -> bool {
        match &self.backend {
            DispatchBackend::Direct(_) => false,
            DispatchBackend::Bridge(bridge) => bridge.stream_registry().bind_hub(hub),
            DispatchBackend::Shm(shm) => shm.bind_sse_hub(hub),
        }
    }

    /// Get the SHM dispatcher (for response reader access).
    pub fn shm_dispatcher(&self) -> Option<&Arc<ShmDispatcher>> {
        match &self.backend {
            DispatchBackend::Shm(shm) => Some(shm),
            _ => None,
        }
    }

    /// Return the configured per-stream staging queue depth for the active backend.
    pub fn stream_queue_depth(&self) -> usize {
        match &self.backend {
            DispatchBackend::Direct(_) => DEFAULT_STREAM_QUEUE_DEPTH,
            DispatchBackend::Bridge(bridge) => bridge.stream_registry().capacity(),
            DispatchBackend::Shm(shm) => shm.stream_queue_depth(),
        }
    }

    /// Return the total number of in-flight requests currently tracked by the dispatcher.
    #[inline]
    pub fn in_flight(&self) -> usize {
        match &self.backend {
            DispatchBackend::Direct(_) => 0,
            DispatchBackend::Bridge(bridge) => bridge.in_flight(),
            DispatchBackend::Shm(shm) => shm.in_flight(),
        }
    }

    /// Dispatch requests in-place without a batcher shard or caller-owned SHM scratch buffer.
    ///
    /// Kept as the single thin entry point for one-shot callers (such as `Direct` fallback
    /// paths in `asgi_ws`, `realtime`, and `response`) that do not own a persistent
    /// `ShmDispatchScratch` across batches.
    #[inline]
    pub fn dispatch_requests(&self, requests: &mut Vec<PendingRequest>) -> usize {
        let mut scratch = ShmDispatchScratch::default();
        self.dispatch_requests_from_shard_with_scratch(None, requests, &mut scratch)
    }

    /// Dispatch requests from a specific batcher shard using reusable SHM scratch buffers.
    #[inline]
    pub(crate) fn dispatch_requests_from_shard_with_scratch(
        &self,
        batcher_shard: Option<usize>,
        requests: &mut Vec<PendingRequest>,
        scratch: &mut ShmDispatchScratch,
    ) -> usize {
        match &self.backend {
            DispatchBackend::Direct(tx) => direct::dispatch_direct_vec(tx, requests),
            DispatchBackend::Bridge(bridge) => {
                bridge::dispatch_bridge_vec(bridge, batcher_shard, requests)
            }
            DispatchBackend::Shm(shm) => {
                shm.dispatch_shm_vec_from_shard_with_scratch(batcher_shard, requests, scratch)
            }
        }
    }

    /// Complete a request with a response (bridge or SHM mode), sending outside the shard lock.
    pub fn complete(&self, correlation_id: u64, response: PendingResponse) {
        match &self.backend {
            DispatchBackend::Shm(shm) => {
                if !shm.complete_one(correlation_id, response) {
                    debug!(
                        id = correlation_id,
                        "no pending SHM request for correlation ID"
                    );
                }
            }
            DispatchBackend::Bridge(bridge) => {
                if !bridge.complete(correlation_id, response) {
                    debug!(id = correlation_id, "no pending request for correlation ID");
                }
            }
            DispatchBackend::Direct(_) => {}
        }
    }

    /// Complete multiple requests with grouped per-shard locks, draining `responses`
    /// while preserving its allocation and sending outside locks.
    pub fn complete_many(&self, responses: &mut Vec<(u64, PendingResponse)>) {
        match &self.backend {
            DispatchBackend::Shm(shm) => {
                shm.complete_many(responses);
            }
            DispatchBackend::Bridge(bridge) => {
                bridge.complete_many(responses);
            }
            DispatchBackend::Direct(_) => {
                responses.clear();
            }
        }
    }

    /// Forward a stream frame through the SHM response registry.
    pub async fn deliver_stream_frame(
        &self,
        frame: vertebra_core::bridge::ResponseStreamFrame,
    ) -> vertebra_core::bridge::StreamDelivery {
        match &self.backend {
            DispatchBackend::Shm(shm) => shm.deliver_stream_frame(frame).await,
            _ => {
                debug!(
                    id = frame.request_id,
                    "stream frame received on non-SHM dispatcher"
                );
                vertebra_core::bridge::StreamDelivery::Closed
            }
        }
    }
}
