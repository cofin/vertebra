//! Request batcher: aggregates incoming HTTP requests into batches.
//!
//! A batch is drained (pushed to the dispatcher) opportunistically without linger,
//! bounded by `BatchLimit { max: usize }`.

use std::sync::Arc;

use tokio::sync::{mpsc, oneshot};
use tracing::{debug, trace};

pub use crate::body::PendingResponse;
use crate::dispatcher::{Dispatcher, ShmDispatchScratch};

/// Configurable upper bound on requests per batch.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BatchLimit {
    pub max: usize,
}

impl BatchLimit {
    #[inline]
    pub const fn new(max: usize) -> Self {
        Self { max }
    }

    #[inline]
    pub const fn batch_size(&self) -> usize {
        self.max
    }
}

impl Default for BatchLimit {
    fn default() -> Self {
        Self { max: 64 }
    }
}

impl From<usize> for BatchLimit {
    fn from(max: usize) -> Self {
        Self { max }
    }
}

/// Compact representation of HTTP method and version tags.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RequestTags {
    pub method_tag: u8,
    pub http_version_tag: u8,
}

impl RequestTags {
    #[inline]
    pub const fn new(method_tag: u8, http_version_tag: u8) -> Self {
        Self {
            method_tag,
            http_version_tag,
        }
    }

    #[inline]
    pub fn from_parts(method: &hyper::Method, version: hyper::Version) -> Self {
        Self {
            method_tag: method_tag(method),
            http_version_tag: http_version_tag(version),
        }
    }
}

/// Encodes an HTTP method as a single byte tag for compact storage.
#[inline]
pub fn method_tag(method: &hyper::Method) -> u8 {
    vertebra_core::transport::method_tag_from_str(method.as_str())
}

/// Encodes an HTTP version as a single byte tag matching `TransportNode::http_version()`.
#[inline]
pub fn http_version_tag(version: hyper::Version) -> u8 {
    match version {
        hyper::Version::HTTP_10 => 0,
        hyper::Version::HTTP_11 => 1,
        hyper::Version::HTTP_2 => 2,
        hyper::Version::HTTP_3 => 3,
        _ => 1,
    }
}

/// A request pending dispatch to a worker.
pub struct PendingRequest {
    pub handler_id: u64,
    pub method_tag: u8,
    pub http_version_tag: u8,
    pub flags: u32,
    pub path_and_query: http::uri::PathAndQuery,
    pub headers_mp: bytes::Bytes,
    pub body: bytes::Bytes,
    /// Router-matched path parameters ([`vertebra_core::transport::encode_path_params`] format).
    pub path_params: bytes::Bytes,
    /// Connected client socket address when known (`None` for synthetic/internal operations).
    pub peer_addr: Option<std::net::SocketAddr>,
    /// Custom HTTP method bytes when `method_tag == METHOD_TAG_CUSTOM` (empty for standard methods `0..=8`).
    pub custom_method: bytes::Bytes,
    pub reply: oneshot::Sender<PendingResponse>,
}

impl PendingRequest {
    #[inline]
    pub fn path(&self) -> &str {
        self.path_and_query.path()
    }

    #[inline]
    pub fn query(&self) -> Option<&str> {
        self.path_and_query.query()
    }
}

/// A batch of requests ready to be pushed to the dispatcher.
pub struct Batch {
    pub requests: Vec<PendingRequest>,
}

/// The request batcher task.
///
/// Spawn one of these per worker thread or CPU. It receives `PendingRequest`
/// values over a channel and drains opportunistically without linger.
pub struct RequestBatcher {
    rx: mpsc::Receiver<PendingRequest>,
    dispatcher: Arc<Dispatcher>,
    limit: BatchLimit,
    shard_idx: Option<usize>,
}

impl RequestBatcher {
    /// Create a new batcher and return the sender half of the channel.
    pub fn new(
        dispatcher: Arc<Dispatcher>,
        limit: BatchLimit,
        channel_capacity: usize,
    ) -> (Self, mpsc::Sender<PendingRequest>) {
        Self::with_shard(dispatcher, limit, channel_capacity, None)
    }

    /// Create a new batcher bound to an optional shard index and return the sender half.
    pub fn with_shard(
        dispatcher: Arc<Dispatcher>,
        limit: BatchLimit,
        channel_capacity: usize,
        shard_idx: Option<usize>,
    ) -> (Self, mpsc::Sender<PendingRequest>) {
        let (tx, rx) = mpsc::channel(channel_capacity);
        (
            Self {
                rx,
                dispatcher,
                limit,
                shard_idx,
            },
            tx,
        )
    }

    /// Spawn a pool of batchers and return their senders.
    pub fn spawn_pool(
        dispatcher: Arc<Dispatcher>,
        limit: BatchLimit,
        shard_count: usize,
        channel_capacity: usize,
    ) -> Vec<mpsc::Sender<PendingRequest>> {
        let mut senders = Vec::with_capacity(shard_count);
        for shard_idx in 0..shard_count {
            let (collector, tx) = Self::with_shard(
                Arc::clone(&dispatcher),
                limit,
                channel_capacity,
                Some(shard_idx),
            );
            tokio::spawn(collector.run());
            senders.push(tx);
        }
        senders
    }

    /// Run the batcher loop until the channel is closed.
    pub async fn run(mut self) {
        let max_size = self.limit.max.max(1);
        let mut pending: Vec<PendingRequest> = Vec::with_capacity(max_size);
        let mut draining: Vec<PendingRequest> = Vec::with_capacity(max_size);
        let mut shm_scratch = ShmDispatchScratch::default();

        while let Some(req) = self.rx.recv().await {
            pending.push(req);

            let mut disconnected = false;
            while pending.len() < max_size {
                match self.rx.try_recv() {
                    Ok(r) => pending.push(r),
                    Err(mpsc::error::TryRecvError::Empty) => break,
                    Err(mpsc::error::TryRecvError::Disconnected) => {
                        disconnected = true;
                        break;
                    }
                }
            }

            if !disconnected
                && pending.len() < max_size
                && (!self.rx.is_empty() || self.rx.capacity() < self.rx.max_capacity())
            {
                tokio::task::yield_now().await;
                while pending.len() < max_size {
                    match self.rx.try_recv() {
                        Ok(r) => pending.push(r),
                        Err(_) => break,
                    }
                }
            }

            trace!(depth = pending.len(), "queued request(s)");
            std::mem::swap(&mut pending, &mut draining);
            self.drain(&mut draining, &mut shm_scratch);
        }

        if !pending.is_empty() {
            std::mem::swap(&mut pending, &mut draining);
            self.drain(&mut draining, &mut shm_scratch);
        }
        debug!("RequestBatcher shutting down");
    }

    #[inline]
    fn drain(&mut self, draining: &mut Vec<PendingRequest>, shm_scratch: &mut ShmDispatchScratch) {
        let count = draining.len();
        debug!(count, "draining batch");
        self.dispatcher.dispatch_requests_from_shard_with_scratch(
            self.shard_idx,
            draining,
            shm_scratch,
        );
        draining.clear();
    }
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::pin::pin;
    use std::task::{Context, Poll, Waker};

    use bytes::Bytes;
    use http::uri::PathAndQuery;
    use vertebra_core::transport::BatchSnapshot;
    use vertebra_core::transport::ring_pair::{RingPair, RingPairConfig};

    use super::*;
    use crate::dispatcher::DEFAULT_STREAM_QUEUE_DEPTH;

    fn make_pending(path: &'static str) -> (PendingRequest, oneshot::Receiver<PendingResponse>) {
        let (tx, rx) = oneshot::channel();
        (
            PendingRequest {
                handler_id: 1,
                method_tag: 0,
                http_version_tag: 1,
                flags: 0,
                path_and_query: PathAndQuery::from_static(path),
                headers_mp: Bytes::new(),
                body: Bytes::from_static(b"payload"),
                path_params: Bytes::new(),
                peer_addr: None,
                custom_method: Bytes::new(),
                reply: tx,
            },
            rx,
        )
    }

    #[tokio::test]
    async fn drains_immediately_without_yield_when_channel_empty_and_in_flight_nonzero() {
        let rp = Arc::new(RingPair::create(RingPairConfig::default()).expect("ring pair"));
        let dispatcher = Arc::new(Dispatcher::new_shm(
            vec![Arc::clone(&rp)],
            64,
            DEFAULT_STREAM_QUEUE_DEPTH,
        ));
        let (batcher, tx) = RequestBatcher::new(Arc::clone(&dispatcher), BatchLimit::new(8), 16);
        let mut run_fut = pin!(batcher.run());
        let mut cx = Context::from_waker(Waker::noop());

        let (r1, _rx1) = make_pending("/first");
        tx.try_send(r1).expect("send first");
        assert!(matches!(run_fut.as_mut().poll(&mut cx), Poll::Pending));
        assert_eq!(dispatcher.in_flight(), 1);
        let snap1 =
            BatchSnapshot::from_mpmc_slot(rp.request_ring.try_recv_view().expect("batch 1"))
                .expect("snap 1");
        assert_eq!(snap1.len(), 1);
        assert_eq!(snap1.path(0), "/first");

        let (r2, _rx2) = make_pending("/second");
        tx.try_send(r2).expect("send second");
        assert!(matches!(run_fut.as_mut().poll(&mut cx), Poll::Pending));
        assert_eq!(
            dispatcher.in_flight(),
            2,
            "second request must drain in a single poll without yielding even while in_flight > 0"
        );
        let snap2 =
            BatchSnapshot::from_mpmc_slot(rp.request_ring.try_recv_view().expect("batch 2"))
                .expect("snap 2");
        assert_eq!(snap2.len(), 1);
        assert_eq!(snap2.path(0), "/second");

        drop(tx);
        assert!(matches!(run_fut.as_mut().poll(&mut cx), Poll::Ready(())));
    }

    #[tokio::test]
    async fn coalesces_buffered_requests_up_to_batch_limit_and_flushes_on_close() {
        let (dispatcher, mut batch_rx) = Dispatcher::new_direct(16);
        let (batcher, tx) = RequestBatcher::new(Arc::new(dispatcher), BatchLimit::new(4), 16);

        let mut reply_rxs = Vec::with_capacity(6);
        for _ in 0..6 {
            let (req, rx) = make_pending("/coalesce");
            tx.try_send(req).expect("buffer request");
            reply_rxs.push(rx);
        }
        drop(tx);

        let handle = tokio::spawn(batcher.run());
        let first = batch_rx.recv().await.expect("first batch");
        let second = batch_rx.recv().await.expect("second batch");
        assert_eq!(first.requests.len(), 4);
        assert_eq!(second.requests.len(), 2);
        handle.await.expect("batcher exited cleanly");
        assert!(batch_rx.recv().await.is_none());
    }

    #[tokio::test]
    async fn yields_once_when_permit_reserved_in_channel_and_coalesces_on_next_poll() {
        let (dispatcher, mut batch_rx) = Dispatcher::new_direct(16);
        let (batcher, tx) = RequestBatcher::new(Arc::new(dispatcher), BatchLimit::new(8), 16);
        let mut run_fut = pin!(batcher.run());
        let mut cx = Context::from_waker(Waker::noop());

        let (r1, _rx1) = make_pending("/first");
        tx.try_send(r1).expect("send first");
        // Reserve a channel permit without committing the value yet: `try_recv()` sees `Empty`
        // while `rx.capacity() < rx.max_capacity()`, deterministically exercising the yield branch.
        let permit = tx.try_reserve().expect("reserve second slot");

        assert!(matches!(run_fut.as_mut().poll(&mut cx), Poll::Pending));
        assert!(
            batch_rx.try_recv().is_err(),
            "batcher must yield before draining while a reserved channel permit is uncommitted"
        );

        let (r2, _rx2) = make_pending("/reserved");
        permit.send(r2);
        let (r3, _rx3) = make_pending("/third");
        tx.try_send(r3).expect("send third");

        assert!(matches!(run_fut.as_mut().poll(&mut cx), Poll::Pending));
        let coalesced = batch_rx
            .try_recv()
            .expect("coalesced batch must drain on the post-yield poll");
        let paths: Vec<&str> = coalesced
            .requests
            .iter()
            .map(|req| req.path_and_query.as_str())
            .collect();
        assert_eq!(paths, vec!["/first", "/reserved", "/third"]);
        assert!(batch_rx.try_recv().is_err());

        drop(tx);
        assert!(matches!(run_fut.as_mut().poll(&mut cx), Poll::Ready(())));
    }
}
