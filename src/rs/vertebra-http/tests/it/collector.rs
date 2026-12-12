#![allow(
    clippy::await_holding_lock,
    reason = "integration tests hold the global BatchBridge mutex across awaits to serialize singleton access"
)]
//! Unit tests for the batch collector.
//!
//! The collector drains through `dispatch_to_bridge()`, which uses the global
//! `BatchBridge` singleton. Because all tests in a binary share that global,
//! we serialize access with a static `Mutex` to prevent cross-test interference.

use std::sync::Arc;
use std::time::Duration;
use tokio::sync::oneshot;

use vertebra_core::bridge::BatchBridge;
use vertebra_http::{
    batcher::{BatchLimit, PendingRequest, RequestBatcher},
    body::PendingResponse,
    dispatcher::{DEFAULT_STREAM_QUEUE_DEPTH, Dispatcher},
};

/// Ensure the global bridge is initialized (idempotent across tests).
fn ensure_bridge() {
    let _ = BatchBridge::init(256, 1_048_576, 4, 1);
}

/// Drain any stale batches from the bridge.
fn drain_stale_batches() {
    if let Some(bridge) = BatchBridge::get() {
        while bridge.poll_batch(Duration::from_millis(1)).is_some() {}
    }
}

fn dummy_request(handler_id: u64) -> (PendingRequest, oneshot::Receiver<PendingResponse>) {
    let (tx, rx) = oneshot::channel();
    let req = PendingRequest {
        handler_id,
        method_tag: 0,
        http_version_tag: 1,
        flags: 0,
        path_and_query: http::uri::PathAndQuery::from_static("/hello"),
        headers_mp: bytes::Bytes::new(),
        body: bytes::Bytes::new(),
        path_params: bytes::Bytes::new(),
        peer_addr: None,
        custom_method: bytes::Bytes::new(),
        reply: tx,
    };
    (req, rx)
}

/// Collect all batches from the bridge until a timeout, returning the total
/// number of requests received.
fn collect_all_requests(timeout: Duration) -> usize {
    let bridge = BatchBridge::get().unwrap();
    let mut total = 0;
    let start = std::time::Instant::now();
    loop {
        let remaining = timeout.saturating_sub(start.elapsed());
        if remaining.is_zero() {
            break;
        }
        match bridge.poll_batch(remaining) {
            Some(batch) => total += batch.len(),
            None => break,
        }
    }
    total
}

#[tokio::test]
async fn test_drain_by_size() {
    let _guard = crate::lock_bridge();
    ensure_bridge();
    drain_stale_batches();

    let dispatcher = Dispatcher::new(DEFAULT_STREAM_QUEUE_DEPTH);
    let dispatcher = Arc::new(dispatcher);

    let limit = BatchLimit { max: 4 };
    let (collector, tx) = RequestBatcher::new(Arc::clone(&dispatcher), limit, 64);
    let collector_handle = tokio::spawn(collector.run());

    for i in 0..4u64 {
        let (req, _rx) = dummy_request(i);
        tx.send(req).await.unwrap();
    }

    let total = tokio::task::spawn_blocking(|| collect_all_requests(Duration::from_millis(500)))
        .await
        .unwrap();

    drop(tx);
    let _ = collector_handle.await;

    assert_eq!(total, 4);
}

#[tokio::test]
async fn drains_opportunistically_without_linger() {
    let _guard = crate::lock_bridge();
    ensure_bridge();
    drain_stale_batches();

    let dispatcher = Dispatcher::new(DEFAULT_STREAM_QUEUE_DEPTH);
    let dispatcher = Arc::new(dispatcher);

    let limit = BatchLimit { max: 64 };
    let (collector, tx) = RequestBatcher::new(Arc::clone(&dispatcher), limit, 64);
    let collector_handle = tokio::spawn(collector.run());

    for i in 0..3u64 {
        let (req, _rx) = dummy_request(i);
        tx.send(req).await.unwrap();
    }

    let total = tokio::task::spawn_blocking(|| collect_all_requests(Duration::from_millis(500)))
        .await
        .unwrap();

    drop(tx);
    let _ = collector_handle.await;

    assert_eq!(total, 3);
}

#[tokio::test]
async fn test_no_spurious_drain() {
    let _guard = crate::lock_bridge();
    ensure_bridge();
    drain_stale_batches();

    let dispatcher = Dispatcher::new(DEFAULT_STREAM_QUEUE_DEPTH);
    let dispatcher = Arc::new(dispatcher);

    let limit = BatchLimit { max: 64 };
    let (collector, tx) = RequestBatcher::new(Arc::clone(&dispatcher), limit, 64);
    let collector_handle = tokio::spawn(collector.run());

    let total = tokio::task::spawn_blocking(|| collect_all_requests(Duration::from_millis(30)))
        .await
        .unwrap();

    drop(tx);
    let _ = collector_handle.await;

    assert_eq!(total, 0, "no drain should fire with zero requests");
}

#[tokio::test]
async fn test_partial_batch_on_shutdown() {
    let _guard = crate::lock_bridge();
    ensure_bridge();
    drain_stale_batches();

    let dispatcher = Dispatcher::new(DEFAULT_STREAM_QUEUE_DEPTH);
    let dispatcher = Arc::new(dispatcher);

    let limit = BatchLimit { max: 64 };
    let (collector, tx) = RequestBatcher::new(Arc::clone(&dispatcher), limit, 64);
    let collector_handle = tokio::spawn(collector.run());

    for i in 0..5u64 {
        let (req, _rx) = dummy_request(i);
        tx.send(req).await.unwrap();
    }

    // Close the sender; collector should flush remaining.
    drop(tx);
    let _ = collector_handle.await;

    let total = tokio::task::spawn_blocking(|| collect_all_requests(Duration::from_millis(500)))
        .await
        .unwrap();

    assert_eq!(total, 5);
}
