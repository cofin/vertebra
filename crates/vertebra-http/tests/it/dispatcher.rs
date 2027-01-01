//! Unit tests for the dispatcher.

use std::sync::Arc;
use std::time::Duration;

use tokio::sync::oneshot;
use vertebra_core::bridge::BatchBridge;
use vertebra_core::transport::BatchSnapshot;
use vertebra_core::transport::ring_pair::{RingPair, RingPairConfig};
use vertebra_http::{
    batcher::{Batch, PendingRequest},
    body::PendingResponse,
    dispatcher::{DEFAULT_STREAM_QUEUE_DEPTH, Dispatcher},
};

/// Ensure the global bridge is initialized (idempotent).
fn ensure_bridge() {
    let _ = BatchBridge::init(1);
}

/// Drain stale batches from the bridge.
fn drain_stale() {
    if let Some(bridge) = BatchBridge::get() {
        while bridge.poll_batch(Duration::from_millis(1)).is_some() {}
        while bridge.try_recv_responses().is_some() {}
    }
}

fn make_batch(count: usize) -> (Batch, Vec<oneshot::Receiver<PendingResponse>>) {
    let mut requests = Vec::new();
    let mut receivers = Vec::new();
    for i in 0..count as u64 {
        let (tx, rx) = oneshot::channel();
        requests.push(PendingRequest {
            handler_id: i,
            method_tag: 0,
            http_version_tag: 1,
            flags: 0,
            path_and_query: http::uri::PathAndQuery::from_static("/"),
            headers_mp: bytes::Bytes::new(),
            body: bytes::Bytes::new(),
            path_params: bytes::Bytes::new(),
            peer_addr: None,
            custom_method: bytes::Bytes::new(),
            reply: tx,
        });
        receivers.push(rx);
    }
    (Batch { requests }, receivers)
}

#[tokio::test]
async fn test_dispatch_sends_to_bridge() {
    let _guard = crate::lock_bridge();
    ensure_bridge();
    drain_stale();

    let dispatcher = Arc::new(Dispatcher::new(DEFAULT_STREAM_QUEUE_DEPTH));

    let (mut batch, _receivers) = make_batch(2);
    dispatcher.dispatch_requests(&mut batch.requests);

    let bridge = BatchBridge::get().unwrap();
    let received = bridge
        .poll_batch(Duration::from_millis(100))
        .expect("dispatch did not produce bridge batch");
    assert_eq!(received.len(), 2);
}

#[tokio::test]
#[allow(
    clippy::await_holding_lock,
    reason = "test holds the global BatchBridge mutex across awaits to serialize singleton access"
)]
async fn test_complete_unblocks_hyper() {
    let _guard = crate::lock_bridge();
    ensure_bridge();
    drain_stale();

    let dispatcher = Arc::new(Dispatcher::new(DEFAULT_STREAM_QUEUE_DEPTH));

    let (mut batch, mut receivers) = make_batch(1);
    dispatcher.dispatch_requests(&mut batch.requests);

    // Read the batch from the bridge to get the correlation_id
    let bridge = BatchBridge::get().unwrap();
    let received = bridge.poll_batch(Duration::from_millis(100)).unwrap();
    let id = received.node(0).correlation_id;

    dispatcher.complete(
        id,
        PendingResponse {
            status: 201,
            headers_mp: bytes::Bytes::new(),
            body: bytes::Bytes::from_static(b"created"),
            stream_rx: None,
        },
    );

    let resp = tokio::time::timeout(Duration::from_millis(100), receivers.remove(0))
        .await
        .expect("oneshot did not fire")
        .unwrap();

    assert_eq!(resp.status, 201);
    assert_eq!(resp.body.as_ref(), b"created");
}

#[tokio::test]
async fn test_complete_unknown_id_is_noop() {
    let _guard = crate::lock_bridge();
    ensure_bridge();
    drain_stale();

    let dispatcher = Dispatcher::new(DEFAULT_STREAM_QUEUE_DEPTH);
    // Should not panic.
    dispatcher.complete(
        999999,
        PendingResponse {
            status: 200,
            headers_mp: bytes::Bytes::new(),
            body: bytes::Bytes::new(),
            stream_rx: None,
        },
    );
}

#[tokio::test]
async fn test_shm_ring_full_returns_503_without_correlation_capacity() {
    let pair = Arc::new(RingPair::create(RingPairConfig::default()).expect("create ring pair"));
    let dispatcher = Dispatcher::new_shm(vec![Arc::clone(&pair)], 0, DEFAULT_STREAM_QUEUE_DEPTH);

    let payload = vec![0u8; 1024];
    while pair.request_ring.try_send(&payload, 0).is_ok() {}

    let (mut batch, mut receivers) = make_batch(1);
    dispatcher.dispatch_requests(&mut batch.requests);

    let resp = tokio::time::timeout(Duration::from_millis(100), receivers.remove(0))
        .await
        .expect("dispatcher should fail fast when worker ring is full")
        .expect("reply channel should receive a response");

    assert_eq!(resp.status, 503);
    assert_eq!(resp.body.as_ref(), b"Service Unavailable");
}

#[tokio::test]
async fn test_shm_slab_full_returns_503_instead_of_dropping_request() {
    let pair = Arc::new(RingPair::create(RingPairConfig::default()).expect("create ring pair"));
    let dispatcher = Dispatcher::new_shm(vec![pair], 0, DEFAULT_STREAM_QUEUE_DEPTH);

    let (mut batch, mut receivers) = make_batch(1);
    dispatcher.dispatch_requests(&mut batch.requests);

    let resp = tokio::time::timeout(Duration::from_millis(100), receivers.remove(0))
        .await
        .expect("dispatcher should fail fast when correlation slab is full")
        .expect("reply channel should receive a response");

    assert_eq!(resp.status, 503);
    assert_eq!(resp.body.as_ref(), b"Service Unavailable");
}

#[tokio::test]
async fn test_shm_small_max_inflight_allocates_at_least_one_slot_per_shard() {
    let pair = Arc::new(RingPair::create(RingPairConfig::default()).expect("create ring pair"));
    let dispatcher = Dispatcher::new_shm(vec![Arc::clone(&pair)], 1, DEFAULT_STREAM_QUEUE_DEPTH);
    let (mut batch, mut receivers) = make_batch(1);
    dispatcher.dispatch_requests(&mut batch.requests);
    let view = pair
        .request_ring
        .try_recv_view()
        .expect("request should be queued when max_inflight=1");
    assert!(!view.as_slice().is_empty());
    assert!(receivers[0].try_recv().is_err());
}

#[tokio::test]
async fn test_shm_complete_many_unblocks_multiple_waiters() {
    let pair = Arc::new(RingPair::create(RingPairConfig::default()).expect("create ring pair"));
    let dispatcher = Dispatcher::new_shm(vec![Arc::clone(&pair)], 16, DEFAULT_STREAM_QUEUE_DEPTH);

    let (mut batch, receivers) = make_batch(4);
    dispatcher.dispatch_requests(&mut batch.requests);

    let mut correlation_ids = Vec::new();
    let mut buf = vec![0u8; pair.request_ring.payload_capacity()];
    while correlation_ids.len() < 4 {
        let len = pair
            .request_ring
            .try_recv(&mut buf)
            .expect("request should be queued");
        let snap = BatchSnapshot::deserialize_from(&buf[..len]).expect("deserialize request");
        for idx in 0..snap.len() {
            correlation_ids.push(snap.node(idx).correlation_id);
        }
    }

    let mut completions: Vec<(u64, PendingResponse)> = correlation_ids
        .into_iter()
        .map(|id| {
            (
                id,
                PendingResponse {
                    status: 200,
                    headers_mp: bytes::Bytes::new(),
                    body: bytes::Bytes::from_static(b"ok"),
                    stream_rx: None,
                },
            )
        })
        .collect();
    let cap_before = completions.capacity();
    dispatcher.complete_many(&mut completions);
    assert!(completions.is_empty());
    assert_eq!(completions.capacity(), cap_before);

    for rx in receivers {
        let resp = tokio::time::timeout(Duration::from_millis(100), rx)
            .await
            .expect("oneshot did not fire")
            .expect("reply channel should receive a response");
        assert_eq!(resp.status, 200);
        assert_eq!(resp.body.as_ref(), b"ok");
    }
}

#[tokio::test]
async fn test_shm_dispatch_batches_multiple_requests_into_single_ring_slot() {
    let pair = Arc::new(RingPair::create(RingPairConfig::default()).expect("create ring pair"));
    let dispatcher = Dispatcher::new_shm(vec![Arc::clone(&pair)], 16, DEFAULT_STREAM_QUEUE_DEPTH);

    let (mut batch, _receivers) = make_batch(4);
    dispatcher.dispatch_requests(&mut batch.requests);

    let mut buf = vec![0u8; pair.request_ring.payload_capacity()];
    let len = pair
        .request_ring
        .try_recv(&mut buf)
        .expect("batched request should be queued");
    let snap = BatchSnapshot::deserialize_from(&buf[..len]).expect("deserialize batch");
    assert_eq!(snap.len(), 4);
    assert!(matches!(
        pair.request_ring.try_recv(&mut buf),
        Err(vertebra_core::channel::ChannelError::Empty)
    ));
}

#[tokio::test]
async fn shm_correlation_preserves_high_generation_bits() {
    use vertebra_http::dispatcher::correlation::{CorrelationId, InFlightRequests};

    let mut slab = InFlightRequests::new(64);
    let (tx, rx) = oneshot::channel();
    let shard: u8 = 3;
    let high_gen: u32 = 0x0102_0304;

    slab.set_generation(0, high_gen.wrapping_sub(1));
    let id = slab.insert(shard, tx, 0).expect("insert should succeed");
    assert_eq!(id.generation(), high_gen);
    assert_eq!(id.shard(), shard as usize);
    assert_eq!(id.slot(), 0);

    // Roundtrip raw wire u64
    let wire_raw = id.raw();
    let decoded = CorrelationId::from_raw(wire_raw);
    assert_eq!(decoded.generation(), high_gen);
    assert_eq!(decoded.shard(), shard as usize);
    assert_eq!(decoded.slot(), 0);

    let completed = slab.complete(
        decoded,
        PendingResponse {
            status: 200,
            headers_mp: bytes::Bytes::new(),
            body: bytes::Bytes::from_static(b"high-gen-ok"),
            stream_rx: None,
        },
    );
    assert!(
        completed,
        "complete must succeed with generation >= 0x0100_0000"
    );

    let resp = rx.await.expect("channel should receive response");
    assert_eq!(resp.status, 200);
    assert_eq!(resp.body.as_ref(), b"high-gen-ok");
}

#[tokio::test]
async fn shm_worker_crash_sweeps_inflight_with_502_and_reclaims_rings() {
    use std::sync::Mutex;
    use vertebra_http::dispatcher::ShmDispatcher;
    use vertebra_http::workers::{RingFactory, Supervisor, WorkerLifecycle};

    let mut factory = RingFactory::new(1, RingPairConfig::default()).expect("create factory");
    let pair_0 = factory.ring_pair(0);

    // Create a mock child process using `true`
    let child = std::process::Command::new("true")
        .spawn()
        .expect("spawn child");
    let lifecycle = WorkerLifecycle::new(
        child,
        Arc::clone(&pair_0),
        0,
        "app:app".into(),
        "python".into(),
    );
    factory.add_lifecycle(lifecycle);

    let factory = Arc::new(Mutex::new(factory));
    let shm = ShmDispatcher::new(vec![Arc::clone(&pair_0)], 16, DEFAULT_STREAM_QUEUE_DEPTH);
    let dispatcher = Dispatcher::from_shm(Arc::clone(&shm));

    let (mut batch, mut receivers) = make_batch(1);
    dispatcher.dispatch_requests(&mut batch.requests);

    // Verify request was put into worker's request ring
    let mut buf = vec![0u8; pair_0.request_ring.payload_capacity()];
    let len = pair_0
        .request_ring
        .try_recv(&mut buf)
        .expect("request in ring");
    assert!(len > 0);

    // Simulate worker 0 crash via Supervisor
    Supervisor::handle_worker_exit_with_readers(&factory, &shm, None, 0).await;

    // Caller must receive 502 Bad Gateway within 50 ms
    let rx = receivers.pop().unwrap();
    let resp = tokio::time::timeout(Duration::from_millis(50), rx)
        .await
        .expect("receiver timed out")
        .expect("channel recv");
    assert_eq!(resp.status, 502);
    assert_eq!(resp.body.as_ref(), b"Bad Gateway");

    // Ring pair must be reclaimed and usable
    assert!(pair_0.request_ring.try_recv(&mut buf).is_err());
    pair_0
        .request_ring
        .try_send(b"after_reclaim", 0)
        .expect("send after reclaim");
    let len = pair_0
        .request_ring
        .try_recv(&mut buf)
        .expect("recv after reclaim");
    assert_eq!(&buf[..len], b"after_reclaim");
}

#[tokio::test]
async fn shm_reader_and_sweeper_exit_on_cancellation() {
    use tokio::sync::Notify;
    use tokio_util::sync::CancellationToken;
    use vertebra_http::dispatcher::{ShmDispatcher, shm_reader};

    let pair = Arc::new(RingPair::create(RingPairConfig::default()).expect("create ring pair"));
    let shm = ShmDispatcher::new(vec![Arc::clone(&pair)], 16, DEFAULT_STREAM_QUEUE_DEPTH);
    let dispatcher = Arc::new(Dispatcher::from_shm(Arc::clone(&shm)));

    let shutdown = CancellationToken::new();
    let ready = Arc::new(Notify::new());

    let sweeper_handle = shm.spawn_sweeper(shutdown.clone());
    let reader_handle = shm_reader::spawn_response_readers_with_ready(
        vec![pair],
        Arc::clone(&dispatcher),
        shutdown.clone(),
        Arc::clone(&ready),
    );

    // Wait deterministically until the reader task enters its wait loop
    tokio::time::timeout(Duration::from_secs(2), ready.notified())
        .await
        .expect("reader did not signal ready within 2s");
    tokio::task::yield_now().await;

    // Trigger cancellation
    shutdown.cancel();

    // Both JoinHandles must complete within 200 ms
    let sweeper_res = tokio::time::timeout(Duration::from_millis(200), sweeper_handle).await;
    let reader_res = tokio::time::timeout(Duration::from_millis(200), reader_handle).await;

    assert!(
        sweeper_res.is_ok(),
        "sweeper did not exit on cancellation within 200ms"
    );
    assert!(
        reader_res.is_ok(),
        "reader did not exit on cancellation within 200ms"
    );
}

#[tokio::test]
async fn shm_reader_stops_and_joins_before_reclaim_and_drains_after_respawn() {
    use std::sync::Mutex;
    use tokio_util::sync::CancellationToken;
    use vertebra_http::dispatcher::shm_reader::ResponseReaderRegistry;
    use vertebra_http::dispatcher::{Dispatcher, ShmDispatcher};
    use vertebra_http::workers::{RingFactory, Supervisor, WorkerLifecycle};

    let mut factory = RingFactory::new(1, RingPairConfig::compact()).expect("ring factory");
    let pair_0 = factory.ring_pair(0);
    let mut child = std::process::Command::new("true")
        .spawn()
        .expect("spawn child");
    let _ = child.wait();
    let lifecycle = WorkerLifecycle::new(
        child,
        Arc::clone(&pair_0),
        0,
        "app:app".into(),
        "python".into(),
    );
    factory.add_lifecycle(lifecycle);

    let factory = Arc::new(Mutex::new(factory));
    let shm = ShmDispatcher::new(vec![Arc::clone(&pair_0)], 16, DEFAULT_STREAM_QUEUE_DEPTH);
    let dispatcher = Arc::new(Dispatcher::from_shm(Arc::clone(&shm)));
    let shutdown = CancellationToken::new();
    let readers = ResponseReaderRegistry::spawn_all(
        vec![Arc::clone(&pair_0)],
        Arc::clone(&dispatcher),
        shutdown.clone(),
    );
    assert_eq!(readers.active_readers(), 1);

    let (mut batch_pre, mut rxs_pre) = make_batch(1);
    assert_eq!(dispatcher.dispatch_requests(&mut batch_pre.requests), 1);
    let mut buf = vec![0u8; pair_0.request_ring.payload_capacity()];
    let len = pair_0
        .request_ring
        .try_recv(&mut buf)
        .expect("pre-exit request in ring");
    assert!(len > 0);
    let (tx_pre, rx_pre) = oneshot::channel();
    let cid_pre = shm
        .register_pending(0, tx_pre)
        .expect("insert pre-exit correlation");
    pair_0
        .response_rings
        .send_response(cid_pre, 200, b"", b"pre-exit-ok")
        .expect("send pre-exit response");
    pair_0.response_notifier.notify().expect("notify pre-exit");
    let resp_pre = tokio::time::timeout(Duration::from_secs(2), rx_pre)
        .await
        .expect("pre-exit timeout")
        .expect("pre-exit recv");
    assert_eq!(resp_pre.status, 200);
    assert_eq!(resp_pre.body.as_ref(), b"pre-exit-ok");

    Supervisor::handle_worker_exit_with_readers(&factory, &shm, Some(&readers), 0).await;
    assert_eq!(readers.active_readers(), 0);

    let swept_rx = rxs_pre.pop().unwrap();
    let swept_resp = tokio::time::timeout(Duration::from_secs(2), swept_rx)
        .await
        .expect("502 timeout")
        .expect("502 recv");
    assert_eq!(swept_resp.status, 502);

    shm.set_worker_healthy(0, true);
    readers.spawn_worker_reader(
        0,
        Arc::clone(&pair_0),
        Arc::clone(&dispatcher),
        shutdown.clone(),
    );
    assert_eq!(readers.active_readers(), 1);

    let (tx_post, rx_post) = oneshot::channel();
    let cid_post = shm
        .register_pending(0, tx_post)
        .expect("insert post-respawn correlation");
    pair_0
        .response_rings
        .send_response(cid_post, 201, b"", b"post-respawn-ok")
        .expect("send post-respawn response");
    pair_0
        .response_notifier
        .notify()
        .expect("notify post-respawn");
    let resp_post = tokio::time::timeout(Duration::from_secs(2), rx_post)
        .await
        .expect("post-respawn timeout")
        .expect("post-respawn recv");
    assert_eq!(resp_post.status, 201);
    assert_eq!(resp_post.body.as_ref(), b"post-respawn-ok");

    shutdown.cancel();
    readers.stop_and_join_all().await;
    assert_eq!(readers.active_readers(), 0);
}

#[tokio::test]
#[allow(
    clippy::await_holding_lock,
    reason = "test holds the global BatchBridge mutex across awaits to serialize singleton access"
)]
async fn test_bridge_256_concurrent_requests_complete_via_direct_response_sink_without_deadlock() {
    use vertebra_core::bridge::BridgeResponse;
    use vertebra_http::dispatcher::DispatchBackend;

    let _guard = crate::lock_bridge();
    ensure_bridge();
    drain_stale();

    let dispatcher = Arc::new(Dispatcher::new(DEFAULT_STREAM_QUEUE_DEPTH));
    let mut all_receivers = Vec::with_capacity(256);

    for batch_idx in 0..8usize {
        let mut requests = Vec::with_capacity(32);
        for item_idx in 0..32usize {
            let seq = (batch_idx * 32 + item_idx) as u64;
            let (tx, rx) = oneshot::channel();
            requests.push(PendingRequest {
                handler_id: seq,
                method_tag: 0,
                http_version_tag: 1,
                flags: 0,
                path_and_query: format!("/item/{seq}?k=v").parse().unwrap(),
                headers_mp: bytes::Bytes::from_static(b"\x06x-test\x02\x00ok"),
                body: bytes::Bytes::from(vec![b'x'; 4096]),
                path_params: bytes::Bytes::new(),
                peer_addr: None,
                custom_method: bytes::Bytes::new(),
                reply: tx,
            });
            all_receivers.push((seq, rx));
        }
        assert_eq!(dispatcher.dispatch_requests(&mut requests), 32);
    }

    match dispatcher.backend() {
        DispatchBackend::Bridge(corr) => assert_eq!(corr.in_flight(), 256),
        _ => panic!("expected bridge backend"),
    }

    let bridge = BatchBridge::get().unwrap();
    let mut polled = 0usize;
    while polled < 256 {
        let snap = bridge
            .poll_batch(Duration::from_millis(100))
            .expect("expected in-process batch snapshot");
        for idx in 0..snap.len() {
            let node = snap.node(idx);
            bridge
                .submit_response(BridgeResponse {
                    request_id: node.correlation_id,
                    status: 200,
                    headers_raw: bytes::Bytes::new(),
                    body: bytes::Bytes::from(format!("done-{}", node.handler_id)),
                })
                .expect("direct response sink submission");
            polled += 1;
        }
    }

    for (seq, rx) in all_receivers {
        let resp = tokio::time::timeout(Duration::from_millis(100), rx)
            .await
            .expect("response oneshot timed out")
            .expect("response oneshot dropped");
        assert_eq!(resp.status, 200);
        assert_eq!(resp.body.as_ref(), format!("done-{seq}").as_bytes());
    }

    match dispatcher.backend() {
        DispatchBackend::Bridge(corr) => assert!(corr.is_empty()),
        _ => panic!("expected bridge backend"),
    }
}

#[tokio::test]
async fn shm_dispatcher_handles_oversized_request_and_skips_unhealthy_worker() {
    use vertebra_http::dispatcher::ShmDispatcher;

    let pair_0 = Arc::new(RingPair::create(RingPairConfig::default()).expect("pair 0"));
    let pair_1 = Arc::new(RingPair::create(RingPairConfig::default()).expect("pair 1"));
    let shm = ShmDispatcher::new(
        vec![Arc::clone(&pair_0), Arc::clone(&pair_1)],
        32,
        DEFAULT_STREAM_QUEUE_DEPTH,
    );
    let dispatcher = Dispatcher::from_shm(Arc::clone(&shm));

    shm.set_worker_healthy(0, false);
    assert!(!shm.is_worker_healthy(0));
    assert!(shm.is_worker_healthy(1));

    for _ in 0..4 {
        let (mut batch, _rxs) = make_batch(1);
        assert_eq!(dispatcher.dispatch_requests(&mut batch.requests), 1);
    }

    assert!(pair_0.request_ring.try_recv_view().is_err());
    let mut received_on_1 = 0usize;
    while let Ok(view) = pair_1.request_ring.try_recv_view() {
        let snap = BatchSnapshot::from_mpmc_slot(view).expect("snapshot on worker 1");
        received_on_1 += snap.len();
    }
    assert_eq!(received_on_1, 4);

    shm.set_worker_healthy(0, true);
    assert!(shm.is_worker_healthy(0));

    #[cfg(unix)]
    {
        let (tx, _rx) = oneshot::channel();
        let big_body = bytes::Bytes::from(vec![0x5Au8; 256 * 1024]);
        let mut requests = vec![PendingRequest {
            handler_id: 99,
            method_tag: 1,
            http_version_tag: 1,
            flags: 0,
            path_and_query: "/upload".parse().unwrap(),
            headers_mp: bytes::Bytes::new(),
            body: big_body.clone(),
            path_params: bytes::Bytes::new(),
            peer_addr: None,
            custom_method: bytes::Bytes::new(),
            reply: tx,
        }];
        assert_eq!(dispatcher.dispatch_requests(&mut requests), 1);

        let view = pair_0
            .request_ring
            .try_recv_view()
            .or_else(|_| pair_1.request_ring.try_recv_view())
            .expect("overflow envelope must be queued in request ring");
        let snap = BatchSnapshot::from_mpmc_slot(view).expect("overflow snapshot");
        assert_eq!(snap.len(), 1);
        assert_eq!(snap.body(0).len(), 256 * 1024);
        assert_eq!(snap.body(0), big_body.as_ref());
    }
}

#[tokio::test]
async fn test_custom_methods_round_trip_bridge_and_shm() {
    use vertebra_core::transport::{METHOD_TAG_CUSTOM, TransportNode, method_tag_from_str};

    let _guard = crate::lock_bridge();
    ensure_bridge();
    drain_stale();

    let bridge_dispatcher = Arc::new(Dispatcher::new(DEFAULT_STREAM_QUEUE_DEPTH));
    let (tx_propfind, _rx_propfind) = oneshot::channel();
    let mut bridge_reqs = vec![PendingRequest {
        handler_id: 1,
        method_tag: method_tag_from_str("PROPFIND"),
        http_version_tag: 1,
        flags: 0,
        path_and_query: http::uri::PathAndQuery::from_static("/webdav"),
        headers_mp: bytes::Bytes::new(),
        body: bytes::Bytes::new(),
        path_params: bytes::Bytes::new(),
        peer_addr: None,
        custom_method: bytes::Bytes::from_static(b"PROPFIND"),
        reply: tx_propfind,
    }];
    assert_eq!(bridge_dispatcher.dispatch_requests(&mut bridge_reqs), 1);

    let bridge = BatchBridge::get().unwrap();
    let bridge_snap = bridge
        .poll_batch(Duration::from_millis(100))
        .expect("bridge batch with PROPFIND");
    assert_eq!(bridge_snap.len(), 1);
    assert_eq!(bridge_snap.node(0).method_tag, METHOD_TAG_CUSTOM);
    assert_eq!(bridge_snap.node(0).custom_method_len, 8);
    assert_eq!(bridge_snap.method(0), "PROPFIND");

    let pair = Arc::new(RingPair::create(RingPairConfig::default()).expect("ring pair"));
    let shm_dispatcher =
        Dispatcher::new_shm(vec![Arc::clone(&pair)], 64, DEFAULT_STREAM_QUEUE_DEPTH);

    let (tx_purge, _rx_purge) = oneshot::channel();
    let mut shm_custom = vec![PendingRequest {
        handler_id: 2,
        method_tag: method_tag_from_str("PURGE"),
        http_version_tag: 1,
        flags: 0,
        path_and_query: http::uri::PathAndQuery::from_static("/purge"),
        headers_mp: bytes::Bytes::new(),
        body: bytes::Bytes::new(),
        path_params: bytes::Bytes::new(),
        peer_addr: None,
        custom_method: bytes::Bytes::from_static(b"PURGE"),
        reply: tx_purge,
    }];
    assert_eq!(shm_dispatcher.dispatch_requests(&mut shm_custom), 1);

    let mut buf = vec![0u8; pair.request_ring.payload_capacity()];
    let len = pair.request_ring.try_recv(&mut buf).expect("shm PURGE");
    assert_eq!(
        len,
        16 + std::mem::size_of::<TransportNode>() + "/purge".len() + 5
    );
    let shm_snap = BatchSnapshot::deserialize_from(&buf[..len]).expect("deserialize PURGE");
    assert_eq!(shm_snap.len(), 1);
    assert_eq!(shm_snap.node(0).method_tag, METHOD_TAG_CUSTOM);
    assert_eq!(shm_snap.node(0).custom_method_len, 5);
    assert_eq!(shm_snap.method(0), "PURGE");

    let standard_cases = [("GET", 0u8), ("TRACE", 7u8), ("CONNECT", 8u8)];
    let mut shm_std = Vec::with_capacity(standard_cases.len());
    let mut _std_rxs = Vec::with_capacity(standard_cases.len());
    for (idx, &(method, expected_tag)) in standard_cases.iter().enumerate() {
        let (tx, rx) = oneshot::channel();
        let tag = method_tag_from_str(method);
        assert_eq!(tag, expected_tag);
        shm_std.push(PendingRequest {
            handler_id: 10 + idx as u64,
            method_tag: tag,
            http_version_tag: 1,
            flags: 0,
            path_and_query: http::uri::PathAndQuery::from_static("/s"),
            headers_mp: bytes::Bytes::new(),
            body: bytes::Bytes::new(),
            path_params: bytes::Bytes::new(),
            peer_addr: None,
            custom_method: bytes::Bytes::new(),
            reply: tx,
        });
        _std_rxs.push(rx);
    }
    assert_eq!(shm_dispatcher.dispatch_requests(&mut shm_std), 3);

    let std_len = pair.request_ring.try_recv(&mut buf).expect("shm standard");
    assert_eq!(
        std_len,
        16 + 3 * std::mem::size_of::<TransportNode>() + 3 * 2
    );
    let std_snap = BatchSnapshot::deserialize_from(&buf[..std_len]).expect("deserialize standard");
    for (idx, &(method, expected_tag)) in standard_cases.iter().enumerate() {
        assert_eq!(std_snap.node(idx).method_tag, expected_tag);
        assert_eq!(std_snap.node(idx).custom_method_len, 0);
        assert_eq!(std_snap.method(idx), method);
    }
}
