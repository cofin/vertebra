//! Integration-style tests for the dispatcher across all three modes.

use std::sync::Arc;

use http::uri::PathAndQuery;
use tokio::sync::oneshot;

use super::{
    BridgeCorrelation, DEFAULT_STREAM_QUEUE_DEPTH, DispatchBackend, Dispatcher, ShmDispatchScratch,
    ShmDispatcher, ShmTargetError,
};
use crate::batcher::PendingRequest;
use crate::body::PendingResponse;

#[test]
fn correlation_shards_have_independent_cache_lines_and_preserve_capacity() {
    use std::sync::Mutex;
    use vertebra_core::layout::{CACHELINE_BYTES, CacheLine};
    type Shard = Mutex<super::InFlightRequests>;

    const {
        assert!(std::mem::align_of::<CacheLine<Shard>>() >= CACHELINE_BYTES);
        assert!(std::mem::size_of::<CacheLine<Shard>>() >= CACHELINE_BYTES);
    }

    fn verify<'a>(shards: impl Iterator<Item = &'a Shard>, expected_capacity: usize) {
        let mut previous = None;
        for shard in shards {
            let address = std::ptr::from_ref(shard).addr();
            assert_eq!(address % CACHELINE_BYTES, 0);
            if let Some(start) = previous {
                assert!(address - start >= CACHELINE_BYTES);
            }
            assert_eq!(shard.lock().unwrap().capacity(), expected_capacity);
            previous = Some(address);
        }
        assert!(previous.is_some());
    }

    let shm = ShmDispatcher::new(Vec::new(), 1024, DEFAULT_STREAM_QUEUE_DEPTH);
    verify(
        (0..shm.shard_count()).map(|i| shm.correlation_shard(i)),
        1024 / shm.shard_count(),
    );
    let bridge = BridgeCorrelation::with_capacity(1024);
    let shards = bridge.correlation_shards();
    verify(shards.iter().map(|shard| &shard.0), 1024 / shards.len());
    let minimum = BridgeCorrelation::with_capacity(1);
    verify(
        minimum.correlation_shards().iter().map(|shard| &shard.0),
        64,
    );
}

#[test]
fn simultaneous_bridge_requests_resolve_exactly_once() {
    use bytes::Bytes;
    use std::sync::Barrier;

    let bridge = BridgeCorrelation::with_capacity(1024);
    let workers = bridge.correlation_shards().len() * 2;
    let start = Barrier::new(workers);
    std::thread::scope(|scope| {
        for worker in 0..workers {
            let bridge = &bridge;
            let start = &start;
            scope.spawn(move || {
                start.wait();
                for round in 0..256 {
                    let (tx, mut rx) = oneshot::channel();
                    let id = bridge.register_pending(tx).expect("free correlation slot");
                    let body = Bytes::copy_from_slice(&(round * workers + worker).to_le_bytes());
                    let response = PendingResponse::unary(200, Bytes::new(), body.clone());
                    assert!(bridge.complete(id, response));
                    assert_eq!(rx.try_recv().unwrap().body, body);
                    assert!(!bridge.cancel_correlation(id));
                }
            });
        }
    });
    assert!(bridge.is_empty());
    for shard in bridge.correlation_shards() {
        assert_eq!(shard.lock().unwrap().in_flight(), 0);
    }
}

#[test]
fn dispatcher_creates_with_empty_state() {
    let d = Dispatcher::new(DEFAULT_STREAM_QUEUE_DEPTH);
    match d.backend() {
        DispatchBackend::Bridge(b) => {
            assert!(b.is_empty());
            assert_eq!(b.in_flight(), 0);
        }
        _ => panic!("expected bridge backend"),
    }
}

#[test]
fn complete_with_no_pending_is_noop() {
    let d = Dispatcher::new(DEFAULT_STREAM_QUEUE_DEPTH);
    d.complete(
        999,
        PendingResponse {
            status: 200,
            headers_mp: bytes::Bytes::new(),
            body: bytes::Bytes::from_static(b"ok"),
            stream_rx: None,
        },
    );
}

#[tokio::test]
async fn direct_mode_sends_batch() {
    let (d, mut rx) = Dispatcher::new_direct(16);
    let (reply_tx, _reply_rx) = oneshot::channel();

    let mut requests = vec![PendingRequest {
        handler_id: 1,
        method_tag: 0,
        http_version_tag: 1,
        flags: 0,
        path_and_query: PathAndQuery::from_static("/test"),
        headers_mp: bytes::Bytes::new(),
        body: bytes::Bytes::new(),
        path_params: bytes::Bytes::new(),
        peer_addr: None,
        custom_method: bytes::Bytes::new(),
        reply: reply_tx,
    }];

    d.dispatch_requests(&mut requests);

    let direct_batch = rx.recv().await.expect("should receive direct batch");
    assert_eq!(direct_batch.requests.len(), 1);
    assert_eq!(direct_batch.requests[0].path(), "/test");
    assert!(!direct_batch.requests[0].reply.is_closed());
}

#[tokio::test]
async fn direct_mode_fnf_has_no_reply() {
    let (d, mut rx) = Dispatcher::new_direct(16);
    let (reply_tx, _reply_rx) = oneshot::channel();

    let mut requests = vec![PendingRequest {
        handler_id: 1,
        method_tag: 0,
        http_version_tag: 1,
        flags: vertebra_core::protocol::flags::FIRE_AND_FORGET,
        path_and_query: PathAndQuery::from_static("/fire"),
        headers_mp: bytes::Bytes::new(),
        body: bytes::Bytes::new(),
        path_params: bytes::Bytes::new(),
        peer_addr: None,
        custom_method: bytes::Bytes::new(),
        reply: reply_tx,
    }];

    d.dispatch_requests(&mut requests);

    let direct_batch = rx.recv().await.expect("should receive direct batch");
    assert_eq!(direct_batch.requests.len(), 1);
    assert_ne!(
        direct_batch.requests[0].flags & vertebra_core::protocol::flags::FIRE_AND_FORGET,
        0,
        "F&F request should have FIRE_AND_FORGET flag set"
    );
}

#[tokio::test]
async fn shm_dispatcher_round_robin() {
    use vertebra_core::transport::ring_pair::{RingPair, RingPairConfig};

    let pairs: Vec<Arc<RingPair>> = (0..4)
        .map(|_| Arc::new(RingPair::create(RingPairConfig::default()).unwrap()))
        .collect();

    let dispatcher = Dispatcher::new_shm(pairs.clone(), 1024, DEFAULT_STREAM_QUEUE_DEPTH);

    // Dispatch 8 requests — should round-robin across 4 workers
    for i in 0..8u64 {
        let (reply_tx, _reply_rx) = oneshot::channel();
        let path_str = format!("/test/{i}");
        let mut requests = vec![PendingRequest {
            handler_id: i,
            method_tag: 0,
            http_version_tag: 1,
            flags: 0,
            path_and_query: path_str.parse().unwrap(),
            headers_mp: bytes::Bytes::new(),
            body: bytes::Bytes::new(),
            path_params: bytes::Bytes::new(),
            peer_addr: None,
            custom_method: bytes::Bytes::new(),
            reply: reply_tx,
        }];
        dispatcher.dispatch_requests(&mut requests);
    }

    // Each worker ring should have 2 requests
    let mut total = 0;
    for pair in &pairs {
        let mut buf = vec![0u8; pair.request_ring.payload_capacity()];
        let mut count = 0;
        while pair.request_ring.try_recv(&mut buf).is_ok() {
            count += 1;
        }
        total += count;
        assert!(
            (1..=3).contains(&count),
            "worker got {count} requests, expected ~2"
        );
    }
    assert_eq!(total, 8);
}

#[tokio::test]
async fn shm_dispatcher_complete_through_correlation() {
    use vertebra_core::transport::ring_pair::{RingPair, RingPairConfig};

    let pair = Arc::new(RingPair::create(RingPairConfig::default()).unwrap());
    let dispatcher = Dispatcher::new_shm(vec![pair.clone()], 1024, DEFAULT_STREAM_QUEUE_DEPTH);

    let (reply_tx, mut reply_rx) = oneshot::channel();
    let mut requests = vec![PendingRequest {
        handler_id: 1,
        method_tag: 0,
        http_version_tag: 1,
        flags: 0,
        path_and_query: PathAndQuery::from_static("/hello"),
        headers_mp: bytes::Bytes::new(),
        body: bytes::Bytes::new(),
        path_params: bytes::Bytes::new(),
        peer_addr: None,
        custom_method: bytes::Bytes::new(),
        reply: reply_tx,
    }];

    dispatcher.dispatch_requests(&mut requests);

    // Read the request from the ring to get the correlation ID
    let mut buf = vec![0u8; pair.request_ring.payload_capacity()];
    let len = pair.request_ring.try_recv(&mut buf).expect("should recv");
    let snap = vertebra_core::transport::BatchSnapshot::deserialize_from(&buf[..len])
        .expect("deserialize");
    let correlation_id = snap.node(0).correlation_id;
    assert!(correlation_id > 0);

    // Complete the correlation
    dispatcher.complete(
        correlation_id,
        PendingResponse {
            status: 200,
            headers_mp: bytes::Bytes::new(),
            body: bytes::Bytes::from_static(b"world"),
            stream_rx: None,
        },
    );

    // The oneshot should have the response
    let resp = reply_rx.try_recv().expect("should receive response");
    assert_eq!(resp.status, 200);
    assert_eq!(resp.body.as_ref(), b"world");
}

#[tokio::test]
async fn shm_dispatcher_warm_worker_affinity_whole_batch_and_dekker_wake() {
    use vertebra_core::transport::BatchSnapshot;
    use vertebra_core::transport::ring_pair::{RingPair, RingPairConfig};

    let pairs: Vec<Arc<RingPair>> = (0..4)
        .map(|_| Arc::new(RingPair::create(RingPairConfig::default()).unwrap()))
        .collect();
    let dispatcher = Dispatcher::new_shm(pairs.clone(), 1024, DEFAULT_STREAM_QUEUE_DEPTH);

    let mut reqs = Vec::new();
    let mut rxs = Vec::new();
    for i in 0..4u64 {
        let (tx, rx) = oneshot::channel();
        reqs.push(PendingRequest {
            handler_id: i,
            method_tag: 0,
            http_version_tag: 1,
            flags: 0,
            path_and_query: PathAndQuery::from_static("/batch"),
            headers_mp: bytes::Bytes::new(),
            body: bytes::Bytes::from_static(b"payload"),
            path_params: bytes::Bytes::new(),
            peer_addr: None,
            custom_method: bytes::Bytes::new(),
            reply: tx,
        });
        rxs.push(rx);
    }

    assert_eq!(dispatcher.dispatch_requests(&mut reqs), 4);

    assert!(
        !pairs[0].request_notifier.wait(0).unwrap(),
        "awake worker must not receive redundant eventfd write"
    );

    let mut buf = vec![0u8; pairs[0].request_ring.payload_capacity()];
    let len = pairs[0]
        .request_ring
        .try_recv(&mut buf)
        .expect("whole batch should route to worker 0");
    let snap = BatchSnapshot::deserialize_from(&buf[..len]).unwrap();
    assert_eq!(snap.len(), 4);
    for other in &pairs[1..] {
        assert!(
            other.request_ring.try_recv(&mut buf).is_err(),
            "whole batch must not scatter across other workers"
        );
    }

    let mut completions: Vec<(u64, PendingResponse)> = (0..snap.len())
        .map(|idx| {
            (
                snap.node(idx).correlation_id,
                PendingResponse {
                    status: 200,
                    headers_mp: bytes::Bytes::new(),
                    body: bytes::Bytes::from_static(b"ok"),
                    stream_rx: None,
                },
            )
        })
        .collect();
    dispatcher.complete_many(&mut completions);
    for mut rx in rxs {
        assert_eq!(rx.try_recv().unwrap().status, 200);
    }

    assert!(pairs[0].prepare_request_sleep());
    let (tx, _rx) = oneshot::channel();
    let mut warm_requests = vec![PendingRequest {
        handler_id: 99,
        method_tag: 0,
        http_version_tag: 1,
        flags: 0,
        path_and_query: PathAndQuery::from_static("/warm"),
        headers_mp: bytes::Bytes::new(),
        body: bytes::Bytes::new(),
        path_params: bytes::Bytes::new(),
        peer_addr: None,
        custom_method: bytes::Bytes::new(),
        reply: tx,
    }];
    dispatcher.dispatch_requests(&mut warm_requests);
    assert!(
        pairs[0].request_notifier.wait(50).unwrap(),
        "sleeping warm worker 0 must receive Dekker wakeup and sticky sequential request"
    );
    pairs[0].cancel_request_sleep();
    let _ = pairs[0].request_notifier.clear();
    assert!(pairs[0].request_ring.try_recv(&mut buf).is_ok());
}

#[test]
fn mount_route_registration_includes_options_and_head() {
    use crate::routing::{RouteTable, Router};

    let mut table = RouteTable::new();
    table.insert_mount_prefix("/api");
    table.insert_mount_prefix("/");
    let router = Router::from_table(table).expect("compile router");

    for method in &["GET", "POST", "PUT", "DELETE", "PATCH", "OPTIONS", "HEAD"] {
        assert!(
            router.lookup(method, "/api/v1/resource").is_ok(),
            "mounted /api prefix must match {method}"
        );
        assert!(
            router.lookup(method, "/root-check").is_ok(),
            "mounted / prefix must match {method}"
        );
    }
}

#[tokio::test]
async fn shm_dispatcher_shard_sticky_affinity_and_least_loaded_spillover() {
    use vertebra_core::transport::BatchSnapshot;
    use vertebra_core::transport::ring_pair::{RingPair, RingPairConfig};

    let pairs: Vec<Arc<RingPair>> = (0..4)
        .map(|_| Arc::new(RingPair::create(RingPairConfig::default()).unwrap()))
        .collect();
    let shm = ShmDispatcher::new(pairs.clone(), 1024, DEFAULT_STREAM_QUEUE_DEPTH);
    let dispatcher = Dispatcher::from_shm(Arc::clone(&shm));
    let mut scratch = ShmDispatchScratch::default();

    let make_req = |id: u64| {
        let (tx, rx) = oneshot::channel();
        (
            PendingRequest {
                handler_id: id,
                method_tag: 0,
                http_version_tag: 1,
                flags: 0,
                path_and_query: PathAndQuery::from_static("/sticky"),
                headers_mp: bytes::Bytes::new(),
                body: bytes::Bytes::new(),
                path_params: bytes::Bytes::new(),
                peer_addr: None,
                custom_method: bytes::Bytes::new(),
                reply: tx,
            },
            rx,
        )
    };

    // First batch when idle (`prev_active == 0`) routes to warm worker 0.
    let (r0, _rx0) = make_req(1);
    let mut batch0 = vec![r0];
    assert_eq!(
        dispatcher.dispatch_requests_from_shard_with_scratch(Some(0), &mut batch0, &mut scratch),
        1
    );
    assert_eq!(shm.worker_in_flight(0), 1);

    // Subsequent concurrent batches from shards 1, 2, 3 route to their sticky home workers 1, 2, 3.
    for shard in 1..4usize {
        let (req, _rx) = make_req(shard as u64 + 10);
        let mut reqs = vec![req];
        assert_eq!(
            dispatcher.dispatch_requests_from_shard_with_scratch(
                Some(shard),
                &mut reqs,
                &mut scratch
            ),
            1
        );
        assert_eq!(shm.worker_in_flight(shard), 1);
    }

    // If worker 2 is marked unhealthy, shard 2 spills over to a healthy least-loaded worker.
    shm.set_worker_healthy(2, false);
    let (spill_req, _spill_rx) = make_req(99);
    let mut spill_batch = vec![spill_req];
    assert_eq!(
        dispatcher.dispatch_requests_from_shard_with_scratch(
            Some(2),
            &mut spill_batch,
            &mut scratch
        ),
        1
    );
    assert_eq!(shm.worker_in_flight(2), 1);
    assert_eq!(shm.worker_in_flight(3), 2);
    shm.set_worker_healthy(2, true);

    // Drain and complete all correlations and verify per-worker in-flight returns to 0.
    for pair in &pairs {
        while let Ok(view) = pair.request_ring.try_recv_view() {
            let snap = BatchSnapshot::from_mpmc_slot(view).unwrap();
            let mut completions: Vec<(u64, PendingResponse)> = (0..snap.len())
                .map(|i| {
                    (
                        snap.node(i).correlation_id,
                        PendingResponse {
                            status: 200,
                            headers_mp: bytes::Bytes::new(),
                            body: bytes::Bytes::from_static(b"ok"),
                            stream_rx: None,
                        },
                    )
                })
                .collect();
            dispatcher.complete_many(&mut completions);
        }
    }

    for worker_id in 0..4 {
        assert_eq!(shm.worker_in_flight(worker_id), 0);
    }
}

fn make_pending_request(
    handler_id: u64,
    path: &'static str,
    body: bytes::Bytes,
) -> (PendingRequest, oneshot::Receiver<PendingResponse>) {
    let (tx, rx) = oneshot::channel();
    (
        PendingRequest {
            handler_id,
            method_tag: 0,
            http_version_tag: 1,
            flags: 0,
            path_and_query: PathAndQuery::from_static(path),
            headers_mp: bytes::Bytes::new(),
            body,
            path_params: bytes::Bytes::new(),
            peer_addr: None,
            custom_method: bytes::Bytes::new(),
            reply: tx,
        },
        rx,
    )
}

#[test]
fn shm_worker_count_and_healthy_worker_ids() {
    use vertebra_core::transport::ring_pair::{RingPair, RingPairConfig};

    let pairs: Vec<Arc<RingPair>> = (0..3)
        .map(|_| Arc::new(RingPair::create(RingPairConfig::default()).unwrap()))
        .collect();
    let shm = ShmDispatcher::new(pairs, 64, DEFAULT_STREAM_QUEUE_DEPTH);

    assert_eq!(shm.worker_count(), 3);
    assert_eq!(shm.healthy_worker_ids(), vec![0, 1, 2]);

    shm.set_worker_healthy(1, false);
    assert_eq!(shm.worker_count(), 3);
    assert_eq!(shm.healthy_worker_ids(), vec![0, 2]);
}

#[tokio::test]
async fn shm_dispatch_to_worker_delivers_to_exact_ring_and_completes() {
    use vertebra_core::transport::BatchSnapshot;
    use vertebra_core::transport::ring_pair::{RingPair, RingPairConfig};

    let pairs: Vec<Arc<RingPair>> = (0..3)
        .map(|_| Arc::new(RingPair::create(RingPairConfig::default()).unwrap()))
        .collect();
    let shm = ShmDispatcher::new(pairs.clone(), 64, DEFAULT_STREAM_QUEUE_DEPTH);

    let (req, rx) = make_pending_request(42, "/taskz?format=json", bytes::Bytes::new());
    let cid = shm
        .dispatch_to_worker(2, req)
        .expect("targeted dispatch to healthy worker 2 should succeed");

    assert_eq!(shm.in_flight(), 1);
    assert_eq!(shm.worker_in_flight(0), 0);
    assert_eq!(shm.worker_in_flight(1), 0);
    assert_eq!(shm.worker_in_flight(2), 1);

    assert!(pairs[0].request_ring.try_recv_view().is_err());
    assert!(pairs[1].request_ring.try_recv_view().is_err());

    let view = pairs[2]
        .request_ring
        .try_recv_view()
        .expect("worker 2 ring should contain the dispatched request");
    let snap = BatchSnapshot::from_mpmc_slot(view).unwrap();
    assert_eq!(snap.len(), 1);
    assert_eq!(snap.node(0).handler_id, 42);
    assert_eq!(snap.node(0).correlation_id, cid);
    assert_eq!(snap.path(0), "/taskz");
    assert_eq!(snap.query(0), Some("format=json"));

    assert!(shm.complete_one(
        cid,
        PendingResponse {
            status: 200,
            headers_mp: bytes::Bytes::new(),
            body: bytes::Bytes::from_static(b"worker-2"),
            stream_rx: None,
        },
    ));
    let resp = rx.await.expect("reply channel should receive response");
    assert_eq!(resp.status, 200);
    assert_eq!(resp.body, bytes::Bytes::from_static(b"worker-2"));
    assert_eq!(shm.in_flight(), 0);
    assert_eq!(shm.worker_in_flight(2), 0);
}

#[test]
fn shm_dispatch_to_worker_wakes_sleeping_worker() {
    use vertebra_core::transport::ring_pair::{RingPair, RingPairConfig};

    let pairs: Vec<Arc<RingPair>> = (0..3)
        .map(|_| Arc::new(RingPair::create(RingPairConfig::default()).unwrap()))
        .collect();
    let shm = ShmDispatcher::new(pairs.clone(), 64, DEFAULT_STREAM_QUEUE_DEPTH);

    assert!(pairs[1].prepare_request_sleep());

    let (req, _rx) = make_pending_request(7, "/taskz", bytes::Bytes::new());
    let cid = shm
        .dispatch_to_worker(1, req)
        .expect("dispatch to sleeping worker should succeed");

    assert!(pairs[1].request_notifier.wait(50).unwrap());
    assert!(shm.cancel_correlation(cid));
    assert_eq!(shm.in_flight(), 0);
    assert_eq!(shm.worker_in_flight(1), 0);
}

#[test]
fn shm_dispatch_to_worker_error_paths_preserve_state() {
    use vertebra_core::transport::ring_pair::{RingPair, RingPairConfig};

    let config = RingPairConfig {
        request_slots: 2,
        request_slot_size: 256,
        ..RingPairConfig::default()
    };
    let pairs: Vec<Arc<RingPair>> = (0..3)
        .map(|_| Arc::new(RingPair::create(config.clone()).unwrap()))
        .collect();
    let shm = ShmDispatcher::new(pairs.clone(), 64, DEFAULT_STREAM_QUEUE_DEPTH);

    // Out-of-range worker ID.
    let (req, _rx) = make_pending_request(1, "/taskz", bytes::Bytes::new());
    assert_eq!(
        shm.dispatch_to_worker(3, req),
        Err(ShmTargetError::NotFound)
    );
    assert_eq!(shm.in_flight(), 0);

    // Unhealthy worker rejected without spillover.
    shm.set_worker_healthy(1, false);
    let (req, _rx) = make_pending_request(2, "/taskz", bytes::Bytes::new());
    assert_eq!(
        shm.dispatch_to_worker(1, req),
        Err(ShmTargetError::Unhealthy)
    );
    assert_eq!(shm.in_flight(), 0);
    for pair in &pairs {
        assert!(pair.request_ring.try_recv_view().is_err());
    }
    shm.set_worker_healthy(1, true);

    // Oversized payload rejected before allocating correlation.
    let (req, _rx) = make_pending_request(3, "/taskz", bytes::Bytes::from(vec![b'x'; 512]));
    assert_eq!(
        shm.dispatch_to_worker(0, req),
        Err(ShmTargetError::SendFailed)
    );
    assert_eq!(shm.in_flight(), 0);
    assert_eq!(shm.worker_in_flight(0), 0);

    // Fill worker 0 ring to capacity, then confirm RingFull rolls back cleanly.
    let mut filled_cids = Vec::new();
    loop {
        let (req, _rx) = make_pending_request(4, "/taskz", bytes::Bytes::new());
        match shm.dispatch_to_worker(0, req) {
            Ok(cid) => filled_cids.push(cid),
            Err(ShmTargetError::RingFull) => break,
            Err(other) => panic!("unexpected error while filling ring: {other:?}"),
        }
    }
    let expected_count = filled_cids.len();
    assert!(expected_count >= 1);
    assert_eq!(shm.in_flight(), expected_count);
    assert_eq!(shm.worker_in_flight(0), expected_count);

    let (overflow_req, _overflow_rx) = make_pending_request(5, "/taskz", bytes::Bytes::new());
    assert_eq!(
        shm.dispatch_to_worker(0, overflow_req),
        Err(ShmTargetError::RingFull)
    );
    assert_eq!(shm.in_flight(), expected_count);
    assert_eq!(shm.worker_in_flight(0), expected_count);

    for cid in filled_cids {
        assert!(shm.cancel_correlation(cid));
    }
    assert_eq!(shm.in_flight(), 0);
    assert_eq!(shm.worker_in_flight(0), 0);
}

#[test]
fn shm_dispatch_to_worker_correlation_full_returns_error() {
    use vertebra_core::transport::ring_pair::{RingPair, RingPairConfig};

    let pairs: Vec<Arc<RingPair>> = vec![Arc::new(
        RingPair::create(RingPairConfig::default()).unwrap(),
    )];
    let shm = ShmDispatcher::new(pairs, 8, DEFAULT_STREAM_QUEUE_DEPTH);

    let mut cids = Vec::new();
    for i in 0..8 {
        let (req, _rx) = make_pending_request(i, "/taskz", bytes::Bytes::new());
        cids.push(
            shm.dispatch_to_worker(0, req)
                .expect("initial 8 correlations should fit across 8 shards"),
        );
    }

    let (extra_req, _extra_rx) = make_pending_request(99, "/taskz", bytes::Bytes::new());
    assert_eq!(
        shm.dispatch_to_worker(0, extra_req),
        Err(ShmTargetError::CorrelationFull)
    );
    assert_eq!(shm.in_flight(), 8);
    assert_eq!(shm.worker_in_flight(0), 8);

    for cid in cids {
        assert!(shm.cancel_correlation(cid));
    }
    assert_eq!(shm.in_flight(), 0);
    assert_eq!(shm.worker_in_flight(0), 0);
}

#[tokio::test]
async fn immediate_correlation_cancellation_shm_and_bridge() {
    use vertebra_core::transport::ring_pair::{RingPair, RingPairConfig};

    let pairs: Vec<Arc<RingPair>> = (0..2)
        .map(|_| Arc::new(RingPair::create(RingPairConfig::default()).unwrap()))
        .collect();
    let shm = ShmDispatcher::new(pairs, 64, DEFAULT_STREAM_QUEUE_DEPTH);

    let (req, rx) = make_pending_request(11, "/taskz", bytes::Bytes::new());
    let cid = shm
        .dispatch_to_worker(1, req)
        .expect("dispatch_to_worker should succeed");
    assert_eq!(shm.in_flight(), 1);
    assert_eq!(shm.worker_in_flight(1), 1);

    assert!(shm.cancel_correlation(cid));
    assert_eq!(shm.in_flight(), 0);
    assert_eq!(shm.worker_in_flight(1), 0);
    assert!(!shm.cancel_correlation(cid));
    assert!(rx.await.is_err());

    let bridge = BridgeCorrelation::with_capacity(64);
    let (b_tx, b_rx) = oneshot::channel();
    let b_cid = bridge
        .register_pending(b_tx)
        .expect("register_pending should succeed");
    assert_eq!(bridge.in_flight(), 1);

    assert!(bridge.cancel_correlation(b_cid));
    assert_eq!(bridge.in_flight(), 0);
    assert!(!bridge.cancel_correlation(b_cid));
    assert!(b_rx.await.is_err());
}

type ReceivedPublication = (String, bytes::Bytes, Option<String>);

struct PubSubReaderHarness {
    pair: Arc<vertebra_core::transport::ring_pair::RingPair>,
    shm: Arc<ShmDispatcher>,
    received: Arc<std::sync::Mutex<Vec<ReceivedPublication>>>,
    shutdown: tokio_util::sync::CancellationToken,
    reader: tokio::task::JoinHandle<()>,
}

impl PubSubReaderHarness {
    fn start() -> Self {
        use vertebra_core::transport::ring_pair::{RingPair, RingPairConfig};

        let pair = Arc::new(RingPair::create(RingPairConfig::default()).unwrap());
        let shm = ShmDispatcher::new(vec![Arc::clone(&pair)], 128, DEFAULT_STREAM_QUEUE_DEPTH);
        let received = Arc::new(std::sync::Mutex::new(Vec::new()));
        let sink_received = Arc::clone(&received);
        shm.set_pubsub_sink(Arc::new(
            move |topic: &str, payload: bytes::Bytes, key: Option<&str>| {
                sink_received.lock().unwrap().push((
                    topic.to_owned(),
                    payload,
                    key.map(str::to_owned),
                ));
            },
        ));
        let shutdown = tokio_util::sync::CancellationToken::new();
        let reader = super::shm_reader::spawn_response_readers(
            vec![Arc::clone(&pair)],
            Arc::new(Dispatcher::from_shm(Arc::clone(&shm))),
            shutdown.clone(),
        );
        Self {
            pair,
            shm,
            received,
            shutdown,
            reader,
        }
    }

    async fn wait_for(&self, count: usize) -> Vec<ReceivedPublication> {
        tokio::time::timeout(std::time::Duration::from_secs(60), async {
            loop {
                if self.received.lock().unwrap().len() >= count {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(2)).await;
            }
        })
        .await
        .expect("publications should reach the sink");
        self.received.lock().unwrap().clone()
    }

    async fn stop(self) {
        self.shutdown.cancel();
        tokio::time::timeout(std::time::Duration::from_secs(10), self.reader)
            .await
            .unwrap()
            .unwrap();
    }
}

fn send_pubsub_chunks(
    pair: &vertebra_core::transport::ring_pair::RingPair,
    message: &[u8],
    chunk_len: usize,
) {
    use vertebra_core::ipc::{FLAG_FINAL, FLAG_STREAMING, PUBSUB_STREAM_ID};

    let mut chunks = message.chunks(chunk_len.max(1)).peekable();
    if chunks.peek().is_none() {
        pair.send_stream_frame_blocking(PUBSUB_STREAM_ID, 0, FLAG_STREAMING | FLAG_FINAL, b"", b"")
            .unwrap();
    }
    while let Some(chunk) = chunks.next() {
        let flags = if chunks.peek().is_none() {
            FLAG_STREAMING | FLAG_FINAL
        } else {
            FLAG_STREAMING
        };
        pair.send_stream_frame_blocking(PUBSUB_STREAM_ID, 0, flags, b"", chunk)
            .unwrap();
        pair.response_notifier.notify().unwrap();
    }
    pair.response_notifier.notify().unwrap();
}

fn publish_pubsub_message(
    pair: &vertebra_core::transport::ring_pair::RingPair,
    topic: &str,
    payload: &[u8],
    key: Option<&str>,
) {
    let message = vertebra_core::ipc::encode_pubsub_message(
        topic,
        payload,
        key,
        vertebra_core::ipc::MAX_PUBSUB_MESSAGE_BYTES,
    )
    .unwrap();
    send_pubsub_chunks(pair, &message, pair.max_stream_frame_payload());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pubsub_stream_frames_reassemble_and_reach_sink() {
    let harness = PubSubReaderHarness::start();
    let payload: Vec<u8> = (0..5 * 1024).map(|i| (i % 251) as u8).collect();
    let message = vertebra_core::ipc::encode_pubsub_message(
        "orders.created",
        &payload,
        Some("idem-1"),
        vertebra_core::ipc::MAX_PUBSUB_MESSAGE_BYTES,
    )
    .unwrap();
    send_pubsub_chunks(&harness.pair, &message, message.len().div_ceil(3));

    let received = harness.wait_for(1).await;
    assert_eq!(
        received,
        vec![(
            "orders.created".to_owned(),
            bytes::Bytes::from(payload),
            Some("idem-1".to_owned())
        )]
    );
    harness.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pubsub_stream_preserves_order_across_sizes() {
    let harness = PubSubReaderHarness::start();
    let sizes: Vec<usize> = (0..200)
        .map(|i| if i % 2 == 0 { 64 } else { 64 * 1024 })
        .collect();
    let pair = Arc::clone(&harness.pair);
    let producer_sizes = sizes.clone();
    let producer = tokio::task::spawn_blocking(move || {
        for (index, size) in producer_sizes.into_iter().enumerate() {
            let mut payload = vec![(index % 251) as u8; size];
            payload[..8].copy_from_slice(&(index as u64).to_le_bytes());
            publish_pubsub_message(&pair, "room", &payload, None);
        }
    });

    let received = harness.wait_for(sizes.len()).await;
    producer.await.unwrap();
    assert_eq!(received.len(), sizes.len());
    for (index, ((topic, payload, key), size)) in received.iter().zip(&sizes).enumerate() {
        assert_eq!(topic, "room");
        assert_eq!(key, &None);
        assert_eq!(payload.len(), *size, "message {index} has the wrong size");
        assert_eq!(payload[..8], (index as u64).to_le_bytes());
        assert!(payload[8..].iter().all(|byte| *byte == (index % 251) as u8));
    }
    harness.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pubsub_stream_does_not_reach_stream_pumps() {
    use vertebra_core::ipc::{FLAG_FINAL, FLAG_HEADERS_SENT, FLAG_STREAMING};

    let harness = PubSubReaderHarness::start();
    let (request, reply_rx) = make_pending_request(7, "/stream", bytes::Bytes::new());
    assert_eq!(
        harness.shm.dispatch_shm_vec_from_shard_with_scratch(
            None,
            &mut vec![request],
            &mut ShmDispatchScratch::default()
        ),
        1
    );
    let mut buf = vec![0u8; harness.pair.request_ring.payload_capacity()];
    let len = harness.pair.request_ring.try_recv(&mut buf).unwrap();
    let id = vertebra_core::transport::BatchSnapshot::deserialize_from(&buf[..len])
        .unwrap()
        .node(0)
        .correlation_id;

    harness
        .pair
        .send_stream_frame(id, 200, FLAG_STREAMING | FLAG_HEADERS_SENT, b"", b"a")
        .unwrap();
    publish_pubsub_message(&harness.pair, "room", &vec![7u8; 100 * 1024], None);
    harness
        .pair
        .send_stream_frame(id, 200, FLAG_STREAMING, b"", b"b")
        .unwrap();
    publish_pubsub_message(&harness.pair, "room", b"small", None);
    harness
        .pair
        .send_stream_frame(id, 200, FLAG_STREAMING | FLAG_FINAL, b"", b"c")
        .unwrap();
    harness.pair.response_notifier.notify().unwrap();

    let received = harness.wait_for(2).await;
    assert_eq!(received[0].1.len(), 100 * 1024);
    assert_eq!(received[1].1.as_ref(), b"small");

    let mut pending = tokio::time::timeout(std::time::Duration::from_secs(30), reply_rx)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(pending.status, 200);
    let mut body = pending.body.to_vec();
    let mut stream = pending
        .stream_rx
        .take()
        .expect("streaming response")
        .into_inner();
    while let Some(Ok(frame)) =
        tokio::time::timeout(std::time::Duration::from_secs(30), stream.recv())
            .await
            .unwrap()
    {
        if let Ok(data) = frame.into_data() {
            body.extend_from_slice(&data);
        }
    }
    assert_eq!(body, b"abc");
    assert_eq!(harness.shm.active_streams(), 0);
    assert_eq!(harness.received.lock().unwrap().len(), 2);
    harness.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn oversized_pubsub_message_is_dropped_and_reader_recovers() {
    let harness = PubSubReaderHarness::start();
    let pair = Arc::clone(&harness.pair);
    let producer = tokio::task::spawn_blocking(move || {
        publish_pubsub_message(&pair, "room", b"before", None);
        let mut oversized = vec![4, 0, 0, 0];
        oversized.extend_from_slice(b"room");
        oversized.resize(vertebra_core::ipc::MAX_PUBSUB_MESSAGE_BYTES + 1, 1);
        send_pubsub_chunks(&pair, &oversized, pair.max_stream_frame_payload());
        send_pubsub_chunks(&pair, &[1, 0, 0], 16);
        publish_pubsub_message(&pair, "room", b"after", Some("k"));
    });

    let received = harness.wait_for(2).await;
    producer.await.unwrap();
    assert_eq!(
        received,
        vec![
            (
                "room".to_owned(),
                bytes::Bytes::from_static(b"before"),
                None
            ),
            (
                "room".to_owned(),
                bytes::Bytes::from_static(b"after"),
                Some("k".to_owned())
            ),
        ]
    );
    harness.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pubsub_stream_without_sink_drops_messages_and_keeps_reading() {
    use vertebra_core::transport::ring_pair::{RingPair, RingPairConfig};

    let pair = Arc::new(RingPair::create(RingPairConfig::default()).unwrap());
    let shm = ShmDispatcher::new(vec![Arc::clone(&pair)], 128, DEFAULT_STREAM_QUEUE_DEPTH);
    assert!(shm.pubsub_sink().is_none());
    let shutdown = tokio_util::sync::CancellationToken::new();
    let reader = super::shm_reader::spawn_response_readers(
        vec![Arc::clone(&pair)],
        Arc::new(Dispatcher::from_shm(Arc::clone(&shm))),
        shutdown.clone(),
    );
    publish_pubsub_message(&pair, "room", b"dropped", None);

    let (request, reply_rx) = make_pending_request(7, "/unary", bytes::Bytes::new());
    assert_eq!(
        shm.dispatch_shm_vec_from_shard_with_scratch(
            None,
            &mut vec![request],
            &mut ShmDispatchScratch::default()
        ),
        1
    );
    let mut buf = vec![0u8; pair.request_ring.payload_capacity()];
    let len = pair.request_ring.try_recv(&mut buf).unwrap();
    let id = vertebra_core::transport::BatchSnapshot::deserialize_from(&buf[..len])
        .unwrap()
        .node(0)
        .correlation_id;
    pair.response_rings
        .send_response(id, 201, b"", b"ok")
        .unwrap();
    pair.response_notifier.notify().unwrap();
    let unary = tokio::time::timeout(std::time::Duration::from_secs(30), reply_rx)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(unary.status, 201);
    assert_eq!(shm.active_streams(), 0);

    shutdown.cancel();
    tokio::time::timeout(std::time::Duration::from_secs(10), reader)
        .await
        .unwrap()
        .unwrap();
}

#[test]
fn shm_dispatch_carries_tls_into_each_transport_node() {
    use vertebra_core::protocol::flags::TLS;
    use vertebra_core::transport::BatchSnapshot;
    use vertebra_core::transport::ring_pair::{RingPair, RingPairConfig};

    let pair = Arc::new(RingPair::create(RingPairConfig::default()).unwrap());
    let shm = ShmDispatcher::new(vec![Arc::clone(&pair)], 64, DEFAULT_STREAM_QUEUE_DEPTH);
    for (secure, path) in [(true, "/secure"), (false, "/plain")] {
        let (mut req, _rx) = make_pending_request(7, path, bytes::Bytes::new());
        req.flags = if secure { TLS } else { 0 };
        shm.dispatch_to_worker(0, req).expect("targeted dispatch");
        let view = pair
            .request_ring
            .try_recv_view()
            .expect("dispatched request");
        let snap = BatchSnapshot::from_mpmc_slot(view).unwrap();
        assert_eq!(snap.path(0), path);
        assert_eq!(snap.node(0).is_tls(), secure, "{path}");
    }

    let dispatcher = Dispatcher::new_shm(vec![Arc::clone(&pair)], 64, DEFAULT_STREAM_QUEUE_DEPTH);
    let (mut secure, _secure_rx) = make_pending_request(8, "/secure", bytes::Bytes::new());
    secure.flags = TLS;
    let (plain, _plain_rx) = make_pending_request(9, "/plain", bytes::Bytes::new());
    let mut requests = vec![secure, plain];
    assert_eq!(dispatcher.dispatch_requests(&mut requests), 2);
    let mut seen = Vec::new();
    while let Ok(view) = pair.request_ring.try_recv_view() {
        let snap = BatchSnapshot::from_mpmc_slot(view).unwrap();
        for index in 0..snap.len() {
            seen.push((snap.path(index).to_owned(), snap.node(index).is_tls()));
        }
    }
    seen.sort();
    assert_eq!(
        seen,
        vec![("/plain".to_owned(), false), ("/secure".to_owned(), true)]
    );
}

#[test]
fn shm_dispatch_carries_router_path_params_after_each_body() {
    use vertebra_core::transport::ring_pair::{RingPair, RingPairConfig};
    use vertebra_core::transport::{BatchSnapshot, encode_path_params, iter_raw_headers};

    let params = encode_path_params([("tenant", "red"), ("task_id", "t%3A1")]);
    let pair = Arc::new(RingPair::create(RingPairConfig::default()).unwrap());
    let shm = ShmDispatcher::new(vec![Arc::clone(&pair)], 64, DEFAULT_STREAM_QUEUE_DEPTH);
    let (mut targeted, _targeted_rx) =
        make_pending_request(3, "/rest/red/tasks/t%3A1", bytes::Bytes::from_static(b"{}"));
    targeted.path_params = params.clone();
    shm.dispatch_to_worker(0, targeted)
        .expect("targeted dispatch");
    let view = pair.request_ring.try_recv_view().expect("targeted request");
    let snap = BatchSnapshot::from_mpmc_slot(view).unwrap();
    assert_eq!(snap.body(0), b"{}");
    assert_eq!(snap.path_params_raw(0), params.as_ref());

    let dispatcher = Dispatcher::new_shm(vec![Arc::clone(&pair)], 64, DEFAULT_STREAM_QUEUE_DEPTH);
    let (mut first, _rx1) = make_pending_request(
        4,
        "/rest/red/tasks/t%3A1?view=full",
        bytes::Bytes::from_static(b"one"),
    );
    first.path_params = params;
    let (second, _rx2) = make_pending_request(5, "/plain", bytes::Bytes::from_static(b"two"));
    let (mut third, _rx3) = make_pending_request(6, "/items/9", bytes::Bytes::new());
    third.path_params = encode_path_params([("item", "9")]);
    let mut requests = vec![first, second, third];
    assert_eq!(dispatcher.dispatch_requests(&mut requests), 3);

    let mut seen = Vec::new();
    while let Ok(view) = pair.request_ring.try_recv_view() {
        let snap = BatchSnapshot::from_mpmc_slot(view).unwrap();
        for index in 0..snap.len() {
            let decoded: Vec<(String, String)> = iter_raw_headers(snap.path_params_raw(index))
                .map(|(name, value)| {
                    (
                        String::from_utf8(name.to_vec()).unwrap(),
                        String::from_utf8(value.to_vec()).unwrap(),
                    )
                })
                .collect();
            seen.push((
                snap.node(index).handler_id,
                snap.path(index).to_owned(),
                snap.body(index).to_vec(),
                decoded,
            ));
        }
    }
    seen.sort();
    let pair_of = |name: &str, value: &str| (name.to_owned(), value.to_owned());
    assert_eq!(
        seen,
        vec![
            (
                4,
                "/rest/red/tasks/t%3A1".to_owned(),
                b"one".to_vec(),
                vec![pair_of("tenant", "red"), pair_of("task_id", "t%3A1")],
            ),
            (5, "/plain".to_owned(), b"two".to_vec(), Vec::new()),
            (
                6,
                "/items/9".to_owned(),
                Vec::new(),
                vec![pair_of("item", "9")]
            ),
        ]
    );
}

mod sse_hub_routing {
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use bytes::Bytes;
    use vertebra_core::bridge::{ResponseStreamFrame, StreamDelivery};
    use vertebra_core::ipc::{
        FLAG_FINAL, FLAG_HEADERS_SENT, FLAG_SSE_ATTACH, FLAG_SSE_PUBLISH, FLAG_STREAMING,
    };
    use vertebra_core::sse_control::{
        AttachRequest, ReplayMode, TopicOp, TopicOpKind, encode_attach_request, encode_topic_op,
    };

    use super::super::ResponseStreamRegistry;
    use crate::body::PendingResponse;
    use crate::sse::{SseHub, SseHubConfig};

    fn publish_frame(op: TopicOp<'_>, data: &'static [u8]) -> ResponseStreamFrame {
        let mut control = Vec::new();
        encode_topic_op(&op, &mut control).unwrap();
        ResponseStreamFrame {
            request_id: 0,
            status: 0,
            flags: FLAG_STREAMING | FLAG_SSE_PUBLISH,
            headers_raw: control.into(),
            body: Bytes::from_static(data),
        }
    }

    fn event_frame(topic: &str, id: &str, data: &'static [u8]) -> ResponseStreamFrame {
        let mut op = TopicOp::new(TopicOpKind::Event, topic);
        op.id = id;
        publish_frame(op, data)
    }

    fn attach_frame(request_id: u64, req: &AttachRequest<'_>) -> ResponseStreamFrame {
        let mut body = Vec::new();
        encode_attach_request(req, &mut body).unwrap();
        ResponseStreamFrame {
            request_id,
            status: 200,
            flags: FLAG_STREAMING | FLAG_HEADERS_SENT | FLAG_FINAL | FLAG_SSE_ATTACH,
            headers_raw: Bytes::new(),
            body: body.into(),
        }
    }

    type Captured = Arc<Mutex<Option<(u64, PendingResponse)>>>;

    fn capture() -> (Captured, impl FnOnce(u64, PendingResponse) -> bool) {
        let slot: Captured = Arc::new(Mutex::new(None));
        let writer = Arc::clone(&slot);
        (slot, move |id, response| {
            *writer.lock().unwrap() = Some((id, response));
            true
        })
    }

    fn take(slot: &Captured) -> PendingResponse {
        slot.lock().unwrap().take().expect("completed").1
    }

    async fn first_data(response: &mut PendingResponse) -> Bytes {
        let mut rx = response.stream_rx.take().expect("streaming").into_inner();
        tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .unwrap()
            .unwrap()
            .unwrap()
            .into_data()
            .unwrap()
    }

    fn hub() -> Arc<SseHub> {
        Arc::new(SseHub::with_config(SseHubConfig::default()))
    }

    #[tokio::test]
    async fn registry_routes_publish_then_attach_through_hub() {
        let registry = ResponseStreamRegistry::default();
        assert!(registry.bind_hub(hub()));
        assert!(!registry.bind_hub(hub()));
        let noop = |_: u64, _: PendingResponse| true;
        let mut configure = TopicOp::new(TopicOpKind::Configure, "t");
        configure.owner = "o";
        assert_eq!(
            registry.deliver(publish_frame(configure, b""), noop).await,
            StreamDelivery::Accepted
        );
        registry
            .deliver(event_frame("t", "1", b"hello"), noop)
            .await;
        let mut req = AttachRequest::new("t");
        req.owner = "o";
        req.replay = ReplayMode::Retained;
        let (slot, complete) = capture();
        assert_eq!(
            registry.deliver(attach_frame(9, &req), complete).await,
            StreamDelivery::Accepted
        );
        let mut response = take(&slot);
        assert_eq!(response.status, 200);
        assert_eq!(
            &first_data(&mut response).await[..],
            b"id: 1\ndata: hello\n\n"
        );
        assert_eq!(registry.active_streams(), 0);
    }

    #[tokio::test]
    async fn registry_attach_rejection_completes_unary_with_caller_status() {
        let registry = ResponseStreamRegistry::default();
        registry.bind_hub(hub());
        let mut req = AttachRequest::new("t");
        req.owner = "o";
        req.max_owner_streams = 1;
        req.reject_status = 429;
        req.reject_body = b"{\"full\":true}";
        let (first, complete) = capture();
        registry.deliver(attach_frame(1, &req), complete).await;
        let _held = take(&first);
        let (second, complete) = capture();
        registry.deliver(attach_frame(2, &req), complete).await;
        let response = take(&second);
        assert_eq!(response.status, 429);
        assert_eq!(&response.body[..], b"{\"full\":true}");
        assert!(response.stream_rx.is_none());
    }

    #[tokio::test]
    async fn registry_without_hub_completes_attach_with_503_and_drops_publish() {
        let registry = ResponseStreamRegistry::default();
        assert_eq!(
            registry
                .deliver(event_frame("t", "1", b"x"), |_, _| true)
                .await,
            StreamDelivery::Accepted
        );
        let (slot, complete) = capture();
        registry
            .deliver(attach_frame(3, &AttachRequest::new("t")), complete)
            .await;
        assert_eq!(take(&slot).status, 503);
    }

    #[tokio::test]
    async fn undecodable_attach_completes_with_500() {
        let registry = ResponseStreamRegistry::default();
        registry.bind_hub(hub());
        let mut frame = attach_frame(4, &AttachRequest::new("t"));
        frame.body = Bytes::from_static(b"\x09junk");
        let (slot, complete) = capture();
        registry.deliver(frame, complete).await;
        assert_eq!(take(&slot).status, 500);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn deliver_blocking_applies_publish_and_attach_outside_tokio() {
        let registry = Arc::new(ResponseStreamRegistry::default());
        registry.bind_hub(hub());
        let worker = Arc::clone(&registry);
        let mut response = tokio::task::spawn_blocking(move || {
            std::thread::scope(|scope| {
                scope
                    .spawn(|| {
                        worker.deliver_blocking(
                            publish_frame(TopicOp::new(TopicOpKind::Configure, "t"), b""),
                            |_, _| true,
                        );
                        assert_eq!(
                            worker.deliver_blocking(event_frame("t", "1", b"a"), |_, _| true),
                            StreamDelivery::Accepted
                        );
                        let mut req = AttachRequest::new("t");
                        req.replay = ReplayMode::Retained;
                        let (slot, complete) = capture();
                        worker.deliver_blocking(attach_frame(5, &req), complete);
                        take(&slot)
                    })
                    .join()
                    .unwrap()
            })
        })
        .await
        .unwrap();
        assert_eq!(&first_data(&mut response).await[..], b"id: 1\ndata: a\n\n");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn shm_reader_forwards_publish_frames_in_order() {
        use vertebra_core::transport::ring_pair::{RingPair, RingPairConfig};

        let pair = Arc::new(RingPair::create(RingPairConfig::default()).unwrap());
        let shm = super::ShmDispatcher::new(
            vec![Arc::clone(&pair)],
            128,
            super::DEFAULT_STREAM_QUEUE_DEPTH,
        );
        assert!(shm.bind_sse_hub(hub()));
        let shutdown = tokio_util::sync::CancellationToken::new();
        let reader = super::super::shm_reader::spawn_response_readers(
            vec![Arc::clone(&pair)],
            Arc::new(super::Dispatcher::from_shm(Arc::clone(&shm))),
            shutdown.clone(),
        );
        let (request, reply_rx) = super::make_pending_request(7, "/hub", Bytes::new());
        assert_eq!(
            shm.dispatch_shm_vec_from_shard_with_scratch(
                None,
                &mut vec![request],
                &mut super::ShmDispatchScratch::default()
            ),
            1
        );
        let mut buf = vec![0u8; pair.request_ring.payload_capacity()];
        let len = pair.request_ring.try_recv(&mut buf).unwrap();
        let id = vertebra_core::transport::BatchSnapshot::deserialize_from(&buf[..len])
            .unwrap()
            .node(0)
            .correlation_id;

        let producer_pair = Arc::clone(&pair);
        let producer = tokio::task::spawn_blocking(move || {
            let send = |frame: ResponseStreamFrame| {
                producer_pair
                    .send_stream_frame_blocking(
                        frame.request_id,
                        frame.status,
                        frame.flags,
                        &frame.headers_raw,
                        &frame.body,
                    )
                    .unwrap();
                producer_pair.response_notifier.notify().unwrap();
            };
            send(publish_frame(
                TopicOp::new(TopicOpKind::Configure, "t"),
                b"",
            ));
            let mut req = AttachRequest::new("t");
            req.replay = ReplayMode::Retained;
            let ids: Vec<String> = (1..=300).map(|n| n.to_string()).collect();
            for event_id in &ids[..150] {
                let mut op = TopicOp::new(TopicOpKind::Event, "t");
                op.id = event_id;
                let mut control = Vec::new();
                encode_topic_op(&op, &mut control).unwrap();
                producer_pair
                    .send_stream_frame_blocking(
                        0,
                        0,
                        FLAG_STREAMING | FLAG_SSE_PUBLISH,
                        &control,
                        b"x",
                    )
                    .unwrap();
                producer_pair.response_notifier.notify().unwrap();
            }
            send(attach_frame(id, &req));
            for event_id in &ids[150..] {
                let mut op = TopicOp::new(TopicOpKind::Event, "t");
                op.id = event_id;
                if event_id == "300" {
                    op.kind = TopicOpKind::Terminal;
                }
                let mut control = Vec::new();
                encode_topic_op(&op, &mut control).unwrap();
                producer_pair
                    .send_stream_frame_blocking(
                        0,
                        0,
                        FLAG_STREAMING | FLAG_SSE_PUBLISH,
                        &control,
                        b"x",
                    )
                    .unwrap();
                producer_pair.response_notifier.notify().unwrap();
            }
            producer_pair.response_notifier.notify().unwrap();
        });

        let mut pending = tokio::time::timeout(Duration::from_secs(30), reply_rx)
            .await
            .unwrap()
            .unwrap();
        let mut rx = pending.stream_rx.take().expect("hub stream").into_inner();
        let mut seen = Vec::new();
        while let Some(Ok(frame)) = tokio::time::timeout(Duration::from_secs(30), rx.recv())
            .await
            .unwrap()
        {
            seen.push(frame.into_data().unwrap());
        }
        producer.await.unwrap();
        assert_eq!(seen.len(), 300);
        for (index, frame) in seen.iter().enumerate() {
            assert_eq!(
                frame,
                &Bytes::from(format!("id: {}\ndata: x\n\n", index + 1))
            );
        }
        shutdown.cancel();
        tokio::time::timeout(Duration::from_secs(10), reader)
            .await
            .unwrap()
            .unwrap();
    }
}

#[test]
fn bridge_dispatcher_round_trips_custom_method_propfind() {
    use std::time::Duration;

    use bytes::Bytes;
    use vertebra_core::transport::{METHOD_TAG_CUSTOM, method_tag_from_str};

    let guard = super::bridge::tests::lock_test_bridge();
    let bridge = guard.bridge;
    let dispatcher = Dispatcher::new(DEFAULT_STREAM_QUEUE_DEPTH);

    let (tx_batch, _rx_batch) = oneshot::channel();
    let mut requests = vec![PendingRequest {
        handler_id: 42,
        method_tag: method_tag_from_str("PROPFIND"),
        http_version_tag: 1,
        flags: 0,
        path_and_query: PathAndQuery::from_static("/dav/items"),
        headers_mp: Bytes::new(),
        body: Bytes::new(),
        path_params: Bytes::new(),
        peer_addr: Some("127.0.0.1:8080".parse().unwrap()),
        custom_method: Bytes::from_static(b"PROPFIND"),
        reply: tx_batch,
    }];
    assert_eq!(dispatcher.dispatch_requests(&mut requests), 1);

    let snap = bridge
        .poll_batch(Duration::from_millis(100))
        .expect("bridge batch delivered");
    assert_eq!(snap.len(), 1);
    assert_eq!(snap.node(0).method_tag, METHOD_TAG_CUSTOM);
    assert_eq!(snap.node(0).custom_method_len, 8);
    assert_eq!(snap.method(0), "PROPFIND");

    let (tx_single, _rx_single) = oneshot::channel();
    let single_req = PendingRequest {
        handler_id: 43,
        method_tag: METHOD_TAG_CUSTOM,
        http_version_tag: 2,
        flags: 0,
        path_and_query: PathAndQuery::from_static("/dav/single"),
        headers_mp: Bytes::new(),
        body: Bytes::new(),
        path_params: Bytes::new(),
        peer_addr: None,
        custom_method: Bytes::from_static(b"PROPFIND"),
        reply: tx_single,
    };
    match dispatcher.backend() {
        DispatchBackend::Bridge(corr) => {
            assert!(corr.dispatch_single(single_req).is_some());
        }
        _ => panic!("expected bridge backend"),
    }
    let single_snap = bridge
        .poll_batch(Duration::from_millis(100))
        .expect("bridge single batch delivered");
    assert_eq!(single_snap.len(), 1);
    assert_eq!(single_snap.node(0).method_tag, METHOD_TAG_CUSTOM);
    assert_eq!(single_snap.method(0), "PROPFIND");
}

#[test]
fn shm_dispatcher_round_trips_custom_method_purge_and_standard_methods() {
    use bytes::Bytes;
    use vertebra_core::transport::ring_pair::{RingPair, RingPairConfig};
    use vertebra_core::transport::{
        BatchSnapshot, METHOD_TAG_CUSTOM, PEER_ADDR_V4_LEN, TransportNode, method_tag_from_str,
    };

    let pair = Arc::new(RingPair::create(RingPairConfig::default()).unwrap());
    let shm = ShmDispatcher::new(vec![Arc::clone(&pair)], 64, DEFAULT_STREAM_QUEUE_DEPTH);
    let dispatcher = Dispatcher::from_shm(Arc::clone(&shm));

    let (tx_purge, _rx_purge) = oneshot::channel();
    let mut custom_batch = vec![PendingRequest {
        handler_id: 101,
        method_tag: method_tag_from_str("PURGE"),
        http_version_tag: 1,
        flags: 0,
        path_and_query: PathAndQuery::from_static("/cache/key"),
        headers_mp: Bytes::new(),
        body: Bytes::from_static(b"ok"),
        path_params: Bytes::new(),
        peer_addr: Some("127.0.0.1:4321".parse().unwrap()),
        custom_method: Bytes::from_static(b"PURGE"),
        reply: tx_purge,
    }];
    assert_eq!(dispatcher.dispatch_requests(&mut custom_batch), 1);

    let mut buf = vec![0u8; pair.request_ring.payload_capacity()];
    let len = pair.request_ring.try_recv(&mut buf).expect("recv PURGE");
    let expected_purge_len =
        16 + std::mem::size_of::<TransportNode>() + "/cache/key".len() + 2 + PEER_ADDR_V4_LEN + 5;
    assert_eq!(len, expected_purge_len);
    let snap = BatchSnapshot::deserialize_from(&buf[..len]).expect("deserialize PURGE");
    assert_eq!(snap.len(), 1);
    assert_eq!(snap.node(0).method_tag, METHOD_TAG_CUSTOM);
    assert_eq!(snap.node(0).custom_method_len, 5);
    assert_eq!(snap.method(0), "PURGE");
    assert_eq!(snap.peer_addr(0), Some("127.0.0.1:4321".parse().unwrap()));

    let (tx_single, _rx_single) = oneshot::channel();
    let single_cid = shm
        .dispatch_to_worker(
            0,
            PendingRequest {
                handler_id: 102,
                method_tag: METHOD_TAG_CUSTOM,
                http_version_tag: 1,
                flags: 0,
                path_and_query: PathAndQuery::from_static("/cache/single"),
                headers_mp: Bytes::new(),
                body: Bytes::new(),
                path_params: Bytes::new(),
                peer_addr: Some("127.0.0.1:4322".parse().unwrap()),
                custom_method: Bytes::from_static(b"PURGE"),
                reply: tx_single,
            },
        )
        .expect("dispatch_to_worker PURGE");
    assert!(single_cid > 0);
    let single_len = pair
        .request_ring
        .try_recv(&mut buf)
        .expect("recv single PURGE");
    let single_snap =
        BatchSnapshot::deserialize_from(&buf[..single_len]).expect("deserialize single PURGE");
    assert_eq!(single_snap.node(0).method_tag, METHOD_TAG_CUSTOM);
    assert_eq!(single_snap.node(0).custom_method_len, 5);
    assert_eq!(single_snap.method(0), "PURGE");

    let cases = [
        ("GET", 0u8, "/g"),
        ("TRACE", 7u8, "/t"),
        ("CONNECT", 8u8, "/c"),
    ];
    let mut std_batch = Vec::with_capacity(cases.len());
    let mut _rxs = Vec::with_capacity(cases.len());
    for (idx, &(name, expected_tag, path)) in cases.iter().enumerate() {
        let tag = method_tag_from_str(name);
        assert_eq!(tag, expected_tag);
        let (tx, rx) = oneshot::channel();
        std_batch.push(PendingRequest {
            handler_id: 200 + idx as u64,
            method_tag: tag,
            http_version_tag: 1,
            flags: 0,
            path_and_query: PathAndQuery::from_static(path),
            headers_mp: Bytes::new(),
            body: Bytes::new(),
            path_params: Bytes::new(),
            peer_addr: None,
            custom_method: Bytes::new(),
            reply: tx,
        });
        _rxs.push(rx);
    }
    assert_eq!(dispatcher.dispatch_requests(&mut std_batch), 3);

    let std_len = pair
        .request_ring
        .try_recv(&mut buf)
        .expect("recv standard batch");
    let expected_std_len = 16 + 3 * std::mem::size_of::<TransportNode>() + 2 + 2 + 2;
    assert_eq!(std_len, expected_std_len);
    let std_snap =
        BatchSnapshot::deserialize_from(&buf[..std_len]).expect("deserialize standard batch");
    assert_eq!(std_snap.len(), 3);
    for (idx, &(name, expected_tag, _)) in cases.iter().enumerate() {
        assert_eq!(std_snap.node(idx).method_tag, expected_tag);
        assert_eq!(std_snap.node(idx).custom_method_len, 0);
        assert_eq!(std_snap.method(idx), name);
    }
}

#[tokio::test]
async fn shm_reader_pooled_drain_scratch_reuses_buffers_across_sequential_drains() {
    use bytes::Bytes;
    use std::sync::Mutex;
    use tokio_util::sync::CancellationToken;
    use vertebra_core::ipc::{
        FLAG_FINAL, FLAG_HEADERS_SENT, FLAG_STREAMING, MAX_PUBSUB_MESSAGE_BYTES, PUBSUB_STREAM_ID,
        encode_pubsub_message,
    };
    use vertebra_core::transport::ring_pair::{RingPair, RingPairConfig};

    use super::shm_reader::{DrainScratch, PubSubAssembler, StreamPumpTable, drain_worker};

    let pair = Arc::new(RingPair::create(RingPairConfig::default()).unwrap());
    let shm = ShmDispatcher::new(vec![Arc::clone(&pair)], 128, 8);
    let received_pubsub: Arc<Mutex<Vec<(String, Bytes)>>> = Arc::new(Mutex::new(Vec::new()));
    let pubsub_sink_ref = Arc::clone(&received_pubsub);
    shm.set_pubsub_sink(Arc::new(move |topic, payload, _idempotency| {
        pubsub_sink_ref
            .lock()
            .unwrap()
            .push((topic.to_owned(), payload));
    }));
    let dispatcher = Arc::new(Dispatcher::from_shm(Arc::clone(&shm)));
    let shutdown = CancellationToken::new();
    let mut streams = StreamPumpTable::default();
    let mut publications = PubSubAssembler::default();
    let mut scratch = DrainScratch::default();

    // Drain 1: unary burst including empty headers/body + non-empty headers/body
    let mut rxs = Vec::new();
    let mut cids = Vec::new();
    for i in 0..4u64 {
        let (tx, rx) = oneshot::channel();
        let mut batch = vec![PendingRequest {
            handler_id: 500 + i,
            method_tag: 0,
            http_version_tag: 1,
            flags: 0,
            path_and_query: PathAndQuery::from_static("/pooled"),
            headers_mp: Bytes::new(),
            body: Bytes::new(),
            path_params: Bytes::new(),
            peer_addr: None,
            custom_method: Bytes::new(),
            reply: tx,
        }];
        assert_eq!(dispatcher.dispatch_requests(&mut batch), 1);
        let mut req_buf = vec![0u8; pair.request_ring.payload_capacity()];
        let len = pair.request_ring.try_recv(&mut req_buf).unwrap();
        let snap = vertebra_core::transport::BatchSnapshot::deserialize_from(&req_buf[..len])
            .expect("snapshot");
        cids.push(snap.node(0).correlation_id);
        rxs.push(rx);
    }

    // Frame 0: empty headers and empty body (zero-alloc Bytes::new() path)
    pair.response_rings
        .send_response(cids[0], 204, b"", b"")
        .unwrap();
    // Frames 1..4: non-empty headers and bodies sharing the pooled slab
    for (i, &cid) in cids.iter().enumerate().skip(1) {
        let hdrs = format!("hdr-{i}");
        let body = format!("body-payload-{i}");
        pair.response_rings
            .send_response(cid, 200, hdrs.as_bytes(), body.as_bytes())
            .unwrap();
    }

    assert!(
        drain_worker(
            &pair,
            &dispatcher,
            &shutdown,
            &mut streams,
            &mut publications,
            &mut scratch,
        )
        .await
    );

    let r0 = rxs[0].try_recv().unwrap();
    assert!(
        scratch.completions_capacity() >= 4,
        "DrainScratch.completions capacity must be preserved across batched drains"
    );
    assert_eq!(r0.status, 204);
    assert!(r0.headers_mp.is_empty());
    assert!(r0.body.is_empty());
    for (i, rx) in rxs.iter_mut().enumerate().skip(1) {
        let resp = rx.try_recv().unwrap();
        assert_eq!(resp.status, 200);
        assert_eq!(resp.headers_mp.as_ref(), format!("hdr-{i}").as_bytes());
        assert_eq!(resp.body.as_ref(), format!("body-payload-{i}").as_bytes());
    }

    // Drain 2: streaming response + pubsub publication on the same reused DrainScratch
    let (stream_tx, stream_rx) = oneshot::channel();
    let mut sbatch = vec![PendingRequest {
        handler_id: 600,
        method_tag: 0,
        http_version_tag: 1,
        flags: 0,
        path_and_query: PathAndQuery::from_static("/stream"),
        headers_mp: Bytes::new(),
        body: Bytes::new(),
        path_params: Bytes::new(),
        peer_addr: None,
        custom_method: Bytes::new(),
        reply: stream_tx,
    }];
    assert_eq!(dispatcher.dispatch_requests(&mut sbatch), 1);
    let mut req_buf = vec![0u8; pair.request_ring.payload_capacity()];
    let len = pair.request_ring.try_recv(&mut req_buf).unwrap();
    let snap = vertebra_core::transport::BatchSnapshot::deserialize_from(&req_buf[..len]).unwrap();
    let stream_cid = snap.node(0).correlation_id;

    pair.send_stream_frame(
        stream_cid,
        200,
        FLAG_STREAMING | FLAG_HEADERS_SENT,
        b"",
        b"stream-chunk",
    )
    .unwrap();
    pair.send_stream_frame(stream_cid, 200, FLAG_STREAMING | FLAG_FINAL, b"", b"")
        .unwrap();
    let pub_msg =
        encode_pubsub_message("events", b"hello-pubsub", None, MAX_PUBSUB_MESSAGE_BYTES).unwrap();
    pair.send_stream_frame(
        PUBSUB_STREAM_ID,
        0,
        FLAG_STREAMING | FLAG_FINAL,
        b"",
        &pub_msg,
    )
    .unwrap();

    assert!(
        drain_worker(
            &pair,
            &dispatcher,
            &shutdown,
            &mut streams,
            &mut publications,
            &mut scratch,
        )
        .await
    );

    let pending_stream = stream_rx.await.unwrap();
    let mut rx = pending_stream.stream_rx.unwrap().into_inner();
    let chunk = rx.recv().await.unwrap().unwrap().into_data().unwrap();
    assert_eq!(chunk, Bytes::from_static(b"stream-chunk"));
    // Streaming and pubsub frames must not share the 64 KiB unary drain slab.
    let chunk_mut = chunk
        .try_into_mut()
        .expect("streaming chunk must own its buffer independently of DrainScratch slab");
    assert_eq!(chunk_mut.capacity(), b"stream-chunk".len());
    assert!(rx.recv().await.is_none());

    let mut pubs = std::mem::take(&mut *received_pubsub.lock().unwrap());
    assert_eq!(
        pubs,
        vec![("events".to_owned(), Bytes::from_static(b"hello-pubsub"))]
    );
    let (_, pub_payload) = pubs.pop().unwrap();
    let pub_mut = pub_payload
        .try_into_mut()
        .expect("pubsub payload must own its buffer independently of DrainScratch slab");
    assert!(pub_mut.capacity() <= pub_msg.len());

    // Drain 3: empty drain returns false without leaking stale scratch state
    assert!(
        !drain_worker(
            &pair,
            &dispatcher,
            &shutdown,
            &mut streams,
            &mut publications,
            &mut scratch,
        )
        .await
    );
}
