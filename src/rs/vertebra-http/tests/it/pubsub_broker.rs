use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use http_body_util::BodyExt;
use vertebra_http::pubsub::{
    PRIVATE_TOPIC_PREFIX, PubSubBroker, ShmBroadcastRing, is_private_topic,
};
use vertebra_http::sse::SseHub;

#[tokio::test]
async fn pubsub_broker_fans_out_to_websocket_and_sse_subscribers_in_o1() {
    let sse_hub = Arc::new(SseHub::new(32, Duration::from_secs(30)));
    let broker = PubSubBroker::new(1, 32, Some(Arc::clone(&sse_hub)), None);

    let mut raw_rx1 = broker.subscribe_raw("orders");
    let mut raw_rx2 = broker.subscribe_raw("orders");
    let mut pattern_rx = broker
        .try_subscribe_pattern("orders.*")
        .expect("pattern subscription");
    let sse_resp = sse_hub
        .try_subscribe_response_with_guard("orders", None, None)
        .expect("subscribe");

    let event_id = broker
        .pubsub_publish("orders", Bytes::from_static(b"{\"order_id\":101}"), None)
        .expect("published event id");
    assert_eq!(event_id, 1);

    assert_eq!(
        raw_rx1.recv().await.unwrap(),
        Bytes::from_static(b"{\"order_id\":101}")
    );
    assert_eq!(
        raw_rx2.recv().await.unwrap(),
        Bytes::from_static(b"{\"order_id\":101}")
    );

    let mut body = sse_resp.into_body();
    let sse_frame = body
        .frame()
        .await
        .expect("sse frame")
        .expect("infallible")
        .into_data()
        .expect("data");
    assert_eq!(
        sse_frame,
        Bytes::from_static(b"id: 1\r\nevent: orders\r\ndata: {\"order_id\":101}\r\n\r\n")
    );

    broker
        .pubsub_publish(
            "orders.created",
            Bytes::from_static(b"{\"order_id\":102}"),
            None,
        )
        .expect("wildcard event id");
    assert_eq!(
        pattern_rx.recv().await.unwrap(),
        Bytes::from_static(b"{\"order_id\":102}")
    );
}

#[test]
fn pubsub_broker_replays_missed_events_after_last_event_id() {
    let broker = PubSubBroker::new(1, 8, None, None);

    for i in 1..=10_u64 {
        broker.pubsub_publish("metrics", Bytes::from(format!("val-{i}")), None);
    }

    let (replayed, _rx) = broker
        .try_subscribe_with_replay("metrics", Some(5))
        .expect("replay subscription");
    let ids: Vec<u64> = replayed.iter().map(|env| env.event_id).collect();
    assert_eq!(ids, vec![6, 7, 8, 9, 10]);
}

#[test]
fn pubsub_broker_deduplicates_1024_idempotency_keys() {
    let broker = PubSubBroker::new(1, 32, None, None);

    let first = broker.pubsub_publish(
        "payments",
        Bytes::from_static(b"charge-1"),
        Some("idem-alpha"),
    );
    assert_eq!(first, Some(1));

    let duplicate = broker.pubsub_publish(
        "payments",
        Bytes::from_static(b"charge-1"),
        Some("idem-alpha"),
    );
    assert_eq!(duplicate, None);

    for idx in 0..1024 {
        let key = format!("idem-fill-{idx}");
        assert!(
            broker
                .pubsub_publish("payments", Bytes::from_static(b"x"), Some(&key))
                .is_some()
        );
    }

    let after_eviction = broker.pubsub_publish(
        "payments",
        Bytes::from_static(b"charge-1-retry"),
        Some("idem-alpha"),
    );
    assert!(after_eviction.is_some());
}

#[tokio::test]
async fn pubsub_broker_forwards_across_workers_via_shm_broadcast_ring() {
    let shm_ring = Arc::new(ShmBroadcastRing::new(64, 4096));
    let sse_worker2 = Arc::new(SseHub::new(16, Duration::from_secs(30)));

    let worker1 = PubSubBroker::new(1, 32, None, Some(Arc::clone(&shm_ring)));
    let worker2 = PubSubBroker::new(
        2,
        32,
        Some(Arc::clone(&sse_worker2)),
        Some(Arc::clone(&shm_ring)),
    );

    let mut worker2_ws_rx = worker2.subscribe_raw("cluster.events");
    let mut worker2_cursor = 0_u64;

    worker1.pubsub_publish(
        "cluster.events",
        Bytes::from_static(b"{\"node\":\"w1\"}"),
        Some("cluster-key-1"),
    );

    let drained = worker2.poll_shm_ring(&mut worker2_cursor);
    assert_eq!(drained, 1);

    let received = worker2_ws_rx.recv().await.unwrap();
    assert_eq!(received, Bytes::from_static(b"{\"node\":\"w1\"}"));

    let mut worker1_cursor = 0_u64;
    let self_drained = worker1.poll_shm_ring(&mut worker1_cursor);
    assert_eq!(self_drained, 0);
}

#[tokio::test]
async fn pubsub_broker_forwards_shm_lease_table_channel_frames_to_subscribers() {
    use tokio_util::sync::CancellationToken;
    use vertebra_core::bridge::SHM_PUBSUB_CHANNEL;
    use vertebra_core::broker::CHAN_MAX_PAYLOAD_BYTES;
    use vertebra_core::broker::ShmLeaseTable;
    use vertebra_core::ipc::encode_pubsub_message;
    use vertebra_core::shm::ShmRegion;

    let size = ShmLeaseTable::required_size_with_statements(4, 2, 16);
    let region = ShmRegion::create(size).expect("shm region");
    let lease_table =
        Arc::new(ShmLeaseTable::init_in_region_with_statements(region, 4, 2, 16).unwrap());

    let sse_hub = Arc::new(SseHub::new(32, Duration::from_secs(30)));
    let broker = Arc::new(PubSubBroker::new(0, 32, Some(Arc::clone(&sse_hub)), None));

    let mut raw_rx = broker.subscribe_raw("orders");
    let sse_resp = sse_hub
        .try_subscribe_response_with_guard("orders", None, None)
        .expect("subscribe");
    let shutdown = CancellationToken::new();
    let forwarder = broker.spawn_shm_channel_forwarder(Arc::clone(&lease_table), shutdown.clone());

    let frame1 =
        encode_pubsub_message("orders", b"{\"id\":42}", Some("k1"), CHAN_MAX_PAYLOAD_BYTES)
            .unwrap();
    let dup_frame =
        encode_pubsub_message("orders", b"{\"id\":42}", Some("k1"), CHAN_MAX_PAYLOAD_BYTES)
            .unwrap();
    let frame2 =
        encode_pubsub_message("orders", b"{\"id\":43}", None, CHAN_MAX_PAYLOAD_BYTES).unwrap();

    assert!(lease_table.publish_channel(SHM_PUBSUB_CHANNEL, &frame1, 1, None));
    assert!(lease_table.publish_channel(SHM_PUBSUB_CHANNEL, &dup_frame, 2, None));
    assert!(lease_table.publish_channel(SHM_PUBSUB_CHANNEL, &frame2, 3, None));

    let msg1 = tokio::time::timeout(Duration::from_secs(2), raw_rx.recv())
        .await
        .expect("timed out waiting for first forwarded frame")
        .unwrap();
    assert_eq!(msg1, Bytes::from_static(b"{\"id\":42}"));

    let msg2 = tokio::time::timeout(Duration::from_secs(2), raw_rx.recv())
        .await
        .expect("timed out waiting for second forwarded frame")
        .unwrap();
    assert_eq!(msg2, Bytes::from_static(b"{\"id\":43}"));

    let mut body = sse_resp.into_body();
    let sse_frame = tokio::time::timeout(Duration::from_secs(2), body.frame())
        .await
        .expect("timed out waiting for forwarded SSE frame")
        .expect("sse frame")
        .expect("infallible")
        .into_data()
        .expect("data");
    assert_eq!(
        sse_frame,
        Bytes::from_static(b"id: 1\r\nevent: orders\r\ndata: {\"id\":42}\r\n\r\n")
    );

    shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(2), forwarder)
        .await
        .expect("forwarder shutdown timeout")
        .expect("forwarder join");
}

#[cfg(unix)]
#[tokio::test]
async fn pubsub_broker_forwards_shm_overflow_channel_frames_to_subscribers() {
    use tokio_util::sync::CancellationToken;
    use vertebra_core::bridge::SHM_PUBSUB_CHANNEL;
    use vertebra_core::broker::{CHAN_MAX_PAYLOAD_BYTES, ShmLeaseTable};
    use vertebra_core::ipc::{decode_shm_pubsub_channel_frame, encode_shm_pubsub_channel_frame};
    use vertebra_core::shm::ShmRegion;

    let size = ShmLeaseTable::required_size_with_statements(4, 2, 16);
    let region = ShmRegion::create(size).expect("shm region");
    let lease_table =
        Arc::new(ShmLeaseTable::init_in_region_with_statements(region, 4, 2, 16).unwrap());

    let sse_hub = Arc::new(SseHub::new(32, Duration::from_secs(30)));
    let broker = Arc::new(PubSubBroker::new(0, 32, Some(Arc::clone(&sse_hub)), None));

    let mut raw_rx = broker.subscribe_raw("orders");
    let sse_resp = sse_hub
        .try_subscribe_response_with_guard("orders", None, None)
        .expect("subscribe");
    let shutdown = CancellationToken::new();
    let forwarder = broker.spawn_shm_channel_forwarder(Arc::clone(&lease_table), shutdown.clone());

    let large_json = format!("{{\"id\":99,\"blob\":\"{}\"}}", "x".repeat(4096));
    let frame = encode_shm_pubsub_channel_frame("orders", large_json.as_bytes(), Some("ovf-1"))
        .expect("encode overflow frame");
    assert!(frame.len() <= CHAN_MAX_PAYLOAD_BYTES);

    let dup_frame = encode_shm_pubsub_channel_frame("orders", large_json.as_bytes(), Some("ovf-1"))
        .expect("encode duplicate overflow frame");

    assert!(lease_table.publish_channel(SHM_PUBSUB_CHANNEL, &frame, 1, None));
    assert!(lease_table.publish_channel(SHM_PUBSUB_CHANNEL, &dup_frame, 2, None));

    let msg = tokio::time::timeout(Duration::from_secs(2), raw_rx.recv())
        .await
        .expect("timed out waiting for forwarded overflow frame")
        .unwrap();
    assert_eq!(msg.as_ref(), large_json.as_bytes());
    assert!(
        tokio::time::timeout(Duration::from_millis(50), raw_rx.recv())
            .await
            .is_err()
    );

    let mut body = sse_resp.into_body();
    let sse_frame = tokio::time::timeout(Duration::from_secs(2), body.frame())
        .await
        .expect("timed out waiting for forwarded overflow SSE frame")
        .expect("sse frame")
        .expect("infallible")
        .into_data()
        .expect("data");
    let expected_sse = format!("id: 1\r\nevent: orders\r\ndata: {large_json}\r\n\r\n");
    assert_eq!(sse_frame.as_ref(), expected_sse.as_bytes());

    assert_eq!(decode_shm_pubsub_channel_frame(&frame), None);
    assert_eq!(decode_shm_pubsub_channel_frame(&dup_frame), None);

    shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(2), forwarder)
        .await
        .expect("forwarder shutdown timeout")
        .expect("forwarder join");
}

#[tokio::test]
async fn private_topics_skip_pattern_and_sse_fanout() {
    use tokio::sync::broadcast::error::TryRecvError;

    let sse_hub = Arc::new(SseHub::new(32, Duration::from_secs(30)));
    let broker = PubSubBroker::new(1, 32, Some(Arc::clone(&sse_hub)), None);
    let room = format!("{PRIVATE_TOPIC_PREFIX}/live:room-1");
    assert!(is_private_topic(&room));
    assert!(!is_private_topic("rt:/live:room-1"));

    let mut all_rx = broker
        .try_subscribe_pattern("*")
        .expect("pattern subscription");
    let mut prefix_rx = broker
        .try_subscribe_pattern(&format!("{PRIVATE_TOPIC_PREFIX}*"))
        .expect("pattern subscription");
    let mut exact_rx = broker
        .try_subscribe_pattern(&room)
        .expect("pattern subscription");
    let mut raw_rx = broker.subscribe_raw(&room);
    let (_, mut envelope_rx) = broker
        .try_subscribe_with_replay(&room, None)
        .expect("replay subscription");
    let mut private_sse = sse_hub
        .try_subscribe_response_with_guard(&room, None, None)
        .expect("subscribe")
        .into_body();
    let mut public_sse = sse_hub
        .try_subscribe_response_with_guard("orders", None, None)
        .expect("subscribe")
        .into_body();

    let frame = Bytes::from_static(&[0x92, 0x03, 0xff, 0xfe]);
    assert_eq!(broker.pubsub_publish(&room, frame.clone(), None), Some(1));
    assert_eq!(raw_rx.recv().await.unwrap(), frame);
    assert_eq!(envelope_rx.recv().await.unwrap().payload, frame);
    let (replayed, _rx) = broker
        .try_subscribe_with_replay(&room, Some(0))
        .expect("replay subscription");
    assert_eq!(replayed.len(), 1);

    broker
        .pubsub_publish("orders", Bytes::from_static(b"public"), None)
        .expect("public event id");
    assert_eq!(all_rx.recv().await.unwrap(), Bytes::from_static(b"public"));
    assert_eq!(all_rx.try_recv(), Err(TryRecvError::Empty));
    assert_eq!(prefix_rx.try_recv(), Err(TryRecvError::Empty));
    assert_eq!(exact_rx.try_recv(), Err(TryRecvError::Empty));

    let public_frame = tokio::time::timeout(Duration::from_secs(10), public_sse.frame())
        .await
        .expect("timed out waiting for the public SSE frame")
        .expect("sse frame")
        .expect("infallible")
        .into_data()
        .expect("data");
    assert_eq!(
        public_frame,
        Bytes::from_static(b"id: 1\r\nevent: orders\r\ndata: public\r\n\r\n")
    );
    assert!(
        tokio::time::timeout(Duration::from_millis(200), private_sse.frame())
            .await
            .is_err(),
        "the SSE hub received a private topic event"
    );
}
