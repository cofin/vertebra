use super::*;
use bytes::Bytes;
use std::thread;

fn make_bridge() -> BatchBridge {
    BatchBridge::new(1)
}

fn inproc(
    method_tag: u8,
    handler_id: u64,
    correlation_id: u64,
    path: &[u8],
    query: Option<&[u8]>,
    headers_raw: &[u8],
    body: &[u8],
) -> InProcessRequest {
    InProcessRequest::new(
        method_tag,
        1,
        handler_id,
        correlation_id,
        Bytes::copy_from_slice(path),
        Bytes::copy_from_slice(query.unwrap_or_default()),
        Bytes::copy_from_slice(headers_raw),
        Bytes::copy_from_slice(body),
        Bytes::new(),
    )
}

fn stream_frame(body: &'static [u8], flags: u16) -> ResponseStreamFrame {
    ResponseStreamFrame {
        request_id: 7,
        status: 200,
        flags,
        headers_raw: bytes::Bytes::new(),
        body: bytes::Bytes::from_static(body),
    }
}

#[test]
fn stream_sink_reports_disconnect_and_preserves_order() {
    use crate::ipc::{FLAG_HEADERS_SENT, FLAG_STREAMING};
    let bridge = make_bridge();
    assert!(matches!(
        bridge.submit_stream_frame(stream_frame(b"a", FLAG_STREAMING | FLAG_HEADERS_SENT)),
        Err(TransportError::Disconnected)
    ));
    let bodies = Arc::new(Mutex::new(Vec::new()));
    let received = bodies.clone();
    bridge.set_stream_sink(Arc::new(move |frame| {
        received.lock().unwrap().push(frame.body);
        StreamDelivery::Accepted
    }));
    for body in [b"a".as_slice(), b"b"] {
        assert_eq!(
            bridge
                .submit_stream_frame(stream_frame(body, FLAG_STREAMING))
                .unwrap(),
            StreamDelivery::Accepted
        );
    }
    assert_eq!(
        *bodies.lock().unwrap(),
        vec![
            bytes::Bytes::from_static(b"a"),
            bytes::Bytes::from_static(b"b")
        ]
    );
    bridge.set_stream_sink(Arc::new(|_| StreamDelivery::Closed));
    assert_eq!(
        bridge
            .submit_stream_frame(stream_frame(b"c", FLAG_STREAMING))
            .unwrap(),
        StreamDelivery::Closed
    );
}

#[test]
fn stream_sink_can_replace_itself_without_locking_unary_delivery() {
    let bridge = Arc::new(make_bridge());
    let weak = Arc::downgrade(&bridge);
    bridge.set_stream_sink(Arc::new(move |_| {
        weak.upgrade()
            .unwrap()
            .set_stream_sink(Arc::new(|_| StreamDelivery::Closed));
        StreamDelivery::Accepted
    }));
    assert_eq!(
        bridge.submit_stream_frame(stream_frame(b"1", 0)).unwrap(),
        StreamDelivery::Accepted
    );
    assert_eq!(
        bridge.submit_stream_frame(stream_frame(b"2", 0)).unwrap(),
        StreamDelivery::Closed
    );
    let unary = Arc::new(Mutex::new(Vec::new()));
    let received = unary.clone();
    bridge.set_response_sink(Arc::new(move |frame| {
        received.lock().unwrap().push(frame.body)
    }));
    bridge
        .submit_response(BridgeResponse {
            request_id: 9,
            status: 200,
            headers_raw: bytes::Bytes::new(),
            body: bytes::Bytes::from_static(b"u"),
        })
        .unwrap();
    assert_eq!(
        *unary.lock().unwrap(),
        vec![bytes::Bytes::from_static(b"u")]
    );
}

#[test]
fn sse_detach_queue_drains_in_order_and_drops_oldest_past_cap() {
    let bridge = make_bridge();
    assert!(bridge.drain_sse_detached().is_empty());
    bridge.push_sse_detached("mcp:a");
    bridge.push_sse_detached("mcp:b");
    assert_eq!(bridge.drain_sse_detached(), vec!["mcp:a", "mcp:b"]);
    assert!(bridge.drain_sse_detached().is_empty());
    for index in 0..=SSE_DETACH_QUEUE_CAP {
        bridge.push_sse_detached(&index.to_string());
    }
    let drained = bridge.drain_sse_detached();
    assert_eq!(drained.len(), SSE_DETACH_QUEUE_CAP);
    assert_eq!(drained[0], "1");
}

#[test]
fn sse_flag_helpers_and_stream_sink_presence() {
    use crate::ipc::{
        FLAG_FINAL, FLAG_HEADERS_SENT, FLAG_SSE_ATTACH, FLAG_SSE_PUBLISH, FLAG_STREAMING,
    };
    let publish = stream_frame(b"data", FLAG_STREAMING | FLAG_SSE_PUBLISH);
    assert!(publish.is_sse_publish() && !publish.is_sse_attach());
    assert!(!publish.is_first());
    let attach = stream_frame(
        b"",
        FLAG_STREAMING | FLAG_HEADERS_SENT | FLAG_FINAL | FLAG_SSE_ATTACH,
    );
    assert!(attach.is_sse_attach() && !attach.is_sse_publish());
    assert!(attach.is_first() && attach.is_terminal());
    let bridge = make_bridge();
    assert!(!bridge.has_stream_sink());
    bridge.set_stream_sink(Arc::new(|_| StreamDelivery::Accepted));
    assert!(bridge.has_stream_sink());
    bridge.clear_stream_sink();
    assert!(!bridge.has_stream_sink());
}

#[test]
fn stream_frame_flags_and_headers_are_exposed() {
    use crate::ipc::{FLAG_ERROR, FLAG_FINAL, FLAG_HEADERS_SENT, FLAG_STREAMING, FLAG_TRAILERS};
    for (flags, expected) in [
        (FLAG_STREAMING, (false, false, false, false)),
        (FLAG_STREAMING | FLAG_ERROR, (false, true, false, true)),
        (
            FLAG_STREAMING | FLAG_HEADERS_SENT | FLAG_FINAL | FLAG_TRAILERS,
            (true, true, true, false),
        ),
    ] {
        let mut frame = stream_frame(b"", flags);
        frame.headers_raw = crate::transport::encode_headers_compact(&[(
            b"content-type".to_vec(),
            b"text/event-stream".to_vec(),
        )])
        .into();
        assert_eq!(
            (
                frame.is_first(),
                frame.is_terminal(),
                frame.has_trailers(),
                frame.is_error()
            ),
            expected
        );
        assert_eq!(
            frame.iter_headers().collect::<Vec<_>>(),
            vec![(b"content-type".as_slice(), b"text/event-stream".as_slice())]
        );
    }
}

#[test]
fn empty_inprocess_batch_returns_error() {
    let bridge = make_bridge();
    let err = bridge.submit_inprocess_batch(Vec::new()).unwrap_err();
    assert!(matches!(err, TransportError::EmptyBatch));
}

#[test]
fn submit_poll_roundtrip() {
    let bridge = make_bridge();
    bridge
        .submit_inprocess_batch(vec![
            inproc(0, 42, 1, b"/hello", None, b"", b""),
            inproc(1, 43, 2, b"/echo", Some(b"q=1"), b"hdr", b"body data"),
        ])
        .unwrap();

    let snapshot = bridge.poll_batch(Duration::from_millis(100)).unwrap();
    assert_eq!(snapshot.len(), 2);

    assert_eq!(snapshot.path(0), "/hello");
    assert_eq!(snapshot.query(0), None);
    assert_eq!(snapshot.body(0), b"");
    assert_eq!(snapshot.node(0).handler_id, 42);
    assert_eq!(snapshot.node(0).correlation_id, 1);
    assert_eq!(snapshot.node(0).method_tag, 0);

    assert_eq!(snapshot.path(1), "/echo");
    assert_eq!(snapshot.query(1), Some("q=1"));
    assert_eq!(snapshot.body(1), b"body data");
    assert_eq!(snapshot.headers_raw(1), b"hdr");
    assert_eq!(snapshot.node(1).handler_id, 43);
}

#[test]
fn poll_timeout_returns_none() {
    let bridge = make_bridge();
    let result = bridge.poll_batch(Duration::from_millis(10));
    assert!(result.is_none());
}

#[tokio::test]
async fn response_roundtrip() {
    let bridge = make_bridge();
    let headers_raw: bytes::Bytes = crate::transport::encode_headers_compact(&[(
        b"content-type".to_vec(),
        b"text/plain".to_vec(),
    )])
    .into();
    let responses = vec![BridgeResponse {
        request_id: 1,
        status: 200,
        headers_raw,
        body: bytes::Bytes::from_static(b"hello world"),
    }];
    bridge.submit_responses(responses).unwrap();

    let received = bridge.recv_responses().await.unwrap();
    assert_eq!(received.len(), 1);
    assert_eq!(received[0].request_id, 1);
    assert_eq!(received[0].status, 200);
    assert_eq!(received[0].body.as_ref(), b"hello world");
    let parsed_headers: Vec<_> = received[0].iter_headers().collect();
    assert_eq!(parsed_headers.len(), 1);
    assert_eq!(
        parsed_headers[0],
        (&b"content-type"[..], &b"text/plain"[..])
    );
}

#[test]
fn consecutive_batches_stay_independent() {
    let bridge = make_bridge();
    bridge
        .submit_inprocess_batch(vec![inproc(0, 1, 1, b"/a", None, b"", b"")])
        .unwrap();
    let snap1 = bridge.poll_batch(Duration::from_millis(100)).unwrap();
    assert_eq!(snap1.len(), 1);

    bridge
        .submit_inprocess_batch(vec![
            inproc(0, 2, 2, b"/b", None, b"", b""),
            inproc(0, 3, 3, b"/c", None, b"", b""),
        ])
        .unwrap();
    let snap2 = bridge.poll_batch(Duration::from_millis(100)).unwrap();
    assert_eq!(snap1.path(0), "/a");
    assert_eq!(snap2.len(), 2);
    assert_eq!(snap2.path(0), "/b");
    assert_eq!(snap2.path(1), "/c");
}

#[test]
fn multiple_batch_cycles() {
    let bridge = make_bridge();
    for cycle in 0..5u64 {
        let requests = (0..3)
            .map(|i| {
                let path = format!("/cycle{cycle}/req{i}");
                inproc(0, i, cycle * 3 + i, path.as_bytes(), None, b"", b"")
            })
            .collect();
        bridge.submit_inprocess_batch(requests).unwrap();
        let snap = bridge.poll_batch(Duration::from_millis(100)).unwrap();
        assert_eq!(snap.len(), 3);
        for i in 0..3 {
            let expected = format!("/cycle{}/req{}", cycle, i);
            assert_eq!(snap.path(i), expected);
        }
    }
}

#[test]
fn submit_with_all_fields() {
    let bridge = make_bridge();

    let mut headers = Vec::new();
    headers.push(4u8);
    headers.extend_from_slice(b"host");
    headers.extend_from_slice(&9u16.to_le_bytes());
    headers.extend_from_slice(b"localhost");

    bridge
        .submit_inprocess_batch(vec![InProcessRequest::new(
            1,
            2,
            999,
            42,
            Bytes::from_static(b"/api/items"),
            Bytes::from_static(b"page=1&limit=10"),
            headers.into(),
            Bytes::from_static(b"request body content"),
            Bytes::new(),
        )])
        .unwrap();

    let snap = bridge.poll_batch(Duration::from_millis(100)).unwrap();
    assert_eq!(snap.len(), 1);
    assert_eq!(snap.path(0), "/api/items");
    assert_eq!(snap.query(0), Some("page=1&limit=10"));
    assert_eq!(snap.body(0), b"request body content");
    assert_eq!(snap.node(0).method_tag, 1);
    assert_eq!(snap.node(0).http_version_tag, 2);
    assert_eq!(snap.node(0).handler_id, 999);
    assert_eq!(snap.node(0).correlation_id, 42);

    let raw = snap.headers_raw(0);
    let decoded = crate::transport::decode_headers_raw(raw);
    assert_eq!(decoded.len(), 1);
    assert_eq!(decoded[0], (b"host".to_vec(), b"localhost".to_vec()));
}

#[test]
fn multi_consumer_poll_batch() {
    use std::sync::atomic::{AtomicUsize, Ordering};

    let bridge = Arc::new(make_bridge());
    let num_batches: u64 = 10;
    let num_consumers = 3;

    // Spawn N consumers first (they block on empty channel).
    let received = Arc::new(AtomicUsize::new(0));
    let handles: Vec<_> = (0..num_consumers)
        .map(|_| {
            let b = Arc::clone(&bridge);
            let r = Arc::clone(&received);
            thread::spawn(move || {
                loop {
                    if b.poll_batch(Duration::from_millis(200)).is_some() {
                        r.fetch_add(1, Ordering::Relaxed);
                    } else {
                        break;
                    }
                }
            })
        })
        .collect();

    for i in 0..num_batches {
        let path = format!("/req{i}");
        bridge
            .submit_inprocess_batch(vec![inproc(0, i, i, path.as_bytes(), None, b"", b"")])
            .unwrap();
    }

    for h in handles {
        h.join().unwrap();
    }
    assert_eq!(received.load(Ordering::Relaxed), num_batches as usize);
}

#[test]
fn queue_64_batches_single_thread_without_deadlock() {
    let (done_tx, done_rx) = std::sync::mpsc::channel();
    thread::spawn(move || {
        let bridge = make_bridge();
        for i in 0..64u64 {
            let path = format!("/batch/{i}");
            bridge
                .submit_inprocess_batch(vec![inproc(
                    0,
                    1,
                    i,
                    path.as_bytes(),
                    None,
                    b"",
                    b"payload",
                )])
                .unwrap();
        }

        let mut polled = 0usize;
        while let Some(snap) = bridge.poll_batch(Duration::from_millis(10)) {
            assert_eq!(snap.len(), 1);
            let corr = snap.node(0).correlation_id;
            bridge
                .submit_responses(vec![BridgeResponse {
                    request_id: corr,
                    status: 200,
                    headers_raw: bytes::Bytes::new(),
                    body: bytes::Bytes::from_static(b"ok"),
                }])
                .unwrap();
            polled += 1;
            if polled == 64 {
                break;
            }
        }
        assert_eq!(polled, 64);

        let mut drained = 0usize;
        while let Some(batch_resps) = bridge.try_recv_responses() {
            drained += batch_resps.len();
        }
        assert_eq!(drained, 64);
        let _ = done_tx.send(());
    });

    done_rx
        .recv_timeout(Duration::from_millis(500))
        .expect("queuing 64 batches and responses on a single thread deadlocked");
}

#[test]
fn inprocess_batch_exceeding_1mib_and_direct_response_sink() {
    let bridge = make_bridge();
    let captured = Arc::new(Mutex::new(Vec::<BridgeResponse>::new()));
    let captured_sink = Arc::clone(&captured);
    bridge.set_response_sink(Arc::new(move |resp| {
        captured_sink.lock().unwrap().push(resp);
    }));

    let payload = bytes::Bytes::from(vec![b'x'; 2 * 1024 * 1024]);
    let headers_raw: bytes::Bytes = crate::transport::encode_headers_compact(&[(
        b"content-type".to_vec(),
        b"application/octet-stream".to_vec(),
    )])
    .into();
    let req = InProcessRequest::new(
        1,
        1,
        777,
        9001,
        bytes::Bytes::from_static(b"/large"),
        bytes::Bytes::from_static(b"stream=0"),
        headers_raw.clone(),
        payload.clone(),
        crate::transport::encode_path_params([("id", "42")]),
    );

    bridge.submit_inprocess_batch(vec![req]).unwrap();

    let snap = bridge.poll_batch(Duration::from_millis(50)).unwrap();
    assert_eq!(snap.len(), 1);
    assert_eq!(snap.node(0).method_tag, 1);
    assert_eq!(snap.node(0).handler_id, 777);
    assert_eq!(snap.node(0).correlation_id, 9001);
    assert_eq!(snap.path(0), "/large");
    assert_eq!(snap.query(0), Some("stream=0"));
    assert_eq!(snap.headers_raw(0), headers_raw.as_ref());
    assert_eq!(snap.body(0).len(), 2 * 1024 * 1024);
    assert_eq!(snap.body_bytes_owned(0), payload);
    assert_eq!(snap.path_params_raw(0), b"\x02id\x02\x0042");

    let mut wire = vec![0u8; snap.serialized_size()];
    let written = snap.serialize_into(&mut wire);
    assert_eq!(written, wire.len());
    let roundtripped = BatchSnapshot::deserialize_from(&wire).unwrap();
    assert_eq!(roundtripped.path(0), "/large");
    assert_eq!(roundtripped.query(0), Some("stream=0"));
    assert_eq!(roundtripped.body(0).len(), 2 * 1024 * 1024);
    assert_eq!(roundtripped.path_params_raw(0), b"\x02id\x02\x0042");

    bridge
        .submit_response(BridgeResponse {
            request_id: 9001,
            status: 201,
            headers_raw,
            body: bytes::Bytes::from_static(b"accepted"),
        })
        .unwrap();

    assert!(bridge.try_recv_responses().is_none());
    let sink_items = captured.lock().unwrap();
    assert_eq!(sink_items.len(), 1);
    assert_eq!(sink_items[0].request_id, 9001);
    assert_eq!(sink_items[0].status, 201);
    assert_eq!(sink_items[0].body.as_ref(), b"accepted");
    drop(sink_items);

    bridge.clear_response_sink();
    bridge
        .submit_response(BridgeResponse {
            request_id: 9002,
            status: 204,
            headers_raw: bytes::Bytes::new(),
            body: bytes::Bytes::new(),
        })
        .unwrap();
    let fallback = bridge.try_recv_responses().unwrap();
    assert_eq!(fallback.len(), 1);
    assert_eq!(fallback[0].request_id, 9002);
}

#[test]
fn dekker_request_notifier_wakes_single_consumer_and_disables_multi_consumer() {
    let bridge = make_bridge();
    #[cfg(unix)]
    assert!(bridge.request_notify_fd() >= 0);
    #[cfg(not(unix))]
    assert_eq!(bridge.request_notify_fd(), -1);
    assert!(bridge.prepare_request_sleep());

    let req = InProcessRequest::new(
        0,
        1,
        101,
        5001,
        bytes::Bytes::from_static(b"/inline"),
        bytes::Bytes::new(),
        bytes::Bytes::new(),
        bytes::Bytes::new(),
        bytes::Bytes::new(),
    );
    bridge.submit_inprocess_batch(vec![req]).unwrap();
    assert!(
        bridge
            .request_notifier
            .as_ref()
            .unwrap()
            .wait(10)
            .expect("notifier wait")
    );
    bridge.clear_request_notification().unwrap();
    assert!(!bridge.prepare_request_sleep());
    let snap = bridge.try_poll_batch().expect("queued snapshot");
    assert_eq!(snap.len(), 1);
    assert_eq!(snap.path(0), "/inline");
    assert!(bridge.prepare_request_sleep());
    bridge.cancel_request_sleep();

    bridge.set_consumer_count(4);
    assert_eq!(bridge.request_notify_fd(), -1);
    assert!(!bridge.prepare_request_sleep());
}

#[test]
fn pubsub_sink_roundtrips_and_handles_suppression_and_clear() {
    type CapturedPubSub = (String, Vec<u8>, Option<String>);
    let bridge = make_bridge();
    assert_eq!(bridge.publish_pubsub("orders", b"hello", None), None);

    let captured: Arc<Mutex<Vec<CapturedPubSub>>> = Arc::new(Mutex::new(Vec::new()));
    let captured_ref = Arc::clone(&captured);
    bridge.set_pubsub_sink(Arc::new(move |topic, payload, key| {
        captured_ref.lock().unwrap().push((
            topic.to_owned(),
            payload.to_vec(),
            key.map(str::to_owned),
        ));
        if key == Some("dup") { 0 } else { 7 }
    }));

    assert_eq!(
        bridge.publish_pubsub("orders", b"payload-1", Some("k1")),
        Some(7)
    );
    assert_eq!(
        bridge.publish_pubsub("orders", b"payload-dup", Some("dup")),
        None
    );

    bridge.clear_pubsub_sink();
    assert_eq!(bridge.publish_pubsub("orders", b"after", None), None);

    let recorded = captured.lock().unwrap();
    assert_eq!(recorded.len(), 2);
    assert_eq!(
        recorded[0],
        (
            "orders".to_owned(),
            b"payload-1".to_vec(),
            Some("k1".to_owned())
        )
    );
    assert_eq!(
        recorded[1],
        (
            "orders".to_owned(),
            b"payload-dup".to_vec(),
            Some("dup".to_owned())
        )
    );
}

#[test]
fn shm_pubsub_frame_codec_enforces_256_byte_limit() {
    use crate::broker::CHAN_MAX_PAYLOAD_BYTES;
    use crate::ipc::{PubSubMessageError, decode_pubsub_message, encode_pubsub_message};

    let frame = encode_pubsub_message(
        "events",
        b"{\"ok\":true}",
        Some("k-1"),
        CHAN_MAX_PAYLOAD_BYTES,
    )
    .unwrap();
    assert_eq!(
        decode_pubsub_message(&frame),
        Some(("events", b"{\"ok\":true}".as_slice(), Some("k-1")))
    );

    let no_key = encode_pubsub_message("events", b"ping", None, CHAN_MAX_PAYLOAD_BYTES).unwrap();
    assert_eq!(
        decode_pubsub_message(&no_key),
        Some(("events", b"ping".as_slice(), None))
    );

    let max_payload = vec![b'a'; CHAN_MAX_PAYLOAD_BYTES - 5];
    let at_limit = encode_pubsub_message("t", &max_payload, None, CHAN_MAX_PAYLOAD_BYTES).unwrap();
    assert_eq!(at_limit.len(), CHAN_MAX_PAYLOAD_BYTES);

    let over_payload = vec![b'a'; CHAN_MAX_PAYLOAD_BYTES - 4];
    assert_eq!(
        encode_pubsub_message("t", &over_payload, None, CHAN_MAX_PAYLOAD_BYTES),
        Err(PubSubMessageError::TooLarge {
            len: CHAN_MAX_PAYLOAD_BYTES + 1,
            max: CHAN_MAX_PAYLOAD_BYTES,
        })
    );
    let long_topic = "t".repeat(u16::MAX as usize + 1);
    assert_eq!(
        encode_pubsub_message(&long_topic, b"", None, CHAN_MAX_PAYLOAD_BYTES),
        Err(PubSubMessageError::FieldTooLong(long_topic.len()))
    );
    assert_eq!(decode_pubsub_message(&[1, 0, 0]), None);
}

fn discovery_update(path: &str, etag: &str) -> DiscoveryUpdate {
    DiscoveryUpdate {
        path: path.to_owned(),
        body: bytes::Bytes::from_static(b"{}"),
        content_type: "application/json".to_owned(),
        etag: etag.to_owned(),
        headers: Vec::new(),
        preflight_headers: Vec::new(),
    }
}

#[test]
fn discovery_sink_delivers_pending_then_live() {
    let bridge = make_bridge();
    assert!(bridge.publish_discovery(discovery_update("/.well-known/a.json", "\"a1\"")));
    assert!(bridge.publish_discovery(discovery_update("/.well-known/b.json", "\"b1\"")));
    assert!(bridge.publish_discovery(discovery_update("/.well-known/a.json", "\"a2\"")));

    let captured: Arc<Mutex<Vec<(String, String)>>> = Arc::new(Mutex::new(Vec::new()));
    let captured_ref = Arc::clone(&captured);
    bridge.set_discovery_event_sink(Arc::new(move |event| match event {
        DiscoveryEvent::Publish(update) => {
            let accepted = update.etag != "\"rejected\"";
            captured_ref
                .lock()
                .unwrap()
                .push((update.path, update.etag));
            accepted
        }
        DiscoveryEvent::Withdraw { .. } => panic!("unexpected withdraw event"),
    }));
    assert!(bridge.publish_discovery(discovery_update("/.well-known/c.json", "\"c1\"")));
    assert!(!bridge.publish_discovery(discovery_update("/.well-known/c.json", "\"rejected\"")));

    let delivered = |path: &str, etag: &str| (path.to_owned(), etag.to_owned());
    assert_eq!(
        *captured.lock().unwrap(),
        vec![
            delivered("/.well-known/a.json", "\"a2\""),
            delivered("/.well-known/b.json", "\"b1\""),
            delivered("/.well-known/c.json", "\"c1\""),
            delivered("/.well-known/c.json", "\"rejected\""),
        ]
    );

    bridge.clear_discovery_sink();
    assert!(bridge.publish_discovery(discovery_update("/.well-known/d.json", "\"d1\"")));
    bridge.clear_discovery_sink();
    bridge.set_discovery_event_sink(Arc::new(|_| panic!("cleared updates are not delivered")));
}

#[test]
fn discovery_updates_racing_sink_install_arrive_once_in_order() {
    const UPDATES: usize = 64;
    for _ in 0..300 {
        let bridge = Arc::new(make_bridge());
        let barrier = Arc::new(std::sync::Barrier::new(2));
        let publisher = {
            let bridge = Arc::clone(&bridge);
            let barrier = Arc::clone(&barrier);
            std::thread::spawn(move || {
                barrier.wait();
                for index in 0..UPDATES {
                    assert!(bridge.publish_discovery(discovery_update("/p", &index.to_string())));
                }
            })
        };
        let received: Arc<Mutex<Vec<usize>>> = Arc::new(Mutex::new(Vec::new()));
        let sink_received = Arc::clone(&received);
        barrier.wait();
        bridge.set_discovery_event_sink(Arc::new(move |event| {
            let DiscoveryEvent::Publish(update) = event else {
                panic!("unexpected withdraw event");
            };
            sink_received
                .lock()
                .unwrap()
                .push(update.etag.parse().unwrap());
            true
        }));
        publisher.join().unwrap();
        let received = received.lock().unwrap();
        assert!(
            received.windows(2).all(|pair| pair[0] < pair[1]),
            "out of order: {received:?}"
        );
        assert_eq!(received.last(), Some(&(UPDATES - 1)), "lost: {received:?}");
    }
}

fn grant_record(digest_byte: u8) -> GrantRecord {
    GrantRecord {
        digest: [digest_byte; crate::realtime::GRANT_DIGEST_BYTES],
        mount: "/rooms".to_owned(),
        audience: "app".to_owned(),
        origin: "https://app.example".to_owned(),
        topic: "lobby".to_owned(),
        session: vec![digest_byte; 8],
        expires_at_ms: 1_000,
        session_expires_at_ms: 2_000,
    }
}

#[test]
fn realtime_grant_sink_roundtrips_and_clears() {
    let bridge = make_bridge();
    assert_eq!(
        bridge.put_realtime_grant(grant_record(1)),
        Err(Box::new(grant_record(1)))
    );

    let captured: Arc<Mutex<Vec<GrantRecord>>> = Arc::new(Mutex::new(Vec::new()));
    let captured_ref = Arc::clone(&captured);
    bridge.set_realtime_grant_sink(Arc::new(move |record| {
        let mut held = captured_ref.lock().unwrap();
        if held.iter().any(|stored| stored.digest == record.digest) {
            return GrantPut::Duplicate;
        }
        if held.len() == 2 {
            return GrantPut::Full;
        }
        held.push(record);
        GrantPut::Stored
    }));

    assert_eq!(
        bridge.put_realtime_grant(grant_record(1)),
        Ok(GrantPut::Stored)
    );
    assert_eq!(
        bridge.put_realtime_grant(grant_record(1)),
        Ok(GrantPut::Duplicate)
    );
    assert_eq!(
        bridge.put_realtime_grant(grant_record(2)),
        Ok(GrantPut::Stored)
    );
    assert_eq!(
        bridge.put_realtime_grant(grant_record(3)),
        Ok(GrantPut::Full)
    );

    bridge.clear_realtime_grant_sink();
    assert_eq!(
        bridge.put_realtime_grant(grant_record(4)),
        Err(Box::new(grant_record(4)))
    );
    assert_eq!(
        *captured.lock().unwrap(),
        vec![grant_record(1), grant_record(2)]
    );
}

#[test]
fn discovery_pending_is_bounded() {
    let bridge = make_bridge();
    for index in 0..DISCOVERY_PENDING_MAX_PATHS {
        assert!(bridge.publish_discovery(discovery_update(&format!("/doc/{index}"), "\"e\"")));
    }
    assert!(!bridge.publish_discovery(discovery_update("/doc/overflow", "\"e\"")));
    assert!(bridge.publish_discovery(discovery_update("/doc/0", "\"replaced\"")));
}

#[test]
fn shm_discovery_withdraw_roundtrips_and_rejects_oversize() {
    let frame = encode_shm_discovery_withdraw("/.well-known/x.json", "\"abc\"").unwrap();
    assert_eq!(
        decode_shm_discovery_event(&frame),
        Some(ShmDiscoveryFrame::Withdraw {
            path: "/.well-known/x.json".to_owned(),
            etag: "\"abc\"".to_owned(),
        })
    );
    let no_etag = encode_shm_discovery_withdraw("/x", "").unwrap();
    assert_eq!(
        decode_shm_discovery_event(&no_etag),
        Some(ShmDiscoveryFrame::Withdraw {
            path: "/x".to_owned(),
            etag: String::new(),
        })
    );

    let max_path = format!("/{}", "p".repeat(SHM_DISCOVERY_MAX_PATH_BYTES - 1));
    let max_etag = "e".repeat(crate::broker::CHAN_MAX_PAYLOAD_BYTES - 2 - max_path.len());
    let at_limit = encode_shm_discovery_withdraw(&max_path, &max_etag).unwrap();
    assert_eq!(at_limit.len(), crate::broker::CHAN_MAX_PAYLOAD_BYTES);
    assert_eq!(
        decode_shm_discovery_event(&at_limit),
        Some(ShmDiscoveryFrame::Withdraw {
            path: max_path.clone(),
            etag: max_etag.clone(),
        })
    );

    assert_eq!(
        encode_shm_discovery_withdraw(&max_path, &format!("{max_etag}e")),
        Err(crate::broker::CHAN_MAX_PAYLOAD_BYTES + 1)
    );
    assert_eq!(
        encode_shm_discovery_withdraw(&format!("{max_path}p"), ""),
        Err(SHM_DISCOVERY_MAX_PATH_BYTES + 3)
    );

    assert_eq!(decode_shm_discovery_event(&[]), None);
    assert_eq!(
        decode_shm_discovery_event(&[SHM_DISCOVERY_OP_WITHDRAW, 4, b'/', b'x']),
        None
    );
    assert_eq!(
        decode_shm_discovery_event(&[SHM_DISCOVERY_OP_WITHDRAW, 2, b'/', 0xff]),
        None
    );
    assert_eq!(
        decode_shm_discovery_event(&[SHM_DISCOVERY_OP_WITHDRAW, 1, b'/', 0xff]),
        None
    );
}

#[test]
fn discovery_event_sink_deduplicates_publish_and_withdraw_and_flushes_in_order() {
    let bridge = make_bridge();
    let doc_a = discovery_update("/.well-known/a.json", "\"a1\"");
    let doc_b = discovery_update("/.well-known/b.json", "\"b1\"");
    let doc_b2 = discovery_update("/.well-known/b.json", "\"b2\"");

    assert!(bridge.publish_discovery(doc_a));
    assert!(bridge.withdraw_discovery("/.well-known/a.json".to_owned(), "\"a1\"".to_owned()));
    assert!(bridge.withdraw_discovery("/.well-known/b.json".to_owned(), String::new()));
    assert!(bridge.publish_discovery(doc_b));
    assert!(bridge.publish_discovery(doc_b2.clone()));

    let captured: Arc<Mutex<Vec<DiscoveryEvent>>> = Arc::new(Mutex::new(Vec::new()));
    let captured_ref = Arc::clone(&captured);
    bridge.set_discovery_event_sink(Arc::new(move |event| {
        let accept =
            !matches!(&event, DiscoveryEvent::Withdraw { etag, .. } if etag == "\"reject\"");
        captured_ref.lock().unwrap().push(event);
        accept
    }));

    assert!(bridge.withdraw_discovery("/.well-known/c.json".to_owned(), "\"c1\"".to_owned()));
    assert!(!bridge.withdraw_discovery("/.well-known/c.json".to_owned(), "\"reject\"".to_owned()));

    assert_eq!(
        *captured.lock().unwrap(),
        vec![
            DiscoveryEvent::Withdraw {
                path: "/.well-known/a.json".to_owned(),
                etag: "\"a1\"".to_owned(),
            },
            DiscoveryEvent::Publish(doc_b2),
            DiscoveryEvent::Withdraw {
                path: "/.well-known/c.json".to_owned(),
                etag: "\"c1\"".to_owned(),
            },
            DiscoveryEvent::Withdraw {
                path: "/.well-known/c.json".to_owned(),
                etag: "\"reject\"".to_owned(),
            },
        ]
    );
}

#[test]
fn shm_discovery_event_codecs_roundtrip_and_reject_malformed() {
    let withdraw = encode_shm_discovery_withdraw("/.well-known/x.json", "\"abc\"").unwrap();
    assert_eq!(withdraw[0], SHM_DISCOVERY_OP_WITHDRAW);
    assert_eq!(
        decode_shm_discovery_event(&withdraw),
        Some(ShmDiscoveryFrame::Withdraw {
            path: "/.well-known/x.json".to_owned(),
            etag: "\"abc\"".to_owned(),
        })
    );

    let inline_doc = DiscoveryUpdate {
        path: "/.well-known/ok".to_owned(),
        body: bytes::Bytes::from_static(b"{\"ok\":true}"),
        content_type: "application/json".to_owned(),
        etag: "\"e1\"".to_owned(),
        headers: vec![("cache-control".to_owned(), "max-age=60".to_owned())],
        preflight_headers: vec![("access-control-allow-origin".to_owned(), "*".to_owned())],
    };
    let publish_frame = encode_shm_discovery_publish(&inline_doc).unwrap();
    assert_eq!(publish_frame[0], SHM_DISCOVERY_OP_PUBLISH);
    assert_eq!(
        decode_shm_discovery_event(&publish_frame),
        Some(ShmDiscoveryFrame::Publish(inline_doc.clone()))
    );
    assert_eq!(
        decode_shm_discovery_publish_payload(&publish_frame[1..]),
        Some(inline_doc)
    );

    let large_doc = DiscoveryUpdate {
        path: "/.well-known/openapi.json".to_owned(),
        body: bytes::Bytes::from(vec![b'a'; 1024]),
        content_type: "application/json".to_owned(),
        etag: "\"large\"".to_owned(),
        headers: vec![("x-custom".to_owned(), "v".to_owned())],
        preflight_headers: Vec::new(),
    };
    let err_len = encode_shm_discovery_publish(&large_doc).expect_err("must exceed 256B");
    assert!(err_len > crate::broker::CHAN_MAX_PAYLOAD_BYTES);

    let overflow_payload = encode_shm_discovery_publish_payload(&large_doc).unwrap();
    assert_eq!(
        decode_shm_discovery_publish_payload(&overflow_payload),
        Some(large_doc)
    );

    let overflow_frame =
        encode_shm_discovery_publish_overflow("/vtb-ds-1-2", overflow_payload.len()).unwrap();
    assert_eq!(overflow_frame[0], SHM_DISCOVERY_OP_PUBLISH_OVERFLOW);
    assert_eq!(
        decode_shm_discovery_event(&overflow_frame),
        Some(ShmDiscoveryFrame::PublishOverflow {
            shm_name: "/vtb-ds-1-2".to_owned(),
            total_len: overflow_payload.len(),
        })
    );

    assert_eq!(decode_shm_discovery_event(&[]), None);
    assert_eq!(decode_shm_discovery_event(&[0x99, 1, 2]), None);
    assert_eq!(
        decode_shm_discovery_event(&[SHM_DISCOVERY_OP_WITHDRAW, 5, b'/', b'a']),
        None
    );
    assert_eq!(
        decode_shm_discovery_event(&[SHM_DISCOVERY_OP_WITHDRAW, 2, b'/', 0xff]),
        None
    );
    assert_eq!(
        decode_shm_discovery_event(&[SHM_DISCOVERY_OP_PUBLISH, 0, 0]),
        None
    );
    assert_eq!(
        decode_shm_discovery_event(&[SHM_DISCOVERY_OP_PUBLISH_OVERFLOW, 1, 2, 3]),
        None
    );
    let mut bad_utf8_overflow = overflow_frame;
    *bad_utf8_overflow.last_mut().unwrap() = 0xff;
    assert_eq!(decode_shm_discovery_event(&bad_utf8_overflow), None);
    let mut trailing_publish = publish_frame;
    trailing_publish.push(0);
    assert_eq!(decode_shm_discovery_event(&trailing_publish), None);
}

struct MockWtStream {
    id: u64,
}

impl WebTransportStreamOps for MockWtStream {
    fn stream_id(&self) -> u64 {
        self.id
    }

    fn recv(
        self: Arc<Self>,
        _max_bytes: usize,
    ) -> WebTransportFuture<Result<bytes::Bytes, WebTransportBridgeError>> {
        Box::pin(async { Ok(bytes::Bytes::from_static(b"ok")) })
    }

    fn send(
        self: Arc<Self>,
        _data: bytes::Bytes,
    ) -> WebTransportFuture<Result<(), WebTransportBridgeError>> {
        Box::pin(async { Ok(()) })
    }

    fn finish(self: Arc<Self>) -> WebTransportFuture<Result<(), WebTransportBridgeError>> {
        Box::pin(async { Ok(()) })
    }
}

struct MockWtSession {
    id: u64,
    path: String,
    headers: Vec<(Vec<u8>, Vec<u8>)>,
}

impl WebTransportSessionOps for MockWtSession {
    fn session_id(&self) -> u64 {
        self.id
    }

    fn path(&self) -> &str {
        &self.path
    }

    fn headers(&self) -> &[(Vec<u8>, Vec<u8>)] {
        &self.headers
    }

    fn accept_bi(
        self: Arc<Self>,
    ) -> WebTransportFuture<Result<WebTransportStreamHandle, WebTransportBridgeError>> {
        Box::pin(async { Ok(Arc::new(MockWtStream { id: 8 }) as WebTransportStreamHandle) })
    }

    fn open_bi(
        self: Arc<Self>,
    ) -> WebTransportFuture<Result<WebTransportStreamHandle, WebTransportBridgeError>> {
        Box::pin(async { Ok(Arc::new(MockWtStream { id: 9 }) as WebTransportStreamHandle) })
    }

    fn accept_uni(
        self: Arc<Self>,
    ) -> WebTransportFuture<Result<WebTransportRecvStreamHandle, WebTransportBridgeError>> {
        Box::pin(async move { Err(WebTransportBridgeError::SessionClosed(self.id)) })
    }

    fn open_uni(
        self: Arc<Self>,
    ) -> WebTransportFuture<Result<WebTransportSendStreamHandle, WebTransportBridgeError>> {
        Box::pin(async move { Err(WebTransportBridgeError::SessionClosed(self.id)) })
    }

    fn recv_datagram(
        self: Arc<Self>,
    ) -> WebTransportFuture<Result<bytes::Bytes, WebTransportBridgeError>> {
        Box::pin(async { Ok(bytes::Bytes::from_static(b"dg")) })
    }

    fn send_datagram(&self, _data: &[u8]) -> Result<(), WebTransportBridgeError> {
        Ok(())
    }

    fn close(
        self: Arc<Self>,
        _error_code: u32,
        _reason: String,
    ) -> WebTransportFuture<Result<(), WebTransportBridgeError>> {
        Box::pin(async { Ok(()) })
    }
}

#[test]
fn webtransport_sink_dispatches_and_clears() {
    let bridge = make_bridge();
    assert!(!bridge.has_webtransport_sink());

    let first = Arc::new(MockWtSession {
        id: 4,
        path: "/wt".to_string(),
        headers: vec![(b"x-test".to_vec(), b"1".to_vec())],
    });
    assert!(!bridge.submit_webtransport_session(first));

    let captured: Arc<Mutex<Vec<(u64, String)>>> = Arc::new(Mutex::new(Vec::new()));
    let captured_ref = Arc::clone(&captured);
    bridge.set_webtransport_sink(Arc::new(move |session| {
        captured_ref
            .lock()
            .unwrap()
            .push((session.session_id(), session.path().to_string()));
    }));
    assert!(bridge.has_webtransport_sink());

    let second = Arc::new(MockWtSession {
        id: 12,
        path: "/chat?room=2".to_string(),
        headers: Vec::new(),
    });
    assert!(bridge.submit_webtransport_session(second));

    bridge.clear_webtransport_sink();
    assert!(!bridge.has_webtransport_sink());
    let third = Arc::new(MockWtSession {
        id: 16,
        path: "/after-clear".to_string(),
        headers: Vec::new(),
    });
    assert!(!bridge.submit_webtransport_session(third));

    let recorded = captured.lock().unwrap();
    assert_eq!(recorded.as_slice(), &[(12, "/chat?room=2".to_string())]);
}

#[test]
fn batch_response_sink_fast_path_reentrant_override_and_clear_fallback() {
    let bridge = Arc::new(make_bridge());
    let single_calls = Arc::new(AtomicUsize::new(0));
    let batch_calls = Arc::new(AtomicUsize::new(0));
    let batch_ids = Arc::new(Mutex::new(Vec::<u64>::new()));

    let sc = Arc::clone(&single_calls);
    bridge.set_response_sink(Arc::new(move |_| {
        sc.fetch_add(1, Ordering::Relaxed);
    }));

    let bc = Arc::clone(&batch_calls);
    let bi = Arc::clone(&batch_ids);
    bridge.set_batch_response_sink(Arc::new(move |resps| {
        bc.fetch_add(1, Ordering::Relaxed);
        bi.lock()
            .unwrap()
            .extend(resps.into_iter().map(|r| r.request_id));
    }));

    let make_resp = |id: u64| BridgeResponse {
        request_id: id,
        status: 200,
        headers_raw: bytes::Bytes::new(),
        body: bytes::Bytes::from_static(b"ok"),
    };

    bridge
        .submit_responses(vec![make_resp(1), make_resp(2), make_resp(3), make_resp(4)])
        .unwrap();
    assert_eq!(batch_calls.load(Ordering::Relaxed), 1);
    assert_eq!(single_calls.load(Ordering::Relaxed), 0);
    assert_eq!(*batch_ids.lock().unwrap(), vec![1, 2, 3, 4]);

    bridge.submit_response(make_resp(5)).unwrap();
    assert_eq!(single_calls.load(Ordering::Relaxed), 1);
    assert_eq!(batch_calls.load(Ordering::Relaxed), 1);

    let override_hits = Arc::new(AtomicUsize::new(0));
    let bridge_for_cb = Arc::clone(&bridge);
    let oh = Arc::clone(&override_hits);
    bridge.set_batch_response_sink(Arc::new(move |resps| {
        oh.fetch_add(resps.len(), Ordering::Relaxed);
        bridge_for_cb.clear_batch_response_sink();
    }));
    bridge
        .submit_responses(vec![make_resp(6), make_resp(7)])
        .unwrap();
    assert_eq!(override_hits.load(Ordering::Relaxed), 2);

    bridge
        .submit_responses(vec![make_resp(8), make_resp(9)])
        .unwrap();
    assert_eq!(single_calls.load(Ordering::Relaxed), 3);

    bridge.clear_response_sink();
    bridge.submit_responses(vec![make_resp(10)]).unwrap();
    let queued = bridge.try_recv_responses().expect("fallback channel");
    assert_eq!(queued.len(), 1);
    assert_eq!(queued[0].request_id, 10);
}
