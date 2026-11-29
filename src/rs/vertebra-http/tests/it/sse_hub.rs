use std::time::Duration;

use bytes::Bytes;
use http::header;
use http_body_util::BodyExt;
use vertebra_http::sse::{SseEvent, SseHub, SseTopicBuffer, encode_sse_event};

#[test]
fn sse_event_encodes_multiline_data_and_all_fields() {
    let event = SseEvent::new("line-1\r\nline-2\rline-3\nline-4")
        .with_id("42")
        .with_event("chat.message")
        .with_retry_ms(3000)
        .with_comment("trace-1\ntrace-2");

    let encoded = encode_sse_event(&event);
    let text = std::str::from_utf8(&encoded).expect("valid utf-8");

    assert_eq!(
        text,
        ": trace-1\r\n: trace-2\r\nid: 42\r\nevent: chat.message\r\nretry: 3000\r\ndata: line-1\r\ndata: line-2\r\ndata: line-3\r\ndata: line-4\r\n\r\n"
    );
}

#[test]
fn sse_event_strips_crlf_and_nul_from_id_and_event_fields() {
    let event = SseEvent::new("payload")
        .with_id("99\r\ndata: injected\0")
        .with_event("update\nretry: 1");

    let encoded = encode_sse_event(&event);
    let text = std::str::from_utf8(&encoded).expect("valid utf-8");

    assert!(!text.contains("\r\ndata: injected"));
    assert!(!text.contains("\r\nretry: 1\r\n"));
    assert!(text.contains("id: 99data: injected\r\n"));
    assert!(text.contains("event: updateretry: 1\r\n"));
}

#[test]
fn sse_topic_buffer_replays_events_after_last_event_id_with_ring_eviction() {
    let mut buffer = SseTopicBuffer::new(3);

    for seq in 1..=5_u64 {
        let ev = SseEvent::new(format!("msg-{seq}")).with_id(seq.to_string());
        buffer.push(ev);
    }

    assert_eq!(buffer.len(), 3);

    let replayed = buffer.replay_since("3");
    assert_eq!(replayed.len(), 2);
    assert_eq!(
        std::str::from_utf8(&replayed[0]).unwrap(),
        "id: 4\r\ndata: msg-4\r\n\r\n"
    );
    assert_eq!(
        std::str::from_utf8(&replayed[1]).unwrap(),
        "id: 5\r\ndata: msg-5\r\n\r\n"
    );
}

#[tokio::test]
async fn sse_hub_replays_missed_events_streams_live_frames_and_emits_keepalive_ping() {
    let hub = SseHub::new(16, Duration::from_millis(40));

    hub.publish("alerts", SseEvent::new("first").with_id("1"));
    hub.publish("alerts", SseEvent::new("second").with_id("2"));

    let response = hub.subscribe_response("alerts", Some("1"));
    assert_eq!(response.status(), http::StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok()),
        Some("text/event-stream; charset=utf-8")
    );
    assert_eq!(
        response
            .headers()
            .get(header::CACHE_CONTROL)
            .and_then(|v| v.to_str().ok()),
        Some("no-cache, no-transform")
    );
    assert_eq!(
        response
            .headers()
            .get("x-accel-buffering")
            .and_then(|v| v.to_str().ok()),
        Some("no")
    );

    let mut body = response.into_body();

    let replay_frame = body
        .frame()
        .await
        .expect("replay frame")
        .expect("infallible")
        .into_data()
        .expect("data frame");
    assert_eq!(
        replay_frame,
        Bytes::from_static(b"id: 2\r\ndata: second\r\n\r\n")
    );

    hub.publish("alerts", SseEvent::new("third").with_id("3"));
    let live_frame = body
        .frame()
        .await
        .expect("live frame")
        .expect("infallible")
        .into_data()
        .expect("data frame");
    assert_eq!(
        live_frame,
        Bytes::from_static(b"id: 3\r\ndata: third\r\n\r\n")
    );

    let ping_frame = tokio::time::timeout(Duration::from_millis(200), body.frame())
        .await
        .expect("heartbeat within timeout")
        .expect("heartbeat frame")
        .expect("infallible")
        .into_data()
        .expect("data frame");
    assert_eq!(ping_frame, Bytes::from_static(b": ping\r\n\r\n"));
}

mod scoped {
    use std::convert::Infallible;
    use std::sync::Arc;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::{Duration, Instant};

    use bytes::{Bytes, BytesMut};
    use http_body_util::BodyExt;
    use hyper::body::Frame;
    use tokio::sync::mpsc;
    use vertebra_core::sse_control::{AttachRequest, ReplayMode, TopicOp, TopicOpKind};
    use vertebra_http::sse::{
        AttachOutcome, SSE_DEFAULT_EXCEEDED_FRAME, SseHub, SseHubConfig, encode_frame,
    };

    type Rx = mpsc::Receiver<Result<Frame<Bytes>, Infallible>>;

    fn hub_with(config: SseHubConfig) -> SseHub {
        SseHub::with_config(config)
    }

    fn hub() -> SseHub {
        hub_with(SseHubConfig {
            heartbeat_interval: Duration::from_secs(60),
            ..SseHubConfig::default()
        })
    }

    fn event(hub: &SseHub, topic: &str, id: &str, data: &'static [u8]) {
        let mut op = TopicOp::new(TopicOpKind::Event, topic);
        op.id = id;
        hub.apply(op, Bytes::from_static(data));
    }

    fn kind(hub: &SseHub, topic: &str, kind: TopicOpKind) {
        hub.apply(TopicOp::new(kind, topic), Bytes::new());
    }

    fn stream(outcome: AttachOutcome) -> Rx {
        match outcome {
            AttachOutcome::Stream(rx) => rx,
            other => panic!("expected stream, got {other:?}"),
        }
    }

    async fn next(rx: &mut Rx) -> Option<Bytes> {
        tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .expect("frame within timeout")
            .map(|frame| frame.unwrap().into_data().expect("data frame"))
    }

    async fn ends(rx: &mut Rx) {
        assert_eq!(next(rx).await, None, "stream should end");
    }

    fn frame(id: &str, data: &[u8]) -> Bytes {
        let mut dst = BytesMut::new();
        encode_frame(id, "", &[data], &mut dst);
        dst.freeze()
    }

    #[test]
    fn encode_frame_matches_python_broker_bytes() {
        let cases: [(&str, &str, &[u8], &[u8]); 7] = [
            ("1", "message", b"hello", b"id: 1\ndata: hello\n\n"),
            ("", "message", b"", b"data:\n\n"),
            (
                "e-2",
                "progress",
                b"a\nb",
                b"id: e-2\nevent: progress\ndata: a\ndata: b\n\n",
            ),
            ("", "resync", b"", b"event: resync\ndata:\n\n"),
            (
                "x",
                "message",
                "a\u{2028}b\u{85}c".as_bytes(),
                "id: x\ndata: a\u{2028}b\u{85}c\n\n".as_bytes(),
            ),
            (
                "",
                "",
                b"line\r\nnext\rlast\n",
                b"data: line\ndata: next\ndata: last\ndata: \n\n",
            ),
            ("", "ev", b"\r\n", b"event: ev\ndata: \ndata: \n\n"),
        ];
        for (id, event, data, expected) in cases {
            let mut dst = BytesMut::new();
            encode_frame(id, event, &[data], &mut dst);
            assert_eq!(&dst[..], expected, "case {id:?} {event:?}");
        }
        let mut split = BytesMut::new();
        encode_frame("", "", &[b"a\r", b"\nb"], &mut split);
        assert_eq!(&split[..], b"data: a\ndata: b\n\n");
        assert_eq!(SSE_DEFAULT_EXCEEDED_FRAME, b"event: resync\ndata:\n\n");
    }

    #[tokio::test]
    async fn scoped_publish_fans_out_shared_frame_bytes() {
        let hub = hub();
        let mut a = stream(hub.attach(AttachRequest::new("t")));
        let mut b = stream(hub.attach(AttachRequest::new("t")));
        event(&hub, "t", "1", b"payload");
        let fa = next(&mut a).await.unwrap();
        let fb = next(&mut b).await.unwrap();
        assert_eq!(fa, frame("1", b"payload"));
        assert_eq!(fa.as_ptr(), fb.as_ptr());
    }

    #[tokio::test]
    async fn cursor_replay_sends_entries_after_cursor() {
        let hub = hub();
        configure(&hub, "t", "", 0);
        for (id, data) in [("1", b"a"), ("2", b"b"), ("3", b"c")] {
            event(&hub, "t", id, data);
        }
        let mut req = AttachRequest::new("t");
        req.replay = ReplayMode::Cursor;
        req.cursor = "1";
        let mut rx = stream(hub.attach(req));
        assert_eq!(next(&mut rx).await.unwrap(), frame("2", b"b"));
        assert_eq!(next(&mut rx).await.unwrap(), frame("3", b"c"));
        event(&hub, "t", "4", b"d");
        assert_eq!(next(&mut rx).await.unwrap(), frame("4", b"d"));
    }

    #[tokio::test]
    async fn missing_cursor_sends_exceeded_frame_and_ends() {
        let hub = hub();
        configure(&hub, "t", "", 0);
        event(&hub, "t", "1", b"a");
        for custom in [&b"event: gone\ndata: {}\n\n"[..], &b""[..]] {
            let mut req = AttachRequest::new("t");
            req.replay = ReplayMode::Cursor;
            req.cursor = "nope";
            req.exceeded_frame = custom;
            let mut rx = stream(hub.attach(req));
            let expected: &[u8] = if custom.is_empty() {
                SSE_DEFAULT_EXCEEDED_FRAME
            } else {
                custom
            };
            assert_eq!(&next(&mut rx).await.unwrap()[..], expected);
            ends(&mut rx).await;
        }
        let mut req = AttachRequest::new("empty");
        req.replay = ReplayMode::Cursor;
        req.cursor = "nope";
        let mut rx = stream(hub.attach(req));
        event(&hub, "empty", "1", b"live");
        assert_eq!(next(&mut rx).await.unwrap(), frame("1", b"live"));
    }

    #[tokio::test]
    async fn retained_replay_after_eviction_signals_exceeded() {
        let hub = hub();
        let mut op = TopicOp::new(TopicOpKind::Configure, "t");
        op.replay_capacity = 2;
        hub.apply(op, Bytes::new());
        for id in ["1", "2", "3"] {
            event(&hub, "t", id, b"x");
        }
        let mut req = AttachRequest::new("t");
        req.replay = ReplayMode::Retained;
        let mut rx = stream(hub.attach(req));
        assert_eq!(
            &next(&mut rx).await.unwrap()[..],
            SSE_DEFAULT_EXCEEDED_FRAME
        );
        ends(&mut rx).await;
    }

    #[tokio::test]
    async fn lagged_subscriber_recovers_from_ring() {
        let hub = hub_with(SseHubConfig {
            subscriber_queue: 1,
            replay_capacity: 4096,
            heartbeat_interval: Duration::from_secs(60),
            ..SseHubConfig::default()
        });
        let mut rx = stream(hub.attach(AttachRequest::new("t")));
        let ids: Vec<String> = (1..=200).map(|n| n.to_string()).collect();
        for id in &ids {
            event(&hub, "t", id, b"x");
        }
        for id in &ids {
            assert_eq!(next(&mut rx).await.unwrap(), frame(id, b"x"));
        }
    }

    #[tokio::test]
    async fn lagged_subscriber_past_ring_gets_exceeded_and_ends() {
        let hub = hub_with(SseHubConfig {
            subscriber_queue: 1,
            replay_capacity: 4,
            heartbeat_interval: Duration::from_secs(60),
            ..SseHubConfig::default()
        });
        let mut rx = stream(hub.attach(AttachRequest::new("t")));
        let ids: Vec<String> = (1..=200).map(|n| n.to_string()).collect();
        for id in &ids {
            event(&hub, "t", id, b"x");
        }
        let mut last = None;
        while let Some(bytes) = next(&mut rx).await {
            last = Some(bytes);
        }
        assert_eq!(&last.unwrap()[..], SSE_DEFAULT_EXCEEDED_FRAME);
    }

    #[tokio::test]
    async fn terminal_event_ends_subscribers_and_keeps_replay() {
        let hub = hub();
        let mut rx = stream(hub.attach(AttachRequest::new("t")));
        let mut op = TopicOp::new(TopicOpKind::Terminal, "t");
        op.id = "1";
        hub.apply(op, Bytes::from_static(b"done"));
        assert_eq!(next(&mut rx).await.unwrap(), frame("1", b"done"));
        ends(&mut rx).await;
        let mut req = AttachRequest::new("t");
        req.replay = ReplayMode::Retained;
        let mut late = stream(hub.attach(req));
        assert_eq!(next(&mut late).await.unwrap(), frame("1", b"done"));
        ends(&mut late).await;
        let mut req = AttachRequest::new("t");
        req.replay = ReplayMode::Cursor;
        req.cursor = "1";
        let mut at_end = stream(hub.attach(req));
        ends(&mut at_end).await;
    }

    #[tokio::test]
    async fn pause_event_ends_only_end_on_pause_subscribers() {
        let hub = hub();
        let mut req = AttachRequest::new("t");
        req.end_on_pause = true;
        let mut pausing = stream(hub.attach(req));
        let mut steady = stream(hub.attach(AttachRequest::new("t")));
        let mut op = TopicOp::new(TopicOpKind::Event, "t");
        op.id = "1";
        op.pause = true;
        hub.apply(op, Bytes::from_static(b"input-required"));
        assert_eq!(
            next(&mut pausing).await.unwrap(),
            frame("1", b"input-required")
        );
        ends(&mut pausing).await;
        assert_eq!(
            next(&mut steady).await.unwrap(),
            frame("1", b"input-required")
        );
        event(&hub, "t", "2", b"more");
        assert_eq!(next(&mut steady).await.unwrap(), frame("2", b"more"));
    }

    #[tokio::test]
    async fn end_keeps_ring_and_close_drops_topic() {
        let hub = hub();
        configure(&hub, "t", "", 0);
        event(&hub, "t", "1", b"a");
        let mut rx = stream(hub.attach(AttachRequest::new("t")));
        kind(&hub, "t", TopicOpKind::End);
        ends(&mut rx).await;
        let mut req = AttachRequest::new("t");
        req.replay = ReplayMode::Retained;
        let mut late = stream(hub.attach(req));
        assert_eq!(next(&mut late).await.unwrap(), frame("1", b"a"));
        ends(&mut late).await;
        assert_eq!(hub.scoped_topic_count(), 1);
        let mut live = stream(hub.attach(AttachRequest::new("t")));
        kind(&hub, "t", TopicOpKind::Close);
        ends(&mut live).await;
        assert_eq!(hub.scoped_topic_count(), 0);
    }

    #[tokio::test]
    async fn envelope_wraps_data_per_subscriber() {
        let hub = hub();
        let mut req = AttachRequest::new("t");
        req.data_prefix = b"{\"id\":1,\"result\":";
        req.data_suffix = b"}";
        req.prelude = b"data: hello\n\n";
        let mut wrapped = stream(hub.attach(req));
        let mut plain = stream(hub.attach(AttachRequest::new("t")));
        event(&hub, "t", "1", b"{\"v\":2}");
        assert_eq!(&next(&mut wrapped).await.unwrap()[..], b"data: hello\n\n");
        assert_eq!(
            next(&mut wrapped).await.unwrap(),
            frame("1", b"{\"id\":1,\"result\":{\"v\":2}}")
        );
        assert_eq!(next(&mut plain).await.unwrap(), frame("1", b"{\"v\":2}"));
    }

    #[tokio::test]
    async fn prelude_precedes_replay_and_live() {
        let hub = hub();
        configure(&hub, "t", "", 0);
        event(&hub, "t", "1", b"old");
        let mut req = AttachRequest::new("t");
        req.replay = ReplayMode::Retained;
        req.prelude = b": snapshot\n\n";
        let mut rx = stream(hub.attach(req));
        assert_eq!(&next(&mut rx).await.unwrap()[..], b": snapshot\n\n");
        assert_eq!(next(&mut rx).await.unwrap(), frame("1", b"old"));
        event(&hub, "t", "2", b"new");
        assert_eq!(next(&mut rx).await.unwrap(), frame("2", b"new"));
    }

    fn sequenced(hub: &SseHub, topic: &str, seq: u64, data: &[u8]) {
        let mut op = TopicOp::new(TopicOpKind::Event, topic);
        op.seq = seq;
        op.assign_id = true;
        hub.apply(op, Bytes::copy_from_slice(data));
    }

    #[tokio::test]
    async fn duplicate_external_seq_is_dropped_and_assign_id_uses_seq() {
        let hub = hub();
        let mut rx = stream(hub.attach(AttachRequest::new("t")));
        for (seq, data) in [
            (5u64, &b"a"[..]),
            (5, b"dup"),
            (4, b"late"),
            (4, b"dup"),
            (6, b"b"),
        ] {
            sequenced(&hub, "t", seq, data);
        }
        assert_eq!(next(&mut rx).await.unwrap(), frame("5", b"a"));
        assert_eq!(next(&mut rx).await.unwrap(), frame("4", b"late"));
        assert_eq!(next(&mut rx).await.unwrap(), frame("6", b"b"));
        let mut req = AttachRequest::new("t");
        req.resume_seq = 5;
        let mut resumed = stream(hub.attach(req));
        assert_eq!(next(&mut resumed).await.unwrap(), frame("6", b"b"));
        let mut req = AttachRequest::new("t");
        req.resume_seq = 2;
        let mut gap = stream(hub.attach(req));
        assert_eq!(
            &next(&mut gap).await.unwrap()[..],
            SSE_DEFAULT_EXCEEDED_FRAME
        );
        ends(&mut gap).await;
    }

    #[tokio::test]
    async fn late_lower_seq_is_delivered_once_and_replayed_in_seq_order() {
        let hub = hub();
        configure(&hub, "t", "", 0);
        sequenced(&hub, "t", 1, b"one");
        let mut live = stream(hub.attach(AttachRequest::new("t")));
        sequenced(&hub, "t", 3, b"relayed");
        sequenced(&hub, "t", 2, b"local");
        sequenced(&hub, "t", 2, b"relay-echo");
        sequenced(&hub, "t", 3, b"local-echo");
        sequenced(&hub, "t", 4, b"next");
        assert_eq!(next(&mut live).await.unwrap(), frame("3", b"relayed"));
        assert_eq!(next(&mut live).await.unwrap(), frame("2", b"local"));
        assert_eq!(next(&mut live).await.unwrap(), frame("4", b"next"));

        let mut req = AttachRequest::new("t");
        req.replay = ReplayMode::Retained;
        let mut retained = stream(hub.attach(req));
        for (id, data) in [
            ("1", &b"one"[..]),
            ("2", b"local"),
            ("3", b"relayed"),
            ("4", b"next"),
        ] {
            assert_eq!(next(&mut retained).await.unwrap(), frame(id, data));
        }
    }

    #[tokio::test]
    async fn hole_left_at_attach_is_filled_live_but_seq_below_window_is_dropped() {
        let hub = hub();
        configure(&hub, "t", "", 0);
        sequenced(&hub, "t", 1, b"one");
        sequenced(&hub, "t", 3, b"three");
        let mut live = stream(hub.attach(AttachRequest::new("t")));
        sequenced(&hub, "t", 2, b"two");
        sequenced(&hub, "t", 100, b"far");
        sequenced(&hub, "t", 30, b"stale");
        sequenced(&hub, "t", 101, b"next");
        assert_eq!(next(&mut live).await.unwrap(), frame("2", b"two"));
        assert_eq!(next(&mut live).await.unwrap(), frame("100", b"far"));
        assert_eq!(next(&mut live).await.unwrap(), frame("101", b"next"));

        let mut req = AttachRequest::new("t");
        req.resume_seq = 100;
        let mut resumed = stream(hub.attach(req));
        sequenced(&hub, "t", 99, b"late-but-covered");
        sequenced(&hub, "t", 102, b"after");
        assert_eq!(next(&mut resumed).await.unwrap(), frame("101", b"next"));
        assert_eq!(next(&mut resumed).await.unwrap(), frame("102", b"after"));
    }

    #[tokio::test]
    async fn public_route_cannot_reach_scoped_topic() {
        let hub = hub();
        let response = hub.subscribe_response("scoped", None);
        event(&hub, "scoped", "1", b"secret");
        let mut body = response.into_body();
        assert!(
            tokio::time::timeout(Duration::from_millis(100), body.frame())
                .await
                .is_err()
        );
    }

    #[test]
    fn attach_without_runtime_handle_returns_not_found() {
        let hub = SseHub::with_config(SseHubConfig::default());
        assert!(matches!(
            hub.attach(AttachRequest::new("t")),
            AttachOutcome::NotFound
        ));
    }

    #[tokio::test]
    async fn attach_owner_must_match_and_empty_owner_is_claimed() {
        let hub = hub();
        configure(&hub, "t", "", 0);
        event(&hub, "t", "1", b"x");
        let mut req = AttachRequest::new("t");
        req.owner = "alice";
        let _alice = stream(hub.attach(req));
        let mut req = AttachRequest::new("t");
        req.owner = "bob";
        assert!(matches!(hub.attach(req), AttachOutcome::NotFound));
    }

    #[tokio::test]
    async fn owner_limit_rejects_with_caller_status_and_body() {
        let hub = hub();
        let mut req = AttachRequest::new("t");
        req.owner = "o";
        req.max_owner_streams = 1;
        req.reject_status = 429;
        req.reject_body = b"{\"error\":\"full\"}";
        let first = stream(hub.attach(req));
        match hub.attach(req) {
            AttachOutcome::Rejected { status, body } => {
                assert_eq!(status, 429);
                assert_eq!(&body[..], b"{\"error\":\"full\"}");
            }
            other => panic!("expected rejection, got {other:?}"),
        }
        drop(first);
        wait_for(|| hub.owner_stream_count("o") == 0).await;
        let _again = stream(hub.attach(req));
        assert_eq!(hub.owner_stream_count("o"), 1);
    }

    async fn wait_for(mut condition: impl FnMut() -> bool) {
        for _ in 0..200 {
            if condition() {
                return;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        panic!("condition not met");
    }

    #[tokio::test]
    async fn owner_count_drops_when_client_disconnects() {
        let hub = hub();
        let mut req = AttachRequest::new("t");
        req.owner = "o";
        req.max_owner_streams = 4;
        let rx = stream(hub.attach(req));
        assert_eq!(hub.owner_stream_count("o"), 1);
        drop(rx);
        event(&hub, "t", "1", b"x");
        wait_for(|| hub.owner_stream_count("o") == 0).await;
    }

    fn recording_sink(hub: &SseHub, fail_first: usize) -> Arc<Mutex<Vec<(String, String)>>> {
        let seen = Arc::new(Mutex::new(Vec::new()));
        let calls = Arc::new(AtomicUsize::new(0));
        let record = Arc::clone(&seen);
        hub.set_detach_sink(Arc::new(move |channel, topic| {
            if calls.fetch_add(1, Ordering::SeqCst) < fail_first {
                return false;
            }
            record
                .lock()
                .unwrap()
                .push((channel.to_owned(), topic.to_owned()));
            true
        }));
        seen
    }

    #[tokio::test]
    async fn detach_sink_receives_channel_and_topic() {
        let hub = hub();
        let seen = recording_sink(&hub, 0);
        let mut req = AttachRequest::new("t");
        req.detach_channel = "chan";
        drop(stream(hub.attach(req)));
        wait_for(|| !seen.lock().unwrap().is_empty()).await;
        assert_eq!(seen.lock().unwrap()[0], ("chan".to_owned(), "t".to_owned()));
    }

    #[tokio::test]
    async fn failed_detach_notice_retries_on_sweep() {
        let hub = hub();
        let seen = recording_sink(&hub, 1);
        let mut req = AttachRequest::new("t");
        req.detach_channel = "chan";
        drop(stream(hub.attach(req)));
        wait_for(|| hub.pending_detach_notices() == 1).await;
        hub.sweep(Instant::now());
        assert_eq!(hub.pending_detach_notices(), 0);
        assert_eq!(seen.lock().unwrap().len(), 1);
    }

    #[tokio::test]
    async fn evict_on_detach_removes_topic() {
        let hub = hub();
        let mut req = AttachRequest::new("t");
        req.evict_on_detach = true;
        let rx = stream(hub.attach(req));
        assert_eq!(hub.scoped_topic_count(), 1);
        drop(rx);
        wait_for(|| hub.scoped_topic_count() == 0).await;
    }

    #[tokio::test]
    async fn sweep_removes_idle_scoped_topic_and_keeps_subscribed_topic() {
        let hub = hub();
        event(&hub, "idle", "1", b"x");
        let _held = stream(hub.attach(AttachRequest::new("held")));
        let later = Instant::now() + Duration::from_secs(7200);
        assert_eq!(hub.sweep(later), 1);
        assert_eq!(hub.scoped_topic_count(), 1);
    }

    #[tokio::test]
    async fn sweep_removes_idle_public_topic() {
        let hub = hub();
        drop(hub.subscribe_response("public", None));
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(hub.public_topic_count(), 1);
        hub.sweep(Instant::now() + Duration::from_secs(7200));
        assert_eq!(hub.public_topic_count(), 0);
    }

    #[tokio::test]
    async fn topic_cap_evicts_longest_idle_then_drops() {
        let hub = hub_with(SseHubConfig {
            max_scoped_topics: 2,
            heartbeat_interval: Duration::from_secs(60),
            ..SseHubConfig::default()
        });
        event(&hub, "a", "1", b"x");
        tokio::time::sleep(Duration::from_millis(5)).await;
        let _b = stream(hub.attach(AttachRequest::new("b")));
        configure(&hub, "c", "", 0);
        event(&hub, "c", "1", b"x");
        assert_eq!(hub.scoped_topic_count(), 2);
        let _c = stream(hub.attach(AttachRequest::new("c")));
        event(&hub, "d", "1", b"x");
        assert_eq!(hub.dropped_ops(), 1);
        assert!(matches!(
            hub.attach(AttachRequest::new("e")),
            AttachOutcome::Rejected { status: 503, .. }
        ));
    }

    fn configure(hub: &SseHub, topic: &str, owner: &str, capacity: u32) {
        let mut op = TopicOp::new(TopicOpKind::Configure, topic);
        op.owner = owner;
        op.replay_capacity = capacity;
        hub.apply(op, Bytes::new());
    }

    #[tokio::test]
    async fn recreated_topic_cannot_be_claimed_by_another_owner() {
        let hub = hub();
        configure(&hub, "t", "alice", 0);
        event(&hub, "t", "1", b"a");
        assert_eq!(hub.sweep(Instant::now() + Duration::from_secs(7200)), 1);
        event(&hub, "t", "2", b"secret");
        let mut req = AttachRequest::new("t");
        req.owner = "bob";
        req.replay = ReplayMode::Retained;
        assert!(matches!(hub.attach(req), AttachOutcome::NotFound));
        configure(&hub, "t", "alice", 0);
        let mut req = AttachRequest::new("t");
        req.owner = "bob";
        assert!(matches!(hub.attach(req), AttachOutcome::NotFound));
        let mut req = AttachRequest::new("t");
        req.owner = "alice";
        req.replay = ReplayMode::Retained;
        let mut rx = stream(hub.attach(req));
        assert_eq!(next(&mut rx).await.unwrap(), frame("2", b"secret"));
    }

    #[tokio::test]
    async fn configure_claims_ownerless_topic_and_applies_capacity() {
        let hub = hub();
        let _first = stream(hub.attach(AttachRequest::new("t")));
        configure(&hub, "t", "alice", 2);
        for id in ["1", "2", "3"] {
            event(&hub, "t", id, b"x");
        }
        let mut req = AttachRequest::new("t");
        req.owner = "bob";
        assert!(matches!(hub.attach(req), AttachOutcome::NotFound));
        let mut req = AttachRequest::new("t");
        req.owner = "alice";
        req.replay = ReplayMode::Retained;
        let mut rx = stream(hub.attach(req));
        assert_eq!(
            &next(&mut rx).await.unwrap()[..],
            SSE_DEFAULT_EXCEEDED_FRAME
        );
    }

    #[tokio::test]
    async fn close_all_ends_scoped_subscribers() {
        let hub = hub();
        let mut rx = stream(hub.attach(AttachRequest::new("t")));
        hub.close_all();
        ends(&mut rx).await;
        assert_eq!(hub.sweep(Instant::now() + Duration::from_secs(7200)), 0);
    }

    #[tokio::test]
    async fn sweeper_task_exits_on_shutdown() {
        let hub = Arc::new(hub_with(SseHubConfig {
            sweep_interval: Duration::from_millis(10),
            ..SseHubConfig::default()
        }));
        let handle = hub.spawn_sweeper().expect("runtime handle");
        hub.close_all();
        tokio::time::timeout(Duration::from_secs(1), handle)
            .await
            .expect("sweeper exits")
            .unwrap();
    }
}
