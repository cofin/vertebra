use super::*;

#[test]
fn tiered_ring_set_response_round_trip() {
    let config = TieredRingConfig::default();
    let set = TieredRingSet::create(&config).expect("create");

    let headers_raw = b"\x04host\x09\x00localhost";
    let body = b"hello world";
    set.send_response(42, 200, headers_raw, body)
        .expect("send_response");

    let resp = set
        .try_recv_response()
        .expect("try_recv")
        .expect("should have response");
    assert_eq!(resp.correlation_id, 42);
    assert_eq!(resp.status, 200);
    assert_eq!(resp.headers_raw, &headers_raw[..]);
    assert_eq!(resp.body, &body[..]);
}

#[test]
fn tiered_ring_set_response_empty_body() {
    let config = TieredRingConfig::default();
    let set = TieredRingSet::create(&config).expect("create");

    set.send_response(99, 204, b"", b"").expect("send");

    let resp = set
        .try_recv_response()
        .expect("recv")
        .expect("should have response");
    assert_eq!(resp.correlation_id, 99);
    assert_eq!(resp.status, 204);
    assert!(resp.headers_raw.is_empty());
    assert!(resp.body.is_empty());
}

#[test]
fn tiered_ring_set_recv_none_when_empty() {
    let config = TieredRingConfig::default();
    let set = TieredRingSet::create(&config).expect("create");
    assert!(set.try_recv_response().expect("recv").is_none());
}

#[test]
fn tiered_ring_set_response_too_large() {
    let config = TieredRingConfig::default();
    let set = TieredRingSet::create(&config).expect("create");

    #[cfg(any(unix, windows))]
    {
        let overflow_body = vec![0xABu8; 3 * 1024 * 1024];
        set.send_response(77, 200, b"", &overflow_body)
            .expect("3 MiB response should spill into SHM overflow region");
        let received = set
            .try_recv_response()
            .expect("recv")
            .expect("should receive overflow response");
        assert_eq!(received.correlation_id, 77);
        assert_eq!(received.status, 200);
        assert_eq!(received.body.len(), overflow_body.len());

        let too_huge = vec![0u8; MAX_OVERFLOW_RESPONSE_SIZE + 1];
        let result = set.send_response(78, 200, b"", &too_huge);
        assert!(matches!(result, Err(RingPairError::ResponseTooLarge(_))));
    }

    #[cfg(not(any(unix, windows)))]
    {
        let huge_body = vec![0u8; 3 * 1024 * 1024];
        let result = set.send_response(1, 200, b"", &huge_body);
        assert!(matches!(result, Err(RingPairError::ResponseTooLarge(_))));
    }
}

#[test]
fn tiered_ring_set_selects_next_tier_near_boundary() {
    let config = TieredRingConfig::default();
    let set = TieredRingSet::create(&config).expect("create");

    // Small tier capacity is 4096 - SlotHeader::SIZE (8) = 4088 bytes
    // Frame size is RESPONSE_HEADER_SIZE (24) + headers_len + body_len
    // If total frame size is small.payload_capacity() + 1, it must select medium tier and succeed
    let small_cap = set.small.payload_capacity();
    let body_len = (small_cap + 1) - RESPONSE_HEADER_SIZE;
    let body = vec![7u8; body_len];
    set.send_response(123, 200, b"", &body)
        .expect("should route to medium tier and succeed");

    let resp = set
        .try_recv_response()
        .expect("recv")
        .expect("should have response");
    assert_eq!(resp.correlation_id, 123);
    assert_eq!(resp.body.len(), body_len);
}

#[test]
fn write_response_slot_rejects_oversized_headers() {
    let config = TieredRingConfig::default();
    let set = TieredRingSet::create(&config).expect("create");

    // Headers larger than 65535 bytes must be rejected with InvalidResponse
    let huge_headers = vec![0u8; 66_000];
    let err = set
        .send_response(1, 200, &huge_headers, b"")
        .expect_err("should reject oversized headers");
    assert!(matches!(err, RingPairError::InvalidResponse(_)));
}

#[test]
fn tiered_ring_set_fair_drain_rotates_across_tiers() {
    let config = TieredRingConfig::default();
    let set = TieredRingSet::create(&config).expect("create");

    // Enqueue 2 small responses and 1 medium response
    set.send_response(1, 200, b"", b"small-1")
        .expect("send small-1");
    set.send_response(2, 200, b"", b"small-2")
        .expect("send small-2");
    let medium_body = vec![b'm'; set.small.payload_capacity() + 64];
    set.send_response(3, 200, b"", &medium_body)
        .expect("send medium-3");

    let first = set.try_recv_response().unwrap().unwrap();
    let second = set.try_recv_response().unwrap().unwrap();
    let third = set.try_recv_response().unwrap().unwrap();

    // Because try_recv_response rotates the starting tier index on every call,
    // the medium response is drained on the second call instead of starving behind small-2.
    assert_eq!(first.correlation_id, 1);
    assert_eq!(second.correlation_id, 3);
    assert_eq!(third.correlation_id, 2);
}

mod prop_tests {
    use crate::transport::{BatchSnapshot, TransportNode};
    use proptest::prelude::*;

    proptest! {
        #[test]
        fn batch_snapshot_serialize_arbitrary(
            slab_data in proptest::collection::vec(any::<u8>(), 0..1024),
            node_count in 0usize..32,
            flags in any::<u32>(),
        ) {
            let nodes: Vec<TransportNode> = (0..node_count)
                .map(|i| TransportNode {
                    method_tag: (i % 9) as u8,
                    http_version_tag: 1,
                    request_flags: 0,
                    peer_addr_len: 0,
                    path_params_len: 0,
                    handler_id: i as u64,
                    correlation_id: i as u64 * 7,
                    path_offset: 0,
                    path_len: 0,
                    query_offset: 0,
                    query_len: 0,
                    headers_offset: 0,
                    headers_len: 0,
                    body_offset: 0,
                    body_len: 0,
                    custom_method_len: 0,
                    _reserved: [0; 7],
                })
                .collect();

            let flags = flags & !(crate::protocol::flags::COMPRESSED | crate::protocol::flags::SHM_OVERFLOW);
            let snap = BatchSnapshot::new_with_flags(slab_data, nodes, flags);
            let mut buf = vec![0u8; snap.serialized_size()];
            let written = snap.serialize_into(&mut buf);
            prop_assert_eq!(written, snap.serialized_size());

            let deserialized = BatchSnapshot::deserialize_from(&buf[..written])
                .expect("deserialize should succeed");
            prop_assert_eq!(deserialized.len(), node_count);
            prop_assert_eq!(deserialized.flags(), flags);
            for i in 0..node_count {
                prop_assert_eq!(deserialized.node(i).handler_id, i as u64);
                prop_assert_eq!(deserialized.node(i).correlation_id, i as u64 * 7);
            }
        }
    }
}

#[cfg(unix)]
#[test]
fn ring_pair_from_inherited_round_trips() {
    let config = RingPairConfig::default();
    let pair = RingPair::create(config).expect("create");

    // Get FDs for inheritance
    let req_fd = pair.request_ring_handle().expect("request ring handle");
    let resp_handles = pair.response_rings.handles();
    let req_notify_fd = pair.request_notifier.as_raw_fd();
    let resp_notify_fd = pair.response_notifier.as_raw_fd();

    // Simulate worker-side attach (same process, but tests the API)
    // Note: we can't truly test from_inherited in the same process because
    // the original RingPair still owns the FDs. Instead, verify the FDs are valid.
    assert!(req_fd >= 0);
    for h in &resp_handles {
        assert!(h.unwrap() >= 0);
    }
    assert!(req_notify_fd >= 0);
    assert!(resp_notify_fd >= 0);

    // Verify data round-trips through the request ring
    let data = b"inherited test";
    pair.request_ring.try_send(data, 0).expect("send");
    let mut buf = vec![0u8; 1024];
    let len = pair.request_ring.try_recv(&mut buf).expect("recv");
    assert_eq!(&buf[..len], data);
}

#[cfg(unix)]
#[test]
fn fd_set_returns_valid_fds() {
    let pair = RingPair::create(RingPairConfig::default()).expect("create");
    let fds = pair.fd_set();

    assert!(fds.req_ring_fd >= 0, "request ring FD should be valid");
    assert!(fds.resp_small_fd >= 0, "small response FD should be valid");
    assert!(fds.resp_medium_fd >= 0);
    assert!(fds.resp_large_fd >= 0);
    assert!(fds.resp_xlarge_fd >= 0);
    assert!(fds.req_notify_fd >= 0);
    assert!(fds.resp_notify_fd >= 0);
    assert!(fds.ctrl_notify_fd >= 0);
    #[cfg(not(target_os = "linux"))]
    {
        assert!(fds.req_notify_write_fd >= 0);
        assert!(fds.resp_notify_write_fd >= 0);
        assert!(fds.ctrl_notify_write_fd >= 0);
    }
    assert!(fds.req_ring_size > 0);
    assert!(fds.resp_small_size > 0);
}

#[cfg(any(unix, windows))]
#[test]
fn env_vars_protocol_complete() {
    let pair = RingPair::create(RingPairConfig::default()).expect("create");
    let fds = pair.fd_set();
    let vars = fds.to_env_vars(3);

    // Should contain all expected vars
    let keys: Vec<&str> = vars.iter().map(|(k, _)| k.as_str()).collect();
    assert!(keys.contains(&"VERTEBRA_TRANSPORT_MODE"));
    assert!(keys.contains(&"VERTEBRA_WORKER_ID"));
    assert!(keys.contains(&"VERTEBRA_REQ_RING_FD"));
    assert!(keys.contains(&"VERTEBRA_REQ_RING_SIZE"));
    assert!(keys.contains(&"VERTEBRA_RESP_RING_SMALL_FD"));
    assert!(keys.contains(&"VERTEBRA_RESP_RING_MEDIUM_FD"));
    assert!(keys.contains(&"VERTEBRA_RESP_RING_LARGE_FD"));
    assert!(keys.contains(&"VERTEBRA_RESP_RING_XLARGE_FD"));
    assert!(keys.contains(&"VERTEBRA_REQ_NOTIFY_FD"));
    assert!(keys.contains(&"VERTEBRA_RESP_NOTIFY_FD"));
    assert!(keys.contains(&"VERTEBRA_CTRL_NOTIFY_FD"));
    #[cfg(all(unix, not(target_os = "linux")))]
    {
        assert!(keys.contains(&"VERTEBRA_REQ_NOTIFY_WRITE_FD"));
        assert!(keys.contains(&"VERTEBRA_RESP_NOTIFY_WRITE_FD"));
        assert!(keys.contains(&"VERTEBRA_CTRL_NOTIFY_WRITE_FD"));
    }
    #[cfg(windows)]
    {
        assert!(!keys.contains(&"VERTEBRA_REQ_NOTIFY_WRITE_FD"));
        assert!(!keys.contains(&"VERTEBRA_RESP_NOTIFY_WRITE_FD"));
        assert!(!keys.contains(&"VERTEBRA_CTRL_NOTIFY_WRITE_FD"));
        for handle_key in [
            "VERTEBRA_REQ_RING_FD",
            "VERTEBRA_RESP_RING_SMALL_FD",
            "VERTEBRA_RESP_RING_MEDIUM_FD",
            "VERTEBRA_RESP_RING_LARGE_FD",
            "VERTEBRA_RESP_RING_XLARGE_FD",
            "VERTEBRA_REQ_NOTIFY_FD",
            "VERTEBRA_RESP_NOTIFY_FD",
            "VERTEBRA_CTRL_NOTIFY_FD",
        ] {
            let raw = &vars.iter().find(|(k, _)| k == handle_key).unwrap().1;
            let parsed: usize = raw.parse().expect("handle env var should parse as usize");
            assert_ne!(parsed, 0, "{handle_key} must be non-null");
        }
    }

    // Worker ID should be 3
    let worker_id = vars
        .iter()
        .find(|(k, _)| k == "VERTEBRA_WORKER_ID")
        .unwrap();
    assert_eq!(worker_id.1, "3");

    // Transport mode should be shm
    let mode = vars
        .iter()
        .find(|(k, _)| k == "VERTEBRA_TRANSPORT_MODE")
        .unwrap();
    assert_eq!(mode.1, "shm");
}

#[cfg(any(unix, windows))]
#[test]
fn ring_pair_handle_env_round_trip_and_from_env_validation() {
    static ENV_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    struct EnvReset(Vec<(&'static str, Option<String>)>);
    impl Drop for EnvReset {
        fn drop(&mut self) {
            for (k, prev) in self.0.drain(..) {
                // SAFETY: serialized by `ENV_LOCK` for this test.
                unsafe {
                    match prev {
                        Some(v) => std::env::set_var(k, v),
                        None => std::env::remove_var(k),
                    }
                }
            }
        }
    }

    const KEYS: &[&str] = &[
        "VERTEBRA_TRANSPORT_MODE",
        "VERTEBRA_WORKER_ID",
        "VERTEBRA_REQ_RING_FD",
        "VERTEBRA_REQ_RING_SIZE",
        "VERTEBRA_RESP_RING_SMALL_FD",
        "VERTEBRA_RESP_RING_SMALL_SIZE",
        "VERTEBRA_RESP_RING_MEDIUM_FD",
        "VERTEBRA_RESP_RING_MEDIUM_SIZE",
        "VERTEBRA_RESP_RING_LARGE_FD",
        "VERTEBRA_RESP_RING_LARGE_SIZE",
        "VERTEBRA_RESP_RING_XLARGE_FD",
        "VERTEBRA_RESP_RING_XLARGE_SIZE",
        "VERTEBRA_REQ_NOTIFY_FD",
        "VERTEBRA_RESP_NOTIFY_FD",
        "VERTEBRA_CTRL_NOTIFY_FD",
        "VERTEBRA_REQ_NOTIFY_WRITE_FD",
        "VERTEBRA_RESP_NOTIFY_WRITE_FD",
        "VERTEBRA_CTRL_NOTIFY_WRITE_FD",
    ];

    let _guard = ENV_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    let saved = KEYS
        .iter()
        .map(|&k| (k, std::env::var(k).ok()))
        .collect::<Vec<_>>();
    let _reset = EnvReset(saved);

    for &k in KEYS {
        // SAFETY: serialized by `ENV_LOCK` for this test.
        unsafe { std::env::remove_var(k) };
    }

    let missing = RingPair::from_env(RingPairConfig::compact());
    assert!(matches!(
        missing,
        Err(RingPairError::EnvVar(ref key)) if key == "VERTEBRA_REQ_RING_FD"
    ));

    let pair = RingPair::create(RingPairConfig::compact()).expect("create");
    let vars = pair.fd_set().to_env_vars(1);
    for (k, v) in &vars {
        if k.ends_with("_FD") {
            assert!(!v.is_empty());
            #[cfg(windows)]
            {
                let parsed: usize = v.parse().expect("Windows handle parses as usize");
                assert_ne!(parsed, 0);
            }
        }
        // SAFETY: serialized by `ENV_LOCK` for this test.
        unsafe { std::env::set_var(k, v) };
    }

    // SAFETY: serialized by `ENV_LOCK` for this test.
    unsafe { std::env::set_var("VERTEBRA_REQ_RING_FD", "not-a-handle") };
    let bad_req = RingPair::from_env(RingPairConfig::compact());
    assert!(matches!(
        bad_req,
        Err(RingPairError::EnvVar(ref key)) if key == "VERTEBRA_REQ_RING_FD"
    ));

    #[cfg(windows)]
    {
        // SAFETY: serialized by `ENV_LOCK` for this test.
        unsafe { std::env::set_var("VERTEBRA_REQ_RING_FD", "0") };
        let null_req = RingPair::from_env(RingPairConfig::compact());
        assert!(matches!(
            null_req,
            Err(RingPairError::EnvVar(ref key)) if key == "VERTEBRA_REQ_RING_FD"
        ));

        let valid_req = &vars
            .iter()
            .find(|(k, _)| k == "VERTEBRA_REQ_RING_FD")
            .unwrap()
            .1;
        // SAFETY: serialized by `ENV_LOCK` for this test.
        unsafe {
            std::env::set_var("VERTEBRA_REQ_RING_FD", valid_req);
            std::env::set_var("VERTEBRA_CTRL_NOTIFY_FD", "0");
        }
        let null_ctrl = RingPair::from_env(RingPairConfig::compact());
        assert!(matches!(
            null_ctrl,
            Err(RingPairError::EnvVar(ref key)) if key == "VERTEBRA_CTRL_NOTIFY_FD"
        ));

        // SAFETY: serialized by `ENV_LOCK` for this test.
        unsafe {
            std::env::set_var(
                "VERTEBRA_REQ_RING_FD",
                (windows_sys::Win32::Foundation::INVALID_HANDLE_VALUE as usize).to_string(),
            );
        }
        let invalid_req = RingPair::from_env(RingPairConfig::compact());
        assert!(matches!(
            invalid_req,
            Err(RingPairError::EnvVar(ref key)) if key == "VERTEBRA_REQ_RING_FD"
        ));
    }
}

#[cfg(any(unix, windows))]
#[test]
fn all_fds_for_make_inheritable() {
    let pair = RingPair::create(RingPairConfig::default()).expect("create");
    let fds = pair.all_fds();
    #[cfg(any(target_os = "linux", windows))]
    assert_eq!(fds.len(), 8); // req_ring + 4 resp tiers + 3 notifiers
    #[cfg(all(unix, not(target_os = "linux")))]
    assert_eq!(fds.len(), 11); // req_ring + 4 resp tiers + 3 pipe pairs (read + write)
    for fd in &fds {
        #[cfg(unix)]
        assert!(*fd >= 0, "all FDs should be valid");
        #[cfg(windows)]
        assert!(!fd.is_null(), "all Windows handles should be non-null");
    }
}

#[test]
fn ring_pair_compact_profile_and_slot_reconstruction() {
    let compact = RingPairConfig::compact();
    assert_eq!(compact.request_slots, 64);
    assert_eq!(compact.response_tiers.small.slot_count, 256);
    assert_eq!(compact.response_tiers.medium.slot_count, 32);
    assert_eq!(compact.response_tiers.large.slot_count, 8);
    assert_eq!(compact.response_tiers.xlarge.slot_count, 2);

    let req_layout = RingLayout::new(
        compact.request_slot_size,
        compact.request_slots,
        ChannelMode::Mpmc,
    );
    assert_eq!(
        RingLayout::slots_from_total_size(
            compact.request_slot_size,
            req_layout.total_size,
            ChannelMode::Mpmc,
        ),
        Some(64)
    );

    let small_layout = RingLayout::new(
        compact.response_tiers.small.slot_size,
        compact.response_tiers.small.slot_count,
        ChannelMode::Spsc,
    );
    assert_eq!(
        RingLayout::slots_from_total_size(
            compact.response_tiers.small.slot_size,
            small_layout.total_size,
            ChannelMode::Spsc,
        ),
        Some(256)
    );
}

#[cfg(unix)]
#[test]
fn file_backed_overflow_round_trip() {
    let mut region = crate::shm::ShmRegion::create_file_backed("/tmp/vtb-test-ovf", 8192)
        .expect("create file-backed overflow");
    region.disarm_unlink();
    // SAFETY: `region` was freshly created with 8192 bytes, and 18 bytes fit within it.
    unsafe {
        std::ptr::copy_nonoverlapping(b"hello-tmp-overflow".as_ptr(), region.as_ptr(), 18);
    }
    let opened =
        crate::shm::ShmRegion::open_named("/tmp/vtb-test-ovf", 8192).expect("open file-backed");
    // SAFETY: `opened` mapped 8192 bytes and is valid for an 18-byte immutable slice.
    let slice = unsafe { std::slice::from_raw_parts(opened.as_ptr(), 18) };
    assert_eq!(slice, b"hello-tmp-overflow");
    let _ = crate::shm::shm_unlink_named("/tmp/vtb-test-ovf");
}

#[test]
fn vre2_frame_roundtrips_flags_across_tiers_and_overflow() {
    use crate::ipc::{FLAG_FINAL, FLAG_HEADERS_SENT, FLAG_STREAMING, FLAG_TRAILERS};

    let config = TieredRingConfig::default();
    let set = TieredRingSet::create(&config).expect("create");
    let headers = b"\x04x-id\x01\x001";
    let small_flags = FLAG_STREAMING | FLAG_FINAL;

    let cases: &[(u64, u16, u16, usize)] = &[
        (1, 200, small_flags, 2),
        (
            2,
            201,
            FLAG_STREAMING | FLAG_HEADERS_SENT,
            set.small.payload_capacity() + 32,
        ),
        (
            3,
            202,
            FLAG_STREAMING | FLAG_TRAILERS,
            set.medium.payload_capacity() + 32,
        ),
        (4, 203, FLAG_FINAL, set.large.payload_capacity() + 32),
    ];

    for &(corr_id, status, flags, body_len) in cases {
        let body = vec![(corr_id as u8).wrapping_mul(17); body_len];
        set.send_response_with_flags(corr_id, status, flags, headers, &body)
            .expect("send flagged response");
        let resp = set
            .try_recv_response()
            .expect("recv")
            .expect("response present");
        assert_eq!(resp.correlation_id, corr_id);
        assert_eq!(resp.status, status);
        assert_eq!(resp.flags, flags);
        assert_eq!(resp.headers_raw.as_ref(), headers);
        assert_eq!(resp.body.as_ref(), body.as_slice());
    }

    #[cfg(any(unix, windows))]
    {
        let overflow_flags = FLAG_STREAMING | FLAG_TRAILERS | FLAG_FINAL;
        let overflow_body = vec![0x5Au8; set.xlarge.payload_capacity() + 4096];
        set.send_response_with_flags(99, 206, overflow_flags, headers, &overflow_body)
            .expect("send overflow response");
        let mut seen = None;
        let drained = set
            .drain_frames_with(4, |frame| {
                seen = Some((
                    frame.correlation_id,
                    frame.status,
                    frame.flags,
                    frame.headers_raw.to_vec(),
                    frame.body.len(),
                ));
            })
            .expect("drain overflow frame");
        assert_eq!(drained, 1);
        assert_eq!(
            seen,
            Some((
                99,
                206,
                overflow_flags,
                headers.to_vec(),
                overflow_body.len()
            ))
        );
    }
}

#[test]
fn vre2_parse_frame_rejects_legacy_magics_truncation_and_overflow() {
    let mut legacy_vres = vec![0u8; 20];
    legacy_vres[0..4].copy_from_slice(&0x56_52_45_53u32.to_le_bytes());
    assert!(matches!(
        ResponseData::parse_frame(&legacy_vres),
        Err(RingPairError::InvalidResponse("bad magic"))
    ));

    let mut legacy_vrsf = vec![0u8; 22];
    legacy_vrsf[0..4].copy_from_slice(&0x56_52_53_46u32.to_le_bytes());
    assert!(matches!(
        ResponseData::parse_frame(&legacy_vrsf),
        Err(RingPairError::InvalidResponse("bad magic"))
    ));

    let mut short_vre2 = vec![0u8; RESPONSE_HEADER_SIZE - 1];
    short_vre2[0..4].copy_from_slice(&RESPONSE_FRAME_MAGIC.to_le_bytes());
    assert!(matches!(
        ResponseData::parse_frame(&short_vre2),
        Err(RingPairError::InvalidResponse("too short"))
    ));

    let mut truncated = vec![0u8; RESPONSE_HEADER_SIZE + 4];
    truncated[0..4].copy_from_slice(&RESPONSE_FRAME_MAGIC.to_le_bytes());
    truncated[16..20].copy_from_slice(&3u32.to_le_bytes());
    truncated[20..24].copy_from_slice(&2u32.to_le_bytes());
    assert!(matches!(
        ResponseData::parse_frame(&truncated),
        Err(RingPairError::InvalidResponse("truncated"))
    ));

    let mut overflow = vec![0u8; RESPONSE_HEADER_SIZE];
    overflow[0..4].copy_from_slice(&RESPONSE_FRAME_MAGIC.to_le_bytes());
    overflow[16..20].copy_from_slice(&u32::MAX.to_le_bytes());
    overflow[20..24].copy_from_slice(&1u32.to_le_bytes());
    assert!(matches!(
        ResponseData::parse_frame(&overflow),
        Err(RingPairError::InvalidResponse("length overflow"))
    ));

    let mut valid = vec![0u8; RESPONSE_HEADER_SIZE + 7];
    write_response_frame(&mut valid, 42, 200, 0x0015, b"hdr", b"body");
    let (corr, status, hdrs, body) =
        ResponseData::parse_slice(&valid).expect("parse_slice delegates to parse_frame");
    assert_eq!(
        (corr, status, hdrs, body),
        (42, 200, &b"hdr"[..], &b"body"[..])
    );
}

#[test]
fn concurrent_control_ring_drains_deliver_every_event_once() {
    use std::collections::HashSet;
    use std::sync::{Arc, Barrier, Mutex};
    use std::thread;

    const TOTAL_EVENTS: u64 = 2000;
    const DRAINERS: usize = 4;

    let pair = Arc::new(RingPair::create(RingPairConfig::compact()).expect("create ring pair"));
    let barrier = Arc::new(Barrier::new(DRAINERS + 1));
    let done = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let closed_seen = Arc::new(Mutex::new(Vec::<u64>::with_capacity(TOTAL_EVENTS as usize)));
    let credit_seen = Arc::new(Mutex::new(Vec::<(u64, u64)>::with_capacity(
        TOTAL_EVENTS as usize,
    )));

    let mut handles = Vec::with_capacity(DRAINERS);
    for _ in 0..DRAINERS {
        let pair_c = Arc::clone(&pair);
        let barrier_c = Arc::clone(&barrier);
        let done_c = Arc::clone(&done);
        let closed_c = Arc::clone(&closed_seen);
        let credit_c = Arc::clone(&credit_seen);
        handles.push(thread::spawn(move || {
            barrier_c.wait();
            let mut local_closed = Vec::new();
            let mut local_credits = Vec::new();
            loop {
                pair_c.drain_closed_streams(&mut local_closed);
                pair_c.drain_stream_credits(&mut local_credits);
                if done_c.load(std::sync::atomic::Ordering::Acquire) {
                    pair_c.drain_closed_streams(&mut local_closed);
                    pair_c.drain_stream_credits(&mut local_credits);
                    break;
                }
                thread::yield_now();
            }
            closed_c.lock().unwrap().extend(local_closed);
            credit_c.lock().unwrap().extend(local_credits);
        }));
    }

    barrier.wait();
    for id in 1..=TOTAL_EVENTS {
        while !pair.push_closed_stream(id) {
            thread::yield_now();
        }
        while !pair.push_stream_credit(id, id * 3) {
            thread::yield_now();
        }
    }
    done.store(true, std::sync::atomic::Ordering::Release);
    for h in handles {
        h.join().expect("drainer thread panicked");
    }

    let mut tail_closed = Vec::new();
    let mut tail_credits = Vec::new();
    pair.drain_closed_streams(&mut tail_closed);
    pair.drain_stream_credits(&mut tail_credits);
    closed_seen.lock().unwrap().extend(tail_closed);
    credit_seen.lock().unwrap().extend(tail_credits);

    let closed = closed_seen.lock().unwrap();
    let credits = credit_seen.lock().unwrap();
    assert_eq!(closed.len(), TOTAL_EVENTS as usize);
    assert_eq!(credits.len(), TOTAL_EVENTS as usize);

    let closed_set: HashSet<u64> = closed.iter().copied().collect();
    assert_eq!(closed_set.len(), TOTAL_EVENTS as usize);
    for id in 1..=TOTAL_EVENTS {
        assert!(closed_set.contains(&id), "missing closed id {id}");
    }

    let credit_set: HashSet<(u64, u64)> = credits.iter().copied().collect();
    assert_eq!(credit_set.len(), TOTAL_EVENTS as usize);
    for id in 1..=TOTAL_EVENTS {
        assert!(
            credit_set.contains(&(id, id * 3)),
            "missing credit grant ({id}, {})",
            id * 3
        );
    }
}

#[test]
fn tiered_ring_set_small_only_burst_keeps_mask_zero() {
    let config = TieredRingConfig::compact();
    let set = TieredRingSet::create(&config).expect("create");
    assert_eq!(set.active_tier_mask(), 0);

    // try_recv_view small-only burst
    for id in 1..=8u64 {
        set.send_response(id, 200, b"", b"ok").expect("send");
    }
    assert_eq!(set.active_tier_mask(), 0);
    for expected in 1..=8u64 {
        let view = set
            .try_recv_view()
            .expect("try_recv_view")
            .expect("expected view");
        let frame = ResponseData::parse_frame(view.as_slice()).expect("parse");
        assert_eq!(frame.correlation_id, expected);
        assert_eq!(frame.body, b"ok");
    }
    assert!(set.try_recv_view().expect("empty").is_none());
    assert_eq!(set.active_tier_mask(), 0);

    // drain_frames_with small-only burst
    for id in 10..=17u64 {
        set.send_response(id, 201, b"", b"drained").expect("send");
    }
    assert_eq!(set.active_tier_mask(), 0);
    let mut drained_ids = Vec::new();
    let count = set
        .drain_frames_with(16, |frame| drained_ids.push(frame.correlation_id))
        .expect("drain");
    assert_eq!(count, 8);
    assert_eq!(drained_ids, (10..=17u64).collect::<Vec<_>>());
    assert_eq!(set.active_tier_mask(), 0);

    // try_recv_response small-only burst
    for id in 20..=27u64 {
        set.send_response(id, 202, b"", b"resp").expect("send");
    }
    assert_eq!(set.active_tier_mask(), 0);
    for expected in 20..=27u64 {
        let resp = set
            .try_recv_response()
            .expect("recv")
            .expect("expected response");
        assert_eq!(resp.correlation_id, expected);
        assert_eq!(resp.status, 202);
        assert_eq!(resp.body.as_ref(), b"resp");
    }
    assert!(set.try_recv_response().expect("empty").is_none());
    assert_eq!(set.active_tier_mask(), 0);
}

#[test]
fn tiered_ring_set_concurrent_non_small_send_and_clear_never_strands() {
    use std::sync::{Arc, Barrier};
    use std::thread;

    let config = TieredRingConfig::compact();
    let set = Arc::new(TieredRingSet::create(&config).expect("create"));
    let small_cap = set.small.payload_capacity();
    let medium_cap = set.medium.payload_capacity();
    let large_cap = set.large.payload_capacity();

    let medium_body = vec![b'm'; small_cap + 64];
    let large_body = vec![b'l'; medium_cap + 64];
    let xlarge_body = vec![b'x'; large_cap + 64];

    const TOTAL_PER_TIER: u64 = 150;
    const TOTAL: u64 = TOTAL_PER_TIER * 3;
    let barrier = Arc::new(Barrier::new(2));

    let tx_set = Arc::clone(&set);
    let tx_barrier = Arc::clone(&barrier);
    let producer = thread::spawn(move || {
        tx_barrier.wait();
        for i in 0..TOTAL_PER_TIER {
            let base = i * 3;
            tx_set
                .send_response_blocking(base + 1, 200, b"", &medium_body)
                .expect("send medium");
            tx_set
                .send_response_blocking(base + 2, 200, b"", &large_body)
                .expect("send large");
            tx_set
                .send_response_blocking(base + 3, 200, b"", &xlarge_body)
                .expect("send xlarge");
        }
    });

    barrier.wait();
    let mut seen = Vec::with_capacity(TOTAL as usize);
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while seen.len() < TOTAL as usize {
        let count = set
            .drain_frames_with(32, |frame| seen.push(frame.correlation_id))
            .expect("drain");
        if count == 0 {
            assert!(
                std::time::Instant::now() < deadline,
                "stranded non-small frame: received {}/{}, mask={:#x}, has_any_data={}",
                seen.len(),
                TOTAL,
                set.active_tier_mask(),
                set.has_any_data()
            );
            thread::yield_now();
        }
    }

    producer.join().expect("producer panicked");
    assert_eq!(seen.len(), TOTAL as usize);
    // Clear any tier bit set by the producer resuming `mark_tier_active` after the
    // consumer already drained the final frame.
    assert_eq!(
        set.drain_frames_with(32, |_| {}).expect("trailing drain"),
        0
    );
    assert_eq!(set.active_tier_mask(), 0);
    assert!(!set.has_any_data());
}

#[test]
fn tiered_ring_set_prepare_sleep_repairs_missing_active_tier_bits_and_sync_error_marks_bit() {
    use crate::channel::ChannelError;
    use crate::sync::SyncError;
    use std::sync::atomic::Ordering;

    let config = TieredRingConfig::compact();
    let set = TieredRingSet::create(&config).expect("create");

    for (ring, cid) in [(&set.medium, 101u64), (&set.large, 102), (&set.xlarge, 103)] {
        let body = b"unmarked";
        let total = RESPONSE_HEADER_SIZE + body.len();
        ring.try_send_with(total, 0, |slot| {
            write_response_frame(slot, cid, 200, crate::ipc::FLAG_FINAL, b"", body);
        })
        .expect("direct ring send");
    }

    assert_eq!(set.active_tier_mask(), 0);
    assert!(set.has_any_data());
    assert_eq!(set.drain_frames_with(8, |_| {}).expect("drain"), 0);

    assert!(!set.prepare_sleep());
    assert_eq!(set.small.consumer_sleeping().load(Ordering::SeqCst), 0);
    assert_eq!(
        set.active_tier_mask(),
        TIER_BIT_MEDIUM | TIER_BIT_LARGE | TIER_BIT_XLARGE
    );

    let mut seen = Vec::new();
    assert_eq!(
        set.drain_frames_with(8, |frame| seen.push(frame.correlation_id))
            .expect("drain repaired"),
        3
    );
    assert_eq!(seen, vec![101, 102, 103]);
    assert_eq!(set.active_tier_mask(), 0);
    assert!(set.prepare_sleep());
    set.cancel_sleep();

    assert!(matches!(
        set.finish_tier_send(TIER_BIT_MEDIUM, Err(ChannelError::Full)),
        Err(RingPairError::Channel(ChannelError::Full))
    ));
    assert_eq!(set.active_tier_mask(), 0);

    assert!(matches!(
        set.finish_tier_send(
            TIER_BIT_LARGE,
            Err(ChannelError::Sync(SyncError::Unsupported))
        ),
        Err(RingPairError::Channel(ChannelError::Sync(
            SyncError::Unsupported
        )))
    ));
    assert_eq!(set.active_tier_mask(), TIER_BIT_LARGE);
    assert_eq!(set.drain_frames_with(8, |_| {}).expect("clear empty"), 0);
    assert_eq!(set.active_tier_mask(), 0);
}
