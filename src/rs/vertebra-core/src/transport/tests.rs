use super::headers::encode_path_params_vec;
use super::snapshot::BATCH_HEADER_SIZE;
use super::*;

#[test]
fn request_text_handles_non_ascii_and_invalid_bytes() {
    assert_eq!(fast_utf8_str(b"/health"), "/health");
    assert_eq!(fast_utf8_str("/東京".as_bytes()), "/東京");
    assert_eq!(fast_utf8_str(&[0xff]), "");
}

#[test]
fn compact_params_reserve_only_the_encoded_size() {
    let name = "x".repeat(255);
    let value = "y".repeat(65535);
    for count in [0, 1, 3, 4, 5, 6] {
        let pairs = std::iter::repeat_n((name.as_str(), value.as_str()), count);
        let encoded = encode_path_params_vec(pairs);
        assert_eq!(encoded.len(), encoded.capacity());
        assert_eq!(encoded.len(), count * (3 + 255 + 65535));
        assert_eq!(iter_raw_headers(&encoded).count(), count);
    }

    let oversized_name = "x".repeat(260);
    let oversized_value = "y".repeat(65540);
    assert!(encode_path_params_vec([(oversized_name.as_str(), "v")]).is_empty());
    assert!(encode_path_params_vec([("k", oversized_value.as_str())]).is_empty());
}

#[test]
fn transport_node_layout_matches_ring_reader() {
    // Must match ring_reader.py _NODE_SIZE and _NODE_FMT
    assert_eq!(std::mem::size_of::<TransportNode>(), 64);
    assert_eq!(std::mem::align_of::<TransportNode>(), 8);

    // Verify field offsets via a zeroed node with known values
    let node = TransportNode {
        method_tag: 1,
        http_version_tag: 2,
        request_flags: 0,
        peer_addr_len: 0,
        path_params_len: 0,
        handler_id: 0x_DEAD_BEEF_CAFE_BABE,
        correlation_id: 0x_1234_5678_9ABC_DEF0,
        path_offset: 100,
        path_len: 200,
        query_offset: 300,
        query_len: 400,
        headers_offset: 500,
        headers_len: 600,
        body_offset: 700,
        body_len: 800,
        custom_method_len: 8,
        _reserved: [0; 7],
    };

    // SAFETY: `TransportNode` is a 64-byte `#[repr(C)]` struct of plain integer fields.
    let bytes: [u8; 64] = unsafe { std::mem::transmute::<TransportNode, [u8; 64]>(node) };

    // method_tag at offset 0
    assert_eq!(bytes[0], 1);
    // http_version_tag at offset 1
    assert_eq!(bytes[1], 2);
    // handler_id at offset 8 (LE)
    assert_eq!(
        u64::from_le_bytes(bytes[8..16].try_into().unwrap()),
        0x_DEAD_BEEF_CAFE_BABE
    );
    // correlation_id at offset 16
    assert_eq!(
        u64::from_le_bytes(bytes[16..24].try_into().unwrap()),
        0x_1234_5678_9ABC_DEF0
    );
    // path_offset at offset 24
    assert_eq!(u32::from_le_bytes(bytes[24..28].try_into().unwrap()), 100);
    // custom_method_len at offset 56
    assert_eq!(bytes[56], 8);
}

// --- TransportNode tests ---

#[test]
fn transport_node_method_names() {
    for (tag, name) in [
        (0, "GET"),
        (1, "POST"),
        (2, "PUT"),
        (3, "DELETE"),
        (4, "PATCH"),
        (5, "HEAD"),
        (6, "OPTIONS"),
        (7, "TRACE"),
        (8, "CONNECT"),
        (9, "QUERY"),
        (255, "UNKNOWN"),
    ] {
        let node = TransportNode {
            method_tag: tag,
            ..Default::default()
        };
        assert_eq!(node.method_name(), name);
    }
}

#[test]
fn transport_node_http_versions() {
    for (tag, version) in [(0, "1.0"), (1, "1.1"), (2, "2"), (3, "3"), (255, "1.1")] {
        let node = TransportNode {
            http_version_tag: tag,
            ..Default::default()
        };
        assert_eq!(node.http_version(), version);
    }
}

// --- BatchSnapshot tests ---

#[test]
fn snapshot_accessors() {
    let mut slab = Vec::new();
    slab.extend_from_slice(b"/hello"); // 0..6
    slab.extend_from_slice(b"q=1"); // 6..9
    slab.extend_from_slice(b"raw-headers"); // 9..20
    slab.extend_from_slice(b"body data"); // 20..29

    let nodes = vec![TransportNode {
        method_tag: 0,
        http_version_tag: 1,
        request_flags: 0,
        peer_addr_len: 0,
        path_params_len: 0,
        handler_id: 42,
        correlation_id: 1,
        path_offset: 0,
        path_len: 6,
        query_offset: 6,
        query_len: 3,
        headers_offset: 9,
        headers_len: 11,
        body_offset: 20,
        body_len: 9,
        custom_method_len: 0,
        _reserved: [0; 7],
    }];

    let snapshot = BatchSnapshot::new(slab, nodes);
    assert_eq!(snapshot.len(), 1);
    assert_eq!(snapshot.path(0), "/hello");
    assert_eq!(snapshot.query(0), Some("q=1"));
    assert_eq!(snapshot.headers_raw(0), b"raw-headers");
    assert_eq!(snapshot.body(0), b"body data");
    assert_eq!(snapshot.node(0).handler_id, 42);
    assert_eq!(snapshot.node(0).method_name(), "GET");
}

#[test]
fn snapshot_empty_fields() {
    let nodes = vec![TransportNode::default()];
    let snapshot = BatchSnapshot::new(Vec::new(), nodes);
    assert_eq!(snapshot.path(0), "");
    assert_eq!(snapshot.query(0), None);
    assert_eq!(snapshot.headers_raw(0), &[] as &[u8]);
    assert_eq!(snapshot.body(0), &[] as &[u8]);
}

#[test]
fn snapshot_multiple_nodes() {
    let mut slab = Vec::new();
    slab.extend_from_slice(b"/a"); // 0..2
    slab.extend_from_slice(b"/b"); // 2..4

    let nodes = vec![
        TransportNode {
            correlation_id: 1,
            path_offset: 0,
            path_len: 2,
            ..Default::default()
        },
        TransportNode {
            correlation_id: 2,
            path_offset: 2,
            path_len: 2,
            ..Default::default()
        },
    ];

    let snapshot = BatchSnapshot::new(slab, nodes);
    assert_eq!(snapshot.len(), 2);
    assert_eq!(snapshot.path(0), "/a");
    assert_eq!(snapshot.path(1), "/b");
}

// --- decode_headers_raw tests ---

#[test]
fn decode_empty_headers() {
    assert!(decode_headers_raw(&[]).is_empty());
}

#[test]
fn decode_single_header() {
    let mut buf = Vec::new();
    let name = b"host";
    let value = b"localhost";
    buf.push(name.len() as u8);
    buf.extend_from_slice(name);
    buf.extend_from_slice(&(value.len() as u16).to_le_bytes());
    buf.extend_from_slice(value);

    let headers = decode_headers_raw(&buf);
    assert_eq!(headers.len(), 1);
    assert_eq!(headers[0], (b"host".to_vec(), b"localhost".to_vec()));
}

#[test]
fn decode_multiple_headers() {
    let mut buf = Vec::new();
    for (name, value) in &[("host", "example.com"), ("content-type", "text/plain")] {
        buf.push(name.len() as u8);
        buf.extend_from_slice(name.as_bytes());
        buf.extend_from_slice(&(value.len() as u16).to_le_bytes());
        buf.extend_from_slice(value.as_bytes());
    }

    let headers = decode_headers_raw(&buf);
    assert_eq!(headers.len(), 2);
    assert_eq!(headers[0], (b"host".to_vec(), b"example.com".to_vec()));
    assert_eq!(
        headers[1],
        (b"content-type".to_vec(), b"text/plain".to_vec())
    );
}

#[test]
fn decode_truncated_header_is_safe() {
    // Name length says 10 but only 3 bytes available
    let buf = vec![10u8, b'a', b'b', b'c'];
    let headers = decode_headers_raw(&buf);
    assert!(headers.is_empty());
}

#[test]
fn batch_snapshot_serialize_empty() {
    let snap = BatchSnapshot::new(vec![], vec![]);
    assert_eq!(snap.serialized_size(), BATCH_HEADER_SIZE);

    let mut buf = vec![0u8; snap.serialized_size()];
    let written = snap.serialize_into(&mut buf);
    assert_eq!(written, BATCH_HEADER_SIZE);

    let deserialized = BatchSnapshot::deserialize_from(&buf).expect("deserialize");
    assert_eq!(deserialized.len(), 0);
    assert!(deserialized.is_empty());
}

#[test]
fn batch_snapshot_serialize_single_node() {
    let slab = b"GET /hello HTTP/1.1\r\n".to_vec();
    let node = TransportNode {
        method_tag: 0,
        http_version_tag: 1,
        request_flags: 0,
        peer_addr_len: 0,
        path_params_len: 0,
        handler_id: 42,
        correlation_id: 99,
        path_offset: 4,
        path_len: 6,
        query_offset: 0,
        query_len: 0,
        headers_offset: 0,
        headers_len: 0,
        body_offset: 0,
        body_len: 0,
        custom_method_len: 0,
        _reserved: [0; 7],
    };

    let snap = BatchSnapshot::new(slab.clone(), vec![node]);
    let size = snap.serialized_size();
    assert_eq!(size, BATCH_HEADER_SIZE + 64 + slab.len());

    let mut buf = vec![0u8; size];
    snap.serialize_into(&mut buf);

    let deserialized = BatchSnapshot::deserialize_from(&buf).expect("deserialize");
    assert_eq!(deserialized.len(), 1);
    assert_eq!(deserialized.node(0).handler_id, 42);
    assert_eq!(deserialized.node(0).correlation_id, 99);
    assert_eq!(deserialized.node(0).method_tag, 0);
    assert_eq!(deserialized.node(0).path_offset, 4);
    assert_eq!(deserialized.node(0).path_len, 6);
    assert_eq!(deserialized.path(0), "/hello");
}

#[test]
fn batch_snapshot_serialize_with_flags() {
    let snap = BatchSnapshot::new_with_flags(vec![0; 10], vec![], 0x41);
    let mut buf = vec![0u8; snap.serialized_size()];
    snap.serialize_into(&mut buf);

    let deserialized = BatchSnapshot::deserialize_from(&buf).expect("deserialize");
    assert_eq!(deserialized.flags(), 0x41);
}

#[test]
fn batch_snapshot_serialize_multi_node() {
    let slab = vec![0u8; 256];
    let nodes: Vec<TransportNode> = (0..64)
        .map(|i| TransportNode {
            method_tag: 0,
            http_version_tag: 1,
            request_flags: 0,
            peer_addr_len: 0,
            path_params_len: 0,
            handler_id: i as u64,
            correlation_id: i as u64 + 1000,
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

    let snap = BatchSnapshot::new(slab, nodes);
    assert_eq!(snap.len(), 64);

    let mut buf = vec![0u8; snap.serialized_size()];
    snap.serialize_into(&mut buf);

    let deserialized = BatchSnapshot::deserialize_from(&buf).expect("deserialize");
    assert_eq!(deserialized.len(), 64);
    for i in 0..64 {
        assert_eq!(deserialized.node(i).handler_id, i as u64);
        assert_eq!(deserialized.node(i).correlation_id, i as u64 + 1000);
    }
}

#[test]
fn shm_batch_writer_places_path_params_after_each_body() {
    let params = encode_path_params([("tenant", "red"), ("id", "a%2Fb")]);
    let node = |params_len: usize, body: &[u8]| TransportNode {
        path_len: 4,
        headers_len: 0,
        body_len: body.len() as u32,
        path_params_len: params_len as u32,
        ..Default::default()
    };
    let mut writer = ShmBatchWriter {
        nodes: vec![node(params.len(), b"body"), node(0, b"xy")],
        components: vec![b"/one", b"body", &params, b"/two", b"xy"],
        flags: 0,
    };
    let mut wire = vec![0u8; writer.serialized_size()];
    writer.serialize_into(&mut wire);

    let snap = BatchSnapshot::deserialize_from(&wire).expect("deserialize");
    assert_eq!(size_of::<TransportNode>(), 64);
    assert_eq!(snap.body(0), b"body");
    assert_eq!(snap.path_params_raw(0), params.as_ref());
    assert_eq!(snap.path(1), "/two");
    assert_eq!(snap.body(1), b"xy");
    assert!(snap.path_params_raw(1).is_empty());
    let decoded: Vec<(&[u8], &[u8])> = iter_raw_headers(snap.path_params_raw(0)).collect();
    assert_eq!(
        decoded,
        vec![(&b"tenant"[..], &b"red"[..]), (&b"id"[..], &b"a%2Fb"[..])]
    );
}

#[test]
fn path_params_past_the_slab_are_rejected() {
    let node = TransportNode {
        path_len: 2,
        body_offset: 2,
        body_len: 2,
        path_params_len: 1,
        ..Default::default()
    };
    assert!(matches!(
        BatchSnapshot::validate_nodes(&[node], 4),
        Err(TransportError::CorruptSegment("path params out of bounds"))
    ));
    assert!(BatchSnapshot::validate_nodes(&[node], 5).is_ok());
    assert!(encode_path_params(std::iter::empty()).is_empty());
}

#[test]
fn batch_snapshot_deserialize_too_short() {
    let buf = vec![0u8; 8]; // less than BATCH_HEADER_SIZE
    assert!(BatchSnapshot::deserialize_from(&buf).is_err());
}

#[test]
fn batch_snapshot_deserialize_truncated() {
    // Valid header claiming 10 nodes, but no node data
    let mut buf = vec![0u8; BATCH_HEADER_SIZE];
    buf[4..8].copy_from_slice(&10u32.to_le_bytes()); // node_count = 10
    assert!(BatchSnapshot::deserialize_from(&buf).is_err());
}

#[test]
fn batch_snapshot_rejects_out_of_range_node_offsets() {
    let node = TransportNode {
        body_offset: 100,
        body_len: 50, // 100 + 50 = 150 > slab_len (10)
        ..Default::default()
    };
    let slab = vec![0u8; 10];
    let snap = BatchSnapshot::new(slab, vec![node]);
    let mut buf = vec![0u8; snap.serialized_size()];
    snap.serialize_into(&mut buf);

    let err = BatchSnapshot::deserialize_from(&buf).expect_err("should reject out of range offset");
    assert!(matches!(err, TransportError::CorruptSegment(_)));
}

#[cfg(any(unix, windows))]
fn build_overflow_envelope(name: &str, total_len: usize) -> Vec<u8> {
    let name_bytes = name.as_bytes();
    let mut envelope = Vec::with_capacity(16 + name_bytes.len());
    envelope.extend_from_slice(&REQUEST_OVERFLOW_MAGIC.to_le_bytes());
    envelope.extend_from_slice(&(total_len as u64).to_le_bytes());
    envelope.extend_from_slice(&(name_bytes.len() as u32).to_le_bytes());
    envelope.extend_from_slice(name_bytes);
    envelope
}

#[cfg(any(unix, windows))]
#[test]
fn batch_snapshot_rejects_nested_overflow_envelope() {
    let inner_env = build_overflow_envelope("/vtb-inner-fake", 64);
    let (outer_name, mut outer_region) =
        crate::shm::ShmRegion::create_overflow_region("rq-nested", inner_env.len())
            .expect("create outer overflow region");
    // SAFETY: `outer_region` was freshly created exclusively with at least `inner_env.len()` bytes.
    unsafe {
        outer_region.as_mut_slice()[..inner_env.len()].copy_from_slice(&inner_env);
    }
    let outer_env = build_overflow_envelope(&outer_name, inner_env.len());

    let err = BatchSnapshot::deserialize_from(&outer_env)
        .expect_err("nested overflow envelope must fail");
    assert!(matches!(err, TransportError::CorruptSegment(_)));
    let _ = crate::shm::shm_unlink_named(&outer_name);
}

#[cfg(any(unix, windows))]
#[test]
fn batch_snapshot_rejects_truncated_overflow_region() {
    let (name, region) =
        crate::shm::ShmRegion::create_overflow_region("rq-trunc", 64).expect("create region");
    let oversize_len = region.len() + 4096;
    let envelope = build_overflow_envelope(&name, oversize_len);

    let err =
        BatchSnapshot::deserialize_from(&envelope).expect_err("total_len > region.len() must fail");
    assert!(matches!(err, TransportError::CorruptSegment(_)));
    let _ = crate::shm::shm_unlink_named(&name);
}

#[cfg(feature = "compression")]
#[test]
fn batch_snapshot_rejects_corrupt_compressed_slab_and_oversized_node() {
    use crate::protocol::codec::{CompressionCodec, compress};

    let zstd_flags = CompressionCodec::Zstd.to_flags();
    let corrupt_buf = {
        let mut buf = vec![0u8; BATCH_HEADER_SIZE + 8];
        buf[0..4].copy_from_slice(&zstd_flags.to_le_bytes());
        buf[4..8].copy_from_slice(&0u32.to_le_bytes());
        buf[8..12].copy_from_slice(&8u32.to_le_bytes());
        buf[BATCH_HEADER_SIZE..].copy_from_slice(b"not-zstd");
        buf
    };
    let err =
        BatchSnapshot::deserialize_from(&corrupt_buf).expect_err("corrupt zstd slab must fail");
    assert!(matches!(err, TransportError::CorruptSegment(_)));

    let compressed = compress(b"short", CompressionCodec::Zstd);
    let overlong_node = TransportNode {
        path_offset: 0,
        path_len: 128,
        ..Default::default()
    };
    let node_size = core::mem::size_of::<TransportNode>();
    let mut bad_node_buf = vec![0u8; BATCH_HEADER_SIZE + node_size + compressed.len()];
    bad_node_buf[0..4].copy_from_slice(&zstd_flags.to_le_bytes());
    bad_node_buf[4..8].copy_from_slice(&1u32.to_le_bytes());
    bad_node_buf[8..12].copy_from_slice(&(compressed.len() as u32).to_le_bytes());
    // SAFETY: `overlong_node` is `#[repr(C)]` and `bad_node_buf` has `node_size` bytes reserved.
    unsafe {
        core::ptr::copy_nonoverlapping(
            (&raw const overlong_node).cast::<u8>(),
            bad_node_buf[BATCH_HEADER_SIZE..].as_mut_ptr(),
            node_size,
        );
    }
    bad_node_buf[BATCH_HEADER_SIZE + node_size..].copy_from_slice(&compressed);

    let err = BatchSnapshot::deserialize_from(&bad_node_buf)
        .expect_err("over-long node slice on compressed slab must fail");
    assert!(matches!(err, TransportError::CorruptSegment(_)));

    let layout = crate::buffer::RingLayout::new(4096, 4, crate::buffer::ChannelMode::Spsc);
    let region = std::sync::Arc::new(
        crate::shm::ShmRegion::create(layout.total_size).expect("create spsc shm"),
    );
    // SAFETY: `region` was freshly created with `layout.total_size` bytes for exclusive init.
    let ring = Arc::new(unsafe {
        crate::channel::SpscRing::initialize(region, layout, std::process::id(), 1)
            .expect("init spsc ring")
    });
    ring.try_send(&corrupt_buf, 0).expect("send corrupt buf");
    let view = ring.try_recv_view().expect("recv corrupt slot view");
    let slot_err = BatchSnapshot::from_spsc_slot(view)
        .expect_err("from_spsc_slot must reject corrupt compressed slab");
    assert!(matches!(slot_err, TransportError::CorruptSegment(_)));
}

#[test]
fn snapshot_backing_accessors_never_panic_on_out_of_bounds_ranges() {
    let bad_node = TransportNode {
        path_offset: 5,
        path_len: 50,
        query_offset: u32::MAX,
        query_len: 10,
        headers_offset: 2,
        headers_len: 100,
        body_offset: 10,
        body_len: 1,
        ..Default::default()
    };
    let snap = BatchSnapshot::new(vec![b'a'; 4], vec![bad_node]);
    assert_eq!(snap.path_bytes(0), b"");
    assert_eq!(snap.query_bytes(0), None);
    assert_eq!(snap.headers_raw(0), b"");
    assert_eq!(snap.body(0), b"");
}

#[test]
fn backend_parity_same_data() {
    use crate::transport::ring_pair::RingPairConfig;
    // Create a batch snapshot
    let slab = b"/api/users".to_vec();
    let node = TransportNode {
        method_tag: 0,
        http_version_tag: 1,
        request_flags: 0,
        peer_addr_len: 0,
        path_params_len: 0,
        handler_id: 7,
        correlation_id: 100,
        path_offset: 0,
        path_len: 10,
        query_offset: 0,
        query_len: 0,
        headers_offset: 0,
        headers_len: 0,
        body_offset: 0,
        body_len: 0,
        custom_method_len: 0,
        _reserved: [0; 7],
    };
    let snap = Arc::new(BatchSnapshot::new(slab, vec![node]));

    // InProcess path
    let (tx, rx) = crossbeam_channel::bounded(4);
    let transport_in = Transport::new_in_process(rx);
    tx.send(Arc::clone(&snap)).unwrap();
    let result_in = transport_in
        .poll_batch(Duration::from_millis(100))
        .expect("inprocess should receive");
    assert_eq!(result_in.len(), 1);
    assert_eq!(result_in.path(0), "/api/users");
    assert_eq!(result_in.node(0).handler_id, 7);

    // SharedMemory path
    let pair = crate::transport::ring_pair::RingPair::create(RingPairConfig::default())
        .expect("create pair");
    // Serialize into request ring
    let mut slot_buf = vec![0u8; snap.serialized_size()];
    snap.serialize_into(&mut slot_buf);
    pair.request_ring.try_send(&slot_buf, 0).expect("send");

    let transport_shm = Transport::new_shared_memory(Arc::new(pair));
    let result_shm = transport_shm
        .poll_batch(Duration::from_millis(100))
        .expect("shm should receive");

    // Verify parity
    assert_eq!(result_shm.len(), result_in.len());
    assert_eq!(result_shm.path(0), result_in.path(0));
    assert_eq!(result_shm.node(0).handler_id, result_in.node(0).handler_id);
    assert_eq!(
        result_shm.node(0).correlation_id,
        result_in.node(0).correlation_id
    );
}

#[test]
fn batch_snapshot_stress_10k_round_trips() {
    use crate::transport::ring_pair::{RingPair, RingPairConfig};

    let pair = RingPair::create(RingPairConfig::default()).expect("create");

    for i in 0..10_000u64 {
        let slab = format!("/path/{i}").into_bytes();
        let path_len = slab.len() as u32;
        let node = TransportNode {
            method_tag: (i % 9) as u8,
            http_version_tag: 1,
            request_flags: 0,
            peer_addr_len: 0,
            path_params_len: 0,
            handler_id: i,
            correlation_id: i + 1_000_000,
            path_offset: 0,
            path_len,
            query_offset: 0,
            query_len: 0,
            headers_offset: 0,
            headers_len: 0,
            body_offset: 0,
            body_len: 0,
            custom_method_len: 0,
            _reserved: [0; 7],
        };

        let snap = BatchSnapshot::new(slab, vec![node]);
        let mut buf = vec![0u8; snap.serialized_size()];
        snap.serialize_into(&mut buf);

        pair.request_ring.try_send(&buf, 0).expect("send");
        let mut recv_buf = vec![0u8; pair.request_ring.payload_capacity()];
        let len = pair.request_ring.try_recv(&mut recv_buf).expect("recv");

        let deserialized = BatchSnapshot::deserialize_from(&recv_buf[..len]).expect("deserialize");
        assert_eq!(deserialized.node(0).handler_id, i);
        assert_eq!(deserialized.node(0).correlation_id, i + 1_000_000);
        assert_eq!(deserialized.path(0), format!("/path/{i}"));
    }
}

#[test]
fn inprocess_request_from_path_and_query_zero_copy_and_roundtrip() {
    let pq_full: http::uri::PathAndQuery = "/api/items?page=2&limit=10".parse().unwrap();
    let pq_empty_query: http::uri::PathAndQuery = "/?".parse().unwrap();
    let req_uri = InProcessRequest::from_path_and_query(
        0,
        1,
        7,
        101,
        pq_full,
        bytes::Bytes::new(),
        bytes::Bytes::from_static(b"hello"),
        bytes::Bytes::new(),
    );
    let req_empty_q = InProcessRequest::from_path_and_query(
        0,
        1,
        8,
        102,
        pq_empty_query,
        bytes::Bytes::new(),
        bytes::Bytes::new(),
        bytes::Bytes::new(),
    );
    let req_bytes = InProcessRequest::new(
        1,
        1,
        9,
        103,
        bytes::Bytes::from_static(b"/legacy"),
        bytes::Bytes::from_static(b"k=v"),
        bytes::Bytes::new(),
        bytes::Bytes::from_static(b"payload"),
        bytes::Bytes::new(),
    );

    let snap = BatchSnapshot::from_inprocess(vec![req_uri, req_empty_q, req_bytes]);
    assert_eq!(snap.path(0), "/api/items");
    assert_eq!(snap.path_bytes(0), b"/api/items");
    assert_eq!(snap.query(0), Some("page=2&limit=10"));
    assert_eq!(snap.query_bytes(0), Some(&b"page=2&limit=10"[..]));

    assert_eq!(snap.path(1), "/");
    assert_eq!(snap.query(1), None);
    assert_eq!(snap.query_bytes(1), None);

    assert_eq!(snap.path(2), "/legacy");
    assert_eq!(snap.query(2), Some("k=v"));

    let mut wire = vec![0u8; snap.serialized_size()];
    let written = snap.serialize_into(&mut wire);
    assert_eq!(written, wire.len());
    let decoded = BatchSnapshot::deserialize_from(&wire).expect("deserialize roundtrip");
    assert_eq!(decoded.len(), 3);
    assert_eq!(decoded.path(0), "/api/items");
    assert_eq!(decoded.query(0), Some("page=2&limit=10"));
    assert_eq!(decoded.body(0), b"hello");
    assert_eq!(decoded.path(1), "/");
    assert_eq!(decoded.query(1), None);
    assert_eq!(decoded.path(2), "/legacy");
    assert_eq!(decoded.query(2), Some("k=v"));
    assert_eq!(decoded.body(2), b"payload");
}

#[test]
fn peer_addr_roundtrip_and_validation() {
    let v4: std::net::SocketAddr = "203.0.113.42:54321".parse().unwrap();
    let v6: std::net::SocketAddr = "[2001:db8::7]:44321".parse().unwrap();
    let r_v4 = InProcessRequest::new(
        0,
        1,
        1,
        10,
        bytes::Bytes::from_static(b"/v4"),
        bytes::Bytes::new(),
        bytes::Bytes::new(),
        bytes::Bytes::from_static(b"ok"),
        bytes::Bytes::from_static(b"\x01\x00"),
    )
    .with_peer_addr(Some(v4));
    let r_v6 = InProcessRequest::new(
        0,
        2,
        2,
        11,
        bytes::Bytes::from_static(b"/v6"),
        bytes::Bytes::new(),
        bytes::Bytes::new(),
        bytes::Bytes::new(),
        bytes::Bytes::new(),
    )
    .with_peer_addr(Some(v6));
    let r_none = InProcessRequest::new(
        0,
        1,
        3,
        12,
        bytes::Bytes::from_static(b"/none"),
        bytes::Bytes::new(),
        bytes::Bytes::new(),
        bytes::Bytes::new(),
        bytes::Bytes::new(),
    );

    let snap = BatchSnapshot::from_inprocess(vec![r_v4, r_v6, r_none]);
    assert_eq!(snap.peer_addr(0), Some(v4));
    assert_eq!(snap.peer_addr(1), Some(v6));
    assert_eq!(snap.peer_addr(2), None);

    let mut wire = vec![0u8; snap.serialized_size()];
    let written = snap.serialize_into(&mut wire);
    assert_eq!(written, wire.len());
    let decoded = BatchSnapshot::deserialize_from(&wire).expect("roundtrip");
    assert_eq!(decoded.peer_addr(0), Some(v4));
    assert_eq!(decoded.path_params_raw(0), b"\x01\x00");
    assert_eq!(decoded.peer_addr(1), Some(v6));
    assert_eq!(decoded.peer_addr(2), None);

    let bad_node = TransportNode {
        peer_addr_len: 7,
        ..Default::default()
    };
    assert!(BatchSnapshot::validate_nodes(&[bad_node], 64).is_err());

    let oob_node = TransportNode {
        peer_addr_len: PEER_ADDR_V4_LEN as u8,
        ..Default::default()
    };
    assert!(BatchSnapshot::validate_nodes(&[oob_node], 4).is_err());
}

#[test]
fn custom_method_tags_roundtrip_and_validation() {
    use std::borrow::Cow;

    for (name, expected_tag) in [
        ("GET", 0),
        ("get", 0),
        ("POST", 1),
        ("PUT", 2),
        ("DELETE", 3),
        ("PATCH", 4),
        ("HEAD", 5),
        ("OPTIONS", 6),
        ("TRACE", 7),
        ("trace", 7),
        ("CONNECT", 8),
        ("connect", 8),
        ("QUERY", 9),
        ("query", 9),
        ("Query", 9),
        ("PROPFIND", METHOD_TAG_CUSTOM),
        ("MKCOL", METHOD_TAG_CUSTOM),
        ("PURGE", METHOD_TAG_CUSTOM),
    ] {
        assert_eq!(method_tag_from_str(name), expected_tag);
    }

    let peer: std::net::SocketAddr = "198.51.100.7:8080".parse().unwrap();
    let reqs = vec![
        InProcessRequest::new(
            method_tag_from_str("GET"),
            1,
            1,
            10,
            bytes::Bytes::from_static(b"/get"),
            bytes::Bytes::new(),
            bytes::Bytes::new(),
            bytes::Bytes::new(),
            bytes::Bytes::new(),
        ),
        InProcessRequest::new(
            method_tag_from_str("TRACE"),
            1,
            2,
            11,
            bytes::Bytes::from_static(b"/trace"),
            bytes::Bytes::new(),
            bytes::Bytes::new(),
            bytes::Bytes::new(),
            bytes::Bytes::new(),
        ),
        InProcessRequest::new(
            method_tag_from_str("CONNECT"),
            1,
            3,
            12,
            bytes::Bytes::from_static(b"/connect"),
            bytes::Bytes::new(),
            bytes::Bytes::new(),
            bytes::Bytes::new(),
            bytes::Bytes::new(),
        ),
        InProcessRequest::new(
            method_tag_from_str("PROPFIND"),
            1,
            4,
            13,
            bytes::Bytes::from_static(b"/dav"),
            bytes::Bytes::new(),
            bytes::Bytes::new(),
            bytes::Bytes::from_static(b"<xml/>"),
            encode_path_params([("dir", "docs")]),
        )
        .with_peer_addr(Some(peer))
        .try_with_custom_method(bytes::Bytes::from_static(b"PROPFIND"))
        .expect("valid custom method"),
        InProcessRequest::new(
            method_tag_from_str("MKCOL"),
            1,
            5,
            14,
            bytes::Bytes::from_static(b"/dav/new"),
            bytes::Bytes::new(),
            bytes::Bytes::new(),
            bytes::Bytes::new(),
            bytes::Bytes::new(),
        )
        .with_custom_method(bytes::Bytes::from_static(b"MKCOL")),
        InProcessRequest::new(
            method_tag_from_str("PURGE"),
            1,
            6,
            15,
            bytes::Bytes::from_static(b"/cache"),
            bytes::Bytes::new(),
            bytes::Bytes::new(),
            bytes::Bytes::new(),
            bytes::Bytes::new(),
        )
        .try_with_custom_method(bytes::Bytes::from_static(b"PURGE"))
        .expect("valid custom method"),
    ];

    let assert_methods = |snap: &BatchSnapshot| {
        let expected = [
            ("GET", false),
            ("TRACE", false),
            ("CONNECT", false),
            ("PROPFIND", true),
            ("MKCOL", true),
            ("PURGE", true),
        ];
        for (idx, (want, is_owned)) in expected.iter().enumerate() {
            assert_eq!(snap.method(idx), *want);
            let cow = snap.method_cow(idx);
            assert_eq!(cow.as_ref(), *want);
            if *is_owned {
                assert!(matches!(cow, Cow::Owned(_)));
            } else {
                assert!(matches!(cow, Cow::Borrowed(_)));
            }
        }
        assert_eq!(snap.peer_addr(3), Some(peer));
    };

    let inproc = BatchSnapshot::from_inprocess(reqs);
    assert_methods(&inproc);

    let mut wire = vec![0u8; inproc.serialized_size()];
    let written = inproc.serialize_into(&mut wire);
    assert_eq!(written, wire.len());
    let slab_snap = BatchSnapshot::deserialize_from(&wire).expect("slab deserialize");
    assert_methods(&slab_snap);

    let layout = crate::buffer::RingLayout::new(4096, 4, crate::buffer::ChannelMode::Spsc);
    let region =
        Arc::new(crate::shm::ShmRegion::create(layout.total_size).expect("create spsc shm"));
    // SAFETY: `region` was freshly created with `layout.total_size` bytes for exclusive init.
    let ring = Arc::new(unsafe {
        crate::channel::SpscRing::initialize(region, layout, std::process::id(), 1)
            .expect("init spsc ring")
    });
    ring.try_send(&wire, 0).expect("send to spsc");
    let view = ring.try_recv_view().expect("recv spsc view");
    let shm_snap = BatchSnapshot::from_spsc_slot(view).expect("shm snapshot");
    assert_methods(&shm_snap);

    let too_long = bytes::Bytes::from(vec![b'X'; MAX_CUSTOM_METHOD_LEN + 1]);
    let err = InProcessRequest::new(
        METHOD_TAG_CUSTOM,
        1,
        1,
        1,
        bytes::Bytes::from_static(b"/"),
        bytes::Bytes::new(),
        bytes::Bytes::new(),
        bytes::Bytes::new(),
        bytes::Bytes::new(),
    )
    .try_with_custom_method(too_long.clone())
    .expect_err("must reject custom method > 64 bytes");
    assert!(matches!(
        err,
        TransportError::InvalidRequest("custom method exceeds max length")
    ));

    let clamped = InProcessRequest::new(
        METHOD_TAG_CUSTOM,
        1,
        1,
        1,
        bytes::Bytes::from_static(b"/"),
        bytes::Bytes::new(),
        bytes::Bytes::new(),
        bytes::Bytes::new(),
        bytes::Bytes::new(),
    )
    .with_custom_method(too_long);
    assert_eq!(clamped.custom_method.len(), MAX_CUSTOM_METHOD_LEN);
    assert_eq!(
        clamped.node.custom_method_len as usize,
        MAX_CUSTOM_METHOD_LEN
    );

    let overlong_node = TransportNode {
        method_tag: METHOD_TAG_CUSTOM,
        custom_method_len: (MAX_CUSTOM_METHOD_LEN + 1) as u8,
        ..Default::default()
    };
    assert!(matches!(
        BatchSnapshot::validate_nodes(&[overlong_node], 128),
        Err(TransportError::CorruptSegment(
            "custom method exceeds max length"
        ))
    ));

    let oob_node = TransportNode {
        method_tag: METHOD_TAG_CUSTOM,
        body_offset: 0,
        body_len: 4,
        peer_addr_len: PEER_ADDR_V4_LEN as u8,
        custom_method_len: 8,
        ..Default::default()
    };
    assert!(matches!(
        BatchSnapshot::validate_nodes(&[oob_node], 12),
        Err(TransportError::CorruptSegment(
            "custom method out of bounds"
        ))
    ));
}

#[test]
fn query_method_tag_and_body_roundtrip() {
    let body = bytes::Bytes::from_static(br#"{"filter":{"active":true}}"#);
    let req = InProcessRequest::new(
        method_tag_from_str("QUERY"),
        1,
        7,
        21,
        bytes::Bytes::from_static(b"/search"),
        bytes::Bytes::new(),
        bytes::Bytes::new(),
        body.clone(),
        bytes::Bytes::new(),
    );
    assert_eq!(req.node.method_tag, 9);
    assert_eq!(req.node.custom_method_len, 0);

    let inproc = BatchSnapshot::from_inprocess(vec![req]);
    assert_eq!(inproc.node(0).method_tag, 9);
    assert_eq!(inproc.node(0).custom_method_len, 0);
    assert_eq!(inproc.method(0), "QUERY");
    assert!(matches!(
        inproc.method_cow(0),
        std::borrow::Cow::Borrowed("QUERY")
    ));
    assert_eq!(inproc.body(0), body.as_ref());

    let mut wire = vec![0u8; inproc.serialized_size()];
    let written = inproc.serialize_into(&mut wire);
    assert_eq!(written, wire.len());

    let slab_snap = BatchSnapshot::deserialize_from(&wire).expect("slab deserialize");
    assert_eq!(slab_snap.node(0).method_tag, 9);
    assert_eq!(slab_snap.node(0).custom_method_len, 0);
    assert_eq!(slab_snap.method(0), "QUERY");
    assert!(matches!(
        slab_snap.method_cow(0),
        std::borrow::Cow::Borrowed("QUERY")
    ));
    assert_eq!(slab_snap.body(0), body.as_ref());
}

#[test]
fn batch_snapshot_has_reserved_across_all_backings() {
    use crate::buffer::{CACHELINE_BYTES, ChannelMode, RingLayout};
    use crate::channel::SpscRing;
    use crate::router::{
        DISCOVERY_HANDLER_ID, REALTIME_HANDLER_ID, WEBSOCKET_HANDLER_ID, WEBTRANSPORT_HANDLER_ID,
        ZPAGES_HANDLER_ID, is_reserved_handler_id,
    };
    use crate::shm::ShmRegion;
    use std::sync::Arc;

    let reserved_ids = [
        ZPAGES_HANDLER_ID,
        REALTIME_HANDLER_ID,
        WEBSOCKET_HANDLER_ID,
        DISCOVERY_HANDLER_ID,
        WEBTRANSPORT_HANDLER_ID,
    ];
    for id in reserved_ids {
        assert!(is_reserved_handler_id(id));
    }
    assert!(!is_reserved_handler_id(0));
    assert!(!is_reserved_handler_id(42));
    assert!(!is_reserved_handler_id(0xFFFE_0000_0000_0000));
    assert!(!is_reserved_handler_id(0xFFFE_0000_0000_0006));

    // Empty batches
    assert!(!BatchSnapshot::new(Vec::new(), Vec::new()).has_reserved());
    assert!(!BatchSnapshot::from_inprocess(Vec::new()).has_reserved());

    let layout = RingLayout::new(4096, 4, ChannelMode::Spsc);
    let alloc_layout =
        std::alloc::Layout::from_size_align(layout.total_size, CACHELINE_BYTES).unwrap();
    // SAFETY: `alloc_layout` has non-zero size (`layout.total_size`).
    let ptr = unsafe { std::alloc::alloc(alloc_layout) };
    assert!(!ptr.is_null());
    // SAFETY: `ptr` was allocated with `alloc_layout` (`layout.total_size` bytes) and outlives `region`.
    let region = Arc::new(unsafe { ShmRegion::from_raw(ptr, layout.total_size) });
    // SAFETY: exclusive initialization of freshly allocated `region` matching `layout`.
    let ring =
        Arc::new(unsafe { SpscRing::initialize(Arc::clone(&region), layout, 0, 0).unwrap() });

    let make_inprocess = |ids: &[u64]| -> BatchSnapshot {
        let reqs = ids
            .iter()
            .enumerate()
            .map(|(idx, &handler_id)| {
                InProcessRequest::new(
                    0,
                    1,
                    handler_id,
                    idx as u64 + 1,
                    bytes::Bytes::from_static(b"/x"),
                    bytes::Bytes::new(),
                    bytes::Bytes::new(),
                    bytes::Bytes::new(),
                    bytes::Bytes::new(),
                )
            })
            .collect();
        BatchSnapshot::from_inprocess(reqs)
    };

    let check_all_backings = |ids: &[u64], expected: bool| {
        let inproc = make_inprocess(ids);
        assert_eq!(inproc.has_reserved(), expected);

        let mut wire = vec![0u8; inproc.serialized_size()];
        let written = inproc.serialize_into(&mut wire);
        assert_eq!(written, wire.len());

        let slab_snap = BatchSnapshot::deserialize_from(&wire).expect("slab deserialize");
        assert_eq!(slab_snap.has_reserved(), expected);

        ring.try_send(&wire, 0).expect("spsc send");
        let view = ring.try_recv_view().expect("spsc view");
        let shm_snap = BatchSnapshot::from_spsc_slot(view).expect("shm snapshot");
        assert_eq!(shm_snap.has_reserved(), expected);
    };

    // User-only handler IDs
    check_all_backings(&[1, 42, 999], false);

    // Each of the 5 reserved handler IDs mixed with a user handler ID
    for id in reserved_ids {
        check_all_backings(&[42, id], true);
    }

    drop(ring);
    drop(region);
    // SAFETY: `ptr` was allocated with `alloc_layout` and all ring/region handles are dropped.
    unsafe {
        std::alloc::dealloc(ptr, alloc_layout);
    }
}
