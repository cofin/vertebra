use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use bytes::Bytes;
use http::StatusCode;
use http_body_util::BodyExt;
use hyper::body::Body;
use tokio::sync::{Notify, oneshot};
use tokio_util::sync::CancellationToken;

use vertebra_core::ipc::{
    ARROW_SHM_REF_FLAG_UNLINK_ON_OPEN, ARROW_SHM_REF_MAGIC, ARROW_SHM_REF_VERSION,
    ArrowShmRefFrame, FLAG_ARROW_SHM_REF, FLAG_FINAL, FLAG_HEADERS_SENT, FLAG_STREAMING,
    encode_arrow_shm_ref,
};
use vertebra_core::shm::{ShmRegion, set_force_overflow_eperm, shm_unlink_named};
use vertebra_core::transport::ring_pair::{RingPair, RingPairConfig};
use vertebra_core::transport::{Transport, TransportError};
use vertebra_http::body::{FrameReceiver, PendingResponse, SHM_CHUNK_SIZE};
use vertebra_http::dispatcher::shm_reader::spawn_response_readers_with_ready;
use vertebra_http::dispatcher::{Dispatcher, ShmDispatcher};
use vertebra_http::response::build_response;

const VTBARROW_MAGIC: &[u8; 8] = b"VTBARROW";
const VTBARROW_HEADER_SIZE: usize = 16;

static TEST_SEQ: AtomicU64 = AtomicU64::new(1);

struct ForceOverflowEpermGuard(bool);

impl ForceOverflowEpermGuard {
    fn enable() -> Self {
        Self(set_force_overflow_eperm(true))
    }
}

impl Drop for ForceOverflowEpermGuard {
    fn drop(&mut self) {
        set_force_overflow_eperm(self.0);
    }
}

fn fnv1a_update(mut hash: u64, bytes: &[u8]) -> u64 {
    for &b in bytes {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(0x1000_0000_01b3);
    }
    hash
}

const FNV_OFFSET_BASIS: u64 = 0xcbf2_9ce4_8422_2325;

#[cfg(unix)]
fn create_vtbarrow_file(tag: &str, payload_len: usize) -> (String, u64) {
    let pid = std::process::id();
    let seq = TEST_SEQ.fetch_add(1, Ordering::Relaxed);
    let path = format!("/tmp/vtb-av2-{tag}-{pid:x}-{seq:x}");
    let _ = shm_unlink_named(&path);
    let total = VTBARROW_HEADER_SIZE + payload_len;
    let mut region = ShmRegion::create_file_backed(&path, total).expect("create_file_backed");
    let mut expected_hash = FNV_OFFSET_BASIS;
    // SAFETY: `region` is exclusively owned during initialization before `disarm_unlink`.
    unsafe {
        let slice = region.as_mut_slice();
        slice[..8].copy_from_slice(VTBARROW_MAGIC);
        slice[8..16].copy_from_slice(&(payload_len as u64).to_le_bytes());
        let mut pattern = [0u8; 4096];
        for (i, slot) in pattern.iter_mut().enumerate() {
            *slot = ((i.wrapping_mul(31).wrapping_add(7)) & 0xFF) as u8;
        }
        let mut written = 0usize;
        while written < payload_len {
            let take = (payload_len - written).min(pattern.len());
            let dst =
                &mut slice[VTBARROW_HEADER_SIZE + written..VTBARROW_HEADER_SIZE + written + take];
            dst.copy_from_slice(&pattern[..take]);
            expected_hash = fnv1a_update(expected_hash, dst);
            written += take;
        }
    }
    let _ = region.disarm_unlink();
    drop(region);
    (path, expected_hash)
}

#[cfg(unix)]
fn create_non_vtbarrow_file(tag: &str, payload_len: usize) -> String {
    let pid = std::process::id();
    let seq = TEST_SEQ.fetch_add(1, Ordering::Relaxed);
    let path = format!("/tmp/vtb-non-{tag}-{pid:x}-{seq:x}");
    let _ = shm_unlink_named(&path);
    let total = VTBARROW_HEADER_SIZE + payload_len;
    let mut region = ShmRegion::create_file_backed(&path, total).expect("create_file_backed");
    // SAFETY: `region` is exclusively owned during initialization before `disarm_unlink`.
    unsafe {
        let slice = region.as_mut_slice();
        slice[..8].copy_from_slice(b"NOTARROW");
        slice[8..16].copy_from_slice(&(payload_len as u64).to_le_bytes());
    }
    let _ = region.disarm_unlink();
    drop(region);
    path
}

fn create_ring_pair(config: RingPairConfig) -> Arc<RingPair> {
    Arc::new(RingPair::create(config).expect("create ring pair"))
}

fn register_shm_pending(dispatcher: &Arc<Dispatcher>) -> (u64, oneshot::Receiver<PendingResponse>) {
    let shm = dispatcher.shm_dispatcher().expect("shm dispatcher");
    let (tx, rx) = oneshot::channel();
    let req_id = shm.register_pending(0, tx).expect("register pending");
    (req_id, rx)
}

#[cfg(unix)]
#[tokio::test]
async fn shm_chunk_source_size_hint_and_into_inner_bounded_pump() {
    let payload_len = 2 * 1024 * 1024 + 137;
    let (path, expected_hash) = create_vtbarrow_file("pump", payload_len);
    let region =
        Arc::new(ShmRegion::open_named(&path, VTBARROW_HEADER_SIZE + payload_len).unwrap());
    shm_unlink_named(&path).unwrap();

    // 1. Direct Body polling: exact size_hint, is_end_stream, chunk size <= SHM_CHUNK_SIZE
    let mut receiver = FrameReceiver::from_shm_region(
        Arc::clone(&region),
        VTBARROW_HEADER_SIZE,
        VTBARROW_HEADER_SIZE + payload_len,
        None,
    );
    assert!(!receiver.is_end_stream());
    assert_eq!(receiver.size_hint().exact(), Some(payload_len as u64));

    let mut total = 0usize;
    let mut hash = FNV_OFFSET_BASIS;
    let mut max_chunk = 0usize;
    while let Some(frame_res) = receiver.frame().await {
        let frame = frame_res.unwrap();
        let data = frame.into_data().unwrap();
        max_chunk = max_chunk.max(data.len());
        total += data.len();
        hash = fnv1a_update(hash, &data);
    }
    assert_eq!(total, payload_len);
    assert_eq!(hash, expected_hash);
    assert!(max_chunk <= SHM_CHUNK_SIZE);
    assert!(receiver.is_end_stream());
    assert_eq!(receiver.size_hint().exact(), Some(0));

    // 2. Bounded streaming pump via FrameReceiver::into_inner
    let pump_receiver = FrameReceiver::from_shm_region(
        region,
        VTBARROW_HEADER_SIZE,
        VTBARROW_HEADER_SIZE + payload_len,
        None,
    );
    let mut rx = pump_receiver.into_inner();
    let mut pumped_total = 0usize;
    let mut pumped_hash = FNV_OFFSET_BASIS;
    while let Some(frame_res) = rx.recv().await {
        let data = frame_res.unwrap().into_data().unwrap();
        assert!(data.len() <= SHM_CHUNK_SIZE);
        pumped_total += data.len();
        pumped_hash = fnv1a_update(pumped_hash, &data);
    }
    assert_eq!(pumped_total, payload_len);
    assert_eq!(pumped_hash, expected_hash);

    // 3. Mid-stream drop of FrameReceiver::from_shm_region releases Arc<ShmRegion> immediately
    let (drop_path, _) = create_vtbarrow_file("drop-direct", payload_len);
    let drop_region =
        Arc::new(ShmRegion::open_named(&drop_path, VTBARROW_HEADER_SIZE + payload_len).unwrap());
    shm_unlink_named(&drop_path).unwrap();
    let drop_weak = Arc::downgrade(&drop_region);
    let mut direct_rx = FrameReceiver::from_shm_region(
        drop_region,
        VTBARROW_HEADER_SIZE,
        VTBARROW_HEADER_SIZE + payload_len,
        None,
    );
    let first_frame = direct_rx.frame().await.unwrap().unwrap();
    assert!(!first_frame.into_data().unwrap().is_empty());
    drop(direct_rx);
    assert!(
        drop_weak.upgrade().is_none(),
        "dropping FrameReceiver::from_shm_region mid-stream must release Arc<ShmRegion>"
    );
    assert!(!Path::new(&drop_path).exists());

    // 4. Mid-stream drop of FrameReceiver::into_inner() stops pump task and releases Arc<ShmRegion>
    let (pump_drop_path, _) = create_vtbarrow_file("drop-pump", payload_len);
    let pump_drop_region = Arc::new(
        ShmRegion::open_named(&pump_drop_path, VTBARROW_HEADER_SIZE + payload_len).unwrap(),
    );
    shm_unlink_named(&pump_drop_path).unwrap();
    let pump_weak = Arc::downgrade(&pump_drop_region);
    let mut inner_rx = FrameReceiver::from_shm_region(
        pump_drop_region,
        VTBARROW_HEADER_SIZE,
        VTBARROW_HEADER_SIZE + payload_len,
        None,
    )
    .into_inner();
    let first_pumped = inner_rx.recv().await.unwrap().unwrap();
    assert!(!first_pumped.into_data().unwrap().is_empty());
    drop(inner_rx);
    let deadline = Instant::now() + Duration::from_secs(2);
    while pump_weak.upgrade().is_some() && Instant::now() < deadline {
        tokio::task::yield_now().await;
    }
    assert!(
        pump_weak.upgrade().is_none(),
        "dropping into_inner receiver mid-stream must terminate pump and release Arc<ShmRegion>"
    );
    assert!(!Path::new(&pump_drop_path).exists());
}

#[cfg(unix)]
#[tokio::test]
async fn arrow_shm_ref_streams_over_100_mib_zero_copy_and_unlinks() {
    let pair = create_ring_pair(RingPairConfig::compact());
    let shm = ShmDispatcher::new(vec![Arc::clone(&pair)], 64, 16);
    let dispatcher = Arc::new(Dispatcher::from_shm(shm));
    let shutdown = CancellationToken::new();
    let ready = Arc::new(Notify::new());
    let reader_handle = spawn_response_readers_with_ready(
        vec![Arc::clone(&pair)],
        Arc::clone(&dispatcher),
        shutdown.clone(),
        Arc::clone(&ready),
    );
    ready.notified().await;

    let payload_len = 104 * 1024 * 1024;
    let (path, expected_hash) = create_vtbarrow_file("104m", payload_len);
    assert!(Path::new(&path).exists());

    let (req_id, reply_rx) = register_shm_pending(&dispatcher);
    let transport = Transport::new_shared_memory(Arc::clone(&pair));
    let desc = ArrowShmRefFrame {
        payload_offset: VTBARROW_HEADER_SIZE as u64,
        payload_len: payload_len as u64,
        unlink_on_open: true,
        shm_name: path.clone(),
    };
    transport
        .send_arrow_shm_ref(req_id, 200, b"", &desc)
        .expect("send_arrow_shm_ref");
    transport.notify_response().expect("notify_response");

    let pending = tokio::time::timeout(Duration::from_secs(5), reply_rx)
        .await
        .expect("response timeout")
        .expect("pending response");
    assert_eq!(pending.status, 200);
    assert!(
        !Path::new(&path).exists(),
        "ingress must unlink named SHM segment immediately upon open on Unix"
    );
    assert!(
        ShmRegion::open_named(&path, VTBARROW_HEADER_SIZE + payload_len).is_err(),
        "unlinked SHM segment must no longer be openable"
    );

    let resp = build_response(pending);
    assert_eq!(resp.status(), StatusCode::OK);
    let mut body = resp.into_body();
    assert!(!body.is_end_stream());
    assert_eq!(body.size_hint().exact(), Some(payload_len as u64));

    let mut total_bytes = 0usize;
    let mut hash = FNV_OFFSET_BASIS;
    let mut chunks = 0usize;
    while let Some(frame_res) = body.frame().await {
        let data = frame_res.unwrap().into_data().unwrap();
        assert!(
            data.len() <= SHM_CHUNK_SIZE,
            "chunk {} exceeded 256 KiB bound",
            data.len()
        );
        total_bytes += data.len();
        hash = fnv1a_update(hash, &data);
        chunks += 1;
    }
    assert_eq!(total_bytes, payload_len);
    assert_eq!(hash, expected_hash);
    assert!(chunks >= 416);
    assert!(body.is_end_stream());

    shutdown.cancel();
    let _ = reader_handle.await;
}

#[cfg(unix)]
#[tokio::test]
async fn arrow_shm_ref_zero_length_overflow_and_malformed_descriptors_fail_closed() {
    let pair = create_ring_pair(RingPairConfig::compact());
    let shm = ShmDispatcher::new(vec![Arc::clone(&pair)], 64, 16);
    let dispatcher = Arc::new(Dispatcher::from_shm(shm));
    let shutdown = CancellationToken::new();
    let ready = Arc::new(Notify::new());
    let reader_handle = spawn_response_readers_with_ready(
        vec![Arc::clone(&pair)],
        Arc::clone(&dispatcher),
        shutdown.clone(),
        Arc::clone(&ready),
    );
    ready.notified().await;

    // 1. Zero-length FLAG_ARROW_SHM_REF -> clean empty 200 + unlink
    let (zero_path, _) = create_vtbarrow_file("zero", 0);
    assert!(Path::new(&zero_path).exists());
    let (req_zero, rx_zero) = register_shm_pending(&dispatcher);
    let zero_desc = ArrowShmRefFrame {
        payload_offset: VTBARROW_HEADER_SIZE as u64,
        payload_len: 0,
        unlink_on_open: true,
        shm_name: zero_path.clone(),
    };
    let transport = Transport::new_shared_memory(Arc::clone(&pair));
    transport
        .send_arrow_shm_ref(req_zero, 200, b"", &zero_desc)
        .unwrap();
    transport.notify_response().unwrap();
    let pending_zero = tokio::time::timeout(Duration::from_secs(5), rx_zero)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(pending_zero.status, 200);
    assert!(pending_zero.body.is_empty());
    assert!(pending_zero.stream_rx.is_none());
    assert!(!Path::new(&zero_path).exists());

    // 2. Checked-overflow raw VASR (payload_offset = u64::MAX, payload_len = 16) -> 500
    let mut ovf_raw = Vec::new();
    ovf_raw.extend_from_slice(&ARROW_SHM_REF_MAGIC);
    ovf_raw.extend_from_slice(&ARROW_SHM_REF_VERSION.to_le_bytes());
    ovf_raw.extend_from_slice(&ARROW_SHM_REF_FLAG_UNLINK_ON_OPEN.to_le_bytes());
    ovf_raw.extend_from_slice(&u64::MAX.to_le_bytes());
    ovf_raw.extend_from_slice(&16u64.to_le_bytes());
    let name = b"/tmp/vtb-never-opened";
    ovf_raw.extend_from_slice(&(name.len() as u16).to_le_bytes());
    ovf_raw.extend_from_slice(name);

    // 3. Truncated, bad-magic, missing-segment, and out-of-bounds descriptors -> all 500
    let (oob_path, _) = create_vtbarrow_file("oob", 32);
    let oob_raw = encode_arrow_shm_ref(&ArrowShmRefFrame {
        payload_offset: VTBARROW_HEADER_SIZE as u64,
        payload_len: 16 * 1024 * 1024,
        unlink_on_open: true,
        shm_name: oob_path.clone(),
    })
    .unwrap();
    let (tail_pad_path, _) = create_vtbarrow_file("tailpad", 32);
    let tail_pad_raw = encode_arrow_shm_ref(&ArrowShmRefFrame {
        payload_offset: VTBARROW_HEADER_SIZE as u64,
        payload_len: 128,
        unlink_on_open: true,
        shm_name: tail_pad_path.clone(),
    })
    .unwrap();
    let (hdr_overlap_path, _) = create_vtbarrow_file("hdrov", 32);
    let hdr_overlap_raw = encode_arrow_shm_ref(&ArrowShmRefFrame {
        payload_offset: 0,
        payload_len: 32,
        unlink_on_open: true,
        shm_name: hdr_overlap_path.clone(),
    })
    .unwrap();
    let non_vtbarrow_off0 = create_non_vtbarrow_file("off0", 64);
    let non_vtbarrow_off0_raw = encode_arrow_shm_ref(&ArrowShmRefFrame {
        payload_offset: 0,
        payload_len: 32,
        unlink_on_open: true,
        shm_name: non_vtbarrow_off0.clone(),
    })
    .unwrap();
    let non_vtbarrow_off16 = create_non_vtbarrow_file("off16", 64);
    let non_vtbarrow_off16_raw = encode_arrow_shm_ref(&ArrowShmRefFrame {
        payload_offset: VTBARROW_HEADER_SIZE as u64,
        payload_len: 32,
        unlink_on_open: true,
        shm_name: non_vtbarrow_off16.clone(),
    })
    .unwrap();
    let missing_raw = encode_arrow_shm_ref(&ArrowShmRefFrame {
        payload_offset: 0,
        payload_len: 64,
        unlink_on_open: false,
        shm_name: "/tmp/vtb-does-not-exist-999999".to_owned(),
    })
    .unwrap();

    for bad_payload in [
        ovf_raw,
        b"VAS".to_vec(),
        b"BADM\x01\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x01\x00/".to_vec(),
        oob_raw,
        tail_pad_raw,
        hdr_overlap_raw,
        non_vtbarrow_off0_raw,
        non_vtbarrow_off16_raw,
        missing_raw,
    ] {
        let (req_id, rx) = register_shm_pending(&dispatcher);
        pair.response_rings
            .send_response_with_flags_blocking(
                req_id,
                200,
                FLAG_FINAL | FLAG_ARROW_SHM_REF,
                b"",
                &bad_payload,
            )
            .unwrap();
        let _ = pair.response_notifier.notify();
        let pending = tokio::time::timeout(Duration::from_secs(5), rx)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(pending.status, 500);
    }
    assert!(
        !Path::new(&oob_path).exists(),
        "out-of-bounds VASR with unlink_on_open must still unlink owned VTBARROW segment"
    );
    assert!(
        !Path::new(&tail_pad_path).exists(),
        "tail-padding-leak VASR with unlink_on_open must unlink owned VTBARROW segment"
    );
    assert!(
        !Path::new(&hdr_overlap_path).exists(),
        "header-overlap VASR with unlink_on_open must unlink owned VTBARROW segment"
    );
    assert!(
        Path::new(&non_vtbarrow_off0).exists(),
        "non-VTBARROW segment (payload_offset=0) must NEVER be unlinked"
    );
    assert!(
        Path::new(&non_vtbarrow_off16).exists(),
        "non-VTBARROW segment (payload_offset=16) must NEVER be unlinked"
    );
    shm_unlink_named(&non_vtbarrow_off0).unwrap();
    shm_unlink_named(&non_vtbarrow_off16).unwrap();

    // 4. Subsequent normal unary response succeeds (reader task stays healthy)
    let (ok_id, ok_rx) = register_shm_pending(&dispatcher);
    transport
        .send_response(ok_id, 200, b"", b"still-alive")
        .unwrap();
    transport.notify_response().unwrap();
    let ok_pending = tokio::time::timeout(Duration::from_secs(5), ok_rx)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(ok_pending.status, 200);
    assert_eq!(ok_pending.body, Bytes::from_static(b"still-alive"));

    shutdown.cancel();
    let _ = reader_handle.await;
}

#[cfg(unix)]
#[tokio::test]
async fn progressive_streaming_over_100_mib_enforces_credit_bounds_and_disconnect_abort() {
    let pair = create_ring_pair(RingPairConfig::compact());
    let queue_depth = 16usize;
    let shm = ShmDispatcher::new(vec![Arc::clone(&pair)], 64, queue_depth);
    let dispatcher = Arc::new(Dispatcher::from_shm(shm));
    let shutdown = CancellationToken::new();
    let ready = Arc::new(Notify::new());
    let reader_handle = spawn_response_readers_with_ready(
        vec![Arc::clone(&pair)],
        Arc::clone(&dispatcher),
        shutdown.clone(),
        Arc::clone(&ready),
    );
    ready.notified().await;

    // 1. 104 MiB progressive FLAG_STREAMING with credit flow control (<= 16 in-flight frames)
    let total_bytes = 104 * 1024 * 1024usize;
    let chunk_size = pair.max_stream_frame_payload().min(60 * 1024);
    let (req_id, reply_rx) = register_shm_pending(&dispatcher);

    let producer_pair = Arc::clone(&pair);
    let producer = tokio::task::spawn_blocking(move || {
        let mut credits = producer_pair.stream_queue_depth() as u64;
        assert_eq!(credits, queue_depth as u64);
        let mut max_credits_observed = credits;
        let mut sent = 0usize;
        let mut first = true;
        let mut expected_hash = FNV_OFFSET_BASIS;
        let mut chunk_buf = vec![0u8; chunk_size];
        for (i, b) in chunk_buf.iter_mut().enumerate() {
            *b = ((i.wrapping_mul(17).wrapping_add(3)) & 0xFF) as u8;
        }
        let mut grants = Vec::new();

        while sent < total_bytes {
            while credits == 0 {
                grants.clear();
                producer_pair.drain_stream_credits(&mut grants);
                for &(id, g) in &grants {
                    if id == req_id {
                        credits += g;
                        max_credits_observed = max_credits_observed.max(credits);
                    }
                }
                if credits == 0 {
                    std::thread::yield_now();
                }
            }
            credits -= 1;
            let take = (total_bytes - sent).min(chunk_size);
            let is_last = sent + take == total_bytes;
            let mut flags = FLAG_STREAMING;
            if first {
                flags |= FLAG_HEADERS_SENT;
                first = false;
            }
            if is_last {
                flags |= FLAG_FINAL;
            }
            let slice = &chunk_buf[..take];
            expected_hash = fnv1a_update(expected_hash, slice);
            producer_pair
                .send_stream_frame_blocking(req_id, 200, flags, b"", slice)
                .expect("send_stream_frame_blocking");
            let _ = producer_pair.notify_response_if_sleeping();
            sent += take;
        }
        assert!(
            max_credits_observed <= queue_depth as u64,
            "credits exceeded queue depth bound: {max_credits_observed}"
        );
        expected_hash
    });

    let pending = tokio::time::timeout(Duration::from_secs(5), reply_rx)
        .await
        .expect("stream start timeout")
        .expect("pending stream");
    let mut body = build_response(pending).into_body();
    let mut received_bytes = 0usize;
    let mut received_hash = FNV_OFFSET_BASIS;
    while let Some(frame_res) = body.frame().await {
        let data = frame_res.unwrap().into_data().unwrap();
        received_bytes += data.len();
        received_hash = fnv1a_update(received_hash, &data);
    }
    let expected_hash = producer.await.unwrap();
    assert_eq!(received_bytes, total_bytes);
    assert_eq!(received_hash, expected_hash);

    // 2. Client drop mid-stream reports request_id on ClosedStreamRing promptly
    let (abort_id, abort_rx) = register_shm_pending(&dispatcher);
    pair.send_stream_frame_blocking(
        abort_id,
        200,
        FLAG_STREAMING | FLAG_HEADERS_SENT,
        b"",
        b"first-chunk",
    )
    .unwrap();
    let _ = pair.response_notifier.notify();

    let abort_pending = tokio::time::timeout(Duration::from_secs(5), abort_rx)
        .await
        .unwrap()
        .unwrap();
    // Drop receiver immediately to simulate client disconnect mid-stream.
    drop(abort_pending);

    let deadline = Instant::now() + Duration::from_secs(5);
    let mut closed = Vec::new();
    let mut saw_disconnect = false;
    while Instant::now() < deadline {
        closed.clear();
        pair.drain_closed_streams(&mut closed);
        if closed.contains(&abort_id) {
            saw_disconnect = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(2)).await;
    }
    assert!(
        saw_disconnect,
        "dropping HTTP response body must report request_id on ClosedStreamRing"
    );

    shutdown.cancel();
    let _ = reader_handle.await;
}

#[cfg(unix)]
#[tokio::test]
async fn simulated_eperm_overflow_triggers_progressive_streaming_fallback() {
    let pair = create_ring_pair(RingPairConfig::compact());
    let shm = ShmDispatcher::new(vec![Arc::clone(&pair)], 64, 16);
    let dispatcher = Arc::new(Dispatcher::from_shm(shm));
    let shutdown = CancellationToken::new();
    let ready = Arc::new(Notify::new());
    let reader_handle = spawn_response_readers_with_ready(
        vec![Arc::clone(&pair)],
        Arc::clone(&dispatcher),
        shutdown.clone(),
        Arc::clone(&ready),
    );
    ready.notified().await;

    let payload_len = pair.max_stream_frame_payload() * 3 + 1024;
    let payload: Vec<u8> = (0..payload_len).map(|i| (i % 251) as u8).collect();
    let expected_payload = payload.clone();
    let (req_id, reply_rx) = register_shm_pending(&dispatcher);

    let transport = Transport::new_shared_memory(Arc::clone(&pair));
    {
        let _eperm = ForceOverflowEpermGuard::enable();
        let err = transport
            .send_response(req_id, 200, b"", &payload)
            .expect_err("forced EPERM must reject overflow send_response");
        assert!(matches!(err, TransportError::ShmPermissionDenied));
    }

    // Fall back to progressive FLAG_STREAMING chunks over the xlarge tier.
    let max_chunk = pair.max_stream_frame_payload();
    let producer = tokio::task::spawn_blocking(move || {
        let mut offset = 0usize;
        while offset < payload.len() {
            let end = (offset + max_chunk).min(payload.len());
            let mut flags = FLAG_STREAMING;
            if offset == 0 {
                flags |= FLAG_HEADERS_SENT;
            }
            if end == payload.len() {
                flags |= FLAG_FINAL;
            }
            transport
                .send_stream_frame_blocking(req_id, 200, flags, b"", &payload[offset..end])
                .unwrap();
            let _ = transport.notify_response();
            offset = end;
        }
    });

    let pending = tokio::time::timeout(Duration::from_secs(5), reply_rx)
        .await
        .unwrap()
        .unwrap();
    let collected = build_response(pending)
        .into_body()
        .collect()
        .await
        .unwrap()
        .to_bytes();
    producer.await.unwrap();
    assert_eq!(collected.as_ref(), expected_payload.as_slice());

    shutdown.cancel();
    let _ = reader_handle.await;
}

#[cfg(unix)]
#[tokio::test]
async fn streaming_flag_arrow_shm_ref_continuation_and_dropped_frame_cleanup() {
    let pair = create_ring_pair(RingPairConfig::compact());
    let shm = ShmDispatcher::new(vec![Arc::clone(&pair)], 64, 16);
    let dispatcher = Arc::new(Dispatcher::from_shm(shm));
    let shutdown = CancellationToken::new();
    let ready = Arc::new(Notify::new());
    let reader_handle = spawn_response_readers_with_ready(
        vec![Arc::clone(&pair)],
        Arc::clone(&dispatcher),
        shutdown.clone(),
        Arc::clone(&ready),
    );
    ready.notified().await;

    // 1. Multi-frame streaming FLAG_ARROW_SHM_REF (non-terminal first + terminal continuation)
    let len1 = 300 * 1024;
    let len2 = 200 * 1024;
    let (path1, _) = create_vtbarrow_file("s1", len1);
    let (path2, _) = create_vtbarrow_file("s2", len2);
    let expected1 = {
        let reg = ShmRegion::open_named(&path1, VTBARROW_HEADER_SIZE + len1).unwrap();
        // SAFETY: immutable test file.
        unsafe { reg.as_slice()[VTBARROW_HEADER_SIZE..VTBARROW_HEADER_SIZE + len1].to_vec() }
    };
    let expected2 = {
        let reg = ShmRegion::open_named(&path2, VTBARROW_HEADER_SIZE + len2).unwrap();
        // SAFETY: immutable test file.
        unsafe { reg.as_slice()[VTBARROW_HEADER_SIZE..VTBARROW_HEADER_SIZE + len2].to_vec() }
    };
    let raw1 = encode_arrow_shm_ref(&ArrowShmRefFrame {
        payload_offset: VTBARROW_HEADER_SIZE as u64,
        payload_len: len1 as u64,
        unlink_on_open: true,
        shm_name: path1.clone(),
    })
    .unwrap();
    let raw2 = encode_arrow_shm_ref(&ArrowShmRefFrame {
        payload_offset: VTBARROW_HEADER_SIZE as u64,
        payload_len: len2 as u64,
        unlink_on_open: true,
        shm_name: path2.clone(),
    })
    .unwrap();

    let (req_id, reply_rx) = register_shm_pending(&dispatcher);
    let pair_send1 = Arc::clone(&pair);
    let send_task1 = tokio::task::spawn_blocking(move || {
        pair_send1
            .send_stream_frame_blocking(
                req_id,
                200,
                FLAG_STREAMING | FLAG_HEADERS_SENT | FLAG_ARROW_SHM_REF,
                b"",
                &raw1,
            )
            .unwrap();
        let _ = pair_send1.response_notifier.notify();
        pair_send1
            .send_stream_frame_blocking(
                req_id,
                200,
                FLAG_STREAMING | FLAG_FINAL | FLAG_ARROW_SHM_REF,
                b"",
                &raw2,
            )
            .unwrap();
        let _ = pair_send1.response_notifier.notify();
    });

    let pending = tokio::time::timeout(Duration::from_secs(5), reply_rx)
        .await
        .unwrap()
        .unwrap();
    let body = build_response(pending)
        .into_body()
        .collect()
        .await
        .unwrap()
        .to_bytes();
    send_task1.await.unwrap();
    assert_eq!(body.len(), len1 + len2);
    assert_eq!(&body[..len1], expected1.as_slice());
    assert_eq!(&body[len1..], expected2.as_slice());
    assert!(!Path::new(&path1).exists());
    assert!(!Path::new(&path2).exists());

    // 2. Dropped continuation VASR frame on disconnected/unknown stream cleans up VTBARROW segment
    //    without unlinking a non-VTBARROW segment.
    let (orphan_vtb, _) = create_vtbarrow_file("orphan", 64);
    let orphan_non_vtb = create_non_vtbarrow_file("orphan-non", 64);
    let orphan_vtb_raw = encode_arrow_shm_ref(&ArrowShmRefFrame {
        payload_offset: VTBARROW_HEADER_SIZE as u64,
        payload_len: 64,
        unlink_on_open: true,
        shm_name: orphan_vtb.clone(),
    })
    .unwrap();
    let orphan_non_vtb_raw = encode_arrow_shm_ref(&ArrowShmRefFrame {
        payload_offset: VTBARROW_HEADER_SIZE as u64,
        payload_len: 64,
        unlink_on_open: true,
        shm_name: orphan_non_vtb.clone(),
    })
    .unwrap();

    // Send continuation frames for an unregistered request_id (discarded by StreamPumpTable)
    // and a non-terminal first VASR frame whose pending request does not exist (StreamDelivery::Closed).
    let (closed_vtb, _) = create_vtbarrow_file("closed", 64);
    let closed_vtb_raw = encode_arrow_shm_ref(&ArrowShmRefFrame {
        payload_offset: VTBARROW_HEADER_SIZE as u64,
        payload_len: 64,
        unlink_on_open: true,
        shm_name: closed_vtb.clone(),
    })
    .unwrap();
    let pair_send2 = Arc::clone(&pair);
    let send_task2 = tokio::task::spawn_blocking(move || {
        pair_send2
            .send_stream_frame_blocking(
                999_901,
                200,
                FLAG_STREAMING | FLAG_FINAL | FLAG_ARROW_SHM_REF,
                b"",
                &orphan_vtb_raw,
            )
            .unwrap();
        let _ = pair_send2.response_notifier.notify();
        pair_send2
            .send_stream_frame_blocking(
                999_902,
                200,
                FLAG_STREAMING | FLAG_FINAL | FLAG_ARROW_SHM_REF,
                b"",
                &orphan_non_vtb_raw,
            )
            .unwrap();
        let _ = pair_send2.response_notifier.notify();
        pair_send2
            .send_stream_frame_blocking(
                999_903,
                200,
                FLAG_STREAMING | FLAG_HEADERS_SENT | FLAG_ARROW_SHM_REF,
                b"",
                &closed_vtb_raw,
            )
            .unwrap();
        let _ = pair_send2.response_notifier.notify();
    });
    send_task2.await.unwrap();

    // Sync via a real unary request to guarantee reader has processed the dropped frames above.
    let (sync_id, sync_rx) = register_shm_pending(&dispatcher);
    let transport = Transport::new_shared_memory(Arc::clone(&pair));
    transport.send_response(sync_id, 200, b"", b"sync").unwrap();
    transport.notify_response().unwrap();
    let _ = tokio::time::timeout(Duration::from_secs(5), sync_rx)
        .await
        .unwrap()
        .unwrap();

    assert!(
        !Path::new(&orphan_vtb).exists(),
        "dropped continuation VASR frame must unlink owned VTBARROW segment"
    );
    assert!(
        !Path::new(&closed_vtb).exists(),
        "StreamDelivery::Closed VASR frame must unlink owned VTBARROW segment"
    );
    assert!(
        Path::new(&orphan_non_vtb).exists(),
        "dropped non-VTBARROW VASR frame must NEVER unlink unrelated segment"
    );
    shm_unlink_named(&orphan_non_vtb).unwrap();

    shutdown.cancel();
    let _ = reader_handle.await;
}
