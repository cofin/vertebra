use std::sync::{Arc, Mutex};

use vertebra_core::transport::ring_pair::{RingPair, RingPairConfig};

use super::stream::{
    default_max_stream_frame_payload, submit_shm_stream_frames, transport_max_stream_frame_payload,
};
use super::submit::{
    flush_shm_response_notification, prepare_raw_body, send_shm_response_detached,
    submit_batch_raw_shm,
};
use super::*;
use crate::asgi::{FlushedProtocolResponse, PreparedRawBody};
use crate::response::Response;
use pyo3::exceptions::{PyConnectionResetError, PyTypeError, PyValueError};
use pyo3::types::{PyList, PyTuple};
use vertebra_core::bridge::{BridgeResponse, StreamDelivery};
use vertebra_core::ipc::{FLAG_FINAL, FLAG_HEADERS_SENT, FLAG_STREAMING};
use vertebra_core::transport::encode_headers_compact;

pub(crate) struct TestBridgeGuard {
    _guard: std::sync::MutexGuard<'static, ()>,
    pub(crate) bridge: &'static BatchBridge,
}

impl Drop for TestBridgeGuard {
    fn drop(&mut self) {
        self.bridge.clear_batch_response_sink();
        self.bridge.clear_response_sink();
        self.bridge.clear_stream_sink();
    }
}

pub(crate) fn lock_test_bridge() -> TestBridgeGuard {
    static TEST_BRIDGE_LOCK: Mutex<()> = Mutex::new(());
    let guard = TEST_BRIDGE_LOCK
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner());
    init_transport("inprocess").expect("init inprocess bridge");
    let bridge = BatchBridge::get().expect("bridge initialized");
    bridge.clear_batch_response_sink();
    bridge.clear_response_sink();
    bridge.clear_stream_sink();
    TestBridgeGuard {
        _guard: guard,
        bridge,
    }
}

#[test]
fn test_sink_intercepts_internal_submissions() {
    let _guard = lock_test_bridge();
    Python::attach(|py| -> PyResult<()> {
        let sink = py.get_type::<TestResponseSink>().call0()?;
        sink.call_method0("__enter__")?;
        let response = |request_id| FlushedProtocolResponse {
            request_id,
            status: 200,
            headers_raw: Bytes::new(),
            body: PreparedRawBody::Empty,
        };
        ResponseSubmitter::submit_raw_inner(py, 1, 200, b"", b"raw")?;
        ResponseSubmitter::submit_flushed(py, response(2))?;
        ResponseSubmitter::submit_batch_flushed(py, vec![response(3), response(4)])?;
        ResponseSubmitter::submit_stream_frame_inner(py, 5, 200, FLAG_STREAMING, b"", b"chunk")?;
        sink.call_method1("__exit__", (py.None(), py.None(), py.None()))?;
        assert_eq!(sink.getattr("responses")?.len()?, 4);
        assert_eq!(sink.getattr("stream_frames")?.len()?, 1);
        Ok(())
    })
    .unwrap();
}

#[test]
fn shm_lock_serializes_contending_producers() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let lock = ShmResponseLock::default();
    let busy = AtomicBool::new(false);
    let start = std::sync::Barrier::new(8);
    std::thread::scope(|scope| {
        for _ in 0..8 {
            scope.spawn(|| {
                start.wait();
                for _ in 0..500 {
                    let _guard = lock.acquire_detached();
                    assert!(!busy.swap(true, Ordering::SeqCst));
                    busy.store(false, Ordering::SeqCst);
                }
            });
        }
    });
    assert_eq!(*lock.waiters.lock().unwrap(), 0);
    assert_eq!(lock.state.load(Ordering::Acquire), SHM_LOCK_UNLOCKED);
}

#[test]
fn large_immutable_bodies_keep_python_storage_alive() {
    Python::attach(|py| {
        for size in [ZERO_COPY_BYTES_THRESHOLD - 1, ZERO_COPY_BYTES_THRESHOLD] {
            let original = PyBytes::new(py, &vec![42; size]);
            let body = extract_pybytes_into_bytes(&original);
            assert_eq!(
                body.as_ptr() == original.as_bytes().as_ptr(),
                size >= ZERO_COPY_BYTES_THRESHOLD
            );
            drop(original);
            assert_eq!(body.as_ref(), vec![42; size]);
        }
    });
}

#[test]
fn shm_submit_notifies_and_recovers_from_mid_batch_ring_full() {
    let mut config = RingPairConfig::default();
    config.response_tiers.small.slot_count = 2;

    let pair = Arc::new(RingPair::create(config).expect("create ring pair"));
    let transport = Transport::new_shared_memory(Arc::clone(&pair));

    let drained_ids = Arc::new(Mutex::new(Vec::new()));
    let drained_ids_reader = Arc::clone(&drained_ids);
    let pair_reader = Arc::clone(&pair);

    let mut pending_notification = false;
    pyo3::Python::attach(|py| {
        let reader = std::thread::spawn(move || {
            loop {
                while let Some(resp) = pair_reader
                    .response_rings
                    .try_recv_response()
                    .expect("drain response ring")
                {
                    drained_ids_reader
                        .lock()
                        .expect("lock ids")
                        .push(resp.correlation_id);
                }

                if drained_ids_reader.lock().expect("lock ids").len() >= 2 {
                    break;
                }

                if pair_reader.prepare_response_sleep() {
                    assert!(
                        pair_reader
                            .response_notifier
                            .wait(5_000)
                            .expect("wait for response notification"),
                        "response notification should arrive"
                    );
                    pair_reader.cancel_response_sleep();
                    pair_reader
                        .response_notifier
                        .clear()
                        .expect("clear response notifier");
                } else {
                    pair_reader.cancel_response_sleep();
                }
            }
        });

        py.detach(|| {
            send_shm_response_detached(
                &transport,
                &mut pending_notification,
                1,
                200,
                b"",
                b"first",
            )
            .expect("send first response");
            send_shm_response_detached(
                &transport,
                &mut pending_notification,
                2,
                200,
                b"",
                b"second",
            )
            .expect("recover from ring full");

            flush_shm_response_notification(&transport, &mut pending_notification)
                .expect("flush final notification");
        });

        py.detach(|| {
            reader.join().expect("reader thread should exit");
        });
    });

    let drained_ids = drained_ids.lock().expect("lock ids");
    assert_eq!(drained_ids.as_slice(), &[1, 2]);
}

#[test]
fn shm_stream_frames_split_above_max_payload_and_recover_ring_full() {
    let default_pair =
        RingPair::create(RingPairConfig::default()).expect("create default ring pair");
    assert_eq!(
        default_max_stream_frame_payload(),
        default_pair.max_stream_frame_payload()
    );
    drop(default_pair);

    let mut config = RingPairConfig::compact();
    config.response_tiers.xlarge.slot_size = 4096;
    config.response_tiers.xlarge.slot_count = 2;

    let pair = Arc::new(RingPair::create(config).expect("create compact ring pair"));
    let transport = Transport::new_shared_memory(Arc::clone(&pair));
    let max_payload = transport_max_stream_frame_payload(&transport);
    assert_eq!(max_payload, pair.max_stream_frame_payload());

    let headers_raw =
        encode_headers_compact(&[(b"content-type".to_vec(), b"text/event-stream".to_vec())]);
    let body: Vec<u8> = (0..(max_payload * 2 + 37))
        .map(|idx| (idx % 251) as u8)
        .collect();

    let captured = Arc::new(Mutex::new(Vec::<(u64, u16, u16, Vec<u8>, Vec<u8>)>::new()));
    let captured_reader = Arc::clone(&captured);
    let pair_reader = Arc::clone(&pair);

    pyo3::Python::attach(|py| {
        let reader = std::thread::spawn(move || {
            loop {
                pair_reader
                    .drain_frames_with(8, |frame| {
                        captured_reader.lock().expect("lock frames").push((
                            frame.correlation_id,
                            frame.status,
                            frame.flags,
                            frame.headers_raw.to_vec(),
                            frame.body.to_vec(),
                        ));
                    })
                    .expect("drain stream frames");

                if captured_reader
                    .lock()
                    .expect("lock frames")
                    .last()
                    .is_some_and(|(_, _, flags, _, _)| (*flags & FLAG_FINAL) != 0)
                {
                    break;
                }

                if pair_reader.prepare_response_sleep() {
                    assert!(
                        pair_reader
                            .response_notifier
                            .wait(5_000)
                            .expect("wait for stream frame notification"),
                        "stream frame notification should arrive"
                    );
                    pair_reader.cancel_response_sleep();
                    pair_reader
                        .response_notifier
                        .clear()
                        .expect("clear response notifier");
                } else {
                    pair_reader.cancel_response_sleep();
                }
            }
        });

        submit_shm_stream_frames(
            py,
            &transport,
            77,
            200,
            &[StreamFramePart {
                flags: FLAG_STREAMING | FLAG_HEADERS_SENT | FLAG_FINAL,
                headers_raw: &headers_raw,
                body: &body,
            }],
        )
        .expect("submit multi-chunk SHM stream frames");

        py.detach(|| {
            reader.join().expect("reader thread should exit");
        });
    });

    let frames = captured.lock().expect("lock captured frames");
    assert_eq!(frames.len(), 3);
    assert_eq!(frames[0].0, 77);
    assert_eq!(frames[0].1, 200);
    assert_eq!(frames[0].2, FLAG_STREAMING | FLAG_HEADERS_SENT);
    assert_eq!(frames[0].3, headers_raw);

    assert_eq!(frames[1].2, FLAG_STREAMING);
    assert!(frames[1].3.is_empty());

    assert_eq!(frames[2].2, FLAG_STREAMING | FLAG_FINAL);
    assert!(frames[2].3.is_empty());

    let reassembled: Vec<u8> = frames.iter().flat_map(|f| f.4.iter().copied()).collect();
    assert_eq!(reassembled, body);
}

#[test]
fn submit_stream_frame_validates_flags_and_closed_delivery() {
    let guard = lock_test_bridge();
    let bridge = guard.bridge;
    pyo3::Python::attach(|py| {
        let err = ResponseSubmitter::submit_stream_frame_inner(py, 1, 200, FLAG_FINAL, b"", b"x")
            .expect_err("missing FLAG_STREAMING should fail");
        assert!(err.is_instance_of::<PyValueError>(py));

        bridge.set_stream_sink(Arc::new(|_| StreamDelivery::Closed));

        let closed_err = ResponseSubmitter::submit_stream_frame_inner(
            py,
            9,
            200,
            FLAG_STREAMING | FLAG_HEADERS_SENT,
            b"",
            b"hello",
        )
        .expect_err("closed sink should raise ConnectionResetError");
        assert!(closed_err.is_instance_of::<PyConnectionResetError>(py));

        let noop_cb = py.None();
        set_stream_sink_py(py, Some(noop_cb)).expect("install py sink");
        set_stream_sink_py(py, None).expect("clear py sink");
        let unreg_err = ResponseSubmitter::submit_stream_frame_inner(
            py,
            10,
            200,
            FLAG_STREAMING | FLAG_HEADERS_SENT,
            b"",
            b"after-clear",
        )
        .expect_err("cleared sink should raise RuntimeError");
        assert!(unreg_err.is_instance_of::<PyRuntimeError>(py));

        bridge.set_stream_sink(Arc::new(|_| StreamDelivery::Accepted));
        ResponseSubmitter::submit_stream_frame_inner(
            py,
            11,
            200,
            FLAG_STREAMING | FLAG_HEADERS_SENT | FLAG_FINAL,
            b"",
            b"rust-reinstalled",
        )
        .expect("rust sink works after _set_stream_sink(None)");
        bridge.clear_stream_sink();
    });
}

#[test]
fn shm_response_lock_serializes_concurrent_multithreaded_producers() {
    let mut config = RingPairConfig::default();
    config.response_tiers.small.slot_count = 4;

    let pair = Arc::new(RingPair::create(config).expect("create ring pair"));
    let transport = Arc::new(Transport::new_shared_memory(Arc::clone(&pair)));

    const THREADS: u64 = 8;
    const PER_THREAD: u64 = 16;
    const TOTAL: usize = (THREADS * PER_THREAD) as usize;

    let pair_reader = Arc::clone(&pair);
    let reader = std::thread::spawn(move || {
        let mut seen = Vec::with_capacity(TOTAL);
        while seen.len() < TOTAL {
            while let Some(resp) = pair_reader
                .response_rings
                .try_recv_response()
                .expect("drain response ring")
            {
                let expected_body = format!("resp-{}", resp.correlation_id);
                assert_eq!(resp.status, 200);
                assert_eq!(resp.body.as_ref(), expected_body.as_bytes());
                seen.push(resp.correlation_id);
            }
            if seen.len() >= TOTAL {
                break;
            }
            if pair_reader.prepare_response_sleep() {
                assert!(
                    pair_reader
                        .response_notifier
                        .wait(5_000)
                        .expect("wait for response notification"),
                    "timed out waiting for concurrent SHM responses"
                );
                pair_reader.cancel_response_sleep();
                pair_reader
                    .response_notifier
                    .clear()
                    .expect("clear response notifier");
            } else {
                pair_reader.cancel_response_sleep();
            }
        }
        seen
    });

    let barrier = Arc::new(std::sync::Barrier::new(THREADS as usize));
    let mut handles = Vec::with_capacity(THREADS as usize);
    for tid in 0..THREADS {
        let t = Arc::clone(&transport);
        let b = Arc::clone(&barrier);
        handles.push(std::thread::spawn(move || {
            b.wait();
            for j in 0..PER_THREAD {
                let req_id = tid * PER_THREAD + j + 1;
                let body = format!("resp-{req_id}");
                let _shm_guard = SHM_RESPONSE_LOCK.acquire_detached();
                let mut pending = false;
                send_shm_response_detached(&t, &mut pending, req_id, 200, b"", body.as_bytes())
                    .expect("send concurrent response");
                flush_shm_response_notification(&t, &mut pending)
                    .expect("flush concurrent notification");
            }
        }));
    }

    for h in handles {
        h.join().expect("producer thread panicked");
    }
    let mut seen = reader.join().expect("reader thread panicked");
    seen.sort_unstable();
    let expected: Vec<u64> = (1..=(TOTAL as u64)).collect();
    assert_eq!(seen, expected);
}

#[test]
fn submit_batch_flushed_preserves_owned_pointers_and_handles_variants() {
    let guard = lock_test_bridge();
    let bridge = guard.bridge;
    pyo3::Python::attach(|py| {
        let delivered: Arc<Mutex<Vec<BridgeResponse>>> = Arc::new(Mutex::new(Vec::new()));
        let del_sink = Arc::clone(&delivered);
        bridge.set_batch_response_sink(Arc::new(move |resps| {
            del_sink.lock().unwrap().extend(resps);
        }));

        ResponseSubmitter::submit_batch_flushed(py, Vec::new()).expect("empty batch noop");
        assert!(delivered.lock().unwrap().is_empty());

        let headers_vec = b"\x04x-id\x01\x001".to_vec();
        let body_vec = b"zero-copy-body-payload".to_vec();
        let headers_ptr = headers_vec.as_ptr();
        let body_ptr = body_vec.as_ptr();

        let large_body = vec![b'L'; INLINE_SUBMIT_THRESHOLD + 128];
        let large_ptr = large_body.as_ptr();

        let py_bytes = PyBytes::new(py, b"from-pybytes").unbind();

        ResponseSubmitter::submit_batch_flushed(
            py,
            vec![
                FlushedProtocolResponse {
                    request_id: 1,
                    status: 200,
                    headers_raw: headers_vec.into(),
                    body: PreparedRawBody::Owned(body_vec),
                },
                FlushedProtocolResponse {
                    request_id: 2,
                    status: 204,
                    headers_raw: Bytes::new(),
                    body: PreparedRawBody::Empty,
                },
                FlushedProtocolResponse {
                    request_id: 3,
                    status: 200,
                    headers_raw: Bytes::new(),
                    body: PreparedRawBody::PyBytes(py_bytes),
                },
            ],
        )
        .expect("submit mixed flushed batch");

        ResponseSubmitter::submit_batch_flushed(
            py,
            vec![FlushedProtocolResponse {
                request_id: 4,
                status: 200,
                headers_raw: Bytes::new(),
                body: PreparedRawBody::Owned(large_body),
            }],
        )
        .expect("submit large detached batch");

        let shared = Bytes::from(b"shared payload".to_vec());
        let sink = Arc::clone(&delivered);
        bridge.set_response_sink(Arc::new(move |response| {
            sink.lock().unwrap().push(response);
        }));
        ResponseSubmitter::submit_flushed(
            py,
            FlushedProtocolResponse {
                request_id: 5,
                status: 200,
                headers_raw: Bytes::new(),
                body: PreparedRawBody::Shared(shared.clone()),
            },
        )
        .unwrap();
        let batch = delivered.lock().unwrap();
        assert_eq!(batch.len(), 5);
        assert_eq!(batch[4].body.as_ptr(), shared.as_ptr());
        assert_eq!(batch[0].headers_raw.as_ptr(), headers_ptr);
        assert_eq!(batch[0].body.as_ptr(), body_ptr);
        assert!(batch[1].headers_raw.is_empty());
        assert!(batch[1].body.is_empty());
        assert_eq!(batch[2].body.as_ref(), b"from-pybytes");
        assert_eq!(batch[3].body.as_ptr(), large_ptr);
        assert_eq!(batch[3].body.len(), INLINE_SUBMIT_THRESHOLD + 128);
    });
}

#[test]
fn submit_batch_raw_preserves_zero_copy_response_bodies_on_bridge() {
    let guard = lock_test_bridge();
    let bridge = guard.bridge;
    pyo3::Python::attach(|py| {
        let batch_captured: Arc<Mutex<Vec<BridgeResponse>>> = Arc::new(Mutex::new(Vec::new()));
        let bc = Arc::clone(&batch_captured);
        bridge.set_batch_response_sink(Arc::new(move |resps| {
            bc.lock().unwrap().extend(resps);
        }));

        let body_a = Bytes::from(b"batch-body-a".to_vec());
        let body_a_ptr = body_a.as_ptr();
        let body_b = Bytes::from(b"single-body-b".to_vec());
        let body_b_ptr = body_b.as_ptr();

        let resp_a = Py::new(
            py,
            Response {
                status: 201,
                body: body_a,
                headers: vec![(b"x-mode".to_vec(), b"batch".to_vec())],
                request_id: 41,
                arrow_shm_handoff: None,
            },
        )
        .expect("create response a");
        let list_batch = PyList::new(py, [resp_a]).expect("create response list");
        submit_batch_raw(py, list_batch.as_any()).expect("submit_batch_raw list");

        let resp_b = Py::new(
            py,
            Response {
                status: 202,
                body: body_b,
                headers: vec![(b"x-mode".to_vec(), b"single".to_vec())],
                request_id: 42,
                arrow_shm_handoff: None,
            },
        )
        .expect("create response b");
        let tuple_batch = PyTuple::new(py, [resp_b]).expect("create response tuple");
        submit_batch_raw(py, tuple_batch.as_any()).expect("submit_batch_raw tuple");

        let batch = batch_captured.lock().unwrap();
        assert_eq!(batch.len(), 2);
        assert_eq!(batch[0].request_id, 41);
        assert_eq!(batch[0].status, 201);
        assert_eq!(batch[0].body.as_ptr(), body_a_ptr);
        assert_eq!(
            batch[0].headers_raw.as_ref(),
            encode_headers_compact(&[(b"x-mode".to_vec(), b"batch".to_vec())]).as_slice()
        );
        assert_eq!(batch[1].request_id, 42);
        assert_eq!(batch[1].status, 202);
        assert_eq!(batch[1].body.as_ptr(), body_b_ptr);
        assert_eq!(
            batch[1].headers_raw.as_ref(),
            encode_headers_compact(&[(b"x-mode".to_vec(), b"single".to_vec())]).as_slice()
        );
    });
}

#[test]
fn prepare_raw_body_preserves_immutable_storage_and_snapshots_mutable_views() {
    pyo3::Python::attach(|py| {
        let py_bytes = PyBytes::new(py, b"zero-copy-bytes");
        let bytes_ptr = py_bytes.as_bytes().as_ptr();
        let prepared_bytes =
            prepare_raw_body(py, py_bytes.as_any()).expect("prepare non-empty PyBytes");
        match &prepared_bytes {
            PreparedRawBody::PyBytes(inner) => {
                assert_eq!(inner.bind(py).as_bytes().as_ptr(), bytes_ptr);
            }
            _ => panic!("expected PreparedRawBody::PyBytes"),
        }
        assert_eq!(prepared_bytes.as_slice(py), b"zero-copy-bytes");

        let empty_bytes = PyBytes::new(py, b"");
        let prepared_empty =
            prepare_raw_body(py, empty_bytes.as_any()).expect("prepare empty PyBytes");
        assert!(matches!(prepared_empty, PreparedRawBody::Empty));
        assert_eq!(prepared_empty.as_slice(py), b"");

        let locals = pyo3::types::PyDict::new(py);
        py.run(
            c"ba = bytearray(b'mutable-ba'); mv = memoryview(b'view-payload')",
            None,
            Some(&locals),
        )
        .expect("create bytearray and memoryview");

        let ba = locals.get_item("ba").unwrap().unwrap();
        let prepared_ba = prepare_raw_body(py, &ba).expect("prepare bytearray");
        assert!(matches!(prepared_ba, PreparedRawBody::Shared(_)));
        assert_eq!(prepared_ba.as_slice(py), b"mutable-ba");

        let mv = locals.get_item("mv").unwrap().unwrap();
        let prepared_mv = prepare_raw_body(py, &mv).expect("prepare memoryview");
        assert!(matches!(prepared_mv, PreparedRawBody::Shared(_)));
        assert_eq!(prepared_mv.as_slice(py), b"view-payload");

        let readonly = py
            .eval(c"memoryview(ba).toreadonly()", None, Some(&locals))
            .unwrap();
        with_buffer_slice(py, &readonly, |data| {
            ba.set_item(0, b'X')?;
            assert_eq!(data, b"mutable-ba");
            Ok(())
        })
        .unwrap();

        let payload = PyBytes::new(py, &[0; ZERO_COPY_BYTES_THRESHOLD + 2]);
        locals.set_item("payload", &payload).unwrap();
        let view = py
            .eval(c"memoryview(payload)[1:-1]", None, Some(&locals))
            .unwrap();
        let shared = prepare_raw_body(py, &view).unwrap().into_bytes(py);
        assert_eq!(shared.as_ptr(), payload.as_bytes()[1..].as_ptr());
        assert_eq!(shared.len(), ZERO_COPY_BYTES_THRESHOLD);
    });
}

#[test]
fn submit_batch_raw_shm_extracts_before_locking_and_handles_errors() {
    let pair = Arc::new(RingPair::create(RingPairConfig::default()).expect("create ring pair"));
    let transport = Transport::new_shared_memory(Arc::clone(&pair));

    pyo3::Python::attach(|py| {
        let empty_list = PyList::empty(py);
        submit_batch_raw_shm(py, &transport, empty_list.as_any())
            .expect("empty list short-circuit");
        let empty_tuple = PyTuple::empty(py);
        submit_batch_raw_shm(py, &transport, empty_tuple.as_any())
            .expect("empty tuple short-circuit");
        assert!(
            pair.response_rings
                .try_recv_response()
                .expect("recv empty")
                .is_none()
        );

        let reentrant_probe = pyo3::types::PyCFunction::new_closure(
            py,
            None,
            None,
            |args: &Bound<'_, PyTuple>, _| -> PyResult<()> {
                let _guard = SHM_RESPONSE_LOCK.acquire(args.py());
                Ok(())
            },
        )
        .expect("create reentrant probe");

        let locals = pyo3::types::PyDict::new(py);
        locals
            .set_item("probe_lock", reentrant_probe)
            .expect("set probe_lock");
        py.run(
            c"
compact_hdr = b'\\x04x-id\\x01\\x001'
list_batch = [
    (11, 200, b'bytes-body'),
    (12, 201, bytearray(b'ba-body'), compact_hdr),
    (13, 202, memoryview(b'mv-body'), memoryview(compact_hdr)),
]
def gen_batch():
    probe_lock()
    yield (21, 200, b'gen-bytes', None)
    probe_lock()
    yield (22, 204, bytearray(b'gen-ba'), compact_hdr)
def failing_gen():
    yield (31, 200, b'never-sent')
    raise RuntimeError('mid-batch boom')
",
            Some(&locals),
            Some(&locals),
        )
        .expect("define python batches");

        let list_batch = locals.get_item("list_batch").unwrap().unwrap();
        submit_batch_raw_shm(py, &transport, &list_batch).expect("submit list batch");

        let gen_fn = locals.get_item("gen_batch").unwrap().unwrap();
        let gen_iter = gen_fn.call0().expect("create generator");
        submit_batch_raw_shm(py, &transport, &gen_iter)
            .expect("submit generator batch without deadlock");

        let mut received = Vec::new();
        while let Some(resp) = pair
            .response_rings
            .try_recv_response()
            .expect("drain responses")
        {
            received.push(resp);
        }
        assert_eq!(received.len(), 5);
        assert_eq!(received[0].correlation_id, 11);
        assert_eq!(received[0].status, 200);
        assert!(received[0].headers_raw.is_empty());
        assert_eq!(received[0].body.as_ref(), b"bytes-body");

        assert_eq!(received[1].correlation_id, 12);
        assert_eq!(received[1].status, 201);
        assert_eq!(received[1].headers_raw.as_ref(), b"\x04x-id\x01\x001");
        assert_eq!(received[1].body.as_ref(), b"ba-body");

        assert_eq!(received[2].correlation_id, 13);
        assert_eq!(received[2].status, 202);
        assert_eq!(received[2].headers_raw.as_ref(), b"\x04x-id\x01\x001");
        assert_eq!(received[2].body.as_ref(), b"mv-body");

        assert_eq!(received[3].correlation_id, 21);
        assert_eq!(received[3].status, 200);
        assert!(received[3].headers_raw.is_empty());
        assert_eq!(received[3].body.as_ref(), b"gen-bytes");

        assert_eq!(received[4].correlation_id, 22);
        assert_eq!(received[4].status, 204);
        assert_eq!(received[4].headers_raw.as_ref(), b"\x04x-id\x01\x001");
        assert_eq!(received[4].body.as_ref(), b"gen-ba");

        let failing_fn = locals.get_item("failing_gen").unwrap().unwrap();
        let failing_iter = failing_fn.call0().expect("create failing generator");
        let err = submit_batch_raw_shm(py, &transport, &failing_iter)
            .expect_err("mid-batch generator error must propagate");
        assert!(err.is_instance_of::<PyRuntimeError>(py));
        assert!(err.to_string().contains("mid-batch boom"));
        assert!(
            pair.response_rings
                .try_recv_response()
                .expect("check zero partial frames")
                .is_none(),
            "mid-batch extraction failure must submit zero SHM frames"
        );
    });
}

#[test]
fn submit_batch_raw_shm_recovers_from_mid_batch_ring_full() {
    let mut config = RingPairConfig::default();
    config.response_tiers.small.slot_count = 2;

    let pair = Arc::new(RingPair::create(config).expect("create ring pair"));
    let transport = Transport::new_shared_memory(Arc::clone(&pair));
    let pair_reader = Arc::clone(&pair);

    pyo3::Python::attach(|py| {
        let reader = std::thread::spawn(move || {
            let mut drained = Vec::new();
            loop {
                while let Some(resp) = pair_reader
                    .response_rings
                    .try_recv_response()
                    .expect("drain response ring")
                {
                    drained.push((resp.correlation_id, resp.status, resp.body.to_vec()));
                }
                if drained.len() >= 4 {
                    break;
                }
                if pair_reader.prepare_response_sleep() {
                    assert!(
                        pair_reader
                            .response_notifier
                            .wait(5_000)
                            .expect("wait response notifier"),
                        "expected response notification"
                    );
                    pair_reader.cancel_response_sleep();
                    pair_reader
                        .response_notifier
                        .clear()
                        .expect("clear notifier");
                } else {
                    pair_reader.cancel_response_sleep();
                }
            }
            drained
        });

        let locals = pyo3::types::PyDict::new(py);
        py.run(
            c"
batch = (
    (1, 200, b'one'),
    (2, 201, bytearray(b'two')),
    (3, 202, memoryview(b'three')),
    (4, 203, b'four'),
)
",
            None,
            Some(&locals),
        )
        .expect("create tuple batch");
        let batch = locals.get_item("batch").unwrap().unwrap();
        submit_batch_raw_shm(py, &transport, &batch)
            .expect("submit batch across ring-full boundary");

        let drained = py.detach(|| reader.join().expect("reader thread joined"));
        assert_eq!(
            drained,
            vec![
                (1, 200, b"one".to_vec()),
                (2, 201, b"two".to_vec()),
                (3, 202, b"three".to_vec()),
                (4, 203, b"four".to_vec()),
            ]
        );
    });
}

#[test]
fn submit_batch_raw_inprocess_delivers_mixed_containers_buffers_headers_and_handles_errors() {
    let guard = lock_test_bridge();
    let bridge = guard.bridge;
    let delivered: Arc<Mutex<Vec<BridgeResponse>>> = Arc::new(Mutex::new(Vec::new()));
    let batch_sink = Arc::clone(&delivered);
    bridge.set_batch_response_sink(Arc::new(move |resps| {
        batch_sink.lock().unwrap().extend(resps);
    }));
    let single_sink = Arc::clone(&delivered);
    bridge.set_response_sink(Arc::new(move |resp| {
        single_sink.lock().unwrap().push(resp);
    }));

    pyo3::Python::attach(|py| {
        let empty_list = PyList::empty(py);
        submit_batch_raw(py, empty_list.as_any()).expect("empty list noop");
        let empty_tuple = PyTuple::empty(py);
        submit_batch_raw(py, empty_tuple.as_any()).expect("empty tuple noop");
        assert!(delivered.lock().unwrap().is_empty());

        let req = crate::request::Request::from_parts(
            py,
            "POST",
            "/batch",
            Some(PyBytes::new(py, b"anchored-batch-body").as_any()),
            Some(10),
            1,
            None,
            false,
            None,
            None,
            None,
            "1.1",
        )
        .expect("construct synthetic Request");

        let reentrant_submit = pyo3::types::PyCFunction::new_closure(
            py,
            None,
            None,
            |args: &Bound<'_, PyTuple>, _| -> PyResult<()> {
                let py = args.py();
                let body = PyBytes::new(py, b"reentrant-ok");
                let inner = (1199u64, 200u16, body).into_pyobject(py)?;
                let batch = PyTuple::new(py, [inner])?;
                submit_batch_raw(py, batch.as_any())
            },
        )
        .expect("create reentrant submit closure");

        let locals = pyo3::types::PyDict::new(py);
        locals.set_item("req", req).expect("set req");
        locals
            .set_item("reentrant_submit", reentrant_submit)
            .expect("set reentrant_submit");
        py.run(
            c"
compact_hdr = b'\\x0ccontent-type\\x0a\\x00text/plain'
items = [
    (1101, 200, b'bytes-payload'),
    (1102, 201, bytearray(b'bytearray-payload'), compact_hdr),
    (1103, 202, memoryview(b'memoryview-payload'), memoryview(compact_hdr)),
    (1104, 204, req.body_view, None),
]
items_tuple = tuple(items)
def empty_gen():
    yield from ()
def reentrant_gen():
    for idx, entry in enumerate(items):
        if idx == 1:
            reentrant_submit()
        yield entry
def failing_gen():
    yield (1201, 200, b'first-item', b'\\x04x-id\\x01\\x001')
    raise RuntimeError('simulated mid-batch failure')
large_item = [(1301, 200, b'L' * 70000, compact_hdr)]
recovery_item = [(1202, 200, b'recovery-item')]
bad_not_tuple = ['not-a-tuple']
bad_arity = [(1203, 200)]
",
            Some(&locals),
            Some(&locals),
        )
        .expect("define python test batches");

        let compact_hdr = b"\x0ccontent-type\x0a\x00text/plain";
        let expected_four = vec![
            (1101u64, 200u16, Vec::new(), b"bytes-payload".to_vec()),
            (
                1102,
                201,
                compact_hdr.to_vec(),
                b"bytearray-payload".to_vec(),
            ),
            (
                1103,
                202,
                compact_hdr.to_vec(),
                b"memoryview-payload".to_vec(),
            ),
            (1104, 204, Vec::new(), b"anchored-batch-body".to_vec()),
        ];

        let drain_tuples = || -> Vec<(u64, u16, Vec<u8>, Vec<u8>)> {
            delivered
                .lock()
                .unwrap()
                .drain(..)
                .map(|r| {
                    (
                        r.request_id,
                        r.status,
                        r.headers_raw.to_vec(),
                        r.body.to_vec(),
                    )
                })
                .collect()
        };

        // List container
        let items_list = locals.get_item("items").unwrap().unwrap();
        submit_batch_raw(py, &items_list).expect("submit list batch");
        assert_eq!(drain_tuples(), expected_four);

        // Tuple container
        let items_tuple = locals.get_item("items_tuple").unwrap().unwrap();
        submit_batch_raw(py, &items_tuple).expect("submit tuple batch");
        assert_eq!(drain_tuples(), expected_four);

        // Empty generator + re-entrant generator
        let empty_gen = locals
            .get_item("empty_gen")
            .unwrap()
            .unwrap()
            .call0()
            .unwrap();
        submit_batch_raw(py, &empty_gen).expect("submit empty generator");
        assert!(drain_tuples().is_empty());

        let reentrant_gen = locals
            .get_item("reentrant_gen")
            .unwrap()
            .unwrap()
            .call0()
            .unwrap();
        submit_batch_raw(py, &reentrant_gen).expect("submit reentrant generator");
        let mut expected_reentrant = vec![(1199u64, 200u16, Vec::new(), b"reentrant-ok".to_vec())];
        expected_reentrant.extend(expected_four.iter().cloned());
        assert_eq!(drain_tuples(), expected_reentrant);

        // Detached (> INLINE_SUBMIT_THRESHOLD) batch path
        let large_item = locals.get_item("large_item").unwrap().unwrap();
        submit_batch_raw(py, &large_item).expect("submit large detached batch");
        let drained_large = drain_tuples();
        assert_eq!(drained_large.len(), 1);
        assert_eq!(drained_large[0].0, 1301);
        assert_eq!(drained_large[0].1, 200);
        assert_eq!(drained_large[0].2, compact_hdr);
        assert_eq!(drained_large[0].3.len(), 70_000);
        assert!(drained_large[0].3.iter().all(|&b| b == b'L'));

        // Mid-iteration failure must propagate cleanly and deliver zero partial responses
        let failing_gen = locals
            .get_item("failing_gen")
            .unwrap()
            .unwrap()
            .call0()
            .unwrap();
        let err = submit_batch_raw(py, &failing_gen).expect_err("mid-batch error must fail");
        assert!(err.is_instance_of::<PyRuntimeError>(py));
        assert!(err.to_string().contains("simulated mid-batch failure"));
        assert!(
            drain_tuples().is_empty(),
            "mid-iteration failure must not deliver partial responses"
        );

        // Invalid element types and arities fail cleanly with zero deliveries
        let bad_not_tuple = locals.get_item("bad_not_tuple").unwrap().unwrap();
        let type_err =
            submit_batch_raw(py, &bad_not_tuple).expect_err("non-tuple item must raise TypeError");
        assert!(type_err.is_instance_of::<PyTypeError>(py));
        assert!(
            type_err
                .to_string()
                .contains("submit_batch_raw items must be Response instances or 3/4-tuples")
        );
        let bad_arity = locals.get_item("bad_arity").unwrap().unwrap();
        let val_err =
            submit_batch_raw(py, &bad_arity).expect_err("2-tuple item must raise ValueError");
        assert!(val_err.is_instance_of::<PyValueError>(py));
        assert!(drain_tuples().is_empty());

        // Subsequent batch recovers cleanly after errors
        let recovery_item = locals.get_item("recovery_item").unwrap().unwrap();
        submit_batch_raw(py, &recovery_item).expect("recovery batch succeeds");
        assert_eq!(
            drain_tuples(),
            vec![(1202, 200, Vec::new(), b"recovery-item".to_vec())]
        );
    });
}

#[test]
fn submit_batch_raw_accepts_response_zero_copy_and_mixed_tuples_on_bridge() {
    let guard = lock_test_bridge();
    let bridge = guard.bridge;
    let delivered: Arc<Mutex<Vec<BridgeResponse>>> = Arc::new(Mutex::new(Vec::new()));
    let sink_buf = Arc::clone(&delivered);
    bridge.set_batch_response_sink(Arc::new(move |resps| {
        sink_buf.lock().unwrap().extend(resps);
    }));

    pyo3::Python::attach(|py| {
        let body_bytes = Bytes::from(b"zero-copy-response-body".to_vec());
        let body_ptr = body_bytes.as_ptr();
        let py_resp = Py::new(
            py,
            Response {
                status: 200,
                body: body_bytes,
                headers: vec![(b"x-a".to_vec(), b"1".to_vec())],
                request_id: 1,
                arrow_shm_handoff: None,
            },
        )
        .expect("create Response");

        let locals = pyo3::types::PyDict::new(py);
        locals.set_item("resp", py_resp).expect("set resp");
        py.run(
            c"
ba = bytearray(b'mutable-body')
mv = memoryview(bytearray(b'writable-mv'))
mixed_batch = [
    resp,
    (2, 201, b'ok'),
    (3, 202, ba),
    (4, 203, mv),
]
",
            Some(&locals),
            Some(&locals),
        )
        .expect("build mixed batch");

        let mixed_batch = locals.get_item("mixed_batch").unwrap().unwrap();
        submit_batch_raw(py, &mixed_batch).expect("submit mixed batch");

        py.run(
            c"
ba[:] = b'XXXXXXXXXXXX'
mv[:] = b'YYYYYYYYYYY'
",
            Some(&locals),
            Some(&locals),
        )
        .expect("mutate writable buffers after submit");

        let batch = delivered.lock().unwrap();
        assert_eq!(batch.len(), 4);
        assert_eq!(batch[0].request_id, 1);
        assert_eq!(batch[0].status, 200);
        assert_eq!(batch[0].body.as_ptr(), body_ptr);
        assert_eq!(
            batch[0].headers_raw.as_ref(),
            encode_headers_compact(&[(b"x-a".to_vec(), b"1".to_vec())]).as_slice()
        );
        assert_eq!(batch[1].request_id, 2);
        assert_eq!(batch[1].status, 201);
        assert!(batch[1].headers_raw.is_empty());
        assert_eq!(batch[1].body.as_ref(), b"ok");
        assert_eq!(batch[2].request_id, 3);
        assert_eq!(batch[2].body.as_ref(), b"mutable-body");
        assert_eq!(batch[3].request_id, 4);
        assert_eq!(batch[3].body.as_ref(), b"writable-mv");
    });
}

#[test]
fn submit_batch_raw_shm_accepts_response_and_mixed_tuples() {
    let pair = Arc::new(RingPair::create(RingPairConfig::default()).expect("create ring pair"));
    let transport = Transport::new_shared_memory(Arc::clone(&pair));

    pyo3::Python::attach(|py| {
        let py_resp = Py::new(
            py,
            Response {
                status: 200,
                body: Bytes::from_static(b"shm-resp-body"),
                headers: vec![(b"x-a".to_vec(), b"1".to_vec())],
                request_id: 1,
                arrow_shm_handoff: None,
            },
        )
        .expect("create Response");
        let empty_resp = Py::new(
            py,
            Response {
                status: 204,
                body: Bytes::new(),
                headers: Vec::new(),
                request_id: 2,
                arrow_shm_handoff: None,
            },
        )
        .expect("create empty Response");

        let locals = pyo3::types::PyDict::new(py);
        locals.set_item("resp", py_resp).expect("set resp");
        locals
            .set_item("empty_resp", empty_resp)
            .expect("set empty_resp");
        py.run(
            c"mixed = [resp, empty_resp, (3, 201, b'tuple-ok')]",
            Some(&locals),
            Some(&locals),
        )
        .expect("create mixed shm batch");

        let mixed = locals.get_item("mixed").unwrap().unwrap();
        submit_batch_raw_shm(py, &transport, &mixed).expect("submit mixed shm batch");

        let mut received = Vec::new();
        while let Some(resp) = pair
            .response_rings
            .try_recv_response()
            .expect("drain shm responses")
        {
            received.push(resp);
        }
        assert_eq!(received.len(), 3);
        assert_eq!(received[0].correlation_id, 1);
        assert_eq!(received[0].status, 200);
        assert_eq!(
            received[0].headers_raw.as_ref(),
            encode_headers_compact(&[(b"x-a".to_vec(), b"1".to_vec())]).as_slice()
        );
        assert_eq!(received[0].body.as_ref(), b"shm-resp-body");

        assert_eq!(received[1].correlation_id, 2);
        assert_eq!(received[1].status, 204);
        assert!(received[1].headers_raw.is_empty());
        assert!(received[1].body.is_empty());

        assert_eq!(received[2].correlation_id, 3);
        assert_eq!(received[2].status, 201);
        assert!(received[2].headers_raw.is_empty());
        assert_eq!(received[2].body.as_ref(), b"tuple-ok");
    });
}

#[test]
fn transport_mode_cache_respects_pinned_modes_and_env_when_unset() {
    let _guard = lock_test_bridge();
    let prev = set_transport_mode_for_test(TRANSPORT_MODE_UNSET);
    assert!(!transport_mode_is_shm());

    set_transport_mode_for_test(TRANSPORT_MODE_INPROCESS);
    assert!(!transport_mode_is_shm());

    set_transport_mode_for_test(TRANSPORT_MODE_SHM);
    assert!(transport_mode_is_shm());

    set_transport_mode_for_test(prev);
}

#[test]
fn request_batch_has_reserved_reflects_snapshot_handler_ids() {
    use vertebra_core::router::DISCOVERY_HANDLER_ID;
    use vertebra_core::transport::{BatchSnapshot, TransportNode};

    let user_node = TransportNode {
        handler_id: 42,
        correlation_id: 1,
        ..TransportNode::default()
    };
    let user_batch = RequestBatch::new(Arc::new(BatchSnapshot::new(Vec::new(), vec![user_node])));
    assert!(!user_batch.has_reserved());

    let reserved_node = TransportNode {
        handler_id: DISCOVERY_HANDLER_ID,
        correlation_id: 2,
        ..TransportNode::default()
    };
    let mixed_batch = RequestBatch::new(Arc::new(BatchSnapshot::new(
        Vec::new(),
        vec![user_node, reserved_node],
    )));
    assert!(mixed_batch.has_reserved());
}

#[test]
fn unclaimed_thread_sleep_helpers_are_safe_noops() {
    let _guard = lock_test_bridge();
    std::thread::spawn(|| {
        assert!(!prepare_request_sleep());
        cancel_request_sleep();
        clear_request_notification().expect("clear on unclaimed thread");
    })
    .join()
    .unwrap();
}

#[cfg(unix)]
#[test]
fn tls_notify_fd_is_stable_per_thread_and_releases_on_exit() {
    use std::sync::Barrier;

    let _guard = lock_test_bridge();
    let claimed = Arc::new(Barrier::new(2));
    let release = Arc::new(Barrier::new(2));
    let claimed_a = Arc::clone(&claimed);
    let release_a = Arc::clone(&release);

    let thread_a = std::thread::spawn(move || {
        let fd1 = get_request_notify_fd();
        let fd2 = get_request_notify_fd();
        assert!(fd1 >= 0);
        assert_eq!(fd1, fd2);
        claimed_a.wait();
        release_a.wait();
        fd1
    });

    claimed.wait();
    let thread_b = std::thread::spawn(|| {
        assert_eq!(get_request_notify_fd(), -1);
        assert!(!prepare_request_sleep());
        cancel_request_sleep();
        clear_request_notification().expect("clear when exhausted");
    });
    thread_b.join().unwrap();
    release.wait();
    let fd_a = thread_a.join().unwrap();

    let fd_c = std::thread::spawn(move || {
        let fd = get_request_notify_fd();
        assert_eq!(fd, fd_a);
        fd
    })
    .join()
    .unwrap();
    assert_eq!(fd_c, fd_a);
}
