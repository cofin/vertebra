//! Integration tests for fixed-memory `ArrowSlabRing`, `/dev/shm` headroom spill fallback,
//! oversized batch multi-slot framing, cancellation/error handling, and cross-process
//! `SCM_RIGHTS` Arrow `RecordBatch` streaming.

use std::sync::{Arc, mpsc};
use std::time::{Duration, Instant};

use arrow_array::{BinaryArray, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
#[cfg(unix)]
use vertebra_core::shm::ShmBackingKind;
use vertebra_core::shm::ShmRegion;
use vertebra_db::arrow_shm::{
    ARROW_SLAB_MAGIC, ArrowSlabConsumer, ArrowSlabRing, ArrowSlabRingConfig,
};
use vertebra_db::cancel::TransportError;

fn binary_payload_schema() -> SchemaRef {
    Arc::new(Schema::new(vec![
        Field::new("seq", DataType::Int64, false),
        Field::new("payload", DataType::Binary, false),
    ]))
}

fn make_sized_batch(
    schema: &SchemaRef,
    seq_start: i64,
    rows: usize,
    bytes_per_row: usize,
) -> RecordBatch {
    let seqs: Vec<i64> = (0..rows).map(|i| seq_start + i as i64).collect();
    let payloads: Vec<Vec<u8>> = (0..rows)
        .map(|i| {
            let tag = ((seq_start as usize + i) % 251) as u8;
            vec![tag; bytes_per_row]
        })
        .collect();
    let payload_refs: Vec<&[u8]> = payloads.iter().map(Vec::as_slice).collect();
    RecordBatch::try_new(
        Arc::clone(schema),
        vec![
            Arc::new(Int64Array::from(seqs)),
            Arc::new(BinaryArray::from_vec(payload_refs)),
        ],
    )
    .expect("construct sized RecordBatch")
}

#[test]
fn bounded_256_mib_stream_stays_fixed_memory_with_exact_checksum() {
    let schema = binary_payload_schema();
    let config = ArrowSlabRingConfig {
        slot_count: 8,
        slot_capacity: 1024 * 1024,
        headroom_margin: 8 * 1024 * 1024,
    };
    let (mut producer, mut consumer) = ArrowSlabRing::create(config).expect("create slab ring");
    let initial_size = producer.region_size();
    assert!(
        initial_size <= 10 * 1024 * 1024,
        "fixed 8 MiB ring exceeded 10 MiB ceiling: {initial_size}"
    );
    assert_eq!(consumer.region_size(), initial_size);

    // 256 batches x ~1 MiB (32 rows x 32 KiB) = 256 MiB streamed through a fixed 8 MiB ring.
    const BATCHES: usize = 256;
    const ROWS_PER_BATCH: usize = 32;
    const BYTES_PER_ROW: usize = 32 * 1024;

    let prod_schema = Arc::clone(&schema);
    let prod_handle = std::thread::spawn(move || {
        producer.write_schema(&prod_schema).expect("write_schema");
        let mut expected_checksum: u64 = 0;
        for b in 0..BATCHES {
            let seq_start = (b * ROWS_PER_BATCH) as i64;
            let batch = make_sized_batch(&prod_schema, seq_start, ROWS_PER_BATCH, BYTES_PER_ROW);
            for r in 0..ROWS_PER_BATCH {
                let seq = seq_start + r as i64;
                let tag = ((seq as usize) % 251) as u64;
                expected_checksum = expected_checksum.wrapping_add((seq as u64) ^ (tag << 8));
            }
            producer.write_batch(&batch).expect("write_batch");
        }
        let final_size = producer.region_size();
        producer.finish().expect("finish");
        (final_size, expected_checksum)
    });

    let got_schema = consumer.schema().expect("consumer schema");
    assert_eq!(got_schema, schema);

    let mut total_rows = 0usize;
    let mut total_batches = 0usize;
    let mut observed_checksum: u64 = 0;
    while let Some(batch) = consumer.next_batch().expect("next_batch") {
        let seq_col = batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("seq col");
        let bin_col = batch
            .column(1)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .expect("payload col");
        for r in 0..batch.num_rows() {
            let seq = seq_col.value(r);
            let bytes = bin_col.value(r);
            assert_eq!(bytes.len(), BYTES_PER_ROW);
            let tag = bytes[0] as u64;
            assert_eq!(bytes[BYTES_PER_ROW - 1] as u64, tag);
            observed_checksum = observed_checksum.wrapping_add((seq as u64) ^ (tag << 8));
        }
        total_rows += batch.num_rows();
        total_batches += 1;
    }

    let (final_size, expected_checksum) = prod_handle.join().expect("producer join");
    assert_eq!(final_size, initial_size, "slab ring must never resize");
    assert_eq!(total_batches, BATCHES);
    assert_eq!(total_rows, BATCHES * ROWS_PER_BATCH);
    assert_eq!(observed_checksum, expected_checksum);
}

#[test]
fn constrained_headroom_spills_to_unlinked_file_and_streams_256_mib() {
    let schema = binary_payload_schema();
    let config = ArrowSlabRingConfig {
        slot_count: 8,
        slot_capacity: 1024 * 1024,
        headroom_margin: 8 * 1024 * 1024,
    };
    let (mut producer, mut consumer) =
        ArrowSlabRing::create_with_headroom(config, false).expect("create spill slab ring");

    #[cfg(unix)]
    {
        use std::os::fd::{BorrowedFd, IntoRawFd};
        use std::os::unix::fs::MetadataExt;

        assert_eq!(producer.backing_kind(), ShmBackingKind::SpillFile);
        // Verify FD is already unlinked (`nlink() == 0` via `fstat`, `unlink_name == None`) and
        // remains valid and transferable via dup + ShmRegion::from_fd.
        let fd = producer
            .region_handle()
            .expect("spill producer retains transferable FD");
        // SAFETY: `fd` is a valid open descriptor owned by `producer` for this call.
        let dup_owned = unsafe { BorrowedFd::borrow_raw(fd) }
            .try_clone_to_owned()
            .expect("dup spill fd");
        let dup_file = std::fs::File::from(dup_owned);
        let meta = dup_file.metadata().expect("fstat spill fd");
        assert_eq!(
            meta.nlink(),
            0,
            "spill file must be unlinked immediately while ring is open"
        );
        assert!(
            !producer.region().unlink_now(),
            "spill region must have unlink_name disarmed after immediate unlink"
        );
        let dup_fd = dup_file.into_raw_fd();
        let mapped = ShmRegion::from_fd(dup_fd, producer.region_size()).expect("map dup spill fd");
        assert_eq!(mapped.len(), producer.region_size());
        drop(mapped);
    }

    const BATCHES: usize = 256;
    const ROWS_PER_BATCH: usize = 32;
    const BYTES_PER_ROW: usize = 32 * 1024;

    let prod_schema = Arc::clone(&schema);
    let prod_handle = std::thread::spawn(move || {
        producer.write_schema(&prod_schema).expect("write_schema");
        for b in 0..BATCHES {
            let batch = make_sized_batch(
                &prod_schema,
                (b * ROWS_PER_BATCH) as i64,
                ROWS_PER_BATCH,
                BYTES_PER_ROW,
            );
            producer.write_batch(&batch).expect("write_batch");
        }
        producer.finish().expect("finish");
    });

    let mut total_rows = 0usize;
    while let Some(batch) = consumer.next_batch().expect("next_batch") {
        total_rows += batch.num_rows();
    }
    prod_handle.join().expect("producer join");
    assert_eq!(total_rows, BATCHES * ROWS_PER_BATCH);
}

#[test]
fn oversized_single_batch_spans_multiple_slots_with_exact_equality() {
    let schema = binary_payload_schema();
    let config = ArrowSlabRingConfig {
        slot_count: 4,
        slot_capacity: 512 * 1024,
        headroom_margin: 4 * 1024 * 1024,
    };
    let (mut producer, mut consumer) = ArrowSlabRing::create(config).expect("create ring");
    let initial_size = producer.region_size();

    // 3 MiB single RecordBatch (96 rows x 32 KiB) over a 4 x 512 KiB = 2 MiB ring.
    let big_batch = make_sized_batch(&schema, 10_000, 96, 32 * 1024);
    let expected = big_batch.clone();
    let prod_schema = Arc::clone(&schema);
    let prod = std::thread::spawn(move || {
        producer.write_schema(&prod_schema).expect("write_schema");
        producer.write_batch(&big_batch).expect("write big batch");
        assert_eq!(producer.region_size(), initial_size);
        producer.finish().expect("finish");
    });

    assert_eq!(consumer.schema().expect("schema"), schema);
    let received = consumer
        .next_batch()
        .expect("next_batch")
        .expect("big batch present");
    assert_eq!(
        received, expected,
        "oversized RecordBatch must decode identically"
    );
    assert!(consumer.next_batch().expect("eos").is_none());
    prod.join().expect("producer join");
}

#[tokio::test]
async fn cancellation_error_propagation_corruption_and_async_stream_source() {
    let schema = binary_payload_schema();
    let config = ArrowSlabRingConfig {
        slot_count: 2,
        slot_capacity: 4096,
        headroom_margin: 1024 * 1024,
    };

    // 1. Cancel via async CancelHandle unblocks a full-ring producer promptly and yields
    // TransportError::Cancelled on the consumer side.
    {
        use vertebra_db::arrow_stream::{ArrowStreamSource, ArrowStreamSourceExt};

        let (mut producer, mut consumer) = ArrowSlabRing::create(config).expect("create");
        let (full_tx, full_rx) = mpsc::channel();
        let s = Arc::clone(&schema);
        let prod = std::thread::spawn(move || {
            producer.write_schema(&s).expect("schema");
            let small = make_sized_batch(&s, 0, 1, 64);
            // Slot 0 = schema, slot 1 = batch 0 (ring is now saturated).
            producer.write_batch(&small).expect("fill ring");
            full_tx.send(()).expect("signal ring full");
            let res = producer.write_batch(&small);
            (res.is_err(), producer.is_cancelled())
        });
        full_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("producer filled ring");
        let start = Instant::now();
        let cancel = consumer.cancel_handle().expect("cancel handle");
        cancel.cancel().await.expect("cancel handle await");
        assert!(consumer.is_cancelled());
        let (errored, saw_cancel) = prod.join().expect("producer join");
        assert!(errored, "producer must abort on cancel");
        assert!(saw_cancel, "producer must observe is_cancelled()");
        assert!(
            start.elapsed() < Duration::from_secs(2),
            "cancel took too long to wake producer"
        );
        let next = ArrowStreamSourceExt::next_batch(&mut consumer)
            .await
            .expect("cancelled stream yields error item");
        assert!(
            matches!(next, Err(TransportError::Cancelled)),
            "expected TransportError::Cancelled, got {next:?}"
        );
    }

    // 2. Dropping ArrowSlabConsumer early on a full ring without calling .cancel() transitions
    // the ring to CANCELLED and unblocks a waiting producer promptly.
    {
        let (mut producer, consumer) = ArrowSlabRing::create(config).expect("create");
        let (full_tx, full_rx) = mpsc::channel();
        let s = Arc::clone(&schema);
        let prod = std::thread::spawn(move || {
            producer.write_schema(&s).expect("schema");
            let small = make_sized_batch(&s, 0, 1, 64);
            producer.write_batch(&small).expect("fill ring");
            full_tx.send(()).expect("signal ring full");
            let res = producer.write_batch(&small);
            (res.is_err(), producer.is_cancelled())
        });
        full_rx
            .recv_timeout(Duration::from_secs(2))
            .expect("producer filled ring");
        let start = Instant::now();
        drop(consumer);
        let (errored, saw_cancel) = prod.join().expect("producer join");
        assert!(errored, "producer must abort when consumer drops early");
        assert!(
            saw_cancel,
            "dropping consumer early must mark ring cancelled"
        );
        assert!(
            start.elapsed() < Duration::from_secs(2),
            "early consumer drop took too long to wake producer"
        );
    }

    // 3. Producer fail("boom") propagates both with free slots and on a saturated full ring.
    {
        let (mut producer, mut consumer) = ArrowSlabRing::create(config).expect("create");
        producer.write_schema(&schema).expect("schema");
        producer.fail("boom");
        let _ = consumer.schema().expect("schema");
        let err = consumer
            .next_batch()
            .expect_err("consumer must surface producer error");
        assert!(
            err.contains("boom"),
            "expected 'boom' error message, got: {err}"
        );
    }
    {
        let (mut producer, mut consumer) = ArrowSlabRing::create(config).expect("create");
        producer.write_schema(&schema).expect("schema");
        let small = make_sized_batch(&schema, 7, 2, 32);
        // Saturate both slots (schema + batch 0), then fail() must not block and must propagate.
        producer.write_batch(&small).expect("fill ring");
        producer.fail("boom");

        assert_eq!(consumer.schema().expect("schema"), schema);
        let batch = consumer
            .next_batch()
            .expect("batch before error")
            .expect("buffered batch present");
        assert_eq!(batch.num_rows(), 2);
        let err = consumer
            .next_batch()
            .expect_err("saturated ring fail() must surface inline error");
        assert!(
            err.contains("boom"),
            "expected 'boom' from saturated ring inline error, got: {err}"
        );
    }

    // 4. Producer fail("syntax error") BEFORE write_schema() must surface via both
    // RecordBatchReader and ArrowStreamSource instead of turning into silent clean EOS.
    {
        use arrow_array::RecordBatchReader;

        let (producer, mut consumer) = ArrowSlabRing::create(config).expect("create");
        producer.fail("syntax error");
        assert!(RecordBatchReader::schema(&consumer).fields().is_empty());
        let first = consumer
            .next()
            .expect("RecordBatchReader::next must surface pre-schema error");
        let err = first.expect_err("expected Err from RecordBatchReader");
        assert!(
            err.to_string().contains("syntax error"),
            "expected 'syntax error', got: {err}"
        );
        assert!(consumer.next().is_none());
    }
    {
        use vertebra_db::arrow_stream::{ArrowStreamSource, ArrowStreamSourceExt};

        let (producer, mut consumer) = ArrowSlabRing::create(config).expect("create");
        producer.fail("syntax error");
        assert!(ArrowStreamSource::schema(&consumer).fields().is_empty());
        let first = ArrowStreamSourceExt::next_batch(&mut consumer)
            .await
            .expect("ArrowStreamSource must surface pre-schema error");
        match first {
            Err(TransportError::Io(io_err)) => {
                assert!(
                    io_err.to_string().contains("syntax error"),
                    "expected 'syntax error', got: {io_err}"
                );
            }
            other => panic!("expected TransportError::Io('syntax error'), got {other:?}"),
        }
        assert!(
            ArrowStreamSourceExt::next_batch(&mut consumer)
                .await
                .is_none()
        );
    }
    {
        use vertebra_db::arrow_stream::ArrowStreamSourceExt;

        let (producer, mut consumer) = ArrowSlabRing::create(config).expect("create");
        producer.fail("syntax error");
        let schema_err = consumer
            .schema_async()
            .await
            .expect_err("schema_async must surface pre-schema error");
        assert!(schema_err.contains("syntax error"));
        let next_err = ArrowStreamSourceExt::next_batch(&mut consumer)
            .await
            .expect("next_batch must still surface stashed pre-schema error")
            .expect_err("expected Err");
        assert!(next_err.to_string().contains("syntax error"));
    }

    // 5. Invalid config & corrupted header/version/slot/reassembly fail closed.
    assert!(
        ArrowSlabRing::create(ArrowSlabRingConfig {
            slot_count: 3,
            slot_capacity: 4096,
            headroom_margin: 0,
        })
        .is_err()
    );
    assert!(
        ArrowSlabRing::create(ArrowSlabRingConfig {
            slot_count: 2,
            slot_capacity: 1024,
            headroom_margin: 0,
        })
        .is_err()
    );
    {
        let bad_region = Arc::new(ShmRegion::create_in_process(4096).expect("in-process"));
        assert!(ArrowSlabConsumer::attach(bad_region).is_err());
    }
    {
        let mut bad_ver = ShmRegion::create_in_process(4096).expect("in-process");
        // SAFETY: `bad_ver` is exclusively owned in this test before wrapping in `Arc`.
        unsafe {
            let slice = bad_ver.as_mut_slice();
            slice[0..8].copy_from_slice(&ARROW_SLAB_MAGIC);
            slice[8..12].copy_from_slice(&99u32.to_le_bytes());
        }
        let err = ArrowSlabConsumer::attach(Arc::new(bad_ver))
            .err()
            .expect("unsupported version must be rejected");
        assert!(
            err.contains("version") && err.contains("99"),
            "unexpected version error: {err}"
        );
    }
    {
        let (mut producer, mut consumer) = ArrowSlabRing::create(config).expect("create");
        producer.write_schema(&schema).expect("schema");
        let _ = consumer.schema().expect("schema");
        // Corrupt slot 1's payload_len above slot_capacity before consumer reads it.
        let small = make_sized_batch(&schema, 1, 1, 64);
        producer.write_batch(&small).expect("write batch");
        let region = Arc::clone(producer.region());
        // Read slots_offset and slot_stride from header to locate slot 1.
        // SAFETY: `region` holds a validated `ArrowSlabRingHeader` initialized by `create`.
        unsafe {
            let base = region.as_ptr();
            let slot_stride = u64::from_le_bytes(*(base.add(24).cast::<[u8; 8]>())) as usize;
            let slots_offset = u64::from_le_bytes(*(base.add(32).cast::<[u8; 8]>())) as usize;
            let slot1_payload_len_ptr = base.add(slots_offset + slot_stride).cast::<u32>();
            core::ptr::write(slot1_payload_len_ptr, u32::MAX);
        }
        let err = consumer
            .next_batch()
            .expect_err("corrupted payload_len must fail");
        assert!(err.contains("payload_len"), "unexpected error: {err}");
        producer.finish().expect("finish");
    }
    // Unexpected FRAME_END without preceding FRAME_PART fails closed.
    {
        let (mut producer, mut consumer) = ArrowSlabRing::create(config).expect("create");
        producer.write_schema(&schema).expect("schema");
        let _ = consumer.schema().expect("schema");
        let small = make_sized_batch(&schema, 1, 1, 64);
        producer.write_batch(&small).expect("write batch");
        let region = Arc::clone(producer.region());
        // SAFETY: `region` holds a validated `ArrowSlabRingHeader`; slot 1 kind is at offset +4.
        unsafe {
            let base = region.as_ptr();
            let slot_stride = u64::from_le_bytes(*(base.add(24).cast::<[u8; 8]>())) as usize;
            let slots_offset = u64::from_le_bytes(*(base.add(32).cast::<[u8; 8]>())) as usize;
            let slot1_kind_ptr = base.add(slots_offset + slot_stride + 4).cast::<u32>();
            core::ptr::write(slot1_kind_ptr, 4); // SLAB_KIND_FRAME_END
        }
        let err = consumer
            .next_batch()
            .expect_err("orphan FRAME_END must fail closed");
        assert!(err.contains("FRAME_END"), "unexpected error: {err}");
        producer.finish().expect("finish");
    }
    // Non-continuation slot kind arriving mid-reassembly fails closed.
    {
        let (mut producer, mut consumer) = ArrowSlabRing::create(ArrowSlabRingConfig {
            slot_count: 4,
            slot_capacity: 4096,
            headroom_margin: 1024 * 1024,
        })
        .expect("create");
        producer.write_schema(&schema).expect("schema");
        let _ = consumer.schema().expect("schema");
        let small = make_sized_batch(&schema, 1, 1, 64);
        producer.write_batch(&small).expect("slot 1");
        producer.write_batch(&small).expect("slot 2");
        let region = Arc::clone(producer.region());
        // Mark slot 1 as SLAB_KIND_FRAME_PART (3), leaving slot 2 as SLAB_KIND_RECORD_BATCH (1).
        // SAFETY: `region` holds a validated `ArrowSlabRingHeader`; slot 1 kind is at offset +4.
        unsafe {
            let base = region.as_ptr();
            let slot_stride = u64::from_le_bytes(*(base.add(24).cast::<[u8; 8]>())) as usize;
            let slots_offset = u64::from_le_bytes(*(base.add(32).cast::<[u8; 8]>())) as usize;
            let slot1_kind_ptr = base.add(slots_offset + slot_stride + 4).cast::<u32>();
            core::ptr::write(slot1_kind_ptr, 3); // SLAB_KIND_FRAME_PART
        }
        let err = consumer
            .next_batch()
            .expect_err("interleaved non-continuation slot must fail closed");
        assert!(err.contains("mid-reassembly"), "unexpected error: {err}");
        producer.finish().expect("finish");
    }

    // 6. ArrowStreamSource async streaming + schema_async() + deterministic handoff.
    {
        use vertebra_db::arrow_stream::{ArrowStreamSource, ArrowStreamSourceExt};

        let (mut producer, mut consumer) = ArrowSlabRing::create(config).expect("create");
        let (b1_done_tx, b1_done_rx) = mpsc::channel();
        let s = Arc::clone(&schema);
        let b1 = make_sized_batch(&s, 100, 4, 32);
        let b2 = make_sized_batch(&s, 200, 5, 32);
        let b1_exp = b1.clone();
        let b2_exp = b2.clone();
        let prod = std::thread::spawn(move || {
            producer.write_schema(&s).expect("schema");
            producer.write_batch(&b1).expect("b1");
            b1_done_rx
                .recv_timeout(Duration::from_secs(2))
                .expect("wait for b1 consumed");
            producer.write_batch(&b2).expect("b2");
            producer.finish().expect("finish");
        });

        assert_eq!(consumer.schema_async().await.expect("schema_async"), schema);
        assert_eq!(ArrowStreamSource::schema(&consumer), schema);
        assert!(consumer.cancel_handle().is_some());
        let r1 = ArrowStreamSourceExt::next_batch(&mut consumer)
            .await
            .expect("first batch")
            .expect("ok");
        assert_eq!(r1, b1_exp);
        b1_done_tx.send(()).expect("release b2");
        let r2 = ArrowStreamSourceExt::next_batch(&mut consumer)
            .await
            .expect("second batch")
            .expect("ok");
        assert_eq!(r2, b2_exp);
        assert!(
            ArrowStreamSourceExt::next_batch(&mut consumer)
                .await
                .is_none()
        );
        prod.join().expect("prod join");
    }

    // 7. Synchronous RecordBatchReader trait check.
    {
        use arrow_array::RecordBatchReader;

        let (mut producer, consumer) = ArrowSlabRing::create(config).expect("create");
        let s = Arc::clone(&schema);
        let b1 = make_sized_batch(&s, 1, 2, 16);
        let prod = std::thread::spawn(move || {
            producer.write_schema(&s).expect("schema");
            producer.write_batch(&b1).expect("b1");
            producer.finish().expect("finish");
        });
        assert_eq!(RecordBatchReader::schema(&consumer), schema);
        let collected: Vec<RecordBatch> = consumer.map(|r| r.expect("batch")).collect();
        assert_eq!(collected.len(), 1);
        assert_eq!(collected[0].num_rows(), 2);
        prod.join().expect("prod join");
    }
}

#[cfg(unix)]
#[test]
fn cross_process_arrow_slab_ring_over_broker_attach_scm_rights() {
    use std::os::unix::fs::PermissionsExt;
    use std::path::PathBuf;
    use std::process::Command;
    use vertebra_core::broker_attach::{BrokerAttachClient, BrokerAttachServer};

    const CHILD_SOCK_ENV: &str = "VTB_SLAB_XPROC_SOCK";
    const CHILD_SECRET_ENV: &str = "VTB_SLAB_XPROC_SECRET";

    if let Ok(sock_str) = std::env::var(CHILD_SOCK_ENV) {
        let sock = PathBuf::from(sock_str);
        let secret = std::env::var(CHILD_SECRET_ENV)
            .expect("child secret")
            .into_bytes();
        let (owned_fd, region_size) =
            BrokerAttachClient::attach(&sock, &secret, Duration::from_secs(5))
                .expect("child broker attach");
        let raw_fd = BrokerAttachClient::into_raw_fd(owned_fd);
        let region = Arc::new(ShmRegion::from_fd(raw_fd, region_size).expect("child map slab fd"));
        let mut consumer = ArrowSlabConsumer::attach(region).expect("child attach ArrowSlabRing");

        let expected_schema = binary_payload_schema();
        assert_eq!(consumer.schema().expect("child schema"), expected_schema);

        let mut total_rows = 0usize;
        let mut batch_count = 0usize;
        let mut next_expected_seq = 0i64;
        while let Some(batch) = consumer.next_batch().expect("child next_batch") {
            let seqs = batch
                .column(0)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("seq col");
            let bins = batch
                .column(1)
                .as_any()
                .downcast_ref::<BinaryArray>()
                .expect("payload col");
            for r in 0..batch.num_rows() {
                assert_eq!(seqs.value(r), next_expected_seq);
                let expected_byte = ((next_expected_seq as usize) % 251) as u8;
                let data = bins.value(r);
                assert_eq!(data.len(), 1024);
                assert_eq!(data[0], expected_byte);
                assert_eq!(data[1023], expected_byte);
                next_expected_seq += 1;
            }
            total_rows += batch.num_rows();
            batch_count += 1;
        }
        assert_eq!(batch_count, 24);
        assert_eq!(total_rows, 24 * 16);
        return;
    }

    let dir = tempfile::tempdir().expect("tempdir");
    let sock_dir = dir.path().join("slab_xproc");
    std::fs::create_dir(&sock_dir).expect("mkdir");
    std::fs::set_permissions(&sock_dir, std::fs::Permissions::from_mode(0o700))
        .expect("chmod 0700");
    let sock_path = sock_dir.join("slab.sock");

    let config = ArrowSlabRingConfig {
        slot_count: 4,
        slot_capacity: 64 * 1024,
        headroom_margin: 4 * 1024 * 1024,
    };
    let mut producer = ArrowSlabRing::create_producer(config).expect("create producer");
    let slab_fd = producer
        .region_handle()
        .expect("slab producer must expose FD");
    let slab_size = producer.region_size();

    let secret = b"slab-xproc-secret-key-bytes-1234";
    let server = BrokerAttachServer::bind(&sock_path, secret, slab_fd, slab_size)
        .expect("bind broker attach");
    let handle = server.start_background().expect("start background attach");

    let exe = std::env::current_exe().expect("current_exe");
    let mut child = Command::new(&exe)
        .env(CHILD_SOCK_ENV, &sock_path)
        .env(CHILD_SECRET_ENV, std::str::from_utf8(secret).unwrap())
        .arg("--exact")
        .arg("arrow_slab_ring::cross_process_arrow_slab_ring_over_broker_attach_scm_rights")
        .arg("--nocapture")
        .spawn()
        .expect("spawn child");

    let region_for_cancel = Arc::clone(producer.region());
    let prod_handle = std::thread::spawn(move || -> Result<(), String> {
        let schema = binary_payload_schema();
        producer.write_schema(&schema)?;
        for b in 0..24 {
            let batch = make_sized_batch(&schema, (b * 16) as i64, 16, 1024);
            producer.write_batch(&batch)?;
        }
        producer.finish()
    });

    let deadline = Instant::now() + Duration::from_secs(10);
    let status = loop {
        if let Some(status) = child.try_wait().expect("try_wait child") {
            break status;
        }
        if Instant::now() >= deadline {
            let _ = child.kill();
            break child.wait().expect("wait killed child");
        }
        std::thread::sleep(Duration::from_millis(10));
    };

    if !status.success() {
        // Cancel the ring so the producer thread unblocks cleanly instead of hanging when the
        // child exited early (for example, sandbox EPERM on UDS connect).
        if let Ok(cancel_view) = ArrowSlabConsumer::attach(region_for_cancel) {
            cancel_view.cancel();
        }
    }
    let prod_res = prod_handle.join().expect("join producer thread");
    handle.stop();
    assert!(
        status.success(),
        "cross-process slab child failed: {status}"
    );
    prod_res.expect("producer stream failed");
}
