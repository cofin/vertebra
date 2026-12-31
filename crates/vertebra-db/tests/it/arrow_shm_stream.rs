//! Integration tests for `vertebra_db::arrow_shm` and `ShmArrowStreamWriter`.

use vertebra_db::arrow_shm::{
    ACTIVE_ARROW_SHM_REGIONS, ARROW_IPC_EOS_MARKER, ShmArrowFrameHeader, ShmArrowStreamWriter,
    is_shm_permission_error, open_shm_arrow_region, read_shm_arrow_frame,
    read_shm_arrow_frame_with, release_shm_arrow_frame, write_shm_arrow_region_unregistered,
};

#[test]
fn shm_arrow_stream_writer_grows_pads_and_appends_eos_marker() {
    let shm_name = format!("test-vtb-arrow-grow-{}", std::process::id());
    let _ = release_shm_arrow_frame(&shm_name);

    // 61-byte synthetic schema frame (intentionally not a multiple of 8 bytes).
    let schema_frame = vec![0xA5u8; 61];
    let mut writer =
        ShmArrowStreamWriter::create(&shm_name, 4096, &schema_frame).expect("create stream writer");

    // Append 12 frames of 8,701 bytes each (> 96 KiB total, non-8-byte-multiple frame sizes)
    // to force multiple ShmRegion expansions and verify 8-byte padding.
    let single_frame = vec![0x5Au8; 8701];
    for _ in 0..12 {
        writer
            .append_ipc_frame(&single_frame, 100)
            .expect("append frame");
    }

    assert_eq!(writer.row_count(), 1200);
    assert_eq!(writer.batch_count(), 12);

    let (norm_name, byte_len, region) = writer.finish().expect("finish stream writer");
    assert!(norm_name.starts_with('/'));
    assert!(ACTIVE_ARROW_SHM_REGIONS.contains_key(&norm_name));

    let expected_schema_padded = (schema_frame.len() + 7) & !7;
    let expected_frame_padded = (single_frame.len() + 7) & !7;
    let expected_byte_len =
        expected_schema_padded + (12 * expected_frame_padded) + ARROW_IPC_EOS_MARKER.len();
    assert_eq!(byte_len, expected_byte_len);
    assert_eq!(byte_len % 8, 0);

    let raw_slice = unsafe { region.as_slice() };
    let header = ShmArrowFrameHeader::from_slice(&raw_slice[0..16]).expect("valid header");
    assert_eq!(header.byte_len as usize, byte_len);

    let payload = &raw_slice[16..16 + byte_len];
    assert_eq!(&payload[..schema_frame.len()], &schema_frame[..]);
    assert_eq!(
        &payload[schema_frame.len()..expected_schema_padded],
        &[0u8; 3]
    );
    assert_eq!(&payload[byte_len - 8..], &ARROW_IPC_EOS_MARKER);

    // Verify `open_shm_arrow_region`, `read_shm_arrow_frame_with`, and `read_shm_arrow_frame`
    // while active in the registry.
    let (_, opened_len) = open_shm_arrow_region(&norm_name).expect("open_shm_arrow_region");
    assert_eq!(opened_len, byte_len);
    let visited_len = read_shm_arrow_frame_with(&norm_name, |slice| slice.len())
        .expect("read_shm_arrow_frame_with");
    assert_eq!(visited_len, byte_len);
    let copied = read_shm_arrow_frame(&norm_name).expect("read_shm_arrow_frame");
    assert_eq!(copied.len(), byte_len);

    // Verify `release_shm_arrow_frame` removes the registry entry while the returned `Arc<ShmRegion>`
    // remains alive and readable.
    assert!(release_shm_arrow_frame(&norm_name));
    assert!(!ACTIVE_ARROW_SHM_REGIONS.contains_key(&norm_name));
    let still_readable = unsafe { &region.as_slice()[16..16 + byte_len] };
    assert_eq!(&still_readable[byte_len - 8..], &ARROW_IPC_EOS_MARKER);
}

#[test]
fn shm_arrow_stream_writer_strips_intermediate_eos_markers_on_raw_chunks() {
    let shm_name = format!("test-vtb-arrow-chunks-{}", std::process::id());
    let _ = release_shm_arrow_frame(&shm_name);

    let mut schema_with_eos = vec![0x11u8; 32];
    schema_with_eos.extend_from_slice(&ARROW_IPC_EOS_MARKER);

    let mut writer = ShmArrowStreamWriter::create(&shm_name, 4096, &schema_with_eos)
        .expect("create writer with schema+eos");

    for _ in 0..3 {
        let mut chunk_with_eos = vec![0x22u8; 48];
        chunk_with_eos.extend_from_slice(&ARROW_IPC_EOS_MARKER);
        writer
            .append_raw_stream_chunk(&chunk_with_eos, 50)
            .expect("append raw chunk");
    }

    assert_eq!(writer.row_count(), 150);
    assert_eq!(writer.batch_count(), 3);

    let (norm_name, byte_len, _region) = writer.finish().expect("finish");
    // 32-byte schema + 3 * 48-byte chunks + single 8-byte trailing EOS = 184 bytes.
    assert_eq!(byte_len, 32 + (3 * 48) + 8);
    read_shm_arrow_frame_with(&norm_name, |payload| {
        assert_eq!(&payload[0..32], &[0x11u8; 32]);
        assert_eq!(&payload[32..176], &[0x22u8; 144]);
        assert_eq!(&payload[176..184], &ARROW_IPC_EOS_MARKER);
    })
    .expect("read_shm_arrow_frame_with");

    assert!(release_shm_arrow_frame(&norm_name));
}

#[test]
fn shm_arrow_writer_and_unregistered_region_fall_back_to_in_process_on_simulated_eperm() {
    if std::env::var_os("VERTEBRA_SHM_FORCE_EPERM").is_some() {
        let shm_name = format!("test-vtb-arrow-eperm-{}", std::process::id());
        let schema_frame = vec![0xA5u8; 40];
        let named = ShmArrowStreamWriter::create(&shm_name, 4096, &schema_frame).unwrap();
        assert!(is_shm_permission_error(&named.finish().unwrap_err()));
        let named_only_err = ShmArrowStreamWriter::create_named(&shm_name, 4096, &schema_frame)
            .err()
            .expect("create_named must fail before allocating anonymous fallback");
        assert!(is_shm_permission_error(&named_only_err));
        assert!(
            named_only_err.contains("simulated EPERM"),
            "expected original OS error, got: {named_only_err}"
        );
        let mut writer = ShmArrowStreamWriter::create(&shm_name, 4096, &schema_frame)
            .expect("create writer under simulated EPERM");
        let batch_frame = vec![0x5Au8; 6000];
        writer
            .append_ipc_frame(&batch_frame, 2500)
            .expect("append batch 1");
        writer
            .append_ipc_frame(&batch_frame, 2500)
            .expect("append batch 2 with resize");
        assert_eq!(writer.row_count(), 5000);
        let (norm_name, byte_len, region) = writer
            .finish_unregistered()
            .expect("finish unregistered under EPERM");
        assert!(!ACTIVE_ARROW_SHM_REGIONS.contains_key(&norm_name));
        #[cfg(unix)]
        assert!(region.handle().is_none());
        // SAFETY: `region` is exclusively owned by this test after `finish_unregistered`.
        let raw = unsafe { region.as_slice() };
        let hdr = ShmArrowFrameHeader::from_slice(&raw[..16]).expect("header");
        assert_eq!(hdr.byte_len as usize, byte_len);
        assert_eq!(
            &raw[16 + byte_len - ARROW_IPC_EOS_MARKER.len()..16 + byte_len],
            &ARROW_IPC_EOS_MARKER
        );
        #[cfg(any(unix, windows))]
        assert!(!region.unlink_now());

        let (unreg_name, unreg_len, unreg_region) =
            write_shm_arrow_region_unregistered(&shm_name, b"arrow-ipc-payload")
                .expect("write_shm_arrow_region_unregistered under EPERM");
        assert_eq!(unreg_name, norm_name);
        assert_eq!(unreg_len, b"arrow-ipc-payload".len());
        #[cfg(unix)]
        assert!(unreg_region.handle().is_none());
        // SAFETY: `unreg_region` is exclusively owned by this test.
        let unreg_raw = unsafe { unreg_region.as_slice() };
        assert_eq!(&unreg_raw[16..16 + unreg_len], b"arrow-ipc-payload");
        return;
    }

    assert!(is_shm_permission_error(
        "Operation not permitted (os error 1)"
    ));
    let exe = std::env::current_exe().expect("current test executable");
    let status = std::process::Command::new(exe)
        .arg("--exact")
        .arg("arrow_shm_stream::shm_arrow_writer_and_unregistered_region_fall_back_to_in_process_on_simulated_eperm")
        .arg("--nocapture")
        .env("VERTEBRA_SHM_FORCE_EPERM", "1")
        .status()
        .expect("spawn child test process");
    assert!(
        status.success(),
        "simulated EPERM child test failed: {status}"
    );
}

#[cfg(feature = "arrow-ffi")]
#[test]
fn write_batches_to_shm_ipc_handles_inline_threshold_and_eperm_in_process_fallback() {
    use std::sync::Arc;

    use arrow_array::{Int64Array, RecordBatch};
    use arrow_schema::{DataType, Field, Schema};
    use vertebra_db::arrow_shm::{ArrowIpcDelivery, write_batches_to_shm_ipc};

    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(
        Arc::clone(&schema),
        vec![Arc::new(Int64Array::from(vec![10, 20, 30]))],
    )
    .expect("record batch");

    if std::env::var_os("VERTEBRA_SHM_FORCE_EPERM").as_deref() == Some(std::ffi::OsStr::new("1")) {
        let shm_name = format!("test-vtb-batches-eperm-{}", std::process::id());
        let err = vertebra_db::arrow_shm::write_shm_arrow_frame(&shm_name, b"ipc")
            .expect_err("a name-only consumer cannot attach an anonymous mapping");
        assert!(is_shm_permission_error(&err));
        assert!(
            err.contains("simulated EPERM"),
            "expected original OS error, got: {err}"
        );
        assert!(!ACTIVE_ARROW_SHM_REGIONS.contains_key(&format!("/{shm_name}")));
        let batch_writer_err = match vertebra_db::arrow_shm::ShmArrowBatchWriter::create_named(
            &shm_name,
            64 * 1024,
            schema.as_ref(),
        ) {
            Ok(_) => panic!("ShmArrowBatchWriter::create_named must fail under simulated EPERM"),
            Err(err) => err,
        };
        assert!(is_shm_permission_error(&batch_writer_err));
        assert!(
            batch_writer_err.contains("simulated EPERM"),
            "expected original OS error, got: {batch_writer_err}"
        );
        let delivery = write_batches_to_shm_ipc(&shm_name, &schema, &[batch], 0)
            .expect("write_batches_to_shm_ipc under EPERM must use in-process ShmRegion");
        match delivery {
            ArrowIpcDelivery::Shm {
                shm_name: norm_name,
                byte_len,
                row_count,
                region,
            } => {
                assert!(norm_name.starts_with('/'));
                assert_eq!(row_count, 3);
                assert!(byte_len > 0);
                #[cfg(unix)]
                assert!(region.handle().is_none());
                // SAFETY: `region` is exclusively owned by this test.
                let raw = unsafe { region.as_slice() };
                let hdr = ShmArrowFrameHeader::from_slice(&raw[..16]).expect("VTBARROW header");
                assert_eq!(hdr.byte_len as usize, byte_len);
                let payload = &raw[16..16 + byte_len];
                let reader =
                    arrow_ipc::reader::StreamReader::try_new(std::io::Cursor::new(payload), None)
                        .expect("decode Arrow IPC from in-process SHM");
                let decoded: Vec<RecordBatch> = reader.map(|r| r.expect("batch")).collect();
                assert_eq!(decoded.len(), 1);
                assert_eq!(decoded[0].num_rows(), 3);
            }
            ArrowIpcDelivery::Inline { .. } => {
                panic!("EPERM must fall back to in-process Shm, not Inline");
            }
        }
        return;
    }

    // Below threshold -> Inline delivery.
    let inline =
        write_batches_to_shm_ipc("test-vtb-inline", &schema, std::slice::from_ref(&batch), 10)
            .expect("inline delivery");
    match inline {
        ArrowIpcDelivery::Inline {
            ipc_bytes,
            row_count,
            columns,
        } => {
            assert_eq!(row_count, 3);
            assert_eq!(columns, vec!["id".to_string()]);
            assert!(!ipc_bytes.is_empty());
        }
        ArrowIpcDelivery::Shm { .. } => panic!("expected Inline when row_count < inline_threshold"),
    }

    // Spawn subprocess with VERTEBRA_SHM_FORCE_EPERM=1 to verify EPERM -> in-process ShmRegion.
    let exe = std::env::current_exe().expect("current test executable");
    let status = std::process::Command::new(exe)
        .arg("--exact")
        .arg("arrow_shm_stream::write_batches_to_shm_ipc_handles_inline_threshold_and_eperm_in_process_fallback")
        .arg("--nocapture")
        .env("VERTEBRA_SHM_FORCE_EPERM", "1")
        .status()
        .expect("spawn child test process");
    assert!(
        status.success(),
        "simulated EPERM write_batches_to_shm_ipc child test failed: {status}"
    );
}

#[cfg(feature = "arrow-ffi")]
#[test]
fn threshold_batch_writer_moves_to_shm_at_the_row_or_byte_limit() {
    use std::sync::Arc;

    use arrow_array::{RecordBatch, StringArray};
    use arrow_schema::{DataType, Field, Schema};
    use vertebra_db::arrow_shm::{
        ArrowIpcDelivery, MAX_INLINE_ARROW_IPC_BYTES, ThresholdArrowBatchWriter,
    };

    let schema = Arc::new(Schema::new(vec![Field::new("v", DataType::Utf8, false)]));
    let wide = "x".repeat(MAX_INLINE_ARROW_IPC_BYTES / 2);
    let cases = [
        ("threshold 0, empty", 0, vec![], false),
        ("empty result", 1, vec![], true),
        ("below threshold", 4, vec!["a", "b", "c"], true),
        ("at threshold", 3, vec!["a", "b", "c"], false),
        ("above threshold", 2, vec!["a", "b", "c"], false),
        ("over byte limit", 100, vec![wide.as_str(); 3], false),
    ];
    for (label, threshold_rows, values, inline) in cases {
        let mut writer =
            ThresholdArrowBatchWriter::create("test-vtb-threshold", 0, &schema, threshold_rows)
                .expect("create");
        for value in &values {
            let batch = RecordBatch::try_new(
                Arc::clone(&schema),
                vec![Arc::new(StringArray::from(vec![*value]))],
            )
            .expect("record batch");
            writer.write(&batch).expect("write");
        }
        let (payload, rows) = match writer.finish().expect("finish") {
            ArrowIpcDelivery::Inline {
                ipc_bytes,
                row_count,
                columns,
            } => {
                assert!(inline, "{label}: expected shared memory");
                assert_eq!(columns, ["v"], "{label}");
                (ipc_bytes, row_count)
            }
            ArrowIpcDelivery::Shm {
                byte_len,
                row_count,
                region,
                ..
            } => {
                assert!(!inline, "{label}: expected inline bytes");
                // SAFETY: `region` is finished, immutable, and owned by this test.
                let raw = unsafe { region.as_slice() };
                let start = ShmArrowFrameHeader::SIZE;
                (raw[start..start + byte_len].to_vec(), row_count)
            }
        };
        assert_eq!(rows, values.len(), "{label}");
        let decoded: Vec<String> =
            arrow_ipc::reader::StreamReader::try_new(std::io::Cursor::new(payload), None)
                .expect("decode")
                .flat_map(|batch| {
                    let batch = batch.expect("batch");
                    let column = batch
                        .column(0)
                        .as_any()
                        .downcast_ref::<StringArray>()
                        .expect("utf8 column")
                        .clone();
                    column
                        .iter()
                        .map(|v| v.expect("non-null").to_string())
                        .collect::<Vec<_>>()
                })
                .collect();
        assert_eq!(decoded, values, "{label}");
    }
}
