//! PyO3 bindings for `vertebra-db` cloud dialers, wire codecs, and shared-memory Arrow IPC cursors.

mod arrow_ipc;
mod arrow_py;
mod arrow_wire;
mod codecs;
mod cursor;
mod dialers;

use pyo3::prelude::*;

#[cfg(test)]
use arrow_ipc::{
    IPC_CONTINUATION_MARKER, OwnedArrowIpcSlice, SinglePassIpcBatches, ipc_panic_message,
    open_lazy_arrow_ipc_stream, open_single_pass_ipc_stream, parse_ipc_schema_frame,
    parse_ipc_schema_only, scan_ipc_frame_bounds,
};
#[cfg(test)]
use arrow_py::MAX_PYLIST_ROWS;
#[cfg(test)]
use cursor::{ARROW_ARRAY_STREAM_CAPSULE_NAME, ARROW_SCHEMA_CAPSULE_NAME, ArrowBacking};

pub use codecs::{
    PgCopyRowBatch, ResolvedTnsAlias, decode_alloydb_metadata_response,
    decode_oracle_vector_binary, decode_oracle_vector_f32, decode_oracle_vector_f64,
    decode_oracle_vector_i8, decode_oson_payload, decode_pgcopy_rows, decode_pgvector_bit,
    decode_pgvector_f16, decode_pgvector_f32, duckdb_bootstrap_statements,
    encode_alloydb_metadata_exchange, encode_oracle_vector_binary, encode_oracle_vector_f32,
    encode_oracle_vector_f64, encode_oracle_vector_i8, encode_oson_payload, encode_pg_jsonb,
    encode_pgcopy_rows, encode_pgvector_bit, encode_pgvector_f16, encode_pgvector_f32,
    encode_ttc_session_attrs, parse_tnsnames_ora, resolve_tns_alias, rewrite_mssql_placeholders,
    strip_pg_jsonb_header,
};
pub use cursor::ArrowCursor;
pub use dialers::{
    AlloyDBDialer, AwsAuroraDsqlDialer, AwsRdsDialer, AzureEntraDialer, CloudSQLDialer,
    aws_rds_root_ca_pem,
};

/// Register all `vertebra-db` classes and functions on the `_vertebra` Python module.
pub fn register_db_bindings(m: &Bound<'_, PyModule>) -> PyResult<()> {
    m.add_class::<CloudSQLDialer>()?;
    m.add_class::<AlloyDBDialer>()?;
    m.add_class::<AwsRdsDialer>()?;
    m.add_class::<AwsAuroraDsqlDialer>()?;
    m.add_class::<AzureEntraDialer>()?;
    m.add_class::<ArrowCursor>()?;

    m.add_function(wrap_pyfunction!(aws_rds_root_ca_pem, m)?)?;
    m.add_function(wrap_pyfunction!(encode_alloydb_metadata_exchange, m)?)?;
    m.add_function(wrap_pyfunction!(decode_alloydb_metadata_response, m)?)?;
    m.add_function(wrap_pyfunction!(strip_pg_jsonb_header, m)?)?;
    m.add_function(wrap_pyfunction!(encode_pg_jsonb, m)?)?;
    m.add_function(wrap_pyfunction!(encode_pgcopy_rows, m)?)?;
    m.add_function(wrap_pyfunction!(decode_pgcopy_rows, m)?)?;
    m.add_function(wrap_pyfunction!(parse_tnsnames_ora, m)?)?;
    m.add_function(wrap_pyfunction!(resolve_tns_alias, m)?)?;
    m.add_function(wrap_pyfunction!(encode_oracle_vector_f32, m)?)?;
    m.add_function(wrap_pyfunction!(decode_oracle_vector_f32, m)?)?;
    m.add_function(wrap_pyfunction!(encode_oracle_vector_f64, m)?)?;
    m.add_function(wrap_pyfunction!(decode_oracle_vector_f64, m)?)?;
    m.add_function(wrap_pyfunction!(encode_oracle_vector_i8, m)?)?;
    m.add_function(wrap_pyfunction!(decode_oracle_vector_i8, m)?)?;
    m.add_function(wrap_pyfunction!(encode_oracle_vector_binary, m)?)?;
    m.add_function(wrap_pyfunction!(decode_oracle_vector_binary, m)?)?;
    m.add_function(wrap_pyfunction!(encode_pgvector_f32, m)?)?;
    m.add_function(wrap_pyfunction!(decode_pgvector_f32, m)?)?;
    m.add_function(wrap_pyfunction!(encode_pgvector_f16, m)?)?;
    m.add_function(wrap_pyfunction!(decode_pgvector_f16, m)?)?;
    m.add_function(wrap_pyfunction!(encode_pgvector_bit, m)?)?;
    m.add_function(wrap_pyfunction!(decode_pgvector_bit, m)?)?;
    m.add_function(wrap_pyfunction!(encode_oson_payload, m)?)?;
    m.add_function(wrap_pyfunction!(decode_oson_payload, m)?)?;
    m.add_function(wrap_pyfunction!(encode_ttc_session_attrs, m)?)?;
    m.add_function(wrap_pyfunction!(rewrite_mssql_placeholders, m)?)?;
    m.add_function(wrap_pyfunction!(duckdb_bootstrap_statements, m)?)?;

    Ok(())
}

#[cfg(test)]
mod tests {
    use pyo3::prelude::*;

    use super::ArrowCursor;

    #[test]
    fn arrow_cursor_from_shm_capsule_exposes_zero_copy_view_and_unlinks_on_release() {
        Python::initialize();
        Python::attach(|py| {
            let payload = b"VTBARROW-RUST-CAPSULE-TEST-PAYLOAD";
            let unslashed = format!("vtb-py-cap-{}", std::process::id());
            let (norm_name, byte_len, capsule) =
                ArrowCursor::_allocate_shm_capsule(py, &unslashed, payload).unwrap();
            assert_eq!(byte_len, payload.len());
            assert_eq!(norm_name, format!("/{unslashed}"));

            assert!(ArrowCursor::new(norm_name.clone(), usize::MAX, 0).is_err());
            let bad_name = Some(unslashed.clone());
            let bad = ArrowCursor::_from_shm_capsule(py, bad_name, usize::MAX, 5, &capsule);
            assert!(bad.is_err());

            let ok = ArrowCursor::_from_shm_capsule(py, Some(unslashed), byte_len, 5, &capsule);
            let cursor = ok.expect("from capsule after rejected overflow");
            assert_eq!(cursor.shm_name, norm_name);
            assert_eq!(cursor.row_count, 5);
            #[cfg(target_os = "linux")]
            let expected_shm_path = (!norm_name.starts_with("/tmp/"))
                .then(|| std::path::PathBuf::from(format!("/dev/shm{norm_name}")));
            let dup_name = Some(norm_name);
            let dup = ArrowCursor::_from_shm_capsule(py, dup_name, byte_len, 5, &capsule);
            assert!(dup.is_err());

            let py_cursor = Bound::new(py, cursor).expect("bound cursor");
            let mv = ArrowCursor::buffer_view(py_cursor.clone()).expect("buffer view");
            let view_bytes: Vec<u8> = py
                .import("builtins")
                .unwrap()
                .getattr("bytes")
                .unwrap()
                .call1((&mv,))
                .unwrap()
                .extract()
                .unwrap();
            assert_eq!(view_bytes, payload);

            assert!(py_cursor.borrow().release(py));
            #[cfg(target_os = "linux")]
            if let Some(shm_path) = expected_shm_path {
                assert!(!shm_path.exists());
            }

            let still_readable: Vec<u8> = py
                .import("builtins")
                .unwrap()
                .getattr("bytes")
                .unwrap()
                .call1((&mv,))
                .unwrap()
                .extract()
                .unwrap();
            assert_eq!(still_readable, payload);
            assert!(!py_cursor.borrow().release(py));
        });
    }

    fn fuzz_ipc_stream() -> Vec<u8> {
        use std::sync::Arc;

        use arrow_array::builder::{
            FixedSizeBinaryBuilder, FixedSizeListBuilder, Int32Builder, LargeListBuilder,
            LargeStringBuilder, ListBuilder, ListViewBuilder, MapBuilder, StringBuilder,
            StringDictionaryBuilder, StringRunBuilder, StringViewBuilder, UnionBuilder,
        };
        use arrow_array::types::{Float64Type, Int16Type, Int32Type};
        use arrow_array::{
            ArrayRef, BooleanArray, Decimal128Array, Int32Array, Int64Array, RecordBatch,
            StringArray, StructArray, TimestampMicrosecondArray,
        };
        use arrow_ipc::writer::StreamWriter;

        let build = |base: i32| -> RecordBatch {
            let mut dense = UnionBuilder::new_dense();
            dense.append::<Int32Type>("i", base).unwrap();
            dense.append::<Float64Type>("f", 1.5).unwrap();
            dense.append_null::<Int32Type>("i").unwrap();
            let mut sparse = UnionBuilder::new_sparse();
            sparse.append::<Int32Type>("i", base).unwrap();
            sparse.append::<Float64Type>("f", 2.5).unwrap();
            sparse.append::<Int32Type>("i", base + 1).unwrap();
            let mut large_label = LargeStringBuilder::new();
            large_label.append_value("large");
            large_label.append_null();
            large_label.append_value("x");
            let mut view = StringViewBuilder::new();
            view.append_value("a string longer than twelve bytes");
            view.append_null();
            view.append_value("short");
            let mut attrs = MapBuilder::new(None, StringBuilder::new(), Int32Builder::new());
            attrs.keys().append_value("k");
            attrs.values().append_value(base);
            attrs.append(true).unwrap();
            attrs.append(false).unwrap();
            attrs.append(true).unwrap();
            let mut pair = FixedSizeListBuilder::new(Int32Builder::new(), 4);
            pair.values()
                .append_slice(&[base, base + 1, base + 2, base + 3]);
            pair.append(true);
            pair.values().append_slice(&[0, 0, 0, 0]);
            pair.append(false);
            pair.values()
                .append_slice(&[base + 4, base + 5, base + 6, base + 7]);
            pair.append(true);
            let mut runs = StringRunBuilder::<Int16Type>::new();
            runs.append_value("run");
            runs.append_value("run");
            runs.append_null();
            let mut large_tags = LargeListBuilder::new(Int32Builder::new());
            large_tags.append_value([Some(base)]);
            large_tags.append_null();
            large_tags.append_value([Some(base + 1), None]);
            let mut tag_view = ListViewBuilder::new(Int32Builder::new());
            tag_view.append_value([Some(base)]);
            tag_view.append_null();
            tag_view.append_value([Some(base + 1), None]);
            let mut digest = FixedSizeBinaryBuilder::new(4);
            digest.append_value(b"abcd").unwrap();
            digest.append_null();
            digest.append_value(b"wxyz").unwrap();
            let mut tags = ListBuilder::new(Int32Builder::new());
            tags.append_value([Some(base), None]);
            tags.append_null();
            tags.append_value([Some(base + 2)]);
            let mut role = StringDictionaryBuilder::<Int32Type>::new();
            role.append_value("primary");
            role.append_null();
            role.append_value("replica");
            let point = StructArray::from(
                RecordBatch::try_from_iter(vec![(
                    "x",
                    Arc::new(Int32Array::from(vec![Some(base), None, Some(3)])) as ArrayRef,
                )])
                .unwrap(),
            );
            RecordBatch::try_from_iter(vec![
                (
                    "id",
                    Arc::new(Int64Array::from(vec![Some(1), None, Some(3)])) as ArrayRef,
                ),
                (
                    "label",
                    Arc::new(StringArray::from(vec![Some("a"), None, Some("ccc")])) as ArrayRef,
                ),
                (
                    "flag",
                    Arc::new(BooleanArray::from(vec![Some(true), None, Some(false)])) as ArrayRef,
                ),
                ("tags", Arc::new(tags.finish()) as ArrayRef),
                ("point", Arc::new(point) as ArrayRef),
                ("role", Arc::new(role.finish()) as ArrayRef),
                ("large_label", Arc::new(large_label.finish()) as ArrayRef),
                ("view", Arc::new(view.finish()) as ArrayRef),
                ("attrs", Arc::new(attrs.finish()) as ArrayRef),
                ("pair", Arc::new(pair.finish()) as ArrayRef),
                ("runs", Arc::new(runs.finish()) as ArrayRef),
                ("large_tags", Arc::new(large_tags.finish()) as ArrayRef),
                ("tag_view", Arc::new(tag_view.finish()) as ArrayRef),
                ("digest", Arc::new(digest.finish()) as ArrayRef),
                (
                    "amount",
                    Arc::new(Decimal128Array::from(vec![Some(1), None, Some(3)])) as ArrayRef,
                ),
                (
                    "seen_at",
                    Arc::new(TimestampMicrosecondArray::from(vec![
                        Some(1),
                        None,
                        Some(3),
                    ])) as ArrayRef,
                ),
                ("dense", Arc::new(dense.build().unwrap()) as ArrayRef),
                ("sparse", Arc::new(sparse.build().unwrap()) as ArrayRef),
            ])
            .unwrap()
        };
        let first = build(10);
        let second = build(20);
        let mut buf = Vec::new();
        let mut writer = StreamWriter::try_new(&mut buf, &first.schema()).unwrap();
        writer.write(&first).unwrap();
        writer.write(&second).unwrap();
        writer.finish().unwrap();
        drop(writer);
        buf
    }

    fn drain_ipc_stream(payload: &[u8]) -> Result<usize, String> {
        let reader = super::open_single_pass_ipc_stream(
            arrow_buffer::Buffer::from_slice_ref(payload),
            false,
            None,
        )?;
        let mut total_rows = 0usize;
        for batch in reader {
            let batch = batch.map_err(|e| e.to_string())?;
            total_rows += batch.num_rows();
        }
        Ok(total_rows)
    }

    #[test]
    fn arrow_ipc_range_validation_rejects_every_panicking_single_byte_mutation() {
        use std::collections::HashMap;
        use std::panic::{AssertUnwindSafe, catch_unwind};

        let valid = fuzz_ipc_stream();
        assert_eq!(drain_ipc_stream(&valid).unwrap(), 6);

        const FLIPS: usize = 1;
        let mut state = 0x9E37_79B9_7F4A_7C15_u64;
        let mut panics = Vec::new();
        let mut rejected = 0usize;
        for offset in 0..valid.len() {
            for _ in 0..FLIPS {
                state ^= state << 13;
                state ^= state >> 7;
                state ^= state << 17;
                let flip = (state % 255) as u8 + 1;
                let mut mutated = valid.clone();
                mutated[offset] ^= flip;
                if super::scan_ipc_frame_bounds(&mutated).is_err() {
                    rejected += 1;
                    continue;
                }
                let Ok((layout, pos)) = super::parse_ipc_schema_frame(&mutated) else {
                    rejected += 1;
                    continue;
                };
                let mut batches = super::SinglePassIpcBatches {
                    buffer: arrow_buffer::Buffer::from_vec(mutated),
                    pos,
                    layout,
                    dictionaries_by_id: HashMap::new(),
                    validated_flag: None,
                    poisoned: false,
                };
                let outcome = catch_unwind(AssertUnwindSafe(|| {
                    loop {
                        match batches.decode_next_batch() {
                            Ok(Some(_)) => {}
                            Ok(None) => break false,
                            Err(_) => break true,
                        }
                    }
                }));
                match outcome {
                    Ok(true) => rejected += 1,
                    Ok(false) => {}
                    Err(payload) => panics.push((
                        offset,
                        flip,
                        super::ipc_panic_message(payload.as_ref()).to_string(),
                    )),
                }
            }
        }
        assert!(rejected > 0);
        assert!(panics.is_empty(), "unguarded decoder panics: {panics:?}");
    }

    #[test]
    fn arrow_ipc_guarded_reader_reports_out_of_range_buffers_as_errors() {
        let valid = fuzz_ipc_stream();
        let mut saw_range_error = false;
        for offset in 0..valid.len() {
            let mut mutated = valid.clone();
            mutated[offset] ^= 0x80;
            match super::open_single_pass_ipc_stream(
                arrow_buffer::Buffer::from_vec(mutated),
                false,
                None,
            ) {
                Ok(reader) => {
                    for batch in reader {
                        if let Err(err) = batch {
                            saw_range_error |=
                                err.to_string().contains("exceeds message body length");
                            break;
                        }
                    }
                }
                Err(message) => {
                    saw_range_error |= message.contains("exceeds message body length");
                }
            }
        }
        assert!(saw_range_error);
    }

    #[test]
    fn arrow_ipc_multi_byte_mutations_never_panic() {
        use std::panic::{AssertUnwindSafe, catch_unwind};

        let valid = fuzz_ipc_stream();
        let ranges = ipc_message_meta_ranges(&valid);
        assert!(ranges.len() >= 2);
        let schema_range = ranges[0];
        let batch_offsets: Vec<usize> = ranges[1..]
            .iter()
            .flat_map(|&(start, end)| start..end)
            .collect();
        let schema_offsets: Vec<usize> = (schema_range.0..schema_range.1).collect();
        assert!(!schema_offsets.is_empty() && !batch_offsets.is_empty());

        let mut state = 0xD1B5_4A32_D192_ED03_u64;
        let mut next_u64 = || {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state
        };

        let mut panics = Vec::new();
        for &mutation_count in &[2usize, 4usize] {
            for trial in 0..512usize {
                let mut mutated = valid.clone();
                for idx in 0..mutation_count {
                    let pool = if idx % 2 == 0 {
                        &schema_offsets
                    } else {
                        &batch_offsets
                    };
                    let offset = pool[(next_u64() as usize) % pool.len()];
                    let flip = (next_u64() % 255) as u8 + 1;
                    mutated[offset] ^= flip;
                }
                let outcome = catch_unwind(AssertUnwindSafe(|| {
                    if let Ok(reader) = super::open_single_pass_ipc_stream(
                        arrow_buffer::Buffer::from_vec(mutated),
                        false,
                        None,
                    ) {
                        for batch in reader {
                            if batch.is_err() {
                                break;
                            }
                        }
                    }
                }));
                if let Err(payload) = outcome {
                    panics.push((
                        mutation_count,
                        trial,
                        super::ipc_panic_message(payload.as_ref()).to_string(),
                    ));
                }
            }
        }
        assert!(panics.is_empty(), "multi-byte mutation panics: {panics:?}");
    }

    #[test]
    fn arrow_ipc_misaligned_dense_union_decodes_without_panicking() {
        use std::sync::Arc;

        use arrow_array::builder::UnionBuilder;
        use arrow_array::types::{Float64Type, Int32Type};
        use arrow_array::{ArrayRef, RecordBatch};
        use arrow_ipc::writer::StreamWriter;

        let mut dense = UnionBuilder::new_dense();
        dense.append::<Int32Type>("i", 42).unwrap();
        dense.append::<Float64Type>("f", 3.5).unwrap();
        dense.append_null::<Int32Type>("i").unwrap();
        let batch = RecordBatch::try_from_iter(vec![(
            "dense",
            Arc::new(dense.build().unwrap()) as ArrayRef,
        )])
        .unwrap();

        let mut ipc_bytes = Vec::new();
        {
            let mut writer = StreamWriter::try_new(&mut ipc_bytes, &batch.schema()).unwrap();
            writer.write(&batch).unwrap();
            writer.finish().unwrap();
        }

        let mut prefixed = Vec::with_capacity(1 + ipc_bytes.len());
        prefixed.push(0xAA);
        prefixed.extend_from_slice(&ipc_bytes);
        let carrier = super::OwnedArrowIpcSlice {
            backing: super::ArrowBacking::Bytes(Arc::<[u8]>::from(prefixed.as_slice())),
            start: 1,
            end: 1 + ipc_bytes.len(),
        };
        assert_eq!((carrier.as_ref().as_ptr() as usize) & 1, 1);

        let reader = super::open_lazy_arrow_ipc_stream(carrier, false, None).unwrap();
        let batches: Vec<RecordBatch> = reader.collect::<Result<Vec<_>, _>>().unwrap();
        assert_eq!(batches.len(), 1);
        assert_eq!(batches[0].num_rows(), 3);
    }

    #[test]
    fn arrow_ipc_frame_scan_and_validated_flag_semantics() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, Ordering};

        assert!(super::scan_ipc_frame_bounds(&[]).is_err());
        let eos_only = [0xFF, 0xFF, 0xFF, 0xFF, 0, 0, 0, 0];
        assert!(super::scan_ipc_frame_bounds(&eos_only).is_err());
        assert!(super::parse_ipc_schema_only(&eos_only).is_err());

        let valid = fuzz_ipc_stream();
        let schema = super::parse_ipc_schema_only(&valid).unwrap();
        assert_eq!(schema.fields().len(), 18);

        let flag = Arc::new(AtomicBool::new(false));
        let mut reader = super::open_single_pass_ipc_stream(
            arrow_buffer::Buffer::from_slice_ref(&valid),
            false,
            Some(Arc::clone(&flag)),
        )
        .unwrap();
        assert!(!flag.load(Ordering::Acquire));
        let mut rows = 0usize;
        for batch in &mut reader {
            rows += batch.unwrap().num_rows();
        }
        assert_eq!(rows, 6);
        assert!(flag.load(Ordering::Acquire));
        assert!(reader.next().is_none());
    }

    #[test]
    fn arrow_cursor_c_stream_exports_empty_and_multi_batch_ipc_and_rejects_released_or_corrupt() {
        use std::sync::Arc;

        use arrow_array::ffi_stream::{FFI_ArrowArrayStream, RecordBatchStreamReader};
        use arrow_array::{ArrayRef, Int64Array, RecordBatch, RecordBatchReader, StringArray};
        use arrow_ipc::writer::StreamWriter;
        use pyo3::types::PyBytes;

        let batch1 = RecordBatch::try_from_iter(vec![
            ("id", Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef),
            (
                "name",
                Arc::new(StringArray::from(vec!["a", "b"])) as ArrayRef,
            ),
        ])
        .unwrap();
        let batch2 = RecordBatch::try_from_iter(vec![
            ("id", Arc::new(Int64Array::from(vec![3])) as ArrayRef),
            ("name", Arc::new(StringArray::from(vec!["c"])) as ArrayRef),
        ])
        .unwrap();
        let schema = batch1.schema();

        let mut empty_buf = Vec::new();
        {
            let mut writer = StreamWriter::try_new(&mut empty_buf, &schema).unwrap();
            writer.finish().unwrap();
        }
        let empty_carrier = super::OwnedArrowIpcSlice::try_new(
            super::ArrowBacking::Bytes(Arc::<[u8]>::from(empty_buf.as_slice())),
            empty_buf.len(),
        )
        .unwrap();
        let empty_reader = super::open_lazy_arrow_ipc_stream(empty_carrier, false, None).unwrap();
        assert_eq!(empty_reader.schema(), schema);
        let empty_ffi = FFI_ArrowArrayStream::new(Box::new(empty_reader));
        let empty_imported = RecordBatchStreamReader::try_new(empty_ffi).unwrap();
        assert_eq!(empty_imported.schema(), schema);
        let empty_batches: Vec<RecordBatch> =
            empty_imported.collect::<Result<Vec<_>, _>>().unwrap();
        assert!(empty_batches.is_empty());

        let mut multi_buf = Vec::new();
        {
            let mut writer = StreamWriter::try_new(&mut multi_buf, &schema).unwrap();
            writer.write(&batch1).unwrap();
            writer.write(&batch2).unwrap();
            writer.finish().unwrap();
        }
        let multi_carrier = super::OwnedArrowIpcSlice::try_new(
            super::ArrowBacking::Bytes(Arc::<[u8]>::from(multi_buf.as_slice())),
            multi_buf.len(),
        )
        .unwrap();
        let multi_reader = super::open_lazy_arrow_ipc_stream(multi_carrier, false, None).unwrap();
        let multi_ffi = FFI_ArrowArrayStream::new(Box::new(multi_reader));
        let multi_imported = RecordBatchStreamReader::try_new(multi_ffi).unwrap();
        assert_eq!(multi_imported.schema(), schema);
        let multi_batches: Vec<RecordBatch> =
            multi_imported.collect::<Result<Vec<_>, _>>().unwrap();
        assert_eq!(multi_batches.len(), 2);
        assert_eq!(multi_batches[0].num_rows(), 2);
        assert_eq!(multi_batches[1].num_rows(), 1);

        let empty_slice = super::OwnedArrowIpcSlice::try_new(
            super::ArrowBacking::Bytes(Arc::<[u8]>::from(&b""[..])),
            0,
        )
        .unwrap();
        assert!(super::open_lazy_arrow_ipc_stream(empty_slice, false, None).is_err());
        let truncated = &multi_buf[..multi_buf.len() / 2];
        let trunc_slice = super::OwnedArrowIpcSlice::try_new(
            super::ArrowBacking::Bytes(Arc::<[u8]>::from(truncated)),
            truncated.len(),
        )
        .unwrap();
        assert!(super::open_lazy_arrow_ipc_stream(trunc_slice, false, None).is_err());

        Python::initialize();
        Python::attach(|py| {
            let shm_name = format!("vtb-py-cstream-{}", std::process::id());
            let cursor = ArrowCursor::write_ipc_to_shm(py, &shm_name, &multi_buf, 3).unwrap();
            assert_eq!(cursor.columns(py).unwrap(), vec!["id", "name"]);
            let schema_cap = cursor.__arrow_c_schema__(py).unwrap();
            assert!(
                schema_cap
                    .pointer_checked(Some(super::ARROW_SCHEMA_CAPSULE_NAME))
                    .is_ok()
            );
            drop(schema_cap);
            let capsule = cursor.__arrow_c_stream__(py, None).unwrap();
            assert!(
                capsule
                    .pointer_checked(Some(super::ARROW_ARRAY_STREAM_CAPSULE_NAME))
                    .is_ok()
            );
            drop(capsule);

            let py_bytes = PyBytes::new(py, &multi_buf);
            let bytes_cursor = ArrowCursor::from_ipc_bytes(py, py_bytes.as_any()).unwrap();
            assert_eq!(bytes_cursor.row_count, 3);
            assert_eq!(bytes_cursor.byte_len, multi_buf.len());
            assert_eq!(bytes_cursor.columns(py).unwrap(), vec!["id", "name"]);
            assert_eq!(bytes_cursor.read_bytes(py).unwrap().as_bytes(), multi_buf);
            let rows = bytes_cursor.to_pylist(py).unwrap();
            assert_eq!(rows.len(), 3);
            let bound_bytes_cursor = Bound::new(py, bytes_cursor).unwrap();
            let mv_before = ArrowCursor::buffer_view(bound_bytes_cursor.clone()).unwrap();
            drop(mv_before);
            assert!(bound_bytes_cursor.borrow().release(py));
            assert!(!bound_bytes_cursor.borrow().release(py));
            assert!(bound_bytes_cursor.borrow().read_bytes(py).is_err());
            assert!(ArrowCursor::buffer_view(bound_bytes_cursor).is_err());

            assert!(cursor.release(py));
            assert!(cursor.__arrow_c_schema__(py).is_err());
            assert!(cursor.__arrow_c_stream__(py, None).is_err());
            assert!(cursor.read_bytes(py).is_err());
        });
    }

    fn fb_u32(buf: &[u8], pos: usize) -> usize {
        u32::from_le_bytes(buf[pos..pos + 4].try_into().unwrap()) as usize
    }

    fn fb_table_field_pos(buf: &[u8], table_pos: usize, vtable_offset: usize) -> usize {
        let vtable_rel = i32::from_le_bytes(buf[table_pos..table_pos + 4].try_into().unwrap());
        let vtable_pos = table_pos.checked_sub_signed(vtable_rel as isize).unwrap();
        let vtable_len =
            u16::from_le_bytes(buf[vtable_pos..vtable_pos + 2].try_into().unwrap()) as usize;
        assert!(vtable_offset < vtable_len);
        let field_rel = u16::from_le_bytes(
            buf[vtable_pos + vtable_offset..vtable_pos + vtable_offset + 2]
                .try_into()
                .unwrap(),
        ) as usize;
        assert!(field_rel != 0);
        table_pos + field_rel
    }

    fn fb_follow_table(buf: &[u8], field_pos: usize) -> usize {
        field_pos + fb_u32(buf, field_pos)
    }

    fn ipc_message_meta_ranges(payload: &[u8]) -> Vec<(usize, usize)> {
        let mut ranges = Vec::new();
        let mut pos = 0usize;
        while pos < payload.len() {
            let mut word = [0u8; 4];
            word.copy_from_slice(&payload[pos..pos + 4]);
            pos += 4;
            if word == super::IPC_CONTINUATION_MARKER {
                word.copy_from_slice(&payload[pos..pos + 4]);
                pos += 4;
            }
            let meta_len = i32::from_le_bytes(word);
            if meta_len == 0 {
                break;
            }
            let meta_len = usize::try_from(meta_len).unwrap();
            let meta_start = pos;
            let meta_end = pos + meta_len;
            let message = arrow_ipc::root_as_message(&payload[meta_start..meta_end]).unwrap();
            let body_len = usize::try_from(message.bodyLength()).unwrap();
            ranges.push((meta_start, meta_end));
            pos = meta_end + body_len;
        }
        ranges
    }

    fn patch_first_batch_length_and_node0(
        payload: &mut [u8],
        header_type: arrow_ipc::MessageHeader,
        new_length: i64,
    ) {
        let ranges = ipc_message_meta_ranges(payload);
        let (meta_start, meta_end) = ranges
            .into_iter()
            .find(|&(start, end)| {
                arrow_ipc::root_as_message(&payload[start..end])
                    .unwrap()
                    .header_type()
                    == header_type
            })
            .expect("matching IPC message not found");
        let meta = &mut payload[meta_start..meta_end];
        let msg_table = fb_u32(meta, 0);
        let header_field =
            fb_table_field_pos(meta, msg_table, arrow_ipc::Message::VT_HEADER as usize);
        let header_table = fb_follow_table(meta, header_field);
        let batch_table = if header_type == arrow_ipc::MessageHeader::DictionaryBatch {
            let data_field = fb_table_field_pos(
                meta,
                header_table,
                arrow_ipc::DictionaryBatch::VT_DATA as usize,
            );
            fb_follow_table(meta, data_field)
        } else {
            header_table
        };
        let len_pos = fb_table_field_pos(
            meta,
            batch_table,
            arrow_ipc::RecordBatch::VT_LENGTH as usize,
        );
        meta[len_pos..len_pos + 8].copy_from_slice(&new_length.to_le_bytes());
        let nodes_field =
            fb_table_field_pos(meta, batch_table, arrow_ipc::RecordBatch::VT_NODES as usize);
        let nodes_vec = fb_follow_table(meta, nodes_field);
        let node0_len_pos = nodes_vec + 4;
        meta[node0_len_pos..node0_len_pos + 8].copy_from_slice(&new_length.to_le_bytes());
    }

    #[test]
    fn arrow_ipc_fixed_size_overflow() {
        use std::sync::Arc;

        use arrow_array::builder::{FixedSizeListBuilder, Int32Builder};
        use arrow_array::{ArrayRef, RecordBatch};
        use arrow_ipc::writer::StreamWriter;

        let mut list = FixedSizeListBuilder::new(Int32Builder::new(), 4);
        list.values().append_slice(&[1, 2, 3, 4]);
        list.append(true);
        let batch =
            RecordBatch::try_from_iter(vec![("fsl", Arc::new(list.finish()) as ArrayRef)]).unwrap();
        let mut buf = Vec::new();
        let mut writer = StreamWriter::try_new(&mut buf, &batch.schema()).unwrap();
        writer.write(&batch).unwrap();
        writer.finish().unwrap();
        drop(writer);

        patch_first_batch_length_and_node0(
            &mut buf,
            arrow_ipc::MessageHeader::RecordBatch,
            0x4000_0000_0000_0000_i64,
        );
        let err = drain_ipc_stream(&buf)
            .expect_err("FixedSizeList multiplication overflow must be rejected");
        assert!(err.contains("fixed-size list"), "unexpected error: {err}");
        assert!(err.contains("overflow"), "unexpected error: {err}");
    }

    fn patch_schema_first_field_type_i32(payload: &mut [u8], vtable_offset: usize, new_val: i32) {
        let ranges = ipc_message_meta_ranges(payload);
        let (meta_start, meta_end) = ranges
            .into_iter()
            .find(|&(start, end)| {
                arrow_ipc::root_as_message(&payload[start..end])
                    .unwrap()
                    .header_type()
                    == arrow_ipc::MessageHeader::Schema
            })
            .expect("Schema IPC message not found");
        let meta = &mut payload[meta_start..meta_end];
        let msg_table = fb_u32(meta, 0);
        let header_field =
            fb_table_field_pos(meta, msg_table, arrow_ipc::Message::VT_HEADER as usize);
        let schema_table = fb_follow_table(meta, header_field);
        let fields_field =
            fb_table_field_pos(meta, schema_table, arrow_ipc::Schema::VT_FIELDS as usize);
        let fields_vec = fb_follow_table(meta, fields_field);
        let field0_table = fb_follow_table(meta, fields_vec + 4);
        let type_field =
            fb_table_field_pos(meta, field0_table, arrow_ipc::Field::VT_TYPE_ as usize);
        let type_table = fb_follow_table(meta, type_field);
        let val_pos = fb_table_field_pos(meta, type_table, vtable_offset);
        meta[val_pos..val_pos + 4].copy_from_slice(&new_val.to_le_bytes());
    }

    #[test]
    fn arrow_ipc_fixed_size_binary_overflow_and_zero_width() {
        use std::sync::Arc;

        use arrow_array::builder::{FixedSizeBinaryBuilder, FixedSizeListBuilder, Int32Builder};
        use arrow_array::{ArrayRef, RecordBatch};
        use arrow_ipc::writer::StreamWriter;

        let mut bin = FixedSizeBinaryBuilder::new(16);
        bin.append_value([0u8; 16]).unwrap();
        let batch =
            RecordBatch::try_from_iter(vec![("fsb", Arc::new(bin.finish()) as ArrayRef)]).unwrap();
        let mut buf = Vec::new();
        let mut writer = StreamWriter::try_new(&mut buf, &batch.schema()).unwrap();
        writer.write(&batch).unwrap();
        writer.finish().unwrap();
        drop(writer);

        patch_first_batch_length_and_node0(
            &mut buf,
            arrow_ipc::MessageHeader::RecordBatch,
            0x1000_0000_0000_0000_i64,
        );
        let err = drain_ipc_stream(&buf)
            .expect_err("FixedSizeBinary multiplication overflow must be rejected");
        assert!(err.contains("fixed-size binary"), "unexpected error: {err}");
        assert!(err.contains("overflow"), "unexpected error: {err}");

        let mut empty_list = FixedSizeListBuilder::new(Int32Builder::new(), 0);
        let mut empty_bin = FixedSizeBinaryBuilder::new(0);
        let zero_batch = RecordBatch::try_from_iter(vec![
            ("zero_fsl", Arc::new(empty_list.finish()) as ArrayRef),
            ("zero_fsb", Arc::new(empty_bin.finish()) as ArrayRef),
        ])
        .unwrap();
        let mut zero_buf = Vec::new();
        let mut zero_writer = StreamWriter::try_new(&mut zero_buf, &zero_batch.schema()).unwrap();
        zero_writer.write(&zero_batch).unwrap();
        zero_writer.finish().unwrap();
        drop(zero_writer);
        drain_ipc_stream(&zero_buf).unwrap();
    }

    #[test]
    fn arrow_ipc_negative_fixed_size_rejected() {
        use std::sync::Arc;

        use arrow_array::builder::{FixedSizeBinaryBuilder, FixedSizeListBuilder, Int32Builder};
        use arrow_array::{ArrayRef, RecordBatch};
        use arrow_ipc::writer::StreamWriter;

        let mut list = FixedSizeListBuilder::new(Int32Builder::new(), 4);
        list.values().append_slice(&[1, 2, 3, 4]);
        list.append(true);
        let list_batch =
            RecordBatch::try_from_iter(vec![("fsl", Arc::new(list.finish()) as ArrayRef)]).unwrap();
        let mut list_buf = Vec::new();
        let mut writer = StreamWriter::try_new(&mut list_buf, &list_batch.schema()).unwrap();
        writer.write(&list_batch).unwrap();
        writer.finish().unwrap();
        drop(writer);
        patch_schema_first_field_type_i32(
            &mut list_buf,
            arrow_ipc::FixedSizeList::VT_LISTSIZE as usize,
            -4,
        );
        let err = drain_ipc_stream(&list_buf).expect_err("negative listSize must be rejected");
        assert!(
            err.contains("negative fixed size"),
            "unexpected error: {err}"
        );

        let mut bin = FixedSizeBinaryBuilder::new(16);
        bin.append_value([0u8; 16]).unwrap();
        let bin_batch =
            RecordBatch::try_from_iter(vec![("fsb", Arc::new(bin.finish()) as ArrayRef)]).unwrap();
        let mut bin_buf = Vec::new();
        let mut writer = StreamWriter::try_new(&mut bin_buf, &bin_batch.schema()).unwrap();
        writer.write(&bin_batch).unwrap();
        writer.finish().unwrap();
        drop(writer);
        patch_schema_first_field_type_i32(
            &mut bin_buf,
            arrow_ipc::FixedSizeBinary::VT_BYTEWIDTH as usize,
            -4,
        );
        let err = drain_ipc_stream(&bin_buf).expect_err("negative byteWidth must be rejected");
        assert!(
            err.contains("negative fixed size"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn arrow_ipc_dictionary_fixed_size_list_overflow_rejected() {
        use std::sync::Arc;

        use arrow_array::builder::{FixedSizeListBuilder, Int32Builder};
        use arrow_array::types::Int32Type;
        use arrow_array::{ArrayRef, DictionaryArray, Int32Array, RecordBatch};
        use arrow_ipc::writer::StreamWriter;

        let mut values = FixedSizeListBuilder::new(Int32Builder::new(), 4);
        values.values().append_slice(&[1, 2, 3, 4]);
        values.append(true);
        let dict = DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![0]),
            Arc::new(values.finish()) as ArrayRef,
        )
        .unwrap();
        let batch =
            RecordBatch::try_from_iter(vec![("dict_fsl", Arc::new(dict) as ArrayRef)]).unwrap();
        let mut buf = Vec::new();
        let mut writer = StreamWriter::try_new(&mut buf, &batch.schema()).unwrap();
        writer.write(&batch).unwrap();
        writer.finish().unwrap();
        drop(writer);

        patch_first_batch_length_and_node0(
            &mut buf,
            arrow_ipc::MessageHeader::DictionaryBatch,
            0x4000_0000_0000_0000_i64,
        );
        let err =
            drain_ipc_stream(&buf).expect_err("dictionary FixedSizeList overflow must be rejected");
        assert!(err.contains("fixed-size list"), "unexpected error: {err}");
        assert!(err.contains("overflow"), "unexpected error: {err}");
    }

    #[test]
    fn arrow_ipc_release_catch_unwind_catches_panic() {
        let outcome = std::panic::catch_unwind(|| {
            panic!("release-unwind-check");
        });
        let payload = outcome.expect_err("catch_unwind must return Err without aborting");
        assert_eq!(
            super::ipc_panic_message(payload.as_ref()),
            "release-unwind-check"
        );
    }

    #[test]
    fn arrow_cursor_validated_cache_transitions() {
        use std::sync::Arc;
        use std::sync::atomic::Ordering;

        use arrow_array::{ArrayRef, Int64Array, RecordBatch};
        use arrow_ipc::writer::StreamWriter;
        use pyo3::types::PyBytes;

        let batch = RecordBatch::try_from_iter(vec![(
            "id",
            Arc::new(Int64Array::from(vec![1, 2])) as ArrayRef,
        )])
        .unwrap();
        let mut valid_buf = Vec::new();
        {
            let mut writer = StreamWriter::try_new(&mut valid_buf, &batch.schema()).unwrap();
            writer.write(&batch).unwrap();
            writer.finish().unwrap();
        }
        let mut corrupt_buf = valid_buf.clone();
        patch_first_batch_length_and_node0(
            &mut corrupt_buf,
            arrow_ipc::MessageHeader::RecordBatch,
            0x1000_0000_0000_0000_i64,
        );

        Python::initialize();
        Python::attach(|py| {
            let py_bytes = PyBytes::new(py, &valid_buf);
            let bytes_cursor = ArrowCursor::from_ipc_bytes(py, py_bytes.as_any()).unwrap();
            assert!(bytes_cursor.validated.load(Ordering::Acquire));
            assert_eq!(bytes_cursor.to_pylist(py).unwrap().len(), 2);
            assert!(bytes_cursor.release(py));

            let valid_shm = format!("vtb-py-val-ok-{}", std::process::id());
            let shm_cursor = ArrowCursor::write_ipc_to_shm(py, &valid_shm, &valid_buf, 2).unwrap();
            assert!(!shm_cursor.validated.load(Ordering::Acquire));
            assert_eq!(shm_cursor.to_pylist(py).unwrap().len(), 2);
            assert!(shm_cursor.validated.load(Ordering::Acquire));
            assert_eq!(shm_cursor.to_pylist(py).unwrap().len(), 2);
            assert!(shm_cursor.release(py));

            let corrupt_shm = format!("vtb-py-val-bad-{}", std::process::id());
            let bad_cursor =
                ArrowCursor::write_ipc_to_shm(py, &corrupt_shm, &corrupt_buf, 0).unwrap();
            assert!(!bad_cursor.validated.load(Ordering::Acquire));
            assert!(bad_cursor.to_pylist(py).is_err());
            assert!(!bad_cursor.validated.load(Ordering::Acquire));
            assert!(bad_cursor.to_pylist(py).is_err());
            assert!(!bad_cursor.validated.load(Ordering::Acquire));
            assert!(bad_cursor.release(py));
        });
    }

    #[test]
    fn arrow_cursor_to_pylist_rejects_inflated_and_cumulative_row_counts() {
        use std::sync::Arc;

        use arrow_array::{ArrayRef, NullArray, RecordBatch, RecordBatchOptions};
        use arrow_ipc::writer::StreamWriter;
        use arrow_schema::Schema;
        use pyo3::types::PyBytes;

        let null_batch =
            RecordBatch::try_from_iter(vec![("n", Arc::new(NullArray::new(1)) as ArrayRef)])
                .unwrap();
        let mut null_buf = Vec::new();
        {
            let mut writer = StreamWriter::try_new(&mut null_buf, &null_batch.schema()).unwrap();
            writer.write(&null_batch).unwrap();
            writer.finish().unwrap();
        }
        let inflated = 0x4000_0000_0000_0000_i64;
        patch_first_batch_length_and_node0(
            &mut null_buf,
            arrow_ipc::MessageHeader::RecordBatch,
            inflated,
        );
        let null_ranges = ipc_message_meta_ranges(&null_buf);
        let (meta_start, meta_end) = null_ranges
            .into_iter()
            .find(|&(start, end)| {
                arrow_ipc::root_as_message(&null_buf[start..end])
                    .unwrap()
                    .header_type()
                    == arrow_ipc::MessageHeader::RecordBatch
            })
            .unwrap();
        {
            let meta = &mut null_buf[meta_start..meta_end];
            let msg_table = fb_u32(meta, 0);
            let header_field =
                fb_table_field_pos(meta, msg_table, arrow_ipc::Message::VT_HEADER as usize);
            let batch_table = fb_follow_table(meta, header_field);
            let nodes_field =
                fb_table_field_pos(meta, batch_table, arrow_ipc::RecordBatch::VT_NODES as usize);
            let nodes_vec = fb_follow_table(meta, nodes_field);
            let node0_null_pos = nodes_vec + 4 + 8;
            meta[node0_null_pos..node0_null_pos + 8].copy_from_slice(&inflated.to_le_bytes());
        }

        let empty_schema = Arc::new(Schema::empty());
        let zero_col_batch = RecordBatch::try_new_with_options(
            Arc::clone(&empty_schema),
            vec![],
            &RecordBatchOptions::new().with_row_count(Some(1)),
        )
        .unwrap();
        let mut zero_col_buf = Vec::new();
        {
            let mut writer = StreamWriter::try_new(&mut zero_col_buf, &empty_schema).unwrap();
            writer.write(&zero_col_batch).unwrap();
            writer.finish().unwrap();
        }
        let zc_ranges = ipc_message_meta_ranges(&zero_col_buf);
        let (zc_start, zc_end) = zc_ranges
            .into_iter()
            .find(|&(start, end)| {
                arrow_ipc::root_as_message(&zero_col_buf[start..end])
                    .unwrap()
                    .header_type()
                    == arrow_ipc::MessageHeader::RecordBatch
            })
            .unwrap();
        {
            let meta = &mut zero_col_buf[zc_start..zc_end];
            let msg_table = fb_u32(meta, 0);
            let header_field =
                fb_table_field_pos(meta, msg_table, arrow_ipc::Message::VT_HEADER as usize);
            let batch_table = fb_follow_table(meta, header_field);
            let len_pos = fb_table_field_pos(
                meta,
                batch_table,
                arrow_ipc::RecordBatch::VT_LENGTH as usize,
            );
            meta[len_pos..len_pos + 8].copy_from_slice(&inflated.to_le_bytes());
        }

        let mut cumulative_buf = Vec::new();
        {
            let mut writer = StreamWriter::try_new(&mut cumulative_buf, &empty_schema).unwrap();
            writer.write(&zero_col_batch).unwrap();
            writer.write(&zero_col_batch).unwrap();
            writer.finish().unwrap();
        }
        let cum_batches: Vec<(usize, usize)> = ipc_message_meta_ranges(&cumulative_buf)
            .into_iter()
            .filter(|&(start, end)| {
                arrow_ipc::root_as_message(&cumulative_buf[start..end])
                    .unwrap()
                    .header_type()
                    == arrow_ipc::MessageHeader::RecordBatch
            })
            .collect();
        assert_eq!(cum_batches.len(), 2);
        let (b2_start, b2_end) = cum_batches[1];
        {
            let meta = &mut cumulative_buf[b2_start..b2_end];
            let msg_table = fb_u32(meta, 0);
            let header_field =
                fb_table_field_pos(meta, msg_table, arrow_ipc::Message::VT_HEADER as usize);
            let batch_table = fb_follow_table(meta, header_field);
            let len_pos = fb_table_field_pos(
                meta,
                batch_table,
                arrow_ipc::RecordBatch::VT_LENGTH as usize,
            );
            let max_rows = super::MAX_PYLIST_ROWS as i64;
            meta[len_pos..len_pos + 8].copy_from_slice(&max_rows.to_le_bytes());
        }

        Python::initialize();
        Python::attach(|py| {
            for payload in [&null_buf, &zero_col_buf, &cumulative_buf] {
                let py_bytes = PyBytes::new(py, payload);
                let cursor = ArrowCursor::from_ipc_bytes(py, py_bytes.as_any()).unwrap();
                let err = cursor
                    .to_pylist(py)
                    .expect_err("inflated or cumulative overflow must fail");
                assert!(
                    err.to_string().contains("maximum Python list size"),
                    "unexpected error: {err}"
                );
                assert!(cursor.release(py));
            }
        });
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn arrow_cursor_drop_leaves_segments_it_does_not_own() {
        use std::sync::Arc;

        use arrow_array::{ArrayRef, Int64Array, RecordBatch};
        use arrow_ipc::writer::StreamWriter;
        use vertebra_db::arrow_shm::ACTIVE_ARROW_SHM_REGIONS;

        let batch = RecordBatch::try_from_iter(vec![(
            "id",
            Arc::new(Int64Array::from(vec![1, 2, 3])) as ArrayRef,
        )])
        .unwrap();
        let mut ipc_buf = Vec::new();
        {
            let mut writer = StreamWriter::try_new(&mut ipc_buf, &batch.schema()).unwrap();
            writer.write(&batch).unwrap();
            writer.finish().unwrap();
        }
        let linked = |name: &str| std::path::Path::new(&format!("/dev/shm{name}")).exists();

        Python::initialize();
        Python::attach(|py| {
            let pid = std::process::id();

            // A released cursor that outlives a new segment under the same name.
            let reuse_name = format!("vtb-py-own-reuse-{pid}");
            let first = ArrowCursor::write_ipc_to_shm(py, &reuse_name, &ipc_buf, 3).unwrap();
            let norm_reuse = first.shm_name.clone();
            assert!(first.release(py));
            assert!(!first.release(py));
            let second = ArrowCursor::write_ipc_to_shm(py, &reuse_name, &ipc_buf, 3).unwrap();
            drop(first);
            assert!(ACTIVE_ARROW_SHM_REGIONS.contains_key(&norm_reuse));
            assert!(linked(&norm_reuse));
            assert_eq!(second.to_pylist(py).unwrap().len(), 3);
            assert!(second.release(py));
            assert!(!linked(&norm_reuse));

            // A handle attached by name is dropped while the producer still serves the segment.
            let attach_name = format!("vtb-py-own-attach-{pid}");
            let producer = ArrowCursor::write_ipc_to_shm(py, &attach_name, &ipc_buf, 3).unwrap();
            let norm_attach = producer.shm_name.clone();
            let attached = ArrowCursor::new(norm_attach.clone(), producer.byte_len, 3).unwrap();
            assert_eq!(attached.to_pylist(py).unwrap().len(), 3);
            drop(attached);
            assert!(ACTIVE_ARROW_SHM_REGIONS.contains_key(&norm_attach));
            assert!(linked(&norm_attach));

            // An attached handle whose declared length does not fit holds no mapping at all.
            let unbacked = ArrowCursor::new(norm_attach.clone(), 1 << 30, 0).unwrap();
            drop(unbacked);
            assert!(ACTIVE_ARROW_SHM_REGIONS.contains_key(&norm_attach));
            assert!(linked(&norm_attach));

            // An explicit release through an attached handle still releases by name.
            let consumer = ArrowCursor::new(norm_attach.clone(), producer.byte_len, 3).unwrap();
            assert!(consumer.release(py));
            assert!(!ACTIVE_ARROW_SHM_REGIONS.contains_key(&norm_attach));
            assert!(!linked(&norm_attach));
            assert!(!producer.release(py));
        });
    }

    #[test]
    fn arrow_cursor_drop_and_unconsumed_c_stream_release_shm() {
        use std::sync::Arc;

        use arrow_array::{ArrayRef, Int64Array, RecordBatch};
        use arrow_ipc::writer::StreamWriter;
        use vertebra_db::arrow_shm::ACTIVE_ARROW_SHM_REGIONS;

        let batch = RecordBatch::try_from_iter(vec![(
            "id",
            Arc::new(Int64Array::from(vec![10, 20, 30])) as ArrayRef,
        )])
        .unwrap();
        let mut ipc_buf = Vec::new();
        {
            let mut writer = StreamWriter::try_new(&mut ipc_buf, &batch.schema()).unwrap();
            writer.write(&batch).unwrap();
            writer.finish().unwrap();
        }

        Python::initialize();
        Python::attach(|py| {
            let pid = std::process::id();
            let drop_name = format!("vtb-py-drop-shm-{pid}");
            let drop_cursor = ArrowCursor::write_ipc_to_shm(py, &drop_name, &ipc_buf, 3).unwrap();
            let norm_drop = drop_cursor.shm_name.clone();
            assert!(ACTIVE_ARROW_SHM_REGIONS.contains_key(&norm_drop));
            let cloned = drop_cursor.clone();
            drop(cloned);
            assert!(ACTIVE_ARROW_SHM_REGIONS.contains_key(&norm_drop));
            assert_eq!(drop_cursor.to_pylist(py).unwrap().len(), 3);
            drop(drop_cursor);
            assert!(!ACTIVE_ARROW_SHM_REGIONS.contains_key(&norm_drop));
            #[cfg(target_os = "linux")]
            assert!(!std::path::Path::new(&format!("/dev/shm{norm_drop}")).exists());

            let stream_name = format!("vtb-py-stream-drop-{pid}");
            let stream_cursor =
                ArrowCursor::write_ipc_to_shm(py, &stream_name, &ipc_buf, 3).unwrap();
            let norm_stream = stream_cursor.shm_name.clone();
            assert!(ACTIVE_ARROW_SHM_REGIONS.contains_key(&norm_stream));
            let unconsumed_capsule = stream_cursor.__arrow_c_stream__(py, None).unwrap();
            drop(stream_cursor);
            assert!(!ACTIVE_ARROW_SHM_REGIONS.contains_key(&norm_stream));
            #[cfg(target_os = "linux")]
            assert!(!std::path::Path::new(&format!("/dev/shm{norm_stream}")).exists());
            drop(unconsumed_capsule);

            let cap_name = format!("vtb-py-cap-drop-{pid}");
            let (norm_cap, byte_len, shm_cap) =
                ArrowCursor::_allocate_shm_capsule(py, &cap_name, &ipc_buf).unwrap();
            #[cfg(target_os = "linux")]
            let expected_cap_path = std::path::PathBuf::from(format!("/dev/shm{norm_cap}"));
            let cap_cursor =
                ArrowCursor::_from_shm_capsule(py, Some(norm_cap), byte_len, 3, &shm_cap).unwrap();
            let cap_stream = cap_cursor.__arrow_c_stream__(py, None).unwrap();
            drop(cap_cursor);
            #[cfg(target_os = "linux")]
            assert!(!expected_cap_path.exists());
            drop(cap_stream);
        });
    }
}
