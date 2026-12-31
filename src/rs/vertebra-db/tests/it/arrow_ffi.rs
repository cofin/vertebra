use std::io::Cursor;
use std::sync::Arc;

use arrow_array::ffi_stream::{FFI_ArrowArrayStream, RecordBatchStreamReader};
use arrow_array::{
    Decimal128Array, Int64Array, RecordBatch, RecordBatchIterator, RecordBatchReader, StringArray,
    StringViewArray, TimestampMicrosecondArray,
};
use arrow_ipc::reader::StreamReader;
use arrow_ipc::writer::{FileWriter, StreamWriter};
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use vertebra_db::arrow_ffi::{
    ArrowFfiInput, decode_arrow_ipc, project_record_batch, record_batch_logical_memory_size,
    resolve_column_indices, unpack_dictionary_batch,
};

fn build_12_column_batch(num_rows: usize) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new(
            "ts",
            DataType::Timestamp(TimeUnit::Microsecond, None),
            false,
        ),
        Field::new("c1", DataType::Utf8, false),
        Field::new("c2", DataType::Utf8, false),
        Field::new("c3", DataType::Utf8, false),
        Field::new("c4", DataType::Utf8, false),
        Field::new("c5", DataType::Utf8, false),
        Field::new("c6", DataType::Utf8, false),
        Field::new("c7", DataType::Utf8, false),
        Field::new("n1", DataType::Decimal128(18, 4), false),
        Field::new("n2", DataType::Decimal128(18, 4), false),
        Field::new("n3", DataType::Decimal128(18, 4), false),
    ]));

    let ids = Int64Array::from_iter_values(0..num_rows as i64);
    let ts = TimestampMicrosecondArray::from_iter_values((0..num_rows as i64).map(|i| i * 1_000));
    let wide = "x".repeat(256);
    let make_str = || StringArray::from_iter_values(std::iter::repeat_n(wide.as_str(), num_rows));
    let make_dec = || {
        Decimal128Array::from_iter_values((0..num_rows as i128).map(|i| i * 10_000 + 1234))
            .with_precision_and_scale(18, 4)
            .expect("decimal array")
    };

    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(ids),
            Arc::new(ts),
            Arc::new(make_str()),
            Arc::new(make_str()),
            Arc::new(make_str()),
            Arc::new(make_str()),
            Arc::new(make_str()),
            Arc::new(make_str()),
            Arc::new(make_str()),
            Arc::new(make_dec()),
            Arc::new(make_dec()),
            Arc::new(make_dec()),
        ],
    )
    .expect("record batch")
}

#[test]
fn logical_memory_size_does_not_overcount_shared_ipc_buffers() {
    let batch = build_12_column_batch(2_000);
    let mut ipc_bytes = Vec::new();
    {
        let mut writer =
            StreamWriter::try_new(&mut ipc_bytes, batch.schema().as_ref()).expect("ipc writer");
        writer.write(&batch).expect("write batch");
        writer.finish().expect("finish ipc");
    }

    let mut reader =
        StreamReader::try_new(Cursor::new(ipc_bytes.as_slice()), None).expect("ipc stream reader");
    let decoded = reader.next().expect("one batch").expect("decoded batch");

    let inflated = decoded.get_array_memory_size();
    let logical = record_batch_logical_memory_size(&decoded).expect("logical size");

    assert!(
        inflated > ipc_bytes.len() * 10,
        "expected arrow-rs get_array_memory_size to overcount shared IPC buffers: inflated={inflated}, ipc_len={}",
        ipc_bytes.len()
    );
    assert!(
        logical <= ipc_bytes.len(),
        "logical memory size should stay bounded by the IPC payload: logical={logical}, ipc_len={}",
        ipc_bytes.len()
    );
    assert!(
        logical >= 2_000 * (8 + 8 + 7 * 256 + 3 * 16),
        "logical memory size must include all column payload bytes: logical={logical}"
    );
}

#[test]
fn logical_memory_size_handles_utf8_view_shared_ipc_buffers() {
    let num_rows = 1_000;
    let payload = "long-string-exceeding-12-bytes-inline-view-threshold".repeat(4);
    let schema = Arc::new(Schema::new(vec![
        Field::new("v1", DataType::Utf8View, false),
        Field::new("v2", DataType::Utf8View, false),
        Field::new("v3", DataType::Utf8View, false),
        Field::new("v4", DataType::Utf8View, false),
    ]));
    let make_view =
        || StringViewArray::from_iter_values(std::iter::repeat_n(payload.as_str(), num_rows));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(make_view()),
            Arc::new(make_view()),
            Arc::new(make_view()),
            Arc::new(make_view()),
        ],
    )
    .expect("view batch");

    let mut ipc_bytes = Vec::new();
    {
        let mut writer =
            StreamWriter::try_new(&mut ipc_bytes, batch.schema().as_ref()).expect("ipc writer");
        writer.write(&batch).expect("write view batch");
        writer.finish().expect("finish ipc");
    }

    let mut reader =
        StreamReader::try_new(Cursor::new(ipc_bytes.as_slice()), None).expect("ipc stream reader");
    let decoded = reader.next().expect("batch").expect("decoded view batch");

    let logical = record_batch_logical_memory_size(&decoded).expect("logical size");
    assert!(
        logical <= ipc_bytes.len(),
        "Utf8View logical size overcounted shared IPC buffer: logical={logical}, ipc_len={}",
        ipc_bytes.len()
    );
}

#[test]
fn arrow_ffi_input_streams_and_projects_columns() {
    let batch = build_12_column_batch(16);
    let schema = batch.schema();
    let reader: Box<dyn RecordBatchReader + Send> = Box::new(RecordBatchIterator::new(
        vec![Ok(batch)],
        Arc::clone(&schema),
    ));
    let mut ffi_stream = FFI_ArrowArrayStream::new(reader);
    // SAFETY: `ffi_stream` was freshly initialized by `FFI_ArrowArrayStream::new`.
    let stream_reader =
        unsafe { RecordBatchStreamReader::from_raw(&raw mut ffi_stream) }.expect("stream reader");
    let mut input = ArrowFfiInput::from_stream(stream_reader);

    let (names, indices) = resolve_column_indices(
        input.schema().as_ref(),
        Some(&["n2".to_string(), "id".to_string()]),
    )
    .expect("resolve columns");
    assert_eq!(names, vec!["n2", "id"]);
    assert_eq!(indices, vec![10, 0]);

    let received = input.next().expect("one batch").expect("valid batch");
    assert!(input.next().is_none());
    let projected = project_record_batch(&received, &indices).expect("project");
    assert_eq!(projected.num_columns(), 2);
    assert_eq!(projected.num_rows(), 16);
    assert_eq!(projected.schema().field(0).name(), "n2");
    assert_eq!(projected.schema().field(1).name(), "id");
}

#[test]
fn unpack_dictionary_batch_expands_dictionary_columns() {
    use arrow_array::types::Int16Type;
    use arrow_array::{Array, DictionaryArray};

    let dict: DictionaryArray<Int16Type> = vec![Some("red"), None, Some("blue"), Some("red")]
        .into_iter()
        .collect();
    let ids = Int64Array::from(vec![1, 2, 3, 4]);
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("color", dict.data_type().clone(), true),
    ]));
    let batch = RecordBatch::try_new(schema, vec![Arc::new(ids), Arc::new(dict)]).expect("batch");
    let unpacked = unpack_dictionary_batch(&batch).expect("unpack");
    assert_eq!(unpacked.schema().field(1).data_type(), &DataType::Utf8);
    let colors = unpacked
        .column(1)
        .as_any()
        .downcast_ref::<StringArray>()
        .expect("utf8");
    assert_eq!(colors.value(0), "red");
    assert!(colors.is_null(1));
    assert_eq!(colors.value(2), "blue");
    assert_eq!(colors.value(3), "red");
}

fn build_sample_batch() -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("label", DataType::Utf8, true),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![10, 20, 30])),
            Arc::new(StringArray::from(vec![Some("alpha"), None, Some("gamma")])),
        ],
    )
    .expect("sample batch")
}

fn encode_stream_bytes(batch: &RecordBatch) -> Vec<u8> {
    let mut out = Vec::new();
    let mut writer = StreamWriter::try_new(&mut out, batch.schema().as_ref()).expect("writer");
    writer.write(batch).expect("write batch");
    writer.finish().expect("finish stream");
    out
}

fn encode_file_bytes(batch: &RecordBatch) -> Vec<u8> {
    let mut out = Vec::new();
    let mut writer = FileWriter::try_new(&mut out, batch.schema().as_ref()).expect("file writer");
    writer.write(batch).expect("write batch");
    writer.finish().expect("finish file");
    out
}

#[test]
fn decode_arrow_ipc_handles_stream_file_empty_and_errors() {
    let batch = build_sample_batch();

    let mut empty = decode_arrow_ipc(b"").expect("empty input");
    assert!(empty.schema().fields().is_empty());
    assert!(empty.next().is_none());

    let stream_bytes = encode_stream_bytes(&batch);
    let mut stream_input = decode_arrow_ipc(&stream_bytes).expect("decode stream");
    assert_eq!(stream_input.schema().fields().len(), 2);
    let decoded_stream = stream_input.next().expect("stream batch").expect("ok");
    assert_eq!(decoded_stream, batch);
    assert!(stream_input.next().is_none());

    let file_bytes = encode_file_bytes(&batch);
    assert!(file_bytes.starts_with(b"ARROW1"));
    let mut file_input = decode_arrow_ipc(&file_bytes).expect("decode file");
    assert_eq!(file_input.schema().fields().len(), 2);
    let decoded_file = file_input.next().expect("file batch").expect("ok");
    assert_eq!(decoded_file, batch);
    assert!(file_input.next().is_none());

    let bad_stream = decode_arrow_ipc(b"not-valid-arrow-ipc").expect_err("corrupt stream");
    assert!(
        bad_stream.starts_with("invalid Arrow IPC stream:")
            || bad_stream.starts_with("corrupt Arrow IPC stream:"),
        "unexpected error: {bad_stream}"
    );

    let bad_file = decode_arrow_ipc(b"ARROW1\0\0truncated").expect_err("corrupt file");
    assert!(
        bad_file.starts_with("invalid Arrow IPC file:"),
        "unexpected error: {bad_file}"
    );
}

#[cfg(feature = "arrow-shm")]
#[test]
fn decode_arrow_ipc_or_vtbarrow_handles_framed_unframed_empty_and_truncated() {
    use vertebra_db::arrow_ffi::decode_arrow_ipc_or_vtbarrow;
    use vertebra_db::arrow_shm::{SHM_ARROW_MAGIC, ShmArrowFrameHeader};

    let batch = build_sample_batch();

    let mut empty = decode_arrow_ipc_or_vtbarrow(b"").expect("empty input");
    assert!(empty.schema().fields().is_empty());
    assert!(empty.next().is_none());

    let stream_bytes = encode_stream_bytes(&batch);
    let mut unframed_stream = decode_arrow_ipc_or_vtbarrow(&stream_bytes).expect("unframed stream");
    assert_eq!(unframed_stream.next().expect("batch").expect("ok"), batch);

    let file_bytes = encode_file_bytes(&batch);
    let mut unframed_file = decode_arrow_ipc_or_vtbarrow(&file_bytes).expect("unframed file");
    assert_eq!(unframed_file.next().expect("batch").expect("ok"), batch);

    let header = ShmArrowFrameHeader {
        magic: *SHM_ARROW_MAGIC,
        byte_len: stream_bytes.len() as u64,
    };
    let mut framed = Vec::with_capacity(ShmArrowFrameHeader::SIZE + stream_bytes.len() + 4);
    framed.extend_from_slice(&header.to_bytes());
    framed.extend_from_slice(&stream_bytes);
    framed.extend_from_slice(&[0u8; 4]);
    let mut decoded_vtbarrow = decode_arrow_ipc_or_vtbarrow(&framed).expect("decode VTBARROW");
    assert_eq!(decoded_vtbarrow.next().expect("batch").expect("ok"), batch);
    assert!(decoded_vtbarrow.next().is_none());

    let zero_header = ShmArrowFrameHeader {
        magic: *SHM_ARROW_MAGIC,
        byte_len: 0,
    };
    let mut empty_vtbarrow =
        decode_arrow_ipc_or_vtbarrow(&zero_header.to_bytes()).expect("empty VTBARROW");
    assert!(empty_vtbarrow.schema().fields().is_empty());
    assert!(empty_vtbarrow.next().is_none());

    let short_header = decode_arrow_ipc_or_vtbarrow(b"VTBARROW123").expect_err("short header");
    assert!(
        short_header.contains("ShmArrowFrameHeader"),
        "unexpected error: {short_header}"
    );

    let truncated_header = ShmArrowFrameHeader {
        magic: *SHM_ARROW_MAGIC,
        byte_len: (stream_bytes.len() + 64) as u64,
    };
    let mut truncated = Vec::new();
    truncated.extend_from_slice(&truncated_header.to_bytes());
    truncated.extend_from_slice(&stream_bytes);
    let trunc_err = decode_arrow_ipc_or_vtbarrow(&truncated).expect_err("truncated frame");
    assert!(
        trunc_err.contains("VTBARROW frame declares"),
        "unexpected error: {trunc_err}"
    );

    let overflow_header = ShmArrowFrameHeader {
        magic: *SHM_ARROW_MAGIC,
        byte_len: u64::MAX,
    };
    let overflow_err =
        decode_arrow_ipc_or_vtbarrow(&overflow_header.to_bytes()).expect_err("overflow frame");
    assert!(
        overflow_err.contains("VTBARROW frame"),
        "unexpected error: {overflow_err}"
    );
}
