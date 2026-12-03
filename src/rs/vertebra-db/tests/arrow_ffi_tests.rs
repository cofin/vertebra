use std::io::Cursor;
use std::sync::Arc;

use arrow_array::ffi_stream::{FFI_ArrowArrayStream, RecordBatchStreamReader};
use arrow_array::{
    Decimal128Array, Int64Array, RecordBatch, RecordBatchIterator, RecordBatchReader, StringArray,
    StringViewArray, TimestampMicrosecondArray,
};
use arrow_ipc::reader::StreamReader;
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{DataType, Field, Schema, TimeUnit};
use vertebra_db::arrow_ffi::{
    ArrowFfiInput, project_record_batch, record_batch_logical_memory_size, resolve_column_indices,
    unpack_dictionary_batch,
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
        vec![Ok(batch.clone())],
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
