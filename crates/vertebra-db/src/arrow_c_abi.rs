//! Pure-Rust Arrow C Data Interface, C Stream Interface, and raw Arrow IPC [`Bytes`] boundaries.
//!
//! Compiles under `--no-default-features --features arrow-ffi` with zero `pyo3` dependencies so
//! downstream Rust crates (including consumers pinned to different `arrow-*` major versions) can
//! exchange Arrow batches and streams across ABI or wire boundaries without coupling to Vertebra's
//! internal Arrow crate version.

use std::io::{self, Cursor};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};

pub use arrow_array::ffi::{FFI_ArrowArray, FFI_ArrowSchema};
use arrow_array::ffi::{from_ffi_and_data_type, to_ffi};
pub use arrow_array::ffi_stream::FFI_ArrowArrayStream;
use arrow_array::ffi_stream::RecordBatchStreamReader;
use arrow_array::{Array, RecordBatch, RecordBatchOptions, RecordBatchReader, StructArray};
use arrow_ipc::reader::StreamReader;
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{ArrowError, DataType, Field, Schema, SchemaRef};
use bytes::Bytes;

use crate::arrow_ffi::{ipc_panic_message, scan_arrow_ipc_stream};
use crate::arrow_stream::{ArrowStreamBlockingReader, ArrowStreamSource, ArrowStreamSourceExt};
use crate::cancel::TransportError;

fn map_arrow_stream_error(err: ArrowError) -> TransportError {
    match err {
        ArrowError::ExternalError(boxed) => match boxed.downcast::<TransportError>() {
            Ok(transport) => *transport,
            Err(other) => TransportError::Io(io::Error::other(other.to_string())),
        },
        ArrowError::CDataInterface(msg) | ArrowError::SchemaError(msg) => {
            TransportError::InvalidConfig(msg)
        }
        other => TransportError::Io(io::Error::other(other.to_string())),
    }
}

/// Export a [`RecordBatch`] across the Arrow C Data Interface as an `(FFI_ArrowArray, FFI_ArrowSchema)`
/// pair, preserving both field-level metadata and top-level [`Schema`] metadata.
pub fn export_record_batch_ffi(
    batch: &RecordBatch,
) -> Result<(FFI_ArrowArray, FFI_ArrowSchema), TransportError> {
    let schema = batch.schema();
    let struct_array = if batch.num_columns() == 0 {
        StructArray::new_empty_fields(batch.num_rows(), None)
    } else {
        StructArray::from(batch.clone())
    };
    let array_data = struct_array.into_data();
    let (ffi_array, _discarded_schema) = to_ffi(&array_data).map_err(|err| {
        TransportError::InvalidConfig(format!(
            "failed to export RecordBatch to Arrow C array: {err}"
        ))
    })?;

    let root_field = Field::new("", DataType::Struct(schema.fields().clone()), false)
        .with_metadata(schema.metadata().clone());
    let ffi_schema = FFI_ArrowSchema::try_from(&root_field).map_err(|err| {
        TransportError::InvalidConfig(format!(
            "failed to export RecordBatch schema to Arrow C schema: {err}"
        ))
    })?;
    Ok((ffi_array, ffi_schema))
}

/// Import a [`RecordBatch`] from an Arrow C Data Interface `(FFI_ArrowArray, &FFI_ArrowSchema)`
/// pair, rejecting already-released structs and non-`Struct` top-level schemas while preserving
/// top-level schema metadata and zero-column row counts.
pub fn import_record_batch_ffi(
    array: FFI_ArrowArray,
    schema: &FFI_ArrowSchema,
) -> Result<RecordBatch, TransportError> {
    if array.is_released() {
        return Err(TransportError::InvalidConfig(
            "Arrow C array has already been released".to_string(),
        ));
    }
    if schema.release().is_none() {
        return Err(TransportError::InvalidConfig(
            "Arrow C schema has already been released".to_string(),
        ));
    }

    let root_field = Field::try_from(schema).map_err(|err| {
        TransportError::InvalidConfig(format!("failed to parse Arrow C schema: {err}"))
    })?;
    let DataType::Struct(fields) = root_field.data_type().clone() else {
        return Err(TransportError::InvalidConfig(format!(
            "Arrow C array must have a top-level Struct schema (RecordBatch), got {}",
            root_field.data_type()
        )));
    };
    let arrow_schema = Arc::new(Schema::new_with_metadata(
        fields.clone(),
        root_field.metadata().clone(),
    ));

    // SAFETY: `array` is verified unreleased and `fields` was parsed directly from its paired
    // unreleased `FFI_ArrowSchema`. Ownership of `array` transfers into `from_ffi_and_data_type`.
    let array_data =
        unsafe { from_ffi_and_data_type(array, DataType::Struct(fields)) }.map_err(|err| {
            TransportError::InvalidConfig(format!("failed to import Arrow C array: {err}"))
        })?;
    let row_count = array_data.len();
    let columns = StructArray::from(array_data).into_parts().1;

    RecordBatch::try_new_with_options(
        arrow_schema,
        columns,
        &RecordBatchOptions::new().with_row_count(Some(row_count)),
    )
    .map_err(|err| {
        TransportError::InvalidConfig(format!(
            "failed to construct RecordBatch from Arrow C array: {err}"
        ))
    })
}

/// Export a boxed [`ArrowStreamSource`] across the Arrow C Stream Interface (`FFI_ArrowArrayStream`).
///
/// Dropping the returned `FFI_ArrowArrayStream` (even before exhaustion) invokes its C `release`
/// callback and drops the underlying [`ArrowStreamSource`].
#[must_use]
pub fn export_stream_ffi(source: Box<dyn ArrowStreamSource>) -> FFI_ArrowArrayStream {
    let reader = ArrowStreamBlockingReader::new(source);
    FFI_ArrowArrayStream::new(Box::new(reader))
}

struct FfiArrowStreamSource {
    schema: SchemaRef,
    reader: RecordBatchStreamReader,
    exhausted: bool,
}

impl ArrowStreamSource for FfiArrowStreamSource {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn poll_next_batch(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
    ) -> Poll<Option<Result<RecordBatch, TransportError>>> {
        if self.exhausted {
            return Poll::Ready(None);
        }
        match self.reader.next() {
            Some(Ok(batch)) => Poll::Ready(Some(Ok(batch))),
            Some(Err(err)) => Poll::Ready(Some(Err(map_arrow_stream_error(err)))),
            None => {
                self.exhausted = true;
                Poll::Ready(None)
            }
        }
    }
}

/// Import an [`FFI_ArrowArrayStream`] into a boxed pure-Rust [`ArrowStreamSource`].
///
/// Rejects empty/released C stream structs cleanly with [`TransportError::InvalidConfig`].
pub fn import_stream_ffi(
    stream: FFI_ArrowArrayStream,
) -> Result<Box<dyn ArrowStreamSource>, TransportError> {
    let reader = RecordBatchStreamReader::try_new(stream).map_err(|err| {
        TransportError::InvalidConfig(format!("failed to import Arrow C stream: {err}"))
    })?;
    let schema = reader.schema();
    Ok(Box::new(FfiArrowStreamSource {
        schema,
        reader,
        exhausted: false,
    }))
}

/// Encode `schema` and `batches` into a raw Arrow IPC stream [`Bytes`] buffer.
pub fn encode_batches_to_ipc_bytes(
    schema: &Schema,
    batches: &[RecordBatch],
) -> Result<Bytes, TransportError> {
    let mut writer = StreamWriter::try_new(Vec::new(), schema).map_err(|err| {
        TransportError::InvalidConfig(format!(
            "failed to initialize Arrow IPC StreamWriter: {err}"
        ))
    })?;
    for batch in batches {
        writer.write(batch).map_err(|err| {
            TransportError::InvalidConfig(format!("failed to encode Arrow IPC RecordBatch: {err}"))
        })?;
    }
    writer.finish().map_err(|err| {
        TransportError::InvalidConfig(format!("failed to finish Arrow IPC stream: {err}"))
    })?;
    let buf = writer.into_inner().map_err(|err| {
        TransportError::InvalidConfig(format!("failed to extract Arrow IPC buffer: {err}"))
    })?;
    Ok(Bytes::from(buf))
}

/// Drain an [`ArrowStreamSource`] into a single raw Arrow IPC stream [`Bytes`] buffer.
pub async fn collect_stream_to_ipc_bytes(
    source: &mut dyn ArrowStreamSource,
) -> Result<Bytes, TransportError> {
    let schema = source.schema();
    let mut writer = StreamWriter::try_new(Vec::new(), schema.as_ref()).map_err(|err| {
        TransportError::InvalidConfig(format!(
            "failed to initialize Arrow IPC StreamWriter: {err}"
        ))
    })?;
    while let Some(batch_res) = source.next_batch().await {
        let batch = batch_res?;
        writer.write(&batch).map_err(|err| {
            TransportError::InvalidConfig(format!("failed to encode Arrow IPC RecordBatch: {err}"))
        })?;
    }
    writer.finish().map_err(|err| {
        TransportError::InvalidConfig(format!("failed to finish Arrow IPC stream: {err}"))
    })?;
    let buf = writer.into_inner().map_err(|err| {
        TransportError::InvalidConfig(format!("failed to extract Arrow IPC buffer: {err}"))
    })?;
    Ok(Bytes::from(buf))
}

struct IpcBytesArrowStreamSource {
    schema: SchemaRef,
    reader: StreamReader<Cursor<Bytes>>,
    exhausted: bool,
}

impl ArrowStreamSource for IpcBytesArrowStreamSource {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn poll_next_batch(
        mut self: Pin<&mut Self>,
        _cx: &mut Context<'_>,
    ) -> Poll<Option<Result<RecordBatch, TransportError>>> {
        if self.exhausted {
            return Poll::Ready(None);
        }
        let next = catch_unwind(AssertUnwindSafe(|| self.reader.next()));
        match next {
            Ok(Some(Ok(batch))) => Poll::Ready(Some(Ok(batch))),
            Ok(Some(Err(err))) => {
                self.exhausted = true;
                Poll::Ready(Some(Err(TransportError::InvalidConfig(format!(
                    "invalid Arrow IPC batch: {err}"
                )))))
            }
            Ok(None) => {
                self.exhausted = true;
                Poll::Ready(None)
            }
            Err(payload) => {
                self.exhausted = true;
                Poll::Ready(Some(Err(TransportError::InvalidConfig(format!(
                    "invalid Arrow IPC stream: decoder panicked: {}",
                    ipc_panic_message(payload.as_ref())
                )))))
            }
        }
    }
}

/// Validate and decode a raw Arrow IPC stream [`Bytes`] buffer into a streaming
/// [`ArrowStreamSource`].
pub fn decode_ipc_bytes_to_stream(
    payload: Bytes,
) -> Result<Box<dyn ArrowStreamSource>, TransportError> {
    scan_arrow_ipc_stream(&payload).map_err(TransportError::InvalidConfig)?;
    let reader = match catch_unwind(AssertUnwindSafe(|| {
        StreamReader::try_new(Cursor::new(payload), None)
    })) {
        Ok(Ok(reader)) => reader,
        Ok(Err(err)) => {
            return Err(TransportError::InvalidConfig(format!(
                "invalid Arrow IPC stream: {err}"
            )));
        }
        Err(payload) => {
            return Err(TransportError::InvalidConfig(format!(
                "invalid Arrow IPC stream: decoder panicked: {}",
                ipc_panic_message(payload.as_ref())
            )));
        }
    };
    let schema = reader.schema();
    Ok(Box::new(IpcBytesArrowStreamSource {
        schema,
        reader,
        exhausted: false,
    }))
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicBool, Ordering};

    use arrow_array::builder::{
        FixedSizeBinaryBuilder, Int32Builder, ListBuilder, MapBuilder, StringBuilder,
    };
    use arrow_array::types::Int32Type;
    use arrow_array::{
        Decimal128Array, DictionaryArray, Int32Array, Int64Array, StringArray,
        TimestampMicrosecondArray,
    };
    use arrow_schema::TimeUnit;

    use super::*;
    use crate::arrow_stream::VecArrowStreamSource;

    struct DropGuardStream {
        inner: VecArrowStreamSource,
        dropped: Arc<AtomicBool>,
    }

    impl Drop for DropGuardStream {
        fn drop(&mut self) {
            self.dropped.store(true, Ordering::SeqCst);
        }
    }

    impl ArrowStreamSource for DropGuardStream {
        fn schema(&self) -> SchemaRef {
            self.inner.schema()
        }

        fn poll_next_batch(
            mut self: Pin<&mut Self>,
            cx: &mut Context<'_>,
        ) -> Poll<Option<Result<RecordBatch, TransportError>>> {
            Pin::new(&mut self.inner).poll_next_batch(cx)
        }
    }

    fn rich_batch() -> RecordBatch {
        let mut uuid_meta = HashMap::new();
        uuid_meta.insert("ARROW:extension:name".to_string(), "arrow.uuid".to_string());

        let mut schema_meta = HashMap::new();
        schema_meta.insert(
            "vertebra.test.origin".to_string(),
            "arrow-c-abi".to_string(),
        );

        let list_field = Arc::new(Field::new("item", DataType::Int32, true));
        let mut list_builder = ListBuilder::new(Int32Builder::new());
        list_builder.values().append_value(1);
        list_builder.values().append_value(2);
        list_builder.append(true);
        list_builder.append(false);
        let list_array = Arc::new(list_builder.finish());

        let struct_fields = vec![
            Arc::new(Field::new("a", DataType::Int32, false)),
            Arc::new(Field::new("b", DataType::Utf8, true)),
        ];
        let struct_array = Arc::new(
            StructArray::try_new(
                struct_fields.clone().into(),
                vec![
                    Arc::new(Int32Array::from(vec![7, 8])),
                    Arc::new(StringArray::from(vec![Some("hi"), None])),
                ],
                None,
            )
            .unwrap(),
        );

        let mut map_builder = MapBuilder::new(None, StringBuilder::new(), Int32Builder::new());
        map_builder.keys().append_value("k1");
        map_builder.values().append_value(100);
        map_builder.append(true).unwrap();
        map_builder.append(true).unwrap();
        let map_array = Arc::new(map_builder.finish());

        let mut uuid_builder = FixedSizeBinaryBuilder::with_capacity(2, 16);
        uuid_builder.append_value([0xAB; 16]).unwrap();
        uuid_builder.append_null();
        let uuid_array = Arc::new(uuid_builder.finish());

        let dict_array: DictionaryArray<Int32Type> =
            vec![Some("alpha"), Some("alpha")].into_iter().collect();

        let schema = Arc::new(Schema::new_with_metadata(
            vec![
                Field::new("id", DataType::Int64, false),
                Field::new("name", DataType::Utf8, true),
                Field::new("amount", DataType::Decimal128(18, 4), true),
                Field::new(
                    "created_at",
                    DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
                    true,
                ),
                Field::new("uuid", DataType::FixedSizeBinary(16), true).with_metadata(uuid_meta),
                Field::new("nums", DataType::List(list_field), true),
                Field::new("nested", DataType::Struct(struct_fields.into()), false),
                Field::new("attrs", map_array.data_type().clone(), true),
                Field::new(
                    "category",
                    DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
                    true,
                ),
            ],
            schema_meta,
        ));

        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec![Some("one"), None])),
                Arc::new(
                    Decimal128Array::from(vec![Some(123_4500_i128), None])
                        .with_precision_and_scale(18, 4)
                        .unwrap(),
                ),
                Arc::new(
                    TimestampMicrosecondArray::from(vec![Some(1_700_000_000_000_000_i64), None])
                        .with_timezone("UTC"),
                ),
                uuid_array,
                list_array,
                struct_array,
                map_array,
                Arc::new(dict_array),
            ],
        )
        .unwrap()
    }

    #[test]
    fn roundtrip_record_batch_ffi_primitives_nested_and_metadata() {
        let original = rich_batch();
        let (ffi_array, ffi_schema) = export_record_batch_ffi(&original).unwrap();
        let restored = import_record_batch_ffi(ffi_array, &ffi_schema).unwrap();
        assert_eq!(restored, original);
        assert_eq!(
            restored.schema().metadata().get("vertebra.test.origin"),
            Some(&"arrow-c-abi".to_string())
        );
        assert_eq!(
            restored
                .schema()
                .field_with_name("uuid")
                .unwrap()
                .metadata()
                .get("ARROW:extension:name"),
            Some(&"arrow.uuid".to_string())
        );

        // Zero-row batch preserves schema metadata.
        let empty = RecordBatch::new_empty(original.schema());
        let (empty_arr, empty_schema) = export_record_batch_ffi(&empty).unwrap();
        let restored_empty = import_record_batch_ffi(empty_arr, &empty_schema).unwrap();
        assert_eq!(restored_empty.num_rows(), 0);
        assert_eq!(restored_empty.schema(), original.schema());

        // Zero-column row-only batch preserves row count and schema metadata.
        let mut meta = HashMap::new();
        meta.insert("row_only".to_string(), "yes".to_string());
        let zero_col_schema = Arc::new(Schema::new_with_metadata(Vec::<Field>::new(), meta));
        let row_only = RecordBatch::try_new_with_options(
            Arc::clone(&zero_col_schema),
            Vec::new(),
            &RecordBatchOptions::new().with_row_count(Some(4)),
        )
        .unwrap();
        let (zc_arr, zc_schema) = export_record_batch_ffi(&row_only).unwrap();
        let restored_zc = import_record_batch_ffi(zc_arr, &zc_schema).unwrap();
        assert_eq!(restored_zc.num_columns(), 0);
        assert_eq!(restored_zc.num_rows(), 4);
        assert_eq!(restored_zc.schema(), zero_col_schema);
    }

    #[tokio::test]
    async fn roundtrip_stream_ffi_multi_batch_and_empty_stream() {
        let b1 = rich_batch();
        let b2 = rich_batch();
        let schema = b1.schema();

        let source = Box::new(VecArrowStreamSource::new(
            Arc::clone(&schema),
            vec![b1.clone(), b2.clone()],
        ));
        let ffi_stream = export_stream_ffi(source);
        let mut imported = import_stream_ffi(ffi_stream).unwrap();
        assert_eq!(imported.schema(), schema);

        let mut got = Vec::new();
        while let Some(res) = imported.next_batch().await {
            got.push(res.unwrap());
        }
        assert_eq!(got, vec![b1, b2]);
        assert!(imported.next_batch().await.is_none());

        // 0-batch stream preserves schema.
        let empty_source = Box::new(VecArrowStreamSource::new(Arc::clone(&schema), Vec::new()));
        let mut empty_imported = import_stream_ffi(export_stream_ffi(empty_source)).unwrap();
        assert_eq!(empty_imported.schema(), schema);
        assert!(empty_imported.next_batch().await.is_none());
    }

    #[tokio::test]
    async fn stream_ffi_early_drop_releases_producer_without_leak() {
        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batches: Vec<RecordBatch> = (0..5)
            .map(|i| {
                RecordBatch::try_new(
                    Arc::clone(&schema),
                    vec![Arc::new(Int64Array::from(vec![i]))],
                )
                .unwrap()
            })
            .collect();

        let dropped = Arc::new(AtomicBool::new(false));
        let producer = Box::new(DropGuardStream {
            inner: VecArrowStreamSource::new(Arc::clone(&schema), batches),
            dropped: Arc::clone(&dropped),
        });

        let ffi_stream = export_stream_ffi(producer);
        let mut imported = import_stream_ffi(ffi_stream).unwrap();
        let first = imported.next_batch().await.unwrap().unwrap();
        assert_eq!(first.num_rows(), 1);
        assert!(!dropped.load(Ordering::SeqCst));

        drop(imported);
        assert!(dropped.load(Ordering::SeqCst));
    }

    #[test]
    fn rejects_released_ffi_and_non_struct_schema() {
        let batch = rich_batch();
        let (valid_arr, valid_schema) = export_record_batch_ffi(&batch).unwrap();

        let err = import_record_batch_ffi(FFI_ArrowArray::empty(), &valid_schema).unwrap_err();
        assert!(matches!(err, TransportError::InvalidConfig(_)));

        let err = import_record_batch_ffi(valid_arr, &FFI_ArrowSchema::empty()).unwrap_err();
        assert!(matches!(err, TransportError::InvalidConfig(_)));

        let err = import_stream_ffi(FFI_ArrowArrayStream::empty())
            .err()
            .expect("empty stream must fail");
        assert!(matches!(err, TransportError::InvalidConfig(_)));

        let prim = Int64Array::from(vec![1, 2, 3]);
        let (prim_arr, prim_schema) = to_ffi(&prim.into_data()).unwrap();
        let err = import_record_batch_ffi(prim_arr, &prim_schema).unwrap_err();
        assert!(matches!(err, TransportError::InvalidConfig(_)));
    }

    #[tokio::test]
    async fn ipc_bytes_roundtrip_and_truncated_rejection() {
        let b1 = rich_batch();
        let b2 = rich_batch();
        let schema = b1.schema();

        let encoded =
            encode_batches_to_ipc_bytes(schema.as_ref(), &[b1.clone(), b2.clone()]).unwrap();
        let mut decoded = decode_ipc_bytes_to_stream(encoded.clone()).unwrap();
        assert_eq!(decoded.schema(), schema);
        let mut out = Vec::new();
        while let Some(res) = decoded.next_batch().await {
            out.push(res.unwrap());
        }
        assert_eq!(out, vec![b1.clone(), b2.clone()]);

        let mut source = VecArrowStreamSource::new(Arc::clone(&schema), vec![b1.clone(), b2]);
        let collected = collect_stream_to_ipc_bytes(&mut source).await.unwrap();
        let mut decoded2 = decode_ipc_bytes_to_stream(collected).unwrap();
        let first = decoded2.next_batch().await.unwrap().unwrap();
        assert_eq!(first, b1);

        assert!(matches!(
            decode_ipc_bytes_to_stream(Bytes::new()),
            Err(TransportError::InvalidConfig(_))
        ));
        assert!(matches!(
            decode_ipc_bytes_to_stream(encoded.slice(..encoded.len() / 2)),
            Err(TransportError::InvalidConfig(_))
        ));
    }
}
