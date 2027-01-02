//! Streaming BSON-to-Arrow IPC `VTBARROW` shared-memory export and pure-Rust [`MongoArrowStream`]
//! preserving zero-row schemas.

use std::collections::VecDeque;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};

use arrow_array::builder::{
    BinaryBuilder, BooleanBuilder, Float64Builder, Int32Builder, Int64Builder, StringBuilder,
    TimestampMicrosecondBuilder,
};
use arrow_array::{ArrayRef, RecordBatch};
use arrow_ipc::writer::StreamWriter;
use arrow_schema::{Schema, SchemaRef};
use bson::{Bson, Document, RawBsonRef, RawDocument, RawDocumentBuf};
use tokio::sync::mpsc;
use vertebra_core::shm::ShmRegion;
use vertebra_db::arrow_shm::ShmArrowStreamWriter;
use vertebra_db::arrow_shm::next_shm_name;
use vertebra_db::{
    ArrowStreamSource, BoxFuture, CancelHandle, ChannelArrowStreamSource, TransportError,
};

use crate::arrow_schema::{
    ArrowColumnType, ArrowFieldSpec, arrow_schema_for, lookup_dotted_raw_field,
};
use crate::cursor::MongoCursorHandle;
use crate::error::MongoError;

/// Default number of rows buffered per flushed Arrow IPC [`RecordBatch`].
pub const DEFAULT_ARROW_BATCH_ROWS: usize = 4_096;

/// Tuple `(shm_name, byte_len, row_count, Arc<ShmRegion>)` matching `construct_py_arrow_cursor`.
pub type ShmArrowBatchPart = (String, usize, usize, Arc<ShmRegion>);

const MONGODB_SHM_PREFIX: &str = "/vtb-mg";
const MONGODB_SHM_SEP: char = '-';
const DEFAULT_SHM_INITIAL_CAPACITY: usize = 64 * 1024;

const MAX_EXACT_F64_INT: i64 = 1_i64 << 53;

fn i64_to_exact_f64(n: i64, col_name: &str) -> Result<f64, MongoError> {
    if !(-MAX_EXACT_F64_INT..=MAX_EXACT_F64_INT).contains(&n) {
        return Err(MongoError::data(format!(
            "Int64 value {n} cannot be represented exactly as Float64 for Arrow column {col_name:?}"
        )));
    }
    Ok(n as f64)
}

/// Allocate the next process-unique POSIX shared-memory name (`/vtb-mg-<pid>-<seq>`).
#[inline]
pub fn next_mongodb_shm_name() -> String {
    next_shm_name(MONGODB_SHM_PREFIX, MONGODB_SHM_SEP)
}

enum ColumnBuilder {
    Utf8(StringBuilder),
    Int32(Int32Builder),
    Int64(Int64Builder),
    Float64(Float64Builder),
    Bool(BooleanBuilder),
    Binary(BinaryBuilder),
    TimestampUsUtc(TimestampMicrosecondBuilder),
    Json(StringBuilder),
}

impl ColumnBuilder {
    fn new(col_type: &ArrowColumnType, capacity: usize) -> Self {
        match col_type {
            ArrowColumnType::Utf8 => {
                Self::Utf8(StringBuilder::with_capacity(capacity, capacity * 16))
            }
            ArrowColumnType::Int32 => Self::Int32(Int32Builder::with_capacity(capacity)),
            ArrowColumnType::Int64 => Self::Int64(Int64Builder::with_capacity(capacity)),
            ArrowColumnType::Float64 => Self::Float64(Float64Builder::with_capacity(capacity)),
            ArrowColumnType::Bool => Self::Bool(BooleanBuilder::with_capacity(capacity)),
            ArrowColumnType::Binary => {
                Self::Binary(BinaryBuilder::with_capacity(capacity, capacity * 16))
            }
            ArrowColumnType::TimestampUsUtc => Self::TimestampUsUtc(
                TimestampMicrosecondBuilder::with_capacity(capacity).with_timezone("UTC"),
            ),
            ArrowColumnType::Json => {
                Self::Json(StringBuilder::with_capacity(capacity, capacity * 32))
            }
        }
    }

    fn append_null(&mut self) {
        match self {
            Self::Utf8(b) | Self::Json(b) => b.append_null(),
            Self::Int32(b) => b.append_null(),
            Self::Int64(b) => b.append_null(),
            Self::Float64(b) => b.append_null(),
            Self::Bool(b) => b.append_null(),
            Self::Binary(b) => b.append_null(),
            Self::TimestampUsUtc(b) => b.append_null(),
        }
    }

    fn append_raw_value(
        &mut self,
        col_name: &str,
        value: Option<RawBsonRef<'_>>,
    ) -> Result<(), MongoError> {
        let Some(val) = value else {
            self.append_null();
            return Ok(());
        };
        if matches!(val, RawBsonRef::Null | RawBsonRef::Undefined) {
            self.append_null();
            return Ok(());
        }

        let coerce_err = |target: &str| {
            MongoError::data(format!(
                "cannot coerce BSON {:?} to {target} for Arrow column {col_name:?}",
                val.element_type()
            ))
        };

        match self {
            Self::Utf8(builder) => match val {
                RawBsonRef::String(s) | RawBsonRef::Symbol(s) | RawBsonRef::JavaScriptCode(s) => {
                    builder.append_value(s);
                }
                RawBsonRef::ObjectId(oid) => builder.append_value(oid.to_hex()),
                RawBsonRef::Decimal128(dec) => builder.append_value(dec.to_string()),
                RawBsonRef::Int32(n) => builder.append_value(n.to_string()),
                RawBsonRef::Int64(n) => builder.append_value(n.to_string()),
                RawBsonRef::Double(f) => builder.append_value(f.to_string()),
                RawBsonRef::Boolean(b) => builder.append_value(if b { "true" } else { "false" }),
                RawBsonRef::DateTime(dt) => builder.append_value(
                    dt.try_to_rfc3339_string()
                        .unwrap_or_else(|_| dt.timestamp_millis().to_string()),
                ),
                RawBsonRef::RegularExpression(re) => {
                    builder.append_value(format!(
                        "/{}/{}",
                        re.pattern.as_str(),
                        re.options.as_str()
                    ));
                }
                RawBsonRef::Timestamp(ts) => {
                    builder.append_value(format!("Timestamp({}, {})", ts.time, ts.increment));
                }
                other => builder.append_value(raw_bson_to_relaxed_extjson_string(other)?),
            },
            Self::Int32(builder) => match val {
                RawBsonRef::Int32(n) => builder.append_value(n),
                RawBsonRef::Int64(n) => {
                    let narrowed = i32::try_from(n).map_err(|_| {
                        MongoError::data(format!(
                            "Int64 value {n} overflows Int32 for Arrow column {col_name:?}"
                        ))
                    })?;
                    builder.append_value(narrowed);
                }
                _ => return Err(coerce_err("Int32")),
            },
            Self::Int64(builder) => match val {
                RawBsonRef::Int64(n) => builder.append_value(n),
                RawBsonRef::Int32(n) => builder.append_value(i64::from(n)),
                _ => return Err(coerce_err("Int64")),
            },
            Self::Float64(builder) => match val {
                RawBsonRef::Double(f) => builder.append_value(f),
                RawBsonRef::Int32(n) => builder.append_value(f64::from(n)),
                RawBsonRef::Int64(n) => builder.append_value(i64_to_exact_f64(n, col_name)?),
                _ => return Err(coerce_err("Float64")),
            },
            Self::Bool(builder) => match val {
                RawBsonRef::Boolean(b) => builder.append_value(b),
                _ => return Err(coerce_err("Bool")),
            },
            Self::Binary(builder) => match val {
                RawBsonRef::Binary(bin) => builder.append_value(bin.bytes),
                RawBsonRef::ObjectId(oid) => builder.append_value(oid.bytes()),
                _ => return Err(coerce_err("Binary")),
            },
            Self::TimestampUsUtc(builder) => match val {
                RawBsonRef::DateTime(dt) => {
                    let micros = dt.timestamp_millis().checked_mul(1_000).ok_or_else(|| {
                        MongoError::data(format!(
                            "BSON DateTime {} ms overflows microsecond timestamp for Arrow column {col_name:?}",
                            dt.timestamp_millis()
                        ))
                    })?;
                    builder.append_value(micros);
                }
                _ => return Err(coerce_err("TimestampUsUtc")),
            },
            Self::Json(builder) => {
                builder.append_value(raw_bson_to_relaxed_extjson_string(val)?);
            }
        }
        Ok(())
    }

    fn finish_array(&mut self) -> ArrayRef {
        match self {
            Self::Utf8(b) | Self::Json(b) => Arc::new(b.finish()),
            Self::Int32(b) => Arc::new(b.finish()),
            Self::Int64(b) => Arc::new(b.finish()),
            Self::Float64(b) => Arc::new(b.finish()),
            Self::Bool(b) => Arc::new(b.finish()),
            Self::Binary(b) => Arc::new(b.finish()),
            Self::TimestampUsUtc(b) => Arc::new(b.finish()),
        }
    }
}

fn raw_bson_to_relaxed_extjson_string(val: RawBsonRef<'_>) -> Result<String, MongoError> {
    let owned = Bson::try_from(val).map_err(MongoError::from)?;
    let ext = owned.into_relaxed_extjson();
    serde_json::to_string(&ext).map_err(|err| {
        MongoError::data(format!("failed to serialize Relaxed Extended JSON: {err}"))
    })
}

/// Streaming exporter writing projected BSON fields directly into an unregistered `VTBARROW`
/// [`ShmArrowStreamWriter`] in fixed-size [`RecordBatch`] frames.
pub struct StreamingArrowExporter {
    specs: Vec<ArrowFieldSpec>,
    schema: Arc<Schema>,
    builders: Vec<ColumnBuilder>,
    stream_writer: StreamWriter<Vec<u8>>,
    shm_writer: ShmArrowStreamWriter,
    batch_rows: usize,
    pending_rows: usize,
}

impl StreamingArrowExporter {
    /// Open a new streaming exporter using [`DEFAULT_ARROW_BATCH_ROWS`] and write the Arrow IPC
    /// schema frame immediately so zero-row streams preserve every declared column.
    pub fn new(specs: Vec<ArrowFieldSpec>) -> Result<Self, MongoError> {
        Self::with_batch_rows(specs, DEFAULT_ARROW_BATCH_ROWS)
    }

    pub(crate) fn with_batch_rows(
        specs: Vec<ArrowFieldSpec>,
        batch_rows: usize,
    ) -> Result<Self, MongoError> {
        if specs.is_empty() {
            return Err(MongoError::config(
                "StreamingArrowExporter requires at least one ArrowFieldSpec",
            ));
        }
        let batch_rows = batch_rows.max(1);
        let schema = Arc::new(arrow_schema_for(&specs));
        let mut stream_writer =
            StreamWriter::try_new(Vec::new(), schema.as_ref()).map_err(|e| {
                MongoError::data(format!("failed to initialize Arrow IPC StreamWriter: {e}"))
            })?;
        let schema_frame = std::mem::take(stream_writer.get_mut());
        let shm_name = next_mongodb_shm_name();
        let shm_writer =
            ShmArrowStreamWriter::create(&shm_name, DEFAULT_SHM_INITIAL_CAPACITY, &schema_frame)
                .map_err(|err| MongoError::operational(err, None, false))?;

        let builders = specs
            .iter()
            .map(|spec| ColumnBuilder::new(&spec.data_type, batch_rows.min(1024)))
            .collect();

        Ok(Self {
            specs,
            schema,
            builders,
            stream_writer,
            shm_writer,
            batch_rows,
            pending_rows: 0,
        })
    }

    /// Extract only the projected fields from `raw_doc` via [`lookup_dotted_raw_field`] without
    /// decoding sibling fields, flushing a [`RecordBatch`] every `batch_rows` rows.
    pub fn push_raw_document(&mut self, raw_doc: &RawDocument) -> Result<(), MongoError> {
        for (spec, builder) in self.specs.iter().zip(self.builders.iter_mut()) {
            let value = lookup_dotted_raw_field(raw_doc, &spec.path)?;
            builder.append_raw_value(&spec.column_name, value)?;
        }
        self.pending_rows += 1;
        if self.pending_rows >= self.batch_rows {
            self.flush_pending()?;
        }
        Ok(())
    }

    /// Append projected fields from an owned [`bson::Document`], flushing every `batch_rows` rows.
    pub fn push_document(&mut self, doc: &Document) -> Result<(), MongoError> {
        let raw = RawDocumentBuf::try_from(doc).map_err(MongoError::from)?;
        self.push_raw_document(raw.as_ref())
    }

    fn flush_pending(&mut self) -> Result<(), MongoError> {
        if self.pending_rows == 0 {
            return Ok(());
        }
        let columns: Vec<ArrayRef> = self
            .builders
            .iter_mut()
            .map(ColumnBuilder::finish_array)
            .collect();
        let batch = RecordBatch::try_new(Arc::clone(&self.schema), columns).map_err(|err| {
            MongoError::data(format!("failed to construct Arrow RecordBatch: {err}"))
        })?;
        self.stream_writer.write(&batch).map_err(|err| {
            MongoError::data(format!(
                "failed to encode Arrow RecordBatch IPC frame: {err}"
            ))
        })?;
        let batch_frame = std::mem::take(self.stream_writer.get_mut());
        self.shm_writer
            .append_ipc_frame(&batch_frame, batch.num_rows())
            .map_err(|err| MongoError::operational(err, None, false))?;
        self.pending_rows = 0;
        Ok(())
    }

    /// Flush remaining buffered rows and finalize the unregistered `VTBARROW` shared-memory region.
    pub fn finish(mut self) -> Result<ShmArrowBatchPart, MongoError> {
        self.flush_pending()?;
        let row_count = self.shm_writer.row_count();
        let (shm_name, byte_len, region) = self
            .shm_writer
            .finish_unregistered()
            .map_err(|err| MongoError::operational(err, None, false))?;
        Ok((shm_name, byte_len, row_count, region))
    }
}

/// Convert a [`MongoError`] into an engine-neutral [`TransportError`].
pub fn mongo_error_to_transport(err: MongoError) -> TransportError {
    match err {
        MongoError::Cancelled { .. } => TransportError::Cancelled,
        MongoError::Interface { message } => {
            if message.contains("closed") || message.contains("shut down") {
                TransportError::Closed
            } else {
                TransportError::InvalidConfig(message)
            }
        }
        MongoError::ImproperConfiguration { message }
        | MongoError::Data { message }
        | MongoError::NotSupported { message, .. }
        | MongoError::Programming { message, .. } => TransportError::InvalidConfig(message),
        MongoError::ConnectionFailure { message, .. } => {
            TransportError::Io(io::Error::new(io::ErrorKind::ConnectionReset, message))
        }
        MongoError::Operational {
            message,
            is_transient,
            ..
        } => {
            if is_transient && message.contains("timed out") {
                TransportError::Io(io::Error::new(io::ErrorKind::TimedOut, message))
            } else {
                TransportError::Io(io::Error::other(message))
            }
        }
        MongoError::AuthFailure { message, .. }
        | MongoError::DuplicateKey { message, .. }
        | MongoError::WriteConflict { message, .. }
        | MongoError::NotFound { message, .. } => TransportError::Io(io::Error::other(message)),
    }
}

/// Out-of-band cancellation handle closing a [`MongoCursorHandle`] so the server cursor is killed.
pub struct MongoCursorCancelHandle {
    cursor: Arc<MongoCursorHandle>,
}

impl MongoCursorCancelHandle {
    /// Wrap a shared [`MongoCursorHandle`] as a [`CancelHandle`].
    #[must_use]
    pub fn new(cursor: Arc<MongoCursorHandle>) -> Self {
        Self { cursor }
    }
}

impl CancelHandle for MongoCursorCancelHandle {
    fn cancel(&self) -> BoxFuture<'_, Result<(), TransportError>> {
        Box::pin(async move {
            self.cursor.close().await;
            Ok(())
        })
    }
}

struct MongoCancelWrapper {
    cancelled: Arc<AtomicBool>,
    inner: Arc<dyn CancelHandle>,
}

impl CancelHandle for MongoCancelWrapper {
    fn cancel(&self) -> BoxFuture<'_, Result<(), TransportError>> {
        self.cancelled.store(true, Ordering::Release);
        Box::pin(async move { self.inner.cancel().await })
    }
}

fn wrap_cancel_handle(
    cancelled: &Arc<AtomicBool>,
    cancel: Option<Arc<dyn CancelHandle>>,
) -> Option<Arc<dyn CancelHandle>> {
    cancel.map(|inner| {
        let wrapped: Arc<dyn CancelHandle> = Arc::new(MongoCancelWrapper {
            cancelled: Arc::clone(cancelled),
            inner,
        });
        wrapped
    })
}

enum MongoArrowStreamInner {
    Channel(ChannelArrowStreamSource),
    Documents {
        specs: Vec<ArrowFieldSpec>,
        builders: Vec<ColumnBuilder>,
        docs: VecDeque<Document>,
        batch_rows: usize,
    },
    RawDocuments {
        specs: Vec<ArrowFieldSpec>,
        builders: Vec<ColumnBuilder>,
        docs: VecDeque<RawDocumentBuf>,
        batch_rows: usize,
    },
}

/// Pure-Rust [`ArrowStreamSource`] streaming bounded Arrow [`RecordBatch`] chunks projected from
/// BSON [`Document`] / [`RawDocumentBuf`] slices or a bounded channel, paired with an optional
/// [`CancelHandle`].
pub struct MongoArrowStream {
    schema: SchemaRef,
    inner: MongoArrowStreamInner,
    cancelled: Arc<AtomicBool>,
    cancel: Option<Arc<dyn CancelHandle>>,
    exhausted: bool,
}

const _: fn() = || {
    fn assert_stream<T: ArrowStreamSource + Send + Unpin>() {}
    assert_stream::<MongoArrowStream>();
};

impl MongoArrowStream {
    /// Wrap a bounded [`mpsc::Receiver`] carrying [`RecordBatch`] values.
    #[must_use]
    pub fn from_channel(
        schema: SchemaRef,
        rx: mpsc::Receiver<Result<RecordBatch, TransportError>>,
        cancel: Option<Arc<dyn CancelHandle>>,
    ) -> Self {
        let cancelled = Arc::new(AtomicBool::new(false));
        let wrapped = wrap_cancel_handle(&cancelled, cancel);
        Self {
            schema: Arc::clone(&schema),
            inner: MongoArrowStreamInner::Channel(ChannelArrowStreamSource::new(schema, rx, None)),
            cancelled,
            cancel: wrapped,
            exhausted: false,
        }
    }

    /// Stream bounded [`RecordBatch`] chunks projected from owned [`bson::Document`] items using
    /// `specs`, preserving the declared schema when `docs` is empty.
    pub fn from_documents(
        specs: Vec<ArrowFieldSpec>,
        docs: impl IntoIterator<Item = Document>,
        batch_rows: usize,
        cancel: Option<Arc<dyn CancelHandle>>,
    ) -> Result<Self, TransportError> {
        if specs.is_empty() {
            return Err(TransportError::InvalidConfig(
                "MongoArrowStream requires at least one ArrowFieldSpec".to_string(),
            ));
        }
        let batch_rows = batch_rows.max(1);
        let schema = Arc::new(arrow_schema_for(&specs));
        let builders = specs
            .iter()
            .map(|spec| ColumnBuilder::new(&spec.data_type, batch_rows.min(1024)))
            .collect();
        let cancelled = Arc::new(AtomicBool::new(false));
        let wrapped = wrap_cancel_handle(&cancelled, cancel);
        Ok(Self {
            schema,
            inner: MongoArrowStreamInner::Documents {
                specs,
                builders,
                docs: docs.into_iter().collect(),
                batch_rows,
            },
            cancelled,
            cancel: wrapped,
            exhausted: false,
        })
    }

    /// Stream bounded [`RecordBatch`] chunks projected directly from [`bson::RawDocumentBuf`]
    /// buffers without decoding unprojected sibling fields.
    pub fn from_raw_documents(
        specs: Vec<ArrowFieldSpec>,
        raw_docs: impl IntoIterator<Item = RawDocumentBuf>,
        batch_rows: usize,
        cancel: Option<Arc<dyn CancelHandle>>,
    ) -> Result<Self, TransportError> {
        if specs.is_empty() {
            return Err(TransportError::InvalidConfig(
                "MongoArrowStream requires at least one ArrowFieldSpec".to_string(),
            ));
        }
        let batch_rows = batch_rows.max(1);
        let schema = Arc::new(arrow_schema_for(&specs));
        let builders = specs
            .iter()
            .map(|spec| ColumnBuilder::new(&spec.data_type, batch_rows.min(1024)))
            .collect();
        let cancelled = Arc::new(AtomicBool::new(false));
        let wrapped = wrap_cancel_handle(&cancelled, cancel);
        Ok(Self {
            schema,
            inner: MongoArrowStreamInner::RawDocuments {
                specs,
                builders,
                docs: raw_docs.into_iter().collect(),
                batch_rows,
            },
            cancelled,
            cancel: wrapped,
            exhausted: false,
        })
    }

    /// Attach or replace the out-of-band [`CancelHandle`] paired with this stream.
    #[must_use]
    pub fn with_cancel(mut self, cancel: Arc<dyn CancelHandle>) -> Self {
        self.cancel = wrap_cancel_handle(&self.cancelled, Some(cancel));
        self
    }

    fn append_raw_doc_to_builders(
        specs: &[ArrowFieldSpec],
        builders: &mut [ColumnBuilder],
        raw_doc: &RawDocument,
    ) -> Result<(), MongoError> {
        for (spec, builder) in specs.iter().zip(builders.iter_mut()) {
            let value = lookup_dotted_raw_field(raw_doc, &spec.path)?;
            builder.append_raw_value(&spec.column_name, value)?;
        }
        Ok(())
    }

    fn finish_builders_batch(
        schema: &SchemaRef,
        builders: &mut [ColumnBuilder],
    ) -> Result<RecordBatch, TransportError> {
        let columns: Vec<ArrayRef> = builders
            .iter_mut()
            .map(ColumnBuilder::finish_array)
            .collect();
        RecordBatch::try_new(Arc::clone(schema), columns).map_err(|err| {
            TransportError::InvalidConfig(format!(
                "failed to construct MongoDB Arrow RecordBatch: {err}"
            ))
        })
    }
}

impl ArrowStreamSource for MongoArrowStream {
    fn schema(&self) -> SchemaRef {
        Arc::clone(&self.schema)
    }

    fn poll_next_batch(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<RecordBatch, TransportError>>> {
        let this = self.get_mut();
        if this.exhausted {
            return Poll::Ready(None);
        }
        if this.cancelled.load(Ordering::Acquire) {
            this.exhausted = true;
            return Poll::Ready(Some(Err(TransportError::Cancelled)));
        }

        match &mut this.inner {
            MongoArrowStreamInner::Channel(channel) => {
                match Pin::new(channel).poll_next_batch(cx) {
                    Poll::Ready(Some(Ok(batch))) => Poll::Ready(Some(Ok(batch))),
                    Poll::Ready(Some(Err(err))) => {
                        this.exhausted = true;
                        Poll::Ready(Some(Err(err)))
                    }
                    Poll::Ready(None) => {
                        this.exhausted = true;
                        Poll::Ready(None)
                    }
                    Poll::Pending => Poll::Pending,
                }
            }
            MongoArrowStreamInner::Documents {
                specs,
                builders,
                docs,
                batch_rows,
            } => {
                if docs.is_empty() {
                    this.exhausted = true;
                    return Poll::Ready(None);
                }
                let take = (*batch_rows).min(docs.len());
                for _ in 0..take {
                    let doc = docs.pop_front().expect("bounded by docs.len()");
                    let raw = match RawDocumentBuf::try_from(&doc) {
                        Ok(raw) => raw,
                        Err(err) => {
                            this.exhausted = true;
                            return Poll::Ready(Some(Err(mongo_error_to_transport(
                                MongoError::from(err),
                            ))));
                        }
                    };
                    if let Err(err) =
                        Self::append_raw_doc_to_builders(specs, builders, raw.as_ref())
                    {
                        this.exhausted = true;
                        return Poll::Ready(Some(Err(mongo_error_to_transport(err))));
                    }
                }
                match Self::finish_builders_batch(&this.schema, builders) {
                    Ok(batch) => Poll::Ready(Some(Ok(batch))),
                    Err(err) => {
                        this.exhausted = true;
                        Poll::Ready(Some(Err(err)))
                    }
                }
            }
            MongoArrowStreamInner::RawDocuments {
                specs,
                builders,
                docs,
                batch_rows,
            } => {
                if docs.is_empty() {
                    this.exhausted = true;
                    return Poll::Ready(None);
                }
                let take = (*batch_rows).min(docs.len());
                for _ in 0..take {
                    let raw = docs.pop_front().expect("bounded by docs.len()");
                    if let Err(err) =
                        Self::append_raw_doc_to_builders(specs, builders, raw.as_ref())
                    {
                        this.exhausted = true;
                        return Poll::Ready(Some(Err(mongo_error_to_transport(err))));
                    }
                }
                match Self::finish_builders_batch(&this.schema, builders) {
                    Ok(batch) => Poll::Ready(Some(Ok(batch))),
                    Err(err) => {
                        this.exhausted = true;
                        Poll::Ready(Some(Err(err)))
                    }
                }
            }
        }
    }

    fn cancel_handle(&self) -> Option<Arc<dyn CancelHandle>> {
        self.cancel.as_ref().map(Arc::clone)
    }
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;

    use arrow_array::{
        Array, BinaryArray, BooleanArray, Float64Array, Int32Array, Int64Array, StringArray,
        TimestampMicrosecondArray,
    };
    use arrow_ipc::reader::StreamReader;
    use bson::{
        Binary, DateTime, Decimal128, RawDocumentBuf, doc, oid::ObjectId, spec::BinarySubtype,
    };
    use serde_json::{Value as JsonValue, json};
    use vertebra_db::arrow_shm::{SHM_ARROW_MAGIC, ShmArrowFrameHeader};

    use crate::arrow_schema::parse_schema_specs;

    use super::*;

    fn read_batches_from_shm(part: &ShmArrowBatchPart) -> (Arc<Schema>, Vec<RecordBatch>) {
        let (_name, byte_len, _row_count, region) = part;
        // SAFETY: `region` holds an initialized immutable `VTBARROW` frame owned by this test.
        let slice = unsafe { region.as_slice() };
        let header = ShmArrowFrameHeader::from_slice(&slice[..ShmArrowFrameHeader::SIZE])
            .expect("valid VTBARROW header");
        assert_eq!(&header.magic, SHM_ARROW_MAGIC);
        assert_eq!(header.byte_len as usize, *byte_len);

        let payload = &slice[ShmArrowFrameHeader::SIZE..ShmArrowFrameHeader::SIZE + *byte_len];
        let reader = StreamReader::try_new(Cursor::new(payload), None).expect("open StreamReader");
        let schema = reader.schema();
        let batches: Vec<RecordBatch> = reader.map(|res| res.expect("read RecordBatch")).collect();
        (schema, batches)
    }

    #[test]
    fn test_explicit_schema_all_column_types_and_ipc_roundtrip() {
        let specs = parse_schema_specs(&[
            ("s".to_string(), "utf8".to_string()),
            ("i32".to_string(), "int32".to_string()),
            ("i64".to_string(), "int64".to_string()),
            ("f64".to_string(), "float64".to_string()),
            ("b".to_string(), "bool".to_string()),
            ("bin".to_string(), "binary".to_string()),
            ("ts".to_string(), "timestamp_us_utc".to_string()),
            ("j".to_string(), "json".to_string()),
        ])
        .expect("parse schema specs");

        let oid = ObjectId::new();
        let dec: Decimal128 = "12.50".parse().unwrap();
        let dt = DateTime::from_millis(1_700_000_000_123);
        let d1 = doc! {
            "s": oid,
            "i32": 7i32,
            "i64": 9_000_000_000i64,
            "f64": 3.25f64,
            "b": true,
            "bin": Binary { subtype: BinarySubtype::Generic, bytes: vec![1, 2, 3] },
            "ts": dt,
            "j": { "dec": dec, "n": 5i64 },
        };
        let d2 = doc! {
            "s": Bson::Null,
            "i32": Bson::Null,
            "i64": 42i32,
            "f64": 10i32,
            "b": false,
            "bin": oid,
            "ts": Bson::Null,
            "j": Bson::Null,
        };

        let raw1 = RawDocumentBuf::try_from(&d1).unwrap();
        let raw2 = RawDocumentBuf::try_from(&d2).unwrap();

        let mut exporter = StreamingArrowExporter::new(specs).expect("create exporter");
        exporter.push_raw_document(raw1.as_ref()).unwrap();
        exporter.push_raw_document(raw2.as_ref()).unwrap();
        let part = exporter.finish().expect("finish export");
        assert_eq!(part.2, 2);

        let (schema, batches) = read_batches_from_shm(&part);
        assert_eq!(schema.fields().len(), 8);
        assert_eq!(batches.len(), 1);
        let batch = &batches[0];
        assert_eq!(batch.num_rows(), 2);

        let s_col = batch
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(s_col.value(0), oid.to_hex());
        assert!(s_col.is_null(1));

        let i32_col = batch
            .column(1)
            .as_any()
            .downcast_ref::<Int32Array>()
            .unwrap();
        assert_eq!(i32_col.value(0), 7);
        assert!(i32_col.is_null(1));

        let i64_col = batch
            .column(2)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(i64_col.value(0), 9_000_000_000);
        assert_eq!(i64_col.value(1), 42);

        let f64_col = batch
            .column(3)
            .as_any()
            .downcast_ref::<Float64Array>()
            .unwrap();
        assert_eq!(f64_col.value(0), 3.25);
        assert_eq!(f64_col.value(1), 10.0);

        let b_col = batch
            .column(4)
            .as_any()
            .downcast_ref::<BooleanArray>()
            .unwrap();
        assert!(b_col.value(0));
        assert!(!b_col.value(1));

        let bin_col = batch
            .column(5)
            .as_any()
            .downcast_ref::<BinaryArray>()
            .unwrap();
        assert_eq!(bin_col.value(0), &[1, 2, 3]);
        assert_eq!(bin_col.value(1), oid.bytes().as_slice());

        let ts_col = batch
            .column(6)
            .as_any()
            .downcast_ref::<TimestampMicrosecondArray>()
            .unwrap();
        assert_eq!(ts_col.value(0), 1_700_000_000_123_000);
        assert!(ts_col.is_null(1));

        let j_col = batch
            .column(7)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        let parsed_j: JsonValue = serde_json::from_str(j_col.value(0)).unwrap();
        assert_eq!(parsed_j["n"], json!(5));
        assert_eq!(parsed_j["dec"], json!({ "$numberDecimal": "12.50" }));
        assert!(j_col.is_null(1));
    }

    #[test]
    fn test_zero_row_preserves_explicit_schema() {
        let specs = parse_schema_specs(&[
            ("a".to_string(), "int64".to_string()),
            ("b".to_string(), "utf8".to_string()),
            ("c".to_string(), "timestamp_us_utc".to_string()),
        ])
        .unwrap();

        let expected_schema = arrow_schema_for(&specs);
        let exporter = StreamingArrowExporter::new(specs).unwrap();
        let part = exporter.finish().unwrap();
        assert_eq!(part.2, 0);

        let (schema, batches) = read_batches_from_shm(&part);
        assert_eq!(schema.fields(), expected_schema.fields());
        let total_rows: usize = batches.iter().map(RecordBatch::num_rows).sum();
        assert_eq!(total_rows, 0);
    }

    #[test]
    fn test_streaming_multi_batch_flush_and_projection() {
        let specs = parse_schema_specs(&[
            ("id".to_string(), "int64".to_string()),
            ("nested.label".to_string(), "utf8".to_string()),
        ])
        .unwrap();

        let total = 25usize;
        let mut exporter = StreamingArrowExporter::with_batch_rows(specs, 10).unwrap();
        for i in 0..total {
            let doc = doc! {
                "id": i as i64,
                "nested": { "label": format!("row-{i}"), "ignored": "skip" },
                "unprojected_blob": vec![1i32, 2i32, 3i32],
            };
            let raw = RawDocumentBuf::try_from(&doc).unwrap();
            exporter.push_raw_document(raw.as_ref()).unwrap();
        }
        let part = exporter.finish().unwrap();
        assert_eq!(part.2, total);

        let (_schema, batches) = read_batches_from_shm(&part);
        assert_eq!(batches.len(), 3);
        assert_eq!(batches[0].num_rows(), 10);
        assert_eq!(batches[1].num_rows(), 10);
        assert_eq!(batches[2].num_rows(), 5);

        let last_ids = batches[2]
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap();
        assert_eq!(last_ids.value(4), 24);
    }

    #[test]
    fn test_coercion_errors() {
        let i32_spec = parse_schema_specs(&[("x".to_string(), "int32".to_string())]).unwrap();
        let overflow_doc = doc! { "x": i64::from(i32::MAX) + 1 };
        let err = StreamingArrowExporter::new(i32_spec)
            .unwrap()
            .push_document(&overflow_doc)
            .expect_err("Int64 overflow into Int32 must fail");
        assert!(matches!(err, MongoError::Data { .. }));

        let f64_spec = parse_schema_specs(&[("x".to_string(), "float64".to_string())]).unwrap();
        let bad_float = doc! { "x": "not-a-number" };
        let err = StreamingArrowExporter::new(f64_spec)
            .unwrap()
            .push_document(&bad_float)
            .expect_err("string in Float64 must fail");
        assert!(matches!(err, MongoError::Data { .. }));
    }

    #[test]
    fn test_json_column_uses_relaxed_extjson() {
        let specs = parse_schema_specs(&[("payload".to_string(), "json".to_string())]).unwrap();
        let docs = [doc! { "payload": { "n": 5i64 } }];

        let mut doc_exporter = StreamingArrowExporter::new(specs.clone()).unwrap();
        doc_exporter.push_document(&docs[0]).unwrap();
        let doc_part = doc_exporter.finish().unwrap();
        let (_doc_schema, doc_batches) = read_batches_from_shm(&doc_part);
        let col = doc_batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(col.value(0), r#"{"n":5}"#);

        let raw_bytes = [docs[0].to_vec().unwrap()];
        let mut exporter = StreamingArrowExporter::new(specs).unwrap();
        exporter
            .push_raw_document(RawDocument::from_bytes(&raw_bytes[0]).unwrap())
            .unwrap();
        let part = exporter.finish().unwrap();
        let (_schema, batches) = read_batches_from_shm(&part);
        let raw_col = batches[0]
            .column(0)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap();
        assert_eq!(raw_col.value(0), r#"{"n":5}"#);
    }

    #[test]
    fn test_streaming_arrow_exporter_doc_and_raw_parity() {
        let specs = parse_schema_specs(&[
            ("k".to_string(), "utf8".to_string()),
            ("v".to_string(), "int64".to_string()),
        ])
        .unwrap();
        let docs = vec![
            doc! { "k": "alpha", "v": 1i64 },
            doc! { "k": "beta", "v": 2i64 },
        ];
        let raw_docs: Vec<Vec<u8>> = docs.iter().map(|d| d.to_vec().unwrap()).collect();

        let mut doc_exporter = StreamingArrowExporter::new(specs.clone()).unwrap();
        for doc in &docs {
            doc_exporter.push_document(doc).unwrap();
        }
        let from_docs = doc_exporter.finish().unwrap();

        let mut raw_exporter = StreamingArrowExporter::new(specs).unwrap();
        for bytes in &raw_docs {
            raw_exporter
                .push_raw_document(RawDocument::from_bytes(bytes).unwrap())
                .unwrap();
        }
        let from_raw = raw_exporter.finish().unwrap();

        let (schema_d, batches_d) = read_batches_from_shm(&from_docs);
        let (schema_r, batches_r) = read_batches_from_shm(&from_raw);
        assert_eq!(schema_d, schema_r);
        assert_eq!(batches_d, batches_r);
    }

    #[test]
    fn test_shm_name_prefix() {
        let name1 = next_mongodb_shm_name();
        let name2 = next_mongodb_shm_name();
        assert!(name1.starts_with("/vtb-mg-"), "got {name1}");
        assert!(name2.starts_with("/vtb-mg-"), "got {name2}");
        assert_ne!(name1, name2);
        assert!(
            name1.len() <= 31,
            "macOS PSHMNAMLEN limit exceeded: {name1}"
        );
    }

    #[test]
    fn test_float64_rejects_lossy_int64_beyond_2_pow_53() {
        let specs = parse_schema_specs(&[("metric".to_string(), "float64".to_string())]).unwrap();

        let exact_docs = [
            doc! { "metric": (1_i64 << 53) },
            doc! { "metric": -(1_i64 << 53) },
        ];
        let mut exporter = StreamingArrowExporter::new(specs.clone()).unwrap();
        for exact_doc in &exact_docs {
            exporter
                .push_document(exact_doc)
                .expect("exact ±2^53 succeeds");
        }
        let part = exporter.finish().expect("exact ±2^53 finish succeeds");
        let (_schema, batches) = read_batches_from_shm(&part);
        assert_eq!(batches[0].num_rows(), 2);

        for lossy in [i64::MAX, i64::MIN, (1_i64 << 53) + 1, -(1_i64 << 53) - 1] {
            let lossy_doc = doc! { "metric": lossy };
            let err = StreamingArrowExporter::new(specs.clone())
                .unwrap()
                .push_document(&lossy_doc)
                .expect_err("lossy Int64->Float64 must fail for Bson");
            assert!(matches!(err, MongoError::Data { .. }));

            let mut raw_builder = ColumnBuilder::new(&ArrowColumnType::Float64, 4);
            let raw_err = raw_builder
                .append_raw_value("metric", Some(RawBsonRef::Int64(lossy)))
                .expect_err("lossy Int64->Float64 must fail for RawBson");
            assert!(matches!(raw_err, MongoError::Data { .. }));
        }
    }

    struct FlagCancel {
        fired: Arc<AtomicBool>,
    }

    impl CancelHandle for FlagCancel {
        fn cancel(&self) -> BoxFuture<'_, Result<(), TransportError>> {
            self.fired.store(true, Ordering::SeqCst);
            Box::pin(async { Ok(()) })
        }
    }

    #[tokio::test]
    async fn mongo_arrow_stream_chunks_documents_raw_documents_and_channel() {
        use vertebra_db::ArrowStreamSourceExt as _;

        let specs = parse_schema_specs(&[
            ("id".to_string(), "int64".to_string()),
            ("nested.label".to_string(), "utf8".to_string()),
        ])
        .expect("specs");

        let docs: Vec<Document> = (0..5)
            .map(|i| {
                doc! {
                    "id": i as i64,
                    "nested": { "label": format!("row-{i}"), "ignored": true },
                    "extra": "skip",
                }
            })
            .collect();
        let raw_docs: Vec<RawDocumentBuf> = docs
            .iter()
            .map(|d| RawDocumentBuf::try_from(d).expect("raw"))
            .collect();

        let mut doc_stream =
            MongoArrowStream::from_documents(specs.clone(), docs, 2, None).expect("doc stream");
        let schema = doc_stream.schema();
        assert_eq!(schema.fields().len(), 2);
        assert!(doc_stream.cancel_handle().is_none());

        let mut doc_batches = Vec::new();
        while let Some(batch) = doc_stream.next_batch().await {
            doc_batches.push(batch.expect("batch"));
        }
        assert_eq!(doc_batches.len(), 3);
        assert_eq!(doc_batches[0].num_rows(), 2);
        assert_eq!(doc_batches[1].num_rows(), 2);
        assert_eq!(doc_batches[2].num_rows(), 1);
        assert!(doc_stream.next_batch().await.is_none());

        let mut raw_stream =
            MongoArrowStream::from_raw_documents(specs, raw_docs, 2, None).expect("raw stream");
        let mut raw_batches = Vec::new();
        while let Some(batch) = raw_stream.next_batch().await {
            raw_batches.push(batch.expect("raw batch"));
        }
        assert_eq!(raw_batches, doc_batches);

        let last_labels = raw_batches[2]
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("utf8");
        assert_eq!(last_labels.value(0), "row-4");

        // Channel-backed stream.
        let (tx, rx) = mpsc::channel(2);
        tx.send(Ok(doc_batches[0].clone())).await.expect("send 0");
        tx.send(Ok(doc_batches[2].clone())).await.expect("send 2");
        drop(tx);
        let mut chan_stream = MongoArrowStream::from_channel(Arc::clone(&schema), rx, None);
        assert_eq!(chan_stream.schema(), schema);
        assert_eq!(
            chan_stream
                .next_batch()
                .await
                .expect("b0")
                .expect("ok")
                .num_rows(),
            2
        );
        assert_eq!(
            chan_stream
                .next_batch()
                .await
                .expect("b1")
                .expect("ok")
                .num_rows(),
            1
        );
        assert!(chan_stream.next_batch().await.is_none());
    }

    #[tokio::test]
    async fn mongo_arrow_stream_zero_row_preserves_schema() {
        use vertebra_db::ArrowStreamSourceExt as _;

        let specs = parse_schema_specs(&[
            ("a".to_string(), "int64".to_string()),
            ("b".to_string(), "timestamp_us_utc".to_string()),
        ])
        .expect("specs");
        let expected = Arc::new(arrow_schema_for(&specs));

        let mut empty_docs =
            MongoArrowStream::from_documents(specs.clone(), Vec::new(), 4, None).expect("empty");
        assert_eq!(empty_docs.schema(), expected);
        assert!(empty_docs.next_batch().await.is_none());

        let mut empty_raw =
            MongoArrowStream::from_raw_documents(specs, Vec::new(), 4, None).expect("empty raw");
        assert_eq!(empty_raw.schema(), expected);
        assert!(empty_raw.next_batch().await.is_none());

        assert!(matches!(
            MongoArrowStream::from_documents(Vec::new(), Vec::new(), 4, None),
            Err(TransportError::InvalidConfig(_))
        ));
        assert!(matches!(
            MongoArrowStream::from_raw_documents(Vec::new(), Vec::new(), 4, None),
            Err(TransportError::InvalidConfig(_))
        ));
    }

    #[tokio::test]
    async fn mongo_arrow_stream_rejects_invalid_coercion_and_maps_errors() {
        use vertebra_db::ArrowStreamSourceExt as _;

        let specs = parse_schema_specs(&[("x".to_string(), "int32".to_string())]).expect("specs");
        let bad_doc = doc! { "x": i64::from(i32::MAX) + 1 };
        let mut bad_stream =
            MongoArrowStream::from_documents(specs.clone(), vec![bad_doc], 2, None).expect("init");
        let err = bad_stream
            .next_batch()
            .await
            .expect("error item")
            .expect_err("overflow must fail");
        assert!(matches!(err, TransportError::InvalidConfig(_)));
        assert!(bad_stream.next_batch().await.is_none());

        let raw_bad = RawDocumentBuf::try_from(&doc! { "x": "not-an-int" }).expect("raw");
        let mut bad_raw =
            MongoArrowStream::from_raw_documents(specs, vec![raw_bad], 2, None).expect("init");
        assert!(matches!(
            bad_raw.next_batch().await.expect("err"),
            Err(TransportError::InvalidConfig(_))
        ));

        assert!(matches!(
            mongo_error_to_transport(MongoError::Cancelled {
                message: "interrupted".into(),
                vendor_code: Some(11601),
            }),
            TransportError::Cancelled
        ));
        assert!(matches!(
            mongo_error_to_transport(MongoError::interface("MongoDB cursor is closed")),
            TransportError::Closed
        ));
        assert!(matches!(
            mongo_error_to_transport(MongoError::ConnectionFailure {
                message: "reset".into(),
                vendor_code: None,
            }),
            TransportError::Io(_)
        ));
        assert!(matches!(
            mongo_error_to_transport(MongoError::data("bad bson")),
            TransportError::InvalidConfig(_)
        ));
    }

    #[tokio::test]
    async fn mongo_arrow_stream_cancel_handle_signals_and_aborts() {
        use vertebra_db::ArrowStreamSourceExt as _;

        let specs = parse_schema_specs(&[("id".to_string(), "int64".to_string())]).expect("specs");
        let docs = vec![
            doc! { "id": 1i64 },
            doc! { "id": 2i64 },
            doc! { "id": 3i64 },
        ];

        let fired = Arc::new(AtomicBool::new(false));
        let cancel: Arc<dyn CancelHandle> = Arc::new(FlagCancel {
            fired: Arc::clone(&fired),
        });
        let mut stream =
            MongoArrowStream::from_documents(specs.clone(), docs, 1, Some(cancel)).expect("stream");
        assert_eq!(
            stream
                .next_batch()
                .await
                .expect("b1")
                .expect("ok")
                .num_rows(),
            1
        );

        stream
            .cancel_handle()
            .expect("cancel handle")
            .cancel()
            .await
            .expect("cancel ok");
        assert!(fired.load(Ordering::SeqCst));

        let err = stream
            .next_batch()
            .await
            .expect("cancel err")
            .expect_err("must yield Cancelled");
        assert!(matches!(err, TransportError::Cancelled));
        assert_eq!(err.sqlstate(), Some("57014"));
        assert!(stream.next_batch().await.is_none());

        // Driver-native cursor cancel handle closes the underlying MongoCursorHandle.
        let cursor = Arc::new(MongoCursorHandle::new_closed(None));
        let cursor_cancel: Arc<dyn CancelHandle> = Arc::new(MongoCursorCancelHandle::new(cursor));
        let schema = Arc::new(arrow_schema_for(&specs));
        let (tx, rx) = mpsc::channel(1);
        tx.send(Ok(RecordBatch::new_empty(Arc::clone(&schema))))
            .await
            .expect("send");
        let mut chan_stream = MongoArrowStream::from_channel(schema, rx, Some(cursor_cancel));
        chan_stream
            .cancel_handle()
            .expect("handle")
            .cancel()
            .await
            .expect("cancel");
        assert!(matches!(
            chan_stream.next_batch().await.expect("err"),
            Err(TransportError::Cancelled)
        ));
    }
}
