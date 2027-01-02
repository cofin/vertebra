//! LZ4_FRAME decompression, Databricks-to-Arrow schema mapping, streaming `VTBARROW` SHM writer,
//! and pure-Rust [`DatabricksArrowStream`] source.

use std::collections::VecDeque;
use std::io::{self, Read as _};
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::task::{Context, Poll};

use arrow_array::RecordBatch;
use arrow_ipc::writer::StreamWriter;
use arrow_ipc::{convert::try_fb_to_schema, root_as_message};
use arrow_schema::{DataType, Field, Schema, SchemaRef, TimeUnit};
use bytes::Bytes;
use lz4_flex::frame::FrameDecoder;
use tokio::sync::mpsc;
use vertebra_core::shm::ShmRegion;
use vertebra_db::arrow_ffi::decode_arrow_ipc_stream_guarded;
use vertebra_db::arrow_shm::next_shm_name;
use vertebra_db::arrow_shm::{
    IpcDataFrameKind, ShmArrowStreamWriter, parse_ipc_stream_frames,
    write_batches_to_shm_unregistered,
};
use vertebra_db::{
    ArrowStreamSource, BoxFuture, CancelHandle, ChannelArrowStreamSource, TransportError,
};

use crate::client::DatabricksClient;
use crate::codec::DatabricksColumnSchema;
use crate::errors::{DatabricksError, sanitize_secret_text};

/// Default initial byte capacity for Databricks shared-memory Arrow regions (`64 KiB`).
pub const DEFAULT_SHM_INITIAL_CAPACITY: usize = 64 * 1024;

/// Default maximum decompressed byte size allowed per `LZ4_FRAME` chunk (`512 MiB`).
pub const DEFAULT_MAX_DECOMPRESSED_CHUNK_BYTES: usize = 512 * 1024 * 1024;

const DATABRICKS_SHM_PREFIX: &str = "/vtb-dbx";
const DATABRICKS_SHM_SEP: char = '-';

/// Generate a process-unique POSIX shared-memory name with prefix `/vtb-dbx-`.
pub fn next_databricks_shm_name() -> String {
    next_shm_name(DATABRICKS_SHM_PREFIX, DATABRICKS_SHM_SEP)
}

const LZ4_FRAME_MAGIC: [u8; 4] = [0x04, 0x22, 0x4D, 0x18];
const LZ4_END_MARK: [u8; 4] = [0x00, 0x00, 0x00, 0x00];

/// Decompress an `LZ4_FRAME` payload while enforcing an upper bound of `max_bytes`.
pub fn decompress_lz4_frame(
    compressed: &[u8],
    max_bytes: usize,
) -> Result<Vec<u8>, DatabricksError> {
    if compressed.is_empty() {
        return Err(DatabricksError::Codec(
            "cannot decompress empty LZ4_FRAME payload".to_string(),
        ));
    }
    if compressed.starts_with(&LZ4_FRAME_MAGIC) {
        if compressed.len() < 11 {
            return Err(DatabricksError::Codec(
                "truncated LZ4_FRAME payload".to_string(),
            ));
        }
        let has_content_checksum = (compressed[4] & 0x04) != 0;
        let end_mark_ok = if has_content_checksum {
            compressed.len() >= 15
                && compressed[compressed.len() - 8..compressed.len() - 4] == LZ4_END_MARK
        } else {
            compressed[compressed.len() - 4..] == LZ4_END_MARK
        };
        if !end_mark_ok {
            return Err(DatabricksError::Codec(
                "truncated LZ4_FRAME payload missing end mark".to_string(),
            ));
        }
    }
    let limit = (max_bytes as u64).saturating_add(1);
    let mut decoder = FrameDecoder::new(compressed).take(limit);
    let mut out = Vec::new();
    decoder.read_to_end(&mut out).map_err(|err| {
        DatabricksError::Codec(format!("failed to decompress LZ4_FRAME Arrow chunk: {err}"))
    })?;
    if out.len() > max_bytes {
        return Err(DatabricksError::Codec(format!(
            "decompressed LZ4_FRAME chunk exceeded limit of {max_bytes} bytes"
        )));
    }
    Ok(out)
}

fn parse_decimal_precision_scale(
    col: &DatabricksColumnSchema,
) -> Result<(u8, i8), DatabricksError> {
    if let (Some(p), Some(s)) = (col.type_precision, col.type_scale) {
        if (1..=38).contains(&p) && (-38..=38).contains(&s) && s <= p {
            return Ok((p as u8, s as i8));
        }
        return Err(DatabricksError::Codec(format!(
            "invalid DECIMAL precision/scale ({p}, {s}) for column `{}`",
            col.name
        )));
    }
    for candidate in [&col.type_text, &col.type_name] {
        if let Some(open) = candidate.find('(')
            && let Some(close) = candidate[open + 1..].find(')')
        {
            let inner = &candidate[open + 1..open + 1 + close];
            let mut parts = inner.split(',');
            let p = parts
                .next()
                .and_then(|p_str| p_str.trim().parse::<i64>().ok())
                .ok_or_else(|| {
                    DatabricksError::Codec(format!(
                        "invalid DECIMAL precision in `{candidate}` for column `{}`",
                        col.name
                    ))
                })?;
            let s = match parts.next() {
                Some(s_str) => s_str.trim().parse::<i64>().map_err(|_| {
                    DatabricksError::Codec(format!(
                        "invalid DECIMAL scale in `{candidate}` for column `{}`",
                        col.name
                    ))
                })?,
                None => 0,
            };
            if parts.next().is_some() {
                return Err(DatabricksError::Codec(format!(
                    "malformed DECIMAL descriptor `{candidate}` for column `{}`",
                    col.name
                )));
            }
            if (1..=38).contains(&p) && (-38..=38).contains(&s) && s <= p {
                return Ok((p as u8, s as i8));
            }
            return Err(DatabricksError::Codec(format!(
                "out-of-range DECIMAL precision/scale ({p}, {s}) for column `{}`",
                col.name
            )));
        }
    }
    Err(DatabricksError::Codec(format!(
        "missing DECIMAL precision/scale for column `{}`",
        col.name
    )))
}

fn base_sql_type(raw: &str) -> &str {
    let trimmed = raw.trim();
    match trimmed.find(['(', '<', ' ']) {
        Some(idx) => &trimmed[..idx],
        None => trimmed,
    }
}

/// Map Databricks column metadata descriptors to an Arrow [`Schema`].
pub fn arrow_schema_from_columns(
    columns: &[DatabricksColumnSchema],
) -> Result<Schema, DatabricksError> {
    let mut fields = Vec::with_capacity(columns.len());
    for col in columns {
        let upper = base_sql_type(&col.type_name).to_ascii_uppercase();
        let data_type = match upper.as_str() {
            "BOOLEAN" | "BOOL" => DataType::Boolean,
            "BYTE" | "TINYINT" => DataType::Int8,
            "SHORT" | "SMALLINT" => DataType::Int16,
            "INT" | "INTEGER" => DataType::Int32,
            "LONG" | "BIGINT" => DataType::Int64,
            "FLOAT" => DataType::Float32,
            "DOUBLE" => DataType::Float64,
            "DECIMAL" => {
                let (precision, scale) = parse_decimal_precision_scale(col)?;
                DataType::Decimal128(precision, scale)
            }
            "BINARY" => DataType::Binary,
            "DATE" => DataType::Date32,
            "NULL" | "VOID" => DataType::Null,
            "TIMESTAMP" => DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into())),
            "TIMESTAMP_NTZ" => DataType::Timestamp(TimeUnit::Microsecond, None),
            _ => DataType::Utf8,
        };
        fields.push(Field::new(&col.name, data_type, col.nullable));
    }
    Ok(Schema::new(fields))
}

/// Encode an Arrow [`Schema`] with zero record batches and an EOS marker.
pub fn encode_empty_schema_ipc(schema: &Schema) -> Result<Vec<u8>, DatabricksError> {
    let mut writer = StreamWriter::try_new(Vec::new(), schema)
        .map_err(|err| DatabricksError::Codec(format!("failed to encode Arrow schema: {err}")))?;
    writer.finish().map_err(|err| {
        DatabricksError::Codec(format!("failed to finish empty Arrow IPC: {err}"))
    })?;
    writer
        .into_inner()
        .map_err(|err| DatabricksError::Codec(format!("failed to extract empty Arrow IPC: {err}")))
}

fn decode_schema_from_fb(fb: &[u8]) -> Result<Schema, DatabricksError> {
    let msg = root_as_message(fb).map_err(|err| {
        DatabricksError::Codec(format!("failed to parse Arrow Schema message: {err}"))
    })?;
    let fb_schema = msg.header_as_schema().ok_or_else(|| {
        DatabricksError::Codec("Arrow IPC Schema message missing Schema table".to_string())
    })?;
    try_fb_to_schema(fb_schema).map_err(|err| {
        DatabricksError::Codec(format!("failed to convert Arrow Schema flatbuffer: {err}"))
    })
}

fn schemas_compatible(expected: &Schema, actual: &Schema) -> bool {
    if expected.fields().len() != actual.fields().len() {
        return false;
    }
    expected
        .fields()
        .iter()
        .zip(actual.fields().iter())
        .all(|(lhs, rhs)| lhs.data_type() == rhs.data_type())
}

/// Incremental builder that streams decompressed multi-chunk Arrow IPC frames directly into one
/// unregistered `/vtb-dbx-*` shared-memory `VTBARROW` region without re-parsing matching batches.
pub struct DatabricksArrowShmStream {
    fallback_columns: Vec<DatabricksColumnSchema>,
    shm_name: String,
    writer: Option<ShmArrowStreamWriter>,
    canonical_schema_frame: Vec<u8>,
    canonical_schema: Option<Schema>,
    max_decompressed_chunk_bytes: usize,
}

impl DatabricksArrowShmStream {
    /// Initialize a streaming Arrow SHM builder with fallback columns for zero-row results.
    pub fn new(fallback_columns: &[DatabricksColumnSchema]) -> Result<Self, DatabricksError> {
        Ok(Self {
            fallback_columns: fallback_columns.to_vec(),
            shm_name: next_databricks_shm_name(),
            writer: None,
            canonical_schema_frame: Vec::new(),
            canonical_schema: None,
            max_decompressed_chunk_bytes: DEFAULT_MAX_DECOMPRESSED_CHUNK_BYTES,
        })
    }

    /// Append one uncompressed Arrow IPC stream directly into the shared-memory writer.
    pub fn append_ipc_stream(
        &mut self,
        ipc_bytes: &[u8],
        known_row_count: Option<usize>,
    ) -> Result<(), DatabricksError> {
        if ipc_bytes.is_empty() {
            return Ok(());
        }
        let parsed = parse_ipc_stream_frames(ipc_bytes).map_err(DatabricksError::Codec)?;
        let schema_frame = &ipc_bytes[parsed.schema_range];
        let schema_fb = &ipc_bytes[parsed.schema_fb_range];

        if self.writer.is_none() {
            let schema = decode_schema_from_fb(schema_fb)?;
            let writer = ShmArrowStreamWriter::create(
                &self.shm_name,
                DEFAULT_SHM_INITIAL_CAPACITY,
                schema_frame,
            )
            .map_err(DatabricksError::Shm)?;
            self.canonical_schema_frame = schema_frame.to_vec();
            self.canonical_schema = Some(schema);
            self.writer = Some(writer);
        } else if schema_frame != self.canonical_schema_frame.as_slice() {
            let incoming_schema = decode_schema_from_fb(schema_fb)?;
            let expected = self
                .canonical_schema
                .as_ref()
                .expect("canonical schema initialized alongside writer");
            if !schemas_compatible(expected, &incoming_schema) {
                return Err(DatabricksError::Codec(format!(
                    "Arrow IPC chunk schema mismatch: expected {} field(s), got {} field(s)",
                    expected.fields().len(),
                    incoming_schema.fields().len()
                )));
            }
        }

        let writer = self.writer.as_mut().expect("writer initialized above");
        if parsed.data_frames.is_empty() {
            if !parsed.saw_record_batch
                && let Some(rows) = known_row_count
                && rows > 0
            {
                return Err(DatabricksError::Codec(format!(
                    "Arrow IPC chunk reported {rows} rows without any RecordBatch frame"
                )));
            }
            return Ok(());
        }

        for frame in parsed.data_frames {
            let frame_rows = match frame.kind {
                IpcDataFrameKind::RecordBatch { rows } => rows,
                IpcDataFrameKind::DictionaryBatch => 0,
            };
            writer
                .append_ipc_frame(&ipc_bytes[frame.range], frame_rows)
                .map_err(DatabricksError::Shm)?;
        }
        Ok(())
    }

    /// Decompress an optional `LZ4_FRAME` chunk and append its IPC frames directly into SHM.
    pub fn append_compressed_or_raw(
        &mut self,
        bytes: &[u8],
        lz4_compressed: bool,
        known_row_count: Option<usize>,
    ) -> Result<(), DatabricksError> {
        if bytes.is_empty() {
            return Ok(());
        }
        if lz4_compressed {
            let decompressed = decompress_lz4_frame(bytes, self.max_decompressed_chunk_bytes)?;
            self.append_ipc_stream(&decompressed, known_row_count)
        } else {
            self.append_ipc_stream(bytes, known_row_count)
        }
    }

    /// Finalize the stream with an EOS marker and return `(shm_name, byte_len, total_rows, region)`.
    pub fn finish(self) -> Result<(String, usize, usize, Arc<ShmRegion>), DatabricksError> {
        if let Some(writer) = self.writer {
            let total_rows = writer.row_count();
            let (shm_name, byte_len, region) =
                writer.finish_unregistered().map_err(DatabricksError::Shm)?;
            return Ok((shm_name, byte_len, total_rows, region));
        }

        let schema = Arc::new(arrow_schema_from_columns(&self.fallback_columns)?);
        write_batches_to_shm_unregistered(&self.shm_name, &schema, &[])
            .map_err(DatabricksError::Shm)
    }
}

/// Convert a [`DatabricksError`] into an engine-neutral [`TransportError`] with secrets redacted.
pub fn databricks_error_to_transport(err: DatabricksError) -> TransportError {
    match err {
        DatabricksError::Cancelled(_) => TransportError::Cancelled,
        DatabricksError::Closed => TransportError::Closed,
        DatabricksError::Timeout(msg) => TransportError::Io(io::Error::new(
            io::ErrorKind::TimedOut,
            sanitize_secret_text(&msg),
        )),
        DatabricksError::InvalidArgument(msg) | DatabricksError::Codec(msg) => {
            TransportError::InvalidConfig(sanitize_secret_text(&msg))
        }
        DatabricksError::Api {
            status,
            message,
            sqlstate,
            ..
        } => {
            if sqlstate.as_deref() == Some("57014") {
                return TransportError::Cancelled;
            }
            let sanitized = sanitize_secret_text(&message);
            if status == 400 {
                TransportError::InvalidConfig(sanitized)
            } else {
                TransportError::Io(io::Error::other(sanitized))
            }
        }
        DatabricksError::Thrift {
            message, sqlstate, ..
        } => {
            if sqlstate.as_deref() == Some("57014") {
                return TransportError::Cancelled;
            }
            TransportError::Io(io::Error::other(sanitize_secret_text(&message)))
        }
        DatabricksError::Auth(msg) | DatabricksError::Http(msg) | DatabricksError::Shm(msg) => {
            TransportError::Io(io::Error::other(sanitize_secret_text(&msg)))
        }
    }
}

/// Out-of-band cancellation handle invoking [`DatabricksClient::cancel_active`] for an active
/// REST statement or Thrift operation.
pub struct DatabricksCancelHandle {
    client: Arc<DatabricksClient>,
    statement_id: Option<String>,
}

impl DatabricksCancelHandle {
    /// Create a cancellation handle bound to `client` and an optional explicit `statement_id`.
    #[must_use]
    pub fn new(client: Arc<DatabricksClient>, statement_id: Option<String>) -> Self {
        Self {
            client,
            statement_id,
        }
    }
}

impl CancelHandle for DatabricksCancelHandle {
    fn cancel(&self) -> BoxFuture<'_, Result<(), TransportError>> {
        Box::pin(async move {
            self.client
                .cancel_active(self.statement_id.as_deref())
                .await
                .map_err(databricks_error_to_transport)
        })
    }
}

struct DatabricksCancelWrapper {
    cancelled: Arc<AtomicBool>,
    inner: Arc<dyn CancelHandle>,
}

impl CancelHandle for DatabricksCancelWrapper {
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
        let wrapped: Arc<dyn CancelHandle> = Arc::new(DatabricksCancelWrapper {
            cancelled: Arc::clone(cancelled),
            inner,
        });
        wrapped
    })
}

/// One Databricks Arrow IPC result chunk (raw IPC or `LZ4_FRAME`-compressed IPC).
#[derive(Clone, Debug)]
pub struct DatabricksIpcChunk {
    pub payload: Bytes,
    pub lz4_compressed: bool,
}

impl DatabricksIpcChunk {
    /// Construct an uncompressed Arrow IPC stream chunk.
    #[must_use]
    pub fn raw(payload: impl Into<Bytes>) -> Self {
        Self {
            payload: payload.into(),
            lz4_compressed: false,
        }
    }

    /// Construct an `LZ4_FRAME`-compressed Arrow IPC stream chunk.
    #[must_use]
    pub fn lz4(payload: impl Into<Bytes>) -> Self {
        Self {
            payload: payload.into(),
            lz4_compressed: true,
        }
    }
}

enum DatabricksArrowStreamInner {
    Channel(ChannelArrowStreamSource),
    IpcChunks {
        chunks: VecDeque<DatabricksIpcChunk>,
        pending: VecDeque<RecordBatch>,
        max_decompressed_chunk_bytes: usize,
    },
}

/// Pure-Rust [`ArrowStreamSource`] streaming decompressed `LZ4_FRAME` / raw Arrow IPC chunks or
/// bounded-channel [`RecordBatch`] values from Databricks, paired with an optional [`CancelHandle`].
pub struct DatabricksArrowStream {
    schema: SchemaRef,
    inner: DatabricksArrowStreamInner,
    cancelled: Arc<AtomicBool>,
    cancel: Option<Arc<dyn CancelHandle>>,
    exhausted: bool,
}

const _: fn() = || {
    fn assert_stream<T: ArrowStreamSource + Send + Unpin>() {}
    assert_stream::<DatabricksArrowStream>();
};

impl DatabricksArrowStream {
    /// Wrap a bounded [`mpsc::Receiver`] carrying decoded [`RecordBatch`] values.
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
            inner: DatabricksArrowStreamInner::Channel(ChannelArrowStreamSource::new(
                schema, rx, None,
            )),
            cancelled,
            cancel: wrapped,
            exhausted: false,
        }
    }

    /// Construct a lazy streaming decoder over raw or `LZ4_FRAME`-compressed Arrow IPC chunks
    /// under `schema`.
    #[must_use]
    pub fn from_ipc_chunks(
        schema: SchemaRef,
        chunks: impl IntoIterator<Item = DatabricksIpcChunk>,
        cancel: Option<Arc<dyn CancelHandle>>,
    ) -> Self {
        let cancelled = Arc::new(AtomicBool::new(false));
        let wrapped = wrap_cancel_handle(&cancelled, cancel);
        Self {
            schema,
            inner: DatabricksArrowStreamInner::IpcChunks {
                chunks: chunks.into_iter().collect(),
                pending: VecDeque::new(),
                max_decompressed_chunk_bytes: DEFAULT_MAX_DECOMPRESSED_CHUNK_BYTES,
            },
            cancelled,
            cancel: wrapped,
            exhausted: false,
        }
    }

    /// Construct a lazy streaming decoder deriving the Arrow [`SchemaRef`] from Databricks column
    /// metadata so zero-row results preserve every declared column.
    pub fn from_columns_and_chunks(
        columns: &[DatabricksColumnSchema],
        chunks: impl IntoIterator<Item = DatabricksIpcChunk>,
        cancel: Option<Arc<dyn CancelHandle>>,
    ) -> Result<Self, TransportError> {
        let schema =
            Arc::new(arrow_schema_from_columns(columns).map_err(databricks_error_to_transport)?);
        Ok(Self::from_ipc_chunks(schema, chunks, cancel))
    }

    /// Override the maximum decompressed byte size permitted per `LZ4_FRAME` chunk.
    #[must_use]
    pub fn with_max_decompressed_chunk_bytes(mut self, max_bytes: usize) -> Self {
        if let DatabricksArrowStreamInner::IpcChunks {
            ref mut max_decompressed_chunk_bytes,
            ..
        } = self.inner
        {
            *max_decompressed_chunk_bytes = max_bytes;
        }
        self
    }

    /// Attach or replace the out-of-band [`CancelHandle`] paired with this stream.
    #[must_use]
    pub fn with_cancel(mut self, cancel: Arc<dyn CancelHandle>) -> Self {
        self.cancel = wrap_cancel_handle(&self.cancelled, Some(cancel));
        self
    }

    fn decode_chunk(
        schema: &Schema,
        chunk: DatabricksIpcChunk,
        max_decompressed_chunk_bytes: usize,
    ) -> Result<Vec<RecordBatch>, TransportError> {
        if chunk.payload.is_empty() {
            return Ok(Vec::new());
        }
        let decompressed;
        let ipc_bytes: &[u8] = if chunk.lz4_compressed {
            decompressed = decompress_lz4_frame(&chunk.payload, max_decompressed_chunk_bytes)
                .map_err(databricks_error_to_transport)?;
            &decompressed
        } else {
            &chunk.payload
        };
        if ipc_bytes.is_empty() {
            return Ok(Vec::new());
        }
        let (chunk_schema, batches, _) = decode_arrow_ipc_stream_guarded(ipc_bytes, None)
            .map_err(TransportError::InvalidConfig)?;
        if !schemas_compatible(schema, chunk_schema.as_ref()) {
            return Err(TransportError::InvalidConfig(format!(
                "Databricks Arrow IPC chunk schema mismatch: expected {} field(s), got {} field(s)",
                schema.fields().len(),
                chunk_schema.fields().len()
            )));
        }
        Ok(batches)
    }
}

impl ArrowStreamSource for DatabricksArrowStream {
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
            DatabricksArrowStreamInner::Channel(channel) => {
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
            DatabricksArrowStreamInner::IpcChunks {
                chunks,
                pending,
                max_decompressed_chunk_bytes,
            } => loop {
                if let Some(batch) = pending.pop_front() {
                    return Poll::Ready(Some(Ok(batch)));
                }
                let Some(chunk) = chunks.pop_front() else {
                    this.exhausted = true;
                    return Poll::Ready(None);
                };
                match Self::decode_chunk(this.schema.as_ref(), chunk, *max_decompressed_chunk_bytes)
                {
                    Ok(batches) => pending.extend(batches),
                    Err(err) => {
                        this.exhausted = true;
                        return Poll::Ready(Some(Err(err)));
                    }
                }
            },
        }
    }

    fn cancel_handle(&self) -> Option<Arc<dyn CancelHandle>> {
        self.cancel.as_ref().map(Arc::clone)
    }
}

#[cfg(test)]
mod tests {
    use std::io::{Cursor, Write as _};

    use arrow_array::{Int64Array, RecordBatch, StringArray};
    use arrow_ipc::reader::StreamReader;
    use lz4_flex::frame::FrameEncoder;
    use vertebra_db::arrow_shm::ShmArrowFrameHeader;

    use super::*;

    fn encode_batch_ipc(batch: &RecordBatch) -> Vec<u8> {
        let mut writer = StreamWriter::try_new(Vec::new(), batch.schema_ref()).expect("writer");
        writer.write(batch).expect("write batch");
        writer.finish().expect("finish");
        writer.into_inner().expect("inner")
    }

    fn compress_lz4(raw: &[u8]) -> Vec<u8> {
        let mut encoder = FrameEncoder::new(Vec::new());
        encoder.write_all(raw).expect("lz4 write");
        encoder.finish().expect("lz4 finish")
    }

    fn read_region_ipc(region: &Arc<ShmRegion>, byte_len: usize) -> Vec<u8> {
        // SAFETY: Test holds exclusive immutable access to the finalized SHM region.
        let slice = unsafe { region.as_slice() };
        let hdr = ShmArrowFrameHeader::from_slice(&slice[..16]).expect("header");
        assert_eq!(hdr.byte_len as usize, byte_len);
        slice[16..16 + byte_len].to_vec()
    }

    #[test]
    fn decompress_lz4_frame_roundtrip_truncated_and_limit() {
        let payload = b"databricks arrow ipc stream test payload repeated repeated repeated";
        let compressed = compress_lz4(payload);
        let restored = decompress_lz4_frame(&compressed, 1024).expect("decompress");
        assert_eq!(restored, payload);

        let truncated = &compressed[..compressed.len().saturating_sub(3)];
        assert!(matches!(
            decompress_lz4_frame(truncated, 1024),
            Err(DatabricksError::Codec(_))
        ));

        assert!(matches!(
            decompress_lz4_frame(&compressed, 8),
            Err(DatabricksError::Codec(_))
        ));
    }

    #[test]
    fn streams_two_matching_chunks_and_lz4_chunks_into_one_shm_region() {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
        ]));
        let batch1 = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec![Some("a"), None])),
            ],
        )
        .expect("batch1");
        let batch2 = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![3, 4, 5])),
                Arc::new(StringArray::from(vec![Some("c"), Some("d"), Some("e")])),
            ],
        )
        .expect("batch2");

        let ipc1 = encode_batch_ipc(&batch1);
        let ipc2 = encode_batch_ipc(&batch2);

        let mut plain_builder = DatabricksArrowShmStream::new(&[]).expect("builder");
        plain_builder
            .append_ipc_stream(&ipc1, None)
            .expect("append 1");
        plain_builder
            .append_ipc_stream(&ipc2, None)
            .expect("append 2");
        let (plain_name, plain_len, plain_rows, plain_region) =
            plain_builder.finish().expect("finish plain");
        assert!(plain_name.starts_with("/vtb-dbx-"));
        assert_eq!(plain_rows, 5);
        let plain_bytes = read_region_ipc(&plain_region, plain_len);

        let mut lz4_builder = DatabricksArrowShmStream::new(&[]).expect("lz4 builder");
        lz4_builder
            .append_compressed_or_raw(&compress_lz4(&ipc1), true, None)
            .expect("append lz4 1");
        lz4_builder
            .append_compressed_or_raw(&compress_lz4(&ipc2), true, None)
            .expect("append lz4 2");
        let (_lz4_name, lz4_len, lz4_rows, lz4_region) = lz4_builder.finish().expect("finish lz4");
        assert_eq!(lz4_rows, 5);
        let lz4_bytes = read_region_ipc(&lz4_region, lz4_len);
        assert_eq!(plain_bytes, lz4_bytes);

        let reader = StreamReader::try_new(Cursor::new(plain_bytes), None).expect("reader");
        let batches: Vec<RecordBatch> = reader.map(|r| r.expect("batch")).collect();
        assert_eq!(batches.len(), 2);
        assert_eq!(batches[0].num_rows(), 2);
        assert_eq!(batches[1].num_rows(), 3);

        drop(plain_region);
        drop(lz4_region);
    }

    #[test]
    fn empty_input_preserves_fallback_schema_and_mismatched_fields_fail() {
        let cols = vec![
            DatabricksColumnSchema {
                name: "flag".into(),
                type_name: "BOOLEAN".into(),
                type_text: "BOOLEAN".into(),
                position: 0,
                type_precision: None,
                type_scale: None,
                nullable: true,
            },
            DatabricksColumnSchema {
                name: "amount".into(),
                type_name: "DECIMAL".into(),
                type_text: "DECIMAL(10,2)".into(),
                position: 1,
                type_precision: Some(10),
                type_scale: Some(2),
                nullable: true,
            },
            DatabricksColumnSchema {
                name: "created_at".into(),
                type_name: "TIMESTAMP".into(),
                type_text: "TIMESTAMP".into(),
                position: 2,
                type_precision: None,
                type_scale: None,
                nullable: true,
            },
        ];

        let (_name, byte_len, total_rows, region) = DatabricksArrowShmStream::new(&cols)
            .expect("empty builder")
            .finish()
            .expect("empty shm");
        assert_eq!(total_rows, 0);
        let payload = read_region_ipc(&region, byte_len);
        let reader = StreamReader::try_new(Cursor::new(payload), None).expect("empty reader");
        let schema = reader.schema();
        assert_eq!(schema.fields().len(), 3);
        assert_eq!(schema.field(0).name(), "flag");
        assert_eq!(schema.field(0).data_type(), &DataType::Boolean);
        assert_eq!(schema.field(1).data_type(), &DataType::Decimal128(10, 2));
        assert_eq!(
            schema.field(2).data_type(),
            &DataType::Timestamp(TimeUnit::Microsecond, Some("UTC".into()))
        );
        drop(region);

        let s1 = Arc::new(Schema::new(vec![Field::new("a", DataType::Int64, true)]));
        let s2 = Arc::new(Schema::new(vec![
            Field::new("a", DataType::Int64, true),
            Field::new("b", DataType::Utf8, true),
        ]));
        let ipc1 = encode_batch_ipc(
            &RecordBatch::try_new(s1, vec![Arc::new(Int64Array::from(vec![1]))]).unwrap(),
        );
        let ipc2 = encode_batch_ipc(
            &RecordBatch::try_new(
                s2,
                vec![
                    Arc::new(Int64Array::from(vec![2])),
                    Arc::new(StringArray::from(vec!["x"])),
                ],
            )
            .unwrap(),
        );
        let mut builder = DatabricksArrowShmStream::new(&[]).expect("builder");
        builder.append_ipc_stream(&ipc1, None).expect("first ok");
        assert!(matches!(
            builder.append_ipc_stream(&ipc2, None),
            Err(DatabricksError::Codec(_))
        ));
    }

    #[test]
    fn invalid_or_missing_decimal_metadata_is_rejected() {
        let invalid_cols = [
            DatabricksColumnSchema {
                name: "missing".into(),
                type_name: "DECIMAL".into(),
                type_text: "DECIMAL".into(),
                position: 0,
                type_precision: None,
                type_scale: None,
                nullable: true,
            },
            DatabricksColumnSchema {
                name: "too_wide".into(),
                type_name: "DECIMAL".into(),
                type_text: "DECIMAL(39,2)".into(),
                position: 0,
                type_precision: Some(39),
                type_scale: Some(2),
                nullable: true,
            },
            DatabricksColumnSchema {
                name: "scale_gt_prec".into(),
                type_name: "DECIMAL".into(),
                type_text: "DECIMAL(5,6)".into(),
                position: 0,
                type_precision: Some(5),
                type_scale: Some(6),
                nullable: true,
            },
            DatabricksColumnSchema {
                name: "bad_text".into(),
                type_name: "DECIMAL".into(),
                type_text: "DECIMAL(10,abc)".into(),
                position: 0,
                type_precision: None,
                type_scale: None,
                nullable: true,
            },
        ];

        for col in invalid_cols {
            let err = arrow_schema_from_columns(std::slice::from_ref(&col))
                .expect_err(&format!("expected failure for {}", col.name));
            assert!(matches!(err, DatabricksError::Codec(_)));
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
    async fn databricks_arrow_stream_decodes_multi_batch_lz4_raw_and_channel() {
        use vertebra_db::ArrowStreamSourceExt as _;

        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("name", DataType::Utf8, true),
        ]));
        let b1 = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![1, 2])),
                Arc::new(StringArray::from(vec![Some("a"), None])),
            ],
        )
        .expect("b1");
        let b2 = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![
                Arc::new(Int64Array::from(vec![3, 4, 5])),
                Arc::new(StringArray::from(vec![Some("c"), Some("d"), Some("e")])),
            ],
        )
        .expect("b2");

        let ipc1 = encode_batch_ipc(&b1);
        let ipc2 = encode_batch_ipc(&b2);

        // Mixed LZ4_FRAME external-link chunk + raw inline IPC chunk.
        let mut stream = DatabricksArrowStream::from_ipc_chunks(
            Arc::clone(&schema),
            vec![
                DatabricksIpcChunk::lz4(compress_lz4(&ipc1)),
                DatabricksIpcChunk::raw(ipc2),
            ],
            None,
        );
        assert_eq!(stream.schema(), schema);
        assert!(stream.cancel_handle().is_none());

        let first = stream.next_batch().await.expect("b1").expect("ok");
        let second = stream.next_batch().await.expect("b2").expect("ok");
        assert_eq!(first.num_rows(), 2);
        assert_eq!(second.num_rows(), 3);
        assert!(stream.next_batch().await.is_none());
        assert!(stream.next_batch().await.is_none());

        // Channel-backed stream.
        let (tx, rx) = mpsc::channel(2);
        tx.send(Ok(b1)).await.expect("send b1");
        tx.send(Ok(b2)).await.expect("send b2");
        drop(tx);
        let mut chan_stream = DatabricksArrowStream::from_channel(Arc::clone(&schema), rx, None);
        assert_eq!(chan_stream.schema(), schema);
        assert_eq!(
            chan_stream
                .next_batch()
                .await
                .expect("b1")
                .expect("ok")
                .num_rows(),
            2
        );
        assert_eq!(
            chan_stream
                .next_batch()
                .await
                .expect("b2")
                .expect("ok")
                .num_rows(),
            3
        );
        assert!(chan_stream.next_batch().await.is_none());
    }

    #[tokio::test]
    async fn databricks_arrow_stream_zero_row_preserves_schema() {
        use vertebra_db::ArrowStreamSourceExt as _;

        let cols = vec![
            DatabricksColumnSchema {
                name: "id".into(),
                type_name: "BIGINT".into(),
                type_text: "BIGINT".into(),
                position: 0,
                type_precision: None,
                type_scale: None,
                nullable: false,
            },
            DatabricksColumnSchema {
                name: "amount".into(),
                type_name: "DECIMAL".into(),
                type_text: "DECIMAL(10,2)".into(),
                position: 1,
                type_precision: Some(10),
                type_scale: Some(2),
                nullable: true,
            },
        ];

        let mut empty_stream =
            DatabricksArrowStream::from_columns_and_chunks(&cols, Vec::new(), None)
                .expect("empty stream");
        let schema = empty_stream.schema();
        assert_eq!(schema.fields().len(), 2);
        assert_eq!(schema.field(0).data_type(), &DataType::Int64);
        assert_eq!(schema.field(1).data_type(), &DataType::Decimal128(10, 2));
        assert!(empty_stream.next_batch().await.is_none());

        let schema_only_ipc = encode_empty_schema_ipc(schema.as_ref()).expect("empty ipc");
        let mut schema_only_stream = DatabricksArrowStream::from_ipc_chunks(
            Arc::clone(&schema),
            vec![DatabricksIpcChunk::lz4(compress_lz4(&schema_only_ipc))],
            None,
        );
        assert_eq!(schema_only_stream.schema(), schema);
        assert!(schema_only_stream.next_batch().await.is_none());
    }

    #[tokio::test]
    async fn databricks_arrow_stream_rejects_invalid_payloads_and_maps_errors() {
        use vertebra_db::ArrowStreamSourceExt as _;

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let batch = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![1, 2]))],
        )
        .expect("batch");
        let ipc = encode_batch_ipc(&batch);
        let lz4 = compress_lz4(&ipc);

        // Truncated LZ4_FRAME payload fails cleanly without panicking.
        let truncated = &lz4[..lz4.len().saturating_sub(3)];
        let mut trunc_stream = DatabricksArrowStream::from_ipc_chunks(
            Arc::clone(&schema),
            vec![DatabricksIpcChunk::lz4(truncated.to_vec())],
            None,
        );
        assert!(matches!(
            trunc_stream.next_batch().await.expect("err"),
            Err(TransportError::InvalidConfig(_))
        ));
        assert!(trunc_stream.next_batch().await.is_none());

        // Decompressed size bound enforcement.
        let mut bounded_stream = DatabricksArrowStream::from_ipc_chunks(
            Arc::clone(&schema),
            vec![DatabricksIpcChunk::lz4(lz4)],
            None,
        )
        .with_max_decompressed_chunk_bytes(8);
        assert!(matches!(
            bounded_stream.next_batch().await.expect("err"),
            Err(TransportError::InvalidConfig(_))
        ));

        // Corrupt raw IPC payload.
        let mut corrupt_stream = DatabricksArrowStream::from_ipc_chunks(
            Arc::clone(&schema),
            vec![DatabricksIpcChunk::raw(b"not-valid-ipc".to_vec())],
            None,
        );
        assert!(matches!(
            corrupt_stream.next_batch().await.expect("err"),
            Err(TransportError::InvalidConfig(_))
        ));

        // Mismatched chunk schema.
        let wrong_schema = Arc::new(Schema::new(vec![Field::new("s", DataType::Utf8, true)]));
        let wrong_batch = RecordBatch::try_new(
            Arc::clone(&wrong_schema),
            vec![Arc::new(StringArray::from(vec!["x"]))],
        )
        .expect("wrong");
        let mut mismatch_stream = DatabricksArrowStream::from_ipc_chunks(
            Arc::clone(&schema),
            vec![DatabricksIpcChunk::raw(encode_batch_ipc(&wrong_batch))],
            None,
        );
        assert!(matches!(
            mismatch_stream.next_batch().await.expect("err"),
            Err(TransportError::InvalidConfig(_))
        ));

        // Error mapping and secret redaction.
        assert!(matches!(
            databricks_error_to_transport(DatabricksError::Cancelled("aborted".into())),
            TransportError::Cancelled
        ));
        assert!(matches!(
            databricks_error_to_transport(DatabricksError::Closed),
            TransportError::Closed
        ));
        let redacted = databricks_error_to_transport(DatabricksError::Http(
            "failed Authorization: Bearer dapi_secret_tok".into(),
        ));
        assert!(matches!(redacted, TransportError::Io(_)));
        assert!(!redacted.to_string().contains("dapi_secret_tok"));
    }

    #[tokio::test]
    async fn databricks_arrow_stream_cancel_handle_signals_and_aborts() {
        use vertebra_db::ArrowStreamSourceExt as _;

        let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
        let b1 = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![1]))],
        )
        .expect("b1");
        let b2 = RecordBatch::try_new(
            Arc::clone(&schema),
            vec![Arc::new(Int64Array::from(vec![2]))],
        )
        .expect("b2");

        let fired = Arc::new(AtomicBool::new(false));
        let cancel: Arc<dyn CancelHandle> = Arc::new(FlagCancel {
            fired: Arc::clone(&fired),
        });
        let mut stream = DatabricksArrowStream::from_ipc_chunks(
            Arc::clone(&schema),
            vec![
                DatabricksIpcChunk::raw(encode_batch_ipc(&b1)),
                DatabricksIpcChunk::raw(encode_batch_ipc(&b2)),
            ],
            Some(cancel),
        );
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

        // Channel-backed cancellation.
        let fired_chan = Arc::new(AtomicBool::new(false));
        let cancel_chan: Arc<dyn CancelHandle> = Arc::new(FlagCancel {
            fired: Arc::clone(&fired_chan),
        });
        let (tx, rx) = mpsc::channel(1);
        tx.send(Ok(b1)).await.expect("send");
        let mut chan_stream =
            DatabricksArrowStream::from_channel(Arc::clone(&schema), rx, Some(cancel_chan));
        chan_stream
            .cancel_handle()
            .expect("handle")
            .cancel()
            .await
            .expect("cancel");
        assert!(fired_chan.load(Ordering::SeqCst));
        assert!(matches!(
            chan_stream.next_batch().await.expect("err"),
            Err(TransportError::Cancelled)
        ));
    }
}
