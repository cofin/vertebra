//! Shared Arrow C Data Interface (`__arrow_c_stream__` / `__arrow_c_array__` / `PyCapsule`)
//! ingestion, deduplicated logical `RecordBatch` memory accounting, and zero-copy column projection
//! for `vertebra-*` native database extensions.

use std::collections::HashSet;
use std::ffi::CStr;
use std::io::Cursor;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;

use arrow_array::ffi_stream::RecordBatchStreamReader;
use arrow_array::types::{
    ArrowDictionaryKeyType, Int8Type, Int16Type, Int32Type, Int64Type, UInt8Type, UInt16Type,
    UInt32Type, UInt64Type,
};
use arrow_array::{
    Array, ArrayRef, DictionaryArray, RecordBatch, RecordBatchOptions, RecordBatchReader,
    make_array,
};
use arrow_buffer::ArrowNativeType;
use arrow_data::ArrayData;
use arrow_data::transform::MutableArrayData;
use arrow_ipc::reader::{FileReader, StreamReader};
use arrow_schema::{ArrowError, DataType, Field, Schema, SchemaRef, UnionMode};

#[cfg(feature = "pyo3")]
use arrow_array::StructArray;
#[cfg(feature = "pyo3")]
use arrow_array::ffi::{FFI_ArrowArray, FFI_ArrowSchema, from_ffi_and_data_type};
#[cfg(feature = "pyo3")]
use pyo3::exceptions::PyValueError;
#[cfg(feature = "pyo3")]
use pyo3::prelude::*;
#[cfg(feature = "pyo3")]
use pyo3::types::{PyCapsule, PyTuple};

/// Canonical Arrow PyCapsule name for a C Stream (`ArrowArrayStream`).
pub const ARROW_ARRAY_STREAM_CAPSULE_NAME: &CStr = c"arrow_array_stream";

/// Canonical Arrow PyCapsule name for a C Schema (`ArrowSchema`).
pub const ARROW_SCHEMA_CAPSULE_NAME: &CStr = c"arrow_schema";

/// Canonical Arrow PyCapsule name for a C Array (`ArrowArray`).
pub const ARROW_ARRAY_CAPSULE_NAME: &CStr = c"arrow_array";

/// Streaming source of Arrow [`RecordBatch`] values imported via the C Data / C Stream Interface
/// or wrapped from in-memory batches.
#[derive(Debug)]
pub enum ArrowFfiInput {
    Stream(RecordBatchStreamReader),
    Single {
        schema: SchemaRef,
        batch: Option<RecordBatch>,
    },
    Vec {
        schema: SchemaRef,
        batches: std::vec::IntoIter<RecordBatch>,
    },
}

const _: fn() = || {
    fn assert_send<T: Send>() {}
    assert_send::<ArrowFfiInput>();
};

impl ArrowFfiInput {
    /// Construct an input backed by a C Stream [`RecordBatchStreamReader`].
    #[must_use]
    pub fn from_stream(reader: RecordBatchStreamReader) -> Self {
        Self::Stream(reader)
    }

    /// Construct an input yielding a single [`RecordBatch`].
    #[must_use]
    pub fn from_batch(batch: RecordBatch) -> Self {
        let schema = batch.schema();
        Self::Single {
            schema,
            batch: Some(batch),
        }
    }

    /// Construct an input yielding a pre-decoded sequence of [`RecordBatch`] values.
    #[must_use]
    pub fn from_batches(schema: SchemaRef, batches: Vec<RecordBatch>) -> Self {
        Self::Vec {
            schema,
            batches: batches.into_iter(),
        }
    }

    /// Return the schema declared by this Arrow source.
    #[must_use]
    pub fn schema(&self) -> SchemaRef {
        match self {
            Self::Stream(reader) => reader.schema(),
            Self::Single { schema, .. } | Self::Vec { schema, .. } => Arc::clone(schema),
        }
    }
}

impl Iterator for ArrowFfiInput {
    type Item = Result<RecordBatch, ArrowError>;

    fn next(&mut self) -> Option<Self::Item> {
        match self {
            Self::Stream(reader) => reader.next(),
            Self::Single { batch, .. } => batch.take().map(Ok),
            Self::Vec { batches, .. } => batches.next().map(Ok),
        }
    }
}

impl RecordBatchReader for ArrowFfiInput {
    fn schema(&self) -> SchemaRef {
        ArrowFfiInput::schema(self)
    }
}

const IPC_CONTINUATION_MARKER: [u8; 4] = [0xFF; 4];

/// Extract a readable message from an arbitrary panic payload caught around `arrow-ipc`.
pub fn ipc_panic_message(payload: &(dyn std::any::Any + Send)) -> &str {
    payload
        .downcast_ref::<&str>()
        .copied()
        .or_else(|| payload.downcast_ref::<String>().map(String::as_str))
        .unwrap_or("unknown panic")
}

/// Read the next Arrow IPC message continuation/length header starting at `pos`.
///
/// Returns `(metadata_start, metadata_len)` where `metadata_len == 0` marks end-of-stream.
#[inline]
pub fn read_ipc_meta_header(payload: &[u8], mut pos: usize) -> Result<(usize, usize), String> {
    if payload.len().saturating_sub(pos) < 4 {
        return Err("corrupt Arrow IPC stream: truncated message length".to_string());
    }
    let mut word = [0u8; 4];
    word.copy_from_slice(&payload[pos..pos + 4]);
    pos += 4;
    if word == IPC_CONTINUATION_MARKER {
        if payload.len() - pos < 4 {
            return Err("corrupt Arrow IPC stream: truncated continuation length".to_string());
        }
        word.copy_from_slice(&payload[pos..pos + 4]);
        pos += 4;
    }
    let raw_meta_len = i32::from_le_bytes(word);
    if raw_meta_len == 0 {
        return Ok((pos, 0));
    }
    let meta_len = usize::try_from(raw_meta_len).map_err(|_| {
        format!("invalid Arrow IPC stream: negative metadata length {raw_meta_len}")
    })?;
    if payload.len() - pos < meta_len {
        return Err("corrupt Arrow IPC stream: truncated message metadata".to_string());
    }
    Ok((pos, meta_len))
}

#[inline]
fn ipc_range_within_body(offset: i64, length: i64, body_len: usize) -> bool {
    match (usize::try_from(offset), usize::try_from(length)) {
        (Ok(offset), Ok(length)) => offset
            .checked_add(length)
            .is_some_and(|end| end <= body_len),
        _ => false,
    }
}

/// Validate an Arrow IPC `RecordBatch` header against `body_len`, permitting validated
/// `BodyCompressionMethod::BUFFER` compression (`LZ4_FRAME` and `ZSTD`) while rejecting
/// unsupported compression methods/codecs, negative lengths, out-of-range buffer slices,
/// and invalid field node counts.
pub fn validate_ipc_record_batch(
    batch: &arrow_ipc::RecordBatch<'_>,
    body_len: usize,
) -> Result<(), String> {
    if let Some(comp) = batch.compression() {
        if comp.method() != arrow_ipc::BodyCompressionMethod::BUFFER {
            return Err(format!(
                "invalid Arrow IPC stream: unsupported BodyCompression method {:?}",
                comp.method()
            ));
        }
        match comp.codec() {
            arrow_ipc::CompressionType::LZ4_FRAME | arrow_ipc::CompressionType::ZSTD => {}
            other => {
                return Err(format!(
                    "invalid Arrow IPC stream: unsupported BodyCompression codec {other:?}"
                ));
            }
        }
    }
    if usize::try_from(batch.length()).is_err() {
        return Err(format!(
            "corrupt Arrow IPC stream: invalid record batch length {}",
            batch.length()
        ));
    }
    if let Some(buffers) = batch.buffers() {
        for (index, buffer) in buffers.iter().enumerate() {
            if !ipc_range_within_body(buffer.offset(), buffer.length(), body_len) {
                return Err(format!(
                    "corrupt Arrow IPC stream: buffer {index} (offset {}, length {}) exceeds message body length {body_len}",
                    buffer.offset(),
                    buffer.length()
                ));
            }
        }
    }
    if let Some(nodes) = batch.nodes() {
        for (index, node) in nodes.iter().enumerate() {
            let valid = match (
                usize::try_from(node.length()),
                usize::try_from(node.null_count()),
            ) {
                (Ok(node_len), Ok(null_count)) => null_count <= node_len,
                _ => false,
            };
            if !valid {
                return Err(format!(
                    "corrupt Arrow IPC stream: field node {index} has invalid length {} or null count {}",
                    node.length(),
                    node.null_count()
                ));
            }
        }
    }
    Ok(())
}

/// Validate compressed buffer headers and declared uncompressed byte bounds for an Arrow IPC
/// `RecordBatch` or `DictionaryBatch` before `arrow-ipc` decompresses any payload buffers.
///
/// When `batch.compression().is_some()`, every non-empty buffer slice in `body_slice` must hold at
/// least the 8-byte little-endian uncompressed length prefix (`>= -1`, where `-1` denotes an
/// uncompressed buffer payload of `buf.len() - 8` bytes and `0` denotes an empty buffer). When
/// `max_batch_bytes` is `Some(limit)`, total declared uncompressed bytes across all buffers must
/// not exceed `limit + buffers.len() * 64` (allowing up to 64-byte Arrow IPC buffer alignment
/// padding per buffer while preserving exact post-decompression logical memory checks).
pub fn validate_ipc_compressed_body_bounds(
    batch: &arrow_ipc::RecordBatch<'_>,
    body_slice: &[u8],
    max_batch_bytes: Option<usize>,
) -> Result<(), String> {
    if batch.compression().is_none() {
        return Ok(());
    }
    let Some(buffers) = batch.buffers() else {
        return Ok(());
    };
    let mut declared_uncompressed = 0usize;
    for (index, buffer) in buffers.iter().enumerate() {
        let off = usize::try_from(buffer.offset()).map_err(|_| {
            format!(
                "corrupt Arrow IPC stream: buffer {index} has negative offset {}",
                buffer.offset()
            )
        })?;
        let len = usize::try_from(buffer.length()).map_err(|_| {
            format!(
                "corrupt Arrow IPC stream: buffer {index} has negative length {}",
                buffer.length()
            )
        })?;
        if len == 0 {
            continue;
        }
        let end = off
            .checked_add(len)
            .filter(|&e| e <= body_slice.len())
            .ok_or_else(|| {
                format!(
                    "corrupt Arrow IPC stream: buffer {index} (offset {off}, length {len}) exceeds message body length {}",
                    body_slice.len()
                )
            })?;
        let buf = &body_slice[off..end];
        if buf.len() < 8 {
            return Err(format!(
                "corrupt Arrow IPC stream: compressed buffer {index} length {} is shorter than 8-byte uncompressed length header",
                buf.len()
            ));
        }
        let uncompressed_len = i64::from_le_bytes([
            buf[0], buf[1], buf[2], buf[3], buf[4], buf[5], buf[6], buf[7],
        ]);
        if uncompressed_len < -1 {
            return Err(format!(
                "corrupt Arrow IPC stream: compressed buffer {index} declares invalid uncompressed length {uncompressed_len}"
            ));
        }
        let effective = if uncompressed_len == 0 {
            0usize
        } else if uncompressed_len == -1 {
            buf.len() - 8
        } else {
            usize::try_from(uncompressed_len).map_err(|_| {
                format!(
                    "corrupt Arrow IPC stream: compressed buffer {index} uncompressed length {uncompressed_len} overflows usize"
                )
            })?
        };
        declared_uncompressed = declared_uncompressed.checked_add(effective).ok_or_else(|| {
            "corrupt Arrow IPC stream: compressed batch declared uncompressed size overflows usize"
                .to_string()
        })?;
    }
    if let Some(limit) = max_batch_bytes {
        let max_declared = limit.saturating_add(buffers.len().saturating_mul(64));
        if declared_uncompressed > max_declared {
            return Err(format!(
                "Arrow IPC compressed batch declared uncompressed size {declared_uncompressed} bytes exceeds limit ({limit})"
            ));
        }
    }
    Ok(())
}

/// Validate frame bounds, FlatBuffer headers, buffer ranges, and `BodyCompression` codecs
/// (`LZ4_FRAME` and `ZSTD` under `BodyCompressionMethod::BUFFER`) across an Arrow IPC stream
/// before passing it to `arrow-ipc`.
///
/// Returns the byte offset consumed up through the end-of-stream marker (or end of buffer).
pub fn scan_arrow_ipc_stream(bytes: &[u8]) -> Result<usize, String> {
    scan_arrow_ipc_stream_with_limit(bytes, None)
}

fn scan_arrow_ipc_stream_with_limit(
    bytes: &[u8],
    max_batch_bytes: Option<usize>,
) -> Result<usize, String> {
    if bytes.is_empty() {
        return Err("invalid Arrow IPC stream: empty stream".to_string());
    }
    let mut pos = 0usize;
    let mut saw_schema = false;
    while pos < bytes.len() {
        let (meta_start, meta_len) = read_ipc_meta_header(bytes, pos)?;
        if meta_len == 0 {
            pos = meta_start;
            break;
        }
        let meta_end = meta_start + meta_len;
        let message = arrow_ipc::root_as_message(&bytes[meta_start..meta_end])
            .map_err(|e| format!("invalid Arrow IPC stream: {e:?}"))?;
        let body_len = usize::try_from(message.bodyLength()).map_err(|_| {
            format!(
                "corrupt Arrow IPC stream: negative message body length {}",
                message.bodyLength()
            )
        })?;
        if bytes.len() - meta_end < body_len {
            return Err("corrupt Arrow IPC stream: truncated message body".to_string());
        }
        let body_slice = &bytes[meta_end..meta_end + body_len];
        match message.header_type() {
            arrow_ipc::MessageHeader::Schema => {
                if saw_schema {
                    return Err(
                        "invalid Arrow IPC stream: unexpected Schema message after stream header"
                            .to_string(),
                    );
                }
                saw_schema = true;
            }
            arrow_ipc::MessageHeader::RecordBatch => {
                if !saw_schema {
                    return Err(
                        "invalid Arrow IPC stream: RecordBatch encountered before Schema"
                            .to_string(),
                    );
                }
                let batch = message.header_as_record_batch().ok_or_else(|| {
                    "invalid Arrow IPC stream: missing record batch header".to_string()
                })?;
                validate_ipc_record_batch(&batch, body_len)?;
                validate_ipc_compressed_body_bounds(&batch, body_slice, max_batch_bytes)?;
            }
            arrow_ipc::MessageHeader::DictionaryBatch => {
                if !saw_schema {
                    return Err(
                        "invalid Arrow IPC stream: DictionaryBatch encountered before Schema"
                            .to_string(),
                    );
                }
                let dict = message.header_as_dictionary_batch().ok_or_else(|| {
                    "invalid Arrow IPC stream: missing dictionary batch header".to_string()
                })?;
                if let Some(batch) = dict.data() {
                    validate_ipc_record_batch(&batch, body_len)?;
                    validate_ipc_compressed_body_bounds(&batch, body_slice, max_batch_bytes)?;
                }
            }
            other => {
                return Err(format!("unsupported Arrow IPC message header: {other:?}"));
            }
        }
        pos = meta_end + body_len;
    }
    if !saw_schema {
        return Err("invalid Arrow IPC stream: missing schema message".to_string());
    }
    Ok(pos)
}

/// Validate an Arrow IPC file (`ARROW1`) footer and every referenced record-batch and dictionary
/// block before passing it to `FileReader`, validating `BodyCompression` headers and rejecting
/// out-of-bounds blocks or unsupported codecs.
pub fn validate_arrow_ipc_file(bytes: &[u8]) -> Result<(), String> {
    if bytes.len() < 18 || !bytes.starts_with(b"ARROW1") || !bytes.ends_with(b"ARROW1") {
        return Err("invalid Arrow IPC file: malformed header or trailer".to_string());
    }
    let trailer_start = bytes.len() - 10;
    let footer_len_raw = i32::from_le_bytes([
        bytes[trailer_start],
        bytes[trailer_start + 1],
        bytes[trailer_start + 2],
        bytes[trailer_start + 3],
    ]);
    let footer_len = usize::try_from(footer_len_raw)
        .map_err(|_| format!("invalid Arrow IPC file: negative footer length {footer_len_raw}"))?;
    let footer_start = trailer_start
        .checked_sub(footer_len)
        .filter(|&start| start >= 8)
        .ok_or_else(|| "invalid Arrow IPC file: footer length out of bounds".to_string())?;
    let footer = arrow_ipc::root_as_footer(&bytes[footer_start..trailer_start])
        .map_err(|e| format!("invalid Arrow IPC file footer: {e:?}"))?;

    let validate_block = |block: &arrow_ipc::Block| -> Result<(), String> {
        let offset = usize::try_from(block.offset()).map_err(|_| {
            format!(
                "invalid Arrow IPC file: negative block offset {}",
                block.offset()
            )
        })?;
        let meta_len = usize::try_from(block.metaDataLength()).map_err(|_| {
            format!(
                "invalid Arrow IPC file: negative block metadata length {}",
                block.metaDataLength()
            )
        })?;
        let body_len = usize::try_from(block.bodyLength()).map_err(|_| {
            format!(
                "invalid Arrow IPC file: negative block body length {}",
                block.bodyLength()
            )
        })?;
        let meta_end = offset
            .checked_add(meta_len)
            .ok_or_else(|| "invalid Arrow IPC file: block metadata offset overflow".to_string())?;
        let block_end = meta_end
            .checked_add(body_len)
            .filter(|&end| end <= footer_start)
            .ok_or_else(|| "invalid Arrow IPC file: block exceeds file bounds".to_string())?;
        let body_slice = &bytes[meta_end..block_end];
        let meta_slice = &bytes[offset..meta_end];
        let (fb_start, fb_len) = read_ipc_meta_header(meta_slice, 0)?;
        if fb_len == 0 {
            return Err("invalid Arrow IPC file: empty block message metadata".to_string());
        }
        let message = arrow_ipc::root_as_message(&meta_slice[fb_start..fb_start + fb_len])
            .map_err(|e| format!("invalid Arrow IPC file block message: {e:?}"))?;
        let msg_body_len = usize::try_from(message.bodyLength()).map_err(|_| {
            format!(
                "invalid Arrow IPC file: negative message body length {}",
                message.bodyLength()
            )
        })?;
        if msg_body_len > body_len {
            return Err(
                "invalid Arrow IPC file: message body length exceeds block body length".to_string(),
            );
        }
        match message.header_type() {
            arrow_ipc::MessageHeader::RecordBatch => {
                let batch = message.header_as_record_batch().ok_or_else(|| {
                    "invalid Arrow IPC file: missing record batch header".to_string()
                })?;
                validate_ipc_record_batch(&batch, body_len)?;
                validate_ipc_compressed_body_bounds(&batch, body_slice, None)?;
            }
            arrow_ipc::MessageHeader::DictionaryBatch => {
                let dict = message.header_as_dictionary_batch().ok_or_else(|| {
                    "invalid Arrow IPC file: missing dictionary batch header".to_string()
                })?;
                if let Some(batch) = dict.data() {
                    validate_ipc_record_batch(&batch, body_len)?;
                    validate_ipc_compressed_body_bounds(&batch, body_slice, None)?;
                }
            }
            other => {
                return Err(format!(
                    "invalid Arrow IPC file: unexpected block message header {other:?}"
                ));
            }
        }
        Ok(())
    };

    for block in footer.dictionaries().into_iter().flatten() {
        validate_block(block)?;
    }
    for block in footer.recordBatches().into_iter().flatten() {
        validate_block(block)?;
    }
    Ok(())
}

/// Validate and decode an Arrow IPC stream with frame-bound checks, validated `LZ4_FRAME`/`ZSTD`
/// `BodyCompression` support, optional per-batch post-decompression logical memory limits, and a
/// `catch_unwind` guard around `arrow-ipc`.
///
/// Returns `(schema, batches, consumed_bytes)`.
pub fn decode_arrow_ipc_stream_guarded(
    bytes: &[u8],
    max_batch_bytes: Option<usize>,
) -> Result<(SchemaRef, Vec<RecordBatch>, usize), String> {
    let scanned_end = scan_arrow_ipc_stream_with_limit(bytes, max_batch_bytes)?;
    match catch_unwind(AssertUnwindSafe(|| {
        let mut cursor = Cursor::new(bytes);
        let mut reader = StreamReader::try_new(&mut cursor, None)
            .map_err(|e| format!("invalid Arrow IPC stream: {e}"))?;
        let schema = reader.schema();
        let mut batches = Vec::new();
        for batch_res in &mut reader {
            let batch = batch_res.map_err(|e| format!("invalid Arrow IPC batch: {e}"))?;
            if let Some(limit) = max_batch_bytes {
                let mem = record_batch_logical_memory_size(&batch)?;
                if mem > limit {
                    return Err(format!(
                        "Arrow RecordBatch memory size {mem} bytes exceeds limit ({limit})"
                    ));
                }
            }
            batches.push(batch);
        }
        let consumed = (cursor.position() as usize).max(scanned_end);
        Ok((schema, batches, consumed))
    })) {
        Ok(result) => result,
        Err(payload) => Err(format!(
            "invalid Arrow IPC stream: decoder panicked: {}",
            ipc_panic_message(payload.as_ref())
        )),
    }
}

/// Decode raw Arrow IPC stream or file bytes into an [`ArrowFfiInput`].
///
/// Empty input yields an empty [`ArrowFfiInput`] with an empty schema and zero batches.
pub fn decode_arrow_ipc(bytes: &[u8]) -> Result<ArrowFfiInput, String> {
    if bytes.is_empty() {
        return Ok(ArrowFfiInput::from_batches(
            Arc::new(Schema::empty()),
            Vec::new(),
        ));
    }
    if bytes.starts_with(b"ARROW1") {
        validate_arrow_ipc_file(bytes)?;
        let (schema, batches) = match catch_unwind(AssertUnwindSafe(|| {
            let reader = FileReader::try_new(Cursor::new(bytes), None)
                .map_err(|e| format!("invalid Arrow IPC file: {e}"))?;
            let schema = reader.schema();
            let mut batches = Vec::new();
            for batch_res in reader {
                let batch = batch_res.map_err(|e| format!("invalid Arrow IPC batch: {e}"))?;
                batches.push(batch);
            }
            Ok::<_, String>((schema, batches))
        })) {
            Ok(res) => res?,
            Err(payload) => {
                return Err(format!(
                    "invalid Arrow IPC file: decoder panicked: {}",
                    ipc_panic_message(payload.as_ref())
                ));
            }
        };
        Ok(ArrowFfiInput::from_batches(schema, batches))
    } else {
        let (schema, batches, _) = decode_arrow_ipc_stream_guarded(bytes, None)?;
        Ok(ArrowFfiInput::from_batches(schema, batches))
    }
}

/// Decode raw Arrow IPC stream/file bytes or a `VTBARROW`-framed buffer into an [`ArrowFfiInput`].
///
/// Empty input (or a `VTBARROW` frame with zero payload bytes) yields an empty [`ArrowFfiInput`]
/// with an empty schema and zero batches.
#[cfg(feature = "arrow-shm")]
pub fn decode_arrow_ipc_or_vtbarrow(bytes: &[u8]) -> Result<ArrowFfiInput, String> {
    if bytes.is_empty() {
        return Ok(ArrowFfiInput::from_batches(
            Arc::new(Schema::empty()),
            Vec::new(),
        ));
    }
    let payload = if bytes.starts_with(crate::arrow_shm::SHM_ARROW_MAGIC) {
        let header = crate::arrow_shm::ShmArrowFrameHeader::from_slice(bytes)?;
        let byte_len = usize::try_from(header.byte_len)
            .map_err(|_| "VTBARROW frame byte_len overflows usize".to_string())?;
        let frame_end = crate::arrow_shm::ShmArrowFrameHeader::SIZE
            .checked_add(byte_len)
            .ok_or_else(|| "VTBARROW frame size overflow".to_string())?;
        bytes
            .get(crate::arrow_shm::ShmArrowFrameHeader::SIZE..frame_end)
            .ok_or_else(|| {
                format!(
                    "VTBARROW frame declares {frame_end} bytes but buffer holds {}",
                    bytes.len()
                )
            })?
    } else {
        bytes
    };
    decode_arrow_ipc(payload)
}

fn contains_variadic_type(data_type: &DataType) -> bool {
    match data_type {
        DataType::Utf8View | DataType::BinaryView => true,
        DataType::List(f)
        | DataType::LargeList(f)
        | DataType::ListView(f)
        | DataType::LargeListView(f)
        | DataType::FixedSizeList(f, _)
        | DataType::Map(f, _) => contains_variadic_type(f.data_type()),
        DataType::Struct(fields) => fields.iter().any(|f| contains_variadic_type(f.data_type())),
        DataType::Union(fields, _) => fields
            .iter()
            .any(|(_, f)| contains_variadic_type(f.data_type())),
        DataType::Dictionary(_, value) => contains_variadic_type(value.as_ref()),
        DataType::RunEndEncoded(_, value) => contains_variadic_type(value.data_type()),
        _ => false,
    }
}

fn array_data_logical_memory_size(
    data: &ArrayData,
    seen_variadic: &mut HashSet<(usize, usize)>,
) -> Result<usize, ArrowError> {
    if !contains_variadic_type(data.data_type()) {
        return data.get_slice_memory_size();
    }

    let len = data.len();
    let mut total: usize = match data.data_type() {
        DataType::Utf8View | DataType::BinaryView => {
            let mut size = len.checked_mul(16).ok_or_else(|| {
                ArrowError::ComputeError("Integer overflow computing view buffer size".to_string())
            })?;
            for buffer in data.buffers().iter().skip(1) {
                let key = (buffer.as_ptr() as usize, buffer.len());
                if seen_variadic.insert(key) {
                    size = size.checked_add(buffer.len()).ok_or_else(|| {
                        ArrowError::ComputeError(
                            "Integer overflow computing variadic buffer size".to_string(),
                        )
                    })?;
                }
            }
            size
        }
        DataType::List(_) | DataType::Map(_, _) => {
            (len.saturating_add(1)).checked_mul(4).ok_or_else(|| {
                ArrowError::ComputeError("Integer overflow computing list offset size".to_string())
            })?
        }
        DataType::LargeList(_) => (len.saturating_add(1)).checked_mul(8).ok_or_else(|| {
            ArrowError::ComputeError(
                "Integer overflow computing large list offset size".to_string(),
            )
        })?,
        DataType::ListView(_) => len.checked_mul(8).ok_or_else(|| {
            ArrowError::ComputeError("Integer overflow computing list view size".to_string())
        })?,
        DataType::LargeListView(_) => len.checked_mul(16).ok_or_else(|| {
            ArrowError::ComputeError("Integer overflow computing large list view size".to_string())
        })?,
        DataType::Dictionary(key_type, _) => {
            let width = key_type.primitive_width().unwrap_or(0);
            len.checked_mul(width).ok_or_else(|| {
                ArrowError::ComputeError(
                    "Integer overflow computing dictionary key size".to_string(),
                )
            })?
        }
        DataType::Union(_, mode) => {
            let multiplier = match mode {
                UnionMode::Sparse => 1,
                UnionMode::Dense => 5,
            };
            len.checked_mul(multiplier).ok_or_else(|| {
                ArrowError::ComputeError("Integer overflow computing union buffer size".to_string())
            })?
        }
        DataType::Struct(_) | DataType::FixedSizeList(_, _) | DataType::RunEndEncoded(_, _) => 0,
        _ => return data.get_slice_memory_size(),
    };

    if data.nulls().is_some() {
        total = total.checked_add(len.div_ceil(8)).ok_or_else(|| {
            ArrowError::ComputeError("Integer overflow computing null bitmap size".to_string())
        })?;
    }

    for child in data.child_data() {
        let child_size = array_data_logical_memory_size(child, seen_variadic)?;
        total = total.checked_add(child_size).ok_or_else(|| {
            ArrowError::ComputeError("Integer overflow computing child array size".to_string())
        })?;
    }

    Ok(total)
}

/// Compute the logical memory footprint of `batch` in bytes without overcounting shared IPC
/// backing allocations across sibling columns.
///
/// Unlike [`RecordBatch::get_array_memory_size`], which sums [`arrow_buffer::Buffer::capacity`]
/// per array and multiplies a shared IPC message buffer by the number of columns, this function
/// sums each column's exact logical slice footprint and deduplicates variadic buffers on
/// `Utf8View`/`BinaryView` columns by `(ptr, len)`.
pub fn record_batch_logical_memory_size(batch: &RecordBatch) -> Result<usize, String> {
    let mut total: usize = 0;
    let mut seen_variadic: HashSet<(usize, usize)> = HashSet::new();
    for column in batch.columns() {
        let col_bytes = array_data_logical_memory_size(&column.to_data(), &mut seen_variadic)
            .map_err(|err| format!("failed to measure Arrow batch logical memory size: {err}"))?;
        total = total
            .checked_add(col_bytes)
            .ok_or_else(|| "Arrow batch logical memory size overflowed usize".to_string())?;
    }
    Ok(total)
}

/// Resolve optional requested column names against an Arrow `schema`, returning the ordered
/// `(column_names, column_indices)` projection.
pub fn resolve_column_indices(
    schema: &Schema,
    requested: Option<&[String]>,
) -> Result<(Vec<String>, Vec<usize>), String> {
    if let Some(cols) = requested {
        if cols.is_empty() {
            return Err("columns must not be empty".to_string());
        }
        let mut names = Vec::with_capacity(cols.len());
        let mut indices = Vec::with_capacity(cols.len());
        for col in cols {
            let idx = schema
                .index_of(col)
                .map_err(|_| format!("Arrow column '{col}' not found in schema"))?;
            names.push(col.clone());
            indices.push(idx);
        }
        Ok((names, indices))
    } else {
        if schema.fields().is_empty() {
            return Err("Arrow source has no columns".to_string());
        }
        let names = schema.fields().iter().map(|f| f.name().clone()).collect();
        let indices = (0..schema.fields().len()).collect();
        Ok((names, indices))
    }
}

/// Project `batch` onto `indices` without reallocating when `indices` is the identity projection.
pub fn project_record_batch(
    batch: &RecordBatch,
    indices: &[usize],
) -> Result<RecordBatch, ArrowError> {
    if indices.len() == batch.num_columns()
        && indices.iter().enumerate().all(|(pos, &idx)| pos == idx)
    {
        return Ok(batch.clone());
    }
    batch.project(indices)
}

fn unpack_typed_dictionary<K>(array: &ArrayRef) -> Result<ArrayRef, ArrowError>
where
    K: ArrowDictionaryKeyType,
{
    let dict = array
        .as_any()
        .downcast_ref::<DictionaryArray<K>>()
        .ok_or_else(|| {
            ArrowError::CastError(format!(
                "failed to downcast DictionaryArray for data type {}",
                array.data_type()
            ))
        })?;
    let values = dict.values();
    let values_data = values.to_data();
    let values_len = values_data.len();
    let len = dict.len();
    let use_nulls = dict.null_count() > 0 || values_data.null_count() > 0;
    let mut mutable = MutableArrayData::try_new(vec![&values_data], use_nulls, len)?;
    let keys = dict.keys();
    for i in 0..len {
        if dict.is_null(i) {
            mutable.try_extend_nulls(1)?;
        } else {
            let key = keys.value(i).as_usize();
            if key >= values_len {
                return Err(ArrowError::InvalidArgumentError(format!(
                    "dictionary key {key} out of bounds for dictionary of length {values_len}"
                )));
            }
            mutable.try_extend(0, key, key + 1)?;
        }
    }
    Ok(make_array(mutable.freeze()))
}

fn unpack_dictionary_array(array: &ArrayRef) -> Result<ArrayRef, ArrowError> {
    let mut current = Arc::clone(array);
    while let DataType::Dictionary(key_type, _) = current.data_type() {
        current = match key_type.as_ref() {
            DataType::Int8 => unpack_typed_dictionary::<Int8Type>(&current)?,
            DataType::Int16 => unpack_typed_dictionary::<Int16Type>(&current)?,
            DataType::Int32 => unpack_typed_dictionary::<Int32Type>(&current)?,
            DataType::Int64 => unpack_typed_dictionary::<Int64Type>(&current)?,
            DataType::UInt8 => unpack_typed_dictionary::<UInt8Type>(&current)?,
            DataType::UInt16 => unpack_typed_dictionary::<UInt16Type>(&current)?,
            DataType::UInt32 => unpack_typed_dictionary::<UInt32Type>(&current)?,
            DataType::UInt64 => unpack_typed_dictionary::<UInt64Type>(&current)?,
            other => {
                return Err(ArrowError::NotYetImplemented(format!(
                    "unsupported Arrow dictionary key type {other}"
                )));
            }
        };
    }
    Ok(current)
}

/// Unpack any top-level `DataType::Dictionary` columns in `batch` into their underlying value arrays.
///
/// Returns `batch.clone()` with zero allocations when no column uses dictionary encoding.
pub fn unpack_dictionary_batch(batch: &RecordBatch) -> Result<RecordBatch, ArrowError> {
    let schema = batch.schema();
    if !schema
        .fields()
        .iter()
        .any(|f| matches!(f.data_type(), DataType::Dictionary(_, _)))
    {
        return Ok(batch.clone());
    }
    let mut fields = Vec::with_capacity(schema.fields().len());
    let mut columns = Vec::with_capacity(batch.num_columns());
    for (field, col) in schema.fields().iter().zip(batch.columns().iter()) {
        if matches!(field.data_type(), DataType::Dictionary(_, _)) {
            let unpacked = unpack_dictionary_array(col)?;
            let new_field = Field::new(
                field.name(),
                unpacked.data_type().clone(),
                field.is_nullable() || unpacked.null_count() > 0,
            )
            .with_metadata(field.metadata().clone());
            fields.push(new_field);
            columns.push(unpacked);
        } else {
            fields.push((**field).clone());
            columns.push(Arc::clone(col));
        }
    }
    let new_schema = Arc::new(Schema::new_with_metadata(fields, schema.metadata().clone()));
    RecordBatch::try_new_with_options(
        new_schema,
        columns,
        &RecordBatchOptions::new().with_row_count(Some(batch.num_rows())),
    )
}

#[cfg(feature = "pyo3")]
fn import_stream_capsule(capsule: &Bound<'_, PyCapsule>) -> PyResult<ArrowFfiInput> {
    let raw_ptr = capsule
        .pointer_checked(Some(ARROW_ARRAY_STREAM_CAPSULE_NAME))
        .map_err(|err| {
            PyValueError::new_err(format!(
                "expected 'arrow_array_stream' PyCapsule from Arrow C Stream Interface: {err}"
            ))
        })?;
    let stream_ptr = raw_ptr
        .as_ptr()
        .cast::<arrow_array::ffi_stream::FFI_ArrowArrayStream>();
    if !stream_ptr.is_aligned() {
        return Err(PyValueError::new_err(
            "arrow_array_stream PyCapsule pointer is not properly aligned",
        ));
    }
    // SAFETY: `capsule` is verified by name (`"arrow_array_stream"`), non-null, and aligned.
    // `RecordBatchStreamReader::from_raw` moves the `FFI_ArrowArrayStream` out via
    // `std::ptr::replace(..., FFI_ArrowArrayStream::empty())`, marking the capsule's release
    // callback NULL so Python's capsule destructor will not double-release it.
    let reader = unsafe { RecordBatchStreamReader::from_raw(stream_ptr) }.map_err(|err| {
        PyValueError::new_err(format!("failed to import Arrow C stream capsule: {err}"))
    })?;
    Ok(ArrowFfiInput::from_stream(reader))
}

#[cfg(feature = "pyo3")]
fn import_array_capsules(
    schema_capsule: &Bound<'_, PyCapsule>,
    array_capsule: &Bound<'_, PyCapsule>,
) -> PyResult<ArrowFfiInput> {
    let raw_schema = schema_capsule
        .pointer_checked(Some(ARROW_SCHEMA_CAPSULE_NAME))
        .map_err(|err| {
            PyValueError::new_err(format!(
                "expected 'arrow_schema' PyCapsule in Arrow C array pair: {err}"
            ))
        })?;
    let raw_array = array_capsule
        .pointer_checked(Some(ARROW_ARRAY_CAPSULE_NAME))
        .map_err(|err| {
            PyValueError::new_err(format!(
                "expected 'arrow_array' PyCapsule in Arrow C array pair: {err}"
            ))
        })?;

    let schema_ptr = raw_schema.as_ptr().cast::<FFI_ArrowSchema>();
    let array_ptr = raw_array.as_ptr().cast::<FFI_ArrowArray>();
    if !schema_ptr.is_aligned() || !array_ptr.is_aligned() {
        return Err(PyValueError::new_err(
            "Arrow C array PyCapsule pointers are not properly aligned",
        ));
    }

    // SAFETY: `schema_capsule` is validated by name (`"arrow_schema"`), non-null, and aligned.
    // We only borrow `&FFI_ArrowSchema` to parse metadata/fields and leave ownership with the
    // Python capsule destructor.
    let field = unsafe {
        let ffi_schema = &*schema_ptr;
        if ffi_schema.release().is_none() {
            return Err(PyValueError::new_err(
                "arrow_schema PyCapsule has already been released",
            ));
        }
        Field::try_from(ffi_schema)
    }
    .map_err(|err| PyValueError::new_err(format!("failed to import Arrow C schema: {err}")))?;

    let DataType::Struct(fields) = field.data_type().clone() else {
        return Err(PyValueError::new_err(format!(
            "Arrow C array must have a top-level Struct schema (RecordBatch), got {}",
            field.data_type()
        )));
    };
    let schema = Arc::new(Schema::new(fields.clone()).with_metadata(field.metadata().clone()));

    // SAFETY: `array_capsule` is validated by name (`"arrow_array"`), non-null, and aligned.
    // `FFI_ArrowArray::from_raw` moves the struct out and zeroes `release` in place so the
    // Python capsule destructor becomes a no-op.
    let ffi_array = unsafe { FFI_ArrowArray::from_raw(array_ptr) };
    if ffi_array.is_released() {
        return Err(PyValueError::new_err(
            "arrow_array PyCapsule has already been released",
        ));
    }

    // SAFETY: `ffi_array` was moved out of a valid `arrow_array` capsule matching `fields`.
    let array_data = unsafe { from_ffi_and_data_type(ffi_array, DataType::Struct(fields)) }
        .map_err(|err| PyValueError::new_err(format!("failed to import Arrow C array: {err}")))?;

    let row_count = array_data.len();
    let columns = StructArray::from(array_data).into_parts().1;
    let batch = RecordBatch::try_new_with_options(
        schema,
        columns,
        &RecordBatchOptions::new().with_row_count(Some(row_count)),
    )
    .map_err(|err| {
        PyValueError::new_err(format!(
            "failed to construct RecordBatch from Arrow C array: {err}"
        ))
    })?;
    Ok(ArrowFfiInput::from_batch(batch))
}

/// Attempt to extract an [`ArrowFfiInput`] from a Python object implementing the Arrow PyCapsule
/// Interface (`__arrow_c_stream__`, `__arrow_c_array__`), a raw `arrow_array_stream` `PyCapsule`,
/// or a `(arrow_schema, arrow_array)` `PyCapsule` 2-tuple.
///
/// Returns `Ok(None)` when `obj` does not expose any Arrow C Data Interface surface so callers
/// can fall back cleanly to raw IPC byte buffers or other supported inputs.
#[cfg(feature = "pyo3")]
pub fn try_extract_arrow_ffi(
    py: Python<'_>,
    obj: &Bound<'_, PyAny>,
) -> PyResult<Option<ArrowFfiInput>> {
    if let Ok(capsule) = obj.cast::<PyCapsule>() {
        if capsule.is_valid_checked(Some(ARROW_ARRAY_STREAM_CAPSULE_NAME)) {
            return import_stream_capsule(capsule).map(Some);
        }
        if capsule.is_valid_checked(Some(ARROW_ARRAY_CAPSULE_NAME))
            || capsule.is_valid_checked(Some(ARROW_SCHEMA_CAPSULE_NAME))
        {
            return Err(PyValueError::new_err(
                "single 'arrow_array' or 'arrow_schema' PyCapsule must be passed as a (arrow_schema, arrow_array) tuple",
            ));
        }
        return Ok(None);
    }

    if let Ok(pair) = obj.cast::<PyTuple>()
        && pair.len() == 2
        && let (Ok(first), Ok(second)) = (pair.get_item(0), pair.get_item(1))
        && let (Ok(schema_cap), Ok(array_cap)) =
            (first.cast::<PyCapsule>(), second.cast::<PyCapsule>())
        && schema_cap.is_valid_checked(Some(ARROW_SCHEMA_CAPSULE_NAME))
        && array_cap.is_valid_checked(Some(ARROW_ARRAY_CAPSULE_NAME))
    {
        return import_array_capsules(schema_cap, array_cap).map(Some);
    }

    let stream_attr = pyo3::intern!(py, "__arrow_c_stream__");
    if obj.hasattr(stream_attr)? {
        let capsule_obj = obj.call_method0(stream_attr)?;
        let capsule = capsule_obj.cast::<PyCapsule>().map_err(|_| {
            PyValueError::new_err("__arrow_c_stream__() did not return a PyCapsule")
        })?;
        return import_stream_capsule(capsule).map(Some);
    }

    let array_attr = pyo3::intern!(py, "__arrow_c_array__");
    if obj.hasattr(array_attr)? {
        let pair_obj = obj.call_method0(array_attr)?;
        let pair = pair_obj.cast::<PyTuple>().map_err(|_| {
            PyValueError::new_err(
                "__arrow_c_array__() did not return a (arrow_schema, arrow_array) tuple",
            )
        })?;
        if pair.len() != 2 {
            return Err(PyValueError::new_err(
                "__arrow_c_array__() must return a 2-tuple of (arrow_schema, arrow_array) PyCapsules",
            ));
        }
        let first = pair.get_item(0)?;
        let second = pair.get_item(1)?;
        let schema_cap = first
            .cast::<PyCapsule>()
            .map_err(|_| PyValueError::new_err("__arrow_c_array__()[0] is not a PyCapsule"))?;
        let array_cap = second
            .cast::<PyCapsule>()
            .map_err(|_| PyValueError::new_err("__arrow_c_array__()[1] is not a PyCapsule"))?;
        return import_array_capsules(schema_cap, array_cap).map(Some);
    }

    Ok(None)
}

/// Extracted Arrow bulk-load input ready to hand off-GIL before decoding raw IPC bytes.
#[derive(Debug)]
pub enum ArrowInputPayload {
    /// Already imported Arrow C Data / C Stream Interface reader or batches.
    Ffi(ArrowFfiInput),
    /// Owned raw Arrow IPC stream/file or `VTBARROW`-framed bytes awaiting off-GIL decoding.
    Ipc(Vec<u8>),
}

#[cfg(feature = "arrow-shm")]
impl ArrowInputPayload {
    /// Decode raw IPC or `VTBARROW` bytes into an [`ArrowFfiInput`], passing `Ffi` through.
    pub fn into_ffi(self) -> Result<ArrowFfiInput, String> {
        match self {
            Self::Ffi(input) => Ok(input),
            Self::Ipc(bytes) => decode_arrow_ipc_or_vtbarrow(&bytes),
        }
    }
}

/// Extract an [`ArrowInputPayload`] on the Python thread without decoding raw IPC/VTBARROW bytes.
///
/// Checks the Arrow PyCapsule Interface first, then `bytes`/`bytearray`, optional `read_bytes()`
/// when `allow_read_bytes` is `true`, and C-contiguous `u8` Python buffers. Returns `Ok(None)`
/// when `source` exposes none of those interfaces.
#[cfg(feature = "pyo3")]
pub fn try_extract_arrow_payload(
    py: Python<'_>,
    source: &Bound<'_, PyAny>,
    allow_read_bytes: bool,
) -> PyResult<Option<ArrowInputPayload>> {
    if let Some(ffi_input) = try_extract_arrow_ffi(py, source)? {
        return Ok(Some(ArrowInputPayload::Ffi(ffi_input)));
    }
    if let Some(bytes) = crate::py_bytes::copy_bytes_like(source) {
        return Ok(Some(ArrowInputPayload::Ipc(bytes)));
    }
    if allow_read_bytes
        && let Some(read_bytes) = source.getattr_opt(pyo3::intern!(py, "read_bytes"))?
    {
        let raw_obj = read_bytes.call0()?;
        let bytes = if let Some(b) = crate::py_bytes::copy_bytes_like(&raw_obj) {
            b
        } else if let Some(b) = crate::py_bytes::copy_contiguous_buffer(&raw_obj)? {
            b
        } else {
            raw_obj.extract::<Vec<u8>>()?
        };
        return Ok(Some(ArrowInputPayload::Ipc(bytes)));
    }
    if let Some(bytes) = crate::py_bytes::copy_contiguous_buffer(source)? {
        return Ok(Some(ArrowInputPayload::Ipc(bytes)));
    }
    Ok(None)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use arrow_array::{Int32Array, Int64Array, RecordBatch, StringArray};
    use arrow_ipc::CompressionType;
    use arrow_ipc::writer::{FileWriter, IpcWriteOptions, StreamWriter};
    use arrow_schema::{DataType, Field, Schema};

    use super::*;

    fn sample_batch() -> RecordBatch {
        let schema = Arc::new(Schema::new(vec![
            Field::new("id", DataType::Int64, false),
            Field::new("label", DataType::Utf8, true),
        ]));
        RecordBatch::try_new(
            schema,
            vec![
                Arc::new(Int64Array::from(vec![10, 20, 30, 40])),
                Arc::new(StringArray::from(vec![
                    Some("alpha-repeated-alpha-repeated"),
                    None,
                    Some("beta-repeated-beta-repeated"),
                    Some("gamma-repeated-gamma-repeated"),
                ])),
            ],
        )
        .expect("sample batch")
    }

    fn encode_compressed_stream(batch: &RecordBatch, codec: CompressionType) -> Vec<u8> {
        let options = IpcWriteOptions::default()
            .try_with_compression(Some(codec))
            .expect("compression options");
        let mut out = Vec::new();
        let mut writer = StreamWriter::try_new_with_options(&mut out, batch.schema_ref(), options)
            .expect("stream writer");
        writer.write(batch).expect("write batch");
        writer.finish().expect("finish stream");
        out
    }

    fn encode_compressed_file(batch: &RecordBatch, codec: CompressionType) -> Vec<u8> {
        let options = IpcWriteOptions::default()
            .try_with_compression(Some(codec))
            .expect("compression options");
        let mut out = Vec::new();
        let mut writer = FileWriter::try_new_with_options(&mut out, batch.schema_ref(), options)
            .expect("file writer");
        writer.write(batch).expect("write batch");
        writer.finish().expect("finish file");
        out
    }

    #[test]
    fn compressed_ipc_streams_round_trip_lz4_and_zstd() {
        let expected = sample_batch();
        for codec in [CompressionType::LZ4_FRAME, CompressionType::ZSTD] {
            let bytes = encode_compressed_stream(&expected, codec);
            let consumed = scan_arrow_ipc_stream(&bytes).expect("scan compressed stream");
            assert_eq!(consumed, bytes.len());

            let (schema, batches, decoded_consumed) =
                decode_arrow_ipc_stream_guarded(&bytes, None).expect("decode compressed stream");
            assert_eq!(decoded_consumed, bytes.len());
            assert_eq!(schema, expected.schema());
            assert_eq!(batches.len(), 1);
            assert_eq!(batches[0], expected);
        }
    }

    #[test]
    fn compressed_ipc_files_round_trip_lz4_and_zstd() {
        let expected = sample_batch();
        for codec in [CompressionType::LZ4_FRAME, CompressionType::ZSTD] {
            let bytes = encode_compressed_file(&expected, codec);
            validate_arrow_ipc_file(&bytes).expect("validate compressed file");

            let decoded: Vec<RecordBatch> = decode_arrow_ipc(&bytes)
                .expect("decode compressed file")
                .collect::<Result<Vec<_>, _>>()
                .expect("batches");
            assert_eq!(decoded.len(), 1);
            assert_eq!(decoded[0], expected);
        }
    }

    #[test]
    fn guarded_stream_decoder_enforces_max_batch_bytes_after_zstd_decompression() {
        let schema = Arc::new(Schema::new(vec![Field::new("blob", DataType::Utf8, false)]));
        let payload = "A".repeat(4096);
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(StringArray::from(vec![payload.as_str(); 16]))],
        )
        .expect("compressible batch");
        let bytes = encode_compressed_stream(&batch, CompressionType::ZSTD);
        assert!(
            bytes.len() < 1024,
            "expected ZSTD stream to compress well, got {} bytes",
            bytes.len()
        );
        let err = decode_arrow_ipc_stream_guarded(&bytes, Some(1024))
            .expect_err("post-decompression logical size must exceed 1024-byte limit");
        assert!(err.contains("exceeds limit"), "unexpected error: {err}");
    }

    #[test]
    fn validate_ipc_record_batch_rejects_unknown_codec_method_and_oob_buffers() {
        let batch = sample_batch();
        let zstd_stream = encode_compressed_stream(&batch, CompressionType::ZSTD);

        // Locate the RecordBatch FlatBuffer message inside the encoded ZSTD stream.
        let (schema_start, schema_len) = read_ipc_meta_header(&zstd_stream, 0).expect("schema hdr");
        let schema_msg =
            arrow_ipc::root_as_message(&zstd_stream[schema_start..schema_start + schema_len])
                .expect("schema msg");
        let rb_pos = schema_start + schema_len + usize::try_from(schema_msg.bodyLength()).unwrap();
        let (rb_start, rb_len) = read_ipc_meta_header(&zstd_stream, rb_pos).expect("rb hdr");
        let rb_meta = zstd_stream[rb_start..rb_start + rb_len].to_vec();
        let rb_msg = arrow_ipc::root_as_message(&rb_meta).expect("rb msg");
        let body_len = usize::try_from(rb_msg.bodyLength()).unwrap();
        let rb = rb_msg.header_as_record_batch().expect("rb");
        validate_ipc_record_batch(&rb, body_len).expect("valid ZSTD RecordBatch must pass");

        // Locate the BodyCompression table inside `rb_meta` to test invalid codec and method IDs.
        let comp = rb.compression().expect("compression present");
        let comp_loc = comp._tab.loc();
        let vtable_rel = i32::from_le_bytes(rb_meta[comp_loc..comp_loc + 4].try_into().unwrap());
        let vtable_loc = (comp_loc as isize - vtable_rel as isize) as usize;
        let vtable_len =
            u16::from_le_bytes(rb_meta[vtable_loc..vtable_loc + 2].try_into().unwrap()) as usize;
        let table_len =
            u16::from_le_bytes(rb_meta[vtable_loc + 2..vtable_loc + 4].try_into().unwrap());
        let codec_field_off =
            u16::from_le_bytes(rb_meta[vtable_loc + 4..vtable_loc + 6].try_into().unwrap())
                as usize;
        assert!(
            codec_field_off > 0,
            "ZSTD codec field must be serialized in BodyCompression"
        );

        let mut bad_codec = rb_meta.clone();
        bad_codec[comp_loc + codec_field_off] = 99;
        let bad_codec_msg = arrow_ipc::root_as_message(&bad_codec).expect("bad codec msg");
        let err = validate_ipc_record_batch(
            &bad_codec_msg.header_as_record_batch().expect("rb"),
            body_len,
        )
        .expect_err("unknown codec must fail");
        assert!(
            err.contains("unsupported BodyCompression codec"),
            "unexpected error: {err}"
        );

        // Append an 8-byte vtable pointing VT_METHOD (slot 6) at the non-zero ZSTD codec byte (1)
        // so BodyCompression::method() returns BodyCompressionMethod(1) != BUFFER.
        let mut bad_method = rb_meta.clone();
        if vtable_len >= 8 {
            let method_field_off = u16::from_le_bytes(
                bad_method[vtable_loc + 6..vtable_loc + 8]
                    .try_into()
                    .unwrap(),
            ) as usize;
            if method_field_off > 0 {
                bad_method[comp_loc + method_field_off] = 7;
            } else {
                bad_method[vtable_loc + 6..vtable_loc + 8]
                    .copy_from_slice(&(codec_field_off as u16).to_le_bytes());
            }
        } else {
            let pad = (2 - (bad_method.len() % 2)) % 2;
            bad_method.resize(bad_method.len() + pad, 0);
            let new_vtable_loc = bad_method.len();
            bad_method.extend_from_slice(&8u16.to_le_bytes());
            bad_method.extend_from_slice(&table_len.to_le_bytes());
            bad_method.extend_from_slice(&(codec_field_off as u16).to_le_bytes());
            bad_method.extend_from_slice(&(codec_field_off as u16).to_le_bytes());
            let new_rel = (comp_loc as isize - new_vtable_loc as isize) as i32;
            bad_method[comp_loc..comp_loc + 4].copy_from_slice(&new_rel.to_le_bytes());
        }
        let bad_method_msg = arrow_ipc::root_as_message(&bad_method).expect("bad method msg");
        let err = validate_ipc_record_batch(
            &bad_method_msg.header_as_record_batch().expect("rb"),
            body_len,
        )
        .expect_err("non-BUFFER method must fail");
        assert!(
            err.contains("unsupported BodyCompression method"),
            "unexpected error: {err}"
        );

        // Truncated body_len forces an out-of-bounds buffer slice check.
        let oob_err =
            validate_ipc_record_batch(&rb, 1).expect_err("out-of-bounds buffer slice must fail");
        assert!(
            oob_err.contains("exceeds message body length"),
            "unexpected error: {oob_err}"
        );
    }

    fn locate_first_message_of_type(
        stream: &[u8],
        target: arrow_ipc::MessageHeader,
    ) -> (usize, usize, usize, usize) {
        let mut pos = 0usize;
        while pos < stream.len() {
            let (meta_start, meta_len) = read_ipc_meta_header(stream, pos).expect("meta header");
            if meta_len == 0 {
                break;
            }
            let meta_end = meta_start + meta_len;
            let msg = arrow_ipc::root_as_message(&stream[meta_start..meta_end]).expect("message");
            let body_len = usize::try_from(msg.bodyLength()).expect("body len");
            if msg.header_type() == target {
                return (meta_start, meta_len, meta_end, body_len);
            }
            pos = meta_end + body_len;
        }
        panic!("message header {target:?} not found in stream");
    }

    #[test]
    fn compressed_record_batch_bomb_is_rejected_before_decompression() {
        let schema = Arc::new(Schema::new(vec![Field::new("blob", DataType::Utf8, false)]));
        let payload = "Z".repeat(8192);
        let batch = RecordBatch::try_new(
            schema,
            vec![Arc::new(StringArray::from(vec![payload.as_str(); 32]))],
        )
        .expect("compressible batch");

        for codec in [CompressionType::ZSTD, CompressionType::LZ4_FRAME] {
            let mut bytes = encode_compressed_stream(&batch, codec);
            assert!(
                bytes.len() < 4096,
                "expected {codec:?} stream to compress tightly, got {} bytes",
                bytes.len()
            );

            // Real high-ratio bomb rejected pre-decompression by declared uncompressed bounds.
            let err = decode_arrow_ipc_stream_guarded(&bytes, Some(2048))
                .expect_err("high-ratio compressed batch must be rejected");
            assert!(err.contains("exceeds limit"), "unexpected error: {err}");

            // Forged multi-terabyte uncompressed length prefix proves rejection happens BEFORE
            // arrow-ipc attempts to allocate or decompress the payload.
            let (meta_start, meta_len, body_start, _body_len) =
                locate_first_message_of_type(&bytes, arrow_ipc::MessageHeader::RecordBatch);
            let msg =
                arrow_ipc::root_as_message(&bytes[meta_start..meta_start + meta_len]).expect("msg");
            let rb = msg.header_as_record_batch().expect("rb");
            let first_non_empty = rb
                .buffers()
                .expect("buffers")
                .iter()
                .find(|b| b.length() > 0)
                .expect("non-empty buffer");
            let off = usize::try_from(first_non_empty.offset()).unwrap();
            let huge_len: i64 = 1i64 << 42;
            bytes[body_start + off..body_start + off + 8].copy_from_slice(&huge_len.to_le_bytes());

            let bomb_err = decode_arrow_ipc_stream_guarded(&bytes, Some(64 * 1024))
                .expect_err("forged 4 TiB compressed header must be rejected before decompression");
            assert!(
                bomb_err.contains("declared uncompressed size")
                    && bomb_err.contains("exceeds limit"),
                "unexpected bomb error: {bomb_err}"
            );
        }
    }

    #[test]
    fn compressed_dictionary_batch_bomb_is_rejected_before_decompression() {
        let schema = Arc::new(Schema::new(vec![Field::new(
            "cat",
            DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8)),
            false,
        )]));
        let big_dict_val_a = "D".repeat(16_384);
        let big_dict_val_b = "E".repeat(16_384);
        let dict_array = DictionaryArray::<Int32Type>::try_new(
            Int32Array::from(vec![0, 1, 0, 1]),
            Arc::new(StringArray::from(vec![
                big_dict_val_a.as_str(),
                big_dict_val_b.as_str(),
            ])),
        )
        .expect("dictionary array");
        let batch = RecordBatch::try_new(schema, vec![Arc::new(dict_array)]).expect("dict batch");

        for codec in [CompressionType::ZSTD, CompressionType::LZ4_FRAME] {
            let mut bytes = encode_compressed_stream(&batch, codec);
            let (meta_start, meta_len, body_start, _body_len) =
                locate_first_message_of_type(&bytes, arrow_ipc::MessageHeader::DictionaryBatch);

            // Real compressed DictionaryBatch exceeding limit is rejected pre-decompression.
            let err = decode_arrow_ipc_stream_guarded(&bytes, Some(1024))
                .expect_err("compressed DictionaryBatch exceeding limit must be rejected");
            assert!(
                err.contains("declared uncompressed size") && err.contains("exceeds limit"),
                "unexpected dictionary error: {err}"
            );

            // Forged multi-terabyte DictionaryBatch uncompressed header is rejected before OOM.
            let msg =
                arrow_ipc::root_as_message(&bytes[meta_start..meta_start + meta_len]).expect("msg");
            let dict = msg.header_as_dictionary_batch().expect("dict");
            let dict_data = dict.data().expect("dict data");
            let first_non_empty = dict_data
                .buffers()
                .expect("buffers")
                .iter()
                .find(|b| b.length() > 0)
                .expect("non-empty buffer");
            let off = usize::try_from(first_non_empty.offset()).unwrap();
            let huge_len: i64 = 1i64 << 42;
            bytes[body_start + off..body_start + off + 8].copy_from_slice(&huge_len.to_le_bytes());

            let forged_err = decode_arrow_ipc_stream_guarded(&bytes, Some(64 * 1024))
                .expect_err("forged 4 TiB DictionaryBatch header must fail pre-decompression");
            assert!(
                forged_err.contains("declared uncompressed size")
                    && forged_err.contains("exceeds limit"),
                "unexpected forged dictionary error: {forged_err}"
            );
        }
    }

    #[test]
    fn compressed_body_validator_rejects_invalid_negative_and_truncated_buffer_prefixes() {
        let batch = sample_batch();
        let bytes = encode_compressed_stream(&batch, CompressionType::ZSTD);
        let (meta_start, meta_len, body_start, body_len) =
            locate_first_message_of_type(&bytes, arrow_ipc::MessageHeader::RecordBatch);
        let msg =
            arrow_ipc::root_as_message(&bytes[meta_start..meta_start + meta_len]).expect("msg");
        let rb = msg.header_as_record_batch().expect("rb");
        let buffers = rb.buffers().expect("buffers");
        let non_empty_buf = buffers
            .iter()
            .find(|b| b.length() > 0)
            .expect("non-empty buffer");
        let buf_off = usize::try_from(non_empty_buf.offset()).unwrap();
        let buf_len = usize::try_from(non_empty_buf.length()).unwrap();

        // 1. Invalid uncompressed_len < -1 (e.g. -2 and i64::MIN) must be rejected.
        for bad_len in [-2i64, i64::MIN] {
            let mut mutated = bytes.clone();
            mutated[body_start + buf_off..body_start + buf_off + 8]
                .copy_from_slice(&bad_len.to_le_bytes());
            let err = decode_arrow_ipc_stream_guarded(&mutated, Some(1024 * 1024))
                .expect_err("uncompressed_len < -1 must fail");
            assert!(
                err.contains("invalid uncompressed length"),
                "unexpected error for {bad_len}: {err}"
            );
        }

        // 2. Non-empty compressed buffer slice shorter than 8 bytes must be rejected.
        // Locate the FlatBuffer `Buffer` struct entry inside `rb_meta` matching (buf_off, buf_len)
        // and shrink its length field to 4 bytes while keeping it within `body_len`.
        let mut short_buf_stream = bytes.clone();
        let target_pair: [u8; 16] = {
            let mut raw = [0u8; 16];
            raw[0..8].copy_from_slice(&(buf_off as i64).to_le_bytes());
            raw[8..16].copy_from_slice(&(buf_len as i64).to_le_bytes());
            raw
        };
        let meta_slice = &short_buf_stream[meta_start..meta_start + meta_len];
        let rel_pos = meta_slice
            .windows(16)
            .position(|w| w == target_pair)
            .expect("Buffer struct (offset, length) in RecordBatch FlatBuffer");
        short_buf_stream[meta_start + rel_pos + 8..meta_start + rel_pos + 16]
            .copy_from_slice(&4i64.to_le_bytes());

        let short_err = decode_arrow_ipc_stream_guarded(&short_buf_stream, Some(1024 * 1024))
            .expect_err("compressed buffer shorter than 8 bytes must fail");
        assert!(
            short_err.contains("shorter than 8-byte"),
            "unexpected truncated-prefix error: {short_err}"
        );

        // 3. Direct validator call accepts valid uncompressed (-1) and zero (0) sentinel prefixes.
        let mut sentinel_body = bytes[body_start..body_start + body_len].to_vec();
        sentinel_body[buf_off..buf_off + 8].copy_from_slice(&(-1i64).to_le_bytes());
        validate_ipc_compressed_body_bounds(&rb, &sentinel_body, Some(1024 * 1024))
            .expect("-1 uncompressed sentinel must pass bounds validation");
        sentinel_body[buf_off..buf_off + 8].copy_from_slice(&0i64.to_le_bytes());
        validate_ipc_compressed_body_bounds(&rb, &sentinel_body, Some(1024 * 1024))
            .expect("0 empty-buffer sentinel must pass bounds validation");
    }
}
